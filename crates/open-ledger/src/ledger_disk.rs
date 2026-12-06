//! On-disk ledger directory layout and file I/O.
//!
//! `meta.json` is small and rewritten on create / fence / explicit LAC.
//! `entries.bin` is an **append-only** entry log (OLE2). Hot-path adds never
//! rewrite the whole file. The same `entryId` may appear more than once (LAC
//! update); load keeps the last complete record. A torn tail is truncated.
//!
//! `index.bin` is a BookKeeper-style **OLI1** index: `entryId → offset` (+ lac).
//! LocalBookie reads via seek; MemoryBookie does not use the index.
//!
//! After journal replay on open, `rebuild_ledgers` may rewrite `entries.bin`
//! and `index.bin` once so files match memory. That path is recovery, not the
//! write path.
//!
//! Hot appends keep open FDs in [`LedgerFdCache`] and force with `sync_data`
//! (`fdatasync`, Linux io_uring batch when available); parent directories are
//! synced once per force batch.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::bookie_state::{BookieState, EntrySlot, LedgerMem};
use crate::types::{Entry, EntryId, LedgerId};

const ENTRIES_MAGIC: &[u8; 4] = b"OLE2";
const INDEX_MAGIC: &[u8; 4] = b"OLI1";
/// `entry_id u64` + `offset u64` + `lac i64`
const INDEX_REC_LEN: usize = 24;

/// Result of appending one entry: entries path to force and the OLE2 record offset.
///
/// `index.bin` is written in the same call; force uses [`LedgerFdCache::sync_entries_batch`].
pub(crate) struct AppendPaths {
    /// `entries.bin` path (force also syncs sibling `index.bin`).
    pub entries: PathBuf,
    /// Byte offset of the new OLE2 record in `entries.bin`.
    pub offset: u64,
}

/// Serialized ledger sidecar written to `meta.json`.
#[derive(Serialize, Deserialize)]
struct DiskMeta {
    /// Ledger master key used to authorize adds and fences.
    master_key: Vec<u8>,
    /// Whether the ledger is fenced on this bookie.
    fenced: bool,
    /// Explicit LAC override, or `-1` if unset.
    explicit_lac: i64,
}

/// Load every ledger directory under `root/ledgers` into a [`BookieState`].
///
/// Loads index slots without payloads (LocalBookie seek reads).
pub(crate) fn load_ledgers(root: &Path) -> Result<BookieState> {
    let state = BookieState::new();
    let dir = root.join("ledgers");
    if !dir.exists() {
        return Ok(state);
    }
    for ent in fs::read_dir(&dir)? {
        let ent = ent?;
        if !ent.file_type()?.is_dir() {
            continue;
        }
        let name = ent.file_name();
        let id_str = name
            .to_str()
            .ok_or_else(|| Error::Codec("ledger directory name is not utf-8".into()))?;
        let ledger_id: LedgerId = id_str
            .parse()
            .map_err(|_| Error::Codec(format!("bad ledger directory {id_str}")))?;
        state.insert_loaded(ledger_id, load_one(&ent.path(), ledger_id)?);
    }
    Ok(state)
}

/// Persist meta and create empty entries/index headers if needed.
pub(crate) fn persist_meta(root: &Path, ledger_id: LedgerId, led: &LedgerMem) -> Result<()> {
    let dir = ledger_dir(root, ledger_id);
    fs::create_dir_all(&dir)?;
    write_meta(&dir, led)?;
    ensure_entries_header(&dir.join("entries.bin"))?;
    ensure_index_header(&dir.join("index.bin"))?;
    Ok(())
}

/// Open `entries.bin` + `index.bin` handles for hot append / `sync_data`.
struct LedgerFds {
    entries: File,
    index: File,
    entries_path: PathBuf,
    dir: PathBuf,
}

const FD_SHARDS: usize = 32;

/// Process-wide (per bookie) cache of ledger entry/index FDs (sharded).
pub(crate) struct LedgerFdCache {
    shards: Box<[Mutex<HashMap<LedgerId, LedgerFds>>]>,
}

impl LedgerFdCache {
    /// Empty cache.
    pub(crate) fn new() -> Self {
        let shards = (0..FD_SHARDS)
            .map(|_| Mutex::new(HashMap::new()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self { shards }
    }

    fn shard(&self, ledger_id: LedgerId) -> &Mutex<HashMap<LedgerId, LedgerFds>> {
        &self.shards[(ledger_id as usize) % FD_SHARDS]
    }

    /// Append one OLE2 + OLI1 record using a cached (or newly opened) FD pair.
    pub(crate) fn append_entry(
        &self,
        root: &Path,
        ledger_id: LedgerId,
        entry: &Entry,
    ) -> Result<AppendPaths> {
        use std::collections::hash_map::Entry as MapEntry;
        let mut g = self.shard(ledger_id).lock().expect("ledger fd cache");
        let fds = match g.entry(ledger_id) {
            MapEntry::Occupied(e) => e.into_mut(),
            MapEntry::Vacant(e) => e.insert(open_ledger_fds(root, ledger_id)?),
        };
        // Not O_APPEND: seek End before each write (LocalBookie gates per ledger).
        let offset = fds.entries.seek(SeekFrom::End(0))?;
        fds.entries.write_all(&encode_entry_record(entry)?)?;
        fds.index.seek(SeekFrom::End(0))?;
        fds.index
            .write_all(&encode_index_record(entry.entry_id, offset, entry.lac))?;
        Ok(AppendPaths {
            entries: fds.entries_path.clone(),
            offset,
        })
    }

    /// Seek-read one OLE2 record via the cached entries FD (falls back to open).
    pub(crate) fn read_entry_at(
        &self,
        root: &Path,
        ledger_id: LedgerId,
        offset: u64,
    ) -> Result<Entry> {
        let mut g = self.shard(ledger_id).lock().expect("ledger fd cache");
        if let Some(fds) = g.get_mut(&ledger_id) {
            return read_entry_from_file(&mut fds.entries, ledger_id, offset);
        }
        drop(g);
        read_entry_at(root, ledger_id, offset)
    }

    /// `sync_data` every path's entries+index; parent dirs once per unique dir.
    ///
    /// On Linux each ledger's entries+index pair is submitted as one io_uring
    /// fdatasync batch when the ring is available.
    pub(crate) fn sync_entries_batch(&self, entries_paths: &[PathBuf]) -> Result<()> {
        let mut parents = HashSet::new();
        let mut fallback = Vec::new();
        for path in entries_paths {
            let ledger_id = ledger_id_from_entries_path(path)?;
            let mut g = self.shard(ledger_id).lock().expect("ledger fd cache");
            if let Some(fds) = g.get_mut(&ledger_id) {
                crate::durable_io::sync_data_many(&mut [&mut fds.entries, &mut fds.index])?;
                parents.insert(fds.dir.clone());
            } else {
                fallback.push(path.clone());
            }
        }
        for path in &fallback {
            sync_entries_and_index_fallback(path)?;
        }
        for dir in parents {
            File::open(&dir)?.sync_all()?;
        }
        Ok(())
    }

    /// Drop cached FDs when a ledger directory is removed.
    pub(crate) fn invalidate(&self, ledger_id: LedgerId) {
        self.shard(ledger_id)
            .lock()
            .expect("ledger fd cache")
            .remove(&ledger_id);
    }
}

fn read_entry_from_file(f: &mut File, ledger_id: LedgerId, offset: u64) -> Result<Entry> {
    f.seek(SeekFrom::Start(offset))?;
    let mut hdr = [0u8; 20];
    f.read_exact(&mut hdr)?;
    let entry_id = u64::from_le_bytes(hdr[0..8].try_into().unwrap());
    let lac = i64::from_le_bytes(hdr[8..16].try_into().unwrap());
    let n = u32::from_le_bytes(hdr[16..20].try_into().unwrap()) as usize;
    let mut payload = vec![0u8; n];
    f.read_exact(&mut payload)?;
    Ok(Entry::new(ledger_id, entry_id, lac, Bytes::from(payload)))
}

fn open_ledger_fds(root: &Path, ledger_id: LedgerId) -> Result<LedgerFds> {
    let dir = ledger_dir(root, ledger_id);
    fs::create_dir_all(&dir)?;
    let entries_path = dir.join("entries.bin");
    let index_path = dir.join("index.bin");
    ensure_entries_header(&entries_path)?;
    ensure_index_header(&index_path)?;
    // Read+write (not O_APPEND) so we can seek for the OLE2 offset.
    Ok(LedgerFds {
        entries: open_rw(&entries_path)?,
        index: open_rw(&index_path)?,
        entries_path,
        dir,
    })
}

fn open_rw(path: &Path) -> Result<File> {
    Ok(OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?)
}

fn ledger_id_from_entries_path(entries_path: &Path) -> Result<LedgerId> {
    let dir = entries_path
        .parent()
        .ok_or_else(|| Error::InvalidArgument("entries path has no parent".into()))?;
    let name = dir
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| Error::Codec("ledger directory name is not utf-8".into()))?;
    name.parse()
        .map_err(|_| Error::Codec(format!("bad ledger directory {name}")))
}

/// Append one OLE2 entry and OLI1 index record without fsync (uncached; tests).
#[cfg(test)]
pub(crate) fn append_entry_write(
    root: &Path,
    ledger_id: LedgerId,
    entry: &Entry,
) -> Result<AppendPaths> {
    LedgerFdCache::new().append_entry(root, ledger_id, entry)
}

fn sync_entries_and_index_fallback(entries_path: &Path) -> Result<()> {
    {
        let f = OpenOptions::new().write(true).open(entries_path)?;
        f.sync_data()?;
    }
    if let Some(parent) = entries_path.parent() {
        let index = parent.join("index.bin");
        if index.exists() {
            OpenOptions::new().write(true).open(&index)?.sync_data()?;
        }
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}

/// Read one OLE2 entry at `offset` in `entries.bin`.
pub(crate) fn read_entry_at(root: &Path, ledger_id: LedgerId, offset: u64) -> Result<Entry> {
    let path = ledger_dir(root, ledger_id).join("entries.bin");
    let mut f = OpenOptions::new().read(true).open(&path)?;
    read_entry_from_file(&mut f, ledger_id, offset)
}

/// Delete `ledgers/{ledger_id}` if present.
pub(crate) fn remove_ledger_dir(root: &Path, ledger_id: LedgerId) -> Result<()> {
    let dir = ledger_dir(root, ledger_id);
    if dir.exists() {
        fs::remove_dir_all(dir)?;
    }
    Ok(())
}

/// Rebuild every ledger directory from memory (open / replay only).
pub(crate) fn rebuild_ledgers(root: &Path, state: &BookieState) -> Result<()> {
    // Snapshot under shard locks, then rebuild without holding them.
    let mut snapshots = Vec::new();
    state.for_each(|id, led| snapshots.push((id, led.clone())));
    let mut keep = Vec::with_capacity(snapshots.len());
    for (id, led) in &snapshots {
        rebuild_ledger(root, *id, led)?;
        keep.push(*id);
    }
    let dir = root.join("ledgers");
    if !dir.exists() {
        return Ok(());
    }
    for ent in fs::read_dir(&dir)? {
        let ent = ent?;
        if !ent.file_type()?.is_dir() {
            continue;
        }
        let Some(name) = ent.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let Ok(id) = name.parse::<LedgerId>() else {
            continue;
        };
        if !keep.contains(&id) {
            fs::remove_dir_all(ent.path())?;
        }
    }
    Ok(())
}

/// After rebuild, rewrite in-memory slots to offset-only (drop payloads).
pub(crate) fn reload_index_slots(root: &Path, state: &BookieState) -> Result<()> {
    let mut ids = Vec::new();
    state.for_each(|id, _| ids.push(id));
    for id in ids {
        let led = load_one(&ledger_dir(root, id), id)?;
        state.insert_loaded(id, led);
    }
    Ok(())
}

/// Read the journal replay checkpoint offset (`0` if missing).
pub(crate) fn read_checkpoint(root: &Path) -> Result<u64> {
    let path = root.join("journal").join("checkpoint");
    if !path.exists() {
        return Ok(0);
    }
    let bytes = fs::read(path)?;
    if bytes.len() != 8 {
        return Err(Error::Codec("checkpoint file must be 8 bytes".into()));
    }
    Ok(u64::from_le_bytes(bytes.try_into().unwrap()))
}

/// Atomically persist the journal replay checkpoint offset.
pub(crate) fn write_checkpoint(root: &Path, offset: u64) -> Result<()> {
    atomic_write(
        &root.join("journal").join("checkpoint"),
        &offset.to_le_bytes(),
    )
}

/// Rewrite one ledger directory from memory, streaming OLE2 bytes from disk when
/// a slot is offset-only (open / replay — no full payload hydrate).
fn rebuild_ledger(root: &Path, ledger_id: LedgerId, led: &LedgerMem) -> Result<()> {
    let dir = ledger_dir(root, ledger_id);
    fs::create_dir_all(&dir)?;
    write_meta(&dir, led)?;

    let old_entries_path = dir.join("entries.bin");
    let old_buf = if old_entries_path.exists() {
        Some(read_entries_complete(ledger_id, &old_entries_path)?)
    } else {
        None
    };

    let mut entries_buf = Vec::new();
    entries_buf.extend_from_slice(ENTRIES_MAGIC);
    let mut index_buf = Vec::new();
    index_buf.extend_from_slice(INDEX_MAGIC);
    for (entry_id, slot) in &led.entries {
        let offset = entries_buf.len() as u64;
        if let Some(entry) = slot.to_entry(ledger_id, *entry_id) {
            entries_buf.extend_from_slice(&encode_entry_record(&entry)?);
            index_buf.extend_from_slice(&encode_index_record(*entry_id, offset, entry.lac));
        } else {
            let src_off = slot.require_offset(ledger_id, *entry_id)? as usize;
            let old = old_buf.as_ref().ok_or_else(|| {
                Error::InvalidArgument(format!(
                    "ledger {ledger_id} entry {entry_id}: offset-only slot but no entries.bin"
                ))
            })?;
            let record = slice_ole2_record(ledger_id, *entry_id, old, src_off)?;
            let lac = i64::from_le_bytes(record[8..16].try_into().unwrap());
            entries_buf.extend_from_slice(record);
            index_buf.extend_from_slice(&encode_index_record(*entry_id, offset, lac));
        }
    }
    atomic_write(&dir.join("entries.bin"), &entries_buf)?;
    atomic_write(&dir.join("index.bin"), &index_buf)?;
    Ok(())
}

/// One complete OLE2 record starting at `src_off` inside a torn-free entries buffer.
fn slice_ole2_record<'a>(
    ledger_id: LedgerId,
    entry_id: EntryId,
    buf: &'a [u8],
    src_off: usize,
) -> Result<&'a [u8]> {
    if src_off + 20 > buf.len() {
        return Err(Error::Codec(format!(
            "ledger {ledger_id} entry {entry_id}: OLE2 header past EOF"
        )));
    }
    let n = u32::from_le_bytes(buf[src_off + 16..src_off + 20].try_into().unwrap()) as usize;
    let end = src_off + 20 + n;
    if end > buf.len() {
        return Err(Error::Codec(format!(
            "ledger {ledger_id} entry {entry_id}: OLE2 payload past EOF"
        )));
    }
    let got_id = u64::from_le_bytes(buf[src_off..src_off + 8].try_into().unwrap());
    if got_id != entry_id {
        return Err(Error::Codec(format!(
            "ledger {ledger_id}: entries.bin@{src_off} has entry {got_id}, expected {entry_id}"
        )));
    }
    Ok(&buf[src_off..end])
}

/// Atomically write `meta.json` for `led`.
fn write_meta(dir: &Path, led: &LedgerMem) -> Result<()> {
    let meta = DiskMeta {
        master_key: led.master_key.clone(),
        fenced: led.fenced,
        explicit_lac: led.explicit_lac,
    };
    let raw = serde_json::to_vec_pretty(&meta).map_err(|e| Error::Codec(e.to_string()))?;
    atomic_write(&dir.join("meta.json"), &raw)
}

/// Ensure `entries.bin` exists with the `OLE2` magic header.
fn ensure_entries_header(path: &Path) -> Result<()> {
    ensure_magic_header(path, ENTRIES_MAGIC)
}

/// Ensure `index.bin` exists with the `OLI1` magic header.
fn ensure_index_header(path: &Path) -> Result<()> {
    ensure_magic_header(path, INDEX_MAGIC)
}

fn ensure_magic_header(path: &Path, magic: &[u8; 4]) -> Result<()> {
    if path.exists() {
        let len = fs::metadata(path)?.len();
        if len == 0 {
            let mut f = OpenOptions::new().write(true).open(path)?;
            f.write_all(magic)?;
            f.sync_all()?;
        }
        return Ok(());
    }
    let mut f = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)?;
    f.write_all(magic)?;
    f.sync_all()?;
    Ok(())
}

/// Load one ledger: prefer OLI1 index (offset-only slots); rebuild index if missing.
fn load_one(dir: &Path, ledger_id: LedgerId) -> Result<LedgerMem> {
    let raw = fs::read_to_string(dir.join("meta.json"))?;
    let meta: DiskMeta = serde_json::from_str(&raw).map_err(|e| Error::Codec(e.to_string()))?;
    let entries_path = dir.join("entries.bin");
    let index_path = dir.join("index.bin");

    let entries = if !entries_path.exists() {
        BTreeMap::new()
    } else {
        // Always truncate a torn OLE2 tail before trusting offsets.
        let entries_buf = read_entries_complete(ledger_id, &entries_path)?;
        match load_index_file(&index_path) {
            Ok(slots) => slots,
            Err(_) => {
                // Missing/corrupt index: rebuild from the complete entries buffer.
                let (slots, index_bytes) = index_from_entries_buf(ledger_id, &entries_buf)?;
                atomic_write(&index_path, &index_bytes)?;
                slots
            }
        }
    };

    Ok(LedgerMem {
        master_key: meta.master_key,
        fenced: meta.fenced,
        explicit_lac: meta.explicit_lac,
        entries,
    })
}

/// Load OLI1 index into offset-only slots (last record per entry_id wins).
fn load_index_file(path: &Path) -> Result<BTreeMap<EntryId, EntrySlot>> {
    if !path.exists() {
        return Err(Error::Codec("index.bin missing".into()));
    }
    let buf = fs::read(path)?;
    if buf.len() < 4 || &buf[..4] != INDEX_MAGIC {
        return Err(Error::Codec("index.bin magic".into()));
    }
    if (buf.len() - 4) % INDEX_REC_LEN != 0 {
        return Err(Error::Codec("index.bin torn or corrupt".into()));
    }
    let mut out = BTreeMap::new();
    let mut i = 4;
    while i + INDEX_REC_LEN <= buf.len() {
        let entry_id = u64::from_le_bytes(buf[i..i + 8].try_into().unwrap());
        let offset = u64::from_le_bytes(buf[i + 8..i + 16].try_into().unwrap());
        let lac = i64::from_le_bytes(buf[i + 16..i + 24].try_into().unwrap());
        i += INDEX_REC_LEN;
        out.insert(entry_id, EntrySlot::with_offset(lac, offset));
    }
    Ok(out)
}

/// Read `entries.bin`, truncate a torn tail if present, return the complete buffer.
fn read_entries_complete(ledger_id: LedgerId, path: &Path) -> Result<Vec<u8>> {
    let mut buf = fs::read(path)?;
    let scanned = scan_entries(ledger_id, &buf)?;
    if scanned.torn_tail {
        let f = OpenOptions::new().write(true).open(path)?;
        f.set_len(scanned.good_len)?;
        f.sync_all()?;
        buf.truncate(scanned.good_len as usize);
    }
    Ok(buf)
}

/// Build offset slots + a fresh `index.bin` buffer from a complete OLE2 file.
///
/// `buf` must already be torn-tail free ([`read_entries_complete`]).
fn index_from_entries_buf(
    ledger_id: LedgerId,
    buf: &[u8],
) -> Result<(BTreeMap<EntryId, EntrySlot>, Vec<u8>)> {
    if buf.len() < 4 || &buf[..4] != ENTRIES_MAGIC {
        return Err(Error::Codec(format!(
            "ledger {ledger_id} entries.bin magic"
        )));
    }
    let mut slots = BTreeMap::new();
    let mut index_buf = Vec::with_capacity(4 + ((buf.len() - 4) / 20) * INDEX_REC_LEN);
    index_buf.extend_from_slice(INDEX_MAGIC);
    let mut i = 4usize;
    while i < buf.len() {
        if buf.len() - i < 20 {
            return Err(Error::Codec(format!("ledger {ledger_id} torn entries.bin")));
        }
        let offset = i as u64;
        let entry_id = u64::from_le_bytes(buf[i..i + 8].try_into().unwrap());
        let lac = i64::from_le_bytes(buf[i + 8..i + 16].try_into().unwrap());
        let n = u32::from_le_bytes(buf[i + 16..i + 20].try_into().unwrap()) as usize;
        i += 20;
        if buf.len() - i < n {
            return Err(Error::Codec(format!(
                "ledger {ledger_id} torn entry payload"
            )));
        }
        i += n;
        slots.insert(entry_id, EntrySlot::with_offset(lac, offset));
        index_buf.extend_from_slice(&encode_index_record(entry_id, offset, lac));
    }
    Ok((slots, index_buf))
}

/// Result of scanning `entries.bin` for complete records.
struct EntriesScan {
    /// Byte length of complete records (including magic).
    good_len: u64,
    /// `true` when a partial record trails `good_len`.
    torn_tail: bool,
}

/// Scan for complete OLE2 records; bad magic is a hard error.
fn scan_entries(ledger_id: LedgerId, buf: &[u8]) -> Result<EntriesScan> {
    if buf.is_empty() {
        return Ok(EntriesScan {
            good_len: 0,
            torn_tail: false,
        });
    }
    if buf.len() < 4 {
        return Ok(EntriesScan {
            good_len: 0,
            torn_tail: true,
        });
    }
    if &buf[..4] != ENTRIES_MAGIC {
        return Err(Error::Codec(format!(
            "ledger {ledger_id} entries.bin magic"
        )));
    }
    let mut i = 4usize;
    let mut good = 4usize;
    while i < buf.len() {
        if buf.len() - i < 20 {
            return Ok(EntriesScan {
                good_len: good as u64,
                torn_tail: true,
            });
        }
        let n = u32::from_le_bytes(buf[i + 16..i + 20].try_into().unwrap()) as usize;
        if buf.len() - (i + 20) < n {
            return Ok(EntriesScan {
                good_len: good as u64,
                torn_tail: true,
            });
        }
        i += 20 + n;
        good = i;
    }
    Ok(EntriesScan {
        good_len: good as u64,
        torn_tail: false,
    })
}

/// Encode one entry record (`entry_id` + `lac` + len + payload).
fn encode_entry_record(entry: &Entry) -> Result<Vec<u8>> {
    let n = u32::try_from(entry.payload.len())
        .map_err(|_| Error::InvalidArgument("entry too large".into()))?;
    let mut buf = Vec::with_capacity(20 + entry.payload.len());
    buf.extend_from_slice(&entry.entry_id.to_le_bytes());
    buf.extend_from_slice(&entry.lac.to_le_bytes());
    buf.extend_from_slice(&n.to_le_bytes());
    buf.extend_from_slice(&entry.payload);
    Ok(buf)
}

fn encode_index_record(entry_id: EntryId, offset: u64, lac: i64) -> [u8; INDEX_REC_LEN] {
    let mut buf = [0u8; INDEX_REC_LEN];
    buf[0..8].copy_from_slice(&entry_id.to_le_bytes());
    buf[8..16].copy_from_slice(&offset.to_le_bytes());
    buf[16..24].copy_from_slice(&lac.to_le_bytes());
    buf
}

/// Path of `root/ledgers/{ledger_id}`.
fn ledger_dir(root: &Path, ledger_id: LedgerId) -> PathBuf {
    root.join("ledgers").join(ledger_id.to_string())
}

/// Write via temp file + rename, then fsync the parent directory.
fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    if let Some(parent) = path.parent() {
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bookie_state::LedgerMem;
    use tempfile::tempdir;

    fn empty_led(key: &[u8]) -> LedgerMem {
        LedgerMem {
            master_key: key.to_vec(),
            fenced: false,
            explicit_lac: -1,
            entries: BTreeMap::new(),
        }
    }

    #[test]
    fn index_grows_and_load_keeps_offsets() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        let key = b"k";
        persist_meta(root, 1, &empty_led(key)).unwrap();
        let e0 = Entry::new(1, 0, -1, Bytes::from_static(b"a"));
        let e1 = Entry::new(1, 1, 0, Bytes::from_static(b"bb"));
        let p0 = append_entry_write(root, 1, &e0).unwrap();
        let p1 = append_entry_write(root, 1, &e1).unwrap();
        assert!(p1.offset > p0.offset);

        let index_path = ledger_dir(root, 1).join("index.bin");
        let index_len = fs::metadata(&index_path).unwrap().len();
        // magic 4 + 2 * 24
        assert_eq!(index_len, 4 + 2 * INDEX_REC_LEN as u64);

        let state = load_ledgers(root).unwrap();
        let led = state.get_cloned(1).unwrap();
        assert_eq!(led.entries.len(), 2);
        assert!(led.entries[&0].payload.is_none());
        assert_eq!(led.entries[&0].offset, Some(p0.offset));
        assert_eq!(led.entries[&1].offset, Some(p1.offset));
        assert_eq!(
            read_entry_at(root, 1, p0.offset).unwrap().payload.as_ref(),
            b"a"
        );
        assert_eq!(
            read_entry_at(root, 1, p1.offset).unwrap().payload.as_ref(),
            b"bb"
        );
    }

    #[test]
    fn missing_index_rebuilds_from_entries() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        persist_meta(root, 2, &empty_led(b"k")).unwrap();
        let e = Entry::new(2, 0, -1, Bytes::from_static(b"x"));
        let paths = append_entry_write(root, 2, &e).unwrap();
        let index_path = ledger_dir(root, 2).join("index.bin");
        fs::remove_file(&index_path).unwrap();
        assert!(!index_path.exists());

        let state = load_ledgers(root).unwrap();
        let led = state.get_cloned(2).unwrap();
        let slot = &led.entries[&0];
        assert_eq!(slot.offset, Some(paths.offset));
        assert!(index_path.exists());
        assert_eq!(
            read_entry_at(root, 2, slot.offset.unwrap())
                .unwrap()
                .payload
                .as_ref(),
            b"x"
        );
    }

    #[test]
    fn idempotent_entry_id_last_index_record_wins() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        persist_meta(root, 3, &empty_led(b"k")).unwrap();
        let first = Entry::new(3, 0, -1, Bytes::from_static(b"old"));
        let second = Entry::new(3, 0, 0, Bytes::from_static(b"new"));
        let _ = append_entry_write(root, 3, &first).unwrap();
        let p1 = append_entry_write(root, 3, &second).unwrap();

        let state = load_ledgers(root).unwrap();
        let led = state.get_cloned(3).unwrap();
        let slot = &led.entries[&0];
        assert_eq!(slot.lac, 0);
        assert_eq!(slot.offset, Some(p1.offset));
        assert_eq!(
            read_entry_at(root, 3, p1.offset).unwrap().payload.as_ref(),
            b"new"
        );
    }

    #[test]
    fn fd_cache_append_and_read_reuse() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        persist_meta(root, 4, &empty_led(b"k")).unwrap();
        let cache = LedgerFdCache::new();
        let e = Entry::new(4, 0, -1, Bytes::from_static(b"cached"));
        let paths = cache.append_entry(root, 4, &e).unwrap();
        let got = cache.read_entry_at(root, 4, paths.offset).unwrap();
        assert_eq!(got.payload.as_ref(), b"cached");
        cache.sync_entries_batch(&[paths.entries]).unwrap();
        cache.invalidate(4);
        let again = cache.read_entry_at(root, 4, paths.offset).unwrap();
        assert_eq!(again.payload.as_ref(), b"cached");
    }
}
