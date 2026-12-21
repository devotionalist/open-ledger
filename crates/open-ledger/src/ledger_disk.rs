//! On-disk ledger directory layout and file I/O.
//!
//! `meta.json` is small and rewritten on create / fence / explicit LAC.
//! `entries.bin` is an **append-only** entry log (OLE2). Hot-path adds never
//! rewrite the whole file. The same `entryId` may appear more than once (LAC
//! update); load keeps the last complete record. A torn tail is truncated.
//!
//! `index.bin` is a BookKeeper-style **OLI1** index: `entryId → offset` (+ lac).
//! LocalBookie reads with positioned I/O; MemoryBookie does not use the index.
//!
//! After journal replay on open, `rebuild_ledgers` may rewrite `entries.bin`
//! and `index.bin` once so files match memory. That path is recovery, not the
//! write path.
//!
//! Hot appends keep a process-wide LRU of open FDs in [`LedgerFdCache`]
//! (default 1024 ledgers; `0` = unbounded) and force with `sync_data`
//! (`fdatasync`, Linux io_uring batch when available); parent directories are
//! synced once per force batch. Open scans `entries.bin` without holding the
//! whole file in RAM. Reads clone a cached pair and use positioned I/O so the
//! shard lock is not held across the payload transfer.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::bookie_state::{BookieState, EntrySlot, LedgerMem};
use crate::error::{Error, Result};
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
/// Loads index slots without payloads (LocalBookie positioned reads).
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
    persist_meta_layout(root, ledger_id, led, true, true)
}

/// Persist `meta.json` and optional `entries.bin` / `index.bin` headers.
pub(crate) fn persist_meta_layout(
    root: &Path,
    ledger_id: LedgerId,
    led: &LedgerMem,
    entries: bool,
    index: bool,
) -> Result<()> {
    let dir = ledger_dir(root, ledger_id);
    fs::create_dir_all(&dir)?;
    write_meta(&dir, led)?;
    if entries {
        ensure_entries_header(&dir.join("entries.bin"))?;
    }
    if index {
        ensure_index_header(&dir.join("index.bin"))?;
    }
    Ok(())
}

/// Load `meta.json` for one ledger directory.
pub(crate) fn load_ledger_meta(dir: &Path) -> Result<LedgerMem> {
    let raw = fs::read_to_string(dir.join("meta.json"))?;
    let meta: DiskMeta = serde_json::from_str(&raw).map_err(|e| Error::Codec(e.to_string()))?;
    Ok(LedgerMem {
        master_key: meta.master_key,
        fenced: meta.fenced,
        explicit_lac: meta.explicit_lac,
        entries: BTreeMap::new(),
    })
}

/// Path of `root/ledgers/{ledger_id}` (crate-visible for other storage modes).
pub(crate) fn ledger_dir_path(root: &Path, ledger_id: LedgerId) -> PathBuf {
    ledger_dir(root, ledger_id)
}

/// Open `entries.bin` + `index.bin` handles for hot append / `sync_data`.
struct LedgerFds {
    entries: File,
    index: File,
    entries_path: PathBuf,
    dir: PathBuf,
}

const FD_SHARDS: usize = 32;

/// Default cap on ledgers whose `entries.bin` + `index.bin` FDs stay open.
pub const DEFAULT_LEDGER_FD_CACHE_MAX: usize = 1024;

/// One shard of cached ledger FDs plus LRU order (oldest at the front).
struct FdShard {
    map: HashMap<LedgerId, LedgerFds>,
    lru: VecDeque<LedgerId>,
}

impl FdShard {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            lru: VecDeque::new(),
        }
    }

    /// Move `ledger_id` to the most-recently-used end.
    fn touch(&mut self, ledger_id: LedgerId) {
        self.lru.retain(|&id| id != ledger_id);
        self.lru.push_back(ledger_id);
    }

    /// Drop a cached pair. Returns `true` when the pair was present.
    fn remove(&mut self, ledger_id: LedgerId) -> bool {
        if self.map.remove(&ledger_id).is_some() {
            self.lru.retain(|&id| id != ledger_id);
            true
        } else {
            false
        }
    }

    /// Close the least-recently-used pair on this shard, if any.
    fn evict_lru(&mut self) -> bool {
        while let Some(victim) = self.lru.pop_front() {
            if self.map.remove(&victim).is_some() {
                return true;
            }
        }
        false
    }
}

/// Process-wide (per bookie) cache of ledger entry/index FDs (sharded locks, global LRU cap).
///
/// Each cached ledger holds two FDs. When `max_ledgers` pairs are open, inserting
/// another closes one least-recently-used pair; the next append or read reopens it.
/// Force of an evicted pair opens, `sync_data`s, and closes without recaching.
/// `max_ledgers == 0` keeps every opened pair.
pub(crate) struct LedgerFdCache {
    shards: Box<[Mutex<FdShard>]>,
    /// Process-wide cap, or `None` when unbounded.
    max_ledgers: Option<usize>,
    /// Open pairs plus in-flight reservations for a new open.
    cached: AtomicUsize,
    steal_cursor: AtomicUsize,
}

impl LedgerFdCache {
    /// Empty cache that keeps at most `max_ledgers` open FD pairs (`0` = unbounded).
    pub(crate) fn with_max(max_ledgers: usize) -> Self {
        let shards = (0..FD_SHARDS)
            .map(|_| Mutex::new(FdShard::new()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            shards,
            max_ledgers: (max_ledgers != 0).then_some(max_ledgers),
            cached: AtomicUsize::new(0),
            steal_cursor: AtomicUsize::new(0),
        }
    }

    fn shard_idx(ledger_id: LedgerId) -> usize {
        (ledger_id as usize) % FD_SHARDS
    }

    /// How many ledgers currently hold a cached FD pair (includes in-flight opens).
    pub(crate) fn cached_ledgers(&self) -> usize {
        self.cached.load(Ordering::Relaxed)
    }

    /// Reserve one cache slot, or `false` when the process-wide cap is full.
    fn try_reserve(&self) -> bool {
        let Some(max) = self.max_ledgers else {
            self.cached.fetch_add(1, Ordering::Relaxed);
            return true;
        };
        loop {
            let n = self.cached.load(Ordering::Relaxed);
            if n >= max {
                return false;
            }
            if self
                .cached
                .compare_exchange_weak(n, n + 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
        }
    }

    fn release_slot(&self) {
        self.cached.fetch_sub(1, Ordering::Relaxed);
    }

    /// Close one cached pair on any shard so a new open can reserve a slot.
    fn evict_one_any(&self) -> bool {
        let start = self.steal_cursor.fetch_add(1, Ordering::Relaxed);
        for i in 0..FD_SHARDS {
            let idx = (start + i) % FD_SHARDS;
            let mut g = self.shards[idx].lock().expect("ledger fd cache");
            if g.evict_lru() {
                self.release_slot();
                return true;
            }
        }
        false
    }

    /// Lock `ledger_id`'s shard with its FD pair cached (opening / evicting as needed).
    fn acquire(&self, root: &Path, ledger_id: LedgerId) -> Result<MutexGuard<'_, FdShard>> {
        let idx = Self::shard_idx(ledger_id);
        loop {
            let mut g = self.shards[idx].lock().expect("ledger fd cache");
            if g.map.contains_key(&ledger_id) {
                g.touch(ledger_id);
                return Ok(g);
            }
            if self.try_reserve() {
                match open_ledger_fds(root, ledger_id) {
                    Ok(fds) => {
                        g.map.insert(ledger_id, fds);
                        g.touch(ledger_id);
                        return Ok(g);
                    }
                    Err(e) => {
                        self.release_slot();
                        return Err(e);
                    }
                }
            }
            if g.evict_lru() {
                self.release_slot();
                continue;
            }
            drop(g);
            if !self.evict_one_any() {
                std::thread::yield_now();
            }
        }
    }

    /// Append one OLE2 + OLI1 record using a cached (or newly opened) FD pair.
    pub(crate) fn append_entry(
        &self,
        root: &Path,
        ledger_id: LedgerId,
        entry: &Entry,
    ) -> Result<AppendPaths> {
        let mut g = self.acquire(root, ledger_id)?;
        let fds = g.map.get_mut(&ledger_id).expect("cached ledger fds");
        // Not O_APPEND: seek End before each write (LocalBookie gates per ledger).
        let offset =
            crate::durable_io::append_bytes(&mut fds.entries, &encode_entry_record(entry)?)?;
        crate::durable_io::append_bytes(
            &mut fds.index,
            &encode_index_record(entry.entry_id, offset, entry.lac),
        )?;
        Ok(AppendPaths {
            entries: fds.entries_path.clone(),
            offset,
        })
    }

    /// Positioned-read one OLE2 record, caching the FD pair (LRU) on a miss.
    pub(crate) fn read_entry_at(
        &self,
        root: &Path,
        ledger_id: LedgerId,
        offset: u64,
    ) -> Result<Entry> {
        let file = {
            let g = self.acquire(root, ledger_id)?;
            g.map
                .get(&ledger_id)
                .expect("cached ledger fds")
                .entries
                .try_clone()?
        };
        read_entry_from_file(&file, ledger_id, offset)
    }

    /// `sync_data` every path's entries+index; parent dirs once per unique dir.
    ///
    /// Cached FDs are cloned and shard locks dropped before the io_uring /
    /// `fdatasync` batch. Evicted pairs open, sync, and close without recaching.
    pub(crate) fn sync_entries_batch(&self, entries_paths: &[PathBuf]) -> Result<()> {
        let mut parents = HashSet::new();
        let mut cached = Vec::new();
        let mut fallback = Vec::new();
        for path in entries_paths {
            let ledger_id = ledger_id_from_entries_path(path)?;
            let mut g = self.shards[Self::shard_idx(ledger_id)]
                .lock()
                .expect("ledger fd cache");
            if let Some(fds) = g.map.get(&ledger_id) {
                cached.push(fds.entries.try_clone()?);
                cached.push(fds.index.try_clone()?);
                parents.insert(fds.dir.clone());
                g.touch(ledger_id);
            } else {
                fallback.push(path.clone());
            }
        }
        let cached_refs: Vec<&File> = cached.iter().collect();
        crate::durable_io::sync_data_many(&cached_refs)?;
        let mut fallback_files = Vec::new();
        for path in &fallback {
            let (entries, index, dir) = open_fallback_sync_files(path)?;
            fallback_files.push(entries);
            if let Some(index) = index {
                fallback_files.push(index);
            }
            parents.insert(dir);
        }
        let fallback_refs: Vec<&File> = fallback_files.iter().collect();
        crate::durable_io::sync_data_many(&fallback_refs)?;
        for dir in parents {
            File::open(&dir)?.sync_all()?;
        }
        Ok(())
    }

    /// Drop cached FDs when a ledger directory is removed.
    pub(crate) fn invalidate(&self, ledger_id: LedgerId) {
        let mut g = self.shards[Self::shard_idx(ledger_id)]
            .lock()
            .expect("ledger fd cache");
        if g.remove(ledger_id) {
            self.release_slot();
        }
    }
}

fn read_entry_from_file(f: &File, ledger_id: LedgerId, offset: u64) -> Result<Entry> {
    let mut hdr = [0u8; 20];
    crate::durable_io::read_exact_at(f, offset, &mut hdr)?;
    let (entry_id, lac, n) = decode_ole2_header(&hdr);
    let mut payload = vec![0u8; n];
    crate::durable_io::read_exact_at(f, offset + 20, &mut payload)?;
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
    Ok(crate::durable_io::open_rw_data(path, true)?)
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

/// Append one OLE2 entry and OLI1 index record without fsync (tests: one-shot cache).
#[cfg(test)]
pub(crate) fn append_entry_write(
    root: &Path,
    ledger_id: LedgerId,
    entry: &Entry,
) -> Result<AppendPaths> {
    LedgerFdCache::with_max(DEFAULT_LEDGER_FD_CACHE_MAX).append_entry(root, ledger_id, entry)
}

/// Open write FDs for an evicted ledger so force can `sync_data` without recaching.
fn open_fallback_sync_files(entries_path: &Path) -> Result<(File, Option<File>, PathBuf)> {
    let parent = entries_path
        .parent()
        .ok_or_else(|| Error::InvalidArgument("entries path has no parent".into()))?
        .to_path_buf();
    let entries = OpenOptions::new().write(true).open(entries_path)?;
    let index_path = parent.join("index.bin");
    let index = if index_path.exists() {
        Some(OpenOptions::new().write(true).open(&index_path)?)
    } else {
        None
    };
    Ok((entries, index, parent))
}

/// Read one OLE2 entry at `offset` in `entries.bin`.
#[cfg(test)]
pub(crate) fn read_entry_at(root: &Path, ledger_id: LedgerId, offset: u64) -> Result<Entry> {
    let path = ledger_dir(root, ledger_id).join("entries.bin");
    let f = OpenOptions::new().read(true).open(&path)?;
    read_entry_from_file(&f, ledger_id, offset)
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
    let mut old_file = if old_entries_path.exists() {
        Some(File::open(&old_entries_path)?)
    } else {
        None
    };

    let entries_tmp = dir.join("entries.tmp");
    let index_tmp = dir.join("index.tmp");
    {
        let mut entries_out = trunc_buf_writer(&entries_tmp)?;
        let mut index_out = trunc_buf_writer(&index_tmp)?;
        entries_out.write_all(ENTRIES_MAGIC)?;
        index_out.write_all(INDEX_MAGIC)?;
        let mut offset = 4u64;
        for (entry_id, slot) in &led.entries {
            let (record, lac) = if let Some(entry) = slot.to_entry(ledger_id, *entry_id) {
                (encode_entry_record(&entry)?, entry.lac)
            } else {
                let src_off = slot.require_offset(ledger_id, *entry_id)?;
                let old = old_file.as_mut().ok_or_else(|| {
                    Error::InvalidArgument(format!(
                        "ledger {ledger_id} entry {entry_id}: offset-only slot but no entries.bin"
                    ))
                })?;
                let record = read_ole2_record(old, ledger_id, *entry_id, src_off)?;
                let lac = i64::from_le_bytes(record[8..16].try_into().unwrap());
                (record, lac)
            };
            entries_out.write_all(&record)?;
            index_out.write_all(&encode_index_record(*entry_id, offset, lac))?;
            offset += record.len() as u64;
        }
        entries_out.flush()?;
        index_out.flush()?;
        entries_out.get_ref().sync_all()?;
        index_out.get_ref().sync_all()?;
    }
    finish_atomic_rename(&entries_tmp, &dir.join("entries.bin"))?;
    finish_atomic_rename(&index_tmp, &dir.join("index.bin"))?;
    Ok(())
}

/// One complete OLE2 record starting at `src_off` in `entries.bin`.
fn read_ole2_record(
    f: &mut File,
    ledger_id: LedgerId,
    entry_id: EntryId,
    src_off: u64,
) -> Result<Vec<u8>> {
    f.seek(SeekFrom::Start(src_off))?;
    let mut hdr = [0u8; 20];
    f.read_exact(&mut hdr).map_err(|_| {
        Error::Codec(format!(
            "ledger {ledger_id} entry {entry_id}: OLE2 header past EOF"
        ))
    })?;
    let (got_id, _, n) = decode_ole2_header(&hdr);
    let mut record = vec![0u8; 20 + n];
    record[..20].copy_from_slice(&hdr);
    f.read_exact(&mut record[20..]).map_err(|_| {
        Error::Codec(format!(
            "ledger {ledger_id} entry {entry_id}: OLE2 payload past EOF"
        ))
    })?;
    if got_id != entry_id {
        return Err(Error::Codec(format!(
            "ledger {ledger_id}: entries.bin@{src_off} has entry {got_id}, expected {entry_id}"
        )));
    }
    Ok(record)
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
            let f = crate::durable_io::open_rw_data(path, false)?;
            crate::durable_io::write_all_at(&f, 0, magic)?;
            f.sync_all()?;
        }
        return Ok(());
    }
    let f = crate::durable_io::create_rw_data(path, false)?;
    crate::durable_io::write_all_at(&f, 0, magic)?;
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
        truncate_torn_entries(ledger_id, &entries_path)?;
        match load_index_file(&index_path) {
            Ok(slots) => slots,
            Err(_) => {
                // Missing/corrupt index: rebuild by scanning complete OLE2 records.
                let (slots, index_bytes) = index_from_entries_file(ledger_id, &entries_path)?;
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
    let len = fs::metadata(path)?.len();
    if len < 4 {
        return Err(Error::Codec("index.bin magic".into()));
    }
    if (len - 4) % INDEX_REC_LEN as u64 != 0 {
        let raw = fs::read(path)?;
        let body = raw.len().saturating_sub(4);
        let nrec = body / INDEX_REC_LEN;
        let used = 4 + nrec * INDEX_REC_LEN;
        if used >= raw.len() || !crate::durable_io::is_align_pad(&raw[used..]) {
            return Err(Error::Codec("index.bin torn or corrupt".into()));
        }
        let f = OpenOptions::new().write(true).open(path)?;
        f.set_len(used as u64)?;
        f.sync_all()?;
        return load_index_file(path);
    }
    let mut f = BufReader::new(File::open(path)?);
    let mut magic = [0u8; 4];
    f.read_exact(&mut magic)?;
    if &magic != INDEX_MAGIC {
        return Err(Error::Codec("index.bin magic".into()));
    }
    let nrec = (len - 4) / INDEX_REC_LEN as u64;
    let mut out = BTreeMap::new();
    let mut rec = [0u8; INDEX_REC_LEN];
    for _ in 0..nrec {
        f.read_exact(&mut rec)?;
        let entry_id = u64::from_le_bytes(rec[0..8].try_into().unwrap());
        let offset = u64::from_le_bytes(rec[8..16].try_into().unwrap());
        let lac = i64::from_le_bytes(rec[16..24].try_into().unwrap());
        out.insert(entry_id, EntrySlot::with_offset(lac, offset));
    }
    Ok(out)
}

/// Whether bytes from `offset` to `len` are only aligned-write crash padding.
fn remain_is_align_pad(f: &mut File, offset: u64, len: u64) -> Result<bool> {
    if offset >= len {
        return Ok(false);
    }
    let mut first = [0u8; 1];
    f.read_exact(&mut first)?;
    if first[0] != crate::durable_io::ALIGN_PAD_BYTE {
        f.seek(SeekFrom::Start(offset))?;
        return Ok(false);
    }
    let remain = (len - offset) as usize;
    let mut tail = vec![0u8; remain];
    tail[0] = first[0];
    if remain > 1 {
        f.read_exact(&mut tail[1..])?;
    }
    let pad = crate::durable_io::is_align_pad(&tail);
    f.seek(SeekFrom::Start(offset))?;
    Ok(pad)
}

/// Scan `entries.bin` and truncate a torn OLE2 tail if present.
fn truncate_torn_entries(ledger_id: LedgerId, path: &Path) -> Result<()> {
    let scanned = walk_entries_file(ledger_id, path, TornTail::Truncate, |_, _, _| Ok(()))?;
    if scanned.torn_tail {
        let f = OpenOptions::new().write(true).open(path)?;
        f.set_len(scanned.good_len)?;
        f.sync_all()?;
    }
    Ok(())
}

/// Build offset slots + a fresh `index.bin` buffer from a complete OLE2 file.
///
/// `path` must already be torn-tail free ([`truncate_torn_entries`]).
fn index_from_entries_file(
    ledger_id: LedgerId,
    path: &Path,
) -> Result<(BTreeMap<EntryId, EntrySlot>, Vec<u8>)> {
    let mut slots = BTreeMap::new();
    let mut index_buf = Vec::new();
    index_buf.extend_from_slice(INDEX_MAGIC);
    walk_entries_file(ledger_id, path, TornTail::Error, |entry_id, offset, lac| {
        slots.insert(entry_id, EntrySlot::with_offset(lac, offset));
        index_buf.extend_from_slice(&encode_index_record(entry_id, offset, lac));
        Ok(())
    })?;
    Ok((slots, index_buf))
}

/// Result of scanning `entries.bin` for complete records.
struct EntriesScan {
    /// Byte length of complete records (including magic).
    good_len: u64,
    /// `true` when a partial record trails `good_len`.
    torn_tail: bool,
}

/// How a sequential OLE2 walk treats a torn tail.
#[derive(Clone, Copy)]
enum TornTail {
    /// Open scan: stop and report `good_len`.
    Truncate,
    /// Index rebuild: a torn record is a codec error.
    Error,
}

/// Stream complete OLE2 records without loading the whole file.
///
/// Bad magic is always a hard error. Payload bytes are skipped, not buffered.
fn walk_entries_file(
    ledger_id: LedgerId,
    path: &Path,
    torn: TornTail,
    mut on_record: impl FnMut(EntryId, u64, i64) -> Result<()>,
) -> Result<EntriesScan> {
    let len = fs::metadata(path)?.len();
    if len < 4 {
        return match (torn, len) {
            (TornTail::Truncate, 0) => Ok(EntriesScan {
                good_len: 0,
                torn_tail: false,
            }),
            (TornTail::Truncate, _) => Ok(EntriesScan {
                good_len: 0,
                torn_tail: true,
            }),
            (TornTail::Error, _) => Err(Error::Codec(format!(
                "ledger {ledger_id} entries.bin magic"
            ))),
        };
    }
    let mut f = File::open(path)?;
    let mut magic = [0u8; 4];
    f.read_exact(&mut magic)?;
    if &magic != ENTRIES_MAGIC {
        return Err(Error::Codec(format!(
            "ledger {ledger_id} entries.bin magic"
        )));
    }
    let mut offset = 4u64;
    let mut hdr = [0u8; 20];
    while offset < len {
        if remain_is_align_pad(&mut f, offset, len)? {
            return Ok(EntriesScan {
                good_len: offset,
                torn_tail: true,
            });
        }
        if len - offset < 20 {
            return match torn {
                TornTail::Truncate => Ok(EntriesScan {
                    good_len: offset,
                    torn_tail: true,
                }),
                TornTail::Error => {
                    Err(Error::Codec(format!("ledger {ledger_id} torn entries.bin")))
                }
            };
        }
        f.read_exact(&mut hdr)?;
        let (entry_id, lac, n) = decode_ole2_header(&hdr);
        let n = n as u64;
        if len - (offset + 20) < n {
            return match torn {
                TornTail::Truncate => Ok(EntriesScan {
                    good_len: offset,
                    torn_tail: true,
                }),
                TornTail::Error => Err(Error::Codec(format!(
                    "ledger {ledger_id} torn entry payload"
                ))),
            };
        }
        on_record(entry_id, offset, lac)?;
        f.seek(SeekFrom::Current(n as i64))?;
        offset += 20 + n;
    }
    Ok(EntriesScan {
        good_len: offset,
        torn_tail: false,
    })
}

fn decode_ole2_header(hdr: &[u8; 20]) -> (EntryId, i64, usize) {
    let entry_id = u64::from_le_bytes(hdr[0..8].try_into().unwrap());
    let lac = i64::from_le_bytes(hdr[8..16].try_into().unwrap());
    let n = u32::from_le_bytes(hdr[16..20].try_into().unwrap()) as usize;
    (entry_id, lac, n)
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

/// Truncating buffered writer used for rebuild temp files.
fn trunc_buf_writer(path: &Path) -> Result<BufWriter<File>> {
    Ok(BufWriter::new(
        OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)?,
    ))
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
    finish_atomic_rename(&tmp, path)
}

/// Rename `tmp` onto `path` and fsync the parent directory.
fn finish_atomic_rename(tmp: &Path, path: &Path) -> Result<()> {
    fs::rename(tmp, path)?;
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
        let cache = LedgerFdCache::with_max(DEFAULT_LEDGER_FD_CACHE_MAX);
        let e = Entry::new(4, 0, -1, Bytes::from_static(b"cached"));
        let paths = cache.append_entry(root, 4, &e).unwrap();
        let got = cache.read_entry_at(root, 4, paths.offset).unwrap();
        assert_eq!(got.payload.as_ref(), b"cached");
        cache.sync_entries_batch(&[paths.entries]).unwrap();
        cache.invalidate(4);
        let again = cache.read_entry_at(root, 4, paths.offset).unwrap();
        assert_eq!(again.payload.as_ref(), b"cached");
    }

    #[test]
    fn fd_cache_lru_evicts_and_rereads() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        // Process-wide cap of 1: a second ledger on another shard still evicts.
        let cache = LedgerFdCache::with_max(1);
        persist_meta(root, 1, &empty_led(b"k")).unwrap();
        persist_meta(root, 2, &empty_led(b"k")).unwrap();
        let e1 = Entry::new(1, 0, -1, Bytes::from_static(b"one"));
        let e2 = Entry::new(2, 0, -1, Bytes::from_static(b"two"));
        let p1 = cache.append_entry(root, 1, &e1).unwrap();
        assert_eq!(cache.cached_ledgers(), 1);
        let p2 = cache.append_entry(root, 2, &e2).unwrap();
        assert_eq!(cache.cached_ledgers(), 1);
        cache
            .sync_entries_batch(&[p1.entries.clone(), p2.entries.clone()])
            .unwrap();
        let got1 = cache.read_entry_at(root, 1, p1.offset).unwrap();
        assert_eq!(got1.payload.as_ref(), b"one");
        let got2 = cache.read_entry_at(root, 2, p2.offset).unwrap();
        assert_eq!(got2.payload.as_ref(), b"two");
        assert_eq!(cache.cached_ledgers(), 1);
    }

    #[test]
    fn torn_entries_tail_is_truncated_on_load() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        persist_meta(root, 5, &empty_led(b"k")).unwrap();
        let e = Entry::new(5, 0, -1, Bytes::from_static(b"ok"));
        let paths = append_entry_write(root, 5, &e).unwrap();
        let entries_path = ledger_dir(root, 5).join("entries.bin");
        let good_len = fs::metadata(&entries_path).unwrap().len();
        {
            let mut f = OpenOptions::new().append(true).open(&entries_path).unwrap();
            f.write_all(b"torn").unwrap();
        }
        assert!(fs::metadata(&entries_path).unwrap().len() > good_len);

        let state = load_ledgers(root).unwrap();
        let led = state.get_cloned(5).unwrap();
        assert_eq!(led.entries[&0].offset, Some(paths.offset));
        assert_eq!(fs::metadata(&entries_path).unwrap().len(), good_len);
        assert_eq!(
            read_entry_at(root, 5, paths.offset)
                .unwrap()
                .payload
                .as_ref(),
            b"ok"
        );
    }
}
