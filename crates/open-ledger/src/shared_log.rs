//! Shared entry logs for storage mode 3.
//!
//! Many ledgers append to `{data_dir}/entrylog/{id}.log`. Each file starts with
//! `OLSL`, then records `ledgerId u64 | entryId u64 | lac i64 | len u32 | payload`.
//! A torn tail is truncated on open. Compaction rewrites live records into a new
//! log and deletes the old files.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use bytes::Bytes;

use crate::durable_io;
use crate::error::{Error, Result};
use crate::rocks_index::{IndexLoc, RocksIndex};
use crate::types::{Entry, EntryId, LedgerId};

const MAGIC: &[u8; 4] = b"OLSL";
const HDR_LEN: usize = 28;
/// Roll the active log when it reaches this size.
const MAX_LOG_BYTES: u64 = 256 * 1024 * 1024;

/// Result of appending one shared-log record.
pub(crate) struct SharedAppend {
    /// Log file id.
    pub log_id: u64,
    /// Byte offset of the record.
    pub offset: u64,
    /// Path to mark dirty for the entries flusher.
    pub path: PathBuf,
}

struct SharedInner {
    dir: PathBuf,
    active_id: u64,
    active: File,
    active_path: PathBuf,
}

/// Append-only shared entry logs plus read / force FD caches.
pub(crate) struct SharedEntryLog {
    inner: Mutex<SharedInner>,
    readers: Mutex<HashMap<u64, File>>,
    /// Write FDs reused across force so each dirty log is not reopened.
    sync_fds: Mutex<HashMap<PathBuf, File>>,
}

impl SharedEntryLog {
    /// Open or create `{root}/entrylog`, truncating torn tails.
    pub(crate) fn open(root: &Path) -> Result<Self> {
        let dir = root.join("entrylog");
        fs::create_dir_all(&dir)?;
        let mut ids = list_log_ids(&dir)?;
        if ids.is_empty() {
            ids.push(1);
            create_log(&dir, 1)?;
        }
        for id in &ids {
            truncate_torn(&log_path(&dir, *id))?;
        }
        let active_id = *ids.last().unwrap();
        let active_path = log_path(&dir, active_id);
        let active = open_rw(&active_path)?;
        Ok(Self {
            inner: Mutex::new(SharedInner {
                dir,
                active_id,
                active,
                active_path,
            }),
            readers: Mutex::new(HashMap::new()),
            sync_fds: Mutex::new(HashMap::new()),
        })
    }

    /// Append one record to the active log (rolls when the size cap is hit).
    pub(crate) fn append(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: &[u8],
    ) -> Result<SharedAppend> {
        let mut g = self.inner.lock().expect("shared log");
        let len = g.active.metadata()?.len();
        if len >= MAX_LOG_BYTES {
            let next = g.active_id + 1;
            create_log(&g.dir, next)?;
            g.active_id = next;
            g.active_path = log_path(&g.dir, next);
            g.active = open_rw(&g.active_path)?;
        }
        let rec = encode_record(ledger_id, entry_id, lac, payload)?;
        let offset = crate::durable_io::append_bytes(&mut g.active, &rec)?;
        Ok(SharedAppend {
            log_id: g.active_id,
            offset,
            path: g.active_path.clone(),
        })
    }

    /// Positioned-read one record and check ledger/entry ids.
    pub(crate) fn read(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        log_id: u64,
        offset: u64,
    ) -> Result<Entry> {
        let f = self.reader_clone(log_id)?;
        let entry = read_record(&f, offset)?;
        if entry.ledger_id != ledger_id || entry.entry_id != entry_id {
            return Err(Error::Codec(format!(
                "shared log {log_id}@{offset} has ledger {} entry {}, expected {ledger_id}/{entry_id}",
                entry.ledger_id, entry.entry_id
            )));
        }
        Ok(entry)
    }

    /// `fdatasync` dirty shared-log paths in one batch, then the parent dir once.
    pub(crate) fn sync_paths(&self, paths: &[PathBuf]) -> Result<()> {
        if paths.is_empty() {
            return Ok(());
        }
        let mut parent: Option<PathBuf> = None;
        let files: Vec<File> = {
            let mut cache = self.sync_fds.lock().expect("shared sync fds");
            let mut out = Vec::with_capacity(paths.len());
            for path in paths {
                if parent.is_none() {
                    parent = path.parent().map(Path::to_path_buf);
                }
                if let std::collections::hash_map::Entry::Vacant(e) = cache.entry(path.clone()) {
                    e.insert(OpenOptions::new().write(true).open(path)?);
                }
                out.push(cache.get(path).expect("shared sync fd").try_clone()?);
            }
            out
        };
        let refs: Vec<&File> = files.iter().collect();
        durable_io::sync_data_many(&refs)?;
        if let Some(dir) = parent {
            File::open(&dir)?.sync_all()?;
        }
        Ok(())
    }

    /// Clone a cached read FD so the mutex is not held across I/O.
    fn reader_clone(&self, log_id: u64) -> Result<File> {
        let dir = {
            let g = self.inner.lock().expect("shared log");
            g.dir.clone()
        };
        self.reader_clone_in(&dir, log_id)
    }

    /// Same as [`Self::reader_clone`] when `inner` is already held (compaction).
    fn reader_clone_in(&self, dir: &Path, log_id: u64) -> Result<File> {
        let mut readers = self.readers.lock().expect("shared readers");
        if let std::collections::hash_map::Entry::Vacant(e) = readers.entry(log_id) {
            e.insert(File::open(log_path(dir, log_id))?);
        }
        Ok(readers.get(&log_id).expect("shared log fd").try_clone()?)
    }

    /// Rewrite every live index row into a new log and drop the old files.
    ///
    /// Steps:
    /// 1. Append every RocksDB row to `active_id+1`.
    /// 2. [`RocksIndex::replace_all`] with the new `(log_id, offset)` pairs and flush.
    /// 3. Delete previous log files.
    ///
    /// Callers must reload in-memory entry slots from RocksDB after this returns;
    /// live slots otherwise still name deleted files.
    pub(crate) fn compact(&self, index: &RocksIndex) -> Result<()> {
        let mut g = self.inner.lock().expect("shared log");
        let rows = index.list_all()?;
        let new_id = g.active_id + 1;
        if rows.is_empty() {
            create_log(&g.dir, new_id)?;
            let new_path = log_path(&g.dir, new_id);
            let old_ids = list_log_ids(&g.dir)?;
            g.active_id = new_id;
            g.active_path = new_path;
            g.active = open_rw(&g.active_path)?;
            self.readers.lock().expect("shared readers").clear();
            self.sync_fds.lock().expect("shared sync fds").clear();
            for id in old_ids {
                if id != new_id {
                    let _ = fs::remove_file(log_path(&g.dir, id));
                }
            }
            File::open(&g.dir)?.sync_all()?;
            return Ok(());
        }
        create_log(&g.dir, new_id)?;
        let new_path = log_path(&g.dir, new_id);
        let mut out = open_rw(&new_path)?;
        let mut rewritten = Vec::with_capacity(rows.len());
        for (ledger_id, entry_id, loc) in rows {
            let f = self.reader_clone_in(&g.dir, loc.log_id)?;
            let entry = read_record(&f, loc.offset)?;
            let rec = encode_record(ledger_id, entry_id, entry.lac, &entry.payload)?;
            let offset = crate::durable_io::append_bytes(&mut out, &rec)?;
            rewritten.push((
                ledger_id,
                entry_id,
                IndexLoc {
                    log_id: new_id,
                    offset,
                    lac: entry.lac,
                },
            ));
        }
        out.sync_all()?;
        index.replace_all(&rewritten)?;
        index.flush()?;
        let old_ids = list_log_ids(&g.dir)?;
        g.active_id = new_id;
        g.active_path = new_path;
        g.active = open_rw(&g.active_path)?;
        self.readers.lock().expect("shared readers").clear();
        self.sync_fds.lock().expect("shared sync fds").clear();
        for id in old_ids {
            if id != new_id {
                let _ = fs::remove_file(log_path(&g.dir, id));
            }
        }
        File::open(&g.dir)?.sync_all()?;
        Ok(())
    }
}

fn list_log_ids(dir: &Path) -> Result<Vec<u64>> {
    let mut ids = Vec::new();
    if !dir.exists() {
        return Ok(ids);
    }
    for ent in fs::read_dir(dir)? {
        let ent = ent?;
        let name = ent.file_name();
        let Some(s) = name.to_str() else {
            continue;
        };
        let Some(stem) = s.strip_suffix(".log") else {
            continue;
        };
        if let Ok(id) = stem.parse::<u64>() {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

fn log_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:020}.log"))
}

fn create_log(dir: &Path, id: u64) -> Result<()> {
    let path = log_path(dir, id);
    let f = crate::durable_io::create_rw_data(&path, false)?;
    crate::durable_io::write_all_at(&f, 0, MAGIC)?;
    f.sync_all()?;
    Ok(())
}

fn open_rw(path: &Path) -> Result<File> {
    Ok(crate::durable_io::open_rw_data(path, true)?)
}

fn encode_record(
    ledger_id: LedgerId,
    entry_id: EntryId,
    lac: i64,
    payload: &[u8],
) -> Result<Vec<u8>> {
    let n = u32::try_from(payload.len())
        .map_err(|_| Error::InvalidArgument("entry too large".into()))?;
    let mut buf = Vec::with_capacity(HDR_LEN + payload.len());
    buf.extend_from_slice(&ledger_id.to_le_bytes());
    buf.extend_from_slice(&entry_id.to_le_bytes());
    buf.extend_from_slice(&lac.to_le_bytes());
    buf.extend_from_slice(&n.to_le_bytes());
    buf.extend_from_slice(payload);
    Ok(buf)
}

fn read_record(f: &File, offset: u64) -> Result<Entry> {
    let mut hdr = [0u8; HDR_LEN];
    durable_io::read_exact_at(f, offset, &mut hdr)?;
    let ledger_id = u64::from_le_bytes(hdr[0..8].try_into().unwrap());
    let entry_id = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
    let lac = i64::from_le_bytes(hdr[16..24].try_into().unwrap());
    let n = u32::from_le_bytes(hdr[24..28].try_into().unwrap()) as usize;
    let mut payload = vec![0u8; n];
    durable_io::read_exact_at(f, offset + HDR_LEN as u64, &mut payload)?;
    Ok(Entry::new(ledger_id, entry_id, lac, Bytes::from(payload)))
}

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

fn truncate_torn(path: &Path) -> Result<()> {
    let len = fs::metadata(path)?.len();
    if len == 0 {
        return Ok(());
    }
    if len < 4 {
        let f = OpenOptions::new().write(true).open(path)?;
        f.set_len(0)?;
        return Ok(());
    }
    let mut f = File::open(path)?;
    let mut magic = [0u8; 4];
    f.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(Error::Codec(format!("shared log {} magic", path.display())));
    }
    let mut offset = 4u64;
    let mut good = 4u64;
    let mut hdr = [0u8; HDR_LEN];
    while offset < len {
        if remain_is_align_pad(&mut f, offset, len)? {
            break;
        }
        if len - offset < HDR_LEN as u64 {
            break;
        }
        f.read_exact(&mut hdr)?;
        let n = u32::from_le_bytes(hdr[24..28].try_into().unwrap()) as u64;
        if len - (offset + HDR_LEN as u64) < n {
            break;
        }
        f.seek(SeekFrom::Current(n as i64))?;
        offset += HDR_LEN as u64 + n;
        good = offset;
    }
    if good < len {
        let w = OpenOptions::new().write(true).open(path)?;
        w.set_len(good)?;
        w.sync_all()?;
    }
    Ok(())
}
