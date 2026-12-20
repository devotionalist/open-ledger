//! RocksDB durable index for storage modes 2 and 3.
//!
//! Keys are `e/{ledger:020}/{entry:020}`. Values are `log_id u64 | offset u64 | lac i64`
//! little-endian (`log_id` is `0` when the record lives in that ledger's `entries.bin`).

use std::path::Path;
use std::sync::Arc;

use rocksdb::{IteratorMode, Options, WriteBatch, DB};

use crate::error::{Error, Result};
use crate::types::{EntryId, LedgerId};

const VAL_LEN: usize = 24;

/// One index row: where the OLE2 / shared-log record lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IndexLoc {
    /// Shared-log id, or `0` for per-ledger `entries.bin`.
    pub log_id: u64,
    /// Byte offset of the record in that file.
    pub offset: u64,
    /// Piggybacked LAC stored with the index row.
    pub lac: i64,
}

/// Process-wide RocksDB index (one DB per bookie data dir).
pub(crate) struct RocksIndex {
    db: Arc<DB>,
}

impl RocksIndex {
    /// Open or create `{root}/index-rocksdb`.
    pub(crate) fn open(root: &Path) -> Result<Self> {
        let path = root.join("index-rocksdb");
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_keep_log_file_num(4);
        let db = DB::open(&opts, path).map_err(rocks_err)?;
        Ok(Self { db: Arc::new(db) })
    }

    /// Insert or replace one entry location.
    pub(crate) fn put(&self, ledger_id: LedgerId, entry_id: EntryId, loc: IndexLoc) -> Result<()> {
        self.db
            .put(entry_key(ledger_id, entry_id), encode_val(loc))
            .map_err(rocks_err)
    }

    /// All rows for `ledger_id`, ascending entry id.
    pub(crate) fn list_ledger(&self, ledger_id: LedgerId) -> Result<Vec<(EntryId, IndexLoc)>> {
        let prefix = ledger_prefix(ledger_id);
        let mut out = Vec::new();
        let iter = self
            .db
            .iterator(IteratorMode::From(&prefix, rocksdb::Direction::Forward));
        for item in iter {
            let (k, v) = item.map_err(rocks_err)?;
            if !k.starts_with(&prefix) {
                break;
            }
            let entry_id = parse_entry_key(&k)?;
            out.push((entry_id, decode_val(&v)?));
        }
        Ok(out)
    }

    /// Every index row (compaction / rebuild).
    pub(crate) fn list_all(&self) -> Result<Vec<(LedgerId, EntryId, IndexLoc)>> {
        let mut out = Vec::new();
        let iter = self.db.iterator(IteratorMode::Start);
        for item in iter {
            let (k, v) = item.map_err(rocks_err)?;
            if !k.starts_with(b"e/") {
                continue;
            }
            let (ledger_id, entry_id) = parse_full_key(&k)?;
            out.push((ledger_id, entry_id, decode_val(&v)?));
        }
        Ok(out)
    }

    /// Drop every key for `ledger_id`.
    pub(crate) fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
        let rows = self.list_ledger(ledger_id)?;
        let mut batch = WriteBatch::default();
        for (entry_id, _) in rows {
            batch.delete(entry_key(ledger_id, entry_id));
        }
        self.db.write(batch).map_err(rocks_err)
    }

    /// Replace the whole index with `rows` (compaction rewrite).
    pub(crate) fn replace_all(&self, rows: &[(LedgerId, EntryId, IndexLoc)]) -> Result<()> {
        let existing = self.list_all()?;
        let mut batch = WriteBatch::default();
        for (ledger_id, entry_id, _) in existing {
            batch.delete(entry_key(ledger_id, entry_id));
        }
        for (ledger_id, entry_id, loc) in rows {
            batch.put(entry_key(*ledger_id, *entry_id), encode_val(*loc));
        }
        self.db.write(batch).map_err(rocks_err)
    }

    /// Flush memtable + WAL so a later crash does not lose index puts.
    pub(crate) fn flush(&self) -> Result<()> {
        self.db.flush().map_err(rocks_err)?;
        self.db.flush_wal(true).map_err(rocks_err)
    }
}

fn rocks_err(e: rocksdb::Error) -> Error {
    Error::Io(std::io::Error::other(e.to_string()))
}

fn ledger_prefix(ledger_id: LedgerId) -> Vec<u8> {
    format!("e/{ledger_id:020}/").into_bytes()
}

fn entry_key(ledger_id: LedgerId, entry_id: EntryId) -> Vec<u8> {
    format!("e/{ledger_id:020}/{entry_id:020}").into_bytes()
}

fn parse_entry_key(k: &[u8]) -> Result<EntryId> {
    let s = std::str::from_utf8(k).map_err(|e| Error::Codec(e.to_string()))?;
    let entry = s
        .rsplit('/')
        .next()
        .ok_or_else(|| Error::Codec("rocks index key".into()))?;
    entry
        .parse()
        .map_err(|_| Error::Codec(format!("rocks index entry key {s}")))
}

fn parse_full_key(k: &[u8]) -> Result<(LedgerId, EntryId)> {
    let s = std::str::from_utf8(k).map_err(|e| Error::Codec(e.to_string()))?;
    let mut parts = s.split('/');
    let _ = parts.next();
    let ledger = parts
        .next()
        .ok_or_else(|| Error::Codec("rocks index ledger key".into()))?;
    let entry = parts
        .next()
        .ok_or_else(|| Error::Codec("rocks index entry key".into()))?;
    let ledger_id = ledger
        .parse()
        .map_err(|_| Error::Codec(format!("rocks index ledger {ledger}")))?;
    let entry_id = entry
        .parse()
        .map_err(|_| Error::Codec(format!("rocks index entry {entry}")))?;
    Ok((ledger_id, entry_id))
}

fn encode_val(loc: IndexLoc) -> [u8; VAL_LEN] {
    let mut buf = [0u8; VAL_LEN];
    buf[0..8].copy_from_slice(&loc.log_id.to_le_bytes());
    buf[8..16].copy_from_slice(&loc.offset.to_le_bytes());
    buf[16..24].copy_from_slice(&loc.lac.to_le_bytes());
    buf
}

fn decode_val(v: &[u8]) -> Result<IndexLoc> {
    if v.len() != VAL_LEN {
        return Err(Error::Codec("rocks index value length".into()));
    }
    Ok(IndexLoc {
        log_id: u64::from_le_bytes(v[0..8].try_into().unwrap()),
        offset: u64::from_le_bytes(v[8..16].try_into().unwrap()),
        lac: i64::from_le_bytes(v[16..24].try_into().unwrap()),
    })
}
