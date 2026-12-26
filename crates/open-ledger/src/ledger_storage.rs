//! Configurable ledger storage backends (per-ledger files or shared logs).
//!
//! Journal durability is unchanged. This module owns how entry bytes and the
//! entry→offset index are laid out under `{data_dir}`.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::bookie_state::{BookieState, EntrySlot, LedgerMem};
use crate::error::{Error, Result};
use crate::ledger_disk::{self as disk, AppendPaths, LedgerFdCache};
use crate::rocks_index::{IndexLoc, RocksIndex};
use crate::shared_log::SharedEntryLog;
use crate::storage_mode::LedgerStorageMode;
use crate::types::{Entry, EntryId, LedgerId};

/// Open ledger files + optional RocksDB / shared logs for one bookie.
pub(crate) struct LedgerStorage {
    mode: LedgerStorageMode,
    root: PathBuf,
    fds: Option<Arc<LedgerFdCache>>,
    rocks: Option<RocksIndex>,
    logs: Option<SharedEntryLog>,
}

/// Location written by one add (force path + index coordinates).
pub(crate) struct PersistLoc {
    /// File to mark dirty for group `sync_data`.
    pub path: PathBuf,
    /// Shared-log id, or `0` for `entries.bin`.
    pub log_id: u64,
    /// Record offset in that file.
    pub offset: u64,
}

impl LedgerStorage {
    /// Open storage for `mode` under `root`.
    pub(crate) fn open(root: &Path, mode: LedgerStorageMode, fd_cache_max: usize) -> Result<Self> {
        match mode {
            LedgerStorageMode::Files => Ok(Self {
                mode,
                root: root.to_path_buf(),
                fds: Some(Arc::new(LedgerFdCache::with_max(fd_cache_max))),
                rocks: None,
                logs: None,
            }),
            LedgerStorageMode::SharedLog => Ok(Self {
                mode,
                root: root.to_path_buf(),
                fds: None,
                rocks: Some(RocksIndex::open(root)?),
                logs: Some(SharedEntryLog::open(root)?),
            }),
        }
    }

    /// How many ledger FD pairs are cached (`0` in shared-log mode).
    pub(crate) fn cached_ledgers(&self) -> usize {
        self.fds.as_ref().map(|c| c.cached_ledgers()).unwrap_or(0)
    }

    /// Load every ledger into memory (index slots, no payloads).
    pub(crate) fn load_state(&self) -> Result<BookieState> {
        match self.mode {
            LedgerStorageMode::Files => disk::load_ledgers(&self.root),
            LedgerStorageMode::SharedLog => self.load_shared(),
        }
    }

    /// Persist create / fence / explicit LAC metadata.
    pub(crate) fn persist_meta(&self, ledger_id: LedgerId, led: &LedgerMem) -> Result<()> {
        match self.mode {
            LedgerStorageMode::Files => disk::persist_meta(&self.root, ledger_id, led),
            LedgerStorageMode::SharedLog => {
                disk::persist_meta_layout(&self.root, ledger_id, led, false, false)
            }
        }
    }

    /// Append one entry record and update the durable index (no fsync).
    pub(crate) fn append_entry(&self, ledger_id: LedgerId, entry: &Entry) -> Result<PersistLoc> {
        match self.mode {
            LedgerStorageMode::Files => {
                let fds = self.fds.as_ref().expect("files fd cache");
                let paths: AppendPaths = fds.append_entry(&self.root, ledger_id, entry)?;
                Ok(PersistLoc {
                    path: paths.entries,
                    log_id: 0,
                    offset: paths.offset,
                })
            }
            LedgerStorageMode::SharedLog => {
                let logs = self.logs.as_ref().expect("shared logs");
                let app = logs.append(ledger_id, entry.entry_id, entry.lac, &entry.payload)?;
                self.rocks.as_ref().expect("rocks").put(
                    ledger_id,
                    entry.entry_id,
                    IndexLoc {
                        log_id: app.log_id,
                        offset: app.offset,
                        lac: entry.lac,
                    },
                )?;
                Ok(PersistLoc {
                    path: app.path,
                    log_id: app.log_id,
                    offset: app.offset,
                })
            }
        }
    }

    /// Positioned-read at a known location.
    pub(crate) fn read_loc(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        log_id: u64,
        offset: u64,
    ) -> Result<Entry> {
        match self.mode {
            LedgerStorageMode::Files => {
                let fds = self.fds.as_ref().expect("fd cache");
                fds.read_entry_at(&self.root, ledger_id, offset)
            }
            LedgerStorageMode::SharedLog => self
                .logs
                .as_ref()
                .expect("shared logs")
                .read(ledger_id, entry_id, log_id, offset),
        }
    }

    /// Group `sync_data` for dirty entry files, then flush RocksDB in shared-log mode.
    pub(crate) fn sync_batch(&self, paths: &[PathBuf]) -> Result<()> {
        match self.mode {
            LedgerStorageMode::Files => self
                .fds
                .as_ref()
                .expect("fd cache")
                .sync_entries_batch(paths),
            LedgerStorageMode::SharedLog => {
                self.logs.as_ref().expect("shared logs").sync_paths(paths)?;
                self.rocks.as_ref().expect("rocks").flush()
            }
        }
    }

    /// Drop a ledger from cache, disk, and the RocksDB index.
    pub(crate) fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
        if let Some(fds) = &self.fds {
            fds.invalidate(ledger_id);
        }
        if let Some(rocks) = &self.rocks {
            rocks.delete_ledger(ledger_id)?;
        }
        disk::remove_ledger_dir(&self.root, ledger_id)?;
        if self.mode == LedgerStorageMode::SharedLog {
            if let (Some(logs), Some(rocks)) = (&self.logs, &self.rocks) {
                logs.compact(rocks)?;
            }
        }
        Ok(())
    }

    /// Reload remaining shared-log entry locations from RocksDB into `state`.
    ///
    /// Purpose: [`SharedEntryLog::compact`] rewrites live records into a new log.
    /// In-memory slots still hold the pre-compact `(log_id, offset)` until this
    /// reload. Old files stay on disk until [`Self::drop_obsolete_shared_logs`].
    ///
    /// Steps:
    /// 1. No-op unless storage mode is shared-log.
    /// 2. [`Self::reload_rocks_slots`] for every ledger still in `state`.
    ///
    /// Failure: RocksDB list or ledger meta load errors propagate.
    pub(crate) fn reload_shared_slots(&self, state: &BookieState) -> Result<()> {
        if self.mode != LedgerStorageMode::SharedLog {
            return Ok(());
        }
        self.reload_rocks_slots(state)
    }

    /// Unlink pre-compact entrylog files after remaining slots name the new log.
    ///
    /// Purpose: keep old files readable until [`Self::reload_shared_slots`]
    /// finishes so concurrent ReadEntry does not `ENOENT`.
    ///
    /// Steps:
    /// 1. No-op unless storage mode is shared-log.
    /// 2. [`SharedEntryLog::drop_obsolete_logs`].
    pub(crate) fn drop_obsolete_shared_logs(&self) -> Result<()> {
        if self.mode != LedgerStorageMode::SharedLog {
            return Ok(());
        }
        self.logs
            .as_ref()
            .expect("shared logs")
            .drop_obsolete_logs()
    }

    /// After journal replay, rewrite ledger storage so it matches memory.
    pub(crate) fn rebuild_after_replay(&self, state: &BookieState) -> Result<()> {
        match self.mode {
            LedgerStorageMode::Files => {
                disk::rebuild_ledgers(&self.root, state)?;
                disk::reload_index_slots(&self.root, state)?;
            }
            LedgerStorageMode::SharedLog => {
                self.rebuild_shared(state)?;
                self.reload_rocks_slots(state)?;
                self.drop_obsolete_shared_logs()?;
            }
        }
        Ok(())
    }

    fn load_shared(&self) -> Result<BookieState> {
        let state = BookieState::new();
        let dir = self.root.join("ledgers");
        if !dir.exists() {
            return Ok(state);
        }
        let rocks = self.rocks.as_ref().expect("rocks");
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
            let mut led = disk::load_ledger_meta(&ent.path())?;
            for (eid, loc) in rocks.list_ledger(ledger_id)? {
                led.entries
                    .insert(eid, EntrySlot::with_loc(loc.lac, loc.log_id, loc.offset));
            }
            state.insert_loaded(ledger_id, led);
        }
        Ok(state)
    }

    fn reload_rocks_slots(&self, state: &BookieState) -> Result<()> {
        let rocks = self.rocks.as_ref().expect("rocks");
        let mut ids = Vec::new();
        state.for_each(|id, _| ids.push(id));
        for id in ids {
            let mut led = disk::load_ledger_meta(&disk::ledger_dir_path(&self.root, id))?;
            for (eid, loc) in rocks.list_ledger(id)? {
                led.entries
                    .insert(eid, EntrySlot::with_loc(loc.lac, loc.log_id, loc.offset));
            }
            state.insert_loaded(id, led);
        }
        Ok(())
    }

    fn rebuild_shared(&self, state: &BookieState) -> Result<()> {
        let rocks = self.rocks.as_ref().expect("rocks");
        let logs = self.logs.as_ref().expect("shared logs");
        let mut snapshots = Vec::new();
        state.for_each(|id, led| snapshots.push((id, led.clone())));
        let mut keep = Vec::new();
        // Append every live record, then compact to drop pre-rebuild files.
        for (id, led) in &snapshots {
            disk::persist_meta_layout(&self.root, *id, led, false, false)?;
            rocks.delete_ledger(*id)?;
            for (entry_id, slot) in &led.entries {
                let entry = if let Some(e) = slot.to_entry(*id, *entry_id) {
                    e
                } else {
                    let off = slot.require_offset(*id, *entry_id)?;
                    self.read_loc(*id, *entry_id, slot.log_id, off)?
                };
                let app = logs.append(*id, *entry_id, entry.lac, &entry.payload)?;
                rocks.put(
                    *id,
                    *entry_id,
                    IndexLoc {
                        log_id: app.log_id,
                        offset: app.offset,
                        lac: entry.lac,
                    },
                )?;
            }
            keep.push(*id);
        }
        let dir = self.root.join("ledgers");
        if dir.exists() {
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
                    rocks.delete_ledger(id)?;
                    fs::remove_dir_all(ent.path())?;
                }
            }
        }
        logs.compact(rocks)?;
        Ok(())
    }
}
