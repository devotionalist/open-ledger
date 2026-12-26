//! Durable single-directory [`LocalBookie`] — prepare / finish / read / admin.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use bytes::Bytes;

use crate::bookie_state::{BookieState, Rec};
use crate::checkpoint::{CheckpointState, LedgerApplyGate, CKPT_WRITE_BYTES};
use crate::entries::{EntriesBatch, GroupEntries};
use crate::error::{Error, Result};
use crate::journal::{
    self, list_journal_segments, scan_journal_dir, GroupJournal, JournalBatch, JournalTicket,
    PendingMutation,
};
use crate::ledger_disk::{self as disk};
use crate::ledger_storage::LedgerStorage;
use crate::storage_mode::{resolve_mode, LedgerStorageMode};
use crate::store::{Bookie, LedgerStore};
use crate::types::{BookieId, Ensemble, Entry, EntryId, LedgerId, Quorum};

/// Soft cache of recent add payloads for idempotent conflict checks (avoids hydrate).
const RECENT_PAYLOAD_CAP: usize = 256;

/// Default master key used by the [`LedgerStore`] bridge (smoke / in-process).
const LEDGER_STORE_KEY: &[u8] = b"ledger-store-key";

enum EntryFetch {
    /// Payload still in RAM.
    Cached(Entry),
    /// Seek the durable record (`log_id` `0` = this ledger's `entries.bin`).
    Seek { log_id: u64, offset: u64 },
}

/// Per-ledger row for admin / metrics snapshots.
#[derive(Debug, Clone)]
pub struct LedgerSummary {
    /// Ledger id.
    pub ledger_id: LedgerId,
    /// Whether the ledger is fenced on this bookie.
    pub fenced: bool,
    /// Number of entries stored locally.
    pub entry_count: usize,
    /// Highest local entry id, or `-1`.
    pub last_entry_id: i64,
    /// Local last-add-confirmed view (`max(explicit, piggyback)`).
    pub lac: i64,
}

/// Bookie-local admin snapshot (HTTP status / Prometheus gauges).
#[derive(Debug, Clone)]
pub struct AdminSnapshot {
    /// This bookie's id.
    pub bookie_id: BookieId,
    /// Logical journal end offset (bytes written).
    pub journal_len: u64,
    /// Total ledgers present.
    pub ledger_count: usize,
    /// How many of those ledgers are fenced.
    pub fenced_count: usize,
    /// Optional truncated ledger list (`max_ledgers`).
    pub ledgers: Vec<LedgerSummary>,
    /// Journal flusher `sync_all` count.
    pub journal_force_total: u64,
    /// Sum of journal waiter counts at each force.
    pub journal_force_waiters_sum: u64,
    /// Entries flusher `sync_all` count.
    pub entries_force_total: u64,
    /// Sum of entries waiter counts at each force.
    pub entries_force_waiters_sum: u64,
    /// Times an add hydrated payload from disk for conflict check.
    pub hydrate_total: u64,
    /// Last durable checkpoint offset on disk.
    pub checkpoint_disk: u64,
    /// Checkpoint file rewrite count since open.
    pub checkpoint_writes: u64,
    /// Ledgers whose `entries.bin` + `index.bin` FDs are currently cached.
    pub fd_cache_ledgers: usize,
}

/// Whether journal replay may skip `rec` because the ledger is already gone.
///
/// Purpose: Delete removes `ledgers/{id}` before the checkpoint file catches up.
/// Restart loads only directories that still exist, then replays the journal
/// suffix. An Add or explicit LAC for that id would otherwise fail `NotFound`
/// even though a later Delete in the same suffix retires the ledger.
///
/// Steps:
/// 1. Only [`Rec::Add`] and [`Rec::ExplicitLac`] require the ledger to exist.
/// 2. If the ledger is still in `state`, do not skip.
/// 3. Scan later suffix records for the same ledger id.
/// 4. A later [`Rec::Create`] means this Add is not covered by Delete — do not skip.
/// 5. A later [`Rec::Delete`] means the missing dir is the already-applied delete — skip.
/// 6. No later Delete — do not skip; [`BookieState::apply`] still returns `NotFound`.
///
/// Inputs: current replay `state`, the candidate `rec`, the full journal
/// `records`, this record's `idx`, and the on-disk `checkpoint`.
///
/// Returns `true` only when skipping is safe. Live Add/LAC on a missing ledger
/// still fails; this helper is for open-time replay only.
fn replay_record_superseded_by_delete(
    state: &BookieState,
    rec: &Rec,
    records: &[(u64, Rec)],
    idx: usize,
    checkpoint: u64,
) -> bool {
    match rec {
        Rec::Add { ledger_id, .. } | Rec::ExplicitLac { ledger_id, .. } => {
            if state.contains(*ledger_id) {
                return false;
            }
            for (off, later) in records.iter().skip(idx + 1) {
                if *off < checkpoint {
                    continue;
                }
                if later.ledger_id() != *ledger_id {
                    continue;
                }
                match later {
                    Rec::Create { .. } => return false,
                    Rec::Delete { .. } => return true,
                    _ => {}
                }
            }
            false
        }
        _ => false,
    }
}

/// Single-node bookie with durable OLJ1 journal and group commit.
pub struct LocalBookie {
    root: PathBuf,
    bookie_id: BookieId,
    /// Sharded per-ledger map locks (no global state mutex).
    state: BookieState,
    journal: GroupJournal,
    entries: GroupEntries,
    /// Per-ledger files or shared logs + RocksDB index.
    storage: Arc<LedgerStorage>,
    /// Shared-log compact vs Add persist (`append` + slot update).
    compact_mu: Mutex<()>,
    /// Reads vs unlink of pre-compact logs.
    ///
    /// Reads take shared. After compact rewrite and slot reload, drop takes
    /// exclusive so in-flight seeks finish on the old files.
    storage_rw: RwLock<()>,
    /// Per-ledger FIFO apply + persist (parallel across ledgers).
    ledger_apply: LedgerApplyGate,
    /// Serialize checkpoint after data durability, in journal-offset order.
    ckpt: Arc<Mutex<CheckpointState>>,
    hydrate_total: AtomicU64,
    /// Recent payloads after durable add (idempotent retry without disk hydrate).
    recent_payloads: Mutex<VecDeque<(LedgerId, EntryId, Bytes)>>,
}

impl LocalBookie {
    /// Open or create a bookie data directory with default journal + entries batching (5ms / 64).
    pub fn open(root: impl AsRef<Path>, bookie_id: impl Into<BookieId>) -> Result<Self> {
        Self::open_with_batch(
            root,
            bookie_id,
            JournalBatch::default(),
            EntriesBatch::default(),
        )
    }

    /// Open with explicit journal and entries group-commit batching (independent knobs).
    ///
    /// Uses the default cap of 1024 cached ledger FD pairs.
    pub fn open_with_batch(
        root: impl AsRef<Path>,
        bookie_id: impl Into<BookieId>,
        journal_batch: JournalBatch,
        entries_batch: EntriesBatch,
    ) -> Result<Self> {
        Self::open_with_storage(
            root,
            bookie_id,
            journal_batch,
            entries_batch,
            disk::DEFAULT_LEDGER_FD_CACHE_MAX,
        )
    }

    /// Open with batching plus a cap on cached ledger FD pairs (`0` = unbounded).
    ///
    /// Purpose: create or reopen a durable bookie directory.
    ///
    /// Steps:
    /// 1. Read `{data_dir}/storage_mode` when present.
    /// 2. If the cookie is missing, keep cookie-less directories that already
    ///    contain ledgers on `files`; otherwise use
    ///    [`LedgerStorageMode::default`] (`shared-log`).
    /// 3. Open journal, ledger storage, and in-memory state.
    ///
    /// Failure: cookie / bookie-id mismatch, or a files-layout dir opened as
    /// shared-log, returns [`Error::InvalidArgument`].
    pub fn open_with_storage(
        root: impl AsRef<Path>,
        bookie_id: impl Into<BookieId>,
        journal_batch: JournalBatch,
        entries_batch: EntriesBatch,
        fd_cache_max: usize,
    ) -> Result<Self> {
        let root_ref = root.as_ref();
        let mode = crate::storage_mode::infer_unspecified_mode(root_ref)?;
        Self::open_with_mode(
            root_ref,
            bookie_id,
            journal_batch,
            entries_batch,
            fd_cache_max,
            mode,
        )
    }

    /// Open with batching, FD-cache cap, and a requested storage layout.
    ///
    /// An existing `{data_dir}/storage_mode` cookie must match `storage_mode`.
    pub fn open_with_mode(
        root: impl AsRef<Path>,
        bookie_id: impl Into<BookieId>,
        journal_batch: JournalBatch,
        entries_batch: EntriesBatch,
        fd_cache_max: usize,
        storage_mode: LedgerStorageMode,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let bookie_id = bookie_id.into();
        fs::create_dir_all(root.join("journal"))?;
        fs::create_dir_all(root.join("ledgers"))?;
        let storage_mode = resolve_mode(&root, storage_mode)?;

        let cookie_path = root.join("bookie_id");
        if cookie_path.exists() {
            let existing = fs::read_to_string(&cookie_path)?;
            if existing.trim() != bookie_id {
                return Err(Error::InvalidArgument(format!(
                    "bookie_id cookie mismatch: dir has {existing:?}, process is {bookie_id:?}"
                )));
            }
        } else {
            fs::write(&cookie_path, bookie_id.as_bytes())?;
        }

        let jdir = root.join("journal");
        let (records, tip) = scan_journal_dir(&jdir)?;
        let segs = list_journal_segments(&jdir)?;
        let active_start = segs.last().map(|(s, _)| *s).unwrap_or(0);

        let storage = Arc::new(LedgerStorage::open(&root, storage_mode, fd_cache_max)?);
        let state = storage.load_state()?;
        let mut checkpoint = disk::read_checkpoint(&root)?;
        // GC may leave the first segment starting above 0; checkpoint past tip is corrupt.
        if tip == 0 && checkpoint != 0 {
            disk::write_checkpoint(&root, 0)?;
            checkpoint = 0;
        } else if checkpoint > tip {
            return Err(Error::Codec(format!(
                "checkpoint {checkpoint} exceeds journal tip {tip}"
            )));
        }
        let mut replayed = false;
        for (idx, (off, rec)) in records.iter().enumerate() {
            if *off < checkpoint {
                continue;
            }
            // Delete may already have removed the dir while checkpoint lagged.
            if replay_record_superseded_by_delete(&state, rec, &records, idx, checkpoint) {
                replayed = true;
                continue;
            }
            state.apply(rec.clone())?;
            replayed = true;
        }
        if replayed {
            // Stream rebuild: copy record bytes for offset-only slots (no full hydrate).
            storage.rebuild_after_replay(&state)?;
            disk::write_checkpoint(&root, tip)?;
        }

        let journal = GroupJournal::open(&jdir, active_start, tip, journal_batch)?;
        let entries = GroupEntries::new(entries_batch, Arc::clone(&storage))?;
        let ckpt = Arc::new(Mutex::new(CheckpointState::at_tip(tip)));
        {
            let ckpt_hook = Arc::clone(&ckpt);
            let root_hook = root.clone();
            let gc_hook = journal.gc_handle();
            entries.set_after_force_ok(Arc::new(move || {
                let mut c = ckpt_hook.lock().expect("ckpt");
                if c.next_off.saturating_sub(c.disk) >= CKPT_WRITE_BYTES {
                    let off = c.next_off;
                    if c.write_to(&root_hook, off).is_err() {
                        return;
                    }
                }
                let cp = c.disk;
                drop(c);
                gc_hook.schedule_gc(cp);
            }));
        }
        Ok(Self {
            root,
            bookie_id,
            state,
            journal,
            entries,
            storage,
            compact_mu: Mutex::new(()),
            storage_rw: RwLock::new(()),
            ledger_apply: LedgerApplyGate::new(),
            ckpt,
            hydrate_total: AtomicU64::new(0),
            recent_payloads: Mutex::new(VecDeque::new()),
        })
    }

    /// This bookie's id.
    pub fn bookie_id(&self) -> &str {
        &self.bookie_id
    }

    /// Data directory root (journal + ledgers).
    pub fn data_dir(&self) -> &Path {
        &self.root
    }

    /// Snapshot for HTTP admin / Prometheus gauges.
    pub fn admin_snapshot(&self, max_ledgers: usize) -> AdminSnapshot {
        let mut fenced_count = 0usize;
        let mut ledgers = Vec::new();
        self.state.for_each(|id, led| {
            if led.fenced {
                fenced_count += 1;
            }
            if max_ledgers > 0 && ledgers.len() < max_ledgers {
                let (last_entry_id, piggy) = match led.entries.iter().next_back() {
                    Some((eid, slot)) => (*eid as i64, slot.lac),
                    None => (-1, -1),
                };
                ledgers.push(LedgerSummary {
                    ledger_id: id,
                    fenced: led.fenced,
                    entry_count: led.entries.len(),
                    last_entry_id,
                    lac: led.explicit_lac.max(piggy),
                });
            }
        });
        let ckpt = self.ckpt.lock().expect("ckpt");
        AdminSnapshot {
            bookie_id: self.bookie_id.clone(),
            journal_len: self.journal.written_off(),
            ledger_count: self.state.ledger_count(),
            fenced_count,
            ledgers,
            journal_force_total: self.journal.force_total(),
            journal_force_waiters_sum: self.journal.force_waiters_sum(),
            entries_force_total: self.entries.force_total(),
            entries_force_waiters_sum: self.entries.force_waiters_sum(),
            hydrate_total: self.hydrate_total.load(Ordering::Relaxed),
            checkpoint_disk: ckpt.disk,
            checkpoint_writes: ckpt.write_count,
            fd_cache_ledgers: self.storage.cached_ledgers(),
        }
    }

    /// Whether the ledger is fenced on this bookie.
    pub fn is_fenced(&self, ledger_id: LedgerId) -> Result<bool> {
        self.state.is_fenced(ledger_id)
    }

    /// Highest stored entry id, or `-1`.
    pub fn last_entry_id(&self, ledger_id: LedgerId) -> Result<i64> {
        self.state.last_entry_id(ledger_id)
    }

    /// `max(explicit LAC, piggyback LAC of highest entry)`, or `-1`.
    pub fn read_last_confirmed(&self, ledger_id: LedgerId) -> Result<i64> {
        self.state.read_last_confirmed(ledger_id)
    }

    /// Best-effort journal + entries force + checkpoint file catch-up before exit.
    pub fn flush(&self) -> Result<()> {
        self.journal.force_all()?;
        self.entries.force_all()?;
        self.flush_checkpoint_disk()?;
        let cp = self.ckpt.lock().expect("ckpt").disk;
        self.journal.gc_sync(cp)
    }

    /// Force the checkpoint file up to the in-memory contiguous prefix.
    fn flush_checkpoint_disk(&self) -> Result<()> {
        let mut ckpt = self.ckpt.lock().expect("ckpt");
        if ckpt.disk >= ckpt.next_off {
            return Ok(());
        }
        let off = ckpt.next_off;
        ckpt.write_to(&self.root, off)
    }

    /// Create ledger storage. Same master key is idempotent.
    pub fn create_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        self.mutate(Rec::Create {
            ledger_id,
            master_key: master_key.to_vec(),
        })
    }

    /// Prepare create: enqueue journal only. `None` = idempotent no-op.
    pub fn prepare_create_ledger(
        &self,
        ledger_id: LedgerId,
        master_key: &[u8],
    ) -> Result<Option<(PendingMutation, JournalTicket)>> {
        self.mutate_prepare(Rec::Create {
            ledger_id,
            master_key: master_key.to_vec(),
        })
    }

    /// Normal add. Fails when fenced.
    pub fn add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: &[u8],
    ) -> Result<()> {
        self.mutate(Rec::Add {
            ledger_id,
            entry_id,
            lac,
            payload,
            recovery: false,
            master_key: master_key.to_vec(),
        })
    }

    /// Prepare add: enqueue journal only. `None` = idempotent no-op.
    pub fn prepare_add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: &[u8],
    ) -> Result<Option<(PendingMutation, JournalTicket)>> {
        self.mutate_prepare(Rec::Add {
            ledger_id,
            entry_id,
            lac,
            payload,
            recovery: false,
            master_key: master_key.to_vec(),
        })
    }

    /// Recovery add. Allowed after fence.
    pub fn recovery_add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: &[u8],
    ) -> Result<()> {
        self.mutate(Rec::Add {
            ledger_id,
            entry_id,
            lac,
            payload,
            recovery: true,
            master_key: master_key.to_vec(),
        })
    }

    /// Prepare recovery add: enqueue journal only. `None` = idempotent no-op.
    pub fn prepare_recovery_add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: &[u8],
    ) -> Result<Option<(PendingMutation, JournalTicket)>> {
        self.mutate_prepare(Rec::Add {
            ledger_id,
            entry_id,
            lac,
            payload,
            recovery: true,
            master_key: master_key.to_vec(),
        })
    }

    /// Persist fence. Unknown ledger is created already fenced.
    pub fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        self.mutate(Rec::Fence {
            ledger_id,
            master_key: master_key.to_vec(),
        })
    }

    /// Prepare fence: enqueue journal only. `None` = idempotent no-op.
    pub fn prepare_fence_ledger(
        &self,
        ledger_id: LedgerId,
        master_key: &[u8],
    ) -> Result<Option<(PendingMutation, JournalTicket)>> {
        self.mutate_prepare(Rec::Fence {
            ledger_id,
            master_key: master_key.to_vec(),
        })
    }

    /// Persist explicit LAC. Rejected once fenced.
    pub fn set_explicit_lac(&self, ledger_id: LedgerId, lac: i64, master_key: &[u8]) -> Result<()> {
        self.mutate(Rec::ExplicitLac {
            ledger_id,
            lac,
            master_key: master_key.to_vec(),
        })
    }

    /// Prepare explicit LAC: enqueue journal only. `None` = idempotent no-op.
    pub fn prepare_set_explicit_lac(
        &self,
        ledger_id: LedgerId,
        lac: i64,
        master_key: &[u8],
    ) -> Result<Option<(PendingMutation, JournalTicket)>> {
        self.mutate_prepare(Rec::ExplicitLac {
            ledger_id,
            lac,
            master_key: master_key.to_vec(),
        })
    }

    /// Drop this bookie's copy of the ledger.
    pub fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
        self.mutate(Rec::Delete { ledger_id })
    }

    /// Prepare delete: enqueue journal only.
    pub fn prepare_delete_ledger(
        &self,
        ledger_id: LedgerId,
    ) -> Result<Option<(PendingMutation, JournalTicket)>> {
        self.mutate_prepare(Rec::Delete { ledger_id })
    }

    /// Read one entry (seek via index offset when payload is not in RAM).
    ///
    /// Holds the shared storage lock from slot lookup through the seek so compact
    /// cannot reload slots and unlink the old log between those two steps.
    pub fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        let _gate = self.storage_rw.read().expect("storage rw");
        let fetch = self.state.with_ledger(ledger_id, |led| -> Result<_> {
            let slot = led.entries.get(&entry_id).ok_or(Error::NoSuchEntry {
                ledger_id,
                entry_id,
            })?;
            match slot.to_entry(ledger_id, entry_id) {
                Some(entry) => Ok(EntryFetch::Cached(entry)),
                None => Ok(EntryFetch::Seek {
                    log_id: slot.log_id,
                    offset: slot.require_offset(ledger_id, entry_id)?,
                }),
            }
        })??;
        match fetch {
            EntryFetch::Cached(entry) => Ok(entry),
            EntryFetch::Seek { log_id, offset } => {
                self.storage.read_loc(ledger_id, entry_id, log_id, offset)
            }
        }
    }

    /// Entries with `entry_id >= from`, gaps skipped, at most `max`.
    ///
    /// Holds the shared storage lock across slot lookup and seeks so compact
    /// cannot unlink old logs while this window is in flight.
    pub fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>> {
        let _gate = self.storage_rw.read().expect("storage rw");
        // Collect under the shard lock; seek outside so disk I/O does not hold it.
        let fetches: Vec<(EntryId, EntryFetch)> =
            self.state.with_ledger(ledger_id, |led| -> Result<_> {
                led.entries
                    .range(from_entry_id..)
                    .take(max)
                    .map(|(id, slot)| match slot.to_entry(ledger_id, *id) {
                        Some(entry) => Ok((*id, EntryFetch::Cached(entry))),
                        None => Ok((
                            *id,
                            EntryFetch::Seek {
                                log_id: slot.log_id,
                                offset: slot.require_offset(ledger_id, *id)?,
                            },
                        )),
                    })
                    .collect()
            })??;
        let mut seeks: Vec<(EntryId, u64, u64)> = fetches
            .iter()
            .filter_map(|(id, f)| match f {
                EntryFetch::Seek { log_id, offset } => Some((*id, *log_id, *offset)),
                EntryFetch::Cached(_) => None,
            })
            .collect();
        seeks.sort_by_key(|(_, log_id, off)| (*log_id, *off));
        let mut from_disk = HashMap::with_capacity(seeks.len());
        for (id, log_id, offset) in seeks {
            from_disk.insert(id, self.storage.read_loc(ledger_id, id, log_id, offset)?);
        }
        let mut out = Vec::with_capacity(fetches.len());
        for (id, fetch) in fetches {
            match fetch {
                EntryFetch::Cached(entry) => out.push(entry),
                EntryFetch::Seek { .. } => out.push(from_disk.remove(&id).expect("seek result")),
            }
        }
        Ok(out)
    }

    /// Entry ids stored here, ascending.
    pub fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        self.state.list_entries(ledger_id)
    }

    /// Sync mutate: prepare → wait journal → finish (kept for [`Bookie`] / tests).
    fn mutate(&self, rec: Rec) -> Result<()> {
        match self.mutate_prepare(rec)? {
            None => Ok(()),
            Some((pending, ticket)) => {
                let end_off = ticket.wait()?;
                self.finish_mutation(pending, end_off)
            }
        }
    }

    /// Hydrate + prepare + encode + journal submit. `None` = idempotent no-op.
    fn mutate_prepare(&self, rec: Rec) -> Result<Option<(PendingMutation, JournalTicket)>> {
        if let Rec::Add {
            ledger_id,
            entry_id,
            ..
        } = &rec
        {
            self.hydrate_for_prepare(*ledger_id, *entry_id)?;
        }
        if !self.state.prepare(&rec)? {
            return Ok(None);
        }

        let encoded = journal::encode_record(&rec)?;
        let rec_len = encoded.len() as u64;
        let ticket = self.journal.append_submit(encoded);
        Ok(Some((PendingMutation { rec, rec_len }, ticket)))
    }

    /// Complete a mutate after journal durability ([`JournalTicket::wait`] → `end_off`).
    ///
    /// Call only with the matching [`PendingMutation`] from a successful
    /// `prepare_*` (after [`JournalTicket::wait`]). Journal is already the ack
    /// durability boundary for AddEntry (gRPC may Finish before this returns);
    /// this makes the mutation visible in ledger state and advances checkpoint /
    /// GC so sealed journal bytes can be reclaimed.
    ///
    /// Steps:
    /// 1. Derive `[start_off, end_off)` from `end_off` and `pending.rec_len`.
    /// 2. **Per-ledger FIFO apply**: serialize same-ledger finishes by journal
    ///    offset, apply `rec` to memory and write ledger files (`entries.bin` /
    ///    meta). No entries `fsync` here — journal already forced.
    /// 3. **Mark entries dirty** (Adds only): enqueue group force for
    ///    `entries.bin`/`index.bin`; must not block the RPC ack path.
    /// 4. **Checkpoint advance**: record this finish and walk `next_off` through
    ///    any consecutive deferred ranges (out-of-order wait-pool completions).
    ///    Adds that still need entries durability stay deferred for disk rewrite;
    ///    non-adds may coalesce a checkpoint write.
    /// 5. **GC / rotate catch-up**: reclaim only against on-disk `ckpt.disk`. If
    ///    the active journal segment has moved past `disk` while memory
    ///    `next_off` is ahead, force entries and flush checkpoint first so GC
    ///    cannot drop journal bytes whose ledger files are not yet durable.
    pub fn finish_mutation(&self, pending: PendingMutation, end_off: u64) -> Result<()> {
        // 1. Journal byte range covered by this record.
        let start_off = end_off
            .checked_sub(pending.rec_len)
            .ok_or_else(|| Error::Codec("journal end_off shorter than record".into()))?;
        let rec = pending.rec;
        let ledger_id = rec.ledger_id();

        // 2. Same-ledger finishes must apply in journal-offset order.
        let entries_path = {
            self.ledger_apply.begin(ledger_id, start_off);
            let path_res = self.apply_and_persist(&rec);
            self.ledger_apply.end(ledger_id, start_off);
            path_res?
        };

        // 3. Async entries durability; ack does not wait on this force.
        let needs_entries = entries_path.is_some();
        if let Some(path) = entries_path {
            self.entries.mark_dirty(&path);
        }

        // 4. Global ordered memory tip (`next_off`); may defer disk rewrite for adds.
        {
            let mut ckpt = self.ckpt.lock().expect("ckpt");
            ckpt.advance(&self.root, start_off, end_off, needs_entries)?;
        }

        // 5. Never GC past durable ledger data; catch up before dropping sealed journal.
        {
            let need_catch_up = {
                let ckpt = self.ckpt.lock().expect("ckpt");
                ckpt.next_off > ckpt.disk && self.journal.active_start() > ckpt.disk
            };
            if need_catch_up {
                self.entries.force_all()?;
                let mut ckpt = self.ckpt.lock().expect("ckpt");
                if ckpt.next_off > ckpt.disk {
                    let off = ckpt.next_off;
                    ckpt.write_to(&self.root, off)?;
                }
                let cp = ckpt.disk;
                drop(ckpt);
                self.journal.schedule_gc(cp);
            } else {
                let cp = self.ckpt.lock().expect("ckpt").disk;
                self.journal.schedule_gc(cp);
            }
        }
        Ok(())
    }

    /// Apply `rec` to memory then write ledger disk (no entries `sync_all`).
    fn apply_and_persist(&self, rec: &Rec) -> Result<Option<PathBuf>> {
        if let Rec::Add {
            ledger_id,
            entry_id,
            ..
        } = rec
        {
            // Re-hydrate if a prior force cleared the payload between prepare and apply.
            self.hydrate_for_prepare(*ledger_id, *entry_id)?;
        }
        self.state.apply(rec.clone())?;
        self.persist_write(rec)
    }

    /// Write ledger disk without entries `sync_all`. Returns path to force for adds.
    fn persist_write(&self, rec: &Rec) -> Result<Option<PathBuf>> {
        match rec {
            Rec::Create { ledger_id, .. }
            | Rec::Fence { ledger_id, .. }
            | Rec::ExplicitLac { ledger_id, .. } => {
                let led = self
                    .state
                    .get_cloned(*ledger_id)
                    .ok_or(Error::NotFound(*ledger_id))?;
                self.storage.persist_meta(*ledger_id, &led)?;
                Ok(None)
            }
            Rec::Add {
                ledger_id,
                entry_id,
                payload,
                lac,
                ..
            } => {
                // Serialize with compact so the slot cannot record a pre-rewrite location.
                let _compact = self.compact_mu.lock().expect("compact mu");
                let _gate = self.storage_rw.read().expect("storage rw");
                // Rec already carries the durable payload applied to memory.
                let entry = Entry::new(*ledger_id, *entry_id, *lac, payload.clone());
                let loc = self.storage.append_entry(*ledger_id, &entry)?;
                self.remember_payload(*ledger_id, *entry_id, payload.clone());
                self.state
                    .set_entry_disk_log(*ledger_id, *entry_id, loc.log_id, loc.offset, *lac)?;
                Ok(Some(loc.path))
            }
            Rec::Delete { ledger_id } => {
                // Rewrite while old files stay readable, then reload slots and unlink.
                let _compact = self.compact_mu.lock().expect("compact mu");
                self.storage.delete_ledger(*ledger_id)?;
                let _gate = self.storage_rw.write().expect("storage rw");
                // Compact rewrites remaining ledgers onto a new entrylog; refresh slots.
                self.storage.reload_shared_slots(&self.state)?;
                self.storage.drop_obsolete_shared_logs()?;
                Ok(None)
            }
        }
    }

    /// Ensure conflict-check payload is in RAM; disk I/O runs outside the shard lock.
    ///
    /// Holds the shared storage lock from location lookup through the seek so
    /// compact cannot unlink the old log under this hydrate.
    fn hydrate_for_prepare(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<()> {
        if let Some(p) = self.recall_payload(ledger_id, entry_id) {
            let _ = self.state.install_payload(ledger_id, entry_id, p);
        }
        let _gate = self.storage_rw.read().expect("storage rw");
        let Some((log_id, offset)) = self.state.hydrate_loc(ledger_id, entry_id)? else {
            return Ok(());
        };
        let entry = self.storage.read_loc(ledger_id, entry_id, log_id, offset)?;
        drop(_gate);
        self.state
            .install_payload(ledger_id, entry_id, entry.payload)?;
        self.hydrate_total.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn remember_payload(&self, ledger_id: LedgerId, entry_id: EntryId, payload: Bytes) {
        let mut g = self.recent_payloads.lock().expect("recent payloads");
        if let Some(pos) = g
            .iter()
            .position(|(l, e, _)| *l == ledger_id && *e == entry_id)
        {
            g.remove(pos);
        }
        g.push_back((ledger_id, entry_id, payload));
        while g.len() > RECENT_PAYLOAD_CAP {
            g.pop_front();
        }
    }

    fn recall_payload(&self, ledger_id: LedgerId, entry_id: EntryId) -> Option<Bytes> {
        self.recent_payloads
            .lock()
            .expect("recent payloads")
            .iter()
            .rev()
            .find(|(l, e, _)| *l == ledger_id && *e == entry_id)
            .map(|(_, _, p)| p.clone())
    }

    fn master_key_for(&self, ledger_id: LedgerId) -> Result<Vec<u8>> {
        self.state.master_key(ledger_id)
    }

    #[cfg(test)]
    fn journal_force_count(&self) -> u64 {
        self.journal.force_total()
    }

    #[cfg(test)]
    fn entries_force_count(&self) -> u64 {
        self.entries.force_total()
    }
}

impl Drop for LocalBookie {
    fn drop(&mut self) {
        // Coalesced checkpoint: catch the file up on clean shutdown.
        let _ = self.flush();
    }
}

impl Bookie for LocalBookie {
    fn create_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        LocalBookie::create_ledger(self, ledger_id, master_key)
    }

    fn add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: &[u8],
    ) -> Result<()> {
        LocalBookie::add_entry(self, ledger_id, entry_id, lac, payload, master_key)
    }

    fn recovery_add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: &[u8],
    ) -> Result<()> {
        LocalBookie::recovery_add_entry(self, ledger_id, entry_id, lac, payload, master_key)
    }

    fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        LocalBookie::read_entry(self, ledger_id, entry_id)
    }

    fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>> {
        LocalBookie::read_entries(self, ledger_id, from_entry_id, max)
    }

    fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        LocalBookie::list_entries(self, ledger_id)
    }

    fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        LocalBookie::fence_ledger(self, ledger_id, master_key)
    }

    fn set_explicit_lac(&self, ledger_id: LedgerId, lac: i64, master_key: &[u8]) -> Result<()> {
        LocalBookie::set_explicit_lac(self, ledger_id, lac, master_key)
    }

    fn read_last_confirmed(&self, ledger_id: LedgerId) -> Result<i64> {
        LocalBookie::read_last_confirmed(self, ledger_id)
    }

    fn last_entry_id(&self, ledger_id: LedgerId) -> Result<i64> {
        LocalBookie::last_entry_id(self, ledger_id)
    }

    fn is_fenced(&self, ledger_id: LedgerId) -> Result<bool> {
        LocalBookie::is_fenced(self, ledger_id)
    }

    fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
        LocalBookie::delete_ledger(self, ledger_id)
    }
}

impl LedgerStore for LocalBookie {
    fn create(
        &self,
        ledger_id: LedgerId,
        quorum: Quorum,
        ensemble: Ensemble,
        this_bookie: &BookieId,
    ) -> Result<()> {
        quorum
            .validate()
            .map_err(|e| Error::InvalidArgument(e.into()))?;
        if this_bookie != &self.bookie_id {
            return Err(Error::InvalidArgument("this_bookie mismatch".into()));
        }
        if !ensemble.iter().any(|b| b == this_bookie) {
            return Err(Error::InvalidArgument("this_bookie not in ensemble".into()));
        }
        if ensemble.len() != quorum.e as usize {
            return Err(Error::InvalidArgument("ensemble len must equal E".into()));
        }
        self.create_ledger(ledger_id, LEDGER_STORE_KEY)
    }

    fn append(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
    ) -> Result<()> {
        let key = self.master_key_for(ledger_id)?;
        self.add_entry(ledger_id, entry_id, lac, payload, &key)
    }

    fn fence(&self, ledger_id: LedgerId) -> Result<()> {
        let key = self.master_key_for(ledger_id)?;
        self.fence_ledger(ledger_id, &key)
    }

    fn recover(&self, ledger_id: LedgerId) -> Result<i64> {
        let key = self.master_key_for(ledger_id)?;
        self.fence_ledger(ledger_id, &key)?;
        self.last_entry_id(ledger_id)
    }

    fn close(&self, ledger_id: LedgerId, last_entry_id: i64) -> Result<()> {
        let last = self.last_entry_id(ledger_id)?;
        if last_entry_id < -1 || last_entry_id > last {
            return Err(Error::InvalidArgument("last_entry_id out of range".into()));
        }
        Ok(())
    }

    fn read(&self, ledger_id: LedgerId, from_entry_id: EntryId, max: usize) -> Result<Vec<Entry>> {
        self.read_entries(ledger_id, from_entry_id, max)
    }

    fn delete(&self, ledger_id: LedgerId) -> Result<()> {
        self.delete_ledger(ledger_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal::{list_journal_segments, segment_path};
    use std::fs::OpenOptions;
    use std::io::Write;
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::{Duration, Instant};
    use tempfile::tempdir;

    fn sync_batches() -> (JournalBatch, EntriesBatch) {
        (
            JournalBatch {
                max_delay: Duration::ZERO,
                max_records: 1,
                // Keep a single growing segment for replay-from-journal-alone tests.
                max_segment_bytes: 0,
            },
            EntriesBatch {
                max_delay: Duration::ZERO,
                max_records: 1,
            },
        )
    }

    fn open_sync(dir: &Path, id: impl Into<BookieId>) -> LocalBookie {
        let (j, e) = sync_batches();
        LocalBookie::open_with_batch(dir, id, j, e).unwrap()
    }

    fn open_sync_mode(dir: &Path, id: impl Into<BookieId>, mode: LedgerStorageMode) -> LocalBookie {
        let (j, e) = sync_batches();
        LocalBookie::open_with_mode(dir, id, j, e, disk::DEFAULT_LEDGER_FD_CACHE_MAX, mode).unwrap()
    }

    #[test]
    fn journal_durable_append_and_reopen() {
        let dir = tempdir().unwrap();
        let id = "b0".to_string();
        let key = b"secret";
        {
            let b = open_sync(dir.path(), id.clone());
            b.create_ledger(7, key).unwrap();
            b.add_entry(7, 0, -1, Bytes::from_static(b"hello"), key)
                .unwrap();
            b.add_entry(7, 1, 0, Bytes::from_static(b"world"), key)
                .unwrap();
        }
        let b = open_sync(dir.path(), id);
        let got = b.read_entries(7, 0, 10).unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].payload.as_ref(), b"hello");
        assert_eq!(b.last_entry_id(7).unwrap(), 1);
    }

    #[test]
    fn reopen_and_replay_from_journal_alone() {
        let dir = tempdir().unwrap();
        let id = "b0".to_string();
        let key = b"k";
        {
            let b = open_sync(dir.path(), id.clone());
            b.create_ledger(1, key).unwrap();
            b.add_entry(1, 0, -1, Bytes::from_static(b"a"), key)
                .unwrap();
            b.fence_ledger(1, key).unwrap();
            assert!(matches!(
                b.set_explicit_lac(1, 0, key),
                Err(Error::Fenced(1))
            ));
            b.recovery_add_entry(1, 5, 0, Bytes::from_static(b"tail"), key)
                .unwrap();
            b.flush().unwrap();
        }
        // Crash after journal force, before checkpoint caught storage: wipe ledgers + reset ckpt.
        let ledgers = dir.path().join("ledgers");
        if ledgers.exists() {
            fs::remove_dir_all(&ledgers).unwrap();
        }
        fs::create_dir_all(&ledgers).unwrap();
        fs::write(
            dir.path().join("journal").join("checkpoint"),
            0u64.to_le_bytes(),
        )
        .unwrap();

        let b = open_sync(dir.path(), id);
        assert!(b.is_fenced(1).unwrap());
        assert_eq!(b.read_entry(1, 0).unwrap().payload.as_ref(), b"a");
        assert_eq!(b.read_entry(1, 5).unwrap().payload.as_ref(), b"tail");
    }

    #[test]
    fn torn_journal_tail_is_truncated() {
        let dir = tempdir().unwrap();
        let id = "b0".to_string();
        let key = b"k";
        {
            let b = open_sync(dir.path(), id.clone());
            b.create_ledger(1, key).unwrap();
            b.add_entry(1, 0, -1, Bytes::from_static(b"ok"), key)
                .unwrap();
            b.flush().unwrap();
        }
        let jpath = segment_path(&dir.path().join("journal"), 0);
        {
            let mut f = OpenOptions::new().append(true).open(&jpath).unwrap();
            f.write_all(&[0x4f, 0x4c, 0x4a, 0x31, 0xff]).unwrap(); // partial OLJ1
        }
        let b = open_sync(dir.path(), id);
        assert_eq!(b.read_entry(1, 0).unwrap().payload.as_ref(), b"ok");
        b.add_entry(1, 1, 0, Bytes::from_static(b"more"), key)
            .unwrap();
    }

    #[test]
    fn delete_survives_replay() {
        let dir = tempdir().unwrap();
        let id = "b0".to_string();
        let key = b"k";
        {
            let b = open_sync(dir.path(), id.clone());
            b.create_ledger(3, key).unwrap();
            b.add_entry(3, 0, -1, Bytes::from_static(b"x"), key)
                .unwrap();
            b.delete_ledger(3).unwrap();
            b.flush().unwrap();
        }
        fs::remove_dir_all(dir.path().join("ledgers")).unwrap();
        fs::create_dir_all(dir.path().join("ledgers")).unwrap();
        fs::write(
            dir.path().join("journal").join("checkpoint"),
            0u64.to_le_bytes(),
        )
        .unwrap();
        let b = open_sync(dir.path(), id);
        assert!(matches!(b.read_entries(3, 0, 1), Err(Error::NotFound(3))));
    }

    /// Delete already removed the ledger dir, but the checkpoint file still sits
    /// before later Adds. Reopen must skip those Adds and keep the Delete.
    #[test]
    fn reopen_after_delete_with_stale_checkpoint() {
        let dir = tempdir().unwrap();
        let id = "b0".to_string();
        let key = b"k";
        let ckpt_path = dir.path().join("journal").join("checkpoint");
        {
            let b = open_sync(dir.path(), id.clone());
            b.create_ledger(1, key).unwrap();
            b.create_ledger(2, key).unwrap();
            b.add_entry(1, 0, -1, Bytes::from_static(b"a0"), key)
                .unwrap();
            b.add_entry(2, 0, -1, Bytes::from_static(b"b0"), key)
                .unwrap();
            b.flush().unwrap();
        }
        let stale = fs::read(&ckpt_path).unwrap();
        {
            let b = open_sync(dir.path(), id.clone());
            b.add_entry(1, 1, 0, Bytes::from_static(b"a1"), key)
                .unwrap();
            b.set_explicit_lac(1, 1, key).unwrap();
            b.delete_ledger(1).unwrap();
            b.flush().unwrap();
        }
        assert!(!dir.path().join("ledgers").join("1").exists());
        fs::write(&ckpt_path, &stale).unwrap();

        let b = open_sync(dir.path(), id);
        assert!(matches!(b.read_entries(1, 0, 1), Err(Error::NotFound(1))));
        assert_eq!(b.read_entry(2, 0).unwrap().payload.as_ref(), b"b0");
    }

    /// A missing ledger dir with no later Delete in the replay suffix is corruption.
    #[test]
    fn reopen_missing_ledger_without_delete_still_fails() {
        let dir = tempdir().unwrap();
        let id = "b0".to_string();
        let key = b"k";
        let ckpt_path = dir.path().join("journal").join("checkpoint");
        {
            let b = open_sync(dir.path(), id.clone());
            b.create_ledger(4, key).unwrap();
            b.add_entry(4, 0, -1, Bytes::from_static(b"x"), key)
                .unwrap();
            b.flush().unwrap();
        }
        let stale = fs::read(&ckpt_path).unwrap();
        {
            let b = open_sync(dir.path(), id.clone());
            b.add_entry(4, 1, 0, Bytes::from_static(b"y"), key).unwrap();
            b.flush().unwrap();
        }
        fs::remove_dir_all(dir.path().join("ledgers").join("4")).unwrap();
        fs::write(&ckpt_path, &stale).unwrap();

        let (j, e) = sync_batches();
        match LocalBookie::open_with_batch(dir.path(), id, j, e) {
            Err(Error::NotFound(4)) => {}
            Err(err) => panic!("expected NotFound(4), got {err}"),
            Ok(_) => panic!("expected NotFound(4) for a missing ledger with no Delete"),
        }
    }

    #[test]
    fn zero_batch_delay_forces_promptly() {
        let dir = tempdir().unwrap();
        // Dedicated flushers with max_delay=0 must not introduce an artificial wait.
        let journal = JournalBatch {
            max_delay: Duration::ZERO,
            max_records: 64,
            max_segment_bytes: 0,
        };
        let entries = EntriesBatch {
            max_delay: Duration::ZERO,
            max_records: 64,
        };
        let b = LocalBookie::open_with_batch(dir.path(), "b0", journal, entries).unwrap();
        let key = b"k";
        b.create_ledger(1, key).unwrap();
        let t0 = Instant::now();
        b.add_entry(1, 0, -1, Bytes::from_static(b"solo"), key)
            .unwrap();
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "max_delay=0 must force promptly: {elapsed:?}"
        );
        assert_eq!(b.read_entry(1, 0).unwrap().payload.as_ref(), b"solo");
    }

    #[test]
    fn group_commit_coalesces_forces() {
        let dir = tempdir().unwrap();
        let id = "b0".to_string();
        let b = Arc::new(
            LocalBookie::open_with_batch(
                dir.path(),
                id,
                JournalBatch::default(),
                EntriesBatch::default(),
            )
            .unwrap(),
        );
        let n = 16usize;
        // Pre-create so the timed batch only covers concurrent adds.
        for i in 0..n {
            let key = format!("k{i}").into_bytes();
            b.create_ledger(i as u64 + 1, &key).unwrap();
        }
        let j_before = b.journal_force_count();
        let e_before = b.entries_force_count();
        let barrier = Arc::new(Barrier::new(n));
        let mut handles = Vec::new();
        for i in 0..n {
            let b = Arc::clone(&b);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                let key = format!("k{i}").into_bytes();
                barrier.wait();
                b.add_entry(i as u64 + 1, 0, -1, Bytes::from(vec![i as u8]), &key)
                    .unwrap();
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // Adds ack on journal only; drain async entries force before counting.
        b.flush().unwrap();
        let add_journal = b.journal_force_count() - j_before;
        let add_entries = b.entries_force_count() - e_before;
        assert!(
            add_journal < n as u64,
            "expected journal coalescing: add_forces={add_journal} threads={n}"
        );
        assert!(
            add_entries < n as u64,
            "expected entries coalescing: add_forces={add_entries} threads={n}"
        );
        for i in 0..n {
            let got = b.read_entry(i as u64 + 1, 0).unwrap();
            assert_eq!(got.payload.as_ref(), &[i as u8]);
        }
    }

    /// `append_submit` returns without waiting; concurrent tickets still coalesce.
    #[test]
    fn append_submit_coalesces_without_blocking_submit() {
        let dir = tempdir().unwrap();
        let journal = JournalBatch {
            max_delay: Duration::from_millis(50),
            max_records: 64,
            max_segment_bytes: 0,
        };
        let b = Arc::new(
            LocalBookie::open_with_batch(dir.path(), "b0", journal, EntriesBatch::default())
                .unwrap(),
        );
        let n = 16usize;
        for i in 0..n {
            let key = format!("k{i}").into_bytes();
            b.create_ledger(i as u64 + 1, &key).unwrap();
        }
        let j_before = b.journal_force_count();
        let mut pending = Vec::with_capacity(n);
        let t_submit = Instant::now();
        for i in 0..n {
            let key = format!("k{i}").into_bytes();
            let prep = b
                .prepare_add_entry(i as u64 + 1, 0, -1, Bytes::from(vec![i as u8]), &key)
                .unwrap()
                .expect("add needs journal");
            pending.push(prep);
        }
        // Submits must not wait for sync_data (batch window is 50ms).
        assert!(
            t_submit.elapsed() < Duration::from_millis(40),
            "prepare/submit blocked too long: {:?}",
            t_submit.elapsed()
        );
        let mut finishes = Vec::with_capacity(n);
        for (pend, ticket) in pending {
            let end = ticket.wait().unwrap();
            finishes.push((pend, end));
        }
        for (pend, end) in finishes {
            b.finish_mutation(pend, end).unwrap();
        }
        b.flush().unwrap();
        let add_journal = b.journal_force_count() - j_before;
        assert!(
            add_journal < n as u64,
            "expected journal coalescing via submit: add_forces={add_journal} n={n}"
        );
        for i in 0..n {
            assert_eq!(
                b.read_entry(i as u64 + 1, 0).unwrap().payload.as_ref(),
                &[i as u8]
            );
        }
    }

    #[test]
    fn group_commit_forces_at_max_records() {
        let dir = tempdir().unwrap();
        // Fast creates (no delay), then concurrent adds with a high delay so
        // only max_records can release the flusher promptly.
        {
            let (j, e) = sync_batches();
            let b = LocalBookie::open_with_batch(dir.path(), "b0", j, e).unwrap();
            let n = 8usize;
            for i in 0..n {
                let key = format!("k{i}").into_bytes();
                b.create_ledger(i as u64 + 1, &key).unwrap();
            }
        }
        let n = 8usize;
        let journal = JournalBatch {
            max_delay: Duration::from_secs(30),
            max_records: 4,
            max_segment_bytes: 0,
        };
        let entries = EntriesBatch {
            max_delay: Duration::from_secs(30),
            max_records: 4,
        };
        let b = Arc::new(LocalBookie::open_with_batch(dir.path(), "b0", journal, entries).unwrap());
        let j_before = b.journal_force_count();
        let e_before = b.entries_force_count();
        let barrier = Arc::new(Barrier::new(n));
        let mut handles = Vec::new();
        for i in 0..n {
            let b = Arc::clone(&b);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                let key = format!("k{i}").into_bytes();
                barrier.wait();
                b.add_entry(i as u64 + 1, 0, -1, Bytes::from(vec![i as u8]), &key)
                    .unwrap();
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        b.flush().unwrap();
        let add_journal = b.journal_force_count() - j_before;
        let add_entries = b.entries_force_count() - e_before;
        assert!(
            add_journal <= (n as u64).div_ceil(4) + 1,
            "expected count-triggered journal batches: add_forces={add_journal}"
        );
        assert!(
            add_entries <= (n as u64).div_ceil(4) + 1,
            "expected count-triggered entries batches: add_forces={add_entries}"
        );
    }

    #[test]
    fn index_seek_read_after_reopen() {
        let dir = tempdir().unwrap();
        let key = b"secret";
        let index_path = dir.path().join("ledgers/1/index.bin");
        {
            let b = open_sync_mode(dir.path(), "b0", LedgerStorageMode::Files);
            b.create_ledger(1, key).unwrap();
            for i in 0..20u64 {
                b.add_entry(1, i, i as i64 - 1, Bytes::from(format!("p{i}")), key)
                    .unwrap();
            }
            assert!(index_path.exists());
            let len = fs::metadata(&index_path).unwrap().len();
            assert_eq!(len, 4 + 20 * 24);
            // Hot path dropped payloads; still readable via seek.
            assert_eq!(b.read_entry(1, 0).unwrap().payload.as_ref(), b"p0");
            assert_eq!(b.read_entry(1, 19).unwrap().payload.as_ref(), b"p19");
            assert_eq!(b.read_last_confirmed(1).unwrap(), 18);
        }
        let b = open_sync_mode(dir.path(), "b0", LedgerStorageMode::Files);
        assert_eq!(b.read_entry(1, 7).unwrap().payload.as_ref(), b"p7");
        let batch = b.read_entries(1, 18, 5).unwrap();
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[1].payload.as_ref(), b"p19");
    }

    #[test]
    fn cookie_mismatch_refuses_open() {
        let dir = tempdir().unwrap();
        open_sync(dir.path(), "b0");
        let (j, e) = sync_batches();
        match LocalBookie::open_with_batch(dir.path(), "b1", j, e) {
            Err(Error::InvalidArgument(_)) => {}
            Err(err) => panic!("expected InvalidArgument, got {err}"),
            Ok(_) => panic!("expected cookie mismatch error"),
        }
    }

    #[test]
    fn journal_rotates_and_gcs_sealed_segments() {
        let dir = tempdir().unwrap();
        let key = b"k";
        let journal = JournalBatch {
            max_delay: Duration::ZERO,
            max_records: 1,
            max_segment_bytes: 400,
        };
        let entries = EntriesBatch {
            max_delay: Duration::ZERO,
            max_records: 1,
        };
        let jdir = dir.path().join("journal");
        {
            let b = LocalBookie::open_with_batch(dir.path(), "b0", journal, entries).unwrap();
            b.create_ledger(1, key).unwrap();
            let mut saw_rotate = false;
            for i in 0..60u64 {
                b.add_entry(1, i, i as i64 - 1, Bytes::from(vec![1u8; 24]), key)
                    .unwrap();
                if b.journal.active_start() > 0 {
                    saw_rotate = true;
                }
            }
            assert!(saw_rotate, "expected segment rotation (active_start > 0)");
            // Flush waits for background journal GC to catch the on-disk checkpoint.
            b.flush().unwrap();
            let segs = list_journal_segments(&jdir).unwrap();
            // Checkpoint covers sealed segments ⇒ GC leaves the active file.
            assert_eq!(
                segs.last().map(|(s, _)| *s),
                Some(b.journal.active_start()),
                "active segment must remain"
            );
            assert!(
                segs.iter().all(|(s, _)| *s >= b.journal.active_start()),
                "no segment should start before active after GC: {segs:?}"
            );
            assert_eq!(b.last_entry_id(1).unwrap(), 59);
        }
        let b = LocalBookie::open_with_batch(dir.path(), "b0", journal, entries).unwrap();
        assert_eq!(b.read_entry(1, 0).unwrap().payload.as_ref(), &[1u8; 24]);
        assert_eq!(b.read_entry(1, 59).unwrap().payload.as_ref(), &[1u8; 24]);
    }

    #[test]
    fn journal_max_segment_zero_disables_rotate() {
        let dir = tempdir().unwrap();
        let key = b"k";
        let journal = JournalBatch {
            max_delay: Duration::ZERO,
            max_records: 1,
            max_segment_bytes: 0,
        };
        let entries = EntriesBatch {
            max_delay: Duration::ZERO,
            max_records: 1,
        };
        let b = LocalBookie::open_with_batch(dir.path(), "b0", journal, entries).unwrap();
        b.create_ledger(1, key).unwrap();
        for i in 0..40u64 {
            b.add_entry(1, i, i as i64 - 1, Bytes::from(vec![2u8; 32]), key)
                .unwrap();
        }
        let segs = list_journal_segments(&dir.path().join("journal")).unwrap();
        assert_eq!(segs.len(), 1, "rotate disabled ⇒ single segment");
        let len = fs::metadata(&segs[0].1).unwrap().len();
        assert!(len > 400, "single segment should keep growing, len={len}");
    }

    #[test]
    fn migrates_legacy_journal_log_on_open() {
        let dir = tempdir().unwrap();
        let key = b"k";
        {
            let (j, e) = sync_batches();
            let b = LocalBookie::open_with_batch(dir.path(), "b0", j, e).unwrap();
            b.create_ledger(1, key).unwrap();
            b.add_entry(1, 0, -1, Bytes::from_static(b"legacy"), key)
                .unwrap();
        }
        let jdir = dir.path().join("journal");
        let modern = segment_path(&jdir, 0);
        assert!(modern.exists());
        // Rename back to legacy name to simulate an old data dir.
        let legacy = jdir.join("journal.log");
        fs::rename(&modern, &legacy).unwrap();
        assert!(legacy.exists());
        let (j, e) = sync_batches();
        let b = LocalBookie::open_with_batch(dir.path(), "b0", j, e).unwrap();
        assert!(!legacy.exists());
        assert!(segment_path(&jdir, 0).exists());
        assert_eq!(b.read_entry(1, 0).unwrap().payload.as_ref(), b"legacy");
    }

    #[test]
    fn same_ledger_concurrent_adds_and_fence_stay_consistent() {
        let dir = tempdir().unwrap();
        let key = b"k";
        let b = Arc::new(open_sync(dir.path(), "b0"));
        b.create_ledger(1, key).unwrap();
        // Concurrent adds on one ledger: apply gate keeps journal-order FIFO.
        let barrier = Arc::new(Barrier::new(2));
        let b0 = Arc::clone(&b);
        let barrier0 = Arc::clone(&barrier);
        let t0 = thread::spawn(move || {
            barrier0.wait();
            b0.add_entry(1, 0, -1, Bytes::from_static(b"e0"), key)
                .unwrap();
        });
        let b1 = Arc::clone(&b);
        let barrier1 = Arc::clone(&barrier);
        let t1 = thread::spawn(move || {
            barrier1.wait();
            b1.add_entry(1, 1, 0, Bytes::from_static(b"e1"), key)
                .unwrap();
        });
        t0.join().unwrap();
        t1.join().unwrap();
        assert_eq!(b.read_entry(1, 0).unwrap().payload.as_ref(), b"e0");
        assert_eq!(b.read_entry(1, 1).unwrap().payload.as_ref(), b"e1");
        assert_eq!(b.last_entry_id(1).unwrap(), 1);

        // Fence after both adds; a later normal add must see Fenced.
        b.fence_ledger(1, key).unwrap();
        assert!(b.is_fenced(1).unwrap());
        match b.add_entry(1, 2, 1, Bytes::from_static(b"e2"), key) {
            Err(Error::Fenced(_)) => {}
            other => panic!("expected Fenced after fence, got {other:?}"),
        }
        // Recovery add still allowed and uses the same per-ledger gate.
        b.recovery_add_entry(1, 2, 1, Bytes::from_static(b"e2"), key)
            .unwrap();
        assert_eq!(b.read_entry(1, 2).unwrap().payload.as_ref(), b"e2");
    }

    #[test]
    fn checkpoint_coalesces_disk_writes() {
        let dir = tempdir().unwrap();
        let key = b"k";
        // Disable rotate so GC does not force catch-up writes mid-test.
        let journal = JournalBatch {
            max_delay: Duration::ZERO,
            max_records: 1,
            max_segment_bytes: 0,
        };
        let entries = EntriesBatch {
            max_delay: Duration::ZERO,
            max_records: 1,
        };
        let b = LocalBookie::open_with_batch(dir.path(), "b0", journal, entries).unwrap();
        b.create_ledger(1, key).unwrap();
        let writes_before = b.admin_snapshot(0).checkpoint_writes;
        let n = 40u64;
        for i in 0..n {
            b.add_entry(1, i, i as i64 - 1, Bytes::from(vec![3u8; 64]), key)
                .unwrap();
        }
        let writes_after = b.admin_snapshot(0).checkpoint_writes;
        let delta = writes_after.saturating_sub(writes_before);
        assert!(
            delta < n,
            "expected coalesced checkpoint writes: delta={delta} adds={n}"
        );
        // Memory cursor advanced; flush should catch the file up if needed.
        b.flush().unwrap();
        let snap = b.admin_snapshot(0);
        assert_eq!(snap.checkpoint_disk, snap.journal_len);
    }

    #[test]
    fn flush_stats_increase_after_adds() {
        let dir = tempdir().unwrap();
        let key = b"k";
        let b = open_sync(dir.path(), "b0");
        let before = b.admin_snapshot(0);
        b.create_ledger(1, key).unwrap();
        b.add_entry(1, 0, -1, Bytes::from_static(b"x"), key)
            .unwrap();
        // Journal force is on the ack path; entries force is async until flush.
        let mid = b.admin_snapshot(0);
        assert!(
            mid.journal_force_total > before.journal_force_total,
            "journal_force_total must increase"
        );
        assert!(mid.journal_len > before.journal_len);
        b.flush().unwrap();
        let after = b.admin_snapshot(0);
        assert!(
            after.entries_force_total > before.entries_force_total,
            "entries_force_total must increase after flush"
        );
    }

    #[test]
    fn default_open_uses_shared_log() {
        let dir = tempdir().unwrap();
        let b = open_sync(dir.path(), "b0");
        b.create_ledger(1, b"k").unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("storage_mode")).unwrap(),
            LedgerStorageMode::SharedLog.as_str()
        );
        assert!(dir.path().join("entrylog").exists());
        assert!(dir.path().join("index-rocksdb").exists());
        assert!(!dir.path().join("ledgers/1/entries.bin").exists());
    }

    #[test]
    fn shared_log_append_reopen_and_delete() {
        let dir = tempdir().unwrap();
        let key = b"k";
        {
            let b = open_sync_mode(dir.path(), "b0", LedgerStorageMode::SharedLog);
            b.create_ledger(1, key).unwrap();
            b.create_ledger(2, key).unwrap();
            for i in 0..8u64 {
                b.add_entry(1, i, i as i64 - 1, Bytes::from(format!("a{i}")), key)
                    .unwrap();
                b.add_entry(2, i, i as i64 - 1, Bytes::from(format!("b{i}")), key)
                    .unwrap();
            }
            assert!(!dir.path().join("ledgers/1/entries.bin").exists());
            assert!(!dir.path().join("ledgers/1/index.bin").exists());
            assert!(dir.path().join("index-rocksdb").exists());
            assert!(dir.path().join("entrylog").exists());
            b.delete_ledger(2).unwrap();
            // Compact after delete must not leave live slots pointing at removed logs.
            assert_eq!(b.read_entry(1, 3).unwrap().payload.as_ref(), b"a3");
            assert_eq!(b.last_entry_id(1).unwrap(), 7);
            b.flush().unwrap();
        }
        let b = open_sync_mode(dir.path(), "b0", LedgerStorageMode::SharedLog);
        assert_eq!(b.read_entry(1, 3).unwrap().payload.as_ref(), b"a3");
        assert!(matches!(b.read_entries(2, 0, 1), Err(Error::NotFound(2))));
        assert_eq!(b.last_entry_id(1).unwrap(), 7);
    }

    #[test]
    fn shared_log_read_survives_concurrent_delete_compact() {
        let dir = tempdir().unwrap();
        let key = b"k";
        let b = Arc::new(open_sync_mode(
            dir.path(),
            "b0",
            LedgerStorageMode::SharedLog,
        ));
        b.create_ledger(1, key).unwrap();
        b.create_ledger(2, key).unwrap();
        for i in 0..32u64 {
            b.add_entry(1, i, i as i64 - 1, Bytes::from(format!("a{i}")), key)
                .unwrap();
            b.add_entry(2, i, i as i64 - 1, Bytes::from(format!("b{i}")), key)
                .unwrap();
        }
        let reader = Arc::clone(&b);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_r = Arc::clone(&stop);
        let t = thread::spawn(move || {
            while !stop_r.load(Ordering::Relaxed) {
                for i in 0..32u64 {
                    let got = reader.read_entry(1, i).expect("surviving ledger readable");
                    assert_eq!(got.payload.as_ref(), format!("a{i}").as_bytes());
                }
            }
        });
        b.delete_ledger(2).unwrap();
        stop.store(true, Ordering::Relaxed);
        t.join().unwrap();
        assert_eq!(b.read_entry(1, 31).unwrap().payload.as_ref(), b"a31");
    }

    #[test]
    fn shared_log_replay_from_journal_alone() {
        let dir = tempdir().unwrap();
        let key = b"k";
        {
            let b = open_sync_mode(dir.path(), "b0", LedgerStorageMode::SharedLog);
            b.create_ledger(1, key).unwrap();
            b.add_entry(1, 0, -1, Bytes::from_static(b"a"), key)
                .unwrap();
            b.add_entry(1, 1, 0, Bytes::from_static(b"b"), key).unwrap();
            b.flush().unwrap();
        }
        for name in ["ledgers", "entrylog", "index-rocksdb"] {
            let p = dir.path().join(name);
            if p.exists() {
                fs::remove_dir_all(&p).unwrap();
            }
        }
        fs::create_dir_all(dir.path().join("ledgers")).unwrap();
        fs::write(
            dir.path().join("journal").join("checkpoint"),
            0u64.to_le_bytes(),
        )
        .unwrap();
        let b = open_sync_mode(dir.path(), "b0", LedgerStorageMode::SharedLog);
        assert_eq!(b.read_entry(1, 0).unwrap().payload.as_ref(), b"a");
        assert_eq!(b.read_entry(1, 1).unwrap().payload.as_ref(), b"b");
    }

    #[test]
    fn storage_mode_cookie_mismatch_refuses_open() {
        let dir = tempdir().unwrap();
        open_sync_mode(dir.path(), "b0", LedgerStorageMode::Files);
        let (j, e) = sync_batches();
        match LocalBookie::open_with_mode(
            dir.path(),
            "b0",
            j,
            e,
            disk::DEFAULT_LEDGER_FD_CACHE_MAX,
            LedgerStorageMode::SharedLog,
        ) {
            Err(Error::InvalidArgument(_)) => {}
            Err(err) => panic!("expected InvalidArgument, got {err}"),
            Ok(_) => panic!("expected storage_mode cookie mismatch"),
        }
    }
}
