//! Local directory Bookie: OLJ1 journal (group commit) + checkpoint + ledger dirs.
//!
//! Durability pipeline (design §5):
//! `prepare` → journal append + **group** `sync_all` → ordered `apply` + write →
//! entries **group** `sync_all` (adds) → ordered checkpoint.
//! Ack returns only after journal force **and** (for adds) entries force cover the record,
//! then checkpoint advances.
//!
//! Layout:
//! ```text
//! {root}/
//!   bookie_id
//!   journal/journal.log
//!   journal/checkpoint
//!   ledgers/{ledgerId}/meta.json
//!   ledgers/{ledgerId}/entries.bin
//! ```

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::disk;
use crate::error::{Error, Result};
use crate::journal;
use crate::state::{BookieState, Rec};
use crate::store::{Bookie, LedgerStore};
use crate::types::{BookieId, Ensemble, Entry, EntryId, LedgerId, Quorum};

/// Default master key used by the [`LedgerStore`] bridge (smoke / in-process).
const LEDGER_STORE_KEY: &[u8] = b"ledger-store-key";

/// Shared default delay for journal and entries group commit.
const DEFAULT_BATCH_DELAY: Duration = Duration::from_millis(5);
/// Shared default waiter threshold for journal and entries group commit.
const DEFAULT_BATCH_MAX_RECORDS: usize = 64;

fn validate_batch_max(kind: &str, max_records: usize) -> Result<()> {
    if max_records == 0 {
        return Err(Error::InvalidArgument(format!(
            "{kind} max_records must be >= 1"
        )));
    }
    Ok(())
}

/// Journal group-commit batching: wait up to `max_delay` or `max_records` waiters, then one force.
///
/// Ack still returns only after a `sync_all` covers that record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JournalBatch {
    /// Max time to wait before forcing the current batch (`0` = force as soon as a flusher runs).
    pub max_delay: Duration,
    /// Force when at least this many waiters are pending (must be >= 1).
    pub max_records: usize,
}

impl Default for JournalBatch {
    fn default() -> Self {
        Self {
            // Enough to absorb concurrent RPC bursts without stacking solo-write latency too hard.
            max_delay: DEFAULT_BATCH_DELAY,
            max_records: DEFAULT_BATCH_MAX_RECORDS,
        }
    }
}

impl JournalBatch {
    fn validated(self) -> Result<Self> {
        validate_batch_max("journal", self.max_records)?;
        Ok(self)
    }
}

/// Entries (`entries.bin`) group-commit batching: separate knobs from [`JournalBatch`].
///
/// Ack still returns only after a `sync_all` covers that add's file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntriesBatch {
    /// Max time to wait before forcing the current batch (`0` = force as soon as a flusher runs).
    pub max_delay: Duration,
    /// Force when at least this many waiters are pending (must be >= 1).
    pub max_records: usize,
}

impl Default for EntriesBatch {
    fn default() -> Self {
        Self {
            max_delay: DEFAULT_BATCH_DELAY,
            max_records: DEFAULT_BATCH_MAX_RECORDS,
        }
    }
}

impl EntriesBatch {
    fn validated(self) -> Result<Self> {
        validate_batch_max("entries", self.max_records)?;
        Ok(self)
    }
}

/// Shared force state for journal group commit.
struct JournalForceState {
    /// Bytes written to the journal file (logical end).
    written_off: u64,
    /// Highest offset known durable after `sync_all`.
    forced_off: u64,
    /// Waiters blocked in [`GroupJournal::append_force`].
    waiters: usize,
    /// A thread is currently running the batch wait + `sync_all`.
    flushing: bool,
    /// Sticky flush failure shared with waiters in the batch.
    last_err: Option<String>,
    #[cfg(test)]
    force_count: u64,
}

/// Append-only journal with timed / count-based group commit.
struct GroupJournal {
    file: Mutex<File>,
    force: Mutex<JournalForceState>,
    cv: Condvar,
    batch: JournalBatch,
}

impl GroupJournal {
    fn open(path: &Path, start_off: u64, batch: JournalBatch) -> Result<Self> {
        let batch = batch.validated()?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path)?;
        Ok(Self {
            file: Mutex::new(file),
            force: Mutex::new(JournalForceState {
                written_off: start_off,
                forced_off: start_off,
                waiters: 0,
                flushing: false,
                last_err: None,
                #[cfg(test)]
                force_count: 0,
            }),
            cv: Condvar::new(),
            batch,
        })
    }

    /// Append `bytes` and block until a `sync_all` covers `end_off`.
    ///
    /// Returns the journal end offset after this record (checkpoint candidate).
    fn append_force(&self, bytes: &[u8]) -> Result<u64> {
        let end_off = {
            let mut f = self.file.lock().expect("journal file");
            f.seek(SeekFrom::End(0))?;
            f.write_all(bytes)?;
            let end = f.stream_position()?;
            let mut st = self.force.lock().expect("journal force");
            st.written_off = end;
            st.waiters += 1;
            st.last_err = None;
            if st.waiters >= self.batch.max_records {
                // Wake the flusher early when the count threshold is hit.
                self.cv.notify_all();
            }
            end
        };

        let mut st = self.force.lock().expect("journal force");
        loop {
            if let Some(msg) = st.last_err.clone() {
                st.waiters = st.waiters.saturating_sub(1);
                return Err(Error::Io(std::io::Error::other(msg)));
            }
            if st.forced_off >= end_off {
                st.waiters = st.waiters.saturating_sub(1);
                return Ok(end_off);
            }
            if st.flushing {
                st = self.cv.wait(st).expect("journal cv");
                continue;
            }
            st.flushing = true;
            st = wait_batch_window(
                st,
                &self.cv,
                self.batch.max_delay,
                self.batch.max_records,
                |s| s.waiters,
                |s| s.forced_off >= end_off || s.last_err.is_some(),
            );
            if st.forced_off >= end_off || st.last_err.is_some() {
                st.flushing = false;
                self.cv.notify_all();
                continue;
            }
            let sync_to = st.written_off;
            drop(st);
            let sync_res = {
                let f = self.file.lock().expect("journal file");
                f.sync_all()
            };
            st = self.force.lock().expect("journal force");
            st.flushing = false;
            match sync_res {
                Ok(()) => {
                    st.forced_off = sync_to;
                    #[cfg(test)]
                    {
                        st.force_count += 1;
                    }
                }
                Err(e) => {
                    st.last_err = Some(e.to_string());
                }
            }
            self.cv.notify_all();
        }
    }

    /// Best-effort final force (graceful shutdown).
    fn force_all(&self) -> Result<()> {
        let sync_to = {
            let st = self.force.lock().expect("journal force");
            if st.forced_off >= st.written_off {
                return Ok(());
            }
            st.written_off
        };
        {
            let f = self.file.lock().expect("journal file");
            f.sync_all()?;
        }
        let mut st = self.force.lock().expect("journal force");
        st.forced_off = sync_to.max(st.forced_off);
        #[cfg(test)]
        {
            st.force_count += 1;
        }
        self.cv.notify_all();
        Ok(())
    }

    #[cfg(test)]
    fn force_count(&self) -> u64 {
        self.force.lock().expect("journal force").force_count
    }

    fn written_off(&self) -> u64 {
        self.force.lock().expect("journal force").written_off
    }
}

/// Shared force state for entries.bin group commit.
struct EntriesForceState {
    /// Paths written since the last completed force.
    dirty: HashSet<PathBuf>,
    /// Monotonic ticket assigned when a waiter registers.
    next_ticket: u64,
    /// Highest ticket covered by a completed force.
    forced_ticket: u64,
    waiters: usize,
    flushing: bool,
    last_err: Option<String>,
    #[cfg(test)]
    force_count: u64,
}

/// Timed / count-based group `sync_all` over dirty `entries.bin` paths.
struct GroupEntries {
    force: Mutex<EntriesForceState>,
    cv: Condvar,
    batch: EntriesBatch,
}

impl GroupEntries {
    fn new(batch: EntriesBatch) -> Result<Self> {
        let batch = batch.validated()?;
        Ok(Self {
            force: Mutex::new(EntriesForceState {
                dirty: HashSet::new(),
                next_ticket: 0,
                forced_ticket: 0,
                waiters: 0,
                flushing: false,
                last_err: None,
                #[cfg(test)]
                force_count: 0,
            }),
            cv: Condvar::new(),
            batch,
        })
    }

    /// Register `path` as dirty and block until a force covers this waiter's ticket.
    fn force_path(&self, path: &Path) -> Result<()> {
        let ticket = {
            let mut st = self.force.lock().expect("entries force");
            st.dirty.insert(path.to_path_buf());
            st.next_ticket += 1;
            let ticket = st.next_ticket;
            st.waiters += 1;
            st.last_err = None;
            if st.waiters >= self.batch.max_records {
                self.cv.notify_all();
            }
            ticket
        };

        let mut st = self.force.lock().expect("entries force");
        loop {
            if let Some(msg) = st.last_err.clone() {
                st.waiters = st.waiters.saturating_sub(1);
                return Err(Error::Io(std::io::Error::other(msg)));
            }
            if st.forced_ticket >= ticket {
                st.waiters = st.waiters.saturating_sub(1);
                return Ok(());
            }
            if st.flushing {
                st = self.cv.wait(st).expect("entries cv");
                continue;
            }
            st.flushing = true;
            st = wait_batch_window(
                st,
                &self.cv,
                self.batch.max_delay,
                self.batch.max_records,
                |s| s.waiters,
                |s| s.forced_ticket >= ticket || s.last_err.is_some(),
            );
            if st.forced_ticket >= ticket || st.last_err.is_some() {
                st.flushing = false;
                self.cv.notify_all();
                continue;
            }
            let paths: Vec<PathBuf> = st.dirty.drain().collect();
            let sync_to = st.next_ticket;
            drop(st);
            let sync_res: Result<()> = paths
                .iter()
                .try_for_each(|p| disk::sync_file_and_parent(p));
            st = self.force.lock().expect("entries force");
            st.flushing = false;
            match sync_res {
                Ok(()) => {
                    st.forced_ticket = sync_to;
                    #[cfg(test)]
                    {
                        st.force_count += 1;
                    }
                }
                Err(e) => {
                    // Re-queue failed paths so a later force can retry.
                    st.dirty.extend(paths);
                    st.last_err = Some(e.to_string());
                }
            }
            self.cv.notify_all();
        }
    }

    /// Best-effort final force of remaining dirty entry files (graceful shutdown).
    fn force_all(&self) -> Result<()> {
        let paths = {
            let mut st = self.force.lock().expect("entries force");
            if st.dirty.is_empty() {
                return Ok(());
            }
            st.dirty.drain().collect::<Vec<_>>()
        };
        for p in &paths {
            disk::sync_file_and_parent(p)?;
        }
        let mut st = self.force.lock().expect("entries force");
        st.forced_ticket = st.next_ticket;
        #[cfg(test)]
        {
            st.force_count += 1;
        }
        self.cv.notify_all();
        Ok(())
    }

    #[cfg(test)]
    fn force_count(&self) -> u64 {
        self.force.lock().expect("entries force").force_count
    }
}

/// Wait up to `max_delay` or until `max_records` waiters / `done`, then return the guard.
fn wait_batch_window<'a, T>(
    mut st: MutexGuard<'a, T>,
    cv: &Condvar,
    max_delay: Duration,
    max_records: usize,
    waiters: impl Fn(&T) -> usize,
    done: impl Fn(&T) -> bool,
) -> MutexGuard<'a, T> {
    let deadline = Instant::now() + max_delay;
    while waiters(&st) < max_records {
        let now = Instant::now();
        if now >= deadline || max_delay.is_zero() {
            break;
        }
        let (guard, _) = cv
            .wait_timeout(st, deadline.saturating_duration_since(now))
            .expect("batch cv");
        st = guard;
        if done(&st) {
            break;
        }
    }
    st
}

/// In-order cursor for journal-offset ordered phases (apply+write, or checkpoint).
struct CommitState {
    /// Next journal offset that may run this phase.
    next_off: u64,
}

/// Block until this journal offset owns the ordered commit phase.
fn wait_commit_turn<'a>(
    lock: &'a Mutex<CommitState>,
    cv: &Condvar,
    start_off: u64,
) -> MutexGuard<'a, CommitState> {
    let mut g = lock.lock().expect("commit");
    while g.next_off != start_off {
        g = cv.wait(g).expect("commit cv");
    }
    g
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
}

/// Single-node bookie with durable OLJ1 journal and group commit.
pub struct LocalBookie {
    root: PathBuf,
    bookie_id: BookieId,
    state: Mutex<BookieState>,
    journal: GroupJournal,
    entries: GroupEntries,
    /// Serialize apply + disk write (no entries fsync) in journal-offset order.
    apply: Mutex<CommitState>,
    apply_cv: Condvar,
    /// Serialize checkpoint after data durability, in journal-offset order.
    ckpt: Mutex<CommitState>,
    ckpt_cv: Condvar,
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
    pub fn open_with_batch(
        root: impl AsRef<Path>,
        bookie_id: impl Into<BookieId>,
        journal_batch: JournalBatch,
        entries_batch: EntriesBatch,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let bookie_id = bookie_id.into();
        fs::create_dir_all(root.join("journal"))?;
        fs::create_dir_all(root.join("ledgers"))?;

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

        let journal_path = root.join("journal").join("journal.log");
        let mut buf = if journal_path.exists() {
            fs::read(&journal_path)?
        } else {
            Vec::new()
        };
        let scanned = journal::scan(&buf)?;
        if scanned.torn_tail {
            buf.truncate(scanned.good_len as usize);
            let f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&journal_path)?;
            f.set_len(scanned.good_len)?;
            f.sync_all()?;
        }
        let good_len = scanned.good_len;

        let mut state = disk::load_ledgers(&root)?;
        let checkpoint = disk::read_checkpoint(&root)?;
        if checkpoint > good_len {
            return Err(Error::Codec(format!(
                "checkpoint {checkpoint} exceeds journal length {good_len}"
            )));
        }
        let mut replayed = false;
        for (off, rec) in &scanned.records {
            if *off < checkpoint {
                continue;
            }
            state.apply(rec.clone())?;
            replayed = true;
        }
        if replayed {
            disk::rebuild_ledgers(&root, &state)?;
            disk::write_checkpoint(&root, good_len)?;
        }

        let journal = GroupJournal::open(&journal_path, good_len, journal_batch)?;
        let entries = GroupEntries::new(entries_batch)?;
        Ok(Self {
            root,
            bookie_id,
            state: Mutex::new(state),
            journal,
            entries,
            apply: Mutex::new(CommitState {
                next_off: good_len,
            }),
            apply_cv: Condvar::new(),
            ckpt: Mutex::new(CommitState {
                next_off: good_len,
            }),
            ckpt_cv: Condvar::new(),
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
        let state = self.state.lock().expect("state");
        let ledger_count = state.iter().count();
        let fenced_count = state.iter().filter(|(_, l)| l.fenced).count();
        let mut ledgers = Vec::new();
        if max_ledgers > 0 {
            for (id, led) in state.iter().take(max_ledgers) {
                let last_entry_id = led.entries.keys().next_back().copied().map(|e| e as i64).unwrap_or(-1);
                let piggy = led
                    .entries
                    .iter()
                    .max_by_key(|(eid, _)| *eid)
                    .map(|(_, e)| e.lac)
                    .unwrap_or(-1);
                let lac = led.explicit_lac.max(piggy);
                ledgers.push(LedgerSummary {
                    ledger_id: *id,
                    fenced: led.fenced,
                    entry_count: led.entries.len(),
                    last_entry_id,
                    lac,
                });
            }
        }
        AdminSnapshot {
            bookie_id: self.bookie_id.clone(),
            journal_len: self.journal.written_off(),
            ledger_count,
            fenced_count,
            ledgers,
        }
    }

    /// Whether the ledger is fenced on this bookie.
    pub fn is_fenced(&self, ledger_id: LedgerId) -> Result<bool> {
        self.state.lock().expect("state").is_fenced(ledger_id)
    }

    /// Highest stored entry id, or `-1`.
    pub fn last_entry_id(&self, ledger_id: LedgerId) -> Result<i64> {
        self.state.lock().expect("state").last_entry_id(ledger_id)
    }

    /// `max(explicit LAC, piggyback LAC of highest entry)`, or `-1`.
    pub fn read_last_confirmed(&self, ledger_id: LedgerId) -> Result<i64> {
        self.state
            .lock()
            .expect("state")
            .read_last_confirmed(ledger_id)
    }

    /// Best-effort journal + entries force before process exit.
    pub fn flush(&self) -> Result<()> {
        self.journal.force_all()?;
        self.entries.force_all()
    }

    /// Create ledger storage. Same master key is idempotent.
    pub fn create_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        self.mutate(Rec::Create {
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

    /// Persist fence. Unknown ledger is created already fenced.
    pub fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        self.mutate(Rec::Fence {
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

    /// Drop this bookie's copy of the ledger.
    pub fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
        self.mutate(Rec::Delete { ledger_id })
    }

    /// Read one entry.
    pub fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        self.state
            .lock()
            .expect("state")
            .read_entry(ledger_id, entry_id)
    }

    /// Entries with `entry_id >= from`, gaps skipped, at most `max`.
    pub fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>> {
        self.state
            .lock()
            .expect("state")
            .read_entries(ledger_id, from_entry_id, max)
    }

    /// Entry ids stored here, ascending.
    pub fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        self.state.lock().expect("state").list_entries(ledger_id)
    }

    fn mutate(&self, rec: Rec) -> Result<()> {
        {
            let state = self.state.lock().expect("state");
            if !state.prepare(&rec)? {
                return Ok(());
            }
        }

        let encoded = journal::encode(&rec)?;
        let rec_len = encoded.len() as u64;
        let end_off = self.journal.append_force(&encoded)?;
        let start_off = end_off - rec_len;

        // Phase 1: ordered apply + write (entries without fsync; meta already durable).
        // Always advance the cursor so an apply/write failure cannot stall later waiters.
        let entries_path = {
            let mut apply = wait_commit_turn(&self.apply, &self.apply_cv, start_off);
            let path_res = self.apply_and_persist(&rec);
            apply.next_off = end_off;
            self.apply_cv.notify_all();
            path_res?
        };

        // Phase 2: group-commit entries.bin (concurrent waiters coalesce).
        let entries_res = entries_path.map_or(Ok(()), |path| self.entries.force_path(&path));

        // Phase 3: ordered checkpoint after data durability.
        // Always advance the cursor so a force failure cannot stall later waiters.
        {
            let mut ckpt = wait_commit_turn(&self.ckpt, &self.ckpt_cv, start_off);
            let ckpt_res = match &entries_res {
                Ok(()) => disk::write_checkpoint(&self.root, end_off),
                Err(_) => Ok(()),
            };
            ckpt.next_off = end_off;
            self.ckpt_cv.notify_all();
            entries_res.and(ckpt_res)?;
        }
        Ok(())
    }

    /// Apply `rec` to memory then write ledger disk (no entries `sync_all`).
    fn apply_and_persist(&self, rec: &Rec) -> Result<Option<PathBuf>> {
        {
            let mut state = self.state.lock().expect("state");
            state.apply(rec.clone())?;
        }
        self.persist_write(rec)
    }

    /// Write ledger disk without entries `sync_all`. Returns path to force for adds.
    fn persist_write(&self, rec: &Rec) -> Result<Option<PathBuf>> {
        match rec {
            Rec::Create { ledger_id, .. }
            | Rec::Fence { ledger_id, .. }
            | Rec::ExplicitLac { ledger_id, .. } => {
                let state = self.state.lock().expect("state");
                let led = state
                    .get(*ledger_id)
                    .ok_or(Error::NotFound(*ledger_id))?;
                disk::persist_meta(&self.root, *ledger_id, led)?;
                Ok(None)
            }
            Rec::Add {
                ledger_id,
                entry_id,
                ..
            } => {
                let state = self.state.lock().expect("state");
                let entry = state
                    .get(*ledger_id)
                    .and_then(|l| l.entries.get(entry_id))
                    .cloned()
                    .ok_or(Error::NotFound(*ledger_id))?;
                let path = disk::append_entry_write(&self.root, *ledger_id, &entry)?;
                Ok(Some(path))
            }
            Rec::Delete { ledger_id } => {
                disk::remove_ledger_dir(&self.root, *ledger_id)?;
                Ok(None)
            }
        }
    }

    fn master_key_for(&self, ledger_id: LedgerId) -> Result<Vec<u8>> {
        let state = self.state.lock().expect("state");
        Ok(state
            .get(ledger_id)
            .ok_or(Error::NotFound(ledger_id))?
            .master_key
            .clone())
    }

    #[cfg(test)]
    fn journal_force_count(&self) -> u64 {
        self.journal.force_count()
    }

    #[cfg(test)]
    fn entries_force_count(&self) -> u64 {
        self.entries.force_count()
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
            return Err(Error::InvalidArgument(
                "this_bookie not in ensemble".into(),
            ));
        }
        if ensemble.len() != quorum.e as usize {
            return Err(Error::InvalidArgument(
                "ensemble len must equal E".into(),
            ));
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
            return Err(Error::InvalidArgument(
                "last_entry_id out of range".into(),
            ));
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
    use std::sync::{Arc, Barrier};
    use std::thread;
    use tempfile::tempdir;

    fn sync_batches() -> (JournalBatch, EntriesBatch) {
        (
            JournalBatch {
                max_delay: Duration::ZERO,
                max_records: 1,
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
        fs::write(dir.path().join("journal").join("checkpoint"), 0u64.to_le_bytes()).unwrap();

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
        let jpath = dir.path().join("journal").join("journal.log");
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
        fs::write(dir.path().join("journal").join("checkpoint"), 0u64.to_le_bytes()).unwrap();
        let b = open_sync(dir.path(), id);
        assert!(matches!(b.read_entries(3, 0, 1), Err(Error::NotFound(3))));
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
}
