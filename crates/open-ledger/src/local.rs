//! Local directory Bookie: OLJ1 journal (group commit) + checkpoint + ledger dirs.
//!
//! Durability pipeline (design §5):
//! `prepare` → journal **submit** + group `sync_data` → ordered `apply` + write →
//! schedule entries **group** `sync_data` (adds, do not block ack) → ordered memory
//! checkpoint → journal segment GC (disk checkpoint / GC only after entries are durable).
//! Ack returns after the journal force covers the record; entries/index durability is
//! async (journal is the WAL). Segments (`journal-{start}.log`) roll at
//! [`JournalBatch::max_segment_bytes`]; fully checkpointed sealed segments are deleted.
//!
//! Journal submit ([`GroupJournal::append_submit`] / [`JournalTicket`]) is separate from
//! waiting so gRPC write workers need not hold a pool thread during `sync_data`.
//! Sync APIs still [`JournalTicket::wait`] before apply. The journal flusher coalesces
//! a batch into one write + durable sync (Linux: io_uring linked WRITE+FSYNC DATASYNC).
//! Prefer [`crate::PipelineWriter`] / multi-writer clients so one bookie fills the
//! journal batch; `max_delay=0` for minimum serial latency.
//!
//! Layout:
//! ```text
//! {root}/
//!   bookie_id
//!   journal/journal-{globalStart}.log   # BookKeeper-style segments
//!   journal/checkpoint                  # global u64 byte offset
//!   ledgers/{ledgerId}/meta.json
//!   ledgers/{ledgerId}/entries.bin   # OLE2 payloads
//!   ledgers/{ledgerId}/index.bin     # OLI1 entryId → offset (+ lac)
//! ```
//!
//! After a durable add, LocalBookie keeps index offsets and drops payloads from
//! RAM; [`Self::read_entry`] seeks via `index.bin` / stored offset.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use disk::LedgerFdCache;

/// Soft cache of recent add payloads for idempotent conflict checks (avoids hydrate).
const RECENT_PAYLOAD_CAP: usize = 256;

/// Disk checkpoint is rewritten after this many durable journal bytes (or on flush).
const CKPT_WRITE_BYTES: u64 = 1024 * 1024;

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
/// Default max size of one journal segment before rotate (64 MiB). `0` disables rotate/GC.
const DEFAULT_JOURNAL_MAX_SEGMENT: u64 = 64 * 1024 * 1024;

fn validate_batch_max(kind: &str, max_records: usize) -> Result<()> {
    if max_records == 0 {
        return Err(Error::InvalidArgument(format!(
            "{kind} max_records must be >= 1"
        )));
    }
    Ok(())
}

/// Journal group-commit batching for the dedicated flusher thread.
///
/// When work is pending, the flusher waits up to `max_delay` or until `max_records` waiters,
/// then one `sync_all`. `0` delay means force as soon as the flusher runs. Ack still returns
/// only after a covering `sync_all`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JournalBatch {
    /// Max time to coalesce after the first pending waiter (`0` = no time wait).
    pub max_delay: Duration,
    /// Force when at least this many waiters are pending (must be >= 1).
    pub max_records: usize,
    /// Roll to a new `journal-{start}.log` when the active segment reaches this size.
    ///
    /// `0` disables rotation and segment GC (single segment grows without bound).
    /// After checkpoint, sealed segments whose end offset is `<= checkpoint` are deleted.
    pub max_segment_bytes: u64,
}

impl Default for JournalBatch {
    fn default() -> Self {
        Self {
            // Enough to absorb concurrent RPC bursts without stacking solo-write latency too hard.
            max_delay: DEFAULT_BATCH_DELAY,
            max_records: DEFAULT_BATCH_MAX_RECORDS,
            max_segment_bytes: DEFAULT_JOURNAL_MAX_SEGMENT,
        }
    }
}

impl JournalBatch {
    fn validated(self) -> Result<Self> {
        validate_batch_max("journal", self.max_records)?;
        Ok(self)
    }
}

/// Entries (`entries.bin` + `index.bin`) group-commit batching for a dedicated flusher.
///
/// Same window as [`JournalBatch`]: coalesce up to `max_delay` / `max_records` after work
/// appears. Ack still waits for a covering sync.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntriesBatch {
    /// Max time to coalesce after the first pending waiter (`0` = no time wait).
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

/// One journal record waiting for batched write + covering `sync_data`.
struct JournalAppendReq {
    /// OLJ1 prefix (through payload length) or full frame.
    prefix: Bytes,
    /// Add payload kept by refcount; written right after [`Self::prefix`].
    payload: Option<Bytes>,
    /// Set by the flusher after write + sync (`Ok(end_off)` or error message).
    outcome: Mutex<Option<std::result::Result<u64, String>>>,
    cv: Condvar,
}

impl JournalAppendReq {
    fn byte_len(&self) -> usize {
        self.prefix.len() + self.payload.as_ref().map(|p| p.len()).unwrap_or(0)
    }

    fn append_to(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.prefix);
        if let Some(p) = &self.payload {
            out.extend_from_slice(p);
        }
    }
}

/// Ticket for a journal record already queued for group commit.
///
/// Call [`Self::wait`] (or drop, which waits) to learn the durable end offset.
/// gRPC paths wait off the write WorkPool so workers stay free during `sync_data`.
pub struct JournalTicket {
    req: Arc<JournalAppendReq>,
    journal: Arc<JournalShared>,
    waited: bool,
}

impl JournalTicket {
    /// Block until the flusher's write + `sync_data` cover this record.
    pub fn wait(mut self) -> Result<u64> {
        self.wait_inner()
    }

    fn wait_inner(&mut self) -> Result<u64> {
        if self.waited {
            return Err(Error::Io(std::io::Error::other(
                "journal ticket already waited",
            )));
        }
        let mut outcome = self.req.outcome.lock().expect("append outcome");
        while outcome.is_none() {
            outcome = self.req.cv.wait(outcome).expect("append cv");
        }
        // Take the outcome so a later Drop (after `waited`) never re-blocks.
        let res = outcome.take().expect("append outcome set");
        drop(outcome);
        {
            let mut st = self.journal.force.lock().expect("journal force");
            st.waiters = st.waiters.saturating_sub(1);
        }
        self.waited = true;
        res.map_err(|msg| Error::Io(std::io::Error::other(msg)))
    }
}

impl Drop for JournalTicket {
    fn drop(&mut self) {
        if !self.waited {
            let _ = self.wait_inner();
        }
    }
}

/// Journal enqueued; call [`JournalTicket::wait`] then [`LocalBookie::finish_mutation`].
pub struct PendingMutation {
    rec: Rec,
    rec_len: u64,
}

/// Shared force state for journal group commit (offsets are **global** across segments).
struct JournalForceState {
    /// Global byte end of all journal data.
    written_off: u64,
    /// Highest global offset known durable after `sync_data`.
    forced_off: u64,
    /// Global start offset of the active segment file.
    active_start: u64,
    /// Outstanding [`JournalTicket`]s not yet waited (batch-size accounting).
    waiters: usize,
    /// Records queued for the flusher to write then force.
    pending: VecDeque<Arc<JournalAppendReq>>,
    /// Skip the batch delay on the next flush (shutdown / [`GroupJournal::force_all`]).
    kick: bool,
    /// Flusher thread should exit once durable catch-up is done.
    shutdown: bool,
    /// Sticky flush failure shared with waiters in the batch.
    last_err: Option<String>,
}

fn segment_path(dir: &Path, start: u64) -> PathBuf {
    dir.join(format!("journal-{start}.log"))
}

fn parse_segment_start(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("journal-")?.strip_suffix(".log")?;
    rest.parse().ok()
}

/// List `(start_off, path)` ascending. Migrates legacy `journal.log` → `journal-0.log`.
fn list_journal_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let legacy = dir.join("journal.log");
    if legacy.exists() {
        let dest = segment_path(dir, 0);
        if dest.exists() {
            return Err(Error::Codec(
                "both journal.log and journal-0.log present; refuse ambiguous layout".into(),
            ));
        }
        fs::rename(&legacy, &dest)?;
    }
    let mut segs = Vec::new();
    if !dir.exists() {
        return Ok(segs);
    }
    for ent in fs::read_dir(dir)? {
        let ent = ent?;
        let name = ent.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if let Some(start) = parse_segment_start(name) {
            segs.push((start, ent.path()));
        }
    }
    segs.sort_by_key(|(s, _)| *s);
    Ok(segs)
}

/// Scan all segments into global `(offset, Rec)` plus durable tip length.
fn scan_journal_dir(dir: &Path) -> Result<(Vec<(u64, Rec)>, u64)> {
    let mut segs = list_journal_segments(dir)?;
    if segs.is_empty() {
        let path = segment_path(dir, 0);
        OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&path)?;
        segs.push((0, path));
    }

    let mut records = Vec::new();
    let mut expected_start = segs[0].0;
    let last_i = segs.len() - 1;
    for (i, (start, path)) in segs.iter().enumerate() {
        if *start != expected_start {
            return Err(Error::Codec(format!(
                "journal segment gap: expected start {expected_start}, found {start}"
            )));
        }
        let mut buf = fs::read(path)?;
        let scanned = journal::scan(&buf)?;
        if scanned.torn_tail {
            if i != last_i {
                return Err(Error::Codec(format!(
                    "torn journal tail in sealed segment {}",
                    path.display()
                )));
            }
            buf.truncate(scanned.good_len as usize);
            let f = OpenOptions::new().write(true).open(path)?;
            f.set_len(scanned.good_len)?;
            f.sync_all()?;
        }
        for (local, rec) in scanned.records {
            records.push((start + local, rec));
        }
        expected_start = start + scanned.good_len;
    }
    Ok((records, expected_start))
}

/// Background journal segment GC cursor.
struct JournalGcState {
    /// Highest on-disk checkpoint the GC thread should reclaim up to.
    pending: u64,
    /// Last checkpoint the GC thread finished reclaiming.
    done: u64,
    shutdown: bool,
}

/// Shared journal I/O + force state for appenders and the flusher thread.
struct JournalShared {
    dir: PathBuf,
    file: Mutex<File>,
    force: Mutex<JournalForceState>,
    cv: Condvar,
    batch: JournalBatch,
    /// Completed journal force (`sync_data`) count.
    force_total: AtomicU64,
    /// Sum of waiter counts observed at each force (for average batch size).
    force_waiters_sum: AtomicU64,
    gc: Mutex<JournalGcState>,
    gc_cv: Condvar,
}

/// Append-only segmented journal with dedicated flusher + GC threads.
struct GroupJournal {
    inner: Arc<JournalShared>,
    /// Joined in [`Drop`] after signaling shutdown.
    flusher: Option<JoinHandle<()>>,
    gc_thread: Option<JoinHandle<()>>,
}

impl GroupJournal {
    fn open(dir: &Path, active_start: u64, tip: u64, batch: JournalBatch) -> Result<Self> {
        let batch = batch.validated()?;
        let path = segment_path(dir, active_start);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)?;
        let inner = Arc::new(JournalShared {
            dir: dir.to_path_buf(),
            file: Mutex::new(file),
            force: Mutex::new(JournalForceState {
                written_off: tip,
                forced_off: tip,
                active_start,
                waiters: 0,
                pending: VecDeque::new(),
                kick: false,
                shutdown: false,
                last_err: None,
            }),
            cv: Condvar::new(),
            batch,
            force_total: AtomicU64::new(0),
            force_waiters_sum: AtomicU64::new(0),
            gc: Mutex::new(JournalGcState {
                pending: tip,
                done: tip,
                shutdown: false,
            }),
            gc_cv: Condvar::new(),
        });
        let worker = Arc::clone(&inner);
        let flusher = thread::Builder::new()
            .name("ol-journal-flush".into())
            .spawn(move || worker.flush_loop())
            .map_err(Error::Io)?;
        let gc_worker = Arc::clone(&inner);
        let gc_thread = thread::Builder::new()
            .name("ol-journal-gc".into())
            .spawn(move || gc_worker.gc_loop())
            .map_err(Error::Io)?;
        Ok(Self {
            inner,
            flusher: Some(flusher),
            gc_thread: Some(gc_thread),
        })
    }

    /// Enqueue an encoded frame; return a ticket (does not wait for `sync_data`).
    fn append_submit(&self, encoded: journal::EncodedRecord) -> JournalTicket {
        let req = Arc::new(JournalAppendReq {
            prefix: encoded.prefix,
            payload: encoded.payload,
            outcome: Mutex::new(None),
            cv: Condvar::new(),
        });
        {
            let mut st = self.inner.force.lock().expect("journal force");
            st.pending.push_back(Arc::clone(&req));
            st.waiters += 1;
            st.last_err = None;
            self.inner.cv.notify_all();
        }
        JournalTicket {
            req,
            journal: Arc::clone(&self.inner),
            waited: false,
        }
    }

    /// Kick the flusher and wait until durable catch-up (graceful shutdown).
    fn force_all(&self) -> Result<()> {
        let mut st = self.inner.force.lock().expect("journal force");
        if st.forced_off >= st.written_off && st.pending.is_empty() {
            return Ok(());
        }
        st.kick = true;
        self.inner.cv.notify_all();
        loop {
            if let Some(msg) = st.last_err.clone() {
                return Err(Error::Io(std::io::Error::other(msg)));
            }
            if st.forced_off >= st.written_off && st.pending.is_empty() {
                return Ok(());
            }
            st = self.inner.cv.wait(st).expect("journal cv");
        }
    }

    fn force_total(&self) -> u64 {
        self.inner.force_total.load(Ordering::Relaxed)
    }

    fn force_waiters_sum(&self) -> u64 {
        self.inner.force_waiters_sum.load(Ordering::Relaxed)
    }

    fn written_off(&self) -> u64 {
        self.inner.force.lock().expect("journal force").written_off
    }

    fn active_start(&self) -> u64 {
        self.inner.force.lock().expect("journal force").active_start
    }

    /// Handle for scheduling GC from the entries flusher without owning [`GroupJournal`].
    fn gc_handle(&self) -> JournalGcHandle {
        JournalGcHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Ask the GC thread to reclaim sealed segments covered by `checkpoint` (non-blocking).
    fn schedule_gc(&self, checkpoint: u64) {
        self.gc_handle().schedule_gc(checkpoint);
    }

    /// Run GC up to `checkpoint` and wait until the GC thread catches up (flush / tests).
    fn gc_sync(&self, checkpoint: u64) -> Result<()> {
        if self.inner.batch.max_segment_bytes == 0 {
            return Ok(());
        }
        self.schedule_gc(checkpoint);
        let mut g = self.inner.gc.lock().expect("journal gc");
        while g.done < checkpoint && !g.shutdown {
            g = self.inner.gc_cv.wait(g).expect("journal gc cv");
        }
        Ok(())
    }
}

impl Drop for GroupJournal {
    fn drop(&mut self) {
        {
            let mut st = self.inner.force.lock().expect("journal force");
            st.shutdown = true;
            st.kick = true;
            self.inner.cv.notify_all();
        }
        if let Some(handle) = self.flusher.take() {
            let _ = handle.join();
        }
        {
            let mut g = self.inner.gc.lock().expect("journal gc");
            g.shutdown = true;
            self.inner.gc_cv.notify_all();
        }
        if let Some(handle) = self.gc_thread.take() {
            let _ = handle.join();
        }
    }
}

impl JournalShared {
    /// Roll to a new segment starting at the current global tip. Lock order: file then force.
    fn rotate_locked(file: &mut File, force: &mut JournalForceState, dir: &Path) -> Result<()> {
        file.sync_all()?;
        let new_start = force.written_off;
        if new_start < force.active_start {
            return Err(Error::Codec(
                "journal rotate: tip before active_start".into(),
            ));
        }
        // Already at a fresh empty segment.
        if new_start == force.active_start {
            let local = file.seek(SeekFrom::End(0))?;
            if local == 0 {
                return Ok(());
            }
        }
        let path = segment_path(dir, new_start);
        let new_file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)?;
        *file = new_file;
        force.active_start = new_start;
        let _ = File::open(dir).and_then(|d| d.sync_all());
        Ok(())
    }

    /// Dedicated flusher: drain pending appends in a batch, then one `sync_data`.
    fn flush_loop(&self) {
        loop {
            let (batch, waiters) = {
                let mut st = self.force.lock().expect("journal force");
                loop {
                    if st.shutdown && st.pending.is_empty() && st.written_off <= st.forced_off {
                        return;
                    }
                    if !st.pending.is_empty() {
                        break;
                    }
                    st = self.cv.wait(st).expect("journal cv");
                }

                // Cap on `pending.len()` (not outstanding tickets): waiters stay elevated
                // until ticket.wait, which would otherwise force thin batches mid-sync.
                st = coalesce_group_commit(
                    &self.cv,
                    st,
                    self.batch.max_delay,
                    self.batch.max_records,
                    |s| s.pending.len(),
                    |s| !s.pending.is_empty(),
                    |s| s.pending.len(),
                );

                let waiters = st.waiters as u64;
                let batch: Vec<Arc<JournalAppendReq>> = st.pending.drain(..).collect();
                (batch, waiters)
            };

            // Lock order: file then force (same as rotate). Coalesced write +
            // durable sync (Linux: io_uring linked WRITE+FSYNC DATASYNC).
            let force_res = self.write_and_force_batch(&batch);

            let mut st = self.force.lock().expect("journal force");
            match force_res {
                Ok(ends) => {
                    st.forced_off = st.written_off.max(st.forced_off);
                    self.force_total.fetch_add(1, Ordering::Relaxed);
                    self.force_waiters_sum.fetch_add(waiters, Ordering::Relaxed);
                    finish_append_batch(batch, Ok(ends));
                }
                Err(e) => {
                    st.last_err = Some(e.clone());
                    finish_append_batch(batch, Err(e));
                }
            }
            self.cv.notify_all();
        }
    }

    /// Coalesce queued records into segment-local buffers; one durable write per
    /// active segment (rotate syncs the sealed file). Returns each record's global end.
    ///
    /// Holds [`JournalForceState`] only while assigning offsets / rotating metadata —
    /// not across `write`+`fdatasync` — so `append_submit` cannot stall behind a hung
    /// durable I/O (virtiofs io_uring) and fill the write WorkPool until OOM.
    fn write_and_force_batch(
        &self,
        batch: &[Arc<JournalAppendReq>],
    ) -> std::result::Result<Vec<u64>, String> {
        let mut f = self.file.lock().expect("journal file");
        let mut ends = Vec::with_capacity(batch.len());
        let mut chunk = Vec::new();
        {
            let mut st = self.force.lock().expect("journal force");
            for req in batch {
                if self.batch.max_segment_bytes > 0 {
                    let local = f.seek(SeekFrom::End(0)).map_err(|e| e.to_string())?;
                    let pending = local + chunk.len() as u64;
                    if pending >= self.batch.max_segment_bytes {
                        // Write without an extra sync: rotate_locked sync_all's the sealed FD.
                        if !chunk.is_empty() {
                            f.seek(SeekFrom::End(0)).map_err(|e| e.to_string())?;
                            f.write_all(&chunk).map_err(|e| e.to_string())?;
                            chunk.clear();
                        }
                        Self::rotate_locked(&mut f, &mut st, &self.dir).map_err(|e| e.to_string())?;
                    }
                }
                let local_end = f.seek(SeekFrom::End(0)).map_err(|e| e.to_string())?
                    + chunk.len() as u64
                    + req.byte_len() as u64;
                req.append_to(&mut chunk);
                let end = st.active_start + local_end;
                st.written_off = end;
                ends.push(end);
            }
        }
        if !chunk.is_empty() {
            crate::durable_io::write_all_and_sync_data(&mut f, &chunk).map_err(|e| e.to_string())?;
        }
        Ok(ends)
    }

    /// Background sealed-segment reclaim (off the mutate hot path).
    fn gc_loop(&self) {
        loop {
            let checkpoint = {
                let mut g = self.gc.lock().expect("journal gc");
                loop {
                    if g.shutdown && g.pending <= g.done {
                        return;
                    }
                    if g.pending > g.done {
                        break;
                    }
                    g = self.gc_cv.wait(g).expect("journal gc cv");
                }
                g.pending
            };
            let active = self.force.lock().expect("journal force").active_start;
            let _ = Self::gc_sealed_segments(&self.dir, active, checkpoint);
            let mut g = self.gc.lock().expect("journal gc");
            g.done = g.done.max(checkpoint);
            self.gc_cv.notify_all();
        }
    }

    /// Delete sealed segments fully covered by `checkpoint`. Keeps the active segment.
    fn gc_sealed_segments(dir: &Path, active: u64, checkpoint: u64) -> Result<usize> {
        let mut removed = 0usize;
        for (start, path) in list_journal_segments(dir)? {
            if start == active {
                continue;
            }
            let len = fs::metadata(&path)?.len();
            let end = start + len;
            if end <= checkpoint {
                fs::remove_file(&path)?;
                removed += 1;
            }
        }
        if removed > 0 {
            let _ = File::open(dir).and_then(|d| d.sync_all());
        }
        Ok(removed)
    }
}

/// Shared force state for entries.bin + index.bin group commit.
struct EntriesForceState {
    /// Paths written since the last completed force.
    dirty: HashSet<PathBuf>,
    /// Monotonic ticket assigned when a waiter registers.
    next_ticket: u64,
    /// Highest ticket covered by a completed force.
    forced_ticket: u64,
    waiters: usize,
    /// Skip the batch delay on the next flush (shutdown / [`GroupEntries::force_all`]).
    kick: bool,
    /// Flusher thread should exit once durable catch-up is done.
    shutdown: bool,
    last_err: Option<String>,
}

/// Shared kick/shutdown accessors for journal and entries force state.
trait HasGroupCommitFlags {
    fn take_kick(&mut self) -> bool;
    fn peek_kick(&self) -> bool;
    fn is_shutdown(&self) -> bool;
}

macro_rules! impl_group_commit_flags {
    ($ty:ty) => {
        impl HasGroupCommitFlags for $ty {
            fn take_kick(&mut self) -> bool {
                std::mem::take(&mut self.kick)
            }
            fn peek_kick(&self) -> bool {
                self.kick
            }
            fn is_shutdown(&self) -> bool {
                self.shutdown
            }
        }
    };
}
impl_group_commit_flags!(JournalForceState);
impl_group_commit_flags!(EntriesForceState);

/// Wake append waiters with per-record end offsets, or the same error for the whole batch.
fn finish_append_batch(
    batch: Vec<Arc<JournalAppendReq>>,
    result: std::result::Result<Vec<u64>, String>,
) {
    match result {
        Ok(ends) => {
            for (req, end) in batch.into_iter().zip(ends) {
                *req.outcome.lock().expect("append outcome") = Some(Ok(end));
                req.cv.notify_one();
            }
        }
        Err(e) => {
            for req in batch {
                *req.outcome.lock().expect("append outcome") = Some(Err(e.clone()));
                req.cv.notify_one();
            }
        }
    }
}

/// Coalesce until `max_records`, `max_delay`, kick/shutdown, or a quiet slice with no new work.
///
/// Under load, waiters keep arriving and we hold until the deadline / cap. When arrivals
/// pause for ~1ms (or the remaining delay), flush early to cut thin-batch p99.
fn coalesce_group_commit<'a, S>(
    cv: &Condvar,
    mut st: MutexGuard<'a, S>,
    max_delay: Duration,
    max_records: usize,
    waiters: impl Fn(&S) -> usize,
    has_work: impl Fn(&S) -> bool,
    work_mark: impl Fn(&S) -> usize,
) -> MutexGuard<'a, S>
where
    S: HasGroupCommitFlags,
{
    if st.take_kick() || max_delay.is_zero() || waiters(&st) >= max_records || st.is_shutdown() {
        return st;
    }
    let deadline = Instant::now() + max_delay;
    let quiet = Duration::from_millis(1).min(max_delay);
    let mut last_waiters = waiters(&st);
    let mut last_mark = work_mark(&st);
    while waiters(&st) < max_records && has_work(&st) && !st.is_shutdown() && !st.peek_kick() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        let (guard, timed_out) = cv
            .wait_timeout(st, quiet.min(remaining))
            .expect("group commit cv");
        st = guard;
        if st.peek_kick() || st.is_shutdown() {
            break;
        }
        let w = waiters(&st);
        let mark = work_mark(&st);
        if timed_out.timed_out() && w == last_waiters && mark == last_mark {
            break;
        }
        last_waiters = w;
        last_mark = mark;
    }
    let _ = st.take_kick();
    st
}

/// Schedules journal segment GC (shared with the entries flusher hook).
struct JournalGcHandle {
    inner: Arc<JournalShared>,
}

impl JournalGcHandle {
    fn schedule_gc(&self, checkpoint: u64) {
        if self.inner.batch.max_segment_bytes == 0 {
            return;
        }
        let mut g = self.inner.gc.lock().expect("journal gc");
        if checkpoint > g.pending {
            g.pending = checkpoint;
            self.inner.gc_cv.notify_all();
        }
    }
}

/// Shared entries force state for waiters and the flusher thread.
struct EntriesShared {
    force: Mutex<EntriesForceState>,
    cv: Condvar,
    batch: EntriesBatch,
    force_total: AtomicU64,
    force_waiters_sum: AtomicU64,
    fds: Arc<LedgerFdCache>,
    /// Runs after a successful force when no dirty paths remain (checkpoint / GC).
    after_force_ok: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

/// Group `sync_data` over dirty `entries.bin` (+ sibling `index.bin`) via a dedicated flusher.
struct GroupEntries {
    inner: Arc<EntriesShared>,
    flusher: Option<JoinHandle<()>>,
}

impl GroupEntries {
    fn new(batch: EntriesBatch, fds: Arc<LedgerFdCache>) -> Result<Self> {
        let batch = batch.validated()?;
        let inner = Arc::new(EntriesShared {
            force: Mutex::new(EntriesForceState {
                dirty: HashSet::new(),
                next_ticket: 0,
                forced_ticket: 0,
                waiters: 0,
                kick: false,
                shutdown: false,
                last_err: None,
            }),
            cv: Condvar::new(),
            batch,
            force_total: AtomicU64::new(0),
            force_waiters_sum: AtomicU64::new(0),
            fds,
            after_force_ok: Mutex::new(None),
        });
        let worker = Arc::clone(&inner);
        let flusher = thread::Builder::new()
            .name("ol-entries-flush".into())
            .spawn(move || worker.flush_loop())
            .map_err(Error::Io)?;
        Ok(Self {
            inner,
            flusher: Some(flusher),
        })
    }

    /// Install a hook invoked when entries are fully durable (for checkpoint / GC).
    fn set_after_force_ok(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.inner.after_force_ok.lock().expect("after_force_ok") = Some(hook);
    }

    /// Mark `path` dirty and wake the flusher; does not wait (add ack path).
    fn mark_dirty(&self, path: &Path) {
        let mut st = self.inner.force.lock().expect("entries force");
        st.dirty.insert(path.to_path_buf());
        st.next_ticket += 1;
        st.last_err = None;
        self.inner.cv.notify_all();
    }

    /// Kick the flusher and wait until dirty paths are durable (graceful shutdown).
    fn force_all(&self) -> Result<()> {
        let mut st = self.inner.force.lock().expect("entries force");
        if st.dirty.is_empty() && st.forced_ticket >= st.next_ticket {
            return Ok(());
        }
        st.kick = true;
        self.inner.cv.notify_all();
        let target = st.next_ticket;
        loop {
            if let Some(msg) = st.last_err.clone() {
                return Err(Error::Io(std::io::Error::other(msg)));
            }
            if st.forced_ticket >= target && st.dirty.is_empty() {
                return Ok(());
            }
            st = self.inner.cv.wait(st).expect("entries cv");
        }
    }

    fn force_total(&self) -> u64 {
        self.inner.force_total.load(Ordering::Relaxed)
    }

    fn force_waiters_sum(&self) -> u64 {
        self.inner.force_waiters_sum.load(Ordering::Relaxed)
    }
}

impl Drop for GroupEntries {
    fn drop(&mut self) {
        {
            let mut st = self.inner.force.lock().expect("entries force");
            st.shutdown = true;
            st.kick = true;
            self.inner.cv.notify_all();
        }
        if let Some(handle) = self.flusher.take() {
            let _ = handle.join();
        }
    }
}

impl EntriesShared {
    /// Dedicated flusher: coalesce up to delay / max_records after dirty paths appear.
    fn flush_loop(&self) {
        loop {
            let (paths, sync_to, waiters) = {
                let mut st = self.force.lock().expect("entries force");
                loop {
                    if st.shutdown && st.dirty.is_empty() && st.forced_ticket >= st.next_ticket {
                        return;
                    }
                    if !st.dirty.is_empty() {
                        break;
                    }
                    st = self.cv.wait(st).expect("entries cv");
                }

                // Prefer dirty-path count: add ack no longer waits, so `waiters` stays 0.
                st = coalesce_group_commit(
                    &self.cv,
                    st,
                    self.batch.max_delay,
                    self.batch.max_records,
                    |s| s.dirty.len().max(s.waiters),
                    |s| !s.dirty.is_empty(),
                    |s| s.next_ticket as usize,
                );

                let waiters = st.waiters as u64;
                let paths: Vec<PathBuf> = st.dirty.drain().collect();
                let sync_to = st.next_ticket;
                (paths, sync_to, waiters)
            };

            let sync_res = self.fds.sync_entries_batch(&paths);

            let hook = {
                let mut st = self.force.lock().expect("entries force");
                let hook = match sync_res {
                    Ok(()) => {
                        st.forced_ticket = sync_to;
                        self.force_total.fetch_add(1, Ordering::Relaxed);
                        self.force_waiters_sum.fetch_add(waiters, Ordering::Relaxed);
                        let caught_up =
                            st.dirty.is_empty() && st.forced_ticket >= st.next_ticket;
                        if caught_up {
                            self.after_force_ok.lock().expect("after_force_ok").clone()
                        } else {
                            None
                        }
                    }
                    Err(e) => {
                        // Re-queue failed paths so a later force can retry.
                        st.dirty.extend(paths);
                        st.last_err = Some(e.to_string());
                        None
                    }
                };
                self.cv.notify_all();
                hook
            };
            if let Some(hook) = hook {
                hook();
            }
        }
    }
}

/// How to materialize one entry after releasing the state lock.
enum EntryFetch {
    /// Payload still in RAM.
    Cached(Entry),
    /// Seek `entries.bin` at this OLE2 offset.
    Seek(u64),
}

/// Per-ledger FIFO gate keyed by journal `start_off` (different ledgers run concurrently).
struct LedgerApplyGate {
    /// Waiting (and in-flight) start offsets per ledger; head = minimum.
    waiting: Mutex<HashMap<LedgerId, BTreeSet<u64>>>,
    cv: Condvar,
}

impl LedgerApplyGate {
    fn new() -> Self {
        Self {
            waiting: Mutex::new(HashMap::new()),
            cv: Condvar::new(),
        }
    }

    /// Block until `start_off` is the oldest pending apply for `ledger_id`.
    fn begin(&self, ledger_id: LedgerId, start_off: u64) {
        let mut g = self.waiting.lock().expect("ledger apply");
        g.entry(ledger_id).or_default().insert(start_off);
        while g.get(&ledger_id).and_then(|s| s.iter().next().copied()) != Some(start_off) {
            g = self.cv.wait(g).expect("ledger apply cv");
        }
    }

    /// Release `start_off` so the next waiter for this ledger can run.
    fn end(&self, ledger_id: LedgerId, start_off: u64) {
        let mut g = self.waiting.lock().expect("ledger apply");
        if let Some(set) = g.get_mut(&ledger_id) {
            set.remove(&start_off);
            if set.is_empty() {
                g.remove(&ledger_id);
            }
        }
        self.cv.notify_all();
    }
}

/// One mutation waiting for the global ordered checkpoint phase.
struct DeferredCkpt {
    end_off: u64,
    needs_entries: bool,
}

/// Global checkpoint cursor + coalesced disk writes.
struct CheckpointState {
    /// Next journal offset that may run the checkpoint phase.
    next_off: u64,
    /// Last offset written to the checkpoint file.
    disk: u64,
    /// How many times the checkpoint file was rewritten.
    write_count: u64,
    /// Finishes that arrived before their turn (`start_off` → work).
    ///
    /// Drain without parking wait-pool threads: a journal force batch wakes many
    /// tickets at once, and blocking on `next_off` FIFO would deadlock when all
    /// workers hold later offsets while earlier ones sit queued.
    deferred: BTreeMap<u64, DeferredCkpt>,
}

impl CheckpointState {
    /// Rewrite the checkpoint file to `off` and update [`Self::disk`] / [`Self::write_count`].
    fn write_to(&mut self, root: &Path, off: u64) -> Result<()> {
        disk::write_checkpoint(root, off)?;
        self.disk = off;
        self.write_count += 1;
        Ok(())
    }

    /// Record this finish and advance `next_off` through any consecutive deferred work.
    fn advance(&mut self, root: &Path, start_off: u64, end_off: u64, needs_entries: bool) -> Result<()> {
        if self.deferred.insert(start_off, DeferredCkpt { end_off, needs_entries }).is_some() {
            return Err(Error::Codec(format!(
                "duplicate checkpoint finish at journal offset {start_off}"
            )));
        }
        while let Some(work) = self.deferred.remove(&self.next_off) {
            self.next_off = work.end_off;
            if !work.needs_entries && work.end_off.saturating_sub(self.disk) >= CKPT_WRITE_BYTES {
                self.write_to(root, work.end_off)?;
            }
        }
        Ok(())
    }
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
}

/// Single-node bookie with durable OLJ1 journal and group commit.
pub struct LocalBookie {
    root: PathBuf,
    bookie_id: BookieId,
    /// Sharded per-ledger map locks (no global state mutex).
    state: BookieState,
    journal: GroupJournal,
    entries: GroupEntries,
    /// Cached ledger entries/index FDs for append + force.
    fds: Arc<LedgerFdCache>,
    /// Per-ledger FIFO apply + persist (parallel across ledgers).
    ledger_apply: LedgerApplyGate,
    /// Serialize checkpoint after data durability, in journal-offset order.
    ckpt: Arc<Mutex<CheckpointState>>,
    hydrate_total: AtomicU64,
    /// Recent payloads after durable add (idempotent retry without disk hydrate).
    recent_payloads: Mutex<VecDeque<(LedgerId, EntryId, bytes::Bytes)>>,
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

        let jdir = root.join("journal");
        let (records, tip) = scan_journal_dir(&jdir)?;
        let segs = list_journal_segments(&jdir)?;
        let active_start = segs.last().map(|(s, _)| *s).unwrap_or(0);

        let state = disk::load_ledgers(&root)?;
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
        for (off, rec) in &records {
            if *off < checkpoint {
                continue;
            }
            state.apply(rec.clone())?;
            replayed = true;
        }
        if replayed {
            // Stream rebuild: copy OLE2 bytes for offset-only slots (no full hydrate).
            disk::rebuild_ledgers(&root, &state)?;
            disk::reload_index_slots(&root, &state)?;
            disk::write_checkpoint(&root, tip)?;
        }

        let fds = Arc::new(LedgerFdCache::new());
        let journal = GroupJournal::open(&jdir, active_start, tip, journal_batch)?;
        let entries = GroupEntries::new(entries_batch, Arc::clone(&fds))?;
        let ckpt = Arc::new(Mutex::new(CheckpointState {
            next_off: tip,
            disk: tip,
            write_count: 0,
            deferred: BTreeMap::new(),
        }));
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
            fds,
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
    pub fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        let fetch = self.state.with_ledger(ledger_id, |led| -> Result<_> {
            let slot = led.entries.get(&entry_id).ok_or(Error::NoSuchEntry {
                ledger_id,
                entry_id,
            })?;
            match slot.to_entry(ledger_id, entry_id) {
                Some(entry) => Ok(EntryFetch::Cached(entry)),
                None => Ok(EntryFetch::Seek(slot.require_offset(ledger_id, entry_id)?)),
            }
        })??;
        match fetch {
            EntryFetch::Cached(entry) => Ok(entry),
            EntryFetch::Seek(off) => self.fds.read_entry_at(&self.root, ledger_id, off),
        }
    }

    /// Entries with `entry_id >= from`, gaps skipped, at most `max`.
    pub fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>> {
        // Collect under the shard lock; seek outside so disk I/O does not hold it.
        let fetches: Vec<(EntryId, EntryFetch)> =
            self.state.with_ledger(ledger_id, |led| -> Result<_> {
                led.entries
                    .range(from_entry_id..)
                    .take(max)
                    .map(|(id, slot)| match slot.to_entry(ledger_id, *id) {
                        Some(entry) => Ok((*id, EntryFetch::Cached(entry))),
                        None => Ok((*id, EntryFetch::Seek(slot.require_offset(ledger_id, *id)?))),
                    })
                    .collect()
            })??;
        let mut seeks: Vec<(EntryId, u64)> = fetches
            .iter()
            .filter_map(|(id, f)| match f {
                EntryFetch::Seek(off) => Some((*id, *off)),
                EntryFetch::Cached(_) => None,
            })
            .collect();
        seeks.sort_by_key(|(_, off)| *off);
        let mut from_disk = HashMap::with_capacity(seeks.len());
        for (id, offset) in seeks {
            from_disk.insert(id, self.fds.read_entry_at(&self.root, ledger_id, offset)?);
        }
        let mut out = Vec::with_capacity(fetches.len());
        for (id, fetch) in fetches {
            match fetch {
                EntryFetch::Cached(entry) => out.push(entry),
                EntryFetch::Seek(_) => out.push(from_disk.remove(&id).expect("seek result")),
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

    /// Apply + persist + checkpoint after [`JournalTicket::wait`] returns `end_off`.
    pub fn finish_mutation(&self, pending: PendingMutation, end_off: u64) -> Result<()> {
        let start_off = end_off
            .checked_sub(pending.rec_len)
            .ok_or_else(|| Error::Codec("journal end_off shorter than record".into()))?;
        let rec = pending.rec;
        let ledger_id = rec.ledger_id();

        // Phase 1: per-ledger FIFO apply + write (entries without fsync).
        let entries_path = {
            self.ledger_apply.begin(ledger_id, start_off);
            let path_res = self.apply_and_persist(&rec);
            self.ledger_apply.end(ledger_id, start_off);
            path_res?
        };

        // Phase 2: schedule entries.bin + index.bin group force (do not block ack).
        // Journal is the durability boundary; entries catch up asynchronously.
        let needs_entries = entries_path.is_some();
        if let Some(path) = entries_path {
            self.entries.mark_dirty(&path);
        }

        // Phase 3: global ordered memory checkpoint (non-blocking drain).
        // Disk rewrite for adds waits until entries are durable (rotate catch-up /
        // flush); non-adds may coalesce here. Always advance `next_off` through
        // any consecutive deferred finishes so wait-pool threads never park on FIFO.
        {
            let mut ckpt = self.ckpt.lock().expect("ckpt");
            ckpt.advance(&self.root, start_off, end_off, needs_entries)?;
        }
        // GC only against the on-disk checkpoint (background). If rotation left
        // sealed segments ahead of `disk`, force entries first so GC cannot drop
        // journal bytes whose ledger files are not yet durable.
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
                disk::persist_meta(&self.root, *ledger_id, &led)?;
                Ok(None)
            }
            Rec::Add {
                ledger_id,
                entry_id,
                payload,
                lac,
                ..
            } => {
                // Rec already carries the durable payload applied to memory.
                let entry = Entry::new(*ledger_id, *entry_id, *lac, payload.clone());
                let paths = self.fds.append_entry(&self.root, *ledger_id, &entry)?;
                self.remember_payload(*ledger_id, *entry_id, payload.clone());
                self.state
                    .set_entry_disk_loc(*ledger_id, *entry_id, paths.offset, *lac)?;
                Ok(Some(paths.entries))
            }
            Rec::Delete { ledger_id } => {
                self.fds.invalidate(*ledger_id);
                disk::remove_ledger_dir(&self.root, *ledger_id)?;
                Ok(None)
            }
        }
    }

    /// Ensure conflict-check payload is in RAM; disk I/O runs outside the shard lock.
    fn hydrate_for_prepare(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<()> {
        if let Some(p) = self.recall_payload(ledger_id, entry_id) {
            let _ = self.state.install_payload(ledger_id, entry_id, p);
        }
        let Some(offset) = self.state.hydrate_offset(ledger_id, entry_id)? else {
            return Ok(());
        };
        let entry = self.fds.read_entry_at(&self.root, ledger_id, offset)?;
        self.state
            .install_payload(ledger_id, entry_id, entry.payload)?;
        self.hydrate_total.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn remember_payload(&self, ledger_id: LedgerId, entry_id: EntryId, payload: bytes::Bytes) {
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

    fn recall_payload(&self, ledger_id: LedgerId, entry_id: EntryId) -> Option<bytes::Bytes> {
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
    use std::sync::{Arc, Barrier};
    use std::thread;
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
            let b = open_sync(dir.path(), "b0");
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
        let b = open_sync(dir.path(), "b0");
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
}
