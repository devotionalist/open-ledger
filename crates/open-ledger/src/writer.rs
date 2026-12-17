//! Sync and pipelined ledger writers (BK #4924 pending / ensemble reconciliation).
//!
//! Prefer [`PipelineWriter`] (or an async client with multiple in-flight adds) so the
//! bookie's journal flusher can coalesce `sync_all`. [`LedgerWriter`] is one-at-a-time and
//! correct, but serial waits cannot fill a group-commit batch.

use bytes::Bytes;
use std::collections::{BTreeSet, HashMap};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex, OnceLock};

use crate::quorum::{
    advance_lac, append_entry, change_ensemble, close_ledger, create_ledger_on_ensemble,
    create_open_ledger, read_entry_quorum,
};
use crate::error::{Error, Result};
use crate::ledger_meta::{LedgerMeta, LedgerMetaStore};
use crate::store::Bookie;
use crate::types::{BookieId, Ensemble, Entry, EntryId, LedgerId, Quorum};

/// Single-writer handle. Each append waits for Qa before the next entry id is issued.
///
/// Correct and simple; for bookie journal throughput under one client, prefer
/// [`PipelineWriter`] so multiple adds are in flight on the write set.
pub struct LedgerWriter<'a> {
    metas: &'a dyn LedgerMetaStore,
    bookies: &'a HashMap<BookieId, &'a dyn Bookie>,
    meta: LedgerMeta,
    next: EntryId,
    lac: i64,
}

impl<'a> LedgerWriter<'a> {
    /// Create an open ledger and a writer positioned at entry 0.
    pub fn create(
        metas: &'a dyn LedgerMetaStore,
        bookies: &'a HashMap<BookieId, &'a dyn Bookie>,
        ledger_id: LedgerId,
        quorum: Quorum,
        ensemble: Ensemble,
        master_key: &[u8],
    ) -> Result<Self> {
        let meta = create_open_ledger(metas, bookies, ledger_id, quorum, ensemble, master_key)?;
        Ok(Self {
            metas,
            bookies,
            meta,
            next: 0,
            lac: -1,
        })
    }

    /// Metadata this writer last observed.
    pub fn meta(&self) -> &LedgerMeta {
        &self.meta
    }

    /// LastAddConfirmed this writer has released.
    pub fn lac(&self) -> i64 {
        self.lac
    }

    /// Next entry id that will be assigned.
    pub fn next_entry_id(&self) -> EntryId {
        self.next
    }

    /// Append one payload. The entry piggybacks the previous LAC.
    pub fn append(&mut self, payload: Bytes) -> Result<EntryId> {
        let entry_id = self.next;
        append_entry(self.bookies, &self.meta, entry_id, self.lac, payload)?;
        self.next = entry_id
            .checked_add(1)
            .ok_or_else(|| Error::InvalidArgument("entry id overflow".into()))?;
        self.lac = entry_id as i64;
        Ok(entry_id)
    }

    /// Read one entry through the current ensemble.
    pub fn read(&self, entry_id: EntryId) -> Result<Entry> {
        read_entry_quorum(self.bookies, &self.meta, entry_id)
    }

    /// Switch ensemble at `first_entry_id` (must equal [`Self::next_entry_id`], BK #4924).
    pub fn change_ensemble(&mut self, first_entry_id: EntryId, ensemble: Ensemble) -> Result<()> {
        if first_entry_id != self.next {
            return Err(Error::InvalidArgument(format!(
                "ensemble change first_entry_id {first_entry_id} must equal next {}",
                self.next
            )));
        }
        let meta = change_ensemble(self.metas, self.meta.ledger_id, first_entry_id, ensemble)?;
        let newest = meta
            .fragments
            .last()
            .ok_or_else(|| Error::InvalidArgument("ledger has no fragments".into()))?;
        create_ledger_on_ensemble(
            self.bookies,
            &newest.ensemble,
            self.meta.ledger_id,
            &self.meta.master_key,
        )?;
        self.meta = meta;
        Ok(())
    }

    /// Seal metadata at the writer's LAC.
    pub fn close(self) -> Result<i64> {
        close_ledger(self.metas, self.meta.ledger_id, self.lac)
    }
}

type PipeJob = Box<dyn FnOnce() + Send + 'static>;

/// Process-wide worker pool for [`PipelineWriter::submit`] (avoids one OS thread per entry).
///
/// Size: `2×CPU` (at least 2) — dedicated OS pools must not exceed twice host parallelism.
fn pipe_pool() -> &'static Sender<PipeJob> {
    static POOL: OnceLock<Sender<PipeJob>> = OnceLock::new();
    POOL.get_or_init(|| {
        let (tx, rx) = mpsc::channel::<PipeJob>();
        let rx = Arc::new(Mutex::new(rx));
        let n = std::thread::available_parallelism()
            .map(|p| p.get().saturating_mul(2).max(2))
            .unwrap_or(2);
        for i in 0..n {
            let rx = Arc::clone(&rx);
            std::thread::Builder::new()
                .name(format!("ol-pipe-pool-{i}"))
                .spawn(move || {
                    while let Ok(job) = rx.lock().expect("pipe pool rx").recv() {
                        job();
                    }
                })
                .expect("spawn pipe pool worker");
        }
        tx
    })
}

/// One-shot result cell filled by a pipe-pool job; join via [`PipeSlot::wait`].
struct PipeSlot<T> {
    value: Mutex<Option<T>>,
    cv: std::sync::Condvar,
}

impl<T> PipeSlot<T> {
    fn new() -> Self {
        Self {
            value: Mutex::new(None),
            cv: std::sync::Condvar::new(),
        }
    }

    fn set(&self, v: T) {
        *self.value.lock().expect("pipe slot") = Some(v);
        self.cv.notify_one();
    }

    fn wait(self: &Arc<Self>) -> T {
        let mut g = self.value.lock().expect("pipe slot");
        while g.is_none() {
            g = self.cv.wait(g).expect("pipe slot cv");
        }
        g.take().expect("pipe slot value")
    }
}

/// Pipelined single-writer handle (preferred for throughput).
///
/// [`Self::submit`] schedules the write-set append on a shared background pool and returns
/// immediately so multiple entries can be in flight (fills bookie group commit).
/// [`Self::confirm`] joins that work, then advances LAC contiguously via
/// [`advance_lac`]. Ensemble change is blocked while any add is pending
/// (BK #4194 / #4924).
pub struct PipelineWriter<'a> {
    metas: &'a dyn LedgerMetaStore,
    bookies: Arc<HashMap<BookieId, Arc<dyn Bookie>>>,
    meta: LedgerMeta,
    next: EntryId,
    lac: i64,
    pending: BTreeSet<EntryId>,
    completed: BTreeSet<EntryId>,
    /// Background Qa waits started by [`Self::submit`].
    inflight: HashMap<EntryId, Arc<PipeSlot<Result<usize>>>>,
}

impl<'a> PipelineWriter<'a> {
    /// Create metadata + bookie storage and return a writer at entry 0.
    ///
    /// `bookies` must be `Arc` so submit can spawn without borrowing `self`.
    pub fn create(
        metas: &'a dyn LedgerMetaStore,
        bookies: Arc<HashMap<BookieId, Arc<dyn Bookie>>>,
        ledger_id: LedgerId,
        quorum: Quorum,
        ensemble: Ensemble,
        master_key: &[u8],
    ) -> Result<Self> {
        let meta = create_open_ledger(
            metas,
            &bookie_refs(&bookies),
            ledger_id,
            quorum,
            ensemble,
            master_key,
        )?;
        Ok(Self {
            metas,
            bookies,
            meta,
            next: 0,
            lac: -1,
            pending: BTreeSet::new(),
            completed: BTreeSet::new(),
            inflight: HashMap::new(),
        })
    }

    /// Last observed metadata.
    pub fn meta(&self) -> &LedgerMeta {
        &self.meta
    }

    /// LastAddConfirmed released by this writer.
    pub fn lac(&self) -> i64 {
        self.lac
    }

    /// Next entry id that will be assigned.
    pub fn next_entry_id(&self) -> EntryId {
        self.next
    }

    /// Entry ids submitted but not yet confirmed.
    pub fn pending(&self) -> &BTreeSet<EntryId> {
        &self.pending
    }

    /// Synchronous append: submit + confirm in one step (empty pending around the call).
    pub fn append(&mut self, payload: Bytes) -> Result<EntryId> {
        let id = self.submit(payload)?;
        self.confirm(id)?;
        Ok(id)
    }

    /// Assign an entry id, mark it pending, and **start** the write-set append in the background.
    ///
    /// Call [`Self::confirm`] to wait for Qa and advance LAC, or [`Self::abandon`] after a
    /// cancelled attempt (joins and drops the result).
    pub fn submit(&mut self, payload: Bytes) -> Result<EntryId> {
        if self.meta.state != crate::types::MetaState::Open {
            return Err(Error::InvalidArgument(
                "append requires ledger metadata OPEN".into(),
            ));
        }
        let entry_id = self.next;
        self.pending.insert(entry_id);
        self.next = entry_id
            .checked_add(1)
            .ok_or_else(|| Error::InvalidArgument("entry id overflow".into()))?;

        let bookies = Arc::clone(&self.bookies);
        let meta = self.meta.clone();
        let lac = self.lac;
        let slot = Arc::new(PipeSlot::new());
        let slot_job = Arc::clone(&slot);
        pipe_pool()
            .send(Box::new(move || {
                let map = bookie_refs(&bookies);
                slot_job.set(append_entry(&map, &meta, entry_id, lac, payload));
            }))
            .map_err(|_| Error::InvalidArgument("pipeline worker pool closed".into()))?;
        self.inflight.insert(entry_id, slot);
        Ok(entry_id)
    }

    /// Wait for a submitted entry's Qa, then advance LAC contiguously.
    pub fn confirm(&mut self, entry_id: EntryId) -> Result<i64> {
        if !self.pending.contains(&entry_id) {
            return Err(Error::InvalidArgument(format!(
                "entry {entry_id} is not pending"
            )));
        }
        self.join_inflight(entry_id)?;
        self.pending.remove(&entry_id);
        self.completed.insert(entry_id);
        self.lac = advance_lac(self.lac, &self.completed);
        self.completed.retain(|id| (*id as i64) > self.lac);
        Ok(self.lac)
    }

    /// Drop a pending entry after a failed or cancelled pipeline attempt.
    pub fn abandon(&mut self, entry_id: EntryId) -> Result<()> {
        if !self.pending.remove(&entry_id) {
            return Err(Error::InvalidArgument(format!(
                "entry {entry_id} is not pending"
            )));
        }
        // Join so the background add cannot outlive the writer; ignore Qa outcome.
        let _ = self.join_inflight(entry_id);
        Ok(())
    }

    fn join_inflight(&mut self, entry_id: EntryId) -> Result<usize> {
        let slot = self.inflight.remove(&entry_id).ok_or_else(|| {
            Error::InvalidArgument(format!("entry {entry_id} has no in-flight append"))
        })?;
        slot.wait()
    }

    /// Append a new fragment starting at the next unissued entry id.
    ///
    /// Refuses while any add is still pending — otherwise metadata could claim a
    /// new ensemble for entry ids that already went to the old write set (#4924).
    pub fn change_ensemble(&mut self, ensemble: Ensemble) -> Result<&LedgerMeta> {
        if !self.pending.is_empty() {
            return Err(Error::InvalidArgument(format!(
                "ensemble change blocked by {} pending add(s); drain or abandon first",
                self.pending.len()
            )));
        }
        let first = self.next;
        let meta = change_ensemble(self.metas, self.meta.ledger_id, first, ensemble)?;
        let newest = meta
            .fragments
            .last()
            .ok_or_else(|| Error::InvalidArgument("ledger has no fragments".into()))?;
        let map = bookie_refs(&self.bookies);
        create_ledger_on_ensemble(
            &map,
            &newest.ensemble,
            self.meta.ledger_id,
            &meta.master_key,
        )?;
        self.meta = meta;
        Ok(&self.meta)
    }

    /// Seal metadata at this writer's LAC. Pending adds must be empty.
    pub fn close(&mut self) -> Result<i64> {
        if !self.pending.is_empty() {
            return Err(Error::InvalidArgument(
                "close blocked by pending adds".into(),
            ));
        }
        let last = close_ledger(self.metas, self.meta.ledger_id, self.lac)?;
        self.meta = self.metas.get(self.meta.ledger_id)?;
        Ok(last)
    }
}

impl Drop for PipelineWriter<'_> {
    fn drop(&mut self) {
        // Best-effort wait so background adds do not outlive the process silently.
        for (_, slot) in std::mem::take(&mut self.inflight) {
            let _ = slot.wait();
        }
    }
}

fn bookie_refs(bookies: &HashMap<BookieId, Arc<dyn Bookie>>) -> HashMap<BookieId, &dyn Bookie> {
    bookies
        .iter()
        .map(|(id, b)| (id.clone(), b.as_ref() as &dyn Bookie))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_bookie::MemoryBookie;
    use crate::ledger_meta::MemoryMetaStore;
    use std::sync::Barrier;
    use std::time::Duration;

    const KEY: &[u8] = b"k";

    struct Cluster {
        bookies: Vec<Arc<MemoryBookie>>,
        ids: Vec<BookieId>,
    }

    impl Cluster {
        fn new(n: usize) -> Self {
            Self {
                bookies: (0..n).map(|_| Arc::new(MemoryBookie::new())).collect(),
                ids: (0..n).map(|i| format!("b{i}")).collect(),
            }
        }

        fn arc_map(&self) -> Arc<HashMap<BookieId, Arc<dyn Bookie>>> {
            let map: HashMap<BookieId, Arc<dyn Bookie>> = self
                .ids
                .iter()
                .cloned()
                .zip(self.bookies.iter().map(|b| b.clone() as Arc<dyn Bookie>))
                .collect();
            Arc::new(map)
        }
    }

    #[test]
    fn ensemble_change_blocked_while_pending() {
        let cluster = Cluster::new(4);
        let map = cluster.arc_map();
        let metas = MemoryMetaStore::new();
        let first: Ensemble = cluster.ids[..3].to_vec();
        let mut w = PipelineWriter::create(
            &metas,
            Arc::clone(&map),
            1,
            Quorum { e: 3, qw: 3, qa: 2 },
            first,
            KEY,
        )
        .unwrap();
        let e0 = w.submit(Bytes::from_static(b"a")).unwrap();
        w.confirm(e0).unwrap();
        let e1 = w.submit(Bytes::from_static(b"b")).unwrap();
        assert_eq!(w.pending().len(), 1);
        let next: Ensemble = cluster.ids[1..].to_vec();
        let err = w.change_ensemble(next.clone()).unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
        w.confirm(e1).unwrap();
        w.change_ensemble(next).unwrap();
        let e2 = w.append(Bytes::from_static(b"c")).unwrap();
        assert_eq!(e2, 2);
        assert!(cluster.bookies[0].read_entry(1, 2).is_err());
        assert_eq!(
            cluster.bookies[3]
                .read_entry(1, 2)
                .unwrap()
                .payload
                .as_ref(),
            b"c"
        );
    }

    #[test]
    fn confirm_out_of_order_does_not_skip_lac() {
        let cluster = Cluster::new(3);
        let map = cluster.arc_map();
        let metas = MemoryMetaStore::new();
        let mut w = PipelineWriter::create(
            &metas,
            map,
            1,
            Quorum { e: 3, qw: 3, qa: 2 },
            cluster.ids.clone(),
            KEY,
        )
        .unwrap();
        let a = w.submit(Bytes::from_static(b"0")).unwrap();
        let b = w.submit(Bytes::from_static(b"1")).unwrap();
        let c = w.submit(Bytes::from_static(b"2")).unwrap();
        w.confirm(c).unwrap();
        assert_eq!(w.lac(), -1);
        w.confirm(a).unwrap();
        assert_eq!(w.lac(), 0);
        w.confirm(b).unwrap();
        assert_eq!(w.lac(), 2);
    }

    #[test]
    fn submit_returns_before_slow_bookie_acks() {
        // One slow bookie in Qw=3 Qa=2: submit must return while the slow add is still running.
        let fast = Arc::new(MemoryBookie::new());
        let slow = Arc::new(MemoryBookie::new());
        let barrier = Arc::new(Barrier::new(2));
        let slow_bookie = SlowBookie {
            inner: Arc::clone(&slow),
            barrier: Arc::clone(&barrier),
        };
        let map: Arc<HashMap<BookieId, Arc<dyn Bookie>>> = Arc::new(
            [
                ("b0".into(), fast.clone() as Arc<dyn Bookie>),
                ("b1".into(), Arc::new(slow_bookie) as Arc<dyn Bookie>),
                (
                    "b2".into(),
                    Arc::new(MemoryBookie::new()) as Arc<dyn Bookie>,
                ),
            ]
            .into_iter()
            .collect(),
        );
        let metas = MemoryMetaStore::new();
        let mut w = PipelineWriter::create(
            &metas,
            Arc::clone(&map),
            1,
            Quorum { e: 3, qw: 3, qa: 2 },
            vec!["b0".into(), "b1".into(), "b2".into()],
            KEY,
        )
        .unwrap();
        let t0 = std::time::Instant::now();
        let id = w.submit(Bytes::from_static(b"x")).unwrap();
        assert!(
            t0.elapsed() < Duration::from_millis(200),
            "submit must not wait for the slow bookie"
        );
        // Release the slow add so confirm can finish.
        barrier.wait();
        w.confirm(id).unwrap();
        assert_eq!(w.lac(), 0);
    }

    struct SlowBookie {
        inner: Arc<MemoryBookie>,
        barrier: Arc<Barrier>,
    }

    impl Bookie for SlowBookie {
        fn create_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
            self.inner.create_ledger(ledger_id, master_key)
        }
        fn add_entry(
            &self,
            ledger_id: LedgerId,
            entry_id: EntryId,
            lac: i64,
            payload: Bytes,
            master_key: &[u8],
        ) -> Result<()> {
            self.barrier.wait();
            self.inner
                .add_entry(ledger_id, entry_id, lac, payload, master_key)
        }
        fn recovery_add_entry(
            &self,
            ledger_id: LedgerId,
            entry_id: EntryId,
            lac: i64,
            payload: Bytes,
            master_key: &[u8],
        ) -> Result<()> {
            self.inner
                .recovery_add_entry(ledger_id, entry_id, lac, payload, master_key)
        }
        fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
            self.inner.read_entry(ledger_id, entry_id)
        }
        fn read_entries(
            &self,
            ledger_id: LedgerId,
            from_entry_id: EntryId,
            max: usize,
        ) -> Result<Vec<Entry>> {
            self.inner.read_entries(ledger_id, from_entry_id, max)
        }
        fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
            self.inner.list_entries(ledger_id)
        }
        fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
            self.inner.fence_ledger(ledger_id, master_key)
        }
        fn set_explicit_lac(&self, ledger_id: LedgerId, lac: i64, master_key: &[u8]) -> Result<()> {
            self.inner.set_explicit_lac(ledger_id, lac, master_key)
        }
        fn read_last_confirmed(&self, ledger_id: LedgerId) -> Result<i64> {
            self.inner.read_last_confirmed(ledger_id)
        }
        fn last_entry_id(&self, ledger_id: LedgerId) -> Result<i64> {
            self.inner.last_entry_id(ledger_id)
        }
        fn is_fenced(&self, ledger_id: LedgerId) -> Result<bool> {
            self.inner.is_fenced(ledger_id)
        }
        fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
            self.inner.delete_ledger(ledger_id)
        }
    }
}
