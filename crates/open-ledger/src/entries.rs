//! Ledger `entries.bin` / `index.bin` group flush (`ol-entries-flush`).
//!
//! Journal is the WAL; this module catches entries/index durability up
//! asynchronously after ack (see [`GroupEntries::mark_dirty`]).

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::error::{Error, Result};
use crate::flush_coalesce::{
    coalesce_group_commit, validate_batch_max, HasGroupCommitFlags, DEFAULT_BATCH_DELAY,
    DEFAULT_BATCH_MAX_RECORDS,
};
use crate::ledger_disk::LedgerFdCache;

/// Entries (`entries.bin` + `index.bin`) group-commit batching for a dedicated flusher.
///
/// Same window as [`JournalBatch`]: coalesce up to `max_delay` / `max_records` after work
/// appears. Add ack does not wait on this force; only flush / [`GroupEntries::force_all`] does.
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

pub(crate) struct EntriesForceState {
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

impl HasGroupCommitFlags for EntriesForceState {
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

pub(crate) struct EntriesShared {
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
pub(crate) struct GroupEntries {
    inner: Arc<EntriesShared>,
    flusher: Option<JoinHandle<()>>,
}

impl GroupEntries {
    pub(crate) fn new(batch: EntriesBatch, fds: Arc<LedgerFdCache>) -> Result<Self> {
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
    pub(crate) fn set_after_force_ok(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.inner.after_force_ok.lock().expect("after_force_ok") = Some(hook);
    }

    /// Mark `path` dirty and wake the flusher; does not wait (add ack path).
    pub(crate) fn mark_dirty(&self, path: &Path) {
        let mut st = self.inner.force.lock().expect("entries force");
        st.dirty.insert(path.to_path_buf());
        st.next_ticket += 1;
        st.last_err = None;
        self.inner.cv.notify_all();
    }

    /// Kick the flusher and wait until dirty paths are durable (graceful shutdown).
    pub(crate) fn force_all(&self) -> Result<()> {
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

    pub(crate) fn force_total(&self) -> u64 {
        self.inner.force_total.load(Ordering::Relaxed)
    }

    pub(crate) fn force_waiters_sum(&self) -> u64 {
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
            let (paths, sync_to, batch_len) = {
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

                // Prefer dirty-path count: add ack no longer waits, so ticket waiters stay 0.
                st = coalesce_group_commit(
                    &self.cv,
                    st,
                    self.batch.max_delay,
                    self.batch.max_records,
                    |s| s.dirty.len().max(s.waiters),
                    |s| !s.dirty.is_empty(),
                    |s| s.next_ticket as usize,
                );

                let paths: Vec<PathBuf> = st.dirty.drain().collect();
                // Metric is batch depth (dirty paths in this force), not ack tickets.
                let batch_len = paths.len() as u64;
                let sync_to = st.next_ticket;
                (paths, sync_to, batch_len)
            };

            let sync_res = self.fds.sync_entries_batch(&paths);

            let hook = {
                let mut st = self.force.lock().expect("entries force");
                let hook = match sync_res {
                    Ok(()) => {
                        st.forced_ticket = sync_to;
                        self.force_total.fetch_add(1, Ordering::Relaxed);
                        self.force_waiters_sum
                            .fetch_add(batch_len, Ordering::Relaxed);
                        let caught_up = st.dirty.is_empty() && st.forced_ticket >= st.next_ticket;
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
