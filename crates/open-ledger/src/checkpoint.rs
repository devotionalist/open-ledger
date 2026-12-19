//! Per-ledger apply FIFO and global journal checkpoint cursor.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::{Condvar, Mutex};

use crate::error::{Error, Result};
use crate::types::LedgerId;

/// Disk checkpoint is rewritten after this many durable journal bytes (or on flush).
pub(crate) const CKPT_WRITE_BYTES: u64 = 1024 * 1024;

pub(crate) struct LedgerApplyGate {
    /// Waiting (and in-flight) start offsets per ledger; head = minimum.
    waiting: Mutex<HashMap<LedgerId, BTreeSet<u64>>>,
    cv: Condvar,
}

impl LedgerApplyGate {
    pub(crate) fn new() -> Self {
        Self {
            waiting: Mutex::new(HashMap::new()),
            cv: Condvar::new(),
        }
    }

    /// Block until `start_off` is the oldest pending apply for `ledger_id`.
    pub(crate) fn begin(&self, ledger_id: LedgerId, start_off: u64) {
        let mut g = self.waiting.lock().expect("ledger apply");
        g.entry(ledger_id).or_default().insert(start_off);
        while g.get(&ledger_id).and_then(|s| s.iter().next().copied()) != Some(start_off) {
            g = self.cv.wait(g).expect("ledger apply cv");
        }
    }

    /// Release `start_off` so the next waiter for this ledger can run.
    pub(crate) fn end(&self, ledger_id: LedgerId, start_off: u64) {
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
pub(crate) struct CheckpointState {
    /// Next journal offset that may run the checkpoint phase.
    pub(crate) next_off: u64,
    /// Last offset written to the checkpoint file.
    pub(crate) disk: u64,
    /// How many times the checkpoint file was rewritten.
    pub(crate) write_count: u64,
    /// Finishes that arrived before their turn (`start_off` → work).
    ///
    /// Drain without parking wait-pool threads: a journal force batch wakes many
    /// tickets at once, and blocking on `next_off` FIFO would deadlock when all
    /// workers hold later offsets while earlier ones sit queued.
    deferred: BTreeMap<u64, DeferredCkpt>,
}

impl CheckpointState {
    /// Cursor at journal tip `off` with empty deferred map (open / empty bookie).
    pub(crate) fn at_tip(off: u64) -> Self {
        Self {
            next_off: off,
            disk: off,
            write_count: 0,
            deferred: BTreeMap::new(),
        }
    }

    /// Rewrite the checkpoint file to `off` and update [`Self::disk`] / [`Self::write_count`].
    pub(crate) fn write_to(&mut self, root: &Path, off: u64) -> Result<()> {
        crate::ledger_disk::write_checkpoint(root, off)?;
        self.disk = off;
        self.write_count += 1;
        Ok(())
    }

    /// Record this finish and advance `next_off` through any consecutive deferred work.
    pub(crate) fn advance(
        &mut self,
        root: &Path,
        start_off: u64,
        end_off: u64,
        needs_entries: bool,
    ) -> Result<()> {
        if self
            .deferred
            .insert(
                start_off,
                DeferredCkpt {
                    end_off,
                    needs_entries,
                },
            )
            .is_some()
        {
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
