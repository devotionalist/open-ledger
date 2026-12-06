//! Shared flush-batch coalesce (delay / max / kick) for journal and entries.

use std::sync::{Condvar, MutexGuard};
use std::time::{Duration, Instant};

use crate::error::{Error, Result};

/// Shared default delay for journal and entries group commit.
pub(crate) const DEFAULT_BATCH_DELAY: Duration = Duration::from_millis(5);
/// Shared default waiter / dirty threshold for journal and entries group commit.
pub(crate) const DEFAULT_BATCH_MAX_RECORDS: usize = 64;

pub(crate) fn validate_batch_max(kind: &str, max_records: usize) -> Result<()> {
    if max_records == 0 {
        return Err(Error::InvalidArgument(format!(
            "{kind} max_records must be >= 1"
        )));
    }
    Ok(())
}

/// Shared kick/shutdown accessors for journal and entries force state.
pub(crate) trait HasGroupCommitFlags {
    fn take_kick(&mut self) -> bool;
    fn peek_kick(&self) -> bool;
    fn is_shutdown(&self) -> bool;
}

/// Coalesce until `max_records`, `max_delay`, kick/shutdown, or a quiet slice with no new work.
///
/// Under load, waiters keep arriving and we hold until the deadline / cap. When arrivals
/// pause for ~1ms (or the remaining delay), flush early to cut thin-batch p99.
pub(crate) fn coalesce_group_commit<'a, S>(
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

