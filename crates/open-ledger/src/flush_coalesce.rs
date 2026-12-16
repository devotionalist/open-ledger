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

/// Solo-only quiet: flush after a ~1ms pause when exactly one waiter is pending.
///
/// Once two or more waiters share the force queue, ignore quiet pauses and hold
/// until `max_delay` / `max_records` so concurrent AddEntry storms amortize one
/// durable sync. Allowing quiet below `max_records/4` still let under-load
/// batches quiet-exit around ~6 and capped produce QPS.
fn quiet_flush_threshold(_max_records: usize) -> usize {
    2
}

/// Coalesce until `max_records`, `max_delay`, kick/shutdown, or (solo only) a
/// quiet slice with no new work.
///
/// Steps:
/// 1. If kick / zero delay / already at cap / shutdown → return immediately.
/// 2. Otherwise wait up to `max_delay`, waking on each arrival.
/// 3. Solo waiter (`waiters < 2`) may quiet-flush after ~1ms with no new work.
/// 4. Two or more waiters ignore quiet and hold until deadline or cap.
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
    let quiet_at = quiet_flush_threshold(max_records);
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
        if timed_out.timed_out() && w == last_waiters && mark == last_mark && w < quiet_at {
            break;
        }
        last_waiters = w;
        last_mark = mark;
    }
    let _ = st.take_kick();
    st
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::thread;

    struct Fake {
        pending: usize,
        kick: bool,
        shutdown: bool,
    }

    impl HasGroupCommitFlags for Fake {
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

    #[test]
    fn quiet_threshold_is_solo_only() {
        assert_eq!(quiet_flush_threshold(64), 2);
        assert_eq!(quiet_flush_threshold(4), 2);
        assert_eq!(quiet_flush_threshold(1), 2);
    }

    #[test]
    fn multi_waiter_batch_ignores_quiet_until_deadline() {
        let cv = Condvar::new();
        let state = Mutex::new(Fake {
            // Two waiters: above solo quiet threshold.
            pending: 2,
            kick: false,
            shutdown: false,
        });
        let started = Instant::now();
        thread::scope(|scope| {
            scope.spawn(|| {
                let st = state.lock().unwrap();
                let st = coalesce_group_commit(
                    &cv,
                    st,
                    Duration::from_millis(30),
                    64,
                    |s| s.pending,
                    |s| s.pending > 0,
                    |s| s.pending,
                );
                drop(st);
            });
        });
        // Must have waited near max_delay (not ~1ms quiet).
        assert!(
            started.elapsed() >= Duration::from_millis(20),
            "multi-waiter batch quiet-exited early: {:?}",
            started.elapsed()
        );
    }
}
