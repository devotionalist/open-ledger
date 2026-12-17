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

/// Quiet flush is allowed at any waiter count below `max_records`.
///
/// Under a continuous AddEntry storm, arrivals keep changing `waiters` /
/// `work_mark`, so the quiet branch does not fire and the flusher still holds
/// until `max_delay` / `max_records` (amortized sync). When arrivals pause for
/// ~1ms, flush early instead of padding out the full batch delay — that padding
/// dominated Qa latency under deep pipelines.
fn quiet_flush_threshold(max_records: usize) -> usize {
    max_records
}

/// Coalesce until `max_records`, `max_delay`, kick/shutdown, or a quiet slice
/// with no new work (any waiter count below cap).
///
/// Steps:
/// 1. If kick / zero delay / already at cap / shutdown → return immediately.
/// 2. Otherwise wait up to `max_delay`, waking on each arrival.
/// 3. If a ~1ms quiet window sees no new waiters/work and count `< max_records`,
///    flush early (solo or multi-waiter).
/// 4. Continuous arrivals skip quiet and hold until deadline or cap.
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
    fn quiet_threshold_allows_any_count_below_cap() {
        assert_eq!(quiet_flush_threshold(64), 64);
        assert_eq!(quiet_flush_threshold(4), 4);
        assert_eq!(quiet_flush_threshold(1), 1);
    }

    #[test]
    fn multi_waiter_quiet_flushes_when_arrivals_pause() {
        let cv = Condvar::new();
        let state = Mutex::new(Fake {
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
                    Duration::from_millis(50),
                    64,
                    |s| s.pending,
                    |s| s.pending > 0,
                    |s| s.pending,
                );
                drop(st);
            });
        });
        // Static multi-waiter should quiet-exit (~1ms), not pad to max_delay.
        assert!(
            started.elapsed() < Duration::from_millis(25),
            "multi-waiter batch held to deadline: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn continuous_arrivals_hold_until_deadline() {
        let cv = Condvar::new();
        let state = Mutex::new(Fake {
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
            scope.spawn(|| {
                for _ in 0..40 {
                    thread::sleep(Duration::from_millis(1));
                    let mut g = state.lock().unwrap();
                    g.pending += 1;
                    cv.notify_all();
                }
            });
        });
        assert!(
            started.elapsed() >= Duration::from_millis(20),
            "continuous arrivals quiet-exited early: {:?}",
            started.elapsed()
        );
    }
}
