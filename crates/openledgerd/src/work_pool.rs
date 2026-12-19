//! Dedicated bookie work pools for journal / disk RPCs.
//!
//! Isolates [`LocalBookie`](open_ledger::LocalBookie) I/O from Tokio's shared
//! `spawn_blocking` pool so reactor latency stays predictable under load.
//! Uses [`crossbeam_channel`] so workers do not serialize on a shared
//! `Mutex<Receiver>` when dequeuing jobs.
//!
//! OS thread policy: process WorkPool budget is **`2×CPU`** total, split across
//! write / wait / read. Each pool is also hard-capped at `2×CPU`.

use std::thread;

use crossbeam_channel::{unbounded, Sender};
use tokio::sync::oneshot;

type Job = Box<dyn FnOnce() + Send>;

/// Fixed-size worker pool used by gRPC `react_*` for bookie work.
pub struct WorkPool {
    tx: Sender<Job>,
}

impl WorkPool {
    /// Spawn `workers` named `{name_prefix}-{i}` threads that pull until drop.
    pub fn new(name_prefix: &str, workers: usize) -> std::sync::Arc<Self> {
        let n = workers.max(1);
        let (tx, rx) = unbounded::<Job>();
        for i in 0..n {
            let rx = rx.clone();
            let name = format!("{name_prefix}-{i}");
            thread::Builder::new()
                .name(name)
                .spawn(move || {
                    while let Ok(f) = rx.recv() {
                        f();
                    }
                })
                .expect("spawn bookie work thread");
        }
        std::sync::Arc::new(Self { tx })
    }

    /// Host parallelism (at least 1).
    pub fn cpu_count() -> usize {
        thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .max(1)
    }

    /// Process OS WorkPool budget: `2×CPU`, floored at **24** so small containers
    /// (often `nproc=2`) still get usable write/wait/read parallelism (~8 each).
    pub fn max_os_workers() -> usize {
        Self::cpu_count().saturating_mul(2).max(24)
    }

    /// Per-pool hard cap: `⌊budget/3⌋` (at least 2) so write+wait+read ≤ budget.
    pub fn per_pool_cap() -> usize {
        (Self::max_os_workers() / 3).max(2)
    }

    /// Default write-pool size (= [`Self::per_pool_cap`]).
    pub fn default_write_size() -> usize {
        Self::per_pool_cap()
    }

    /// Default wait-pool size: matches write (prepare must not block on journal wait).
    pub fn default_wait_size() -> usize {
        Self::default_write_size()
    }

    /// Default read-pool size: remainder of the budget after write+wait.
    pub fn default_read_size() -> usize {
        let budget = Self::max_os_workers();
        let used = Self::default_write_size().saturating_mul(2);
        budget.saturating_sub(used).max(1).min(Self::per_pool_cap())
    }

    /// Resolve a configured size: `0` → `default`, then hard-cap at [`Self::per_pool_cap`].
    pub fn resolve_size(configured: usize, default: usize) -> usize {
        let n = if configured == 0 { default } else { configured };
        n.max(1).min(Self::per_pool_cap())
    }

    /// Run `f` on a worker thread; await the result on the reactor.
    pub async fn run<T, F>(&self, f: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let (otx, orx) = oneshot::channel();
        self.tx
            .send(Box::new(move || {
                let _ = otx.send(f());
            }))
            .map_err(|_| "work pool closed".to_string())?;
        orx.await
            .map_err(|_| "work pool worker dropped".to_string())
    }

    /// Enqueue `f` without awaiting (fire-and-forget from another worker).
    ///
    /// If the pool is already closed, runs `f` inline so callers that must
    /// complete journal wait+finish cannot drop the work.
    pub fn spawn<F>(&self, f: F)
    where
        F: FnOnce() + Send + 'static,
    {
        if let Err(err) = self.tx.send(Box::new(f)) {
            err.0();
        }
    }
}
