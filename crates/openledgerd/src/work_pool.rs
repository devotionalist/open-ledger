//! Dedicated bookie work pools for journal / disk RPCs.
//!
//! Isolates [`LocalBookie`](open_ledger::LocalBookie) I/O from Tokio's shared
//! `spawn_blocking` pool so reactor latency stays predictable under load.
//! Uses [`crossbeam_channel`] so workers do not serialize on a shared
//! `Mutex<Receiver>` when dequeuing jobs.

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

    /// Default size: `2 * available_parallelism` (at least 4).
    pub fn default_size() -> usize {
        let cores = thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        (cores.saturating_mul(2)).max(4)
    }

    /// `0` means [`Self::default_size`].
    pub fn resolve_size(configured: usize) -> usize {
        if configured == 0 {
            Self::default_size()
        } else {
            configured
        }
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
        orx.await.map_err(|_| "work pool worker dropped".to_string())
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
