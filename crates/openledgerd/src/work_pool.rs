//! Dedicated bookie work pool for journal / disk RPCs.
//!
//! Isolates LocalBookie I/O from Tokio's shared `spawn_blocking` pool so
//! reactor latency stays predictable under load.

use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;

use tokio::sync::oneshot;

type Job = Box<dyn FnOnce() + Send>;

/// Fixed-size worker pool used by gRPC `react` for durable bookie work.
pub struct WorkPool {
    tx: mpsc::Sender<Job>,
}

impl WorkPool {
    /// Spawn `workers` named threads that pull jobs until the pool is dropped.
    pub fn new(workers: usize) -> Arc<Self> {
        let n = workers.max(1);
        let (tx, rx) = mpsc::channel::<Job>();
        let rx = Arc::new(Mutex::new(rx));
        for i in 0..n {
            let rx = Arc::clone(&rx);
            thread::Builder::new()
                .name(format!("bookie-work-{i}"))
                .spawn(move || loop {
                    let job = {
                        let guard = rx.lock().expect("work pool rx");
                        guard.recv()
                    };
                    match job {
                        Ok(f) => f(),
                        Err(_) => break,
                    }
                })
                .expect("spawn bookie work thread");
        }
        Arc::new(Self { tx })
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
}
