//! Prometheus metrics for bookie RPCs and process gauges.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use open_ledger::AdminSnapshot;
use prometheus::{
    Counter, Encoder, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, Opts,
    Registry, TextEncoder,
};

use crate::telemetry::RuntimeSample;

/// Process-wide bookie metrics.
#[derive(Clone)]
pub struct Metrics {
    registry: Registry,
    rpc_total: IntCounterVec,
    rpc_errors: IntCounterVec,
    rpc_latency: HistogramVec,
    rpc_bytes: IntCounterVec,
    journal_bytes: IntGauge,
    ledger_count: IntGauge,
    fd_cache_ledgers: IntGauge,
    fenced_count: IntGauge,
    journal_force_total: IntGauge,
    entries_force_total: IntGauge,
    journal_force_waiters_sum: IntGauge,
    entries_force_waiters_sum: IntGauge,
    hydrate_total: IntGauge,
    checkpoint_disk: IntGauge,
    checkpoint_writes: IntGauge,
    disk_free: IntGauge,
    disk_total: IntGauge,
    rss_bytes: IntGauge,
    tokio_workers: IntGauge,
    tokio_live_tasks: IntGauge,
    tokio_global_queue: IntGauge,
    tokio_busy_seconds: Counter,
    tokio_park: IntCounter,
    last_tokio_busy_us: Arc<AtomicU64>,
    last_tokio_park: Arc<AtomicU64>,
    runtime: Arc<RuntimeSample>,
}

impl Metrics {
    /// Register default collectors.
    ///
    /// `runtime` is sampled onto scrape by [`Self::apply_runtime`].
    pub fn new(runtime: Arc<RuntimeSample>) -> prometheus::Result<Arc<Self>> {
        let registry = Registry::new();
        let rpc_total = IntCounterVec::new(
            Opts::new("openledger_bookie_rpc_total", "Bookie gRPC calls completed"),
            &["method", "result"],
        )?;
        let rpc_errors = IntCounterVec::new(
            Opts::new(
                "openledger_bookie_rpc_errors_total",
                "Bookie gRPC calls that returned an error",
            ),
            &["method", "error_kind"],
        )?;
        let rpc_latency = HistogramVec::new(
            HistogramOpts::new(
                "openledger_bookie_rpc_duration_seconds",
                "Bookie gRPC handler latency",
            )
            .buckets(vec![
                0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5,
            ]),
            &["method"],
        )?;
        let rpc_bytes = IntCounterVec::new(
            Opts::new(
                "openledger_bookie_rpc_bytes_total",
                "Payload bytes handled by write/read RPCs",
            ),
            &["method", "direction"],
        )?;
        let journal_bytes = IntGauge::new(
            "openledger_bookie_journal_bytes",
            "Durable journal length in bytes",
        )?;
        let ledger_count = IntGauge::new(
            "openledger_bookie_ledgers",
            "Ledgers present on this bookie",
        )?;
        let fd_cache_ledgers = IntGauge::new(
            "openledger_bookie_fd_cache_ledgers",
            "Ledgers with cached entries.bin + index.bin FDs",
        )?;
        let fenced_count = IntGauge::new(
            "openledger_bookie_fenced_ledgers",
            "Fenced ledgers on this bookie",
        )?;
        let journal_force_total = IntGauge::new(
            "openledger_bookie_journal_force_total",
            "Journal flusher sync_all count since process start",
        )?;
        let entries_force_total = IntGauge::new(
            "openledger_bookie_entries_force_total",
            "Entries flusher sync_all count since process start",
        )?;
        let journal_force_waiters_sum = IntGauge::new(
            "openledger_bookie_journal_force_waiters_sum",
            "Sum of journal waiter counts at each force (divide by force_total for avg batch)",
        )?;
        let entries_force_waiters_sum = IntGauge::new(
            "openledger_bookie_entries_force_waiters_sum",
            "Sum of entries waiter counts at each force",
        )?;
        let hydrate_total = IntGauge::new(
            "openledger_bookie_hydrate_total",
            "Adds that hydrated payload from disk for conflict checks",
        )?;
        let checkpoint_disk = IntGauge::new(
            "openledger_bookie_checkpoint_disk_bytes",
            "On-disk journal checkpoint offset",
        )?;
        let checkpoint_writes = IntGauge::new(
            "openledger_bookie_checkpoint_writes_total",
            "Checkpoint file rewrite count since open",
        )?;
        let disk_free = IntGauge::new(
            "openledger_bookie_disk_free_bytes",
            "Free bytes on this bookie's data volume",
        )?;
        let disk_total = IntGauge::new(
            "openledger_bookie_disk_total_bytes",
            "Total bytes on this bookie's data volume",
        )?;
        let rss_bytes = IntGauge::new(
            "openledger_bookie_rss_bytes",
            "Bookie process resident set size in bytes",
        )?;
        let tokio_workers =
            IntGauge::new("openledger_tokio_workers", "Tokio runtime worker threads")?;
        let tokio_live_tasks = IntGauge::new(
            "openledger_tokio_live_tasks",
            "Live tasks on the Bookie Tokio runtime",
        )?;
        let tokio_global_queue = IntGauge::new(
            "openledger_tokio_global_queue_depth",
            "Tokio runtime global injection-queue depth",
        )?;
        let tokio_busy_seconds = Counter::new(
            "openledger_tokio_busy_seconds_total",
            "Accumulated Tokio worker busy time in seconds",
        )?;
        let tokio_park = IntCounter::new("openledger_tokio_park_total", "Tokio worker park count")?;

        for c in [
            Box::new(rpc_total.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(rpc_errors.clone()),
            Box::new(rpc_latency.clone()),
            Box::new(rpc_bytes.clone()),
            Box::new(journal_bytes.clone()),
            Box::new(ledger_count.clone()),
            Box::new(fd_cache_ledgers.clone()),
            Box::new(fenced_count.clone()),
            Box::new(journal_force_total.clone()),
            Box::new(entries_force_total.clone()),
            Box::new(journal_force_waiters_sum.clone()),
            Box::new(entries_force_waiters_sum.clone()),
            Box::new(hydrate_total.clone()),
            Box::new(checkpoint_disk.clone()),
            Box::new(checkpoint_writes.clone()),
            Box::new(disk_free.clone()),
            Box::new(disk_total.clone()),
            Box::new(rss_bytes.clone()),
            Box::new(tokio_workers.clone()),
            Box::new(tokio_live_tasks.clone()),
            Box::new(tokio_global_queue.clone()),
            Box::new(tokio_busy_seconds.clone()),
            Box::new(tokio_park.clone()),
        ] {
            registry.register(c)?;
        }

        Ok(Arc::new(Self {
            registry,
            rpc_total,
            rpc_errors,
            rpc_latency,
            rpc_bytes,
            journal_bytes,
            ledger_count,
            fd_cache_ledgers,
            fenced_count,
            journal_force_total,
            entries_force_total,
            journal_force_waiters_sum,
            entries_force_waiters_sum,
            hydrate_total,
            checkpoint_disk,
            checkpoint_writes,
            disk_free,
            disk_total,
            rss_bytes,
            tokio_workers,
            tokio_live_tasks,
            tokio_global_queue,
            tokio_busy_seconds,
            tokio_park,
            last_tokio_busy_us: Arc::new(AtomicU64::new(0)),
            last_tokio_park: Arc::new(AtomicU64::new(0)),
            runtime,
        }))
    }

    /// Observe one RPC outcome.
    pub fn observe_rpc(
        &self,
        method: &str,
        ok: bool,
        error_kind: Option<&str>,
        bytes: Option<(u64, &'static str)>,
        started: Instant,
    ) {
        let result = if ok { "ok" } else { "error" };
        self.rpc_total.with_label_values(&[method, result]).inc();
        self.rpc_latency
            .with_label_values(&[method])
            .observe(started.elapsed().as_secs_f64());
        if !ok {
            self.rpc_errors
                .with_label_values(&[method, error_kind.unwrap_or("unknown")])
                .inc();
        }
        if let Some((n, direction)) = bytes {
            self.observe_bytes(method, direction, n);
        }
    }

    /// Record payload bytes for a method (`in` / `out`).
    pub fn observe_bytes(&self, method: &str, direction: &str, n: u64) {
        if n > 0 {
            self.rpc_bytes
                .with_label_values(&[method, direction])
                .inc_by(n);
        }
    }

    /// Refresh gauges from an admin snapshot.
    pub fn refresh_gauges(&self, snap: &AdminSnapshot) {
        self.journal_bytes.set(snap.journal_len as i64);
        self.ledger_count.set(snap.ledger_count as i64);
        self.fd_cache_ledgers.set(snap.fd_cache_ledgers as i64);
        self.fenced_count.set(snap.fenced_count as i64);
        self.journal_force_total
            .set(snap.journal_force_total as i64);
        self.entries_force_total
            .set(snap.entries_force_total as i64);
        self.journal_force_waiters_sum
            .set(snap.journal_force_waiters_sum as i64);
        self.entries_force_waiters_sum
            .set(snap.entries_force_waiters_sum as i64);
        self.hydrate_total.set(snap.hydrate_total as i64);
        self.checkpoint_disk.set(snap.checkpoint_disk as i64);
        self.checkpoint_writes.set(snap.checkpoint_writes as i64);
        self.rss_bytes.set(rss_bytes());
        self.apply_runtime();
    }

    /// Copy the latest Tokio runtime sample onto scrape gauges/counters.
    ///
    /// Steps:
    /// 1. Set worker / live-task / queue gauges from the sampler.
    /// 2. Advance busy-seconds and park counters by the delta since the last scrape.
    pub fn apply_runtime(&self) {
        let sample = &self.runtime;
        self.tokio_workers
            .set(sample.workers.load(Ordering::Relaxed));
        self.tokio_live_tasks
            .set(sample.live_tasks.load(Ordering::Relaxed));
        self.tokio_global_queue
            .set(sample.global_queue_depth.load(Ordering::Relaxed));
        let busy_us = sample.busy_us_total.load(Ordering::Relaxed);
        let prev_busy = self.last_tokio_busy_us.swap(busy_us, Ordering::Relaxed);
        if busy_us > prev_busy {
            self.tokio_busy_seconds
                .inc_by((busy_us - prev_busy) as f64 / 1_000_000.0);
        }
        let park = sample.park_total.load(Ordering::Relaxed);
        let prev_park = self.last_tokio_park.swap(park, Ordering::Relaxed);
        if park > prev_park {
            self.tokio_park.inc_by(park - prev_park);
        }
    }

    /// Refresh data-volume free/total gauges. `None` leaves the previous value.
    pub fn refresh_disk(&self, free: Option<u64>, total: Option<u64>) {
        if let Some(v) = free {
            self.disk_free.set(v as i64);
        }
        if let Some(v) = total {
            self.disk_total.set(v as i64);
        }
    }

    /// Encode Prometheus text exposition.
    pub fn encode(&self) -> Result<String, prometheus::Error> {
        let mut buf = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut buf)?;
        Ok(String::from_utf8_lossy(&buf).into_owned())
    }
}

/// Resident set size in bytes from `/proc/self/status`, or `0` when unavailable.
fn rss_bytes() -> i64 {
    let Ok(text) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in text.lines() {
        let Some(rest) = line.strip_prefix("VmRSS:") else {
            continue;
        };
        let kb: i64 = rest
            .split_whitespace()
            .next()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        return kb.saturating_mul(1024);
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telemetry::RuntimeSample;

    #[test]
    fn encode_lists_tokio_runtime_series() {
        let metrics = Metrics::new(RuntimeSample::new()).expect("metrics");
        metrics.apply_runtime();
        let text = metrics.encode().expect("encode");
        assert!(text.contains("openledger_tokio_workers"), "{text}");
        assert!(text.contains("openledger_tokio_live_tasks"), "{text}");
        assert!(
            text.contains("openledger_tokio_global_queue_depth"),
            "{text}"
        );
        assert!(
            text.contains("openledger_tokio_busy_seconds_total"),
            "{text}"
        );
        assert!(text.contains("openledger_tokio_park_total"), "{text}");
    }
}
