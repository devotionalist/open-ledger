//! openledgerd — local Bookie process for open-ledger.
//!
//! Serves Bookie gRPC with a **Callback / async reaction** model (tonic):
//! receive schedules mutate work onto a write [`WorkPool`] and reads onto a
//! separate read pool; memory-only RPCs finish inline — equivalent discipline
//! to OpenKV's CallbackService + WorkPool.
//!
//! Also serves HTTP admin / metrics on `--http` (`/`, `/metrics`, `/ready`, `/live`).
//!
//! Graceful shutdown: SIGTERM / SIGINT → stop accept → drain in-flight RPCs
//! (up to `--shutdown-grace-secs`) → journal flush → exit.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use open_ledger::{
    infer_unspecified_mode, o_direct_enabled, set_o_direct, EntriesBatch, JournalBatch,
    LedgerStorageMode, LedgerStore, LocalBookie, Quorum, DEFAULT_LEDGER_FD_CACHE_MAX,
};
use tonic::transport::Server;
use tracing::{info, warn};

mod grpc;
mod http;
mod logging;
mod metrics;
mod telemetry;
mod work_pool;

use grpc::pb::bookie_server::BookieServer;
use grpc::BookieService;
use metrics::Metrics;
use work_pool::WorkPool;

/// CLI flags for openledgerd (data dir, identity, listen, shutdown, smoke).
#[derive(Debug, Parser)]
#[command(name = "openledgerd", about = "open-ledger bookie daemon")]
struct Args {
    /// Data directory (Journal + ledger storage).
    #[arg(long, default_value = "./data")]
    data_dir: PathBuf,

    /// Bookie identity (must match ensemble membership from broker).
    #[arg(long, default_value = "bookie-0")]
    bookie_id: String,

    /// gRPC listen address (Callback/async service).
    #[arg(long, default_value = "0.0.0.0:3181")]
    listen: SocketAddr,

    /// HTTP admin / metrics listen address (`/`, `/metrics`, `/ready`, `/live`).
    #[arg(long, default_value = "0.0.0.0:3182")]
    http: SocketAddr,

    /// After SIGTERM/SIGINT, seconds to drain in-flight RPCs before abort.
    #[arg(long, default_value_t = 25)]
    shutdown_grace_secs: u64,

    /// Journal flusher: max coalesce delay after work appears (ms). `0` = force ASAP.
    #[arg(long, default_value_t = 5)]
    journal_batch_ms: u64,

    /// Journal flusher: force when at least this many waiters are pending.
    #[arg(long, default_value_t = 64)]
    journal_batch_max: usize,

    /// Roll `journal-{start}.log` when the active segment reaches this size.
    /// Fully checkpointed sealed segments are then deleted. `0` disables. Default: 64 MiB.
    #[arg(long, default_value_t = 64 * 1024 * 1024)]
    journal_max_segment_bytes: u64,

    /// Entries flusher: max coalesce delay after work appears (ms). `0` = force ASAP.
    #[arg(long, default_value_t = 5)]
    entries_batch_ms: u64,

    /// Entries flusher: force when at least this many waiters are pending.
    #[arg(long, default_value_t = 64)]
    entries_batch_max: usize,

    /// Max ledgers whose `entries.bin` + `index.bin` FDs stay open (`0` = unbounded).
    /// Ignored in `shared-log` mode.
    #[arg(long, default_value_t = DEFAULT_LEDGER_FD_CACHE_MAX)]
    ledger_fd_cache_max: usize,

    /// Open journal / entries / shared-log data FDs with O_DIRECT (Linux) or F_NOCACHE (macOS).
    /// Also enabled by `OPENLEDGER_O_DIRECT=1`. Default off.
    #[arg(long, default_value_t = false)]
    o_direct: bool,

    /// Ledger storage layout: `shared-log` (shared EntryLog + RocksDB) or `files`
    /// (per-ledger entries/index). When omitted, keep an existing cookie, keep
    /// cookie-less dirs that already have ledgers on `files`, otherwise
    /// `shared-log`. Written to `{data_dir}/storage_mode` on first open.
    #[arg(long)]
    ledger_storage: Option<LedgerStorageMode>,

    /// Optional smoke: create ledger 1 and append one entry then exit.
    #[arg(long, default_value_t = false)]
    smoke: bool,

    /// Exit 0 when `{data_dir}/bookie_id` exists. Container readiness probe helper.
    /// Does not open the journal.
    #[arg(long, default_value_t = false)]
    ready: bool,

    /// Write work-pool threads for journal / mutate RPCs (`0` = auto ≈ `2×CPU/3`,
    /// hard-capped at `2×CPU`). Legacy alias: `--work-pool-size`.
    #[arg(long, visible_alias = "work-pool-size", default_value_t = 0)]
    work_pool_write_size: usize,

    /// Read work-pool threads for `ReadEntry` / `ReadEntries` (`0` = auto = budget
    /// remainder after write+wait; hard-capped at `2×CPU`).
    #[arg(long, default_value_t = 0)]
    work_pool_read_size: usize,
}

/// Purpose: Run openledgerd until shutdown with OS threads capped at `2×CPU`.
///
/// Steps:
/// 1. Build a multi-thread Tokio runtime (`workers=1×CPU`, `max_blocking=2×CPU`).
/// 2. `block_on` the async bookie serve path.
fn main() -> open_ledger::Result<()> {
    let cpus = WorkPool::cpu_count();
    let blocking = WorkPool::max_os_workers();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(cpus)
        .max_blocking_threads(blocking)
        .thread_name("tokio-rt-worker")
        .build()
        .map_err(open_ledger::Error::Io)?;
    rt.block_on(async_main())
}

async fn async_main() -> open_ledger::Result<()> {
    logging::init();
    let runtime = telemetry::RuntimeSample::new();
    telemetry::spawn_runtime_sampler(Arc::clone(&runtime));

    let args = Args::parse();
    if args.o_direct {
        set_o_direct(true);
    }
    if args.ready {
        let id = std::fs::read_to_string(args.data_dir.join("bookie_id"))?;
        if id.trim().is_empty() {
            return Err(open_ledger::Error::InvalidArgument(
                "empty bookie_id cookie".into(),
            ));
        }
        return Ok(());
    }

    info!(
        data_dir = %args.data_dir.display(),
        bookie_id = %args.bookie_id,
        "opening local bookie"
    );

    let journal_batch = JournalBatch {
        max_delay: Duration::from_millis(args.journal_batch_ms),
        max_records: args.journal_batch_max,
        max_segment_bytes: args.journal_max_segment_bytes,
    };
    let entries_batch = EntriesBatch {
        max_delay: Duration::from_millis(args.entries_batch_ms),
        max_records: args.entries_batch_max,
    };
    // Omitted flag: cookie, else legacy files dirs, else shared-log.
    let ledger_storage = match args.ledger_storage {
        Some(mode) => mode,
        None => infer_unspecified_mode(&args.data_dir)?,
    };
    info!(
        journal_batch_ms = args.journal_batch_ms,
        journal_batch_max = args.journal_batch_max,
        journal_max_segment_bytes = args.journal_max_segment_bytes,
        entries_batch_ms = args.entries_batch_ms,
        entries_batch_max = args.entries_batch_max,
        ledger_fd_cache_max = args.ledger_fd_cache_max,
        ledger_storage = %ledger_storage,
        o_direct = o_direct_enabled(),
        "journal + entries group-commit batching"
    );
    let bookie = Arc::new(LocalBookie::open_with_mode(
        &args.data_dir,
        args.bookie_id.clone(),
        journal_batch,
        entries_batch,
        args.ledger_fd_cache_max,
        ledger_storage,
    )?);
    let metrics = Metrics::new(Arc::clone(&runtime))
        .map_err(|e| open_ledger::Error::InvalidArgument(format!("metrics registry: {e}")))?;
    metrics.refresh_gauges(&bookie.admin_snapshot(0));
    metrics.apply_runtime();

    if args.smoke {
        let ens = vec![args.bookie_id.clone()];
        match bookie.create(1, Quorum::ONE, ens, &args.bookie_id) {
            Ok(()) => {}
            Err(open_ledger::Error::AlreadyExists(_)) => {}
            Err(e) => return Err(e),
        }
        // Sync LedgerStore appends are fine for smoke; production writers should
        // pipeline (PipelineWriter / async multi-inflight) so journal group commit
        // sees concurrent waiters.
        let next = bookie.read(1, 0, 1024)?.len() as u64;
        bookie.append(
            1,
            next,
            next as i64 - 1,
            bytes::Bytes::from_static(b"smoke"),
        )?;
        info!(entry_id = next, "smoke append ok");
        bookie.flush()?;
        return Ok(());
    }

    tokio::spawn({
        let bookie = Arc::clone(&bookie);
        let metrics = Arc::clone(&metrics);
        async move {
            if let Err(err) = http::serve(args.http, bookie, metrics).await {
                tracing::error!(%err, "HTTP admin server exited");
            }
        }
    });

    let grace = Duration::from_secs(args.shutdown_grace_secs);
    // Process WorkPool budget ≤ 2×CPU: write ≈ wait ≈ budget/3, read = remainder.
    let write_pool_size =
        WorkPool::resolve_size(args.work_pool_write_size, WorkPool::default_write_size());
    // Wait mirrors write (prepare must not block on journal wait); same default helper.
    let wait_pool_size = WorkPool::resolve_size(write_pool_size, WorkPool::default_wait_size());
    let read_pool_size =
        WorkPool::resolve_size(args.work_pool_read_size, WorkPool::default_read_size());
    let write_pool = WorkPool::new("bookie-write", write_pool_size);
    // Same size as write: held across journal sync_data while write pool keeps preparing.
    let wait_pool = WorkPool::new("bookie-wait", wait_pool_size);
    let read_pool = WorkPool::new("bookie-read", read_pool_size);

    info!(
        %args.listen,
        model = "callback/async-reaction+work-pool",
        work_pool_write_size = write_pool_size,
        work_pool_wait_size = wait_pool_size,
        work_pool_read_size = read_pool_size,
        work_pool_os_cap = WorkPool::max_os_workers(),
        shutdown_grace_secs = args.shutdown_grace_secs,
        "serving bookie gRPC"
    );

    // HTTP/2: large windows + keepalive so one client conn can multiplex many
    // in-flight AddEntry / ReadEntry streams (matches Go DialBookie defaults).
    let serve = Server::builder()
        .concurrency_limit_per_connection(1024)
        .initial_connection_window_size(1 << 20)
        .initial_stream_window_size(1 << 20)
        .http2_keepalive_interval(Some(Duration::from_secs(30)))
        .http2_keepalive_timeout(Some(Duration::from_secs(10)))
        .http2_adaptive_window(Some(true))
        .add_service(BookieServer::new(BookieService::new(
            Arc::clone(&bookie),
            Arc::clone(&metrics),
            Arc::clone(&write_pool),
            Arc::clone(&wait_pool),
            Arc::clone(&read_pool),
        )))
        .serve_with_shutdown(args.listen, async move {
            wait_shutdown_signal().await;
            info!(
                grace_secs = grace.as_secs(),
                "shutdown signal; draining gRPC"
            );
        });

    // Second signal waiter: if drain exceeds grace, abort the serve future.
    tokio::select! {
        res = serve => {
            res.map_err(|e| open_ledger::Error::InvalidArgument(format!("grpc serve: {e}")))?;
            info!("gRPC drained");
        }
        _ = async {
            wait_shutdown_signal().await;
            tokio::time::sleep(grace).await;
        } => {
            warn!(
                grace_secs = grace.as_secs(),
                "shutdown grace elapsed; aborting remaining connections"
            );
        }
    }

    match bookie.flush() {
        Ok(()) => info!("journal flushed; exiting"),
        Err(e) => warn!(error = %e, "journal flush failed on shutdown"),
    }
    Ok(())
}

/// Block until SIGINT or (on Unix) SIGTERM.
async fn wait_shutdown_signal() {
    let ctrl_c = async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            warn!(error = %e, "ctrl_c handler failed");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(e) => warn!(error = %e, "SIGTERM handler failed"),
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
