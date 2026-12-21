//! Colocated AutoRecovery: bookie registry heartbeat, auditor election,
//! auditor scan, and a ReplicationWorker targeting the local bookie.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use open_ledger_oxia::{
    bookie_state, connect_coord, Auditor, AuditorConfig, AuditorElection, BookieInfo,
    BookieRegistry, CoordBackend, OrphanReaper, ReplicationWorker, WorkerConfig,
    DEFAULT_ORPHAN_GC_SECS,
};
use tracing::{info, warn};

mod http;
mod logging;
mod metrics;

use metrics::ArMetrics;

/// CLI flags for the colocated AutoRecovery sidecar.
#[derive(Debug, Parser)]
#[command(name = "openledger-autorecovery")]
#[command(about = "BookKeeper-style AutoRecovery sidecar for open-ledger")]
struct Args {
    /// Coordination backend: `oxia` (default) or `openkv`.
    #[arg(long, env = "COORD_BACKEND", default_value = "oxia")]
    coord_backend: String,

    /// Oxia service address (`host:port`). Used when `--coord-backend=oxia`.
    #[arg(long, env = "OXIA_SERVICE", default_value = "oxia:6648")]
    oxia: String,

    /// OpenKV Gateway address (`host:port`). Used when `--coord-backend=openkv`.
    #[arg(long, env = "OPENKV_ADDR", default_value = "openkv:19000")]
    openkv: String,

    /// OpenKV ephemeral TTL (registry / election / locks). Ignored for Oxia.
    #[arg(long, env = "OPENKV_EPHEMERAL_TTL_SECS", default_value = "15")]
    openkv_ephemeral_ttl_secs: u64,

    /// Local bookie id (usually the StatefulSet pod name).
    #[arg(long, env = "BOOKIE_ID")]
    bookie_id: String,

    /// Reachable address of this bookie for other workers (`host:port`).
    #[arg(long, env = "BOOKIE_ADDRESS")]
    bookie_address: String,

    /// Local bookie gRPC for recoveryAdd (in-pod loopback).
    #[arg(long, env = "LOCAL_BOOKIE_ADDR", default_value = "127.0.0.1:3181")]
    local_bookie_addr: String,

    /// Local bookie HTTP admin for disk watermarks (in-pod).
    #[arg(long, env = "LOCAL_BOOKIE_HTTP", default_value = "127.0.0.1:3182")]
    local_bookie_http: String,

    /// Force Readonly registration (ops drain / disk maintenance).
    #[arg(long, env = "BOOKIE_READONLY", default_value_t = false)]
    readonly: bool,

    /// Comma-separated isolation groups (empty = all groups).
    #[arg(long, env = "BOOKIE_ISOLATION_GROUPS", default_value = "")]
    isolation_groups: String,

    /// Mark Readonly when used disk ratio ≥ this percent (0 disables).
    #[arg(long, env = "BOOKIE_DISK_FULL_PCT", default_value_t = 95)]
    disk_full_pct: u8,

    /// Identity used for auditor election (defaults to bookie id).
    #[arg(long, env = "AUDITOR_IDENTITY")]
    auditor_identity: Option<String>,

    /// HTTP admin / metrics listen address.
    #[arg(long, default_value = "0.0.0.0:3183")]
    http: SocketAddr,

    /// lostBookieRecoveryDelay.
    #[arg(long, default_value = "30")]
    lost_bookie_delay_secs: u64,

    /// OPEN ledger grace before fencing the last fragment.
    #[arg(long, default_value = "5")]
    open_ledger_grace_secs: u64,

    /// Registry / election refresh interval.
    #[arg(long, default_value = "5")]
    heartbeat_secs: u64,

    /// Worker poll interval.
    #[arg(long, default_value = "2")]
    worker_poll_secs: u64,

    /// Max under-replicated tasks per poll tick (clamped to ≥1).
    #[arg(long, default_value = "4")]
    worker_max_tasks_per_tick: usize,

    /// Milliseconds to pause between recoveryAdd calls (`0` disables).
    #[arg(long, default_value = "0")]
    worker_entry_interval_ms: u64,

    /// Max payload bytes copied per worker tick (`0` = unlimited).
    #[arg(long, default_value = "67108864")]
    worker_max_copy_bytes_per_tick: usize,

    /// Orphan GC interval in seconds (auditor leader only).
    #[arg(long, env = "ORPHAN_GC_SECS", default_value = "60")]
    orphan_gc_secs: u64,

    /// Do not rereplicate `E=1` ledgers after a bookie loss (default on).
    ///
    /// `E > 1` still uses the normal under-replicated queue. Set
    /// `E1_SKIP_UNDERREPLICATED=false` to restore E=1 enqueue / in-place repair.
    #[arg(
        long,
        env = "E1_SKIP_UNDERREPLICATED",
        default_value_t = true,
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    e1_skip_underreplicated: bool,
}

fn main() {
    logging::init();

    let args = Args::parse();
    let identity = args
        .auditor_identity
        .unwrap_or_else(|| args.bookie_id.clone());
    let heartbeat = Duration::from_secs(args.heartbeat_secs);
    let metrics = ArMetrics::new().unwrap_or_else(|err| panic!("metrics: {err}"));
    let observer = Arc::clone(&metrics) as open_ledger_oxia::SharedObserver;

    let backend = CoordBackend::parse(&args.coord_backend).unwrap_or_else(|err| {
        panic!("{err}");
    });
    let isolation_groups: Vec<String> = args
        .isolation_groups
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    info!(
        coord_backend = ?backend,
        oxia = %args.oxia,
        openkv = %args.openkv,
        bookie_id = %args.bookie_id,
        bookie_address = %args.bookie_address,
        readonly = args.readonly,
        isolation_groups = ?isolation_groups,
        disk_full_pct = args.disk_full_pct,
        http = %args.http,
        e1_skip_underreplicated = args.e1_skip_underreplicated,
        "starting openledger-autorecovery"
    );

    http::spawn(args.http, args.bookie_id.clone(), Arc::clone(&metrics));

    let coord = connect_coord(
        backend,
        &args.oxia,
        &args.openkv,
        Duration::from_secs(args.openkv_ephemeral_ttl_secs.max(1)),
    )
    .unwrap_or_else(|err| panic!("coord connect failed: {err}"));

    let registry = Arc::new(BookieRegistry::with_observer(
        Arc::clone(&coord),
        Arc::clone(&observer),
    ));
    let mut info = BookieInfo::new(args.bookie_id.clone(), args.bookie_address.clone());
    info.isolation_groups = isolation_groups;
    if args.readonly {
        info.state = bookie_state::READONLY.to_string();
    }
    let local_http = args.local_bookie_http.clone();
    let force_ro = args.readonly;
    let disk_full_pct = args.disk_full_pct;
    refresh_from_bookie_http(&mut info, &local_http, force_ro, disk_full_pct);
    if let Err(err) = registry.register(&info) {
        warn!(%err, "initial bookie register failed");
    }
    registry.spawn_heartbeat_with(info, heartbeat, move |info| {
        refresh_from_bookie_http(info, &local_http, force_ro, disk_full_pct);
    });

    let election = Arc::new(AuditorElection::with_observer(
        Arc::clone(&coord),
        identity,
        Arc::clone(&observer),
    ));
    election.spawn(heartbeat);

    Arc::new(Auditor::new(
        Arc::clone(&coord),
        election.leader_flag(),
        AuditorConfig {
            lost_bookie_delay: Duration::from_secs(args.lost_bookie_delay_secs),
            scan_interval: heartbeat,
            e1_skip_underreplicated: args.e1_skip_underreplicated,
            observer: Arc::clone(&observer),
        },
    ))
    .spawn();

    Arc::new(ReplicationWorker::new(
        Arc::clone(&coord),
        WorkerConfig {
            poll_interval: Duration::from_secs(args.worker_poll_secs),
            open_ledger_grace: Duration::from_secs(args.open_ledger_grace_secs),
            local_bookie_id: args.bookie_id,
            local_bookie_addr: args.local_bookie_addr,
            max_tasks_per_tick: args.worker_max_tasks_per_tick.max(1),
            entry_interval: Duration::from_millis(args.worker_entry_interval_ms),
            max_copy_bytes_per_tick: args.worker_max_copy_bytes_per_tick,
            e1_skip_underreplicated: args.e1_skip_underreplicated,
            observer,
        },
    ))
    .spawn();

    let gc_every = if args.orphan_gc_secs == 0 {
        DEFAULT_ORPHAN_GC_SECS
    } else {
        args.orphan_gc_secs
    };
    Arc::new(OrphanReaper::new(
        Arc::clone(&coord),
        election.leader_flag(),
        Duration::from_secs(gc_every),
        open_ledger::DEFAULT_ORPHAN_GRACE_MS,
    ))
    .spawn();

    loop {
        std::thread::park();
    }
}

/// Pull disk stats from openledgerd `/api/v1/status` and apply Readonly watermark.
fn refresh_from_bookie_http(
    info: &mut BookieInfo,
    local_http: &str,
    force_readonly: bool,
    disk_full_pct: u8,
) {
    if let Some((free, total)) = fetch_disk_stats(local_http) {
        info.disk_free_bytes = Some(free);
        info.disk_total_bytes = Some(total);
    }
    if force_readonly {
        info.state = bookie_state::READONLY.to_string();
        return;
    }
    if disk_full_pct == 0 {
        info.state = bookie_state::WRITABLE.to_string();
        return;
    }
    if let Some(ratio) = info.disk_used_ratio() {
        let pct = (ratio * 100.0).round() as u8;
        if pct >= disk_full_pct {
            if info.state != bookie_state::READONLY {
                warn!(
                    bookie_id = %info.bookie_id,
                    used_pct = pct,
                    threshold = disk_full_pct,
                    "disk watermark: marking Readonly"
                );
            }
            info.state = bookie_state::READONLY.to_string();
            return;
        }
    }
    info.state = bookie_state::WRITABLE.to_string();
}

fn fetch_disk_stats(host_port: &str) -> Option<(u64, u64)> {
    let mut stream = TcpStream::connect(host_port).ok()?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
    let req =
        format!("GET /api/v1/status HTTP/1.0\r\nHost: {host_port}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).ok()?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf);
    let body = text.split("\r\n\r\n").nth(1)?;
    let v: serde_json::Value = serde_json::from_str(body).ok()?;
    let free = v.get("disk_free_bytes")?.as_u64()?;
    let total = v.get("disk_total_bytes")?.as_u64()?;
    Some((free, total))
}
