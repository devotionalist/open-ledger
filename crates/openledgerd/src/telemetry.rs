//! Process telemetry for the Bookie: JSON/text tracing, optional tokio-console,
//! optional OTLP, and Tokio runtime samples for `/metrics`.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::WithExportConfig;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer;

/// Enable tokio-console (`1` / `true` / `on`). Default off.
pub const TOKIO_CONSOLE: &str = "OPENLEDGER_TOKIO_CONSOLE";
/// tokio-console listen address. Default `127.0.0.1:6670`.
pub const TOKIO_CONSOLE_ADDR: &str = "OPENLEDGER_TOKIO_CONSOLE_ADDR";
/// Standard OTLP endpoint. When unset, traces stay local.
pub const OTEL_EXPORTER_OTLP_ENDPOINT: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";
/// Standard OTEL service name override.
pub const OTEL_SERVICE_NAME: &str = "OTEL_SERVICE_NAME";
/// `json` selects JSON logs; any other value keeps the default text format.
pub const RUST_LOG_FORMAT: &str = "RUST_LOG_FORMAT";

const DEFAULT_CONSOLE_ADDR: &str = "127.0.0.1:6670";
const SAMPLE_EVERY: Duration = Duration::from_secs(1);
const SERVICE: &str = "openledgerd";

/// Last Tokio runtime sample copied onto `/metrics`.
#[derive(Debug, Default)]
pub struct RuntimeSample {
    /// Tokio worker threads.
    pub workers: AtomicI64,
    /// Live tasks on this runtime.
    pub live_tasks: AtomicI64,
    /// Global injection-queue depth.
    pub global_queue_depth: AtomicI64,
    /// Accumulated worker busy time in microseconds.
    pub busy_us_total: AtomicU64,
    /// Accumulated worker park count.
    pub park_total: AtomicU64,
}

impl RuntimeSample {
    /// Empty sample used before the first monitor tick.
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
}

fn env_filter() -> EnvFilter {
    EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"))
}

fn wants_json() -> bool {
    std::env::var(RUST_LOG_FORMAT)
        .map(|v| v.eq_ignore_ascii_case("json"))
        .unwrap_or(false)
}

fn env_flag(name: &str) -> bool {
    std::env::var(name)
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "on" | "yes"))
        .unwrap_or(false)
}

/// Install the process subscriber.
///
/// Steps:
/// 1. Build an `EnvFilter` from `RUST_LOG` (default `info`).
/// 2. Attach a JSON or text fmt layer from [`RUST_LOG_FORMAT`].
/// 3. If [`TOKIO_CONSOLE`] is on, attach `console_subscriber` on [`TOKIO_CONSOLE_ADDR`].
/// 4. If [`OTEL_EXPORTER_OTLP_ENDPOINT`] is set, attach an OTLP span exporter.
///
/// Failure: panics when the console address is invalid or OTLP exporter
/// construction fails, matching the previous `fmt().init()` contract.
pub fn init() {
    if let Err(e) = try_init() {
        panic!("telemetry init: {e}");
    }
}

fn try_init() -> Result<(), String> {
    let filter = env_filter();
    let console_on = env_flag(TOKIO_CONSOLE);
    let otel_endpoint = std::env::var(OTEL_EXPORTER_OTLP_ENDPOINT)
        .ok()
        .filter(|s| !s.is_empty());
    if wants_json() {
        let fmt = tracing_subscriber::fmt::layer()
            .json()
            .with_current_span(true)
            .with_span_list(false);
        finish(
            tracing_subscriber::registry().with(filter).with(fmt),
            console_on,
            otel_endpoint,
        )
    } else {
        // Match the previous `fmt().with_max_level(INFO)` text default.
        let fmt = tracing_subscriber::fmt::layer().with_filter(LevelFilter::INFO);
        finish(
            tracing_subscriber::registry().with(filter).with(fmt),
            console_on,
            otel_endpoint,
        )
    }
}

fn finish<S>(registry: S, console_on: bool, otel_endpoint: Option<String>) -> Result<(), String>
where
    S: tracing::Subscriber
        + for<'a> tracing_subscriber::registry::LookupSpan<'a>
        + SubscriberInitExt
        + SubscriberExt
        + Send
        + Sync
        + 'static,
{
    match (console_on, otel_endpoint) {
        (false, None) => registry.try_init().map_err(|e| e.to_string()),
        (true, None) => {
            let console = console_layer()?;
            registry.with(console).try_init().map_err(|e| e.to_string())
        }
        (false, Some(endpoint)) => {
            let otel = otel_layer(&endpoint)?;
            registry.with(otel).try_init().map_err(|e| e.to_string())
        }
        (true, Some(endpoint)) => {
            let console = console_layer()?;
            let otel = otel_layer(&endpoint)?;
            registry
                .with(console)
                .with(otel)
                .try_init()
                .map_err(|e| e.to_string())
        }
    }
}

/// Sample this process Tokio runtime into `sample` until the task is dropped.
///
/// Steps:
/// 1. Build a [`tokio_metrics::RuntimeMonitor`] for the current handle.
/// 2. Every [`SAMPLE_EVERY`], copy workers / live tasks / queue depth.
/// 3. Add interval busy time and park counts onto the cumulative totals.
pub fn spawn_runtime_sampler(sample: Arc<RuntimeSample>) {
    let handle = tokio::runtime::Handle::current();
    tokio::spawn(async move {
        let monitor = tokio_metrics::RuntimeMonitor::new(&handle);
        let mut intervals = monitor.intervals();
        loop {
            if let Some(metrics) = intervals.next() {
                sample
                    .workers
                    .store(metrics.workers_count as i64, Ordering::Relaxed);
                sample
                    .live_tasks
                    .store(metrics.live_tasks_count as i64, Ordering::Relaxed);
                sample
                    .global_queue_depth
                    .store(metrics.global_queue_depth as i64, Ordering::Relaxed);
                sample.busy_us_total.fetch_add(
                    metrics.total_busy_duration.as_micros() as u64,
                    Ordering::Relaxed,
                );
                sample
                    .park_total
                    .fetch_add(metrics.total_park_count, Ordering::Relaxed);
            }
            tokio::time::sleep(SAMPLE_EVERY).await;
        }
    });
}

fn console_layer<S>() -> Result<impl tracing_subscriber::Layer<S>, String>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    let raw = std::env::var(TOKIO_CONSOLE_ADDR).unwrap_or_else(|_| DEFAULT_CONSOLE_ADDR.into());
    let addr: SocketAddr = raw
        .parse()
        .map_err(|e| format!("invalid {TOKIO_CONSOLE_ADDR} {raw:?}: {e}"))?;
    Ok(console_subscriber::ConsoleLayer::builder()
        .server_addr(addr)
        .spawn())
}

fn otel_layer<S>(
    endpoint: &str,
) -> Result<tracing_opentelemetry::OpenTelemetryLayer<S, opentelemetry_sdk::trace::Tracer>, String>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .map_err(|e| format!("otlp exporter: {e}"))?;
    let name = std::env::var(OTEL_SERVICE_NAME).unwrap_or_else(|_| SERVICE.to_string());
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(
            opentelemetry_sdk::Resource::builder()
                .with_service_name(name)
                .build(),
        )
        .build();
    let tracer = provider.tracer(SERVICE);
    std::mem::forget(provider);
    Ok(tracing_opentelemetry::layer().with_tracer(tracer))
}
