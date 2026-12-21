//! Shared tracing init: text by default, JSON when `RUST_LOG_FORMAT=json`.
//! Optional tokio-console and OTLP faces live in [`crate::telemetry`].

/// Install the global subscriber. Call once at process start.
pub fn init() {
    crate::telemetry::init();
}
