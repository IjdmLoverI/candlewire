//! Candlewire server: exchange feeds, the engine that builds candles, storage and replay.

pub mod alerts;
pub mod api;
pub mod config;
pub mod engine;
pub mod exchange;
pub mod feed;
pub mod limits;
pub mod metrics;
pub mod replay;
pub mod serve;
pub mod status;
pub mod store;
pub mod supervise;

/// Unix time in milliseconds from the system clock.
pub fn now_ms() -> i64 {
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    i64::try_from(ms).unwrap_or(i64::MAX)
}

/// Chooses the `ring` crypto provider for TLS, once per process. Call it before any `wss://` or `https://` connection.
pub fn install_crypto() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}
