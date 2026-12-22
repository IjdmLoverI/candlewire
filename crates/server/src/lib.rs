//! Candlewire server: exchange feeds, the engine that builds candles, storage and replay.

pub mod config;
pub mod engine;
pub mod exchange;
pub mod feed;
pub mod metrics;
pub mod replay;
pub mod store;

/// Unix time in milliseconds from the system clock.
pub fn now_ms() -> i64 {
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    i64::try_from(ms).unwrap_or(i64::MAX)
}
