//! Settings from environment variables. Everything has a safe default for the demo.

use std::time::Duration;

#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    /// `kraken`, `coinbase` or `replay`, comma separated.
    pub sources: Vec<String>,
    pub symbols: Vec<String>,
    pub listen: String,
    pub silence: Duration,
    pub retention_1s_days: i64,
    pub retention_1m_days: i64,
    pub replay_trades_per_sec: u32,
    /// Replay file (JSON lines of trades). Empty means generated trades.
    pub replay_file: Option<String>,
    /// Play the replay file once with its own times and ids (for tests), instead of shifting it to now.
    pub replay_fixed: bool,
    /// Stop after the replay file is played. For tests.
    pub exit_when_done: bool,
    pub allow_webhooks: bool,
    pub telegram_token: Option<String>,
    /// Addresses of reverse proxies whose X-Forwarded-For is believed.
    pub trusted_proxies: Vec<std::net::IpAddr>,
    /// Live sockets one address may hold.
    pub ws_per_ip: usize,
    /// New alerts one address may create in a minute.
    pub alerts_per_min: usize,
}

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn number<T: std::str::FromStr>(name: &str, default: T) -> T {
    var(name)
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn flag(name: &str) -> bool {
    var(name)
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

fn list(name: &str, default: &str) -> Vec<String> {
    var(name)
        .unwrap_or_else(|| default.to_owned())
        .split(',')
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect()
}

impl Config {
    pub fn from_env() -> Self {
        Self {
            database_url: var("DATABASE_URL").unwrap_or_else(|| {
                "postgres://candlewire:candlewire@localhost:5432/candlewire".into()
            }),
            sources: list("CANDLEWIRE_SOURCES", "replay"),
            symbols: list("CANDLEWIRE_SYMBOLS", "BTC/USD,ETH/USD"),
            listen: var("CANDLEWIRE_LISTEN").unwrap_or_else(|| "0.0.0.0:3350".into()),
            silence: Duration::from_secs(number("CANDLEWIRE_SILENCE_SECS", 30)),
            retention_1s_days: number("CANDLEWIRE_RETENTION_1S_DAYS", 7),
            retention_1m_days: number("CANDLEWIRE_RETENTION_1M_DAYS", 90),
            replay_trades_per_sec: number("CANDLEWIRE_REPLAY_RATE", 20),
            replay_file: var("CANDLEWIRE_REPLAY_FILE"),
            replay_fixed: flag("CANDLEWIRE_REPLAY_FIXED"),
            exit_when_done: flag("CANDLEWIRE_EXIT_WHEN_DONE"),
            allow_webhooks: flag("CANDLEWIRE_ALLOW_WEBHOOKS"),
            telegram_token: var("CANDLEWIRE_TELEGRAM_TOKEN"),
            trusted_proxies: list("CANDLEWIRE_TRUSTED_PROXY", "")
                .iter()
                .filter_map(|p| p.parse().ok())
                .collect(),
            ws_per_ip: number("CANDLEWIRE_WS_PER_IP", 20),
            alerts_per_min: number("CANDLEWIRE_ALERTS_PER_MIN", 10),
        }
    }
}
