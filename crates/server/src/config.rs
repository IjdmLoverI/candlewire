//! Settings from environment variables. Everything has a safe default for the demo.
//!
//! A value that cannot be read is an error that names the variable. It is never replaced by the
//! default without a word. An empty value counts as "not set" (compose passes empty strings).

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::str::FromStr;
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
#[error("{name}: {message} (got {value:?})")]
pub struct ConfigError {
    pub name: &'static str,
    pub value: String,
    pub message: String,
}

fn bad(name: &'static str, value: &str, message: impl Into<String>) -> ConfigError {
    ConfigError {
        name,
        value: value.to_owned(),
        message: message.into(),
    }
}

/// An address range such as `172.18.0.0/16`, or a single address (a range of one).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cidr {
    addr: IpAddr,
    bits: u8,
}

impl Cidr {
    pub fn contains(&self, ip: IpAddr) -> bool {
        match (self.addr.to_canonical(), ip.to_canonical()) {
            (IpAddr::V4(a), IpAddr::V4(b)) => {
                let shift = 32 - u32::from(self.bits.min(32));
                shift == 32 || (u32::from(a) >> shift) == (u32::from(b) >> shift)
            }
            (IpAddr::V6(a), IpAddr::V6(b)) => {
                let shift = 128 - u32::from(self.bits.min(128));
                shift == 128 || (u128::from(a) >> shift) == (u128::from(b) >> shift)
            }
            _ => false,
        }
    }
}

impl FromStr for Cidr {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let (addr, bits) = match text.split_once('/') {
            Some((a, b)) => (a, Some(b)),
            None => (text, None),
        };
        let addr: IpAddr = addr
            .trim()
            .parse::<IpAddr>()
            .map_err(|_| "not an address".to_owned())?
            .to_canonical();
        let max = if addr.is_ipv4() { 32 } else { 128 };
        let bits = match bits {
            None => max,
            Some(b) => b
                .trim()
                .parse::<u8>()
                .map_err(|_| "bad prefix length".to_owned())?,
        };
        if bits > max {
            return Err("prefix length too long".into());
        }
        Ok(Self { addr, bits })
    }
}

#[derive(Clone)]
pub struct Config {
    pub database_url: String,
    /// `kraken`, `coinbase` or `replay`.
    pub sources: Vec<String>,
    pub symbols: Vec<String>,
    pub listen: SocketAddr,
    pub silence: Duration,
    pub retention_1s_days: i64,
    pub retention_1m_days: i64,
    /// Generated replay trades per second, for each symbol.
    pub replay_trades_per_sec: u32,
    /// Replay file (JSON lines of trades). Without it replay makes up trades.
    pub replay_file: Option<String>,
    /// Play the replay file once with its own times and ids (for tests), instead of shifting it to now.
    pub replay_fixed: bool,
    /// Stop after the replay file is played. For tests.
    pub exit_when_done: bool,
    pub allow_webhooks: bool,
    pub telegram_token: Option<String>,
    /// Reverse proxies whose X-Forwarded-For is believed (addresses or ranges).
    pub trusted_proxies: Vec<Cidr>,
    /// Live sockets one address may hold.
    pub ws_per_ip: usize,
    /// New alerts one address may create in a minute.
    pub alerts_per_min: usize,
    /// Active alerts one address may hold.
    pub alerts_per_ip: usize,
}

/// Only what is safe in a log: the database address and the bot token hold secrets.
impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("sources", &self.sources)
            .field("symbols", &self.symbols)
            .field("listen", &self.listen)
            .field("telegram", &self.telegram_token.is_some())
            .finish_non_exhaustive()
    }
}

type Lookup<'a> = &'a dyn Fn(&str) -> Option<String>;

fn var(get: Lookup<'_>, name: &str) -> Option<String> {
    get(name)
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

/// A whole number of at least `min`.
fn number<T>(get: Lookup<'_>, name: &'static str, default: T, min: T) -> Result<T, ConfigError>
where
    T: FromStr + PartialOrd + std::fmt::Display + Copy,
{
    let Some(text) = var(get, name) else {
        return Ok(default);
    };
    let value: T = text
        .parse()
        .map_err(|_| bad(name, &text, "expected a whole number, no unit"))?;
    if value < min {
        return Err(bad(name, &text, format!("must be at least {min}")));
    }
    Ok(value)
}

fn flag(get: Lookup<'_>, name: &'static str) -> Result<bool, ConfigError> {
    let Some(text) = var(get, name) else {
        return Ok(false);
    };
    match text.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(bad(
            name,
            &text,
            "expected on or off (also true, false, yes, no, 1, 0)",
        )),
    }
}

/// Refuses a list that names the same thing twice: two feeds of one exchange would fight over its state.
fn no_repeats(name: &'static str, items: &[String]) -> Result<(), ConfigError> {
    match items
        .iter()
        .enumerate()
        .find(|(i, s)| items[..*i].contains(s))
    {
        Some((_, twice)) => Err(bad(name, twice, "written twice")),
        None => Ok(()),
    }
}

fn list(get: Lookup<'_>, name: &str, default: &str) -> Vec<String> {
    var(get, name)
        .unwrap_or_else(|| default.to_owned())
        .split(',')
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect()
}

pub const SOURCES: [&str; 3] = ["kraken", "coinbase", "replay"];

impl Config {
    /// Where this server answers on its own machine: the listen address, or loopback if it listens
    /// everywhere.
    pub fn reachable_at(&self) -> SocketAddr {
        let ip = match self.listen.ip() {
            IpAddr::V4(ip) if ip.is_unspecified() => Ipv4Addr::LOCALHOST.into(),
            IpAddr::V6(ip) if ip.is_unspecified() => Ipv6Addr::LOCALHOST.into(),
            ip => ip,
        };
        SocketAddr::new(ip, self.listen.port())
    }

    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(&|name| std::env::var(name).ok())
    }

    /// Reads the settings through `get`, so tests can give any environment.
    pub fn from_lookup(get: Lookup<'_>) -> Result<Self, ConfigError> {
        let sources = list(get, "CANDLEWIRE_SOURCES", "replay");
        if sources.is_empty() {
            return Err(bad(
                "CANDLEWIRE_SOURCES",
                "",
                "at least one source is needed: kraken, coinbase or replay",
            ));
        }
        if let Some(unknown) = sources.iter().find(|s| !SOURCES.contains(&s.as_str())) {
            return Err(bad(
                "CANDLEWIRE_SOURCES",
                unknown,
                "unknown source; use kraken, coinbase or replay",
            ));
        }
        no_repeats("CANDLEWIRE_SOURCES", &sources)?;
        let symbols = list(get, "CANDLEWIRE_SYMBOLS", "BTC/USD,ETH/USD");
        if symbols.is_empty() {
            return Err(bad(
                "CANDLEWIRE_SYMBOLS",
                "",
                "at least one symbol is needed, for example BTC/USD",
            ));
        }
        if let Some(odd) = symbols
            .iter()
            .find(|s| s.split('/').count() != 2 || s.split('/').any(str::is_empty))
        {
            return Err(bad(
                "CANDLEWIRE_SYMBOLS",
                odd,
                "write a pair as BASE/QUOTE, for example BTC/USD",
            ));
        }
        no_repeats("CANDLEWIRE_SYMBOLS", &symbols)?;
        let listen_text = var(get, "CANDLEWIRE_LISTEN").unwrap_or_else(|| "0.0.0.0:3350".into());
        let listen = listen_text.parse().map_err(|_| {
            bad(
                "CANDLEWIRE_LISTEN",
                &listen_text,
                "expected an address and port, for example 0.0.0.0:3350",
            )
        })?;
        let mut trusted_proxies = Vec::new();
        for item in list(get, "CANDLEWIRE_TRUSTED_PROXY", "") {
            trusted_proxies.push(item.parse::<Cidr>().map_err(|m| {
                bad(
                    "CANDLEWIRE_TRUSTED_PROXY",
                    &item,
                    format!("{m}; use an address or a range like 172.18.0.0/16"),
                )
            })?);
        }
        Ok(Self {
            database_url: var(get, "DATABASE_URL").unwrap_or_else(|| {
                "postgres://candlewire:candlewire@localhost:5432/candlewire".into()
            }),
            sources,
            symbols,
            listen,
            silence: Duration::from_secs(number(get, "CANDLEWIRE_SILENCE_SECS", 30u64, 1)?),
            retention_1s_days: number(get, "CANDLEWIRE_RETENTION_1S_DAYS", 7i64, 1)?,
            retention_1m_days: number(get, "CANDLEWIRE_RETENTION_1M_DAYS", 90i64, 1)?,
            replay_trades_per_sec: number(get, "CANDLEWIRE_REPLAY_RATE", 20u32, 1)?,
            replay_file: var(get, "CANDLEWIRE_REPLAY_FILE"),
            replay_fixed: flag(get, "CANDLEWIRE_REPLAY_FIXED")?,
            exit_when_done: flag(get, "CANDLEWIRE_EXIT_WHEN_DONE")?,
            allow_webhooks: flag(get, "CANDLEWIRE_ALLOW_WEBHOOKS")?,
            telegram_token: var(get, "CANDLEWIRE_TELEGRAM_TOKEN"),
            trusted_proxies,
            ws_per_ip: number(get, "CANDLEWIRE_WS_PER_IP", 20usize, 1)?,
            alerts_per_min: number(get, "CANDLEWIRE_ALERTS_PER_MIN", 10usize, 1)?,
            alerts_per_ip: number(get, "CANDLEWIRE_ALERTS_PER_IP", 20usize, 1)?,
        })
    }
}
