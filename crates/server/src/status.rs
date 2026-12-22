//! What the page and `/healthz` show about each data source.

use std::collections::BTreeMap;
use std::sync::Mutex;

use serde::Serialize;

#[derive(Debug, Clone, Default, Serialize)]
pub struct SourceInfo {
    pub connected: bool,
    pub last_trade_ms: Option<i64>,
    pub last_change_ms: i64,
    pub reconnects: u64,
    /// Symbols the exchange has accepted.
    pub subscribed: Vec<String>,
    /// The last error the exchange reported, for example a symbol it does not know.
    pub error: Option<String>,
}

#[derive(Debug, Default)]
pub struct Status {
    sources: Mutex<BTreeMap<String, SourceInfo>>,
}

impl Status {
    fn with<R>(&self, f: impl FnOnce(&mut BTreeMap<String, SourceInfo>) -> R) -> R {
        f(&mut self
            .sources
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner))
    }

    pub fn connected(&self, source: &str, at_ms: i64) {
        self.with(|m| {
            let s = m.entry(source.to_owned()).or_default();
            s.connected = true;
            s.last_change_ms = at_ms;
        });
    }

    pub fn disconnected(&self, source: &str, at_ms: i64) {
        self.with(|m| {
            let s = m.entry(source.to_owned()).or_default();
            s.connected = false;
            s.last_change_ms = at_ms;
            s.reconnects += 1;
            s.subscribed.clear();
        });
    }

    pub fn subscribed(&self, source: &str, symbol: &str) {
        self.with(|m| {
            let s = m.entry(source.to_owned()).or_default();
            if !s.subscribed.iter().any(|x| x == symbol) {
                s.subscribed.push(symbol.to_owned());
            }
        });
    }

    pub fn error(&self, source: &str, text: &str) {
        self.with(|m| m.entry(source.to_owned()).or_default().error = Some(text.to_owned()));
    }

    pub fn trade(&self, source: &str, ts_ms: i64) {
        self.with(|m| {
            let s = m.entry(source.to_owned()).or_default();
            s.last_trade_ms = Some(s.last_trade_ms.map_or(ts_ms, |old| old.max(ts_ms)));
        });
    }

    pub fn snapshot(&self) -> BTreeMap<String, SourceInfo> {
        self.with(|m| m.clone())
    }
}
