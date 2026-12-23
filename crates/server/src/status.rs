//! What the page and `/healthz` show about each data source and each symbol.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Mutex;

use serde::Serialize;

/// What is known about one symbol of one exchange.
#[derive(Debug, Clone, Default, Serialize)]
pub struct SymbolInfo {
    /// Time (exchange clock) of the newest trade of this symbol.
    pub last_trade_ms: Option<i64>,
    /// The exchange has accepted the subscription for this symbol on the present connection.
    pub subscribed: bool,
    /// The exchange refused this symbol, or said something about it that went wrong.
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SourceInfo {
    pub connected: bool,
    pub last_change_ms: i64,
    pub reconnects: u64,
    /// An error that names no symbol (for example a refused subscribe message).
    pub error: Option<String>,
    /// Time (host clock) of the last trade that was used for a candle.
    pub last_used_ms: Option<i64>,
    /// Trades refused or too late since the last one that was used. A feed that only delivers such
    /// trades is stuck, whatever its socket says.
    pub refused_since_used: u64,
    pub symbols: BTreeMap<String, SymbolInfo>,
}

#[derive(Debug, Default)]
pub struct Status {
    sources: Mutex<BTreeMap<String, SourceInfo>>,
    /// The engine writes the time here every second; `/healthz` checks it is fresh.
    engine_beat_ms: AtomicI64,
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
            // A new connection starts clean: errors of the old one are not true any more.
            s.error = None;
            for sym in s.symbols.values_mut() {
                sym.error = None;
            }
        });
    }

    pub fn disconnected(&self, source: &str, at_ms: i64) {
        self.with(|m| {
            let s = m.entry(source.to_owned()).or_default();
            s.connected = false;
            s.last_change_ms = at_ms;
            s.reconnects += 1;
            for sym in s.symbols.values_mut() {
                sym.subscribed = false;
            }
        });
    }

    pub fn subscribed(&self, source: &str, symbol: &str) {
        self.with(|m| {
            let s = m.entry(source.to_owned()).or_default();
            let sym = s.symbols.entry(symbol.to_owned()).or_default();
            sym.subscribed = true;
            sym.error = None;
        });
    }

    /// An error from the exchange. With a symbol it belongs to that symbol only.
    pub fn error(&self, source: &str, symbol: Option<&str>, text: &str) {
        self.with(|m| {
            let s = m.entry(source.to_owned()).or_default();
            match symbol {
                Some(symbol) => {
                    s.symbols.entry(symbol.to_owned()).or_default().error = Some(text.to_owned())
                }
                None => s.error = Some(text.to_owned()),
            }
        });
    }

    /// A trade of this symbol was used for a candle.
    pub fn used(&self, source: &str, symbol: &str, trade_ms: i64, wall_ms: i64) {
        self.with(|m| {
            let s = m.entry(source.to_owned()).or_default();
            s.last_used_ms = Some(wall_ms);
            s.refused_since_used = 0;
            let sym = s.symbols.entry(symbol.to_owned()).or_default();
            sym.last_trade_ms = Some(sym.last_trade_ms.map_or(trade_ms, |old| old.max(trade_ms)));
        });
    }

    /// A trade was refused (stamped in the future) or came too late.
    pub fn refused(&self, source: &str) {
        self.with(|m| m.entry(source.to_owned()).or_default().refused_since_used += 1);
    }

    /// The engine reports in once a second.
    pub fn beat(&self, wall_ms: i64) {
        self.engine_beat_ms.store(wall_ms, Ordering::Relaxed);
    }

    /// Time of the engine's last heartbeat, or 0 if it never beat.
    pub fn engine_beat_ms(&self) -> i64 {
        self.engine_beat_ms.load(Ordering::Relaxed)
    }

    pub fn snapshot(&self) -> BTreeMap<String, SourceInfo> {
        self.with(|m| m.clone())
    }
}
