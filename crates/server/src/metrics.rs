//! Process-wide counters, shown at `/metrics` in the Prometheus text format.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

#[derive(Debug, Default)]
pub struct Counter(AtomicU64);

impl Counter {
    pub fn inc(&self) {
        self.add(1);
    }

    pub fn add(&self, n: u64) {
        self.0.fetch_add(n, Ordering::Relaxed);
    }

    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Default)]
pub struct Metrics {
    pub trades: Counter,
    pub rejected_duplicate: Counter,
    pub rejected_late: Counter,
    pub rejected_invalid: Counter,
    pub parse_errors: Counter,
    pub reconnects: Counter,
    pub gaps: Counter,
    pub candles_written: Counter,
    pub write_errors: Counter,
    pub rejected_future: Counter,
    pub late_dropped: Counter,
    pub rows_refused: Counter,
    pub clock_pullbacks: Counter,
    pub alert_checks_lagged: Counter,
    pub source_errors: Counter,
    pub missed_trades: Counter,
    pub ws_lagged: Counter,
    pub ws_closed_slow: Counter,
}

pub fn get() -> &'static Metrics {
    static METRICS: OnceLock<Metrics> = OnceLock::new();
    METRICS.get_or_init(Metrics::default)
}

/// The counters as Prometheus text.
pub fn render() -> String {
    let m = get();
    let rows: [(&str, &str, u64); 18] = [
        (
            "candlewire_trades_total",
            "Trades used to build candles.",
            m.trades.get(),
        ),
        (
            "candlewire_rejected_duplicate_total",
            "Trades dropped as repeats.",
            m.rejected_duplicate.get(),
        ),
        (
            "candlewire_rejected_late_total",
            "Trades dropped because their candle was closed.",
            m.rejected_late.get(),
        ),
        (
            "candlewire_rejected_invalid_total",
            "Trades dropped as invalid.",
            m.rejected_invalid.get(),
        ),
        (
            "candlewire_parse_errors_total",
            "Frames that could not be read.",
            m.parse_errors.get(),
        ),
        (
            "candlewire_reconnects_total",
            "Feed connections that were lost.",
            m.reconnects.get(),
        ),
        (
            "candlewire_gaps_total",
            "Gaps recorded after outages.",
            m.gaps.get(),
        ),
        (
            "candlewire_candles_written_total",
            "Candle rows written to the database.",
            m.candles_written.get(),
        ),
        (
            "candlewire_write_errors_total",
            "Failed database batches.",
            m.write_errors.get(),
        ),
        (
            "candlewire_rejected_future_total",
            "Trades refused because they were stamped in the future.",
            m.rejected_future.get(),
        ),
        (
            "candlewire_late_dropped_total",
            "Candles that lost a trade because it arrived too late.",
            m.late_dropped.get(),
        ),
        (
            "candlewire_source_errors_total",
            "Errors reported by an exchange, for example an unknown symbol.",
            m.source_errors.get(),
        ),
        (
            "candlewire_missed_trades_total",
            "Trades an exchange heartbeat showed were skipped.",
            m.missed_trades.get(),
        ),
        (
            "candlewire_alert_checks_lagged_total",
            "Candles the alert check skipped because it fell behind.",
            m.alert_checks_lagged.get(),
        ),
        (
            "candlewire_clock_pullbacks_total",
            "Times a symbol's clock was set back because its trades kept arriving too late.",
            m.clock_pullbacks.get(),
        ),
        (
            "candlewire_rows_refused_total",
            "Rows the database refused for good and the writer dropped.",
            m.rows_refused.get(),
        ),
        (
            "candlewire_ws_lagged_total",
            "Live candles skipped for slow browsers.",
            m.ws_lagged.get(),
        ),
        (
            "candlewire_ws_closed_slow_total",
            "Browser connections closed because a write stalled.",
            m.ws_closed_slow.get(),
        ),
    ];
    let mut out = String::new();
    for (name, help, value) in rows {
        out.push_str(&format!(
            "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}\n"
        ));
    }
    out
}
