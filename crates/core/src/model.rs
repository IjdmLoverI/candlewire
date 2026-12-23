use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Which way a trade went, when the exchange says so.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}

/// One public trade as an exchange reported it. Prices and sizes are decimals, never floats.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Trade {
    /// Pair in one common spelling, for example `BTC/USD`.
    pub symbol: String,
    /// The exchange's own trade id. Used to drop repeated trades.
    pub id: String,
    /// Trade time in Unix milliseconds, as the exchange stamped it.
    pub ts_ms: i64,
    pub price: Decimal,
    pub qty: Decimal,
    pub side: Option<Side>,
}

/// Candle length.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Interval {
    #[serde(rename = "1s")]
    Second,
    #[serde(rename = "1m")]
    Minute,
}

impl Interval {
    pub const ALL: [Interval; 2] = [Interval::Second, Interval::Minute];

    pub const fn millis(self) -> i64 {
        match self {
            Interval::Second => 1_000,
            Interval::Minute => 60_000,
        }
    }

    /// Start of the candle that holds `ts_ms`. Works for negative times too.
    pub const fn bucket_start(self, ts_ms: i64) -> i64 {
        ts_ms - ts_ms.rem_euclid(self.millis())
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Interval::Second => "1s",
            Interval::Minute => "1m",
        }
    }

    pub fn parse(text: &str) -> Option<Interval> {
        match text {
            "1s" => Some(Interval::Second),
            "1m" => Some(Interval::Minute),
            _ => None,
        }
    }
}

/// An OHLCV candle. A candle only exists if at least one trade fell into it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Candle {
    pub symbol: String,
    pub interval: Interval,
    /// Start of the candle, Unix milliseconds, aligned to the interval.
    pub open_ms: i64,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
    pub trades: u32,
    /// Time of the first and the last trade in the candle. Kept so a restart can continue the candle.
    pub first_ts_ms: i64,
    pub last_ts_ms: i64,
}
