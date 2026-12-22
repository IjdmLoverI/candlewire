//! Candlewire core: trades, candles and the candle builder.
//!
//! No I/O and no clock here. The caller passes the time in, so the same code runs
//! against a live exchange, a replay file and tests.

mod builder;
mod model;

pub use builder::{BuilderConfig, CandleBuilder, Outcome, Rejected, Snapshot};
pub use model::{Candle, Interval, Side, Trade};
