#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use candlewire_core::Side;
use candlewire_server::exchange::{Coinbase, Exchange, Kraken, Message, ParseError};
use rust_decimal_macros::dec;

// Frames copied from the public docs (Kraken v2 `trade`, Coinbase Exchange `match`).
const KRAKEN_UPDATE: &str = r#"{"channel":"trade","type":"update","data":[{"symbol":"MATIC/USD","side":"sell","price":0.5117,"qty":40.0,"ord_type":"market","trade_id":4665906,"timestamp":"2023-09-25T07:49:37.708706Z"}]}"#;
const KRAKEN_BATCH: &str = r#"{"channel":"trade","type":"snapshot","data":[
 {"symbol":"BTC/USD","side":"buy","price":64000.1,"qty":0.00012345,"ord_type":"limit","trade_id":2,"timestamp":"2025-01-01T00:00:01.500000Z"},
 {"symbol":"BTC/USD","side":"sell","price":64000.0,"qty":1e-8,"ord_type":"market","trade_id":1,"timestamp":"2025-01-01T00:00:01.100000Z"}]}"#;
const KRAKEN_ACK: &str = r#"{"method":"subscribe","result":{"channel":"trade","snapshot":true,"symbol":"MATIC/USD"},"success":true,"time_in":"2023-09-25T09:21:10.428340Z","time_out":"2023-09-25T09:21:10.428375Z"}"#;
const KRAKEN_STATUS: &str = r#"{"channel":"status","type":"update","data":[{"system":"online","api_version":"v2","connection_id":1,"version":"2.0.0"}]}"#;
const KRAKEN_ERROR: &str =
    r#"{"error":"Currency pair not supported XXX/USD","method":"subscribe","success":false}"#;
const COINBASE_MATCH: &str = r#"{"type":"match","trade_id":10,"sequence":50,"maker_order_id":"a","taker_order_id":"b","time":"2014-11-07T08:19:27.028459Z","product_id":"BTC-USD","size":"5.23512","price":"400.23","side":"sell"}"#;
const COINBASE_HEARTBEAT: &str = r#"{"type":"heartbeat","sequence":90,"last_trade_id":20,"product_id":"BTC-USD","time":"2014-11-07T08:19:28.464459Z"}"#;

#[test]
fn kraken_update_keeps_exact_decimals() {
    let Message::Trades(t) = Kraken.parse(KRAKEN_UPDATE).unwrap() else {
        panic!("not trades")
    };
    assert_eq!(t.len(), 1);
    assert_eq!(
        (t[0].symbol.as_str(), t[0].id.as_str()),
        ("MATIC/USD", "4665906")
    );
    assert_eq!(t[0].price, dec!(0.5117));
    assert_eq!(t[0].qty, dec!(40.0));
    assert_eq!(t[0].side, Some(Side::Sell));
    assert_eq!(t[0].ts_ms, 1_695_628_177_708);
}

#[test]
fn kraken_batch_is_sorted_and_reads_small_and_exponent_numbers() {
    let Message::Trades(t) = Kraken.parse(KRAKEN_BATCH).unwrap() else {
        panic!("not trades")
    };
    assert_eq!(
        t.iter().map(|x| x.id.as_str()).collect::<Vec<_>>(),
        ["1", "2"]
    );
    assert_eq!(t[0].qty, dec!(0.00000001));
    assert_eq!(t[1].qty, dec!(0.00012345));
}

#[test]
fn kraken_other_frames_are_alive_and_errors_are_errors() {
    assert_eq!(
        Kraken.parse(KRAKEN_ACK).unwrap(),
        Message::Subscribed(vec!["MATIC/USD".into()])
    );
    assert_eq!(Kraken.parse(KRAKEN_STATUS).unwrap(), Message::Alive);
    assert_eq!(
        Kraken.parse(r#"{"channel":"heartbeat"}"#).unwrap(),
        Message::Alive
    );
    assert!(matches!(
        Kraken.parse(KRAKEN_ERROR),
        Err(ParseError::Exchange(_))
    ));
}

#[test]
fn garbage_is_an_error_not_a_panic() {
    for text in ["", "not json", "[1,2", "{\"channel\":\"trade\",\"data\":[{\"symbol\":1}]}", "{\"channel\":\"trade\",\"data\":[{\"symbol\":\"A/B\",\"side\":\"buy\",\"price\":\"abc\",\"qty\":1,\"trade_id\":1,\"timestamp\":\"2025-01-01T00:00:00Z\"}]}"] {
        assert!(Kraken.parse(text).is_err(), "{text}");
    }
    assert!(Coinbase.parse("{").is_err());
    assert!(Coinbase.parse(r#"{"type":"match"}"#).is_err());
}

#[test]
fn coinbase_match_uses_common_symbol_and_taker_side() {
    let Message::Trades(t) = Coinbase.parse(COINBASE_MATCH).unwrap() else {
        panic!("not trades")
    };
    assert_eq!(t[0].symbol, "BTC/USD");
    assert_eq!(t[0].id, "10");
    assert_eq!(t[0].price, dec!(400.23));
    assert_eq!(t[0].qty, dec!(5.23512));
    // The feed gives the maker side ("sell"), so the taker bought.
    assert_eq!(t[0].side, Some(Side::Buy));
    assert_eq!(
        Coinbase.parse(COINBASE_HEARTBEAT).unwrap(),
        Message::Heartbeat {
            symbol: "BTC/USD".into(),
            last_trade_id: 20
        }
    );
}

#[test]
fn coinbase_subscriptions_frame_lists_the_matched_products() {
    let frame = r#"{"type":"subscriptions","channels":[{"name":"heartbeat","product_ids":["BTC-USD"],"account_ids":null},{"name":"matches","product_ids":["BTC-USD","ETH-USD"],"account_ids":null}]}"#;
    assert_eq!(
        Coinbase.parse(frame).unwrap(),
        Message::Subscribed(vec!["BTC/USD".into(), "ETH/USD".into()])
    );
}

#[test]
fn subscribe_messages_name_the_channels() {
    let symbols = vec!["BTC/USD".to_owned()];
    let k = Kraken.subscribe_messages(&symbols).remove(0);
    assert!(
        k.contains("\"channel\":\"trade\"")
            && k.contains("\"snapshot\":true")
            && k.contains("BTC/USD")
    );
    let c = Coinbase.subscribe_messages(&symbols).remove(0);
    assert!(c.contains("matches") && c.contains("heartbeat") && c.contains("BTC-USD"));
}

#[test]
fn an_error_belongs_to_the_symbol_it_names_as_a_whole_word() {
    let symbols: Vec<String> = ["BTC/USD", "BTC/USDX", "ETH/USD"].map(String::from).into();
    let named =
        |text: &str| candlewire_server::exchange::symbol_in(text, &symbols).map(String::as_str);
    assert_eq!(
        named("Currency pair not supported BTC/USDX"),
        Some("BTC/USDX")
    );
    assert_eq!(
        named("Currency pair not supported BTC/USD."),
        Some("BTC/USD")
    );
    assert_eq!(named("Currency pair not supported WBTC/USD"), None);
    assert_eq!(named("ETH-USD is not a valid product"), Some("ETH/USD"));
    assert_eq!(named("Too many requests"), None);
}
