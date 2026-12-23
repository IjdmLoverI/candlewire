#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Settings: a value that cannot be read is an error that names the variable, never a silent default.

use std::collections::HashMap;
use std::net::IpAddr;
use std::str::FromStr;

use candlewire_server::config::{Cidr, Config};
use candlewire_server::replay::RateClock;

fn load(pairs: &[(&str, &str)]) -> Result<Config, String> {
    let map: HashMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).into(), (*v).into()))
        .collect();
    Config::from_lookup(&|name| map.get(name).cloned()).map_err(|e| e.to_string())
}

#[test]
fn defaults_are_the_demo_settings() {
    let c = load(&[]).unwrap();
    assert_eq!(c.sources, vec!["replay"]);
    assert_eq!(c.symbols, vec!["BTC/USD", "ETH/USD"]);
    assert_eq!(
        (c.alerts_per_min, c.alerts_per_ip, c.ws_per_ip),
        (10, 20, 20)
    );
    assert!(!c.allow_webhooks && c.trusted_proxies.is_empty());
}

#[test]
fn a_bad_value_is_an_error_that_names_the_variable() {
    for (name, value) in [
        ("CANDLEWIRE_SOURCES", ","),
        ("CANDLEWIRE_SOURCES", "kraken,nope"),
        ("CANDLEWIRE_SOURCES", "kraken,kraken"),
        ("CANDLEWIRE_SYMBOLS", "BTCUSD"),
        ("CANDLEWIRE_SYMBOLS", "BTC/USD,ETH/USD,BTC/USD"),
        ("CANDLEWIRE_LISTEN", "everywhere"),
        ("CANDLEWIRE_REPLAY_RATE", "fast"),
        ("CANDLEWIRE_REPLAY_RATE", "0"),
        ("CANDLEWIRE_RETENTION_1S_DAYS", "0"),
        ("CANDLEWIRE_RETENTION_1M_DAYS", "-5"),
        ("CANDLEWIRE_ALERTS_PER_MIN", "0"),
        ("CANDLEWIRE_ALERTS_PER_IP", "0"),
        ("CANDLEWIRE_WS_PER_IP", "ten"),
        ("CANDLEWIRE_SILENCE_SECS", "30s"),
        ("CANDLEWIRE_ALLOW_WEBHOOKS", "maybe"),
        ("CANDLEWIRE_TRUSTED_PROXY", "10.0.0.0/33"),
        ("CANDLEWIRE_TRUSTED_PROXY", "proxy"),
    ] {
        let err = load(&[(name, value)]).expect_err(&format!("{name}={value}"));
        assert!(err.contains(name), "{err}");
    }
}

#[test]
fn the_health_check_goes_where_the_server_listens() {
    for (listen, asks) in [
        ("", "127.0.0.1:3350"),
        ("0.0.0.0:80", "127.0.0.1:80"),
        ("[::]:80", "[::1]:80"),
        ("10.0.0.5:3350", "10.0.0.5:3350"),
        ("[::1]:3350", "[::1]:3350"),
    ] {
        let c = load(&[("CANDLEWIRE_LISTEN", listen)]).unwrap();
        assert_eq!(c.reachable_at().to_string(), asks);
    }
}

#[test]
fn secrets_do_not_get_into_a_log() {
    let c = load(&[
        ("DATABASE_URL", "postgres://me:hunter2@db/x"),
        ("CANDLEWIRE_TELEGRAM_TOKEN", "123:abc"),
    ])
    .unwrap();
    let text = format!("{c:?}");
    assert!(
        !text.contains("hunter2") && !text.contains("123:abc"),
        "{text}"
    );
}

#[test]
fn flags_read_on_off_true_false_yes_no_one_zero() {
    for v in ["1", "true", "TRUE", "yes", "on"] {
        assert!(
            load(&[("CANDLEWIRE_ALLOW_WEBHOOKS", v)])
                .unwrap()
                .allow_webhooks,
            "{v}"
        );
    }
    for v in ["0", "false", "no", "off", ""] {
        assert!(
            !load(&[("CANDLEWIRE_ALLOW_WEBHOOKS", v)])
                .unwrap()
                .allow_webhooks,
            "{v}"
        );
    }
}

#[test]
fn an_empty_value_is_the_same_as_not_set() {
    let c = load(&[
        ("CANDLEWIRE_RETENTION_1S_DAYS", ""),
        ("CANDLEWIRE_SOURCES", " "),
    ])
    .unwrap();
    assert_eq!(c.retention_1s_days, 7);
    assert_eq!(c.sources, vec!["replay"]);
}

#[test]
fn trusted_proxies_may_be_ranges_and_cover_mapped_addresses() {
    let ip = |s: &str| IpAddr::from_str(s).unwrap();
    let c = load(&[(
        "CANDLEWIRE_TRUSTED_PROXY",
        "172.18.0.0/16, 10.1.2.3, fd00::/8",
    )])
    .unwrap();
    let hit = |s: &str| c.trusted_proxies.iter().any(|r| r.contains(ip(s)));
    assert!(hit("172.18.255.9") && hit("10.1.2.3") && hit("fd00::5") && hit("::ffff:172.18.0.2"));
    assert!(!hit("172.19.0.1") && !hit("10.1.2.4") && !hit("fe80::1"));
    assert!(Cidr::from_str("0.0.0.0/0")
        .unwrap()
        .contains(ip("203.0.113.9")));
}

#[test]
fn the_replay_rate_is_exact_over_a_second_whatever_the_tick() {
    for rate in [1u32, 7, 15, 20, 95, 101, 1_000] {
        let mut clock = RateClock::default();
        let sent: u64 = (0..10).map(|_| clock.take(rate, 10)).sum();
        assert_eq!(
            sent,
            u64::from(rate),
            "rate {rate} over ten ticks of 100 ms"
        );
        let mut clock = RateClock::default();
        let sent: u64 = (0..20).map(|_| clock.take(rate, 20)).sum();
        assert_eq!(
            sent,
            u64::from(rate),
            "rate {rate} over twenty ticks of 50 ms"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn generated_replay_sends_the_rate_that_is_set_for_each_symbol() {
    use candlewire_server::feed::FeedEvent;
    use candlewire_server::replay::{run_replay, ReplayConfig};
    use tokio_util::sync::CancellationToken;
    for rate in [3u32, 7, 25] {
        let (tx, mut rx) = tokio::sync::mpsc::channel(10_000);
        let cancel = CancellationToken::new();
        let cfg = ReplayConfig {
            symbols: vec!["BTC/USD".into(), "ETH/USD".into()],
            trades_per_sec: rate,
            file: None,
            seed: 1,
            fixed: false,
        };
        let task = tokio::spawn(run_replay(cfg, tx, cancel.clone()));
        tokio::time::sleep(std::time::Duration::from_millis(9_950)).await; // ten ticks of 100 ms a second, a hundred ticks
        cancel.cancel();
        task.await.unwrap();
        let mut per_symbol: HashMap<String, u32> = HashMap::new();
        while let Ok(event) = rx.try_recv() {
            if let FeedEvent::Trade { trade, .. } = event {
                *per_symbol.entry(trade.symbol).or_default() += 1;
            }
        }
        for (symbol, n) in per_symbol {
            assert!(
                n.abs_diff(rate * 10) <= 1,
                "{symbol}: {n} trades in 10 s at rate {rate}"
            );
        }
    }
}
