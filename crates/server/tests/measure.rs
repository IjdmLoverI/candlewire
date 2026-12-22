#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![cfg(target_os = "linux")]

//! One honest measurement of the real binary. Run it with
//! `DATABASE_URL=... cargo test --release -p candlewire-server --test measure -- --ignored --nocapture`.
//! It prints plain `key: value` lines; CI copies them into the job summary together with the machine.

use std::io::Write;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use candlewire_server::replay::generate_trades;
use futures_util::StreamExt;
use sqlx::postgres::PgPoolOptions;

const T0: i64 = 1_700_000_040_000;
const EXE: &str = env!("CARGO_BIN_EXE_candlewire");

fn port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn fresh_db() -> (String, String, sqlx::PgPool) {
    let base = std::env::var("DATABASE_URL").expect("set DATABASE_URL");
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&base)
        .await
        .unwrap();
    let name = format!("cw_measure_{}", std::process::id());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&admin)
        .await
        .unwrap();
    let (head, _) = base.rsplit_once('/').unwrap();
    (format!("{head}/{name}"), name, admin)
}

fn proc_kb(pid: u32, key: &str) -> u64 {
    let text = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    text.lines()
        .find(|l| l.starts_with(key))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn spawn(url: &str, listen: &str, envs: &[(&str, &str)]) -> Child {
    let mut cmd = Command::new(EXE);
    cmd.env("DATABASE_URL", url)
        .env("CANDLEWIRE_LISTEN", listen)
        .env("CANDLEWIRE_SOURCES", "replay")
        .env("CANDLEWIRE_SYMBOLS", "BTC/USD")
        .env("RUST_LOG", "warn")
        .env("CANDLEWIRE_RETENTION_1S_DAYS", "100000")
        .env("CANDLEWIRE_RETENTION_1M_DAYS", "100000")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.spawn().unwrap()
}

async fn metric(http: &reqwest::Client, port: u16, name: &str) -> Option<u64> {
    let text = http
        .get(format!("http://127.0.0.1:{port}/metrics"))
        .send()
        .await
        .ok()?
        .text()
        .await
        .ok()?;
    text.lines()
        .find(|l| l.starts_with(name) && !l.starts_with('#'))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

#[tokio::test]
#[ignore = "measurement, needs DATABASE_URL"]
async fn measure() {
    candlewire_server::install_crypto();
    let (url, name, admin) = fresh_db().await;
    let http = reqwest::Client::new();

    // 1. Throughput: 300,000 recorded trades, fed as fast as the process takes them, one symbol, real database.
    let total = 300_000usize;
    let trades = generate_trades(21, "BTC/USD", T0, total, 1);
    let file = std::env::temp_dir().join(format!("cw_measure_{}.jsonl", std::process::id()));
    {
        let mut f = std::io::BufWriter::new(std::fs::File::create(&file).unwrap());
        for t in &trades {
            writeln!(f, "{}", serde_json::to_string(t).unwrap()).unwrap();
        }
    }
    let p = port();
    let mut child = spawn(
        &url,
        &format!("127.0.0.1:{p}"),
        &[
            ("CANDLEWIRE_REPLAY_FILE", file.to_str().unwrap()),
            ("CANDLEWIRE_REPLAY_FIXED", "1"),
            ("CANDLEWIRE_EXIT_WHEN_DONE", "1"),
            ("CANDLEWIRE_REPLAY_RATE", "2000000"),
        ],
    );
    let mut first: Option<(Instant, u64)> = None;
    let mut last: Option<(Instant, u64)> = None;
    let mut peak_rss = 0;
    while child.try_wait().unwrap().is_none() {
        if let Some(n) = metric(&http, p, "candlewire_trades_total").await {
            let now = (Instant::now(), n);
            if n > 0 && first.is_none() {
                first = Some(now);
            }
            if n > 0 {
                last = Some(now);
            }
        }
        peak_rss = peak_rss.max(proc_kb(child.id(), "VmHWM:"));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (t1, n1) = first.expect("no trades counted");
    let (t2, n2) = last.unwrap();
    let rate = (n2 - n1) as f64 / (t2 - t1).as_secs_f64().max(0.001);
    println!("throughput_trades_per_second: {rate:.0}  (counted {n2} of {total} trades between the first and last reading of /metrics, {:.1} s)", (t2 - t1).as_secs_f64());
    println!(
        "peak_memory_during_throughput_run_mib: {:.0}",
        peak_rss as f64 / 1024.0
    );
    let _ = std::fs::remove_file(&file);

    // 2. Delay from trade to browser: live generated trades at 200 per second, a WebSocket client, 20 s.
    let p = port();
    let mut child = spawn(
        &url,
        &format!("127.0.0.1:{p}"),
        &[("CANDLEWIRE_REPLAY_RATE", "200")],
    );
    let mut up = false;
    for _ in 0..100 {
        if metric(&http, p, "candlewire_trades_total").await.is_some() {
            up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(up, "the server did not start");
    let (mut ws, _) = tokio_tungstenite::connect_async(format!(
        "ws://127.0.0.1:{p}/ws?exchange=replay&symbol=BTC%2FUSD&interval=1s"
    ))
    .await
    .unwrap();
    let mut delays: Vec<i64> = Vec::new();
    let until = Instant::now() + Duration::from_secs(20);
    while Instant::now() < until {
        if let Ok(Some(Ok(m))) = tokio::time::timeout(Duration::from_secs(2), ws.next()).await {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(m.to_text().unwrap_or("")) {
                // Only updates caused by a trade. A candle that closes is sent again about 2 s later
                // (the lateness allowance), which is not a delay.
                if v["closed"] != true {
                    if let Some(ts) = v["last_ts_ms"].as_i64() {
                        delays.push(candlewire_server::now_ms() - ts);
                    }
                }
            }
        }
    }
    delays.sort_unstable();
    assert!(delays.len() > 1000, "too few updates: {}", delays.len());
    let pct = |q: f64| delays[((delays.len() - 1) as f64 * q) as usize];
    println!("delay_trade_to_browser_ms: p50 {} p95 {} p99 {} max {} ({} updates, 200 trades per second)", pct(0.5), pct(0.95), pct(0.99), delays[delays.len() - 1], delays.len());
    let rss = proc_kb(child.id(), "VmRSS:");
    println!(
        "memory_running_with_one_browser_mib: {:.0}",
        rss as f64 / 1024.0
    );
    let _ = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status();
    let _ = child.wait();

    println!(
        "cpu_threads: {}",
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(0)
    );
    println!("date: {}", candlewire_server::now_ms());
    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
    )))
    .execute(&admin)
    .await;
}
