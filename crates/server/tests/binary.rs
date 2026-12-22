#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#![cfg(unix)]

//! Tests of the real `candlewire` binary: SIGTERM must stop it cleanly, SIGKILL must not lose or double candles.
//! They need a PostgreSQL server (`DATABASE_URL`, with the right to create databases) and run in CI with `--ignored`.

use std::io::Write;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use candlewire_server::replay::generate_trades;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};

const T0: i64 = 1_700_000_040_000;
const EXE: &str = env!("CARGO_BIN_EXE_candlewire");

/// A fresh database for one test, dropped at the end.
struct TestDb {
    name: String,
    url: String,
    admin: PgPool,
}

impl TestDb {
    async fn create(tag: &str) -> Self {
        let base = std::env::var("DATABASE_URL").expect("set DATABASE_URL to run the binary tests");
        let admin = PgPoolOptions::new()
            .max_connections(2)
            .connect(&base)
            .await
            .unwrap();
        let name = format!(
            "cw_{tag}_{}_{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        );
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&admin)
            .await
            .unwrap();
        let (head, _) = base.rsplit_once('/').unwrap();
        Self {
            url: format!("{head}/{name}"),
            name,
            admin,
        }
    }

    async fn pool(&self) -> PgPool {
        PgPoolOptions::new()
            .max_connections(2)
            .connect(&self.url)
            .await
            .unwrap()
    }

    async fn drop_it(self) {
        let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE IF EXISTS {} WITH (FORCE)",
            self.name
        )))
        .execute(&self.admin)
        .await;
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn start(db: &TestDb, envs: &[(&str, &str)]) -> Child {
    let mut cmd = Command::new(EXE);
    cmd.env("DATABASE_URL", &db.url)
        .env("CANDLEWIRE_LISTEN", format!("127.0.0.1:{}", free_port()))
        .env("CANDLEWIRE_SOURCES", "replay")
        .env("CANDLEWIRE_SYMBOLS", "BTC/USD")
        .env("RUST_LOG", "warn")
        // The test data is from 2023; the retention job would delete it at start.
        .env("CANDLEWIRE_RETENTION_1S_DAYS", "100000")
        .env("CANDLEWIRE_RETENTION_1M_DAYS", "100000")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.spawn().unwrap()
}

async fn wait_for(pool: &PgPool, sql: &'static str, min: i64, secs: u64) {
    let until = Instant::now() + Duration::from_secs(secs);
    loop {
        let n: i64 = sqlx::query(sql)
            .fetch_one(pool)
            .await
            .map(|r| r.get(0))
            .unwrap_or(0);
        if n >= min {
            return;
        }
        assert!(Instant::now() < until, "timed out waiting for: {sql}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn wait_exit(child: &mut Child, secs: u64) -> std::process::ExitStatus {
    let until = Instant::now() + Duration::from_secs(secs);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        assert!(
            Instant::now() < until,
            "the process did not exit in {secs} s"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// One row of the `candles` table, every column but the exchange and the symbol (constant in these tests).
#[derive(Debug, PartialEq)]
struct CandleRow {
    interval: String,
    open_ms: i64,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
    trades: i32,
    first_ts_ms: i64,
    last_ts_ms: i64,
    closed: bool,
    incomplete: bool,
}

async fn candles(pool: &PgPool) -> Vec<CandleRow> {
    sqlx::query("SELECT interval, open_ms, open::text, high::text, low::text, close::text, volume::text, trades, first_ts_ms, last_ts_ms, closed, incomplete FROM candles ORDER BY interval, open_ms")
        .fetch_all(pool)
        .await
        .unwrap()
        .iter()
        .map(|r| CandleRow {
            interval: r.get(0),
            open_ms: r.get(1),
            open: r.get(2),
            high: r.get(3),
            low: r.get(4),
            close: r.get(5),
            volume: r.get(6),
            trades: r.get(7),
            first_ts_ms: r.get(8),
            last_ts_ms: r.get(9),
            closed: r.get(10),
            incomplete: r.get(11),
        })
        .collect()
}

fn write_trades(path: &std::path::Path, from: usize, all: &[candlewire_core::Trade]) {
    let mut f = std::fs::File::create(path).unwrap();
    for t in &all[from..] {
        writeln!(f, "{}", serde_json::to_string(t).unwrap()).unwrap();
    }
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn sigterm_stops_the_binary_cleanly_with_a_final_write() {
    let db = TestDb::create("term").await;
    let pool = db.pool().await;
    let mut child = start(&db, &[("CANDLEWIRE_REPLAY_RATE", "50")]);
    wait_for(&pool, "SELECT count(*) FROM candles", 2, 30).await;
    let before: i64 = sqlx::query("SELECT count(*) FROM builder_state")
        .fetch_one(&pool)
        .await
        .unwrap()
        .get(0);
    // `docker stop` sends SIGTERM.
    assert!(Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap()
        .success());
    let status = wait_exit(&mut child, 20);
    assert_eq!(status.code(), Some(0), "a clean stop exits with 0");
    let state: i64 = sqlx::query("SELECT count(*) FROM builder_state")
        .fetch_one(&pool)
        .await
        .unwrap()
        .get(0);
    let open: i64 = sqlx::query("SELECT count(*) FROM candles WHERE NOT closed")
        .fetch_one(&pool)
        .await
        .unwrap()
        .get(0);
    assert!(
        state >= 1 && state >= before,
        "the final batch wrote the builder state"
    );
    assert!(
        open >= 1,
        "the open candles were written by the final batch"
    );
    let alive: i64 = sqlx::query("SELECT alive_ms FROM feed_state WHERE exchange = 'replay'")
        .fetch_one(&pool)
        .await
        .unwrap()
        .get(0);
    assert!((candlewire_server::now_ms() - alive).abs() < 20_000);
    pool.close().await;
    db.drop_it().await;
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn sigkill_in_the_middle_then_a_restart_loses_and_doubles_no_candle() {
    // One recorded feed of 1200 trades, 120 ms apart (2.4 minutes of exchange time).
    let trades = generate_trades(11, "BTC/USD", T0, 1200, 120);
    let dir = std::env::temp_dir().join(format!("cw_kill_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let full = dir.join("full.jsonl");
    write_trades(&full, 0, &trades);
    let full_s = full.to_str().unwrap().to_owned();
    let common = [
        ("CANDLEWIRE_REPLAY_FIXED", "1"),
        ("CANDLEWIRE_EXIT_WHEN_DONE", "1"),
    ];

    // Reference run: the whole feed, no interruption.
    let reference = TestDb::create("ref").await;
    let mut child = start(
        &reference,
        &[
            common[0],
            common[1],
            ("CANDLEWIRE_REPLAY_FILE", &full_s),
            ("CANDLEWIRE_REPLAY_RATE", "5000"),
        ],
    );
    assert_eq!(wait_exit(&mut child, 60).code(), Some(0));
    let ref_pool = reference.pool().await;
    let want = candles(&ref_pool).await;
    assert!(want.len() > 100);

    // Run under test: slow feed (30 trades a second, fewer than the 50 an exchange repeats), killed with SIGKILL.
    let victim = TestDb::create("kill").await;
    let pool = victim.pool().await;
    let mut child = start(
        &victim,
        &[
            common[0],
            common[1],
            ("CANDLEWIRE_REPLAY_FILE", &full_s),
            ("CANDLEWIRE_REPLAY_RATE", "30"),
        ],
    );
    wait_for(
        &pool,
        "SELECT count(*) FROM candles WHERE interval = '1s'",
        12,
        60,
    )
    .await;
    child.kill().unwrap(); // SIGKILL: no drain, no final write
    let status = wait_exit(&mut child, 10);
    assert!(
        status.code().is_none(),
        "it was killed by a signal, it did not exit by itself"
    );

    // What the database holds is the state after the last committed batch. The exchange then repeats its last
    // 50 trades before the point where the saved state ends, and goes on from there.
    let clock: i64 = sqlx::query("SELECT (snapshot->>'clock_ms')::bigint FROM builder_state")
        .fetch_one(&pool)
        .await
        .unwrap()
        .get(0);
    let seen = trades.iter().take_while(|t| t.ts_ms <= clock).count();
    assert!(
        seen > 20 && seen < trades.len(),
        "killed in the middle of the feed (saved up to trade {seen})"
    );
    let resumed = dir.join("resumed.jsonl");
    write_trades(&resumed, seen.saturating_sub(50), &trades);
    let resumed_s = resumed.to_str().unwrap().to_owned();
    let mut child = start(
        &victim,
        &[
            common[0],
            common[1],
            ("CANDLEWIRE_REPLAY_FILE", &resumed_s),
            ("CANDLEWIRE_REPLAY_RATE", "5000"),
        ],
    );
    assert_eq!(wait_exit(&mut child, 60).code(), Some(0));

    let got = candles(&pool).await;
    let keys = |rows: &[CandleRow]| {
        rows.iter()
            .map(|r| (r.interval.clone(), r.open_ms))
            .collect::<std::collections::BTreeSet<_>>()
    };
    let (gk, wk) = (keys(&got), keys(&want));
    let missing: Vec<_> = wk.difference(&gk).take(12).collect();
    let extra: Vec<_> = gk.difference(&wk).take(12).collect();
    assert!(
        missing.is_empty() && extra.is_empty() && got.len() == want.len(),
        "none lost, none doubled: got {} want {}; missing {missing:?}; extra {extra:?}; first trade resumed at index {}",
        got.len(),
        want.len(),
        seen.saturating_sub(50)
    );
    for (g, w) in got.iter().zip(&want) {
        assert_eq!(
            g, w,
            "every column of the table but the exchange and the symbol"
        );
    }
    // The restart came well inside two seconds, but the stop was a crash, so the missing time is recorded.
    let gaps: i64 = sqlx::query("SELECT count(*) FROM gaps WHERE reason = 'restart after a crash'")
        .fetch_one(&pool)
        .await
        .unwrap()
        .get(0);
    assert!(gaps >= 1, "a crash always leaves a gap row");
    pool.close().await;
    ref_pool.close().await;
    victim.drop_it().await;
    reference.drop_it().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn a_start_that_fails_does_not_mark_the_last_clean_stop_as_a_crash() {
    let db = TestDb::create("badstart").await;
    let pool = db.pool().await;
    let mut child = start(&db, &[("CANDLEWIRE_REPLAY_RATE", "50")]);
    wait_for(&pool, "SELECT count(*) FROM candles", 2, 30).await;
    assert!(Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap()
        .success());
    assert_eq!(wait_exit(&mut child, 20).code(), Some(0));
    let clean = |pool: PgPool| async move {
        sqlx::query("SELECT clean FROM feed_state WHERE exchange = 'replay'")
            .fetch_one(&pool)
            .await
            .unwrap()
            .get::<bool, _>(0)
    };
    assert!(clean(pool.clone()).await, "the first run stopped cleanly");

    // Settings that cannot work: exit code 1, at once, and the saved state still says "clean".
    for (name, value) in [
        ("CANDLEWIRE_SOURCES", "nope"),
        ("CANDLEWIRE_SOURCES", ","),
        ("CANDLEWIRE_REPLAY_RATE", "fast"),
        ("CANDLEWIRE_RETENTION_1S_DAYS", "0"),
    ] {
        let mut bad = start(&db, &[(name, value)]);
        let code = wait_exit(&mut bad, 20).code();
        assert_eq!(code, Some(1), "{name}={value}");
        assert!(
            clean(pool.clone()).await,
            "{name}={value} marked the run as started"
        );
    }
    // The port is taken: also exit code 1 with the state untouched.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port().to_string();
    let listen = format!("127.0.0.1:{port}");
    let mut bad = start(&db, &[("CANDLEWIRE_LISTEN", listen.as_str())]);
    assert_eq!(wait_exit(&mut bad, 20).code(), Some(1));
    assert!(
        clean(pool.clone()).await,
        "a port that was taken marked the run as started"
    );
    pool.close().await;
    db.drop_it().await;
}
