use std::process::ExitCode;
use std::sync::{Arc, Mutex};

use anyhow::Context;
use candlewire_core::BuilderConfig;
use candlewire_server::alerts::{AlertService, Delivery};
use candlewire_server::api::{self, AppState, IpLimiter, MAX_WS_CLIENTS};
use candlewire_server::config::Config;
use candlewire_server::engine::{run_engine, BatchSink, Engine, EngineConfig, WriterConfig};
use candlewire_server::feed::{run_feed, FeedConfig, FeedEvent};
use candlewire_server::replay::{run_replay, ReplayConfig};
use candlewire_server::serve::{serve, ServeConfig};
use candlewire_server::status::Status;
use candlewire_server::store::Store;
use candlewire_server::supervise::{supervise, Ended};
use candlewire_server::{exchange, now_ms};
use tokio::sync::{broadcast, mpsc, Semaphore};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

#[tokio::main]
async fn main() -> ExitCode {
    // `candlewire --healthcheck` is what the container health check runs: one request to /healthz.
    if std::env::args().any(|a| a == "--healthcheck") {
        return if healthcheck().await {
            ExitCode::SUCCESS
        } else {
            ExitCode::from(1)
        };
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    match run().await {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(2),
        Err(e) => {
            error!(error = %format!("{e:#}"), "fatal");
            ExitCode::from(1)
        }
    }
}

/// Returns `Ok(false)` when the service stopped but the last write, a task or a row failed.
///
/// Everything that can fail at start comes first (settings, database, alerts, the port). Only when all
/// of it has worked is the run marked as running and are the engine and the feeds started, so a start
/// that fails leaves the saved state as the last clean stop left it.
async fn run() -> anyhow::Result<bool> {
    candlewire_server::install_crypto();
    let cfg = Config::from_env()?;
    info!(sources = ?cfg.sources, symbols = ?cfg.symbols, "starting");

    let store = Arc::new(
        Store::connect(&cfg.database_url)
            .await
            .context("cannot connect to PostgreSQL")?,
    );
    store.migrate().await.context("migrations failed")?;
    let restored = store
        .load_snapshots()
        .await
        .context("cannot load saved state")?;
    let alive = store.load_alive().await.context("cannot load feed state")?;
    let alerts = Arc::new(
        AlertService::load(
            (*store).clone(),
            Delivery {
                allow_webhooks: cfg.allow_webhooks,
                telegram_token: cfg.telegram_token.clone(),
                per_address: cfg.alerts_per_ip,
            },
        )
        .await
        .context("cannot load alerts")?,
    );
    let listener = tokio::net::TcpListener::bind(cfg.listen)
        .await
        .with_context(|| format!("cannot listen on {}", cfg.listen))?;
    info!(series = restored.len(), addr = %cfg.listen, "restored saved state, listening");
    // From now on a start that finds no clean stop knows this run crashed.
    store.mark_running().await.context("cannot mark the run")?;

    let feeds_cancel = CancellationToken::new(); // stops the data sources
    let app_cancel = CancellationToken::new(); // stops the API and the helpers, after the engine is done
    let status = Arc::new(Status::default());
    let (live, _) = broadcast::channel(4096);
    let (tx, rx) = mpsc::channel::<FeedEvent>(10_000);
    // Replaying a file with its own times: only the trades' times may move the clock, and its first
    // candles are not partial.
    let engine_cfg = EngineConfig {
        builder: BuilderConfig::default(),
        wall_clock: !cfg.replay_fixed,
        mark_start: !cfg.replay_fixed && cfg.sources.iter().any(|s| s != "replay"),
        ..EngineConfig::default()
    };
    let mut engine =
        Engine::with_config(engine_cfg, restored, Some(live.clone())).with_status(status.clone());
    engine.resume(alive, now_ms());

    let mut tasks: JoinSet<Ended> = JoinSet::new();
    let sink: Arc<dyn BatchSink> = store.clone();
    tasks.spawn(async move {
        let ok = run_engine(engine, rx, Some(sink), WriterConfig::default()).await;
        Ended { name: "engine", ok }
    });
    {
        let (alerts, rx, cancel) = (alerts.clone(), live.subscribe(), app_cancel.clone());
        tasks.spawn(async move {
            api::run_alert_checks(alerts, rx, cancel).await;
            Ended {
                name: "alert checks",
                ok: true,
            }
        });
    }
    {
        let (alerts, cancel) = (alerts.clone(), app_cancel.clone());
        tasks.spawn(async move {
            alerts.run_worker(cancel).await;
            Ended {
                name: "alert worker",
                ok: true,
            }
        });
    }

    let mut feeds = 0usize;
    for source in &cfg.sources {
        let (tx, cancel) = (tx.clone(), feeds_cancel.clone());
        if source == "replay" {
            let rc = ReplayConfig {
                symbols: cfg.symbols.clone(),
                trades_per_sec: cfg.replay_trades_per_sec,
                file: cfg.replay_file.clone(),
                seed: 7,
                fixed: cfg.replay_fixed,
            };
            tasks.spawn(async move {
                run_replay(rc, tx, cancel).await;
                Ended {
                    name: "feed",
                    ok: true,
                }
            });
        } else if let Some(ex) = exchange::by_name(source) {
            let mut fc = FeedConfig::new(ex.default_url(), cfg.symbols.clone());
            fc.silence = cfg.silence;
            tasks.spawn(async move {
                run_feed(ex, fc, tx, cancel).await;
                Ended {
                    name: "feed",
                    ok: true,
                }
            });
        } else {
            // Config::from_env has checked the names; this is for a source added there and not here.
            anyhow::bail!("unknown source {source}");
        }
        feeds += 1;
    }
    drop(tx);

    let state = AppState {
        store: store.clone(),
        live,
        symbols: Arc::new(api::symbol_list(&cfg.sources, &cfg.symbols)),
        alerts,
        status,
        ws_slots: Arc::new(Semaphore::new(MAX_WS_CLIENTS)),
        limiter: Arc::new(IpLimiter::default()),
        trusted_proxies: Arc::new(cfg.trusted_proxies.clone()),
        ws_per_ip: cfg.ws_per_ip,
        alerts_per_min: cfg.alerts_per_min,
        ws_ips: Arc::new(Mutex::new(std::collections::HashMap::new())),
    };
    {
        let cancel = app_cancel.clone();
        tasks.spawn(async move {
            let result = serve(listener, api::router(state), cancel, ServeConfig::default()).await;
            if let Err(e) = &result {
                error!(error = %e, "server error");
            }
            Ended {
                name: "server",
                ok: result.is_ok(),
            }
        });
    }
    {
        let store = store.clone();
        let cancel = app_cancel.clone();
        let (d1, d2) = (cfg.retention_1s_days, cfg.retention_1m_days);
        tasks.spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(3600));
            loop {
                tokio::select! {
                    () = cancel.cancelled() => return Ended { name: "retention", ok: true },
                    _ = tick.tick() => match store.retention(now_ms(), d1, d2).await {
                        Ok(n) => info!(removed = n, "retention done"),
                        Err(e) => error!(error = %e, "retention failed"),
                    }
                }
            }
        });
    }

    let ok = supervise(
        tasks,
        wait_for_stop(),
        &feeds_cancel,
        &app_cancel,
        feeds,
        cfg.exit_when_done,
    )
    .await;
    info!(ok, "stopped");
    Ok(ok)
}

/// Waits for Ctrl-C, or SIGTERM on Unix (what `docker stop` sends).
async fn wait_for_stop() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

/// Asks the running server for /healthz without any extra tools in the image. True when it answers 200.
async fn healthcheck() -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listen = std::env::var("CANDLEWIRE_LISTEN").unwrap_or_else(|_| "127.0.0.1:3350".into());
    let port = listen.rsplit(':').next().unwrap_or("3350");
    let attempt = async {
        let mut stream = tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
            .await
            .ok()?;
        stream
            .write_all(b"GET /healthz HTTP/1.0\r\nHost: localhost\r\n\r\n")
            .await
            .ok()?;
        let mut head = vec![0u8; 64];
        let n = stream.read(&mut head).await.ok()?;
        Some(String::from_utf8_lossy(&head[..n]).contains(" 200 "))
    };
    tokio::time::timeout(std::time::Duration::from_secs(4), attempt)
        .await
        .ok()
        .flatten()
        .unwrap_or(false)
}
