use std::sync::Arc;

use anyhow::Context;
use candlewire_core::BuilderConfig;
use candlewire_server::config::Config;
use candlewire_server::engine::{run_engine, Engine};
use candlewire_server::feed::{run_feed, FeedConfig, FeedEvent};
use candlewire_server::replay::{run_replay, ReplayConfig};
use candlewire_server::store::Store;
use candlewire_server::{exchange, now_ms};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let cfg = Config::from_env();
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
    info!(series = restored.len(), "restored saved state");

    let cancel = CancellationToken::new();
    let (tx, rx) = mpsc::channel::<FeedEvent>(10_000);
    let engine = Engine::new(BuilderConfig::default(), restored, None);
    let engine_task = tokio::spawn(run_engine(engine, rx, Some(store.clone()), cancel.clone()));

    let mut feeds = Vec::new();
    for source in &cfg.sources {
        if source == "replay" {
            let rc = ReplayConfig {
                symbols: cfg.symbols.clone(),
                trades_per_sec: cfg.replay_trades_per_sec,
                file: cfg.replay_file.clone(),
                seed: 7,
            };
            feeds.push(tokio::spawn(run_replay(rc, tx.clone(), cancel.clone())));
        } else if let Some(ex) = exchange::by_name(source) {
            let mut fc = FeedConfig::new(ex.default_url(), cfg.symbols.clone());
            fc.silence = cfg.silence;
            feeds.push(tokio::spawn(run_feed(ex, fc, tx.clone(), cancel.clone())));
        } else {
            anyhow::bail!("unknown source {source}; use kraken, coinbase or replay");
        }
    }
    drop(tx);

    let retention = {
        let store = store.clone();
        let cancel = cancel.clone();
        let (d1, d2) = (cfg.retention_1s_days, cfg.retention_1m_days);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(3600));
            loop {
                tokio::select! {
                    () = cancel.cancelled() => return,
                    _ = tick.tick() => match store.retention(now_ms(), d1, d2).await {
                        Ok(n) => info!(removed = n, "retention done"),
                        Err(e) => error!(error = %e, "retention failed"),
                    }
                }
            }
        })
    };

    tokio::signal::ctrl_c()
        .await
        .context("cannot wait for ctrl-c")?;
    info!("stopping");
    cancel.cancel();
    for f in feeds {
        let _ = f.await;
    }
    let _ = retention.await;
    let _ = engine_task.await;
    info!("stopped");
    Ok(())
}
