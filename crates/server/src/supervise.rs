//! Keeps the service's tasks under watch: a stop signal, or a task that ends or fails while it should
//! be running, brings everything down in the right order, and the answer says whether all was well.

use std::future::Future;
use std::time::Duration;

use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

/// What a task of the service reports when it ends.
#[derive(Debug)]
pub struct Ended {
    pub name: &'static str,
    pub ok: bool,
}

/// How long tasks other than the engine get to stop once the engine is done.
const TAIL: Duration = Duration::from_secs(5);

/// Waits for `stop`, or for a task that should have kept running to end or fail. Then it stops the
/// feeds, waits for the engine to write its last batch, stops everything else, and gives the rest at
/// most 5 s. Returns `true` only if every task ended well and nothing ended early.
///
/// `feeds` is how many data sources run. With `exit_when_done` (a recorded file played to the end) a
/// feed that ends is normal and the service stops when all feeds have ended.
pub async fn supervise(
    mut tasks: JoinSet<Ended>,
    stop: impl Future<Output = ()>,
    feeds_cancel: &CancellationToken,
    app_cancel: &CancellationToken,
    feeds: usize,
    exit_when_done: bool,
) -> bool {
    let mut ok = true;
    let mut early = false;
    let mut feeds_left = feeds;
    let stop = stop;
    tokio::pin!(stop);
    loop {
        tokio::select! {
            () = &mut stop => {
                info!("stopping");
                break;
            }
            ended = tasks.join_next() => match ended {
                Some(Ok(e)) if e.name == "feed" && exit_when_done => {
                    ok &= e.ok;
                    feeds_left = feeds_left.saturating_sub(1);
                    if feeds_left == 0 {
                        info!("replay finished, stopping");
                        break;
                    }
                }
                Some(Ok(e)) => {
                    error!(task = e.name, ok = e.ok, "a task ended while the service was running; stopping");
                    ok = false;
                    early = true;
                    break;
                }
                Some(Err(e)) => {
                    error!(error = %e, "a task failed while the service was running; stopping");
                    ok = false;
                    early = true;
                    break;
                }
                None => break,
            },
        }
    }

    // The feeds first. When they are gone the engine drains its queue and writes a last batch; only
    // then are the API and the helpers stopped. After an early end everything is stopped at once, because
    // the part that ended may be the engine itself, and nothing then waits for it.
    feeds_cancel.cancel();
    if early {
        app_cancel.cancel();
    }
    let mut app_stopped_at: Option<Instant> = early.then(Instant::now);
    loop {
        let next = match app_stopped_at {
            Some(at) => {
                let left = TAIL.saturating_sub(at.elapsed());
                match tokio::time::timeout(left, tasks.join_next()).await {
                    Ok(next) => next,
                    Err(_) => {
                        error!("some tasks did not stop in time; they are dropped");
                        tasks.abort_all();
                        break;
                    }
                }
            }
            None => tasks.join_next().await,
        };
        let Some(ended) = next else { break };
        match ended {
            Ok(e) => {
                ok &= e.ok;
                if e.name == "engine" && app_stopped_at.is_none() {
                    app_cancel.cancel();
                    app_stopped_at = Some(Instant::now());
                }
            }
            Err(e) => {
                error!(error = %e, "a task failed during shutdown");
                ok = false;
                if app_stopped_at.is_none() {
                    app_cancel.cancel();
                    app_stopped_at = Some(Instant::now());
                }
            }
        }
    }
    ok
}
