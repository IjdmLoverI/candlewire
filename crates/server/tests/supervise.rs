#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! The supervisor: a task that ends early brings the whole service down, in order, and says so.

use std::time::Duration;

use candlewire_server::supervise::{supervise as supervise_inner, Ended};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

/// `supervise` with a guard: a supervisor that never returns is a failure, not a hung test.
async fn supervise(
    tasks: JoinSet<Ended>,
    stop: impl std::future::Future<Output = ()>,
    feeds: &CancellationToken,
    app: &CancellationToken,
    feed_count: usize,
    exit_when_done: bool,
) -> bool {
    tokio::time::timeout(
        Duration::from_secs(60),
        supervise_inner(tasks, stop, feeds, app, feed_count, exit_when_done),
    )
    .await
    .expect("the supervisor did not return in 60 s: the service would hang")
}

/// A task that waits for `token` and then ends with `ok`.
fn waits_for(tasks: &mut JoinSet<Ended>, name: &'static str, token: CancellationToken, ok: bool) {
    tasks.spawn(async move {
        token.cancelled().await;
        Ended { name, ok }
    });
}

#[tokio::test(start_paused = true)]
async fn an_engine_that_ends_early_stops_the_feeds_and_the_server_and_the_answer_is_false() {
    let (feeds, app) = (CancellationToken::new(), CancellationToken::new());
    let mut tasks = JoinSet::new();
    waits_for(&mut tasks, "feed", feeds.clone(), true);
    waits_for(&mut tasks, "server", app.clone(), true);
    tasks.spawn(async {
        tokio::time::sleep(Duration::from_secs(10)).await;
        Ended {
            name: "engine",
            ok: false,
        } // it fell over
    });
    let started = tokio::time::Instant::now();
    let ok = supervise(tasks, std::future::pending(), &feeds, &app, 1, false).await;
    assert!(!ok);
    assert!(
        started.elapsed() < Duration::from_secs(16),
        "the service was not left running: {:?}",
        started.elapsed()
    );
    assert!(feeds.is_cancelled() && app.is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn a_panicking_task_is_noticed_at_once() {
    let (feeds, app) = (CancellationToken::new(), CancellationToken::new());
    let mut tasks = JoinSet::new();
    waits_for(&mut tasks, "server", app.clone(), true);
    tasks.spawn(async { panic!("boom") });
    let ok = supervise(tasks, std::future::pending(), &feeds, &app, 0, false).await;
    assert!(!ok);
    assert!(app.is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn a_server_that_ends_early_is_a_failure_too() {
    let (feeds, app) = (CancellationToken::new(), CancellationToken::new());
    let mut tasks = JoinSet::new();
    waits_for(&mut tasks, "feed", feeds.clone(), true);
    tasks.spawn(async {
        Ended {
            name: "server",
            ok: true,
        }
    });
    let ok = supervise(tasks, std::future::pending(), &feeds, &app, 1, false).await;
    assert!(!ok, "a server that quit by itself is not a clean run");
    assert!(feeds.is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn a_stop_signal_stops_the_feeds_first_then_waits_for_the_engine_then_the_rest() {
    let (feeds, app) = (CancellationToken::new(), CancellationToken::new());
    let mut tasks = JoinSet::new();
    let order = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    {
        let (f, o) = (feeds.clone(), order.clone());
        tasks.spawn(async move {
            f.cancelled().await;
            o.lock().unwrap().push("feed");
            Ended {
                name: "feed",
                ok: true,
            }
        });
    }
    {
        let (f, a, o) = (feeds.clone(), app.clone(), order.clone());
        tasks.spawn(async move {
            f.cancelled().await;
            tokio::time::sleep(Duration::from_secs(3)).await; // the last write
            assert!(
                !a.is_cancelled(),
                "the server must stay up until the engine is done"
            );
            o.lock().unwrap().push("engine");
            Ended {
                name: "engine",
                ok: true,
            }
        });
    }
    {
        let (a, o) = (app.clone(), order.clone());
        tasks.spawn(async move {
            a.cancelled().await;
            o.lock().unwrap().push("server");
            Ended {
                name: "server",
                ok: true,
            }
        });
    }
    let stop = async { tokio::time::sleep(Duration::from_secs(1)).await };
    assert!(supervise(tasks, stop, &feeds, &app, 1, false).await);
    let order = order.lock().unwrap().clone();
    assert_eq!(order.last(), Some(&"server"));
    assert!(order.iter().position(|x| *x == "engine") < order.iter().position(|x| *x == "server"));
}

#[tokio::test(start_paused = true)]
async fn a_task_that_will_not_stop_is_dropped_after_five_seconds() {
    let (feeds, app) = (CancellationToken::new(), CancellationToken::new());
    let mut tasks = JoinSet::new();
    tasks.spawn(async {
        Ended {
            name: "engine",
            ok: true,
        }
    });
    tasks.spawn(async {
        std::future::pending::<()>().await;
        Ended {
            name: "server",
            ok: true,
        }
    });
    let started = tokio::time::Instant::now();
    let ok = supervise(
        tasks,
        async { tokio::time::sleep(Duration::from_secs(1)).await },
        &feeds,
        &app,
        0,
        false,
    )
    .await;
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "{:?}",
        started.elapsed()
    );
    let _ = ok;
}

#[tokio::test(start_paused = true)]
async fn when_all_replay_feeds_are_done_and_the_option_is_on_the_service_stops_by_itself() {
    let (feeds, app) = (CancellationToken::new(), CancellationToken::new());
    let mut tasks = JoinSet::new();
    tasks.spawn(async {
        Ended {
            name: "feed",
            ok: true,
        }
    });
    {
        let f = feeds.clone();
        tasks.spawn(async move {
            f.cancelled().await;
            Ended {
                name: "engine",
                ok: true,
            }
        });
    }
    waits_for(&mut tasks, "server", app.clone(), true);
    assert!(supervise(tasks, std::future::pending(), &feeds, &app, 1, true).await);
}
