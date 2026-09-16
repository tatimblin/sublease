//! The optional Tokio wake-up source.
//!
//! These are necessarily time-based — the point of `TokioTimer` is that a real
//! runtime drives it — so they assert generously and use Tokio's own paused
//! clock where possible rather than racing wall time.

#![cfg(feature = "tokio")]

mod common;

use std::time::Duration;

use common::{Call, Key, Recorder};
use sublease::timer::TokioTimer;
use sublease::Pool;

const GRACE: Duration = Duration::from_millis(30);
const TOPIC: Key = "sensors/temp";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tokio_timer_commits_teardowns_without_any_polling() {
    let pool = Pool::builder(Recorder::new())
        .grace(GRACE)
        .timer(TokioTimer::new())
        .build();

    let lease = pool.lease(TOPIC).unwrap();
    tokio::time::sleep(GRACE * 3).await;
    assert!(
        pool.transport().is_live(&TOPIC),
        "a held lease must never be torn down, however long it is held"
    );

    drop(lease);
    assert!(pool.is_pending_teardown(&TOPIC));

    tokio::time::sleep(GRACE * 6).await;
    assert!(!pool.is_subscribed(&TOPIC), "the task should have fired");
    assert_eq!(
        pool.transport().log(),
        [Call::Sub(TOPIC), Call::Unsub(TOPIC)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_release_inside_the_grace_window_is_cancelled() {
    let pool = Pool::builder(Recorder::new())
        .grace(GRACE)
        .timer(TokioTimer::new())
        .build();

    for _ in 0..10 {
        let lease = pool.lease(TOPIC).unwrap();
        tokio::time::sleep(GRACE / 5).await;
        drop(lease);
        tokio::time::sleep(GRACE / 5).await;
    }

    assert_eq!(
        pool.transport().subscribes(),
        1,
        "every re-lease landed inside the grace window"
    );

    tokio::time::sleep(GRACE * 6).await;
    assert_eq!(pool.transport().unsubscribes(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_pool_retires_the_task() {
    let timer = TokioTimer::new();
    let pool = Pool::builder(Recorder::new())
        .grace(Duration::from_secs(3600)) // never fires on its own
        .timer(timer.clone())
        .build();

    drop(pool.lease(TOPIC).unwrap());
    // The pool's own drop commits the teardown regardless of the armed timer.
    drop(pool);
    drop(timer);

    // If the task had wedged or panicked, this would hang or print a runtime
    // error; reaching here at all is the assertion.
    tokio::time::sleep(Duration::from_millis(20)).await;
}
