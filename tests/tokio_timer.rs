//! The optional Tokio wake-up source.
//!
//! The point of `TokioTimer` is that a real runtime drives it, so unlike the
//! rest of the suite these do race wall time, and the margins have to be big
//! enough in absolute terms to survive a loaded CI runner. A 30ms grace with
//! re-leases 6ms after each drop was not: macOS lost that race on the first CI
//! run this crate ever had, overshooting a 6ms sleep past the whole window and
//! committing a teardown the test expected to be cancelled.
//!
//! Tokio's `start_paused` is the obvious fix and does not work here: with a
//! virtual clock the runtime auto-advances to the next registered deadline, and
//! `TokioTimer` arms its sleep from a spawned task, so the clock can jump the
//! grace window before the re-lease registers at all. It fails *harder* that
//! way — deterministically rather than occasionally.
//!
//! So: real time, with a 250ms grace and re-leases 25ms in. Failing now takes a
//! 225ms overshoot rather than a 24ms one. Anything that needs exact ordering
//! belongs in `tests/race.rs`, which uses `ManualTimer` and cannot flake.

#![cfg(feature = "tokio")]

mod common;

use std::time::Duration;

use common::{Call, Key, Recorder};
use sublease::timer::TokioTimer;
use sublease::Pool;

const GRACE: Duration = Duration::from_millis(250);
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

    for _ in 0..5 {
        let lease = pool.lease(TOPIC).unwrap();
        tokio::time::sleep(GRACE / 10).await;
        drop(lease);
        tokio::time::sleep(GRACE / 10).await;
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
