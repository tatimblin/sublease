//! Core pool behaviour: refcounting, the grace period, errors, and lifetimes.

mod common;

use std::time::Duration;

use common::{Blew, Call, Key, Recorder};
use sublease::timer::{ManualTimer, PollTimer};
use sublease::{error_channel, Pool, TeardownError, DEFAULT_GRACE};

const GRACE: Duration = Duration::from_millis(50);
const TOPIC: Key = "sensors/temp";
const OTHER: Key = "sensors/humidity";

fn pool() -> (Pool<Recorder, ManualTimer>, ManualTimer) {
    let timer = ManualTimer::new();
    let pool = Pool::builder(Recorder::new())
        .grace(GRACE)
        .timer(timer.clone())
        .build();
    (pool, timer)
}

#[test]
fn first_lease_subscribes_and_extra_leases_do_not() {
    let (pool, _timer) = pool();

    let a = pool.lease(TOPIC).unwrap();
    assert_eq!(pool.ref_count(&TOPIC), 1);
    assert_eq!(pool.transport().log(), [Call::Sub(TOPIC)]);

    let b = pool.lease(TOPIC).unwrap();
    let c = pool.lease(TOPIC).unwrap();
    assert_eq!(pool.ref_count(&TOPIC), 3);
    assert_eq!(
        pool.transport().log(),
        [Call::Sub(TOPIC)],
        "three leases must produce exactly one subscribe"
    );

    drop((a, b, c));
}

/// Bug 1 of the two this crate exists to prevent: one holder going away must
/// not silence the others.
///
/// Asserts the transport's own view, not just the pool's bookkeeping — a key
/// that is "still counted" but no longer live on the wire is the failure a user
/// would actually experience.
#[test]
fn dropping_one_of_two_leases_keeps_the_subscription_live() {
    let (pool, timer) = pool();

    let first = pool.lease(TOPIC).unwrap();
    let second = pool.lease(TOPIC).unwrap();
    let sibling = pool.lease(OTHER).unwrap();

    drop(first);
    // Even letting the full grace period elapse must not help: the key is still
    // held, so no teardown was ever armed.
    timer.advance(GRACE * 4);

    assert_eq!(pool.ref_count(&TOPIC), 1);
    assert!(
        pool.transport().is_live(&TOPIC),
        "one of two leases dropped; the subscription must still be live"
    );
    assert!(
        pool.transport().is_live(&OTHER),
        "releasing one key must not disturb an unrelated one"
    );
    assert_eq!(pool.transport().unsubscribes(), 0);

    drop(second);
    timer.advance(GRACE * 2);
    assert!(
        !pool.transport().is_live(&TOPIC),
        "last lease gone, so is it"
    );
    assert!(pool.transport().is_live(&OTHER), "still held");

    drop(sibling);
}

#[test]
fn last_lease_arms_a_teardown_rather_than_committing_one() {
    let (pool, timer) = pool();

    drop(pool.lease(TOPIC).unwrap());

    assert!(pool.is_pending_teardown(&TOPIC));
    assert!(
        pool.is_subscribed(&TOPIC),
        "still live during the grace period"
    );
    assert_eq!(pool.ref_count(&TOPIC), 0);
    assert_eq!(pool.transport().unsubscribes(), 0);

    timer.advance(GRACE.saturating_sub(Duration::from_millis(1)));
    assert!(pool.is_subscribed(&TOPIC), "one millisecond short");

    timer.advance(Duration::from_millis(1));
    assert!(!pool.is_subscribed(&TOPIC));
    assert_eq!(
        pool.transport().log(),
        [Call::Sub(TOPIC), Call::Unsub(TOPIC)]
    );
}

/// Bug 2 of the two: per-frame churn must not reach the network.
#[test]
fn sixty_frames_of_churn_produce_one_subscribe() {
    let (pool, timer) = pool();

    for _frame in 0..60 {
        let handle = pool.lease(TOPIC).unwrap();
        timer.advance(Duration::from_millis(16));
        drop(handle);
    }

    assert_eq!(pool.transport().subscribes(), 1);
    assert_eq!(pool.transport().unsubscribes(), 0);

    timer.advance(GRACE * 2);
    assert_eq!(pool.transport().unsubscribes(), 1);
}

#[test]
fn zero_grace_tears_down_inline_without_a_timer() {
    let pool = Pool::builder(Recorder::new())
        .grace(Duration::ZERO)
        .timer(PollTimer)
        .build();

    let lease = pool.lease(TOPIC).unwrap();
    assert!(pool.transport().is_live(&TOPIC));

    drop(lease);
    assert!(!pool.transport().is_live(&TOPIC), "no grace means no delay");
    assert!(pool.next_deadline().is_none(), "nothing should be armed");
    assert_eq!(
        pool.transport().log(),
        [Call::Sub(TOPIC), Call::Unsub(TOPIC)]
    );
}

#[test]
fn cloning_a_lease_takes_another_hold() {
    let (pool, timer) = pool();

    let original = pool.lease(TOPIC).unwrap();
    let cloned = original.clone();
    assert_eq!(pool.ref_count(&TOPIC), 2);
    assert_eq!(pool.transport().subscribes(), 1);

    drop(original);
    timer.advance(GRACE * 2);
    assert!(
        pool.transport().is_live(&TOPIC),
        "the clone is its own hold"
    );

    drop(cloned);
    timer.advance(GRACE * 2);
    assert!(!pool.transport().is_live(&TOPIC));
}

#[test]
fn a_clone_taken_during_the_grace_period_cancels_the_teardown() {
    let (pool, timer) = pool();

    let lease = pool.lease(TOPIC).unwrap();
    let held = lease.clone();
    drop(lease);
    drop(held);
    assert!(pool.is_pending_teardown(&TOPIC));

    let revived = pool.lease(TOPIC).unwrap();
    assert!(!pool.is_pending_teardown(&TOPIC));

    let _extra = revived.clone();
    timer.advance(GRACE * 4);
    assert!(pool.transport().is_live(&TOPIC));
    assert_eq!(pool.transport().subscribes(), 1, "reuse, not resubscribe");
}

#[test]
fn keys_are_independent() {
    let (pool, timer) = pool();

    let a = pool.lease(TOPIC).unwrap();
    let b = pool.lease(OTHER).unwrap();
    assert_eq!(pool.len(), 2);

    drop(a);
    timer.advance(GRACE * 2);
    assert_eq!(pool.len(), 1);
    assert!(pool.transport().is_live(&OTHER));
    assert!(!pool.transport().is_live(&TOPIC));

    drop(b);
}

#[test]
fn subscribe_failure_is_returned_and_leaves_no_trace() {
    let (pool, _timer) = pool();
    pool.transport().set_subscribe_failing(true);

    assert_eq!(pool.lease(TOPIC).err(), Some(Blew));
    assert_eq!(pool.ref_count(&TOPIC), 0);
    assert!(!pool.is_subscribed(&TOPIC));
    assert_eq!(pool.len(), 0);
    assert!(pool.transport().log().is_empty());

    // A retry after the transport recovers is a clean first attempt.
    pool.transport().set_subscribe_failing(false);
    let lease = pool.lease(TOPIC).unwrap();
    assert_eq!(pool.transport().log(), [Call::Sub(TOPIC)]);
    drop(lease);
}

#[test]
fn subscribe_failure_only_affects_the_first_lease() {
    let (pool, _timer) = pool();

    let held = pool.lease(TOPIC).unwrap();
    pool.transport().set_subscribe_failing(true);

    // Already subscribed, so no transport call happens and nothing can fail.
    let second = pool
        .lease(TOPIC)
        .expect("an extra lease never touches the transport");
    assert_eq!(pool.ref_count(&TOPIC), 2);

    drop((held, second));
}

#[test]
fn unsubscribe_failure_reaches_the_error_sink() {
    let timer = ManualTimer::new();
    let (sink, errors) = error_channel();
    let pool = Pool::builder(Recorder::new())
        .grace(GRACE)
        .timer(timer.clone())
        .on_error(sink)
        .build();

    drop(pool.lease(TOPIC).unwrap());
    pool.transport().set_unsubscribe_failing(true);
    timer.advance(GRACE * 2);

    let reported: TeardownError<Key, Blew> = errors
        .try_recv()
        .expect("a failed teardown must be reported");
    assert_eq!(reported.key, TOPIC);
    assert_eq!(reported.error, Some(Blew));

    // The pool still drops the key: it has no way to retry, and pretending the
    // subscription is healthy would be worse than reporting it.
    assert!(!pool.is_subscribed(&TOPIC));
}

#[test]
fn teardown_failures_are_silent_without_a_sink() {
    // Not an endorsement — a test that the default is genuinely a no-op rather
    // than a panic or a log-and-abort.
    let (pool, timer) = pool();
    drop(pool.lease(TOPIC).unwrap());
    pool.transport().set_unsubscribe_failing(true);
    timer.advance(GRACE * 2);
    assert!(!pool.is_subscribed(&TOPIC));
}

#[test]
fn dropping_the_pool_tears_down_everything_still_subscribed() {
    let timer = ManualTimer::new();
    let (sink, errors) = error_channel::<Key, Blew>();
    let pool = Pool::builder(Recorder::new())
        .grace(GRACE)
        .timer(timer.clone())
        .on_error(sink)
        .build();

    let held = pool.lease(TOPIC).unwrap();
    drop(pool.lease(OTHER).unwrap()); // armed, not yet committed

    let watcher = pool.clone();
    drop(pool);
    drop(held);
    assert!(
        watcher.is_subscribed(&TOPIC),
        "a Pool clone is the same pool"
    );

    // Everything gone: the last handle's drop must not leak either key.
    drop(watcher);
    assert!(errors.try_recv().is_err());
}

#[test]
fn a_lease_outliving_every_pool_handle_still_releases_correctly() {
    let (pool, timer) = pool();
    let lease = pool.lease(TOPIC).unwrap();

    drop(pool);
    // The pool's guts are kept alive by the lease, so this is well-defined.
    drop(lease);
    // Inner's own drop committed the teardown; the timer has nothing to do.
    timer.advance(GRACE * 2);
}

#[test]
fn poll_expired_drives_teardown_and_reports_the_next_deadline() {
    let pool = Pool::builder(Recorder::new())
        .grace(GRACE)
        .timer(PollTimer)
        .build();

    assert!(pool.poll_expired().is_none(), "nothing pending");

    let a = pool.lease(TOPIC).unwrap();
    let b = pool.lease(OTHER).unwrap();
    drop(a);
    drop(b);

    let next = pool.poll_expired().expect("two teardowns are armed");
    assert!(
        pool.transport().is_live(&TOPIC),
        "neither deadline has passed"
    );
    assert_eq!(pool.len(), 2);
    assert_eq!(pool.next_deadline(), Some(next));

    std::thread::sleep(GRACE + Duration::from_millis(10));
    assert!(
        pool.poll_expired().is_none(),
        "both due, nothing left after"
    );
    assert_eq!(pool.len(), 0);
    assert_eq!(pool.transport().live_count(), 0);
}

#[test]
fn the_default_pool_uses_the_documented_grace() {
    let pool = Pool::new(Recorder::new());
    assert_eq!(pool.grace(), DEFAULT_GRACE);

    let lease = pool.lease(TOPIC).unwrap();
    assert!(pool.transport().is_live(&TOPIC));
    drop(lease);

    // The real ThreadTimer commits it without anyone driving anything.
    std::thread::sleep(DEFAULT_GRACE * 6);
    assert!(
        !pool.is_subscribed(&TOPIC),
        "the default ThreadTimer should have fired by now"
    );
}

#[test]
fn accessors_report_what_they_say_they_do() {
    let (pool, timer) = pool();
    assert!(pool.is_empty());

    let lease = pool.lease(TOPIC).unwrap();
    assert!(!pool.is_empty());
    assert_eq!(pool.len(), 1);
    assert_eq!(pool.ref_count(&TOPIC), 1);
    assert_eq!(pool.ref_count(&OTHER), 0);
    assert!(pool.is_subscribed(&TOPIC));
    assert!(!pool.is_pending_teardown(&TOPIC));
    assert_eq!(lease.key(), &TOPIC);
    assert!(format!("{lease:?}").contains(TOPIC));
    assert!(format!("{pool:?}").contains("Pool"));

    drop(lease);
    assert_eq!(pool.ref_count(&TOPIC), 0, "zero, but still subscribed");
    assert!(pool.is_subscribed(&TOPIC));
    assert!(pool.is_pending_teardown(&TOPIC));

    timer.advance(GRACE * 2);
    assert!(pool.is_empty());
    assert!(!pool.is_pending_teardown(&TOPIC));
}

/// Records what it tears down, and panics on the key `"boom"`.
#[derive(Clone, Default)]
struct Panicky(std::sync::Arc<std::sync::Mutex<Vec<Key>>>);

impl sublease::Transport for Panicky {
    type Key = Key;
    type Error = Blew;

    fn subscribe(&self, _: &Key) -> Result<(), Blew> {
        Ok(())
    }

    fn unsubscribe(&self, key: &Key) -> Result<(), Blew> {
        assert_ne!(*key, "boom", "unsubscribe panicked on purpose");
        self.0.lock().unwrap().push(key);
        Ok(())
    }
}

/// A panicking `unsubscribe` is a failed teardown on every path that calls it:
/// the timer's batch, an immediate (zero-grace) release, and the pool's drop.
/// It is reported, nothing unwinds out of the pool, and the rest of the batch
/// still runs.
#[test]
fn a_panicking_unsubscribe_is_reported_and_the_batch_finishes() {
    let build = |grace, timer: ManualTimer| {
        let (tx, panicked) = std::sync::mpsc::channel();
        let torn_down = Panicky::default();
        let pool = Pool::builder(torn_down.clone())
            .grace(grace)
            .timer(timer)
            .on_error(move |e: TeardownError<Key, Blew>| {
                assert!(e.error.is_none());
                tx.send(e.key).unwrap();
            })
            .build();
        (pool, torn_down, panicked)
    };

    // The timer's batch: "boom" is due first, "after" in the same wake.
    let timer = ManualTimer::new();
    let (pool, torn_down, panicked) = build(GRACE, timer.clone());
    drop(pool.lease("boom").unwrap());
    drop(pool.lease("after").unwrap());
    timer.advance(GRACE * 2);
    assert_eq!(panicked.try_recv(), Ok("boom"));
    assert_eq!(*torn_down.0.lock().unwrap(), ["after"]);

    // The pool still works afterwards.
    drop(pool.lease("later").unwrap());
    timer.advance(GRACE * 2);
    assert_eq!(*torn_down.0.lock().unwrap(), ["after", "later"]);

    // Zero grace: the panic would otherwise unwind out of `Lease::drop`.
    let (pool, _, panicked) = build(Duration::ZERO, ManualTimer::new());
    drop(pool.lease("boom").unwrap());
    assert_eq!(panicked.try_recv(), Ok("boom"));

    // The pool's own drop tears down whatever is left.
    let (pool, torn_down, panicked) = build(GRACE, ManualTimer::new());
    drop(pool.lease("boom").unwrap());
    drop(pool.lease("after").unwrap());
    drop(pool);
    assert_eq!(panicked.try_recv(), Ok("boom"));
    assert_eq!(*torn_down.0.lock().unwrap(), ["after"]);
}

/// A timer tracks one pool's deadline. Sharing a `ManualTimer` between two
/// pools must fail loudly, not lose the first pool's wake.
#[test]
#[should_panic(expected = "drives one pool")]
fn a_manual_timer_cannot_drive_two_pools() {
    let timer = ManualTimer::new();
    let a = Pool::builder(Recorder::new())
        .grace(GRACE)
        .timer(timer.clone())
        .build();
    let b = Pool::builder(Recorder::new())
        .grace(GRACE)
        .timer(timer)
        .build();
    drop(a.lease(TOPIC).unwrap());
    drop(b.lease(TOPIC).unwrap());
}
