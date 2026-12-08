//! Core pool behaviour: refcounting, the grace period, errors, and lifetimes.
//!
//! Everything is observed through the transport, the way a user would see it.

mod common;

use std::sync::mpsc;
use std::time::Duration;

use common::{Blew, Call, Key, Recorder};
use sublease::{ManualTimer, Pool, TeardownError};

const GRACE: Duration = Duration::from_millis(50);
const TOPIC: Key = "sensors/temp";
const OTHER: Key = "sensors/humidity";

fn pool() -> (Pool<Recorder>, Recorder, ManualTimer) {
    let wire = Recorder::new();
    let timer = ManualTimer::new();
    let pool = Pool::builder(wire.clone())
        .grace(GRACE)
        .timer(timer.clone())
        .build();
    (pool, wire, timer)
}

#[test]
fn first_lease_subscribes_and_extra_leases_do_not() {
    let (pool, wire, _timer) = pool();

    let a = pool.lease(TOPIC).unwrap();
    let b = pool.lease(TOPIC).unwrap();
    let c = pool.lease(TOPIC).unwrap();
    assert_eq!(
        wire.log(),
        [Call::Sub(TOPIC)],
        "three leases must produce exactly one subscribe"
    );

    drop((a, b, c));
}

/// Bug 1 of the two this crate exists to prevent: one holder going away must
/// not silence the others, or an unrelated key.
#[test]
fn dropping_one_of_two_leases_keeps_the_subscription_live() {
    let (pool, wire, timer) = pool();

    let first = pool.lease(TOPIC).unwrap();
    let second = pool.lease(TOPIC).unwrap();
    let sibling = pool.lease(OTHER).unwrap();

    drop(first);
    // Even letting the full grace period elapse must not help: the key is still
    // held, so no teardown was ever armed.
    timer.advance(GRACE * 4);
    assert!(wire.is_live(&TOPIC), "one of two leases dropped");
    assert!(wire.is_live(&OTHER), "an unrelated key was disturbed");
    assert_eq!(wire.unsubscribes(), 0);

    drop(second);
    timer.advance(GRACE * 2);
    assert!(!wire.is_live(&TOPIC), "last lease gone, so is it");
    assert!(wire.is_live(&OTHER), "still held");

    drop(sibling);
}

#[test]
fn last_lease_arms_a_teardown_rather_than_committing_one() {
    let (pool, wire, timer) = pool();

    drop(pool.lease(TOPIC).unwrap());
    assert!(wire.is_live(&TOPIC), "still live during the grace period");

    timer.advance(GRACE.saturating_sub(Duration::from_millis(1)));
    assert!(wire.is_live(&TOPIC), "one millisecond short");

    timer.advance(Duration::from_millis(1));
    assert_eq!(wire.log(), [Call::Sub(TOPIC), Call::Unsub(TOPIC)]);
}

/// `next_due` is what an external loop sleeps on, so it must track the one
/// pending deadline exactly: shrink as the clock moves, floor at zero once due,
/// clear when the teardown runs, and move to the next key's deadline after it.
#[test]
fn next_due_tracks_the_pending_teardown() {
    let (pool, wire, timer) = pool();
    assert_eq!(timer.next_due(), None, "nothing armed");

    let held = pool.lease(OTHER).unwrap();
    drop(pool.lease(TOPIC).unwrap());
    assert_eq!(timer.next_due(), Some(GRACE));

    timer.advance_silently(Duration::from_millis(20));
    assert_eq!(timer.next_due(), Some(Duration::from_millis(30)));

    timer.advance_silently(GRACE);
    assert_eq!(timer.next_due(), Some(Duration::ZERO), "overdue, not fired");
    assert!(wire.is_live(&TOPIC), "next_due must not fire anything");

    timer.fire_due();
    assert_eq!(timer.next_due(), None, "teardown ran");
    assert!(!wire.is_live(&TOPIC));

    drop(held);
    assert_eq!(timer.next_due(), Some(GRACE), "the next key arms afresh");
    timer.advance(GRACE);
    assert_eq!(timer.next_due(), None);
    assert!(!wire.is_live(&OTHER));
}

/// A lease taken during the grace period cancels the teardown; the pending
/// wake-up then finds nothing to do and `next_due` clears once it fires.
#[test]
fn next_due_after_a_cancelled_teardown() {
    let (pool, wire, timer) = pool();

    drop(pool.lease(TOPIC).unwrap());
    let _kept = pool.lease(TOPIC).unwrap();
    timer.advance(GRACE);
    assert_eq!(timer.next_due(), None);
    assert_eq!(wire.log(), [Call::Sub(TOPIC)]);
}

#[test]
fn zero_grace_tears_down_inline_without_a_timer() {
    let wire = Recorder::new();
    let pool = Pool::builder(wire.clone()).grace(Duration::ZERO).build();

    drop(pool.lease(TOPIC).unwrap());
    assert_eq!(wire.log(), [Call::Sub(TOPIC), Call::Unsub(TOPIC)]);
}

#[test]
fn subscribe_failure_is_returned_and_leaves_no_trace() {
    let (pool, wire, _timer) = pool();
    wire.set_subscribe_failing(true);

    assert_eq!(pool.lease(TOPIC).err(), Some(Blew));
    assert!(wire.log().is_empty());

    // A retry after the transport recovers is a clean first attempt.
    wire.set_subscribe_failing(false);
    let lease = pool.lease(TOPIC).unwrap();
    assert_eq!(wire.log(), [Call::Sub(TOPIC)]);
    drop(lease);
}

#[test]
fn subscribe_failure_only_affects_the_first_lease() {
    let (pool, wire, _timer) = pool();

    let held = pool.lease(TOPIC).unwrap();
    wire.set_subscribe_failing(true);

    // Already subscribed, so no transport call happens and nothing can fail.
    let second = pool
        .lease(TOPIC)
        .expect("an extra lease never touches the transport");

    drop((held, second));
}

#[test]
fn unsubscribe_failure_reaches_the_error_sink() {
    let wire = Recorder::new();
    let timer = ManualTimer::new();
    let (tx, errors) = mpsc::channel();
    let pool = Pool::builder(wire.clone())
        .grace(GRACE)
        .timer(timer.clone())
        .on_error(move |e: TeardownError<Key, Blew>| tx.send(e).unwrap())
        .build();

    drop(pool.lease(TOPIC).unwrap());
    wire.set_unsubscribe_failing(true);
    timer.advance(GRACE * 2);

    let reported = errors
        .try_recv()
        .expect("a failed teardown must be reported");
    assert_eq!(reported.key, TOPIC);
    assert_eq!(reported.error, Some(Blew));
}

#[test]
fn teardown_failures_are_silent_without_a_sink() {
    // Not an endorsement — a test that the default is genuinely a no-op rather
    // than a panic.
    let (pool, wire, timer) = pool();
    drop(pool.lease(TOPIC).unwrap());
    wire.set_unsubscribe_failing(true);
    timer.advance(GRACE * 2);
    assert_eq!(wire.unsubscribes(), 1);
}

/// A lease keeps the pool's state alive past the `Pool`, and once the last of
/// them goes, everything still subscribed is torn down — including a key that
/// is only waiting out its grace period.
#[test]
fn dropping_the_pool_and_every_lease_tears_everything_down() {
    let (pool, wire, _timer) = pool();

    let held = pool.lease(TOPIC).unwrap();
    drop(pool.lease(OTHER).unwrap()); // armed, not yet committed

    drop(pool);
    assert!(wire.is_live(&TOPIC), "the lease outlives the pool");

    drop(held);
    assert_eq!(wire.live_count(), 0, "nothing may leak");
}

/// The default timer is a real thread: nobody has to drive anything.
#[test]
fn the_default_timer_tears_down_on_its_own() {
    let wire = Recorder::new();
    let pool = Pool::builder(wire.clone()).build();

    drop(pool.lease(TOPIC).unwrap());

    // Poll rather than sleep a fixed amount: a loaded CI box can take much
    // longer than the grace period to schedule the timer thread.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while wire.is_live(&TOPIC) && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(wire.log(), [Call::Sub(TOPIC), Call::Unsub(TOPIC)]);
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
        let (tx, panicked) = mpsc::channel();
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

/// A panicking error sink must not kill the timer thread or unwind out of a
/// `Lease` drop: later teardowns still run, on the timer and inline.
#[test]
fn a_panicking_sink_does_not_stop_later_teardowns() {
    let wire = Recorder::new();
    let pool = Pool::builder(wire.clone())
        .grace(Duration::from_millis(1))
        .on_error(|_: TeardownError<Key, Blew>| panic!("sink panicked on purpose"))
        .build();

    wire.set_unsubscribe_failing(true);
    drop(pool.lease(TOPIC).unwrap());
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while wire.unsubscribes() == 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(wire.unsubscribes(), 1, "the failing teardown never ran");

    // The timer thread survived the sink's panic.
    wire.set_unsubscribe_failing(false);
    drop(pool.lease(OTHER).unwrap());
    while wire.is_live(&OTHER) && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!wire.is_live(&OTHER), "the timer thread died with the sink");

    // Inline, zero grace: the sink's panic must not escape `Lease::drop`.
    let wire = Recorder::new();
    let pool = Pool::builder(wire.clone())
        .grace(Duration::ZERO)
        .on_error(|_: TeardownError<Key, Blew>| panic!("sink panicked on purpose"))
        .build();
    wire.set_unsubscribe_failing(true);
    drop(pool.lease(TOPIC).unwrap());
}

/// Wraps a [`Recorder`] and reports, from its own `Drop`, how many keys were
/// still live on the wire at that moment.
struct ReportsOnDrop(Recorder, mpsc::Sender<usize>);

impl sublease::Transport for ReportsOnDrop {
    type Key = Key;
    type Error = Blew;

    fn subscribe(&self, key: &Key) -> Result<(), Blew> {
        self.0.subscribe(key)
    }

    fn unsubscribe(&self, key: &Key) -> Result<(), Blew> {
        self.0.unsubscribe(key)
    }
}

impl Drop for ReportsOnDrop {
    fn drop(&mut self) {
        let _ = self.1.send(self.0.live_count());
    }
}

/// The transport is dropped only after the pool's final teardowns, so a
/// transport's `Drop` can rely on there being no more calls.
#[test]
fn the_transport_is_dropped_after_every_final_teardown() {
    let (tx, live_at_drop) = mpsc::channel();
    let pool = Pool::builder(ReportsOnDrop(Recorder::new(), tx))
        .grace(GRACE)
        .timer(ManualTimer::new())
        .build();

    let held = pool.lease(TOPIC).unwrap();
    drop(pool.lease(OTHER).unwrap()); // armed, not yet committed
    drop(pool);
    drop(held);

    assert_eq!(live_at_drop.try_recv(), Ok(0));
}
