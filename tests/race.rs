//! The cancel-versus-expiry race, and the two bugs a status-flag
//! implementation of it produces.
//!
//! Every test here that can be deterministic is deterministic: the virtual
//! clock in [`ManualTimer`] separates *the deadline passing* from *the teardown
//! running*, which is the entire difficulty. Nothing in this file sleeps to
//! provoke a race.

mod common;

use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use common::{Call, Key, Recorder};
use sublease::timer::ManualTimer;
use sublease::Pool;

const GRACE: Duration = Duration::from_millis(50);
const PAST_DUE: Duration = Duration::from_millis(60);
const K: Key = "topic";

fn pool() -> (Pool<Recorder, ManualTimer>, ManualTimer) {
    let timer = ManualTimer::new();
    let pool = Pool::builder(Recorder::new())
        .grace(GRACE)
        .timer(timer.clone())
        .build();
    (pool, timer)
}

/// The hard case, stated precisely: the deadline has **already passed**, but
/// the timer has not run yet, and a lease arrives in that window.
///
/// The deadline passing is not the commit point — the map mutation is. So the
/// lease must win, the subscription must survive, and no second subscribe may
/// be issued.
#[test]
fn a_lease_after_the_deadline_but_before_the_wake_still_cancels() {
    let (pool, timer) = pool();

    drop(pool.lease(K).unwrap());
    timer.advance_silently(PAST_DUE); // deadline is in the past...

    let kept = pool.lease(K).unwrap(); // ...and we get there first
    assert!(!pool.is_pending_teardown(&K));

    timer.fire_due(); // the wake finally runs, and must do nothing

    assert!(pool.transport().is_live(&K));
    assert_eq!(
        pool.transport().log(),
        [Call::Sub(K)],
        "exactly one transport call, ever"
    );
    drop(kept);
}

/// The mirror: the timer gets there first. Then the lease **must** subscribe
/// again — and this is the direction where a status flag goes wrong.
///
/// A design that decides "I cancelled a pending teardown, therefore I can skip
/// `subscribe`" from a flag the timer has already acted on hands the caller a
/// live lease with no subscription behind it. Silent, and precisely the failure
/// this crate exists to prevent.
#[test]
fn a_lease_after_the_wake_resubscribes() {
    let (pool, timer) = pool();

    drop(pool.lease(K).unwrap());
    timer.advance(PAST_DUE); // the timer commits the teardown
    assert!(!pool.transport().is_live(&K));

    let fresh = pool.lease(K).unwrap();

    assert!(
        pool.transport().is_live(&K),
        "a live lease must have a live subscription behind it"
    );
    assert_eq!(
        pool.transport().log(),
        [Call::Sub(K), Call::Unsub(K), Call::Sub(K)]
    );
    drop(fresh);
}

/// An ordinary, uncancelled expiry must leave **no residue**.
///
/// The second bug a status flag produces: a timer that neither clears its flag
/// nor removes its pending-map row leaves a ghost, and the *next* lease mistakes
/// the ghost for a cancellable teardown and skips its subscribe — losing the
/// subscription deterministically, after any normal expiry.
#[test]
fn an_ordinary_expiry_leaves_no_residue() {
    let (pool, timer) = pool();

    drop(pool.lease(K).unwrap());
    timer.advance(PAST_DUE);

    assert!(!pool.is_pending_teardown(&K), "ghost teardown");
    assert!(!pool.is_subscribed(&K));
    assert_eq!(pool.len(), 0, "ghost entry");
    assert!(pool.next_deadline().is_none(), "ghost deadline row");

    // And the consequence the residue would have had:
    let next = pool.lease(K).unwrap();
    assert!(
        pool.transport().is_live(&K),
        "the lease after an ordinary expiry must really subscribe"
    );
    drop(next);
}

/// Repeated arm/cancel cycles must not accumulate anything.
#[test]
fn repeated_arm_and_cancel_does_not_accumulate_deadlines() {
    let (pool, timer) = pool();

    for _ in 0..1000 {
        let lease = pool.lease(K).unwrap();
        drop(lease);
        assert!(pool.is_pending_teardown(&K));
        let revived = pool.lease(K).unwrap();
        assert!(!pool.is_pending_teardown(&K));
        drop(revived);
        timer.advance_silently(Duration::from_millis(1));
    }

    assert_eq!(pool.transport().subscribes(), 1);
    assert_eq!(pool.len(), 1);
    // Exactly one armed teardown survives the loop, not a thousand.
    assert!(pool.next_deadline().is_some());
    timer.advance(GRACE * 2);
    assert!(pool.next_deadline().is_none());
    assert_eq!(pool.transport().unsubscribes(), 1);
}

/// The [`Timer`] contract says waking early or spuriously is always safe. It has
/// to be, because the pool cannot un-arm a timer when a teardown is cancelled.
///
/// [`Timer`]: sublease::Timer
#[test]
fn spurious_wakes_are_harmless() {
    let (pool, timer) = pool();

    let held = pool.lease(K).unwrap();
    for _ in 0..100 {
        timer.fire(); // nothing is even armed
    }
    assert!(pool.transport().is_live(&K));

    drop(held);
    for _ in 0..100 {
        timer.fire(); // armed, but nowhere near due
    }
    assert!(pool.transport().is_live(&K));
    assert_eq!(pool.transport().log(), [Call::Sub(K)]);

    timer.advance(PAST_DUE);
    assert!(!pool.transport().is_live(&K));
    for _ in 0..100 {
        timer.fire(); // already committed
    }
    assert_eq!(pool.transport().log(), [Call::Sub(K), Call::Unsub(K)]);
}

/// Two threads, genuinely racing: one fires the overdue timer, the other takes
/// a lease. Exactly one of them may win.
///
/// The interleaving is not deterministic; the assertion is. A round where
/// *neither* happened, or *both* did, fails immediately:
///
/// - `unsub + 0 sub` would be a live lease with no subscription (bug 1);
/// - `0 unsub + sub` would be a duplicate subscribe, which the transport itself
///   rejects.
///
/// So the only legal outcomes are `(0, 0)` — cancelled — and `(1, 1)` — expired
/// then resubscribed. That is the XOR, checked 500 times.
#[test]
fn two_threads_racing_for_the_claim_produce_exactly_one_winner() {
    let (pool, timer) = pool();
    let mut cancelled = 0usize;
    let mut expired = 0usize;

    for round in 0..500 {
        let opening = pool.lease(K).unwrap();
        drop(opening);
        timer.advance_silently(PAST_DUE);

        let before_sub = pool.transport().subscribes();
        let before_unsub = pool.transport().unsubscribes();

        let gate = Arc::new(Barrier::new(2));
        let racer_pool = pool.clone();
        let racer_gate = Arc::clone(&gate);
        let racer = thread::spawn(move || {
            racer_gate.wait();
            racer_pool.lease(K).expect("subscribe must not fail")
        });

        gate.wait();
        timer.fire_due();

        let held = racer.join().expect("racer panicked");

        let subs = pool.transport().subscribes() - before_sub;
        let unsubs = pool.transport().unsubscribes() - before_unsub;
        assert_eq!(
            subs, unsubs,
            "round {round}: {unsubs} unsubscribe(s) and {subs} subscribe(s) — \
             exactly one side must win the claim"
        );
        assert!(subs <= 1, "round {round}: more than one winner");
        if subs == 0 {
            cancelled += 1;
        } else {
            expired += 1;
        }

        assert!(
            pool.transport().is_live(&K),
            "round {round}: a held lease with no live subscription"
        );

        // Reset for the next round.
        drop(held);
        timer.advance(PAST_DUE);
        assert!(!pool.transport().is_live(&K));
    }

    // Not asserted on — the schedule decides this, and a machine where one
    // side always wins is still correct. Printed so a run that degenerates is
    // visible rather than silently uninteresting.
    println!("cancelled: {cancelled}, expired: {expired}");
}

/// Many threads, a real timer, a tiny grace, and no bespoke assertions: the
/// transport's own strict-alternation checks are the oracle.
#[test]
fn many_threads_hammering_a_real_timer() {
    let pool = Pool::builder(Recorder::new())
        .grace(Duration::from_millis(1))
        .build();

    let keys: [Key; 4] = ["a", "b", "c", "d"];
    let gate = Arc::new(Barrier::new(8));

    let workers: Vec<_> = (0..8usize)
        .map(|worker| {
            let pool = pool.clone();
            let gate = Arc::clone(&gate);
            thread::spawn(move || {
                gate.wait();
                for i in 0..400 {
                    let key = keys[(worker + i) % keys.len()];
                    let lease = pool.lease(key).expect("subscribe must not fail");
                    let cloned = lease.clone();
                    drop(lease);
                    if i % 7 == 0 {
                        thread::yield_now();
                    }
                    drop(cloned);
                }
            })
        })
        .collect();

    for worker in workers {
        worker.join().expect("a worker panicked");
    }

    // Poll rather than sleep a fixed amount: the grace is 1ms, but a loaded CI
    // box can take much longer than that to schedule the timer thread, and a
    // fixed sleep here would be exactly the kind of flake this crate's own
    // tests are supposed to avoid.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !pool.is_empty() && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }

    assert_eq!(pool.len(), 0, "everything should have been released");
    assert_eq!(pool.transport().live_count(), 0, "the wire should be quiet");
    assert_eq!(
        pool.transport().subscribes(),
        pool.transport().unsubscribes(),
        "subscribes and unsubscribes must balance"
    );
}

/// Logs every call, and holds `unsubscribe` open long enough for a lease from
/// another thread to arrive while it runs.
#[derive(Clone, Default)]
struct Ordered(Arc<std::sync::Mutex<Vec<String>>>);

impl Ordered {
    fn push(&self, line: String) {
        self.0.lock().unwrap().push(line);
    }

    fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

impl sublease::Transport for Ordered {
    type Key = Key;
    type Error = std::convert::Infallible;

    fn subscribe(&self, key: &Key) -> Result<(), Self::Error> {
        self.push(format!("sub {key}"));
        Ok(())
    }

    fn unsubscribe(&self, key: &Key) -> Result<(), Self::Error> {
        self.push(format!("unsub {key}"));
        thread::sleep(Duration::from_millis(50));
        self.push(format!("unregister {key}"));
        Ok(())
    }
}

/// `unsubscribe` runs under the lock that `lease()` takes. So when a lease
/// races a committing teardown, everything `unsubscribe` does finishes before
/// that lease's `subscribe` starts, and before the lease is handed back.
///
/// A caller relies on this when it registers interest after `lease()` returns
/// and unregisters it inside `unsubscribe`: the registration can never be
/// wiped by a teardown that was already running.
#[test]
fn an_unsubscribe_finishes_before_a_racing_lease_subscribes() {
    let log = Ordered::default();
    let timer = ManualTimer::new();
    let pool = Pool::builder(log.clone())
        .grace(GRACE)
        .timer(timer.clone())
        .build();

    let first = pool.lease(K).unwrap();
    log.push(format!("register {K}"));
    drop(first);
    timer.advance_silently(PAST_DUE);

    let firing = thread::spawn(move || {
        timer.fire_due();
    });
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !log.lines().contains(&format!("unsub {K}")) {
        assert!(std::time::Instant::now() < deadline, "teardown never ran");
        thread::yield_now();
    }

    let second = pool.lease(K).unwrap();
    log.push(format!("register {K}"));
    firing.join().unwrap();

    assert_eq!(
        log.lines(),
        [
            "sub topic",
            "register topic",
            "unsub topic",
            "unregister topic",
            "sub topic",
            "register topic"
        ]
    );
    drop(second);
}
