//! What happens when the transport misbehaves — both error paths, and the
//! state you are left holding afterwards.
//!
//! ```text
//! cargo run --example transport_failures
//! ```
//!
//! The crate's thesis is "a leaked subscription is the bug I prevent", so the
//! first thing a careful reader asks is what happens when the leak comes from
//! the *transport* rather than from the bookkeeping. `subscribe` can return
//! `Err` and there is a caller to tell. `unsubscribe` can return `Err` and
//! there is not — it runs from a `Drop` or from a timer, long after whoever
//! released the lease moved on. That asymmetry is the whole subject here.
//!
//! What to look for in the output:
//!
//! 1. A failed `subscribe` comes straight back out of `Pool::lease` and leaves
//!    **no residue** — the retry is a clean first attempt, not a resurrection.
//! 2. A transport that is failing cannot break a lease that needs no
//!    `subscribe` call.
//! 3. A failed `unsubscribe` arrives on the error sink with its key attached.
//! 4. **The uncomfortable part.** After that failure the pool has forgotten the
//!    key while the upstream very likely still holds it. The sink is the only
//!    place that divergence is ever mentioned, which is what the sink is for.
//! 5. Dropping the pool tears down everything, and reports what failed.
//! 6. With no sink installed, all of the above is silent.
//!
//! Everything runs on a [`ManualTimer`](sublease::timer::ManualTimer), so there
//! is no sleeping, no thread, and no step whose outcome depends on timing.

use std::collections::HashSet;
use std::error::Error;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use std::sync::mpsc::Receiver;
use sublease::timer::ManualTimer;

use sublease::{error_channel, Pool, TeardownError, Transport};

const GRACE: Duration = Duration::from_millis(50);

/// The two feeds used throughout.
const ORDERS: &str = "orders";
const ALERTS: &str = "alerts";

// ---------------------------------------------------------------------------
// A transport that can be told to fail, and that keeps its own books
// ---------------------------------------------------------------------------

/// Stands in for whatever client you have: a socket, an HTTP session, a
/// driver. The important part is `live`, which is the *upstream's* view of what
/// is subscribed — deliberately separate from the pool's, so the example can
/// show the two disagreeing.
#[derive(Debug, Default)]
struct Gateway {
    live: Mutex<HashSet<&'static str>>,
    log: Mutex<Vec<String>>,
    refuse_subscribe: AtomicBool,
    refuse_unsubscribe: AtomicBool,
}

/// What the gateway reports when it cannot do as it is asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GatewayError {
    /// The upstream rejected the request outright.
    Refused,
    /// The request never got an answer; the upstream's state is unknown.
    TimedOut,
}

impl fmt::Display for GatewayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused => f.write_str("upstream refused the request"),
            Self::TimedOut => f.write_str("no reply from upstream"),
        }
    }
}

impl Error for GatewayError {}

impl Gateway {
    fn note(&self, line: String) {
        println!("   gateway: {line}");
        self.log.lock().unwrap().push(line);
    }

    /// The upstream's own view: is this feed still open over there?
    fn is_live(&self, feed: &str) -> bool {
        self.live.lock().unwrap().contains(feed)
    }

    fn live_count(&self) -> usize {
        self.live.lock().unwrap().len()
    }

    /// Out-of-band cleanup, of the sort an application would run in response to
    /// a report on the error sink. Not a pool operation: the pool has already
    /// forgotten this key, so nothing here can be expressed as a lease.
    fn force_close(&self, feed: &'static str) -> Result<(), GatewayError> {
        if self.refuse_unsubscribe.load(Ordering::SeqCst) {
            return Err(GatewayError::TimedOut);
        }
        self.live.lock().unwrap().remove(feed);
        self.note(format!("forced close of {feed} -> ok"));
        Ok(())
    }
}

impl Transport for Gateway {
    type Key = &'static str;
    type Error = GatewayError;

    fn subscribe(&self, feed: &&'static str) -> Result<(), GatewayError> {
        if self.refuse_subscribe.load(Ordering::SeqCst) {
            self.note(format!("SUBSCRIBE {feed} -> refused"));
            return Err(GatewayError::Refused);
        }
        if self.live.lock().unwrap().insert(feed) {
            self.note(format!("SUBSCRIBE {feed} -> ok"));
        } else {
            // Reachable in exactly one situation — see step 4.
            self.note(format!(
                "SUBSCRIBE {feed} -> ok, but it was ALREADY OPEN upstream"
            ));
        }
        Ok(())
    }

    fn unsubscribe(&self, feed: &&'static str) -> Result<(), GatewayError> {
        if self.refuse_unsubscribe.load(Ordering::SeqCst) {
            // The request went out and never came back. The feed is still open
            // over there, and that is what makes this worth reporting.
            self.note(format!("UNSUBSCRIBE {feed} -> timed out, feed still open"));
            return Err(GatewayError::TimedOut);
        }
        self.live.lock().unwrap().remove(feed);
        self.note(format!("UNSUBSCRIBE {feed} -> ok"));
        Ok(())
    }
}

// ---------------------------------------------------------------------------

/// The pool this example drives, and the receiver its error sink feeds.
type Feeds = Pool<Gateway, ManualTimer>;
type Leaks = Receiver<TeardownError<&'static str, GatewayError>>;

fn main() {
    let clock = ManualTimer::new();
    let (sink, leaks) = error_channel();
    let pool = Pool::builder(Gateway::default())
        .grace(GRACE)
        .timer(clock.clone())
        .on_error(sink)
        .build();

    failing_subscribe(&pool);
    failing_unsubscribe(&pool, &clock, &leaks);

    println!("\n== 5. dropping the pool tears down the rest, and reports failures ==");
    let alerts = pool.lease(ALERTS).expect("healthy");
    pool.transport()
        .refuse_unsubscribe
        .store(true, Ordering::SeqCst);
    drop(alerts);
    drop(pool); // the last handle, so `Inner::drop` runs the remaining teardowns
    let reported = leaks
        .try_recv()
        .expect("drop-time failure must be reported");
    println!("   error sink received during pool drop: {reported}");
    assert_eq!(reported.key, ALERTS);

    silence();

    println!("\ndone.");
}

/// Steps 1 and 2: the path where there *is* a caller to return the error to.
fn failing_subscribe(pool: &Feeds) {
    println!("\n== 1. subscribe fails: the caller is told, and nothing is kept ==");
    pool.transport()
        .refuse_subscribe
        .store(true, Ordering::SeqCst);
    let refused = pool.lease(ORDERS).expect_err("the gateway refused");
    println!("   pool.lease({ORDERS}) returned Err: {refused}");
    println!(
        "   pool afterwards: {} keys subscribed, ref_count({ORDERS}) = {}",
        pool.len(),
        pool.ref_count(&ORDERS)
    );
    assert_eq!(refused, GatewayError::Refused);
    assert_eq!(pool.len(), 0, "a failed subscribe left state behind");
    assert!(!pool.is_subscribed(&ORDERS));

    println!("   ...the gateway recovers, and the retry is a clean first attempt:");
    pool.transport()
        .refuse_subscribe
        .store(false, Ordering::SeqCst);
    let orders = pool.lease(ORDERS).expect("gateway is healthy again");
    assert!(pool.is_subscribed(&ORDERS));

    println!("\n== 2. a broken gateway cannot break a lease it is not asked about ==");
    pool.transport()
        .refuse_subscribe
        .store(true, Ordering::SeqCst);
    // No `subscribe` call is issued for this one — the key is already live — so
    // there is nothing for a broken gateway to refuse.
    let orders_again = pool.lease(ORDERS).expect("no subscribe is issued at all");
    println!("   a second lease on a live key succeeded while the gateway refused;");
    println!("   ref_count({ORDERS}) = {}", pool.ref_count(&ORDERS));
    assert_eq!(pool.ref_count(&ORDERS), 2);
    pool.transport()
        .refuse_subscribe
        .store(false, Ordering::SeqCst);

    // Both leases go out of scope here, which is where step 3 picks up.
    pool.transport()
        .refuse_unsubscribe
        .store(true, Ordering::SeqCst);
    drop(orders);
    drop(orders_again);
}

/// Steps 3 and 4: the path where there is not, and what the divergence costs.
fn failing_unsubscribe(pool: &Feeds, clock: &ManualTimer, leaks: &Leaks) {
    println!("\n== 3. unsubscribe fails: nobody to return it to, so it goes to the sink ==");
    println!("   both leases dropped; teardown armed, not yet run");
    assert!(pool.is_pending_teardown(&ORDERS));

    // The grace period elapses and the teardown runs — on the timer, with no
    // caller anywhere in sight.
    clock.advance(GRACE * 2);
    let reported = leaks.try_recv().expect("the failure must be reported");
    println!("   error sink received: {reported}");
    assert_eq!(reported.key, ORDERS);
    assert_eq!(reported.error, Some(GatewayError::TimedOut));

    println!("\n== 4. what you are left holding ==");
    println!(
        "   pool thinks {ORDERS} is subscribed:     {}",
        pool.is_subscribed(&ORDERS)
    );
    println!(
        "   gateway still has {ORDERS} open:        {}",
        pool.transport().is_live(ORDERS)
    );
    assert!(!pool.is_subscribed(&ORDERS));
    assert!(pool.transport().is_live(ORDERS));
    println!("   The two disagree, and the pool cannot tell which is right — a");
    println!("   failed unsubscribe may still have reached the upstream. It takes");
    println!("   the documented position (assume the subscription survives),");
    println!("   forgets the key, and says so on the sink. One consequence:");

    let revived = pool.lease(ORDERS).expect("subscribes afresh");
    println!("   ...a new lease issues a fresh SUBSCRIBE for a feed the gateway");
    println!("   never closed. Against a non-idempotent upstream that is a second");
    println!("   registration, and one of the two will never be torn down.");
    drop(revived);
    clock.advance(GRACE * 2);
    let again = leaks.try_recv().expect("and it fails again");
    println!("   (its teardown fails too, of course: {again})");

    println!("\n   reconciling, the way an application actually would:");
    pool.transport()
        .refuse_unsubscribe
        .store(false, Ordering::SeqCst);
    // This is what you write in the loop that drains the sink's receiver. It is
    // not a pool operation — the pool forgot this key two steps ago, so there
    // is no lease that could express it.
    pool.transport()
        .force_close(reported.key)
        .expect("gateway is healthy again");
    assert!(!pool.transport().is_live(ORDERS));
    println!("   pool and gateway agree again: nothing open, nothing leased.");
}

/// Step 6: the same failure with no sink installed.
fn silence() {
    println!("\n== 6. the same run, with no sink installed ==");
    let clock = ManualTimer::new();
    let quiet = Pool::builder(Gateway::default())
        .grace(GRACE)
        .timer(clock.clone())
        .build();
    quiet
        .transport()
        .refuse_unsubscribe
        .store(true, Ordering::SeqCst);
    drop(quiet.lease(ALERTS).expect("healthy"));
    clock.advance(GRACE * 2);
    println!(
        "   pool reports {} keys; the gateway still has {} feed(s) open;",
        quiet.len(),
        quiet.transport().live_count()
    );
    println!("   nothing anywhere said so. `Builder::on_error` is how you find out.");
    assert_eq!(quiet.len(), 0);
    assert_eq!(quiet.transport().live_count(), 1);
}
