//! Two pools at different granularities, stacked — a lease of a lease.
//!
//! ```text
//! cargo run --example two_level
//! ```
//!
//! A sensor publishes every reading on one MQTT topic per device:
//! `sensors/<device>` carries temperature, humidity and battery together,
//! whether you want all three or not. The application, though, cares about
//! **one field**.
//!
//! Naively bridging the two levels is where the nastiest version of sibling
//! interference lives: tearing down the topic subscription has to clear the
//! interest of *every* field that rode on it, including fields whose own
//! watchers are still very much alive.
//!
//! The answer is not a cleverer data structure at the fine level. It is that
//! the fine level is itself a `Pool`, whose `Transport::subscribe` takes a
//! `Lease` on the coarse pool and whose `unsubscribe` drops it. Then:
//!
//! - the coarse refcount is driven by individually released fine leases, so
//!   nothing is ever cleared in bulk;
//! - there is no state at the fine level for a coarse teardown to corrupt;
//! - and the grace periods compose — `ZERO` at the fine level, where churn is
//!   cheap, and a real one at the coarse level, where the network is.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sublease::{Lease, ManualTimer, Pool, Transport};

/// `sensors/<device>` — the granularity the broker actually offers.
type Topic = &'static str;

/// `(device, field)` — the granularity the application actually wants.
type Field = (&'static str, &'static str);

/// The broker connection. Clones share one record of what reached the wire,
/// and it panics on anything that would be a protocol error, so a broken
/// invariant shows up here rather than three layers away.
#[derive(Clone, Default)]
struct Broker(Arc<Wire>);

#[derive(Default)]
struct Wire {
    live: Mutex<HashSet<Topic>>,
    sent: Mutex<usize>,
}

impl Broker {
    fn live(&self) -> usize {
        self.0.live.lock().unwrap().len()
    }

    fn sent(&self) -> usize {
        *self.0.sent.lock().unwrap()
    }
}

impl Transport for Broker {
    type Key = Topic;
    type Error = Infallible;

    fn subscribe(&self, topic: &Topic) -> Result<(), Infallible> {
        assert!(
            self.0.live.lock().unwrap().insert(topic),
            "duplicate SUBSCRIBE {topic}"
        );
        *self.0.sent.lock().unwrap() += 1;
        println!("     wire -> SUBSCRIBE {topic}");
        Ok(())
    }

    fn unsubscribe(&self, topic: &Topic) -> Result<(), Infallible> {
        assert!(
            self.0.live.lock().unwrap().remove(topic),
            "UNSUBSCRIBE of unheld {topic}"
        );
        *self.0.sent.lock().unwrap() += 1;
        println!("     wire -> UNSUBSCRIBE {topic}");
        Ok(())
    }
}

fn topic_for(device: &str) -> Topic {
    match device {
        "greenhouse" => "sensors/greenhouse",
        _ => "sensors/garage",
    }
}

/// The fine pool's transport. Its whole job is to hold a topic lease for as
/// long as anyone is interested in a field that rides on it.
struct Interest {
    topics: Pool<Broker>,
    /// One coarse lease per *subscribed field*. A map, not a counter: the fine
    /// `Pool` already does the counting, so this only records "which".
    held: Mutex<HashMap<Field, Lease<Broker>>>,
}

impl Transport for Interest {
    type Key = Field;
    type Error = Infallible;

    fn subscribe(&self, field: &Field) -> Result<(), Infallible> {
        // Lock order is always fine -> coarse, never the reverse, so the two
        // pools cannot deadlock against each other.
        let lease = self.topics.lease(topic_for(field.0))?;
        self.held.lock().unwrap().insert(*field, lease);
        println!("   watch -> {field:?}");
        Ok(())
    }

    fn unsubscribe(&self, field: &Field) -> Result<(), Infallible> {
        // Dropping the coarse lease is the *only* thing that happens here. No
        // bulk clear, because there is no bulk state.
        self.held.lock().unwrap().remove(field);
        println!("   unwatch -> {field:?}");
        Ok(())
    }
}

fn main() {
    let broker = Broker::default();
    let clock = ManualTimer::new();

    let topics = Pool::builder(broker.clone())
        .timer(clock.clone())
        // The expensive level gets the debounce.
        .grace(Duration::from_millis(50))
        .build();

    let fields = Pool::builder(Interest {
        topics,
        held: Mutex::new(HashMap::new()),
    })
    // The cheap level needs no debounce: with a zero grace, teardown is inline
    // and its timer is never used. The coarse pool absorbs the churn.
    .grace(Duration::ZERO)
    .build();

    println!("\n== two fields of the same device ==");
    let temperature = fields.lease(("greenhouse", "temperature")).unwrap();
    let humidity = fields.lease(("greenhouse", "humidity")).unwrap();
    assert_eq!(broker.live(), 1, "two fields, one topic subscription");

    println!("\n== dropping one must not disturb the other ==");
    drop(temperature);
    assert_eq!(broker.live(), 1, "the shared topic was torn down early");
    println!("   humidity still watched, topic subscription intact");

    println!("\n== a second holder of the same field ==");
    let humidity_b = fields.lease(("greenhouse", "humidity")).unwrap();
    drop(humidity);
    assert_eq!(broker.live(), 1);

    println!("\n== a field on a different device ==");
    let battery = fields.lease(("garage", "battery")).unwrap();
    assert_eq!(broker.live(), 2, "the garage needs its own topic");

    println!("\n== releasing everything ==");
    drop(humidity_b);
    drop(battery);
    // Fine leases are gone immediately (grace ZERO); the coarse ones are only
    // armed. Nothing has touched the network yet.
    assert_eq!(broker.live(), 2, "still inside the coarse grace period");
    clock.advance(Duration::from_millis(100));
    assert_eq!(broker.live(), 0);
    println!("   grace elapsed, topic subscriptions released");

    println!("\n== churn: the coarse grace absorbs it ==");
    let before = broker.sent();
    for _frame in 0..60 {
        let _t = fields.lease(("greenhouse", "temperature")).unwrap();
        let _h = fields.lease(("greenhouse", "humidity")).unwrap();
        clock.advance(Duration::from_millis(16));
    }
    let during = broker.sent() - before;
    println!("   wire messages across 60 frames of full churn: {during}");
    assert_eq!(during, 1, "one SUBSCRIBE for the whole run");

    clock.advance(Duration::from_millis(100));
    assert_eq!(broker.live(), 0);
    println!("\ndone.");
}
