//! Two pools at different granularities, stacked — a lease of a lease.
//!
//! ```text
//! cargo run --example two_level
//! ```
//!
//! This is the shape that motivated the crate. A device exposes events at
//! `(device, service)` granularity: subscribing to `RenderingControl` on one
//! speaker gets you `Volume`, `Mute` and `Loudness` together, whether you
//! wanted all three or not. The application, though, cares about **one
//! property**.
//!
//! Naively bridging the two levels is where the nastiest version of sibling
//! interference lives: tearing down the coarse subscription has to clear the
//! fine-grained interest of *every* property that rode on it, including
//! properties whose own watchers are still very much alive.
//!
//! The answer is not a cleverer data structure at the fine level. It is that
//! the fine level is itself a `Pool`, whose `Transport::subscribe` takes a
//! `Lease` on the coarse pool and whose `unsubscribe` drops it. Then:
//!
//! - the coarse refcount is driven by individually-released fine leases, so
//!   nothing is ever cleared in bulk;
//! - there is no state at the fine level for a coarse teardown to corrupt;
//! - and the grace periods compose — `ZERO` at the fine level, where churn is
//!   cheap, and a real one at the coarse level, where the network is.

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Mutex;
use std::time::Duration;

use sublease::timer::{ManualTimer, PollTimer};
use sublease::{Lease, Pool, Transport};

// ---------------------------------------------------------------------------
// Coarse level: one network subscription per (device, service)
// ---------------------------------------------------------------------------

/// `(device, service)` — the granularity the wire actually offers.
type ServiceKey = (&'static str, &'static str);

/// `(device, property)` — the granularity the application actually wants.
type PropertyKey = (&'static str, &'static str);

/// The network. Panics on anything that would be a protocol error, so a broken
/// invariant shows up here rather than three layers away.
#[derive(Default)]
struct Network {
    live: Mutex<HashSet<ServiceKey>>,
    log: Mutex<Vec<String>>,
}

impl Transport for Network {
    type Key = ServiceKey;
    type Error = Infallible;

    fn subscribe(&self, key: &ServiceKey) -> Result<(), Infallible> {
        assert!(
            self.live.lock().unwrap().insert(*key),
            "duplicate SUBSCRIBE for {key:?}"
        );
        self.log.lock().unwrap().push(format!("SUBSCRIBE {key:?}"));
        println!("     net -> SUBSCRIBE {key:?}");
        Ok(())
    }

    fn unsubscribe(&self, key: &ServiceKey) -> Result<(), Infallible> {
        assert!(
            self.live.lock().unwrap().remove(key),
            "UNSUBSCRIBE of unheld {key:?}"
        );
        self.log
            .lock()
            .unwrap()
            .push(format!("UNSUBSCRIBE {key:?}"));
        println!("     net -> UNSUBSCRIBE {key:?}");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Fine level: one "interest" per (device, property), backed by a coarse lease
// ---------------------------------------------------------------------------

/// Which service carries which property. In a real system this comes from the
/// device description.
fn service_for(property: &str) -> &'static str {
    match property {
        "Volume" | "Mute" | "Loudness" => "RenderingControl",
        _ => "AVTransport",
    }
}

/// The fine pool's transport. Its whole job is to hold a coarse lease for as
/// long as anyone is interested in a property that rides on it.
struct Interest {
    services: Pool<Network, ManualTimer>,
    /// One coarse lease per *subscribed fine key*. Note `HashMap`, not a
    /// counter: the fine `Pool` already does the counting, so this never needs
    /// to represent "how many", only "which".
    held: Mutex<std::collections::HashMap<PropertyKey, Lease<Network, ManualTimer>>>,
    /// Purely for the printout.
    watched: Mutex<HashSet<PropertyKey>>,
}

impl Transport for Interest {
    type Key = PropertyKey;
    type Error = Infallible;

    fn subscribe(&self, key: &PropertyKey) -> Result<(), Infallible> {
        let (device, property) = *key;
        // Lock order is always fine -> coarse, never the reverse, so the two
        // pools cannot deadlock against each other.
        let lease = self.services.lease((device, service_for(property)))?;
        self.held.lock().unwrap().insert(*key, lease);
        self.watched.lock().unwrap().insert(*key);
        println!("   watch -> {key:?}");
        Ok(())
    }

    fn unsubscribe(&self, key: &PropertyKey) -> Result<(), Infallible> {
        // Dropping the coarse lease is the *only* thing that happens here. No
        // bulk clear, because there is no bulk state.
        self.held.lock().unwrap().remove(key);
        self.watched.lock().unwrap().remove(key);
        println!("   unwatch -> {key:?}");
        Ok(())
    }
}

fn main() {
    let clock = ManualTimer::new();

    let services = Pool::builder(Network::default())
        .timer(clock.clone())
        // The expensive level gets the debounce.
        .grace(Duration::from_millis(50))
        .build();

    let properties = Pool::builder(Interest {
        services: services.clone(),
        held: Mutex::new(std::collections::HashMap::new()),
        watched: Mutex::new(HashSet::new()),
    })
    // The cheap level does not need a timer at all: with a zero grace, teardown
    // is inline and nothing is ever scheduled. The coarse pool absorbs the
    // churn underneath it.
    .timer(PollTimer)
    .grace(Duration::ZERO)
    .build();

    let speaker = "living-room";

    println!("\n== two properties of the same service ==");
    let volume = properties.lease((speaker, "Volume")).unwrap();
    let mute = properties.lease((speaker, "Mute")).unwrap();
    println!(
        "   network subscriptions: {} (for 2 watched properties)",
        services.len()
    );
    assert_eq!(services.len(), 1);
    assert_eq!(services.ref_count(&(speaker, "RenderingControl")), 2);

    println!("\n== dropping one must not disturb the other ==");
    drop(volume);
    assert!(
        properties.is_subscribed(&(speaker, "Mute")),
        "sibling interference: Mute lost its watch when Volume was released"
    );
    assert!(
        services.is_subscribed(&(speaker, "RenderingControl")),
        "the shared network subscription was torn down early"
    );
    assert!(
        !properties.is_subscribed(&(speaker, "Volume")),
        "Volume should be gone; only Mute was held"
    );
    println!("   Mute still watched, network subscription intact");

    println!("\n== a second holder of the same property ==");
    let mute_b = mute.clone(); // cloning a lease is taking another hold
    assert_eq!(properties.ref_count(&(speaker, "Mute")), 2);
    drop(mute);
    assert!(properties.is_subscribed(&(speaker, "Mute")));
    println!("   one of two Mute holders released, still watched");

    println!("\n== a property on a different service ==");
    let track = properties.lease((speaker, "CurrentTrack")).unwrap();
    assert_eq!(services.len(), 2, "AVTransport needs its own subscription");

    println!("\n== releasing everything ==");
    drop(mute_b);
    drop(track);
    // Fine leases are gone immediately (grace ZERO); the coarse ones are only
    // armed. Nothing has touched the network yet.
    assert_eq!(properties.len(), 0);
    assert_eq!(services.len(), 2, "still inside the coarse grace period");
    println!("   fine watches gone, network subscriptions still inside grace");

    clock.advance(Duration::from_millis(100));
    assert_eq!(services.len(), 0);
    println!("   grace elapsed, network subscriptions released");

    println!("\n== churn: the coarse grace absorbs it ==");
    let before = services.transport().log.lock().unwrap().len();
    for _frame in 0..60 {
        let _v = properties.lease((speaker, "Volume")).unwrap();
        let _m = properties.lease((speaker, "Mute")).unwrap();
        clock.advance(Duration::from_millis(16));
    }
    let after = services.transport().log.lock().unwrap().len();
    println!(
        "   network calls across 60 frames of full churn: {}",
        after - before
    );
    assert_eq!(after - before, 1, "one SUBSCRIBE for the whole run");

    clock.advance(Duration::from_millis(100));
    println!("\n== network log ==");
    for line in services.transport().log.lock().unwrap().iter() {
        println!("   {line}");
    }
    println!("\ndone.");
}
