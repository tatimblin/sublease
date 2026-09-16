//! Composing two pools at different granularities.
//!
//! The implementation this crate was extracted from needed a two-field hold at
//! the fine level — a counter *plus* a flag — because the coarse teardown
//! cleared fine-grained state in bulk and a bulk clear cannot be expressed as a
//! decrement. Its own doc comment says the flag "cannot be a counter, because
//! nothing decrements it one at a time".
//!
//! This crate deliberately does **not** expose that. These tests are the
//! argument for why: when the fine level is itself a `Pool`, its `Lease::drop`
//! *is* the per-holder decrement the original design lacked, so nothing is ever
//! cleared in bulk and there is nothing for a second field to represent.
//!
//! What is reproduced here is the scenario the split was patching: two
//! properties of one service, one released, the other still held.

mod common;

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::Duration;

use common::{Blew, Recorder};
use sublease::timer::{ManualTimer, PollTimer};
use sublease::{Lease, Pool, Transport};

const GRACE: Duration = Duration::from_millis(50);

/// `(device, property)` — finer than the transport's `(device, service)`.
type PropertyKey = (&'static str, &'static str);

fn service_for(property: &str) -> &'static str {
    match property {
        "Volume" | "Mute" => "RenderingControl",
        _ => "AVTransport",
    }
}

/// Reuses the suite's strict-alternation [`Recorder`] as the coarse transport,
/// keyed on the service name alone (one device in these tests).
struct Interest {
    services: Pool<Recorder, ManualTimer>,
    held: Mutex<HashMap<PropertyKey, Lease<Recorder, ManualTimer>>>,
    watched: Mutex<HashSet<PropertyKey>>,
}

impl Interest {
    fn is_watched(&self, key: &PropertyKey) -> bool {
        self.watched.lock().unwrap().contains(key)
    }
}

impl Transport for Interest {
    type Key = PropertyKey;
    type Error = Blew;

    fn subscribe(&self, key: &PropertyKey) -> Result<(), Blew> {
        // Lock order is always fine -> coarse.
        let lease = self.services.lease(service_for(key.1))?;
        self.held.lock().unwrap().insert(*key, lease);
        self.watched.lock().unwrap().insert(*key);
        Ok(())
    }

    fn unsubscribe(&self, key: &PropertyKey) -> Result<(), Blew> {
        self.held.lock().unwrap().remove(key);
        self.watched.lock().unwrap().remove(key);
        Ok(())
    }
}

type Stack = (
    Pool<Interest, PollTimer>,
    Pool<Recorder, ManualTimer>,
    ManualTimer,
);

fn stack() -> Stack {
    let clock = ManualTimer::new();
    let services = Pool::builder(Recorder::new())
        .timer(clock.clone())
        .grace(GRACE)
        .build();
    let properties = Pool::builder(Interest {
        services: services.clone(),
        held: Mutex::new(HashMap::new()),
        watched: Mutex::new(HashSet::new()),
    })
    // Zero grace: fine-level churn is a hash-map update, and the coarse pool
    // below absorbs the expensive churn. No timer is ever consulted.
    .timer(PollTimer)
    .grace(Duration::ZERO)
    .build();
    (properties, services, clock)
}

const VOLUME: PropertyKey = ("living-room", "Volume");
const MUTE: PropertyKey = ("living-room", "Mute");
const TRACK: PropertyKey = ("living-room", "CurrentTrack");

#[test]
fn two_properties_of_one_service_share_a_single_subscription() {
    let (properties, services, _clock) = stack();

    let volume = properties.lease(VOLUME).unwrap();
    let mute = properties.lease(MUTE).unwrap();

    assert_eq!(properties.len(), 2, "two independent interests");
    assert_eq!(services.len(), 1, "one network subscription");
    assert_eq!(services.ref_count(&"RenderingControl"), 2);
    assert_eq!(services.transport().subscribes(), 1);

    drop((volume, mute));
}

/// The scenario the reference's counter-plus-flag split existed to patch.
#[test]
fn releasing_one_property_does_not_disturb_its_sibling() {
    let (properties, services, clock) = stack();

    let volume = properties.lease(VOLUME).unwrap();
    let mute = properties.lease(MUTE).unwrap();

    drop(volume);

    assert!(
        properties.transport().is_watched(&MUTE),
        "Mute lost its watch when its sibling Volume was released"
    );
    assert!(
        !properties.transport().is_watched(&VOLUME),
        "Volume was the only holder of its own interest"
    );
    assert!(
        services.transport().is_live(&"RenderingControl"),
        "the shared subscription was torn down while Mute still wanted it"
    );

    // And it stays that way: no timer is going to change its mind later.
    clock.advance(GRACE * 4);
    assert!(properties.transport().is_watched(&MUTE));
    assert!(services.transport().is_live(&"RenderingControl"));

    drop(mute);
    clock.advance(GRACE * 2);
    assert!(!services.transport().is_live(&"RenderingControl"));
}

/// A second holder of the *same* fine key: the level where the reference's
/// `subscription` flag could not count.
#[test]
fn two_holders_of_one_property_are_counted_individually() {
    let (properties, services, clock) = stack();

    let first = properties.lease(MUTE).unwrap();
    let second = first.clone();
    assert_eq!(properties.ref_count(&MUTE), 2);
    assert_eq!(
        services.ref_count(&"RenderingControl"),
        1,
        "one coarse hold"
    );

    drop(first);
    assert!(properties.transport().is_watched(&MUTE));
    assert_eq!(properties.ref_count(&MUTE), 1);

    drop(second);
    assert!(!properties.transport().is_watched(&MUTE));
    clock.advance(GRACE * 2);
    assert_eq!(services.len(), 0);
}

#[test]
fn properties_on_different_services_get_their_own_subscriptions() {
    let (properties, services, clock) = stack();

    let volume = properties.lease(VOLUME).unwrap();
    let track = properties.lease(TRACK).unwrap();
    assert_eq!(services.len(), 2);

    drop(track);
    clock.advance(GRACE * 2);
    assert!(services.transport().is_live(&"RenderingControl"));
    assert!(!services.transport().is_live(&"AVTransport"));

    drop(volume);
}

/// Grace periods compose: the fine level can be zero because the coarse one is
/// not, and the expensive layer still sees a single subscribe.
#[test]
fn coarse_grace_absorbs_fine_level_churn() {
    let (properties, services, clock) = stack();

    for _frame in 0..60 {
        let volume = properties.lease(VOLUME).unwrap();
        let mute = properties.lease(MUTE).unwrap();
        clock.advance(Duration::from_millis(16));
        drop((volume, mute));
    }

    assert_eq!(
        services.transport().subscribes(),
        1,
        "sixty frames of full teardown and re-acquire at the fine level"
    );
    assert_eq!(services.transport().unsubscribes(), 0);

    clock.advance(GRACE * 2);
    assert_eq!(services.transport().unsubscribes(), 1);
}

/// A failure at the coarse level propagates out of the fine `lease()` rather
/// than leaving half a stack standing.
#[test]
fn a_coarse_subscribe_failure_surfaces_at_the_fine_level() {
    let (properties, services, _clock) = stack();
    services.transport().set_subscribe_failing(true);

    assert_eq!(properties.lease(VOLUME).err(), Some(Blew));
    assert!(!properties.transport().is_watched(&VOLUME));
    assert_eq!(properties.len(), 0);
    assert_eq!(services.len(), 0);

    services.transport().set_subscribe_failing(false);
    let volume = properties.lease(VOLUME).unwrap();
    assert_eq!(services.len(), 1);
    drop(volume);
}
