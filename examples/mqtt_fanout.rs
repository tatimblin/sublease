//! Several UI widgets sharing MQTT topic subscriptions through a pool.
//!
//! The broker here is fake but behaves like a real one in the ways that matter:
//! `SUBSCRIBE` is **not** idempotent (a second one for a live topic is a
//! protocol error, and this broker says so), and the wire is expensive enough
//! that you can see the churn in the output.
//!
//! Run it:
//!
//! ```text
//! cargo run --example mqtt_fanout
//! ```
//!
//! It demonstrates, in order:
//!
//! 1. Two widgets wanting the same topic produce **one** `SUBSCRIBE`.
//! 2. One widget going away does **not** silence the other.
//! 3. A widget redrawing at 60fps, dropping and re-acquiring its handle every
//!    frame, produces **zero** extra wire traffic.
//! 4. Genuinely abandoning a topic does eventually `UNSUBSCRIBE`.

use std::collections::HashSet;
use std::fmt;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Mutex;
use std::thread;
use std::time::Duration;

use sublease::{error_channel, Lease, Pool, Transport};

/// The grace period. Comfortably longer than one 60fps frame (16.7ms), so a
/// widget that re-acquires every frame never reaches the wire.
const GRACE: Duration = Duration::from_millis(50);

// ---------------------------------------------------------------------------
// A deliberately unforgiving fake broker
// ---------------------------------------------------------------------------

/// A stand-in MQTT client. Refuses duplicate subscribes and unsubscribes of
/// topics it does not hold, the way a real broker would.
struct Broker {
    /// Topics currently subscribed on the wire.
    live: Mutex<HashSet<String>>,
    /// Everything that reached the wire, for the assertions at the end.
    wire: Mutex<Vec<String>>,
    /// Where messages for subscribed topics are delivered.
    inbox: Sender<(String, String)>,
}

/// What can go wrong talking to the broker.
#[derive(Debug)]
struct BrokerError(String);

impl fmt::Display for BrokerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BrokerError {}

impl Broker {
    fn new(inbox: Sender<(String, String)>) -> Self {
        Self {
            live: Mutex::new(HashSet::new()),
            wire: Mutex::new(Vec::new()),
            inbox,
        }
    }

    /// Simulate the broker pushing a retained value for every live topic.
    fn publish_all(&self, value: &str) {
        for topic in self.live.lock().unwrap().iter() {
            let _ = self.inbox.send((topic.clone(), value.to_owned()));
        }
    }

    fn wire_log(&self) -> Vec<String> {
        self.wire.lock().unwrap().clone()
    }
}

impl Transport for Broker {
    type Key = String;
    type Error = BrokerError;

    fn subscribe(&self, topic: &String) -> Result<(), Self::Error> {
        let mut live = self.live.lock().unwrap();
        if live.contains(topic) {
            // The pool guarantees this never happens. If it ever does, the
            // guarantee is broken and the example should fail loudly.
            return Err(BrokerError(format!("duplicate SUBSCRIBE {topic}")));
        }
        live.insert(topic.clone());
        self.wire.lock().unwrap().push(format!("SUBSCRIBE {topic}"));
        println!("   wire -> SUBSCRIBE {topic}");
        Ok(())
    }

    fn unsubscribe(&self, topic: &String) -> Result<(), Self::Error> {
        let mut live = self.live.lock().unwrap();
        if !live.remove(topic) {
            return Err(BrokerError(format!("UNSUBSCRIBE of unheld {topic}")));
        }
        self.wire
            .lock()
            .unwrap()
            .push(format!("UNSUBSCRIBE {topic}"));
        println!("   wire -> UNSUBSCRIBE {topic}");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// A widget is just something that holds a lease
// ---------------------------------------------------------------------------

/// A UI component that cares about one topic for as long as it is mounted.
struct Widget {
    name: &'static str,
    _lease: Lease<Broker, sublease::ThreadTimer>,
}

impl Widget {
    fn mount(pool: &Pool<Broker>, name: &'static str, topic: &str) -> Self {
        println!("  [{name}] mounting, wants {topic}");
        Self {
            name,
            _lease: pool
                .lease(topic.to_owned())
                .expect("broker refused the subscribe"),
        }
    }
}

impl Drop for Widget {
    fn drop(&mut self) {
        println!("  [{}] unmounting", self.name);
    }
}

fn drain(inbox: &Receiver<(String, String)>) -> Vec<String> {
    inbox.try_iter().map(|(topic, _)| topic).collect()
}

fn main() {
    let (inbox_tx, inbox) = mpsc::channel();
    let (sink, leaks) = error_channel();

    let pool = Pool::builder(Broker::new(inbox_tx))
        .grace(GRACE)
        .on_error(sink)
        .build();

    println!("\n== 1. two widgets, one topic ==");
    let temp = Widget::mount(&pool, "ThermostatDial", "home/livingroom/temp");
    let graph = Widget::mount(&pool, "HistoryGraph", "home/livingroom/temp");
    println!(
        "   ref_count = {}, wire calls so far = {}",
        pool.ref_count(&"home/livingroom/temp".to_owned()),
        pool.transport().wire_log().len()
    );
    assert_eq!(
        pool.transport().wire_log().len(),
        1,
        "one SUBSCRIBE, not two"
    );

    println!("\n== 2. one unmounts; the other must keep receiving ==");
    drop(temp);
    pool.transport().publish_all("21.5");
    let received = drain(&inbox);
    println!("   HistoryGraph still received: {received:?}");
    assert_eq!(
        received,
        ["home/livingroom/temp"],
        "sibling interference: the surviving widget went silent"
    );

    println!("\n== 3. sixty frames of drop/re-acquire ==");
    let before = pool.transport().wire_log().len();
    for _frame in 0..60 {
        // An immediate-mode UI rebuilds its widget tree every frame.
        let transient = Widget::mount(&pool, "Sparkline", "home/livingroom/temp");
        thread::sleep(Duration::from_micros(200));
        drop(transient);
    }
    let after = pool.transport().wire_log().len();
    println!("   wire calls during 60 frames: {}", after - before);
    assert_eq!(after, before, "churn reached the wire");

    println!("\n== 4. genuinely abandoning it ==");
    drop(graph);
    // Nothing holds it now. The ThreadTimer fires after the grace period; this
    // is the one place the example has to wait for real time.
    thread::sleep(GRACE * 4);
    println!(
        "   still subscribed? {}",
        pool.is_subscribed(&"home/livingroom/temp".to_owned())
    );
    assert!(!pool.is_subscribed(&"home/livingroom/temp".to_owned()));

    println!("\n== wire log ==");
    for line in pool.transport().wire_log() {
        println!("   {line}");
    }
    assert!(leaks.try_recv().is_err(), "a teardown failed");

    let lease = pool.lease("home/kitchen/humidity".to_owned()).unwrap();
    drop(pool); // the Pool handle can go first; the lease keeps the guts alive
    drop(lease); // and this still releases correctly
    println!("\ndone.");
}
