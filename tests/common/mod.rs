//! A transport that polices the pool's guarantees on every call.
#![allow(dead_code)]

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use sublease::Transport;

/// The key type used throughout the tests.
pub type Key = &'static str;

/// One call that reached the "wire".
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Call {
    /// `subscribe(key)` was issued.
    Sub(Key),
    /// `unsubscribe(key)` was issued.
    Unsub(Key),
}

/// A fake transport that **enforces strict per-key alternation itself**.
///
/// The point of putting the check here rather than in individual tests is that
/// every test in the suite then exercises it. A double subscribe or an
/// unsubscribe of an unheld key fails whichever test happens to provoke it.
///
/// Clones share one record, so a test keeps a clone to look at what reached the
/// wire after handing the other to the pool.
#[derive(Debug, Clone, Default)]
pub struct Recorder(Arc<Record>);

#[derive(Debug, Default)]
pub struct Record {
    live: Mutex<HashSet<Key>>,
    log: Mutex<Vec<Call>>,
    fail_subscribe: AtomicBool,
    fail_unsubscribe: AtomicBool,
}

impl Recorder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Every call, in order.
    pub fn log(&self) -> Vec<Call> {
        self.0.log.lock().unwrap().clone()
    }

    /// Whether the transport currently believes `key` is subscribed.
    pub fn is_live(&self, key: &Key) -> bool {
        self.0.live.lock().unwrap().contains(key)
    }

    /// How many keys are live on the wire.
    pub fn live_count(&self) -> usize {
        self.0.live.lock().unwrap().len()
    }

    pub fn subscribes(&self) -> usize {
        self.log()
            .iter()
            .filter(|c| matches!(c, Call::Sub(_)))
            .count()
    }

    pub fn unsubscribes(&self) -> usize {
        self.log()
            .iter()
            .filter(|c| matches!(c, Call::Unsub(_)))
            .count()
    }

    /// Make the next and all subsequent `subscribe` calls fail.
    pub fn set_subscribe_failing(&self, failing: bool) {
        self.0.fail_subscribe.store(failing, Ordering::SeqCst);
    }

    /// Make the next and all subsequent `unsubscribe` calls fail.
    pub fn set_unsubscribe_failing(&self, failing: bool) {
        self.0.fail_unsubscribe.store(failing, Ordering::SeqCst);
    }
}

/// The transport's error type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Blew;

impl Transport for Recorder {
    type Key = Key;
    type Error = Blew;

    fn subscribe(&self, key: &Key) -> Result<(), Blew> {
        if self.0.fail_subscribe.load(Ordering::SeqCst) {
            return Err(Blew);
        }
        assert!(
            self.0.live.lock().unwrap().insert(*key),
            "pool issued a second subscribe for {key:?} with no unsubscribe between"
        );
        self.0.log.lock().unwrap().push(Call::Sub(key));
        Ok(())
    }

    fn unsubscribe(&self, key: &Key) -> Result<(), Blew> {
        self.0.log.lock().unwrap().push(Call::Unsub(key));
        if self.0.fail_unsubscribe.load(Ordering::SeqCst) {
            // A failing unsubscribe leaves the subscription live on the wire,
            // which is exactly what makes it worth reporting.
            return Err(Blew);
        }
        assert!(
            self.0.live.lock().unwrap().remove(key),
            "pool issued an unsubscribe for {key:?}, which was not subscribed"
        );
        Ok(())
    }
}
