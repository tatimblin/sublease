//! A transport that polices the pool's guarantees on every call.
#![allow(dead_code)]

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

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
/// unsubscribe of an unheld key fails whichever test happens to provoke it,
/// including tests written to look at something else entirely.
#[derive(Debug, Default)]
pub struct Recorder {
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
        self.log.lock().unwrap().clone()
    }

    /// Whether the transport currently believes `key` is subscribed.
    ///
    /// This is the transport's own view, deliberately separate from the pool's
    /// — so a test can assert the two agree.
    pub fn is_live(&self, key: &Key) -> bool {
        self.live.lock().unwrap().contains(key)
    }

    /// How many keys are live on the wire.
    pub fn live_count(&self) -> usize {
        self.live.lock().unwrap().len()
    }

    pub fn count(&self, wanted: &Call) -> usize {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|c| *c == wanted)
            .count()
    }

    pub fn subscribes(&self) -> usize {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|c| matches!(c, Call::Sub(_)))
            .count()
    }

    pub fn unsubscribes(&self) -> usize {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|c| matches!(c, Call::Unsub(_)))
            .count()
    }

    pub fn clear_log(&self) {
        self.log.lock().unwrap().clear();
    }

    /// Make the next and all subsequent `subscribe` calls fail.
    pub fn set_subscribe_failing(&self, failing: bool) {
        self.fail_subscribe.store(failing, Ordering::SeqCst);
    }

    /// Make the next and all subsequent `unsubscribe` calls fail.
    pub fn set_unsubscribe_failing(&self, failing: bool) {
        self.fail_unsubscribe.store(failing, Ordering::SeqCst);
    }
}

/// The transport's error type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Blew;

impl Transport for Recorder {
    type Key = Key;
    type Error = Blew;

    fn subscribe(&self, key: &Key) -> Result<(), Blew> {
        if self.fail_subscribe.load(Ordering::SeqCst) {
            return Err(Blew);
        }
        assert!(
            self.live.lock().unwrap().insert(*key),
            "pool issued a second subscribe for {key:?} with no unsubscribe between"
        );
        self.log.lock().unwrap().push(Call::Sub(key));
        Ok(())
    }

    fn unsubscribe(&self, key: &Key) -> Result<(), Blew> {
        if self.fail_unsubscribe.load(Ordering::SeqCst) {
            // A failing unsubscribe leaves the subscription live on the wire,
            // which is exactly what makes it worth reporting.
            self.log.lock().unwrap().push(Call::Unsub(key));
            return Err(Blew);
        }
        assert!(
            self.live.lock().unwrap().remove(key),
            "pool issued an unsubscribe for {key:?}, which was not subscribed"
        );
        self.log.lock().unwrap().push(Call::Unsub(key));
        Ok(())
    }
}
