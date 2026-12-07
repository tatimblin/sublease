//! The default timer's own thread.
//!
//! Kept in a file of its own because it installs a process-wide panic hook.

use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Barrier, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

use sublease::{Pool, Transport};

/// Panics observed on the timer thread.
static TIMER_PANICS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Holds `unsubscribe` open on the timer thread until the test says go, and
/// reports when the pool's state has been dropped.
struct Blocking {
    entered: Arc<Barrier>,
    go: Arc<Barrier>,
    dropped: Sender<()>,
}

impl Transport for Blocking {
    type Key = u8;
    type Error = ();

    fn subscribe(&self, _: &u8) -> Result<(), ()> {
        Ok(())
    }

    fn unsubscribe(&self, _: &u8) -> Result<(), ()> {
        if thread::current().name() == Some("sublease-timer") {
            self.entered.wait();
            self.go.wait();
        }
        Ok(())
    }
}

impl Drop for Blocking {
    fn drop(&mut self) {
        let _ = self.dropped.send(());
    }
}

/// Every `Pool` and `Lease` is dropped while the timer thread is inside
/// `unsubscribe`. The timer thread then holds the last reference to the pool,
/// so the pool, and the timer with it, is dropped on the timer's own thread.
/// The timer must not try to join itself.
#[test]
fn dropping_the_pool_mid_teardown_does_not_join_the_timer_thread_to_itself() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if thread::current().name() == Some("sublease-timer") {
            TIMER_PANICS
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(info.to_string());
        }
        previous(info);
    }));

    let entered = Arc::new(Barrier::new(2));
    let go = Arc::new(Barrier::new(2));
    let (dropped, pool_gone) = mpsc::channel();
    let pool = Pool::builder(Blocking {
        entered: Arc::clone(&entered),
        go: Arc::clone(&go),
        dropped,
    })
    .grace(Duration::from_millis(1))
    .build();

    drop(pool.lease(1).unwrap());
    entered.wait(); // the timer thread is inside `unsubscribe`
    drop(pool); // ...and now holds the only reference
    go.wait();

    pool_gone
        .recv_timeout(Duration::from_secs(10))
        .expect("the pool's state was never dropped");
    let panics = TIMER_PANICS.lock().unwrap_or_else(PoisonError::into_inner);
    assert!(panics.is_empty(), "the timer thread panicked: {panics:?}");
}
