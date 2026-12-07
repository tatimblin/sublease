//! Where the passage of time comes from.
//!
//! The pool owns a single sorted map of pending teardown deadlines. A [`Timer`]
//! is *only* a wake-up source: it is told the earliest outstanding deadline and
//! must eventually call [`Wake::wake`] at or after it. There is deliberately no
//! per-teardown task, thread, or timer object.
//!
//! # Choosing one
//!
//! | Timer | Needs | Use it when |
//! |---|---|---|
//! | [`ThreadTimer`] (default) | one OS thread | almost always, async or not |
//! | [`PollTimer`] | nothing | you already have a loop that ticks |
//! | [`TokioTimer`] | a Tokio runtime | your transport is non-blocking and you want no extra thread |
//! | [`ManualTimer`] | nothing | tests |
//!
//! # Timer independence is a correctness property
//!
//! [`Wake::wake`] runs [`Transport::unsubscribe`] on whatever thread drives the
//! timer. If that thread is shared with something else — notably an async
//! runtime — a blocking `unsubscribe` takes the sharer down with it, and
//! teardown timing becomes hostage to transport health. The sicker the
//! transport, the longer subscriptions leak; the failure compounds in exactly
//! the direction you least want.
//!
//! That is why the default is a *dedicated* thread. [`ThreadTimer`] works
//! perfectly well inside an async application and is the right choice there
//! unless your transport is genuinely non-blocking.
//!
//! [`Transport::unsubscribe`]: crate::Transport::unsubscribe
//! [`TokioTimer`]: crate::timer::TokioTimer

use std::fmt;
use std::sync::Weak;
use std::time::Instant;

mod manual;
mod poll;
mod thread;
#[cfg(feature = "tokio")]
mod tokio;

pub use manual::ManualTimer;
pub use poll::PollTimer;
pub use thread::ThreadTimer;
#[cfg(feature = "tokio")]
pub use tokio::TokioTimer;

/// Implemented by the pool's shared inner state; the target of a [`Wake`].
///
/// Crate-private on purpose: `Wake` is the public handle, and the pool is the
/// only thing that can meaningfully be woken.
pub(crate) trait Expire: Send + Sync + 'static {
    /// Tear down every key whose deadline has passed, then report the next
    /// outstanding deadline, if any.
    fn expire(&self) -> Option<Instant>;
}

/// A handle a [`Timer`] calls to make the pool process its due deadlines.
///
/// Holds only a weak reference, so a timer can never keep a pool alive. Once
/// the pool is gone, [`wake`](Wake::wake) is a no-op and the timer may stop.
///
/// Cheap to clone and safe to call at any time — see [`Timer::schedule`] for
/// why over-eager waking costs nothing but a lock acquisition.
#[derive(Clone)]
pub struct Wake {
    target: Weak<dyn Expire>,
}

impl Wake {
    pub(crate) fn new<E: Expire>(target: Weak<E>) -> Self {
        Self { target }
    }

    /// Have the pool process every deadline that is now due.
    ///
    /// Returns the next outstanding deadline, or `None` if nothing is pending
    /// or the pool has been dropped. A timer that gets `None` has nothing left
    /// to wait for until the next [`Timer::schedule`] call.
    ///
    /// This invokes [`Transport::unsubscribe`] on the calling thread.
    ///
    /// [`Transport::unsubscribe`]: crate::Transport::unsubscribe
    pub fn wake(&self) -> Option<Instant> {
        self.target.upgrade()?.expire()
    }

    /// Whether both handles wake the same pool.
    pub(crate) fn same_pool(&self, other: &Wake) -> bool {
        Weak::ptr_eq(&self.target, &other.target)
    }

    /// Whether the pool this wakes still exists.
    ///
    /// A timer can use this to retire itself.
    pub fn is_live(&self) -> bool {
        self.target.strong_count() > 0
    }

    /// A `Wake` whose pool is already gone, for testing timers in isolation.
    #[cfg(test)]
    pub(crate) fn dangling() -> Self {
        struct Gone;
        impl Expire for Gone {
            fn expire(&self) -> Option<Instant> {
                None
            }
        }
        let arc = std::sync::Arc::new(Gone);
        let weak = std::sync::Arc::downgrade(&arc);
        drop(arc);
        Self::new(weak)
    }
}

impl fmt::Debug for Wake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Wake")
            .field("live", &self.is_live())
            .finish()
    }
}

/// A source of "now", and a way to be woken later.
///
/// The two responsibilities live on one trait on purpose: a fake clock and a
/// fake scheduler that could disagree about the time would make the pool's
/// deadline arithmetic untestable. Being the same object, they cannot.
///
/// # Implementing one
///
/// [`schedule`](Timer::schedule) is called with the pool's *earliest*
/// outstanding deadline, every time that value changes. Implementations should
/// keep just the latest request — there is never a need to track more than one
/// deadline, because the pool keeps the queue itself.
///
/// Waking early, late, spuriously, or repeatedly is always safe. The pool
/// rechecks deadlines against [`now`](Timer::now) and does nothing if nothing is
/// due, so the only cost of an unnecessary wake is one lock acquisition. The
/// only thing an implementation must not do is wake *never*.
pub trait Timer: Send + Sync + 'static {
    /// The pool's notion of the current time.
    ///
    /// Defaults to [`Instant::now`]. Override it together with
    /// [`schedule`](Timer::schedule) to get a virtual clock; see
    /// [`ManualTimer`].
    fn now(&self) -> Instant {
        Instant::now()
    }

    /// Arrange for `wake.wake()` to be called at or after `deadline`.
    ///
    /// Called with the earliest deadline the pool currently has pending,
    /// whenever that changes — including to a *later* value, when an earlier
    /// teardown was cancelled by a new lease.
    ///
    /// Never called while the pool's lock is held, so an implementation is free
    /// to call back into the pool synchronously.
    fn schedule(&self, deadline: Instant, wake: Wake);
}
