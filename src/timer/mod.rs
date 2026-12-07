//! Where the passage of time comes from.
//!
//! The pool owns a single sorted map of pending teardown deadlines. A timer is
//! *only* a wake-up source: it is told the earliest outstanding deadline and
//! eventually calls [`Wake::wake`] at or after it. There is deliberately no
//! per-teardown task, thread, or timer object.

use std::sync::Weak;
use std::time::Instant;

mod manual;
mod thread;
#[cfg(feature = "tokio")]
mod tokio;

pub use manual::ManualTimer;
pub(crate) use thread::ThreadTimer;
#[cfg(feature = "tokio")]
pub use tokio::TokioTimer;

/// A pool's wake-up source, passed to [`Builder::timer`].
///
/// | Timer | Needs | Use it when |
/// |---|---|---|
/// | default (no `timer` call) | one OS thread per pool | almost always, async or not |
/// | `TokioTimer` | a Tokio runtime (`tokio` feature) | your `unsubscribe` is genuinely non-blocking |
/// | [`ManualTimer`] | nothing | tests |
///
/// Each pool needs its own timer. This trait is sealed: the timers above are
/// the only implementations.
///
/// # Timer independence is a correctness property
///
/// A timer runs [`Transport::unsubscribe`] on whatever thread drives it. If
/// that thread is shared with something else — notably an async runtime — a
/// blocking `unsubscribe` takes the sharer down with it, and teardown timing
/// becomes hostage to transport health. That is why the default is a
/// *dedicated* thread, which works perfectly well inside an async application.
///
/// [`Builder::timer`]: crate::Builder::timer
/// [`Transport::unsubscribe`]: crate::Transport::unsubscribe
pub trait Timer: sealed::Sealed {}

impl<T: sealed::Sealed> Timer for T {}

pub(crate) mod sealed {
    use std::time::Instant;

    use super::Wake;

    /// What a [`Timer`](super::Timer) actually does. Private, so the pool's
    /// wake-up protocol can change without a breaking release.
    pub trait Sealed: Send + Sync + 'static {
        /// The pool's notion of the current time. A virtual clock overrides
        /// this together with `schedule`, so the two cannot disagree.
        fn now(&self) -> Instant {
            Instant::now()
        }

        /// Arrange for `wake.wake()` to be called at or after `deadline`.
        ///
        /// Called, never under the pool's lock, with the pool's earliest
        /// pending deadline whenever that changes — including to a *later*
        /// value when an earlier teardown was cancelled. Keep only the latest
        /// request. Waking early, late or spuriously is safe: the pool
        /// rechecks deadlines against `now` and does nothing if nothing is due.
        /// Waking *never* is the one thing a timer must not do.
        fn schedule(&self, deadline: Instant, wake: Wake);
    }
}

/// Implemented by the pool's shared inner state; the target of a [`Wake`].
pub(crate) trait Expire: Send + Sync + 'static {
    /// Tear down every key whose deadline has passed, then report the next
    /// outstanding deadline, if any.
    fn expire(&self) -> Option<Instant>;
}

/// A handle a timer calls to make its pool process due deadlines.
///
/// Holds only a weak reference, so a timer can never keep a pool alive. Once
/// the pool is gone, [`wake`](Wake::wake) is a no-op.
#[derive(Clone, Debug)]
pub struct Wake {
    target: Weak<dyn Expire>,
}

impl Wake {
    pub(crate) fn new<E: Expire>(target: Weak<E>) -> Self {
        Self { target }
    }

    /// Have the pool process every deadline that is now due, running
    /// `Transport::unsubscribe` on the calling thread.
    ///
    /// Returns the next outstanding deadline, or `None` if nothing is pending
    /// or the pool has been dropped.
    pub(crate) fn wake(&self) -> Option<Instant> {
        self.target.upgrade()?.expire()
    }

    /// Whether both handles wake the same pool.
    pub(crate) fn same_pool(&self, other: &Wake) -> bool {
        Weak::ptr_eq(&self.target, &other.target)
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
