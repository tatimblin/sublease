use std::time::Instant;

use super::{Timer, Wake};

/// A [`Timer`] that never wakes anything: teardown happens only when the caller
/// calls [`Pool::poll_expired`].
///
/// No thread, no runtime, no allocation. Real wall-clock time, so deadlines are
/// still honoured — they are just observed on your schedule rather than
/// discovered on someone else's.
///
/// This is the right choice when you already have a loop that ticks:
///
/// - an immediate-mode UI or game loop — call `poll_expired()` once a frame;
/// - a `select!`/`poll` reactor — use the returned deadline as your timeout;
/// - an embedded or `no-std`-adjacent context with no thread to spare.
///
/// It is also the honest option when you want teardown to be strictly
/// caller-driven, with no background thread touching your transport.
///
/// # Examples
///
/// ```
/// use std::time::{Duration, Instant};
/// use sublease::{timer::PollTimer, Pool, Transport};
/// # use std::sync::atomic::{AtomicUsize, Ordering};
/// # struct T(AtomicUsize);
/// # impl Transport for T {
/// #     type Key = u8;
/// #     type Error = ();
/// #     fn subscribe(&self, _: &u8) -> Result<(), ()> { Ok(()) }
/// #     fn unsubscribe(&self, _: &u8) -> Result<(), ()> { self.0.fetch_add(1, Ordering::SeqCst); Ok(()) }
/// # }
///
/// let pool = Pool::builder(T(AtomicUsize::new(0)))
///     .timer(PollTimer)
///     .grace(Duration::from_millis(10))
///     .build();
///
/// drop(pool.lease(1u8)?);
/// // Nothing torn down yet: nothing has polled.
/// assert!(pool.is_pending_teardown(&1));
///
/// // Your loop's tick. The return value is when to next bother.
/// let next: Option<Instant> = pool.poll_expired();
/// assert!(next.is_some());
/// # Ok::<(), ()>(())
/// ```
///
/// [`Pool::poll_expired`]: crate::Pool::poll_expired
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PollTimer;

impl Timer for PollTimer {
    fn schedule(&self, _deadline: Instant, _wake: Wake) {
        // Deliberately nothing. `Pool::poll_expired` is the wake-up.
    }
}
