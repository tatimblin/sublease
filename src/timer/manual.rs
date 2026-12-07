use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use super::{Timer, Wake};

/// A [`Timer`] with a virtual clock, for tests that must not sleep.
///
/// Sleep-based tests of a debounced teardown are flaky by construction: the
/// thing under test is a deadline, and the test's only lever is a race against
/// it. `ManualTimer` replaces the lever. It advances time by fiat and, crucially,
/// separates *the clock moving* from *the teardown running* — which is what
/// makes the cancel-versus-expiry race testable rather than merely observable.
///
/// | Method | Moves the clock | Runs due teardowns |
/// |---|---|---|
/// | [`advance`](ManualTimer::advance) | yes | yes |
/// | [`advance_silently`](ManualTimer::advance_silently) | yes | no |
/// | [`fire_due`](ManualTimer::fire_due) | no | yes, if due |
/// | [`fire`](ManualTimer::fire) | no | forces a wake even if nothing is due |
///
/// Everything runs on the calling thread, so the interleaving is whatever the
/// test writes down.
///
/// # One timer, one pool
///
/// Clones share one clock and drive one pool. `ManualTimer` tracks a single
/// deadline for a single pool, so a second pool that schedules on it panics
/// rather than silently displacing the first pool's wake.
///
/// # Examples
///
/// The hard case: the deadline has already passed in wall-clock terms, but the
/// timer has not fired yet, and a new lease arrives in that window. The
/// subscription must survive, and no second `subscribe` may be issued.
///
/// ```
/// use std::sync::Mutex;
/// use std::time::Duration;
/// use sublease::{timer::ManualTimer, Pool, Transport};
///
/// #[derive(Default)]
/// struct Recorder(Mutex<Vec<String>>);
/// impl Transport for Recorder {
///     type Key = &'static str;
///     type Error = std::convert::Infallible;
///     fn subscribe(&self, k: &&'static str) -> Result<(), Self::Error> {
///         self.0.lock().unwrap().push(format!("sub {k}"));
///         Ok(())
///     }
///     fn unsubscribe(&self, k: &&'static str) -> Result<(), Self::Error> {
///         self.0.lock().unwrap().push(format!("unsub {k}"));
///         Ok(())
///     }
/// }
///
/// let timer = ManualTimer::new();
/// let pool = Pool::builder(Recorder::default())
///     .timer(timer.clone())
///     .grace(Duration::from_millis(50))
///     .build();
///
/// let lease = pool.lease("topic")?;
/// drop(lease);                                        // arms a teardown at +50ms
///
/// timer.advance_silently(Duration::from_millis(60));  // deadline is now past...
/// let _kept = pool.lease("topic")?;                   // ...but the lease gets there first
///
/// // The timer still wakes — the pool cancelled the teardown, it cannot
/// // un-arm the timer. Waking with nothing due must be a no-op.
/// timer.fire_due();
///
/// assert!(pool.is_subscribed(&"topic"));
/// assert_eq!(*pool.transport().0.lock().unwrap(), ["sub topic"]);
/// # Ok::<(), std::convert::Infallible>(())
/// ```
#[derive(Clone)]
pub struct ManualTimer {
    shared: Arc<Mutex<State>>,
}

struct State {
    now: Instant,
    deadline: Option<Instant>,
    wake: Option<Wake>,
}

impl ManualTimer {
    /// Create a timer whose virtual clock starts at the real [`Instant::now`]
    /// and moves only when you say so.
    #[must_use]
    pub fn new() -> Self {
        Self {
            shared: Arc::new(Mutex::new(State {
                now: Instant::now(),
                deadline: None,
                wake: None,
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.shared.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The current virtual time.
    #[must_use]
    pub fn now(&self) -> Instant {
        self.lock().now
    }

    /// The deadline the pool is currently waiting on, in virtual time.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        self.lock().deadline
    }

    /// Move the clock forward and run anything that became due.
    ///
    /// The usual "and then the grace period elapsed" step.
    pub fn advance(&self, by: Duration) {
        self.advance_silently(by);
        self.fire_due();
    }

    /// Move the clock forward *without* running anything.
    ///
    /// Puts the pool into the state where a deadline has passed but the timer
    /// has not yet acted — the window in which the cancellation race lives.
    pub fn advance_silently(&self, by: Duration) {
        let mut state = self.lock();
        state.now += by;
    }

    /// Run due teardowns, if any are due.
    ///
    /// Returns `true` if a **wake** happened — not whether anything was
    /// actually torn down. A cancelled teardown leaves the timer armed (the
    /// [`Timer`] contract has no cancel; waking with nothing due is defined to
    /// be harmless), so `true` here with no teardown is the expected shape of
    /// that case.
    ///
    /// Teardown — and therefore [`Transport::unsubscribe`] — runs on the
    /// calling thread.
    ///
    /// [`Transport::unsubscribe`]: crate::Transport::unsubscribe
    pub fn fire_due(&self) -> bool {
        let wake = {
            let mut state = self.lock();
            match state.deadline {
                Some(deadline) if deadline <= state.now => {
                    state.deadline = None;
                    state.wake.clone()
                }
                _ => None,
            }
        };

        let Some(wake) = wake else { return false };
        let next = wake.wake();
        let mut state = self.lock();
        if state.deadline.is_none() {
            state.deadline = next;
        }
        true
    }

    /// Wake the pool unconditionally, whether or not anything is due.
    ///
    /// Exercises the "spurious wake is harmless" clause of the [`Timer`]
    /// contract. A well-behaved pool does nothing here.
    pub fn fire(&self) {
        let wake = self.lock().wake.clone();
        if let Some(wake) = wake {
            let next = wake.wake();
            let mut state = self.lock();
            if state.deadline.is_none() {
                state.deadline = next;
            }
        }
    }
}

impl Default for ManualTimer {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for ManualTimer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.lock();
        f.debug_struct("ManualTimer")
            .field("deadline_pending", &state.deadline.is_some())
            .finish()
    }
}

impl Timer for ManualTimer {
    fn now(&self) -> Instant {
        self.lock().now
    }

    fn schedule(&self, deadline: Instant, wake: Wake) {
        let mut state = self.lock();
        if let Some(current) = &state.wake {
            assert!(
                current.same_pool(&wake),
                "a ManualTimer drives one pool; give each pool its own"
            );
        }
        state.deadline = Some(deadline);
        state.wake = Some(wake);
    }
}
