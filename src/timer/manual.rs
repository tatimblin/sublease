use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use super::{Timer, Wake};

/// A timer with a virtual clock, for tests that must not sleep, or for driving
/// teardowns from a loop you already have (call `advance(dt)` each frame).
///
/// Sleep-based tests of a debounced teardown are flaky by construction: the
/// thing under test is a deadline, and the test's only lever is a race against
/// it. `ManualTimer` moves time by fiat, and separates *the clock moving* from
/// *the teardown running*, which is what makes the cancel-versus-expiry race
/// testable.
///
/// | Method | Moves the clock | Runs due teardowns |
/// |---|---|---|
/// | [`advance`](ManualTimer::advance) | yes | yes |
/// | [`advance_silently`](ManualTimer::advance_silently) | yes | no |
/// | [`fire_due`](ManualTimer::fire_due) | no | yes |
///
/// Teardowns run on the thread that calls `advance` or `fire_due`, so a test
/// can run them on a thread of its choosing.
///
/// Clones share one clock and drive one pool. A second pool that schedules on
/// the same timer panics rather than silently displacing the first pool's
/// wake-up.
///
/// # Examples
///
/// The hard case: the deadline has passed, but the timer has not fired yet,
/// and a new lease arrives in that window. The subscription must survive, and
/// no second `subscribe` may be issued.
///
/// ```
/// use std::sync::{Arc, Mutex};
/// use std::time::Duration;
/// use sublease::{ManualTimer, Pool, Transport};
///
/// #[derive(Clone, Default)]
/// struct Recorder(Arc<Mutex<Vec<String>>>);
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
/// let calls = Recorder::default();
/// let timer = ManualTimer::new();
/// let pool = Pool::builder(calls.clone())
///     .timer(timer.clone())
///     .grace(Duration::from_millis(50))
///     .build();
///
/// drop(pool.lease("topic")?);                         // arms a teardown at +50ms
/// timer.advance_silently(Duration::from_millis(60));  // the deadline passes...
/// let _kept = pool.lease("topic")?;                   // ...but the lease gets there first
/// timer.fire_due();                                   // nothing left to do
///
/// assert_eq!(*calls.0.lock().unwrap(), ["sub topic"]);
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

    /// Move the clock forward and run anything that became due.
    pub fn advance(&self, by: Duration) {
        self.advance_silently(by);
        self.fire_due();
    }

    /// Move the clock forward *without* running anything.
    ///
    /// Leaves the pool where a deadline has passed but the timer has not yet
    /// acted — the window in which the cancellation race lives.
    pub fn advance_silently(&self, by: Duration) {
        self.lock().now += by;
    }

    /// Run the teardowns that are due, if any, on the calling thread.
    ///
    /// To test the lock ordering of [`Transport`](crate::Transport): call this
    /// from a spawned thread, hold `unsubscribe` open on a barrier, and race a
    /// `lease()` of the same key from the test thread.
    pub fn fire_due(&self) {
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

        let Some(next) = wake.and_then(|wake| wake.wake()) else {
            return;
        };
        let mut state = self.lock();
        if state.deadline.is_none() {
            state.deadline = Some(next);
        }
    }
}

impl fmt::Debug for ManualTimer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.lock();
        f.debug_struct("ManualTimer")
            .field("deadline_pending", &state.deadline.is_some())
            .finish_non_exhaustive()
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
