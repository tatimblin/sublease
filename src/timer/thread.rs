use std::fmt;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::Instant;

use super::{Timer, Wake};

/// The default [`Timer`]: one dedicated OS thread, however many pools and
/// pending teardowns.
///
/// The thread sleeps on a [`Condvar`] until the pool's earliest deadline, wakes,
/// hands control back to the pool, and sleeps again. It holds only a weak
/// reference to the pool, so it never keeps one alive; dropping the last clone
/// of the timer stops and joins the thread.
///
/// # Why a whole thread
///
/// Because [`Transport::unsubscribe`] runs on it. A dedicated thread means a
/// transport that blocks delays other teardowns and *nothing else*. Sharing the
/// thread with an async runtime makes teardown timing hostage to transport
/// health — see the [module docs](crate::timer).
///
/// One thread is also the point: the implementation this crate was extracted
/// from spawned a thread per release and slept in it. An immediate-mode UI that
/// drops and re-acquires its handles every frame turned that into hundreds of
/// sleeping OS threads a second — the exact cost the grace period exists to
/// avoid.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use sublease::{timer::ThreadTimer, Pool, Transport};
/// # struct T;
/// # impl Transport for T {
/// #     type Key = u8;
/// #     type Error = ();
/// #     fn subscribe(&self, _: &u8) -> Result<(), ()> { Ok(()) }
/// #     fn unsubscribe(&self, _: &u8) -> Result<(), ()> { Ok(()) }
/// # }
///
/// // One timer, shared by two pools, still one thread.
/// let timer = ThreadTimer::new();
/// let a = Pool::builder(T).timer(timer.clone()).grace(Duration::from_millis(50)).build();
/// let b = Pool::builder(T).timer(timer).grace(Duration::from_secs(1)).build();
/// # let _ = (a.lease(1), b.lease(2));
/// ```
///
/// [`Transport::unsubscribe`]: crate::Transport::unsubscribe
#[derive(Clone)]
pub struct ThreadTimer {
    inner: Arc<Owner>,
}

/// Owns the worker thread's lifetime. Separated from [`ThreadTimer`] so that
/// cloning the timer does not clone the shutdown responsibility.
struct Owner {
    shared: Arc<Shared>,
    handle: Mutex<Option<JoinHandle<()>>>,
}

struct Shared {
    state: Mutex<State>,
    cv: Condvar,
}

#[derive(Default)]
struct State {
    /// The single deadline the pool last asked for. `None` means "nothing
    /// pending"; the thread then blocks indefinitely.
    deadline: Option<Instant>,
    wake: Option<Wake>,
    stop: bool,
}

fn lock(m: &Mutex<State>) -> MutexGuard<'_, State> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl ThreadTimer {
    /// Start a timer and its thread.
    ///
    /// The thread is named `sublease-timer` so it is identifiable in a profiler
    /// or a crash dump.
    #[must_use]
    pub fn new() -> Self {
        let shared = Arc::new(Shared {
            state: Mutex::new(State::default()),
            cv: Condvar::new(),
        });

        let worker = Arc::clone(&shared);
        let handle = std::thread::Builder::new()
            .name("sublease-timer".to_owned())
            .spawn(move || run(&worker))
            .ok();

        Self {
            inner: Arc::new(Owner {
                shared,
                handle: Mutex::new(handle),
            }),
        }
    }
}

impl Default for ThreadTimer {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for ThreadTimer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = lock(&self.inner.shared.state);
        f.debug_struct("ThreadTimer")
            .field("deadline", &state.deadline)
            .field("stopped", &state.stop)
            .finish()
    }
}

impl Timer for ThreadTimer {
    fn schedule(&self, deadline: Instant, wake: Wake) {
        {
            let mut state = lock(&self.inner.shared.state);
            // Replace rather than keep the minimum: the pool always passes its
            // current earliest deadline, so the latest call is the truth — and
            // a cancelled teardown legitimately moves the deadline *later*.
            state.deadline = Some(deadline);
            state.wake = Some(wake);
        }
        self.inner.shared.cv.notify_all();
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        {
            let mut state = lock(&self.shared.state);
            state.stop = true;
            // Release the pool reference eagerly; the thread may take a moment
            // to notice, and there is nothing left to wake.
            state.wake = None;
        }
        self.shared.cv.notify_all();

        let handle = lock_handle(&self.handle).take();
        if let Some(handle) = handle {
            // The worker drops the timer itself when the pool's last reference
            // goes away during a wake: `Wake::wake` holds that reference on the
            // worker thread. Joining there would join the current thread, which
            // fails. The worker sees `stop` once the wake returns, and exits.
            if handle.thread().id() != std::thread::current().id() {
                let _ = handle.join();
            }
        }
    }
}

fn lock_handle(m: &Mutex<Option<JoinHandle<()>>>) -> MutexGuard<'_, Option<JoinHandle<()>>> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn run(shared: &Shared) {
    loop {
        let mut state = lock(&shared.state);

        if state.stop {
            return;
        }

        // Re-read the deadline on every iteration rather than caching it: a
        // `schedule` call may have landed while we were running a wake.
        let Some(deadline) = state.deadline else {
            let (guard, _) = shared
                .cv
                .wait_timeout(state, std::time::Duration::from_secs(3600))
                .unwrap_or_else(PoisonError::into_inner);
            drop(guard);
            continue;
        };

        let now = Instant::now();
        if let Some(remaining) = deadline
            .checked_duration_since(now)
            .filter(|d| !d.is_zero())
        {
            let (guard, _) = shared
                .cv
                .wait_timeout(state, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            drop(guard);
            continue;
        }

        // Due. Clear before waking so a `schedule` racing us is not discarded,
        // and drop the lock so the pool may call back into `schedule`.
        state.deadline = None;
        let wake = state.wake.clone();
        drop(state);

        let Some(wake) = wake else { continue };
        if let Some(next) = wake.wake() {
            let mut state = lock(&shared.state);
            // Only restore if nobody scheduled something newer in the meantime.
            if state.deadline.is_none() && !state.stop {
                state.deadline = Some(next);
            }
        }
        // A `None` here means "nothing more pending" *or* "that pool is gone".
        // Neither is a reason to stop: one timer may serve several pools, and
        // only the owner's `stop` retires the thread.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// Dropping the last clone must stop and join the worker. If it did not,
    /// every pool ever created would leak a sleeping thread.
    #[test]
    fn dropping_the_last_clone_retires_the_thread() {
        let timer = ThreadTimer::new();
        let clone = timer.clone();
        assert!(!lock(&timer.inner.shared.state).stop);

        drop(timer);
        assert!(
            !lock(&clone.inner.shared.state).stop,
            "a surviving clone keeps the thread alive"
        );

        let shared = Arc::clone(&clone.inner.shared);
        drop(clone);
        assert!(lock(&shared.state).stop, "the last clone stops it");
    }

    /// `schedule` replaces rather than minimises: a cancelled teardown legitimately
    /// moves the pool's earliest deadline *later*, and the timer must follow it.
    #[test]
    fn scheduling_replaces_the_deadline_in_both_directions() {
        let timer = ThreadTimer::new();
        let far = Instant::now() + Duration::from_secs(3600);
        let farther = far + Duration::from_secs(3600);

        timer.schedule(far, Wake::dangling());
        assert_eq!(lock(&timer.inner.shared.state).deadline, Some(far));

        timer.schedule(farther, Wake::dangling());
        assert_eq!(lock(&timer.inner.shared.state).deadline, Some(farther));

        timer.schedule(far, Wake::dangling());
        assert_eq!(lock(&timer.inner.shared.state).deadline, Some(far));
    }
}
