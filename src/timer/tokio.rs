use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use tokio::sync::mpsc::{self, UnboundedSender};

use super::{Timer, Wake};

/// A [`Timer`] driven by one Tokio task instead of a thread.
///
/// Requires the `tokio` feature. One task total, regardless of how many
/// teardowns are pending — the pool keeps the queue; this only sleeps until the
/// next deadline.
///
/// # Read this before using it
///
/// The task calls [`Transport::unsubscribe`] directly. **If your `unsubscribe`
/// blocks, it blocks the runtime** — fatally on a current-thread runtime, where
/// it wedges every other task including this timer's own next tick. Teardown
/// timing then degrades exactly when the transport is unhealthy, which is the
/// worst possible time for subscriptions to start leaking.
///
/// So use `TokioTimer` only when `unsubscribe` is genuinely non-blocking
/// (enqueue-and-return; see [`Transport`]). Otherwise use the default
/// [`ThreadTimer`], which works perfectly well inside an async application and
/// isolates the blocking call on a thread that does nothing else.
///
/// # One timer, one pool
///
/// The timer tracks a single deadline and a single pool, so it is not
/// [`Clone`] and cannot be handed to a second pool:
///
/// ```compile_fail
/// # #[tokio::main(flavor = "current_thread")] async fn main() {
/// let timer = sublease::timer::TokioTimer::new();
/// let _second = timer.clone();
/// # }
/// ```
///
/// [`Transport`]: crate::Transport
/// [`Transport::unsubscribe`]: crate::Transport::unsubscribe
/// [`ThreadTimer`]: super::ThreadTimer
pub struct TokioTimer {
    shared: Arc<Mutex<State>>,
    /// Dropping the sender closes the receiver, which is how the task learns
    /// to stop. No `abort` needed, and no lost-wakeup window: an unbounded
    /// channel buffers, unlike a freshly-created `Notify::notified`.
    nudge: UnboundedSender<()>,
}

struct State {
    deadline: Option<Instant>,
    wake: Option<Wake>,
}

fn lock(m: &Mutex<State>) -> MutexGuard<'_, State> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl TokioTimer {
    /// Spawn the timer task on the current Tokio runtime.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime context, because
    /// [`tokio::spawn`] does.
    #[must_use]
    pub fn new() -> Self {
        let shared = Arc::new(Mutex::new(State {
            deadline: None,
            wake: None,
        }));
        let (nudge, mut rx) = mpsc::unbounded_channel();

        let task_state = Arc::clone(&shared);
        tokio::spawn(async move {
            loop {
                let deadline = lock(&task_state).deadline;

                let Some(deadline) = deadline else {
                    // Nothing pending. Block until scheduled, or until the
                    // `TokioTimer` is dropped.
                    if rx.recv().await.is_none() {
                        return;
                    }
                    continue;
                };

                let sleep = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline));
                tokio::select! {
                    () = sleep => {
                        let wake = {
                            let mut state = lock(&task_state);
                            // Only act if this is still the deadline we were
                            // asked for; a newer `schedule` supersedes us.
                            if state.deadline == Some(deadline) {
                                state.deadline = None;
                                state.wake.clone()
                            } else {
                                None
                            }
                        };
                        if let Some(wake) = wake {
                            if let Some(next) = wake.wake() {
                                let mut state = lock(&task_state);
                                if state.deadline.is_none() {
                                    state.deadline = Some(next);
                                }
                            }
                        }
                    }
                    nudged = rx.recv() => {
                        if nudged.is_none() {
                            return;
                        }
                    }
                }
            }
        });

        Self { shared, nudge }
    }
}

impl Default for TokioTimer {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for TokioTimer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = lock(&self.shared);
        f.debug_struct("TokioTimer")
            .field("deadline", &state.deadline)
            .finish_non_exhaustive()
    }
}

impl Timer for TokioTimer {
    fn schedule(&self, deadline: Instant, wake: Wake) {
        {
            let mut state = lock(&self.shared);
            state.deadline = Some(deadline);
            state.wake = Some(wake);
        }
        // Closed channel means the task already retired; there is nothing left
        // that could tear anything down, and no useful error to raise here.
        let _ = self.nudge.send(());
    }
}
