//! The pool, its builder, and the shared state both the lease path and the
//! teardown path mutate.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use crate::error::TeardownError;
use crate::lease::Lease;
use crate::timer::{Expire, ManualTimer, ThreadTimer, Timer, Wake};
use crate::transport::Transport;

/// Grace period used when [`Builder::grace`] is not called.
const DEFAULT_GRACE: Duration = Duration::from_millis(50);

/// Where teardown failures go.
type Sink<K, E> = Box<dyn Fn(TeardownError<K, E>) + Send + Sync + 'static>;

/// Identifies one armed teardown. The sequence number breaks ties between
/// deadlines that land on the same [`Instant`], making the pair a total order
/// and guaranteeing no two armed teardowns collide in the deadline map.
type Deadline = (Instant, u64);

/// What the pool knows about one subscribed key.
///
/// The entry exists **if and only if** the transport is subscribed to the key.
/// That equivalence is the crate's central invariant: "did someone cancel the
/// teardown?" and "is it still subscribed?" are not two facts that could
/// disagree, they are one fact.
struct Entry {
    /// Live [`Lease`] handles. May be zero while a teardown is armed.
    refs: usize,
    /// The armed teardown's row in [`State::deadlines`], if any.
    pending: Option<Deadline>,
}

struct State<K> {
    entries: HashMap<K, Entry>,
    /// Every armed teardown, ordered by when it fires. **This is the timer**:
    /// there is no task, thread, or object per pending teardown, and a
    /// [`Timer`] never learns about individual keys.
    deadlines: BTreeMap<Deadline, K>,
    next_seq: u64,
}

impl<K> State<K> {
    fn earliest(&self) -> Option<Instant> {
        self.deadlines.keys().next().map(|(at, _)| *at)
    }
}

pub(crate) struct Inner<T: Transport> {
    // Declared first so it drops first: the timer stops before the transport
    // and the error sink go away.
    timer: Box<dyn Timer>,
    transport: T,
    grace: Duration,
    sink: Option<Sink<T::Key, T::Error>>,
    state: Mutex<State<T::Key>>,
    wake: Wake,
}

impl<T: Transport> Inner<T> {
    /// Lock poisoning is absorbed rather than propagated. A panic in one user
    /// callback must not turn every subsequent `Lease::drop` into a second
    /// panic — `Drop` has nowhere to put one.
    fn lock(&self) -> MutexGuard<'_, State<T::Key>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn report(&self, errors: Vec<TeardownError<T::Key, T::Error>>) {
        let Some(sink) = &self.sink else { return };
        for error in errors {
            // A panicking sink must not kill the timer thread, unwind out of a
            // `Lease` drop, or stop the rest of the reports.
            let _ = panic::catch_unwind(AssertUnwindSafe(|| sink(error)));
        }
    }

    /// Take a hold on `key`, subscribing if this is the first one.
    fn acquire(&self, key: &T::Key) -> Result<(), T::Error> {
        let rearm = {
            let mut guard = self.lock();
            let state = &mut *guard;

            if let Some(entry) = state.entries.get_mut(key) {
                entry.refs += 1;
                // Cancellation. Removing the deadline row *is* the claim: the
                // teardown path's commit point is popping that same row under
                // this same lock, so exactly one of us can succeed. There is no
                // separate flag that could disagree with reality.
                match entry.pending.take() {
                    Some(deadline) => {
                        state.deadlines.remove(&deadline);
                        state.earliest()
                    }
                    None => None,
                }
            } else {
                // Either the key was never subscribed, or a teardown already
                // committed and removed it. Both mean: subscribe, for real.
                // This branch is unconditional on purpose — deciding to skip
                // `subscribe` because "I cancelled something" is the exact
                // check-then-act bug that leaves a live lease with no
                // subscription behind it.
                self.transport.subscribe(key)?;
                state.entries.insert(
                    key.clone(),
                    Entry {
                        refs: 1,
                        pending: None,
                    },
                );
                None
            }
        };

        // Outside the lock: a `Timer` may call straight back into the pool.
        if let Some(at) = rearm {
            self.timer.schedule(at, self.wake.clone());
        }
        Ok(())
    }

    /// Release one hold. Must never panic: this runs from `Drop`.
    pub(crate) fn release(&self, key: &T::Key) {
        let mut errors = Vec::new();
        let rearm = {
            let mut guard = self.lock();
            let state = &mut *guard;

            let Some(entry) = state.entries.get_mut(key) else {
                return;
            };
            entry.refs = entry.refs.saturating_sub(1);
            if entry.refs > 0 {
                return;
            }

            if self.grace.is_zero() {
                // No debounce configured: commit here, synchronously, and never
                // involve the timer at all.
                if let Some((key, _)) = state.entries.remove_entry(key) {
                    tear_down(&self.transport, key, &mut errors);
                }
                None
            } else {
                let seq = state.next_seq;
                state.next_seq = state.next_seq.wrapping_add(1);
                let deadline = (self.timer.now() + self.grace, seq);
                entry.pending = Some(deadline);
                state.deadlines.insert(deadline, key.clone());
                state.earliest()
            }
        };

        self.report(errors);
        if let Some(at) = rearm {
            self.timer.schedule(at, self.wake.clone());
        }
    }
}

impl<T: Transport> Expire for Inner<T> {
    /// Commit every teardown whose deadline has passed.
    fn expire(&self) -> Option<Instant> {
        let mut errors = Vec::new();
        let next = {
            let mut guard = self.lock();
            let state = &mut *guard;
            let now = self.timer.now();

            while state
                .deadlines
                .keys()
                .next()
                .is_some_and(|(at, _)| *at <= now)
            {
                // Pop first: an expiring teardown removes its own row before it
                // does anything else, so an ordinary expiry can never leave a
                // ghost behind for the next `acquire` to mistake for a
                // cancellable teardown.
                let Some((deadline, key)) = state.deadlines.pop_first() else {
                    break;
                };

                let still_ours = state
                    .entries
                    .get(&key)
                    .is_some_and(|entry| entry.refs == 0 && entry.pending == Some(deadline));
                if still_ours {
                    state.entries.remove(&key);
                    tear_down(&self.transport, key, &mut errors);
                }
            }

            state.earliest()
        };

        self.report(errors);
        next
    }
}

/// Call [`Transport::unsubscribe`] for a key whose entry is already gone, and
/// record a failure. A panic counts as a failure: it must not take down the
/// timer thread, unwind out of a `Drop`, or stop the rest of a batch.
fn tear_down<T: Transport>(
    transport: &T,
    key: T::Key,
    errors: &mut Vec<TeardownError<T::Key, T::Error>>,
) {
    match panic::catch_unwind(AssertUnwindSafe(|| transport.unsubscribe(&key))) {
        Ok(Ok(())) => {}
        Ok(Err(error)) => errors.push(TeardownError {
            key,
            error: Some(error),
        }),
        Err(_panic) => errors.push(TeardownError { key, error: None }),
    }
}

impl<T: Transport> Drop for Inner<T> {
    fn drop(&mut self) {
        // Reached only when the `Pool` and every `Lease` are gone, so no entry
        // can have live holders. Anything still here is an upstream
        // subscription that would otherwise leak.
        let mut errors = Vec::new();
        let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
        for (key, _) in state.entries.drain() {
            tear_down(&self.transport, key, &mut errors);
        }
        self.report(errors);
    }
}

/// A keyed, reference-counted pool of upstream subscriptions.
///
/// Hand out [`Lease`]s; the pool subscribes on the first one for a key and
/// unsubscribes a grace period after the last one is dropped. See the [crate
/// docs](crate) for the two bugs this exists to prevent.
///
/// The pool's state outlives the `Pool` for as long as any `Lease` does, so
/// dropping a `Pool` while leases are live does nothing. Once the pool and
/// every lease are gone, whatever is still subscribed is torn down, grace
/// ignored, inline on the thread that dropped the last of them, which also
/// waits for the timer thread to exit. If the timer thread is mid-teardown at
/// that moment, the drop returns at once and the timer thread does all of this
/// instead. The transport is dropped only after those teardowns, so its `Drop`
/// means "no more calls". To share a pool between threads, put it in an `Arc`.
pub struct Pool<T: Transport> {
    inner: Arc<Inner<T>>,
}

impl<T: Transport> Pool<T> {
    /// Start configuring a pool.
    pub fn builder(transport: T) -> Builder<T> {
        Builder {
            transport,
            timer: None,
            grace: DEFAULT_GRACE,
            sink: None,
        }
    }

    /// Take a lease on `key`, subscribing upstream if nobody held it.
    ///
    /// If a teardown was pending for this key, it is cancelled and the existing
    /// subscription is reused — no second [`Transport::subscribe`] is issued.
    /// If the teardown had already committed, a fresh subscribe is issued. The
    /// two cases are decided under one lock and cannot both happen, or neither.
    ///
    /// # Errors
    ///
    /// Returns [`Transport::subscribe`]'s error verbatim, and only when this
    /// would have been the *first* lease on the key. On failure the pool is
    /// left exactly as it was, so retrying is a clean first attempt.
    pub fn lease(&self, key: T::Key) -> Result<Lease<T>, T::Error> {
        self.inner.acquire(&key)?;
        Ok(Lease::new(Arc::clone(&self.inner), key))
    }
}

impl<T: Transport> fmt::Debug for Pool<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.inner.lock();
        f.debug_struct("Pool")
            .field("subscribed", &state.entries.len())
            .field("pending_teardowns", &state.deadlines.len())
            .field("grace", &self.inner.grace)
            .finish_non_exhaustive()
    }
}

/// Configures a [`Pool`].
///
/// Created by [`Pool::builder`].
pub struct Builder<T: Transport> {
    transport: T,
    /// `None` until [`Builder::timer`] is called, so the default timer and its
    /// thread are only made if they are used.
    timer: Option<Box<dyn Timer>>,
    grace: Duration,
    sink: Option<Sink<T::Key, T::Error>>,
}

impl<T: Transport> Builder<T> {
    /// How long a key stays subscribed after its last lease is dropped.
    /// Defaults to 50ms.
    ///
    /// This is the debounce. Size it against your churn, not your network: it
    /// needs to outlast a caller that drops and immediately re-acquires (one
    /// UI frame, one event-loop turn), not to mask a slow unsubscribe.
    ///
    /// [`Duration::ZERO`] disables debouncing: teardown happens synchronously
    /// inside [`Lease`]'s drop, and the timer is never involved.
    #[must_use]
    pub fn grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// Drive the pool's teardowns from a [`ManualTimer`] — a virtual clock for
    /// tests, or your own loop calling `advance(dt)` each frame — instead of
    /// the default: a dedicated thread per pool that runs
    /// [`Transport::unsubscribe`] and nothing else.
    #[must_use]
    pub fn timer(mut self, timer: ManualTimer) -> Self {
        self.timer = Some(Box::new(timer));
        self
    }

    /// Where failed teardowns are reported.
    ///
    /// [`Transport::unsubscribe`] can fail from `Drop` or from a timer, where
    /// there is no `Result` to return and no caller to return it to. Without a
    /// sink those failures are silent, and a silently failed unsubscribe is a
    /// leaked upstream subscription.
    ///
    /// The sink runs outside the pool's lock, on whichever thread performed the
    /// teardown, and may re-enter the pool. A panic in it is caught (under
    /// `panic = "abort"` it aborts); the panic hook still sees it.
    #[must_use]
    pub fn on_error<F>(mut self, sink: F) -> Self
    where
        F: Fn(TeardownError<T::Key, T::Error>) + Send + Sync + 'static,
    {
        self.sink = Some(Box::new(sink));
        self
    }

    /// Build the pool.
    ///
    /// # Panics
    ///
    /// Without [`Builder::timer`], panics if the OS cannot spawn the default
    /// timer thread, as [`std::thread::spawn`] does.
    pub fn build(self) -> Pool<T> {
        let Self {
            transport,
            timer,
            grace,
            sink,
        } = self;
        let timer = timer.unwrap_or_else(|| Box::new(ThreadTimer::new()));

        let inner = Arc::new_cyclic(|weak: &Weak<Inner<T>>| Inner {
            timer,
            transport,
            grace,
            sink,
            state: Mutex::new(State {
                entries: HashMap::new(),
                deadlines: BTreeMap::new(),
                next_seq: 0,
            }),
            wake: Wake::new(weak.clone()),
        });

        Pool { inner }
    }
}

impl<T: Transport + fmt::Debug> fmt::Debug for Builder<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Builder")
            .field("transport", &self.transport)
            .field("custom_timer", &self.timer.is_some())
            .field("grace", &self.grace)
            .field("on_error", &self.sink.is_some())
            .finish()
    }
}
