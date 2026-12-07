//! The pool, its builder, and the shared state both the lease path and the
//! teardown path mutate.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::error::{ErrorSink, TeardownError};
use crate::lease::Lease;
use crate::timer::{Expire, ThreadTimer, Timer, Wake};
use crate::transport::Transport;

/// Grace period used by [`Pool::new`].
///
/// Long enough to absorb a 60fps immediate-mode UI dropping and re-acquiring
/// its handles every frame (16.7ms), short enough that a genuinely abandoned
/// subscription is not held open in any way a human would notice.
pub const DEFAULT_GRACE: Duration = Duration::from_millis(50);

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
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            deadlines: BTreeMap::new(),
            next_seq: 0,
        }
    }

    fn earliest(&self) -> Option<Instant> {
        self.deadlines.keys().next().map(|(at, _)| *at)
    }
}

pub(crate) struct Inner<T: Transport, Tm: Timer> {
    // Declared first so it drops first: the timer stops before the transport
    // and the error sink go away.
    timer: Tm,
    transport: T,
    grace: Duration,
    sink: Option<ErrorSink<T::Key, T::Error>>,
    state: Mutex<State<T::Key>>,
    wake: Wake,
}

impl<T: Transport, Tm: Timer> Inner<T, Tm> {
    /// Lock poisoning is absorbed rather than propagated. A panic in one user
    /// callback must not turn every subsequent `Lease::drop` into a second
    /// panic — `Drop` has nowhere to put one.
    fn lock(&self) -> MutexGuard<'_, State<T::Key>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn report(&self, errors: Vec<TeardownError<T::Key, T::Error>>) {
        let Some(sink) = &self.sink else { return };
        for error in errors {
            sink(error);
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

    /// Take an additional hold on a key already known to be held.
    ///
    /// Infallible because the caller holds a [`Lease`], so `refs >= 1` and the
    /// entry provably exists — there is no subscribe to attempt or to fail.
    pub(crate) fn retain_hold(&self, key: &T::Key) {
        let mut guard = self.lock();
        let state = &mut *guard;
        if let Some(entry) = state.entries.get_mut(key) {
            entry.refs += 1;
            if let Some(deadline) = entry.pending.take() {
                state.deadlines.remove(&deadline);
            }
        }
    }

    /// Release one hold. Must never panic: this runs from `Drop`.
    pub(crate) fn release_hold(&self, key: &T::Key) {
        let mut errors = Vec::new();
        let rearm = {
            let mut guard = self.lock();
            let state = &mut *guard;

            let Some(entry) = state.entries.get_mut(key) else {
                // No entry means no subscription; an over-release is a no-op
                // rather than something that could wrap around and resurrect a
                // teardown.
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

    /// Commit every teardown whose deadline has passed.
    fn run_due(&self) -> Option<Instant> {
        let mut errors = Vec::new();
        let next = {
            let mut guard = self.lock();
            let state = &mut *guard;
            let now = self.timer.now();

            loop {
                match state.deadlines.keys().next() {
                    Some((at, _)) if *at <= now => {}
                    _ => break,
                }
                // Pop first: an expiring teardown removes its own row before it
                // does anything else, so an ordinary expiry can never leave a
                // ghost behind for the next `acquire` to mistake for a
                // cancellable teardown.
                let Some((deadline, key)) = pop_first(&mut state.deadlines) else {
                    break;
                };

                let still_ours = state
                    .entries
                    .get(&key)
                    .is_some_and(|entry| entry.refs == 0 && entry.pending == Some(deadline));
                if !still_ours {
                    continue;
                }

                state.entries.remove(&key);
                tear_down(&self.transport, key, &mut errors);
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

/// `BTreeMap::pop_first` is Rust 1.66; this keeps the MSRV honest and avoids an
/// `unwrap` on a path that must not panic.
fn pop_first<K: Ord + Copy, V>(map: &mut BTreeMap<K, V>) -> Option<(K, V)> {
    let key = *map.keys().next()?;
    map.remove_entry(&key)
}

impl<T: Transport, Tm: Timer> Expire for Inner<T, Tm> {
    fn expire(&self) -> Option<Instant> {
        self.run_due()
    }
}

impl<T: Transport, Tm: Timer> Drop for Inner<T, Tm> {
    fn drop(&mut self) {
        // Reached only when the `Pool` and every `Lease` are gone, so no entry
        // can have live holders. Anything still here is an upstream
        // subscription that would otherwise leak.
        let mut errors = Vec::new();
        {
            let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
            state.deadlines.clear();
            for (key, _) in state.entries.drain() {
                tear_down(&self.transport, key, &mut errors);
            }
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
/// Cloning a `Pool` is an `Arc` clone — every clone is the same pool. The
/// pool's internals outlive the last `Pool` handle for as long as any `Lease`
/// does, so a lease is never left pointing at nothing.
///
/// # Examples
///
/// ```
/// use std::sync::Mutex;
/// use std::time::Duration;
/// use sublease::{timer::ManualTimer, Pool, Transport};
///
/// #[derive(Default)]
/// struct Broker(Mutex<Vec<&'static str>>);
/// impl Transport for Broker {
///     type Key = &'static str;
///     type Error = std::convert::Infallible;
///     fn subscribe(&self, k: &&'static str) -> Result<(), Self::Error> {
///         self.0.lock().unwrap().push(*k);
///         Ok(())
///     }
///     fn unsubscribe(&self, k: &&'static str) -> Result<(), Self::Error> {
///         self.0.lock().unwrap().retain(|t| t != k);
///         Ok(())
///     }
/// }
///
/// let timer = ManualTimer::new();
/// let pool = Pool::builder(Broker::default())
///     .grace(Duration::from_millis(50))
///     .timer(timer.clone())
///     .build();
///
/// let a = pool.lease("sensors/temp")?;
/// let b = pool.lease("sensors/temp")?;   // same topic, no second SUBSCRIBE
/// assert_eq!(pool.ref_count(&"sensors/temp"), 2);
///
/// drop(a);                                // b still wants it
/// timer.advance(Duration::from_millis(100));
/// assert_eq!(*pool.transport().0.lock().unwrap(), ["sensors/temp"]);
///
/// drop(b);                                // now nobody does
/// timer.advance(Duration::from_millis(100));
/// assert!(pool.transport().0.lock().unwrap().is_empty());
/// # Ok::<(), std::convert::Infallible>(())
/// ```
pub struct Pool<T: Transport, Tm: Timer = ThreadTimer> {
    inner: Arc<Inner<T, Tm>>,
}

impl<T: Transport, Tm: Timer> Clone for Pool<T, Tm> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T: Transport> Pool<T, ThreadTimer> {
    /// Create a pool with [`DEFAULT_GRACE`], a fresh [`ThreadTimer`], and no
    /// error sink.
    ///
    /// Use [`Pool::builder`] to change any of those.
    pub fn new(transport: T) -> Self {
        Self::builder(transport).build()
    }

    /// Start configuring a pool.
    pub fn builder(transport: T) -> Builder<T, ThreadTimer> {
        Builder {
            transport,
            // Lazy so that `builder(..).timer(PollTimer)` never spawns the
            // default timer's thread just to throw it away.
            timer: TimerSource::Lazy(ThreadTimer::new),
            grace: DEFAULT_GRACE,
            sink: None,
        }
    }
}

impl<T: Transport, Tm: Timer> Pool<T, Tm> {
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
    pub fn lease(&self, key: T::Key) -> Result<Lease<T, Tm>, T::Error> {
        self.inner.acquire(&key)?;
        Ok(Lease::new(Arc::clone(&self.inner), key))
    }

    /// Number of live [`Lease`]s for `key`.
    ///
    /// Zero for an unknown key *and* for one whose teardown is pending; use
    /// [`is_subscribed`](Pool::is_subscribed) to tell those apart.
    pub fn ref_count(&self, key: &T::Key) -> usize {
        self.inner
            .lock()
            .entries
            .get(key)
            .map_or(0, |entry| entry.refs)
    }

    /// Whether the transport is currently subscribed to `key`.
    ///
    /// True during the grace period, when nobody holds a lease but the
    /// subscription is still live. `ref_count(k) > 0` always implies this.
    pub fn is_subscribed(&self, key: &T::Key) -> bool {
        self.inner.lock().entries.contains_key(key)
    }

    /// Whether `key` is subscribed but unheld, waiting out its grace period.
    pub fn is_pending_teardown(&self, key: &T::Key) -> bool {
        self.inner
            .lock()
            .entries
            .get(key)
            .is_some_and(|entry| entry.pending.is_some())
    }

    /// How many keys are subscribed upstream, including those pending teardown.
    pub fn len(&self) -> usize {
        self.inner.lock().entries.len()
    }

    /// Whether nothing is subscribed upstream.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The soonest a pending teardown could fire, in the [`Timer`]'s clock.
    pub fn next_deadline(&self) -> Option<Instant> {
        self.inner.lock().earliest()
    }

    /// Borrow the transport.
    pub fn transport(&self) -> &T {
        &self.inner.transport
    }

    /// The configured grace period.
    pub fn grace(&self) -> Duration {
        self.inner.grace
    }

    /// Commit every teardown whose deadline has passed, and report when the next
    /// one is due.
    ///
    /// Calling this is never *required* — the [`Timer`] does it — but it is
    /// always safe, and it is the entire mechanism when the timer is
    /// [`PollTimer`]. Drive it from your frame loop or reactor and use the
    /// returned [`Instant`] as your next timeout.
    ///
    /// [`Transport::unsubscribe`] runs on the calling thread.
    ///
    /// [`PollTimer`]: crate::timer::PollTimer
    /// [`Transport::unsubscribe`]: crate::Transport::unsubscribe
    pub fn poll_expired(&self) -> Option<Instant> {
        self.inner.run_due()
    }
}

impl<T: Transport, Tm: Timer> fmt::Debug for Pool<T, Tm> {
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
pub struct Builder<T: Transport, Tm: Timer> {
    transport: T,
    timer: TimerSource<Tm>,
    grace: Duration,
    sink: Option<ErrorSink<T::Key, T::Error>>,
}

/// Lets `build()` produce the default timer without imposing a `Default` bound
/// on every custom [`Timer`] — a timer that needs configuration should not have
/// to pretend it can be built from nothing.
enum TimerSource<Tm> {
    Given(Tm),
    Lazy(fn() -> Tm),
}

impl<Tm> TimerSource<Tm> {
    fn resolve(self) -> Tm {
        match self {
            TimerSource::Given(timer) => timer,
            TimerSource::Lazy(make) => make(),
        }
    }

    fn is_custom(&self) -> bool {
        matches!(self, TimerSource::Given(_))
    }
}

impl<T: Transport, Tm: Timer> Builder<T, Tm> {
    /// How long a key stays subscribed after its last lease is dropped.
    ///
    /// This is the debounce. Sized against your churn, not your network: it
    /// needs to outlast a caller that drops and immediately re-acquires (one
    /// UI frame, one event-loop turn), not to mask a slow unsubscribe.
    ///
    /// [`Duration::ZERO`] disables debouncing entirely: teardown happens
    /// synchronously inside [`Lease`]'s drop, and the [`Timer`] is never
    /// involved. That is the right setting for a pool whose leases are held for
    /// a long time, or for the fine level of a two-level stack where the coarse
    /// level already absorbs the churn.
    #[must_use]
    pub fn grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// Supply the wake-up source.
    ///
    /// Changes the pool's timer type. Defaults to a fresh [`ThreadTimer`].
    #[must_use]
    pub fn timer<Tm2: Timer>(self, timer: Tm2) -> Builder<T, Tm2> {
        Builder {
            transport: self.transport,
            timer: TimerSource::Given(timer),
            grace: self.grace,
            sink: self.sink,
        }
    }

    /// Where failed teardowns are reported.
    ///
    /// [`Transport::unsubscribe`] can fail from `Drop` or from a timer, where
    /// there is no `Result` to return and no caller to return it to. Without a
    /// sink those failures are silent, and a silently failed unsubscribe is a
    /// leaked upstream subscription.
    ///
    /// The sink runs outside the pool's lock, on whichever thread performed the
    /// teardown, and may re-enter the pool. It must not panic.
    ///
    /// [`crate::error_channel`] gives you one that forwards to an
    /// [`mpsc::Receiver`](std::sync::mpsc::Receiver).
    ///
    /// [`Transport::unsubscribe`]: crate::Transport::unsubscribe
    #[must_use]
    pub fn on_error<F>(mut self, sink: F) -> Self
    where
        F: Fn(TeardownError<T::Key, T::Error>) + Send + Sync + 'static,
    {
        self.sink = Some(Box::new(sink));
        self
    }

    /// Build the pool.
    pub fn build(self) -> Pool<T, Tm> {
        let Self {
            transport,
            timer,
            grace,
            sink,
        } = self;
        let timer = timer.resolve();

        let inner = Arc::new_cyclic(|weak: &std::sync::Weak<Inner<T, Tm>>| Inner {
            transport,
            timer,
            grace,
            sink,
            state: Mutex::new(State::new()),
            wake: Wake::new(weak.clone()),
        });

        Pool { inner }
    }
}

impl<T: Transport + fmt::Debug, Tm: Timer> fmt::Debug for Builder<T, Tm> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Builder")
            .field("transport", &self.transport)
            .field("custom_timer", &self.timer.is_custom())
            .field("grace", &self.grace)
            .field("on_error", &self.sink.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Deadlines are ordered by time first and only then by sequence number, so
    /// the map is a correct priority queue even when several teardowns are armed
    /// within one clock tick.
    #[test]
    fn deadlines_order_by_time_then_sequence() {
        let base = Instant::now();
        let mut map: BTreeMap<Deadline, &str> = BTreeMap::new();
        map.insert((base + Duration::from_millis(10), 7), "later");
        map.insert((base, 1), "first");
        map.insert((base, 0), "zeroth");

        assert_eq!(pop_first(&mut map).map(|(_, v)| v), Some("zeroth"));
        assert_eq!(pop_first(&mut map).map(|(_, v)| v), Some("first"));
        assert_eq!(pop_first(&mut map).map(|(_, v)| v), Some("later"));
        assert_eq!(pop_first(&mut map), None);
    }

    /// Two teardowns armed at the identical `Instant` must occupy two rows.
    /// Without the sequence number the second would silently overwrite the
    /// first, and one key would never be torn down.
    #[test]
    fn same_instant_deadlines_do_not_collide() {
        let at = Instant::now();
        let mut map: BTreeMap<Deadline, &str> = BTreeMap::new();
        map.insert((at, 0), "a");
        map.insert((at, 1), "b");
        assert_eq!(map.len(), 2);
    }

    #[test]
    fn earliest_is_none_when_nothing_is_armed() {
        let mut state: State<&str> = State::new();
        assert_eq!(state.earliest(), None);

        let at = Instant::now() + Duration::from_secs(1);
        state.deadlines.insert((at, 0), "k");
        assert_eq!(state.earliest(), Some(at));
    }

    /// The lazy default exists so `builder(..).timer(..)` never spawns the
    /// default timer's thread just to discard it.
    #[test]
    fn a_lazy_timer_source_is_not_resolved_until_build() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static MADE: AtomicUsize = AtomicUsize::new(0);

        fn make() -> PollTimerProbe {
            MADE.fetch_add(1, Ordering::SeqCst);
            PollTimerProbe
        }

        struct PollTimerProbe;
        impl Timer for PollTimerProbe {
            fn schedule(&self, _deadline: Instant, _wake: Wake) {}
        }

        let lazy = TimerSource::Lazy(make as fn() -> PollTimerProbe);
        assert!(!lazy.is_custom());
        assert_eq!(MADE.load(Ordering::SeqCst), 0, "not made yet");
        let _timer = lazy.resolve();
        assert_eq!(MADE.load(Ordering::SeqCst), 1);

        let given = TimerSource::Given(PollTimerProbe);
        assert!(given.is_custom());
        let _ = given.resolve();
        assert_eq!(
            MADE.load(Ordering::SeqCst),
            1,
            "Given never calls the factory"
        );
    }
}
