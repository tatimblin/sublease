//! The upstream a [`Pool`] manages.
//!
//! [`Pool`]: crate::Pool

use std::hash::Hash;

/// The thing whose subscriptions are being reference-counted.
///
/// One implementation covers one upstream: an MQTT client, a UPnP/GENA event
/// subscriber, a Postgres `LISTEN` connection, a `notify` watcher. The pool
/// never looks at the data a subscription produces — only at whether the
/// subscription should exist.
///
/// # Contract
///
/// Implementations must satisfy three things. The pool guarantees the first two
/// hold from its side; the third is yours.
///
/// 1. **Strict alternation per key.** The pool calls `subscribe(k)` only when
///    `k` is not subscribed, and `unsubscribe(k)` only when it is. You will
///    never see two `subscribe` calls for a key without an intervening
///    `unsubscribe`. (This matters: GENA `SUBSCRIBE` and MQTT `SUBSCRIBE` are
///    not idempotent — a duplicate creates a second server-side subscription
///    that nothing will ever tear down.)
/// 2. **Serialized per pool.** Both methods are invoked while the pool's
///    internal lock is held, so calls never overlap for *any* key, and the
///    ordering of `subscribe`/`unsubscribe` can never invert.
/// 3. **Neither method may re-enter its own pool.** Re-entry deadlocks (the
///    lock is not reentrant), and dropping a [`Lease`] of the same pool inside
///    either method counts as re-entry. A panic in `subscribe` unwinds out of
///    [`Pool::lease`] and leaves no entry behind. A panic in `unsubscribe` is
///    caught and reported to the error sink as a failed teardown, with no
///    error value; the rest of the teardowns in that batch still run.
///    Catching needs unwinding: under `panic = "abort"` the panic aborts.
///
/// # Keep them cheap
///
/// Because the pool's lock is held across these calls, a `subscribe` that
/// blocks on network I/O stalls leases for *unrelated* keys. The intended
/// pattern — and what the implementation this crate was extracted from does —
/// is to enqueue onto your own worker channel and return immediately:
///
/// ```
/// # use std::sync::mpsc::Sender;
/// # use sublease::Transport;
/// enum Command { Subscribe(String), Unsubscribe(String) }
///
/// struct Queued(Sender<Command>);
///
/// impl Transport for Queued {
///     type Key = String;
///     type Error = std::sync::mpsc::SendError<Command>;
///
///     fn subscribe(&self, key: &String) -> Result<(), Self::Error> {
///         self.0.send(Command::Subscribe(key.clone()))
///     }
///     fn unsubscribe(&self, key: &String) -> Result<(), Self::Error> {
///         self.0.send(Command::Unsubscribe(key.clone()))
///     }
/// }
/// ```
///
/// With an enqueueing transport, [`Pool::lease`] only reports enqueue
/// failures. A `subscribe` that fails later, on your worker, is not retried
/// while the key stays leased, and its key still gets an `unsubscribe`, which
/// the upstream must tolerate.
///
/// # Per-key side state
///
/// To keep state alongside a subscription (registered watchers, say), write
/// it after [`Pool::lease`] returns and clear it inside `unsubscribe`.
/// Because `unsubscribe` runs under the lock `lease` takes, a lease that races
/// a teardown always writes after that teardown has cleared, never before.
/// Never hold a lock that `unsubscribe` takes across `lease()` or a `Lease`
/// drop: `lease()` waits for any `unsubscribe` in progress, and a `Lease` drop
/// can call one, so either deadlocks on it.
///
/// # Errors
///
/// A failing `subscribe` is returned straight to whoever called
/// [`Pool::lease`], and the pool rolls back completely — a retry is a clean
/// first attempt.
///
/// A failing `unsubscribe` has no caller to return to (it happens from `Drop`
/// or from a timer), so it is delivered to the pool's
/// [`on_error`](crate::Builder::on_error) sink instead.
///
/// [`Lease`]: crate::Lease
/// [`Pool::lease`]: crate::Pool::lease
pub trait Transport: Send + Sync + 'static {
    /// What identifies one upstream subscription.
    ///
    /// This is the *subscription's* granularity, which is often coarser than
    /// what consumers care about: `(device, service)` rather than one property,
    /// or one MQTT topic rather than one field within its payload. That gap is
    /// the whole reason this crate exists.
    type Key: Hash + Eq + Clone + Send + Sync + 'static;

    /// What can go wrong talking to the upstream.
    type Error: Send + 'static;

    /// Establish the upstream subscription for `key`.
    ///
    /// Called exactly once per `0 -> 1` refcount transition — never for a key
    /// the pool believes is already subscribed, including one whose teardown is
    /// merely pending.
    ///
    /// The one way that belief goes stale is a failed [`unsubscribe`]: the pool
    /// forgets the key, so a later lease calls this again for a subscription
    /// the upstream may still hold. If yours is not idempotent, reconcile from
    /// the error sink rather than assuming this is never called twice.
    ///
    /// [`unsubscribe`]: Transport::unsubscribe
    ///
    /// # Errors
    ///
    /// Returned verbatim from [`Pool::lease`]. No pool state is retained on
    /// failure.
    ///
    /// [`Pool::lease`]: crate::Pool::lease
    fn subscribe(&self, key: &Self::Key) -> Result<(), Self::Error>;

    /// Tear down the upstream subscription for `key`.
    ///
    /// Called at most once per `subscribe`: on the timer's thread once the
    /// grace period elapses with the refcount still at zero; inline in the last
    /// [`Lease`]'s drop if the grace is [`Duration::ZERO`]; or, grace ignored,
    /// once the [`Pool`] and every `Lease` are gone (see [`Pool`]).
    ///
    /// [`Lease`]: crate::Lease
    /// [`Pool`]: crate::Pool
    ///
    /// # Errors
    ///
    /// Delivered to the pool's error sink, since there is no caller. Returning
    /// `Err` means the upstream subscription should be assumed to still exist —
    /// but the pool drops its entry either way, so pool and upstream are now
    /// out of sync and only you can fix it. A later [`subscribe`] for the same
    /// key will follow, as a first subscribe rather than a repair.
    ///
    /// [`subscribe`]: Transport::subscribe
    ///
    /// [`Duration::ZERO`]: std::time::Duration::ZERO
    fn unsubscribe(&self, key: &Self::Key) -> Result<(), Self::Error>;
}
