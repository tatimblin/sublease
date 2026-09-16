//! The RAII hold handed out by [`Pool::lease`].
//!
//! [`Pool::lease`]: crate::Pool::lease

use std::fmt;
use std::sync::Arc;

use crate::pool::Inner;
use crate::timer::Timer;
use crate::transport::Transport;

/// One hold on one key's upstream subscription.
///
/// Exists to be held. While any `Lease` for a key is alive, that key stays
/// subscribed; when the last one drops, the grace period starts.
///
/// # Cloning is taking another hold
///
/// `Lease` is [`Clone`], and each clone is an independent hold released by its
/// own drop. This is what makes the crate safe to hand around: a component that
/// clones a lease into a worker thread cannot accidentally shorten the
/// subscription's life, and a component that drops its clone cannot silence a
/// sibling that still holds one. Reaching for `Arc<Lease>` is a sign something
/// has gone wrong.
///
/// # Dropping
///
/// Drop is the entire release API — there is no `release()` to forget to call,
/// which is the point. Drop never panics and never blocks on the network: with
/// a non-zero grace it does a hash-map update and at most one
/// [`Timer::schedule`] call; with [`Duration::ZERO`] it calls
/// [`Transport::unsubscribe`] inline.
///
/// Over-releasing is impossible, but a `Lease` that outlives its pool handle is
/// fine: the pool's state is kept alive by the leases themselves.
///
/// [`Timer::schedule`]: crate::Timer::schedule
/// [`Transport::unsubscribe`]: crate::Transport::unsubscribe
/// [`Duration::ZERO`]: std::time::Duration::ZERO
#[must_use = "a Lease is the subscription; dropping it immediately starts the grace period"]
pub struct Lease<T: Transport, Tm: Timer> {
    inner: Arc<Inner<T, Tm>>,
    key: T::Key,
}

impl<T: Transport, Tm: Timer> Lease<T, Tm> {
    pub(crate) fn new(inner: Arc<Inner<T, Tm>>, key: T::Key) -> Self {
        Self { inner, key }
    }

    /// The key this lease holds.
    pub fn key(&self) -> &T::Key {
        &self.key
    }
}

impl<T: Transport, Tm: Timer> Clone for Lease<T, Tm> {
    fn clone(&self) -> Self {
        // Infallible: holding `self` proves the key's refcount is at least one,
        // so the entry exists and no `subscribe` is needed or possible.
        self.inner.retain_hold(&self.key);
        Self {
            inner: Arc::clone(&self.inner),
            key: self.key.clone(),
        }
    }
}

impl<T: Transport, Tm: Timer> Drop for Lease<T, Tm> {
    fn drop(&mut self) {
        self.inner.release_hold(&self.key);
    }
}

impl<T: Transport, Tm: Timer> fmt::Debug for Lease<T, Tm>
where
    T::Key: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lease")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}
