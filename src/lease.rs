//! The RAII hold handed out by [`Pool::lease`].
//!
//! [`Pool::lease`]: crate::Pool::lease

use std::fmt;
use std::sync::Arc;

use crate::pool::Inner;
use crate::transport::Transport;

/// One hold on one key's upstream subscription.
///
/// Exists to be held. While any `Lease` for a key is alive, that key stays
/// subscribed; when the last one drops, the grace period starts. A second hold
/// on the same key is another [`Pool::lease`] call, which never reaches the
/// transport while the key is subscribed.
///
/// # Dropping
///
/// Drop is the entire release API — there is no `release()` to forget to call,
/// which is the point. With a non-zero grace, drop does a hash-map update and
/// at most one timer call; with [`Duration::ZERO`] it calls
/// [`Transport::unsubscribe`] inline. It never panics, unless a
/// [`ManualTimer`] is misused across two pools.
///
/// A `Lease` that outlives its [`Pool`] is fine: the pool's state is kept alive
/// by the leases themselves. But if it is the last one, its drop is the pool's
/// final teardown: every key still subscribed is unsubscribed inline, and the
/// drop waits for the timer thread to exit. (If the timer thread is itself
/// mid-teardown, it does the final teardown instead; see [`Pool`].)
///
/// [`Pool`]: crate::Pool
/// [`Pool::lease`]: crate::Pool::lease
/// [`Transport::unsubscribe`]: crate::Transport::unsubscribe
/// [`Duration::ZERO`]: std::time::Duration::ZERO
/// [`ManualTimer`]: crate::ManualTimer
#[must_use = "a Lease is the subscription; dropping it immediately starts the grace period"]
pub struct Lease<T: Transport> {
    inner: Arc<Inner<T>>,
    key: T::Key,
}

impl<T: Transport> Lease<T> {
    pub(crate) fn new(inner: Arc<Inner<T>>, key: T::Key) -> Self {
        Self { inner, key }
    }
}

impl<T: Transport> Drop for Lease<T> {
    fn drop(&mut self) {
        self.inner.release(&self.key);
    }
}

impl<T: Transport> fmt::Debug for Lease<T>
where
    T::Key: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lease")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}
