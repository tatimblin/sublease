//! Reporting for failures that happen where there is no caller to return to.

use std::error::Error;
use std::fmt;

/// A teardown that failed, and the key it failed for.
///
/// [`Transport::unsubscribe`] runs from `Drop` or from a timer, long after the
/// releasing caller has moved on, so there is no `Result` to return its failure
/// in. It goes to the pool's [`on_error`] sink instead, as one of these. That
/// covers an `Err` or a panic during a debounced teardown, an immediate
/// (zero-grace) teardown, or the pool's own drop.
///
/// [`Transport::unsubscribe`]: crate::Transport::unsubscribe
/// [`on_error`]: crate::Builder::on_error
#[derive(Debug)]
#[non_exhaustive]
pub struct TeardownError<K, E> {
    /// The key whose subscription could not be torn down. Its upstream
    /// subscription should be assumed to still exist.
    pub key: K,
    /// The error the transport reported, or `None` if `unsubscribe` panicked
    /// partway, in which case the upstream state is unknown. The panic itself
    /// has already gone to the panic hook.
    pub error: Option<E>,
}

impl<K: fmt::Debug, E: fmt::Display> fmt::Display for TeardownError<K, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.error {
            Some(error) => write!(f, "failed to unsubscribe {:?}: {error}", self.key),
            None => write!(f, "unsubscribe panicked for {:?}", self.key),
        }
    }
}

impl<K: fmt::Debug, E: Error + 'static> Error for TeardownError<K, E> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.error
            .as_ref()
            .map(|error| error as &(dyn Error + 'static))
    }
}
