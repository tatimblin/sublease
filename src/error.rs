//! Reporting for failures that happen where there is no caller to return to.
//!
//! [`Transport::unsubscribe`] can fail, and a failed unsubscribe leaks an
//! upstream subscription — exactly the bug class this crate exists to prevent.
//! But teardown happens from `Drop` or from a timer, long after the releasing
//! caller has moved on, so there is no `Result` to return. The failure is
//! instead pushed to an **error sink** installed on the pool.
//!
//! [`Transport::unsubscribe`]: crate::Transport::unsubscribe

use std::error::Error;
use std::fmt;
use std::sync::mpsc::{self, Receiver};
use std::sync::{Mutex, PoisonError};

/// A teardown that failed, and the key it failed for.
///
/// Produced when [`Transport::unsubscribe`] returns `Err` or panics during a
/// debounced teardown, an immediate (`grace == 0`) teardown, or the pool's own
/// drop.
///
/// [`Transport::unsubscribe`]: crate::Transport::unsubscribe
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TeardownError<K, E> {
    /// The key whose subscription could not be torn down. Its upstream
    /// subscription should be assumed to still exist.
    pub key: K,
    /// The error the transport reported, or `None` if `unsubscribe` panicked.
    /// The panic itself has already gone to the panic hook.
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

/// Where teardown failures go.
///
/// Installed with [`Builder::on_error`]. Any `Fn(TeardownError<..>) + Send +
/// Sync + 'static` works; this alias exists so [`error_channel`] has something
/// to name, and because `Box<dyn Fn(..)>` itself implements `Fn`, a value of
/// this type can be handed straight to [`Builder::on_error`].
///
/// The sink is invoked **outside** the pool's lock, on whichever thread
/// performed the teardown. It may therefore do anything, including take a new
/// lease. It must not panic.
///
/// [`Builder::on_error`]: crate::Builder::on_error
pub type ErrorSink<K, E> = Box<dyn Fn(TeardownError<K, E>) + Send + Sync + 'static>;

/// A ready-made sink that forwards teardown failures to an [`mpsc::Receiver`].
///
/// The common shapes — "collect these in a test", "drain these in my event
/// loop" — both want a channel, and writing the `Mutex<Sender<_>>` dance by
/// hand every time is noise.
///
/// The receiver is independent of the pool: dropping it does not disturb
/// teardown, sends to a dropped receiver are discarded.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use sublease::{error_channel, Pool, Transport};
///
/// struct Flaky;
/// impl Transport for Flaky {
///     type Key = &'static str;
///     type Error = &'static str;
///     fn subscribe(&self, _key: &Self::Key) -> Result<(), Self::Error> { Ok(()) }
///     fn unsubscribe(&self, _key: &Self::Key) -> Result<(), Self::Error> { Err("socket closed") }
/// }
///
/// let (sink, errors) = error_channel();
/// let pool = Pool::builder(Flaky)
///     .grace(Duration::ZERO)      // tear down inline, no timer involved
///     .on_error(sink)
///     .build();
///
/// drop(pool.lease("sensors/temp")?);
///
/// let reported = errors.try_recv().expect("the failed teardown must be reported");
/// assert_eq!(reported.key, "sensors/temp");
/// assert_eq!(reported.error, Some("socket closed"));
/// # Ok::<(), &'static str>(())
/// ```
pub fn error_channel<K, E>() -> (ErrorSink<K, E>, Receiver<TeardownError<K, E>>)
where
    K: Send + 'static,
    E: Send + 'static,
{
    let (tx, rx) = mpsc::channel();
    // `Sender` only became `Sync` in Rust 1.72; the `Mutex` keeps this working
    // at any MSRV and costs nothing on a path that only runs when something has
    // already gone wrong.
    let tx = Mutex::new(tx);
    let sink: ErrorSink<K, E> = Box::new(move |err| {
        let guard = tx.lock().unwrap_or_else(PoisonError::into_inner);
        // A hung-up receiver is not an error: the caller stopped caring.
        let _ = guard.send(err);
    });
    (sink, rx)
}
