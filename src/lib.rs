//! Keyed, reference-counted subscription pool with RAII leases and
//! cancellable, debounced teardown.
//!
//! Many transports expose subscriptions at a **coarser granularity than your
//! application's interest**. UPnP/GENA gives you one subscription per
//! `(device, service)` when you care about one property. MQTT gives you one per
//! topic when three components each care about a different field in its
//! payload. The same shape shows up in WebSocket channel joins, Postgres
//! `LISTEN`, SSE, and `notify` directory watches.
//!
//! The obvious implementation — subscribe when a component mounts, unsubscribe
//! when it unmounts — has two bugs. This crate exists to prevent both.
//!
//! # Bug 1: sibling interference
//!
//! Component A unmounts and unsubscribes. Component B, which depended on the
//! same subscription, goes **silent**. Nothing errors; B just stops receiving
//! data, and the failure surfaces somewhere else entirely, much later.
//!
//! The fix is reference counting, but only if the counting is *structural*. A
//! [`Lease`] is a hold; the subscription lives while any lease does; releasing
//! is [`Drop`] and cannot be forgotten.
//!
//! ```
//! # use std::sync::{Arc, Mutex};
//! # use std::time::Duration;
//! # use sublease::{Pool, Transport};
//! # #[derive(Clone, Default)]
//! # struct Broker(Arc<Mutex<Vec<String>>>);
//! # impl Transport for Broker {
//! #     type Key = &'static str;
//! #     type Error = std::convert::Infallible;
//! #     fn subscribe(&self, k: &&'static str) -> Result<(), Self::Error> {
//! #         self.0.lock().unwrap().push(format!("SUBSCRIBE {k}")); Ok(())
//! #     }
//! #     fn unsubscribe(&self, k: &&'static str) -> Result<(), Self::Error> {
//! #         self.0.lock().unwrap().push(format!("UNSUBSCRIBE {k}")); Ok(())
//! #     }
//! # }
//! # let broker = Broker::default();
//! # let wire = || broker.0.lock().unwrap().clone();
//! # let pool = Pool::builder(broker.clone()).grace(Duration::ZERO).build();
//! let a = pool.lease("home/+/temperature")?;
//! let b = pool.lease("home/+/temperature")?;  // one SUBSCRIBE, two holders
//!
//! drop(a);                                    // A unmounts...
//! assert_eq!(wire(), ["SUBSCRIBE home/+/temperature"]);  // ...B is unaffected
//!
//! drop(b);                                    // now it goes
//! assert_eq!(wire().last().unwrap(), "UNSUBSCRIBE home/+/temperature");
//! # Ok::<(), std::convert::Infallible>(())
//! ```
//!
//! # Bug 2: churn
//!
//! An immediate-mode UI drops and re-acquires every handle it owns, every
//! frame. Naive refcounting turns that into a full network unsubscribe and
//! resubscribe **sixty times a second**, per widget.
//!
//! The fix is a grace period: when a key's refcount hits zero the teardown is
//! *armed*, not executed, and a lease arriving inside the window cancels it.
//! A per-frame drop/re-acquire cycle then costs two hash-map updates and no
//! network traffic at all.
//!
//! ```
//! # use std::sync::{Arc, Mutex};
//! # use std::time::Duration;
//! # use sublease::{ManualTimer, Pool, Transport};
//! # #[derive(Clone, Default)]
//! # struct Broker(Arc<Mutex<usize>>);
//! # impl Transport for Broker {
//! #     type Key = &'static str;
//! #     type Error = std::convert::Infallible;
//! #     fn subscribe(&self, _: &&'static str) -> Result<(), Self::Error> {
//! #         *self.0.lock().unwrap() += 1; Ok(())
//! #     }
//! #     fn unsubscribe(&self, _: &&'static str) -> Result<(), Self::Error> { Ok(()) }
//! # }
//! # let broker = Broker::default();
//! let timer = ManualTimer::new();
//! let pool = Pool::builder(broker.clone())
//!     .grace(Duration::from_millis(50))
//!     .timer(timer.clone())
//!     .build();
//!
//! for _frame in 0..60 {
//!     let handle = pool.lease("home/+/temperature")?;   // drops at end of scope
//!     timer.advance(Duration::from_millis(16));         // ~60fps
//!     drop(handle);
//! }
//!
//! assert_eq!(*broker.0.lock().unwrap(), 1, "one SUBSCRIBE for 60 frames");
//! # Ok::<(), std::convert::Infallible>(())
//! ```
//!
//! # Getting started
//!
//! Implement [`Transport`] for your upstream, build a [`Pool`], hand out
//! [`Lease`]s.
//!
//! ```
//! use std::time::Duration;
//! use sublease::{Pool, Transport};
//!
//! struct Mqtt { /* your client */ }
//!
//! impl Transport for Mqtt {
//!     type Key = String;
//!     type Error = std::io::Error;
//!
//!     fn subscribe(&self, topic: &String) -> Result<(), Self::Error> {
//!         // send SUBSCRIBE ...
//!         # let _ = topic;
//!         Ok(())
//!     }
//!     fn unsubscribe(&self, topic: &String) -> Result<(), Self::Error> {
//!         // send UNSUBSCRIBE ...
//!         # let _ = topic;
//!         Ok(())
//!     }
//! }
//!
//! let pool = Pool::builder(Mqtt {})
//!     .grace(Duration::from_millis(250))
//!     .on_error(|e| eprintln!("leaked subscription: {e}"))
//!     .build();
//!
//! let lease = pool.lease("home/+/temperature".to_owned())?;
//! // ... hold it for as long as you want the data ...
//! drop(lease);
//! # Ok::<(), std::io::Error>(())
//! ```
//!
//! # Design in one paragraph
//!
//! The pool keeps a `HashMap<Key, Entry>` whose membership *is* the statement
//! "this key is subscribed upstream", plus a single `BTreeMap` of armed
//! teardown deadlines. Both are behind one mutex, and every transition —
//! acquire, release, arm, cancel, commit — happens inside it, including the
//! [`Transport`] call itself. There is no task, thread, or allocation per
//! pending teardown; the timer is only a wake-up source that is told the
//! earliest deadline.
//!
//! That structure is what makes the cancel-versus-expiry race a non-event:
//! cancellation removes a row from the deadline map, commitment pops the same
//! row, and both hold the same lock — so exactly one can win.
//!
//! # Guarantees
//!
//! - `#![forbid(unsafe_code)]`.
//! - [`Transport::subscribe`] is called exactly once per `0 -> 1` transition
//!   and never for a key the pool believes is already subscribed;
//!   `unsubscribe` never for one it believes is not.
//! - [`Transport::unsubscribe`] runs under the lock [`Pool::lease`] takes, so
//!   a lease racing a teardown waits for the whole `unsubscribe` to return
//!   before its own `subscribe` starts.
//! - [`Lease`]'s drop never panics (unless a [`ManualTimer`] is misused across
//!   two pools), and never blocks on a lock held across network I/O unless
//!   your own transport does.
//! - Once the pool and every lease are gone, everything still subscribed is
//!   torn down, inline on the thread that dropped the last of them (or, if
//!   the timer thread is mid-teardown, on that thread); nothing leaks. A last
//!   drop on any other thread also waits for the timer thread to exit. Only then
//!   is the transport dropped, so its `Drop` means "no more calls".
//!
//! Every one of those is a statement about the pool's own bookkeeping, and the
//! pool and the upstream can diverge in one place: **a failed `unsubscribe`**.
//! The pool drops the entry regardless of the result, because there is nothing
//! useful it can do with a key it cannot tear down — retrying forever would
//! pin it, and keeping it would refuse future leases. So after a teardown
//! fails, the upstream may still hold a subscription the pool has forgotten,
//! and the next lease will issue a fresh `subscribe` for it. On a
//! non-idempotent upstream — GENA, MQTT — that is a second registration
//! nothing will ever tear down. The [`on_error`](Builder::on_error) sink exists
//! so you can reconcile.

// Also declared in `[lints]` so `cargo clippy` and a vendored copy of this file
// agree. The guarantee in the docs above should not depend on the manifest.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod error;
mod lease;
mod pool;
mod timer;
mod transport;

pub use error::TeardownError;
pub use lease::Lease;
pub use pool::{Builder, Pool};
pub use timer::ManualTimer;
pub use transport::Transport;
