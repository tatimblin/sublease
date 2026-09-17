//! Keyed, reference-counted subscription pool with RAII leases and
//! cancellable, debounced teardown.
//!
//! Many transports expose subscriptions at a **coarser granularity than your
//! application's interest**. UPnP/GENA gives you one subscription per
//! `(device, service)` when you care about one property. MQTT gives you one per
//! topic when three components each care about a different field in its
//! payload. The same shape shows up in WebSocket and Phoenix channel joins,
//! Postgres `LISTEN`, SSE, gRPC server-streams, and `notify` directory watches.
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
//! # use std::sync::Mutex;
//! # use sublease::{Pool, Transport};
//! # #[derive(Default)]
//! # struct Broker(Mutex<Vec<&'static str>>);
//! # impl Transport for Broker {
//! #     type Key = &'static str;
//! #     type Error = std::convert::Infallible;
//! #     fn subscribe(&self, k: &&'static str) -> Result<(), Self::Error> {
//! #         self.0.lock().unwrap().push(*k); Ok(())
//! #     }
//! #     fn unsubscribe(&self, k: &&'static str) -> Result<(), Self::Error> {
//! #         self.0.lock().unwrap().retain(|t| t != k); Ok(())
//! #     }
//! # }
//! # let pool = Pool::builder(Broker::default()).grace(std::time::Duration::ZERO).build();
//! let a = pool.lease("home/+/temperature")?;
//! let b = pool.lease("home/+/temperature")?;   // one SUBSCRIBE, two holders
//!
//! drop(a);                                     // A unmounts...
//! assert!(pool.is_subscribed(&"home/+/temperature"));  // ...B is unaffected
//!
//! drop(b);
//! assert!(!pool.is_subscribed(&"home/+/temperature")); // now it goes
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
//! # use std::sync::Mutex;
//! # use std::time::Duration;
//! # use sublease::{timer::ManualTimer, Pool, Transport};
//! # #[derive(Default)]
//! # struct Broker(Mutex<usize>);
//! # impl Transport for Broker {
//! #     type Key = &'static str;
//! #     type Error = std::convert::Infallible;
//! #     fn subscribe(&self, _: &&'static str) -> Result<(), Self::Error> {
//! #         *self.0.lock().unwrap() += 1; Ok(())
//! #     }
//! #     fn unsubscribe(&self, _: &&'static str) -> Result<(), Self::Error> { Ok(()) }
//! # }
//! let timer = ManualTimer::new();
//! let pool = Pool::builder(Broker::default())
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
//! assert_eq!(*pool.transport().0.lock().unwrap(), 1, "one SUBSCRIBE for 60 frames");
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
//!     .on_error(|e| eprintln!("leaked subscription: {}", e.key))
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
//! pending teardown; a [`Timer`] is only a wake-up source that is told the
//! earliest deadline. Waking it early or spuriously is harmless by
//! construction.
//!
//! That structure is what makes the cancel-versus-expiry race a non-event:
//! cancellation removes a row from the deadline map, commitment pops the same
//! row, and both hold the same lock — so exactly one can win, and the loser
//! observes a state where its own work is already impossible. See
//! [`Pool::lease`] and `PLAN.md` in the repository.
//!
//! # Time
//!
//! By default a [`ThreadTimer`] runs one dedicated OS thread, however many
//! pools and pending teardowns exist. Alternatives:
//!
//! - [`PollTimer`] — no thread at all; you call [`Pool::poll_expired`] from a
//!   loop you already have.
//! - [`TokioTimer`](timer::TokioTimer) — one task instead of a thread
//!   (`tokio` feature). Read its docs first: it runs `unsubscribe` on the
//!   runtime.
//! - [`ManualTimer`] — a virtual clock for tests that must not sleep.
//!
//! # Not a connection pool
//!
//! `bb8`, `deadpool` and `r2d2` manage *interchangeable* resources and hand out
//! *exclusive* access to one of N. This manages *keyed, non-interchangeable*
//! resources and hands out *shared* access to the one you asked for. "Give me
//! any connection" versus "give me the subscription for this topic, and keep it
//! alive while anyone still wants it". If you want a database connection, use
//! `deadpool`.
//!
//! # Why a timer, and not an owned handle
//!
//! Rust's usual answer to "keep the upstream alive past zero consumers" is
//! ownership — `async_broadcast::InactiveReceiver`, `futures::WeakShared`,
//! `flume::WeakSender`. If that fits, use it instead of this crate. It stops
//! fitting when the gap has no lexical scope (a handle is unbounded, so
//! something must know when to drop it) or when the key set is dynamic (a
//! handle keeps *one* upstream alive; the map and the per-key counting are
//! still yours). See the README for the longer argument.
//!
//! # Guarantees
//!
//! - `#![forbid(unsafe_code)]`.
//! - [`Transport::subscribe`] is called exactly once per `0 -> 1` transition
//!   and never for a key the pool believes is already subscribed;
//!   `unsubscribe` never for one it believes is not.
//! - `ref_count(k) > 0` implies the pool has subscribed to `k` and not torn it
//!   down.
//!
//! Every one of those is a statement about the pool's own bookkeeping, and the
//! two views can only diverge in one place: **a failed `unsubscribe`**. The
//! pool drops the entry regardless of the result, because there is nothing
//! useful it can do with a key it cannot tear down — retrying forever would
//! pin it, and keeping it would refuse future leases. So after a teardown
//! returns `Err`, the upstream may still hold a subscription the pool has
//! forgotten, and the next lease will issue a fresh `subscribe` for it. On a
//! non-idempotent upstream — GENA, MQTT — that is a second registration
//! nothing will ever tear down. The error sink exists so you can reconcile;
//! `cargo run --example transport_failures` walks the whole sequence.
//! - [`Lease`]'s drop never panics and never blocks on a lock held across
//!   network I/O unless your own transport does.
//! - Dropping the pool tears down everything still subscribed; nothing leaks.

#![doc(html_root_url = "https://docs.rs/sublease/0.1.0")]
// Also declared in `[lints]` so `cargo clippy` and a vendored copy of this file
// agree. The guarantee in the docs above should not depend on the manifest.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod error;
mod lease;
mod pool;
pub mod timer;
mod transport;

pub use error::{error_channel, ErrorSink, TeardownError};
pub use lease::Lease;
pub use pool::{Builder, Pool, DEFAULT_GRACE};
pub use timer::{ManualTimer, PollTimer, ThreadTimer, Timer, Wake};
pub use transport::Transport;
