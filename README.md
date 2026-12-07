# sublease

Keyed, reference-counted subscription pool with RAII leases and cancellable,
debounced teardown.

[![CI](https://github.com/tatimblin/sublease/actions/workflows/ci.yml/badge.svg)](https://github.com/tatimblin/sublease/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue)](#msrv-and-license)

A *sublease* is a lease carved out of a lease someone else holds — the pool
holds the head lease on one upstream subscription and hands out subleases, and
the upstream ends when the last sublease does.

Reach for it when a transport subscribes at a coarser granularity than your
application's interest: one MQTT topic feeding three widgets, one Postgres
`LISTEN` channel, one `notify` directory watch. Unsubscribing on unmount then
has two failure modes — a sibling that still wanted the data goes silent, and an
immediate-mode UI resubscribes sixty times a second. Refcounting fixes the
first, a grace period fixes the second, and making them agree is the crate.

```toml
[dependencies]
sublease = "0.2"
```

## Example

```rust
use std::time::Duration;
use sublease::{Pool, Transport};

struct Mqtt { /* your client */ }

impl Transport for Mqtt {
    type Key = String;
    type Error = std::io::Error;
    fn subscribe(&self, topic: &String) -> Result<(), Self::Error> { /* SUBSCRIBE */ Ok(()) }
    fn unsubscribe(&self, topic: &String) -> Result<(), Self::Error> { /* UNSUBSCRIBE */ Ok(()) }
}

// `unsubscribe` runs from `Drop` or a timer, where there is no `Result` to
// return, so a failed teardown goes to a sink instead.
let pool = Pool::builder(Mqtt {})
    .grace(Duration::from_millis(250))
    .on_error(|e| eprintln!("leaked subscription: {e}"))
    .build();

let topic = "home/+/temperature".to_owned();
let dial  = pool.lease(topic.clone())?;      // SUBSCRIBE goes out
let graph = pool.lease(topic.clone())?;      // no second SUBSCRIBE

drop(dial);                                  // the graph still has it
drop(graph);                                 // nobody does — but not yet
```

UNSUBSCRIBE goes out 250ms later unless something leases the topic first. A
`Lease` *is* the subscription: there is no `release()` to forget. No required
dependencies, no executor, `#![forbid(unsafe_code)]`.

## Examples

Two runnable examples ship with the crate; each asserts what it claims, and CI
runs both on Linux, macOS and Windows.

```sh
cargo run --example listen_notify   # a real TCP socket, Postgres-shaped LISTEN/NOTIFY
cargo run --example two_level       # a pool whose transport leases from another pool
```

## Choosing a timer

The pool owns the deadline queue; a timer only wakes it up. Each pool needs its
own.

| Timer | Needs | Use it when |
|---|---|---|
| default (no `.timer(..)`) | one OS thread per pool | almost always — async or not |
| `TokioTimer` | a Tokio runtime (`tokio` feature) | your `unsubscribe` is genuinely non-blocking |
| `ManualTimer` | nothing | tests — a virtual clock, so nothing sleeps |

The default is a dedicated thread, not the caller's runtime: teardown runs
`Transport::unsubscribe` on whatever thread drives the timer, and a blocking
transport should not take an executor down with it.

## How it works

One `HashMap<Key, Entry>` whose membership *is* the claim "this key is
subscribed upstream", plus one `BTreeMap` of armed deadlines, both behind a
single mutex — including the `Transport` call itself. That makes the
cancel-versus-expiry race a non-event: cancelling removes a deadline row,
committing pops the same row, exactly one can win. The tradeoff is that
`subscribe` and `unsubscribe` hold the lock, so keep them cheap. `ManualTimer`
makes the race testable without sleeping (`tests/race.rs`). API docs on
[docs.rs](https://docs.rs/sublease), the design argument in
[`PLAN.md`](PLAN.md).

## Alternatives

- **An owned handle or plain `Arc`** — `async_broadcast::InactiveReceiver`,
  `flume::WeakSender`, `tokio::sync::broadcast::WeakSender`. Rust's usual answer
  to keeping an upstream alive past zero consumers, and the right one when it
  fits. It stops fitting when the gap has no lexical scope (a handle is
  unbounded, so *something* must know when to drop it) or when the key set is
  dynamic (a handle keeps one upstream alive; the map and the per-key counting
  are still yours).
- **RxJS `share({ resetOnRefCountZero })`** — the closest prior art anywhere,
  grace period included, but one `share()` guards one source.
  [`rxrust`](https://crates.io/crates/rxrust) has no `share()` at all: it was
  removed in the v1.0 rewrite, leaving `publish()` → `ref_count()`, which
  disconnects immediately at zero subscribers, and a timed variant is only
  [proposed](https://github.com/rxRust/rxRust/pull/287).
- **Connection pools** — `bb8`'s `idle_timeout`, `hyper_util`'s
  `pool_idle_timeout` and `moka`'s `time_to_idle` already make "hold an
  expensive thing open after nobody is using it" normal in Rust. Those manage
  *interchangeable* resources and hand out *exclusive* access to one of N; this
  manages *keyed* ones and hands out *shared* access to the one you asked for.
  For a database connection use `bb8` or `deadpool` — noting that `deadpool` has
  no idle-linger knob at all, its `Timeouts` being acquisition timeouts.
- **`tokio::sync::watch`, `arc-swap`, `moka`, `dashmap`** — about the value a
  subscription produces, not whether to subscribe. (`moka`'s TTL is time since
  insert or access, not since the last holder let go.)

## MSRV and license

Rust **1.80** for the core, built in CI; raising it is a minor-version change.
The `tokio` feature follows tokio's own MSRV. Licensed
under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in the work by you, as defined in the Apache-2.0 license, shall be
dual licensed as above, without any additional terms or conditions.
