# sublease

**Keyed, reference-counted subscription pool with RAII leases and cancellable,
debounced teardown.**

[![CI](https://github.com/tatimblin/sublease/actions/workflows/ci.yml/badge.svg)](https://github.com/tatimblin/sublease/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue)](#license)

A *sublease* is a lease carved out of a lease someone else holds. That is the
data model: the pool holds the head lease on one upstream subscription, and
hands out subleases to everything that wants it. The upstream subscription ends
when the last sublease does — and not a moment sooner.

```toml
[dependencies]
sublease = "0.1"
```

---

## The problem

Many transports expose subscriptions at a **coarser granularity than your
application's interest**:

| Transport | Subscription unit | What the app actually wants |
|---|---|---|
| UPnP / GENA | one per `(device, service)` | one property |
| MQTT | one per topic | one field in the payload |
| WebSocket / Phoenix | one channel join | one component's slice |
| Postgres `LISTEN` | one channel | one row's changes |
| `notify` | one directory watch | one file |
| SSE, gRPC server-streams | one stream | one event type |

The obvious implementation — subscribe on mount, unsubscribe on unmount — has
two bugs.

### Bug 1: sibling interference

Component A unmounts and unsubscribes. Component B, which depended on the same
subscription, **goes silent**. Nothing errors. B just stops receiving data, and
you find out about it somewhere else entirely, much later.

### Bug 2: churn

An immediate-mode UI drops and re-acquires every handle it owns, **every
frame**. Naive refcounting turns that into a full network unsubscribe and
resubscribe sixty times a second, per widget.

Fixing one naively breaks the other. Fixing both means reference counting plus a
grace period, and then the interesting part: a lease arriving during the grace
period must cancel the pending teardown, and a timer firing must not tear down a
key that just regained a lease. Getting *that* wrong reintroduces bug 1 in its
nastiest form — a caller holding a live lease with no subscription behind it.

## What this does

- **Reference counts** upstream subscriptions, keyed. `subscribe` on `0 -> 1`,
  and never again until a real teardown.
- **Debounces teardown.** The last release *arms* a timer; a new lease inside
  the window cancels it.
- **RAII.** A `Lease` is the subscription. There is no `release()` to forget.
  `Lease` is `Clone`, and each clone is its own hold.
- **One timer**, not one per pending teardown. A single sorted deadline map
  owned by the pool; the timer is only a wake-up source.
- **Runtime-agnostic.** No required dependencies, no executor. Tokio is an
  optional feature that supplies one alternative timer.
- **No `unsafe`** — `#![forbid(unsafe_code)]`.

## Example

```rust
use std::time::Duration;
use sublease::{error_channel, Pool, Transport};

struct Mqtt { /* your client */ }

impl Transport for Mqtt {
    type Key = String;
    type Error = std::io::Error;

    fn subscribe(&self, topic: &String) -> Result<(), Self::Error> {
        // send SUBSCRIBE
        Ok(())
    }

    fn unsubscribe(&self, topic: &String) -> Result<(), Self::Error> {
        // send UNSUBSCRIBE
        Ok(())
    }
}

// A failed unsubscribe leaks a subscription, and it happens in `Drop` where
// there is no `Result` to return. So it goes to a sink instead.
let (sink, leaks) = error_channel();

let pool = Pool::builder(Mqtt {})
    .grace(Duration::from_millis(250))
    .on_error(sink)
    .build();

let topic = "home/+/temperature".to_owned();

let dial  = pool.lease(topic.clone())?;   // SUBSCRIBE goes out
let graph = pool.lease(topic.clone())?;   // no second SUBSCRIBE

drop(dial);                                // the graph still wants it
assert!(pool.is_subscribed(&topic));

drop(graph);                               // nobody does now
assert!(pool.is_pending_teardown(&topic)); // ...but not yet

// If nothing takes a lease within 250ms, UNSUBSCRIBE goes out.
// Anything that failed to tear down shows up on `leaks`.
```

Two runnable examples ship with the crate:

```sh
cargo run --example mqtt_fanout   # sibling interference and 60fps churn
cargo run --example two_level     # a pool whose transport leases from another pool
```

## Choosing a timer

The pool owns the deadline queue. A `Timer` only needs to wake it up.

| Timer | Needs | Use it when |
|---|---|---|
| `ThreadTimer` *(default)* | one OS thread, total | almost always — async or not |
| `PollTimer` | nothing | you already have a loop that ticks; call `pool.poll_expired()` |
| `TokioTimer` | a Tokio runtime (`tokio` feature) | your `unsubscribe` is genuinely non-blocking |
| `ManualTimer` | nothing | tests — a virtual clock, so nothing sleeps |

The default is a *dedicated* thread rather than the caller's runtime on purpose.
Teardown runs `Transport::unsubscribe` on whatever thread drives the timer; if
that thread is shared with an executor, a blocking transport takes the executor
down with it and teardown timing becomes hostage to transport health. The sicker
the transport, the longer subscriptions leak. A dedicated thread contains that.

## Testing the race, without sleeping

Sleep-based tests of a debounced teardown are flaky by construction — the thing
under test is a deadline, and the test's only lever is a race against it.
`ManualTimer` separates *the clock moving* from *the teardown running*, which is
exactly the distinction the race turns on:

```rust
let timer = ManualTimer::new();
let pool = Pool::builder(transport).grace(GRACE).timer(timer.clone()).build();

drop(pool.lease(key)?);                             // arms a teardown
timer.advance_silently(GRACE * 2);                  // deadline passes...
let kept = pool.lease(key)?;                        // ...but we get there first
timer.fire_due();                                   // the wake runs, and does nothing

assert_eq!(transport.log(), [Subscribe(key)]);      // one call, ever
```

The mirror case — `fire_due()` before the re-lease — asserts `[Subscribe,
Unsubscribe, Subscribe]`. Both are single-threaded and cannot flake. See
`tests/race.rs`.

## Design

One `HashMap<Key, Entry>` whose **membership is the statement "this key is
subscribed upstream"**, plus one `BTreeMap` of armed deadlines. Both live behind
a single mutex, and every transition — acquire, release, arm, cancel, commit —
happens inside it, including the `Transport` call itself.

That is what makes the cancel-versus-expiry race a non-event. Cancelling removes
a row from the deadline map; committing pops the same row; both hold the same
lock. Exactly one can win, and the loser observes a state in which its own work
is already impossible. There is no separate "cancelled" flag that could disagree
with "still subscribed", because they are the same fact.

The tradeoff is that `Transport::subscribe` and `unsubscribe` are called with
the lock held, so a transport that blocks on I/O stalls leases for unrelated
keys. Keep them cheap — enqueue onto your own worker channel and return.

Full reasoning, including the two bugs a status-flag implementation produces, is
in [`PLAN.md`](PLAN.md).

## Prior art

None of these is wrong. Each solves a neighbouring problem, and several are the
better answer for theirs.

- **RxJS `share({ resetOnRefCountZero })`** — the closest prior art anywhere,
  and RxJS 7 has the grace period too (`resetOnRefCountZero` accepts a factory
  returning a timer observable). The difference is arity: one `share()` guards
  **one** shared source. `sublease` manages a **dynamic keyed set**, where the
  lease key and the upstream subscription key may have different granularity.
  Modelling that in Rx means a `Map<Key, Observable>` plus the lifecycle code
  around it — which is this crate.
- **[`rxrust`](https://crates.io/crates/rxrust)** — the Rust Rx port. Has
  `share`/`ref_count` in the same 1:1 shape, without a timed reset. Same arity
  gap. If you want the whole reactive programming model, take rxrust; this crate
  is one operator's worth of it, generalised.
- **[`bb8`](https://crates.io/crates/bb8),
  [`deadpool`](https://crates.io/crates/deadpool),
  [`r2d2`](https://crates.io/crates/r2d2),
  [`lease`](https://crates.io/crates/lease)** — connection and object pools.
  Superficially similar: RAII checkout guards, `idle_timeout`. Fundamentally
  different: they manage *interchangeable* resources and hand out **exclusive**
  access to one of N. This manages *keyed, non-interchangeable* resources and
  hands out **shared** access to the one you asked for. "Give me any connection"
  versus "give me the subscription for `home/+/temperature`, and keep it alive
  while anyone still wants it". If you need a database connection, use
  `deadpool`; it is excellent and this is not a substitute.
- **[`tokio::sync::watch`](https://docs.rs/tokio/latest/tokio/sync/watch/)** —
  fans one producer's values out to many consumers, and exposes the receiver
  count. It does not manage the producer's lifecycle, is not keyed, and has no
  grace period. It composes *with* this crate rather than against it: `watch`
  for the data, `sublease` for deciding whether the upstream feeding it should
  exist at all.
- **[`arc-swap`](https://crates.io/crates/arc-swap)** — lock-free shared-pointer
  swapping. Orthogonal, and great at what it does; it is about the value a
  subscription produces, not about whether to subscribe.
- **[`moka`](https://crates.io/crates/moka),
  [`dashmap`](https://crates.io/crates/dashmap)** — keyed maps, and `moka` has
  TTL eviction that looks like a grace period. It is not: TTL is time since
  insert or access, not time since the last holder let go, and neither has RAII
  leases or refcount-driven lifecycle. `moka` is the right answer for a cache.
  This is not a cache.
- **`Arc` itself** — the honest baseline. If your key set is static and teardown
  can be immediate, `Arc<Subscription>` plus `Drop` is enough, and you should use
  it. This crate earns its keep when the key set is dynamic, teardown is
  expensive enough to want debouncing, or lease granularity is finer than
  subscription granularity.

## Two-level granularity

When the lease key really is finer than the subscription key — per-property
interest over a per-service subscription — the answer is a **pool whose
transport leases from another pool**:

```rust
impl Transport for Interest {
    type Key = (Device, Property);
    type Error = NetError;

    fn subscribe(&self, key: &Self::Key) -> Result<(), NetError> {
        let lease = self.services.lease((key.0, service_for(key.1)))?;
        self.held.lock().unwrap().insert(*key, lease);
        Ok(())
    }

    fn unsubscribe(&self, key: &Self::Key) -> Result<(), NetError> {
        self.held.lock().unwrap().remove(key);   // dropping the lease is the release
        Ok(())
    }
}
```

The coarse refcount is then driven by individually-released fine leases, so
nothing is ever cleared in bulk and no second bookkeeping field is needed. Grace
periods compose too: `Duration::ZERO` at the cheap level, a real one at the
level where the network is. See `examples/two_level.rs` and
`tests/two_level.rs`.

## MSRV

Rust **1.80**, verified in CI. Raising it is a minor-version change.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in the work by you, as defined in the Apache-2.0 license, shall be
dual licensed as above, without any additional terms or conditions.
