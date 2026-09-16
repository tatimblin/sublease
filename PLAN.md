# sublease — design plan

A keyed, reference-counted subscription pool with RAII leases and cancellable,
debounced teardown.

Status: plan written before implementation. Phase 2 implements exactly this.

---

## 1. Name

`lease-pool` was the placeholder. Three candidates were checked against
crates.io (`GET https://crates.io/api/v1/crates/<name>`, plus a `?q=` search
for near-collisions).

| Candidate | Direct lookup | Verdict |
|---|---|---|
| `lease-pool` | HTTP 404 — available | **Rejected.** Available but collides *semantically*. [`lease`](https://crates.io/crates/lease) (118k downloads) is described as "Object pool that leases values and automatically returns them" — a classic object pool. `lease-pool` would read as a companion/fork of it and would place this crate in the `bb8`/`deadpool` mental bucket, which is the single most likely misreading of what it does. A name that has to be immediately disclaimed in the README is the wrong name. |
| `subscription-pool` | HTTP 404 — available | Accurate and searchable. Nearest neighbour is `subscription-proxy-pool` (41 downloads, HTTP/SOCKS proxy pools) — unrelated, no real confusion. Downside: `...-pool` again invites the object-pool reading, and "subscription" over-narrows — the same machinery works for file watches, `LISTEN`, and directory watchers. |
| `keyed-lease` | HTTP 404 — available | No collisions at all (`leasy`, a distributed-lease crate, is the nearest and is a different domain). Precise but inert: says nothing about refcounting or the grace period, and reads like a primitive rather than a pool. |
| `sublease` | HTTP 404 — available; `?q=sublease` returns **zero** results | **Recommended.** |

### Recommendation: `sublease`

- **Available and collision-free.** Not registered, and no crate on crates.io
  has it as a substring of its name or description.
- **The metaphor is exact, not cute.** A sublease is a lease *carved out of a
  lease someone else holds*. That is literally the data model: the pool holds
  one head lease on the upstream subscription, and hands out subleases to
  consumers; the head lease ends only when the last sublease does. The word
  also carries "there is a term, and it can be renewed before it lapses", which
  is the grace period.
- **It puns usefully on `sub`scription** without the name being *about*
  subscriptions, so MQTT topics, `LISTEN` channels, `notify` watches and
  Phoenix joins all sit under it without strain.
- **It sheds the object-pool association** that both `lease-pool` and
  `subscription-pool` carry.

Discoverability is the one thing `sublease` gives up versus
`subscription-pool`. That is bought back with `keywords = ["subscription",
"refcount", "raii", "lease", "debounce"]`, `categories = ["asynchronous",
"caching", "concurrency"]`, and a description that leads with the problem.

Types are named for the model, not the crate: `sublease::{Pool, Lease,
Transport, Timer}`. Nothing in the public API mentions Sonos, UPnP, or any
specific transport.

---

## 2. Core API

### Critique of the starting point

```rust
pub trait Transport {
    type Key: Hash + Eq + Clone;
    type Error;
    fn subscribe(&self, key: &Self::Key) -> Result<(), Self::Error>;
    fn unsubscribe(&self, key: &Self::Key);          // <- no Result
}
let pool = SubscriptionPool::new(transport, Config { grace: Duration::from_millis(50) });
```

Six problems:

1. **`unsubscribe` returns nothing.** A failed unsubscribe leaks an upstream
   subscription — the exact bug class the crate exists to prevent — and the
   sketch makes it unobservable. See §6.
2. **No `Send + Sync + 'static` bounds.** Teardown happens on a timer, on
   another thread, after the releasing caller is gone. Without these bounds the
   pool cannot own a timer at all.
3. **`Config { grace }` as a public struct literal** is not extensible: adding
   a field is a breaking change, and there is nowhere to put the error sink or
   the timer. Builder instead.
4. **No observability.** There is no way to ask "is this key subscribed?",
   "how many leases?", "is a teardown pending?". Those are needed for the
   crate's own tests, for users' metrics, and for anyone debugging a leak.
5. **No pool-drop story.** If the pool is dropped with live subscriptions,
   they must be torn down, not leaked.
6. **`Lease` should be cloneable.** Cloning is exactly "take another hold",
   which is trivially correct and removes a whole class of caller workarounds
   (`Arc<Lease>`).

### Chosen shape

```rust
pub trait Transport: Send + Sync + 'static {
    type Key: Hash + Eq + Clone + Send + Sync + 'static;
    type Error: Send + 'static;

    fn subscribe(&self, key: &Self::Key) -> Result<(), Self::Error>;
    fn unsubscribe(&self, key: &Self::Key) -> Result<(), Self::Error>;
}

pub struct Pool<T: Transport, Tm: Timer = ThreadTimer>;

impl<T: Transport> Pool<T, ThreadTimer> {
    pub fn new(transport: T) -> Self;                 // grace = 50ms
    pub fn builder(transport: T) -> Builder<T, ThreadTimer>;
}

impl<T: Transport, Tm: Timer> Pool<T, Tm> {
    pub fn lease(&self, key: T::Key) -> Result<Lease<T, Tm>, T::Error>;

    // observability
    pub fn ref_count(&self, key: &T::Key) -> usize;
    pub fn is_subscribed(&self, key: &T::Key) -> bool;
    pub fn is_pending_teardown(&self, key: &T::Key) -> bool;
    pub fn len(&self) -> usize;
    pub fn transport(&self) -> &T;

    // manual drive, for callers with their own event loop
    pub fn poll_expired(&self) -> Option<Instant>;
}

pub struct Lease<T: Transport, Tm: Timer>;   // Clone; Drop releases exactly one hold
impl Lease { pub fn key(&self) -> &T::Key; }
```

`lease()` returns `T::Error` directly rather than wrapping it: there is no
second failure mode. There is no "pool closed" state, because `Lease` holds an
`Arc` to the shared inner — the pool's guts outlive the `Pool` handle for as
long as any lease is alive.

**Transport calls happen while the pool's lock is held.** This is a deliberate
tradeoff, documented on the trait:

- *Won:* the refcount transition and the upstream call are one atomic step. A
  failed `subscribe` rolls the entry back with nothing observable in between.
  Per-key `subscribe`/`unsubscribe` ordering is trivially serialized, which
  removes the reference implementation's "the channel is FIFO, so the worker
  sees unsubscribe-then-subscribe" argument entirely — there is no window in
  which the two can invert.
- *Lost:* a transport that blocks on network I/O inside `subscribe` stalls
  leases for *unrelated* keys.
- *Mitigation, and the recommended pattern:* make `subscribe`/`unsubscribe`
  cheap — enqueue onto your own worker channel and return. This is what the
  motivating implementation does, and the docs say so.
- Re-entering the pool from inside a `Transport` method deadlocks (`std::Mutex`
  is not reentrant). Documented as a contract.

The error **sink** is invoked *outside* the lock, so a sink may do anything,
including take a new lease.

---

## 3. Sync vs async

**Decision: a fully synchronous, runtime-agnostic core, with time supplied
through a pluggable `Timer` trait. Zero required dependencies. `tokio` is an
optional feature that provides one `Timer` implementation.**

Reasoning:

- The motivating use case is sync-first with RAII drop, and `Drop` is sync.
  There is no `async Drop`. Any design where release requires `.await` forces
  every consumer into explicit `release()` calls, which is precisely the API
  that produces the sibling-interference bug (people forget, or release the
  wrong thing).
- Because release must be sync, an async-native core would buy nothing: the
  hot path (`lease`, `drop`) is a hash-map update under a mutex — microseconds,
  never blocking. The *only* thing that inherently wants a runtime is
  **waiting**, and waiting is exactly what the `Timer` trait abstracts.
- So the async story is not "an async version of the pool". It is "plug in a
  `Timer` that sleeps with your runtime". `TokioTimer` is ~40 lines. A smol or
  async-std user writes their own without the crate knowing.
- An async transport is served by the same escape hatch as a blocking one:
  `subscribe` sends on an `mpsc::UnboundedSender` and returns.

Rejected alternatives:

- *Core generic over an async runtime.* Poisons every signature with `async`
  for one sleep.
- *Two crates / two parallel APIs (`sublease` + `sublease-async`).* Double the
  surface, double the race-condition proofs, and the async half would be the
  sync half plus a different sleep.
- *`tokio` as a hard dependency.* Disqualifies embedded, TUI, and
  `std`-only consumers for a timer that 30 lines of `Condvar` provides.

---

## 4. Timer design

**One sorted deadline map owned by the pool. The `Timer` is only a wake-up
source.** There is no task, thread, or allocation per pending teardown.

```rust
pub trait Timer: Send + Sync + 'static {
    /// The pool's notion of "now". Overriding this is what makes a virtual
    /// clock possible; the clock and the scheduler can never disagree because
    /// they are the same object.
    fn now(&self) -> Instant { Instant::now() }

    /// Arrange for `wake.wake()` to be called at or after `deadline`.
    ///
    /// Implementations coalesce: one pending wake-up at the earliest
    /// outstanding deadline is sufficient. Waking early, late, or spuriously
    /// is always safe — the pool rechecks deadlines itself.
    fn schedule(&self, deadline: Instant, wake: Wake);
}
```

Pool state, all under one `Mutex`:

```rust
struct Entry { refs: usize, pending: Option<(Instant, u64)> }

struct State<K> {
    entries:   HashMap<K, Entry>,
    deadlines: BTreeMap<(Instant, u64), K>,   // <- the single timer wheel
    next_seq:  u64,                            // makes the key totally ordered
}
```

The `BTreeMap` *is* the timer. `Wake` does:

```
lock; while the earliest deadline is <= timer.now() { pop it; tear that key down }
return the new earliest deadline; unlock; run error sink; re-arm the Timer
```

Consequences:

- **Cancellation is a `BTreeMap::remove`.** Nothing stale ever accumulates.
  Compare the reference, which allocates an `Arc<AtomicBool>` claim token per
  release and leaves already-lost tokens in flight until they expire. This
  design needs no token: "is this teardown still live?" is answered by "is it
  still in the map?", and the map is under the same lock as the refcount.
- **Re-arming is `remove` + `insert`**, so a hot immediate-mode loop that
  leases and drops every frame does O(log n) map work per frame and *zero*
  thread/task/allocation churn. The reference's `thread::spawn` + `sleep` per
  release — hundreds of 50ms-sleeping OS threads per second at 60fps — cannot
  occur here by construction.
- **`Timer::schedule` is called at most once per change to the earliest
  deadline**, and implementations are free to ignore redundant calls.

Shipped implementations:

| Impl | Feature | Drives | Use |
|---|---|---|---|
| `ThreadTimer` | default | one dedicated OS thread, `Condvar::wait_timeout` | default; works with no runtime at all |
| `TokioTimer` | `tokio` | one task, `sleep_until` in a select loop | async apps, opt-in |
| `PollTimer` | default | nothing — caller calls `pool.poll_expired()` | immediate-mode UIs/game loops that already tick; also embedded |
| `ManualTimer` | default | virtual clock, `advance()` / `fire_due()` | deterministic tests (§5) |

**With no async runtime present**: `ThreadTimer` is the default and needs
none. `PollTimer` needs not even a thread. The crate's default path never
touches an executor.

### Timer independence is a correctness constraint, not a preference

The default must be a **dedicated** timer thread, not the caller's runtime.
The reference implementation tried the other way — scheduling teardowns as
tasks on the existing async runtime — and it broke: a blocking network call
inside an `async fn` on a current-thread runtime wedged the executor, so
*teardown timing became hostage to transport health*. The failure mode is
nasty in exactly the way this crate is supposed to prevent: the sicker the
transport, the longer subscriptions leak.

That generalises. This crate cannot know whether a user's `unsubscribe`
blocks, and `Wake` invokes `unsubscribe` on whatever thread drives the timer.
So:

- `ThreadTimer` is the default precisely because its thread does nothing else.
  A blocking `unsubscribe` delays other teardowns and nothing more.
- `TokioTimer` ships with a documented hazard: it runs `unsubscribe` on a
  runtime task, so a blocking `unsubscribe` will stall that runtime (fatally on
  a current-thread one). Its docs say to make the transport non-blocking or use
  `ThreadTimer` even inside an async app — `ThreadTimer` works fine there.
- `PollTimer` hands the whole question to the caller.

`ThreadTimer` holds `Arc<Shared>` only; the `Wake` holds a `Weak` to the pool's
inner, so the timer thread can never keep the pool alive. Dropping the last
`ThreadTimer` clone signals and joins its thread.

`grace == Duration::ZERO` is special-cased to tear down synchronously inside
`Lease::drop`, so a pool configured with no grace never involves the timer.

---

## 5. The cancellation race

**Statement.** Let `t_arm` be the moment `refs` for key `k` reaches 0 and a
teardown is armed for deadline `d = t_arm + grace`. Two events may follow:

- **R** — `lease(k)` raises `refs` back to 1.
- **X** — the timer fires and the pool processes deadlines at some `t_fire >= d`.

The required outcome is:

- If **R** is linearized before **X**, the subscription must survive: no
  `unsubscribe` is ever issued, and `lease()` must **not** call `subscribe`
  (the upstream subscription is still live — calling it again would be a
  duplicate subscribe, and on GENA/MQTT that is not idempotent).
- If **X** is linearized before **R**, `unsubscribe` fires, and the subsequent
  `lease()` must issue a fresh `subscribe`.
- **Never both, never neither.** And it must be impossible to observe
  `subscribe(k)` twice without an intervening `unsubscribe(k)`.

Note that `t_fire > d` with **R** arriving in `(d, t_fire)` is *legal and must
still cancel*: the deadline passing is not the commit point. The commit point
is the map mutation.

**Resolution.** Both events mutate `State` under the same `Mutex`, so they are
totally ordered by the lock. The commit point of a teardown is
`deadlines.pop_first()` *and* `entries.remove(k)`, done together. `lease()`
does `entry.refs += 1` and, if `refs` was 0, `deadlines.remove(entry.pending.take())`
— also under that lock. Whichever takes the lock first wins, and the loser
observes a state where its own work is already impossible:

- **R first:** `pending` is cleared and the deadline row is gone, so when **X**
  runs, `pop_first` either yields nothing or yields a *different* key. There is
  no entry for `k` in the deadline map to act on. The subscription survives and
  `lease()` returned without calling `subscribe`.
- **X first:** `entries` no longer contains `k`, so **R** takes the
  `vacant`/fresh-key path and issues a real `subscribe`.

This is the same guarantee the reference achieves with an `Arc<AtomicBool>`
claim token swapped under the pending-map mutex, minus the token: the
BTreeMap membership *is* the claim.

### The two bugs a status flag produces, and why this design cannot have them

The reference originally used the pending-map `AtomicBool` as a *status flag*
read with `load()` and written separately with `store()`. That check-then-act
split produced two real, shipped bugs. Both are worth stating because they are
the acceptance criteria for this design, not just history:

**Bug 1 — "live lease, no subscription."** The timer `load()`ed `false`;
concurrently `acquire` did `remove()` + `store(true)` and, believing it had
cancelled, **skipped its `subscribe()`**; the timer then went ahead and
unsubscribed. Net result: a caller holding a live lease with nothing
subscribed upstream. Silent, and precisely the failure this crate exists to
prevent.

*Why it cannot occur here:* `lease()` never decides "I cancelled, so I can skip
`subscribe`" from a flag. It decides from `entries`, and it decides while
holding the lock that the teardown must also hold. A teardown's commit
**removes the entry**, so a `lease()` that loses the race finds a vacant key
and takes the fresh-subscribe path unconditionally. There is no state in which
"cancelled" and "still subscribed" can disagree, because they are the same bit
of state: presence in `entries`.

**Bug 2 — "stale pending entry eats the next subscribe."** On a *normal,
uncancelled* expiry the old timer neither set the flag nor removed its
pending-map row. The row outlived it, so the **next** `lease()` found a pending
teardown, reported "cancelled", and skipped `subscribe()` — deterministically
losing the subscription after any ordinary expiry.

*Why it cannot occur here:* expiry's first act is
`deadlines.pop_first()`; it removes its own row before doing anything else, and
it clears `entries` in the same critical section. An expired teardown leaves no
residue by construction. The invariant is asserted directly:

> `pool.ref_count(k) > 0` ⟹ the transport is currently subscribed to `k`.

The test transport enforces the transport-side half of this on every call —
`subscribe` on an already-subscribed key and `unsubscribe` on an unsubscribed
key both panic — so *any* test in the suite that violates strict alternation
fails, not just the ones written to look for it. Bugs 1 and 2 also get named,
deterministic `ManualTimer` tests:

```rust
// Bug 1: the timer won the race. The next lease MUST subscribe.
drop(lease);            // arm
timer.advance(grace);   // X commits: unsubscribe fires
let l = pool.lease(k)?; // R loses; must issue a fresh subscribe
assert!(transport.is_subscribed(&k));
assert_eq!(transport.log(), [Sub(k), Unsub(k), Sub(k)]);

// Bug 2: an ordinary expiry must leave no residue.
drop(lease); timer.advance(grace);
assert!(!pool.is_pending_teardown(&k));
assert_eq!(pool.len(), 0);
let l = pool.lease(k)?;                    // must not "cancel" a ghost
assert!(transport.is_subscribed(&k));
```

### Command-ordering: not applicable by construction

The reference additionally had to argue that its `Unsubscribe` was dispatched
*before* releasing the pending-map mutex so a racing `Subscribe` would queue
behind it on a FIFO channel, and the transport could never observe
subscribe-then-unsubscribe inverted.

This crate gets that for free and more strongly: `Transport::subscribe` and
`Transport::unsubscribe` are themselves invoked **inside** the critical section
(§2). There is no dispatch queue to reorder, and the two calls for a given key
are serialized by the same mutex that serializes the refcount. The ordering
argument reduces to "the lock is a lock". The cost of that — a slow transport
call holds the pool lock — is the tradeoff already stated in §2, and it buys
the elimination of an entire class of reasoning.

**Deterministic testing — no sleeps.** `ManualTimer` separates the two things a
real timer conflates:

- `advance(d)` moves the virtual clock **and** runs anything now due.
- `set_now(t)` moves the virtual clock **without** firing.
- `fire_due()` runs the wake on the *calling* thread.

That gives exact control of the interleaving, single-threaded:

```rust
// R before X, with the deadline already in the past — the hard case.
let l = pool.lease(k)?;         // subscribe
drop(l);                        // arm at now + 50ms
timer.set_now(t0 + 60ms);       // deadline is now in the past, but X has NOT run
let l2 = pool.lease(k)?;        // R
timer.fire_due();               // X runs, finds nothing to do
assert_eq!(transport.log(), [Subscribe(k)]);   // exactly one call, ever
```

and the mirror case (`fire_due()` before the re-lease) asserts
`[Subscribe, Unsubscribe, Subscribe]`. Both are single-threaded and cannot
flake.

Two non-deterministic tests back that up, and are honest about proving less:

1. **Two-thread claim race, N rounds.** One thread releases the last lease
   while another immediately re-leases, against a `ManualTimer` whose clock is
   already past the deadline, with `fire_due()` called from the releasing
   thread. Each round asserts **exactly one of {torn down, cancelled} happened**
   — never zero, never two. The interleaving is not deterministic; the
   assertion is, so a regression fails loudly rather than flakily. This is the
   floor the reference implementation settled on, and it is a reasonable floor.
2. **Multi-threaded hammer.** N threads leasing/cloning/dropping against a real
   `ThreadTimer` with a tiny grace, relying on the test transport's built-in
   strict-alternation panic rather than on bespoke assertions.

Neither is the proof. The proof is the deterministic pair above plus the
structural argument; these catch what the argument gets wrong.

---

## 6. Error handling

`Drop` cannot return `Result` and must not panic — but a failed unsubscribe
leaks an upstream subscription and is exactly what a user needs to know about.

**Design:**

1. `Transport::unsubscribe` **does** return `Result<(), Self::Error>`. The
   failure is modelled at the point it happens; it is the *delivery* that is
   the problem, not the representation.
2. An optional **error sink** on the builder receives every teardown failure:

   ```rust
   pub struct TeardownError<K, E> { pub key: K, pub error: E }
   Pool::builder(t).on_error(|e: TeardownError<K, E>| { ... })
   ```

   The sink is `Box<dyn Fn(TeardownError<..>) + Send + Sync>`, so it can log,
   increment a counter, or forward to a channel. It is called **outside** the
   pool lock, on whichever thread performed the teardown (a dropping thread for
   `grace == 0`, the timer thread otherwise) — so it may re-enter the pool.
3. For the common "I want to assert on these in a test / drain them in my event
   loop" case, ship `sublease::error_channel()`, returning a ready-made
   `(sink, Receiver<TeardownError<..>>)` pair. This is what the crate's own
   tests use.
4. Default sink is a no-op. No `tracing` dependency is taken: the sink *is* the
   observability hook, and forwarding it to `tracing` is one closure.

**Panic-freedom of `Drop`** is structural, not hoped-for:

- refcounts use `saturating_sub`, so an over-release cannot underflow-panic;
- lock poisoning is absorbed (`unwrap_or_else(PoisonError::into_inner)`) rather
  than unwrapped, so one panicking sink cannot cascade into every later drop;
- no indexing, no `unwrap`, no allocation that can fail on the release path
  beyond the `Vec` that carries errors out of the lock;
- `Transport::unsubscribe` and the sink are documented as "must not panic", and
  a panic there is the caller's, not ours.

`subscribe` failures need none of this: they happen inside `lease()`, which has
a caller, and are returned as `Err`. On failure the entry is rolled back
completely, so a retry is a clean first attempt.

---

## 7. Two-level granularity

The reference splits a counter (`direct: usize`) from a flag
(`subscription: bool`) in `WatchHolds`. Its own doc comment gives the reason:
the flag "cannot be a counter, because nothing decrements it one at a time —
`WatchGuard::drop` only decrements the per-`(ip, service)` subscription ref
count, and `unregister_watches_for_service` fires once, later, when *that*
count hits zero."

**Decision: `sublease` does not expose a two-field hold. The generic answer is
composition, and it is strictly better.**

The split exists because the two levels are joined by a *bulk* clear rather
than by per-holder releases. But that is an artifact of the fine level having
no release hook of its own — not something intrinsic to two-level granularity.
In `sublease`, the fine level's `Lease::drop` **is** that hook. So:

```rust
// Coarse: one upstream subscription per (device, service).
let services: Pool<ServiceTransport> = ...;

// Fine: per-property interest. Its `subscribe` takes a lease on the coarse
// pool and stores it; its `unsubscribe` drops that lease.
struct PropertyTransport { services: Pool<ServiceTransport>, held: Mutex<HashMap<PropKey, Lease<..>>> }
let props: Pool<PropertyTransport> = ...;
```

A lease of a lease. The coarse refcount is now driven by *individually
released* fine leases, so there is no bulk clear, so there is nothing for a
separate flag to represent. The bug the split was patching — "a subscription
teardown must not take the individually-held `direct` watches of its sibling
properties with it" — cannot arise: nothing ever clears fine state in bulk.

Grace composes too, and usefully: give the fine pool `grace = 0` and the coarse
pool `grace = 50ms`, and per-frame property churn is absorbed at the level
where the expensive thing (the network subscription) lives.

This is proven, not asserted: `tests/two_level.rs` builds exactly this stack
and reproduces the reference's sibling-interference scenario against it.

Adding a `Pool::chain()` combinator to write the plumbing for users was
considered and dropped as premature — the composition is ~25 lines, it is in
the test and in the docs, and freezing an opinion about it now would be
guessing.

---

## 8. Prior art positioning (for the README)

Be accurate and generous. None of these is wrong; each solves a neighbouring
problem.

- **RxJS `share({ resetOnRefCountZero })` / `shareReplay`** — the closest
  prior art anywhere, and RxJS 7 even has the grace period (`resetOnRefCountZero`
  can be a factory returning a timer observable). The difference is arity: one
  `share()` operator guards **one** shared source. `sublease` manages a
  **dynamic keyed set**, where the lease key and the upstream subscription key
  may have different granularity (§7). Modelling a keyed set in Rx means a
  `Map<Key, Observable>` plus lifecycle code around it — which is this crate.
- **`rxrust`** — the Rust Rx port. Has `share`/`ref_count` in the same 1:1
  shape, and (as of writing) no timed reset. Same arity gap.
- **`bb8`, `deadpool`, `r2d2`, `lease`** — connection/object pools. Superficially
  similar (`idle_timeout`, `min_idle`, RAII checkout guard), fundamentally
  different: they manage *interchangeable* resources and hand out **exclusive**
  access to one of N. `sublease` manages *non-interchangeable, keyed* resources
  and hands out **shared** access to the one for your key. "Give me any
  connection" versus "give me the subscription for `topic/foo`, and keep it
  alive while anyone wants it". If you need a database connection, use
  `deadpool`.
- **`tokio::sync::watch`** — solves the *fan-out of values* from one producer
  to many consumers, and `Receiver` count is observable. It does not manage the
  producer's lifecycle, is not keyed, and has no grace period. It composes
  nicely *with* this crate: `watch` for the data, `sublease` for deciding
  whether the upstream feeding it should exist.
- **`arc-swap`** — lock-free shared-pointer swapping. Orthogonal; useful for
  the value a subscription produces, says nothing about whether to subscribe.
- **`dashmap` / `moka`** — keyed maps, and `moka` has TTL eviction. But TTL is
  time-since-insert/access, not "time since the last holder let go"; neither
  has RAII leases or refcount-driven lifecycle. `moka` is the right answer for
  a cache; this is not a cache.
- **`Arc` itself** — the honest baseline. If your key set is static and
  teardown can be immediate, `Arc<Subscription>` with `Drop` is enough and you
  should use it. `sublease` earns its keep when (a) the key set is dynamic,
  (b) teardown is expensive enough to want debouncing, or (c) lease granularity
  is finer than subscription granularity.

---

## 9. Non-goals

- Not a cache. Values are the transport's business; this crate manages only
  whether a subscription exists.
- No reconnection, retry, or backoff. A `subscribe` failure is returned to the
  caller; policy is theirs.
- No `unsafe`, anywhere. `#![forbid(unsafe_code)]`.
- Not published. Local only.
