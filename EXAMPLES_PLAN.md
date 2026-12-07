# Examples plan

The question this answers is not "what does the API look like" — the rustdoc
already does that, at length. It is: **what would make a reader who does not
trust this crate trust it?**

A skeptic reading `sublease` today finds a well-argued README, a thorough test
suite, and two examples that both run against an in-process fake and both tell
the same story ("churn does not reach the wire"). The gaps they will poke at,
in the order they will poke:

| Doubt | Evidence today |
|---|---|
| "Your transport is a `Mutex<HashSet>`. Real sockets are different." | none |
| "You claim churn is cheap. Cheap is a number. Where is it?" | none |
| "What happens when my transport fails?" | `tests/pool.rs`, which a reader evaluating the crate will not read |
| "This looks extracted from one Sonos/MQTT codebase." | two examples, both MQTT-shaped |
| "Runtime-agnostic — but every example spins up a thread." | none |

Four new examples, one per row (the last two rows collapse into one). Each
section below states the claim, why the claim is not currently believable, and
what it costs.

---

## 1. `listen_notify.rs` — real TCP, real sockets, a domain that is not MQTT

**Claim.** The abstraction survives contact with an actual socket, and the
*server's own* accounting agrees with the pool's. The recommended transport
shape from the `Transport` docs — enqueue onto your own worker channel and
return — is not just advice, it is what a real transport looks like.

**Why a reader would be skeptical without it.** Every example and every test in
the crate today drives a transport that is a mutex and a hash set. That proves
the pool's bookkeeping, and nothing else. A reader porting this to a real client
has to take on faith that a transport doing genuine I/O — with a connection, a
write side, an ack, and a server that will reject a duplicate subscribe as a
protocol error — fits the `Transport` shape at all. The strongest available
answer is to make the subscription state live in a *different process's* memory
— or as close as we can get without requiring one: a second thread, reached
only through a real `TcpStream`, whose count of live channels is the thing the
example asserts on. Nothing in the assertion path is the pool's own view of
itself.

The domain is deliberately Postgres `LISTEN`/`NOTIFY`, not MQTT and not UPnP.
Line protocol over the socket: `LISTEN <channel>`, `UNLISTEN <channel>`, with
`OK`/`ERR` acks and asynchronous `NOTIFY <channel> <payload>` frames. The server
rejects a duplicate `LISTEN` with `ERR`, which is what a real one would
effectively do (you get two server-side registrations and one of them leaks).

**Cost.** No dependencies — `std::net` only. Binds `127.0.0.1:0`, so no fixed
port and no collisions with anything on the machine or with a parallel CI job.
Three threads (server, socket writer, socket reader) all joined or shut down by
EOF. Runtime ~1.1s, dominated by one real grace period we deliberately wait out
because waiting out a real grace period over a real socket is the point.

**Flakiness risk and how it is handled.** Every wait is a *wait for a specific
event on a channel*, with a generous upper bound — never a sleep-then-assume.
The grace is set to a full second, which is absurd for a debounce and chosen on
purpose: the churn loop must finish inside one grace period for its assertion to
mean anything, and a second is far outside any plausible scheduler stall on a
loaded Windows CI runner. That trade is stated in a comment in the example so it
does not read as a magic number.

---

## 2. `churn_cost.rs` — the number the pitch is missing

**Claim.** Two numbers, stated separately because they are different kinds of
claim:

1. **Calls avoided** — an exact, virtual-clock count. 600 frames of a UI holding
   and dropping leases: naive refcounting issues N subscribe/unsubscribe pairs,
   the pool issues one subscribe. This is a *count*, it is deterministic, and it
   is asserted.
2. **What the pool charges you for the privilege** — a measured wall-clock cost
   per lease/drop cycle, uncontended and under 4-thread contention. This is a
   *measurement*, it is not deterministic, and it is **printed, never asserted**.

**Why a reader would be skeptical without it.** The README's entire economic
argument is "churn is cheap". There is not a single number anywhere in the repo.
A reader is entitled to assume the worst: that the grace period trades a network
call for a mutex that every widget in the UI now contends on sixty times a
second. They should be able to see the actual per-lease cost and decide whether
it fits their frame budget, rather than being told it does.

**Honesty constraints, because this is the example most able to lie.**

- The transport under measurement is an atomic counter. The number is therefore
  the *pool's own overhead*, not an end-to-end cost, and the example says so in
  as many words. Presenting it any other way would be measuring the fake.
- `std::hint::black_box` (stable 1.66, under the 1.80 MSRV) on the lease, so the
  optimiser cannot delete the work being timed.
- A warmup pass before every timed pass.
- The example detects `cfg!(debug_assertions)` and prints a loud banner saying
  the numbers are from an unoptimised build and are not the ones to quote. CI
  runs examples in debug; a reader running `cargo run --example churn_cost`
  without `--release` deserves to be told.
- No comparison against a strawman "naive implementation" written to be slow.
  The naive baseline is only used for the *call count*, where it is exact and
  uncontroversial, never for timing.
- It reports the workload (iteration counts, thread counts, key counts) inline,
  so the reader can reproduce or dispute it.

**Cost.** No dependencies. ~1s runtime in debug. Uses `PollTimer` so that no
background thread perturbs the measurement, and `ManualTimer` for the counting
phase so that phase cannot flake.

---

## 3. `transport_failures.rs` — what happens when the transport misbehaves

**Claim.** Both error paths behave as documented, and — the part that actually
matters — the reader can see what state they are left holding afterwards:

- `subscribe` returning `Err` propagates verbatim out of `Pool::lease` and
  leaves **no residue**: a retry is a clean first attempt, not a resurrection.
- A failure only ever affects the lease that would have been the *first* one.
- `unsubscribe` returning `Err` during a debounced teardown arrives on the error
  sink with the key attached, because there is no caller left to return it to.
- **The uncomfortable one:** after a failed `unsubscribe` the pool has already
  forgotten the key, while the upstream very likely still holds the
  subscription. The pool cannot know, so it takes the documented position and
  moves on. That divergence is exactly why the sink exists, and the example
  shows it happening and then shows the recovery a real application would write
  in the sink.
- With no sink installed, all of the above is silent.

**Why a reader would be skeptical without it.** The crate's whole thesis is
"leaked subscriptions are the bug I prevent". A reader will immediately ask what
happens when the leak comes from the transport rather than from the bookkeeping,
and the answer today is a doc paragraph plus tests they have not read. Showing
the divergence rather than hiding it is what makes the doc paragraph credible.

**Cost.** No dependencies, `ManualTimer` throughout, no sleeps, no threads,
instant. Zero flakiness risk — every step is caller-driven.

---

## 4. `tile_viewer.rs` — a pool with nothing running behind it

**Claim.** `PollTimer` means what it says: no thread, no runtime, no task, no
allocation per teardown. Teardown happens on the caller's tick and *only* on the
caller's tick, and `poll_expired()` hands back the deadline you should use as
your loop's next timeout.

The demonstration that makes this checkable rather than assertable-on-faith:
release every lease, let real wall-clock time pass well beyond the grace, and
assert the key is **still subscribed** — because nobody polled. If any thread
existed behind the pool, that assertion would fail. It is a claim about an
absence, tested by observing the absence.

**Why a reader would be skeptical without it.** "Runtime-agnostic, no required
dependencies, no executor" is a headline bullet, and every runnable artifact in
the repo either spawns a `ThreadTimer` or uses the test-only `ManualTimer`. A
reader targeting a game loop, a `select!` reactor, an embedded context, or wasm
(where there are no threads to spawn) has no worked example of the mode that is
supposed to serve them.

The domain is a map/tile viewer: the camera pans, the set of visible tiles
changes every frame, each visible tile holds a lease on its tile-stream
subscription, and panning back and forth is the churn. That is a fourth
unrelated domain, and it is the one where "call it once a frame from the loop
you already have" is the natural integration rather than a compromise.

**Cost.** No dependencies, single-threaded, ~100ms runtime. The frame loop does
pure computation with no sleeping, so it completes several orders of magnitude
inside the (deliberately oversized, and commented) grace period.

---

## Rejected, and why

**A `tokio` / `TokioTimer` example.** Tempting, and explicitly on the table, but
it loses on three counts. It would have to be gated with
`required-features = ["tokio"]`, which means it does not build or run in the
default `cargo run --example` path — making it the example most likely to rot
unnoticed. `tests/tokio_timer.rs` already covers the path, in the place that
runs on every push. And most importantly it would give bad advice by
construction: the crate's own documentation says to prefer `ThreadTimer` *inside
async applications* unless `unsubscribe` is genuinely non-blocking, so a
prominent `TokioTimer` example would steer readers toward the option the docs
tell them not to reach for first. The async story worth showing is "keep the
default timer", and that is a sentence, not an example. If the async question
needs an answer, it belongs in the README's timer table (where it already is),
not in `examples/`.

**A real filesystem-watcher example.** A genuinely good domain — one OS watch
per directory, one app interest per file — but a portable one needs either a
`notify` dependency or a hand-rolled poller, and a fake poller is another
in-process fake, which is what example 1 exists to stop being the only kind of
evidence here. The coarse/fine shape is also already `two_level.rs`'s subject,
so it would substantiate a claim the repo has already substantiated.

**A real HTTP poller.** Same conclusion by a shorter route: without a dependency
it is a fake HTTP client, and with one it is a dependency. `listen_notify.rs`
already delivers "real I/O" over a real socket and gets a non-MQTT protocol
shape for free.

**A "500 threads hammering it" stress example.** `tests/race.rs` already runs a
500-round two-thread XOR race and a many-thread hammer against a real timer. As
an *example* it would print a wall of noise and substantiate nothing the test
suite does not already assert in CI on three platforms. Stress belongs in
`tests/`, where a failure is a red build rather than a paragraph nobody reads.

**A memory-usage example.** "One BTreeMap row per pending teardown, no
allocation per teardown" is a real claim and it would be nice to have a number
for it, but measuring Rust heap usage portably means a custom global allocator
(so, `unsafe` in the examples directory of a `forbid(unsafe_code)` crate) or a
dependency. Not worth either. The structural claim is legible from `src/pool.rs`
in a way the timing claim is not, which is why the cost example measures time
and not space.

**Anything demonstrating a sixth or seventh scenario in an existing example.**
`mqtt_fanout.rs` and `two_level.rs` are already at the length where a reader
skims. Four new files with four distinct claims beats two long files with eight.

---

## Shared constraints for all four

- No new dependencies, dev or otherwise. Everything below is `std`.
- Every example exits 0, deterministically, on Linux, macOS and Windows.
  `std::net` on loopback, `std::thread`, `std::sync::mpsc` — no Unix-only APIs.
- Timing numbers are printed; only counts are asserted.
- Every wait is "block until this specific event, with a generous ceiling",
  never "sleep and hope".
- A header comment per file: what it demonstrates, how to run it, and what to
  look for in the output — matching the register of the two existing examples.
- Output is prose a reader can follow without having opened `src/`.
- `.github/workflows/ci.yml` gets each new example added to the `test` job, next
  to the two that are already there, so CI runs them on all three platforms.
- `README.md`'s "Two runnable examples ship with the crate" becomes six, with a
  one-line description each.
