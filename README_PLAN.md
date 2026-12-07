# README rewrite plan

The current README is 320 lines. It reads as an essay that argues for the crate
rather than a README that documents it. This is the survey that sets the target
and the list of what goes.

## Survey

Fifteen READMEs, fetched raw from `raw.githubusercontent.com` on 2026-09-16
(exact `wc -l` on the raw markdown, not estimates). Two groups: the rxrust
ecosystem, and small single-purpose concurrency/lifecycle crates in a
comparable niche.

| Crate | Lines | Section order (`##`) | Prose lines before 1st code block | Argues against alternatives? |
|---|---:|---|---:|---|
| `tokio-util` | 13 | License | no code | no |
| `bus` | 41 | License, Contribution | no code | no |
| `arc-swap` | 42 | Rust version policy, License | no code | no — one sentence |
| `stream-broadcast` | 55 | *(H1s)* Lossless subscribers, Difference to other libraries | 1 | yes — 16 lines |
| `postage` | 71 | Why use Postage?, Channels, Benchmarks | no code | yes — 18 lines + bench table |
| `dashmap` | 72 | Cargo features, Contributing, Performance, Thanks, License | no code | no |
| `bb8` | 72 | Example, License, Contribution | 42 | no |
| `rx-leptos` | 73 | SSR, Outside Leptos, Example, Status, Development | 19 (12 of them an API table) | no |
| `flume` | 96 | Why Flume?, Usage, Cargo Features, Benchmarks, Status, License | 13 | partial — 12 lines, no named rivals |
| `rxrust` | 130 | Key Features, Installation, Quick Start, Core Concepts, Documentation, Nightly, Contributing, License | 26 | no |
| `async-broadcast` | 131 | Examples, Difference with `async-channel`, Difference with other broadcast crates, Safety, Contributing, License | 26 | yes — 40 lines |
| `ribir` | 183 | What's Ribir?, At First Glance, Features, Architecture, Platforms, Love Ribir?, Contributing, Thanks, License | 43 | no |
| `rx_event_bus` | 299 | Installation, Sharing the bus, Local vs Shared, Single-threaded, Multi-threaded, Async subscriptions | 16 | no |
| `wingfoil` | 360 | Languages, Features, Quick Start, Order Book Example, Execution tiers, Performance, Examples, Links, Get Involved | 108 | yes — 32-line benchmark-ratio table + `docs/comparison.md` |
| `moka` | 655 | Features, Production, Recent Changes, TOC, Platforms, Usage, 4x Example, Expiration, MSRV, Troubleshooting, Developing, Roadmap, Name, Credits, License | 192 | yes — 33-line feature matrix |

`herald` is excluded because it genuinely has no README: the published
`herald-0.1.0.crate` artifact contains only `Cargo.toml`, `rustfmt.toml` and
two source files, and the manifest has no `readme` or `repository` field. It is
a 2019 nightly-only crate by the rxRust author. Recorded as a real zero, not a
fetch failure.

### What the numbers say

- **Median: 73 lines.** Concurrency-crate subset alone: 71.5. The mean (153)
  is dragged up only by `moka` (655) and `wingfoil` (360), both frameworks
  with their own table of contents — not this crate's shape.
- **Eleven of fifteen are under 140 lines.** Five are under 60.
- **Prose before the first code block: median ~26 lines** among the eight that
  have code at all. `flume` and `stream-broadcast` put code in the first 14
  lines. Six crates ship *zero* code in the README and delegate entirely to
  docs.rs (`bus`, `arc-swap`, `dashmap`, `postage`, `tokio-util`, and
  effectively `bus`).
- **Arguing against alternatives is normal but short.** Six of fifteen do it.
  The longest is `async-broadcast` at 40 lines and `moka` at 33 — and `moka`'s
  is a table where it scores itself ❌ three times. The current sublease README
  spends ~90 lines on prior art plus ~25 on "why a timer, not a handle": more
  than double the most argumentative crate in the sample, in a crate one-tenth
  moka's size.
- **Deep material lives on docs.rs.** Eleven of fifteen link it. Nobody
  reproduces their crate-level docs in the README.
- **Badges: median 3-4.** `bb8` 6, `rxrust` 6, `ribir` 6, `moka` 7,
  `wingfoil` 10; five crates have none. The current two (CI, license) are
  unremarkable and stay. No crates.io or docs.rs badge is added, because the
  crate is not published yet and both would render broken.

## Target: ~140 lines

The all-sample median of 73 is the wrong anchor, and it is worth being precise
about why. **Six of the fifteen ship no code at all** (`bus`, `arc-swap`,
`dashmap`, `postage`, `tokio-util`, and effectively `flume`'s smaller peers) and
delegate entirely to docs.rs — `arc-swap` literally says "Read the
documentation before using." That option is not open here: `Transport` is a
trait the user has to implement before anything works, so the README has to
show one.

Re-median over only the crates that *do* carry a worked example — 55, 72, 73,
96, 130, 131, 183, 299, 360, 655 — and the anchor is **130.5**. `rxrust` is
130, `async-broadcast` 131. That is the real comparison class.

Target **~140**, i.e. at the top of that class, with the overage over 130
accounted for line by line:

- Six `cargo run --example` lines plus two of orientation (~16 lines with the
  heading). No crate in the sample ships six self-asserting examples; this is
  the crate's best evidence and the cheapest way to present it.
- A four-row timer table (~15 lines with its caveat). `Timer` is a real choice
  the user makes before their first `build()` and is not inferable from the
  type signature.

Everything else is held to the sample's shape: pitch under 12 lines, code by
line ~27, comparison section under the 40-line high-water mark set by
`async-broadcast`, deep material on docs.rs. Not chased below that by deleting
the example or the license boilerplate — that would make the README less
realistic, not more.

## What gets cut, and where it goes

| Cut | Lines | Goes to |
|---|---:|---|
| Transport granularity table (6 rows: UPnP, MQTT, WebSocket, `LISTEN`, `notify`, SSE) | ~14 | One sentence naming three of them. Full list already in `src/lib.rs` crate docs. |
| "Bug 1 / Bug 2" as headed sections with narrative | ~25 | Two clauses in the feature list. `src/lib.rs` already documents both under `# Bug 1` / `# Bug 2` **with runnable assertions**, which is strictly better than the README's prose. |
| "Testing the race, without sleeping" + `ManualTimer` code block | ~28 | One line in the timer table (`ManualTimer` → tests) plus a pointer to `tests/race.rs`. |
| "Design" section | ~24 | Two sentences and a link. `src/lib.rs` has "Design in one paragraph"; `PLAN.md` §5 has the full treatment. |
| "Why a timer, and not just an owned handle?" | ~35 | Four lines under Alternatives, keeping both real reasons (a handle is unbounded; a handle says nothing about keying) and one representative link instead of seven. |
| "Prior art" (8 bulleted essays) | ~60 | A ~20-line Alternatives list. Every factual claim survives; the advocacy does not. |
| Two-level granularity + 18-line code block | ~28 | Two sentences pointing at `examples/two_level.rs` and `tests/two_level.rs`. |
| Rationale for a dedicated timer thread | ~8 | One parenthetical; full reasoning is in `PLAN.md` §4 and `timer::TokioTimer`'s own docs. |

## Facts that must not regress

Both were corrected in commit `53c463a` and are easy to reintroduce by
paraphrase:

1. **`deadpool` has no idle-linger knob.** Its `Timeouts` are *acquisition*
   timeouts. Only `bb8` (`idle_timeout` + `min_idle`), `hyper_util`
   (`pool_idle_timeout`) and `moka` (`time_to_idle`) belong in a list of
   "already normal in Rust" idle-linger settings.
2. **`rxrust` has no `share()`** — removed in the v1.0 rewrite. Its multicast
   surface is `publish()` → `ConnectableObservable` → `ref_count()`, which
   disconnects immediately at zero subscribers. A timed variant is only
   *proposed*: https://github.com/rxRust/rxRust/pull/287.

Also preserved: RxJS `share({ resetOnRefCountZero })` *is* real and *does*
have the grace period — the difference from this crate is arity (1 source vs a
keyed set), not capability.

## Shape

1. H1, one-line description, two badges
2. Sublease metaphor (3 lines) + what problem (3 lines)
3. `[dependencies]` toml
4. Example — code by line ~30
5. `## Examples` — the six `cargo run` lines
6. `## Choosing a timer` — the table
7. `## How it works` — one paragraph, links to docs.rs and `PLAN.md`
8. `## Alternatives` — four bullets, facts intact
9. `## MSRV and license` — merged; the license badge anchors `#msrv-and-license`

Result: **145 lines**, down from 320.
