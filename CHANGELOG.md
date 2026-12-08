# Changelog

## 0.2.1 — 2026-12-08

### Added

- `ManualTimer::next_due()`: how far the clock must move before `fire_due`
  has work to do. An app's own event loop can sleep until the next teardown
  instead of ticking, so a pool driven that way needs no timer thread.

## 0.2.0 — 2026-12-07

This release came out of using `sublease` for a real downstream user. It fixes
three bugs in 0.1.0, and it cuts the public API to the parts that user needed.
`src` goes from 1,998 lines to 1,272, there are 23 public items instead of 53,
and the crate has no dependencies or features.

### Fixed

- Dropping the last `Pool`/`Lease` while the timer thread was mid-teardown
  made the timer thread join itself. That panicked, or aborted under
  `panic = "abort"`.
- A panicking `Transport::unsubscribe` killed the timer thread. After that, no
  key was ever torn down again. The panic is now caught and reported as a
  failed teardown (`TeardownError::error == None`), and the rest of the batch
  runs.
- A panicking `on_error` sink is also caught. It no longer kills the timer
  thread or escapes `Lease::drop`.
- A timer shared by two pools lost one pool's wake-ups. Each pool now has its
  own timer.
- If the timer thread could not be spawned, teardowns silently never happened.
  `Builder::build` now panics, as `std::thread::spawn` does.
- The MSRV CI job now actually builds on 1.80, instead of being overridden by
  `rust-toolchain.toml`.

### Changed (breaking)

- `Pool<T, Tm>` / `Lease<T, Tm>` are now `Pool<T>` / `Lease<T>`; the timer type
  parameter is gone.
- `Builder::timer` takes a `ManualTimer`. The built-in thread timer is the
  default and can't be named.
- `TeardownError::error` is `Option<E>`, where `None` means the transport
  panicked. `TeardownError` is `#[non_exhaustive]`.

### Removed (breaking)

- The `tokio` feature and `TokioTimer`.
- `PollTimer` and `Pool::poll_expired`.
- The `Timer` trait, `Wake` and the `timer` and `error` modules. Everything
  public is now at the crate root.
- `error_channel` and `ErrorSink`.
- `Pool::new`, `ref_count`, `is_subscribed`, `is_pending_teardown`, `len`,
  `is_empty`, `next_deadline`, `transport`, `grace`, `Lease::key`, and
  `DEFAULT_GRACE` (the default is still 50 ms).
- `Clone` on `Pool` and `Lease`. Wrap a pool in an `Arc` to share it; call
  `lease` again for another lease.
- `ManualTimer::{now, next_deadline, fire}` and the `bool` that `fire_due`
  returned.
- Five of the six examples. `two_level` remains; the enqueue-only transport
  pattern is in the `Transport` docs.

### Documented

- Which thread runs each teardown. When the pool and its last lease are gone,
  the transport is dropped only after the final teardowns.
- How to keep per-key side state consistent with the subscription, and the
  lock-ordering rule that makes this deadlock-free.
- What `lease()` reports when a transport only enqueues commands for a worker.

## 0.1.0 — 2026-12-07

First release.
