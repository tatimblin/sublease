//! What the debounce actually costs, and what it actually saves — in numbers.
//!
//! ```text
//! cargo run --release --example churn_cost
//! ```
//!
//! The crate's pitch is that churn is cheap. Cheap is a number, and there is no
//! number anywhere else in this repository. This example produces two, and they
//! are different kinds of claim, so they are kept apart:
//!
//! - **Calls avoided** is an exact count on a virtual clock. It cannot vary
//!   between runs or machines, so the example *asserts* on it.
//! - **What the pool charges you** is a wall-clock measurement. It varies with
//!   your CPU, your allocator and what else is running, so the example
//!   *prints* it and asserts nothing.
//!
//! What to look for in the output:
//!
//! 1. The per-lease cost of the cheap path (someone else already holds the key)
//!    and of the churn path (refcount 0 -> 1 -> 0, arming and cancelling a
//!    teardown), under both `PollTimer` and the default `ThreadTimer` — the
//!    default does strictly more work per release, and the difference is
//!    visible.
//! 2. What that costs a 60fps frame holding twenty leases, as a percentage of
//!    the 16.7ms budget.
//! 3. The same workload's upstream call count with and without the debounce.
//!
//! # What is *not* being measured
//!
//! The transport here is two atomic counters. These numbers are therefore the
//! **pool's own overhead and nothing else** — no network, no serialisation, no
//! broker. That is deliberate: measuring a fake transport's latency would be
//! measuring the fake. The saving is in section 3, which counts the calls to
//! your real transport that never happen; multiply those by whatever your own
//! `subscribe` costs.

// Every ratio below is a human-readable report line, not arithmetic anything
// depends on. Precision loss converting counts to `f64` is the point of the
// conversion, not a hazard.
#![allow(clippy::cast_precision_loss)]

use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use sublease::timer::{ManualTimer, PollTimer, ThreadTimer};
use sublease::{Pool, Transport};

/// Discarded passes before each timed one, so the first-touch costs of the
/// hash map and the allocator do not land in the measurement.
const WARMUP: usize = 20_000;
/// Iterations per timed pass. Large enough that the two `Instant::now()` calls
/// bracketing the loop are noise.
const ITERATIONS: usize = 200_000;
/// Fewer for the `ThreadTimer` passes: every armed teardown notifies a condvar
/// and wakes a real thread, so these passes do far more work per iteration.
const TIMER_ITERATIONS: usize = 50_000;

const THREADS: usize = 4;
const PER_THREAD: usize = 50_000;

/// The workload in section 3: ten seconds of a 60fps UI.
const FRAMES: usize = 600;
/// Widgets rebuilt every frame, each taking its own lease.
const WIDGETS: usize = 20;
/// Distinct upstream subscriptions those widgets share between them.
const CHANNELS: usize = 3;
/// One frame at 60fps, in nanoseconds — the budget the per-lease cost is
/// reported against.
const FRAME_BUDGET_NS: f64 = 16_700_000.0;

// ---------------------------------------------------------------------------
// The cheapest transport that can still be counted
// ---------------------------------------------------------------------------

/// Two atomics. Anything heavier would put the transport, not the pool, on the
/// clock.
#[derive(Debug, Default)]
struct Counter {
    subscribes: AtomicUsize,
    unsubscribes: AtomicUsize,
}

impl Counter {
    fn calls(&self) -> (usize, usize) {
        (
            self.subscribes.load(Ordering::Relaxed),
            self.unsubscribes.load(Ordering::Relaxed),
        )
    }
}

impl Transport for Counter {
    type Key = usize;
    type Error = std::convert::Infallible;

    fn subscribe(&self, _key: &usize) -> Result<(), Self::Error> {
        self.subscribes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn unsubscribe(&self, _key: &usize) -> Result<(), Self::Error> {
        self.unsubscribes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Measurement
// ---------------------------------------------------------------------------

/// Run `op` `iterations` times and report nanoseconds per iteration.
///
/// The clock is read twice per *pass*, not per iteration, so its own cost is
/// divided by `iterations` and disappears.
fn nanos_per_op(iterations: usize, mut op: impl FnMut()) -> f64 {
    for _ in 0..WARMUP {
        op();
    }
    let start = Instant::now();
    for _ in 0..iterations {
        op();
    }
    start.elapsed().as_nanos() as f64 / iterations as f64
}

fn report(label: &str, nanos: f64) {
    println!("   {label:<44} {nanos:>7.1} ns");
}

// ---------------------------------------------------------------------------

fn main() {
    println!("\n== how this was measured ==");
    if cfg!(debug_assertions) {
        println!("   !! DEBUG BUILD — these timings are 5-10x pessimistic and");
        println!("   !! are not the numbers to quote. Re-run with --release.");
    } else {
        println!("   release build");
    }
    println!("   warmup {WARMUP} iterations, then {ITERATIONS} timed");
    println!("   transport is two atomic counters: this is pool overhead only");
    println!("   leases passed through `black_box` so nothing is optimised away");

    per_lease_cost();
    contention();
    calls_avoided();

    println!("\ndone.");
}

/// Section 1: what a single lease/drop cycle costs, on the two paths that
/// differ and under the two timers that differ.
fn per_lease_cost() {
    println!("\n== 1. what one lease/drop cycle costs ==");

    // An hour-long grace with a `PollTimer` nobody polls: no teardown can
    // commit mid-measurement, so every pass measures the same code path.
    let idle = Pool::builder(Counter::default())
        .timer(PollTimer)
        .grace(Duration::from_secs(3600))
        .build();

    let keeper = idle.lease(0).expect("infallible");
    let shared = nanos_per_op(ITERATIONS, || {
        let lease = idle.lease(0).expect("infallible");
        black_box(&lease);
    });
    report("someone else holds it (refcount bump)", shared);
    drop(keeper);

    let churn_poll = nanos_per_op(ITERATIONS, || {
        // 0 -> 1 -> 0 every iteration: cancels the armed teardown on the way up
        // and arms a fresh one on the way down. This is the frame-loop path.
        let lease = idle.lease(0).expect("infallible");
        black_box(&lease);
    });
    report("0 -> 1 -> 0, PollTimer (bookkeeping only)", churn_poll);

    // The same thing with the *default* timer, which is what a reader gets if
    // they do not choose one. Arming a teardown now also takes the timer's lock
    // and notifies its condvar, and the woken thread races back to re-read the
    // deadline. That is a real cost, and hiding it would flatter the crate.
    let threaded = Pool::builder(Counter::default())
        .timer(ThreadTimer::new())
        .grace(Duration::from_secs(3600))
        .build();
    let churn_thread = nanos_per_op(TIMER_ITERATIONS, || {
        let lease = threaded.lease(0).expect("infallible");
        black_box(&lease);
    });
    report("0 -> 1 -> 0, ThreadTimer (default)", churn_thread);
    report(
        "  ...of which is the timer's condvar",
        churn_thread - churn_poll,
    );

    println!(
        "\n   at {WIDGETS} leases per frame that is {:.1} us, or {:.2}% of a 16.7ms frame",
        churn_thread * WIDGETS as f64 / 1000.0,
        churn_thread * WIDGETS as f64 / FRAME_BUDGET_NS * 100.0
    );
}

/// Section 2: the pool is one mutex. This is the number that decides whether
/// that was a reasonable design for your workload.
fn contention() {
    println!("\n== 2. under contention: one mutex, {THREADS} threads ==");

    let contended = Arc::new(
        Pool::builder(Counter::default())
            .timer(PollTimer)
            .grace(Duration::from_secs(3600))
            .build(),
    );

    for (label, distinct) in [("all threads on one key", false), ("one key each", true)] {
        let start = Instant::now();
        let mut handles = Vec::new();
        for thread_id in 0..THREADS {
            let pool = Arc::clone(&contended);
            let key = if distinct { thread_id } else { 0 };
            handles.push(thread::spawn(move || {
                // Each thread keeps its key warm, so the measured path is the
                // contended refcount bump rather than a subscribe storm.
                let keeper = pool.lease(key).expect("infallible");
                for _ in 0..PER_THREAD {
                    let lease = pool.lease(key).expect("infallible");
                    black_box(&lease);
                }
                drop(keeper);
            }));
        }
        for handle in handles {
            handle.join().expect("worker panicked");
        }

        let total = start.elapsed();
        let operations = THREADS * PER_THREAD;
        report(label, total.as_nanos() as f64 / operations as f64);
        println!(
            "   {:<44} {:>7.1} M leases/sec",
            "",
            operations as f64 / total.as_secs_f64() / 1_000_000.0
        );
    }

    // Read this against section 1 rather than in isolation: four threads do not
    // go four times faster, and splitting them onto four distinct keys barely
    // helps. The pool is a single mutex, so contended throughput lands near the
    // uncontended single-thread rate. That is the honest ceiling. If you need
    // past it, shard by key into several pools — the crate will not do it for
    // you.
    println!("   (four threads, roughly one thread's throughput: one lock)");
}

/// Section 3: the part that is a count rather than a measurement, and is
/// therefore asserted.
fn calls_avoided() {
    println!("\n== 3. the calls that never happened ==");
    println!(
        "   {FRAMES} frames ({} seconds of 60fps UI), {WIDGETS} widgets per frame,",
        FRAMES / 60
    );
    println!("   sharing {CHANNELS} upstream subscriptions between them.");
    println!("   Virtual clock, so these counts are exact and cannot flake.");

    // The baseline is this same crate with the debounce switched off, not a
    // hand-written strawman: `grace(ZERO)` tears down inline on the last drop,
    // which is precisely what plain refcounting does.
    let naive = run_frames(Duration::ZERO, &ManualTimer::new());
    let debounced = run_frames(Duration::from_millis(50), &ManualTimer::new());

    println!("\n   {:<30} {:>10} {:>12}", "", "subscribe", "unsubscribe");
    println!(
        "   {:<30} {:>10} {:>12}",
        "plain refcount (grace ZERO)", naive.0, naive.1
    );
    println!(
        "   {:<30} {:>10} {:>12}",
        "sublease (grace 50ms)", debounced.0, debounced.1
    );

    // Every widget releases and retakes its interest each frame, so a plain
    // refcount tears each channel down and rebuilds it once per frame. Nothing
    // here is an estimate.
    assert_eq!(naive, (FRAMES * CHANNELS, FRAMES * CHANNELS));
    assert_eq!(debounced, (CHANNELS, CHANNELS));

    let saved = (naive.0 + naive.1) - (debounced.0 + debounced.1);
    println!("\n   upstream calls avoided over {FRAMES} frames: {saved}");
    println!("   Whatever one of those costs you, that is the saving. The pool's");
    println!("   own overhead is section 1; weigh the two against each other.");
}

/// Ten seconds of a 60fps UI: every frame builds twenty widgets, each taking a
/// lease, and tears them all down again at the end of the frame.
///
/// Returns `(subscribes, unsubscribes)` that reached the transport.
fn run_frames(grace: Duration, clock: &ManualTimer) -> (usize, usize) {
    let pool = Pool::builder(Counter::default())
        .timer(clock.clone())
        .grace(grace)
        .build();

    for _frame in 0..FRAMES {
        let widgets: Vec<_> = (0..WIDGETS)
            .map(|widget| pool.lease(widget % CHANNELS).expect("infallible"))
            .collect();
        drop(widgets);
        clock.advance(Duration::from_millis(16));
    }

    // Settle: let the last frame's grace period elapse so both configurations
    // are compared at rest.
    clock.advance(Duration::from_secs(1));
    pool.transport().calls()
}
