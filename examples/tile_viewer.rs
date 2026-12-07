//! A pool with **nothing running behind it**: `PollTimer`, one thread, and a
//! frame loop that drives teardown itself.
//!
//! ```text
//! cargo run --example tile_viewer
//! ```
//!
//! "Runtime-agnostic, no required dependencies, no executor" is one of this
//! crate's headline claims, and every other runnable artifact in the repository
//! either spawns a [`ThreadTimer`] or uses the test-only
//! [`ManualTimer`](sublease::timer::ManualTimer). This is the mode for a game
//! loop, a `select!` reactor, an embedded target, or wasm — anywhere there is
//! no thread to spare and nothing may touch your transport behind your back.
//!
//! The scenario is a map viewer. The server streams updates per *tile*; the
//! camera shows a window of them; panning changes which tiles matter, and
//! panning back and forth is the churn.
//!
//! What to look for in the output:
//!
//! 1. **Proof of an absence.** Every lease is dropped, real time passes well
//!    beyond the grace period, and the tile is *still subscribed* — because
//!    nobody polled. If any thread existed behind the pool, that would not
//!    hold. One [`Pool::poll_expired`] call then tears it down.
//! 2. Six sweeps of the camera across the map fetch each tile **once**. The
//!    baseline it is compared against is not a strawman: it is the same code
//!    with the grace period switched off, which only refetches tiles that
//!    genuinely left the screen.
//! 3. `poll_expired()` hands back the instant of the next pending teardown,
//!    which is exactly what a loop wants as its next timeout.
//!
//! [`ThreadTimer`]: sublease::timer::ThreadTimer
//! [`Pool::poll_expired`]: sublease::Pool::poll_expired

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

use sublease::timer::PollTimer;
use sublease::{Lease, Pool, Transport};

/// Oversized on purpose. A real viewer would use tens of milliseconds; the pan
/// below is pure computation and takes well under a millisecond, and this needs
/// to stay comfortably longer than that for the fetch count in step 2 to mean
/// what it says even on a badly loaded machine.
const GRACE: Duration = Duration::from_millis(500);

/// Tile columns across the viewport, and rows down it.
const VIEWPORT: i32 = 3;
const ROWS: i32 = 2;

/// How far the camera travels, and how many times it goes back and forth.
const SPAN: i32 = 9;
const SWEEPS: usize = 6;

/// One streamed tile: `(column, row)`.
type Tile = (i32, i32);

// ---------------------------------------------------------------------------
// The tile server
// ---------------------------------------------------------------------------

/// Opening a tile stream is the expensive thing — a request, a server-side
/// cursor, a share of the connection's bandwidth. Panics rather than tolerating
/// a duplicate open, so a broken invariant surfaces here rather than as a
/// confusing number at the end.
#[derive(Debug, Default)]
struct TileServer {
    open: Mutex<HashSet<Tile>>,
    fetches: AtomicUsize,
    closes: AtomicUsize,
}

impl TileServer {
    fn fetches(&self) -> usize {
        self.fetches.load(Ordering::Relaxed)
    }

    fn closes(&self) -> usize {
        self.closes.load(Ordering::Relaxed)
    }
}

impl Transport for TileServer {
    type Key = Tile;
    type Error = Infallible;

    fn subscribe(&self, tile: &Tile) -> Result<(), Infallible> {
        assert!(
            self.open.lock().unwrap().insert(*tile),
            "tile {tile:?} opened twice"
        );
        self.fetches.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn unsubscribe(&self, tile: &Tile) -> Result<(), Infallible> {
        assert!(
            self.open.lock().unwrap().remove(tile),
            "tile {tile:?} closed while not open"
        );
        self.closes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

/// The tiles on screen when the camera's left edge is at `column`.
fn visible(column: i32) -> impl Iterator<Item = Tile> {
    (column..column + VIEWPORT).flat_map(|c| (0..ROWS).map(move |r| (c, r)))
}

/// The camera's path: left to right and back, `SWEEPS` times.
fn camera_path() -> Vec<i32> {
    let mut path = Vec::new();
    for sweep in 0..SWEEPS {
        if sweep % 2 == 0 {
            path.extend(0..=SPAN);
        } else {
            path.extend((0..=SPAN).rev());
        }
    }
    path
}

/// Run the camera along `path`, holding a lease on every visible tile, and
/// polling once per frame the way a real loop would.
///
/// Returns `(frames, leases taken)`.
fn pan(pool: &Pool<TileServer, PollTimer>, path: &[i32]) -> (usize, usize) {
    let mut held: Vec<Lease<TileServer, PollTimer>> = Vec::new();
    let mut taken = 0;

    for &column in path {
        // The new frame's leases are taken *before* the previous frame's are
        // released. That is what a retained-mode viewer that diffs its tile set
        // does, and it is deliberately the strongest version of the baseline
        // this is compared against: a tile that stays on screen is never
        // released at all, so the grace period gets no credit for it.
        let next: Vec<_> = visible(column)
            .map(|tile| pool.lease(tile).expect("infallible"))
            .collect();
        taken += next.len();
        held = next; // the old vector drops here

        // The entire wake-up mechanism. No thread, no task, no runtime.
        pool.poll_expired();
    }

    drop(held);
    (path.len(), taken)
}

// ---------------------------------------------------------------------------

fn main() {
    let pool = Pool::builder(TileServer::default())
        .timer(PollTimer)
        .grace(GRACE)
        .build();

    println!("\n== 1. nothing is running behind this pool ==");
    let probe = (99, 0);
    drop(pool.lease(probe).expect("infallible"));
    let idle = GRACE + GRACE / 5;
    println!("   one tile leased and released, then {idle:?} of real time passes");
    println!("   (the grace period is {GRACE:?}, so this is well past it)");
    thread::sleep(idle);
    println!("   still subscribed? {}", pool.is_subscribed(&probe));
    // This assertion is the point of the whole example. Nothing polled, so
    // nothing ran, so the teardown that was due long ago has not happened. A
    // background thread anywhere in the design would make this fail.
    assert!(
        pool.is_subscribed(&probe),
        "something tore this down without being asked"
    );

    let next = pool.poll_expired();
    println!(
        "   after one poll_expired(): subscribed = {}, next deadline = {next:?}",
        pool.is_subscribed(&probe)
    );
    assert!(!pool.is_subscribed(&probe));
    assert!(next.is_none(), "nothing else was pending");

    println!("\n== 2. six sweeps of the camera ==");
    let path = camera_path();
    let distinct: HashSet<Tile> = path.iter().flat_map(|c| visible(*c)).collect();
    println!("   viewport {VIEWPORT}x{ROWS} tiles, camera 0 -> {SPAN} and back, {SWEEPS} times");

    let (frames, taken) = pan(&pool, &path);
    let debounced = pool.transport().fetches() - 1; // less the probe tile above
    println!(
        "   {frames} frames, {taken} leases taken, {} distinct tiles seen",
        distinct.len()
    );

    // The baseline: identical code, identical camera path, grace switched off.
    // A tile that stays on screen is still never refetched; only one that
    // leaves and comes back is. That is the honest comparison.
    let naive_pool = Pool::builder(TileServer::default())
        .timer(PollTimer)
        .grace(Duration::ZERO)
        .build();
    pan(&naive_pool, &path);
    let naive = naive_pool.transport().fetches();

    println!(
        "\n   {:<34} {:>8}",
        "tile streams opened, grace ZERO", naive
    );
    println!(
        "   {:<34} {:>8}",
        "tile streams opened, sublease", debounced
    );
    assert_eq!(
        debounced,
        distinct.len(),
        "a tile was fetched more than once"
    );
    assert!(naive > debounced, "the baseline should refetch");
    println!(
        "   every tile fetched exactly once, against {} refetches avoided",
        naive - debounced
    );

    println!("\n== 3. poll_expired() tells you when to bother next ==");
    // The pan dropped its last frame's leases, so teardowns are armed.
    let deadline = pool.poll_expired().expect("teardowns are pending");
    let wait = deadline.saturating_duration_since(Instant::now());
    println!(
        "   {} tiles still open, next teardown due in {wait:?}",
        pool.len()
    );
    println!("   a real loop would pass that straight to its select/sleep timeout");
    assert!(!pool.is_empty());

    thread::sleep(wait);
    let after = pool.poll_expired();
    println!(
        "   slept until the deadline, polled once: {} tiles open, next = {after:?}",
        pool.len()
    );
    assert!(pool.is_empty(), "the deadline passed and we polled");
    assert!(after.is_none());
    println!(
        "   {} streams opened and {} closed over the whole run, on one thread",
        pool.transport().fetches(),
        pool.transport().closes()
    );

    println!("\ndone.");
}
