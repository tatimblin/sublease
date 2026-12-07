//! A pool over a **real TCP socket**, speaking a Postgres-shaped
//! `LISTEN`/`NOTIFY` protocol.
//!
//! ```text
//! cargo run --example listen_notify
//! ```
//!
//! Every other example in this crate drives a transport that is a mutex and a
//! hash set, which proves the pool's bookkeeping and nothing else. Here the
//! subscription state lives on the other side of a `TcpStream` — a server on
//! `127.0.0.1` with its own accounting, which does not share a single line of
//! memory with the pool and which rejects a duplicate `LISTEN` the way a real
//! one effectively would. **Every assertion below is on a number the server
//! reported back over the wire**, not on the pool's opinion of itself.
//!
//! It also shows the transport shape the [`Transport`] docs recommend and no
//! other example demonstrates: `subscribe` does not do I/O, it *enqueues* onto a
//! writer thread and returns. That matters because the pool holds its lock
//! across these calls.
//!
//! What to look for in the output:
//!
//! 1. Three panels, two channels, and the server reports **two** `LISTEN`s.
//! 2. A panel closing does not stop the surviving one receiving its `EVENT`.
//! 3. One hundred open/close cycles add **zero** commands to the socket.
//! 4. Abandoning a channel for real does send `UNLISTEN`, a grace period later,
//!    and the server ends the run holding nothing.
//!
//! The final tally is 103 leases taken and 4 commands written to the socket.
//!
//! [`Transport`]: sublease::Transport

use std::collections::HashSet;
use std::error::Error;
use std::fmt;
use std::io::{BufRead, BufReader, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use sublease::{error_channel, Pool, Transport};

/// A full second is a ridiculous debounce — a real one is tens of milliseconds,
/// as [`sublease::DEFAULT_GRACE`] has it. It is oversized here for one reason:
/// the churn loop in step 3 only means something if it finishes inside a single
/// grace period, and a second is comfortably outside any scheduler stall a
/// loaded CI runner can produce. The cost is that step 4 waits a real second.
const GRACE: Duration = Duration::from_secs(1);

/// Upper bound on any wait for a server reply. Nothing here ever *sleeps* for a
/// fixed duration and then assumes; every wait is for a specific line arriving,
/// and this is only the point at which we would rather fail than hang.
const PATIENCE: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------------------
// The server. Another thread, reachable only through a socket.
// ---------------------------------------------------------------------------

/// Serve exactly one connection until the client hangs up.
///
/// The protocol is line-based and deliberately unforgiving:
///
/// | Command | Reply |
/// |---|---|
/// | `LISTEN <ch>` | `OK LISTEN <ch>`, or `ERR` if already listening |
/// | `UNLISTEN <ch>` | `OK UNLISTEN <ch>`, or `ERR` if not listening |
/// | `NOTIFY <ch> <payload>` | an `EVENT` line first, if listening, then `OK` |
/// | `STATUS` | `OK STATUS live=<n> listens=<n> unlistens=<n>` |
///
/// `listens` and `unlistens` are cumulative totals, and they are the evidence
/// this example runs on: they count what actually reached the server, which no
/// amount of bookkeeping on the client side can fake.
fn serve(listener: &TcpListener) -> std::io::Result<()> {
    let (stream, _) = listener.accept()?;
    let mut out = stream.try_clone()?;
    let incoming = BufReader::new(stream);

    let mut live: HashSet<String> = HashSet::new();
    let (mut listens, mut unlistens) = (0usize, 0usize);

    for request in incoming.lines() {
        let request = request?;
        let mut word = request.split_whitespace();
        let reply = match (word.next(), word.next()) {
            (Some("LISTEN"), Some(channel)) => {
                listens += 1;
                if live.insert(channel.to_owned()) {
                    format!("OK LISTEN {channel}")
                } else {
                    // The pool promises this cannot happen. If it ever does,
                    // the client turns this line into a panic.
                    format!("ERR duplicate LISTEN {channel}")
                }
            }
            (Some("UNLISTEN"), Some(channel)) => {
                unlistens += 1;
                if live.remove(channel) {
                    format!("OK UNLISTEN {channel}")
                } else {
                    format!("ERR UNLISTEN of unheld {channel}")
                }
            }
            (Some("NOTIFY"), Some(channel)) => {
                // Stands in for some other session doing `NOTIFY`: the server
                // delivers it only to connections that are listening.
                if live.contains(channel) {
                    let payload = word.collect::<Vec<_>>().join(" ");
                    writeln!(out, "EVENT {channel} {payload}")?;
                }
                format!("OK NOTIFY {channel}")
            }
            (Some("STATUS"), _) => format!(
                "OK STATUS live={} listens={listens} unlistens={unlistens}",
                live.len()
            ),
            _ => format!("ERR unparseable {request}"),
        };
        writeln!(out, "{reply}")?;
        out.flush()?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// The client half: a writer thread, a reader thread, and the transport
// ---------------------------------------------------------------------------

/// A reply to something we sent. `Err` never appears in a healthy run.
#[derive(Debug)]
enum Ack {
    Ok(String),
    Err(String),
}

/// What can go wrong issuing a command. Only one thing can, here: the writer
/// thread is gone, which means the connection is finished.
#[derive(Debug)]
struct Disconnected;

impl fmt::Display for Disconnected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("connection closed")
    }
}

impl Error for Disconnected {}

/// The transport: one end of a channel to the thread that owns the socket.
///
/// This is the shape [`Transport`]'s docs ask for. The pool calls `subscribe`
/// and `unsubscribe` **with its lock held**, so doing a socket write and
/// waiting for an ack in here would stall leases for unrelated channels for a
/// network round trip. Enqueueing is a move and a wakeup.
///
/// The consequence, worth understanding before copying this: `subscribe`
/// returning `Ok` means *the command is queued*, not *the server has agreed*.
/// The pool's `is_subscribed` is therefore a statement of intent that the
/// server catches up with. Everything this example asserts on is the server's
/// side of that, read back after the queue has drained.
struct Session {
    commands: Sender<String>,
}

impl Transport for Session {
    type Key = String;
    type Error = Disconnected;

    fn subscribe(&self, channel: &String) -> Result<(), Disconnected> {
        println!("   queue -> LISTEN {channel}");
        self.commands
            .send(format!("LISTEN {channel}"))
            .map_err(|_| Disconnected)
    }

    fn unsubscribe(&self, channel: &String) -> Result<(), Disconnected> {
        println!("   queue -> UNLISTEN {channel}");
        self.commands
            .send(format!("UNLISTEN {channel}"))
            .map_err(|_| Disconnected)
    }
}

/// Drain replies until one whose text starts with `prefix` arrives.
///
/// Because the writer sends on one ordered channel and the server replies to
/// every command exactly once in order, this is a synchronisation point and not
/// a guess: once the reply to command *n* is in hand, every earlier command has
/// been processed.
fn await_ack(acks: &Receiver<Ack>, prefix: &str) -> String {
    loop {
        match acks.recv_timeout(PATIENCE) {
            Ok(Ack::Ok(text)) if text.starts_with(prefix) => return text,
            Ok(Ack::Ok(_)) => {}
            // The server only says ERR when the command stream broke a rule it
            // enforces: a duplicate LISTEN, or an UNLISTEN of something it does
            // not hold. Those are precisely the bugs the pool exists to prevent.
            Ok(Ack::Err(text)) => panic!("server rejected a command: {text}"),
            Err(reason) => panic!("no `{prefix}` reply within {PATIENCE:?}: {reason}"),
        }
    }
}

/// Ask the server what it is holding. Returns `(live, listens, unlistens)`.
fn status(commands: &Sender<String>, acks: &Receiver<Ack>) -> (usize, usize, usize) {
    commands.send("STATUS".to_owned()).expect("writer is gone");
    let text = await_ack(acks, "STATUS ");

    let mut numbers = text.split_whitespace().skip(1).map(|field| {
        field
            .split_once('=')
            .and_then(|(_, value)| value.parse().ok())
            .expect("malformed STATUS field")
    });
    let mut next = || numbers.next().expect("short STATUS line");
    (next(), next(), next())
}

/// Everything the client half needs: the socket, the two inbound streams the
/// reader splits the server's lines into, the outbound command channel, and the
/// threads to retire at the end.
struct Wiring {
    socket: TcpStream,
    acks: Receiver<Ack>,
    events: Receiver<String>,
    commands: Sender<String>,
    threads: Vec<JoinHandle<()>>,
}

/// Start the server, connect to it, and put a reader and a writer around the
/// socket. The writer is what makes `Transport::subscribe` cheap.
fn wire_up() -> Wiring {
    // Port 0: the OS picks a free one, so nothing collides with whatever else
    // is on the machine or with a parallel CI job.
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");
    let server = thread::Builder::new()
        .name("listen-notify-server".to_owned())
        .spawn(move || serve(&listener).expect("server"))
        .expect("spawn server");

    let socket = TcpStream::connect(addr).expect("connect");
    println!("connected to {addr} over TCP");

    // Reader thread: splits the server's lines into replies and events.
    let (ack_tx, acks) = mpsc::channel();
    let (event_tx, events) = mpsc::channel();
    let read_half = socket.try_clone().expect("clone socket");
    let reader = thread::Builder::new()
        .name("listen-notify-reader".to_owned())
        .spawn(move || {
            for line in BufReader::new(read_half).lines() {
                let Ok(line) = line else { return };
                if let Some(rest) = line.strip_prefix("OK ") {
                    let _ = ack_tx.send(Ack::Ok(rest.to_owned()));
                } else if let Some(rest) = line.strip_prefix("ERR ") {
                    let _ = ack_tx.send(Ack::Err(rest.to_owned()));
                } else if let Some(rest) = line.strip_prefix("EVENT ") {
                    let _ = event_tx.send(rest.to_owned());
                }
            }
        })
        .expect("spawn reader");

    // Writer thread: the only thing that touches the socket's write half, so
    // `Transport::subscribe` never blocks on I/O under the pool's lock.
    let (commands, outbound) = mpsc::channel::<String>();
    let mut write_half = socket.try_clone().expect("clone socket");
    let writer = thread::Builder::new()
        .name("listen-notify-writer".to_owned())
        .spawn(move || {
            for command in outbound {
                if writeln!(write_half, "{command}").is_err() || write_half.flush().is_err() {
                    return;
                }
            }
        })
        .expect("spawn writer");

    Wiring {
        socket,
        acks,
        events,
        commands,
        threads: vec![writer, reader, server],
    }
}

fn main() {
    let Wiring {
        socket,
        acks,
        events,
        commands,
        threads,
    } = wire_up();

    let (sink, leaks) = error_channel();
    let pool = Pool::builder(Session {
        commands: commands.clone(),
    })
    .grace(GRACE)
    .on_error(sink)
    .build();

    let orders = "orders_changed".to_owned();
    let inventory = "inventory_changed".to_owned();

    println!("\n== 1. three dashboard panels, two channels ==");
    println!("  [OrderFeed]    wants {orders}");
    let order_feed = pool.lease(orders.clone()).expect("lease");
    println!("  [RevenueTile]  wants {orders}");
    let revenue_tile = pool.lease(orders.clone()).expect("lease");
    println!("  [StockTable]   wants {inventory}");
    let stock_table = pool.lease(inventory.clone()).expect("lease");

    let (live, listens, unlistens) = status(&commands, &acks);
    println!("   server holds {live} channels after {listens} LISTEN, {unlistens} UNLISTEN");
    assert_eq!(listens, 2, "three panels must not produce three LISTENs");
    assert_eq!(live, 2);
    assert_eq!(unlistens, 0);

    println!("\n== 2. a panel closes; the other must keep receiving ==");
    drop(order_feed);
    println!("  [OrderFeed]    closed");
    commands
        .send(format!("NOTIFY {orders} order 4711 shipped"))
        .expect("writer is gone");
    let event = events.recv_timeout(PATIENCE).expect("no EVENT arrived");
    println!("  [RevenueTile]  still received: EVENT {event}");
    assert!(
        event.starts_with(&orders),
        "sibling interference: the surviving panel went silent"
    );

    println!("\n== 3. one hundred open/close cycles on an unheld channel ==");
    drop(stock_table);
    println!("  [StockTable]   closed, so {inventory} now has no holder at all");
    let before = status(&commands, &acks).1;
    for _cycle in 0..100 {
        // Each iteration drives the refcount 0 -> 1 -> 0: the lease cancels the
        // armed teardown, the drop arms a fresh one. None of it reaches the
        // socket, because none of it outlives the grace period.
        let panel = pool.lease(inventory.clone()).expect("lease");
        drop(panel);
    }
    let (live, listens, unlistens) = status(&commands, &acks);
    println!(
        "   commands the server saw during those 100 cycles: {}",
        (listens - before) + unlistens
    );
    assert_eq!(listens, before, "churn reached the socket");
    assert_eq!((live, unlistens), (2, 0));

    println!("\n== 4. abandoning both channels for real ==");
    drop(revenue_tile);
    println!("  [RevenueTile]  closed; nothing holds either channel now");
    println!("   waiting out the {GRACE:?} grace period...");
    // Not a sleep: this blocks until the two UNLISTEN replies land, however
    // long the timer thread and the network actually take.
    await_ack(&acks, "UNLISTEN ");
    await_ack(&acks, "UNLISTEN ");

    let (live, listens, unlistens) = status(&commands, &acks);
    println!("   server now holds {live} channels");
    assert_eq!((live, listens, unlistens), (0, 2, 2));
    assert!(leaks.try_recv().is_err(), "a teardown failed");

    println!("\n== tally, as counted by the server ==");
    println!("   leases taken over the run:   103");
    println!("   commands that reached TCP:   {}", listens + unlistens);
    println!("   channels left open:          {live}");

    drop(pool);
    drop(commands);
    // Everything client-side is finished; close the socket so the reader and
    // the server both see EOF and retire.
    let _ = socket.shutdown(Shutdown::Both);
    for thread in threads {
        thread.join().expect("a helper thread panicked");
    }
    println!("\ndone.");
}
