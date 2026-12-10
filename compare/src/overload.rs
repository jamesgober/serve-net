//! The blocking pool under connection overload (NFR-6, T-24): how its
//! default soft cap holds when ten times as many clients as it has seats
//! want one.
//!
//! On the blocking driver every open connection holds a thread, so the
//! offered load that matters is connections. The server runs the pool at its
//! default size (256 threads) with a service that takes `SERVICE` per
//! request, and the per-source cap lifted (every client here is 127.0.0.1).
//! Three phases per headroom setting:
//!
//! - unloaded: `CALM` clients, each a keep-alive connection sending one
//!   request every `INTERVAL`; the p50 and p99 of a request.
//! - overload: ten clients per seat. A client that gets a seat sends one
//!   request every `INTERVAL` as before; one refused with 503 closes and
//!   tries again after `RETRY`, ignoring `Retry-After` (a client that does
//!   not back off is the worst case). The p99 of the admitted requests, and
//!   how every attempt ended: a seat, a 503, a reset or close with no answer,
//!   a connect error, or no answer within `ANSWER`.
//! - refusals: the seats held by clients that keep their connections busy,
//!   and `FLOOD` threads that connect, ask, and close as fast as they can;
//!   the server's CPU time (user and system, from `/proc`) per refusal, less
//!   what the holders cost alone.
//!
//! ```text
//! taskset -c 8-31 cargo run --release -- overload 0-7
//! ```

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use crate::response_len;

const POOL: u16 = 256;
const SERVICE: Duration = Duration::from_millis(2);
const INTERVAL: Duration = Duration::from_millis(10);
const CALM: usize = 100;
const RETRY: Duration = Duration::from_millis(100);
const ANSWER: Duration = Duration::from_secs(5);
const FLOOD: usize = 32;
const WARM: Duration = Duration::from_secs(2);
const RUN: Duration = Duration::from_secs(10);
const GET: &[u8] = b"GET / HTTP/1.1\r\nHost: overload\r\n\r\n";

/// `overload-server ADDR HEADROOM`: the blocking pool at its default size;
/// a headroom of 0 keeps serve-net's default.
pub fn server(addr: SocketAddr, headroom: u32) {
    use serve_net::{Limits, ListenerSpec, Server, Workers};
    let mut limits = Limits::new();
    if headroom > 0 {
        limits = limits.hard_cap_headroom(headroom);
    }
    let running = Server::builder()
        .listener(ListenerSpec::tcp("overload", addr.to_string()))
        .workers(Workers::blocking(POOL))
        .limits(limits)
        .transport_limits(
            serve_net::net_io::Limits::builder()
                // Every client is 127.0.0.1: the per-source cap goes up to
                // the global hard cap, the most net-io allows.
                .max_per_source(hard(headroom), serve_net::net_io::PrefixPolicy::DEFAULT)
                .build()
                .expect("transport limits"),
        )
        .serve(serve_net::handler(|_req, reply| {
            std::thread::sleep(SERVICE);
            reply
                .status(200)
                .header("content-type", "text/plain")
                .body_static(b"hello world");
        }))
        .expect("overload server");
    if std::env::var_os("OVERLOAD_STATS").is_some() {
        let t = Instant::now();
        loop {
            std::thread::sleep(Duration::from_secs(1));
            eprintln!(
                "{:>4} s: {:?} {:?}",
                t.elapsed().as_secs(),
                running.stats(),
                running.health()
            );
        }
    }
    running.wait();
}

/// The soft cap serve-net picks for the pool and a headroom (0: default),
/// as `connection_caps` does.
fn seats(headroom: u32) -> usize {
    let pool = u32::from(POOL);
    let h = if headroom > 0 {
        headroom
    } else {
        (pool / 8).max(16)
    };
    (pool - h.min(pool / 4)) as usize
}

/// net-io's hard cap for that soft cap, as `connection_caps` sets it.
fn hard(headroom: u32) -> u32 {
    let soft = seats(headroom) as u32;
    let h = if headroom > 0 {
        headroom
    } else {
        (soft / 8).max(16)
    };
    soft + h
}

#[derive(Default)]
struct Tally {
    seated: AtomicU64,
    refused: AtomicU64,
    reset: AtomicU64,
    connect_failed: AtomicU64,
    no_answer: AtomicU64,
    dropped: AtomicU64,
    answered: AtomicU64,
    closed_by_server: AtomicU64,
}

thread_local! {
    static LAST: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
}
static DEBUGGED: AtomicU64 = AtomicU64::new(0);

/// With `OVERLOAD_DEBUG` set, the first four drops print the reply before them.
fn debug_drop(what: &str) {
    if std::env::var_os("OVERLOAD_DEBUG").is_some() && DEBUGGED.fetch_add(1, Relaxed) < 4 {
        LAST.with(|l| eprintln!("drop ({what}) after: {:?}", l.borrow()));
    }
}

enum Answer {
    /// The status, and whether the reply carried the close signal.
    Status(u16, bool),
    Closed,
    Timeout,
}

fn ask(s: &mut TcpStream, buf: &mut Vec<u8>) -> Answer {
    if s.write_all(GET).is_err() {
        return Answer::Closed;
    }
    buf.clear();
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(len) = response_len(buf) {
            let head = String::from_utf8_lossy(&buf[..len]).to_ascii_lowercase();
            let status = head.get(9..12).and_then(|s| s.parse().ok()).unwrap_or(0);
            let close = head.contains("\r\nconnection: close");
            if std::env::var_os("OVERLOAD_DEBUG").is_some() {
                LAST.with(|l| l.borrow_mut().clone_from(&head));
            }
            buf.drain(..len);
            return Answer::Status(status, close);
        }
        match s.read(&mut chunk) {
            Ok(0) => return Answer::Closed,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                return Answer::Timeout;
            }
            Err(_) => return Answer::Closed,
        }
    }
}

/// One client until `until`: a seat if it can get one, requests every
/// `INTERVAL` on it, latencies after `measure_from` in microseconds.
fn client(
    addr: SocketAddr,
    measure_from: Instant,
    until: Instant,
    tally: &Tally,
    hold: bool,
) -> Vec<u32> {
    let mut lat = Vec::new();
    let mut buf = Vec::with_capacity(4096);
    while Instant::now() < until {
        let Ok(mut s) = TcpStream::connect_timeout(&addr, ANSWER) else {
            tally.connect_failed.fetch_add(1, Relaxed);
            std::thread::sleep(RETRY);
            continue;
        };
        let _ = s.set_nodelay(true);
        let _ = s.set_read_timeout(Some(ANSWER));
        let mut first = true;
        // What to wait before the next connection: `RETRY` after a refusal
        // or a failure, the rest of the interval after the close signal (a
        // client that closes on it opens again when it next has a request).
        let pause = loop {
            let t0 = Instant::now();
            let tick = t0 + if hold { INTERVAL / 4 } else { INTERVAL };
            match ask(&mut s, &mut buf) {
                Answer::Status(200, close) => {
                    if first {
                        tally.seated.fetch_add(1, Relaxed);
                        first = false;
                    }
                    tally.answered.fetch_add(1, Relaxed);
                    if t0 >= measure_from && t0 < until {
                        lat.push(u32::try_from(t0.elapsed().as_micros()).unwrap_or(u32::MAX));
                    }
                    if close {
                        // The pool asked for the seat back (above 90% busy).
                        tally.closed_by_server.fetch_add(1, Relaxed);
                        break tick.saturating_duration_since(Instant::now());
                    }
                }
                Answer::Status(..) => {
                    tally.refused.fetch_add(1, Relaxed);
                    break RETRY;
                }
                Answer::Closed if first => {
                    tally.reset.fetch_add(1, Relaxed);
                    break RETRY;
                }
                Answer::Timeout if first => {
                    tally.no_answer.fetch_add(1, Relaxed);
                    break RETRY;
                }
                Answer::Closed => {
                    debug_drop("closed");
                    tally.dropped.fetch_add(1, Relaxed);
                    break RETRY;
                }
                Answer::Timeout => {
                    debug_drop("timeout");
                    tally.dropped.fetch_add(1, Relaxed);
                    break RETRY;
                }
            }
            if Instant::now() >= until {
                return lat;
            }
            if let Some(wait) = tick.checked_duration_since(Instant::now()) {
                std::thread::sleep(wait);
            }
        };
        drop(s);
        std::thread::sleep(pause);
    }
    lat
}

/// Connect, ask, close, as fast as possible; counts 503s.
fn flood(addr: SocketAddr, until: Instant, tally: &Tally) {
    let mut buf = Vec::with_capacity(4096);
    while Instant::now() < until {
        let Ok(mut s) = TcpStream::connect_timeout(&addr, ANSWER) else {
            tally.connect_failed.fetch_add(1, Relaxed);
            continue;
        };
        let _ = s.set_nodelay(true);
        let _ = s.set_read_timeout(Some(ANSWER));
        match ask(&mut s, &mut buf) {
            Answer::Status(200, _) => {
                tally.seated.fetch_add(1, Relaxed);
            }
            Answer::Status(..) => {
                tally.refused.fetch_add(1, Relaxed);
            }
            Answer::Closed => {
                tally.reset.fetch_add(1, Relaxed);
            }
            Answer::Timeout => {
                tally.no_answer.fetch_add(1, Relaxed);
            }
        }
    }
}

fn spawn<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> std::thread::JoinHandle<T> {
    std::thread::Builder::new()
        .stack_size(128 * 1024)
        .spawn(f)
        .expect("a client thread")
}

/// `clients` clients for `WARM + RUN`; the latencies of the last `RUN`.
fn phase(addr: SocketAddr, clients: usize, tally: &Arc<Tally>) -> Vec<u32> {
    let start = Instant::now();
    let measure_from = start + WARM;
    let until = measure_from + RUN;
    let handles: Vec<_> = (0..clients)
        .map(|_| {
            let tally = tally.clone();
            spawn(move || client(addr, measure_from, until, &tally, false))
        })
        .collect();
    let mut lat = Vec::new();
    for h in handles {
        lat.extend(h.join().expect("a client panicked"));
    }
    lat.sort_unstable();
    lat
}

fn pct(lat: &[u32], p: f64) -> f64 {
    if lat.is_empty() {
        return f64::NAN;
    }
    let i = ((lat.len() as f64 * p).ceil() as usize).clamp(1, lat.len()) - 1;
    f64::from(lat[i]) / 1000.0
}

/// User and system CPU ticks of `pid` (100 per second on Linux).
fn ticks(pid: u32) -> (u64, u64) {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let rest = stat.rsplit_once(')').map_or("", |r| r.1);
    let f: Vec<&str> = rest.split_whitespace().collect();
    let get = |i: usize| f.get(i).and_then(|v| v.parse().ok()).unwrap_or(0);
    (get(11), get(12))
}

fn start(port: u16, headroom: u32, cpus: Option<&str>) -> Child {
    let exe = std::env::current_exe().expect("own path");
    let addr = format!("127.0.0.1:{port}");
    let mut cmd = match cpus {
        Some(list) => {
            let mut c = Command::new("taskset");
            c.arg("-c").arg(list).arg(&exe);
            c
        }
        None => Command::new(&exe),
    };
    let child = cmd
        .args(["overload-server", &addr, &headroom.to_string()])
        .stdout(Stdio::null())
        .spawn()
        .expect("start the server");
    let target: SocketAddr = addr.parse().unwrap();
    let t = Instant::now();
    while TcpStream::connect(target).is_err() {
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "the server did not start"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // Let the probe connection's thread come back.
    std::thread::sleep(Duration::from_millis(200));
    child
}

/// Every phase for each headroom: serve-net's default first, then 8 and 64.
pub fn run(cpus: Option<&str>) {
    println!(
        "pool {POOL} threads; service {} ms; a request every {} ms per client; retry after a refusal {} ms; {} s measured after {} s warm-up; server CPUs {}\n",
        SERVICE.as_millis(),
        INTERVAL.as_millis(),
        RETRY.as_millis(),
        RUN.as_secs(),
        WARM.as_secs(),
        cpus.unwrap_or("unpinned")
    );
    println!(
        "| Headroom | Seats | Unloaded p50 / p99 ms | Clients | Admitted p50 / p99 ms | Requests answered | Attempts: seated / 503 / reset / no answer / connect failed | Seats given back on the close signal / dropped | Server CPU per refusal, user + system us |"
    );
    println!("|---|---|---|---|---|---|---|---|---|");
    let mut port = 9_600;
    // OVERLOAD_HEADROOMS=0,8 picks rows (0 is the default).
    let rows: Vec<u32> = std::env::var("OVERLOAD_HEADROOMS").map_or_else(
        |_| vec![0, 8, 64],
        |v| v.split(',').filter_map(|h| h.trim().parse().ok()).collect(),
    );
    for headroom in rows {
        port += 1;
        let seats = seats(headroom);
        let mut child = start(port, headroom, cpus);
        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

        let calm = Arc::new(Tally::default());
        let base = phase(addr, CALM, &calm);
        std::thread::sleep(Duration::from_secs(2));

        let clients = seats * 10;
        let over = Arc::new(Tally::default());
        let loaded = phase(addr, clients, &over);
        std::thread::sleep(Duration::from_secs(6));

        // Refusals: hold every seat, measure the holders alone, then flood.
        let stop_at = Instant::now() + WARM + RUN + RUN + Duration::from_secs(4);
        let holders_tally = Arc::new(Tally::default());
        let holders: Vec<_> = (0..seats)
            .map(|_| {
                let t = holders_tally.clone();
                spawn(move || client(addr, stop_at, stop_at, &t, true))
            })
            .collect();
        std::thread::sleep(WARM);
        let (u0, s0) = ticks(child.id());
        std::thread::sleep(RUN);
        let (u1, s1) = ticks(child.id());
        let flood_tally = Arc::new(Tally::default());
        let flood_until = Instant::now() + RUN;
        let floods: Vec<_> = (0..FLOOD)
            .map(|_| {
                let t = flood_tally.clone();
                spawn(move || flood(addr, flood_until, &t))
            })
            .collect();
        for f in floods {
            let _ = f.join();
        }
        let (u2, s2) = ticks(child.id());
        for h in holders {
            let _ = h.join();
        }
        let refusals = flood_tally.refused.load(Relaxed).max(1) as f64;
        // Ticks are 10 ms; the holders' own cost over the same time comes off.
        let user = ((u2 - u1) as f64 - (u1 - u0) as f64).max(0.0) * 10_000.0 / refusals;
        let sys = ((s2 - s1) as f64 - (s1 - s0) as f64).max(0.0) * 10_000.0 / refusals;

        let _ = child.kill();
        let _ = child.wait();
        let label = if headroom == 0 {
            "default".to_owned()
        } else {
            headroom.to_string()
        };
        println!(
            "| {label} | {seats} | {:.2} / {:.2} | {clients} | {:.2} / {:.2} | {} | {} / {} / {} / {} / {} | {} / {} | {user:.1} + {sys:.1} ({} refusals, {} reset, {} no answer, {} seated) |",
            pct(&base, 0.5),
            pct(&base, 0.99),
            pct(&loaded, 0.5),
            pct(&loaded, 0.99),
            over.answered.load(Relaxed),
            over.seated.load(Relaxed),
            over.refused.load(Relaxed),
            over.reset.load(Relaxed),
            over.no_answer.load(Relaxed),
            over.connect_failed.load(Relaxed),
            over.closed_by_server.load(Relaxed),
            over.dropped.load(Relaxed),
            flood_tally.refused.load(Relaxed),
            flood_tally.reset.load(Relaxed),
            flood_tally.no_answer.load(Relaxed),
            flood_tally.seated.load(Relaxed),
        );
        if calm.refused.load(Relaxed) + calm.reset.load(Relaxed) + calm.dropped.load(Relaxed) > 0 {
            println!("  (the unloaded phase saw refusals or resets)");
        }
    }
}
