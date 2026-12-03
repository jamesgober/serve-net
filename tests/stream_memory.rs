//! 64 streamed replies of 100 MB each at once, over HTTP/1.1 (64
//! connections) and over HTTP/2 (64 streams on one connection): the live
//! heap stays flat while 6.4 GB moves, because a part is made only once the
//! client took the last one.
//!
//! Ignored by default: it moves 12.8 GB over loopback. Run it optimized:
//!
//! ```text
//! cargo test --release --all-features --test stream_memory -- --ignored --nocapture --test-threads 1
//! ```
//!
//! `SERVE_NET_STREAM_MB` sets the size of each reply (default 100).

#![cfg(feature = "http1")]

#[cfg(feature = "h2")]
#[path = "support/h2c.rs"]
mod h2c;

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serve_net::{Envelope, HttpReply, HttpRequest, HttpService, ListenerSpec, Outcome, Server};

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);

// SAFETY: forwards to the system allocator; the counter does not allocate.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size(), Ordering::Relaxed);
        // SAFETY: the caller's layout is passed on unchanged.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: `ptr` came from `alloc` above with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// `LIVE` counts the whole process: one measurement at a time.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

const STREAMS: usize = 64;
const PART: usize = 64 * 1024;
static BLOCK: [u8; PART] = [b'x'; PART];

fn size() -> u64 {
    std::env::var("SERVE_NET_STREAM_MB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100)
        * 1_000_000
}

/// `/{len}`: a sized reply of `len` bytes, in parts of 64 KiB.
struct Download;

impl HttpService for Download {
    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        let len: u64 = req.path()[1..].parse().unwrap();
        let mut stream = reply.stream_sized(len);
        let take = (len - stream.sent()).min(PART as u64) as usize;
        stream.send(&BLOCK[..take]);
        if stream.remaining() == Some(0) {
            Outcome::Done
        } else {
            Outcome::More
        }
    }
}

/// Samples the live heap against the bytes delivered until `done`.
struct Sampler {
    progress: AtomicU64,
    done: AtomicBool,
}

impl Sampler {
    fn new() -> Self {
        Sampler {
            progress: AtomicU64::new(0),
            done: AtomicBool::new(false),
        }
    }

    /// Runs `transfer`, sampling the heap every 2 ms; returns the highest
    /// live heap over the first and the second half of the bytes.
    fn measure(&self, total: u64, transfer: impl FnOnce(&Self)) -> (usize, usize) {
        let (mut first, mut second) = (0usize, 0usize);
        std::thread::scope(|scope| {
            let sampler = scope.spawn(|| {
                let (mut first, mut second) = (0usize, 0usize);
                while !self.done.load(Ordering::Relaxed) {
                    let live = LIVE.load(Ordering::Relaxed);
                    if self.progress.load(Ordering::Relaxed) < total / 2 {
                        first = first.max(live);
                    } else {
                        second = second.max(live);
                    }
                    std::thread::sleep(Duration::from_millis(2));
                }
                (first, second)
            });
            transfer(self);
            self.done.store(true, Ordering::Relaxed);
            (first, second) = sampler.join().unwrap();
        });
        (first, second)
    }
}

fn report(what: &str, before: usize, first: usize, second: usize, took: Duration, total: u64) {
    let rate = total as f64 / took.as_secs_f64() / 1e9;
    eprintln!(
        "{what}: {STREAMS} x {} MB in {:.1} s ({rate:.2} GB/s); live heap before {before}, \
         highest over the first half {first} (+{}), over the second half {second} (+{})",
        total / STREAMS as u64 / 1_000_000,
        took.as_secs_f64(),
        first.saturating_sub(before),
        second.saturating_sub(before),
    );
    // Flat: the second half holds no more than the first, give or take a
    // pool buffer; a reply that held its bytes would grow by gigabytes.
    assert!(
        second <= first + 2 * 1024 * 1024,
        "{what}: the heap grew with the bytes sent: {first} then {second}"
    );
    // Bounded: well under a megabyte a stream.
    assert!(
        second.max(first).saturating_sub(before) < STREAMS * 1024 * 1024,
        "{what}: {} bytes for {STREAMS} streams",
        second.max(first).saturating_sub(before)
    );
}

#[test]
#[ignore = "moves 6.4 GB over loopback"]
fn test_sized_streams_hold_flat_memory_over_http1() {
    let _alone = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .serve(Download)
        .unwrap();
    let addr = server.local_addr().unwrap();
    let len = size();
    let total = len * STREAMS as u64;
    let sampler = Sampler::new();
    let mut socks: Vec<TcpStream> = (0..STREAMS)
        .map(|_| {
            let s = TcpStream::connect(addr).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
            s
        })
        .collect();
    let before = LIVE.load(Ordering::Relaxed);
    let started = Instant::now();
    let (first, second) = sampler.measure(total, |sampler| {
        std::thread::scope(|scope| {
            for s in &mut socks {
                scope.spawn(move || {
                    s.write_all(format!("GET /{len} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes())
                        .unwrap();
                    let mut buf = vec![0u8; 64 * 1024];
                    let mut head = Vec::new();
                    let mut got = 0u64;
                    loop {
                        let n = s.read(&mut buf).unwrap();
                        assert!(n > 0, "closed after {got} bytes");
                        let body = if got == 0 && head.len() < 4096 {
                            head.extend_from_slice(&buf[..n]);
                            match head.windows(4).position(|w| w == b"\r\n\r\n") {
                                Some(end) => (head.len() - end - 4) as u64,
                                None => continue,
                            }
                        } else {
                            n as u64
                        };
                        got += body;
                        sampler.progress.fetch_add(body, Ordering::Relaxed);
                        if got >= len {
                            break;
                        }
                    }
                    assert_eq!(got, len);
                    let head = String::from_utf8_lossy(&head).to_ascii_lowercase();
                    assert!(head.contains(&format!("content-length: {len}")), "{head}");
                });
            }
        });
    });
    report("HTTP/1.1", before, first, second, started.elapsed(), total);
    drop(socks);
    let _ = server.drain(Duration::from_secs(2));
}

#[cfg(feature = "h2")]
#[test]
#[ignore = "moves 6.4 GB over loopback"]
fn test_sized_streams_hold_flat_memory_over_http2() {
    use h2_net::frame::SettingId;
    use serve_net::{EngineChoice, Ingress, Profile, ProfileId, ProxySource, TrustedProxies};

    let _alone = ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let server = Server::builder()
        .listener(
            ListenerSpec::tcp("edge", "127.0.0.1:0").ingress(Ingress::Proxy(
                ProxySource::forwarded_for(TrustedProxies::loopback()),
            )),
        )
        .profile(Profile::new(ProfileId(0)).engine(EngineChoice::Http1OrH2ByPreface))
        .serve(Download)
        .unwrap();
    let len = size();
    let total = len * STREAMS as u64;
    let sampler = Sampler::new();
    // Windows larger than the server's output cap: what bounds the server
    // is its own output and one part a stream, not the client's windows.
    let mut c = h2c::H2c::connect(
        server.local_addr().unwrap(),
        &[(SettingId::INITIAL_WINDOW_SIZE, 1 << 20)],
    );
    c.keep_bodies = false;
    c.grant_at = 512 * 1024;
    c.window(0, 64 << 20);
    let before = LIVE.load(Ordering::Relaxed);
    let started = Instant::now();
    let (first, second) = sampler.measure(total, |sampler| {
        let ids: Vec<u32> = (0..STREAMS as u32).map(|i| 2 * i + 1).collect();
        for id in &ids {
            c.request(*id, "GET", &format!("/{len}"));
        }
        let mut seen = 0u64;
        let deadline = Instant::now() + Duration::from_secs(600);
        while !ids.iter().all(|id| c.finished(*id)) {
            assert!(c.pump(), "the connection closed: goaway {:?}", c.goaway);
            assert!(Instant::now() < deadline, "too slow");
            let now: u64 = c.answers.values().map(|a| a.received).sum();
            sampler.progress.fetch_add(now - seen, Ordering::Relaxed);
            seen = now;
        }
        for id in &ids {
            let a = &c.answers[id];
            assert!(a.ended && a.reset.is_none(), "{id}: {a:?}");
            assert_eq!(a.received, len, "{id}");
            assert_eq!(a.field("content-length"), Some(len.to_string().as_str()));
        }
    });
    report("HTTP/2", before, first, second, started.elapsed(), total);
    drop(c);
    let _ = server.drain(Duration::from_secs(2));
}
