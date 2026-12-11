//! A streamed reply's parts made off the worker, over HTTP/1.1: parts
//! completed through a `ReplyToken` from another thread, and an `Offload`ed
//! service's parts made on the pool, on both drivers.

#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use serve_net::{
    Envelope, HttpReply, HttpRequest, HttpService, Limits, ListenerSpec, Offload, OffloadJob,
    OffloadPool, Outcome, ReplyToken, Server, WorkClass, Workers,
};

/// Each part is `PART` bytes of its own digit.
const PART: usize = 1000;
const PARTS: u64 = 4;
const TOTAL: u64 = PARTS * PART as u64;

fn drivers() -> [Workers; 2] {
    [Workers::blocking(2), Workers::reactor(1)]
}

fn connect(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s
}

/// One reply with a `content-length`: its head and as much of its body as
/// arrived before the connection ended.
fn read_sized(s: &mut TcpStream) -> (String, Vec<u8>, usize) {
    let mut got = Vec::new();
    let mut buf = [0u8; 16 * 1024];
    loop {
        if let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&got[..end]).to_ascii_lowercase();
            let len = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length: "))
                .and_then(|v| v.trim().parse::<usize>().ok())
                .unwrap_or(0);
            let mut body = got[end + 4..].to_vec();
            while body.len() < len {
                match s.read(&mut buf) {
                    Ok(n @ 1..) => body.extend_from_slice(&buf[..n]),
                    _ => break,
                }
            }
            return (head, body, len);
        }
        match s.read(&mut buf) {
            Ok(n @ 1..) => got.extend_from_slice(&buf[..n]),
            _ => return (String::from_utf8_lossy(&got).into_owned(), Vec::new(), 0),
        }
    }
}

fn digits(parts: u64) -> Vec<u8> {
    (0..parts)
        .flat_map(|p| std::iter::repeat_n(b'0' + p as u8, PART))
        .collect()
}

/// Fills `part` into a reply and says how it goes on.
fn fill(reply: &mut HttpReply, part: u64) -> bool {
    reply.stream_sized(TOTAL).send(&[b'0' + part as u8; PART]);
    part + 1 == PARTS
}

/// A streamed reply whose parts after the first come through a token
/// completed on another thread. `/head` defers the first call too; `/drop`
/// drops the third part's token; `/never` keeps it; `/whole` completes a
/// reply that is not streamed with `complete_part`.
#[derive(Clone, Default)]
struct Later {
    kept: Arc<Mutex<Vec<ReplyToken>>>,
    calls: Arc<AtomicU32>,
}

impl HttpService for Later {
    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let path = req.path().to_owned();
        if path == "/whole" {
            let mut token = reply.defer();
            std::thread::spawn(move || {
                token.reply().text(200, "whole");
                let _ = token.complete_part();
            });
            return Outcome::Deferred;
        }
        let part = reply.stream_sized(TOTAL).sent() / PART as u64;
        if part == 0 && path != "/head" {
            fill(reply, 0);
            return Outcome::More;
        }
        let mut token = reply.defer();
        if part == 2 && path == "/never" {
            self.kept.lock().unwrap().push(token);
            return Outcome::Deferred;
        }
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(5));
            if part == 2 && path == "/drop" {
                drop(token);
                return;
            }
            let last = fill(token.reply(), part);
            let done = if last {
                token.complete()
            } else {
                token.complete_part()
            };
            assert!(done.is_ok(), "the connection stopped waiting");
        });
        Outcome::Deferred
    }
}

fn serve_later(service: &Later, workers: Workers) -> (serve_net::Running, SocketAddr) {
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(workers)
        .limits(Limits::new().reply_timeout(Duration::from_millis(500)))
        .serve(service.clone())
        .unwrap();
    let addr = server.local_addr().unwrap();
    (server, addr)
}

/// Every part after the first is completed through a token, and the
/// connection is kept for the next request.
#[test]
fn test_stream_reply_parts_completed_through_a_token() {
    for workers in drivers() {
        let service = Later::default();
        let (server, addr) = serve_later(&service, workers);
        let mut s = connect(addr);
        for _ in 0..2 {
            s.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
            let (head, body, len) = read_sized(&mut s);
            assert!(head.starts_with("http/1.1 200"), "{head}");
            assert_eq!(len as u64, TOTAL, "{head}");
            assert!(body == digits(PARTS), "the parts arrived wrong");
        }
        assert_eq!(service.calls.load(Ordering::SeqCst), 2 * PARTS as u32);
        let _ = server.drain(Duration::from_secs(2));
    }
}

/// The first call defers too: the head leaves with the token's first part.
#[test]
fn test_stream_reply_head_and_parts_completed_through_a_token() {
    for workers in drivers() {
        let service = Later::default();
        let (server, addr) = serve_later(&service, workers);
        let mut s = connect(addr);
        s.write_all(b"GET /head HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let (head, body, len) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(len as u64, TOTAL);
        assert!(body == digits(PARTS), "the parts arrived wrong");
        let _ = server.drain(Duration::from_secs(2));
    }
}

/// A part's token dropped after the head left: the reply is cut short and
/// the connection closes; it never looks complete.
#[test]
fn test_stream_reply_part_token_dropped_cuts_the_reply() {
    for workers in drivers() {
        let service = Later::default();
        let (server, addr) = serve_later(&service, workers);
        let mut s = connect(addr);
        s.write_all(b"GET /drop HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let (head, body, len) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(len as u64, TOTAL);
        assert!(body == digits(2), "{} bytes", body.len());
        assert!(matches!(s.read(&mut [0u8; 8]), Ok(0) | Err(_)));
        let _ = server.drain(Duration::from_secs(2));
    }
}

/// A part that misses `reply_timeout` after the head left: cut short.
#[test]
fn test_stream_reply_part_out_of_time_cuts_the_reply() {
    for workers in drivers() {
        let service = Later::default();
        let (server, addr) = serve_later(&service, workers);
        let mut s = connect(addr);
        let began = Instant::now();
        s.write_all(b"GET /never HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let (head, body, len) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(len as u64, TOTAL);
        assert!(body == digits(2), "{} bytes", body.len());
        assert!(began.elapsed() < Duration::from_secs(8), "never timed out");
        let _ = server.drain(Duration::from_secs(2));
    }
}

/// `complete_part` on a reply that is not streamed is the 500 refusal, as
/// `More` from `call` is.
#[test]
fn test_complete_part_on_a_whole_reply_is_a_500() {
    for workers in drivers() {
        let service = Later::default();
        let (server, addr) = serve_later(&service, workers);
        let mut s = connect(addr);
        s.write_all(b"GET /whole HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let (head, _, _) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 500"), "{head}");
        let _ = server.drain(Duration::from_secs(2));
    }
}

/// A pool of named threads behind `Offload`.
struct NamedPool(mpsc::SyncSender<OffloadJob>);

impl OffloadPool for NamedPool {
    fn try_submit(&self, _class: WorkClass, job: OffloadJob) -> Result<(), OffloadJob> {
        self.0.try_send(job).map_err(|e| match e {
            mpsc::TrySendError::Full(job) | mpsc::TrySendError::Disconnected(job) => job,
        })
    }
}

fn named_pool(threads: usize) -> Offload<NamedPool> {
    let (jobs, waiting) = mpsc::sync_channel::<OffloadJob>(64);
    let waiting = Arc::new(Mutex::new(waiting));
    for _ in 0..threads {
        let waiting = Arc::clone(&waiting);
        std::thread::Builder::new()
            .name("offload-pool".into())
            .spawn(move || {
                loop {
                    let job = waiting.lock().unwrap().recv();
                    match job {
                        Ok(job) => job.run(),
                        Err(_) => return,
                    }
                }
            })
            .unwrap();
    }
    Offload::new(NamedPool(jobs))
}

/// The width of a part in `Pooled`'s reply: the thread's name, padded.
const NAME: usize = 16;

/// An `Io` service: `/stream` sends `PARTS` parts, each the name of the
/// thread that made it; `/stream-wait` holds its second part until
/// released; anything else answers whole with its thread's name.
#[derive(Clone)]
struct Pooled {
    release: Arc<Mutex<mpsc::Receiver<()>>>,
    entered: Arc<AtomicU32>,
}

impl HttpService for Pooled {
    const WORK: WorkClass = WorkClass::Io;

    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        let thread = std::thread::current().name().unwrap_or("").to_owned();
        if !req.path().starts_with("/stream") {
            reply.text(200, &thread);
            return Outcome::Done;
        }
        let total = PARTS * NAME as u64;
        let part = reply.stream_sized(total).sent() / NAME as u64;
        if part == 1 && req.path() == "/stream-wait" {
            self.entered.fetch_add(1, Ordering::SeqCst);
            let _ = self
                .release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10));
        }
        reply
            .stream_sized(total)
            .send(format!("{thread:<NAME$}").as_bytes());
        if part + 1 == PARTS {
            Outcome::Done
        } else {
            Outcome::More
        }
    }
}

/// An `Io` service that streams its reply makes every part on the pool, and
/// a part held there delays no other connection on the same worker.
#[test]
fn test_offloaded_stream_parts_are_made_on_the_pool() {
    for workers in drivers() {
        let (release, released) = mpsc::channel();
        let service = Pooled {
            release: Arc::new(Mutex::new(released)),
            entered: Arc::new(AtomicU32::new(0)),
        };
        let server = Server::builder()
            .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
            .workers(workers)
            .dispatch(named_pool(2))
            .serve(service.clone())
            .unwrap();
        let addr = server.local_addr().unwrap();
        let mut s = connect(addr);
        s.write_all(b"GET /stream HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let (head, body, len) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(len as u64, PARTS * NAME as u64);
        let want = format!("{:<NAME$}", "offload-pool").repeat(PARTS as usize);
        assert_eq!(String::from_utf8_lossy(&body), want);
        // A part held on the pool.
        s.write_all(b"GET /stream-wait HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        for _ in 0..500 {
            if service.entered.load(Ordering::SeqCst) == 1 {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(service.entered.load(Ordering::SeqCst), 1, "never called");
        let mut other = connect(addr);
        other
            .write_all(b"GET /now HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let (head, body, _) = read_sized(&mut other);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(String::from_utf8_lossy(&body), "offload-pool");
        release.send(()).unwrap();
        let (head, body, _) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(String::from_utf8_lossy(&body), want);
        let _ = server.drain(Duration::from_secs(2));
    }
}
