//! Sized streamed replies (`stream_sized`) over HTTP/1.1: `content-length`
//! framing, a body that must add up to the declared length, and a
//! connection that is never reused after one that does not.

#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serve_net::testing::TestConnection;
use serve_net::{
    ConnectionId, EndReason, Envelope, HttpReply, HttpRequest, HttpService, ListenerSpec, Observer,
    Outcome, Server,
};

/// What the observer heard.
#[derive(Clone, Default)]
struct Seen {
    errors: Arc<Mutex<Vec<&'static str>>>,
    ends: Arc<Mutex<Vec<EndReason>>>,
}

impl Observer for Seen {
    fn service_error(&self, _env: &Envelope, what: &'static str) {
        self.errors.lock().unwrap().push(what);
    }

    fn connection_ended(&self, _c: ConnectionId, end: EndReason, _requests: u32) {
        self.ends.lock().unwrap().push(end);
    }
}

impl Seen {
    fn wait_error(&self, what: &str) -> bool {
        wait(|| self.errors.lock().unwrap().iter().any(|e| e.contains(what)))
    }

    fn wait_ends(&self, n: usize) -> bool {
        wait(|| self.ends.lock().unwrap().len() >= n)
    }
}

fn wait(mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

/// `/{declared}/{total}/{part}`: declares `declared` bytes, sends `total`
/// in parts of `part`.
#[derive(Default)]
struct Files {
    calls: AtomicU64,
}

struct Held(Arc<Files>);

impl HttpService for Held {
    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        self.0.calls.fetch_add(1, Ordering::Relaxed);
        let n: Vec<u64> = req
            .path()
            .split('/')
            .filter_map(|p| p.parse().ok())
            .collect();
        let (declared, total, part) = (n[0], n[1], n[2]);
        reply.header("content-type", "application/octet-stream");
        let mut stream = reply.stream_sized(declared);
        let sent = stream.sent();
        let take = part.min(total - sent);
        stream.send(&vec![b'x'; take as usize]);
        if sent + take < total {
            Outcome::More
        } else {
            Outcome::Done
        }
    }
}

fn serve() -> (Arc<Files>, Seen, serve_net::Running, SocketAddr) {
    let files = Arc::new(Files::default());
    let seen = Seen::default();
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .observer(seen.clone())
        .serve(Held(Arc::clone(&files)))
        .unwrap();
    let addr = server.local_addr().unwrap();
    (files, seen, server, addr)
}

fn connect(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s
}

/// One reply framed by `content-length`: the head, the body read, and
/// whether all of it came before the server closed.
fn read_sized(s: &mut TcpStream) -> (String, Vec<u8>, bool) {
    let mut got = Vec::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        if let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&got[..end]).into_owned();
            let len: usize = head
                .lines()
                .find_map(|l| {
                    let (n, v) = l.split_once(':')?;
                    n.eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse().unwrap())
                })
                .expect("no content-length");
            let mut body = got[end + 4..].to_vec();
            while body.len() < len {
                match s.read(&mut buf) {
                    Ok(n @ 1..) => body.extend_from_slice(&buf[..n]),
                    _ => return (head, body, false),
                }
            }
            let whole = body.len() == len;
            return (head, body, whole);
        }
        match s.read(&mut buf) {
            Ok(n @ 1..) => got.extend_from_slice(&buf[..n]),
            _ => {
                return (
                    String::from_utf8_lossy(&got).into_owned(),
                    Vec::new(),
                    false,
                );
            }
        }
    }
}

/// Whether the server closed the connection (or reset it).
fn closed(s: &mut TcpStream) -> bool {
    matches!(s.read(&mut [0u8; 64]), Ok(0) | Err(_))
}

fn get(s: &mut TcpStream, path: &str) {
    s.write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes())
        .unwrap();
}

#[test]
fn test_sized_reply_has_a_length_and_keeps_the_connection() {
    let (files, seen, server, addr) = serve();
    let mut s = connect(addr);
    for _ in 0..2 {
        get(&mut s, "/100000/100000/16384");
        let (head, body, whole) = read_sized(&mut s);
        let lower = head.to_ascii_lowercase();
        assert!(head.starts_with("HTTP/1.1 200"), "{head}");
        assert!(lower.contains("content-length: 100000"), "{head}");
        assert!(!lower.contains("transfer-encoding"), "{head}");
        assert!(whole && body == vec![b'x'; 100_000]);
    }
    assert_eq!(files.calls.load(Ordering::Relaxed), 2 * 7);
    assert!(seen.errors.lock().unwrap().is_empty());
    drop(s);
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_sized_reply_of_nothing() {
    let (_files, _seen, server, addr) = serve();
    let mut s = connect(addr);
    get(&mut s, "/0/0/10");
    let (head, body, whole) = read_sized(&mut s);
    assert!(head.to_ascii_lowercase().contains("content-length: 0"));
    assert!(whole && body.is_empty());
    get(&mut s, "/3/3/10");
    assert_eq!(read_sized(&mut s).1, b"xxx");
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_sized_over_send_in_the_first_part_is_a_500() {
    let (_files, seen, server, addr) = serve();
    let mut s = connect(addr);
    get(&mut s, "/10/11/100");
    let mut got = Vec::new();
    let _ = s.read_to_end(&mut got);
    let got = String::from_utf8_lossy(&got);
    assert!(got.starts_with("HTTP/1.1 500"), "{got}");
    assert!(seen.wait_error("more than its length"));
    let _ = server.drain(Duration::from_secs(2));
}

/// What a client can rely on once a sized reply fails after its head: the
/// body is never complete and never holds a byte past the parts that were
/// good (`good`). The cut is an abortive close, and a reset may drop bytes
/// still queued on either side (macOS drops what the client has not read),
/// so fewer may arrive, down to none of the head.
fn cut_short(head: &str, body: &[u8], whole: bool, good: usize) {
    let ok = "HTTP/1.1 200";
    assert!(
        head.starts_with(ok) || ok.starts_with(head),
        "not the reply's head: {head}"
    );
    assert!(!whole, "a cut body never looks complete");
    assert!(
        body.len() <= good,
        "{} bytes, more than the good parts",
        body.len()
    );
}

/// The bytes serve-net writes for `request`, with no socket to lose any.
fn written(request: &str) -> (String, Vec<u8>, bool) {
    let mut conn = TestConnection::new(Held(Arc::new(Files::default())));
    let mut out = Vec::new();
    conn.send_into(request.as_bytes(), &mut out);
    let end = out
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("no head");
    let head = String::from_utf8_lossy(&out[..end]).into_owned();
    (head, out[end + 4..].to_vec(), conn.is_open())
}

#[test]
fn test_sized_over_send_writes_nothing_of_the_part_that_went_over() {
    // Parts of 4: 4, 8, then 12 > 10.
    let (head, body, open) = written("GET /10/12/4 HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(
        head.to_ascii_lowercase().contains("content-length: 10"),
        "{head}"
    );
    assert_eq!(body, b"xxxxxxxx", "exactly the two good parts");
    assert!(!open, "the connection is cut");
}

#[test]
fn test_sized_under_send_writes_nothing_of_the_short_last_part() {
    let (_head, body, open) = written("GET /10/6/4 HTTP/1.1\r\nHost: x\r\n\r\n");
    assert_eq!(body, b"xxxx", "exactly the good part");
    assert!(!open);
}

#[test]
fn test_sized_over_send_in_a_later_part_cuts_the_connection() {
    let (files, seen, server, addr) = serve();
    let mut s = connect(addr);
    // Parts of 4: 4, 8, then 12 > 10.
    get(&mut s, "/10/12/4");
    let (head, body, whole) = read_sized(&mut s);
    cut_short(&head, &body, whole, 8);
    assert!(seen.wait_error("more than its length"));
    assert!(closed(&mut s), "the connection is not reused");
    assert_eq!(files.calls.load(Ordering::Relaxed), 3);
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_sized_under_send_cuts_the_connection() {
    let (_files, seen, server, addr) = serve();
    let mut s = connect(addr);
    get(&mut s, "/10/6/4");
    let (head, body, whole) = read_sized(&mut s);
    cut_short(&head, &body, whole, 4);
    assert!(seen.wait_error("ended short of its length"));
    assert!(closed(&mut s));
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_sized_under_send_in_one_part_is_a_500() {
    let (_files, seen, server, addr) = serve();
    let mut s = connect(addr);
    get(&mut s, "/10/6/100");
    let mut got = Vec::new();
    let _ = s.read_to_end(&mut got);
    assert!(got.starts_with(b"HTTP/1.1 500"));
    assert!(seen.wait_error("ended short of its length"));
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_sized_reply_to_head_is_the_head_only() {
    let (files, seen, server, addr) = serve();
    let mut s = connect(addr);
    s.write_all(b"HEAD /1000000/1000000/4096 HTTP/1.1\r\nHost: x\r\n\r\n")
        .unwrap();
    let mut got = Vec::new();
    let mut buf = [0u8; 1024];
    while !got.ends_with(b"\r\n\r\n") {
        let n = s.read(&mut buf).unwrap();
        assert!(n > 0);
        got.extend_from_slice(&buf[..n]);
    }
    let head = String::from_utf8_lossy(&got).to_ascii_lowercase();
    assert!(head.contains("content-length: 1000000"), "{head}");
    assert_eq!(files.calls.load(Ordering::Relaxed), 1, "one call, no parts");
    // No body follows, and the connection takes the next request.
    get(&mut s, "/3/3/10");
    let (head, body, _) = read_sized(&mut s);
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    assert_eq!(body, b"xxx");
    assert!(seen.errors.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_sized_client_gone_mid_body_stops_the_service() {
    let (files, seen, server, addr) = serve();
    let mut s = connect(addr);
    get(&mut s, "/1000000000/1000000000/65536");
    let mut buf = [0u8; 4096];
    assert!(s.read(&mut buf).unwrap() > 0);
    drop(s);
    assert!(seen.wait_ends(1), "the connection never ended");
    let calls = files.calls.load(Ordering::Relaxed);
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        files.calls.load(Ordering::Relaxed),
        calls,
        "the service ran on"
    );
    assert!(calls < 1000, "{calls} parts for a reader that left");
    let _ = server.drain(Duration::from_secs(2));
}
