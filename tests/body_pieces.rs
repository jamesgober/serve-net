//! A streamed request body's pieces taken off the worker, over HTTP/1.1:
//! pieces completed through a `ReplyToken` from another thread, and an
//! `Offload`ed service's pieces taken on the pool, on both drivers.

#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use serve_net::{
    BodyPolicy, CompleteError, Envelope, HeadAction, HttpBody, HttpHead, HttpReply, HttpRequest,
    HttpService, Limits, ListenerSpec, Offload, OffloadJob, OffloadPool, Outcome, ReplyToken,
    Server, WorkClass, Workers,
};

fn drivers() -> [Workers; 2] {
    [Workers::blocking(2), Workers::reactor(1)]
}

fn connect(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s
}

fn wait(mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

/// One reply with a `content-length`: its head and its body.
fn read_sized(s: &mut TcpStream) -> (String, Vec<u8>) {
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
            return (head, body);
        }
        match s.read(&mut buf) {
            Ok(n @ 1..) => got.extend_from_slice(&buf[..n]),
            _ => return (String::from_utf8_lossy(&got).into_owned(), Vec::new()),
        }
    }
}

fn closed(s: &mut TcpStream) -> bool {
    matches!(s.read(&mut [0u8; 8]), Ok(0) | Err(_))
}

fn post(path: &str, len: usize) -> Vec<u8> {
    format!("POST {path} HTTP/1.1\r\nHost: x\r\nContent-Length: {len}\r\n\r\n").into_bytes()
}

/// Completes `token` as a part or as the reply, again while the worker's
/// completion queue is full, as a service would.
fn hand_over(mut token: ReplyToken, last: bool) {
    loop {
        let done = if last {
            token.complete()
        } else {
            token.complete_part()
        };
        match done {
            Ok(()) => return,
            Err(CompleteError::Busy(back)) => token = back,
            Err(_) => return,
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A piece a call saw: its path, its bytes, and whether it was the last.
type Piece = (String, Vec<u8>, bool);

/// The pieces each path's calls saw, in order.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<Piece>>>);

impl Seen {
    fn of(&self, path: &str) -> Vec<(Vec<u8>, bool)> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.0 == path)
            .map(|p| (p.1.clone(), p.2))
            .collect()
    }

    fn whole(&self, path: &str) -> Vec<u8> {
        self.of(path).into_iter().flat_map(|p| p.0).collect()
    }
}

/// Every piece's call defers, and another thread takes the piece:
/// `/later` asks for the next piece through the token and answers the
/// length after the last; `/echo` sends each piece back as a part of the
/// reply; `/early` answers from the first piece; `/drop` drops the first
/// piece's token; `/never` keeps it.
#[derive(Clone, Default)]
struct Later {
    seen: Seen,
    kept: Arc<Mutex<Vec<ReplyToken>>>,
}

/// The length `/echo` is sent.
const ECHO: u64 = 9;

impl HttpService for Later {
    fn head(&self, _head: &HttpHead<'_>, _env: &mut Envelope) -> HeadAction {
        HeadAction::ProceedWith(BodyPolicy::Stream)
    }

    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        let HttpBody::Chunk { bytes, last } = req.body() else {
            panic!("not a piece: {:?}", req.body());
        };
        let path = req.path().to_owned();
        let bytes = bytes.to_vec();
        self.seen
            .0
            .lock()
            .unwrap()
            .push((path.clone(), bytes.clone(), last));
        let mut token = reply.defer();
        if path == "/never" {
            self.kept.lock().unwrap().push(token);
            return Outcome::Deferred;
        }
        let seen = self.seen.clone();
        std::thread::spawn(move || {
            let pause = match path.as_str() {
                "/slow" => 400,
                "/hold" => 1500,
                _ => 2,
            };
            std::thread::sleep(Duration::from_millis(pause));
            match path.as_str() {
                "/drop" => drop(token),
                "/early" => {
                    token.reply().text(200, "enough");
                    hand_over(token, true);
                }
                "/echo" => {
                    token.reply().stream_sized(ECHO).send(&bytes);
                    hand_over(token, last);
                }
                _ if last => {
                    let len = seen.whole(&path).len();
                    token.reply().text(200, &len.to_string());
                    hand_over(token, true);
                }
                _ => hand_over(token, false),
            }
        });
        Outcome::Deferred
    }
}

fn serve_later(service: &Later, workers: Workers) -> (serve_net::Running, SocketAddr) {
    serve_later_with(
        service,
        workers,
        Limits::new().reply_timeout(Duration::from_millis(500)),
    )
}

fn serve_later_with(
    service: &Later,
    workers: Workers,
    limits: Limits,
) -> (serve_net::Running, SocketAddr) {
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(workers)
        .limits(limits)
        .serve(service.clone())
        .unwrap();
    let addr = server.local_addr().unwrap();
    (server, addr)
}

/// Each piece is taken on another thread and the next is read only once
/// the token asked for it; the whole body arrives in order, sent in one
/// write and in pieces, and the connection takes the next request.
#[test]
fn test_body_pieces_completed_through_a_token() {
    for workers in drivers() {
        let service = Later::default();
        let (server, addr) = serve_later(&service, workers);
        let mut s = connect(addr);
        // In one write: the pieces wait in the server's buffers.
        let mut req = post("/later", 9);
        req.extend_from_slice(b"abcdefghi");
        s.write_all(&req).unwrap();
        let (head, body) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(body, b"9");
        assert_eq!(service.seen.whole("/later"), b"abcdefghi");
        // In pieces: each is taken before the next is sent.
        s.write_all(&post("/later2", 9)).unwrap();
        for (i, piece) in [b"abc", b"def", b"ghi"].iter().enumerate() {
            s.write_all(*piece).unwrap();
            assert!(
                wait(|| service.seen.whole("/later2").len() == 3 * (i + 1)),
                "piece {i} never came"
            );
        }
        let (head, body) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(body, b"9");
        let pieces = service.seen.of("/later2");
        assert_eq!(pieces.len(), 4, "{pieces:?}");
        assert!(pieces[3].1 && pieces[3].0.is_empty());
        let _ = server.drain(Duration::from_secs(2));
    }
}

/// Both directions at once through tokens: each piece comes back as a
/// part of the reply.
#[test]
fn test_body_pieces_echoed_through_a_token() {
    for workers in drivers() {
        let service = Later::default();
        let (server, addr) = serve_later(&service, workers);
        let mut s = connect(addr);
        s.write_all(&post("/echo", ECHO as usize)).unwrap();
        s.write_all(b"abc").unwrap();
        assert!(wait(|| service.seen.whole("/echo").len() == 3));
        s.write_all(b"defghi").unwrap();
        let (head, body) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(body, b"abcdefghi");
        assert_eq!(service.seen.whole("/echo"), b"abcdefghi");
        // A reply that began before the body ended closes the connection
        // after it, as without tokens.
        assert!(head.contains("connection: close"), "{head}");
        assert!(closed(&mut s));
        let _ = server.drain(Duration::from_secs(2));
    }
}

/// A token answers before the body ended: the reply goes out, the rest is
/// not read, and the connection closes after it.
#[test]
fn test_body_piece_token_answers_early() {
    for workers in drivers() {
        let service = Later::default();
        let (server, addr) = serve_later(&service, workers);
        let mut s = connect(addr);
        s.write_all(&post("/early", 9)).unwrap();
        s.write_all(b"abc").unwrap();
        let (head, body) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(body, b"enough");
        assert!(closed(&mut s));
        assert_eq!(service.seen.of("/early").len(), 1);
        let _ = server.drain(Duration::from_secs(2));
    }
}

/// A piece's token dropped: the 500 refusal, and the connection closes.
#[test]
fn test_body_piece_token_dropped_is_a_500() {
    for workers in drivers() {
        let service = Later::default();
        let (server, addr) = serve_later(&service, workers);
        let mut s = connect(addr);
        s.write_all(&post("/drop", 9)).unwrap();
        s.write_all(b"abc").unwrap();
        let (head, _) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 500"), "{head}");
        assert!(closed(&mut s));
        let _ = server.drain(Duration::from_secs(2));
    }
}

/// A piece's token that misses `reply_timeout`: the 503 refusal, and the
/// connection closes.
#[test]
fn test_body_piece_out_of_time_is_a_503() {
    for workers in drivers() {
        let service = Later::default();
        let (server, addr) = serve_later(&service, workers);
        let mut s = connect(addr);
        let began = Instant::now();
        s.write_all(&post("/never", 9)).unwrap();
        s.write_all(b"abc").unwrap();
        let (head, _) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 503"), "{head}");
        assert!(began.elapsed() < Duration::from_secs(8), "never timed out");
        assert!(closed(&mut s));
        drop(service.kept.lock().unwrap().drain(..));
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

/// An `Io` service that takes a streamed body: each piece's call records
/// the thread it ran on, and the last answers the body's length and
/// whether every call ran on the pool. `/wait` holds its first piece until
/// released; a request without a body answers at once.
#[derive(Clone)]
struct Pooled {
    seen: Seen,
    threads: Arc<Mutex<Vec<String>>>,
    release: Arc<Mutex<mpsc::Receiver<()>>>,
    entered: Arc<AtomicU32>,
}

impl HttpService for Pooled {
    const WORK: WorkClass = WorkClass::Io;

    fn head(&self, _head: &HttpHead<'_>, _env: &mut Envelope) -> HeadAction {
        HeadAction::ProceedWith(BodyPolicy::Stream)
    }

    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        let HttpBody::Chunk { bytes, last } = req.body() else {
            panic!("not a piece: {:?}", req.body());
        };
        let thread = std::thread::current().name().unwrap_or("").to_owned();
        let path = req.path().to_owned();
        if path == "/wait" && self.seen.of(&path).is_empty() {
            self.entered.fetch_add(1, Ordering::SeqCst);
            let _ = self
                .release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10));
        }
        self.seen
            .0
            .lock()
            .unwrap()
            .push((path.clone(), bytes.to_vec(), last));
        self.threads.lock().unwrap().push(thread);
        if !last {
            return Outcome::More;
        }
        let len = self.seen.whole(&path).len();
        let pooled = self
            .threads
            .lock()
            .unwrap()
            .iter()
            .all(|t| t == "offload-pool");
        reply.text(200, &format!("{len} {pooled}"));
        Outcome::Done
    }
}

/// An `Io` service's body pieces are each taken on the pool, and a piece
/// held there delays no other connection on the same worker.
#[test]
fn test_offloaded_body_pieces_are_taken_on_the_pool() {
    for workers in drivers() {
        let (release, released) = mpsc::channel();
        let service = Pooled {
            seen: Seen::default(),
            threads: Arc::default(),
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
        s.write_all(&post("/up", 6)).unwrap();
        s.write_all(b"abc").unwrap();
        assert!(wait(|| service.seen.whole("/up").len() == 3));
        s.write_all(b"def").unwrap();
        let (head, body) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(String::from_utf8_lossy(&body), "6 true");
        assert!(service.seen.of("/up").len() >= 3);
        // A piece held on the pool.
        s.write_all(&post("/wait", 3)).unwrap();
        s.write_all(b"abc").unwrap();
        assert!(
            wait(|| service.entered.load(Ordering::SeqCst) == 1),
            "never called"
        );
        let mut other = connect(addr);
        other.write_all(&post("/other", 0)).unwrap();
        let (head, body) = read_sized(&mut other);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(String::from_utf8_lossy(&body), "0 true");
        release.send(()).unwrap();
        let (head, body) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(String::from_utf8_lossy(&body), "3 true");
        let _ = server.drain(Duration::from_secs(2));
    }
}

/// The request deadline bounds the client's time to send the body, not
/// the service's: pieces the service holds longer in all than
/// `request_timeout` still end in the reply.
#[test]
fn test_body_pieces_held_by_the_service_do_not_run_the_request_deadline() {
    for workers in drivers() {
        let service = Later::default();
        let limits = Limits::new()
            .head_timeout(Duration::from_millis(300))
            .request_timeout(Duration::from_secs(1))
            .reply_timeout(Duration::from_secs(5));
        let (server, addr) = serve_later_with(&service, workers, limits);
        let mut s = connect(addr);
        let began = Instant::now();
        // Each piece is held 400 ms; the client sends the next once it was
        // taken, and the last bytes after an unpaused deadline had passed.
        s.write_all(&post("/slow", 8)).unwrap();
        for piece in [b"ab", b"cd", b"ef", b"gh"] {
            let before = service.seen.whole("/slow").len();
            s.write_all(piece).unwrap();
            assert!(wait(|| service.seen.whole("/slow").len() == before + 2));
            std::thread::sleep(Duration::from_millis(450));
        }
        let (head, body) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(body, b"8");
        assert!(
            began.elapsed() > Duration::from_secs(1),
            "too quick to tell"
        );
        let _ = server.drain(Duration::from_secs(2));
    }
}

/// The minimum inbound rate does not count the time the service holds a
/// piece: a piece held past the rate's grace, on a client that sent its
/// few bytes at once, still ends in the reply.
#[test]
fn test_body_piece_held_past_the_rate_grace_keeps_the_client() {
    for workers in drivers() {
        let service = Later::default();
        let limits = Limits::new()
            .min_rate(256, Duration::from_secs(2))
            .reply_timeout(Duration::from_secs(5));
        let (server, addr) = serve_later_with(&service, workers, limits);
        let mut s = connect(addr);
        s.write_all(&post("/hold", 4)).unwrap();
        s.write_all(b"ab").unwrap();
        assert!(wait(|| service.seen.whole("/hold").len() == 2));
        std::thread::sleep(Duration::from_millis(1700));
        s.write_all(b"cd").unwrap();
        let (head, body) = read_sized(&mut s);
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(body, b"4");
        let _ = server.drain(Duration::from_secs(2));
    }
}
