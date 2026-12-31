//! Deferred replies completed at once, many in a row on one connection:
//! pipelined requests, the pieces of one streamed body, and the parts of one
//! streamed reply, each completed inside `call` or by another thread as fast
//! as it can. The worker takes them in turn at the same depth, so ten
//! thousand are answered like ten, in order, on both drivers.

#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use serve_net::{
    BodyPolicy, CompleteError, Envelope, HeadAction, HttpBody, HttpHead, HttpReply, HttpRequest,
    HttpService, KeepAlive, ListenerSpec, Outcome, ReplyToken, Server, Workers,
};

const ROUNDS: usize = 10_000;

fn drivers() -> [Workers; 2] {
    [Workers::reactor(1), Workers::blocking(2)]
}

/// Completes a token, waiting out a full completion queue; a token whose
/// client left is let go.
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
            // The client left: nobody waits for it.
            Err(_) => return,
        }
        std::thread::yield_now();
    }
}

/// Where a token is completed.
#[derive(Clone)]
enum Completer {
    /// Inside `call`, before it returns.
    Inline,
    /// On another thread, as soon as it gets the token.
    Thread(Arc<Mutex<mpsc::Sender<(ReplyToken, bool)>>>),
}

impl Completer {
    fn thread() -> Completer {
        let (tx, rx) = mpsc::channel::<(ReplyToken, bool)>();
        std::thread::spawn(move || {
            for (token, last) in rx {
                hand_over(token, last);
            }
        });
        Completer::Thread(Arc::new(Mutex::new(tx)))
    }

    fn complete(&self, token: ReplyToken, last: bool) {
        match self {
            Completer::Inline => hand_over(token, last),
            Completer::Thread(tx) => tx.lock().unwrap().send((token, last)).unwrap(),
        }
    }
}

/// Defers every request and answers with its path.
#[derive(Clone)]
struct Echo(Completer);

impl HttpService for Echo {
    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        let mut token = reply.defer();
        token.reply().text(200, req.path());
        self.0.complete(token, true);
        Outcome::Deferred
    }
}

/// Streams the body and takes each piece through a token; the last piece
/// answers with the number of bytes seen.
#[derive(Clone)]
struct Pieces(Completer, Arc<AtomicUsize>);

impl HttpService for Pieces {
    fn head(&self, _head: &HttpHead<'_>, _env: &mut Envelope) -> HeadAction {
        HeadAction::ProceedWith(BodyPolicy::Stream)
    }

    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        let HttpBody::Chunk { bytes, last } = req.body() else {
            panic!("not a piece: {:?}", req.body());
        };
        let seen = self.1.fetch_add(bytes.len(), Ordering::Relaxed) + bytes.len();
        let mut token = reply.defer();
        if last {
            token.reply().text(200, &seen.to_string());
        }
        self.0.complete(token, last);
        Outcome::Deferred
    }
}

/// A streamed reply of `ROUNDS` one-byte parts: the first from `call`, the
/// rest through tokens.
#[derive(Clone)]
struct Parts(Completer);

impl HttpService for Parts {
    fn call(&self, _req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        let total = ROUNDS as u64;
        let sent = reply.stream_sized(total).sent();
        if sent == 0 {
            reply.stream_sized(total).send(b"p");
            return Outcome::More;
        }
        let mut token = reply.defer();
        token.reply().stream_sized(total).send(b"p");
        self.0.complete(token, sent + 1 == total);
        Outcome::Deferred
    }
}

fn serve(
    service: impl HttpService + Clone + 'static,
    workers: Workers,
) -> (serve_net::Running, SocketAddr) {
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(workers)
        .keep_alive(KeepAlive::new().max_requests(u32::MAX))
        .serve(service)
        .unwrap();
    let addr = server.local_addr().unwrap();
    (server, addr)
}

fn connect(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    s
}

/// Writes `bytes` from another thread while this one reads everything back
/// until the server closes.
fn send_and_read(addr: SocketAddr, bytes: Vec<u8>) -> Vec<u8> {
    let mut s = connect(addr);
    let mut w = s.try_clone().unwrap();
    let writer = std::thread::spawn(move || {
        w.write_all(&bytes).unwrap();
    });
    let mut got = Vec::new();
    let _ = s.read_to_end(&mut got);
    writer.join().unwrap();
    got
}

/// `ROUNDS` pipelined GETs of `/1` to `/ROUNDS`, the last asking to close.
fn pipelined() -> Vec<u8> {
    let mut wire = Vec::new();
    for i in 1..=ROUNDS {
        let close = if i == ROUNDS {
            "Connection: close\r\n"
        } else {
            ""
        };
        wire.extend_from_slice(format!("GET /{i} HTTP/1.1\r\nHost: a\r\n{close}\r\n").as_bytes());
    }
    wire
}

/// The bodies of a run of `content-length` replies, in order.
fn bodies(mut got: &[u8]) -> Vec<String> {
    let mut out = Vec::new();
    while let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") {
        let head = String::from_utf8_lossy(&got[..end]).to_ascii_lowercase();
        assert!(head.starts_with("http/1.1 200"), "{head}");
        let len: usize = head
            .lines()
            .find_map(|l| l.strip_prefix("content-length: "))
            .and_then(|v| v.trim().parse().ok())
            .expect("a content-length");
        let body = &got[end + 4..end + 4 + len];
        out.push(String::from_utf8_lossy(body).into_owned());
        got = &got[end + 4 + len..];
    }
    out
}

fn completers() -> [(&'static str, Completer); 2] {
    [
        ("inline", Completer::Inline),
        ("thread", Completer::thread()),
    ]
}

#[test]
fn test_pipelined_deferred_replies_all_arrive_in_order() {
    let want: Vec<String> = (1..=ROUNDS).map(|i| format!("/{i}")).collect();
    for workers in drivers() {
        for (name, completer) in completers() {
            let (server, addr) = serve(Echo(completer), workers);
            let got = bodies(&send_and_read(addr, pipelined()));
            assert_eq!(got.len(), ROUNDS, "{name}: replies");
            assert!(got == want, "{name}: replies out of order");
            server.drain(Duration::from_secs(2));
        }
    }
}

#[test]
fn test_body_pieces_completed_at_once_all_arrive() {
    let mut wire =
        b"POST / HTTP/1.1\r\nHost: a\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n"
            .to_vec();
    for _ in 0..ROUNDS {
        wire.extend_from_slice(b"1\r\nx\r\n");
    }
    wire.extend_from_slice(b"0\r\n\r\n");
    for workers in drivers() {
        for (name, completer) in completers() {
            let seen = Arc::new(AtomicUsize::new(0));
            let (server, addr) = serve(Pieces(completer, Arc::clone(&seen)), workers);
            let got = bodies(&send_and_read(addr, wire.clone()));
            assert_eq!(got, [ROUNDS.to_string()], "{name}");
            server.drain(Duration::from_secs(2));
        }
    }
}

#[test]
fn test_reply_parts_completed_at_once_all_arrive() {
    // Two streamed replies pipelined: every part of both, in order.
    let wire = b"GET /a HTTP/1.1\r\nHost: a\r\n\r\nGET /b HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n"
        .to_vec();
    for workers in drivers() {
        for (name, completer) in completers() {
            let (server, addr) = serve(Parts(completer), workers);
            let got = bodies(&send_and_read(addr, wire.clone()));
            let whole = "p".repeat(ROUNDS);
            assert!(
                got.len() == 2 && got.iter().all(|b| *b == whole),
                "{name}: {} replies",
                got.len()
            );
            server.drain(Duration::from_secs(2));
        }
    }
}

#[test]
fn test_client_leaving_mid_pipeline_ends_cleanly() {
    // The client reads a few replies and leaves with thousands still
    // buffered: the connection ends, the worker serves the next client, and
    // the drain ends without waiting for its deadline.
    for workers in drivers() {
        for (name, completer) in completers() {
            let (server, addr) = serve(Echo(completer), workers);
            {
                let mut s = connect(addr);
                let mut w = s.try_clone().unwrap();
                let writer = std::thread::spawn(move || {
                    let _ = w.write_all(&pipelined());
                });
                let mut first = [0u8; 4096];
                assert!(s.read(&mut first).unwrap() > 0, "{name}: no reply");
                // Both handles share the socket: shut it for both.
                let _ = s.shutdown(Shutdown::Both);
                writer.join().unwrap();
            }
            let got = bodies(&send_and_read(
                addr,
                b"GET /after HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n".to_vec(),
            ));
            assert_eq!(got, ["/after"], "{name}: the next client");
            let start = Instant::now();
            server.drain(Duration::from_secs(10));
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "{name}: the drain waited {:?}",
                start.elapsed()
            );
        }
    }
}
