//! A busy refusal from admission keeps a keep-alive connection when the shed
//! does not ask to close (`Shed::close` false, as `InFlightCap` sheds), so a
//! refused client asks again on the same connection instead of opening a new
//! one (D-169). A shed that asks to close, a request with a body, and a
//! client that asked to close still close.

#![cfg(feature = "http1")]

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serve_net::{
    Admit, Admitted, Budget, Envelope, ListenerSpec, Profile, ProfileId, ReplyToken, Running,
    Server, Shed, WorkerId, Workers,
};

fn free_addr() -> SocketAddr {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let base = 30_000 + (std::process::id() % 10_000) as u16;
    loop {
        let port = base + NEXT.fetch_add(1, Ordering::Relaxed);
        if let Ok(l) = TcpListener::bind(("127.0.0.1", port)) {
            return l.local_addr().unwrap();
        }
    }
}

fn connect(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s
}

/// Reads `n` whole responses.
fn responses(stream: &mut TcpStream, n: usize) -> Vec<String> {
    let mut got = Vec::new();
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    while out.len() < n {
        loop {
            let text = String::from_utf8_lossy(&got).into_owned();
            let Some(end) = text.find("\r\n\r\n") else {
                break;
            };
            let len = text[..end]
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            if got.len() < end + 4 + len {
                break;
            }
            out.push(text[..end + 4 + len].to_owned());
            got.drain(..end + 4 + len);
            if out.len() == n {
                return out;
            }
        }
        let read = stream.read(&mut buf).expect("read timed out");
        assert!(read > 0, "closed after {out:?}");
        got.extend_from_slice(&buf[..read]);
    }
    out
}

/// Whether the server ends the connection within the read timeout.
fn ends(stream: &mut TcpStream) -> bool {
    let mut buf = [0u8; 64];
    match stream.read(&mut buf) {
        Ok(0) => true,
        Ok(_) => false,
        Err(e) => matches!(
            e.kind(),
            ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
        ),
    }
}

fn closes(response: &str) -> bool {
    response.to_ascii_lowercase().contains("connection: close")
}

const GET: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n";

/// Refuses every request while `busy` is set.
struct Refuser {
    busy: Arc<AtomicBool>,
    close: bool,
}

impl Admit for Refuser {
    fn admit(&self, _worker: WorkerId, _env: &Envelope) -> Result<Admitted, Shed> {
        if self.busy.load(Ordering::Relaxed) {
            Err(Shed {
                retry_after: Some(Duration::from_secs(1)),
                close: self.close,
            })
        } else {
            Ok(Admitted { token: 0 })
        }
    }

    fn release(&self, _worker: WorkerId, _env: &Envelope, _admitted: Admitted) {}
}

fn serve(workers: Workers, close: bool) -> (Running, SocketAddr, Arc<AtomicBool>) {
    let busy = Arc::new(AtomicBool::new(true));
    let addr = free_addr();
    let server = Server::builder()
        .listener(ListenerSpec::tcp("busy", addr.to_string()))
        .workers(workers)
        .admit(Refuser {
            busy: Arc::clone(&busy),
            close,
        })
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    (server, addr, busy)
}

fn drivers() -> [Workers; 2] {
    [Workers::reactor(1), Workers::blocking(8)]
}

#[test]
fn test_a_busy_refusal_keeps_the_connection_for_the_next_request() {
    for workers in drivers() {
        let (server, addr, busy) = serve(workers, false);
        let mut c = connect(addr);
        // Two pipelined requests: both are refused, on the same connection.
        let mut two = GET.to_vec();
        two.extend_from_slice(GET);
        c.write_all(&two).unwrap();
        for r in responses(&mut c, 2) {
            assert!(r.starts_with("HTTP/1.1 503"), "{r}");
            assert!(r.to_ascii_lowercase().contains("retry-after: 1"), "{r}");
            assert!(!closes(&r), "{r}");
        }
        busy.store(false, Ordering::Relaxed);
        c.write_all(GET).unwrap();
        let r = responses(&mut c, 1).remove(0);
        assert!(r.starts_with("HTTP/1.1 200"), "{r}");
        let _ = server.drain(Duration::from_secs(2));
    }
}

#[test]
fn test_a_shed_that_asks_to_close_still_closes() {
    for workers in drivers() {
        let (server, addr, _busy) = serve(workers, true);
        let mut c = connect(addr);
        c.write_all(GET).unwrap();
        let r = responses(&mut c, 1).remove(0);
        assert!(r.starts_with("HTTP/1.1 503"), "{r}");
        assert!(closes(&r), "{r}");
        assert!(ends(&mut c));
        let _ = server.drain(Duration::from_secs(2));
    }
}

#[test]
fn test_a_busy_refusal_of_a_request_with_a_body_closes() {
    for workers in drivers() {
        let (server, addr, _busy) = serve(workers, false);
        for request in [
            &b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\n\r\nabcd"[..],
            &b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nabcd\r\n0\r\n\r\n"[..],
        ] {
            let mut c = connect(addr);
            c.write_all(request).unwrap();
            let r = responses(&mut c, 1).remove(0);
            assert!(r.starts_with("HTTP/1.1 503"), "{r}");
            assert!(closes(&r), "{r}");
            assert!(ends(&mut c));
        }
        // An empty body is no body: the connection stays.
        let mut c = connect(addr);
        c.write_all(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n")
            .unwrap();
        let r = responses(&mut c, 1).remove(0);
        assert!(r.starts_with("HTTP/1.1 503") && !closes(&r), "{r}");
        let _ = server.drain(Duration::from_secs(2));
    }
}

#[test]
fn test_a_busy_refusal_closes_when_the_client_asked_to() {
    for workers in drivers() {
        let (server, addr, _busy) = serve(workers, false);
        for request in [
            &b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"[..],
            &b"GET / HTTP/1.0\r\nHost: x\r\n\r\n"[..],
        ] {
            let mut c = connect(addr);
            c.write_all(request).unwrap();
            let r = responses(&mut c, 1).remove(0);
            assert!(r.contains(" 503 "), "{r}");
            assert!(ends(&mut c));
        }
        let _ = server.drain(Duration::from_secs(2));
    }
}

/// End to end with the default admission: a request over `max_in_flight`
/// is refused and the same connection is served once a slot frees.
#[test]
fn test_in_flight_cap_refusal_keeps_the_connection() {
    for workers in drivers() {
        let held: Arc<Mutex<Vec<ReplyToken>>> = Arc::default();
        let parked = Arc::clone(&held);
        let addr = free_addr();
        let server = Server::builder()
            .listener(ListenerSpec::tcp("cap", addr.to_string()))
            .workers(workers)
            .profile(Profile::new(ProfileId(0)).budget(Budget::new().max_in_flight(1)))
            .serve(serve_net::handler(move |req, reply| {
                reply.text(200, "ok");
                if req.path() == "/slow" {
                    parked.lock().unwrap().push(reply.defer());
                }
            }))
            .unwrap();
        let mut slow = connect(addr);
        slow.write_all(b"GET /slow HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let until = Instant::now() + Duration::from_secs(10);
        while held.lock().unwrap().is_empty() {
            assert!(Instant::now() < until, "the slow request was not parked");
            std::thread::sleep(Duration::from_millis(5));
        }
        let mut c = connect(addr);
        for _ in 0..3 {
            c.write_all(GET).unwrap();
            let r = responses(&mut c, 1).remove(0);
            assert!(r.starts_with("HTTP/1.1 503") && !closes(&r), "{r}");
        }
        for token in held.lock().unwrap().drain(..) {
            assert!(token.complete().is_ok());
        }
        assert!(responses(&mut slow, 1)[0].starts_with("HTTP/1.1 200"));
        c.write_all(GET).unwrap();
        let r = responses(&mut c, 1).remove(0);
        assert!(r.starts_with("HTTP/1.1 200"), "{r}");
        let _ = server.drain(Duration::from_secs(2));
    }
}
