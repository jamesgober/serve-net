//! A client that leaves while its reply is deferred: its token reads as
//! cancelled soon after, so queued work for it can be skipped.
//!
//! Ignored until net-io reports a peer's close during a park (D-173): today
//! both drivers notice it only at the reply's deadline.

#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serve_net::{
    Envelope, HttpReply, HttpRequest, HttpService, ListenerSpec, Outcome, Server, Workers,
};

struct Defer(Arc<Mutex<Vec<serve_net::ReplyToken>>>);

impl HttpService for Defer {
    fn call(&self, _req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        let token = reply.defer();
        self.0.lock().unwrap().push(token);
        Outcome::Deferred
    }
}

fn left_while_parked(workers: Workers) -> Duration {
    let tokens = Arc::new(Mutex::new(Vec::new()));
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(workers)
        .serve(Defer(Arc::clone(&tokens)))
        .unwrap();
    let addr = server.local_addr().unwrap();
    let mut s = TcpStream::connect(addr).unwrap();
    s.write_all(b"GET / HTTP/1.1\r\nHost: a\r\n\r\n").unwrap();
    let wait = Instant::now();
    while tokens.lock().unwrap().is_empty() {
        assert!(wait.elapsed() < Duration::from_secs(10), "never deferred");
        std::thread::sleep(Duration::from_millis(2));
    }
    drop(s);
    let left = Instant::now();
    while !tokens.lock().unwrap()[0].is_cancelled() {
        if left.elapsed() > Duration::from_secs(3) {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let took = left.elapsed();
    let _ = server.drain(Duration::from_secs(2));
    took
}

#[test]
#[ignore = "net-io 0.8 does not report a peer's close during a park (D-173)"]
fn test_peer_gone_while_parked_reactor() {
    let took = left_while_parked(Workers::reactor(1));
    assert!(
        took < Duration::from_secs(1),
        "reactor: still not cancelled after {took:?}"
    );
}

#[test]
#[ignore = "net-io 0.8 does not report a peer's close during a park (D-173)"]
fn test_peer_gone_while_parked_blocking() {
    let took = left_while_parked(Workers::blocking(4));
    assert!(
        took < Duration::from_secs(1),
        "blocking: still not cancelled after {took:?}"
    );
}

/// Completes each deferred reply 200 ms later, from another thread.
struct Later;

impl HttpService for Later {
    fn call(&self, _req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        let mut token = reply.defer();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            token.reply().text(200, "late");
            let _ = token.complete();
        });
        Outcome::Deferred
    }
}

/// A client that closes only its sending side after the request still gets
/// its deferred answer: a FIN says it sends nothing more, not that it left.
fn half_closed_gets_answer(workers: Workers) {
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(workers)
        .serve(Later)
        .unwrap();
    let addr = server.local_addr().unwrap();
    for _ in 0..5 {
        let mut s = TcpStream::connect(addr).unwrap();
        s.write_all(b"GET / HTTP/1.1\r\nHost: a\r\n\r\n").unwrap();
        s.shutdown(Shutdown::Write).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut got = String::new();
        let _ = s.read_to_string(&mut got);
        assert!(
            got.starts_with("HTTP/1.1 200"),
            "half-closed client got: {got:?}"
        );
        assert!(got.ends_with("late"), "{got:?}");
    }
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_half_closed_client_gets_deferred_answer_reactor() {
    half_closed_gets_answer(Workers::reactor(1));
}

#[test]
fn test_half_closed_client_gets_deferred_answer_blocking() {
    half_closed_gets_answer(Workers::blocking(4));
}
