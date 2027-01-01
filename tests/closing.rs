//! Seats given back when a close begins (D-178): a connection that answered
//! in full and handed every byte to the kernel moves from its seats to the
//! closing allowance while net-io sends its FIN and runs out the linger.

#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serve_net::engine::RefusalKind;
use serve_net::{ListenerSpec, Running, Server, Workers};

const CLOSE: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
const BIG: &[u8] = b"GET /big HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";

/// Larger than any loopback send buffer, so a client that does not read
/// leaves most of it queued in the server.
static LARGE: [u8; 32 << 20] = [0; 32 << 20];

fn server(workers: Workers, limits: serve_net::Limits) -> Running {
    Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(workers)
        .limits(limits)
        .serve(serve_net::handler(|req, reply| {
            if req.path() == "/big" {
                reply.status(200).body_static(&LARGE);
            } else {
                reply.text(200, "ok");
            }
        }))
        .unwrap()
}

fn connect(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s
}

/// Sends `request` and reads the answer to the server's end of stream,
/// keeping the socket open: the server's close is then in its linger.
fn answered(addr: SocketAddr, request: &[u8]) -> (TcpStream, String) {
    let mut s = connect(addr);
    s.write_all(request).unwrap();
    let mut got = String::new();
    s.read_to_string(&mut got).unwrap();
    (s, got)
}

fn status(got: &str) -> &str {
    got.lines().next().unwrap_or("")
}

/// Four clients that open a connection per request, each connecting again
/// as soon as it has read its answer: at most 4 seats are in use, though
/// the connections before can still be closing.
fn per_request_clients(running: &Running) {
    let addr = running.local_addr().unwrap();
    let wrong = Arc::new(Mutex::new(Vec::<String>::new()));
    let clients: Vec<_> = (0..4)
        .map(|_| {
            let wrong = Arc::clone(&wrong);
            std::thread::spawn(move || {
                for _ in 0..2_000 {
                    let (s, got) = answered(addr, CLOSE);
                    drop(s);
                    if !got.starts_with("HTTP/1.1 200") {
                        wrong.lock().unwrap().push(got);
                    }
                }
            })
        })
        .collect();
    for c in clients {
        c.join().unwrap();
    }
    let wrong = wrong.lock().unwrap();
    let stats = running.stats();
    assert!(
        wrong.is_empty(),
        "{} of 8000 requests got no 200, first {:?}; shed {}, busy refusals {}",
        wrong.len(),
        wrong.first(),
        stats.shed,
        stats.refused_for(RefusalKind::Busy)
    );
    assert_eq!(stats.shed, 0);
    assert_eq!(stats.refused_for(RefusalKind::Busy), 0);
}

#[test]
fn test_clients_that_connect_per_request_are_never_refused_blocking() {
    // Soft cap 6 of 8 threads.
    let running = server(Workers::blocking(8), serve_net::Limits::new());
    per_request_clients(&running);
}

#[test]
fn test_clients_that_connect_per_request_are_never_refused_reactor() {
    // One worker that these clients keep busy sees each client's end of
    // stream a pass or more late, so 12 to 25 closes were seen waiting for
    // it at once: more than the 8 places the default headroom (16) gives
    // under a soft cap of 6. A headroom of 64 gives 32. Before the seats
    // came back at close, this run refused 28 to 43 of the 8000.
    let running = server(
        Workers::reactor(1),
        serve_net::Limits::new()
            .max_connections(6)
            .hard_cap_headroom(64),
    );
    per_request_clients(&running);
}

#[test]
fn test_a_full_closing_allowance_keeps_the_cap() {
    // Blocking(8): soft cap 6, hard cap 22, so the allowance holds 8. A
    // linger longer than the test keeps every close in it.
    let running = server(
        Workers::blocking(8),
        serve_net::Limits::new().linger(Duration::from_secs(30), 64 * 1024),
    );
    let addr = running.local_addr().unwrap();
    let mut held = Vec::new();
    // 8 closes fill the allowance; 6 more keep their seats and fill the
    // cap. Without the allowance the 7th would already be refused.
    for i in 0..14 {
        let (s, got) = answered(addr, CLOSE);
        assert!(
            got.starts_with("HTTP/1.1 200"),
            "client {i}: {}",
            status(&got)
        );
        held.push(s);
    }
    // The cap still holds: the next client is refused as busy.
    let (s, got) = answered(addr, CLOSE);
    assert!(got.starts_with("HTTP/1.1 503"), "{}", status(&got));
    drop(s);
    assert_eq!(running.stats().refused_for(RefusalKind::Busy), 1);
    // The clients close; seats and allowance come back, and a client is
    // served again.
    drop(held);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (_s, got) = answered(addr, CLOSE);
        if got.starts_with("HTTP/1.1 200") {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "{}", status(&got));
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn test_a_slow_reader_keeps_its_seat_while_output_is_queued() {
    let running = server(Workers::blocking(8), serve_net::Limits::new());
    let addr = running.local_addr().unwrap();
    // Six clients ask for a large answer and do not read it: most of it is
    // still queued, so each keeps its seat and the cap of 6 is full.
    let mut slow = Vec::new();
    for _ in 0..6 {
        let mut s = connect(addr);
        s.write_all(BIG).unwrap();
        slow.push(s);
    }
    // Their heads are in: wait until the server is writing to all six.
    let mut head = [0u8; 12];
    for s in &mut slow {
        s.read_exact(&mut head).unwrap();
        assert_eq!(&head, b"HTTP/1.1 200");
    }
    let (s, got) = answered(addr, CLOSE);
    assert!(got.starts_with("HTTP/1.1 503"), "{}", status(&got));
    drop(s);
    // Once they read it all, their closes give the seats back.
    let readers: Vec<_> = slow
        .into_iter()
        .map(|mut s| {
            std::thread::spawn(move || {
                let mut sink = Vec::new();
                s.read_to_end(&mut sink).unwrap();
                assert!(sink.len() >= LARGE.len());
            })
        })
        .collect();
    for r in readers {
        r.join().unwrap();
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (_s, got) = answered(addr, CLOSE);
        if got.starts_with("HTTP/1.1 200") {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "{}", status(&got));
        std::thread::sleep(Duration::from_millis(20));
    }
}
