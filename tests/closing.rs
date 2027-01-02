//! Seats given back when a close begins (D-178): a connection that answered
//! in full and handed every byte to the kernel moves from its seats to the
//! closing allowance while net-io sends its FIN and runs out the linger.

#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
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

/// As `answered`, closing at once; an error when the connection is reset.
/// The answer, or the step that failed and how.
fn try_answered(
    addr: SocketAddr,
    request: &[u8],
) -> Result<String, (&'static str, std::io::Error)> {
    let mut s = TcpStream::connect(addr).map_err(|e| ("connect", e))?;
    s.set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(|e| ("timeout", e))?;
    s.write_all(request).map_err(|e| ("write", e))?;
    let mut got = String::new();
    s.read_to_string(&mut got).map_err(|e| ("read", e))?;
    Ok(got)
}

/// Waits until a client is served again, as closes still under way end.
fn served_again(addr: SocketAddr) {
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

fn status(got: &str) -> &str {
    got.lines().next().unwrap_or("")
}

/// Four clients that open a connection per request, each connecting again
/// as soon as it has read its answer. Four is under the soft cap of 6, so
/// the clients alone never fill it: a connection is refused only when
/// closes kept their seats because the closing allowance was full.
///
/// How full the allowance gets is the rate of closes times how long each
/// waits for its client's end of stream, and on a small, busy machine that
/// wait runs from under a millisecond to a few hundred. So the promise
/// checked here is the one the design makes: every answer is a 200 or a
/// busy refusal, a refusal comes only with closes that kept their seats,
/// and the server serves again once the clients stop.
fn per_request_clients(running: &Running) {
    let addr = running.local_addr().unwrap();
    let wrong = Arc::new(Mutex::new(Vec::<String>::new()));
    let busy = Arc::new(AtomicU64::new(0));
    let reset = Arc::new(AtomicU64::new(0));
    // What each reset was, for the failure message: a reset from net-io's
    // hard cap, or something before the server (a full accept queue).
    let kinds = Arc::new(Mutex::new(Vec::<String>::new()));
    let clients: Vec<_> = (0..4)
        .map(|_| {
            let (wrong, busy, reset) = (Arc::clone(&wrong), Arc::clone(&busy), Arc::clone(&reset));
            let kinds = Arc::clone(&kinds);
            std::thread::spawn(move || {
                for _ in 0..2_000 {
                    // net-io's hard cap turns a connection away with a
                    // reset, before serve-net sees it.
                    let got = match try_answered(addr, CLOSE) {
                        Ok(got) => got,
                        Err((step, e)) => {
                            reset.fetch_add(1, Ordering::Relaxed);
                            kinds.lock().unwrap().push(format!("{step} {:?}", e.kind()));
                            continue;
                        }
                    };
                    if got.starts_with("HTTP/1.1 503") {
                        busy.fetch_add(1, Ordering::Relaxed);
                    } else if !got.starts_with("HTTP/1.1 200") {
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
    let (busy, reset) = (busy.load(Ordering::Relaxed), reset.load(Ordering::Relaxed));
    let stats = running.stats();
    assert!(
        wrong.is_empty(),
        "{} answers neither 200 nor 503, first {:?}",
        wrong.len(),
        wrong.first()
    );
    assert_eq!(stats.refused_for(RefusalKind::Busy), busy);
    assert_eq!(stats.shed, busy);
    assert_eq!(stats.shed_silent, 0);
    assert!(
        busy + reset == 0 || stats.closes_kept_seats > 0,
        "{busy} refused and {reset} reset with no close keeping its seats: {:?}",
        kinds.lock().unwrap()
    );
    // The clients stopped: every close ends, and a client is served.
    served_again(addr);
}

#[test]
fn test_clients_that_connect_per_request_are_refused_only_past_the_allowance_blocking() {
    // Soft cap 6 of 8 threads; the allowance holds 8.
    let running = server(Workers::blocking(8), serve_net::Limits::new());
    per_request_clients(&running);
}

#[test]
fn test_clients_that_connect_per_request_are_refused_only_past_the_allowance_reactor() {
    // One worker these clients keep busy sees each end of stream a pass or
    // more late. The default headroom (16) over a soft cap of 6 gives the
    // allowance 8 places.
    let running = server(
        Workers::reactor(1),
        serve_net::Limits::new().max_connections(6),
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
    let stats = running.stats();
    assert_eq!(stats.refused_for(RefusalKind::Busy), 1);
    // The six past the allowance kept their seats.
    assert_eq!(stats.closes_kept_seats, 6);
    // The clients close; seats and allowance come back, and a client is
    // served again.
    drop(held);
    served_again(addr);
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
    served_again(addr);
}
