//! Real sockets on 127.0.0.1: the Tier 1 server end to end.

#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

fn start() -> serve_net::Running {
    serve_net::http("127.0.0.1:0", |req, reply| match req.path() {
        "/health" => {
            reply.text(200, "ok");
        }
        _ => {
            reply.text(404, "not found");
        }
    })
    .unwrap()
}

/// Sends `request` and reads one response with a `Content-Length` body.
fn exchange(stream: &mut TcpStream, request: &[u8]) -> String {
    stream.write_all(request).unwrap();
    let mut got = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let n = stream.read(&mut buf).expect("read timed out");
        assert!(n > 0, "closed before a full response: {got:?}");
        got.extend_from_slice(&buf[..n]);
        let text = String::from_utf8_lossy(&got);
        if let Some(end) = text.find("\r\n\r\n") {
            let len = text[..end]
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            if got.len() >= end + 4 + len {
                return text.into_owned();
            }
        }
    }
}

/// Whether a new connection gets an answer. A refusal may be a reset, and
/// the reset may arrive while the client still connects.
fn served(addr: SocketAddr) -> bool {
    let Ok(mut c) = TcpStream::connect(addr) else {
        return false;
    };
    let _ = c.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = c.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    matches!(c.read(&mut [0u8; 64]), Ok(n) if n > 0)
}

/// The server closing the connection, as the client sees it: macOS can
/// report a close at accept as a reset to `connect` itself, and any system
/// can report it to a write or a read.
fn closed(e: &std::io::Error) -> bool {
    use std::io::ErrorKind::{BrokenPipe, ConnectionAborted, ConnectionReset};
    matches!(e.kind(), ConnectionReset | BrokenPipe | ConnectionAborted)
}

/// Sends `request` on a new connection: `true` when any reply comes back,
/// `false` when the server closed the connection without one. Anything else
/// (a timeout, another error) fails the test.
fn answered(addr: SocketAddr, request: &[u8]) -> bool {
    let mut c = match TcpStream::connect(addr) {
        Ok(c) => c,
        Err(e) if closed(&e) => return false,
        Err(e) => panic!("connect: {e}"),
    };
    // A socket the server already reset can refuse the option (macOS).
    let _ = c.set_read_timeout(Some(Duration::from_secs(5)));
    match c.write_all(request) {
        Ok(()) => {}
        Err(e) if closed(&e) => return false,
        Err(e) => panic!("write: {e}"),
    }
    match c.read(&mut [0u8; 64]) {
        Ok(n) => n > 0,
        Err(e) if closed(&e) => false,
        Err(e) => panic!("read: {e}"),
    }
}

fn connect(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s
}

#[test]
fn test_loopback_routes_and_keep_alive() {
    let server = start();
    let addr = server.local_addr().unwrap();
    let mut c = connect(addr);
    let a = exchange(&mut c, b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.starts_with("HTTP/1.1 200"), "{a}");
    assert!(a.ends_with("ok"), "{a}");
    // The same connection again: keep-alive.
    let b = exchange(&mut c, b"GET /missing HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(b.starts_with("HTTP/1.1 404"), "{b}");
    drop(c);
    let report = server.drain(Duration::from_secs(2));
    assert_eq!(report.killed, 0);
}

#[test]
fn test_loopback_pipelined_requests_both_answered() {
    let server = start();
    let addr = server.local_addr().unwrap();
    let mut c = connect(addr);
    c.write_all(b"GET /health HTTP/1.1\r\nHost: x\r\n\r\nGET /other HTTP/1.1\r\nHost: x\r\n\r\n")
        .unwrap();
    let mut got = Vec::new();
    let mut buf = [0u8; 4096];
    while String::from_utf8_lossy(&got).matches("HTTP/1.1 ").count() < 2
        || !String::from_utf8_lossy(&got).ends_with("not found")
    {
        let n = c.read(&mut buf).expect("read timed out");
        assert!(n > 0, "closed early: {:?}", String::from_utf8_lossy(&got));
        got.extend_from_slice(&buf[..n]);
    }
    let text = String::from_utf8_lossy(&got);
    let first = text.find("HTTP/1.1 200").unwrap();
    let second = text.find("HTTP/1.1 404").unwrap();
    assert!(first < second, "{text}");
}

#[test]
fn test_loopback_sequential_connections() {
    let server = start();
    let addr = server.local_addr().unwrap();
    for i in 0..20 {
        let mut c = connect(addr);
        let a = exchange(
            &mut c,
            b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
        );
        assert!(a.starts_with("HTTP/1.1 200"), "connection {i}: {a}");
    }
    let report = server.drain(Duration::from_secs(2));
    assert_eq!(report.killed, 0);
}

#[test]
fn test_loopback_drain_handle_ends_wait() {
    let server = start();
    let addr = server.local_addr().unwrap();
    let mut idle = connect(addr);
    let a = exchange(&mut idle, b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.starts_with("HTTP/1.1 200"), "{a}");
    let handle = server.drain_handle();
    let stopper = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        handle.drain(Duration::from_secs(2));
    });
    let report = server.wait();
    stopper.join().unwrap();
    assert_eq!(report.killed, 0, "{report:?}");
    // The idle keep-alive connection was closed by the drain.
    let mut buf = [0u8; 16];
    assert_eq!(idle.read(&mut buf).unwrap_or(0), 0);
}

#[test]
fn test_loopback_behind_proxy_many_connections_from_one_peer() {
    use serve_net::{Ingress, ListenerSpec, ProxySource, Server, TrustedProxies};
    let server = Server::builder()
        .listener(
            ListenerSpec::tcp("site", "127.0.0.1:0").ingress(Ingress::Proxy(
                ProxySource::forwarded_for(TrustedProxies::loopback()),
            )),
        )
        .serve(serve_net::handler(|req, reply| {
            let client = req
                .client()
                .addr()
                .map(|a| a.to_string())
                .unwrap_or_default();
            reply.text(200, &client);
        }))
        .unwrap();
    let addr = server.local_addr().unwrap();
    // More connections at once than net-io's per-source default (16 on the
    // blocking driver): the proxy is one peer for every client.
    let mut conns: Vec<TcpStream> = (0..24).map(|_| connect(addr)).collect();
    for (i, c) in conns.iter_mut().enumerate() {
        let req = format!("GET / HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: 192.0.2.{i}\r\n\r\n");
        let a = exchange(c, req.as_bytes());
        assert!(a.starts_with("HTTP/1.1 200"), "connection {i}: {a}");
        assert!(a.ends_with(&format!("192.0.2.{i}")), "{a}");
    }
    drop(conns);
    let report = server.drain(Duration::from_secs(2));
    assert_eq!(report.killed, 0);
}

#[test]
fn test_loopback_mixed_server_keeps_per_source_cap_on_direct_listener() {
    use serve_net::{Ingress, ListenerSpec, ProxySource, Server, TrustedProxies};
    let server = Server::builder()
        .listener(
            ListenerSpec::tcp("site", "127.0.0.1:0").ingress(Ingress::Proxy(
                ProxySource::forwarded_for(TrustedProxies::loopback()),
            )),
        )
        .listener(ListenerSpec::tcp("direct", "127.0.0.1:0"))
        .transport_limits(
            net_io::Limits::builder()
                .max_per_source(16, net_io::PrefixPolicy::DEFAULT)
                .build()
                .unwrap(),
        )
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    let listeners = server.listeners();
    let proxied = listeners[0].local.socket_addr().unwrap();
    let direct = listeners[1].local.socket_addr().unwrap();
    // The proxy listener takes more than the per-source cap from one peer.
    let mut through: Vec<TcpStream> = (0..20).map(|_| connect(proxied)).collect();
    for (i, c) in through.iter_mut().enumerate() {
        let a = exchange(
            c,
            b"GET / HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: 192.0.2.1\r\n\r\n",
        );
        assert!(a.starts_with("HTTP/1.1 200"), "proxied {i}: {a}");
    }
    // The direct listener still caps one address: the 17th is not served.
    let mut held: Vec<TcpStream> = (0..16).map(|_| connect(direct)).collect();
    for (i, c) in held.iter_mut().enumerate() {
        let a = exchange(c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(a.starts_with("HTTP/1.1 200"), "direct {i}: {a}");
    }
    assert!(!served(direct), "a 17th connection from one address");
    drop((through, held));
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_loopback_bind_conflict_names_listener() {
    let first = start();
    let addr = first.local_addr().unwrap();
    let err = serve_net::http(addr, |_req, reply| {
        reply.text(200, "x");
    })
    .unwrap_err();
    assert!(
        matches!(&err, serve_net::ServeError::Bind { listener, .. } if listener == "http-0"),
        "{err}"
    );
}

#[test]
fn test_loopback_http_behind_proxy_takes_forwarded_client() {
    let server = serve_net::http_behind_proxy("127.0.0.1:0", "127.0.0.1, ::1", |req, reply| {
        let client = req
            .client()
            .addr()
            .map(|a| a.to_string())
            .unwrap_or_default();
        reply.text(200, &client);
    })
    .unwrap();
    let addr = server.local_addr().unwrap();
    let mut c = connect(addr);
    let a = exchange(
        &mut c,
        b"GET / HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: 203.0.113.7\r\n\r\n",
    );
    assert!(a.ends_with("203.0.113.7"), "{a}");
    // A trusted peer without the header is refused.
    let mut c2 = connect(addr);
    let b = exchange(&mut c2, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(b.starts_with("HTTP/1.1 400"), "{b}");
    let bad = serve_net::http_behind_proxy("127.0.0.1:0", "not an address", |_req, reply| {
        reply.text(200, "x");
    })
    .unwrap_err();
    assert!(
        matches!(&bad, serve_net::ServeError::Config(e) if e.has(serve_net::RuleId::TrustParse)),
        "{bad}"
    );
}

#[test]
fn test_loopback_stats_health_listeners() {
    let server = start();
    let addr = server.local_addr().unwrap();
    let mut c = connect(addr);
    for _ in 0..3 {
        let a = exchange(&mut c, b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(a.starts_with("HTTP/1.1 200"), "{a}");
    }
    let a = exchange(&mut c, b"GET /x HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.starts_with("HTTP/1.1 404"), "{a}");
    let stats = server.stats();
    assert_eq!(stats.requests, 4, "{stats:?}");
    assert_eq!(stats.replied, 4);
    assert_eq!(stats.refused, 0);
    assert!(stats.bytes_in > 0 && stats.bytes_out > 0);
    // net-io counts an accept on its accept thread after it hands the
    // connection to a worker, so on a loaded host the worker can serve all
    // four requests before the count lands: wait for it.
    let until = std::time::Instant::now() + Duration::from_secs(5);
    let mut accepted = stats.transport.accepted;
    while accepted == 0 && std::time::Instant::now() < until {
        std::thread::sleep(Duration::from_millis(10));
        accepted = server.stats().transport.accepted;
    }
    assert_eq!(accepted, 1);
    assert!(server.health().is_ok(), "{:?}", server.health());
    let listeners = server.listeners();
    assert_eq!(listeners.len(), 1);
    assert_eq!(listeners[0].name, "http-0");
    assert_eq!(listeners[0].state, serve_net::ListenerState::Accepting);
    assert_eq!(listeners[0].ingress, serve_net::IngressKind::Direct);
    server.close_door();
    assert_eq!(
        server.listeners()[0].state,
        serve_net::ListenerState::DoorClosed
    );
    drop(c);
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_loopback_malformed_request_refused_and_counted() {
    let server = start();
    let addr = server.local_addr().unwrap();
    let mut c = connect(addr);
    let a = exchange(
        &mut c,
        b"GET / HTTP/1.1\r\nHost: x\r\nContent-Length: nope\r\n\r\n",
    );
    assert!(a.starts_with("HTTP/1.1 400"), "{a}");
    let stats = server.stats();
    assert_eq!(stats.refused, 1, "{stats:?}");
    assert_eq!(
        stats.refused_for(serve_net::engine::RefusalKind::Malformed),
        1
    );
    let _ = server.drain(Duration::from_secs(2));
}

/// Denies every write after the first response of a connection.
struct DenySecond;

impl serve_net::Gate for DenySecond {
    type Ticket = u32;
    fn admit(
        &self,
        _info: &serve_net::net_io::ConnectionInfo,
        _stage: serve_net::net_io::AdmitStage,
    ) -> Result<serve_net::net_io::Admitted<u32>, serve_net::net_io::Refusal> {
        Ok(serve_net::net_io::Admitted {
            lane: serve_net::Lane(0),
            ticket: 0,
            tag: serve_net::net_io::GateTag(0),
        })
    }
    fn readmit(
        &self,
        _ticket: &mut u32,
        _info: &serve_net::net_io::ConnectionInfo,
    ) -> Result<(), serve_net::net_io::Refusal> {
        Ok(())
    }
    fn check(
        &self,
        ticket: &mut u32,
        write: &serve_net::net_io::WriteCheck,
    ) -> Result<(), serve_net::net_io::Denial> {
        if !write.response_started {
            *ticket += 1;
        }
        if *ticket >= 2 {
            Err(serve_net::net_io::Denial { code: 429 })
        } else {
            Ok(())
        }
    }
}

#[test]
fn test_loopback_gate_denial_writes_refusal_on_second_reply() {
    use serve_net::{ListenerSpec, Server};
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .gate(DenySecond)
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    let addr = server.local_addr().unwrap();
    let mut c = connect(addr);
    let a = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.starts_with("HTTP/1.1 200"), "{a}");
    // The second reply is denied before its first byte: the refusal goes out
    // in its place (the per-reply boundary) and the connection closes.
    let b = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(b.starts_with("HTTP/1.1 429"), "{b}");
    let _ = server.drain(Duration::from_secs(2));
}

/// Tags each connection with its accept count, plus a marker.
struct Tagger(std::sync::atomic::AtomicU64);

impl serve_net::Gate for Tagger {
    type Ticket = ();
    fn admit(
        &self,
        _info: &serve_net::net_io::ConnectionInfo,
        _stage: serve_net::net_io::AdmitStage,
    ) -> Result<serve_net::net_io::Admitted<()>, serve_net::net_io::Refusal> {
        let n = self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(serve_net::net_io::Admitted {
            lane: serve_net::Lane(0),
            ticket: (),
            tag: serve_net::GateTag(0xA000 + n),
        })
    }
    fn readmit(
        &self,
        _ticket: &mut (),
        _info: &serve_net::net_io::ConnectionInfo,
    ) -> Result<(), serve_net::net_io::Refusal> {
        Ok(())
    }
    fn check(
        &self,
        _ticket: &mut (),
        _write: &serve_net::net_io::WriteCheck,
    ) -> Result<(), serve_net::net_io::Denial> {
        Ok(())
    }
}

struct EchoTag;

impl serve_net::HttpService for EchoTag {
    fn call(
        &self,
        _req: &serve_net::HttpRequest<'_>,
        env: &serve_net::Envelope,
        reply: &mut serve_net::HttpReply,
    ) -> serve_net::Outcome {
        reply.text(200, &format!("{:x}", env.gate_tag().0));
        serve_net::Outcome::Done
    }
}

#[test]
fn test_loopback_gate_tag_reaches_the_envelope() {
    use serve_net::{ListenerSpec, Server};
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .gate(Tagger(std::sync::atomic::AtomicU64::new(0)))
        .serve(EchoTag)
        .unwrap();
    let addr = server.local_addr().unwrap();
    // Each connection carries its own tag, on every request it makes.
    let mut first = connect(addr);
    let a = exchange(&mut first, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.ends_with("\r\n\r\na000"), "{a}");
    let mut second = connect(addr);
    let b = exchange(&mut second, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(b.ends_with("\r\n\r\na001"), "{b}");
    let c = exchange(&mut first, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(c.ends_with("\r\n\r\na000"), "{c}");
    let _ = server.drain(Duration::from_secs(2));
}

#[derive(Default)]
struct Seen {
    accepted: std::sync::atomic::AtomicU32,
    ends: std::sync::Mutex<Vec<serve_net::EndReason>>,
}

struct Sink(std::sync::Arc<Seen>);

impl serve_net::EventSink for Sink {
    fn event(&self, event: &serve_net::net_io::Event) {
        if matches!(event, serve_net::net_io::Event::Accepted { .. }) {
            self.0
                .accepted
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

struct Ends(std::sync::Arc<Seen>);

impl serve_net::Observer for Ends {
    fn connection_ended(&self, _c: serve_net::ConnectionId, end: serve_net::EndReason, _n: u32) {
        self.0.ends.lock().unwrap().push(end);
    }
}

#[test]
fn test_loopback_events_and_transport_end_reason() {
    use serve_net::{KeepAlive, ListenerSpec, Server};
    let seen = std::sync::Arc::new(Seen::default());
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .keep_alive(KeepAlive::new().idle(Duration::from_millis(200)))
        .events(Sink(std::sync::Arc::clone(&seen)))
        .observer(Ends(std::sync::Arc::clone(&seen)))
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    let addr = server.local_addr().unwrap();
    let mut c = connect(addr);
    let a = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.starts_with("HTTP/1.1 200"), "{a}");
    // Idle past the keep-alive timeout: net-io closes it, and the end reason
    // is net-io's.
    let mut buf = [0u8; 16];
    assert_eq!(c.read(&mut buf).unwrap_or(0), 0);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while seen.ends.lock().unwrap().is_empty() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(seen.accepted.load(std::sync::atomic::Ordering::Relaxed), 1);
    let ends = seen.ends.lock().unwrap().clone();
    assert_eq!(
        ends,
        vec![serve_net::EndReason::Transport(
            serve_net::CloseReason::Idle
        )]
    );
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_loopback_drain_with_slow_request_in_flight() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let started = std::sync::Arc::new(AtomicBool::new(false));
    let flag = std::sync::Arc::clone(&started);
    let server = serve_net::http("127.0.0.1:0", move |_req, reply| {
        flag.store(true, Ordering::Release);
        std::thread::sleep(Duration::from_millis(300));
        reply.text(200, "slow");
    })
    .unwrap();
    let addr = server.local_addr().unwrap();
    let client = std::thread::spawn(move || {
        let mut c = connect(addr);
        exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
    });
    while !started.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(5));
    }
    let report = server.drain(Duration::from_secs(5));
    let reply = client.join().unwrap();
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    assert!(
        reply.to_ascii_lowercase().contains("connection: close"),
        "{reply}"
    );
    assert_eq!(report.killed, 0, "{report:?}");
    assert_eq!(report.requests_finished, 1, "{report:?}");
}

/// NFR-19 in miniature: connections opened and closed in rounds at the soft
/// cap. A seat, an admission slot, or a connection that leaked would show as a
/// 503 in a later round or as an open connection at the end.
///
/// A round waits for serve-net to report every end, not for net-io's open
/// count: net-io lets go of a connection before it calls the session's
/// `on_close`, which is where the seat comes back, so a round that started on
/// net-io's count alone could meet a seat a few microseconds from free.
#[test]
fn test_loopback_rounds_at_the_soft_cap_leak_nothing() {
    use serve_net::{Limits, ListenerSpec, Server};
    let seen = std::sync::Arc::new(Seen::default());
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .limits(Limits::new().max_connections(8))
        .observer(Ends(std::sync::Arc::clone(&seen)))
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    let addr = server.local_addr().unwrap();
    for round in 0..5 {
        let mut conns: Vec<TcpStream> = (0..8).map(|_| connect(addr)).collect();
        for (i, c) in conns.iter_mut().enumerate() {
            let a = exchange(c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
            assert!(
                a.starts_with("HTTP/1.1 200"),
                "round {round}, connection {i}: {a}"
            );
        }
        // One over the cap gets the busy refusal, not a reset.
        let mut extra = connect(addr);
        let busy = exchange(&mut extra, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(busy.starts_with("HTTP/1.1 503"), "round {round}: {busy}");
        drop(extra);
        drop(conns);
        let ended = 9 * (round + 1);
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while seen.ends.lock().unwrap().len() < ended && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(seen.ends.lock().unwrap().len(), ended, "round {round}");
        assert_eq!(server.stats().transport.open, 0, "round {round}");
    }
    let stats = server.stats();
    assert_eq!(stats.replied, 40, "{stats:?}");
    assert_eq!(stats.shed, 5, "{stats:?}");
    let report = server.drain(Duration::from_secs(2));
    assert_eq!(report.killed, 0);
}

/// Opens `n` connections that never send a byte, a few milliseconds apart
/// so the first is the oldest, and waits until the server holds them all.
fn silent(server: &serve_net::Running, addr: SocketAddr, n: usize) -> Vec<TcpStream> {
    let held: Vec<TcpStream> = (0..n)
        .map(|_| {
            let c = connect(addr);
            std::thread::sleep(Duration::from_millis(5));
            c
        })
        .collect();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while server.stats().transport.open < n as u64 {
        assert!(std::time::Instant::now() < deadline, "{:?}", server.stats());
        std::thread::sleep(Duration::from_millis(5));
    }
    held
}

/// Whether the server closed `c` (end of stream or a reset) within `wait`.
fn closed_within(c: &mut TcpStream, wait: Duration) -> bool {
    c.set_read_timeout(Some(wait)).unwrap();
    let mut buf = [0u8; 64];
    match c.read(&mut buf) {
        Ok(0) => true,
        Ok(_) => false,
        Err(e) => !matches!(
            e.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
        ),
    }
}

/// D-131: a cap full of connections that never spoke does not lock real
/// clients out until `head_timeout`. Past the grace, a new connection sheds
/// the oldest silent one and is served at once.
#[test]
fn test_loopback_silent_connections_make_room_for_a_real_client() {
    use serve_net::{EndReason, Limits, ListenerSpec, Server};
    let seen = std::sync::Arc::new(Seen::default());
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .limits(Limits::new().max_connections(8))
        .observer(Ends(std::sync::Arc::clone(&seen)))
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    let addr = server.local_addr().unwrap();
    let mut held = silent(&server, addr, 8);
    // Past the default grace of 1 s.
    std::thread::sleep(Duration::from_millis(1_200));
    let started = std::time::Instant::now();
    let mut c = connect(addr);
    let a = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    let took = started.elapsed();
    assert!(a.starts_with("HTTP/1.1 200"), "{a}");
    assert!(took < Duration::from_secs(1), "served after {took:?}");
    // The oldest silent connection was closed for it, and only that one.
    assert!(closed_within(&mut held[0], Duration::from_secs(2)));
    for (i, h) in held.iter_mut().enumerate().skip(1) {
        assert!(
            !closed_within(h, Duration::from_millis(20)),
            "silent connection {i} closed too"
        );
    }
    let stats = server.stats();
    assert_eq!((stats.shed, stats.shed_silent), (1, 1), "{stats:?}");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !seen.ends.lock().unwrap().contains(&EndReason::ShedSilent) {
        assert!(std::time::Instant::now() < deadline, "{:?}", seen.ends);
        std::thread::sleep(Duration::from_millis(5));
    }
    // The next client sheds the next oldest.
    let mut d = connect(addr);
    let b = exchange(&mut d, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(b.starts_with("HTTP/1.1 200"), "{b}");
    assert!(closed_within(&mut held[1], Duration::from_secs(2)));
    assert_eq!(server.stats().shed_silent, 2);
}

/// A client that meets a cap of silent connections still inside their grace
/// is refused with the usual 503 and `retry-after: 1`; its retry a second
/// later is served. Nothing younger than the grace is shed.
#[test]
fn test_loopback_silent_connections_inside_the_grace_are_kept() {
    use serve_net::{Limits, ListenerSpec, Server};
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .limits(Limits::new().max_connections(4).silent_grace(Some(GRACE)))
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    // Long enough that a loaded machine opens the four and the fifth well
    // inside it.
    const GRACE: Duration = Duration::from_secs(3);
    let addr = server.local_addr().unwrap();
    let started = std::time::Instant::now();
    let mut held = silent(&server, addr, 4);
    let mut c = connect(addr);
    let busy = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(busy.starts_with("HTTP/1.1 503"), "{busy}");
    assert!(busy.contains("retry-after: 1"), "{busy}");
    assert_eq!(server.stats().shed_silent, 0);
    for h in &mut held {
        assert!(!closed_within(h, Duration::from_millis(20)));
    }
    assert!(started.elapsed() < GRACE, "the setup outran the grace");
    // A retry once the silent connections are past their grace.
    std::thread::sleep((started + GRACE + Duration::from_millis(100)) - std::time::Instant::now());
    let mut retry = connect(addr);
    let a = exchange(&mut retry, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.starts_with("HTTP/1.1 200"), "{a}");
    assert_eq!(server.stats().shed_silent, 1);
}

/// Shedding never takes a connection that sent a full head: one waiting for
/// the rest of its body, one between keep-alive requests. With the cap full
/// of those, a new client is refused, and the request in progress finishes.
#[test]
fn test_loopback_connections_that_spoke_are_never_shed() {
    use serve_net::{Limits, ListenerSpec, Server};
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .limits(
            Limits::new()
                .max_connections(4)
                .silent_grace(Some(Duration::from_millis(100))),
        )
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    let addr = server.local_addr().unwrap();
    let mut mid: Vec<TcpStream> = (0..2)
        .map(|_| {
            let mut c = connect(addr);
            c.write_all(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\n\r\n")
                .unwrap();
            c
        })
        .collect();
    let mut idle: Vec<TcpStream> = (0..2)
        .map(|_| {
            let mut c = connect(addr);
            let a = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
            assert!(a.starts_with("HTTP/1.1 200"), "{a}");
            c
        })
        .collect();
    std::thread::sleep(Duration::from_millis(400));
    let mut c = connect(addr);
    let busy = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(busy.starts_with("HTTP/1.1 503"), "{busy}");
    assert_eq!(server.stats().shed_silent, 0);
    for m in &mut mid {
        let a = exchange(m, b"body");
        assert!(a.starts_with("HTTP/1.1 200"), "{a}");
    }
    for i in &mut idle {
        let a = exchange(i, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(a.starts_with("HTTP/1.1 200"), "{a}");
    }
}

/// `silent_grace(None)` turns shedding off: the cap refuses as before.
#[test]
fn test_loopback_silent_grace_none_never_sheds() {
    use serve_net::{Limits, ListenerSpec, Server};
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .limits(Limits::new().max_connections(2).silent_grace(None))
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    let addr = server.local_addr().unwrap();
    let _held = silent(&server, addr, 2);
    std::thread::sleep(Duration::from_millis(1_200));
    let mut c = connect(addr);
    let busy = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(busy.starts_with("HTTP/1.1 503"), "{busy}");
    let stats = server.stats();
    assert_eq!((stats.shed, stats.shed_silent), (1, 0), "{stats:?}");
}

/// A server behind the PROXY protocol that answers with what it learned.
fn proxied(
    versions: serve_net::ProxyVersions,
    trusted: serve_net::TrustedProxies,
) -> serve_net::Running {
    use serve_net::{Ingress, ListenerSpec, ProxySource, Server};
    Server::builder()
        .listener(
            ListenerSpec::tcp("edge", "127.0.0.1:0").ingress(Ingress::Proxy(
                ProxySource::proxy_protocol(versions, trusted),
            )),
        )
        .serve(serve_net::handler(|req, reply| {
            let c = req.client();
            let text = format!(
                "{} {} {:?} local={}",
                c.addr().map(|a| a.to_string()).unwrap_or_default(),
                c.port(),
                c.ingress(),
                c.is_proxy_local()
            );
            reply.text(200, &text);
        }))
        .unwrap()
}

#[test]
fn test_loopback_proxy_v1_gives_the_real_client() {
    let server = proxied(
        serve_net::ProxyVersions::Both,
        serve_net::TrustedProxies::loopback(),
    );
    let addr = server.local_addr().unwrap();
    let mut c = connect(addr);
    c.write_all(b"PROXY TCP4 203.0.113.7 127.0.0.1 51000 80\r\n")
        .unwrap();
    let a = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.starts_with("HTTP/1.1 200"), "{a}");
    assert!(
        a.ends_with("203.0.113.7 51000 ProxyProtocol local=false"),
        "{a}"
    );
    // Keep-alive: the second request on the connection keeps the client.
    let b = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(
        b.ends_with("203.0.113.7 51000 ProxyProtocol local=false"),
        "{b}"
    );
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_loopback_proxy_v2_and_local() {
    let server = proxied(
        serve_net::ProxyVersions::V2,
        serve_net::TrustedProxies::loopback(),
    );
    let addr = server.local_addr().unwrap();
    const SIG: &[u8] = b"\r\n\r\n\0\r\nQUIT\n";
    // PROXY TCP4 198.51.100.9:443 -> 127.0.0.1:80
    let mut v2 = SIG.to_vec();
    v2.extend_from_slice(&[
        0x21, 0x11, 0, 12, 198, 51, 100, 9, 127, 0, 0, 1, 0x01, 0xBB, 0, 80,
    ]);
    let mut c = connect(addr);
    c.write_all(&v2).unwrap();
    let a = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(
        a.ends_with("198.51.100.9 443 ProxyProtocol local=false"),
        "{a}"
    );
    // LOCAL: the proxy's own health check keeps the socket peer.
    let mut local = SIG.to_vec();
    local.extend_from_slice(&[0x20, 0x00, 0, 0]);
    let mut h = connect(addr);
    h.write_all(&local).unwrap();
    let b = exchange(&mut h, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(b.contains("127.0.0.1"), "{b}");
    assert!(b.ends_with("local=true"), "{b}");
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_loopback_proxy_from_untrusted_peer_is_closed_unread() {
    let server = proxied(
        serve_net::ProxyVersions::Both,
        serve_net::TrustedProxies::parse("10.0.0.0/8").unwrap(),
    );
    let addr = server.local_addr().unwrap();
    let served = answered(
        addr,
        b"PROXY TCP4 203.0.113.7 127.0.0.1 51000 80\r\nGET / HTTP/1.1\r\nHost: x\r\n\r\n",
    );
    assert!(!served, "a connection from an untrusted proxy was served");
    let stats = server.stats();
    assert_eq!(stats.requests, 0, "{stats:?}");
    let _ = server.drain(Duration::from_secs(2));
}

/// A listening socket released by another server, as a supervisor would
/// hand it over.
fn released() -> (net_io::Server, SocketAddr, net_io::ListenerHandle) {
    released_on("127.0.0.1:0")
}

fn released_on(bind: &str) -> (net_io::Server, SocketAddr, net_io::ListenerHandle) {
    let old = net_io::ServerBuilder::new()
        .listener(net_io::ListenerSpec::tcp(bind))
        .handler(|_c: &mut net_io::TcpConnection| Ok(()))
        .gate(net_io::AllowAll)
        .build()
        .unwrap();
    let addr = old.listeners()[0].local.socket_addr().unwrap();
    let handle = old.release_listeners().unwrap().pop().unwrap();
    (old, addr, handle)
}

#[test]
fn test_loopback_handed_off_socket_is_served_on_its_port() {
    use serve_net::{ListenerSpec, Server};
    let (old, addr, handle) = released();
    // The old server stops; the socket lives on in the new one.
    let _ = old.shutdown(std::time::Instant::now());
    let server = Server::builder()
        .listener(ListenerSpec::handed_off("web", handle))
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "new process");
        }))
        .unwrap();
    assert_eq!(server.local_addr(), Some(addr));
    let mut c = connect(addr);
    let a = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.ends_with("new process"), "{a}");
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_loopback_handed_off_socket_of_the_wrong_kind_is_refused() {
    use serve_net::{Ingress, ListenerSpec, Server, UnixPeerTrust};
    let (_old, _addr, handle) = released();
    let err = Server::builder()
        .listener(
            ListenerSpec::handed_off("web", handle)
                .ingress(Ingress::Unix(UnixPeerTrust::AnyLocalPeer, None)),
        )
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "x");
        }))
        .unwrap_err();
    assert!(
        matches!(&err, serve_net::ServeError::HandOff { listener, .. } if listener == "web"),
        "{err}"
    );
}

/// D-153: a bind that fails in net-io gives the handed-off socket back, still
/// listening, and the next attempt serves on its port.
#[test]
fn test_loopback_failed_bind_gives_back_the_handed_off_socket() {
    use serve_net::{ListenerSpec, ServeError, Server};
    let (old, addr, handle) = released();
    let _ = old.shutdown(std::time::Instant::now());
    let first = start();
    let taken = first.local_addr().unwrap();
    let failed = Server::builder()
        .listener(ListenerSpec::handed_off("web", handle))
        .listener(ListenerSpec::tcp("taken", taken))
        .build()
        .unwrap()
        .bind_or_give_back(serve_net::handler(|_req, reply| {
            reply.text(200, "x");
        }))
        .unwrap_err();
    assert!(
        matches!(&failed.error, ServeError::Bind { listener, .. } if listener == "taken"),
        "{failed}"
    );
    let mut adopted = failed.adopted;
    assert_eq!(adopted.len(), 1);
    let (name, handle) = adopted.pop().unwrap();
    assert_eq!(name, "web");
    let server = Server::builder()
        .listener(ListenerSpec::handed_off("web", handle))
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "second try");
        }))
        .unwrap();
    assert_eq!(server.local_addr(), Some(addr));
    let mut c = connect(addr);
    let a = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.ends_with("second try"), "{a}");
    let _ = server.drain(Duration::from_secs(2));
    let _ = first.drain(Duration::from_secs(2));
}

/// D-153: a socket refused before net-io sees it comes back too.
#[test]
fn test_loopback_handed_off_socket_of_the_wrong_kind_comes_back() {
    use serve_net::{Ingress, ListenerSpec, ServeError, Server, UnixPeerTrust};
    let (_old, addr, handle) = released();
    let failed = Server::builder()
        .listener(
            ListenerSpec::handed_off("web", handle)
                .ingress(Ingress::Unix(UnixPeerTrust::AnyLocalPeer, None)),
        )
        .build()
        .unwrap()
        .bind_or_give_back(serve_net::handler(|_req, reply| {
            reply.text(200, "x");
        }))
        .unwrap_err();
    assert!(
        matches!(&failed.error, ServeError::HandOff { listener, .. } if listener == "web"),
        "{failed}"
    );
    assert_eq!(failed.adopted.len(), 1);
    assert_eq!(failed.adopted[0].0, "web");
    assert_eq!(
        failed.adopted[0].1.local(),
        &net_io::Endpoint::Ip(addr),
        "the same socket"
    );
}

/// D-153: a refused configuration gives the socket back from
/// `build_or_give_back`, and `StartFailed` reads as its error.
#[test]
fn test_loopback_refused_configuration_gives_back_the_socket() {
    use serve_net::{ListenerSpec, ServeError, Server};
    let (_old, _addr, handle) = released();
    let failed = Server::builder()
        .listener(ListenerSpec::handed_off("web", handle))
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .build_or_give_back()
        .unwrap_err();
    assert!(matches!(failed.error, ServeError::Config(_)), "{failed}");
    assert_eq!(failed.to_string(), failed.error.to_string());
    assert_eq!(failed.adopted.len(), 1);
    assert_eq!(failed.adopted[0].0, "web");
    let error: ServeError = failed.into();
    assert!(matches!(error, ServeError::Config(_)));
}

#[test]
fn test_loopback_inherited_without_systemd_uses_the_fallback() {
    use serve_net::{ListenerSpec, Server};
    // Not socket-activated: without a fallback the listener has no socket.
    let err = Server::builder()
        .listener(ListenerSpec::inherited("web"))
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "x");
        }))
        .unwrap_err();
    assert!(
        matches!(&err, serve_net::ServeError::Inherited { listener, .. } if listener == "web"),
        "{err}"
    );
    let server = Server::builder()
        .listener(ListenerSpec::inherited("web").fallback_bind("127.0.0.1:0".parse().unwrap()))
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "fallback");
        }))
        .unwrap();
    let mut c = connect(server.local_addr().unwrap());
    let a = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.ends_with("fallback"), "{a}");
    let _ = server.drain(Duration::from_secs(2));
}

/// Records what a service manager and an observer would see.
#[derive(Default)]
struct Log(std::sync::Mutex<Vec<String>>);

impl Log {
    fn push(&self, line: impl Into<String>) {
        self.0.lock().unwrap().push(line.into());
    }
    fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

struct Manager {
    log: std::sync::Arc<Log>,
    fail: bool,
}

impl serve_net::Notify for Manager {
    fn ready(&self) {
        self.log.push("ready");
    }
    fn stopping(&self) {
        self.log.push("stopping");
    }
    fn extend_timeout(&self, by: Duration) {
        self.log.push(format!("extend {}", by.as_secs()));
    }
    fn take_error(&self) -> Option<std::io::Error> {
        self.fail.then(|| std::io::Error::other("no manager"))
    }
}

struct Watch(std::sync::Arc<Log>);

impl serve_net::Observer for Watch {
    fn capacity_refused(&self, listener: &str, _profile: serve_net::ProfileId) {
        self.0.push(format!("capacity {listener}"));
    }
    fn drain_started(&self, open: u32) {
        self.0.push(format!("drain_started {open}"));
    }
    fn drain_finished(&self, report: &serve_net::DrainReport) {
        self.0.push(format!("drain_finished {}", report.killed));
    }
    fn public_bind(&self, listener: &str, reason: &'static str) {
        self.0.push(format!("public {listener} {reason}"));
    }
    fn notify_failed(&self, error: &std::io::Error) {
        self.0.push(format!("notify_failed {error}"));
    }
}

#[test]
fn test_loopback_notify_and_observer_follow_the_lifecycle() {
    use serve_net::{Limits, ListenerSpec, Server};
    let log = std::sync::Arc::new(Log::default());
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .limits(Limits::new().max_connections(1))
        .notify(Manager {
            log: std::sync::Arc::clone(&log),
            fail: false,
        })
        .observer(Watch(std::sync::Arc::clone(&log)))
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    assert_eq!(log.lines(), ["ready"]);
    let addr = server.local_addr().unwrap();
    let mut held = connect(addr);
    let a = exchange(&mut held, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.starts_with("HTTP/1.1 200"), "{a}");
    // The refusal comes at once, with no request to read.
    let mut over = connect(addr);
    let mut b = String::new();
    let _ = over.read_to_string(&mut b);
    assert!(b.starts_with("HTTP/1.1 503"), "{b}");
    drop((held, over));
    let report = server.drain(Duration::from_secs(10));
    assert_eq!(report.killed, 0);
    let lines = log.lines();
    assert_eq!(lines[1], "capacity web");
    assert_eq!(lines[2], "extend 10", "{lines:?}");
    assert!(lines[3].starts_with("drain_started "), "{lines:?}");
    assert_eq!(lines[4], "stopping");
    assert_eq!(lines[5], "drain_finished 0");
}

#[test]
fn test_loopback_notify_failure_reaches_observer_and_health() {
    use serve_net::{Health, HealthIssue, ListenerSpec, Server};
    let log = std::sync::Arc::new(Log::default());
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .notify(Manager {
            log: std::sync::Arc::clone(&log),
            fail: true,
        })
        .observer(Watch(std::sync::Arc::clone(&log)))
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    // A failing manager never stops the server.
    let mut c = connect(server.local_addr().unwrap());
    let a = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.starts_with("HTTP/1.1 200"), "{a}");
    assert!(
        log.lines().iter().any(|l| l == "notify_failed no manager"),
        "{:?}",
        log.lines()
    );
    let health = server.health();
    assert!(
        matches!(&health, Health::Degraded(i) if i.contains(&HealthIssue::NotifyFailing)),
        "{health:?}"
    );
    drop(c);
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_loopback_transport_limits_reach_net_io() {
    use serve_net::{ListenerSpec, Server};
    let one_per_source = net_io::Limits::builder()
        .max_per_source(1, net_io::PrefixPolicy::DEFAULT)
        .build()
        .unwrap();
    for server in [
        // Server-wide, and per listener.
        Server::builder()
            .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
            .transport_limits(one_per_source.clone())
            .serve(serve_net::handler(|_r, reply| {
                reply.text(200, "ok");
            }))
            .unwrap(),
        Server::builder()
            .listener(
                ListenerSpec::tcp("web", "127.0.0.1:0").transport_limits(one_per_source.clone()),
            )
            .serve(serve_net::handler(|_r, reply| {
                reply.text(200, "ok");
            }))
            .unwrap(),
    ] {
        let addr = server.local_addr().unwrap();
        let mut held = connect(addr);
        let a = exchange(&mut held, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(a.starts_with("HTTP/1.1 200"), "{a}");
        assert!(!served(addr), "a second connection from one address");
        let _ = server.drain(Duration::from_secs(1));
    }
}

/// Waits until the server has taken `bytes` from its clients, so a manual
/// clock moved afterwards moves past times the connection already holds: its
/// accept time and its first bytes. Moving it earlier on a slow machine moves
/// the accept itself into the future, and the deadline with it.
#[cfg(not(target_os = "linux"))]
fn wait_for_bytes_in(server: &serve_net::Running, bytes: u64) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while server.stats().bytes_in < bytes && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(server.stats().bytes_in >= bytes, "{:?}", server.stats());
}

// A worker blocked in a read learns of a manual clock when woken, which needs
// net-io's wait before each receive: Windows and macOS. Linux receives block
// under SO_RCVTIMEO.
#[cfg(not(target_os = "linux"))]
#[test]
fn test_loopback_a_slow_body_is_answered_by_the_request_deadline() {
    use serve_net::{Limits, ListenerSpec, Server};
    let clock = std::sync::Arc::new(net_io::ManualClock::new());
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .limits(
            Limits::new()
                .request_timeout(Duration::from_secs(120))
                .min_rate(0, Duration::from_secs(10)),
        )
        // The reactor never closes a connection on a frozen clock (reported).
        .workers(serve_net::Workers::blocking(8))
        .clock(std::sync::Arc::clone(&clock))
        .serve(serve_net::handler(|_r, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    let mut c = connect(server.local_addr().unwrap());
    let sent = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabc";
    c.write_all(sent).unwrap();
    wait_for_bytes_in(&server, sent.len() as u64);
    // Longer than net-io's default read timeout, shorter than the deadline.
    clock.advance(Duration::from_secs(60));
    server.server_handle().wake_all();
    let mut buf = [0u8; 256];
    c.set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    let early = c.read(&mut buf);
    assert!(
        early.is_err(),
        "before the request deadline: {early:?} {:?}",
        String::from_utf8_lossy(&buf)
    );
    // Past the deadline, short of the read timeout behind it.
    clock.advance(Duration::from_millis(60_500));
    // A wake can land before the worker waits; a manual clock will not tick.
    c.set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut n = 0;
    // Up to 30 s: a loaded machine can be slow to reach the wait.
    for _ in 0..300 {
        server.server_handle().wake_all();
        if let Ok(read @ 1..) = c.read(&mut buf) {
            n = read;
            break;
        }
    }
    let got = String::from_utf8_lossy(&buf[..n]);
    assert!(got.starts_with("HTTP/1.1 408"), "{got}");
    let _ = server.drain(Duration::from_secs(1));
}

#[test]
fn test_loopback_listen_options_apply() {
    use serve_net::{ListenerSpec, Server};
    let server = Server::builder()
        .listener(
            ListenerSpec::tcp("web", "127.0.0.1:0")
                .listen_options(net_io::ListenOptions::default()),
        )
        .serve(serve_net::handler(|_r, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    let mut c = connect(server.local_addr().unwrap());
    let a = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(a.starts_with("HTTP/1.1 200"), "{a}");
    let _ = server.drain(Duration::from_secs(1));
}

// A worker blocked in a read learns of a manual clock when woken, which needs
// net-io's wait before each receive: Windows and macOS. Linux receives block
// under SO_RCVTIMEO.
#[cfg(not(target_os = "linux"))]
#[test]
fn test_loopback_manual_clock_drives_the_head_deadline() {
    use serve_net::{Limits, ListenerSpec, Server};
    let clock = std::sync::Arc::new(net_io::ManualClock::new());
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .limits(Limits::new().head_timeout(Duration::from_secs(5)))
        // The reactor never closes a connection on a frozen clock (reported).
        .workers(serve_net::Workers::blocking(8))
        .clock(std::sync::Arc::clone(&clock))
        .serve(serve_net::handler(|_r, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    let mut c = connect(server.local_addr().unwrap());
    c.write_all(b"GET / HT").unwrap();
    wait_for_bytes_in(&server, 8);
    // No real time passes; the clock says the deadline did.
    clock.advance(Duration::from_secs(6));
    // A worker blocked in a read learns of it when woken. A wake can land
    // before the worker waits (a loaded machine is slow to get there), so wake
    // again until the reply comes rather than trusting one wake.
    c.set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let mut got = Vec::new();
    let mut buf = [0u8; 256];
    let start = std::time::Instant::now();
    while start.elapsed() < Duration::from_secs(30) && !got.ends_with(b"408 Request Timeout\n") {
        server.server_handle().wake_all();
        match c.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => got.extend_from_slice(&buf[..n]),
            Err(_) => {}
        }
    }
    let got = String::from_utf8_lossy(&got);
    assert!(got.starts_with("HTTP/1.1 408"), "{got}");
    let _ = server.drain(Duration::from_secs(1));
}

#[test]
fn test_loopback_timeouts_answer_on_real_sockets() {
    use serve_net::{Limits, ListenerSpec, Server};
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        // Deadlines a loaded machine can meet: the head's runs from accept,
        // and a worker that reaches the bytes only after it passed closes
        // quietly instead of answering 408.
        .limits(
            Limits::new()
                .head_timeout(Duration::from_secs(1))
                .request_timeout(Duration::from_secs(2))
                .min_rate(0, Duration::from_secs(10)),
        )
        .serve(serve_net::handler(|_r, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    let addr = server.local_addr().unwrap();
    // A head that never finishes.
    let mut head = connect(addr);
    head.set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    head.write_all(b"GET / HT").unwrap();
    let mut got = String::new();
    let _ = head.read_to_string(&mut got);
    assert!(got.starts_with("HTTP/1.1 408"), "head: {got}");
    // A body that never finishes.
    let mut body = connect(addr);
    body.set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    body.write_all(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabc")
        .unwrap();
    let mut got = String::new();
    let _ = body.read_to_string(&mut got);
    assert!(got.starts_with("HTTP/1.1 408"), "body: {got}");
    let stats = server.stats();
    assert_eq!(stats.timed_out, 2, "{stats:?}");
    let _ = server.drain(Duration::from_secs(1));
}

#[test]
fn test_detached_head_is_owned_and_redacts_credentials() {
    let site = serve_net::handler(|req, reply| {
        let head = req.detach_head();
        let seen = std::thread::spawn(move || {
            let debug = format!("{head:?}");
            assert!(
                debug.contains("<redacted>") && !debug.contains("s3cret"),
                "{debug}"
            );
            assert_eq!(head.method_str(), "POST");
            assert_eq!(head.query(), Some("a=1"));
            assert_eq!(head.header("X-Tag"), Some(&b"one"[..]));
            assert_eq!(head.header_all("x-tag").count(), 2);
            assert_eq!(head.headers().len(), 5);
            head.path().to_owned()
        })
        .join()
        .unwrap();
        reply.text(200, &seen);
    });
    let reply = serve_net::testing::respond(
        &site,
        b"POST /jobs?a=1 HTTP/1.1\r\nHost: a\r\nX-Tag: one\r\nX-Tag: two\r\nCookie: id=s3cret\r\nContent-Length: 0\r\n\r\n",
    );
    assert_eq!(reply.text(), "/jobs");
}

/// T-15: IPv6 listeners are v6-only unless asked (net-io D-026). On one made
/// dual-stack, an IPv4 client arrives as `::ffff:127.0.0.1`; it is reported
/// as `127.0.0.1`, and the per-source cap counts it under that one address,
/// so the mapped form dodges nothing.
#[test]
fn test_t15_mapped_v6_client_is_one_source_with_its_v4_form() {
    use serve_net::{ListenerSpec, Server};
    let Ok(server) = Server::builder()
        .listener(
            ListenerSpec::tcp("dual", "[::]:0")
                .listen_options(net_io::ListenOptions::default().ipv6_only(false)),
        )
        .transport_limits(
            net_io::Limits::builder()
                .max_per_source(2, net_io::PrefixPolicy::DEFAULT)
                .build()
                .unwrap(),
        )
        .serve(serve_net::handler(|req, reply| {
            let addr = req
                .client()
                .addr()
                .map(|a| a.to_string())
                .unwrap_or_default();
            reply.text(200, &addr);
        }))
    else {
        // No IPv6 on this host: nothing to test.
        return;
    };
    let port = server.local_addr().unwrap().port();
    let v4 = SocketAddr::from(([127, 0, 0, 1], port));
    let mut held: Vec<TcpStream> = (0..2).map(|_| connect(v4)).collect();
    for c in &mut held {
        let a = exchange(c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(a.ends_with("\r\n\r\n127.0.0.1"), "{a}");
    }
    assert!(!served(v4), "a third connection from one source");
    drop(held);
    let _ = server.drain(Duration::from_secs(2));
}

/// Found in the 0.7 review: a PROXY v2 SSL TLV marks the client https only
/// when its `PP2_CLIENT_SSL` bit is set. A proxy that sends the TLV on every
/// connection (HAProxy's `send-proxy-v2-ssl`) leaves the bit clear for plain
/// clients, which must stay `http`.
#[test]
fn test_loopback_proxy_v2_ssl_tlv_needs_the_client_ssl_bit() {
    use serve_net::{
        Ingress, ListenerSpec, ProxySource, ProxyVersions, Scheme, Server, TrustedProxies,
    };
    let server = Server::builder()
        .listener(
            ListenerSpec::tcp("edge", "127.0.0.1:0").ingress(Ingress::Proxy(
                ProxySource::proxy_protocol(ProxyVersions::V2, TrustedProxies::loopback())
                    .trust_scheme(true),
            )),
        )
        .serve(serve_net::handler(|req, reply| {
            let https = req.client().scheme() == Scheme::Https;
            reply.text(200, if https { "https" } else { "http" });
        }))
        .unwrap();
    let addr = server.local_addr().unwrap();
    for (client, want) in [
        (0x00u8, "http"),
        (0x01, "https"),
        (0x05, "https"),
        (0x04, "http"),
    ] {
        let mut header = [0u8; 128];
        // PP2_TYPE_SSL: the client flags, then a 32-bit verify result.
        let ssl = [client, 0, 0, 0, 0];
        let n = net_io::encode_v2(
            net_io::ProxyCommand::Proxy,
            Some(SocketAddr::from(([198, 51, 100, 9], 40000))),
            Some(SocketAddr::from(([127, 0, 0, 1], 80))),
            &[net_io::Tlv {
                kind: 0x20,
                value: &ssl,
            }],
            false,
            &mut header,
        )
        .unwrap();
        let mut c = connect(addr);
        c.write_all(&header[..n]).unwrap();
        let a = exchange(&mut c, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(
            a.ends_with(&format!("\r\n\r\n{want}")),
            "client flags {client:#x}: {a}"
        );
    }
    let _ = server.drain(Duration::from_secs(2));
}

/// The process's user plus system CPU time so far, in clock ticks (Linux),
/// from `/proc/self/stat` opened beforehand: with every descriptor in use,
/// opening it would fail.
#[cfg(target_os = "linux")]
fn own_cpu_ticks(file: &mut std::fs::File) -> u64 {
    use std::io::Seek;
    let mut stat = String::new();
    file.rewind().unwrap();
    file.read_to_string(&mut stat).unwrap();
    let rest = stat.rsplit_once(')').unwrap().1;
    let f: Vec<&str> = rest.split_whitespace().collect();
    f[11].parse::<u64>().unwrap() + f[12].parse::<u64>().unwrap()
}

/// The listening socket's accept queue on `port` (connections the kernel
/// finished that the server has not accepted), from `/proc/net/tcp` opened
/// beforehand.
#[cfg(target_os = "linux")]
fn listen_queue(file: &mut std::fs::File, port: u16) -> Option<u64> {
    use std::io::Seek;
    let mut table = String::new();
    file.rewind().ok()?;
    file.read_to_string(&mut table).ok()?;
    let local = format!(":{port:04X}");
    table.lines().skip(1).find_map(|line| {
        let f: Vec<&str> = line.split_whitespace().collect();
        // Field 3 is the state (0A: listening); field 4 is tx_queue:rx_queue,
        // and rx_queue is the accept queue's length for a listener.
        if f.len() > 4 && f[1].ends_with(&local) && f[3] == "0A" {
            u64::from_str_radix(f[4].split(':').nth(1)?, 16).ok()
        } else {
            None
        }
    })
}

/// How many descriptors the process can still open, by opening them; they
/// are closed again before this returns.
#[cfg(target_os = "linux")]
fn free_descriptors() -> usize {
    let mut probe = Vec::new();
    while let Ok(f) = std::fs::File::open("/dev/null") {
        probe.push(f);
        if probe.len() >= 1024 {
            break;
        }
    }
    probe.len()
}

/// T-32: with every descriptor in use, accept fails with EMFILE. The accept
/// loop backs off instead of spinning, and serving resumes once descriptors
/// come free. The test runs itself again under `ulimit -n 128`, since the
/// limit is per process.
///
/// The default connection cap is sized from the descriptor limit: 47 here.
/// The test keeps a quarter of its connections, at most about 29, so they
/// fit under it whichever of them the server had accepted. Keeping half did
/// not: when the server was slow to accept before the descriptors ran out,
/// the kept connections were accepted afterwards and filled the cap, and
/// every new connection got the busy 503 until `head_timeout` closed the
/// silent ones. That is the cap working, not the accept loop failing. Set
/// `SERVE_NET_T32_REPORT` to print the counts.
#[cfg(target_os = "linux")]
#[test]
fn test_t32_descriptor_exhaustion_does_not_spin_the_accept_loop() {
    const NAME: &str = "test_t32_descriptor_exhaustion_does_not_spin_the_accept_loop";
    if std::env::var_os("SERVE_NET_T32_CHILD").is_none() {
        let exe = std::env::current_exe().unwrap();
        let status = std::process::Command::new("bash")
            .arg("-c")
            .arg(format!(
                "ulimit -n 128 && exec \"$0\" --exact {NAME} --nocapture --test-threads 1"
            ))
            .arg(exe)
            .env("SERVE_NET_T32_CHILD", "1")
            .status()
            .unwrap();
        assert!(status.success(), "the exhausted child failed: {status}");
        return;
    }
    use serve_net::{ListenerSpec, Server, Workers};
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(Workers::reactor(1))
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "ok");
        }))
        .unwrap();
    let addr = server.local_addr().unwrap();
    let mut stat = std::fs::File::open("/proc/self/stat").unwrap();
    let mut tcp = std::fs::File::open("/proc/net/tcp").unwrap();
    let net = server.server_handle();
    // Fill the table: each connection costs the client a descriptor, and the
    // server one more once it accepts.
    let mut held = Vec::new();
    while let Ok(s) = TcpStream::connect(addr) {
        held.push(s);
        if held.len() > 200 {
            break;
        }
    }
    assert!(held.len() < 200, "the limit did not bite");
    std::thread::sleep(Duration::from_millis(500));
    // A second of exhaustion: a spinning accept loop burns a whole core.
    let before = own_cpu_ticks(&mut stat);
    std::thread::sleep(Duration::from_secs(1));
    let spent = own_cpu_ticks(&mut stat) - before;
    assert!(spent < 30, "{spent} ticks of CPU in a second of exhaustion");
    // Descriptors come free: serving resumes.
    let filled = held.len();
    let exhausted = net.stats();
    let queued = listen_queue(&mut tcp, addr.port());
    held.truncate(held.len() / 4);
    let start = std::time::Instant::now();
    let mut served = false;
    // How each try ended, for a failure.
    let mut tries: Vec<String> = Vec::new();
    for _ in 0..50 {
        let at = start.elapsed().as_millis();
        match TcpStream::connect(addr) {
            Err(e) => tries.push(format!("{at}ms connect {:?}", e.kind())),
            Ok(mut s) => {
                let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                match s.write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n") {
                    Err(e) => tries.push(format!("{at}ms write {:?}", e.kind())),
                    Ok(()) => {
                        let mut got = Vec::new();
                        let read = s.read_to_end(&mut got).map_err(|e| e.kind());
                        if got.starts_with(b"HTTP/1.1 200") {
                            served = true;
                            break;
                        }
                        let head = String::from_utf8_lossy(&got[..got.len().min(40)]);
                        tries.push(format!("{at}ms read {read:?} {head:?}"));
                    }
                }
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    if !served || std::env::var_os("SERVE_NET_T32_REPORT").is_some() {
        let after = net.stats();
        let closes: Vec<_> = after.closes().map(|(r, n)| (r.as_str(), n)).collect();
        let report = format!(
            "served {served}\n\
             filled {filled} client connections, kept {}; accept queue {queued:?} at \
             exhaustion, {:?} now; {} descriptors free now\n\
             net-io at exhaustion: accepted {} open {} closed {} pressure {}\n\
             net-io now: accepted {} open {} closed {} pressure {} refused {} closes {closes:?}\n\
             tries ({}): {tries:?}",
            held.len(),
            listen_queue(&mut tcp, addr.port()),
            free_descriptors(),
            exhausted.accepted,
            exhausted.open,
            exhausted.closed,
            exhausted.descriptor_pressure,
            after.accepted,
            after.open,
            after.closed,
            after.descriptor_pressure,
            after.refused,
            tries.len(),
        );
        assert!(
            served,
            "nothing served after descriptors came free\n{report}"
        );
        eprintln!("T32 {report}");
    }
    drop(held);
    let _ = server.drain(Duration::from_secs(2));
}

/// A socket handed over by a supervisor on an unspecified address, for a
/// listener that trusts a front end: refused at bind, once its address is
/// known, as a bound one is at build. `allow_public_bind` lets it through.
#[test]
fn test_loopback_handed_off_public_socket_behind_a_proxy_is_refused() {
    use serve_net::{Ingress, ListenerSpec, ProxySource, RuleId, Server, TrustedProxies};
    let behind = || Ingress::Proxy(ProxySource::forwarded_for(TrustedProxies::loopback()));
    let (old, _addr, handle) = released_on("0.0.0.0:0");
    let _ = old.shutdown(std::time::Instant::now());
    let failed = Server::builder()
        .listener(ListenerSpec::handed_off("web", handle).ingress(behind()))
        .build()
        .unwrap()
        .bind_or_give_back(serve_net::handler(|_req, reply| {
            reply.text(200, "x");
        }))
        .unwrap_err();
    assert!(
        matches!(&failed.error, serve_net::ServeError::Config(e) if e.has(RuleId::PublicBind)),
        "{failed}"
    );
    // Refused before net-io saw it, the socket comes back (D-153) and serves
    // once the override is given.
    let (_, handle) = failed.adopted.into_iter().next().unwrap();
    let server = Server::builder()
        .listener(
            ListenerSpec::handed_off("web", handle)
                .ingress(behind())
                .allow_public_bind("a test of the override"),
        )
        .serve(serve_net::handler(|_req, reply| {
            reply.text(200, "x");
        }))
        .unwrap();
    let _ = server.drain(Duration::from_secs(2));
}
