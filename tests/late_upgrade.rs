//! An upgrade decided after `call` (`HeadAction::UpgradeLater`, 0.12.16):
//! the checks before `call`, the switch from `call` or from a deferred
//! reply's token, the checks asked again before the switch, a reply that
//! does not switch, the time limit, a client that leaves, and the races
//! between a switch and the deadline or the client's reset. Over HTTP/1.1
//! and HTTP/2 (RFC 8441).

#![cfg(all(feature = "http1", feature = "ws"))]

#[cfg(feature = "h2")]
#[path = "support/h2c.rs"]
mod h2c;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serve_net::{
    Checkpoint, CheckpointAt, CompleteError, EngineChoice, Envelope, Finished, HeadAction,
    HttpHead, HttpReply, HttpRequest, HttpService, Ingress, Limits, ListenerSpec, Outcome, Profile,
    ProfileId, ProxySource, ReplyToken, RequestEnd, Server, TrustedProxies, UpgradedConn, Verdict,
    WebSocketConn, WebSocketService, WebSocketTarget, WsMessage,
};
use ws_net::{ClientHandshake, Connection, Event};

#[derive(Default)]
struct Seen {
    /// `call`s for the paths that upgrade late.
    calls: AtomicU32,
    /// `call`s for `/second`, a request pipelined behind an upgrade.
    second: AtomicU32,
    ends: Mutex<Vec<RequestEnd>>,
    opened: AtomicU32,
    closed: AtomicU32,
    named: Mutex<Vec<(Option<&'static str>, Option<String>)>>,
    tokens: Mutex<Vec<ReplyToken>>,
}

impl Seen {
    fn ends(&self) -> Vec<RequestEnd> {
        self.ends.lock().unwrap().clone()
    }

    /// The token of the next deferred request.
    fn token(&self) -> ReplyToken {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(t) = self.tokens.lock().unwrap().pop() {
                return t;
            }
            assert!(Instant::now() < deadline, "no request was deferred");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

struct Echo(Arc<Seen>);

impl WebSocketService for Echo {
    fn opened(&self, _env: &Envelope, conn: &mut WebSocketConn<'_>) {
        self.0.opened.fetch_add(1, Ordering::SeqCst);
        conn.send_text("hello").unwrap();
    }

    fn message(&self, _env: &Envelope, message: WsMessage<'_>, conn: &mut WebSocketConn<'_>) {
        if let WsMessage::Text(t) = message {
            conn.send_text(t).unwrap();
        }
    }

    fn closed(&self, _env: &Envelope, _code: Option<u16>) {
        self.0.closed.fetch_add(1, Ordering::SeqCst);
    }
}

struct App {
    seen: Arc<Seen>,
    echo: Arc<dyn WebSocketService>,
}

impl HttpService for App {
    fn head(&self, head: &HttpHead<'_>, _env: &mut Envelope) -> HeadAction {
        match head.path() {
            "/now" | "/defer" | "/refuse" | "/chat" | "/badsub" | "/streamed" | "/emptysub" => {
                HeadAction::UpgradeLater(WebSocketTarget::shared(Arc::clone(&self.echo)).into())
            }
            _ => HeadAction::Proceed,
        }
    }

    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        match req.path() {
            "/now" | "/defer" | "/refuse" | "/chat" | "/badsub" => {
                self.seen.calls.fetch_add(1, Ordering::SeqCst);
            }
            _ => {}
        }
        match req.path() {
            "/now" | "/plain-upgrade" => reply.upgrade(),
            "/chat" => reply.upgrade_subprotocol("chat"),
            "/badsub" => reply.upgrade_subprotocol("nope"),
            "/emptysub" => reply.upgrade_subprotocol(""),
            "/streamed" => {
                reply.upgrade();
                reply.stream().send(b"part");
                return Outcome::More;
            }
            "/refuse" => {
                reply.text(403, "upstream refused");
            }
            "/defer" => {
                let token = reply.defer();
                self.seen.tokens.lock().unwrap().push(token);
                return Outcome::Deferred;
            }
            "/second" => {
                self.seen.second.fetch_add(1, Ordering::SeqCst);
                reply.text(200, "second");
            }
            path => {
                reply.text(200, &format!("plain {path}"));
            }
        }
        Outcome::Done
    }

    fn upgraded(&self, _env: &Envelope, conn: UpgradedConn) {
        self.seen.named.lock().unwrap().push((
            conn.subprotocol(),
            conn.subprotocol_name().map(str::to_owned),
        ));
    }

    fn done(&self, _env: &Envelope, finished: &Finished) {
        self.seen.ends.lock().unwrap().push(finished.end);
    }
}

/// Denies at `BeforeDispatch` once revoked.
struct Revoke(Arc<AtomicBool>);

impl Checkpoint for Revoke {
    fn check(&self, _env: &Envelope, at: CheckpointAt) -> Verdict {
        if at == CheckpointAt::BeforeDispatch && self.0.load(Ordering::Acquire) {
            Verdict::Deny { status: 403 }
        } else {
            Verdict::Pass
        }
    }
}

struct Served {
    seen: Arc<Seen>,
    revoked: Arc<AtomicBool>,
    server: serve_net::Running,
    addr: SocketAddr,
}

/// A plain HTTP/1.1 listener.
fn serve(reply_timeout: Duration) -> Served {
    serve_on(reply_timeout, false)
}

/// `behind`: cleartext HTTP/2 by preface, behind a trusted proxy, as the
/// HTTP/2 tests need; else a plain listener.
fn serve_on(reply_timeout: Duration, behind: bool) -> Served {
    let seen = Arc::new(Seen::default());
    let revoked = Arc::new(AtomicBool::new(false));
    let app = App {
        seen: Arc::clone(&seen),
        echo: Arc::new(Echo(Arc::clone(&seen))),
    };
    let listener = if behind {
        ListenerSpec::tcp("edge", "127.0.0.1:0").ingress(Ingress::Proxy(
            ProxySource::forwarded_for(TrustedProxies::loopback()),
        ))
    } else {
        ListenerSpec::tcp("web", "127.0.0.1:0")
    };
    let server = Server::builder()
        .listener(listener)
        .profile(
            if behind {
                Profile::new(ProfileId(0)).engine(EngineChoice::Http1OrH2ByPreface)
            } else {
                Profile::new(ProfileId(0))
            }
            .limits(Limits::new().reply_timeout(reply_timeout)),
        )
        .checkpoint(Revoke(Arc::clone(&revoked)))
        .catch_service_panics(true)
        .serve(app)
        .unwrap();
    let addr = server.local_addr().unwrap();
    Served {
        seen,
        revoked,
        server,
        addr,
    }
}

fn wait_for(what: &str, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(Instant::now() < deadline, "{what} never happened");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Switches through the token, again while the worker's queue is full.
fn complete_upgrade(mut token: ReplyToken) -> Result<(), ()> {
    token.reply().upgrade();
    loop {
        match token.complete() {
            Ok(()) => return Ok(()),
            Err(CompleteError::Busy(back)) => token = back,
            Err(_) => return Err(()),
        }
    }
}

/// The opening request of a WebSocket at `path`.
fn handshake(path: &str, protocols: &[&str]) -> (ClientHandshake, Vec<u8>) {
    let hs = ClientHandshake::with_nonce(*b"serve-net-nonce!").with_protocols(protocols);
    let mut req = Vec::new();
    hs.write_request("127.0.0.1", path, &mut req).unwrap();
    (hs, req)
}

fn connect(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
    s
}

/// Reads one response head; the head and what followed it.
fn read_head(s: &mut TcpStream) -> (String, Vec<u8>) {
    let mut got = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        if let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&got[..end + 4]).into_owned();
            return (head, got[end + 4..].to_vec());
        }
        match s.read(&mut buf) {
            Ok(n @ 1..) => got.extend_from_slice(&buf[..n]),
            _ => panic!("no head: {:?}", String::from_utf8_lossy(&got)),
        }
    }
}

/// Everything until the server closes.
fn read_to_close(s: &mut TcpStream) -> String {
    let mut got = Vec::new();
    let _ = s.read_to_end(&mut got);
    String::from_utf8_lossy(&got).into_owned()
}

/// A WebSocket client after the 101.
struct Ws {
    s: TcpStream,
    conn: Connection,
}

impl Ws {
    fn after(s: TcpStream, tail: &[u8]) -> Ws {
        let mut conn = Connection::client_with_seed([7; 32]);
        assert_eq!(conn.feed(tail), tail.len());
        Ws { s, conn }
    }

    fn send_text(&mut self, text: &str) {
        self.conn.send_text(text).unwrap();
        let out = self.conn.output().to_vec();
        self.s.write_all(&out).unwrap();
        self.conn.advance_output(out.len());
    }

    fn text(&mut self) -> String {
        let mut buf = [0u8; 4096];
        loop {
            match self.conn.poll() {
                Ok(Event::Text(t)) => return t.to_owned(),
                Ok(Event::NeedInput) => {}
                Ok(Event::Closed) => panic!("closed"),
                Ok(_) => continue,
                Err(e) => panic!("invalid from the server: {e:?}"),
            }
            match self.s.read(&mut buf) {
                Ok(n @ 1..) => assert_eq!(self.conn.feed(&buf[..n]), n),
                _ => panic!("the server closed"),
            }
        }
    }
}

/// Opens `path` over HTTP/1.1 and expects the 101.
fn open_ws(addr: SocketAddr, path: &str, protocols: &[&str]) -> (String, Ws) {
    let (hs, req) = handshake(path, protocols);
    let mut s = connect(addr);
    s.write_all(&req).unwrap();
    let (head, tail) = read_head(&mut s);
    assert!(head.starts_with("HTTP/1.1 101"), "{head}");
    assert!(hs.verify_head(head.as_bytes()).unwrap().is_some(), "{head}");
    (head, Ws::after(s, &tail))
}

#[test]
fn test_late_upgrade_from_call_switches() {
    let t = serve(Duration::from_secs(5));
    let (_, mut ws) = open_ws(t.addr, "/now", &[]);
    assert_eq!(ws.text(), "hello");
    ws.send_text("echo");
    assert_eq!(ws.text(), "echo");
    assert_eq!(t.seen.calls.load(Ordering::SeqCst), 1);
    wait_for("done", || !t.seen.ends().is_empty());
    assert_eq!(t.seen.ends(), vec![RequestEnd::Upgraded]);
}

#[test]
fn test_late_upgrade_switches_when_the_token_completes() {
    let t = serve(Duration::from_secs(5));
    let (hs, req) = handshake("/defer", &[]);
    let mut s = connect(t.addr);
    s.write_all(&req).unwrap();
    let token = t.seen.token();
    // Nothing is written while the reply is deferred.
    s.set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    let mut one = [0u8; 1];
    assert!(s.read(&mut one).is_err(), "bytes before the switch");
    s.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
    std::thread::spawn(move || complete_upgrade(token))
        .join()
        .unwrap()
        .unwrap();
    let (head, tail) = read_head(&mut s);
    assert!(head.starts_with("HTTP/1.1 101"), "{head}");
    assert!(hs.verify_head(head.as_bytes()).unwrap().is_some());
    let mut ws = Ws::after(s, &tail);
    assert_eq!(ws.text(), "hello");
    ws.send_text("late");
    assert_eq!(ws.text(), "late");
    wait_for("done", || !t.seen.ends().is_empty());
    assert_eq!(t.seen.ends(), vec![RequestEnd::Upgraded]);
}

/// Frames the client sent right behind its handshake, before the switch,
/// go to the WebSocket once it opens.
#[test]
fn test_late_upgrade_early_frames_go_to_the_websocket() {
    let t = serve(Duration::from_secs(5));
    let (hs, mut req) = handshake("/defer", &[]);
    let mut frames = Connection::client_with_seed([3; 32]);
    frames.send_text("early").unwrap();
    req.extend_from_slice(frames.output());
    let mut s = connect(t.addr);
    s.write_all(&req).unwrap();
    let token = t.seen.token();
    complete_upgrade(token).unwrap();
    let (head, tail) = read_head(&mut s);
    assert!(head.starts_with("HTTP/1.1 101"), "{head}");
    assert!(hs.verify_head(head.as_bytes()).unwrap().is_some());
    let mut ws = Ws::after(s, &tail);
    assert_eq!(ws.text(), "hello");
    assert_eq!(ws.text(), "early");
}

/// A reply that does not switch goes out as it is, and the connection
/// closes after it: a request behind the handshake in the same write (which
/// could be early frames) never reaches `call`.
#[test]
fn test_late_upgrade_answered_without_switching_closes() {
    let t = serve(Duration::from_secs(5));
    let (_, mut req) = handshake("/refuse", &[]);
    req.extend_from_slice(b"GET /second HTTP/1.1\r\nHost: a\r\n\r\n");
    let mut s = connect(t.addr);
    s.write_all(&req).unwrap();
    let all = read_to_close(&mut s);
    assert!(all.starts_with("HTTP/1.1 403"), "{all}");
    assert!(all.contains("upstream refused"), "{all}");
    assert!(
        all.to_ascii_lowercase().contains("connection: close"),
        "{all}"
    );
    assert_eq!(all.matches("HTTP/1.1").count(), 1, "{all}");
    assert_eq!(t.seen.second.load(Ordering::SeqCst), 0);
    wait_for("done", || !t.seen.ends().is_empty());
    assert_eq!(t.seen.ends(), vec![RequestEnd::Replied]);
    assert_eq!(t.seen.opened.load(Ordering::SeqCst), 0);
}

#[test]
fn test_late_upgrade_bad_handshake_never_reaches_call() {
    let t = serve(Duration::from_secs(5));
    let bad = [
        // Another version.
        "GET /now HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 8\r\n\r\n",
        // No key.
        "GET /now HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n\r\n",
    ];
    for req in bad {
        let mut s = connect(t.addr);
        s.write_all(req.as_bytes()).unwrap();
        let all = read_to_close(&mut s);
        assert!(all.starts_with("HTTP/1.1 400"), "{all}");
    }
    // No upgrade offered at all: the service's mistake, 500.
    let mut s = connect(t.addr);
    s.write_all(b"GET /now HTTP/1.1\r\nHost: a\r\n\r\n")
        .unwrap();
    assert!(read_to_close(&mut s).starts_with("HTTP/1.1 500"));
    assert_eq!(t.seen.calls.load(Ordering::SeqCst), 0);
}

/// A session revoked between admission and the switch gets no WebSocket.
#[test]
fn test_late_upgrade_revoked_before_the_switch_is_denied() {
    let t = serve(Duration::from_secs(5));
    let (_, req) = handshake("/defer", &[]);
    let mut s = connect(t.addr);
    s.write_all(&req).unwrap();
    let token = t.seen.token();
    t.revoked.store(true, Ordering::Release);
    complete_upgrade(token).unwrap();
    let all = read_to_close(&mut s);
    assert!(all.starts_with("HTTP/1.1 403"), "{all}");
    wait_for("done", || !t.seen.ends().is_empty());
    assert_eq!(t.seen.ends(), vec![RequestEnd::Denied]);
    assert_eq!(t.seen.opened.load(Ordering::SeqCst), 0);
}

#[test]
fn test_late_upgrade_during_a_drain_is_refused_503() {
    let t = serve(Duration::from_secs(5));
    let (_, req) = handshake("/defer", &[]);
    let mut s = connect(t.addr);
    s.write_all(&req).unwrap();
    let token = t.seen.token();
    t.server.drain_handle().drain(Duration::from_secs(5));
    // The drain has reached the worker once a new connection is refused.
    std::thread::sleep(Duration::from_millis(200));
    complete_upgrade(token).unwrap();
    let all = read_to_close(&mut s);
    assert!(all.starts_with("HTTP/1.1 503"), "{all}");
    assert!(all.to_ascii_lowercase().contains("retry-after: 1"), "{all}");
    wait_for("done", || !t.seen.ends().is_empty());
    assert_eq!(t.seen.ends(), vec![RequestEnd::Drained]);
    assert_eq!(t.seen.opened.load(Ordering::SeqCst), 0);
}

#[test]
fn test_late_upgrade_client_reset_while_deferred() {
    let t = serve(Duration::from_secs(5));
    let (_, req) = handshake("/defer", &[]);
    let mut s = net_io::connect(t.addr).unwrap();
    s.send_all(&req).unwrap();
    let token = t.seen.token();
    s.abort();
    wait_for("done", || !t.seen.ends().is_empty());
    assert_eq!(t.seen.ends(), vec![RequestEnd::PeerGone]);
    assert_eq!(complete_upgrade(token), Err(()));
    assert_eq!(t.seen.opened.load(Ordering::SeqCst), 0);
}

#[test]
fn test_late_upgrade_that_never_comes_ends_at_reply_timeout() {
    let t = serve(Duration::from_millis(300));
    let (_, req) = handshake("/defer", &[]);
    let mut s = connect(t.addr);
    s.write_all(&req).unwrap();
    let token = t.seen.token();
    let all = read_to_close(&mut s);
    assert!(all.starts_with("HTTP/1.1 503"), "{all}");
    assert_eq!(t.seen.ends(), vec![RequestEnd::TimedOut]);
    assert_eq!(complete_upgrade(token), Err(()));
}

#[test]
fn test_late_upgrade_names_a_subprotocol_the_client_offered() {
    let t = serve(Duration::from_secs(5));
    let (head, mut ws) = open_ws(t.addr, "/chat", &["superchat", "chat"]);
    assert!(
        head.to_ascii_lowercase()
            .contains("sec-websocket-protocol: chat\r\n"),
        "{head}"
    );
    assert_eq!(ws.text(), "hello");
    assert_eq!(
        *t.seen.named.lock().unwrap(),
        vec![(None, Some("chat".to_owned()))]
    );
    // Not offered, or a name the client never sent: the service's mistake.
    for (path, offered) in [("/chat", &[][..]), ("/badsub", &["chat"][..])] {
        let (_, req) = handshake(path, offered);
        let mut s = connect(t.addr);
        s.write_all(&req).unwrap();
        let all = read_to_close(&mut s);
        assert!(all.starts_with("HTTP/1.1 500"), "{path}: {all}");
    }
}

#[test]
fn test_upgrade_on_a_request_that_did_not_ask_is_500() {
    let t = serve(Duration::from_secs(5));
    let (_, req) = handshake("/plain-upgrade", &[]);
    let mut s = connect(t.addr);
    s.write_all(&req).unwrap();
    assert!(read_to_close(&mut s).starts_with("HTTP/1.1 500"));
    assert_eq!(t.seen.opened.load(Ordering::SeqCst), 0);
}

/// A reply that asks to switch and also streams is a service bug: 500,
/// nothing switched.
#[test]
fn test_upgrade_in_a_streamed_reply_is_500() {
    let t = serve(Duration::from_secs(5));
    let (_, req) = handshake("/streamed", &[]);
    let mut s = connect(t.addr);
    s.write_all(&req).unwrap();
    let text = read_to_close(&mut s);
    assert!(text.starts_with("HTTP/1.1 500"), "{text}");
    assert_eq!(t.seen.opened.load(Ordering::SeqCst), 0);
}

/// The switch arrives as `reply_timeout` fires: exactly one end, and
/// `complete` says `Ok` exactly when the client got the 101, so a proxy
/// that closes its upstream on an error never leaves one open.
#[test]
fn test_late_upgrade_racing_reply_timeout_ends_once() {
    let t = serve(Duration::from_millis(200));
    let mut switched = 0;
    for i in 0..24u64 {
        let (_, req) = handshake("/defer", &[]);
        let mut s = connect(t.addr);
        s.write_all(&req).unwrap();
        let token = t.seen.token();
        let before = t.seen.ends().len();
        // From well before the deadline to well after, so both sides are
        // seen even on a runner whose sleeps run long; the rounds near
        // 200 ms are the race.
        std::thread::sleep(Duration::from_millis(20 + 15 * i));
        let r = complete_upgrade(token);
        let (head, _) = read_head(&mut s);
        wait_for("done", || t.seen.ends().len() > before);
        std::thread::sleep(Duration::from_millis(20));
        let ends = t.seen.ends();
        assert_eq!(ends.len(), before + 1, "two ends: {ends:?}");
        if r.is_ok() {
            switched += 1;
            assert!(head.starts_with("HTTP/1.1 101"), "{i}: {head}");
            assert_eq!(ends[before], RequestEnd::Upgraded);
        } else {
            assert!(head.starts_with("HTTP/1.1 503"), "{i}: {head}");
            assert_eq!(ends[before], RequestEnd::TimedOut);
        }
    }
    // Both sides of the race were seen.
    assert!(switched > 0 && switched < 24, "switched {switched} of 24");
}

/// The switch from another thread races the client's reset: one end,
/// `PeerGone` or `Upgraded`, and a WebSocket that opened is closed.
#[test]
fn test_late_upgrade_racing_the_clients_reset_ends_once() {
    let t = serve(Duration::from_secs(5));
    for i in 0..24u64 {
        let (_, req) = handshake("/defer", &[]);
        let mut s = net_io::connect(t.addr).unwrap();
        s.send_all(&req).unwrap();
        let token = t.seen.token();
        let before = t.seen.ends().len();
        let switcher = std::thread::spawn(move || complete_upgrade(token));
        if i % 2 == 0 {
            std::thread::sleep(Duration::from_micros(100 * i));
        }
        s.abort();
        let r = switcher.join().unwrap();
        wait_for("done", || t.seen.ends().len() > before);
        std::thread::sleep(Duration::from_millis(20));
        let ends = t.seen.ends();
        assert_eq!(ends.len(), before + 1, "two ends: {ends:?}");
        match ends[before] {
            RequestEnd::PeerGone => {}
            RequestEnd::Upgraded => assert!(r.is_ok()),
            other => panic!("{i}: {other:?}"),
        }
    }
    wait_for("every WebSocket closed", || {
        t.seen.opened.load(Ordering::SeqCst) == t.seen.closed.load(Ordering::SeqCst)
    });
}

#[cfg(feature = "h2")]
mod h2 {
    use super::*;
    use crate::h2c::H2c;
    use h2_net::ErrorCode;

    const VERSION: (&str, &str) = ("sec-websocket-version", "13");

    fn client(addr: SocketAddr) -> H2c {
        H2c::connect(addr, &[])
    }

    /// The WebSocket on stream `id` after its 200: the first text.
    fn first_text(c: &mut H2c, id: u32) -> String {
        let mut conn = Connection::client_with_seed([7; 32]);
        let mut fed = 0;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match conn.poll() {
                Ok(Event::Text(t)) => return t.to_owned(),
                Ok(Event::NeedInput) => {}
                Ok(_) => continue,
                Err(e) => panic!("{e:?}"),
            }
            let body = c.answers.get(&id).map_or(&[][..], |a| &a.body[..]);
            if body.len() > fed {
                fed += conn.feed(&body[fed..]);
                continue;
            }
            assert!(c.pump() && Instant::now() < deadline, "no text on {id}");
        }
    }

    fn status(c: &H2c, id: u32) -> Option<u16> {
        c.answers.get(&id).and_then(|a| a.status)
    }

    #[test]
    fn test_h2_late_upgrade_from_call_and_from_the_token() {
        let t = serve_on(Duration::from_secs(5), true);
        let mut c = client(t.addr);
        c.extended_connect(1, "websocket", "/now", &[VERSION]);
        assert!(c.until(|c| status(c, 1).is_some()));
        assert_eq!(status(&c, 1), Some(200));
        assert_eq!(first_text(&mut c, 1), "hello");
        // A deferred one: other streams are served meanwhile.
        c.extended_connect(3, "websocket", "/defer", &[VERSION]);
        let token = t.seen.token();
        c.request(5, "GET", "/second");
        assert!(c.until(|c| c.finished(5)));
        assert_eq!(status(&c, 5), Some(200));
        assert_eq!(status(&c, 3), None);
        complete_upgrade(token).unwrap();
        assert!(c.until(|c| status(c, 3).is_some()));
        assert_eq!(status(&c, 3), Some(200));
        assert!(!c.answers[&3].ended && c.answers[&3].reset.is_none());
        assert_eq!(first_text(&mut c, 3), "hello");
        let ends = t.seen.ends();
        assert_eq!(
            ends.iter().filter(|e| **e == RequestEnd::Upgraded).count(),
            2,
            "{ends:?}"
        );
        let _ = t.server.drain(Duration::from_secs(2));
    }

    /// Over HTTP/2 a reply that does not switch ends only its stream.
    #[test]
    fn test_h2_late_upgrade_answered_without_switching_keeps_the_connection() {
        let t = serve_on(Duration::from_secs(5), true);
        let mut c = client(t.addr);
        c.extended_connect(1, "websocket", "/refuse", &[VERSION]);
        assert!(c.until(|c| c.finished(1)));
        assert_eq!(status(&c, 1), Some(403));
        assert_eq!(c.answers[&1].body, b"upstream refused");
        c.request(3, "GET", "/second");
        assert!(c.until(|c| c.finished(3)));
        assert_eq!(status(&c, 3), Some(200));
        let _ = t.server.drain(Duration::from_secs(2));
    }

    #[test]
    fn test_h2_late_upgrade_checks() {
        let t = serve_on(Duration::from_secs(5), true);
        let mut c = client(t.addr);
        // Another version: 400, and `call` never runs.
        c.extended_connect(1, "websocket", "/now", &[("sec-websocket-version", "8")]);
        // Not an extended CONNECT: the service's mistake, 500.
        c.request(3, "GET", "/now");
        assert!(c.until(|c| c.finished(1) && c.finished(3)));
        assert_eq!(status(&c, 1), Some(400));
        assert_eq!(status(&c, 3), Some(500));
        assert_eq!(t.seen.calls.load(Ordering::SeqCst), 0);
        // A subprotocol named when switching, offered by the client.
        c.extended_connect(
            5,
            "websocket",
            "/chat",
            &[VERSION, ("sec-websocket-protocol", "chat")],
        );
        assert!(c.until(|c| status(c, 5).is_some()));
        assert_eq!(status(&c, 5), Some(200));
        assert_eq!(c.answers[&5].field("sec-websocket-protocol"), Some("chat"));
        // An empty name never matches, even an offer with an empty element.
        c.extended_connect(
            7,
            "websocket",
            "/emptysub",
            &[VERSION, ("sec-websocket-protocol", "a, ,b")],
        );
        assert!(c.until(|c| c.finished(7)));
        assert_eq!(status(&c, 7), Some(500));
        // Revoked between admission and the switch.
        c.extended_connect(9, "websocket", "/defer", &[VERSION]);
        let token = t.seen.token();
        t.revoked.store(true, Ordering::Release);
        complete_upgrade(token).unwrap();
        assert!(c.until(|c| c.finished(9)));
        assert_eq!(status(&c, 9), Some(403));
        let _ = t.server.drain(Duration::from_secs(2));
    }

    /// Over HTTP/2 the stream carries no body before its 200: DATA sent
    /// early is refused with 413 and the stream ends, and the switch that
    /// comes later finds nobody waiting. (Over HTTP/1.1 such frames wait in
    /// the socket and go to the WebSocket; browsers send none either way.)
    #[test]
    fn test_h2_late_upgrade_data_before_the_200_is_refused() {
        let t = serve_on(Duration::from_secs(5), true);
        let mut c = client(t.addr);
        c.extended_connect(1, "websocket", "/defer", &[VERSION]);
        let token = t.seen.token();
        let mut frames = Connection::client_with_seed([3; 32]);
        frames.send_text("early").unwrap();
        let out = frames.output().to_vec();
        c.data(1, &out, false);
        assert!(c.until(|c| c.finished(1)));
        assert_eq!(status(&c, 1), Some(413));
        assert_eq!(complete_upgrade(token), Err(()));
        assert_eq!(
            t.seen.ends(),
            vec![RequestEnd::Refused(
                serve_net::engine::RefusalKind::TooLarge
            )]
        );
        assert_eq!(t.seen.opened.load(Ordering::SeqCst), 0);
        let _ = t.server.drain(Duration::from_secs(2));
    }

    #[test]
    fn test_h2_late_upgrade_stream_reset_while_deferred() {
        let t = serve_on(Duration::from_secs(5), true);
        let mut c = client(t.addr);
        c.extended_connect(1, "websocket", "/defer", &[VERSION]);
        let token = t.seen.token();
        c.reset(1, ErrorCode::CANCEL);
        let _ = c.until_within(Duration::from_millis(300), |_| false);
        wait_for("done", || !t.seen.ends().is_empty());
        assert_eq!(t.seen.ends(), vec![RequestEnd::PeerGone]);
        assert_eq!(complete_upgrade(token), Err(()));
        assert_eq!(t.seen.opened.load(Ordering::SeqCst), 0);
        let _ = t.server.drain(Duration::from_secs(2));
    }
}
