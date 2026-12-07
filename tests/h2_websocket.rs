//! WebSocket over HTTP/2 (RFC 8441): the setting, an extended `CONNECT`
//! upgraded on its stream, messages both ways in `DATA`, the close, the
//! checks on the request, many tunnels and requests on one connection,
//! resets, pings, and drains. Cleartext HTTP/2 behind a trusted proxy keeps
//! TLS out of it.

#![cfg(all(feature = "http1", feature = "h2", feature = "ws"))]

#[path = "support/h2c.rs"]
mod h2c;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use h2_net::ErrorCode;
use h2_net::frame::SettingId;
use serve_net::{
    EngineChoice, Envelope, Finished, HeadAction, HttpHead, HttpReply, HttpRequest, HttpService,
    Ingress, ListenerSpec, Observer, Outcome, Profile, ProfileId, ProxySource, RequestEnd, Server,
    TrustedProxies, UpgradedConn, WebSocketConn, WebSocketService, WebSocketTarget, WsMessage,
};
use ws_net::{CloseCode, Connection, Event};

use h2c::H2c;

const VERSION: (&str, &str) = ("sec-websocket-version", "13");

fn wait(what: &str, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(Instant::now() < deadline, "{what} never happened");
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[derive(Clone, Default)]
struct Errors(Arc<Mutex<Vec<&'static str>>>);

impl Observer for Errors {
    fn service_error(&self, _env: &Envelope, what: &'static str) {
        self.0.lock().unwrap().push(what);
    }
}

#[derive(Default)]
struct Seen {
    opened: AtomicU32,
    upgraded: Mutex<Vec<Option<&'static str>>>,
    closed: Mutex<Vec<Option<u16>>>,
    ends: Mutex<Vec<(RequestEnd, Option<u16>)>>,
}

/// Echoes every message; `close` closes from the server's side.
struct Echo(Arc<Seen>);

impl WebSocketService for Echo {
    fn opened(&self, _env: &Envelope, conn: &mut WebSocketConn<'_>) {
        self.0.opened.fetch_add(1, Ordering::SeqCst);
        conn.send_text("hello").unwrap();
    }

    fn message(&self, _env: &Envelope, message: WsMessage<'_>, conn: &mut WebSocketConn<'_>) {
        match message {
            WsMessage::Text("close") => conn.close(1000, "bye").unwrap(),
            WsMessage::Text(t) => conn.send_text(t).unwrap(),
            WsMessage::Binary(b) => conn.send_binary(b).unwrap(),
            _ => {}
        }
    }

    fn closed(&self, _env: &Envelope, code: Option<u16>) {
        self.0.closed.lock().unwrap().push(code);
    }
}

struct App {
    seen: Arc<Seen>,
    echo: Arc<dyn WebSocketService>,
}

impl HttpService for App {
    fn head(&self, head: &HttpHead<'_>, _env: &mut Envelope) -> HeadAction {
        let target = WebSocketTarget::shared(Arc::clone(&self.echo));
        match head.path() {
            "/ws" => HeadAction::Upgrade(target.into()),
            "/ws-chat" => HeadAction::Upgrade(target.subprotocol("chat").into()),
            "/ws-quiet" => HeadAction::Upgrade(target.ping_interval(Duration::from_secs(1)).into()),
            _ => HeadAction::Proceed,
        }
    }

    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        reply.text(200, &format!("plain {}", req.path()));
        Outcome::Done
    }

    fn upgraded(&self, _env: &Envelope, conn: UpgradedConn) {
        assert_eq!(conn.protocol(), "websocket");
        self.seen.upgraded.lock().unwrap().push(conn.subprotocol());
    }

    fn done(&self, _env: &Envelope, finished: &Finished) {
        self.seen
            .ends
            .lock()
            .unwrap()
            .push((finished.end, finished.status));
    }
}

fn serve() -> (Arc<Seen>, Errors, serve_net::Running) {
    let seen = Arc::new(Seen::default());
    let errors = Errors::default();
    let app = App {
        seen: Arc::clone(&seen),
        echo: Arc::new(Echo(Arc::clone(&seen))),
    };
    let server = Server::builder()
        .listener(
            ListenerSpec::tcp("edge", "127.0.0.1:0").ingress(Ingress::Proxy(
                ProxySource::forwarded_for(TrustedProxies::loopback()),
            )),
        )
        .profile(Profile::new(ProfileId(0)).engine(EngineChoice::Http1OrH2ByPreface))
        .catch_service_panics(true)
        .observer(errors.clone())
        .serve(app)
        .unwrap();
    (seen, errors, server)
}

fn client(server: &serve_net::Running) -> H2c {
    H2c::connect(server.local_addr().unwrap(), &[])
}

#[derive(Debug, PartialEq, Eq)]
enum Got {
    Text(String),
    Binary(Vec<u8>),
    Ping,
    Close(Option<u16>),
}

/// A WebSocket client on one stream.
struct Tunnel {
    id: u32,
    conn: Connection,
    fed: usize,
}

impl Tunnel {
    /// Opens a tunnel at `path` and waits for its `200`.
    fn open(c: &mut H2c, id: u32, path: &str, extra: &[(&str, &str)]) -> Tunnel {
        let mut fields = vec![VERSION];
        fields.extend_from_slice(extra);
        c.extended_connect(id, "websocket", path, &fields);
        assert!(c.until(|c| c.answers.get(&id).is_some_and(|a| a.status.is_some())));
        let a = &c.answers[&id];
        assert_eq!(a.status, Some(200), "{a:?}");
        assert!(!a.ended && a.reset.is_none(), "{a:?}");
        Tunnel {
            id,
            conn: Connection::client_with_seed([7; 32]),
            fed: 0,
        }
    }

    fn flush(&mut self, c: &mut H2c) {
        let out = self.conn.output().to_vec();
        // Within the default frame size.
        for piece in out.chunks(16 * 1024) {
            c.data(self.id, piece, false);
        }
        self.conn.advance_output(out.len());
    }

    fn send_text(&mut self, c: &mut H2c, text: &str) {
        self.conn.send_text(text).unwrap();
        self.flush(c);
    }

    /// The next event; `None` once the stream ended without one.
    fn next(&mut self, c: &mut H2c) -> Option<Got> {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let got = match self.conn.poll() {
                Ok(Event::Text(t)) => Some(Got::Text(t.to_owned())),
                Ok(Event::Binary(b)) => Some(Got::Binary(b.to_vec())),
                Ok(Event::Ping(_)) => Some(Got::Ping),
                Ok(Event::Close(f)) => Some(Got::Close(f.map(|f| f.code.as_u16()))),
                Ok(Event::NeedInput) => None,
                Ok(Event::Closed) => return None,
                Ok(_) => continue,
                Err(e) => panic!("the server sent something invalid: {e:?}"),
            };
            if got.is_some() {
                return got;
            }
            let body = c.answers.get(&self.id).map_or(&[][..], |a| &a.body[..]);
            if body.len() > self.fed {
                let n = self.conn.feed(&body[self.fed..]);
                self.fed += n;
                continue;
            }
            if c.finished(self.id) {
                return None;
            }
            if !c.pump() || Instant::now() >= deadline {
                return None;
            }
        }
    }
}

#[test]
fn test_h2_ws_setting_is_sent() {
    let (_seen, _errors, server) = serve();
    let mut c = client(&server);
    assert!(c.until(|c| !c.settings.is_empty()));
    assert!(
        c.settings
            .contains(&(SettingId::ENABLE_CONNECT_PROTOCOL, 1)),
        "{:?}",
        c.settings
    );
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_ws_echoes_and_closes_from_the_client() {
    let (seen, errors, server) = serve();
    let mut c = client(&server);
    let mut t = Tunnel::open(&mut c, 1, "/ws", &[]);
    assert_eq!(t.next(&mut c), Some(Got::Text("hello".into())));
    t.send_text(&mut c, "one");
    assert_eq!(t.next(&mut c), Some(Got::Text("one".into())));
    t.conn.send_binary(&[0, 1, 2, 255]).unwrap();
    t.flush(&mut c);
    assert_eq!(t.next(&mut c), Some(Got::Binary(vec![0, 1, 2, 255])));
    // A message bigger than one DATA frame, both ways.
    let big = "x".repeat(40_000);
    t.send_text(&mut c, &big);
    assert_eq!(t.next(&mut c), Some(Got::Text(big)));
    // The close handshake ends the stream.
    t.conn.close(CloseCode::NORMAL, "done").unwrap();
    t.flush(&mut c);
    assert_eq!(t.next(&mut c), Some(Got::Close(Some(1000))));
    assert!(c.until(|c| c.finished(1)));
    assert!(c.answers[&1].ended, "{:?}", c.answers[&1]);
    wait("closed", || !seen.closed.lock().unwrap().is_empty());
    assert_eq!(*seen.closed.lock().unwrap(), vec![Some(1000)]);
    assert_eq!(seen.opened.load(Ordering::SeqCst), 1);
    assert_eq!(
        seen.ends.lock().unwrap()[0],
        (RequestEnd::Upgraded, Some(200))
    );
    // The connection goes on.
    c.request(3, "GET", "/after");
    assert!(c.until(|c| c.finished(3)));
    assert_eq!(c.answers[&3].body, b"plain /after");
    assert!(errors.0.lock().unwrap().is_empty(), "{:?}", errors.0);
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_ws_server_close_waits_for_the_clients() {
    let (seen, _errors, server) = serve();
    let mut c = client(&server);
    let mut t = Tunnel::open(&mut c, 1, "/ws", &[]);
    assert_eq!(t.next(&mut c), Some(Got::Text("hello".into())));
    t.send_text(&mut c, "close");
    assert_eq!(t.next(&mut c), Some(Got::Close(Some(1000))));
    // Not over until the client answers.
    assert!(!c.until_within(Duration::from_millis(100), |c| c.finished(1)));
    t.flush(&mut c);
    assert!(c.until(|c| c.finished(1)));
    wait("closed", || !seen.closed.lock().unwrap().is_empty());
    assert_eq!(*seen.closed.lock().unwrap(), vec![Some(1000)]);
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_ws_tunnels_and_requests_share_a_connection() {
    let (seen, errors, server) = serve();
    let mut c = client(&server);
    let mut a = Tunnel::open(&mut c, 1, "/ws", &[]);
    let mut b = Tunnel::open(&mut c, 3, "/ws", &[]);
    assert_eq!(a.next(&mut c), Some(Got::Text("hello".into())));
    assert_eq!(b.next(&mut c), Some(Got::Text("hello".into())));
    c.request(5, "GET", "/between");
    b.send_text(&mut c, "to b");
    a.send_text(&mut c, "to a");
    assert_eq!(a.next(&mut c), Some(Got::Text("to a".into())));
    assert_eq!(b.next(&mut c), Some(Got::Text("to b".into())));
    assert!(c.until(|c| c.finished(5)));
    assert_eq!(c.answers[&5].body, b"plain /between");
    assert_eq!(seen.opened.load(Ordering::SeqCst), 2);
    assert!(errors.0.lock().unwrap().is_empty(), "{:?}", errors.0);
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_ws_subprotocol_is_answered_when_offered() {
    let (seen, errors, server) = serve();
    let mut c = client(&server);
    let mut t = Tunnel::open(
        &mut c,
        1,
        "/ws-chat",
        &[("sec-websocket-protocol", "superchat, chat")],
    );
    assert_eq!(c.answers[&1].field("sec-websocket-protocol"), Some("chat"));
    assert_eq!(t.next(&mut c), Some(Got::Text("hello".into())));
    assert_eq!(*seen.upgraded.lock().unwrap(), vec![Some("chat")]);
    // Not offered: the service's mistake, a 500.
    c.extended_connect(3, "websocket", "/ws-chat", &[VERSION]);
    assert!(c.until(|c| c.finished(3)));
    assert_eq!(c.answers[&3].status, Some(500));
    assert_eq!(
        *errors.0.lock().unwrap(),
        vec!["an upgrade the request did not offer, or a subprotocol it did not offer"]
    );
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_ws_request_checks() {
    let (seen, errors, server) = serve();
    let mut c = client(&server);
    // No version, or another one: 400.
    c.extended_connect(1, "websocket", "/ws", &[]);
    c.extended_connect(3, "websocket", "/ws", &[("sec-websocket-version", "8")]);
    // Another protocol: not served here.
    c.extended_connect(5, "webtransport", "/ws", &[VERSION]);
    // An upgrade on a request that did not offer one: the service's mistake.
    c.request(7, "GET", "/ws");
    // An extended CONNECT the service does not upgrade is answered at once.
    c.extended_connect(9, "websocket", "/plain", &[VERSION]);
    assert!(c.until(|c| [1, 3, 5, 7, 9].iter().all(|id| c.finished(*id))));
    let status = |id: u32| c.answers[&id].status;
    assert_eq!(status(1), Some(400));
    assert_eq!(status(3), Some(400));
    assert_eq!(status(5), Some(501));
    assert_eq!(status(7), Some(500));
    assert_eq!(status(9), Some(200));
    assert_eq!(c.answers[&9].body, b"plain /plain");
    assert_eq!(seen.opened.load(Ordering::SeqCst), 0);
    assert_eq!(
        *errors.0.lock().unwrap(),
        vec!["an upgrade the request did not offer, or a subprotocol it did not offer"]
    );
    // The connection goes on.
    let mut t = Tunnel::open(&mut c, 11, "/ws", &[]);
    assert_eq!(t.next(&mut c), Some(Got::Text("hello".into())));
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_ws_reset_by_the_client_calls_closed() {
    let (seen, _errors, server) = serve();
    let mut c = client(&server);
    let mut t = Tunnel::open(&mut c, 1, "/ws", &[]);
    assert_eq!(t.next(&mut c), Some(Got::Text("hello".into())));
    c.reset(1, ErrorCode::CANCEL);
    wait("closed", || !seen.closed.lock().unwrap().is_empty());
    assert_eq!(*seen.closed.lock().unwrap(), vec![None]);
    // The connection goes on.
    c.request(3, "GET", "/after");
    assert!(c.until(|c| c.finished(3)));
    assert_eq!(c.answers[&3].status, Some(200));
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_ws_client_ending_its_side_ends_the_tunnel() {
    let (seen, _errors, server) = serve();
    let mut c = client(&server);
    let mut t = Tunnel::open(&mut c, 1, "/ws", &[]);
    assert_eq!(t.next(&mut c), Some(Got::Text("hello".into())));
    t.send_text(&mut c, "last");
    c.data(1, b"", true);
    assert_eq!(t.next(&mut c), Some(Got::Text("last".into())));
    assert!(c.until(|c| c.finished(1)));
    wait("closed", || !seen.closed.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_ws_unanswered_ping_resets_the_stream() {
    let (seen, _errors, server) = serve();
    let mut c = client(&server);
    let mut t = Tunnel::open(&mut c, 1, "/ws-quiet", &[]);
    assert_eq!(t.next(&mut c), Some(Got::Text("hello".into())));
    // The ping comes after a quiet second; nothing answers it.
    assert_eq!(t.next(&mut c), Some(Got::Ping));
    assert!(c.until(|c| c.finished(1)));
    assert_eq!(c.answers[&1].reset, Some(ErrorCode::CANCEL));
    wait("closed", || !seen.closed.lock().unwrap().is_empty());
    // The connection goes on.
    c.request(3, "GET", "/after");
    assert!(c.until(|c| c.finished(3)));
    assert_eq!(c.answers[&3].status, Some(200));
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_ws_drain_says_going_away() {
    let (seen, _errors, server) = serve();
    let mut c = client(&server);
    let mut t = Tunnel::open(&mut c, 1, "/ws", &[]);
    assert_eq!(t.next(&mut c), Some(Got::Text("hello".into())));
    let drain = std::thread::spawn(move || server.drain(Duration::from_secs(5)));
    assert_eq!(t.next(&mut c), Some(Got::Close(Some(1001))));
    t.flush(&mut c);
    assert!(c.until(|c| c.finished(1)));
    assert!(c.until(|c| c.closed));
    let report = drain.join().unwrap();
    assert_eq!(report.killed, 0, "{report:?}");
    wait("closed", || !seen.closed.lock().unwrap().is_empty());
    assert_eq!(*seen.closed.lock().unwrap(), vec![Some(1001)]);
}
