//! Connections a service opens to another server on its own worker, through
//! net-io's `ServerHandle::dial`: the dialed session fills the reply the
//! service deferred. Dialed connections take no connection seat, a handle
//! taken from `Bound` dials at once, before `open`, a drain still allows dials, and
//! `max_dialed` that leaves clients almost no descriptors is refused at
//! start.

#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serve_net::net_io::{
    self, CloseReason, ConnectionInfo, DialSpec, Input, NetError, Session, SessionContext, Step,
};
use serve_net::{
    Envelope, HttpReply, HttpRequest, HttpService, ListenerSpec, Outcome, ReplyToken, ServeError,
    Server, Workers,
};

const WAIT: Duration = Duration::from_secs(10);

/// A plain upstream on a thread: reads a line, answers `from upstream`,
/// closes. `hold` keeps each answer back until it is cleared.
fn upstream(hold: Arc<AtomicBool>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let Ok(mut s) = s else { return };
            let hold = Arc::clone(&hold);
            std::thread::spawn(move || {
                let mut line = [0u8; 64];
                let _ = s.read(&mut line);
                while hold.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                let _ = s.write_all(b"from upstream");
            });
        }
    });
    addr
}

fn limits(dialed: u32) -> net_io::Limits {
    net_io::Limits::builder()
        .max_dialed(dialed)
        .build()
        .unwrap()
}

/// What the dialed sessions saw.
#[derive(Default)]
struct Seen {
    /// Thread names where services were called and dialed sessions opened.
    calls: Mutex<Vec<String>>,
    opens: Mutex<Vec<String>>,
}

fn thread_name() -> String {
    std::thread::current().name().unwrap_or("").to_owned()
}

/// The dialed session: writes a line, gathers the answer to the upstream's
/// close, and completes the client's reply with it.
struct Upstream {
    token: Option<ReplyToken>,
    got: Vec<u8>,
    seen: Arc<Seen>,
}

impl Session for Upstream {
    fn on_open(&mut self, cx: &mut SessionContext<'_>) -> Step {
        self.seen.opens.lock().unwrap().push(thread_name());
        cx.output().push(b"ping\n").unwrap();
        Step::Write
    }

    fn on_data(&mut self, _cx: &mut SessionContext<'_>, input: &mut Input) -> Step {
        let n = input.bytes().len();
        self.got.extend_from_slice(input.bytes());
        input.consume(n);
        Step::Read
    }

    fn on_close(&mut self, _info: &ConnectionInfo, reason: CloseReason) {
        let Some(mut token) = self.token.take() else {
            return;
        };
        if matches!(reason, CloseReason::DialFailed(_)) {
            token.reply().text(502, "upstream refused");
        } else {
            let got = String::from_utf8_lossy(&self.got).into_owned();
            token.reply().text(200, &got);
        }
        let _ = token.complete();
    }
}

/// Defers every request and dials the upstream on its own worker; `/hold`
/// keeps its token for the test instead.
struct Relay {
    handle: Arc<OnceLock<net_io::ServerHandle>>,
    upstream: SocketAddr,
    seen: Arc<Seen>,
    held: Arc<Mutex<Vec<ReplyToken>>>,
}

impl HttpService for Relay {
    fn call(&self, req: &HttpRequest<'_>, env: &Envelope, reply: &mut HttpReply) -> Outcome {
        self.seen.calls.lock().unwrap().push(thread_name());
        let token = reply.defer();
        if req.path() == "/hold" {
            self.held.lock().unwrap().push(token);
            return Outcome::Deferred;
        }
        let session = Upstream {
            token: Some(token),
            got: Vec::new(),
            seen: Arc::clone(&self.seen),
        };
        let spec = DialSpec::tcp(self.upstream).worker(env.worker());
        // A refused dial drops the session and with it the token: the client
        // gets serve-net's answer for a dropped reply.
        let _ = self.handle.get().unwrap().dial(spec, session);
        Outcome::Deferred
    }
}

struct Setup {
    relay: Relay,
    handle: Arc<OnceLock<net_io::ServerHandle>>,
    seen: Arc<Seen>,
    held: Arc<Mutex<Vec<ReplyToken>>>,
    hold: Arc<AtomicBool>,
}

fn setup() -> Setup {
    let hold = Arc::new(AtomicBool::new(false));
    let handle = Arc::new(OnceLock::new());
    let seen = Arc::new(Seen::default());
    let held = Arc::new(Mutex::new(Vec::new()));
    let relay = Relay {
        handle: Arc::clone(&handle),
        upstream: upstream(Arc::clone(&hold)),
        seen: Arc::clone(&seen),
        held: Arc::clone(&held),
    };
    Setup {
        relay,
        handle,
        seen,
        held,
        hold,
    }
}

fn get(addr: SocketAddr, path: &str) -> String {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(WAIT)).unwrap();
    write!(
        s,
        "GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut got = String::new();
    let _ = s.read_to_string(&mut got);
    got
}

fn eventually(what: &str, mut f: impl FnMut() -> bool) {
    let until = Instant::now() + WAIT;
    while !f() {
        assert!(Instant::now() < until, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn test_a_service_dials_an_upstream_on_its_own_worker() {
    let s = setup();
    let bound = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(Workers::reactor(2))
        .transport_limits(limits(4))
        .build()
        .unwrap()
        .bind(s.relay)
        .unwrap();
    s.handle.set(bound.server_handle()).unwrap();
    let running = bound.open().unwrap();
    let addr = running.local_addr().unwrap();
    for _ in 0..4 {
        let got = get(addr, "/");
        assert!(got.starts_with("HTTP/1.1 200"), "{got}");
        assert!(got.ends_with("from upstream"), "{got}");
    }
    // Each dialed session opened on the thread of the call that dialed it.
    assert_eq!(*s.seen.calls.lock().unwrap(), *s.seen.opens.lock().unwrap());
    // The handle taken from `Bound` is the running server's.
    assert_eq!(running.stats().transport.dialed, 4);
    assert_eq!(s.handle.get().unwrap().stats().dialed, 4);
}

#[test]
fn test_a_dialed_connection_takes_no_connection_seat() {
    let s = setup();
    let hold = Arc::clone(&s.hold);
    let bound = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(Workers::reactor(1))
        .limits(serve_net::Limits::new().max_connections(1))
        .transport_limits(limits(4))
        .build()
        .unwrap()
        .bind(s.relay)
        .unwrap();
    s.handle.set(bound.server_handle()).unwrap();
    let running = bound.open().unwrap();
    let addr = running.local_addr().unwrap();
    // The upstream holds its answer: the client's connection and its dial
    // are both open while the one seat is taken by the client.
    hold.store(true, Ordering::Release);
    let first = std::thread::spawn(move || get(addr, "/"));
    eventually("the dial opened", || {
        s.seen.opens.lock().unwrap().len() == 1
    });
    hold.store(false, Ordering::Release);
    let got = first.join().unwrap();
    assert!(got.starts_with("HTTP/1.1 200"), "{got}");
    // The seat came back with the client, not with the dial: the next
    // client is served.
    let got = get(addr, "/");
    assert!(got.starts_with("HTTP/1.1 200"), "{got}");
    assert_eq!(running.stats().shed, 0);
}

/// A session that only records that it opened.
struct Opened(Arc<AtomicBool>);

impl Session for Opened {
    fn on_open(&mut self, _cx: &mut SessionContext<'_>) -> Step {
        self.0.store(true, Ordering::Release);
        Step::Close
    }

    fn on_data(&mut self, _cx: &mut SessionContext<'_>, _input: &mut Input) -> Step {
        Step::Close
    }
}

#[test]
fn test_a_dial_before_open_connects_at_once() {
    let s = setup();
    let target = upstream(Arc::new(AtomicBool::new(false)));
    let bound = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(Workers::reactor(1))
        .transport_limits(limits(4))
        .build()
        .unwrap()
        .bind(s.relay)
        .unwrap();
    let opened = Arc::new(AtomicBool::new(false));
    let dialed = bound
        .server_handle()
        .dial(DialSpec::tcp(target), Opened(Arc::clone(&opened)));
    assert!(dialed.is_ok(), "{dialed:?}");
    // The workers run from `bind`; only accepting waits for `open`.
    eventually("the dial connected before open", || {
        opened.load(Ordering::Acquire)
    });
    let running = bound.open().unwrap();
    assert_eq!(running.stats().transport.dialed, 1);
}

#[test]
fn test_a_drain_allows_dials_until_the_server_stops() {
    let s = setup();
    let target = upstream(Arc::new(AtomicBool::new(false)));
    let held = Arc::clone(&s.held);
    let bound = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(Workers::reactor(1))
        .transport_limits(limits(4))
        .build()
        .unwrap()
        .bind(s.relay)
        .unwrap();
    let handle = bound.server_handle();
    let running = bound.open().unwrap();
    let addr = running.local_addr().unwrap();
    // A request in flight keeps the drain open.
    let client = std::thread::spawn(move || get(addr, "/hold"));
    eventually("the request was held", || !held.lock().unwrap().is_empty());
    running.drain_handle().drain(WAIT);
    let opened = Arc::new(AtomicBool::new(false));
    let dialed = handle.dial(DialSpec::tcp(target), Opened(Arc::clone(&opened)));
    assert!(dialed.is_ok(), "{dialed:?}");
    eventually("the dial connected during the drain", || {
        opened.load(Ordering::Acquire)
    });
    // The request ends, the drain finishes, and the server stops.
    for mut token in held.lock().unwrap().drain(..) {
        token.reply().text(200, "held");
        assert!(token.complete().is_ok());
    }
    assert!(client.join().unwrap().starts_with("HTTP/1.1 200"));
    let _report = running.wait();
    let late = handle.dial(
        DialSpec::tcp(target),
        Opened(Arc::new(AtomicBool::new(false))),
    );
    assert!(matches!(late, Err(NetError::ShuttingDown)), "{late:?}");
}

#[test]
fn test_max_dialed_that_leaves_clients_no_room_is_refused() {
    let Some(have) = net_io::descriptor_limit() else {
        // Windows, or no limit: nothing to leave room under.
        return;
    };
    let dialed = u32::try_from(have.saturating_sub(70)).unwrap_or(u32::MAX);
    let s = setup();
    let built = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(Workers::reactor(1))
        .transport_limits(limits(dialed))
        .build()
        .unwrap()
        .bind(s.relay);
    match built {
        Err(ServeError::DialRoom {
            descriptors,
            max_dialed,
            room,
        }) => {
            assert_eq!((descriptors, max_dialed), (have, dialed));
            assert!(room < 16, "{room}");
            let text = ServeError::DialRoom {
                descriptors,
                max_dialed,
                room,
            }
            .to_string();
            assert!(text.contains(&dialed.to_string()) && text.contains(&have.to_string()));
        }
        other => panic!("{:?}", other.err()),
    }
}
