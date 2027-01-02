//! `BodyPolicy::Discard { max }` on both protocols, as documented: the body
//! is read and dropped, and past `max` the service still answers. Over
//! HTTP/1.1 the connection then closes after the reply; over HTTP/2 the
//! stream is reset with NO_ERROR once the reply is out, the window of every
//! dropped byte goes back, and the connection's other streams go on. A
//! request that expects `100 Continue` for a dropped body gets none: the
//! service answers at once.

#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serve_net::{
    BodyPolicy, Envelope, HeadAction, HttpBody, HttpHead, HttpReply, HttpRequest, HttpService,
    ListenerSpec, Outcome, ReplyToken, Server,
};

const WAIT: Duration = Duration::from_secs(10);
const MAX: u64 = 10;

/// `/drop` drops its body and answers; `/drop-later` drops it and keeps its
/// token for the test; anything else buffers its body and answers its
/// length.
#[derive(Clone, Default)]
struct Dropper {
    calls: Arc<Mutex<Vec<String>>>,
    held: Arc<Mutex<Vec<ReplyToken>>>,
}

impl HttpService for Dropper {
    fn head(&self, head: &HttpHead<'_>, _env: &mut Envelope) -> HeadAction {
        if head.path().starts_with("/drop") {
            HeadAction::ProceedWith(BodyPolicy::Discard { max: MAX })
        } else {
            HeadAction::Proceed
        }
    }

    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        self.calls.lock().unwrap().push(req.path().to_owned());
        match req.path() {
            "/drop" => {
                assert!(matches!(req.body(), HttpBody::Empty | HttpBody::Full(&[])));
                reply.text(200, "dropped");
                Outcome::Done
            }
            "/drop-later" => {
                self.held.lock().unwrap().push(reply.defer());
                Outcome::Deferred
            }
            _ => {
                let n = match req.body() {
                    HttpBody::Full(b) => b.len(),
                    _ => 0,
                };
                reply.text(200, &n.to_string());
                Outcome::Done
            }
        }
    }
}

fn http1(service: Dropper) -> (serve_net::Running, SocketAddr) {
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .serve(service)
        .unwrap();
    let addr = server.local_addr().unwrap();
    (server, addr)
}

/// Reads until the peer closes or `WAIT` passes.
fn read_all(s: &mut TcpStream) -> String {
    s.set_read_timeout(Some(WAIT)).unwrap();
    let mut got = Vec::new();
    let _ = s.read_to_end(&mut got);
    String::from_utf8_lossy(&got).into_owned()
}

/// Within `max`, the body is dropped and the connection kept; past it, the
/// service answers and the connection closes after the reply.
#[test]
fn test_http1_discard_answers_within_and_past_max() {
    let service = Dropper::default();
    let (server, addr) = http1(service.clone());
    let mut s = TcpStream::connect(addr).unwrap();
    s.write_all(b"POST /drop HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello")
        .unwrap();
    s.write_all(b"GET /after HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .unwrap();
    let got = read_all(&mut s);
    assert_eq!(got.matches("HTTP/1.1 200").count(), 2, "{got}");
    assert!(got.contains("dropped"), "{got}");
    let mut s = TcpStream::connect(addr).unwrap();
    let body = "y".repeat(100);
    write!(
        s,
        "POST /drop HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n{body}"
    )
    .unwrap();
    let got = read_all(&mut s);
    assert!(got.starts_with("HTTP/1.1 200"), "{got}");
    assert!(
        got.to_ascii_lowercase().contains("connection: close"),
        "{got}"
    );
    assert!(got.ends_with("dropped"), "{got}");
    drop(server);
}

/// `Expect: 100-continue` with a dropped body: no 100; the service answers
/// at once, before any byte of the body, and the connection closes after.
#[test]
fn test_http1_discard_sends_no_100_and_answers_at_once() {
    let service = Dropper::default();
    let (server, addr) = http1(service.clone());
    let mut s = TcpStream::connect(addr).unwrap();
    s.write_all(
        b"POST /drop HTTP/1.1\r\nHost: x\r\nContent-Length: 1000\r\nExpect: 100-continue\r\n\r\n",
    )
    .unwrap();
    // No body is sent: the answer must not wait for it.
    let got = read_all(&mut s);
    assert!(got.starts_with("HTTP/1.1 200"), "{got}");
    assert!(!got.contains(" 100 "), "{got}");
    assert!(
        got.to_ascii_lowercase().contains("connection: close"),
        "{got}"
    );
    assert!(got.ends_with("dropped"), "{got}");
    // A buffered body still gets its 100 Continue.
    let mut s = TcpStream::connect(addr).unwrap();
    s.write_all(
        b"POST /keep HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n",
    )
    .unwrap();
    let mut first = [0u8; 25];
    s.set_read_timeout(Some(WAIT)).unwrap();
    s.read_exact(&mut first).unwrap();
    assert!(
        first.starts_with(b"HTTP/1.1 100 Continue\r\n\r\n"),
        "{first:?}"
    );
    s.write_all(b"abc").unwrap();
    let got = read_all(&mut s);
    assert!(
        got.starts_with("HTTP/1.1 200") && got.ends_with('3'),
        "{got}"
    );
    assert_eq!(*service.calls.lock().unwrap(), ["/drop", "/keep"]);
    drop(server);
}

/// A dropped body that declares no bytes is an ordinary request: no early
/// answer and no close.
#[test]
fn test_http1_discard_with_no_body_keeps_the_connection() {
    let (server, addr) = http1(Dropper::default());
    let mut s = TcpStream::connect(addr).unwrap();
    s.write_all(
        b"POST /drop HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\nExpect: 100-continue\r\n\r\nGET /after HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    )
    .unwrap();
    let got = read_all(&mut s);
    assert_eq!(got.matches("HTTP/1.1 200").count(), 2, "{got}");
    drop(server);
}

#[cfg(feature = "h2")]
#[path = "support/h2c.rs"]
mod h2c;

#[cfg(feature = "h2")]
mod h2 {
    use super::*;
    use crate::h2c::H2c;
    use h2_net::ErrorCode;
    use h2_net::frame::SettingId;
    use serve_net::{EngineChoice, Ingress, Profile, ProfileId, ProxySource, TrustedProxies};
    use std::time::Instant;

    fn eventually(what: &str, mut f: impl FnMut() -> bool) {
        let until = Instant::now() + WAIT;
        while !f() {
            assert!(Instant::now() < until, "{what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn serve(service: Dropper) -> serve_net::Running {
        Server::builder()
            .listener(
                ListenerSpec::tcp("edge", "127.0.0.1:0").ingress(Ingress::Proxy(
                    ProxySource::forwarded_for(TrustedProxies::loopback()),
                )),
            )
            .profile(Profile::new(ProfileId(0)).engine(EngineChoice::Http1OrH2ByPreface))
            .serve(service)
            .unwrap()
    }

    /// Sends `total` bytes on `stream` as the server's windows allow, in
    /// frames of 16 KiB; `sent` holds what each stream and the connection
    /// (0) have sent so far. False if the windows stayed shut for `WAIT`.
    fn send_within(
        c: &mut H2c,
        sent: &mut std::collections::HashMap<u32, u64>,
        stream: u32,
        total: u64,
        end: bool,
    ) -> bool {
        let frame = vec![b'z'; 16 * 1024];
        let mut left = total;
        let until = Instant::now() + WAIT;
        while left > 0 {
            let initial = c
                .settings
                .iter()
                .rev()
                .find(|(id, _)| *id == SettingId::INITIAL_WINDOW_SIZE)
                .map_or(65_535, |(_, v)| u64::from(*v));
            let stream_room = (initial + c.granted.get(&stream).copied().unwrap_or(0))
                .saturating_sub(sent.get(&stream).copied().unwrap_or(0));
            let conn_room = (65_535 + c.granted.get(&0).copied().unwrap_or(0))
                .saturating_sub(sent.get(&0).copied().unwrap_or(0));
            let n = left.min(stream_room).min(conn_room).min(frame.len() as u64);
            if n == 0 {
                if Instant::now() > until || !c.pump() {
                    return false;
                }
                continue;
            }
            left -= n;
            c.data(stream, &frame[..n as usize], end && left == 0);
            *sent.entry(stream).or_default() += n;
            *sent.entry(0).or_default() += n;
        }
        true
    }

    /// Past `max` the service answers (no 413), the stream is reset with
    /// NO_ERROR after the reply, and the connection serves the next stream.
    #[test]
    fn test_h2_discard_past_max_answers_then_resets() {
        let service = Dropper::default();
        let server = serve(service.clone());
        let mut c = H2c::connect(server.local_addr().unwrap(), &[]);
        c.open(1, "POST", "/drop");
        c.data(1, b"within", false);
        c.data(1, &[b'x'; 100], false);
        assert!(c.until(|c| c.finished(1) && c.answers[&1].reset.is_some()));
        let a = &c.answers[&1];
        assert_eq!(a.status, Some(200));
        assert_eq!(a.body, b"dropped");
        assert_eq!(a.reset, Some(ErrorCode::NO_ERROR));
        // What the client had in flight is dropped.
        c.data(1, &[b'x'; 1000], true);
        // Within `max`, no reset: the stream ends as usual.
        c.open(3, "POST", "/drop");
        c.data(3, b"small", true);
        assert!(c.until(|c| c.finished(3)));
        assert_eq!(c.answers[&3].status, Some(200));
        assert!(c.answers[&3].reset.is_none());
        assert!(c.goaway.is_none() && !c.closed);
        assert_eq!(*service.calls.lock().unwrap(), ["/drop", "/drop"]);
        let _ = server.drain(Duration::from_secs(2));
    }

    /// While the reply to a dropped body is deferred, the client keeps
    /// sending: the window of every dropped byte comes back, so a second
    /// stream's upload on the same connection is never held up. The
    /// dropped stream sends three times the connection window.
    #[test]
    fn test_h2_discard_gives_back_the_window_for_other_streams() {
        let service = Dropper::default();
        let held = Arc::clone(&service.held);
        let server = serve(service.clone());
        let mut c = H2c::connect(server.local_addr().unwrap(), &[]);
        let mut sent = std::collections::HashMap::new();
        c.open(1, "POST", "/drop-later");
        assert!(send_within(&mut c, &mut sent, 1, 64, false));
        eventually("the dropped request was called", || {
            !held.lock().unwrap().is_empty()
        });
        assert!(
            send_within(&mut c, &mut sent, 1, 3 * 1024 * 1024, false),
            "the dropped stream's window stayed shut"
        );
        // A second stream uploads a body through the same connection window.
        c.open(3, "POST", "/keep");
        assert!(
            send_within(&mut c, &mut sent, 3, 200 * 1024, true),
            "the second stream was held up"
        );
        assert!(c.until(|c| c.finished(3)));
        assert_eq!(c.answers[&3].status, Some(200));
        assert_eq!(String::from_utf8_lossy(&c.answers[&3].body), "204800");
        assert!(!c.finished(1));
        // The deferred reply goes out whole, then the reset.
        for mut token in held.lock().unwrap().drain(..) {
            token.reply().text(200, "later");
            assert!(token.complete().is_ok());
        }
        assert!(c.until(|c| c.finished(1) && c.answers[&1].reset.is_some()));
        assert_eq!(c.answers[&1].status, Some(200));
        assert_eq!(c.answers[&1].body, b"later");
        assert_eq!(c.answers[&1].reset, Some(ErrorCode::NO_ERROR));
        assert!(c.goaway.is_none() && !c.closed);
        let _ = server.drain(Duration::from_secs(2));
    }
}
