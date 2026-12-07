//! Deadlines and the reply: a deadline meant for the next request never
//! cuts a reply the client is still taking; a reply that runs out of time
//! before any of it left is a 503 the client may retry, closed cleanly; and
//! a client that stops reading is still cut after `write_stall`.

#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serve_net::{
    ConnectionId, EndReason, Envelope, HttpReply, HttpRequest, HttpService, Limits, ListenerSpec,
    Observer, Outcome, Server, Workers,
};

#[derive(Clone, Default)]
struct Ends(Arc<Mutex<Vec<EndReason>>>);

impl Observer for Ends {
    fn connection_ended(&self, _c: ConnectionId, end: EndReason, _requests: u32) {
        self.0.lock().unwrap().push(end);
    }
}

impl Ends {
    fn wait(&self, n: usize, within: Duration) -> Vec<EndReason> {
        let deadline = Instant::now() + within;
        while Instant::now() < deadline {
            let ends = self.0.lock().unwrap().clone();
            if ends.len() >= n {
                return ends;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        self.0.lock().unwrap().clone()
    }
}

fn drivers() -> [Workers; 2] {
    [Workers::blocking(2), Workers::reactor(1)]
}

/// `/park` defers and never completes; `/{n}` answers `n` bytes.
#[derive(Clone, Default)]
struct App {
    tokens: Arc<Mutex<Vec<serve_net::ReplyToken>>>,
}

impl HttpService for App {
    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        if req.path() == "/park" {
            let token = reply.defer();
            self.tokens.lock().unwrap().push(token);
            return Outcome::Deferred;
        }
        let n: usize = req.path()[1..].parse().unwrap_or(0);
        reply.status(200).body(&vec![b'x'; n]);
        Outcome::Done
    }
}

/// Reads one `content-length` reply: its head and body, or what came before
/// the connection ended and how it ended.
#[cfg(unix)]
fn read_reply(s: &mut impl Read) -> Result<(String, Vec<u8>), (usize, String)> {
    let mut got = Vec::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        if let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&got[..end]).to_ascii_lowercase();
            let len: usize = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length: "))
                .map_or(0, |v| v.trim().parse().unwrap());
            if got.len() >= end + 4 + len {
                let body = got[end + 4..end + 4 + len].to_vec();
                return Ok((head, body));
            }
        }
        match s.read(&mut buf) {
            Ok(0) => return Err((got.len(), "closed".into())),
            Ok(n) => got.extend_from_slice(&buf[..n]),
            Err(e) => return Err((got.len(), format!("{:?}", e.kind()))),
        }
    }
}

/// A reply bigger than a Unix socket's buffers, whose client waits longer
/// than the idle trim (1 s) before reading: the last of it is still with
/// net-io when the reply is done, and the trim's deadline used to cut it
/// with a reset. It arrives whole, and the connection is kept.
#[cfg(unix)]
#[test]
fn test_a_reply_read_late_is_not_cut_by_the_next_requests_deadline() {
    use std::os::unix::net::UnixStream;
    for (i, workers) in drivers().into_iter().enumerate() {
        let path =
            std::env::temp_dir().join(format!("serve-net-late-{}-{i}.sock", std::process::id()));
        let ends = Ends::default();
        let server = Server::builder()
            .listener(ListenerSpec::unix("api", &path))
            .workers(workers)
            .observer(ends.clone())
            .serve(App::default())
            .unwrap();
        let mut s = UnixStream::connect(&path).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        // Under the output budget (256 KiB), over the socket's buffers.
        let size = 250_000;
        s.write_all(format!("GET /{size} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes())
            .unwrap();
        std::thread::sleep(Duration::from_millis(2500));
        let (head, body) = read_reply(&mut s).expect("the reply was cut");
        assert!(head.starts_with("http/1.1 200"), "{head}");
        assert_eq!(body.len(), size);
        // The same connection takes the next request.
        s.write_all(b"GET /3 HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        let (_, body) = read_reply(&mut s).expect("the connection was not kept");
        assert_eq!(body, b"xxx");
        drop(s);
        let ends = ends.wait(1, Duration::from_secs(5));
        assert_eq!(ends, vec![EndReason::ClientClose]);
        let _ = server.drain(Duration::from_secs(2));
        let _ = std::fs::remove_file(&path);
    }
}

/// The slow-client defence holds: a client that stops reading is cut after
/// `write_stall`, deadline or not.
#[cfg(unix)]
#[test]
fn test_a_client_that_stops_reading_is_still_cut_after_the_write_stall() {
    use std::os::unix::net::UnixStream;
    for (i, workers) in drivers().into_iter().enumerate() {
        let path =
            std::env::temp_dir().join(format!("serve-net-stall-{}-{i}.sock", std::process::id()));
        let ends = Ends::default();
        let server = Server::builder()
            .listener(ListenerSpec::unix("api", &path))
            .workers(workers)
            .limits(Limits::new().write_stall(Duration::from_millis(500)))
            .observer(ends.clone())
            .serve(App::default())
            .unwrap();
        let mut s = UnixStream::connect(&path).unwrap();
        let started = Instant::now();
        s.write_all(b"GET /250000 HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let ends = ends.wait(1, Duration::from_secs(10));
        let took = started.elapsed();
        assert_eq!(ends.len(), 1, "the connection was never cut");
        assert!(
            matches!(
                ends[0],
                EndReason::Transport(
                    serve_net::CloseReason::WriteTimeout | serve_net::CloseReason::SlowPeer { .. }
                )
            ),
            "{:?}",
            ends[0]
        );
        assert!(took < Duration::from_secs(5), "{took:?}");
        drop(s);
        let _ = server.drain(Duration::from_secs(2));
        let _ = std::fs::remove_file(&path);
    }
}

/// A deferred reply that misses `reply_timeout` has sent nothing: a 503
/// with `retry-after` and `connection: close`, then a clean close (no
/// reset), on both drivers.
#[test]
fn test_a_reply_out_of_time_before_its_first_byte_is_a_503_to_retry() {
    for workers in drivers() {
        let ends = Ends::default();
        let app = App::default();
        let server = Server::builder()
            .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
            .workers(workers)
            .limits(Limits::new().reply_timeout(Duration::from_millis(300)))
            .observer(ends.clone())
            .serve(app.clone())
            .unwrap();
        let mut s = std::net::TcpStream::connect(server.local_addr().unwrap()).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        s.write_all(b"GET /park HTTP/1.1\r\nHost: x\r\n\r\n")
            .unwrap();
        let mut got = Vec::new();
        // A clean close ends the read; a reset would be an error here.
        s.read_to_end(&mut got).expect("the connection was reset");
        let text = String::from_utf8_lossy(&got).to_ascii_lowercase();
        assert!(text.starts_with("http/1.1 503"), "{text}");
        assert!(text.contains("\r\nretry-after: 1\r\n"), "{text}");
        assert!(text.contains("\r\nconnection: close\r\n"), "{text}");
        let ends = ends.wait(1, Duration::from_secs(5));
        assert_eq!(ends, vec![EndReason::ReplyTimeout]);
        drop(app.tokens.lock().unwrap().drain(..));
        let _ = server.drain(Duration::from_secs(2));
    }
}

/// Pushes this many binary messages of 10,000 bytes when it opens; echoes
/// texts.
#[cfg(all(unix, feature = "ws"))]
struct Flood(usize);

#[cfg(all(unix, feature = "ws"))]
impl serve_net::WebSocketService for Flood {
    fn opened(&self, _env: &Envelope, conn: &mut serve_net::WebSocketConn<'_>) {
        for _ in 0..self.0 {
            conn.send_binary(&[b'y'; 10_000]).unwrap();
        }
    }
    fn message(
        &self,
        _env: &Envelope,
        message: serve_net::WsMessage<'_>,
        conn: &mut serve_net::WebSocketConn<'_>,
    ) {
        if let serve_net::WsMessage::Text(t) = message {
            conn.send_text(t).unwrap();
        }
    }
}

/// Upgrades every request to a WebSocket that floods this many messages,
/// with an output budget that holds them all.
#[cfg(all(unix, feature = "ws"))]
struct WsApp(usize);

#[cfg(all(unix, feature = "ws"))]
impl HttpService for WsApp {
    fn head(&self, _head: &serve_net::HttpHead<'_>, _env: &mut Envelope) -> serve_net::HeadAction {
        serve_net::HeadAction::Upgrade(
            serve_net::WebSocketTarget::new(Flood(self.0))
                .ping_interval(Duration::from_secs(2))
                .max_pending_output(self.0 * 10_100)
                .into(),
        )
    }
    fn call(&self, _req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        reply.status(404);
        Outcome::Done
    }
}

/// A WebSocket member that stops reading while a push is queued, for longer
/// than the time to the next ping (2 s): the ping's deadline used to pass
/// inside net-io's wait to write and reset the connection. It takes every
/// message once it reads again, answers the ping, and the socket goes on.
/// 250,000 bytes: over a Unix socket's buffers on macOS, not on Linux.
#[cfg(all(unix, feature = "ws"))]
#[test]
fn test_ws_a_member_that_pauses_reading_is_not_cut_by_the_ping_timer() {
    paused_reader(25);
}

/// As above with 2,000,000 bytes, over a Unix socket's buffers everywhere:
/// what `opened` queued behind the 101 waited for a client that was not
/// reading, with the ping's deadline armed before it was queued, so the
/// deadline was not held back and cut the connection at 2 s.
#[cfg(all(unix, feature = "ws"))]
#[test]
fn test_ws_a_flood_queued_on_open_is_not_cut_by_the_ping_timer() {
    paused_reader(200);
}

#[cfg(all(unix, feature = "ws"))]
fn paused_reader(messages: usize) {
    use std::os::unix::net::UnixStream;
    use ws_net::{ClientHandshake, Connection, Event};
    for (i, workers) in drivers().into_iter().enumerate() {
        let path = std::env::temp_dir().join(format!(
            "serve-net-wsslow-{}-{messages}-{i}.sock",
            std::process::id()
        ));
        let ends = Ends::default();
        let server = Server::builder()
            .listener(ListenerSpec::unix("api", &path))
            .workers(workers)
            .observer(ends.clone())
            .serve(WsApp(messages))
            .unwrap();
        let mut s = UnixStream::connect(&path).unwrap();
        let start = Instant::now();
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let hs = ClientHandshake::with_nonce(*b"serve-net-nonce!");
        let mut req = Vec::new();
        hs.write_request("localhost", "/ws", &mut req).unwrap();
        s.write_all(&req).unwrap();
        let mut got = Vec::new();
        let mut buf = vec![0u8; 64 * 1024];
        let end = loop {
            if let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") {
                break end + 4;
            }
            let n = s.read(&mut buf).unwrap();
            assert!(n > 0, "no 101");
            got.extend_from_slice(&buf[..n]);
        };
        assert!(got.starts_with(b"HTTP/1.1 101"));
        let mut conn = Connection::client_with_seed([7; 32]);
        // Bytes read that ws-net has not taken yet: its input buffer holds
        // 64 KiB, so a read can bring more than one `feed` takes.
        let mut pending = got[end..].to_vec();
        // Bytes read after the 101, frame headers and partial frames included.
        let mut raw = got.len() - end;
        // When the server ends the socket early: how far the client got, and
        // why the server says it closed (the socket buffers differ by
        // platform, so this is what a failure on another one has to show).
        let why = |received: usize, raw: usize, what: String| -> String {
            let server = ends.wait(1, Duration::from_secs(3));
            format!(
                "{what} after {received} message bytes ({raw} raw, {:?} in) on {workers:?}, \
                 the server ended it with {server:?}",
                start.elapsed()
            )
        };
        // Past the 2 s to the first ping, the push still queued.
        std::thread::sleep(Duration::from_millis(2500));
        let mut received = 0usize;
        let mut echoed = false;
        let mut asked = false;
        while !echoed {
            match conn.poll() {
                Ok(Event::Binary(b)) => received += b.len(),
                Ok(Event::Text(t)) => {
                    assert_eq!(t, "still here");
                    echoed = true;
                }
                Ok(Event::NeedInput) if !pending.is_empty() => {
                    let n = conn.feed(&pending);
                    assert!(n > 0, "ws-net took none of {} bytes", pending.len());
                    pending.drain(..n);
                }
                Ok(Event::NeedInput) => {
                    // Pongs and the client's own messages.
                    let out = conn.output().to_vec();
                    s.write_all(&out).unwrap();
                    conn.advance_output(out.len());
                    if received == messages * 10_000 && !asked {
                        conn.send_text("still here").unwrap();
                        asked = true;
                        continue;
                    }
                    match s.read(&mut buf) {
                        Ok(n @ 1..) => {
                            raw += n;
                            pending.extend_from_slice(&buf[..n]);
                        }
                        other => panic!("{}", why(received, raw, format!("cut ({other:?})"))),
                    }
                }
                Ok(Event::Close(f)) => panic!("{}", why(received, raw, format!("closed ({f:?})"))),
                Ok(_) => {}
                Err(e) => panic!("{e:?}"),
            }
        }
        assert_eq!(received, messages * 10_000);
        drop(s);
        let ends = ends.wait(1, Duration::from_secs(10));
        assert_eq!(ends.len(), 1);
        assert!(!matches!(ends[0], EndReason::Transport(_)), "{:?}", ends[0]);
        let _ = server.drain(Duration::from_secs(2));
        let _ = std::fs::remove_file(&path);
    }
}

#[cfg(feature = "h2")]
#[path = "support/h2c.rs"]
mod h2c;

/// Cleartext HTTP/2 behind a trusted loopback proxy.
#[cfg(feature = "h2")]
fn h2_server(app: App, limits: Limits) -> serve_net::Running {
    use serve_net::{EngineChoice, Ingress, Profile, ProfileId, ProxySource, TrustedProxies};
    Server::builder()
        .listener(
            ListenerSpec::tcp("edge", "127.0.0.1:0").ingress(Ingress::Proxy(
                ProxySource::forwarded_for(TrustedProxies::loopback()),
            )),
        )
        .profile(Profile::new(ProfileId(0)).engine(EngineChoice::Http1OrH2ByPreface))
        .limits(limits)
        .serve(app)
        .unwrap()
}

/// Over HTTP/2 the same 503 ends only its stream: the connection serves the
/// next request.
#[cfg(feature = "h2")]
#[test]
fn test_h2_a_reply_out_of_time_is_a_503_on_its_stream_only() {
    let app = App::default();
    let server = h2_server(
        app.clone(),
        Limits::new().reply_timeout(Duration::from_millis(300)),
    );
    let mut c = h2c::H2c::connect(server.local_addr().unwrap(), &[]);
    c.request(1, "GET", "/park");
    assert!(c.until(|c| c.finished(1)), "no answer");
    let a = &c.answers[&1];
    assert_eq!(a.status, Some(503));
    assert_eq!(a.field("retry-after"), Some("1"));
    assert!(a.reset.is_none(), "{a:?}");
    c.request(3, "GET", "/5");
    assert!(c.until(|c| c.finished(3)), "the connection did not go on");
    assert_eq!(c.answers[&3].status, Some(200));
    assert_eq!(c.answers[&3].body, b"xxxxx");
    drop(app.tokens.lock().unwrap().drain(..));
    let _ = server.drain(Duration::from_secs(2));
}

/// One stream's reply is far more than loopback buffers hold and the client
/// stops reading for longer than another stream's reply deadline. The
/// deadline used to pass inside net-io's wait to write and reset the whole
/// connection; now the late stream gets its 503 and the long reply arrives
/// whole on the same connection.
#[cfg(feature = "h2")]
#[test]
fn test_h2_a_stream_deadline_does_not_reset_a_connection_that_is_writing() {
    use h2_net::frame::SettingId;
    let app = App::default();
    let server = h2_server(
        app.clone(),
        Limits::new().reply_timeout(Duration::from_secs(1)),
    );
    let mut c = h2c::H2c::connect(
        server.local_addr().unwrap(),
        &[(SettingId::INITIAL_WINDOW_SIZE, 1 << 30)],
    );
    c.keep_bodies = false;
    c.window(0, 1 << 30);
    let size: u64 = 64_000_000;
    c.request(1, "GET", "/park");
    c.request(3, "GET", &format!("/{size}"));
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        c.until_within(Duration::from_secs(60), |c| c.finished(1) && c.finished(3)),
        "the connection ended: goaway {:?}, closed {}",
        c.goaway,
        c.closed
    );
    let late = &c.answers[&1];
    assert_eq!(late.status, Some(503), "{late:?}");
    assert_eq!(late.field("retry-after"), Some("1"));
    let long = &c.answers[&3];
    assert_eq!(long.status, Some(200));
    assert!(long.ended && long.reset.is_none(), "{long:?}");
    assert_eq!(long.received, size);
    drop(app.tokens.lock().unwrap().drain(..));
    let _ = server.drain(Duration::from_secs(2));
}
