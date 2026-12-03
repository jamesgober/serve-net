//! Streamed replies over HTTP/2: parts that wait on the flow-control
//! windows, `stream_sized` as `content-length` and `END_STREAM`, a stream
//! reset when its parts do not add up, and a client that reads slowly or
//! leaves. Cleartext HTTP/2 behind a trusted proxy keeps TLS out of it.

#![cfg(all(feature = "http1", feature = "h2"))]

#[path = "support/h2c.rs"]
mod h2c;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use h2_net::ErrorCode;
use h2_net::frame::SettingId;
use serve_net::{
    ConnectionId, EndReason, EngineChoice, Envelope, Finished, HttpReply, HttpRequest, HttpService,
    Ingress, Limits, ListenerSpec, Observer, Outcome, Profile, ProfileId, ProxySource, RequestEnd,
    Server, TrustedProxies,
};

use h2c::H2c;

/// What the observer heard.
#[derive(Clone, Default)]
struct Seen {
    errors: Arc<Mutex<Vec<&'static str>>>,
    ends: Arc<Mutex<Vec<EndReason>>>,
}

impl Observer for Seen {
    fn service_error(&self, _env: &Envelope, what: &'static str) {
        self.errors.lock().unwrap().push(what);
    }

    fn connection_ended(&self, _c: ConnectionId, end: EndReason, _requests: u32) {
        self.ends.lock().unwrap().push(end);
    }
}

fn wait(mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

impl Seen {
    fn wait_error(&self, what: &str) -> bool {
        wait(|| self.errors.lock().unwrap().iter().any(|e| e.contains(what)))
    }
}

/// `/s/{declared}/{total}/{part}` declares `declared` bytes and sends
/// `total` in parts of `part`; `/c/{total}/{part}` is chunked.
#[derive(Default)]
struct Files {
    calls: AtomicU64,
    ends: Mutex<Vec<(String, RequestEnd)>>,
}

#[derive(Clone)]
struct Held(Arc<Files>);

impl HttpService for Held {
    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        self.0.calls.fetch_add(1, Ordering::Relaxed);
        let n: Vec<u64> = req
            .path()
            .split('/')
            .filter_map(|p| p.parse().ok())
            .collect();
        reply.header("content-type", "application/octet-stream");
        let (mut stream, total, part) = if req.path().starts_with("/s/") {
            (reply.stream_sized(n[0]), n[1], n[2])
        } else {
            (reply.stream(), n[0], n[1])
        };
        let sent = stream.sent();
        let take = part.min(total - sent);
        stream.send(&vec![b'x'; take as usize]);
        if sent + take < total {
            Outcome::More
        } else {
            Outcome::Done
        }
    }

    fn done(&self, env: &Envelope, finished: &Finished) {
        let _ = env;
        self.0
            .ends
            .lock()
            .unwrap()
            .push((String::new(), finished.end));
    }
}

impl Files {
    fn wait_end(&self, end: RequestEnd) -> bool {
        wait(|| self.ends.lock().unwrap().iter().any(|(_, e)| *e == end))
    }
}

fn serve_with(limits: Option<Limits>) -> (Arc<Files>, Seen, serve_net::Running) {
    let files = Arc::new(Files::default());
    let seen = Seen::default();
    let mut builder = Server::builder()
        .listener(
            ListenerSpec::tcp("edge", "127.0.0.1:0").ingress(Ingress::Proxy(
                ProxySource::forwarded_for(TrustedProxies::loopback()),
            )),
        )
        .profile(Profile::new(ProfileId(0)).engine(EngineChoice::Http1OrH2ByPreface))
        .catch_service_panics(true)
        .observer(seen.clone());
    if let Some(l) = limits {
        builder = builder.limits(l);
    }
    let server = builder.serve(Held(Arc::clone(&files))).unwrap();
    (files, seen, server)
}

fn serve() -> (Arc<Files>, Seen, serve_net::Running) {
    serve_with(None)
}

fn client(server: &serve_net::Running) -> H2c {
    H2c::connect(server.local_addr().unwrap(), &[])
}

#[test]
fn test_h2_chunked_stream_arrives_whole() {
    let (files, seen, server) = serve();
    let mut c = client(&server);
    c.request(1, "GET", "/c/1000000/16384");
    assert!(c.until(|c| c.finished(1)));
    let a = &c.answers[&1];
    assert_eq!(a.status, Some(200));
    assert_eq!(a.field("content-length"), None);
    assert!(a.ended && a.reset.is_none());
    assert_eq!(a.body, vec![b'x'; 1_000_000]);
    assert_eq!(files.calls.load(Ordering::Relaxed), 62);
    assert!(seen.errors.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_sized_streams_side_by_side() {
    let (files, seen, server) = serve();
    let mut c = client(&server);
    for id in [1, 3, 5] {
        c.request(id, "GET", "/s/300000/300000/20000");
    }
    assert!(c.until(|c| [1, 3, 5].iter().all(|id| c.finished(*id))));
    for id in [1, 3, 5] {
        let a = &c.answers[&id];
        assert_eq!(a.field("content-length"), Some("300000"), "{id}");
        assert!(a.ended && a.reset.is_none(), "{id}");
        assert_eq!(a.body.len(), 300_000, "{id}");
    }
    assert_eq!(files.calls.load(Ordering::Relaxed), 3 * 15);
    // The connection takes the next request.
    c.request(7, "GET", "/s/3/3/10");
    assert!(c.until(|c| c.finished(7)));
    assert_eq!(c.answers[&7].body, b"xxx");
    assert!(seen.errors.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_sized_over_send_in_the_first_part_is_a_500() {
    let (_files, seen, server) = serve();
    let mut c = client(&server);
    c.request(1, "GET", "/s/10/11/100");
    assert!(c.until(|c| c.finished(1)));
    assert_eq!(c.answers[&1].status, Some(500));
    assert!(c.answers[&1].body.is_empty());
    assert!(seen.wait_error("more than its length"));
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_sized_over_send_in_a_later_part_resets_the_stream() {
    let (files, seen, server) = serve();
    let mut c = client(&server);
    c.request(1, "GET", "/s/10/12/4");
    assert!(c.until(|c| c.finished(1)));
    let a = &c.answers[&1];
    assert_eq!(a.status, Some(200));
    assert_eq!(a.field("content-length"), Some("10"));
    assert_eq!(a.reset, Some(ErrorCode::INTERNAL_ERROR));
    assert!(!a.ended);
    assert_eq!(a.body.len(), 8, "nothing of the part that went over left");
    assert!(seen.wait_error("more than its length"));
    assert!(files.wait_end(RequestEnd::Refused(
        serve_net::engine::RefusalKind::Internal
    )));
    // One stream failed; the connection goes on.
    c.request(3, "GET", "/s/3/3/10");
    assert!(c.until(|c| c.finished(3)));
    assert_eq!(c.answers[&3].body, b"xxx");
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_sized_under_send_resets_the_stream() {
    let (_files, seen, server) = serve();
    let mut c = client(&server);
    c.request(1, "GET", "/s/10/6/4");
    assert!(c.until(|c| c.finished(1)));
    let a = &c.answers[&1];
    assert_eq!(a.reset, Some(ErrorCode::INTERNAL_ERROR));
    assert!(!a.ended);
    assert_eq!(a.body.len(), 4, "the short last part did not leave");
    assert!(seen.wait_error("ended short of its length"));
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_sized_under_send_in_one_part_is_a_500() {
    let (_files, seen, server) = serve();
    let mut c = client(&server);
    c.request(1, "GET", "/s/10/6/100");
    assert!(c.until(|c| c.finished(1)));
    assert_eq!(c.answers[&1].status, Some(500));
    assert!(seen.wait_error("ended short of its length"));
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_sized_reply_to_head_is_the_head_only() {
    let (files, seen, server) = serve();
    let mut c = client(&server);
    c.request(1, "HEAD", "/s/1000000/1000000/4096");
    assert!(c.until(|c| c.finished(1)));
    let a = &c.answers[&1];
    assert_eq!(a.status, Some(200));
    assert_eq!(a.field("content-length"), Some("1000000"));
    assert!(a.ended && a.body.is_empty());
    assert!(files.wait_end(RequestEnd::Replied));
    assert_eq!(files.calls.load(Ordering::Relaxed), 1, "one call, no parts");
    assert!(seen.errors.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_client_reset_mid_stream_stops_the_service() {
    let (files, _seen, server) = serve();
    let mut c = client(&server);
    c.keep_bodies = false;
    c.request(1, "GET", "/s/1000000000/1000000000/65536");
    assert!(c.until(|c| c.answers.get(&1).is_some_and(|a| a.received > 100_000)));
    c.reset(1, ErrorCode::CANCEL);
    assert!(files.wait_end(RequestEnd::PeerGone));
    let calls = files.calls.load(Ordering::Relaxed);
    let _ = c.until_within(Duration::from_millis(200), |_| false);
    assert_eq!(
        files.calls.load(Ordering::Relaxed),
        calls,
        "the service ran on"
    );
    // The connection goes on.
    c.request(3, "GET", "/s/3/3/10");
    assert!(c.until(|c| c.finished(3)));
    assert_eq!(c.answers[&3].received, 3);
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_client_gone_mid_stream_stops_the_service() {
    let (files, seen, server) = serve();
    let mut c = client(&server);
    c.keep_bodies = false;
    c.request(1, "GET", "/s/1000000000/1000000000/65536");
    assert!(c.until(|c| c.answers.get(&1).is_some_and(|a| a.received > 100_000)));
    drop(c);
    assert!(wait(|| !seen.ends.lock().unwrap().is_empty()));
    assert!(files.wait_end(RequestEnd::PeerGone));
    let calls = files.calls.load(Ordering::Relaxed);
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(
        files.calls.load(Ordering::Relaxed),
        calls,
        "the service ran on"
    );
    let _ = server.drain(Duration::from_secs(2));
}

/// A client with a 4 KiB stream window that gives it back only when the
/// test says: the service is asked for a part only once the last was all
/// taken, so the client's reading paces the service.
#[test]
fn test_h2_slow_client_with_a_small_window_paces_the_service() {
    let (files, seen, server) = serve();
    let mut c = H2c::connect(
        server.local_addr().unwrap(),
        &[(SettingId::INITIAL_WINDOW_SIZE, 4096)],
    );
    c.grant = false;
    c.request(1, "GET", "/s/262144/262144/16384");
    assert!(c.until(|c| c.answers.get(&1).is_some_and(|a| a.received == 4096)));
    let _ = c.until_within(Duration::from_millis(300), |_| false);
    assert_eq!(c.answers[&1].received, 4096, "past the window");
    assert_eq!(
        files.calls.load(Ordering::Relaxed),
        1,
        "the service ran ahead of the window"
    );
    // Read slowly: give the window back a few times a second.
    let mut rounds = 0;
    while !c.finished(1) {
        c.give_back();
        let _ = c.until_within(Duration::from_millis(5), |_| false);
        rounds += 1;
        assert!(rounds < 10_000, "stuck");
        let a = &c.answers[&1];
        let parts_taken = a.received / 16_384;
        assert!(
            files.calls.load(Ordering::Relaxed) <= parts_taken + 2,
            "more parts made than the client could take"
        );
    }
    let a = &c.answers[&1];
    assert!(a.ended && a.reset.is_none());
    assert_eq!(a.body, vec![b'x'; 262_144]);
    assert_eq!(files.calls.load(Ordering::Relaxed), 16);
    assert!(seen.errors.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

/// A client that never opens its window again holds one part, and only
/// until `write_stall`: then the stream is reset and the request ends.
#[test]
fn test_h2_window_shut_past_the_stall_resets_the_stream() {
    let limits = Limits::default().write_stall(Duration::from_millis(300));
    let (files, _seen, server) = serve_with(Some(limits));
    let mut c = H2c::connect(
        server.local_addr().unwrap(),
        &[(SettingId::INITIAL_WINDOW_SIZE, 1024)],
    );
    c.grant = false;
    c.request(1, "GET", "/s/100000/100000/16384");
    assert!(c.until_within(Duration::from_secs(5), |c| c.finished(1)));
    assert_eq!(c.answers[&1].reset, Some(ErrorCode::CANCEL));
    assert_eq!(c.answers[&1].received, 1024);
    assert!(files.wait_end(RequestEnd::TimedOut));
    assert_eq!(files.calls.load(Ordering::Relaxed), 1);
    let _ = server.drain(Duration::from_secs(2));
}
