//! Streamed request bodies over HTTP/2 (`BodyPolicy::Stream`): one call per
//! piece and one empty last piece, as over HTTP/1.1; an early answer that
//! asks the client to stop sending; the body limit; the request deadline;
//! and a window that stays shut until the service has taken what came.
//! Cleartext HTTP/2 behind a trusted proxy keeps TLS out of it.

#![cfg(all(feature = "http1", feature = "h2"))]

#[path = "support/h2c.rs"]
mod h2c;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use h2_net::ErrorCode;
use h2_net::frame::SettingId;
use serve_net::engine::RefusalKind;
use serve_net::{
    BodyPolicy, EngineChoice, Envelope, Finished, HeadAction, HttpBody, HttpHead, HttpReply,
    HttpRequest, HttpService, Ingress, Limits, ListenerSpec, Observer, Outcome, Profile, ProfileId,
    ProxySource, RequestEnd, Server, TrustedProxies,
};

use h2c::H2c;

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

#[derive(Clone, Default)]
struct Errors(Arc<Mutex<Vec<&'static str>>>);

impl Observer for Errors {
    fn service_error(&self, _env: &Envelope, what: &'static str) {
        self.0.lock().unwrap().push(what);
    }
}

/// What each call saw, and how each request ended.
#[derive(Default)]
struct Seen {
    pieces: Mutex<Vec<(String, Vec<u8>, bool)>>,
    ends: Mutex<Vec<RequestEnd>>,
}

impl Seen {
    fn of(&self, path: &str) -> Vec<(Vec<u8>, bool)> {
        self.pieces
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.0 == path)
            .map(|p| (p.1.clone(), p.2))
            .collect()
    }

    fn calls(&self, path: &str) -> usize {
        self.of(path).len()
    }

    fn whole(&self, path: &str) -> Vec<u8> {
        self.of(path).into_iter().flat_map(|p| p.0).collect()
    }

    fn wait_end(&self, end: RequestEnd) -> bool {
        wait(|| self.ends.lock().unwrap().contains(&end))
    }
}

#[derive(Clone)]
struct Upload(Arc<Seen>);

impl HttpService for Upload {
    fn head(&self, _head: &HttpHead<'_>, _env: &mut Envelope) -> HeadAction {
        HeadAction::ProceedWith(BodyPolicy::Stream)
    }

    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        let HttpBody::Chunk { bytes, last } = req.body() else {
            panic!("not a piece: {:?}", req.body());
        };
        let path = req.path().to_owned();
        self.0
            .pieces
            .lock()
            .unwrap()
            .push((path.clone(), bytes.to_vec(), last));
        match path.as_str() {
            "/early" if !last => {
                reply.text(200, "enough");
                Outcome::Done
            }
            "/lied" if last => Outcome::More,
            "/echo" => {
                reply.stream().send(bytes);
                if last { Outcome::Done } else { Outcome::More }
            }
            _ if last => {
                reply.text(200, &self.0.whole(&path).len().to_string());
                Outcome::Done
            }
            _ => Outcome::More,
        }
    }

    fn done(&self, _env: &Envelope, finished: &Finished) {
        self.0.ends.lock().unwrap().push(finished.end);
    }
}

fn serve_with(limits: Option<Limits>) -> (Arc<Seen>, Errors, serve_net::Running) {
    let seen = Arc::new(Seen::default());
    let errors = Errors::default();
    let mut builder = Server::builder()
        .listener(
            ListenerSpec::tcp("edge", "127.0.0.1:0").ingress(Ingress::Proxy(
                ProxySource::forwarded_for(TrustedProxies::loopback()),
            )),
        )
        .profile(Profile::new(ProfileId(0)).engine(EngineChoice::Http1OrH2ByPreface))
        .catch_service_panics(true)
        .observer(errors.clone());
    if let Some(l) = limits {
        builder = builder.limits(l);
    }
    let server = builder.serve(Upload(Arc::clone(&seen))).unwrap();
    (seen, errors, server)
}

fn serve() -> (Arc<Seen>, Errors, serve_net::Running) {
    serve_with(None)
}

fn client(server: &serve_net::Running) -> H2c {
    H2c::connect(server.local_addr().unwrap(), &[])
}

fn body_text(c: &H2c, id: u32) -> String {
    String::from_utf8_lossy(&c.answers[&id].body).into_owned()
}

#[test]
fn test_h2_upload_arrives_in_pieces_then_one_empty_last() {
    let (seen, errors, server) = serve();
    let mut c = client(&server);
    c.open(1, "POST", "/up");
    c.data(1, b"abc", false);
    assert!(
        wait(|| seen.calls("/up") == 1),
        "the first piece never came"
    );
    c.data(1, b"def", false);
    assert!(wait(|| seen.calls("/up") == 2));
    assert!(!c.until_within(Duration::from_millis(50), |c| c.finished(1)));
    c.data(1, b"", true);
    assert!(c.until(|c| c.finished(1)));
    assert_eq!(c.answers[&1].status, Some(200));
    assert_eq!(body_text(&c, 1), "6");
    assert!(c.answers[&1].reset.is_none());
    assert_eq!(
        seen.of("/up"),
        vec![
            (b"abc".to_vec(), false),
            (b"def".to_vec(), false),
            (Vec::new(), true)
        ]
    );
    // The connection takes the next request.
    c.open(3, "POST", "/next");
    c.data(3, b"xy", true);
    assert!(c.until(|c| c.finished(3)));
    assert_eq!(body_text(&c, 3), "2");
    assert_eq!(
        seen.of("/next"),
        vec![(b"xy".to_vec(), false), (Vec::new(), true)]
    );
    assert!(errors.0.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_upload_without_a_body_is_one_last_piece() {
    let (seen, errors, server) = serve();
    let mut c = client(&server);
    c.request(1, "GET", "/none");
    assert!(c.until(|c| c.finished(1)));
    assert_eq!(c.answers[&1].status, Some(200));
    assert_eq!(body_text(&c, 1), "0");
    assert_eq!(seen.of("/none"), vec![(Vec::new(), true)]);
    assert!(errors.0.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_upload_streams_side_by_side() {
    let (seen, errors, server) = serve();
    let mut c = client(&server);
    for (id, path) in [(1, "/a"), (3, "/b"), (5, "/c")] {
        c.open(id, "POST", path);
    }
    for round in 0..20u8 {
        for id in [1, 3, 5] {
            c.data(id, &[round; 1000], false);
        }
    }
    for id in [1, 3, 5] {
        c.data(id, b"", true);
    }
    assert!(c.until(|c| [1, 3, 5].iter().all(|id| c.finished(*id))));
    for (id, path) in [(1, "/a"), (3, "/b"), (5, "/c")] {
        assert_eq!(body_text(&c, id), "20000", "{path}");
        let pieces = seen.of(path);
        assert_eq!(pieces.iter().filter(|p| p.1).count(), 1, "{path}");
        assert!(pieces.last().unwrap().1 && pieces.last().unwrap().0.is_empty());
    }
    assert!(errors.0.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

/// What one read brings is one piece, however many frames carried it: a
/// client that cuts its body into one-byte frames gets no call per byte.
#[test]
fn test_h2_upload_frames_in_one_read_are_one_piece() {
    use h2_net::frame::{self, Frame, StreamId};
    let (seen, errors, server) = serve();
    let mut c = client(&server);
    c.open(1, "POST", "/tiny");
    let mut wire = Vec::new();
    for i in 0..100u8 {
        let byte = [i];
        let f = Frame::Data {
            stream: StreamId::new(1).unwrap(),
            end_stream: false,
            data: &byte,
            padding: None,
        };
        frame::encode(&f, 16_384, &mut wire).unwrap();
    }
    c.send(&wire);
    c.data(1, b"", true);
    assert!(c.until(|c| c.finished(1)));
    assert_eq!(body_text(&c, 1), "100");
    assert_eq!(seen.whole("/tiny"), (0..100u8).collect::<Vec<u8>>());
    let calls = seen.calls("/tiny");
    assert!(calls <= 10, "{calls} calls for 100 one-byte frames");
    assert!(errors.0.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

/// A body well past both windows (2 MiB; the stream's is 256 KiB, the
/// connection's 1 MiB): it only arrives whole if the bytes each call took
/// are given back. The client sends no more than it was let.
#[test]
fn test_h2_upload_past_the_windows_arrives_whole() {
    const STEP: usize = 64 * 1024;
    let limits = Limits::default().max_body(4 * 1024 * 1024);
    let (seen, errors, server) = serve_with(Some(limits));
    let mut c = client(&server);
    c.open(1, "POST", "/big");
    for step in 1..=32 {
        for _ in 0..4 {
            c.data(1, &[7; STEP / 4], false);
        }
        assert!(
            wait(|| seen.whole("/big").len() == step * STEP),
            "stuck at {}",
            seen.whole("/big").len()
        );
        let _ = c.until_within(Duration::from_millis(1), |_| false);
    }
    c.data(1, b"", true);
    assert!(c.until(|c| c.finished(1)));
    assert_eq!(c.answers[&1].status, Some(200));
    assert_eq!(body_text(&c, 1), (32 * STEP).to_string());
    assert!(c.goaway.is_none());
    assert!(errors.0.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

/// An answer before the body ended: the rest is not read, and once the reply
/// is out the stream is reset with `NO_ERROR` (RFC 9113 section 8.1). The
/// connection goes on.
#[test]
fn test_h2_upload_answered_early_asks_the_client_to_stop() {
    let (seen, errors, server) = serve();
    let mut c = client(&server);
    c.open(1, "POST", "/early");
    c.data(1, b"abc", false);
    assert!(c.until(|c| c.finished(1) && c.answers[&1].reset.is_some()));
    let a = &c.answers[&1];
    assert_eq!(a.status, Some(200));
    assert_eq!(body_text(&c, 1), "enough");
    assert!(a.ended);
    assert_eq!(a.reset, Some(ErrorCode::NO_ERROR));
    // What the client sends after the reset is dropped.
    c.data(1, b"more", true);
    assert!(seen.wait_end(RequestEnd::Replied));
    assert_eq!(seen.calls("/early"), 1);
    c.request(3, "GET", "/after");
    assert!(c.until(|c| c.finished(3)));
    assert_eq!(c.answers[&3].status, Some(200));
    assert_eq!(seen.calls("/early"), 1);
    assert!(errors.0.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_upload_more_after_the_last_piece_is_a_500() {
    let (_seen, errors, server) = serve();
    let mut c = client(&server);
    c.open(1, "POST", "/lied");
    c.data(1, b"x", true);
    assert!(c.until(|c| c.finished(1)));
    assert_eq!(c.answers[&1].status, Some(500));
    assert!(wait(|| errors
        .0
        .lock()
        .unwrap()
        .iter()
        .any(|e| e.contains("nothing left to wait for"))));
    let _ = server.drain(Duration::from_secs(2));
}

#[test]
fn test_h2_upload_over_the_body_limit_is_a_413() {
    let (seen, _errors, server) = serve_with(Some(Limits::default().max_body(10)));
    let mut c = client(&server);
    c.open(1, "POST", "/big");
    c.data(1, b"01234", false);
    c.data(1, b"01234567", false);
    assert!(c.until(|c| c.finished(1) && c.answers[&1].reset.is_some()));
    assert_eq!(c.answers[&1].status, Some(413));
    assert_eq!(c.answers[&1].reset, Some(ErrorCode::NO_ERROR));
    assert!(seen.wait_end(RequestEnd::Refused(RefusalKind::TooLarge)));
    assert!(
        seen.whole("/big").len() <= 10,
        "the service saw bytes past the limit"
    );
    // The connection goes on.
    c.request(3, "GET", "/after");
    assert!(c.until(|c| c.finished(3)));
    assert_eq!(c.answers[&3].status, Some(200));
    let _ = server.drain(Duration::from_secs(2));
}

/// Both directions at once: each piece comes back as a part of the reply.
#[test]
fn test_h2_upload_echo_body_to_reply() {
    let (seen, errors, server) = serve();
    let mut c = client(&server);
    c.open(1, "POST", "/echo");
    c.data(1, b"abcd", false);
    assert!(c.until(|c| c.answers.get(&1).is_some_and(|a| a.received == 4)));
    assert_eq!(c.answers[&1].status, Some(200));
    assert!(!c.finished(1));
    c.data(1, b"efgh", true);
    assert!(c.until(|c| c.finished(1)));
    let a = &c.answers[&1];
    assert!(a.ended && a.reset.is_none());
    assert_eq!(a.body, b"abcdefgh");
    assert_eq!(seen.whole("/echo"), b"abcdefgh");
    assert!(errors.0.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

/// The echo again, to a client that reads slowly: while a reply part waits
/// on the client's window, the body that came after it is held and the
/// service is not called; nothing is lost, and the pieces that waited come
/// in one call.
#[test]
fn test_h2_upload_waits_for_the_reply_part_to_leave() {
    let (seen, errors, server) = serve();
    let mut c = H2c::connect(
        server.local_addr().unwrap(),
        &[(SettingId::INITIAL_WINDOW_SIZE, 1024)],
    );
    c.grant = false;
    c.open(1, "POST", "/echo");
    c.data(1, &[1; 4096], false);
    assert!(c.until(|c| c.answers.get(&1).is_some_and(|a| a.received == 1024)));
    c.data(1, &[2; 4096], false);
    c.data(1, &[3; 4096], true);
    let _ = c.until_within(Duration::from_millis(200), |_| false);
    assert_eq!(seen.calls("/echo"), 1, "a call while a part was waiting");
    let mut rounds = 0;
    while !c.finished(1) {
        c.give_back();
        let _ = c.until_within(Duration::from_millis(5), |_| false);
        rounds += 1;
        assert!(rounds < 10_000, "stuck");
    }
    let a = &c.answers[&1];
    assert!(a.ended && a.reset.is_none());
    let mut want = vec![1; 4096];
    want.extend_from_slice(&[2; 4096]);
    want.extend_from_slice(&[3; 4096]);
    assert_eq!(a.body, want);
    assert_eq!(seen.whole("/echo"), want);
    let pieces = seen.of("/echo");
    assert_eq!(
        pieces.len(),
        3,
        "the held pieces come as one: {}",
        pieces.len()
    );
    assert_eq!(pieces[1].0.len(), 8192);
    assert!(pieces[2].1 && pieces[2].0.is_empty());
    assert!(errors.0.lock().unwrap().is_empty());
    let _ = server.drain(Duration::from_secs(2));
}

fn short_deadline() -> Limits {
    Limits::default()
        .head_timeout(Duration::from_millis(300))
        .request_timeout(Duration::from_millis(400))
}

/// A body that stops arriving before any reply: the 408 at the request
/// deadline.
#[test]
fn test_h2_upload_that_stops_is_a_408() {
    let (seen, _errors, server) = serve_with(Some(short_deadline()));
    let mut c = client(&server);
    c.open(1, "POST", "/slow");
    c.data(1, b"abc", false);
    assert!(c.until_within(Duration::from_secs(5), |c| c.finished(1)));
    assert_eq!(c.answers[&1].status, Some(408));
    assert!(seen.wait_end(RequestEnd::TimedOut));
    let _ = server.drain(Duration::from_secs(2));
}

/// A body that stops arriving after the reply's head left: no status can
/// follow, so the stream is reset at the request deadline.
#[test]
fn test_h2_upload_that_stops_mid_echo_resets_the_stream() {
    let (seen, _errors, server) = serve_with(Some(short_deadline()));
    let mut c = client(&server);
    c.open(1, "POST", "/echo");
    c.data(1, b"abc", false);
    assert!(c.until_within(Duration::from_secs(5), |c| c.finished(1)));
    let a = &c.answers[&1];
    assert_eq!(a.status, Some(200));
    assert_eq!(a.body, b"abc");
    assert_eq!(a.reset, Some(ErrorCode::CANCEL));
    assert!(seen.wait_end(RequestEnd::TimedOut));
    // The connection goes on.
    c.request(3, "GET", "/after");
    assert!(c.until(|c| c.finished(3)));
    assert_eq!(c.answers[&3].status, Some(200));
    let _ = server.drain(Duration::from_secs(2));
}
