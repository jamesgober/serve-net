//! `serve_net::testing` with replies deferred to other threads: the harness
//! waits for a token completed elsewhere, up to `reply_timeout`, as a server
//! does, for a whole reply, a streamed reply's parts, and a streamed body's
//! pieces.

#![cfg(feature = "http1")]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serve_net::testing::{TestConnection, TestRequest, respond};
use serve_net::{
    BodyPolicy, Envelope, HeadAction, HttpBody, HttpHead, HttpReply, HttpRequest, HttpService,
    Limits, Outcome, Profile, ProfileId, ReplyToken,
};

/// Each part of `/parts` is this many bytes of its own digit.
const PART: usize = 300;
const PARTS: u64 = 3;

/// Hands `token` to a thread that finishes it after `ms`, as a reader or
/// storage thread would.
fn later(ms: u64, token: ReplyToken, finish: impl FnOnce(ReplyToken) + Send + 'static) {
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(ms));
        finish(token);
    });
}

#[derive(Clone, Default)]
struct Elsewhere {
    kept: Arc<Mutex<Vec<ReplyToken>>>,
    pieces: Arc<Mutex<Vec<u8>>>,
}

impl HttpService for Elsewhere {
    fn head(&self, head: &HttpHead<'_>, _env: &mut Envelope) -> HeadAction {
        if head.path() == "/upload" {
            HeadAction::ProceedWith(BodyPolicy::Stream)
        } else {
            HeadAction::Proceed
        }
    }

    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        match req.path() {
            "/whole" => {
                later(40, reply.defer(), |mut t| {
                    t.reply().text(200, "made elsewhere");
                    let _ = t.complete();
                });
                Outcome::Deferred
            }
            "/never" => {
                self.kept.lock().unwrap().push(reply.defer());
                Outcome::Deferred
            }
            "/parts" => {
                let part = reply.stream_sized(PARTS * PART as u64).sent() / PART as u64;
                later(10, reply.defer(), move |mut t| {
                    let digit = b'0' + u8::try_from(part).unwrap();
                    t.reply()
                        .stream_sized(PARTS * PART as u64)
                        .send(&[digit; PART]);
                    let _ = if part + 1 == PARTS {
                        t.complete()
                    } else {
                        t.complete_part()
                    };
                });
                Outcome::Deferred
            }
            "/upload" => {
                let HttpBody::Chunk { bytes, last } = req.body() else {
                    panic!("not a piece: {:?}", req.body());
                };
                let piece = bytes.to_vec();
                let pieces = Arc::clone(&self.pieces);
                later(10, reply.defer(), move |mut t| {
                    let mut all = pieces.lock().unwrap();
                    all.extend_from_slice(&piece);
                    let _ = if last {
                        t.reply().text(200, &all.len().to_string());
                        drop(all);
                        t.complete()
                    } else {
                        drop(all);
                        t.complete_part()
                    };
                });
                Outcome::Deferred
            }
            _ => {
                reply.text(200, "here");
                Outcome::Done
            }
        }
    }
}

const WHOLE: &[u8] = b"GET /whole HTTP/1.1\r\nHost: a\r\n\r\n";
const PARTS_REQ: &[u8] = b"GET /parts HTTP/1.1\r\nHost: a\r\n\r\n";

fn parts_body() -> Vec<u8> {
    (0..PARTS)
        .flat_map(|p| [b'0' + u8::try_from(p).unwrap(); PART])
        .collect()
}

#[test]
fn test_respond_waits_for_a_reply_completed_on_another_thread() {
    let reply = respond(&Elsewhere::default(), WHOLE);
    assert_eq!(reply.status, 200);
    assert_eq!(reply.text(), "made elsewhere");
}

#[test]
fn test_respond_waits_for_each_streamed_part_made_on_another_thread() {
    let reply = respond(&Elsewhere::default(), PARTS_REQ);
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body, parts_body());
}

#[test]
fn test_test_connection_waits_for_parts_and_keeps_the_connection() {
    let mut conn = TestConnection::new(Elsewhere::default());
    let replies = conn.send(PARTS_REQ);
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].body, parts_body());
    let replies = conn.send(WHOLE);
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].text(), "made elsewhere");
    assert!(conn.is_open());
}

#[test]
fn test_respond_waits_for_body_pieces_taken_on_another_thread() {
    let service = Elsewhere::default();
    let mut req =
        b"POST /upload HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
    for _ in 0..3 {
        req.extend_from_slice(b"4\r\nabcd\r\n");
    }
    req.extend_from_slice(b"0\r\n\r\n");
    let reply = respond(&service, &req);
    assert_eq!(reply.status, 200);
    assert_eq!(reply.text(), "12");
    assert_eq!(service.pieces.lock().unwrap().as_slice(), b"abcdabcdabcd");
}

#[test]
fn test_a_token_never_completed_is_the_503_after_reply_timeout() {
    let service = Elsewhere::default();
    let profile =
        Profile::new(ProfileId(0)).limits(Limits::new().reply_timeout(Duration::from_millis(200)));
    let began = Instant::now();
    let reply = TestRequest::new(b"GET /never HTTP/1.1\r\nHost: a\r\n\r\n")
        .profile(profile)
        .send(&service);
    assert_eq!(reply.status, 503);
    let took = began.elapsed();
    assert!(took >= Duration::from_millis(190), "{took:?}");
    assert!(took < Duration::from_secs(10), "{took:?}");
}

#[test]
fn test_a_reply_made_in_call_does_not_wait() {
    let began = Instant::now();
    assert_eq!(
        respond(&Elsewhere::default(), b"GET / HTTP/1.1\r\nHost: a\r\n\r\n").text(),
        "here"
    );
    assert!(began.elapsed() < Duration::from_secs(5));
}
