//! Priority signals over HTTP/2 (RFC 9218): which stream's reply gets the
//! connection's window first. The client's stream windows are large and
//! its connection window is given back by the test in slices, so the
//! connection window is the only thing the replies share and the order is
//! visible. Cleartext HTTP/2 behind a trusted proxy keeps TLS out of it.

#![cfg(all(feature = "http1", feature = "h2"))]

#[path = "support/h2c.rs"]
mod h2c;

use std::time::Duration;

use h2_net::frame::SettingId;
use serve_net::{
    EngineChoice, Envelope, HttpReply, HttpRequest, HttpService, Ingress, ListenerSpec, Outcome,
    Profile, ProfileId, ProxySource, Server, TrustedProxies,
};

use h2c::H2c;

/// The client's connection window before it gives any back.
const FIRST_WINDOW: u64 = 65_535;
const SIZE: usize = 400_000;

/// `/big`: `SIZE` bytes. `/urgent`: the same, with the reply's own
/// `priority: u=0`.
struct Big;

impl HttpService for Big {
    fn call(&self, req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        if req.path() == "/urgent" {
            reply.header("priority", "u=0");
        }
        reply
            .status(200)
            .header("content-type", "application/octet-stream")
            .body(&[b'x'; SIZE]);
        Outcome::Done
    }
}

fn serve() -> serve_net::Running {
    Server::builder()
        .listener(
            ListenerSpec::tcp("edge", "127.0.0.1:0").ingress(Ingress::Proxy(
                ProxySource::forwarded_for(TrustedProxies::loopback()),
            )),
        )
        .profile(Profile::new(ProfileId(0)).engine(EngineChoice::Http1OrH2ByPreface))
        .serve(Big)
        .unwrap()
}

/// A client whose stream windows never hold a reply back, and which gives
/// the connection window back only when the test says.
fn client(server: &serve_net::Running) -> H2c {
    let mut c = H2c::connect(
        server.local_addr().unwrap(),
        &[(SettingId::INITIAL_WINDOW_SIZE, 16 * 1024 * 1024)],
    );
    c.grant = false;
    c.keep_bodies = false;
    c
}

fn received(c: &H2c, id: u32) -> u64 {
    c.answers.get(&id).map_or(0, |a| a.received)
}

fn total(c: &H2c, ids: &[u32]) -> u64 {
    ids.iter().map(|id| received(c, *id)).sum()
}

/// Waits until both heads are in: from then on both replies want the
/// connection window.
fn both_waiting(c: &mut H2c, a: u32, b: u32) {
    assert!(c.until(|c| {
        [a, b]
            .iter()
            .all(|id| c.answers.get(id).is_some_and(|x| x.status == Some(200)))
    }));
    assert!(c.until(|c| total(c, &[a, b]) == FIRST_WINDOW));
}

/// Gives back `slice` bytes of the connection window and waits until they
/// are used: one sending pass per slice.
fn give(c: &mut H2c, slice: u32, ids: &[u32]) {
    let before = total(c, ids);
    c.window(0, slice);
    let want = before + u64::from(slice);
    let _ = c.until_within(Duration::from_secs(5), |c| {
        total(c, ids) >= want || ids.iter().all(|id| c.finished(*id))
    });
}

/// Gives the window back in slices until `first` ends; returns what
/// `other` had received by then. The last slice is only what `first`
/// still needs: the scheduler gives what is left of a slice to the next
/// stream in the same pass, as it should.
fn race(c: &mut H2c, first: u32, other: u32) -> u64 {
    let mut rounds = 0;
    while !c.finished(first) {
        assert!(!c.finished(other), "stream {other} ended first");
        let need = SIZE as u64 - received(c, first);
        let slice = u32::try_from(need.min(32 * 1024)).unwrap();
        give(c, slice, &[first, other]);
        rounds += 1;
        assert!(rounds < 1000, "stuck");
    }
    received(c, other)
}

fn finish(c: &mut H2c, ids: &[u32]) {
    let mut rounds = 0;
    while !ids.iter().all(|id| c.finished(*id)) {
        give(c, 256 * 1024, ids);
        rounds += 1;
        assert!(rounds < 1000, "stuck");
    }
    for id in ids {
        let a = &c.answers[id];
        assert!(a.ended && a.reset.is_none(), "{id}");
        assert_eq!(a.received, SIZE as u64, "{id}");
    }
}

/// Without signals every reply has urgency 3 and is not incremental: one
/// at a time, in stream order.
#[test]
fn test_h2_priority_default_is_one_reply_at_a_time_in_order() {
    let server = serve();
    let mut c = client(&server);
    c.request(1, "GET", "/big");
    c.request(3, "GET", "/big");
    both_waiting(&mut c, 1, 3);
    let had = received(&c, 3);
    let other = race(&mut c, 1, 3);
    assert_eq!(other, had, "stream 3 took window before stream 1 ended");
    finish(&mut c, &[1, 3]);
    let _ = server.drain(Duration::from_secs(2));
}

/// The more urgent request goes first, though it came second.
#[test]
fn test_h2_priority_the_more_urgent_reply_goes_first() {
    let server = serve();
    let mut c = client(&server);
    c.request_priority(1, "/big", "u=5");
    c.request_priority(3, "/big", "u=1");
    both_waiting(&mut c, 1, 3);
    let had = received(&c, 1);
    assert!(had <= FIRST_WINDOW);
    let other = race(&mut c, 3, 1);
    assert_eq!(other, had, "the less urgent stream took window first");
    finish(&mut c, &[1, 3]);
    let _ = server.drain(Duration::from_secs(2));
}

/// A `PRIORITY_UPDATE` reorders replies already on their way.
#[test]
fn test_h2_priority_update_reorders_replies_in_flight() {
    let server = serve();
    let mut c = client(&server);
    c.request(1, "GET", "/big");
    c.request(3, "GET", "/big");
    both_waiting(&mut c, 1, 3);
    c.priority_update(3, "u=0");
    let had = received(&c, 1);
    let other = race(&mut c, 3, 1);
    assert_eq!(other, had, "the update did not move stream 3 ahead");
    finish(&mut c, &[1, 3]);
    let _ = server.drain(Duration::from_secs(2));
}

/// The service's own `priority` field on its reply outranks the client's.
#[test]
fn test_h2_priority_the_reply_field_outranks_the_client() {
    let server = serve();
    let mut c = client(&server);
    c.request_priority(1, "/urgent", "u=7");
    c.request_priority(3, "/big", "u=1");
    both_waiting(&mut c, 1, 3);
    assert_eq!(c.answers[&1].field("priority"), Some("u=0"));
    let had = received(&c, 3);
    let other = race(&mut c, 1, 3);
    assert_eq!(other, had, "the client's signal won over the reply's");
    finish(&mut c, &[1, 3]);
    let _ = server.drain(Duration::from_secs(2));
}

/// Incremental replies of one urgency take turns, so both make progress
/// before either ends.
#[test]
fn test_h2_priority_incremental_replies_take_turns() {
    let server = serve();
    let mut c = client(&server);
    c.request_priority(1, "/big", "u=3, i");
    c.request_priority(3, "/big", "u=3, i");
    both_waiting(&mut c, 1, 3);
    let mut rounds = 0;
    while !c.finished(1) && !c.finished(3) {
        give(&mut c, 16 * 1024, &[1, 3]);
        rounds += 1;
        assert!(rounds < 1000, "stuck");
    }
    let behind = received(&c, 1).min(received(&c, 3));
    assert!(
        behind >= SIZE as u64 / 2,
        "one reply took the window: the other had {behind} bytes"
    );
    finish(&mut c, &[1, 3]);
    let _ = server.drain(Duration::from_secs(2));
}

/// An urgent reply goes ahead of incremental ones; they share what is
/// left after it.
#[test]
fn test_h2_priority_urgent_goes_ahead_of_incremental() {
    let server = serve();
    let mut c = client(&server);
    c.request_priority(1, "/big", "u=3, i");
    c.request_priority(3, "/big", "u=0");
    both_waiting(&mut c, 1, 3);
    let had = received(&c, 1);
    let other = race(&mut c, 3, 1);
    assert_eq!(
        other, had,
        "an incremental reply took window from an urgent one"
    );
    finish(&mut c, &[1, 3]);
    let _ = server.drain(Duration::from_secs(2));
}
