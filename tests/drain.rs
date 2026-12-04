//! What a drain does to a connection between requests, and listeners with
//! workers of their own.

#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Mutex;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use serve_net::{ListenerSpec, RuleId, ServeError, Server, Workers};

fn get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.write_all(format!("GET {path} HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n").as_bytes())
        .unwrap();
    let mut got = String::new();
    let _ = s.read_to_string(&mut got);
    got
}

/// On the reactor, a listener with workers of its own answers while every
/// shared worker is held by a service call on another listener.
#[test]
fn test_a_listener_with_its_own_workers_answers_while_the_shared_ones_are_busy() {
    let (release, hold) = mpsc::channel::<()>();
    let hold = Mutex::new(hold);
    let (entered, inside) = mpsc::channel::<()>();
    let entered = Mutex::new(entered);
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .listener(ListenerSpec::tcp("admin", "127.0.0.1:0").workers(1))
        .workers(Workers::reactor(1))
        .serve(serve_net::handler(move |req, reply| {
            if req.path() == "/block" {
                let _ = entered.lock().unwrap().send(());
                let _ = hold.lock().unwrap().recv();
            }
            reply.text(200, "ok");
        }))
        .unwrap();
    let addr = |name: &str| {
        let l = server.listeners().into_iter().find(|l| l.name == name);
        l.unwrap().local.socket_addr().unwrap()
    };
    let (web, admin) = (addr("web"), addr("admin"));
    let blocked = std::thread::spawn(move || get(web, "/block"));
    inside.recv_timeout(Duration::from_secs(10)).unwrap();
    let started = Instant::now();
    let got = get(admin, "/");
    assert!(
        got.starts_with("HTTP/1.1 200") && got.ends_with("ok"),
        "{got}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    let _ = release.send(());
    assert!(blocked.join().unwrap().ends_with("ok"));
    let _ = server.drain(Duration::from_secs(2));
}

/// Workers of a listener's own are the reactor's, and at least one.
#[test]
fn test_a_listeners_own_workers_are_refused_where_they_cannot_be() {
    let refused = |workers: Workers, n: u16| {
        let Err(err) = Server::builder()
            .listener(ListenerSpec::tcp("admin", "127.0.0.1:0").workers(n))
            .workers(workers)
            .serve(serve_net::handler(|_req, reply| {
                reply.text(200, "ok");
            }))
        else {
            panic!("the server started");
        };
        matches!(&err, ServeError::Config(e) if e.has(RuleId::ListenerWorkers))
    };
    assert!(refused(Workers::blocking(8), 1));
    assert!(refused(Workers::reactor(1), 0));
}

#[cfg(feature = "h2")]
#[path = "support/h2c.rs"]
mod h2c;

/// A drain that reaches an idle HTTP/2 connection sends GOAWAY with
/// NO_ERROR, so the client knows no request of its was lost, and the
/// connection then closes on its own, well before the drain deadline.
#[cfg(feature = "h2")]
#[test]
fn test_h2_drain_sends_goaway_to_an_idle_connection() {
    use h2_net::ErrorCode;
    use serve_net::{EngineChoice, Ingress, Profile, ProfileId, ProxySource, TrustedProxies};
    for workers in [Workers::reactor(1), Workers::blocking(4)] {
        let server = Server::builder()
            .listener(
                ListenerSpec::tcp("edge", "127.0.0.1:0").ingress(Ingress::Proxy(
                    ProxySource::forwarded_for(TrustedProxies::loopback()),
                )),
            )
            .profile(Profile::new(ProfileId(0)).engine(EngineChoice::Http1OrH2ByPreface))
            .workers(workers)
            .serve(serve_net::handler(|_req, reply| {
                reply.text(200, "ok");
            }))
            .unwrap();
        let mut c = h2c::H2c::connect(server.local_addr().unwrap(), &[]);
        c.request(1, "GET", "/");
        assert!(c.until(|c| c.finished(1)), "no answer");
        assert_eq!(c.answers[&1].body, b"ok");
        let drain = std::thread::spawn(move || server.drain(Duration::from_secs(10)));
        assert!(
            c.until_within(Duration::from_secs(10), |c| c.closed),
            "the connection stayed open"
        );
        assert_eq!(c.goaway, Some(ErrorCode::NO_ERROR));
        let report = drain.join().unwrap();
        assert_eq!(report.killed, 0, "{report:?}");
        assert!(report.elapsed < Duration::from_secs(5), "{report:?}");
    }
}
