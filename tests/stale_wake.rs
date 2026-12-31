//! End to end over net-io's reactor: an earlier request's wake, posted late,
//! replaces the current one while the worker writes, and the reply must
//! still go out (it used to wait until `reply_timeout`, then a 503).
//!
//! Ignored: it needs two delays added by hand to reach the interleaving on
//! purpose (they change timing only):
//! - `reply.rs`, `ReplyToken::finish`, before `.post(`: 600 ms on the thread
//!   named `slow-post`;
//! - `conn/mod.rs`, `dispatch`, before `if self.slot_has_result()`: 60 ms.
//!
//! Seen on Windows; on Linux loopback took every write at once.
#![cfg(feature = "http1")]
use serve_net::*;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

const SIZE: usize = 50_000;
const PAIRS: usize = 60;
struct S;
impl HttpService for S {
    fn call(&self, req: &HttpRequest<'_>, _e: &Envelope, reply: &mut HttpReply) -> Outcome {
        let first = req.path() == "/1";
        let mut token = reply.defer();
        if first {
            token.reply().status(200).body(&vec![b'a'; SIZE]);
        } else {
            token.reply().text(200, "second");
        }
        let (name, wait) = if first {
            ("slow-post", 20)
        } else {
            ("quick", 150)
        };
        std::thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                std::thread::sleep(Duration::from_millis(wait));
                assert!(token.complete().is_ok());
            })
            .unwrap();
        Outcome::Deferred
    }
}

#[test]
#[ignore = "needs two delays added by hand; see the module"]
fn test_a_late_stale_wake_still_delivers_the_reply() {
    let limits = Limits::new()
        .min_rate(0, Duration::from_secs(5))
        .write_stall(Duration::from_secs(60))
        .reply_timeout(Duration::from_secs(12));
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .limits(limits)
        .workers(Workers::reactor(1))
        .serve(S)
        .unwrap();
    let mut s = TcpStream::connect(server.local_addr().unwrap()).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let mut wire =
        "GET /1 HTTP/1.1\r\nHost: a\r\n\r\nGET /2 HTTP/1.1\r\nHost: a\r\n\r\n".repeat(PAIRS);
    wire += "GET /2 HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n";
    s.write_all(wire.as_bytes()).unwrap();
    // The client reads nothing for a while: at some pair the worker is still
    // writing reply 1 when both wakes arrive.
    std::thread::sleep(Duration::from_secs(8));
    let mut got = Vec::new();
    let _ = s.read_to_end(&mut got);
    let n = got.windows(15).filter(|w| *w == b"HTTP/1.1 200 OK").count();
    println!(
        "{n} of {} replies; 503: {}",
        2 * PAIRS + 1,
        got.windows(12).any(|w| w == b"HTTP/1.1 503")
    );
    let tail = String::from_utf8_lossy(&got[got.len().saturating_sub(200)..]).into_owned();
    println!(
        "{} bytes; tail: {}",
        got.len(),
        tail.trim_start_matches('a')
    );
    assert!(tail.ends_with("second"), "reply 2 was lost");
}
