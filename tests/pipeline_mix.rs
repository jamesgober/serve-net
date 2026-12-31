//! Deferred replies in mixed pipelines: the stack depth measured, odd
//! replies and ends in the middle of a pipeline, half-closed clients at the
//! per-wake cap, and mixed completers.
#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use serve_net::{
    BodyPolicy, CompleteError, Envelope, HeadAction, HttpBody, HttpHead, HttpReply, HttpRequest,
    HttpService, KeepAlive, ListenerSpec, Offload, OffloadJob, OffloadPool, Outcome, ReplyToken,
    Server, WorkClass, Workers,
};

/// The span of stack addresses seen on the worker threads.
#[derive(Default)]
struct Depth(Mutex<std::collections::HashMap<std::thread::ThreadId, (usize, usize)>>);

impl Depth {
    fn mark(&self) {
        let here = 0u8;
        let at = std::hint::black_box(&raw const here) as usize;
        let mut m = self.0.lock().unwrap();
        let e = m.entry(std::thread::current().id()).or_insert((at, at));
        e.0 = e.0.min(at);
        e.1 = e.1.max(at);
    }
    fn span(&self) -> usize {
        self.0
            .lock()
            .unwrap()
            .values()
            .map(|(a, b)| b - a)
            .max()
            .unwrap_or(0)
    }
}

type Pass = Arc<Mutex<mpsc::Sender<(ReplyToken, bool, u64)>>>;

fn pool(threads: usize) -> Pass {
    let (tx, rx) = mpsc::channel::<(ReplyToken, bool, u64)>();
    let rx = Arc::new(Mutex::new(rx));
    for _ in 0..threads {
        let rx = Arc::clone(&rx);
        std::thread::spawn(move || {
            loop {
                let next = rx.lock().unwrap().recv();
                let Ok((token, last, wait)) = next else {
                    return;
                };
                if wait > 0 {
                    std::thread::sleep(Duration::from_micros(wait));
                }
                finish(token, last);
            }
        });
    }
    Arc::new(Mutex::new(tx))
}

fn finish(mut token: ReplyToken, last: bool) {
    loop {
        match if last {
            token.complete()
        } else {
            token.complete_part()
        } {
            Err(CompleteError::Busy(b)) => token = b,
            _ => return,
        }
        std::thread::yield_now();
    }
}

/// `/i` inline, `/t` thread, `/l` thread after a while, `/s` answered by the
/// call; `/drop` drops its token; `/n` 204; `/x` closes; `/p` a reply of three
/// parts, the first from the call. Any suffix.
#[derive(Clone)]
struct Mix {
    depth: Arc<Depth>,
    pass: Pass,
    calls: Arc<AtomicUsize>,
}

impl Mix {
    fn new() -> Mix {
        Mix {
            depth: Arc::default(),
            pass: pool(3),
            calls: Arc::default(),
        }
    }
}

impl HttpService for Mix {
    fn head(&self, head: &HttpHead<'_>, _e: &mut Envelope) -> HeadAction {
        if head.path().starts_with("/b") {
            HeadAction::ProceedWith(BodyPolicy::Stream)
        } else {
            HeadAction::Proceed
        }
    }
    fn call(&self, req: &HttpRequest<'_>, _e: &Envelope, reply: &mut HttpReply) -> Outcome {
        self.depth.mark();
        self.calls.fetch_add(1, Ordering::Relaxed);
        let path = req.path();
        if path.starts_with("/s") {
            reply.text(200, path);
            return Outcome::Done;
        }
        let mut last = true;
        if path.starts_with("/p") {
            let sent = reply.stream_sized(3).sent();
            if sent == 0 {
                reply.stream_sized(3).send(b"p");
                return Outcome::More;
            }
            last = sent == 2;
        }
        let mut token = reply.defer();
        if path.starts_with("/p") {
            token.reply().stream_sized(3).send(b"p");
        } else if let HttpBody::Chunk { last: l, .. } = req.body() {
            // `/be` answers at the first piece, before the body ended.
            last = l || path.starts_with("/be");
            if last {
                token.reply().text(200, path);
            }
        } else if path.starts_with("/n") {
            token.reply().status(204);
        } else {
            token.reply().text(200, path);
        }
        if path.starts_with("/x") {
            token.reply().close();
        }
        if path.starts_with("/drop") {
            drop(token);
        } else if path.starts_with("/t") {
            self.pass.lock().unwrap().send((token, last, 0)).unwrap();
        } else if path.starts_with("/l") {
            self.pass.lock().unwrap().send((token, last, 300)).unwrap();
        } else {
            finish(token, last);
        }
        Outcome::Deferred
    }
}

fn drivers() -> [Workers; 2] {
    [Workers::reactor(1), Workers::blocking(2)]
}

fn serve(s: impl HttpService + 'static, w: Workers) -> (serve_net::Running, SocketAddr) {
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(w)
        .keep_alive(KeepAlive::new().max_requests(u32::MAX))
        .serve(s)
        .unwrap();
    let a = server.local_addr().unwrap();
    (server, a)
}

fn get(path: &str) -> String {
    format!("GET {path} HTTP/1.1\r\nHost: a\r\n\r\n")
}

/// Sends, optionally half-closes, reads to the end.
fn talk(addr: SocketAddr, wire: Vec<u8>, half: bool) -> String {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut w = s.try_clone().unwrap();
    let t = std::thread::spawn(move || {
        let _ = w.write_all(&wire);
        if half {
            let _ = w.shutdown(Shutdown::Write);
        }
    });
    let mut got = Vec::new();
    let _ = s.read_to_end(&mut got);
    t.join().unwrap();
    String::from_utf8(got).unwrap()
}

/// (status, body) of each reply; a HEAD reply's length is not followed.
fn split(mut got: &str, heads: &[usize]) -> Vec<(u16, String)> {
    let mut out = Vec::new();
    while let Some(end) = got.find("\r\n\r\n") {
        let head = got[..end].to_ascii_lowercase();
        let len: usize = head
            .lines()
            .find_map(|l| l.strip_prefix("content-length: "))
            .map_or(0, |v| v.trim().parse().unwrap());
        let len = if heads.contains(&out.len()) { 0 } else { len };
        out.push((
            head[9..12].parse().unwrap(),
            got[end + 4..end + 4 + len].to_owned(),
        ));
        got = &got[end + 4 + len..];
    }
    assert!(got.is_empty(), "left over: {got:?}");
    out
}

const LIMIT: usize = 16 * 1024;

#[test]
fn test_depth_is_constant_for_mixed_pipelines() {
    for w in drivers() {
        let svc = Mix::new();
        let (server, addr) = serve(svc.clone(), w);
        let kinds = ["/i", "/t", "/s", "/i", "/p", "/n", "/i", "/bi", "/t", "/l"];
        let n = 6000;
        let mut wire = String::new();
        let mut want = Vec::new();
        for i in 0..n {
            let k = kinds[(i * 7 + i / 10) % kinds.len()];
            let p = format!("{k}{i}");
            if k == "/bi" {
                wire += &format!(
                    "POST {p} HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n1\r\ny\r\n0\r\n\r\n"
                );
            } else {
                wire += &get(&p);
            }
            want.push(match k {
                "/n" => (204, String::new()),
                "/p" => (200, "ppp".to_owned()),
                _ => (200, p),
            });
        }
        let got = split(&talk(addr, wire.into_bytes(), true), &[]);
        assert_eq!(got.len(), n, "{w:?}");
        assert!(got == want, "{w:?}: order");
        let span = svc.depth.span();
        println!("mixed {w:?}: stack span {span}");
        assert!(span < LIMIT, "stack span {span}");
        server.drain(Duration::from_secs(2));
    }
}

/// Runs each job inside `try_submit`, on the worker.
struct Here;
impl OffloadPool for Here {
    fn try_submit(&self, _c: WorkClass, job: OffloadJob) -> Result<(), OffloadJob> {
        job.run();
        Ok(())
    }
}

#[derive(Clone)]
struct Work(Arc<Depth>, bool);
impl HttpService for Work {
    const WORK: WorkClass = WorkClass::Io;
    fn head(&self, _h: &HttpHead<'_>, _e: &mut Envelope) -> HeadAction {
        if self.1 {
            HeadAction::ProceedWith(BodyPolicy::Stream)
        } else {
            HeadAction::Proceed
        }
    }
    fn call(&self, req: &HttpRequest<'_>, _e: &Envelope, reply: &mut HttpReply) -> Outcome {
        self.0.mark();
        if let HttpBody::Chunk { last: false, .. } = req.body() {
            return Outcome::More;
        }
        // Every other one defers again inside the job.
        if req.path().ends_with('1') {
            let mut t = reply.defer();
            t.reply().text(200, req.path());
            finish(t, true);
            return Outcome::Deferred;
        }
        reply.text(200, req.path());
        Outcome::Done
    }
}

#[test]
fn test_depth_is_constant_behind_offload_run_at_once() {
    for w in drivers() {
        for stream in [false, true] {
            let depth = Arc::new(Depth::default());
            let server = Server::builder()
                .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
                .workers(w)
                .keep_alive(KeepAlive::new().max_requests(u32::MAX))
                .dispatch(Offload::new(Here))
                .serve(Work(Arc::clone(&depth), stream))
                .unwrap();
            let wire: String = (0..5000).map(|i| get(&format!("/{i}"))).collect();
            let got = split(
                &talk(server.local_addr().unwrap(), wire.into_bytes(), true),
                &[],
            );
            assert_eq!(got.len(), 5000);
            assert!(
                got.iter()
                    .enumerate()
                    .all(|(i, r)| *r == (200, format!("/{i}")))
            );
            let span = depth.span();
            println!("offload {w:?} stream={stream}: stack span {span}");
            assert!(span < LIMIT, "stack span {span}");
            server.drain(Duration::from_secs(2));
        }
    }
}

#[test]
fn test_capped_pipeline_goes_on_when_the_client_sends_nothing_more() {
    // The connection stays open and silent: every reply must still come.
    for w in drivers() {
        for k in ["/i", "/t", "/n", "/s"] {
            let (server, addr) = serve(Mix::new(), w);
            let n = 16 * 9 + 5;
            let mut s = TcpStream::connect(addr).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let wire: String = (0..n).map(|i| get(&format!("{k}{i}"))).collect();
            s.write_all(wire.as_bytes()).unwrap();
            let mut got = Vec::new();
            let mut buf = [0u8; 65536];
            while got
                .windows(12)
                .filter(|w| w.starts_with(b"HTTP/1.1 2"))
                .count()
                < n
            {
                let r = s.read(&mut buf).expect("a reply is missing");
                assert!(r > 0);
                got.extend_from_slice(&buf[..r]);
            }
            server.drain(Duration::from_secs(2));
        }
    }
}

#[test]
fn test_ends_in_the_middle_of_a_pipeline() {
    for w in drivers() {
        for k in ["/i", "/t"] {
            // Before and after the 16-reply cap.
            for at in [3usize, 15, 16, 17, 40] {
                let before: String = (0..at).map(|i| get(&format!("{k}{i}"))).collect();
                let after: String = (0..50).map(|i| get(&format!("{k}late{i}"))).collect();
                let cases = [
                    ("close header", format!("GET {k}c HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n"), 200),
                    ("reply closes", get("/xi"), 200),
                    ("dropped", get("/drop"), 500),
                    ("early answer", "POST /bei HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n1\r\ny\r\n0\r\n\r\n".to_owned(), 200),
                    ("bad request", "GET / HTTP/1.1\r\nHost : a\r\n\r\n".to_owned(), 400),
                ];
                for (name, mid, status) in cases {
                    let svc = Mix::new();
                    let (server, addr) = serve(svc.clone(), w);
                    let got = split(
                        &talk(addr, format!("{before}{mid}{after}").into_bytes(), false),
                        &[],
                    );
                    assert_eq!(got.len(), at + 1, "{w:?} {k} {at} {name}");
                    assert_eq!(got[at].0, status, "{w:?} {k} {at} {name}");
                    assert!((0..at).all(|i| got[i].1 == format!("{k}{i}")));
                    assert!(
                        svc.calls.load(Ordering::Relaxed) <= at + 1,
                        "{name}: later requests were run"
                    );
                    server.drain(Duration::from_secs(2));
                }
            }
        }
    }
}

#[test]
fn test_head_and_204_keep_the_order() {
    for w in drivers() {
        for k in ["/i", "/t"] {
            let (server, addr) = serve(Mix::new(), w);
            let mut wire = String::new();
            let mut heads = Vec::new();
            for i in 0..600 {
                match i % 3 {
                    0 => {
                        heads.push(i);
                        wire += &format!("HEAD {k}{i} HTTP/1.1\r\nHost: a\r\n\r\n");
                    }
                    1 => wire += &get("/n"),
                    _ => wire += &get(&format!("{k}{i}")),
                }
            }
            let got = split(&talk(addr, wire.into_bytes(), true), &heads);
            assert_eq!(got.len(), 600);
            for (i, r) in got.iter().enumerate() {
                match i % 3 {
                    0 => assert_eq!(*r, (200, String::new())),
                    1 => assert_eq!(*r, (204, String::new())),
                    _ => assert_eq!(*r, (200, format!("{k}{i}"))),
                }
            }
            server.drain(Duration::from_secs(2));
        }
    }
}

#[test]
fn test_a_drain_in_the_middle_leaves_a_whole_prefix() {
    for w in drivers() {
        for k in ["/i", "/t", "/l"] {
            let svc = Mix::new();
            let (server, addr) = serve(svc.clone(), w);
            let go = Arc::new(AtomicBool::new(false));
            let t = {
                let go = Arc::clone(&go);
                std::thread::spawn(move || {
                    let wire: String = (0..20_000).map(|i| get(&format!("{k}{i}"))).collect();
                    go.store(true, Ordering::Release);
                    talk(addr, wire.into_bytes(), false)
                })
            };
            while svc.calls.load(Ordering::Relaxed) < 100 {
                std::thread::yield_now();
            }
            let report = server.drain(Duration::from_secs(5));
            let text = t.join().unwrap();
            // A reset may cut the tail on the client's side; what arrived
            // whole is in order.
            let mut n = 0;
            let mut rest = text.as_str();
            while let Some(end) = rest.find("\r\n\r\n") {
                let body = format!("{k}{n}");
                let tail = &rest[end + 4..];
                if tail.len() < body.len() {
                    break;
                }
                assert!(tail.starts_with(&body), "{w:?} {k}: reply {n}");
                rest = &tail[body.len()..];
                n += 1;
            }
            assert!(n > 0, "{w:?} {k}");
            println!(
                "drain {w:?} {k}: {n} replies of {} calls, {report:?}",
                svc.calls.load(Ordering::Relaxed)
            );
        }
    }
}

#[test]
fn test_many_connections_many_completers_lose_nothing() {
    // The blocking pool's soft cap is three quarters of it, and a client's
    // previous connection may still hold its seat when the next one opens:
    // 32 threads leave room for 12 clients without a busy refusal.
    for w in [Workers::reactor(2), Workers::blocking(32)] {
        let (server, addr) = serve(Mix::new(), w);
        let threads: Vec<_> = (0..12)
            .map(|c| {
                std::thread::spawn(move || {
                    for r in 0..15 {
                        let wire: String = (0..400)
                            .map(|i| {
                                get(&format!(
                                    "{}{c}-{r}-{i}",
                                    ["/t", "/i", "/l", "/t", "/t"][(i + c) % 5]
                                ))
                            })
                            .collect();
                        let got = split(&talk(addr, wire.into_bytes(), true), &[]);
                        assert_eq!(got.len(), 400);
                        for (i, g) in got.iter().enumerate() {
                            assert!(
                                g.0 == 200 && g.1.ends_with(&format!("{c}-{r}-{i}")),
                                "{g:?}"
                            );
                        }
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        server.drain(Duration::from_secs(2));
    }
}

/// A sized reply whose last call adds nothing: `ab`, then an empty last part,
/// from the call or through a token.
#[derive(Clone)]
struct EmptyLast(bool);

impl HttpService for EmptyLast {
    fn call(&self, req: &HttpRequest<'_>, _e: &Envelope, reply: &mut HttpReply) -> Outcome {
        if req.path() == "/after" {
            reply.text(200, "after");
            return Outcome::Done;
        }
        if reply.stream_sized(2).sent() == 0 {
            reply.stream_sized(2).send(b"ab");
            return Outcome::More;
        }
        if self.0 {
            finish(reply.defer(), true);
            return Outcome::Deferred;
        }
        Outcome::Done
    }
}

#[test]
fn test_a_request_behind_a_reply_with_an_empty_last_part_is_served() {
    for w in drivers() {
        for token in [false, true] {
            let (server, addr) = serve(EmptyLast(token), w);
            let mut s = TcpStream::connect(addr).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            s.write_all((get("/") + &get("/after")).as_bytes()).unwrap();
            let mut got = Vec::new();
            let mut buf = [0u8; 4096];
            while !got.ends_with(b"after") {
                let n = s.read(&mut buf).unwrap_or_else(|e| {
                    panic!("{w:?} token={token}: the second request was not served: {e}")
                });
                assert!(n > 0);
                got.extend_from_slice(&buf[..n]);
            }
            server.drain(Duration::from_secs(2));
        }
    }
}

/// Every job answers and closes.
struct JobCloses;
impl HttpService for JobCloses {
    const WORK: WorkClass = WorkClass::Io;
    fn call(&self, req: &HttpRequest<'_>, _e: &Envelope, reply: &mut HttpReply) -> Outcome {
        reply.text(200, req.path());
        Outcome::Close
    }
}

#[test]
fn test_a_job_that_closes_ends_the_pipeline() {
    for w in drivers() {
        let server = Server::builder()
            .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
            .workers(w)
            .dispatch(Offload::new(Here))
            .serve(JobCloses)
            .unwrap();
        let wire = get("/a") + &get("/b");
        let got = split(
            &talk(server.local_addr().unwrap(), wire.into_bytes(), false),
            &[],
        );
        assert_eq!(got, [(200, "/a".to_owned())]);
        server.drain(Duration::from_secs(2));
    }
}
