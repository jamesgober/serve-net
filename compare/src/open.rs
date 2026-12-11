//! Open-loop load: requests go out on a fixed schedule whatever the server
//! answers, so a slow or refusing server cannot slow the load down. For
//! latency at a fixed rate (NFR-5) and for the reactor under ten times its
//! capacity (NFR-6, P-6, P-7).
//!
//! A closed-loop generator sends the next request only once the last one is
//! answered, so it never offers more than the server serves, and a stall
//! hides the requests that would have queued behind it. Here each load
//! thread owns a share of the rate: request `k` is due at its slot whether
//! or not earlier ones were answered. It goes out on a connection of the
//! thread's with nothing outstanding when there is one, else on the next in
//! turn (pipelined), and its latency counts from its slot, not from when it
//! was written. The lag between a slot and the write is reported, so a run
//! where the generator fell behind is seen.
//!
//! `reactor-overload` runs serve-net's reactor with a service that answers
//! every request after a service time (2 ms) on a timer thread (a deferred
//! reply, as a service waiting on storage would) under a profile cap of 64
//! requests in flight, so the reactor can take `cap / service` requests a
//! second (`OPEN_CAP` and `OPEN_SERVICE_MS` change both). It
//! offers half of that (unloaded), then ten times that (overload), with every
//! refused client asking again at once, ignoring `Retry-After`.
//!
//! `reactor-admission` runs the same server under the cap's own rate: half,
//! 0.7, and 0.9 of it, where a cap that admits whenever the server as a whole
//! has room refuses nothing. With `one` the server admits through a single
//! counter all workers share instead of `InFlightCap`, the reference for how
//! often the cap is truly full at that rate.
//!
//! ```text
//! cargo run --release -- open 127.0.0.1:9000 20000 512 10 [load threads]   rate/s, connections, seconds
//! taskset -c 8-31 cargo run --release -- reactor-overload 0-7 [load threads]
//! taskset -c 8-31 cargo run --release -- reactor-admission 0-7 [load threads] [one]
//! ```

use std::collections::VecDeque;
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use mio::net::TcpStream;
use mio::{Events, Interest, Poll, Token};

use crate::{cpu_count, cpu_ticks, response_len, spread};

const GET: &[u8] = b"GET / HTTP/1.1\r\nHost: open\r\n\r\n";

/// The reactor-overload service time and the profile's in-flight cap.
/// The service time and the cap; `OPEN_SERVICE_MS` and `OPEN_CAP` change
/// them (the server, a child process, reads the same environment).
fn service() -> Duration {
    Duration::from_millis(env_or("OPEN_SERVICE_MS", 2))
}

fn cap() -> u32 {
    u32::try_from(env_or("OPEN_CAP", 64)).unwrap_or(u32::MAX)
}

fn env_or(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}
const CONNECTIONS: usize = 1_024;
const ROUNDS: usize = 3;
const WARM: Duration = Duration::from_secs(2);
const RUN: Duration = Duration::from_secs(10);
/// How long a run waits after its last slot for answers still outstanding.
const DRAIN: Duration = Duration::from_secs(5);
const PORT: u16 = 9_410;

/// Latency in nanoseconds, 32 linear steps per power of two, so a value is
/// read back within about 3% above itself.
pub struct Hist {
    counts: Vec<u64>,
    total: u64,
    max: u64,
}

const SUB: u32 = 5;

impl Hist {
    pub fn new() -> Self {
        Hist {
            counts: vec![0; 64 << SUB],
            total: 0,
            max: 0,
        }
    }

    fn index(ns: u64) -> usize {
        if ns < (1 << SUB) {
            return ns as usize;
        }
        let exp = 63 - ns.leading_zeros();
        let sub = (ns >> (exp - SUB)) as usize & ((1 << SUB) - 1);
        (((exp - SUB + 1) as usize) << SUB) | sub
    }

    /// The highest value bucket `i` holds.
    fn upper(i: usize) -> u64 {
        if i < (1 << SUB) {
            return i as u64;
        }
        let block = (i >> SUB) as u32;
        let sub = (i & ((1 << SUB) - 1)) as u64;
        ((33 + sub) << (block - 1)) - 1
    }

    pub fn record(&mut self, d: Duration) {
        let ns = u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        self.counts[Self::index(ns)] += 1;
        self.total += 1;
        self.max = self.max.max(ns);
    }

    pub fn merge(&mut self, other: &Hist) {
        for (a, b) in self.counts.iter_mut().zip(&other.counts) {
            *a += b;
        }
        self.total += other.total;
        self.max = self.max.max(other.max);
    }

    pub fn count(&self) -> u64 {
        self.total
    }

    pub fn quantile(&self, q: f64) -> Duration {
        if self.total == 0 {
            return Duration::ZERO;
        }
        let rank = ((q * self.total as f64).ceil() as u64).clamp(1, self.total);
        let mut seen = 0;
        for (i, c) in self.counts.iter().enumerate() {
            seen += c;
            if seen >= rank {
                return Duration::from_nanos(Self::upper(i).min(self.max));
            }
        }
        Duration::from_nanos(self.max)
    }
}

/// What one run saw. Only requests whose slot falls after the warm-up count.
pub struct Report {
    /// Requests due in the measured window.
    pub due: u64,
    /// Latency of `200` answers and of `503` refusals, from the slot.
    pub ok: Hist,
    pub busy: Hist,
    /// Any other status.
    pub other: u64,
    /// No answer: the connection closed or the drain ran out.
    pub lost: u64,
    /// Connections that could not be opened again.
    pub connect_errors: u64,
    /// From a slot to the write of its request.
    pub lag: Hist,
    pub window: Duration,
}

impl Report {
    fn new(window: Duration) -> Self {
        Report {
            due: 0,
            ok: Hist::new(),
            busy: Hist::new(),
            other: 0,
            lost: 0,
            connect_errors: 0,
            lag: Hist::new(),
            window,
        }
    }

    fn merge(&mut self, o: &Report) {
        self.due += o.due;
        self.ok.merge(&o.ok);
        self.busy.merge(&o.busy);
        self.other += o.other;
        self.lost += o.lost;
        self.connect_errors += o.connect_errors;
        self.lag.merge(&o.lag);
    }

    fn per_second(&self, n: u64) -> f64 {
        n as f64 / self.window.as_secs_f64()
    }
}

/// Offers `rate` requests a second over `conns` keep-alive connections for
/// `warm + run`, measuring the requests due in `run`.
pub fn generate(
    addr: SocketAddr,
    rate: f64,
    conns: usize,
    threads: usize,
    warm: Duration,
    run: Duration,
) -> Report {
    let threads = threads.min(conns).max(1);
    let start = Instant::now() + Duration::from_millis(200);
    let handles: Vec<_> = (0..threads)
        .map(|t| {
            let share = conns / threads + usize::from(t < conns % threads);
            let interval = threads as f64 / rate * 1e9;
            let offset = interval * t as f64 / threads as f64;
            std::thread::spawn(move || {
                drive(
                    addr,
                    share,
                    start,
                    offset,
                    interval,
                    start + warm,
                    start + warm + run,
                )
            })
        })
        .collect();
    let mut report = Report::new(run);
    for h in handles {
        report.merge(&h.join().expect("a load thread panicked"));
    }
    report
}

struct Conn {
    stream: Option<TcpStream>,
    out: Vec<u8>,
    sent: usize,
    inbuf: Vec<u8>,
    /// The slot of each request written or queued and not yet answered,
    /// oldest first (HTTP/1.1 answers in order).
    slots: VecDeque<Instant>,
}

fn connect(poll: &Poll, addr: SocketAddr, i: usize) -> std::io::Result<TcpStream> {
    let std = std::net::TcpStream::connect(addr)?;
    std.set_nodelay(true)?;
    std.set_nonblocking(true)?;
    let mut s = TcpStream::from_std(std);
    poll.registry()
        .register(&mut s, Token(i), Interest::READABLE | Interest::WRITABLE)?;
    Ok(s)
}

/// Writes what is queued; false when the connection failed.
fn flush(c: &mut Conn) -> bool {
    let Some(s) = c.stream.as_mut() else {
        return true;
    };
    while c.sent < c.out.len() {
        match s.write(&c.out[c.sent..]) {
            Ok(0) => return false,
            Ok(n) => c.sent += n,
            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(_) => return false,
        }
    }
    if c.sent == c.out.len() {
        c.out.clear();
        c.sent = 0;
    }
    true
}

/// Reads and counts every complete answer; false when the connection ended.
fn read(c: &mut Conn, buf: &mut [u8], from: Instant, report: &mut Report) -> bool {
    let mut open = true;
    if let Some(s) = c.stream.as_mut() {
        loop {
            match s.read(buf) {
                Ok(0) => {
                    open = false;
                    break;
                }
                Ok(n) => c.inbuf.extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => {
                    open = false;
                    break;
                }
            }
        }
    }
    let now = Instant::now();
    let mut at = 0;
    while let Some(len) = response_len(&c.inbuf[at..]) {
        let answer = &c.inbuf[at..at + len];
        let status = answer.get(9..12).unwrap_or(b"000");
        let close = answer
            .windows(17)
            .any(|w| w.eq_ignore_ascii_case(b"connection: close"));
        if let Some(slot) = c.slots.pop_front() {
            if slot >= from {
                match status {
                    b"200" => report.ok.record(now - slot),
                    b"503" => report.busy.record(now - slot),
                    _ => report.other += 1,
                }
            }
        }
        at += len;
        if close {
            open = false;
            break;
        }
    }
    c.inbuf.drain(..at);
    open
}

/// A connection that ended: what it still owed is lost, and it is opened
/// again for the requests still to come.
fn reopen(
    c: &mut Conn,
    poll: &Poll,
    addr: SocketAddr,
    i: usize,
    from: Instant,
    report: &mut Report,
) {
    report.lost += c.slots.iter().filter(|s| **s >= from).count() as u64;
    c.slots.clear();
    c.out.clear();
    c.sent = 0;
    c.inbuf.clear();
    if let Some(mut s) = c.stream.take() {
        let _ = poll.registry().deregister(&mut s);
    }
    match connect(poll, addr, i) {
        Ok(s) => c.stream = Some(s),
        Err(_) => report.connect_errors += 1,
    }
}

/// The connection for the next request: one with nothing outstanding among
/// the next few, else the next in turn.
fn pick(conns: &[Conn], cursor: &mut usize) -> usize {
    let n = conns.len();
    for step in 0..n.min(64) {
        let i = (*cursor + step) % n;
        if conns[i].stream.is_some() && conns[i].slots.is_empty() {
            *cursor = (i + 1) % n;
            return i;
        }
    }
    let i = *cursor;
    *cursor = (i + 1) % n;
    i
}

fn drive(
    addr: SocketAddr,
    n: usize,
    start: Instant,
    offset_ns: f64,
    interval_ns: f64,
    from: Instant,
    end: Instant,
) -> Report {
    let mut report = Report::new(end - from);
    let mut poll = Poll::new().expect("poll");
    let mut conns: Vec<Conn> = (0..n)
        .map(|i| Conn {
            stream: Some(connect(&poll, addr, i).expect("connect")),
            out: Vec::with_capacity(GET.len() * 4),
            sent: 0,
            inbuf: Vec::with_capacity(16 * 1024),
            slots: VecDeque::new(),
        })
        .collect();
    let mut events = Events::with_capacity(1_024);
    let mut buf = vec![0u8; 64 * 1024];
    let mut cursor = 0;
    let mut k: u64 = 0;
    let slot = |k: u64| start + Duration::from_nanos((offset_ns + k as f64 * interval_ns) as u64);
    let mut next = slot(0);
    loop {
        let now = Instant::now();
        let sending = next < end;
        while next < end && next <= now {
            let i = pick(&conns, &mut cursor);
            let c = &mut conns[i];
            c.out.extend_from_slice(GET);
            c.slots.push_back(next);
            if next >= from {
                report.due += 1;
                report.lag.record(now - next);
            }
            if !flush(c) {
                reopen(c, &poll, addr, i, from, &mut report);
            }
            k += 1;
            next = slot(k);
        }
        if !sending {
            let owed = conns.iter().any(|c| !c.slots.is_empty());
            if !owed {
                break;
            }
            if now >= end + DRAIN {
                for c in &conns {
                    report.lost += c.slots.iter().filter(|s| **s >= from).count() as u64;
                }
                break;
            }
        }
        let wait = if next < end {
            next.saturating_duration_since(Instant::now())
        } else {
            Duration::from_millis(10)
        };
        // epoll waits in whole milliseconds: closer than that, spin.
        let wait = if wait < Duration::from_millis(1) {
            Duration::ZERO
        } else {
            wait
        };
        poll.poll(&mut events, Some(wait)).expect("poll");
        for ev in &events {
            let i = ev.token().0;
            let c = &mut conns[i];
            let mut ok = true;
            if ev.is_writable() {
                ok = flush(c);
            }
            if ok && (ev.is_readable() || ev.is_read_closed()) {
                ok = read(c, &mut buf, from, &mut report);
            }
            if !ok {
                reopen(c, &poll, addr, i, from, &mut report);
            }
        }
    }
    report
}

/// Answers after `service`, on one timer thread, through each request's
/// reply token.
struct Timer {
    queue: Mutex<VecDeque<(Instant, serve_net::ReplyToken)>>,
    ready: Condvar,
    service: Duration,
}

impl Timer {
    fn add(&self, token: serve_net::ReplyToken) {
        let mut q = self.queue.lock().unwrap();
        // Read under the lock, so the queue stays in due order.
        q.push_back((Instant::now() + self.service, token));
        if q.len() == 1 {
            self.ready.notify_one();
        }
    }

    fn run(&self) {
        let mut due = Vec::new();
        loop {
            {
                let mut q = self.queue.lock().unwrap();
                loop {
                    let now = Instant::now();
                    match q.front() {
                        None => q = self.ready.wait(q).unwrap(),
                        Some((at, _)) if *at > now => {
                            let wait = *at - now;
                            q = self.ready.wait_timeout(q, wait).unwrap().0;
                        }
                        Some(_) => break,
                    }
                }
                let now = Instant::now();
                while q.front().is_some_and(|(at, _)| *at <= now) {
                    due.push(q.pop_front().unwrap().1);
                }
            }
            for mut token in due.drain(..) {
                token.reply().text(200, "hello world");
                let _ = token.complete();
            }
        }
    }
}

#[derive(Clone)]
struct Deferred(Arc<Timer>);

impl serve_net::HttpService for Deferred {
    fn call(
        &self,
        _req: &serve_net::HttpRequest<'_>,
        _env: &serve_net::Envelope,
        reply: &mut serve_net::HttpReply,
    ) -> serve_net::Outcome {
        self.0.add(reply.defer());
        serve_net::Outcome::Deferred
    }
}

/// One counter every worker shares, at most the cap: admits whenever the
/// server as a whole has room. The reference `InFlightCap` is measured against.
struct OneCounter(AtomicU32, u32);

impl serve_net::Admit for OneCounter {
    fn admit(
        &self,
        _worker: serve_net::WorkerId,
        _env: &serve_net::Envelope,
    ) -> Result<serve_net::Admitted, serve_net::Shed> {
        let mut c = self.0.load(Ordering::Relaxed);
        loop {
            if c >= self.1 {
                return Err(serve_net::Shed {
                    retry_after: Some(Duration::from_secs(1)),
                    close: false,
                });
            }
            match self
                .0
                .compare_exchange_weak(c, c + 1, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => return Ok(serve_net::Admitted { token: 0 }),
                Err(actual) => c = actual,
            }
        }
    }

    fn release(
        &self,
        _worker: serve_net::WorkerId,
        _env: &serve_net::Envelope,
        _admitted: serve_net::Admitted,
    ) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// `open-server ADDR WORKERS [one]`: the reactor, the cap's requests in
/// flight, each answered after the service time; `one` admits through
/// [`OneCounter`].
pub fn server(addr: SocketAddr, workers: u16, one: bool) {
    use serve_net::{Budget, KeepAlive, ListenerSpec, Profile, ProfileId, Server, Workers};
    let timer = Arc::new(Timer {
        queue: Mutex::new(VecDeque::new()),
        ready: Condvar::new(),
        service: service(),
    });
    let t = Arc::clone(&timer);
    std::thread::spawn(move || t.run());
    let builder = Server::builder()
        .listener(ListenerSpec::tcp("open", addr.to_string()))
        .workers(Workers::reactor(workers))
        .keep_alive(KeepAlive::new().max_requests(u32::MAX))
        .limits(serve_net::Limits::new().max_connections(4_000))
        .transport_limits(
            serve_net::net_io::Limits::builder()
                .max_per_source(4_000, serve_net::net_io::PrefixPolicy::DEFAULT)
                .build()
                .expect("transport limits"),
        );
    let running = if one {
        builder
            .admit(OneCounter(AtomicU32::new(0), cap()))
            .serve(Deferred(timer))
    } else {
        builder
            .profile(Profile::new(ProfileId(0)).budget(Budget::new().max_in_flight(cap())))
            .serve(Deferred(timer))
    }
    .expect("open server");
    running.wait();
}

fn start(cpus: Option<&str>, one: bool) -> (Child, SocketAddr) {
    let exe = std::env::current_exe().expect("own path");
    let addr: SocketAddr = format!("127.0.0.1:{PORT}").parse().unwrap();
    let workers = cpus.map_or(0, cpu_count).to_string();
    let mut cmd = match cpus {
        Some(list) => {
            let mut c = Command::new("taskset");
            c.arg("-c").arg(list).arg(&exe);
            c
        }
        None => Command::new(&exe),
    };
    cmd.args(["open-server", &addr.to_string(), &workers]);
    if one {
        cmd.arg("one");
    }
    let child = cmd.stdout(Stdio::null()).spawn().expect("start the server");
    let began = Instant::now();
    while std::net::TcpStream::connect(addr).is_err() {
        assert!(
            began.elapsed() < Duration::from_secs(10),
            "the server did not start"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    (child, addr)
}

fn us(d: Duration) -> f64 {
    d.as_secs_f64() * 1e6
}

/// The server's user CPU time so far, in clock ticks (Linux): serve-net's
/// own work and the service's, without the kernel's.
fn user_ticks(pid: u32) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rest = stat.rsplit_once(')')?.1;
    rest.split_whitespace().nth(11)?.parse().ok()
}

/// One phase at `rate`, with the server's CPU seconds, all and user only,
/// over the measured window.
fn phase(pid: u32, addr: SocketAddr, rate: f64, threads: usize) -> (Report, f64, f64) {
    let load = std::thread::spawn(move || generate(addr, rate, CONNECTIONS, threads, WARM, RUN));
    std::thread::sleep(Duration::from_millis(200) + WARM);
    let before = (cpu_ticks(pid), user_ticks(pid));
    std::thread::sleep(RUN);
    let after = (cpu_ticks(pid), user_ticks(pid));
    let report = load.join().expect("the generator panicked");
    // 100 ticks per second on Linux.
    let secs = |a: Option<u64>, b: Option<u64>| match (a, b) {
        (Some(a), Some(b)) => b.saturating_sub(a) as f64 / 100.0,
        _ => f64::NAN,
    };
    (report, secs(before.0, after.0), secs(before.1, after.1))
}

fn row(name: &str, rate: f64, r: &Report, cpu: f64) {
    println!(
        "| {name} | {:.0} | {:.0} | {:.0} | {:.0} / {:.0} / {:.0} | {:.0} | {} | {:.0} / {:.0} | {:.2} |",
        rate,
        r.per_second(r.ok.count()),
        r.per_second(r.busy.count()),
        us(r.ok.quantile(0.5)),
        us(r.ok.quantile(0.99)),
        us(r.ok.quantile(0.999)),
        us(r.busy.quantile(0.99)),
        r.other + r.lost + r.connect_errors,
        us(r.lag.quantile(0.99)),
        us(r.lag.quantile(1.0)),
        cpu / RUN.as_secs_f64(),
    );
}

/// `reactor-overload [server cpus] [load threads]`.
pub fn run(cpus: Option<&str>, threads: usize) {
    let (cap, service) = (cap(), service());
    let capacity = f64::from(cap) / service.as_secs_f64();
    let (mut child, addr) = start(cpus, false);
    println!(
        "server CPUs: {}; load threads: {threads}; {CONNECTIONS} connections; cap {cap} in flight, \
         service {} ms, so {capacity:.0} requests/s; {ROUNDS} rounds of {} s after {} s warm-up\n",
        cpus.unwrap_or("unpinned"),
        service.as_millis(),
        RUN.as_secs(),
        WARM.as_secs()
    );
    println!(
        "| Phase | Offered/s | 200/s | 503/s | 200 p50 / p99 / p99.9 us | 503 p99 us | Other, lost | Lag p99 / max us | Server CPUs |"
    );
    println!("|---|---|---|---|---|---|---|---|---|");
    let mut ratios = Vec::new();
    let mut refusal = Vec::new();
    let mut per_answer = Vec::new();
    let mut refusal_user = Vec::new();
    for _ in 0..ROUNDS {
        let calm_rate = capacity / 2.0;
        let (calm, calm_cpu, calm_user) = phase(child.id(), addr, calm_rate, threads);
        row("unloaded", calm_rate, &calm, calm_cpu);
        let over_rate = capacity * 10.0;
        let (over, over_cpu, over_user) = phase(child.id(), addr, over_rate, threads);
        row("10x", over_rate, &over, over_cpu);
        ratios.push(over.ok.quantile(0.99).as_secs_f64() / calm.ok.quantile(0.99).as_secs_f64());
        // CPU an admitted request cost when unloaded, taken off the overload
        // phase's CPU; the rest is the refusals'.
        let per_admitted = calm_cpu / calm.ok.count().max(1) as f64;
        let refusals = over.busy.count().max(1) as f64;
        refusal.push((over_cpu - per_admitted * over.ok.count() as f64) / refusals * 1e6);
        per_answer.push(over_cpu / (over.ok.count() + over.busy.count()).max(1) as f64 * 1e6);
        let per_admitted_user = calm_user / calm.ok.count().max(1) as f64;
        refusal_user
            .push((over_user - per_admitted_user * over.ok.count() as f64) / refusals * 1e6);
    }
    println!();
    println!(
        "admitted p99 at 10x over unloaded (P-7, at most 2): {}",
        spread_f(&mut ratios, 2)
    );
    println!(
        "server CPU per refusal, us (P-6, at most 2): {}",
        spread_f(&mut refusal, 2)
    );
    println!(
        "of which user (serve-net, not the kernel), us: {}",
        spread_f(&mut refusal_user, 2)
    );
    println!(
        "server CPU per answer of either kind at 10x, us: {}",
        spread_f(&mut per_answer, 2)
    );
    let _ = child.kill();
    let _ = child.wait();
}

/// `reactor-admission [server cpus] [load threads] [one]`: refusals under
/// the cap's own rate.
pub fn admission(cpus: Option<&str>, threads: usize, one: bool) {
    const LOADS: [f64; 3] = [0.5, 0.7, 0.9];
    let (cap, service) = (cap(), service());
    let capacity = f64::from(cap) / service.as_secs_f64();
    let (mut child, addr) = start(cpus, one);
    println!(
        "server CPUs: {}; load threads: {threads}; {CONNECTIONS} connections; cap {cap} in flight \
         ({}), service {} ms, so {capacity:.0} requests/s; {ROUNDS} rounds of {} s after {} s warm-up\n",
        cpus.unwrap_or("unpinned"),
        if one {
            "one shared counter"
        } else {
            "InFlightCap"
        },
        service.as_millis(),
        RUN.as_secs(),
        WARM.as_secs()
    );
    println!(
        "| Phase | Offered/s | 200/s | 503/s | 200 p50 / p99 / p99.9 us | 503 p99 us | Other, lost | Lag p99 / max us | Server CPUs |"
    );
    println!("|---|---|---|---|---|---|---|---|---|");
    let mut refused: Vec<Vec<f64>> = vec![Vec::new(); LOADS.len()];
    let mut per_answer: Vec<Vec<f64>> = vec![Vec::new(); LOADS.len()];
    for _ in 0..ROUNDS {
        for (i, load) in LOADS.iter().enumerate() {
            let rate = capacity * load;
            let (r, cpu, _) = phase(child.id(), addr, rate, threads);
            row(&format!("{load}x"), rate, &r, cpu);
            let answered = (r.ok.count() + r.busy.count()).max(1) as f64;
            refused[i].push(r.busy.count() as f64 / answered * 100.0);
            per_answer[i].push(cpu / answered * 1e6);
        }
    }
    println!();
    for (i, load) in LOADS.iter().enumerate() {
        println!(
            "{load}x: refused, % of requests: {}; server CPU per answer, us: {}",
            spread_f(&mut refused[i], 3),
            spread_f(&mut per_answer[i], 2)
        );
    }
    let _ = child.kill();
    let _ = child.wait();
}

fn spread_f(v: &mut [f64], places: usize) -> String {
    if places == 0 {
        return spread(v);
    }
    v.sort_by(f64::total_cmp);
    format!(
        "{:.p$} ({:.p$} to {:.p$})",
        v[v.len() / 2],
        v[0],
        v[v.len() - 1],
        p = places
    )
}

/// `open ADDR RATE CONNECTIONS SECONDS [load threads]`.
pub fn once(addr: SocketAddr, rate: f64, conns: usize, secs: u64, threads: usize) {
    let r = generate(addr, rate, conns, threads, WARM, Duration::from_secs(secs));
    println!(
        "offered {rate:.0}/s: 200 {:.0}/s (p50 {:.0} us, p99 {:.0} us, p99.9 {:.0} us), 503 {:.0}/s, \
         other {}, lost {}, connect errors {}; lag p99 {:.0} us, max {:.0} us",
        r.per_second(r.ok.count()),
        us(r.ok.quantile(0.5)),
        us(r.ok.quantile(0.99)),
        us(r.ok.quantile(0.999)),
        r.per_second(r.busy.count()),
        r.other,
        r.lost,
        r.connect_errors,
        us(r.lag.quantile(0.99)),
        us(r.lag.quantile(1.0)),
    );
}

#[cfg(test)]
mod tests {
    use super::Hist;
    use std::time::Duration;

    #[test]
    fn test_hist_reads_back_within_its_step() {
        for ns in [
            0u64,
            1,
            31,
            32,
            33,
            63,
            64,
            100,
            1_000,
            123_456,
            2_000_000,
            10_000_000_000,
        ] {
            let mut h = Hist::new();
            h.record(Duration::from_nanos(ns));
            let back = h.quantile(0.5).as_nanos() as u64;
            assert!(
                back >= ns && back <= ns + ns / 16 + 1,
                "{ns} read back as {back}"
            );
        }
    }

    #[test]
    fn test_hist_quantiles_order() {
        let mut h = Hist::new();
        for us in 1..=1_000u64 {
            h.record(Duration::from_micros(us));
        }
        let p50 = h.quantile(0.5).as_micros();
        let p99 = h.quantile(0.99).as_micros();
        assert!((500..=520).contains(&p50), "{p50}");
        assert!((990..=1_000).contains(&p99), "{p99}");
        assert_eq!(h.quantile(1.0).as_micros(), 1_000);
    }
}
