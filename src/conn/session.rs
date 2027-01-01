//! The connection machine as a net-io session.
//!
//! A thin translation: net-io's worker calls the session, the session calls
//! [`Conn`] with an [`Io`] over net-io's `SessionContext`, and maps the
//! returned step back. Soft connection caps are taken in the factory, so the
//! busy refusal is written by the session before anything is read (D-013).

use std::sync::{Arc, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use net_io::{
    CloseReason, Completer, ConnectionInfo, Input, PostError, RefusalCause, SessionContext,
    TimeoutKind,
};

pub(crate) use super::seat::Cap;
use super::seat::{Early, Quiet, Seat, SeatGuard};
use super::{Conn, Io, Phase, Shared, Step, Tables, Timeout};
use crate::client::{ClientInfo, IngressKind, Scheme};
use crate::config::{EngineChoice, ProxyKind};
use crate::engine::{Family, Service};
use crate::error::EndReason;
use crate::hooks::{Hooks, JobService, Observer};
use crate::net::{ConnectionId, WorkerId};
use crate::reply::{PostFail, Waker};
use crate::snapshot::SnapshotReader;
use crate::stats::Count;

/// A worker's completion queue as the machine's waker.
struct CompleterWaker(Completer);

impl Waker for CompleterWaker {
    fn post(&self, connection: ConnectionId, token: u32, value: u64) -> Result<(), PostFail> {
        self.0.post(connection, token, value).map_err(|e| match e {
            PostError::Full => PostFail::Full,
            _ => PostFail::Stopped,
        })
    }
}

/// The runtime state every session of one server shares, independent of the
/// service and hook types.
pub(crate) struct Runtime {
    pub(crate) global: Arc<Cap>,
    /// Connections whose close began after a full answer and whose seats are
    /// back already, up to its bound (D-178).
    pub(crate) closing: Arc<Cap>,
    /// One waker per worker, made on first use (no allocation per connection).
    wakers: Box<[OnceLock<Arc<dyn Waker>>]>,
    /// The blocking driver runs the server (see [`ServeSession::rearm`]).
    blocking: bool,
    /// Connections that have not sent a full head yet, for shedding (D-131).
    pub(crate) quiet: Quiet,
    /// net-io's clock, when the server was given one.
    clock: Option<Arc<dyn net_io::Clock>>,
}

impl Runtime {
    pub(crate) fn new(
        global: Option<u32>,
        closing: u32,
        workers: u16,
        blocking: bool,
        clock: Option<Arc<dyn net_io::Clock>>,
    ) -> Runtime {
        Runtime {
            global: Cap::new(global),
            closing: Cap::new(Some(closing)),
            wakers: (0..workers.max(1)).map(|_| OnceLock::new()).collect(),
            blocking,
            quiet: Quiet::new(workers),
            clock,
        }
    }

    /// The time on net-io's clock.
    fn now(&self) -> Instant {
        self.clock.as_ref().map_or_else(Instant::now, |c| c.now())
    }
}

/// [`Io`] over net-io's session context.
struct NetIo<'a, 'b> {
    cx: &'a mut SessionContext<'b>,
    rt: &'a Runtime,
    /// An exchange deadline held back until the output is sent (D-126).
    held: &'a mut Option<Instant>,
}

impl Io for NetIo<'_, '_> {
    fn now(&self) -> Instant {
        self.cx.now()
    }
    fn set_exchange_deadline(&mut self, at: Option<Instant>) {
        // net-io checks the exchange deadline in its write wait too, and a
        // deadline that passes there closes the connection abortively
        // without calling the session. A deadline meant for the next wait
        // for input (the idle trim, the next request, a ping) would cut a
        // reply the client is still taking: it waits until the output is
        // sent. The write is bounded meanwhile by `write_stall` and the
        // minimum outbound rate (D-126).
        if at.is_some() && !self.cx.output().is_empty() {
            *self.held = at;
            self.cx.set_exchange_deadline(None);
        } else {
            *self.held = None;
            self.cx.set_exchange_deadline(at);
        }
    }
    fn bound_write(&mut self, at: Instant) {
        *self.held = None;
        self.cx.set_exchange_deadline(Some(at));
    }
    fn set_phase(&mut self, phase: Phase) {
        self.cx.set_phase(match phase {
            Phase::Idle => net_io::Phase::Idle,
            Phase::Receiving => net_io::Phase::Receiving,
            Phase::Sending => net_io::Phase::Sending,
        });
    }
    fn set_idle_timeout(&mut self, timeout: Option<Duration>) {
        self.cx.set_idle_timeout(timeout);
    }
    fn begin_reply(&mut self) {
        self.cx.output().begin_response();
    }
    fn push(&mut self, bytes: &[u8]) -> usize {
        self.cx.output().push_partial(bytes)
    }
    fn draining(&self) -> bool {
        self.cx.draining()
    }
    fn pressure(&self) -> f32 {
        self.cx.pressure()
    }
    fn worker(&self) -> WorkerId {
        self.cx.worker()
    }
    fn waker(&self) -> Arc<dyn Waker> {
        // Taking the completer is also what tells net-io this connection
        // waits for posts while it reads (the blocking driver on Linux only
        // polls for them then), so it is taken for every connection that
        // asks, even when the worker's waker was made already (D-115).
        let completer = self.cx.completer();
        let made = || Arc::new(CompleterWaker(completer)) as Arc<dyn Waker>;
        match self.rt.wakers.get(usize::from(self.cx.worker().get())) {
            Some(cell) => Arc::clone(cell.get_or_init(made)),
            None => made(),
        }
    }
}

fn step(s: Step) -> net_io::Step {
    match s {
        Step::Read => net_io::Step::Read,
        Step::Write => net_io::Step::Write,
        Step::Yield => net_io::Step::Yield,
        Step::Park { until } => net_io::Step::Park { until: Some(until) },
        Step::Close => net_io::Step::Close,
        Step::Abort => net_io::Step::Abort,
    }
}

/// The machine counts a reply as handed over once `push` took it, but net-io
/// sends queued output only on `Write` (and `Close`). So a `Read` or `Park`
/// with output queued becomes `Write`, and the step resumes after the flush
/// (D-045).
fn handed(s: Step, cx: &mut SessionContext<'_>, resume: &mut Option<Step>) -> net_io::Step {
    match s {
        Step::Read | Step::Park { .. } if !cx.output().is_empty() => {
            *resume = Some(s);
            net_io::Step::Write
        }
        other => step(other),
    }
}

/// One connection under net-io.
pub(crate) struct ServeSession<F: Family, S: Service<F>, H: Hooks> {
    /// Boxed: net-io keeps sessions inline in a slot vector that grows by
    /// doubling, so every byte here costs up to twice over on an idle
    /// connection; the box is one allocation at accept and none per request.
    conn: Box<Conn<F, S, H>>,
    rt: Arc<Runtime>,
    worker: WorkerId,
    over_cap: bool,
    /// The step a flush forced by [`handed`] interrupted.
    resume: Option<Step>,
    /// A park of no length after a write on an upgraded connection under
    /// the blocking driver is out (D-115): its timeout goes on with
    /// `on_writable`.
    rearm: bool,
    /// The exchange deadline [`NetIo`] held back while output was queued;
    /// set once net-io sent it (D-126).
    held: Option<Instant>,
    /// Given back in `on_close`, before the end is reported, so an observer
    /// that saw the end never meets a cap still counting this connection.
    seat: Option<SeatGuard>,
    /// The close reason serve-net's timeout table gave a timeout that closed
    /// the connection directly; `on_close` checks net-io gave the same, since
    /// net-io's own table (`CloseReason::for_timeout`) is crate-private.
    #[cfg(debug_assertions)]
    timeout_close: Option<CloseReason>,
}

impl<F: Family, S: Service<F>, H: Hooks> ServeSession<F, S, H> {
    /// The step after a write on an upgraded connection. Under the blocking
    /// driver net-io 0.7 can lose a post while it waits for the socket to
    /// take a write: the wait consumes the wake, the post stays queued, and
    /// no later post wakes the worker until one is taken. A park of no
    /// length takes it (and clears what holds the later ones back) before
    /// the worker waits for input again, so a `WsSender` push never waits
    /// for the next ping. A post it finds comes in as `on_wake`; none, as
    /// the park's timeout, which goes on as this write's `on_writable` did.
    /// A close after a full answer gives the seats back as it begins, once
    /// every byte is with the kernel (D-178): with output still queued it
    /// flushes first and closes from `on_writable`, so a slow reader keeps
    /// its seats while it reads. What is left is the FIN and the linger,
    /// which hold a place in the closing allowance instead; when that is
    /// full, the seats stay until `on_close`.
    fn closing(&mut self, s: net_io::Step, cx: &mut SessionContext<'_>) -> net_io::Step {
        if s != net_io::Step::Close || self.over_cap || !self.conn.answered_close() {
            return s;
        }
        if !cx.output().is_empty() {
            self.resume = Some(Step::Close);
            return net_io::Step::Write;
        }
        if let Some(seat) = &self.seat {
            if seat.0.close_early() == Early::Full {
                self.conn.count_kept_seats(cx.worker().get());
            }
        }
        s
    }

    fn rearm(&mut self, s: net_io::Step, now: Instant) -> net_io::Step {
        if self.rt.blocking && s == net_io::Step::Read && self.conn.is_upgraded() {
            self.rearm = true;
            return net_io::Step::Park { until: Some(now) };
        }
        s
    }
}

impl<F: Family, S: Service<F> + 'static, H: Hooks> net_io::Session for ServeSession<F, S, H> {
    fn on_open(&mut self, cx: &mut SessionContext<'_>) -> net_io::Step {
        let mut io = NetIo {
            cx: &mut *cx,
            rt: &self.rt,
            held: &mut self.held,
        };
        let s = self.conn.on_open(&mut io, self.over_cap);
        let s = handed(s, cx, &mut self.resume);
        self.closing(s, cx)
    }

    fn on_data(&mut self, cx: &mut SessionContext<'_>, input: &mut Input) -> net_io::Step {
        let mut io = NetIo {
            cx: &mut *cx,
            rt: &self.rt,
            held: &mut self.held,
        };
        let (n, s) = self.conn.on_data(&mut io, input.bytes());
        input.consume(n);
        let s = handed(s, cx, &mut self.resume);
        self.closing(s, cx)
    }

    fn on_writable(&mut self, cx: &mut SessionContext<'_>) -> net_io::Step {
        // The output is sent: a deadline held back for it runs from here.
        if let Some(at) = self.held.take() {
            cx.set_exchange_deadline(Some(at));
        }
        // A parked reply keeps waiting, a refusal closes; any other interrupted
        // step continues with what the machine does after a write (pipelined
        // input already in the engine).
        if let Some(s @ (Step::Park { .. } | Step::Close)) = self.resume.take() {
            let s = step(s);
            return self.closing(s, cx);
        }
        let mut io = NetIo {
            cx: &mut *cx,
            rt: &self.rt,
            held: &mut self.held,
        };
        let s = self.conn.on_writable(&mut io);
        let s = handed(s, cx, &mut self.resume);
        let s = self.closing(s, cx);
        let now = cx.now();
        self.rearm(s, now)
    }

    fn on_wake(&mut self, cx: &mut SessionContext<'_>, token: u32, value: u64) -> net_io::Step {
        self.rearm = false;
        let mut io = NetIo {
            cx: &mut *cx,
            rt: &self.rt,
            held: &mut self.held,
        };
        let s = self.conn.on_wake(&mut io, token, value);
        let s = handed(s, cx, &mut self.resume);
        self.closing(s, cx)
    }

    fn on_drain(&mut self, cx: &mut SessionContext<'_>) -> net_io::Step {
        let mut io = NetIo {
            cx: &mut *cx,
            rt: &self.rt,
            held: &mut self.held,
        };
        let s = self.conn.on_drain(&mut io);
        handed(s, cx, &mut self.resume)
    }

    fn on_timeout(&mut self, cx: &mut SessionContext<'_>, which: TimeoutKind) -> net_io::Step {
        if core::mem::take(&mut self.rearm) && which == TimeoutKind::Park {
            // The park after a write found no post: on as after the write,
            // once (a read follows unless more output waits).
            let mut io = NetIo {
                cx: &mut *cx,
                rt: &self.rt,
                held: &mut self.held,
            };
            let s = self.conn.on_writable(&mut io);
            let s = handed(s, cx, &mut self.resume);
            return self.closing(s, cx);
        }
        let which = match which {
            TimeoutKind::Exchange => Timeout::Exchange,
            TimeoutKind::Park => Timeout::Park,
            TimeoutKind::Handshake => Timeout::Transport(CloseReason::HandshakeTimeout),
            TimeoutKind::Idle => Timeout::Transport(CloseReason::Idle),
            TimeoutKind::Write => Timeout::Transport(CloseReason::WriteTimeout),
            TimeoutKind::Drain => Timeout::Transport(CloseReason::DrainDeadline),
            _ => Timeout::Transport(CloseReason::ReadTimeout),
        };
        let mut io = NetIo {
            cx: &mut *cx,
            rt: &self.rt,
            held: &mut self.held,
        };
        let s = self.conn.on_timeout(&mut io, which);
        // net-io turns a `Close` from here into an immediate close, so a
        // refusal the machine just wrote goes out first (D-064).
        if s == Step::Close && !cx.output().is_empty() {
            self.resume = Some(Step::Close);
            return net_io::Step::Write;
        }
        let out = handed(s, cx, &mut self.resume);
        #[cfg(debug_assertions)]
        if let (Timeout::Transport(r), net_io::Step::Close | net_io::Step::Abort) = (which, &out) {
            self.timeout_close = Some(r);
        }
        out
    }

    fn on_peer_closed(&mut self, cx: &mut SessionContext<'_>) -> net_io::Step {
        let mut io = NetIo {
            cx: &mut *cx,
            rt: &self.rt,
            held: &mut self.held,
        };
        let s = self.conn.on_peer_closed(&mut io);
        let s = handed(s, cx, &mut self.resume);
        self.closing(s, cx)
    }

    fn on_peer_closed_while_parked(&mut self, _cx: &mut SessionContext<'_>) -> net_io::ParkedFin {
        // A FIN says the peer sends nothing more, not that it left: a client
        // may close only its sending side and wait for its answer. The park
        // goes on and the reply is written when it comes; the next read gets
        // the bytes sent before the FIN, then the end of stream. A reset is
        // not reported here: net-io closes with `PeerReset`, and `on_close`
        // cancels the reply (D-173, D-175).
        net_io::ParkedFin::KeepParking
    }

    fn on_denied(&mut self, code: u16, output: &mut net_io::Output) {
        let refusal = self.conn.on_denied(code, self.worker);
        // net-io sends this once, bounded by its refusal limit; what does not
        // fit is dropped, and the connection closes either way.
        let _ = output.push_partial(refusal);
    }

    fn on_close(&mut self, _info: &ConnectionInfo, reason: CloseReason) {
        #[cfg(debug_assertions)]
        if let Some(ours) = self.timeout_close.take() {
            if ours != reason {
                eprintln!(
                    "serve-net: timeout closed as {reason:?}, serve-net's table says {ours:?}"
                );
            }
            assert_eq!(
                ours, reason,
                "serve-net's timeout table differs from net-io's"
            );
        }
        if self.seat.take().is_some_and(|s| s.0.release()) {
            self.conn.shed_silent();
        }
        self.conn.on_close(reason);
    }
}

/// Makes one [`ServeSession`] per connection net-io admits.
pub(crate) struct Factory<F: Family, S: Service<F>, H: Hooks> {
    pub(crate) shared: Arc<Shared<F, S, H>>,
    pub(crate) rt: Arc<Runtime>,
    /// One cached view of the tables per worker: an accept reads one
    /// atomic when nothing changed, instead of taking the snapshot's lock.
    pub(crate) readers: Box<[TableReader]>,
}

/// A worker's view of the tables. Only that worker locks it, so the lock is
/// never contended; padded so workers do not share a cache line.
#[repr(align(64))]
pub(crate) struct TableReader(pub(crate) crate::sync::Mutex<SnapshotReader<Tables>>);

impl<F: Family, S: Service<F> + 'static, H: Hooks> net_io::SessionFactory for Factory<F, S, H> {
    type Session = ServeSession<F, S, H>;

    fn open(&self, info: &ConnectionInfo) -> Result<Self::Session, RefusalCause> {
        self.session(info)
    }
}

impl<F: Family, S: Service<F> + 'static, H: Hooks> Factory<F, S, H> {
    fn session(&self, info: &ConnectionInfo) -> Result<ServeSession<F, S, H>, RefusalCause> {
        let listener = info.listener.map_or(0, |l| usize::from(l.get()));
        let (tables, version) = match self.readers.get(usize::from(info.worker.get())) {
            Some(reader) => {
                let mut reader = reader.0.lock().unwrap_or_else(PoisonError::into_inner);
                let (tables, version) = reader.current(&self.shared.tables);
                (Arc::clone(tables), version)
            }
            None => (self.shared.tables.load(), self.shared.tables.version()),
        };
        let Some(runtime) = tables.listeners.get(listener).and_then(Option::as_ref) else {
            return Err(RefusalCause::Session);
        };
        let mut client = match &runtime.unix {
            Some(unix) => {
                // Checked before any byte is read; a peer that fails is closed.
                if !unix.admits(info.peer_credentials) {
                    return Err(RefusalCause::Credentials);
                }
                ClientInfo::unix(info.peer_credentials)
            }
            None => match info.client_addr() {
                Some(peer) => ClientInfo::direct(peer, info.tls.is_some()),
                None => return Err(RefusalCause::Session),
            },
        };
        let proxy_protocol = runtime
            .proxy
            .as_ref()
            .filter(|p| matches!(p.kind, ProxyKind::ProxyProtocol(_)));
        if let Some(p) = proxy_protocol {
            // net-io read the header from a trusted peer before calling this.
            client = match info.real_peer {
                Some(real) => {
                    client.behind_proxy(Some(real.ip()), real.port(), 1, IngressKind::ProxyProtocol)
                }
                // LOCAL: the proxy itself, for example its health check.
                None => client.with_proxy_local(true),
            };
            let tls = p.trust_scheme
                && info
                    .proxy
                    .as_ref()
                    // PP2_CLIENT_SSL: a proxy may send the SSL TLV on every
                    // connection and set the bit only for TLS clients.
                    .is_some_and(|f| f.ssl_client().is_some_and(|c| c & 0x01 != 0));
            client = client.with_scheme(if tls {
                Scheme::Https
            } else {
                runtime.declared_scheme
            });
        }
        // net-io opens the session after the TLS handshake, so the ALPN
        // result is known: a protocol with no engine closes the connection
        // before any byte reaches one.
        let engine = tables
            .profiles
            .compiled(runtime.profile)
            .map_or(EngineChoice::Http1, |c| c.profile.engine);
        let alpn = info.tls.as_ref().and_then(|t| t.alpn());
        if !engine.admits(alpn) {
            self.shared
                .observer
                .connection_ended(info.id, EndReason::NoEngine, 0);
            return Err(RefusalCause::Session);
        }
        let profile = usize::from(runtime.profile.0);
        let profile_cap = tables.profile_caps.get(profile);
        let dedicated = tables.dedicated.get(profile).and_then(Option::as_ref);
        let grace = tables.profiles.compiled(runtime.profile).map_or_else(
            || crate::config::Limits::new().silent_grace,
            |c| c.limits.silent_grace,
        );
        let (seat, over) = Seat::take(
            &self.rt.global,
            dedicated,
            &runtime.cap,
            profile_cap,
            Some(&self.rt.closing),
            info.id,
            info.accepted_at,
            grace,
        );
        // A full cap first makes room by shedding a connection that has
        // not spoken (D-131); only when there is none is this one refused.
        let over_cap = over.any() && !self.rt.quiet.shed_for(&seat, over, self.rt.now());
        if over_cap {
            seat.settle();
            self.shared
                .observer
                .capacity_refused(&runtime.name, runtime.profile);
        } else {
            if over.any() {
                self.shared
                    .counters
                    .count(info.worker.get(), Count::ShedSilent);
            }
            self.rt.quiet.register(info.worker.get(), &seat);
        }
        let proxy_facts = proxy_protocol.is_some().then(|| info.proxy.clone());
        let mut conn = Conn::with_tables(
            Arc::clone(&self.shared),
            (tables, version),
            listener,
            info.id,
            client,
            info.accepted_at,
            info.worker,
        );
        conn.set_gate_tag(info.gate);
        if let Some(tls) = &info.tls {
            conn.set_tls(Some(Arc::clone(tls)));
        }
        if let Some(facts) = proxy_facts {
            conn.set_proxy_facts(facts);
        }
        conn.offload_through(Arc::clone(&self.shared) as Arc<dyn JobService<F>>);
        if seat.is_quiet() {
            conn.watch_seat(Arc::clone(&seat));
        }
        Ok(ServeSession {
            conn: Box::new(conn),
            rt: Arc::clone(&self.rt),
            worker: info.worker,
            over_cap,
            resume: None,
            rearm: false,
            held: None,
            seat: Some(SeatGuard(seat)),
            #[cfg(debug_assertions)]
            timeout_close: None,
        })
    }
}
