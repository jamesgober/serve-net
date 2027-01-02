//! The connection state machine.
//!
//! One `Conn` per connection runs the protocol engine and the hand-off order
//! (dev/PLAN.md sections 8.3 and 8.4). It is driver independent: it reads
//! time, sets deadlines, and hands bytes to the transport through [`Io`], so
//! the simulated-connection tests drive it without sockets and the net-io
//! session is a thin translation.
//!
//! Order rules this file makes impossible to break:
//!
//! 1. No body byte is processed before `Admit` admitted the request.
//! 2. The service is never called for a request that failed ingress
//!    normalization, was refused by `head`, was not admitted, or was denied.
//! 3. A refusal skips every later step and closes.
//! 4. `done` runs exactly once for every request that reached `head`.
//! 5. A reply is handed to the transport whole before the next request is
//!    processed.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::client::{ClientInfo, Scheme};
use crate::config::{Compiled, KeepAlive, ProfileId, ProfileTable, ProxySource};
use crate::engine::{
    DetachedRequest, Engine, EngineEvent, Family, HeadContext, OutBuf, Refusal, RefusalKind,
    Service,
};
use crate::envelope::{Envelope, RequestSeq};
use crate::error::EndReason;
use crate::hooks::{
    Admitted, Checkpoint, CheckpointAt, Hooks, JobService, Observer, Shed, Verdict,
};
use crate::net::{CloseReason, ConnectionId, ControlLine, ControlState, WorkerId};
use crate::reply::{Reply, SlotState, WAKE_REPLY, Waker};
use crate::service::{BodyPolicy, Outcome, RequestEnd, UpgradeTarget};
use crate::snapshot::Snapshot;
use crate::stats::{Count, Counters};
use exchange::{Admission, Exchange, Gate, Start};

mod exchange;
mod h2;
mod seat;
pub(crate) use seat::closing_allowance;
pub(crate) mod session;
#[cfg(all(test, feature = "http1"))]
mod tests;
mod upgraded;

/// What the machine asks the transport to do next (net-io `Step`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// Wait for more input.
    Read,
    /// Flush pending output, then call `on_writable`.
    Write,
    /// Flush pending output, then give the worker back: `on_writable` runs
    /// at the worker's next pass, after other connections had their turn
    /// (net-io 0.8.15).
    Yield,
    /// No reads until a wake or the deadline.
    Park { until: Instant },
    /// Flush, then close gracefully.
    Close,
    /// Reset now.
    Abort,
}

/// Which transport deadlines run (net-io `Phase`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    Idle,
    Receiving,
    Sending,
}

/// Which deadline passed (the subset of net-io's `TimeoutKind` sessions see).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Timeout {
    /// The exchange deadline serve-net set.
    Exchange,
    /// The park deadline of a deferred reply.
    Park,
    /// A transport deadline (idle, read, write), with net-io's close reason.
    Transport(CloseReason),
}

/// The transport, as the machine sees it.
pub(crate) trait Io {
    /// The worker's clock.
    fn now(&self) -> Instant;
    /// The exchange deadline for the next wait for input; `None` clears it.
    /// Under net-io, one set while output is queued waits until the output
    /// is sent (D-126).
    fn set_exchange_deadline(&mut self, at: Option<Instant>);
    /// An exchange deadline that bounds the output queued now as well: when
    /// it passes in the write, net-io closes the connection abortively.
    fn bound_write(&mut self, at: Instant);
    /// Which transport deadlines run.
    fn set_phase(&mut self, phase: Phase);
    /// This connection's idle timeout from its next idle wait; `None`
    /// restores the listener's (net-io `SessionContext::set_idle_timeout`).
    fn set_idle_timeout(&mut self, timeout: Option<Duration>);
    /// A reply starts: a gate may still deny it cleanly until its first byte
    /// leaves (net-io `Output::begin_response`).
    fn begin_reply(&mut self);
    /// Hands as much of `bytes` as the output budget allows; returns the count.
    fn push(&mut self, bytes: &[u8]) -> usize;
    /// Whether the server is draining.
    fn draining(&self) -> bool;
    /// The fraction of capacity in use (blocking: busy workers), 0.0 to 1.0.
    fn pressure(&self) -> f32;
    /// The worker that owns this connection.
    fn worker(&self) -> WorkerId;
    /// The waker of this worker, for deferred replies.
    fn waker(&self) -> Arc<dyn Waker>;
}

/// Gives an admission back when dropped, so an unwind out of `done` or the
/// observer cannot keep it.
struct Release<'a, A: crate::hooks::Admit> {
    admit: &'a A,
    env: &'a Envelope,
    admitted: Option<Admitted>,
}

impl<A: crate::hooks::Admit> Drop for Release<'_, A> {
    fn drop(&mut self) {
        if let Some(a) = self.admitted.take() {
            self.admit.release(self.env.worker, self.env, a);
        }
    }
}

/// Marks a worker inside a service call until dropped, so a panic that
/// leaves the call does not leave the worker reported stalled (D-111).
struct InCall<'a> {
    counters: &'a Counters,
    worker: u16,
}

impl<'a> InCall<'a> {
    fn enter(counters: &'a Counters, worker: u16) -> Self {
        counters.in_call(worker, true);
        InCall { counters, worker }
    }
}

impl Drop for InCall<'_> {
    fn drop(&mut self) {
        self.counters.in_call(self.worker, false);
    }
}

/// One listener's runtime facts.
#[derive(Debug, Clone)]
pub(crate) struct ListenerRuntime {
    pub(crate) name: String,
    pub(crate) profile: ProfileId,
    pub(crate) proxy: Option<ProxySource>,
    pub(crate) declared_scheme: Scheme,
    /// On a Unix socket: who may connect.
    pub(crate) unix: Option<UnixRuntime>,
    /// A request whose authority differs from the TLS server name is
    /// answered 421 (T-42); off with `allow_sni_mismatch`.
    pub(crate) sni_check: bool,
    /// The listener's soft connection cap.
    pub(crate) cap: Arc<session::Cap>,
}

/// What a reload swaps: read through a snapshot, so a connection keeps a
/// whole table and sees a new one at its next request head (D-062).
#[derive(Debug)]
pub(crate) struct Tables {
    pub(crate) profiles: ProfileTable,
    /// By net-io listener id; a removed listener leaves `None`.
    pub(crate) listeners: Vec<Option<ListenerRuntime>>,
    pub(crate) profile_caps: Vec<Arc<session::Cap>>,
    /// Seats kept for a profile (`Budget::dedicated_workers`).
    pub(crate) dedicated: Vec<Option<Arc<session::Cap>>>,
}

/// A Unix listener's peer rule.
#[derive(Debug, Clone)]
pub(crate) struct UnixRuntime {
    pub(crate) trust: crate::config::UnixPeerTrust,
    /// The uid this process runs as (`SameUser`), read from the bound socket
    /// file; unset means no peer passes (fail closed).
    pub(crate) same_user: Arc<std::sync::OnceLock<u32>>,
}

impl UnixRuntime {
    /// Whether a peer with these credentials may connect.
    pub(crate) fn admits(&self, credentials: Option<net_io::PeerCredentials>) -> bool {
        use crate::config::UnixPeerTrust;
        match &self.trust {
            UnixPeerTrust::AnyLocalPeer => true,
            UnixPeerTrust::SameUser => credentials
                .and_then(|c| c.uid)
                .is_some_and(|uid| self.same_user.get() == Some(&uid)),
            UnixPeerTrust::Users(uids) => credentials
                .and_then(|c| c.uid)
                .is_some_and(|uid| uids.contains(&uid)),
            UnixPeerTrust::Groups(gids) => credentials
                .and_then(|c| c.gid)
                .is_some_and(|gid| gids.contains(&gid)),
        }
    }
}

/// What every connection of one server shares.
pub(crate) struct Shared<F: Family, S: Service<F>, H: Hooks> {
    pub(crate) family: F,
    pub(crate) service: S,
    pub(crate) admit: H::Admit,
    pub(crate) dispatch: H::Dispatch,
    pub(crate) checkpoint: H::Checkpoint,
    pub(crate) observer: H::Observer,
    /// The owner's line merged with serve-net's drain request (D-032). Read
    /// live at each checkpoint: net-io's `draining()` is fixed for the length
    /// of one callback, and a drain may start while the service runs (D-047).
    pub(crate) control: Arc<crate::running::Merged<H::Control>>,
    pub(crate) tables: Arc<Snapshot<Tables>>,
    pub(crate) counters: Arc<Counters>,
    /// Catch a panicking service (`catch_service_panics`).
    pub(crate) catch_panics: bool,
    /// Shorten keep-alive as capacity fills: on the blocking driver an idle
    /// connection holds a thread; on the reactor it holds almost nothing.
    pub(crate) adaptive_keep_alive: bool,
}

impl<F: Family, S: Service<F>, H: Hooks> JobService<F> for Shared<F, S, H> {
    fn detach(&self, request: &F::Request<'_>) -> Option<Box<dyn DetachedRequest<F>>> {
        self.family.detach(request)
    }

    fn call(&self, request: &F::Request<'_>, env: &Envelope, reply: &mut Reply<F>) -> Outcome {
        self.service.call(request, env, reply)
    }

    fn panicked(&self, env: &Envelope) {
        self.observer.service_error(env, "the service panicked");
    }

    fn wipe_parts(&self, parts: &mut F::Parts) {
        self.family.clear_parts(parts, true);
    }
}

impl<F: Family, S: Service<F>, H: Hooks> crate::notify::ServerEvents for Shared<F, S, H> {
    fn drain_started(&self, open_connections: u32) {
        self.observer.drain_started(open_connections);
    }
    fn drain_finished(&self, report: &crate::running::DrainReport) {
        self.observer.drain_finished(report);
    }
    fn profiles_changing(&self, profiles: &crate::config::ProfileTable) {
        crate::hooks::Admit::reload(&self.admit, profiles);
    }
    fn reloaded(&self, summary: &crate::reload::ReloadSummary) {
        self.observer.reloaded(summary);
    }
    fn reload_refused(&self, errors: &crate::error::ConfigErrors) {
        self.observer.reload_refused(errors);
    }
    fn notify_failed(&self, error: &std::io::Error) {
        self.observer.notify_failed(error);
    }
}

/// Where the machine is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// Between requests (or before the first).
    AwaitHead,
    /// Admitted; reading the body under its policy.
    ReadBody,
    /// The head of a streamed reply left; the service is called for each part.
    Streaming,
    /// Waiting for a deferred reply.
    Parked { generation: u64, until: Instant },
    /// The reply is being handed to the transport; then the next request.
    Writing,
    /// A closing reply or refusal is being handed over; then close.
    Closing,
    /// The connection switched protocols (`HeadAction::Upgrade`).
    Upgraded,
    /// HTTP/2: the streams are h2-net's and the exchanges' (D-120).
    #[cfg_attr(not(feature = "h2"), allow(dead_code))]
    Http2,
    /// Finished.
    Closed,
}

/// The pieces of the HTTP family's connection record, nested as they are, for
/// the record-size cost loop (`costs.rs`).
#[cfg(all(test, feature = "http1"))]
pub(crate) fn record_pieces() -> Vec<(&'static str, usize)> {
    use core::mem::size_of;
    type F = crate::HttpFamily;
    vec![
        ("engine (boxed apart)", size_of::<<F as Family>::Engine>()),
        ("exchange", size_of::<Exchange<F>>()),
        ("  envelope", size_of::<Envelope>()),
        ("  request record", size_of::<Option<Request>>()),
        ("  reply", size_of::<crate::reply::Reply<F>>()),
        ("    reply parts", size_of::<<F as Family>::Parts>()),
        ("client", size_of::<ClientInfo>()),
        ("state", size_of::<State>()),
        ("out", size_of::<OutBuf>()),
        ("control", size_of::<ControlState>()),
        ("end", size_of::<Option<EndReason>>()),
        ("instant", size_of::<Instant>()),
        ("option instant", size_of::<Option<Instant>>()),
    ]
}

/// The connection's engine, made from its profile when it has none (D-155).
/// A macro, not a method, so the borrow is of the `engine` field alone; the
/// making is out of line, so the common case is one branch.
macro_rules! engine {
    ($conn:ident) => {
        match $conn.engine {
            Some(ref mut e) => &mut **e,
            None => $crate::conn::new_engine(
                &mut $conn.engine,
                &$conn.shared,
                &$conn.tables,
                $conn.facts.profile,
            ),
        }
    };
}

/// The connection's exchange, made when it has none (an idle connection
/// dropped it, or the connection is new): a match on a field, so the rest of
/// the connection stays borrowable.
macro_rules! ex {
    ($conn:ident) => {
        match $conn.ex {
            Some(ref mut e) => &mut **e,
            None => $crate::conn::new_exchange(
                &mut $conn.ex,
                &$conn.shared,
                $conn.facts,
                ($conn.connection, $conn.client, $conn.accepted_at),
                &$conn.tls,
                &$conn.job,
            ),
        }
    };
}
#[cfg(feature = "ws")]
pub(crate) use ex;

/// The connection-wide facts every envelope on the connection starts from,
/// kept on the connection so an exchange can be dropped while idle and made
/// again (D-160).
#[derive(Clone, Copy)]
pub(crate) struct Facts {
    pub(crate) profile: ProfileId,
    pub(crate) tag: u8,
    pub(crate) lane: crate::net::Lane,
    pub(crate) worker: WorkerId,
    pub(crate) gate: crate::net::GateTag,
}

/// An envelope with the connection's facts and nothing of a request yet.
pub(crate) fn fresh_envelope(
    facts: Facts,
    (connection, client, at): (ConnectionId, ClientInfo, Instant),
    tls: &Option<Arc<net_io::TlsInfo>>,
) -> Envelope {
    Envelope {
        connection,
        seq: RequestSeq(0),
        profile: facts.profile,
        tag: facts.tag,
        gate: facts.gate,
        lane: facts.lane,
        lane_open: false,
        lane_late: false,
        client,
        arrived: at,
        deadline: at,
        worker: facts.worker,
        user_word: 0,
        tls: tls.clone(),
    }
}

/// Makes the connection's exchange into `slot`: at its first request, and
/// after the idle trim dropped the last one (D-160).
#[cold]
#[inline(never)]
pub(crate) fn new_exchange<'a, F: Family, S: Service<F>, H: Hooks>(
    slot: &'a mut Option<Box<Exchange<F>>>,
    shared: &Shared<F, S, H>,
    facts: Facts,
    conn: (ConnectionId, ClientInfo, Instant),
    tls: &Option<Arc<net_io::TlsInfo>>,
    job: &Option<Arc<dyn JobService<F>>>,
) -> &'a mut Exchange<F> {
    let mut ex = Exchange::new(fresh_envelope(facts, conn, tls), shared.family.new_parts());
    ex.reply.job.clone_from(job);
    slot.insert(Box::new(ex))
}
#[cfg(feature = "ws")]
pub(crate) use engine;

/// Makes the connection's engine on `profile`, as the tables stand, into
/// `slot`: at the connection's first byte, and after an idle trim or a
/// protocol switch dropped the last one.
#[cold]
#[inline(never)]
pub(crate) fn new_engine<'a, F: Family, S: Service<F>, H: Hooks>(
    slot: &'a mut Option<Box<F::Engine>>,
    shared: &Shared<F, S, H>,
    tables: &Tables,
    profile: ProfileId,
) -> &'a mut F::Engine {
    let engine = match tables.profiles.compiled(profile) {
        Some(c) => shared.family.engine(&c.profile, &c.limits),
        None => shared.family.engine(
            &crate::config::Profile::new(profile),
            &crate::config::Limits::new(),
        ),
    };
    slot.insert(Box::new(engine))
}

/// The current request's bookkeeping.
pub(crate) struct Request {
    admitted: Option<Admitted>,
    head_at: Instant,
    head_reads: u16,
    admitted_at: Option<Instant>,
    bytes_in: u64,
    /// The head's share of `bytes_in`: `Discard` counts body bytes only.
    head_bytes: u64,
    /// `bytes_in` past which a streamed body is refused: the head plus the
    /// profile's body limit as the tables stood at this head. A reload
    /// reaches an open connection here; the engine's own limit is fixed when
    /// the connection opens.
    bytes_in_limit: u64,
    policy: BodyPolicy,
    discard_over: bool,
    status: Option<u16>,
    bytes_out: u64,
}

/// The pressure above which keep-alive adapts (blocking driver).
const PRESSURE_SHORTEN: f32 = 0.75;
/// The pressure above which every reply carries the close signal.
const PRESSURE_CLOSE: f32 = 0.9;
/// Output capacity a connection starts with: every refusal and a typical
/// small reply fit without growing it.
const OUT_INITIAL: usize = 1024;
/// Output capacity kept after a reply.
const OUT_RETAIN: usize = 16 * 1024;
/// Body capacity kept between requests.
const BODY_RETAIN: usize = 64 * 1024;
/// A keep-alive connection quiet this long gives back its engine, reply, and
/// body buffers (D-076, D-087): the next request allocates them again.
pub(crate) const IDLE_TRIM_AFTER: Duration = Duration::from_secs(1);

/// `Retry-After` on the 503 for a reply that ran past `reply_timeout` before
/// any of it was sent (D-126): short, since the overload that held it back is
/// usually brief.
pub(crate) const RETRY_AFTER_TIMEOUT: Duration = Duration::from_secs(1);

/// One connection.
pub(crate) struct Conn<F: Family, S: Service<F>, H: Hooks> {
    shared: Arc<Shared<F, S, H>>,
    tables: Arc<Tables>,
    tables_version: u64,
    /// A reload reached this connection.
    tables_changed: bool,
    listener: usize,
    connection: ConnectionId,
    /// Made at the first byte that needs it (`engine!`), and dropped while
    /// the connection is idle when the engine says a new one can stand in
    /// for it (D-155): an idle connection, or one that switched to another
    /// protocol, does not keep it.
    engine: Option<Box<F::Engine>>,
    client: ClientInfo,
    /// What every envelope on the connection starts from.
    facts: Facts,
    /// The service as an offload job needs it, given to each exchange made.
    job: Option<Arc<dyn JobService<F>>>,
    /// The last deferral generation given out. It only grows, across
    /// requests, HTTP/2 streams, and exchanges made again after the idle
    /// trim, so a reply token's generation never matches a later dispatch
    /// (D-160).
    generation: u64,
    /// The request in progress (one at a time on this path), boxed and made
    /// at the first request that needs it (`ex!`); dropped by the idle trim,
    /// so an idle connection does not keep it (D-160).
    ex: Option<Box<Exchange<F>>>,
    state: State,
    out: OutBuf,
    out_sent: usize,
    /// Bytes of the reply body sent from the reply data after `out`
    /// (`Family::reply_body`); `None` when nothing follows.
    tail: Option<usize>,
    seq: u32,
    accepted_at: Instant,
    clock_base: (Instant, u64),
    epoch: u64,
    control: ControlState,
    end: Option<EndReason>,
    closing_after_write: bool,
    /// The connection closes after answering its last request in full: its
    /// seats may go back as the close begins (D-178).
    answered_close: bool,
    /// The piece of a streamed body this dispatch hands over: whether it is
    /// the last.
    chunk: Option<bool>,
    /// A streamed body has more to come.
    body_open: bool,
    /// A streamed reply's head has left.
    reply_stream: bool,
    first_byte: Option<Instant>,
    /// The seat while the connection has not sent a full head and may be
    /// shed to make room (D-131); taken at the first head.
    quiet: Option<Arc<seat::Seat>>,
    /// Back between requests with the trim timer set (`IDLE_TRIM_AFTER`).
    trim_armed: bool,
    /// Reads that fed the current head so far.
    head_reads: u16,
    wipe: bool,
    /// A drain was seen on this connection (for the drain report's counts).
    draining_seen: bool,
    /// The connection's PROXY header facts, on a PROXY listener.
    proxy_facts: Option<Arc<net_io::ProxyFacts>>,
    /// The TLS handshake's facts (also in the envelope), for the head view.
    tls: Option<Arc<net_io::TlsInfo>>,
    /// The upgrade the service asked for in `head`, made once the request
    /// passed admission and the checkpoints.
    /// Boxed: a connection that never upgrades keeps 8 bytes, not the
    /// target's 104 (D-076, NFR-3).
    upgrade: Option<Box<UpgradeTarget>>,
    /// The target of an upgrade decided after `call`
    /// (`HeadAction::UpgradeLater`); while it is set, a reply that does not
    /// switch closes the connection after it. Boxed as `upgrade` is.
    upgrade_later: Option<Box<UpgradeTarget>>,
    /// The WebSocket after a switch.
    #[cfg(feature = "ws")]
    ws: Option<Box<crate::ws::WsLink>>,
    /// The HTTP/2 side, on a connection that negotiated `h2`.
    #[cfg(feature = "h2")]
    h2: Option<Box<h2::H2Link<F>>>,
}

impl<F: Family, S: Service<F>, H: Hooks> Conn<F, S, H> {
    /// A connection on `listener`, whose client (before forwarded facts) is `client`.
    #[cfg(feature = "http1")]
    pub(crate) fn new(
        shared: Arc<Shared<F, S, H>>,
        listener: usize,
        connection: ConnectionId,
        client: ClientInfo,
        now: Instant,
        worker: WorkerId,
    ) -> Self {
        let tables = (shared.tables.version(), shared.tables.load());
        Self::with_tables(
            shared,
            (tables.1, tables.0),
            listener,
            connection,
            client,
            now,
            worker,
        )
    }

    /// As `new`, with the tables (and their version) the caller already read.
    pub(crate) fn with_tables(
        shared: Arc<Shared<F, S, H>>,
        (tables, tables_version): (Arc<Tables>, u64),
        listener: usize,
        connection: ConnectionId,
        client: ClientInfo,
        now: Instant,
        worker: WorkerId,
    ) -> Self {
        let profile_id = tables
            .listeners
            .get(listener)
            .and_then(Option::as_ref)
            .map_or(ProfileId(0), |l| l.profile);
        let compiled = tables.profiles.compiled(profile_id);
        let (wipe, lane, tag) = match compiled {
            Some(c) => (c.profile.wipe_buffers, c.profile.lane, c.profile.tag),
            None => (true, crate::config::DEFAULT_LANE, 0),
        };
        let unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let facts = Facts {
            profile: profile_id,
            tag,
            lane,
            worker,
            gate: crate::net::GateTag(0),
        };
        let epoch = shared.control.epoch();
        let control = if epoch == 0 {
            ControlState::Normal
        } else {
            shared.control.state()
        };
        Conn {
            shared,
            tables,
            tables_version,
            tables_changed: false,
            listener,
            connection,
            engine: None,
            client,
            facts,
            job: None,
            generation: 0,
            ex: None,
            state: State::AwaitHead,
            out: OutBuf {
                bytes: Vec::with_capacity(OUT_INITIAL),
                wipe,
            },
            out_sent: 0,
            tail: None,
            seq: 0,
            accepted_at: now,
            clock_base: (now, unix),
            epoch,
            control,
            end: None,
            closing_after_write: false,
            answered_close: false,
            chunk: None,
            body_open: false,
            reply_stream: false,
            first_byte: None,
            quiet: None,
            trim_armed: false,
            head_reads: 0,
            wipe,
            draining_seen: false,
            proxy_facts: None,
            tls: None,
            upgrade: None,
            upgrade_later: None,
            #[cfg(feature = "ws")]
            ws: None,
            #[cfg(feature = "h2")]
            h2: None,
        }
    }

    /// The facts net-io read from the connection's PROXY header.
    pub(crate) fn set_gate_tag(&mut self, tag: crate::net::GateTag) {
        self.facts.gate = tag;
        if let Some(ex) = self.ex.as_mut() {
            ex.env.gate = tag;
        }
    }

    pub(crate) fn set_tls(&mut self, tls: Option<Arc<net_io::TlsInfo>>) {
        if let Some(ex) = self.ex.as_mut() {
            ex.env.tls.clone_from(&tls);
        }
        self.tls = tls;
    }

    pub(crate) fn set_proxy_facts(&mut self, facts: Option<Arc<net_io::ProxyFacts>>) {
        self.proxy_facts = facts;
    }

    fn compiled(&self) -> Option<&Compiled> {
        self.tables.profiles.compiled(self.facts.profile)
    }

    fn limits(&self) -> crate::config::Limits {
        self.compiled()
            .map_or_else(crate::config::Limits::new, |c| c.limits)
    }

    fn keep_alive(&self) -> KeepAlive {
        self.compiled()
            .map_or_else(KeepAlive::new, |c| c.keep_alive)
    }

    fn unix_secs(&self, now: Instant) -> u64 {
        self.clock_base
            .1
            .saturating_add(now.saturating_duration_since(self.clock_base.0).as_secs())
    }

    fn shared_listener_behind(&self) -> bool {
        matches!(
            self.tables.listeners.get(self.listener),
            Some(Some(l)) if l.proxy.is_some()
        )
    }

    /// Takes the newest tables, at a request head: one load when nothing
    /// changed. A connection whose listener was removed keeps the tables it
    /// has until it ends.
    fn refresh_tables(&mut self) {
        let version = self.shared.tables.version();
        if version != self.tables_version {
            let next = self.shared.tables.load();
            self.tables_version = version;
            if matches!(next.listeners.get(self.listener), Some(Some(_))) {
                self.tables = next;
                self.tables_changed = true;
            }
        }
    }

    #[inline]
    fn count<I: Io>(&mut self, io: &I, what: Count) {
        self.shared.counters.count(io.worker().get(), what);
    }

    /// Whether a drain runs: net-io's flag, or the live control line (net-io's
    /// flag is fixed for one callback, D-047).
    fn draining_now<I: Io>(&mut self, io: &I) -> bool {
        let live = matches!(
            self.checkpoint(),
            ControlState::Draining | ControlState::Stopping
        );
        self.draining_seen |= live || io.draining();
        self.draining_seen
    }

    /// Reads the control line: one load when nothing changed.
    fn checkpoint(&mut self) -> ControlState {
        let e = self.shared.control.epoch();
        if e != self.epoch {
            self.epoch = e;
            self.control = self.shared.control.state();
        }
        self.control
    }

    /// Called once when the connection opens.
    pub(crate) fn on_open<I: Io>(&mut self, io: &mut I, refuse_capacity: bool) -> Step {
        if refuse_capacity {
            self.end = Some(EndReason::CapacityRefused);
            return self.refuse_without_request(
                io,
                RefusalKind::Busy,
                503,
                Some(Duration::from_secs(1)),
            );
        }
        if matches!(self.checkpoint(), ControlState::Stopping) {
            self.end = Some(EndReason::Drained);
            return Step::Abort;
        }
        // The first request's head deadline runs from accept (idea I-1). The
        // phase stays Idle until the first byte, so the inbound rate does not
        // run on a socket that never speaks (a browser's spare preconnect):
        // the deadline closes that one, not the rate (D-116). The phase
        // first: setting Idle clears the deadline.
        if self.wants_h2() {
            return self.h2_open(io);
        }
        let head = self.limits().head_timeout;
        io.set_phase(Phase::Idle);
        io.set_exchange_deadline(Some(self.accepted_at + head));
        Step::Read
    }

    /// Lets `Offload` run this connection's service on a pool.
    pub(crate) fn offload_through(&mut self, service: Arc<dyn JobService<F>>) {
        if let Some(ex) = self.ex.as_mut() {
            ex.reply.job = Some(Arc::clone(&service));
        }
        self.job = Some(service);
    }

    /// The connection's seat may be shed until its first full head.
    pub(crate) fn watch_seat(&mut self, seat: Arc<seat::Seat>) {
        self.quiet = Some(seat);
    }

    /// A full head arrived (or the connection is answering without one):
    /// it can no longer be shed. `false` when it was shed first; the
    /// request must not be served, net-io is closing the connection.
    pub(crate) fn speak(&mut self) -> bool {
        self.quiet.take().is_none_or(|s| s.speak())
    }

    /// The connection was shed while silent (D-131).
    pub(crate) fn shed_silent(&mut self) {
        self.end = Some(EndReason::ShedSilent);
    }

    /// Bytes arrived; returns how many were consumed and what to do next.
    pub(crate) fn on_data<I: Io>(&mut self, io: &mut I, input: &[u8]) -> (usize, Step) {
        match self.state {
            State::Parked { until, .. } => return (0, Step::Park { until }),
            State::Closed => return (input.len(), Step::Close),
            State::Closing => return (input.len(), self.flush(io)),
            State::Writing | State::Streaming => {
                let step = self.flush(io);
                if step != Step::Read {
                    return (0, step);
                }
            }
            State::Upgraded => {
                let (n, step) = self.upgraded_data(io, input);
                self.count(io, Count::BytesIn(n as u64));
                return (n, step);
            }
            State::Http2 => {
                let (n, step) = self.h2_drive(io, input);
                self.count(io, Count::BytesIn(n as u64));
                return (n, step);
            }
            State::AwaitHead | State::ReadBody => {}
        }
        if self.state == State::AwaitHead && self.seq == 0 {
            if let Some(taken) = self.h2_sniff(io, input) {
                return taken;
            }
        }
        let (n, step) = self.process(io, input);
        self.count(io, Count::BytesIn(n as u64));
        (n, step)
    }

    /// The peer closed its sending side; replies still go out.
    pub(crate) fn on_peer_closed<I: Io>(&mut self, io: &mut I) -> Step {
        if let State::Parked { until, .. } = self.state {
            // net-io reads nothing during a park, so the end of stream comes
            // here only after the park. Should it come during one, a FIN still
            // means "sends nothing more", not "left": the reply is kept,
            // written when it comes, and the connection closes after it. Only
            // a reset, a failed write, the deadline, or a stop cancels
            // (D-173, D-175).
            engine!(self).feed_eof();
            self.closing_after_write = true;
            return Step::Park { until };
        }
        if self.state == State::Upgraded {
            return self.upgraded_peer_closed(io);
        }
        if self.state == State::Http2 {
            return self.h2_peer_closed(io);
        }
        engine!(self).feed_eof();
        if matches!(
            self.state,
            State::Closing | State::Writing | State::Streaming
        ) {
            self.closing_after_write = true;
            return self.flush(io);
        }
        self.process(io, &[]).1
    }

    /// All pending output was flushed.
    pub(crate) fn on_writable<I: Io>(&mut self, io: &mut I) -> Step {
        if self.state == State::Upgraded {
            return self.upgraded_data(io, &[]).1;
        }
        if self.state == State::Http2 {
            return self.h2_writable(io);
        }
        if self.state == State::Streaming && self.out_sent >= self.out.len() && !self.body_open {
            // The client took the last part: the service makes the next.
            let step = self.dispatch(io);
            return self.resume(io, step);
        }
        let step = self.flush(io);
        if step == Step::Read && matches!(self.state, State::AwaitHead | State::ReadBody) {
            // Pipelined input may already sit inside the engine; input still
            // in the transport's buffer comes through `on_data`.
            return self.process(io, &[]).1;
        }
        step
    }

    /// A drain reached the connection between exchanges (net-io's
    /// `on_drain`). A WebSocket sends its 1001 and closes once the peer
    /// answers; HTTP/2 sends GOAWAY and closes once its streams are done;
    /// both are bounded by the drain deadline. Anything else closes now.
    pub(crate) fn on_drain<I: Io>(&mut self, io: &mut I) -> Step {
        match self.state {
            State::Upgraded => self.upgraded_wake(io, crate::reply::WAKE_DRAIN),
            State::Http2 => self.h2_drain(io),
            _ => Step::Close,
        }
    }

    /// A completion for this connection arrived.
    pub(crate) fn on_wake<I: Io>(&mut self, io: &mut I, token: u32, value: u64) -> Step {
        if self.state == State::Upgraded {
            return self.upgraded_wake(io, token);
        }
        if self.state == State::Http2 {
            return self.h2_wake(io, token, value);
        }
        let State::Parked { generation, until } = self.state else {
            return self.current_step();
        };
        // The wake's value is not compared: net-io keeps one pending post per
        // connection while it writes, and a later post replaces an earlier
        // one, so the wake delivered may carry an older generation than the
        // reply waiting in the slot. `take_reply` checks the slot's
        // generation itself (D-174).
        let _ = value;
        if token != WAKE_REPLY {
            return Step::Park { until };
        }
        let step = self.take_reply(io, generation, until);
        self.resume(io, step)
    }

    /// Input that waited inside the engine while the connection was busy is
    /// taken now: a pipelined request after a reply, or the next piece of a
    /// streamed body.
    fn resume<I: Io>(&mut self, io: &mut I, step: Step) -> Step {
        if step == Step::Read && matches!(self.state, State::AwaitHead | State::ReadBody) {
            return self.process(io, &[]).1;
        }
        step
    }

    /// A parked reply's completion: the reply goes out, or the next piece of
    /// the body is to be read. Returns `Step::Read` for input still waiting,
    /// and never reads it itself: `dispatch` calls this when the token was
    /// completed inside `call`, from `process`'s loop, and that loop takes the
    /// input, at the same depth however much follows (D-174).
    fn take_reply<I: Io>(&mut self, io: &mut I, generation: u64, until: Instant) -> Step {
        let Some(slot) = self.ex.as_ref().and_then(|e| e.defer.clone()) else {
            return Step::Park { until };
        };
        let taken = {
            let mut state = slot.lock();
            match core::mem::replace(&mut *state, SlotState::Idle) {
                SlotState::Completed(g, parts, ending) if g == generation => {
                    Some(Some((parts, ending)))
                }
                SlotState::Dropped(g) if g == generation => Some(None),
                other => {
                    *state = other;
                    None
                }
            }
        };
        if taken.is_some() {
            self.unpark();
        }
        match taken {
            None => Step::Park { until },
            Some(Some((parts, ending))) => {
                let mut old = core::mem::replace(&mut ex!(self).reply.parts, parts);
                self.shared.family.clear_parts(&mut old, self.wipe);
                drop(old);
                let outcome = ending.outcome();
                let streams = self.shared.family.reply_stream(&ex!(self).reply.parts);
                if self.body_open {
                    // The client's time to send the body does not run while
                    // the service holds a piece (D-164).
                    let ex = ex!(self);
                    ex.env.deadline += io.now().saturating_duration_since(ex.parked_at);
                }
                // A streamed body's piece was taken: the next is read now,
                // from what is buffered first, as after `More` from `call`
                // (D-164).
                if outcome == Outcome::More && self.body_open && !streams {
                    self.state = State::ReadBody;
                    io.set_phase(Phase::Receiving);
                    io.set_exchange_deadline(Some(ex!(self).env.deadline));
                    return Step::Read;
                }
                // Answered before the body ended: the rest is not read.
                if outcome != Outcome::More && self.body_open {
                    self.drop_rest_of_body();
                }
                if outcome == Outcome::More && !streams {
                    self.shared.observer.service_error(
                        &ex!(self).env,
                        "More returned with nothing left to wait for",
                    );
                    self.end = Some(EndReason::ServiceClosed);
                    return self.refuse(
                        io,
                        RefusalKind::Internal,
                        500,
                        None,
                        RequestEnd::Refused(RefusalKind::Internal),
                    );
                }
                // A later part of a streamed reply goes out as one `call`
                // made would; a first reply (or first part) with its head.
                if self.reply_stream {
                    self.state = State::Streaming;
                    self.send_part(io, outcome)
                } else {
                    self.state = State::Writing;
                    self.respond(io, outcome)
                }
            }
            Some(None) => {
                if self.body_open {
                    self.drop_rest_of_body();
                }
                self.end = Some(EndReason::ReplyDropped);
                self.refuse(io, RefusalKind::Internal, 500, None, RequestEnd::Dropped)
            }
        }
    }

    /// A deadline passed.
    pub(crate) fn on_timeout<I: Io>(&mut self, io: &mut I, which: Timeout) -> Step {
        match (which, self.state) {
            (Timeout::Park, State::Parked { generation, until }) => {
                // A reply handed over before the deadline goes out: its
                // `complete` returned Ok, and the wake may only be queued
                // behind this timer (0.12.16). Looked at and cancelled under
                // one lock, so a `complete` in between can't return Ok and
                // then be thrown away.
                if self.arrived_else_cancel(generation) {
                    // Not taken only if `complete` took it back as `Busy`:
                    // the deadline, already passed, comes again at once.
                    let step = self.take_reply(io, generation, until);
                    return self.resume(io, step);
                }
                self.cancel_deferred();
                if self.body_open {
                    self.drop_rest_of_body();
                }
                self.end = Some(EndReason::ReplyTimeout);
                // Nothing of the reply left: the client may try again (D-126).
                self.refuse(
                    io,
                    RefusalKind::ReplyTimeout,
                    503,
                    Some(RETRY_AFTER_TIMEOUT),
                    RequestEnd::TimedOut,
                )
            }
            (Timeout::Exchange, State::AwaitHead)
                if self.trim_armed && self.first_byte.is_none() =>
            {
                self.trim_idle(io)
            }
            (Timeout::Exchange, State::AwaitHead) => {
                if self.first_byte.is_some() {
                    self.end = Some(EndReason::HeadTimeout);
                    self.refuse_without_request(io, RefusalKind::HeadTimeout, 408, None)
                } else {
                    // Nothing of a head arrived: a quiet close.
                    self.end = Some(EndReason::HeadTimeout);
                    self.count(io, Count::TimedOut);
                    self.state = State::Closed;
                    Step::Close
                }
            }
            (Timeout::Exchange, State::ReadBody) => {
                self.end = Some(EndReason::RequestTimeout);
                self.refuse(
                    io,
                    RefusalKind::BodyTimeout,
                    408,
                    None,
                    RequestEnd::TimedOut,
                )
            }
            (Timeout::Exchange, State::Closing) => {
                self.state = State::Closed;
                Step::Abort
            }
            (Timeout::Exchange, State::Upgraded) => self.upgraded_timer(io),
            (which, State::Http2) => self.h2_timeout(io, which),
            (Timeout::Transport(reason), _) => {
                self.end.get_or_insert(EndReason::Transport(reason));
                Step::Close
            }
            _ => {
                self.end
                    .get_or_insert(EndReason::Transport(CloseReason::ExchangeDeadline));
                Step::Close
            }
        }
    }

    /// The gate denied the reply before its first byte left: the engine's
    /// refusal for `status` replaces it, and the connection closes (net-io
    /// closes it with `EgressDenied`).
    pub(crate) fn on_denied(&mut self, status: u16, worker: WorkerId) -> &[u8] {
        if self.state == State::Upgraded && !self.in_request() {
            // The 101 left: another protocol, no HTTP refusal fits; net-io
            // closes it. Before then the upgrade request still waits for
            // its answer, and the refusal below replaces the 101.
            self.end = Some(EndReason::Denied);
            self.state = State::Closed;
            return &[];
        }
        if self.state == State::Http2 {
            self.end = Some(EndReason::Denied);
            self.h2_closed(false);
            self.state = State::Closed;
            return &[];
        }
        if matches!(self.state, State::Parked { .. }) {
            self.cancel_deferred();
        }
        self.end = Some(EndReason::Denied);
        self.out.clear(self.wipe);
        self.out_sent = 0;
        self.tail = None;
        let refusal = Refusal {
            kind: RefusalKind::Denied,
            status: if (400..=599).contains(&status) {
                status
            } else {
                403
            },
            retry_after: None,
        };
        engine!(self).refuse(&refusal, &mut self.out);
        self.shared.counters.count(
            worker.get(),
            Count::Refused {
                kind: RefusalKind::Denied,
                draining: self.draining_seen,
            },
        );
        if let Some(r) = self.request_mut() {
            r.status = Some(refusal.status);
        }
        self.finish_request(RequestEnd::Denied);
        self.state = State::Closed;
        self.out.as_slice()
    }

    /// The connection closed with net-io's `reason`; runs exactly once.
    pub(crate) fn on_close(&mut self, reason: CloseReason) {
        // A kill, the drain deadline, or shutdown ended it; anything else is
        // the transport or the machine's own close.
        let transport = !matches!(
            reason,
            CloseReason::Killed(_) | CloseReason::DrainDeadline | CloseReason::Shutdown
        );
        if matches!(self.state, State::Parked { .. }) {
            self.cancel_deferred();
        }
        if self.in_request() {
            let end = if transport {
                RequestEnd::PeerGone
            } else {
                RequestEnd::Killed
            };
            self.finish_request(end);
        }
        let end = match (transport, self.end) {
            (_, Some(e)) => e,
            (true, None) => EndReason::Transport(reason),
            (false, None) => EndReason::Drained,
        };
        if self.state == State::Http2 {
            self.h2_closed(transport);
        }
        self.state = State::Closed;
        self.upgraded_closed();
        self.shared
            .observer
            .connection_ended(self.connection, end, self.seq);
        self.out.clear(self.wipe);
        self.tail = None;
        if let Some(ex) = self.ex.as_mut() {
            self.shared
                .family
                .clear_parts(&mut ex.reply.parts, self.wipe);
            if self.wipe {
                crate::engine::wipe_bytes(&mut ex.body);
            }
            ex.body.clear();
        }
    }

    /// The connection closes after answering its last request in full, with
    /// nothing left to send of its own (D-178).
    pub(crate) fn answered_close(&self) -> bool {
        self.answered_close && self.state == State::Closed
    }

    /// Counts a close after a full answer that kept its seats (D-178).
    pub(crate) fn count_kept_seats(&self, worker: u16) {
        self.shared.counters.count(worker, Count::ClosesKeptSeats);
    }

    /// The connection switched protocols (a WebSocket, after its 101).
    pub(crate) fn is_upgraded(&self) -> bool {
        self.state == State::Upgraded
    }

    /// Whether the connection waits for a deferred reply (or a part or a
    /// piece taken through a token).
    #[cfg(feature = "http1")]
    pub(crate) fn awaits_reply(&self) -> bool {
        matches!(self.state, State::Parked { .. })
    }

    fn current_step(&self) -> Step {
        match self.state {
            State::Parked { until, .. } => Step::Park { until },
            State::Closed => Step::Close,
            State::Closing | State::Writing
                if self.out_sent < self.out.len() || self.tail.is_some() =>
            {
                Step::Write
            }
            State::Closing => Step::Close,
            State::Streaming => Step::Write,
            State::Upgraded if self.out_sent < self.out.len() => Step::Write,
            _ => Step::Read,
        }
    }

    /// Hands pending output to the transport.
    fn flush<I: Io>(&mut self, io: &mut I) -> Step {
        while self.out_sent < self.out.len() {
            let n = io.push(&self.out.as_slice()[self.out_sent..]);
            if n == 0 {
                io.set_phase(Phase::Sending);
                return Step::Write;
            }
            self.out_sent += n;
            self.count(io, Count::BytesOut(n as u64));
        }
        if !self.out.is_empty() {
            self.out.clear(self.wipe);
            self.out.shrink(OUT_RETAIN);
            self.out_sent = 0;
        }
        if let Some(mut sent) = self.tail {
            // The body from the reply data, as the transport's budget takes
            // it: the connection holds no copy of it (D-111).
            let body = self.shared.family.reply_body(&ex!(self).reply.parts);
            let start = sent;
            let mut blocked = false;
            while sent < body.len() {
                let n = io.push(&body[sent..]);
                if n == 0 {
                    blocked = true;
                    break;
                }
                sent += n;
            }
            self.tail = blocked.then_some(sent);
            self.count(io, Count::BytesOut((sent - start) as u64));
            if blocked {
                io.set_phase(Phase::Sending);
                return Step::Write;
            }
        }
        match self.state {
            State::Closing => {
                self.state = State::Closed;
                Step::Close
            }
            State::Streaming if self.body_open => {
                self.state = State::ReadBody;
                io.set_phase(Phase::Receiving);
                io.set_exchange_deadline(Some(ex!(self).env.deadline));
                Step::Read
            }
            // A step of its own, so a long reply never recurses.
            State::Streaming => Step::Write,
            State::Writing => {
                // The whole reply is with the transport: the request is done.
                self.finish_request(RequestEnd::Replied);
                if self.closing_after_write || !engine!(self).keep_alive() {
                    self.state = State::Closed;
                    self.end.get_or_insert(EndReason::ClientClose);
                    self.answered_close = true;
                    return Step::Close;
                }
                self.state = State::AwaitHead;
                self.idle(io)
            }
            _ => Step::Read,
        }
    }

    /// Back between requests.
    fn idle<I: Io>(&mut self, io: &mut I) -> Step {
        self.first_byte = None;
        self.head_reads = 0;
        if let Some(ex) = self.ex.as_mut().filter(|e| e.body.capacity() > BODY_RETAIN) {
            ex.body.shrink_to(BODY_RETAIN);
        }
        match self.checkpoint() {
            ControlState::Stopping => {
                self.end = Some(EndReason::Drained);
                self.state = State::Closed;
                return Step::Abort;
            }
            ControlState::Draining => {
                self.end = Some(EndReason::Drained);
                self.state = State::Closed;
                return Step::Close;
            }
            _ => {}
        }
        if io.draining() {
            self.end = Some(EndReason::Drained);
            self.state = State::Closed;
            return Step::Close;
        }
        let k = self.keep_alive();
        if io.now().saturating_duration_since(self.accepted_at) >= k.max_age {
            self.end = Some(EndReason::MaxAge);
            self.state = State::Closed;
            return Step::Close;
        }
        // The engine keeps its buffer between requests, so a busy connection
        // allocates nothing; one that stays quiet for `IDLE_TRIM_AFTER` gives
        // its buffers back (D-087). The phase first: it clears the deadline.
        io.set_phase(Phase::Idle);
        io.set_exchange_deadline(Some(io.now() + IDLE_TRIM_AFTER));
        self.trim_armed = true;
        Step::Read
    }

    /// The trim timer fired with no byte of a new head: hands back what an
    /// idle connection does not need. Wiped buffers were zeroed when cleared.
    fn trim_idle<I: Io>(&mut self, io: &mut I) -> Step {
        self.trim_armed = false;
        // An engine with nothing buffered goes whole when a new one can stand
        // in for it (D-155); the next byte makes another.
        if self
            .engine
            .as_mut()
            .is_some_and(|e| e.shrink_idle() && e.fresh_when_idle())
        {
            self.engine = None;
        }
        self.out.shrink(0);
        // The exchange goes whole: its body, reply data, and deferral slot
        // (D-160). Wiped buffers were zeroed when cleared. A token from an
        // earlier request keeps its own reference to the old slot, and its
        // generation is one this connection never gives out again.
        self.ex = None;
        io.set_exchange_deadline(None);
        Step::Read
    }

    /// Feeds input and runs the engine until it needs more or a step is due.
    fn process<I: Io>(&mut self, io: &mut I, input: &[u8]) -> (usize, Step) {
        let mut consumed = 0;
        let max = usize::from(self.limits().max_pipelined_per_wake.max(1));
        let mut served = 0usize;
        loop {
            if consumed < input.len() {
                let fed = engine!(self).feed(&input[consumed..]);
                consumed += fed;
                if fed > 0 && self.state == State::AwaitHead {
                    self.head_reads = self.head_reads.saturating_add(1);
                }
                if fed > 0 && self.state == State::AwaitHead && self.first_byte.is_none() {
                    // The first byte of a head starts the exchange and the
                    // inbound rate. Its deadline starts now, except the first
                    // request's, which runs from accept.
                    let now = io.now();
                    self.first_byte = Some(now);
                    self.trim_armed = false;
                    io.set_phase(Phase::Receiving);
                    if self.seq > 0 {
                        io.set_exchange_deadline(Some(now + self.limits().head_timeout));
                    }
                }
            }
            let event = match engine!(self).poll() {
                Ok(e) => e,
                Err(e) => {
                    self.end = Some(EndReason::ProtocolError);
                    let step = if self.in_request() {
                        self.refuse(io, e.kind, e.status, None, RequestEnd::Refused(e.kind))
                    } else {
                        self.refuse_without_request(io, e.kind, e.status, None)
                    };
                    return (input.len(), step);
                }
            };
            let step = match event {
                EngineEvent::NeedInput => {
                    if consumed < input.len() {
                        // The engine refused bytes while waiting for more:
                        // its buffer is full of a head it cannot finish.
                        self.end = Some(EndReason::ProtocolError);
                        return (
                            input.len(),
                            self.refuse_without_request(io, RefusalKind::TooLarge, 431, None),
                        );
                    }
                    return (consumed, Step::Read);
                }
                EngineEvent::Head => self.on_head(io),
                EngineEvent::Body(bytes) => {
                    let n = bytes.len() as u64;
                    match ex!(self).request.as_mut() {
                        Some(r) => {
                            r.bytes_in = r.bytes_in.saturating_add(n);
                            match r.policy {
                                BodyPolicy::Buffer { max } => {
                                    if (ex!(self).body.len() as u64).saturating_add(n) > max {
                                        self.end = Some(EndReason::ProtocolError);
                                        let step = self.refuse(
                                            io,
                                            RefusalKind::TooLarge,
                                            413,
                                            None,
                                            RequestEnd::Refused(RefusalKind::TooLarge),
                                        );
                                        return (input.len(), step);
                                    }
                                    crate::engine::extend_wiping(
                                        &mut ex!(self).body,
                                        bytes,
                                        self.wipe,
                                    );
                                    None
                                }
                                BodyPolicy::Discard { max } => {
                                    if r.bytes_in.saturating_sub(r.head_bytes) > max {
                                        r.discard_over = true;
                                        Some(self.dispatch(io))
                                    } else {
                                        None
                                    }
                                }
                                BodyPolicy::Stream if r.bytes_in > r.bytes_in_limit => {
                                    self.end = Some(EndReason::ProtocolError);
                                    let step = self.refuse(
                                        io,
                                        RefusalKind::TooLarge,
                                        413,
                                        None,
                                        RequestEnd::Refused(RefusalKind::TooLarge),
                                    );
                                    return (input.len(), step);
                                }
                                BodyPolicy::Stream if self.state == State::ReadBody => {
                                    if self.wipe {
                                        crate::engine::wipe_bytes(&mut ex!(self).body);
                                    }
                                    ex!(self).body.clear();
                                    crate::engine::extend_wiping(
                                        &mut ex!(self).body,
                                        bytes,
                                        self.wipe,
                                    );
                                    Some(self.stream_piece(io, false))
                                }
                                BodyPolicy::Stream => None,
                            }
                        }
                        None => None,
                    }
                }
                EngineEvent::BodyEnd => {
                    if self.in_request() && self.state == State::ReadBody {
                        if self.body_open {
                            self.body_open = false;
                            self.clear_body();
                            Some(self.stream_piece(io, true))
                        } else {
                            Some(self.dispatch(io))
                        }
                    } else {
                        None
                    }
                }
                EngineEvent::AwaitingReply => return (consumed, self.current_step()),
                EngineEvent::Upgraded | EngineEvent::Closed => {
                    if self.state == State::AwaitHead {
                        self.end.get_or_insert(EndReason::ClientClose);
                        self.state = State::Closed;
                        return (input.len(), Step::Close);
                    }
                    return (consumed, self.current_step());
                }
            };
            if let Some(step) = step {
                if self.state == State::Upgraded {
                    // The 101 left: input the HTTP engine has not taken belongs
                    // to the new protocol. net-io hands it back to `on_data`,
                    // which routes the upgraded state (T-21).
                    return (consumed, step);
                }
                match step {
                    Step::Read if self.state == State::AwaitHead => {
                        served += 1;
                        if served >= max {
                            // Fairness: yield to other connections. The
                            // transport flushes and calls `on_writable`, which
                            // continues with input already inside the engine.
                            return (consumed, Step::Write);
                        }
                    }
                    Step::Read if self.state == State::ReadBody && self.body_open => {
                        // A piece of a streamed body was taken and the next is
                        // to be read: pieces count with requests. A piece
                        // leaves nothing to send, so `Write` would come back
                        // at once; `Yield` gives the worker to other
                        // connections for a pass, and `on_writable` goes on
                        // with input already inside the engine (D-176).
                        served += 1;
                        if served >= max {
                            return (consumed, Step::Yield);
                        }
                    }
                    Step::Read => {}
                    other => {
                        let c = if matches!(other, Step::Close | Step::Abort) {
                            input.len()
                        } else {
                            consumed
                        };
                        return (c, other);
                    }
                }
            }
        }
    }

    /// The head is complete: normalization, `head`, admission, checkpoint.
    fn on_head<I: Io>(&mut self, io: &mut I) -> Option<Step> {
        if !self.speak() {
            self.state = State::Closed;
            return Some(Step::Close);
        }
        let now = io.now();
        let control = self.checkpoint();
        if control == ControlState::Stopping {
            self.end = Some(EndReason::Drained);
            self.state = State::Closed;
            return Some(Step::Abort);
        }
        self.refresh_tables();
        let limits = self.limits();
        let shared = &*self.shared;
        let tables = &*self.tables;
        let compiled = tables.profiles.compiled(ex!(self).env.profile);
        let default_policy = compiled.map_or(
            BodyPolicy::Buffer {
                max: limits.max_body,
            },
            |c| c.body,
        );
        // Everything that borrows the engine's head happens in this block, so
        // the borrow ends before any refusal is written.
        let decided = {
            let listener = tables.listeners.get(self.listener).and_then(Option::as_ref);
            let cx = HeadContext {
                client: &self.client,
                #[cfg(feature = "http1")]
                proxy: listener.and_then(|l| l.proxy.as_ref()),
                #[cfg(feature = "http1")]
                declared_scheme: listener.map_or(Scheme::Http, |l| l.declared_scheme),
                resolved: None,
                #[cfg(feature = "http1")]
                proxy_facts: self.proxy_facts.as_deref(),
                tls: self.tls.as_deref(),
                sni_check: listener.is_none_or(|l| l.sni_check),
                #[cfg(feature = "h2")]
                h2_websocket: false,
            };
            let engine: &F::Engine = engine!(self);
            match engine.head() {
                None => None,
                Some(raw) => Some(match shared.family.head(raw, &cx) {
                    Err(e) => Err(e),
                    Ok((head, client)) => {
                        let arrived = self.first_byte.unwrap_or(now);
                        self.seq = self.seq.saturating_add(1);
                        let start = Start {
                            seq: self.seq,
                            client,
                            lane: compiled.map_or(crate::config::DEFAULT_LANE, |c| c.profile.lane),
                            arrived,
                            deadline: arrived + limits.request_timeout,
                            head_reads: self.head_reads,
                            head_len: engine.head_len() as u64,
                            max_body: limits.max_body,
                            policy: default_policy,
                        };
                        Ok(ex!(self).begin(shared, &head, start))
                    }
                }),
            }
        };
        let decision = match decided {
            None => return None,
            Some(Err(e)) => {
                self.end = Some(EndReason::IngressRefused);
                return Some(self.refuse_without_request(io, e.kind, e.status, None));
            }
            Some(Ok(decision)) => decision,
        };
        let gate = Gate {
            control,
            critical: compiled.is_some_and(|c| c.profile.critical),
            worker: io.worker(),
            now,
            declared: engine!(self).declared_length(),
        };
        let expects = engine!(self).expects_continue();
        let policy = match ex!(self).admit(shared, decision, default_policy, &gate) {
            Admission::Proceed(policy) => policy,
            Admission::Upgrade(target) => {
                self.upgrade = Some(Box::new(target));
                BodyPolicy::Buffer { max: 0 }
            }
            Admission::UpgradeLater(target) => {
                self.upgrade_later = Some(Box::new(target));
                BodyPolicy::Buffer { max: 0 }
            }
            Admission::Refuse {
                kind,
                status,
                retry_after,
                end,
                reason,
                keep,
            } => {
                if keep {
                    if let Some(step) = self.refuse_keeping(io, kind, status, retry_after, end) {
                        return Some(step);
                    }
                }
                self.end = Some(reason);
                return Some(self.refuse(io, kind, status, retry_after, end));
            }
            Admission::Kill => return Some(self.kill()),
        };
        // A body that is only dropped gets no 100 Continue: that would
        // invite bytes the service never sees (RFC 9110 section 10.1.1).
        let unasked = expects
            && matches!(policy, BodyPolicy::Discard { .. })
            && engine!(self).declared_length() != Some(0);
        if expects && !unasked && engine!(self).send_continue(&mut self.out).is_ok() {
            let _ = self.flush_partial(io);
        }
        ex!(self).body.clear();
        self.body_open = policy == BodyPolicy::Stream;
        self.state = State::ReadBody;
        io.set_phase(Phase::Receiving);
        io.set_exchange_deadline(Some(ex!(self).env.deadline));
        if control == ControlState::Draining || io.draining() {
            engine!(self).close_after_reply();
        }
        if unasked {
            // A client that waits for the 100 may never send the body, so
            // the service is called now, and the connection closes after the
            // reply: whatever of the body follows is never read.
            if let Some(r) = self.request_mut() {
                r.discard_over = true;
            }
            return Some(self.dispatch(io));
        }
        None
    }

    /// Hands what fits of pending output to the transport without changing state.
    fn flush_partial<I: Io>(&mut self, io: &mut I) -> bool {
        while self.out_sent < self.out.len() {
            let n = io.push(&self.out.as_slice()[self.out_sent..]);
            if n == 0 {
                return false;
            }
            self.out_sent += n;
        }
        self.out.clear(self.wipe);
        self.out_sent = 0;
        true
    }

    /// The request is complete: checkpoint, dispatch, service call.
    fn dispatch<I: Io>(&mut self, io: &mut I) -> Step {
        let _ = self.checkpoint();
        let shared = &*self.shared;
        match shared
            .checkpoint
            .check(&ex!(self).env, CheckpointAt::BeforeDispatch)
        {
            Verdict::Pass => {}
            Verdict::Deny { status } => {
                self.end = Some(EndReason::Denied);
                return self.refuse(io, RefusalKind::Denied, status, None, RequestEnd::Denied);
            }
            Verdict::Kill => return self.kill(),
        }
        if let Some(target) = self.upgrade.take() {
            return self.switch(io, *target);
        }
        let (connection, wipe, streaming) = (self.connection, self.wipe, self.reply_stream);
        self.generation = self.generation.wrapping_add(1);
        let generation = self.generation;
        ex!(self).ready_reply(
            generation,
            shared,
            || io.waker(),
            connection,
            wipe,
            streaming,
        );
        // Every call goes through the dispatcher, a streamed reply's parts
        // (D-162) and a streamed body's pieces (D-164) too, so `Offload`
        // makes each on the pool.
        let mut panicked = false;
        let outcome = {
            let listener = self
                .tables
                .listeners
                .get(self.listener)
                .and_then(Option::as_ref);
            let cx = HeadContext {
                client: &self.client,
                #[cfg(feature = "http1")]
                proxy: listener.and_then(|l| l.proxy.as_ref()),
                #[cfg(feature = "http1")]
                declared_scheme: listener.map_or(Scheme::Http, |l| l.declared_scheme),
                resolved: Some(ex!(self).env.client),
                #[cfg(feature = "http1")]
                proxy_facts: self.proxy_facts.as_deref(),
                tls: self.tls.as_deref(),
                sni_check: listener.is_none_or(|l| l.sni_check),
                #[cfg(feature = "h2")]
                h2_websocket: false,
            };
            let discard = self
                .ex
                .as_ref()
                .and_then(|e| e.request.as_ref())
                .is_some_and(|r| matches!(r.policy, BodyPolicy::Discard { .. }));
            match engine!(self).head() {
                None => None,
                // The client resolved at the head is reused: no second walk.
                Some(raw) => match shared.family.head(raw, &cx) {
                    Err(_) => None,
                    Ok((head, _)) => {
                        let ex = ex!(self);
                        let body: &[u8] = if discard { &[] } else { &ex.body };
                        let request = match self.chunk {
                            Some(last) => shared.family.request_chunk(head, body, last),
                            None => shared.family.request(head, body),
                        };
                        if let Some(s) = &ex.defer {
                            s.enter_call();
                        }
                        let called = exchange::call(shared, &request, &ex.env, &mut ex.reply);
                        if let Some(s) = &ex.defer {
                            s.leave_call(ex.reply.deferred);
                        }
                        panicked = called.panicked;
                        Some(called.outcome)
                    }
                },
            }
        };
        if panicked {
            ex!(self).reply.link = None;
            self.shared
                .observer
                .service_error(&ex!(self).env, "the service panicked");
            self.end = Some(EndReason::ServicePanic);
            return self.refuse(
                io,
                RefusalKind::Internal,
                500,
                None,
                RequestEnd::ServicePanic,
            );
        }
        if ex!(self).reply.pool_full {
            ex!(self).reply.pool_full = false;
            ex!(self).reply.link = None;
            self.end = Some(EndReason::Shed);
            let shed = Shed {
                retry_after: None,
                close: false,
            };
            self.shared.observer.request_shed(&ex!(self).env, &shed);
            return self.refuse(
                io,
                RefusalKind::Busy,
                503,
                Some(Duration::from_secs(1)),
                RequestEnd::Shed,
            );
        }
        let Some(outcome) = outcome else {
            ex!(self).reply.link = None;
            return self.refuse(
                io,
                RefusalKind::Internal,
                500,
                None,
                RequestEnd::Refused(RefusalKind::Internal),
            );
        };
        if ex!(self).env.lane_late {
            self.shared
                .observer
                .service_error(&ex!(self).env, "lane set after head");
        }
        let mid_body = self.chunk == Some(false);
        if ex!(self).reply.deferred {
            // A piece's call may defer too (D-164): the body is not read
            // while the connection waits, and the completion says whether
            // the service wants the next piece.
            if outcome != Outcome::Deferred {
                self.shared.observer.service_error(
                    &ex!(self).env,
                    "reply deferred but call did not return Deferred",
                );
            }
            let worker = ex!(self).env.worker.get();
            let cap = self.limits().max_deferred_per_worker;
            if !self.shared.counters.park(worker, cap) {
                // Past the per-worker cap (T-26): the token can only expire,
                // and the client gets the busy refusal (D-111).
                if mid_body {
                    self.drop_rest_of_body();
                }
                self.cancel_deferred();
                ex!(self).reply.link = None;
                self.end = Some(EndReason::Shed);
                let shed = Shed {
                    retry_after: None,
                    close: true,
                };
                self.shared.observer.request_shed(&ex!(self).env, &shed);
                return self.refuse(
                    io,
                    RefusalKind::Busy,
                    503,
                    Some(Duration::from_secs(1)),
                    RequestEnd::Shed,
                );
            }
            ex!(self).parked = true;
            ex!(self).parked_at = io.now();
            self.count(io, Count::Deferred);
            let until = io.now() + self.limits().reply_timeout;
            self.state = State::Parked {
                generation: ex!(self).generation,
                until,
            };
            io.set_exchange_deadline(None);
            // A completion that arrived while `call` ran is picked up at once.
            // Its step goes back to the caller, whose loop takes the input
            // behind it (D-174).
            if self.slot_has_result() {
                let generation = ex!(self).generation;
                return self.take_reply(io, generation, until);
            }
            return Step::Park { until };
        }
        if outcome == Outcome::More {
            if self.shared.family.reply_stream(&ex!(self).reply.parts) {
                return self.send_part(io, outcome);
            }
            if mid_body {
                return Step::Read;
            }
            self.shared.observer.service_error(
                &ex!(self).env,
                "More returned with nothing left to wait for",
            );
            self.end = Some(EndReason::ServiceClosed);
            return self.refuse(
                io,
                RefusalKind::Internal,
                500,
                None,
                RequestEnd::Refused(RefusalKind::Internal),
            );
        }
        if mid_body {
            self.drop_rest_of_body();
        }
        if outcome == Outcome::Deferred {
            self.shared
                .observer
                .service_error(&ex!(self).env, "Deferred returned without reply.defer()");
            self.end = Some(EndReason::ServiceClosed);
            return self.refuse(
                io,
                RefusalKind::Internal,
                500,
                None,
                RequestEnd::Refused(RefusalKind::Internal),
            );
        }
        self.send_part(io, outcome)
    }

    /// One piece of a streamed body for the service.
    fn stream_piece<I: Io>(&mut self, io: &mut I, last: bool) -> Step {
        self.chunk = Some(last);
        let step = self.dispatch(io);
        self.chunk = None;
        step
    }

    /// The service answered before the body ended: what is left is not read,
    /// so the connection closes after the reply.
    fn drop_rest_of_body(&mut self) {
        self.body_open = false;
        if let Some(r) = self.request_mut() {
            r.discard_over = true;
        }
    }

    fn clear_body(&mut self) {
        if self.wipe {
            crate::engine::wipe_bytes(&mut ex!(self).body);
        }
        ex!(self).body.clear();
    }

    /// Encodes what the service answered: a whole reply or the head of a
    /// stream through `respond`, a later part of a stream here.
    fn send_part<I: Io>(&mut self, io: &mut I, outcome: Outcome) -> Step {
        if !self.reply_stream {
            self.state = State::Writing;
            return self.respond(io, outcome);
        }
        if self
            .shared
            .family
            .take_switch(&mut ex!(self).reply.parts)
            .is_some()
        {
            // A streamed reply cannot switch: its head is a reply's.
            self.shared
                .observer
                .service_error(&ex!(self).env, "upgrade in a streamed reply");
            self.end = Some(EndReason::Refused);
            return self.refuse(
                io,
                RefusalKind::Internal,
                500,
                None,
                RequestEnd::Refused(RefusalKind::Internal),
            );
        }
        let shared = Arc::clone(&self.shared);
        match shared
            .checkpoint
            .check(&ex!(self).env, CheckpointAt::BeforeReply)
        {
            Verdict::Pass => {}
            Verdict::Deny { status } => {
                self.end = Some(EndReason::Denied);
                return self.refuse(io, RefusalKind::Denied, status, None, RequestEnd::Denied);
            }
            Verdict::Kill => return self.kill(),
        }
        let last = outcome != Outcome::More;
        let before = self.out.len();
        if let Err(e) = shared.family.respond_stream(
            engine!(self),
            &mut ex!(self).reply.parts,
            false,
            last,
            0,
            &mut self.out,
        ) {
            let why = shared
                .family
                .reply_fault(&ex!(self).reply.parts)
                .unwrap_or("a reply part could not be encoded");
            shared.observer.service_error(&ex!(self).env, why);
            self.end = Some(EndReason::ServiceClosed);
            return self.refuse(io, e.kind, e.status, None, RequestEnd::Refused(e.kind));
        }
        let written = (self.out.len() - before) as u64;
        if let Some(r) = self.request_mut() {
            r.bytes_out = r.bytes_out.saturating_add(written);
        }
        if last {
            self.reply_stream = false;
            self.state = State::Writing;
            if outcome == Outcome::Close {
                engine!(self).close_after_reply();
                self.closing_after_write = true;
                self.end.get_or_insert(EndReason::ServiceClosed);
            }
        }
        self.flush(io)
    }

    fn slot_has_result(&self) -> bool {
        self.ex
            .as_ref()
            .and_then(|e| e.defer.as_ref())
            .is_some_and(|s| matches!(*s.lock(), SlotState::Completed(..) | SlotState::Dropped(_)))
    }

    /// Encodes and hands over the reply.
    fn respond<I: Io>(&mut self, io: &mut I, outcome: Outcome) -> Step {
        if let Some(subprotocol) = self.shared.family.take_switch(&mut ex!(self).reply.parts) {
            if self.shared.family.reply_stream(&ex!(self).reply.parts) {
                // A streamed reply cannot switch: its head is a reply's.
                self.shared
                    .observer
                    .service_error(&ex!(self).env, "upgrade in a streamed reply");
                self.end = Some(EndReason::Refused);
                return self.refuse(
                    io,
                    RefusalKind::Internal,
                    500,
                    None,
                    RequestEnd::Refused(RefusalKind::Internal),
                );
            }
            return self.late_switch(io, subprotocol);
        }
        let control = self.checkpoint();
        // A borrow, not a clone: every connection shares this `Arc`, and its
        // count is one cache line for all workers.
        let shared = &*self.shared;
        match shared
            .checkpoint
            .check(&ex!(self).env, CheckpointAt::BeforeReply)
        {
            Verdict::Pass => {}
            Verdict::Deny { status } => {
                self.end = Some(EndReason::Denied);
                return self.refuse(io, RefusalKind::Denied, status, None, RequestEnd::Denied);
            }
            Verdict::Kill => return self.kill(),
        }
        let k = self.keep_alive();
        let now = io.now();
        // Keep-alive under pressure (FR-58): above PRESSURE_SHORTEN the next
        // idle wait is `under_pressure`; above PRESSURE_CLOSE the reply closes.
        let pressure = if k.under_pressure.is_zero() || !shared.adaptive_keep_alive {
            0.0
        } else {
            io.pressure()
        };
        let pressured = pressure >= PRESSURE_CLOSE;
        io.set_idle_timeout(if pressure >= PRESSURE_SHORTEN {
            Some(k.under_pressure)
        } else if self.tables_changed {
            // net-io keeps the listener's idle timeout from bind; a reload's
            // value reaches it per connection.
            let behind = self.shared_listener_behind();
            Some(k.idle_for(behind))
        } else {
            None
        });
        // A late upgrade answered without switching closes: early frames the
        // client may have sent sit unread behind the request and could not
        // be told from a next request (0.12.16).
        let mut close = !k.on
            || outcome == Outcome::Close
            || self.upgrade_later.is_some()
            || u64::from(self.seq) >= u64::from(k.max_requests)
            || now.saturating_duration_since(self.accepted_at) >= k.max_age
            || io.draining()
            || pressured
            || matches!(control, ControlState::Draining | ControlState::Shed { .. })
            || self
                .ex
                .as_ref()
                .and_then(|e| e.request.as_ref())
                .is_some_and(|r| r.discard_over);
        if close {
            engine!(self).close_after_reply();
            self.end.get_or_insert(if outcome == Outcome::Close {
                EndReason::ServiceClosed
            } else if u64::from(self.seq) >= u64::from(k.max_requests) {
                EndReason::RequestLimit
            } else if io.draining() || control == ControlState::Draining {
                EndReason::Drained
            } else if now.saturating_duration_since(self.accepted_at) >= k.max_age {
                EndReason::MaxAge
            } else {
                EndReason::ClientClose
            });
        }
        let unix = self.unix_secs(now);
        let streamed = shared.family.reply_stream(&ex!(self).reply.parts);
        let last = outcome != Outcome::More;
        let encoded = if streamed {
            shared.family.respond_stream(
                engine!(self),
                &mut ex!(self).reply.parts,
                true,
                last,
                unix,
                &mut self.out,
            )
        } else {
            shared.family.respond(
                engine!(self),
                &mut ex!(self).reply.parts,
                unix,
                &mut self.out,
            )
        };
        match encoded {
            Ok(status) => {
                let body = if streamed {
                    0
                } else {
                    shared.family.reply_body(&ex!(self).reply.parts).len()
                };
                self.tail = (body > 0).then_some(0);
                let n = (self.out.len() + body) as u64;
                if let Some(r) = self.ex.as_mut().and_then(|e| e.request.as_mut()) {
                    r.status = Some(status);
                    r.bytes_out = n;
                }
            }
            Err(e) => {
                let why = shared
                    .family
                    .reply_fault(&ex!(self).reply.parts)
                    .unwrap_or("reply could not be encoded");
                shared.observer.service_error(&ex!(self).env, why);
                self.end = Some(EndReason::ServiceClosed);
                return self.refuse(io, e.kind, e.status, None, RequestEnd::Refused(e.kind));
            }
        }
        close |= !engine!(self).keep_alive();
        self.closing_after_write = close;
        self.reply_stream = !last && shared.family.reply_stream(&ex!(self).reply.parts);
        self.state = if self.reply_stream {
            State::Streaming
        } else {
            State::Writing
        };
        io.set_exchange_deadline(None);
        io.begin_reply();
        self.flush(io)
    }

    /// Writes a refusal for the current request and keeps the connection for
    /// the next one, as a reply would: an admission shed that did not ask to
    /// close (D-169). `None`, having written nothing, when the connection
    /// must close instead: a body still to come, keep-alive off or used up,
    /// a drain, a shed lane, or the pressure at which every reply closes.
    fn refuse_keeping<I: Io>(
        &mut self,
        io: &mut I,
        kind: RefusalKind,
        status: u16,
        retry_after: Option<Duration>,
        end: RequestEnd,
    ) -> Option<Step> {
        let k = self.keep_alive();
        let now = io.now();
        let pressured = !k.under_pressure.is_zero()
            && self.shared.adaptive_keep_alive
            && io.pressure() >= PRESSURE_CLOSE;
        let control = self.checkpoint();
        if self.reply_stream
            || !k.on
            || u64::from(self.seq) >= u64::from(k.max_requests)
            || now.saturating_duration_since(self.accepted_at) >= k.max_age
            || io.draining()
            || pressured
            || control != ControlState::Normal
        {
            return None;
        }
        self.out.clear(self.wipe);
        self.out_sent = 0;
        self.tail = None;
        let refusal = Refusal {
            kind,
            status,
            retry_after,
        };
        if !engine!(self).refuse_keeping(&refusal, &mut self.out) {
            self.out.clear(self.wipe);
            return None;
        }
        let n = self.out.len() as u64;
        if let Some(r) = self.request_mut() {
            r.status = Some(status);
            r.bytes_out = n;
        }
        let draining = self.draining_now(io);
        self.count(io, Count::Refused { kind, draining });
        self.finish_request(end);
        self.closing_after_write = false;
        self.state = State::Writing;
        io.set_exchange_deadline(None);
        io.begin_reply();
        Some(self.flush(io))
    }

    /// A reply that switches protocols (`HttpReply::upgrade`): only after
    /// `HeadAction::UpgradeLater`, and only once the control line and the
    /// checkpoint pass again, since seconds may have gone by since
    /// admission. Then the switch, with its own handshake checks.
    fn late_switch<I: Io>(&mut self, io: &mut I, subprotocol: Option<Box<str>>) -> Step {
        let Some(target) = self.upgrade_later.take() else {
            self.shared.observer.service_error(
                &ex!(self).env,
                "upgrade on a request that did not ask for one with UpgradeLater",
            );
            self.end = Some(EndReason::Refused);
            return self.refuse(
                io,
                RefusalKind::Internal,
                500,
                None,
                RequestEnd::Refused(RefusalKind::Internal),
            );
        };
        let critical = self
            .tables
            .profiles
            .compiled(self.facts.profile)
            .is_some_and(|c| c.profile.critical);
        let retry = Some(Duration::from_secs(1));
        match self.checkpoint() {
            ControlState::Draining | ControlState::Stopping => {
                self.end = Some(EndReason::Drained);
                return self.refuse(io, RefusalKind::Draining, 503, retry, RequestEnd::Drained);
            }
            ControlState::Lockdown if !critical => {
                self.end = Some(EndReason::Shed);
                return self.refuse(io, RefusalKind::Busy, 503, retry, RequestEnd::Shed);
            }
            ControlState::Shed { from_lane } if ex!(self).env.lane >= from_lane => {
                self.end = Some(EndReason::Shed);
                return self.refuse(io, RefusalKind::Busy, 503, retry, RequestEnd::Shed);
            }
            _ => {}
        }
        match self
            .shared
            .checkpoint
            .check(&ex!(self).env, CheckpointAt::BeforeDispatch)
        {
            Verdict::Pass => {}
            Verdict::Deny { status } => {
                self.end = Some(EndReason::Denied);
                return self.refuse(io, RefusalKind::Denied, status, None, RequestEnd::Denied);
            }
            Verdict::Kill => return self.kill(),
        }
        #[cfg(feature = "ws")]
        let target = {
            let mut target = target;
            let UpgradeTarget::WebSocket(ws) = &mut *target;
            ws.late_subprotocol = subprotocol;
            target
        };
        #[cfg(not(feature = "ws"))]
        let _ = subprotocol;
        self.switch(io, *target)
    }

    /// Writes a refusal for the current request (which reached `head`) and closes.
    fn refuse<I: Io>(
        &mut self,
        io: &mut I,
        kind: RefusalKind,
        status: u16,
        retry_after: Option<Duration>,
        end: RequestEnd,
    ) -> Step {
        if self.reply_stream {
            // The head is on the wire: no refusal can follow it. An abortive
            // close tells the client the body is cut short.
            self.reply_stream = false;
            self.finish_request(end);
            self.state = State::Closed;
            return Step::Abort;
        }
        if let Some(r) = self.request_mut() {
            r.status = Some(if (400..=599).contains(&status) {
                status
            } else {
                500
            });
        }
        self.out.clear(self.wipe);
        self.out_sent = 0;
        self.tail = None;
        let refusal = Refusal {
            kind,
            status,
            retry_after,
        };
        engine!(self).refuse(&refusal, &mut self.out);
        let draining = self.draining_now(io);
        self.count(io, Count::Refused { kind, draining });
        let n = self.out.len() as u64;
        if let Some(r) = self.request_mut() {
            r.bytes_out = n;
        }
        self.finish_request(end);
        self.state = State::Closing;
        io.bound_write(io.now() + self.limits().write_stall);
        io.begin_reply();
        self.flush(io)
    }

    /// Writes a refusal when no request reached `head` and closes.
    fn refuse_without_request<I: Io>(
        &mut self,
        io: &mut I,
        kind: RefusalKind,
        status: u16,
        retry_after: Option<Duration>,
    ) -> Step {
        // A refusal is a reply: the connection is not shed while it goes out.
        let _ = self.speak();
        self.out.clear(self.wipe);
        self.out_sent = 0;
        self.tail = None;
        let refusal = Refusal {
            kind,
            status,
            retry_after,
        };
        engine!(self).refuse(&refusal, &mut self.out);
        let draining = self.draining_now(io);
        self.count(io, Count::Refused { kind, draining });
        match kind {
            RefusalKind::Busy => self.count(io, Count::ShedBeforeRequest),
            RefusalKind::HeadTimeout => self.count(io, Count::TimedOut),
            _ => {}
        }
        self.state = State::Closing;
        // A refusal at open is written before anything is read, while the
        // connection is still idle to net-io, which closes an idle connection
        // without its linger. The request on its way would then draw a reset,
        // and Windows drops a received reply on a reset: the client saw an
        // abort instead of the 503. Sending keeps the linger.
        io.set_phase(Phase::Sending);
        io.bound_write(io.now() + self.limits().write_stall);
        io.begin_reply();
        self.flush(io)
    }

    fn kill(&mut self) -> Step {
        self.end = Some(EndReason::CheckpointKill);
        self.finish_request(RequestEnd::Denied);
        self.out.clear(self.wipe);
        self.out_sent = 0;
        self.tail = None;
        self.state = State::Closed;
        Step::Abort
    }

    /// Whether the deferred reply of `generation` (or its dropped token) has
    /// arrived; if not, the slot is cancelled in the same lock, so a later
    /// `complete` returns `Expired`.
    fn arrived_else_cancel(&mut self, generation: u64) -> bool {
        let Some(slot) = self.ex.as_ref().and_then(|e| e.defer.as_ref()) else {
            return false;
        };
        let mut state = slot.lock();
        if matches!(
            &*state,
            SlotState::Completed(g, ..) | SlotState::Dropped(g) if *g == generation
        ) {
            return true;
        }
        if let SlotState::Completed(_, mut parts, _) =
            core::mem::replace(&mut *state, SlotState::Idle)
        {
            self.shared.family.clear_parts(&mut parts, self.wipe);
        }
        false
    }

    fn cancel_deferred(&mut self) {
        if let Some(slot) = self.ex.as_ref().and_then(|e| e.defer.as_ref()) {
            let left = core::mem::replace(&mut *slot.lock(), SlotState::Idle);
            if let SlotState::Completed(_, mut parts, _) = left {
                // A reply that came and was never sent.
                self.shared.family.clear_parts(&mut parts, self.wipe);
            }
        }
        self.unpark();
    }

    /// Gives back the worker's parked-request place, if this connection holds one.
    fn unpark(&mut self) {
        if let Some(ex) = self.ex.as_mut().filter(|e| e.parked) {
            ex.parked = false;
            self.shared.counters.unpark(self.facts.worker.get());
        }
    }

    /// Ends the current request: `done`, the observer, and admission release, once.
    fn finish_request(&mut self, end: RequestEnd) {
        self.upgrade = None;
        self.upgrade_later = None;
        if !self.in_request() {
            return;
        }
        let live = matches!(
            self.checkpoint(),
            ControlState::Draining | ControlState::Stopping
        );
        self.draining_seen |= live;
        ex!(self).finish(&self.shared, end, self.draining_seen, self.wipe);
    }

    /// The current envelope (tests).
    #[cfg(all(test, feature = "http1"))]
    pub(crate) fn envelope(&self) -> &Envelope {
        &self.ex.as_ref().expect("an exchange").env
    }

    /// A request is in progress. Makes no exchange.
    fn in_request(&self) -> bool {
        self.ex.as_ref().is_some_and(|e| e.request.is_some())
    }

    /// The current request's record, if any. Makes no exchange.
    fn request_mut(&mut self) -> Option<&mut Request> {
        self.ex.as_mut().and_then(|e| e.request.as_mut())
    }
}
