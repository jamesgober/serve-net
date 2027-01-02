//! HTTP/2 over h2-net (D-120): one connection, many streams, each stream an
//! exchange that runs the same steps as an HTTP/1.1 request.
//!
//! h2-net does the protocol: frames, HPACK, flow control, settings, and its
//! attack budgets. This module drives it from the connection's machine:
//! every request goes through the family's head, the service's `head`,
//! the control line, admission, and the checkpoints, and is answered from
//! its reply parts. Without the `h2` feature the entry points below close
//! the connection; nothing selects HTTP/2 then.

#[cfg(not(feature = "h2"))]
use super::{Conn, Io, Step, Timeout};
#[cfg(not(feature = "h2"))]
use crate::engine::{Family, Service};
#[cfg(not(feature = "h2"))]
use crate::hooks::Hooks;

#[cfg(feature = "h2")]
mod imp {
    use std::collections::BTreeMap;
    use std::time::{Duration, Instant};

    use h2_net::ErrorCode;
    use h2_net::conn::{Config, ConnError, Event, PriorityParams, SendError, ServerConn};
    use h2_net::frame::StreamId;
    use http_net::{Method, OwnedRequestHead};

    use super::super::exchange::{self, Admission, Exchange, Gate, Start};
    use super::super::{Conn, Io, Phase, State, Step, Timeout};
    use crate::client::Scheme;
    use crate::config::EngineChoice;
    use crate::engine::{Family, HeadContext, RefusalKind, Service};
    use crate::error::EndReason;
    use crate::hooks::{Checkpoint, CheckpointAt, Hooks, Observer, Shed, Verdict};
    use crate::net::ControlState;
    use crate::reply::SlotState;
    use crate::service::{BodyPolicy, Outcome, RequestEnd};
    use crate::stats::Count;

    /// WebSocket over HTTP/2 (RFC 8441), in `h2/imp/ws.rs`.
    #[cfg(feature = "ws")]
    mod ws;

    /// Exchanges kept for reuse after their stream ends.
    const SPARE: usize = 16;

    pub(crate) struct H2Link<F: Family> {
        conn: ServerConn,
        streams: BTreeMap<u32, H2Stream<F>>,
        spare: Vec<Exchange<F>>,
        dates: http_net::DateCache,
        /// The graceful `GOAWAY` went out.
        shutting_down: bool,
        /// Close once the output is written.
        closing: bool,
        /// The incremental stream served first in the last pass: the next
        /// pass starts after it, so incremental replies of one urgency take
        /// turns (RFC 9218 section 10).
        turn: u32,
        /// The connection is in the drain registry: a tunnel opened on it.
        #[cfg(feature = "ws")]
        ws_registered: bool,
    }

    struct H2Stream<F: Family> {
        ex: Exchange<F>,
        head: OwnedRequestHead,
        policy: BodyPolicy,
        phase: Phase2,
        /// The peer sent `END_STREAM`.
        peer_ended: bool,
        /// The reply is streamed: its parts come from more than one call.
        streamed: bool,
        /// The part being sent is the reply's last.
        last: bool,
        /// A streamed body (`BodyPolicy::Stream`) still goes to the service:
        /// its last piece has not been handed over, and no early answer
        /// dropped the rest.
        body_open: bool,
        /// Body bytes taken from the peer but not yet handed to the service.
        /// Their window stays shut until then: the backpressure that holds a
        /// fast sender to the service's pace.
        held: usize,
        /// The reply's own `priority` field, which the service set: it
        /// outranks the client's signal (RFC 9218 section 8).
        prio: Option<PriorityParams>,
        /// An extended `CONNECT` for `websocket` (RFC 8441): the request
        /// may be upgraded on its stream.
        websocket: bool,
        /// The WebSocket the stream carries once it was upgraded.
        #[cfg(feature = "ws")]
        ws: Option<Box<crate::ws::WsLink>>,
        /// The target of an upgrade decided after `call`
        /// (`HeadAction::UpgradeLater`), until the reply switches or not.
        #[cfg(feature = "ws")]
        late: Option<Box<crate::service::UpgradeTarget>>,
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Phase2 {
        /// Reading the body, until the request deadline.
        Reading,
        /// Waiting for a deferred reply; `part`: a streamed reply's later
        /// part, after the head left (D-162).
        Parked { until: Instant, part: bool },
        /// The head left; `sent` bytes of the body (or of a streamed
        /// reply's current part) went out. A stream whose windows stay shut
        /// past `stall` is reset.
        Sending { sent: usize, stall: Instant },
        /// A streamed reply's part was all taken: the service owes the next.
        Next,
        /// The stream carries a WebSocket (RFC 8441) until its close.
        #[cfg(feature = "ws")]
        Tunnel,
    }

    /// Why a sized stream's next part may not leave: more than the declared
    /// length, or a last part that leaves it short. `None` for a chunked
    /// stream, or one that adds up.
    fn sized_fault(
        sized: Option<u64>,
        sent: u64,
        part: usize,
        last: bool,
        head_only: bool,
    ) -> Option<&'static str> {
        let len = sized?;
        let total = sent.saturating_add(part as u64);
        if total > len {
            Some("a sized reply sent more than its length")
        } else if last && total < len && !head_only {
            Some("a sized reply ended short of its length")
        } else {
            None
        }
    }

    impl<F: Family, S: Service<F>, H: Hooks> Conn<F, S, H> {
        /// Whether this connection speaks HTTP/2: the profile picks the engine
        /// by ALPN, the handshake said `h2`, and the family speaks HTTP/2.
        pub(crate) fn wants_h2(&self) -> bool {
            let by_alpn = self
                .compiled()
                .is_some_and(|c| c.profile.engine == EngineChoice::Http1OrH2ByAlpn);
            let h2 = self
                .tls
                .as_deref()
                .and_then(|t| t.alpn())
                .is_some_and(|p| p == b"h2");
            by_alpn && h2
        }

        /// Whether this connection's profile takes cleartext HTTP/2 when the
        /// first bytes are its preface.
        pub(crate) fn by_preface(&self) -> bool {
            self.compiled()
                .is_some_and(|c| c.profile.engine == EngineChoice::Http1OrH2ByPreface)
        }

        /// Prior knowledge (RFC 9113 section 3.3): on a profile that takes
        /// cleartext HTTP/2, the first 24 bytes say which protocol this
        /// connection speaks. `None` means HTTP/1.1 goes on.
        pub(crate) fn h2_sniff<I: Io>(
            &mut self,
            io: &mut I,
            input: &[u8],
        ) -> Option<(usize, Step)> {
            if !self.by_preface() {
                return None;
            }
            match http_net::is_h2_preface(input) {
                None => Some((0, Step::Read)),
                Some(true) => {
                    let step = self.h2_open(io);
                    if matches!(step, Step::Close | Step::Abort) {
                        return Some((input.len(), step));
                    }
                    let (n, step) = self.h2_drive(io, input);
                    self.count(io, Count::BytesIn(n as u64));
                    Some((n, step))
                }
                Some(false) => None,
            }
        }

        /// Opens the HTTP/2 side: the server's settings go out at once.
        pub(crate) fn h2_open<I: Io>(&mut self, io: &mut I) -> Step {
            let limits = self.limits();
            let header_list = u32::try_from(limits.engine.max_header_bytes()).unwrap_or(u32::MAX);
            let config = Config::new()
                .max_header_list_size(header_list)
                .stream_window(u32::try_from(limits.max_body.min(256 * 1024)).unwrap_or(256 * 1024))
                .max_output(limits.max_pending_output)
                // Extended CONNECT is offered only where an upgrade can
                // follow it.
                .connect_protocol(cfg!(feature = "ws"));
            self.h2 = Some(Box::new(H2Link {
                conn: ServerConn::new(config),
                streams: BTreeMap::new(),
                spare: Vec::new(),
                dates: http_net::DateCache::new(),
                shutting_down: false,
                closing: false,
                turn: 0,
                #[cfg(feature = "ws")]
                ws_registered: false,
            }));
            self.state = State::Http2;
            io.set_phase(Phase::Idle);
            io.set_exchange_deadline(None);
            self.h2_drive(io, &[]).1
        }

        /// Takes the link out, runs `f` on it, and puts it back.
        fn with_link<R>(&mut self, f: impl FnOnce(&mut Self, &mut H2Link<F>) -> R) -> Option<R> {
            let mut link = self.h2.take()?;
            let r = f(self, &mut link);
            self.h2 = Some(link);
            Some(r)
        }

        /// Bytes arrived (or none, to run what is pending).
        pub(crate) fn h2_drive<I: Io>(&mut self, io: &mut I, input: &[u8]) -> (usize, Step) {
            self.with_link(|this, link| {
                let mut taken = 0;
                loop {
                    let n = link.conn.feed(input.get(taken..).unwrap_or_default());
                    taken += n;
                    if let Err(e) = this.h2_events(io, link) {
                        this.h2_failed(link, e);
                        break;
                    }
                    if n == 0 || taken >= input.len() {
                        break;
                    }
                }
                this.h2_control(link);
                this.h2_resume_sending(io, link);
                (taken, this.h2_flush(io, link))
            })
            .unwrap_or((input.len(), Step::Close))
        }

        /// Hands every event h2-net has to the right stream.
        fn h2_events<I: Io>(&mut self, io: &mut I, link: &mut H2Link<F>) -> Result<(), ConnError> {
            loop {
                let mut release = None;
                let mut complete = None;
                // A dropped body past its limit: its bytes go back to the
                // connection's window only, so the stream's stays shut and
                // the client cannot keep sending into nothing until the
                // reply; the other streams get the window back.
                let mut dropped = false;
                match link.conn.poll()? {
                    None => return Ok(()),
                    Some(Event::Request {
                        stream,
                        head,
                        end_stream,
                        ..
                    }) => self.h2_request(io, link, stream, head, end_stream),
                    Some(Event::Data {
                        stream,
                        data,
                        end_stream,
                    }) => {
                        let id = stream.value();
                        let mut free = data.len();
                        #[cfg(feature = "ws")]
                        if let Some(st) = link
                            .streams
                            .get_mut(&id)
                            .filter(|s| s.phase == Phase2::Tunnel)
                        {
                            // Held until ws-net takes it.
                            Self::h2_ws_data(st, data, end_stream, self.wipe);
                            continue;
                        }
                        if let Some(st) = link.streams.get_mut(&id) {
                            let taken = take_body(st, data, self.wipe);
                            if taken != Taken::Over && st.body_open {
                                // Held for the service: released once it
                                // has the piece.
                                st.held = st.held.saturating_add(data.len());
                                free = 0;
                            }
                            if end_stream {
                                st.peer_ended = true;
                            }
                            complete = Some((id, taken, end_stream));
                            dropped = taken == Taken::Past;
                        }
                        release = Some((stream, free));
                    }
                    Some(Event::Trailers { stream, .. }) => {
                        let id = stream.value();
                        if let Some(st) = link.streams.get_mut(&id) {
                            st.peer_ended = true;
                            complete = Some((id, Taken::Fits, true));
                        }
                    }
                    Some(Event::Reset { stream, .. }) => {
                        self.h2_end_stream(link, stream.value(), RequestEnd::PeerGone);
                    }
                    Some(_) => {}
                }
                if let Some((stream, n)) = release {
                    // The bytes were copied (or dropped): the window opens again.
                    if n > 0 && dropped {
                        link.conn.discard(stream, n);
                    } else if n > 0 {
                        link.conn.release(stream, n);
                    }
                }
                if let Some((id, taken, ended)) = complete {
                    let Some(st) = link.streams.get(&id) else {
                        continue;
                    };
                    // A streamed body's bytes wait for the pass after the
                    // input (`h2_resume_sending`): what one read brought is
                    // one piece, however many frames carried it.
                    if taken == Taken::Over {
                        self.h2_too_large(io, link, id);
                    } else if taken == Taken::Past {
                        // A dropped body past its limit: the service is
                        // called now, as over HTTP/1.1, once. Its reply goes
                        // out whole and the stream is reset with NO_ERROR
                        // (`h2_end_stream`); the connection stays. Bytes that
                        // come meanwhile are dropped and give back the
                        // connection's window only (`discard`): the stream's
                        // stays shut, and the other streams never wait.
                        if st.phase == Phase2::Reading {
                            self.h2_dispatch(io, link, id, None);
                        }
                    } else if !st.body_open
                        && ended
                        && st.phase == Phase2::Reading
                        && st.policy != BodyPolicy::Stream
                    {
                        self.h2_dispatch(io, link, id, None);
                    }
                }
            }
        }

        /// A new request: the head view, `head`, admission, the checkpoint.
        fn h2_request<I: Io>(
            &mut self,
            io: &mut I,
            link: &mut H2Link<F>,
            stream: StreamId,
            head: OwnedRequestHead,
            end_stream: bool,
        ) {
            let id = stream.value();
            // Shed before its first stream (D-131): not processed, so the
            // client may send it again on another connection.
            if !self.speak() {
                link.conn.reset(stream, ErrorCode::REFUSED_STREAM);
                return;
            }
            let now = io.now();
            let control = self.checkpoint();
            if control == ControlState::Stopping {
                link.conn.reset(stream, ErrorCode::REFUSED_STREAM);
                return;
            }
            // An extended CONNECT (RFC 8441): `websocket` may be upgraded;
            // any other protocol is not served here.
            let websocket = match link.conn.protocol(stream) {
                None => false,
                Some(p) if p == b"websocket" => true,
                Some(_) => {
                    let _ = link
                        .conn
                        .send_headers(stream, 501, &[("content-length", b"0")], true);
                    if !end_stream {
                        link.conn.reset(stream, ErrorCode::NO_ERROR);
                    }
                    let draining = self.draining_now(io);
                    self.count(
                        io,
                        Count::Refused {
                            kind: RefusalKind::Malformed,
                            draining,
                        },
                    );
                    return;
                }
            };
            self.refresh_tables();
            let limits = self.limits();
            let shared = &*self.shared;
            let tables = &*self.tables;
            let compiled = tables.profiles.compiled(self.facts.profile);
            let default_policy = compiled.map_or(
                BodyPolicy::Buffer {
                    max: limits.max_body,
                },
                |c| c.body,
            );
            let mut ex = link.spare.pop().unwrap_or_else(|| {
                let env = crate::conn::fresh_envelope(
                    self.facts,
                    (self.connection, self.client, self.accepted_at),
                    &self.tls,
                );
                let mut ex = Exchange::new(env, shared.family.new_parts());
                // A stream's call goes to the offload pool as an HTTP/1.1
                // request's does (D-161).
                ex.reply.job.clone_from(&self.job);
                ex
            });
            let decided = {
                let listener = tables.listeners.get(self.listener).and_then(Option::as_ref);
                let cx = HeadContext {
                    client: &self.client,
                    proxy: listener.and_then(|l| l.proxy.as_ref()),
                    declared_scheme: listener.map_or(Scheme::Http, |l| l.declared_scheme),
                    resolved: None,
                    proxy_facts: self.proxy_facts.as_deref(),
                    tls: self.tls.as_deref(),
                    sni_check: listener.is_none_or(|l| l.sni_check),
                    h2_websocket: websocket,
                };
                let view = head.view();
                let head_len = view.raw().bytes().len() as u64;
                match shared.family.h2_head(view, &cx) {
                    None => None,
                    Some(Err(e)) => Some(Err(e)),
                    Some(Ok((fhead, client))) => {
                        self.seq = self.seq.saturating_add(1);
                        let start = Start {
                            seq: id,
                            client,
                            lane: compiled.map_or(crate::config::DEFAULT_LANE, |c| c.profile.lane),
                            arrived: now,
                            deadline: now + limits.request_timeout,
                            head_reads: 1,
                            head_len,
                            max_body: limits.max_body,
                            policy: default_policy,
                        };
                        Some(Ok(ex.begin(shared, &fhead, start)))
                    }
                }
            };
            let decision = match decided {
                None => {
                    // A family without HTTP/2 never gets here (`wants_h2`).
                    link.conn.reset(stream, ErrorCode::INTERNAL_ERROR);
                    link.spare.push(ex);
                    return;
                }
                Some(Err(e)) => {
                    // Refused before `head` (a misdirected request, a bad
                    // forwarded header): the status, and the stream ends.
                    let _ = link.conn.send_headers(stream, e.status, &[], true);
                    if !end_stream {
                        link.conn.reset(stream, ErrorCode::NO_ERROR);
                    }
                    let draining = self.draining_now(io);
                    self.count(
                        io,
                        Count::Refused {
                            kind: e.kind,
                            draining,
                        },
                    );
                    link.spare.push(ex);
                    return;
                }
                Some(Ok(d)) => d,
            };
            let declared = head.view().content_length();
            let gate = Gate {
                control,
                critical: compiled.is_some_and(|c| c.profile.critical),
                worker: io.worker(),
                now,
                declared,
            };
            let admission = ex.admit(shared, decision, default_policy, &gate);
            let st = H2Stream {
                ex,
                head,
                policy: default_policy,
                phase: Phase2::Reading,
                peer_ended: end_stream,
                streamed: false,
                last: false,
                body_open: false,
                held: 0,
                prio: None,
                websocket,
                #[cfg(feature = "ws")]
                ws: None,
                #[cfg(feature = "ws")]
                late: None,
            };
            let _ = link.streams.insert(id, st);
            match admission {
                Admission::Proceed(policy) => {
                    // An extended CONNECT the service does not upgrade has no
                    // body to wait for: what follows on its stream would be
                    // the tunnel's (RFC 8441 section 5). It is answered now.
                    let policy = if websocket {
                        BodyPolicy::Buffer { max: 0 }
                    } else {
                        policy
                    };
                    let stream_body = policy == BodyPolicy::Stream;
                    if let Some(st) = link.streams.get_mut(&id) {
                        st.policy = policy;
                        st.body_open = stream_body;
                        st.ex.body.clear();
                    }
                    // A streamed body goes to the service from
                    // `h2_resume_sending`; a bodiless one still gets its one
                    // (empty) last piece there, as over HTTP/1.1.
                    if !stream_body && (end_stream || websocket) {
                        self.h2_dispatch(io, link, id, None);
                    }
                }
                #[cfg(feature = "ws")]
                Admission::Upgrade(target) => self.h2_ws_switch(io, link, id, target),
                #[cfg(not(feature = "ws"))]
                Admission::Upgrade(target) => match target {},
                // Checked before admission as an extended CONNECT for
                // `websocket`: no body, so `call` runs now.
                #[cfg(feature = "ws")]
                Admission::UpgradeLater(target) => {
                    if let Some(st) = link.streams.get_mut(&id) {
                        st.policy = BodyPolicy::Buffer { max: 0 };
                        st.late = Some(Box::new(target));
                        st.ex.body.clear();
                    }
                    self.h2_dispatch(io, link, id, None);
                }
                #[cfg(not(feature = "ws"))]
                Admission::UpgradeLater(target) => match target {},
                Admission::Refuse {
                    kind,
                    status,
                    retry_after,
                    end,
                    ..
                } => self.h2_refuse(io, link, id, kind, status, retry_after, end),
                Admission::Kill => self.h2_kill(link),
            }
        }

        /// The request is complete, or (`chunk`, `Some(last)`) a piece of a
        /// streamed body is in: the checkpoint, the service, the reply.
        fn h2_dispatch<I: Io>(
            &mut self,
            io: &mut I,
            link: &mut H2Link<F>,
            id: u32,
            chunk: Option<bool>,
        ) {
            let _ = self.checkpoint();
            let shared = &*self.shared;
            let Some(st) = link.streams.get_mut(&id) else {
                return;
            };
            match shared
                .checkpoint
                .check(&st.ex.env, CheckpointAt::BeforeDispatch)
            {
                Verdict::Pass => {}
                Verdict::Deny { status } => {
                    self.h2_refuse(
                        io,
                        link,
                        id,
                        RefusalKind::Denied,
                        status,
                        None,
                        RequestEnd::Denied,
                    );
                    return;
                }
                Verdict::Kill => {
                    self.h2_kill(link);
                    return;
                }
            }
            let called = self.h2_call(io, link, id, false, chunk);
            let mid_body = chunk == Some(false);
            let shared = &*self.shared;
            let Some(st) = link.streams.get_mut(&id) else {
                return;
            };
            let Some(called) = called else {
                st.ex.reply.link = None;
                self.h2_refuse(
                    io,
                    link,
                    id,
                    RefusalKind::Internal,
                    500,
                    None,
                    RequestEnd::Refused(RefusalKind::Internal),
                );
                return;
            };
            if called.panicked {
                st.ex.reply.link = None;
                shared
                    .observer
                    .service_error(&st.ex.env, "the service panicked");
                self.h2_refuse(
                    io,
                    link,
                    id,
                    RefusalKind::Internal,
                    500,
                    None,
                    RequestEnd::ServicePanic,
                );
                return;
            }
            if st.ex.reply.pool_full {
                st.ex.reply.pool_full = false;
                st.ex.reply.link = None;
                let shed = Shed {
                    retry_after: None,
                    close: false,
                };
                shared.observer.request_shed(&st.ex.env, &shed);
                self.h2_refuse(
                    io,
                    link,
                    id,
                    RefusalKind::Busy,
                    503,
                    Some(Duration::from_secs(1)),
                    RequestEnd::Shed,
                );
                return;
            }
            if st.ex.env.lane_late {
                shared
                    .observer
                    .service_error(&st.ex.env, "lane set after head");
            }
            if st.ex.reply.deferred {
                // A piece's call may defer too (D-164): the body's next
                // piece waits for the completion.
                if called.outcome != Outcome::Deferred {
                    shared.observer.service_error(
                        &st.ex.env,
                        "reply deferred but call did not return Deferred",
                    );
                }
                self.h2_park(io, link, id, false);
                return;
            }
            if called.outcome == Outcome::More
                && mid_body
                && !shared.family.reply_stream(&st.ex.reply.parts)
            {
                // The service waits for the body's next piece.
                return;
            }
            if mid_body && called.outcome != Outcome::More {
                // Answered before the body ended: the rest is not read, and
                // the stream is reset with NO_ERROR once the reply is out.
                drop_rest(link, id, self.wipe);
            }
            match called.outcome {
                Outcome::Deferred => {
                    if let Some(st) = link.streams.get(&id) {
                        self.shared
                            .observer
                            .service_error(&st.ex.env, "Deferred returned without reply.defer()");
                    }
                    self.h2_refuse(
                        io,
                        link,
                        id,
                        RefusalKind::Internal,
                        500,
                        None,
                        RequestEnd::Refused(RefusalKind::Internal),
                    );
                }
                outcome => self.h2_respond(io, link, id, outcome),
            }
        }

        /// Parks a stream whose call deferred its reply; `part`: a streamed
        /// reply's later part, whose head already left. Past the worker's
        /// cap the first call gets the busy refusal and a part resets the
        /// stream. A completion that arrived while `call` ran is taken now.
        fn h2_park<I: Io>(&mut self, io: &mut I, link: &mut H2Link<F>, id: u32, part: bool) {
            let Some(st) = link.streams.get(&id) else {
                return;
            };
            let worker = st.ex.env.worker.get();
            let cap = self.limits().max_deferred_per_worker;
            if !self.shared.counters.park(worker, cap) {
                self.h2_cancel_deferred(link, id);
                if let Some(st) = link.streams.get_mut(&id) {
                    st.ex.reply.link = None;
                    let shed = Shed {
                        retry_after: None,
                        close: true,
                    };
                    self.shared.observer.request_shed(&st.ex.env, &shed);
                }
                if part {
                    let draining = self.draining_now(io);
                    self.count(
                        io,
                        Count::Refused {
                            kind: RefusalKind::Busy,
                            draining,
                        },
                    );
                    self.h2_abort_stream(link, id, ErrorCode::CANCEL, RequestEnd::Shed);
                } else {
                    self.h2_refuse(
                        io,
                        link,
                        id,
                        RefusalKind::Busy,
                        503,
                        Some(Duration::from_secs(1)),
                        RequestEnd::Shed,
                    );
                }
                return;
            }
            let until = io.now() + self.limits().reply_timeout;
            if let Some(st) = link.streams.get_mut(&id) {
                st.ex.parked = true;
                st.ex.parked_at = io.now();
                st.phase = Phase2::Parked { until, part };
            }
            self.count(io, Count::Deferred);
            if let Some(generation) = link.streams.get(&id).map(|s| s.ex.generation) {
                self.h2_take_completion(io, link, id, generation);
            }
        }

        /// Runs the service for a stream: its first call, or (`streaming`)
        /// the call for a streamed reply's next part, or (`chunk`) the call
        /// for a streamed body's piece. A streamed body's pieces stay on the
        /// worker; every other call goes through the dispatcher (D-162).
        /// `None` when the family has no HTTP/2 view of the head.
        fn h2_call<I: Io>(
            &mut self,
            io: &mut I,
            link: &mut H2Link<F>,
            id: u32,
            streaming: bool,
            chunk: Option<bool>,
        ) -> Option<exchange::Called> {
            let shared = &*self.shared;
            let st = link.streams.get_mut(&id)?;
            let (connection, wipe) = (self.connection, self.wipe);
            self.generation = self.generation.wrapping_add(1);
            st.ex.ready_reply(
                self.generation,
                shared,
                || io.waker(),
                connection,
                wipe,
                streaming,
            );
            let listener = self
                .tables
                .listeners
                .get(self.listener)
                .and_then(Option::as_ref);
            let cx = HeadContext {
                client: &self.client,
                proxy: listener.and_then(|l| l.proxy.as_ref()),
                declared_scheme: listener.map_or(Scheme::Http, |l| l.declared_scheme),
                resolved: Some(st.ex.env.client),
                proxy_facts: self.proxy_facts.as_deref(),
                tls: self.tls.as_deref(),
                sni_check: listener.is_none_or(|l| l.sni_check),
                h2_websocket: st.websocket,
            };
            let discard = matches!(st.policy, BodyPolicy::Discard { .. });
            match shared.family.h2_head(st.head.view(), &cx) {
                Some(Ok((fhead, _))) => {
                    let body: &[u8] = if discard { &[] } else { &st.ex.body };
                    let request = match chunk {
                        Some(last) => shared.family.request_chunk(fhead, body, last),
                        None => shared.family.request(fhead, body),
                    };
                    // A completion inside the call is taken by `h2_park`
                    // right after it, with no wake (D-174).
                    if let Some(s) = &st.ex.defer {
                        s.enter_call();
                    }
                    let called = exchange::call(shared, &request, &st.ex.env, &mut st.ex.reply);
                    if let Some(s) = &st.ex.defer {
                        s.leave_call(st.ex.reply.deferred);
                    }
                    Some(called)
                }
                _ => None,
            }
        }

        /// Hands a streamed body's waiting bytes to the service, then its
        /// (empty) last piece once the peer ended the stream: the same
        /// sequence of calls as over HTTP/1.1. Runs only while no reply part
        /// is on its way; the bytes' window opens once the service has them.
        fn h2_feed<I: Io>(&mut self, io: &mut I, link: &mut H2Link<F>, id: u32) {
            loop {
                let Some(st) = link.streams.get_mut(&id) else {
                    return;
                };
                if !piece_ready(st) || !matches!(st.phase, Phase2::Reading | Phase2::Next) {
                    return;
                }
                let last = st.ex.body.is_empty();
                if last {
                    st.body_open = false;
                }
                let held = core::mem::take(&mut st.held);
                if st.phase == Phase2::Next {
                    self.h2_next_part(io, link, id, Some(last));
                } else {
                    self.h2_dispatch(io, link, id, Some(last));
                }
                if let Some(st) = link.streams.get_mut(&id) {
                    if self.wipe {
                        crate::engine::wipe_bytes(&mut st.ex.body);
                    }
                    st.ex.body.clear();
                }
                if held > 0 {
                    link.conn.release(StreamId::masked(id), held);
                }
                if last {
                    return;
                }
            }
        }

        /// A body went over its limit: the 413 while no reply has started,
        /// a reset once one has.
        fn h2_too_large<I: Io>(&mut self, io: &mut I, link: &mut H2Link<F>, id: u32) {
            let head_out = link.streams.get(&id).is_some_and(|s| {
                matches!(
                    s.phase,
                    Phase2::Sending { .. } | Phase2::Next | Phase2::Parked { part: true, .. }
                )
            });
            self.h2_cancel_deferred(link, id);
            if head_out {
                let draining = self.draining_now(io);
                self.count(
                    io,
                    Count::Refused {
                        kind: RefusalKind::TooLarge,
                        draining,
                    },
                );
                self.h2_abort_stream(
                    link,
                    id,
                    ErrorCode::CANCEL,
                    RequestEnd::Refused(RefusalKind::TooLarge),
                );
            } else {
                self.h2_refuse(
                    io,
                    link,
                    id,
                    RefusalKind::TooLarge,
                    413,
                    None,
                    RequestEnd::Refused(RefusalKind::TooLarge),
                );
            }
        }

        /// Asks the service for a streamed reply's next part, once the last
        /// part was all taken: the windows are the backpressure, so a client
        /// that reads slowly holds the service back and not memory.
        /// With `chunk`, the call carries a streamed body's piece, and the
        /// dispatch checkpoint runs first, as for every piece.
        fn h2_next_part<I: Io>(
            &mut self,
            io: &mut I,
            link: &mut H2Link<F>,
            id: u32,
            chunk: Option<bool>,
        ) {
            let _ = self.checkpoint();
            if chunk.is_some() {
                let Some(st) = link.streams.get(&id) else {
                    return;
                };
                match self
                    .shared
                    .checkpoint
                    .check(&st.ex.env, CheckpointAt::BeforeDispatch)
                {
                    Verdict::Pass => {}
                    Verdict::Deny { .. } => {
                        // The head is out: no refusal can follow it.
                        self.h2_abort_stream(link, id, ErrorCode::CANCEL, RequestEnd::Denied);
                        return;
                    }
                    Verdict::Kill => {
                        self.h2_kill(link);
                        return;
                    }
                }
            }
            let called = self.h2_call(io, link, id, true, chunk);
            let Some(st) = link.streams.get_mut(&id) else {
                return;
            };
            let fault = match &called {
                None => Some((
                    "a reply part could not be encoded",
                    RequestEnd::Refused(RefusalKind::Internal),
                )),
                Some(c) if c.panicked => Some(("the service panicked", RequestEnd::ServicePanic)),
                Some(c) if !st.ex.reply.deferred && c.outcome == Outcome::Deferred => Some((
                    "Deferred returned without reply.defer()",
                    RequestEnd::Refused(RefusalKind::Internal),
                )),
                Some(_) => None,
            };
            if let Some((why, end)) = fault {
                st.ex.reply.link = None;
                self.shared.observer.service_error(&st.ex.env, why);
                self.h2_cancel_deferred(link, id);
                self.h2_abort_stream(link, id, ErrorCode::INTERNAL_ERROR, end);
                return;
            }
            if st.ex.reply.deferred {
                // The part comes through the token (D-162).
                self.h2_park(io, link, id, true);
                return;
            }
            let outcome = called.map_or(Outcome::Close, |c| c.outcome);
            if chunk == Some(false) && outcome != Outcome::More {
                drop_rest(link, id, self.wipe);
            }
            self.h2_part(io, link, id, outcome);
        }

        /// A streamed reply's later part: the checkpoint, the length check,
        /// then as much as the windows take.
        fn h2_part<I: Io>(&mut self, io: &mut I, link: &mut H2Link<F>, id: u32, outcome: Outcome) {
            let last = outcome != Outcome::More;
            let Some(st) = link.streams.get(&id) else {
                return;
            };
            match self
                .shared
                .checkpoint
                .check(&st.ex.env, CheckpointAt::BeforeReply)
            {
                Verdict::Pass => {}
                Verdict::Deny { .. } => {
                    // The head is out: no refusal can follow it.
                    self.h2_abort_stream(link, id, ErrorCode::CANCEL, RequestEnd::Denied);
                    return;
                }
                Verdict::Kill => {
                    self.h2_kill(link);
                    return;
                }
            }
            let shared = &*self.shared;
            let Some(reply) = shared.family.h2_reply(&st.ex.reply.parts) else {
                return;
            };
            if let Some(why) = sized_fault(reply.sized, reply.sent, reply.body.len(), last, false) {
                shared.observer.service_error(&st.ex.env, why);
                self.h2_abort_stream(
                    link,
                    id,
                    ErrorCode::INTERNAL_ERROR,
                    RequestEnd::Refused(RefusalKind::Internal),
                );
                return;
            }
            let now = io.now();
            let stall = now + self.limits().write_stall;
            if let Some(st) = link.streams.get_mut(&id) {
                st.phase = Phase2::Sending { sent: 0, stall };
                st.last = last;
            }
            if last && outcome == Outcome::Close && !link.shutting_down {
                link.conn.shutdown();
                link.shutting_down = true;
                self.end.get_or_insert(EndReason::ServiceClosed);
            }
            self.h2_send_body(link, id, now);
        }

        /// Resets one stream whose head already left; the connection goes on.
        fn h2_abort_stream(
            &mut self,
            link: &mut H2Link<F>,
            id: u32,
            code: ErrorCode,
            end: RequestEnd,
        ) {
            link.conn.reset(StreamId::masked(id), code);
            self.h2_end_stream(link, id, end);
        }

        /// Writes the reply the service built: the head, then as much of the
        /// body (or of a streamed reply's first part) as the windows allow.
        fn h2_respond<I: Io>(
            &mut self,
            io: &mut I,
            link: &mut H2Link<F>,
            id: u32,
            outcome: Outcome,
        ) {
            let last = outcome != Outcome::More;
            let Some(st) = link.streams.get_mut(&id) else {
                return;
            };
            if let Some(subprotocol) = self.shared.family.take_switch(&mut st.ex.reply.parts) {
                #[cfg(feature = "ws")]
                {
                    if self.shared.family.reply_stream(&st.ex.reply.parts) {
                        return self.h2_ws_internal(io, link, id, "upgrade in a streamed reply");
                    }
                    return self.h2_late_switch(io, link, id, subprotocol);
                }
                #[cfg(not(feature = "ws"))]
                {
                    let _ = subprotocol;
                    self.shared
                        .observer
                        .service_error(&st.ex.env, "upgrade on a request that did not ask for one");
                    return self.h2_refuse(
                        io,
                        link,
                        id,
                        RefusalKind::Internal,
                        500,
                        None,
                        RequestEnd::Refused(RefusalKind::Internal),
                    );
                }
            }
            // A reply that does not switch: the stream is an ordinary one now.
            #[cfg(feature = "ws")]
            {
                st.late = None;
            }
            let Some(st) = link.streams.get(&id) else {
                return;
            };
            match self
                .shared
                .checkpoint
                .check(&st.ex.env, CheckpointAt::BeforeReply)
            {
                Verdict::Pass => {}
                Verdict::Deny { status } => {
                    self.h2_refuse(
                        io,
                        link,
                        id,
                        RefusalKind::Denied,
                        status,
                        None,
                        RequestEnd::Denied,
                    );
                    return;
                }
                Verdict::Kill => {
                    self.h2_kill(link);
                    return;
                }
            }
            let unix = self.unix_secs(io.now());
            let shared = &*self.shared;
            let Some(reply) = shared.family.h2_reply(&st.ex.reply.parts) else {
                return;
            };
            // h2-net ends these with the head and sends no body.
            let head_only =
                st.head.view().method() == Method::Head || matches!(reply.status, 204 | 304);
            let framed = reply
                .fields
                .iter()
                .any(|(n, _)| n.eq_ignore_ascii_case("content-length"));
            let fault = if reply.invalid || (reply.streamed && framed) {
                Some("reply could not be encoded")
            } else if !reply.streamed && !last {
                Some("More returned with nothing left to wait for")
            } else if reply.streamed {
                sized_fault(reply.sized, reply.sent, reply.body.len(), last, head_only)
            } else {
                None
            };
            if let Some(why) = fault {
                shared.observer.service_error(&st.ex.env, why);
                self.h2_refuse(
                    io,
                    link,
                    id,
                    RefusalKind::Internal,
                    500,
                    None,
                    RequestEnd::Refused(RefusalKind::Internal),
                );
                return;
            }
            let date = link.dates.update(unix).as_str().as_bytes().to_vec();
            let retry = reply.retry_after.map(|s| s.to_string());
            let mut fields: Vec<(&str, &[u8])> = Vec::with_capacity(reply.fields.len() + 3);
            fields.extend(reply.fields.iter().copied());
            if !fields.iter().any(|(n, _)| n.eq_ignore_ascii_case("date")) {
                fields.push(("date", &date));
            }
            if let Some(r) = &retry {
                fields.push(("retry-after", r.as_bytes()));
            }
            let body_len = reply.body.len();
            // A HEAD reply keeps its content-length. A streamed reply has one
            // only when sized; h2-net then holds the body to it as well.
            let len = if reply.streamed {
                reply.sized.map(|n| n.to_string())
            } else {
                (!framed).then(|| body_len.to_string())
            };
            if let Some(len) = &len {
                fields.push(("content-length", len.as_bytes()));
            }
            let status = reply.status;
            let streamed = reply.streamed;
            let prio = reply
                .fields
                .iter()
                .find(|(n, _)| n.eq_ignore_ascii_case("priority"))
                .map(|(_, v)| PriorityParams::parse(v));
            let close = outcome == Outcome::Close || reply.close;
            let stream = StreamId::masked(id);
            let ended = if streamed {
                head_only || (last && body_len == 0)
            } else {
                body_len == 0
            };
            if link
                .conn
                .send_headers(stream, status, &fields, ended)
                .is_err()
            {
                self.h2_end_stream(link, id, RequestEnd::Refused(RefusalKind::Internal));
                return;
            }
            let now = io.now();
            let stall = now + self.limits().write_stall;
            if let Some(st) = link.streams.get_mut(&id) {
                if let Some(r) = st.ex.request.as_mut() {
                    r.status = Some(status);
                    if !streamed {
                        r.bytes_out = body_len as u64;
                    }
                }
                st.phase = Phase2::Sending { sent: 0, stall };
                st.streamed = streamed;
                st.last = last || head_only;
                st.prio = prio;
            }
            if close && last && !link.shutting_down {
                link.conn.shutdown();
                link.shutting_down = true;
                self.end.get_or_insert(EndReason::ServiceClosed);
            }
            if ended {
                // `HEAD`, a bodiless status, an empty body, or an empty last
                // part: the head was the reply, and the service is not called
                // again.
                self.h2_end_stream(link, id, RequestEnd::Replied);
            }
            // The body goes out in `h2_resume_sending`, in priority order
            // with every other stream's, in the same pass.
        }

        /// Sends what the windows allow of a reply's body, or of a streamed
        /// reply's current part. A whole reply, or a last part, ends the
        /// request once all of it is out; any other part leaves the stream
        /// waiting for the service's next ([`Phase2::Next`]).
        fn h2_send_body(&mut self, link: &mut H2Link<F>, id: u32, now: Instant) {
            let shared = &*self.shared;
            let write_stall = self.limits().write_stall;
            let Some(st) = link.streams.get_mut(&id) else {
                return;
            };
            let Phase2::Sending { sent, stall } = st.phase else {
                return;
            };
            let Some(reply) = shared.family.h2_reply(&st.ex.reply.parts) else {
                return;
            };
            let body = reply.body;
            let stream = StreamId::masked(id);
            let end = !st.streamed || st.last;
            let rest = body.get(sent..).unwrap_or_default();
            let taken = if !st.streamed && body.is_empty() {
                // The head ended the stream.
                Ok(true)
            } else if rest.is_empty() && !end {
                Ok(true)
            } else {
                match link.conn.send_data(stream, rest, end) {
                    Ok(n) => {
                        let stall = if n > 0 { now + write_stall } else { stall };
                        st.phase = Phase2::Sending {
                            sent: sent + n,
                            stall,
                        };
                        Ok(n == rest.len())
                    }
                    Err(e) => Err(e),
                }
            };
            match taken {
                Ok(false) => {}
                Ok(true) => {
                    if st.streamed {
                        if let Some(r) = st.ex.request.as_mut() {
                            r.bytes_out = r.bytes_out.saturating_add(body.len() as u64);
                        }
                    }
                    if end {
                        self.h2_end_stream(link, id, RequestEnd::Replied);
                    } else {
                        st.phase = Phase2::Next;
                    }
                }
                // A whole reply's stream that went away: nothing more to do.
                Err(_) if !st.streamed => self.h2_end_stream(link, id, RequestEnd::Replied),
                Err(SendError::Body) => {
                    // h2-net's own check of the declared length; serve-net's
                    // runs first, so this is a second line.
                    shared
                        .observer
                        .service_error(&st.ex.env, "a sized reply did not match its length");
                    self.h2_abort_stream(
                        link,
                        id,
                        ErrorCode::INTERNAL_ERROR,
                        RequestEnd::Refused(RefusalKind::Internal),
                    );
                }
                Err(_) => self.h2_end_stream(link, id, RequestEnd::PeerGone),
            }
        }

        /// Continues every reply waiting for window or output room, asks for
        /// one more part of every streamed reply whose last part was all
        /// taken, and hands every streamed body's waiting bytes to the
        /// service: one call per stream per pass, so no stream starves the
        /// rest. While a streamed body is open its pieces drive the calls;
        /// after it, the client taking each part does.
        fn h2_resume_sending<I: Io>(&mut self, io: &mut I, link: &mut H2Link<F>) {
            #[derive(Clone, Copy)]
            enum Due {
                Send,
                Part,
                Piece,
                #[cfg(feature = "ws")]
                Tunnel,
            }
            let now = io.now();
            let turn = link.turn;
            let mut waiting: Vec<(Rank, u32, Due)> = link
                .streams
                .iter()
                .filter_map(|(id, s)| {
                    let due = match s.phase {
                        Phase2::Sending { .. } => Due::Send,
                        Phase2::Next if s.body_open => piece_ready(s).then_some(Due::Piece)?,
                        Phase2::Next => Due::Part,
                        Phase2::Reading => piece_ready(s).then_some(Due::Piece)?,
                        Phase2::Parked { .. } => return None,
                        #[cfg(feature = "ws")]
                        Phase2::Tunnel => Due::Tunnel,
                    };
                    let p = s
                        .prio
                        .or_else(|| link.conn.priority(StreamId::masked(*id)))
                        .unwrap_or_default();
                    Some((rank(p, *id, turn), *id, due))
                })
                .collect();
            if waiting.len() > 1 {
                waiting.sort_unstable_by_key(|w| (w.0, w.1));
            }
            let mut turned = false;
            for (rank, id, due) in waiting {
                let before = link.conn.output().len();
                match due {
                    Due::Send => self.h2_send_body(link, id, now),
                    Due::Part => self.h2_next_part(io, link, id, None),
                    #[cfg(feature = "ws")]
                    Due::Tunnel => self.h2_ws_drive(io, link, id),
                    Due::Piece => {
                        self.h2_feed(io, link, id);
                        // A whole reply the piece brought goes out in its
                        // place in the order.
                        if link
                            .streams
                            .get(&id)
                            .is_some_and(|s| matches!(s.phase, Phase2::Sending { .. }))
                        {
                            self.h2_send_body(link, id, now);
                        }
                    }
                }
                // The first incremental stream that wrote had its turn: the
                // next pass starts after it. A pass with no room moves no one.
                if rank.incremental && !turned && link.conn.output().len() > before {
                    link.turn = id;
                    turned = true;
                }
            }
        }

        /// Refuses one request with `status`; the connection goes on.
        #[allow(clippy::too_many_arguments)]
        fn h2_refuse<I: Io>(
            &mut self,
            io: &mut I,
            link: &mut H2Link<F>,
            id: u32,
            kind: RefusalKind,
            status: u16,
            retry_after: Option<Duration>,
            end: RequestEnd,
        ) {
            let stream = StreamId::masked(id);
            let status = if (400..=599).contains(&status) {
                status
            } else {
                500
            };
            let retry = retry_after.map(|d| d.as_secs().max(1).to_string());
            let mut fields: Vec<(&str, &[u8])> = vec![("content-length", b"0")];
            if let Some(r) = &retry {
                fields.push(("retry-after", r.as_bytes()));
            }
            let _ = link.conn.send_headers(stream, status, &fields, true);
            let peer_ended = link.streams.get(&id).is_none_or(|s| s.peer_ended);
            if !peer_ended {
                // Ask the client to stop sending the body (RFC 9113 8.1).
                link.conn.reset(stream, ErrorCode::NO_ERROR);
            }
            if let Some(st) = link.streams.get_mut(&id) {
                if let Some(r) = st.ex.request.as_mut() {
                    r.status = Some(status);
                }
            }
            let draining = self.draining_now(io);
            self.count(io, Count::Refused { kind, draining });
            self.h2_end_stream(link, id, end);
        }

        /// Ends a stream's request: `done`, the observer, the release.
        fn h2_end_stream(&mut self, link: &mut H2Link<F>, id: u32, end: RequestEnd) {
            let Some(mut st) = link.streams.remove(&id) else {
                return;
            };
            if matches!(end, RequestEnd::Replied) && !st.peer_ended {
                // Answered before the body ended: ask the client to stop
                // sending it (RFC 9113 section 8.1).
                link.conn.reset(StreamId::masked(id), ErrorCode::NO_ERROR);
            }
            if st.ex.parked {
                st.ex.parked = false;
                self.shared.counters.unpark(st.ex.env.worker.get());
            }
            if let Some(slot) = &st.ex.defer {
                let left = core::mem::replace(&mut *slot.lock(), SlotState::Idle);
                if let SlotState::Completed(_, mut parts, _) = left {
                    self.shared.family.clear_parts(&mut parts, self.wipe);
                }
            }
            #[cfg(feature = "ws")]
            self.h2_ws_closed(&mut st);
            let live = matches!(
                self.checkpoint(),
                ControlState::Draining | ControlState::Stopping
            );
            self.draining_seen |= live;
            st.ex
                .finish(&self.shared, end, self.draining_seen, self.wipe);
            self.shared
                .family
                .clear_parts(&mut st.ex.reply.parts, self.wipe);
            if link.spare.len() < SPARE {
                // A spare keeps its own deferral slot: an old token's
                // completion carries an old generation and is ignored.
                link.spare.push(st.ex);
            }
        }

        /// Whether the stream's deferred reply (or its dropped token) has
        /// arrived; if not, its slot is cancelled in the same lock, so a
        /// later `complete` returns `Expired`.
        fn h2_arrived_else_cancel(&self, link: &H2Link<F>, id: u32) -> bool {
            let Some(st) = link.streams.get(&id) else {
                return false;
            };
            let Some(slot) = &st.ex.defer else {
                return false;
            };
            let generation = st.ex.generation;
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

        fn h2_cancel_deferred(&mut self, link: &mut H2Link<F>, id: u32) {
            if let Some(st) = link.streams.get_mut(&id) {
                if let Some(slot) = &st.ex.defer {
                    let left = core::mem::replace(&mut *slot.lock(), SlotState::Idle);
                    if let SlotState::Completed(_, mut parts, _) = left {
                        self.shared.family.clear_parts(&mut parts, self.wipe);
                    }
                }
                if st.ex.parked {
                    st.ex.parked = false;
                    self.shared.counters.unpark(st.ex.env.worker.get());
                }
            }
        }

        /// A checkpoint killed the connection.
        fn h2_kill(&mut self, link: &mut H2Link<F>) {
            self.end = Some(EndReason::CheckpointKill);
            let ids: Vec<u32> = link.streams.keys().copied().collect();
            for id in ids {
                self.h2_end_stream(link, id, RequestEnd::Killed);
            }
            link.conn.close(ErrorCode::INTERNAL_ERROR);
            link.closing = true;
        }

        /// h2-net ended the connection; its `GOAWAY` is in the output.
        fn h2_failed(&mut self, link: &mut H2Link<F>, e: ConnError) {
            self.end.get_or_insert(if e.is_abuse() {
                EndReason::Abuse
            } else {
                EndReason::ProtocolError
            });
            let ids: Vec<u32> = link.streams.keys().copied().collect();
            for id in ids {
                self.h2_end_stream(link, id, RequestEnd::PeerGone);
            }
            link.closing = true;
        }

        /// A drain sends the graceful `GOAWAY`; a stop ends at once.
        fn h2_control(&mut self, link: &mut H2Link<F>) {
            if link.closing {
                return;
            }
            match self.checkpoint() {
                ControlState::Stopping => {
                    self.end.get_or_insert(EndReason::Drained);
                    let ids: Vec<u32> = link.streams.keys().copied().collect();
                    for id in ids {
                        self.h2_end_stream(link, id, RequestEnd::Drained);
                    }
                    link.conn.close(ErrorCode::NO_ERROR);
                    link.closing = true;
                }
                ControlState::Draining if !link.shutting_down => {
                    link.conn.shutdown();
                    link.shutting_down = true;
                    self.end.get_or_insert(EndReason::Drained);
                    #[cfg(feature = "ws")]
                    Self::h2_ws_drain(link, Instant::now());
                }
                _ => {}
            }
        }

        /// Hands h2-net's output to the transport, and sets the phase and the
        /// deadline the open streams call for.
        fn h2_flush<I: Io>(&mut self, io: &mut I, link: &mut H2Link<F>) -> Step {
            loop {
                let out = link.conn.output();
                if out.is_empty() {
                    break;
                }
                let n = io.push(out);
                if n == 0 {
                    break;
                }
                self.count(io, Count::BytesOut(n as u64));
                link.conn.consume_output(n);
            }
            let pending = !link.conn.output().is_empty();
            if !pending && (link.closing || link.conn.is_done()) {
                self.end.get_or_insert(EndReason::ClientClose);
                self.state = State::Closed;
                return Step::Close;
            }
            // The earliest deadline among the streams: a body that stops
            // arriving, or a reply that never comes.
            let mut deadline: Option<Instant> = None;
            let mut reading = false;
            let mut parked = false;
            let mut owed = false;
            // A tunnel's pings bound its silence, as over HTTP/1.1: the idle
            // wait outlasts a ping and its answer.
            #[cfg(feature = "ws")]
            let mut tunnel_idle: Option<Duration> = None;
            #[cfg(not(feature = "ws"))]
            let tunnel_idle: Option<Duration> = None;
            for st in link.streams.values() {
                let at = match st.phase {
                    Phase2::Reading => {
                        reading = true;
                        // A streamed body's piece waits for the next pass.
                        owed |= piece_ready(st);
                        Some(st.ex.env.deadline)
                    }
                    Phase2::Parked { until, .. } => {
                        parked = true;
                        Some(until)
                    }
                    Phase2::Sending { stall, .. } => Some(stall),
                    // A streamed reply waiting on the body's next piece.
                    Phase2::Next if st.body_open && !piece_ready(st) => {
                        reading = true;
                        Some(st.ex.env.deadline)
                    }
                    Phase2::Next => {
                        owed = true;
                        None
                    }
                    #[cfg(feature = "ws")]
                    Phase2::Tunnel => st.ws.as_ref().map(|w| {
                        let idle = w.interval * 2 + super::super::upgraded::CLOSE_WAIT;
                        tunnel_idle = Some(tunnel_idle.map_or(idle, |t| t.max(idle)));
                        w.wake_at()
                    }),
                };
                if let Some(at) = at {
                    deadline = Some(deadline.map_or(at, |d| d.min(at)));
                }
            }
            if reading {
                io.set_phase(Phase::Receiving);
            } else {
                io.set_phase(Phase::Idle);
            }
            // A reply the service is still making must not look like an idle
            // client: the idle wait outlasts the reply deadline.
            io.set_idle_timeout(if parked {
                let reply = self.limits().reply_timeout + Duration::from_secs(1);
                Some(tunnel_idle.map_or(reply, |t| t.max(reply)))
            } else {
                tunnel_idle
            });
            io.set_exchange_deadline(deadline);
            // A part the service owes is made once the output is with the
            // transport, as HTTP/1.1 does: a step of its own.
            if pending || owed {
                Step::Write
            } else {
                Step::Read
            }
        }

        /// A wake for this connection: a deferred reply arrived, or a
        /// tunnel has sends queued.
        ///
        /// net-io holds one pending wake per connection: a post that arrives
        /// while the connection writes replaces the one before it, whatever
        /// its token. The wake that is delivered comes after every post it
        /// replaced, so every wake takes each parked stream's reply that is
        /// there and resumes every tunnel, not only what its token and value
        /// name.
        pub(crate) fn h2_wake<I: Io>(&mut self, io: &mut I, _token: u32, _value: u64) -> Step {
            self.with_link(|this, link| {
                while let Some((id, generation)) = Self::h2_arrived(link) {
                    this.h2_take_completion(io, link, id, generation);
                }
                this.h2_control(link);
                this.h2_resume_sending(io, link);
                this.h2_flush(io, link)
            })
            .unwrap_or(Step::Close)
        }

        /// A drain reached the connection between exchanges: a GOAWAY, and
        /// the connection closes once its streams are done (or at the drain
        /// deadline). A drain serve-net was not told of closes it as before.
        pub(crate) fn h2_drain<I: Io>(&mut self, io: &mut I) -> Step {
            self.with_link(|this, link| {
                this.h2_control(link);
                if !(link.shutting_down || link.closing) {
                    return Step::Close;
                }
                // A tunnel's 1001 goes out now.
                this.h2_resume_sending(io, link);
                this.h2_flush(io, link)
            })
            .unwrap_or(Step::Close)
        }

        /// A parked stream whose deferred reply (or dropped token) is in its
        /// slot, with the generation it waits for.
        fn h2_arrived(link: &H2Link<F>) -> Option<(u32, u64)> {
            link.streams.iter().find_map(|(id, s)| {
                if !matches!(s.phase, Phase2::Parked { .. }) {
                    return None;
                }
                let slot = s.ex.defer.as_ref()?;
                let g = s.ex.generation;
                let ready = matches!(
                    &*slot.lock(),
                    SlotState::Completed(at, ..) | SlotState::Dropped(at) if *at == g
                );
                ready.then_some((*id, g))
            })
        }

        /// Takes a deferred reply from the stream's slot, if it is there.
        fn h2_take_completion<I: Io>(
            &mut self,
            io: &mut I,
            link: &mut H2Link<F>,
            id: u32,
            generation: u64,
        ) {
            let Some(st) = link.streams.get_mut(&id) else {
                return;
            };
            let Some(slot) = st.ex.defer.clone() else {
                return;
            };
            let part = matches!(st.phase, Phase2::Parked { part: true, .. });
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
            let Some(taken) = taken else {
                return;
            };
            if st.ex.parked {
                st.ex.parked = false;
                self.shared.counters.unpark(st.ex.env.worker.get());
            }
            match taken {
                Some((parts, ending)) => {
                    let mut old = core::mem::replace(&mut st.ex.reply.parts, parts);
                    self.shared.family.clear_parts(&mut old, self.wipe);
                    let outcome = ending.outcome();
                    if st.body_open {
                        // The client's time to send the body does not run
                        // while the service holds a piece (D-164).
                        st.ex.env.deadline += io.now().saturating_duration_since(st.ex.parked_at);
                        let streams = self.shared.family.reply_stream(&st.ex.reply.parts);
                        if outcome == Outcome::More && !part && !streams {
                            // The piece was taken: the next is handed over
                            // in the stream's turn, as after `More` from
                            // `call`.
                            st.phase = Phase2::Reading;
                            return;
                        }
                        if outcome != Outcome::More {
                            // Answered before the body ended.
                            drop_rest(link, id, self.wipe);
                        }
                    }
                    // A later part goes out as one `call` made would; a
                    // first reply (or first part) with its head.
                    if part {
                        self.h2_part(io, link, id, outcome);
                    } else {
                        self.h2_respond(io, link, id, outcome);
                    }
                }
                None if part => {
                    // The head is out: no refusal can follow it.
                    self.end.get_or_insert(EndReason::ReplyDropped);
                    self.h2_abort_stream(link, id, ErrorCode::INTERNAL_ERROR, RequestEnd::Dropped);
                }
                None => {
                    self.end.get_or_insert(EndReason::ReplyDropped);
                    self.h2_refuse(
                        io,
                        link,
                        id,
                        RefusalKind::Internal,
                        500,
                        None,
                        RequestEnd::Dropped,
                    );
                }
            }
        }

        /// A deadline passed: every stream past its own deadline is answered.
        pub(crate) fn h2_timer<I: Io>(&mut self, io: &mut I) -> Step {
            self.with_link(|this, link| {
                this.h2_expire(io, link);
                this.h2_flush(io, link)
            })
            .unwrap_or(Step::Close)
        }

        /// Answers every stream past its own deadline. Runs on the timer and
        /// after each write: while output is queued the deadline is held back
        /// from net-io (D-126), so a long reply on one stream must not keep
        /// another stream's deadline from being seen. Allocates nothing when
        /// no stream is late.
        fn h2_expire<I: Io>(&mut self, io: &mut I, link: &mut H2Link<F>) {
            // Replies handed over before their deadline go out first: their
            // `complete` returned Ok, and the wake may only be queued behind
            // this timer (0.12.16).
            while let Some((id, generation)) = Self::h2_arrived(link) {
                self.h2_take_completion(io, link, id, generation);
            }
            let now = io.now();
            let late: Vec<(u32, Phase2)> = link
                .streams
                .iter()
                .filter_map(|(id, s)| match s.phase {
                    Phase2::Reading if s.ex.env.deadline <= now => Some((*id, s.phase)),
                    Phase2::Parked { until, .. } if until <= now => Some((*id, s.phase)),
                    Phase2::Sending { stall, .. } if stall <= now => Some((*id, s.phase)),
                    Phase2::Next if s.body_open && s.ex.env.deadline <= now => Some((*id, s.phase)),
                    #[cfg(feature = "ws")]
                    Phase2::Tunnel if s.ws.as_ref().is_some_and(|w| w.wake_at() <= now) => {
                        Some((*id, s.phase))
                    }
                    _ => None,
                })
                .collect();
            for (id, phase) in late {
                match phase {
                    Phase2::Reading => self.h2_refuse(
                        io,
                        link,
                        id,
                        RefusalKind::BodyTimeout,
                        408,
                        None,
                        RequestEnd::TimedOut,
                    ),
                    // The client kept the stream's window shut for
                    // `write_stall`, or a streamed body stopped arriving
                    // after the reply's head left: the reply cannot finish.
                    Phase2::Sending { .. } | Phase2::Next => {
                        self.h2_abort_stream(link, id, ErrorCode::CANCEL, RequestEnd::TimedOut)
                    }
                    #[cfg(feature = "ws")]
                    Phase2::Tunnel => self.h2_ws_timer(io, link, id),
                    // A reply handed over while this timer ran goes out: its
                    // `complete` returned Ok. Looked at and cancelled under
                    // one lock (0.12.16).
                    Phase2::Parked { .. } if self.h2_arrived_else_cancel(link, id) => {
                        if let Some(g) = link.streams.get(&id).map(|s| s.ex.generation) {
                            self.h2_take_completion(io, link, id, g);
                        }
                    }
                    // A part late after the head left: the reply cannot finish.
                    Phase2::Parked { part: true, .. } => {
                        self.h2_cancel_deferred(link, id);
                        self.h2_abort_stream(link, id, ErrorCode::CANCEL, RequestEnd::TimedOut);
                    }
                    _ => {
                        self.h2_cancel_deferred(link, id);
                        self.h2_refuse(
                            io,
                            link,
                            id,
                            RefusalKind::ReplyTimeout,
                            503,
                            Some(super::super::RETRY_AFTER_TIMEOUT),
                            RequestEnd::TimedOut,
                        );
                    }
                }
            }
        }

        /// The peer closed its side: nothing more can arrive or be read.
        pub(crate) fn h2_peer_closed<I: Io>(&mut self, _io: &mut I) -> Step {
            let _ = self.with_link(|this, link| {
                let ids: Vec<u32> = link.streams.keys().copied().collect();
                for id in ids {
                    this.h2_end_stream(link, id, RequestEnd::PeerGone);
                }
            });
            self.end
                .get_or_insert(EndReason::Transport(crate::net::CloseReason::PeerClosed));
            self.state = State::Closed;
            Step::Close
        }

        /// The connection closed; every open request ends.
        pub(crate) fn h2_closed(&mut self, transport: bool) {
            let end = if transport {
                RequestEnd::PeerGone
            } else {
                RequestEnd::Killed
            };
            let _ = self.with_link(|this, link| {
                let ids: Vec<u32> = link.streams.keys().copied().collect();
                for id in ids {
                    this.h2_end_stream(link, id, end);
                }
                #[cfg(feature = "ws")]
                if link.ws_registered {
                    this.shared.control.unregister_upgraded(this.connection);
                }
            });
            self.h2 = None;
        }

        /// The output drained: continue what waits for room.
        pub(crate) fn h2_writable<I: Io>(&mut self, io: &mut I) -> Step {
            let _ = self.with_link(|this, link| this.h2_expire(io, link));
            self.h2_drive(io, &[]).1
        }

        /// A timer for the HTTP/2 side.
        pub(crate) fn h2_timeout<I: Io>(&mut self, io: &mut I, which: Timeout) -> Step {
            match which {
                Timeout::Transport(reason) => {
                    self.end.get_or_insert(EndReason::Transport(reason));
                    Step::Close
                }
                Timeout::Exchange | Timeout::Park => self.h2_timer(io),
            }
        }
    }

    /// What a piece of a request body did under the stream's policy.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Taken {
        /// Within the limit.
        Fits,
        /// Over a limit that refuses: 413, or a reset once a reply started.
        Over,
        /// A dropped body past its `max`: the service answers now.
        Past,
    }

    /// Takes a piece of a request body under the stream's policy. A
    /// streamed body's bytes wait in the exchange's body until the service
    /// takes them; once the body was dropped they are only counted.
    fn take_body<F: Family>(st: &mut H2Stream<F>, data: &[u8], wipe: bool) -> Taken {
        let n = data.len() as u64;
        let Some(r) = st.ex.request.as_mut() else {
            return Taken::Fits;
        };
        r.bytes_in = r.bytes_in.saturating_add(n);
        match st.policy {
            BodyPolicy::Buffer { max } => {
                if st.ex.body.len() as u64 + n > max {
                    return Taken::Over;
                }
                crate::engine::extend_wiping(&mut st.ex.body, data, wipe);
                Taken::Fits
            }
            BodyPolicy::Discard { max } => {
                if r.bytes_in.saturating_sub(r.head_bytes) > max {
                    Taken::Past
                } else {
                    Taken::Fits
                }
            }
            BodyPolicy::Stream => {
                if r.bytes_in > r.bytes_in_limit {
                    return Taken::Over;
                }
                if st.body_open {
                    crate::engine::extend_wiping(&mut st.ex.body, data, wipe);
                }
                Taken::Fits
            }
        }
    }

    /// Where a stream stands in a sending pass (RFC 9218 section 10): the
    /// most urgent first; within an urgency, replies that are only useful
    /// whole one at a time in stream order, then incremental ones taking
    /// turns, starting after the one that went first last time.
    #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    struct Rank {
        urgency: u8,
        incremental: bool,
        wrapped: bool,
    }

    fn rank(p: PriorityParams, id: u32, turn: u32) -> Rank {
        Rank {
            urgency: p.urgency,
            incremental: p.incremental,
            wrapped: p.incremental && id <= turn,
        }
    }

    /// Whether a streamed body has a piece for the service: bytes, or the
    /// end.
    fn piece_ready<F: Family>(st: &H2Stream<F>) -> bool {
        st.body_open && (!st.ex.body.is_empty() || st.peer_ended)
    }

    /// The service answered before a streamed body ended: what is held goes
    /// back to the peer's windows, and the rest is counted and dropped.
    fn drop_rest<F: Family>(link: &mut H2Link<F>, id: u32, wipe: bool) {
        let Some(st) = link.streams.get_mut(&id) else {
            return;
        };
        st.body_open = false;
        if wipe {
            crate::engine::wipe_bytes(&mut st.ex.body);
        }
        st.ex.body.clear();
        let held = core::mem::take(&mut st.held);
        if held > 0 {
            link.conn.release(StreamId::masked(id), held);
        }
    }
}

#[cfg(feature = "h2")]
pub(crate) use imp::H2Link;

/// Without the feature: nothing selects HTTP/2, and these are never reached.
#[cfg(not(feature = "h2"))]
impl<F: Family, S: Service<F>, H: Hooks> Conn<F, S, H> {
    pub(crate) fn wants_h2(&self) -> bool {
        false
    }
    pub(crate) fn h2_sniff<I: Io>(&mut self, _io: &mut I, _input: &[u8]) -> Option<(usize, Step)> {
        None
    }
    pub(crate) fn h2_open<I: Io>(&mut self, _io: &mut I) -> Step {
        Step::Close
    }
    pub(crate) fn h2_drive<I: Io>(&mut self, _io: &mut I, input: &[u8]) -> (usize, Step) {
        (input.len(), Step::Close)
    }
    pub(crate) fn h2_wake<I: Io>(&mut self, _io: &mut I, _token: u32, _value: u64) -> Step {
        Step::Close
    }
    pub(crate) fn h2_drain<I: Io>(&mut self, _io: &mut I) -> Step {
        Step::Close
    }
    pub(crate) fn h2_peer_closed<I: Io>(&mut self, _io: &mut I) -> Step {
        Step::Close
    }
    pub(crate) fn h2_closed(&mut self, _transport: bool) {}
    pub(crate) fn h2_writable<I: Io>(&mut self, _io: &mut I) -> Step {
        Step::Close
    }
    pub(crate) fn h2_timeout<I: Io>(&mut self, _io: &mut I, _which: Timeout) -> Step {
        Step::Close
    }
}
