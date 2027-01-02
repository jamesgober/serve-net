//! The machine after a protocol switch (`HeadAction::Upgrade`).
//!
//! The 101 goes out first and ends the upgrade request (`done` with
//! `RequestEnd::Upgraded`, admission released). From then on the connection
//! waits in the idle phase, so a drain or the transport's idle timeout closes
//! it, and serve-net's exchange deadline paces pings.

#[cfg(feature = "ws")]
use std::panic::{AssertUnwindSafe, catch_unwind};
#[cfg(feature = "ws")]
use std::sync::Arc;
#[cfg(feature = "ws")]
use std::time::{Duration, Instant};

use super::{Conn, Io, Step};
#[cfg(feature = "ws")]
use super::{Phase, State};
#[cfg(feature = "ws")]
use super::{engine, ex};
#[cfg(feature = "ws")]
use crate::engine::{Engine, RefusalKind};
use crate::engine::{Family, Service};
#[cfg(feature = "ws")]
use crate::error::EndReason;
use crate::hooks::Hooks;
#[cfg(feature = "ws")]
use crate::hooks::{Checkpoint, CheckpointAt, Observer, Verdict};
#[cfg(feature = "ws")]
use crate::net::{CloseReason, ControlState};
use crate::service::UpgradeTarget;
#[cfg(feature = "ws")]
use crate::service::{RequestEnd, UpgradedConn};
#[cfg(feature = "ws")]
use crate::stats::Count;
#[cfg(feature = "ws")]
use crate::ws::{WebSocketConn, WsLink, WsMessage};

/// How long a close handshake serve-net started waits for the client's Close.
#[cfg(feature = "ws")]
pub(super) const CLOSE_WAIT: Duration = Duration::from_secs(5);
/// Message capacity a connection keeps between messages.
#[cfg(feature = "ws")]
const MESSAGE_RETAIN: usize = 64 * 1024;

/// What the worker does about a close a `WsSender` asked for.
#[cfg(feature = "ws")]
pub(super) enum SenderClose {
    /// None asked for, or the connection is closing already.
    None,
    /// Messages queued before it still wait for room.
    Waiting,
    /// Everything ahead of it went to ws-net: send it now.
    Now(u16, String),
}

/// What a message's checks decided.
#[cfg(feature = "ws")]
enum Gate {
    Deliver,
    Closed,
    Abort,
}

#[cfg(not(feature = "ws"))]
impl<F: Family, S: Service<F>, H: Hooks> Conn<F, S, H> {
    pub(super) fn switch<I: Io>(&mut self, _io: &mut I, target: UpgradeTarget) -> Step {
        match target {}
    }
    pub(super) fn upgraded_data<I: Io>(&mut self, _io: &mut I, input: &[u8]) -> (usize, Step) {
        (input.len(), Step::Close)
    }
    pub(super) fn upgraded_peer_closed<I: Io>(&mut self, _io: &mut I) -> Step {
        Step::Close
    }
    pub(super) fn upgraded_timer<I: Io>(&mut self, _io: &mut I) -> Step {
        Step::Close
    }
    pub(super) fn upgraded_closed(&mut self) {}
    pub(super) fn upgraded_wake<I: Io>(&mut self, _io: &mut I, _token: u32) -> Step {
        Step::Close
    }
}

#[cfg(feature = "ws")]
impl<F: Family, S: Service<F>, H: Hooks> Conn<F, S, H> {
    /// The upgrade request passed admission and the checkpoints: check the
    /// handshake, write the 101, and put the new protocol in place.
    pub(super) fn switch<I: Io>(&mut self, io: &mut I, target: UpgradeTarget) -> Step {
        let shared = Arc::clone(&self.shared);
        let UpgradeTarget::WebSocket(ws) = &target;
        let tables = Arc::clone(&self.tables);
        let Some(compiled) = tables
            .profiles
            .compiled(ws.profile.unwrap_or(self.facts.profile))
        else {
            shared
                .observer
                .service_error(&ex!(self).env, "upgrade to a profile that does not exist");
            self.end = Some(EndReason::Refused);
            return self.refuse(
                io,
                RefusalKind::Internal,
                500,
                None,
                RequestEnd::Refused(RefusalKind::Internal),
            );
        };
        let max_pending = ws
            .max_pending
            .unwrap_or(compiled.limits.max_pending_output as usize);
        let now = io.now();
        let unix = self.unix_secs(now);
        self.out.clear(self.wipe);
        self.out_sent = 0;
        if let Err(e) = shared
            .family
            .upgrade(engine!(self), &target, unix, &mut self.out)
        {
            if e.kind == RefusalKind::Internal {
                shared.observer.service_error(
                    &ex!(self).env,
                    "an upgrade the request did not offer, or a subprotocol it did not offer",
                );
                self.end = Some(EndReason::Refused);
            } else {
                self.end = Some(EndReason::ProtocolError);
            }
            return self.refuse(io, e.kind, e.status, None, RequestEnd::Refused(e.kind));
        }
        let sent = self.out.len() as u64;
        if let Some(r) = self.request_mut() {
            r.status = Some(101);
            r.bytes_out += sent;
        }
        // The 101 is a reply: a gate may still deny it until its first byte
        // leaves, and the HTTP refusal then goes out in its place.
        io.begin_reply();
        // The engine switched; what followed the request is the new protocol's.
        let _ = engine!(self).poll();
        let outbox = Arc::new(crate::ws::Outbox::new(
            io.waker(),
            self.connection,
            max_pending,
        ));
        let mut link = WsLink::new(ws, max_pending, now, outbox);
        link.backlog
            .extend_from_slice(engine!(self).remaining_input());
        self.ws = Some(Box::new(link));
        self.state = State::Upgraded;
        self.upgraded_data(io, &[]).1
    }

    /// Input arrived, or the transport took what was queued.
    pub(super) fn upgraded_data<I: Io>(&mut self, io: &mut I, input: &[u8]) -> (usize, Step) {
        let Some(mut link) = self.ws.take() else {
            return (input.len(), Step::Close);
        };
        // The service runs inside: whatever it does, the link goes back
        // before an unwind continues, so the close that follows still shuts
        // the outbox, leaves the drain registry, and calls `closed` (D-111).
        // Nothing is caught that the option would not catch: the unwind
        // resumes, and net-io closes the connection as before.
        let r = catch_unwind(AssertUnwindSafe(|| self.ws_drive(io, &mut link, input)));
        let r = match r {
            Ok((consumed, Step::Write)) if consumed < input.len() => {
                // The output budget stopped the drive part-way. net-io hands
                // input left in its buffer back only when more arrives, not
                // after the write, so what is left waits in the backlog,
                // which a drive takes first (D-115). At most one read buffer:
                // input arrives only while the connection reads, and it reads
                // again only once a drive emptied the backlog.
                crate::engine::extend_wiping(&mut link.backlog, &input[consumed..], self.wipe);
                Ok((input.len(), Step::Write))
            }
            other => other,
        };
        self.ws = Some(link);
        match r {
            Ok(r) => r,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    /// The client closed its sending side: whatever it sent is handled, then
    /// the connection ends.
    pub(super) fn upgraded_peer_closed<I: Io>(&mut self, io: &mut I) -> Step {
        if let Some(link) = self.ws.as_mut() {
            link.conn.feed_eof();
            link.finish = true;
        }
        self.end.get_or_insert(EndReason::ClientClose);
        match self.upgraded_data(io, &[]).1 {
            Step::Read => Step::Close,
            other => other,
        }
    }

    /// The exchange deadline: a ping is due, the client did not answer one,
    /// or a close handshake ran out of time.
    pub(super) fn upgraded_timer<I: Io>(&mut self, io: &mut I) -> Step {
        let Some(mut link) = self.ws.take() else {
            return Step::Close;
        };
        let now = io.now();
        link.trim_if_due(now, self.wipe);
        // No message asked for a whole interval: ask now, so a session
        // revoked while only the server sends is seen all the same.
        let open =
            !link.finish && link.close_due.is_none() && link.conn.state() == ws_net::State::Open;
        if open && now >= link.check_due() {
            match self.ws_gate(&mut link) {
                Gate::Deliver => {}
                Gate::Closed => {
                    link.partial_since = None;
                    let step = if self.ws_push(io, &mut link) {
                        Self::ws_idle(io, &link);
                        Step::Read
                    } else {
                        Step::Write
                    };
                    self.ws = Some(link);
                    return step;
                }
                Gate::Abort => {
                    // `closed` is still owed: the link stays for it.
                    self.ws = Some(link);
                    return self.kill_upgraded();
                }
            }
        }
        let due = link.last_input + link.interval;
        let slow = link
            .partial_since
            .is_some_and(|since| now >= since + link.message_timeout);
        let step = if link.finish || link.conn.state() != ws_net::State::Open {
            self.end.get_or_insert(EndReason::ClientClose);
            Step::Close
        } else if link.close_due.is_some_and(|due| now >= due) {
            // A `WsSender` close waited behind messages the client never
            // read: no handshake to wait for.
            self.end = Some(EndReason::ServiceClosed);
            Step::Close
        } else if slow {
            // A message trickled past its time: 1008, then the close wait.
            self.ws_close(
                &mut link,
                ws_net::CloseCode::POLICY_VIOLATION,
                "message too slow",
            );
            self.end = Some(EndReason::RequestTimeout);
            link.finish = true;
            link.partial_since = None;
            link.timer = now + CLOSE_WAIT;
            if self.ws_push(io, &mut link) {
                Self::ws_idle(io, &link);
                Step::Read
            } else {
                Step::Write
            }
        } else if now < due {
            link.timer = link.deadline(due);
            Self::ws_idle(io, &link);
            Step::Read
        } else if link.ping_at.is_some() {
            // A whole interval since the ping, and not one byte back.
            self.end = Some(EndReason::Transport(CloseReason::Idle));
            Step::Close
        } else {
            let _ = link.conn.send_ping(&[]);
            link.ping_at = Some(now);
            link.timer = link.deadline(now + link.interval);
            if self.ws_push(io, &mut link) {
                Self::ws_idle(io, &link);
                Step::Read
            } else {
                Step::Write
            }
        };
        self.ws = Some(link);
        step
    }

    /// The connection closed: the service hears it once.
    pub(super) fn upgraded_closed(&mut self) {
        let Some(mut link) = self.ws.take() else {
            return;
        };
        self.shared.control.unregister_upgraded(self.connection);
        link.outbox.close(self.wipe);
        if link.opened {
            link.service.closed(&ex!(self).env, link.code);
        }
        link.release(self.wipe);
    }

    fn ws_drive<I: Io>(&mut self, io: &mut I, link: &mut WsLink, input: &[u8]) -> (usize, Step) {
        // The 101 first. The upgrade request is done, and the service hears
        // of the switch, only once the 101 has left past the gate: a denial
        // before then is answered as HTTP and nothing is opened.
        while self.out_sent < self.out.len() {
            let n = io.push(&self.out.as_slice()[self.out_sent..]);
            if n == 0 {
                io.set_phase(Phase::Sending);
                return (0, Step::Write);
            }
            self.out_sent += n;
            self.count(io, Count::BytesOut(n as u64));
        }
        if self.out_sent > 0 {
            self.out.clear(self.wipe);
            self.out.shrink(0);
            self.out_sent = 0;
            if self.in_request() {
                io.set_phase(Phase::Sending);
                return (0, Step::Write);
            }
        }
        if self.in_request() {
            self.finish_request(RequestEnd::Upgraded);
            self.ws_open(io, link);
        }
        match Self::ws_take_outbox(link) {
            SenderClose::None => {}
            SenderClose::Waiting => {
                // The close waits behind messages; it is bounded all the same.
                if link.close_due.is_none() {
                    let due = io.now() + CLOSE_WAIT;
                    link.close_due = Some(due);
                    link.timer = link.timer.min(due);
                    io.bound_write(link.timer);
                }
            }
            SenderClose::Now(code, reason) => {
                self.ws_close(link, ws_net::CloseCode::new(code), &reason);
                self.end.get_or_insert(EndReason::ServiceClosed);
                link.close_due = None;
                link.timer = io.now() + CLOSE_WAIT;
                io.bound_write(link.timer);
            }
        }
        if !self.ws_push(io, link) {
            return (0, Step::Write);
        }
        let mut consumed = 0;
        loop {
            let before = (consumed, link.backlog.len());
            if link.finish {
                consumed = input.len();
            } else {
                match self.ws_read(io, link, &input[consumed..]) {
                    Some(n) => consumed += n,
                    None => return (input.len(), self.kill_upgraded()),
                }
            }
            if !self.ws_push(io, link) {
                return (consumed, Step::Write);
            }
            // The budget stopped the read and the transport took it all:
            // read on, since nothing else calls back for what is left.
            let left = !link.backlog.is_empty() || consumed < input.len();
            let moved = (consumed, link.backlog.len()) != before;
            if !left || !moved || link.finish || link.conn.state() != ws_net::State::Open {
                break;
            }
        }
        if link.finish || link.conn.state() == ws_net::State::Closed {
            self.state = State::Closed;
            return (consumed, Step::Close);
        }
        link.arm_trim(|| io.now());
        Self::ws_idle(io, link);
        (consumed, Step::Read)
    }

    /// Moves what `WsSender`s queued into ws-net, in order, while the output
    /// budget has room; the rest waits for the next drive (a write finished).
    /// A close asked for comes last, once everything ahead of it moved.
    pub(super) fn ws_take_outbox(link: &mut WsLink) -> SenderClose {
        let mut state = link.outbox.lock();
        if link.conn.state() != ws_net::State::Open {
            // Closing from either side already: that handshake stands.
            state.close = None;
            return SenderClose::None;
        }
        while let Some(next) = state.items.front() {
            if link.conn.output().len().saturating_add(next.len()) > link.max_pending {
                break;
            }
            let Some(item) = state.items.pop_front() else {
                break;
            };
            state.bytes = state.bytes.saturating_sub(item.len());
            let _ = match &item {
                crate::ws::Queued::Text(t) => link.conn.send_text(t),
                crate::ws::Queued::Binary(b) => link.conn.send_binary(b),
            };
        }
        if state.close.is_none() {
            SenderClose::None
        } else if !state.items.is_empty() {
            SenderClose::Waiting
        } else {
            state
                .close
                .take()
                .map_or(SenderClose::None, |(code, reason)| {
                    SenderClose::Now(code, reason)
                })
        }
    }

    /// A wake for the upgraded connection: queued sends, or a drain began.
    /// net-io holds one pending wake per connection, so a push posted while
    /// the connection writes can replace the drain's wake: any wake looks
    /// at the drain too.
    pub(super) fn upgraded_wake<I: Io>(&mut self, io: &mut I, token: u32) -> Step {
        if token == crate::reply::WAKE_DRAIN || self.draining_now(io) {
            if let Some(mut link) = self.ws.take() {
                if link.conn.state() == ws_net::State::Open {
                    self.ws_close(
                        &mut link,
                        ws_net::CloseCode::GOING_AWAY,
                        "server shutting down",
                    );
                    self.end.get_or_insert(EndReason::Drained);
                    link.finish = true;
                    link.timer = io.now() + CLOSE_WAIT;
                }
                self.ws = Some(link);
            }
            return self.upgraded_data(io, &[]).1;
        }
        self.upgraded_data(io, &[]).1
    }

    /// Waits for input in the idle phase (a drain or the idle timeout closes
    /// the connection there), with the link's deadline.
    fn ws_idle<I: Io>(io: &mut I, link: &WsLink) {
        io.set_phase(Phase::Idle);
        if link.close_due.is_some() || link.finish {
            // A close's wait bounds the messages queued ahead of it too.
            io.bound_write(link.timer);
        } else {
            // A ping waits until what is queued is sent (D-126). The idle
            // trim's time comes first if it is sooner (D-145).
            io.set_exchange_deadline(Some(link.wake_at()));
        }
    }

    /// After the 101 left: the HTTP engine's memory back, the timers, then
    /// `upgraded` and `opened`.
    fn ws_open<I: Io>(&mut self, io: &mut I, link: &mut WsLink) {
        // A drain tells this connection, so it can send its 1001 (D-092).
        self.shared
            .control
            .register_upgraded(self.connection, io.waker());
        // The HTTP engine and the body buffer are not used again: the engine
        // goes whole (D-155), its buffer zeroed first on a wiping profile.
        self.engine = None;
        ex!(self).body = Vec::new();
        let now = io.now();
        link.last_input = now;
        link.timer = now + link.interval;
        io.set_idle_timeout(Some(link.interval * 2 + CLOSE_WAIT));
        Self::ws_idle(io, link);
        self.ws_announce(link);
    }

    /// `upgraded`, then `opened` (and from then on `closed` is owed), each
    /// under the panic option. The envelope is the exchange's: the
    /// connection's, or over HTTP/2 the stream's.
    pub(super) fn ws_announce(&mut self, link: &mut WsLink) {
        let shared = Arc::clone(&self.shared);
        let conn = UpgradedConn {
            env: ex!(self).env.clone(),
            protocol: "websocket",
            subprotocol: link.subprotocol,
            named: link.subprotocol_name.clone(),
        };
        let catch = shared.catch_panics;
        if catch {
            let env = &ex!(self).env;
            if catch_unwind(AssertUnwindSafe(|| shared.service.upgraded(env, conn))).is_err() {
                self.ws_panicked(link);
            }
        } else {
            shared.service.upgraded(&ex!(self).env, conn);
        }
        if link.finish || link.conn.state() != ws_net::State::Open {
            // `upgraded` panicked: the socket closes without `opened`.
            return;
        }
        // From here `closed` follows, whatever `opened` does.
        link.opened = true;
        let env = &ex!(self).env;
        let mut wc = WebSocketConn {
            conn: &mut link.conn,
            max_pending: link.max_pending,
            outbox: &link.outbox,
        };
        let service = &*link.service;
        let panicked = if catch {
            catch_unwind(AssertUnwindSafe(|| service.opened(env, &mut wc))).is_err()
        } else {
            service.opened(env, &mut wc);
            false
        };
        if panicked {
            self.ws_panicked(link);
        }
    }

    /// Feeds input to ws-net and hands every complete message to the
    /// service. Stops while the client is not reading. `None`: a checkpoint
    /// killed the connection.
    pub(super) fn ws_read<I: Io>(
        &mut self,
        io: &mut I,
        link: &mut WsLink,
        input: &[u8],
    ) -> Option<usize> {
        let mut consumed = 0;
        loop {
            if link.conn.output().len() >= link.max_pending {
                break;
            }
            let fed = if !link.backlog.is_empty() {
                let n = link.conn.feed(&link.backlog);
                link.backlog.drain(..n);
                n
            } else if consumed < input.len() {
                let n = link.conn.feed(&input[consumed..]);
                consumed += n;
                n
            } else {
                0
            };
            if fed > 0 {
                link.last_input = io.now();
                link.ping_at = None;
            }
            let text = match link.conn.poll() {
                Ok(ws_net::Event::Text(t)) => {
                    link.partial_since = None;
                    link.text.clear();
                    crate::engine::push_str_wiping(&mut link.text, t, self.wipe);
                    true
                }
                Ok(ws_net::Event::Binary(b)) => {
                    link.partial_since = None;
                    link.scratch.clear();
                    crate::engine::extend_wiping(&mut link.scratch, b, self.wipe);
                    false
                }
                Ok(ws_net::Event::Close(frame)) => {
                    link.code = Some(frame.map_or(1005, |f| f.code.as_u16()));
                    self.end.get_or_insert(EndReason::ClientClose);
                    link.finish = true;
                    break;
                }
                Ok(ws_net::Event::Closed) => {
                    link.finish = true;
                    break;
                }
                Ok(ws_net::Event::NeedInput) => {
                    if fed > 0 && link.partial_since.is_none() {
                        // Bytes in and no message out: one is part-way.
                        let now = io.now();
                        link.partial_since = Some(now);
                        link.timer = link.deadline(link.timer);
                    }
                    if fed == 0 {
                        break;
                    }
                    continue;
                }
                Ok(_) => continue,
                Err(e) => {
                    // ws-net queued the Close with the right code.
                    link.code = e.close_code().map(|c| c.as_u16());
                    self.end = Some(EndReason::ProtocolError);
                    link.finish = true;
                    break;
                }
            };
            match self.ws_gate(link) {
                Gate::Deliver => {}
                Gate::Closed => break,
                Gate::Abort => return None,
            }
            self.ws_deliver(link, text);
            if link.conn.state() != ws_net::State::Open {
                // The service closed: wait for the client's Close, briefly.
                // Senders are refused from now on, as after any Close.
                link.outbox.close(self.wipe);
                link.timer = io.now() + CLOSE_WAIT;
                break;
            }
        }
        Some(consumed)
    }

    /// The checks a request passes before its service call, for each
    /// message and once an interval on a quiet connection: the control
    /// line, then the checkpoint.
    fn ws_gate(&mut self, link: &mut WsLink) -> Gate {
        link.checked_at = Instant::now();
        let critical = self
            .tables
            .profiles
            .compiled(self.facts.profile)
            .is_some_and(|c| c.profile.critical);
        let refused = match self.checkpoint() {
            ControlState::Draining | ControlState::Stopping => {
                self.end = Some(EndReason::Drained);
                Some((ws_net::CloseCode::GOING_AWAY, "server draining"))
            }
            ControlState::Lockdown if !critical => {
                self.end = Some(EndReason::Shed);
                Some((ws_net::CloseCode::TRY_AGAIN_LATER, "try again later"))
            }
            ControlState::Shed { from_lane } if ex!(self).env.lane >= from_lane => {
                self.end = Some(EndReason::Shed);
                Some((ws_net::CloseCode::TRY_AGAIN_LATER, "try again later"))
            }
            _ => None,
        };
        if let Some((code, reason)) = refused {
            self.ws_close(link, code, reason);
            link.timer = Instant::now() + CLOSE_WAIT;
            return Gate::Closed;
        }
        match self
            .shared
            .checkpoint
            .check(&ex!(self).env, CheckpointAt::BeforeDispatch)
        {
            Verdict::Pass => Gate::Deliver,
            Verdict::Deny { .. } => {
                self.end = Some(EndReason::Denied);
                self.ws_close(link, ws_net::CloseCode::POLICY_VIOLATION, "denied");
                link.timer = Instant::now() + CLOSE_WAIT;
                Gate::Closed
            }
            Verdict::Kill => Gate::Abort,
        }
    }

    /// One service call with the message in `scratch`.
    fn ws_deliver(&mut self, link: &mut WsLink, text: bool) {
        let catch = self.shared.catch_panics;
        let panicked = {
            let WsLink {
                conn,
                service,
                scratch,
                text: text_buf,
                max_pending,
                outbox,
                ..
            } = &mut *link;
            let message = if text {
                WsMessage::Text(text_buf)
            } else {
                WsMessage::Binary(scratch)
            };
            let mut wc = WebSocketConn {
                conn,
                max_pending: *max_pending,
                outbox,
            };
            let service = &**service;
            let env = &ex!(self).env;
            if catch {
                catch_unwind(AssertUnwindSafe(|| service.message(env, message, &mut wc))).is_err()
            } else {
                service.message(env, message, &mut wc);
                false
            }
        };
        link.clear_message(self.wipe, MESSAGE_RETAIN);
        if panicked {
            self.ws_panicked(link);
        }
    }

    fn ws_panicked(&mut self, link: &mut WsLink) {
        self.shared
            .observer
            .service_error(&ex!(self).env, "the service panicked");
        self.end = Some(EndReason::ServicePanic);
        self.ws_close(link, ws_net::CloseCode::INTERNAL_ERROR, "");
        link.timer = Instant::now() + CLOSE_WAIT;
    }

    pub(super) fn ws_close(&mut self, link: &mut WsLink, code: ws_net::CloseCode, reason: &str) {
        if link.conn.state() == ws_net::State::Open {
            let _ = link.conn.close(code, reason);
            link.code = Some(code.as_u16());
        }
        // Nothing leaves after the Close: `WsSender`s are refused with
        // `Closed` from now on, not taken and dropped, and what waits is
        // dropped (zeroed first under a wiping profile).
        link.outbox.close(self.wipe);
    }

    /// Hands ws-net's output to the transport; `false` while some waits.
    fn ws_push<I: Io>(&mut self, io: &mut I, link: &mut WsLink) -> bool {
        loop {
            let out = link.conn.output();
            if out.is_empty() {
                return true;
            }
            let n = io.push(out);
            if n == 0 {
                // Output is queued with the transport now. The link's
                // deadline may have been set before it was (on open, before
                // `opened` queued its messages), and net-io checks it in the
                // wait to write: set again, a ping's deadline is held back
                // until the output is sent, and a close's still bounds the
                // write (D-129).
                Self::ws_idle(io, link);
                io.set_phase(Phase::Sending);
                return false;
            }
            link.conn.advance_output(n);
            self.count(io, Count::BytesOut(n as u64));
        }
    }

    fn kill_upgraded(&mut self) -> Step {
        self.end = Some(EndReason::CheckpointKill);
        self.state = State::Closed;
        Step::Abort
    }
}
