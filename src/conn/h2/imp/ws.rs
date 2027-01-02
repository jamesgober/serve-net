//! WebSocket over HTTP/2 (RFC 8441, D-136): an extended `CONNECT` the
//! service upgrades becomes a tunnel on its stream. The `200` head goes out
//! without `END_STREAM`, ws-net runs on the stream's `DATA` both ways, and
//! the stream ends with the close handshake.
//!
//! The steps are the upgraded machine's (`upgraded.rs`): the checks before
//! each message, the service calls, the close, the pings. While a stream's
//! WebSocket runs, its exchange stands in for the connection's, so those
//! steps read the stream's envelope; an end they record is the stream's and
//! is dropped, since the connection goes on. What differs is the transport:
//! output goes through the stream's window and h2-net's output budget, input
//! waits in the link's backlog and its window opens as ws-net takes it, and
//! a tunnel's timer is one of the streams' deadlines.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Instant;

use h2_net::ErrorCode;
use h2_net::frame::StreamId;

use super::super::super::upgraded::{CLOSE_WAIT, SenderClose};
use super::super::super::{Conn, Io, ex};
use super::{H2Link, H2Stream, Phase2};
use crate::engine::{Family, RefusalKind, Service};
use crate::error::EndReason;
use crate::hooks::{Checkpoint, CheckpointAt, Hooks, Observer, Verdict};
use crate::net::ControlState;
use crate::service::{RequestEnd, UpgradeTarget};
use crate::ws::{Outbox, WsLink};

/// What a drive left the tunnel in.
enum After {
    /// Open, or closing with output still to send.
    Open,
    /// The close is done and everything is out: end the stream.
    Done,
    /// No handshake to wait for: reset the stream.
    Cancel,
    /// The stream is gone on h2-net's side.
    Gone,
    /// A checkpoint killed the connection.
    Kill,
}

/// Why an upgrade's handshake fields do not fit.
enum Handshake {
    /// The client's fault: a 400.
    Malformed,
    /// The service chose a subprotocol the client did not offer: a 500.
    NotOffered,
}

/// The upgrade's handshake fields over HTTP/2 (RFC 8441 section 5): a
/// `sec-websocket-version` of 13, once, and the subprotocol among those
/// offered. No key and no accept: the stream is the proof.
fn handshake(
    head: &http_net::OwnedRequestHead,
    subprotocol: Option<&str>,
) -> Result<(), Handshake> {
    let view = head.view();
    let mut versions = view.header_all("sec-websocket-version");
    if versions.next() != Some(&b"13"[..]) || versions.next().is_some() {
        return Err(Handshake::Malformed);
    }
    if let Some(p) = subprotocol {
        let offered = view
            .header_all("sec-websocket-protocol")
            .flat_map(|v| v.split(|b| *b == b','))
            .map(<[u8]>::trim_ascii)
            .any(|t| !t.is_empty() && t == p.as_bytes());
        if !offered {
            return Err(Handshake::NotOffered);
        }
    }
    Ok(())
}

impl<F: Family, S: Service<F>, H: Hooks> Conn<F, S, H> {
    /// The service upgraded a request on this stream: the checks, the `200`,
    /// and the WebSocket in place of the body.
    pub(super) fn h2_ws_switch<I: Io>(
        &mut self,
        io: &mut I,
        link: &mut H2Link<F>,
        id: u32,
        target: UpgradeTarget,
    ) {
        const NOT_OFFERED: &str =
            "an upgrade the request did not offer, or a subprotocol it did not offer";
        let UpgradeTarget::WebSocket(ws) = target;
        let _ = self.checkpoint();
        let Some(st) = link.streams.get(&id) else {
            return;
        };
        if !st.websocket {
            return self.h2_ws_internal(io, link, id, NOT_OFFERED);
        }
        match self
            .shared
            .checkpoint
            .check(&st.ex.env, CheckpointAt::BeforeDispatch)
        {
            Verdict::Pass => {}
            Verdict::Deny { status } => {
                return self.h2_refuse(
                    io,
                    link,
                    id,
                    RefusalKind::Denied,
                    status,
                    None,
                    RequestEnd::Denied,
                );
            }
            Verdict::Kill => return self.h2_kill(link),
        }
        match handshake(&st.head, ws.subprotocol_name()) {
            Ok(()) => {}
            Err(Handshake::Malformed) => {
                return self.h2_refuse(
                    io,
                    link,
                    id,
                    RefusalKind::Malformed,
                    400,
                    None,
                    RequestEnd::Refused(RefusalKind::Malformed),
                );
            }
            Err(Handshake::NotOffered) => return self.h2_ws_internal(io, link, id, NOT_OFFERED),
        }
        let profile = ws.profile.unwrap_or(st.ex.env.profile);
        let Some(max_pending) = self.tables.profiles.compiled(profile).map(|c| {
            ws.max_pending
                .unwrap_or(c.limits.max_pending_output as usize)
        }) else {
            return self.h2_ws_internal(io, link, id, "upgrade to a profile that does not exist");
        };
        let stream = StreamId::masked(id);
        let fields: Vec<(&str, &[u8])> = ws
            .subprotocol_name()
            .map(|p| ("sec-websocket-protocol", p.as_bytes()))
            .into_iter()
            .collect();
        if link.conn.send_headers(stream, 200, &fields, false).is_err() {
            // The stream is gone already.
            return self.h2_end_stream(link, id, RequestEnd::PeerGone);
        }
        let now = io.now();
        let outbox = Arc::new(Outbox::new(io.waker(), self.connection, max_pending));
        let mut tunnel = WsLink::new(&ws, max_pending, now, outbox);
        if !link.ws_registered {
            // A drain tells this connection, so its tunnels send their 1001.
            self.shared
                .control
                .register_upgraded(self.connection, io.waker());
            link.ws_registered = true;
        }
        let Some(st) = link.streams.get_mut(&id) else {
            return;
        };
        if let Some(r) = st.ex.request.as_mut() {
            r.status = Some(200);
        }
        // The upgrade request is done; the stream now carries the WebSocket.
        st.ex.finish(
            &self.shared,
            RequestEnd::Upgraded,
            self.draining_seen,
            self.wipe,
        );
        st.phase = Phase2::Tunnel;
        st.ex.body = Vec::new();
        tunnel.last_input = now;
        tunnel.timer = now + tunnel.interval;
        st.ws = Some(Box::new(tunnel));
        let _ = self.h2_ws_run(io, link, id, |this, _io, ws| {
            this.ws_announce(ws);
            After::Open
        });
    }

    /// A reply that switches (`HttpReply::upgrade`) on a stream whose
    /// request asked with `HeadAction::UpgradeLater`: the control line
    /// again (seconds may have passed since admission), then the switch,
    /// which asks the checkpoint and checks the handshake.
    pub(super) fn h2_late_switch<I: Io>(
        &mut self,
        io: &mut I,
        link: &mut H2Link<F>,
        id: u32,
        subprotocol: Option<Box<str>>,
    ) {
        let Some(st) = link.streams.get_mut(&id) else {
            return;
        };
        let Some(mut target) = st.late.take() else {
            return self.h2_ws_internal(
                io,
                link,
                id,
                "upgrade on a request that did not ask for one with UpgradeLater",
            );
        };
        let lane = st.ex.env.lane;
        let critical = self
            .tables
            .profiles
            .compiled(st.ex.env.profile)
            .is_some_and(|c| c.profile.critical);
        let retry = Some(core::time::Duration::from_secs(1));
        let refused = match self.checkpoint() {
            ControlState::Draining | ControlState::Stopping => {
                Some((RefusalKind::Draining, RequestEnd::Drained))
            }
            ControlState::Lockdown if !critical => Some((RefusalKind::Busy, RequestEnd::Shed)),
            ControlState::Shed { from_lane } if lane >= from_lane => {
                Some((RefusalKind::Busy, RequestEnd::Shed))
            }
            _ => None,
        };
        if let Some((kind, end)) = refused {
            return self.h2_refuse(io, link, id, kind, 503, retry, end);
        }
        let UpgradeTarget::WebSocket(ws) = &mut *target;
        ws.late_subprotocol = subprotocol;
        self.h2_ws_switch(io, link, id, *target);
    }

    /// A service fault in an upgrade: reported, and the request gets a 500.
    pub(super) fn h2_ws_internal<I: Io>(
        &mut self,
        io: &mut I,
        link: &mut H2Link<F>,
        id: u32,
        why: &'static str,
    ) {
        if let Some(st) = link.streams.get(&id) {
            self.shared.observer.service_error(&st.ex.env, why);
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

    /// `DATA` for a tunnel: it waits in the backlog, its window shut until
    /// ws-net takes it (the backpressure that holds a fast client to the
    /// service's pace).
    pub(super) fn h2_ws_data(st: &mut H2Stream<F>, data: &[u8], end: bool, wipe: bool) {
        if let Some(ws) = st.ws.as_mut() {
            crate::engine::extend_wiping(&mut ws.backlog, data, wipe);
            st.held = st.held.saturating_add(data.len());
        }
        if end {
            st.peer_ended = true;
        }
    }

    /// Moves a tunnel along: what `WsSender`s queued, ws-net's output into
    /// the stream, the backlog into ws-net, and the end once the close is
    /// done.
    pub(super) fn h2_ws_drive<I: Io>(&mut self, io: &mut I, link: &mut H2Link<F>, id: u32) {
        let stream = StreamId::masked(id);
        let peer_ended = link.streams.get(&id).is_some_and(|s| s.peer_ended);
        let mut taken = 0usize;
        let after = self.h2_ws_run(io, link, id, |this, io, ws| {
            let now = io.now();
            match Self::ws_take_outbox(ws) {
                SenderClose::None => {}
                SenderClose::Waiting => {
                    // The close waits behind messages; it is bounded all the same.
                    if ws.close_due.is_none() {
                        let due = now + CLOSE_WAIT;
                        ws.close_due = Some(due);
                        ws.timer = ws.timer.min(due);
                    }
                }
                SenderClose::Now(code, reason) => {
                    this.ws_close(ws, ws_net::CloseCode::new(code), &reason);
                    ws.close_due = None;
                    ws.timer = now + CLOSE_WAIT;
                }
            }
            After::Open
        });
        if !matches!(after, Some(After::Open)) {
            return self.h2_ws_after(link, id, after);
        }
        loop {
            let mut moved = false;
            let mut after = After::Open;
            let Some(st) = link.streams.get_mut(&id) else {
                return;
            };
            let Some(ws) = st.ws.as_mut() else {
                return;
            };
            let out = ws.conn.output();
            if !out.is_empty() {
                match link.conn.send_data(stream, out, false) {
                    Ok(0) => {}
                    Ok(n) => {
                        ws.conn.advance_output(n);
                        moved = true;
                    }
                    Err(_) => after = After::Gone,
                }
            }
            if matches!(after, After::Gone) {
                return self.h2_ws_after(link, id, Some(after));
            }
            let read =
                !ws.finish && !ws.backlog.is_empty() && ws.conn.output().len() < ws.max_pending;
            let eof = !ws.finish && ws.backlog.is_empty() && peer_ended;
            if read {
                let before = ws.backlog.len();
                let r = self.h2_ws_run(io, link, id, |this, io, ws| {
                    match this.ws_read(io, ws, &[]) {
                        Some(_) => After::Open,
                        None => After::Kill,
                    }
                });
                if !matches!(r, Some(After::Open)) {
                    return self.h2_ws_after(link, id, r);
                }
                if let Some(st) = link.streams.get_mut(&id) {
                    let left = st.ws.as_ref().map_or(0, |w| w.backlog.len());
                    let n = before.saturating_sub(left);
                    if n > 0 {
                        st.held = st.held.saturating_sub(n);
                        taken += n;
                        moved = true;
                    }
                }
            } else if eof {
                // The client ended its side: what it sent is handled.
                // The close ws-net queued gets the close wait to leave.
                ws.conn.feed_eof();
                ws.finish = true;
                ws.timer = io.now() + CLOSE_WAIT;
                moved = true;
            }
            if !moved {
                break;
            }
        }
        if taken > 0 {
            link.conn.release(stream, taken);
        }
        if let Some(ws) = link.streams.get_mut(&id).and_then(|s| s.ws.as_mut()) {
            ws.arm_trim(|| io.now());
        }
        let done = link
            .streams
            .get_mut(&id)
            .and_then(|s| s.ws.as_mut())
            .is_some_and(|ws| {
                (ws.finish || ws.conn.state() == ws_net::State::Closed)
                    && ws.conn.output().is_empty()
            });
        if done {
            self.h2_ws_after(link, id, Some(After::Done));
        }
    }

    /// A tunnel's timer: a ping is due, the client did not answer one, a
    /// message trickled past its time, or a close ran out of time.
    pub(super) fn h2_ws_timer<I: Io>(&mut self, io: &mut I, link: &mut H2Link<F>, id: u32) {
        let after = self.h2_ws_run(io, link, id, |this, io, ws| {
            let now = io.now();
            ws.trim_if_due(now, this.wipe);
            let due = ws.last_input + ws.interval;
            let slow = ws
                .partial_since
                .is_some_and(|since| now >= since + ws.message_timeout);
            if ws.finish || ws.conn.state() != ws_net::State::Open {
                // The close handshake ran out of time.
                After::Cancel
            } else if ws.close_due.is_some_and(|due| now >= due) {
                // A `WsSender` close waited behind messages the client never
                // read: no handshake to wait for.
                After::Cancel
            } else if slow {
                this.ws_close(ws, ws_net::CloseCode::POLICY_VIOLATION, "message too slow");
                ws.finish = true;
                ws.partial_since = None;
                ws.timer = now + CLOSE_WAIT;
                After::Open
            } else if now < due {
                ws.timer = ws.deadline(due);
                After::Open
            } else if ws.ping_at.is_some() {
                // A whole interval since the ping, and not one byte back.
                After::Cancel
            } else {
                let _ = ws.conn.send_ping(&[]);
                ws.ping_at = Some(now);
                ws.timer = ws.deadline(now + ws.interval);
                After::Open
            }
        });
        match after {
            Some(After::Open) => self.h2_ws_drive(io, link, id),
            other => self.h2_ws_after(link, id, other),
        }
    }

    /// A drain: every open tunnel says 1001 and ends once that is out.
    pub(super) fn h2_ws_drain(link: &mut H2Link<F>, now: Instant) {
        for ws in link.streams.values_mut().filter_map(|s| s.ws.as_mut()) {
            if ws.conn.state() == ws_net::State::Open {
                let _ = ws
                    .conn
                    .close(ws_net::CloseCode::GOING_AWAY, "server shutting down");
                ws.code = Some(ws_net::CloseCode::GOING_AWAY.as_u16());
                ws.finish = true;
                ws.timer = now + CLOSE_WAIT;
            }
        }
    }

    /// The stream ended, however it ended: the service hears it once, and
    /// the tunnel's buffers go (zeroed first under a wiping profile).
    pub(super) fn h2_ws_closed(&mut self, st: &mut H2Stream<F>) {
        let Some(mut ws) = st.ws.take() else {
            return;
        };
        ws.outbox.close(self.wipe);
        if ws.opened {
            ws.service.closed(&st.ex.env, ws.code);
        }
        ws.release(self.wipe);
    }

    /// Runs `f` on a tunnel with the stream's exchange standing in for the
    /// connection's. `None` when the stream or its tunnel is gone. A panic
    /// the option lets through puts both back before it goes on.
    fn h2_ws_run<I: Io>(
        &mut self,
        io: &mut I,
        link: &mut H2Link<F>,
        id: u32,
        f: impl FnOnce(&mut Self, &mut I, &mut WsLink) -> After,
    ) -> Option<After> {
        let st = link.streams.get_mut(&id)?;
        let mut ws = st.ws.take()?;
        core::mem::swap(ex!(self), &mut st.ex);
        let saved = self.end.take();
        let r = catch_unwind(AssertUnwindSafe(|| f(self, io, &mut ws)));
        // The end the steps recorded is the stream's: the connection goes on.
        let _: Option<EndReason> = core::mem::replace(&mut self.end, saved);
        if let Some(st) = link.streams.get_mut(&id) {
            core::mem::swap(ex!(self), &mut st.ex);
            st.ws = Some(ws);
        }
        match r {
            Ok(after) => Some(after),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    /// Ends a tunnel's stream as `after` says.
    fn h2_ws_after(&mut self, link: &mut H2Link<F>, id: u32, after: Option<After>) {
        let stream = StreamId::masked(id);
        match after {
            None | Some(After::Open) => {}
            Some(After::Done) => {
                let _ = link.conn.send_data(stream, &[], true);
                if !link.streams.get(&id).is_some_and(|s| s.peer_ended) {
                    // The client's side is done too: it may stop sending.
                    link.conn.reset(stream, ErrorCode::NO_ERROR);
                }
                self.h2_end_stream(link, id, RequestEnd::Upgraded);
            }
            Some(After::Cancel) => {
                link.conn.reset(stream, ErrorCode::CANCEL);
                self.h2_end_stream(link, id, RequestEnd::Upgraded);
            }
            Some(After::Gone) => self.h2_end_stream(link, id, RequestEnd::PeerGone),
            Some(After::Kill) => self.h2_kill(link),
        }
    }
}
