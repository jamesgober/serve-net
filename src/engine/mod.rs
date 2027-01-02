//! Protocol engines and families (Tier 3).
//!
//! An engine is a sans-IO state machine: bytes in, events out; replies in,
//! bytes out. serve-net does every read and write. A family is a set of
//! engines that produce the same request view, so a service never depends on
//! how its requests arrived.

use core::fmt;
use std::time::Duration;

use crate::Finished;
use crate::client::ClientInfo;
#[cfg(feature = "http1")]
use crate::config::ProxySource;
use crate::config::{Limits, Profile};
use crate::envelope::Envelope;
use crate::reply::Reply;
use crate::service::{HeadAction, Outcome, UpgradeTarget, UpgradedConn, WorkClass};

#[cfg(feature = "http1")]
pub(crate) mod http1;
#[cfg(feature = "http1")]
pub use http1::Http1;

/// A sans-IO protocol engine bound to one connection.
pub trait Engine: Send + 'static {
    /// The current request's head, borrowed from the engine.
    type Head<'a>: Copy
    where
        Self: 'a;

    /// Copies what fits of `bytes` into the engine; returns the count taken.
    fn feed(&mut self, bytes: &[u8]) -> usize;
    /// The peer closed its sending side.
    fn feed_eof(&mut self);
    /// Advances one step. `EngineEvent::Head` means [`head`](Self::head) now
    /// returns the new request's head.
    fn poll(&mut self) -> Result<EngineEvent<'_>, EngineError>;
    /// The current request's head.
    fn head(&self) -> Option<Self::Head<'_>>;
    /// The current request's declared body length, when it has one.
    fn declared_length(&self) -> Option<u64>;
    /// Whether the current request waits for a go-ahead before its body.
    fn expects_continue(&self) -> bool {
        false
    }
    /// The size of the current request's head in bytes, for accounting.
    fn head_len(&self) -> usize {
        0
    }
    /// The phase, for deadlines.
    fn progress(&self) -> EngineProgress;
    /// Tells a client that waits for a go-ahead to send its body.
    fn send_continue(&mut self, out: &mut OutBuf) -> Result<(), EngineError> {
        let _ = out;
        Ok(())
    }
    /// Writes a refusal in the protocol's terms. Never fails: an engine that
    /// cannot write one writes nothing and the connection closes.
    fn refuse(&mut self, refusal: &Refusal, out: &mut OutBuf);
    /// Writes a refusal that leaves the connection open for the next
    /// request, when the protocol allows it: no body of the current request
    /// is still to come, and the connection can carry another request.
    /// Returns `false`, having written nothing, when it cannot; serve-net
    /// then writes [`refuse`](Self::refuse) and closes. Used for an
    /// admission shed that did not ask to close (0.12.6). The default never
    /// keeps the connection.
    fn refuse_keeping(&mut self, refusal: &Refusal, out: &mut OutBuf) -> bool {
        let _ = (refusal, out);
        false
    }
    /// The next reply carries the close signal and ends the connection.
    fn close_after_reply(&mut self);
    /// Whether the connection can carry another request after the current one.
    fn keep_alive(&self) -> bool;
    /// Replies completed on this connection.
    fn requests_served(&self) -> u64;
    /// Unread input after an upgrade.
    fn remaining_input(&self) -> &[u8];
    /// Back to the initial state for a new connection, keeping allocations.
    fn reset(&mut self);
    /// Releases memory while idle; returns whether any was released.
    fn shrink_idle(&mut self) -> bool {
        false
    }
    /// Whether an engine that [`shrink_idle`](Engine::shrink_idle) just
    /// emptied holds nothing a new one from [`Family::engine`] would not
    /// (its count of replies aside). serve-net then frees the engine while
    /// the connection is idle and makes another at the next byte, so an idle
    /// connection does not keep it. The default, `false`, keeps it.
    fn fresh_when_idle(&self) -> bool {
        false
    }
}

/// What an engine reports.
#[non_exhaustive]
#[derive(Debug, PartialEq, Eq)]
pub enum EngineEvent<'a> {
    /// A request head is complete; read it with [`Engine::head`].
    Head,
    /// Body bytes, valid until the next call on the engine.
    Body(&'a [u8]),
    /// The request body is complete.
    BodyEnd,
    /// More input is needed.
    NeedInput,
    /// The request is complete and waits for its reply.
    AwaitingReply,
    /// The connection now speaks another protocol.
    Upgraded,
    /// The connection is finished.
    Closed,
}

/// An engine's phase, which chooses the running deadline.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EngineProgress {
    /// Between requests.
    Idle,
    /// Some bytes of a head have arrived.
    Head,
    /// The head is complete; body bytes are outstanding.
    Body,
    /// The request is complete; its reply is not.
    AwaitingReply,
    /// A streamed reply is being written.
    WritingReply,
    /// The connection belongs to another protocol.
    Upgraded,
    /// Finished.
    Closed,
}

/// Why serve-net refuses a request; the engine formats it.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RefusalKind {
    /// The request was malformed.
    Malformed,
    /// A head or body over its budget.
    TooLarge,
    /// No complete head within the head deadline.
    HeadTimeout,
    /// The body did not finish within the request deadline.
    BodyTimeout,
    /// A deferred reply did not come in time.
    ReplyTimeout,
    /// Over a cap: admission or a soft connection cap.
    Busy,
    /// The server is draining.
    Draining,
    /// A checkpoint denied it.
    Denied,
    /// Forwarded facts or FastCGI parameters were missing or malformed.
    Ingress,
    /// The service refused it in `head`.
    Service,
    /// A service bug (an invalid reply, a dropped token, a panic).
    Internal,
    /// An upgrade from a web page the target's origin policy does not allow
    /// (cross-site WebSocket hijacking).
    CrossOrigin,
    /// The request names another host than the TLS server name the client
    /// asked for (HTTP 421, T-42).
    Misdirected,
}

impl RefusalKind {
    /// A stable snake_case name for logs.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            RefusalKind::Malformed => "malformed",
            RefusalKind::TooLarge => "too_large",
            RefusalKind::HeadTimeout => "head_timeout",
            RefusalKind::BodyTimeout => "body_timeout",
            RefusalKind::ReplyTimeout => "reply_timeout",
            RefusalKind::Busy => "busy",
            RefusalKind::Draining => "draining",
            RefusalKind::Denied => "denied",
            RefusalKind::Ingress => "ingress",
            RefusalKind::Service => "service",
            RefusalKind::Internal => "internal",
            RefusalKind::CrossOrigin => "cross_origin",
            RefusalKind::Misdirected => "misdirected",
        }
    }
}

/// A refusal serve-net asks the engine to write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refusal {
    /// Why.
    pub kind: RefusalKind,
    /// The protocol status (HTTP: 400 to 599).
    pub status: u16,
    /// `Retry-After`, when given.
    pub retry_after: Option<Duration>,
}

/// A peer error from [`Engine::poll`]: serve-net writes one refusal with this
/// status and closes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EngineError {
    /// The kind of refusal it becomes.
    pub kind: RefusalKind,
    /// The status of that refusal.
    pub status: u16,
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "engine refused the request: {} ({})",
            self.kind.as_str(),
            self.status
        )
    }
}

impl std::error::Error for EngineError {}

/// Where an engine encodes a reply: a reused byte buffer.
///
/// serve-net hands its whole content to the transport before writing, so the
/// egress check sees the whole reply.
#[derive(Default)]
pub struct OutBuf {
    pub(crate) bytes: Vec<u8>,
    /// The connection's profile wipes: growth zeroes the block it leaves.
    pub(crate) wipe: bool,
}

impl OutBuf {
    /// An empty buffer.
    #[must_use]
    pub fn new() -> Self {
        OutBuf {
            bytes: Vec::new(),
            wipe: false,
        }
    }

    /// Appends `bytes`.
    pub fn push(&mut self, bytes: &[u8]) {
        extend_wiping(&mut self.bytes, bytes, self.wipe);
    }

    /// The number of bytes held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Whether it holds nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// The bytes held.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    /// Empties it, zeroing the used bytes first when `wipe` is set.
    pub(crate) fn clear(&mut self, wipe: bool) {
        if wipe {
            wipe_bytes(&mut self.bytes);
        }
        self.bytes.clear();
    }

    /// The bytes it can hold without growing (tests).
    #[cfg(all(test, feature = "http1"))]
    pub(crate) fn capacity(&self) -> usize {
        self.bytes.capacity()
    }

    /// Releases capacity above `retain` bytes.
    pub(crate) fn shrink(&mut self, retain: usize) {
        if self.bytes.capacity() > retain {
            self.bytes.shrink_to(retain);
        }
    }
}

impl fmt::Debug for OutBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutBuf")
            .field("len", &self.bytes.len())
            .finish()
    }
}

#[cfg(feature = "http1")]
impl http_net::Output for OutBuf {
    fn put(&mut self, bytes: &[u8]) {
        extend_wiping(&mut self.bytes, bytes, self.wipe);
    }
    fn reserve(&mut self, additional: usize) {
        reserve_wiping(&mut self.bytes, additional, self.wipe);
    }
}

/// Makes room for `additional` more bytes. Growing a buffer frees its old
/// block; when `wipe` is set the contents move to the new block first and
/// the old one is zeroed, so no freed block keeps them (D-111).
/// Without `wipe` it is `Vec::reserve`, and the check is the one bool.
#[cfg(feature = "http1")]
#[inline]
pub(crate) fn reserve_wiping(buf: &mut Vec<u8>, additional: usize, wipe: bool) {
    if wipe && buf.capacity() - buf.len() < additional {
        drop(grow_wiping(buf, additional));
    } else {
        buf.reserve(additional);
    }
}

/// Moves `buf` into a block with room for `additional` more bytes and
/// returns the old block, zeroed, for the caller to free.
#[cold]
#[inline(never)]
fn grow_wiping(buf: &mut Vec<u8>, additional: usize) -> Vec<u8> {
    let need = buf.len().saturating_add(additional);
    let mut grown = Vec::with_capacity(need.max(buf.capacity().saturating_mul(2)));
    grown.extend_from_slice(buf);
    let mut old = core::mem::replace(buf, grown);
    wipe_bytes(&mut old);
    old
}

/// Appends `bytes`, growing as `reserve_wiping` does.
#[inline]
pub(crate) fn extend_wiping(buf: &mut Vec<u8>, bytes: &[u8], wipe: bool) {
    if wipe && buf.capacity() - buf.len() < bytes.len() {
        drop(grow_wiping(buf, bytes.len()));
    }
    buf.extend_from_slice(bytes);
}

/// Appends `text` to a string, growing as `reserve_wiping` does.
#[cfg(feature = "ws")]
pub(crate) fn push_str_wiping(s: &mut String, text: &str, wipe: bool) {
    if wipe && s.capacity() - s.len() < text.len() {
        let need = s.len().saturating_add(text.len());
        let mut grown = String::with_capacity(need.max(s.capacity().saturating_mul(2)));
        grown.push_str(s);
        let mut old = core::mem::replace(s, grown).into_bytes();
        wipe_bytes(&mut old);
    }
    s.push_str(text);
}

/// Frees `buf`. Under a wiping profile its whole block is zeroed first, the
/// spare capacity too, where a `drain` leaves the bytes it moved.
#[cfg(feature = "ws")]
pub(crate) fn free_wiping(buf: &mut Vec<u8>, wipe: bool) {
    if wipe {
        wipe_block(buf);
    }
    *buf = Vec::new();
}

/// Zeroes `buf`'s whole block and leaves it that long, all zeros.
#[cfg(feature = "ws")]
pub(crate) fn wipe_block(buf: &mut Vec<u8>) {
    let cap = buf.capacity();
    buf.clear();
    // Within the capacity: no allocation.
    buf.resize(cap, 0);
    wipe_bytes(buf);
}

/// Zeroes `bytes` with writes the optimizer keeps.
pub(crate) fn wipe_bytes(bytes: &mut [u8]) {
    for b in bytes.iter_mut() {
        *b = 0;
    }
    core::hint::black_box(&mut *bytes);
}

/// What a family's head conversion may read: the connection's client and the
/// listener's ingress rules.
pub struct HeadContext<'c> {
    pub(crate) client: &'c ClientInfo,
    #[cfg(feature = "http1")]
    pub(crate) proxy: Option<&'c ProxySource>,
    #[cfg(feature = "http1")]
    pub(crate) declared_scheme: crate::client::Scheme,
    /// The request's client as resolved at its head, when the view is built
    /// again for the service call: the walk is not repeated.
    pub(crate) resolved: Option<ClientInfo>,
    /// The facts of the connection's PROXY header, on a PROXY listener.
    #[cfg(feature = "http1")]
    pub(crate) proxy_facts: Option<&'c net_io::ProxyFacts>,
    /// The TLS handshake's facts, on a connection serve-net decrypts.
    pub(crate) tls: Option<&'c net_io::TlsInfo>,
    /// Whether a request naming another host than the TLS server name is
    /// refused (the listener did not `allow_sni_mismatch`).
    pub(crate) sni_check: bool,
    /// An HTTP/2 extended `CONNECT` for `websocket` (RFC 8441).
    #[cfg(feature = "h2")]
    pub(crate) h2_websocket: bool,
}

impl HeadContext<'_> {
    /// The connection's client (the socket peer, or the PROXY header's client).
    #[must_use]
    pub fn client(&self) -> &ClientInfo {
        self.client
    }

    /// The request's client, when the head was already resolved once.
    #[must_use]
    pub fn resolved(&self) -> Option<&ClientInfo> {
        self.resolved.as_ref()
    }

    /// The TLS handshake's facts, on a connection serve-net decrypts. A
    /// family whose protocol names a host checks it against `sni` as the
    /// HTTP family does (T-42).
    #[must_use]
    pub fn tls(&self) -> Option<&net_io::TlsInfo> {
        self.tls
    }

    /// Whether the listener checks a request's host against the TLS server
    /// name (`false` after `ListenerSpec::allow_sni_mismatch`).
    #[must_use]
    pub fn checks_sni(&self) -> bool {
        self.sni_check
    }
}

/// A set of engines that produce the same request view.
pub trait Family: Send + Sync + 'static {
    /// The engine connections of this family run.
    type Engine: Engine;
    /// The head view a service sees.
    type Head<'a>;
    /// The request a service answers.
    type Request<'a>;
    /// The reply data a service fills.
    type Parts: Default + Send + 'static;

    /// A new engine for a connection of `profile`.
    fn engine(&self, profile: &Profile, limits: &Limits) -> Self::Engine;
    /// The service's head view and the request's client, from the engine's head.
    fn head<'a>(
        &self,
        raw: <Self::Engine as Engine>::Head<'a>,
        cx: &HeadContext<'a>,
    ) -> Result<(Self::Head<'a>, ClientInfo), EngineError>;
    /// The request view, from the head view and the buffered body.
    fn request<'a>(&self, head: Self::Head<'a>, body: &'a [u8]) -> Self::Request<'a>;
    /// Fresh reply data.
    fn new_parts(&self) -> Self::Parts;
    /// Readies reply data for reuse; zeroes it when `wipe` is set.
    fn clear_parts(&self, parts: &mut Self::Parts, wipe: bool);
    /// Encodes the reply for the current request; returns the status written.
    fn respond(
        &self,
        engine: &mut Self::Engine,
        parts: &mut Self::Parts,
        unix_secs: u64,
        out: &mut OutBuf,
    ) -> Result<u16, EngineError>;
    /// The bytes of the current reply that follow what `respond` wrote, sent
    /// by serve-net straight from the reply data as the transport takes
    /// them: a large body is never copied into a per-connection buffer. Read
    /// after `respond` and until the reply has left; the default is none.
    fn reply_body<'p>(&self, parts: &'p Self::Parts) -> &'p [u8] {
        let _ = parts;
        &[]
    }
    /// The request view for one piece of a streamed body.
    fn request_chunk<'a>(
        &self,
        head: Self::Head<'a>,
        body: &'a [u8],
        last: bool,
    ) -> Self::Request<'a> {
        let _ = last;
        self.request(head, body)
    }
    /// Whether the service opened a streamed reply.
    fn reply_stream(&self, parts: &Self::Parts) -> bool {
        let _ = parts;
        false
    }
    /// Encodes one part of a streamed reply: the head first, the end last.
    /// Clears the stream in `parts` when the reply has no body to stream.
    /// Returns the status written with the head.
    fn respond_stream(
        &self,
        engine: &mut Self::Engine,
        parts: &mut Self::Parts,
        first: bool,
        last: bool,
        unix_secs: u64,
        out: &mut OutBuf,
    ) -> Result<u16, EngineError> {
        let _ = (engine, parts, first, last, unix_secs, out);
        Err(EngineError {
            kind: RefusalKind::Internal,
            status: 500,
        })
    }
    /// Readies reply data for the next part of a streamed reply.
    fn next_stream_part(&self, parts: &mut Self::Parts, wipe: bool) {
        self.clear_parts(parts, wipe);
    }
    /// Why the last [`respond_stream`](Family::respond_stream) failed, when
    /// the family knows better than "could not be encoded": for the
    /// observer's `service_error`.
    fn reply_fault(&self, parts: &Self::Parts) -> Option<&'static str> {
        let _ = parts;
        None
    }
    /// An owned copy of a request, for a service that runs on another thread;
    /// `None` keeps the service on the worker.
    fn detach(&self, request: &Self::Request<'_>) -> Option<Box<dyn DetachedRequest<Self>>>
    where
        Self: Sized,
    {
        let _ = request;
        None
    }
    /// Whether an upgrade the service asked for in `head` may go ahead,
    /// judged on the head view (where the trusted authority is known),
    /// before admission. An `Err` is written as the refusal and the
    /// connection closes; nothing is switched. The default allows it.
    fn upgrade_allowed(
        &self,
        head: &Self::Head<'_>,
        target: &UpgradeTarget,
    ) -> Result<(), EngineError> {
        let _ = (head, target);
        Ok(())
    }
    /// Whether an upgrade decided after `call` (`HeadAction::UpgradeLater`)
    /// may go on to `call`: the handshake and the target's policy, judged
    /// on the head before admission, so a bad one never reaches the
    /// service. The default refuses with 500: a family without upgrades.
    fn upgrade_later_allowed(
        &self,
        head: &Self::Head<'_>,
        target: &UpgradeTarget,
    ) -> Result<(), EngineError> {
        let _ = (head, target);
        Err(EngineError {
            kind: RefusalKind::Internal,
            status: 500,
        })
    }
    /// The switch a reply asks for, taken out of it: `Some` with the
    /// subprotocol named when switching, if any. The default has none.
    fn take_switch(&self, parts: &mut Self::Parts) -> Option<Option<Box<str>>> {
        let _ = parts;
        None
    }
    /// Checks the handshake of an upgrade the service asked for and writes
    /// the switch response. After it the engine reports
    /// [`EngineEvent::Upgraded`] and [`Engine::remaining_input`] holds the
    /// new protocol's first bytes. A family without upgrades refuses with 500.
    fn upgrade(
        &self,
        engine: &mut Self::Engine,
        target: &UpgradeTarget,
        unix_secs: u64,
        out: &mut OutBuf,
    ) -> Result<(), EngineError> {
        let _ = (engine, target, unix_secs, out);
        Err(EngineError {
            kind: RefusalKind::Internal,
            status: 500,
        })
    }
    /// The head view of an HTTP/2 request, which h2-net hands over as
    /// http-net's request head. `None`: this family does not speak HTTP/2
    /// (the default; only the HTTP family does).
    #[cfg(feature = "h2")]
    #[doc(hidden)]
    fn h2_head<'a>(
        &self,
        raw: http_net::RequestHead<'a>,
        cx: &HeadContext<'a>,
    ) -> Option<Result<(Self::Head<'a>, ClientInfo), EngineError>> {
        let _ = (raw, cx);
        None
    }
    /// A reply as HTTP/2 writes it. `None` for a family without HTTP/2.
    #[cfg(feature = "h2")]
    #[doc(hidden)]
    fn h2_reply<'p>(&self, parts: &'p Self::Parts) -> Option<H2Reply<'p>> {
        let _ = parts;
        None
    }
}

/// A reply as HTTP/2 writes it: the status, the fields, and the body.
#[cfg(feature = "h2")]
#[doc(hidden)]
#[derive(Debug)]
pub struct H2Reply<'p> {
    /// The status.
    pub status: u16,
    /// The fields, as the service set them.
    pub fields: Vec<(&'p str, &'p [u8])>,
    /// The whole body.
    pub body: &'p [u8],
    /// The service started a streamed reply.
    pub streamed: bool,
    /// The length a streamed reply declared (`stream_sized`).
    pub sized: Option<u64>,
    /// Bytes of a streamed reply sent in earlier parts.
    pub sent: u64,
    /// The service asked for the connection to close after this reply.
    pub close: bool,
    /// `Retry-After`, in seconds.
    pub retry_after: Option<u64>,
    /// A field the service set was refused when it was set.
    pub invalid: bool,
}

/// An owned copy of a family's request.
pub trait DetachedRequest<F: Family>: Send {
    /// Shows the service the same view the worker would have.
    fn with(&self, call: &mut dyn FnMut(&F::Request<'_>));
}

/// A service over a family's types: the same calls in the same order as
/// `HttpService` (feature `http1`).
pub trait Service<F: Family>: Send + Sync {
    /// How the service behaves.
    const WORK: WorkClass = WorkClass::Quick;
    /// The head is complete; before admission and any body byte.
    fn head(&self, head: &F::Head<'_>, env: &mut Envelope) -> HeadAction {
        let _ = (head, env);
        HeadAction::Proceed
    }
    /// The request is complete.
    fn call(&self, request: &F::Request<'_>, env: &Envelope, reply: &mut Reply<F>) -> Outcome;
    /// After a switch response the service asked for left.
    fn upgraded(&self, env: &Envelope, conn: UpgradedConn) {
        let _ = (env, conn);
    }
    /// Exactly once per request that reached `head`.
    fn done(&self, env: &Envelope, finished: &Finished) {
        let _ = (env, finished);
    }
    /// Whether `done` reads [`Finished::replied_at`]. serve-net reads the
    /// clock for it only when the service or the observer does (one clock
    /// read a request, about 20 ns on Linux); otherwise it is `None`. The
    /// default, `true`, keeps it.
    fn reads_replied_at(&self) -> bool {
        true
    }
}

/// The custom engine of a server that serves no custom family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoCustom {}

impl Engine for NoCustom {
    type Head<'a> = ();
    fn feed(&mut self, _bytes: &[u8]) -> usize {
        match *self {}
    }
    fn feed_eof(&mut self) {
        match *self {}
    }
    fn poll(&mut self) -> Result<EngineEvent<'_>, EngineError> {
        match *self {}
    }
    fn head(&self) -> Option<()> {
        match *self {}
    }
    fn declared_length(&self) -> Option<u64> {
        match *self {}
    }
    fn progress(&self) -> EngineProgress {
        match *self {}
    }
    fn refuse(&mut self, _refusal: &Refusal, _out: &mut OutBuf) {
        match *self {}
    }
    fn close_after_reply(&mut self) {
        match *self {}
    }
    fn keep_alive(&self) -> bool {
        match *self {}
    }
    fn requests_served(&self) -> u64 {
        match *self {}
    }
    fn remaining_input(&self) -> &[u8] {
        match *self {}
    }
    fn reset(&mut self) {
        match *self {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_growth_on_a_wiping_buffer_zeroes_the_old_block() {
        let mut buf = Vec::with_capacity(8);
        buf.extend_from_slice(b"secret!!");
        let old = grow_wiping(&mut buf, 8);
        assert_eq!(buf, b"secret!!");
        assert!(buf.capacity() >= 16);
        assert_eq!(old.len(), 8);
        assert!(old.iter().all(|&b| b == 0), "{old:?}");
        let mut buf = b"pass".to_vec();
        extend_wiping(&mut buf, b"word, and more than four bytes", true);
        assert_eq!(buf, b"password, and more than four bytes");
        #[cfg(feature = "ws")]
        {
            let mut s = String::with_capacity(2);
            s.push_str("ab");
            push_str_wiping(&mut s, "cdefgh", true);
            assert_eq!(s, "abcdefgh");
        }
        let mut out = OutBuf::new();
        out.wipe = true;
        out.push(&[7; 100]);
        out.push(&[8; 1000]);
        assert_eq!(out.len(), 1100);
    }

    #[test]
    fn test_outbuf_clear_and_wipe() {
        let mut o = OutBuf::new();
        o.push(b"hello world");
        assert_eq!(o.as_slice(), b"hello world");
        o.clear(true);
        assert!(o.is_empty());
    }

    #[test]
    fn test_refusal_kind_names() {
        assert_eq!(RefusalKind::Busy.as_str(), "busy");
        assert_eq!(
            Refusal {
                kind: RefusalKind::Malformed,
                status: 400,
                retry_after: None
            }
            .status,
            400
        );
    }
}
