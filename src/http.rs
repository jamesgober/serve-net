//! The HTTP family: one request view and one reply for every HTTP ingress.

use core::fmt;
use std::time::Duration;

use http_net::{
    BodyPlan, Headers, Method, OutgoingBody, OwnedRequestHead, RequestHead, ResponseHeadRef,
    Version,
};

use crate::Finished;
use crate::client::{ClientInfo, IngressKind};
use crate::config::{Limits, Profile, ProxyKind};
use crate::engine::http1::engine_error;
use crate::engine::{
    DetachedRequest, EngineError, Family, HeadContext, Http1, OutBuf, RefusalKind, Service,
};
use crate::envelope::Envelope;
use crate::forwarded::{self, FieldLines, Lines, WalkError};
use crate::reply::Reply;
use crate::service::{HeadAction, Outcome, UpgradeTarget, UpgradedConn, WorkClass};

/// The reply an HTTP service writes.
pub type HttpReply = Reply<HttpFamily>;

/// The HTTP family: HTTP/1.1, HTTP/2 (feature `h2`), and FastCGI from 0.12,
/// all producing [`HttpHead`], [`HttpRequest`], and [`HttpReply`].
#[derive(Clone, Copy, Debug, Default)]
pub struct HttpFamily;

/// A request head, borrowed from the engine's buffer.
///
/// Every accessor is a slice of the bytes that arrived. `authority` is the
/// normalized authority: the trusted proxy's when `trust_host` is on, else
/// the absolute-form authority or the `Host` field.
#[derive(Clone, Copy)]
pub struct HttpHead<'a> {
    raw: RequestHead<'a>,
    client: ClientInfo,
    /// The authority a trusted source gave; `None` with `from_host` means
    /// the request's own `Host` (or `:authority`), read when asked for.
    authority: Option<&'a str>,
    /// The authority is the request's own, read from `raw` on demand: most
    /// services never ask, and a view is built twice per request (D-154).
    from_host: bool,
    /// An HTTP/2 extended `CONNECT` for `websocket` (RFC 8441), seen as
    /// the `GET` it replaces.
    h2_websocket: bool,
}

impl<'a> HttpHead<'a> {
    /// The head as the engine parsed it.
    #[cfg(feature = "ws")]
    pub(crate) fn raw(&self) -> &RequestHead<'a> {
        &self.raw
    }

    /// An HTTP/2 extended `CONNECT` for `websocket`.
    #[cfg(feature = "ws")]
    pub(crate) fn is_h2_websocket(&self) -> bool {
        self.h2_websocket
    }

    /// The method.
    #[must_use]
    pub fn method(&self) -> Method {
        self.raw.method()
    }

    /// The method exactly as received.
    #[must_use]
    pub fn method_str(&self) -> &'a str {
        self.raw.method_str()
    }

    /// The target exactly as received.
    #[must_use]
    pub fn target(&self) -> &'a str {
        self.raw.target()
    }

    /// The path, percent-encoding kept.
    #[must_use]
    pub fn path(&self) -> &'a str {
        self.raw.path()
    }

    /// The query, after the first `?`.
    #[must_use]
    pub fn query(&self) -> Option<&'a str> {
        self.raw.query()
    }

    /// The protocol version.
    #[must_use]
    pub fn version(&self) -> Version {
        self.raw.version()
    }

    /// The first field with this name (ASCII case-insensitive).
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&'a [u8]> {
        self.raw.header(name)
    }

    /// The first field with this name, when it is UTF-8.
    #[must_use]
    pub fn header_str(&self, name: &str) -> Option<&'a str> {
        self.raw.header_str(name)
    }

    /// Every field with this name, in order.
    pub fn header_all<'n>(&self, name: &'n str) -> impl Iterator<Item = &'a [u8]> + use<'a, 'n> {
        self.raw.header_all(name)
    }

    /// Every field in arrival order.
    #[must_use]
    pub fn headers(&self) -> Fields<'a> {
        Fields {
            inner: FieldSource::Head(self.raw.headers()),
        }
    }

    /// The normalized authority.
    #[must_use]
    pub fn authority(&self) -> Option<&'a str> {
        if self.from_host {
            self.raw.host()
        } else {
            self.authority
        }
    }

    /// The request's client.
    #[must_use]
    pub fn client(&self) -> &ClientInfo {
        &self.client
    }

    /// The declared body length.
    #[must_use]
    pub fn content_length(&self) -> Option<u64> {
        self.raw.content_length()
    }

    /// Whether the client waits for `100 Continue` before its body.
    #[must_use]
    pub fn expects_continue(&self) -> bool {
        self.raw.expects_continue()
    }

    /// Whether the request offers an upgrade (never true for `h2c` alone).
    /// Over HTTP/2, an extended `CONNECT` for `websocket` (RFC 8441) is
    /// one: it arrives as the `GET` it replaces, without the HTTP/1.1
    /// `Upgrade` fields.
    #[must_use]
    pub fn is_upgrade(&self) -> bool {
        self.raw.is_upgrade() || self.h2_websocket
    }
}

impl fmt::Debug for HttpHead<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // http-net's Debug redacts credential fields.
        f.debug_struct("HttpHead")
            .field("head", &self.raw)
            .field("client", &self.client)
            .finish()
    }
}

/// Every field of a head in arrival order: `(name, value)`.
#[derive(Clone)]
pub struct Fields<'a> {
    inner: FieldSource<'a>,
}

#[derive(Clone)]
enum FieldSource<'a> {
    Head(Headers<'a>),
    Copy(&'a [u8], core::slice::Iter<'a, (Span, Span)>),
    /// A reply's fields: names, values, and the spans into each.
    Reply(
        &'a [u8],
        &'a [u8],
        core::slice::Iter<'a, (u32, u32, u32, u32)>,
    ),
}

impl<'a> Iterator for Fields<'a> {
    type Item = (&'a str, &'a [u8]);
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            FieldSource::Head(h) => h.next(),
            FieldSource::Copy(bytes, spans) => {
                let (name, value) = spans.next()?;
                let name = core::str::from_utf8(name.of(bytes)).unwrap_or("");
                Some((name, value.of(bytes)))
            }
            FieldSource::Reply(names, values, spans) => {
                let &(ns, ne, vs, ve) = spans.next()?;
                let name = names.get(ns as usize..ne as usize).unwrap_or(&[]);
                let name = core::str::from_utf8(name).unwrap_or("");
                Some((name, values.get(vs as usize..ve as usize).unwrap_or(&[])))
            }
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.inner {
            FieldSource::Head(h) => h.size_hint(),
            FieldSource::Copy(_, spans) => spans.size_hint(),
            FieldSource::Reply(_, _, spans) => spans.size_hint(),
        }
    }
}

impl ExactSizeIterator for Fields<'_> {}

/// The request body.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HttpBody<'a> {
    /// No body.
    Empty,
    /// The whole buffered body.
    Full(&'a [u8]),
    /// One piece of a body read under `BodyPolicy::Stream`.
    Chunk {
        /// The bytes of this piece, possibly none.
        bytes: &'a [u8],
        /// Whether the body ends here.
        last: bool,
    },
}

impl<'a> HttpBody<'a> {
    /// The body bytes (empty for `Empty`).
    #[must_use]
    pub fn bytes(&self) -> &'a [u8] {
        match self {
            HttpBody::Empty => &[],
            HttpBody::Full(b) | HttpBody::Chunk { bytes: b, .. } => b,
        }
    }
}

/// The request an HTTP service answers.
#[derive(Clone, Copy)]
pub struct HttpRequest<'a> {
    head: HttpHead<'a>,
    body: &'a [u8],
    /// For one piece of a streamed body: whether it is the last.
    chunk: Option<bool>,
}

impl<'a> HttpRequest<'a> {
    /// The head.
    #[must_use]
    pub fn head(&self) -> &HttpHead<'a> {
        &self.head
    }

    /// The method.
    #[must_use]
    pub fn method(&self) -> Method {
        self.head.method()
    }

    /// The path.
    #[must_use]
    pub fn path(&self) -> &'a str {
        self.head.path()
    }

    /// The query.
    #[must_use]
    pub fn query(&self) -> Option<&'a str> {
        self.head.query()
    }

    /// The first field with this name.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&'a [u8]> {
        self.head.header(name)
    }

    /// The request's client.
    #[must_use]
    pub fn client(&self) -> &ClientInfo {
        self.head.client()
    }

    /// The body.
    #[must_use]
    pub fn body(&self) -> HttpBody<'a> {
        match self.chunk {
            Some(last) => HttpBody::Chunk {
                bytes: self.body,
                last,
            },
            None if self.body.is_empty() => HttpBody::Empty,
            None => HttpBody::Full(self.body),
        }
    }

    /// The buffered body bytes, or empty.
    #[must_use]
    pub fn body_bytes(&self) -> &'a [u8] {
        self.body
    }

    /// An owned, `Send` copy of the head, for work that outlives `call`.
    #[must_use]
    pub fn detach_head(&self) -> DetachedHead {
        DetachedHead::of(&self.head)
    }
}

/// A request a pool thread answers: the head, the normalized facts, the body
/// (or a streamed body's piece, and whether it is the last).
struct OwnedRequest {
    /// `None` only inside `drop`.
    head: Option<OwnedRequestHead>,
    client: ClientInfo,
    authority: Option<Box<str>>,
    body: Box<[u8]>,
    chunk: Option<bool>,
}

impl Drop for OwnedRequest {
    /// The copies are zeroed on every profile (D-111, D-140): an offloaded
    /// request is slow work, and copying and zeroing a 64 KiB body takes
    /// under 1.1 us (`test_detach_cost_on_a_parsed_head`, D-146). The head's
    /// zeroing covers its spare capacity too.
    fn drop(&mut self) {
        crate::engine::wipe_bytes(&mut self.body);
        if let Some(head) = self.head.take() {
            head.wipe();
        }
    }
}

impl DetachedRequest<HttpFamily> for OwnedRequest {
    fn with(&self, call: &mut dyn FnMut(&HttpRequest<'_>)) {
        let Some(head) = &self.head else { return };
        call(&HttpRequest {
            head: HttpHead {
                raw: head.view(),
                client: self.client,
                authority: self.authority.as_deref(),
                from_host: false,
                h2_websocket: false,
            },
            body: &self.body,
            chunk: self.chunk,
        });
    }
}

/// Where a value sits in a [`DetachedHead`]'s bytes.
#[derive(Clone, Copy, Debug)]
struct Span {
    start: u32,
    len: u32,
}

impl Span {
    fn of(self, bytes: &[u8]) -> &[u8] {
        let start = self.start as usize;
        bytes.get(start..start + self.len as usize).unwrap_or(&[])
    }
}

/// An owned, `Send` copy of a request head with the same accessors as
/// [`HttpHead`], for work that outlives `call`.
///
/// ```
/// let site = serve_net::handler(|req, reply| {
///     let head = req.detach_head();
///     let worker = std::thread::spawn(move || head.path().to_owned());
///     reply.text(200, &worker.join().unwrap());
/// });
/// let reply = serve_net::testing::respond(&site, b"GET /jobs HTTP/1.1\r\nHost: a\r\n\r\n");
/// assert_eq!(reply.text(), "/jobs");
/// ```
pub struct DetachedHead {
    bytes: Vec<u8>,
    method: Method,
    version: Version,
    method_str: Span,
    target: Span,
    path: Span,
    query: Option<Span>,
    fields: Vec<(Span, Span)>,
}

impl Drop for DetachedHead {
    /// Zeroed on every profile (D-111): a head may hold credentials, and it is
    /// typically under 1 KiB, about 50 ns [est.].
    fn drop(&mut self) {
        crate::engine::wipe_bytes(&mut self.bytes);
    }
}

/// Fields whose values `Debug` never prints.
const CREDENTIALS: [&str; 4] = [
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
];

impl DetachedHead {
    fn of(head: &HttpHead<'_>) -> Self {
        let mut bytes = Vec::with_capacity(512);
        let mut put = |value: &[u8]| {
            let start = bytes.len() as u32;
            bytes.extend_from_slice(value);
            Span {
                start,
                len: value.len() as u32,
            }
        };
        let method_str = put(head.method_str().as_bytes());
        let target = put(head.target().as_bytes());
        let path = put(head.path().as_bytes());
        let query = head.query().map(|q| put(q.as_bytes()));
        let fields = head
            .headers()
            .map(|(name, value)| (put(name.as_bytes()), put(value)))
            .collect();
        DetachedHead {
            bytes,
            method: head.method(),
            version: head.version(),
            method_str,
            target,
            path,
            query,
            fields,
        }
    }

    fn text(&self, span: Span) -> &str {
        core::str::from_utf8(span.of(&self.bytes)).unwrap_or("")
    }

    /// The method.
    #[must_use]
    pub fn method(&self) -> Method {
        self.method
    }

    /// The method exactly as received.
    #[must_use]
    pub fn method_str(&self) -> &str {
        self.text(self.method_str)
    }

    /// The target exactly as received.
    #[must_use]
    pub fn target(&self) -> &str {
        self.text(self.target)
    }

    /// The path, percent-encoding kept.
    #[must_use]
    pub fn path(&self) -> &str {
        self.text(self.path)
    }

    /// The query, after the first `?`.
    #[must_use]
    pub fn query(&self) -> Option<&str> {
        self.query.map(|q| self.text(q))
    }

    /// The protocol version.
    #[must_use]
    pub fn version(&self) -> Version {
        self.version
    }

    /// The first field with this name (ASCII case-insensitive).
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&[u8]> {
        self.headers()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, value)| value)
    }

    /// Every field with this name, in order.
    pub fn header_all<'s>(&'s self, name: &'s str) -> impl Iterator<Item = &'s [u8]> + 's {
        self.headers()
            .filter(move |(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, value)| value)
    }

    /// Every field in arrival order.
    #[must_use]
    pub fn headers(&self) -> Fields<'_> {
        Fields {
            inner: FieldSource::Copy(&self.bytes, self.fields.iter()),
        }
    }
}

impl fmt::Debug for DetachedHead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("DetachedHead");
        d.field("method", &self.method_str())
            .field("target", &self.target());
        let fields: Vec<(&str, &str)> = self
            .headers()
            .map(|(n, v)| {
                let secret = CREDENTIALS.iter().any(|c| n.eq_ignore_ascii_case(c));
                let value = if secret {
                    "<redacted>"
                } else {
                    core::str::from_utf8(v).unwrap_or("<binary>")
                };
                (n, value)
            })
            .collect();
        d.field("fields", &fields).finish()
    }
}

impl fmt::Debug for HttpRequest<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpRequest")
            .field("head", &self.head)
            .field("body_len", &self.body.len())
            .finish()
    }
}

/// The most fields one reply may carry; more turns it into the 500 refusal.
const MAX_FIELDS: usize = 64;
/// Reply fields written from a list on the stack; more take one allocation
/// per reply (D-154).
const INLINE_FIELDS: usize = 16;

/// The HTTP family's reply data. Services use [`HttpReply`]'s methods.
#[derive(Default)]
pub struct HttpParts {
    status: u16,
    names: Vec<u8>,
    values: Vec<u8>,
    spans: Vec<(u32, u32, u32, u32)>,
    body: Vec<u8>,
    body_static: Option<&'static [u8]>,
    close: bool,
    retry_after: Option<u64>,
    invalid: bool,
    /// The service opened a streamed reply.
    streaming: bool,
    /// Bytes of a streamed reply in earlier parts.
    sent: u64,
    /// The length a streamed reply declared (`stream_sized`).
    sized: Option<u64>,
    /// The head of a streamed reply left with an earlier part.
    head_sent: bool,
    /// Why the last part failed, for the observer.
    fault: Option<&'static str>,
    /// `respond` wrote a head that a body follows; serve-net sends the body
    /// from here (`Family::reply_body`).
    send_body: bool,
    /// The connection's profile wipes: set each time the parts are readied,
    /// so a field value or body that outgrows its block zeroes the block it
    /// leaves, and a body set again zeroes the one it replaces (D-140).
    wipe: bool,
    /// The reply is a protocol switch (`HttpReply::upgrade`), with the
    /// subprotocol named when switching, if any.
    switch: Option<Option<Box<str>>>,
}

/// Reading a reply back, through [`Reply::parts`](crate::Reply::parts): what
/// the service set so far, for a cache or a test. The fields are the ones set
/// with `header`, `text`, and `html`; serve-net adds `content-length`, `date`,
/// `retry-after`, and `connection` when it writes the reply, and an invalid
/// field still turns the reply into the 500 refusal then.
impl HttpParts {
    /// The status: 200 until the service sets one.
    #[must_use]
    pub fn status(&self) -> u16 {
        if self.status == 0 { 200 } else { self.status }
    }

    /// The first field with this name, compared without letter case.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&[u8]> {
        self.header_all(name).next()
    }

    /// Every field with this name, in the order set.
    pub fn header_all<'s, 'n>(
        &'s self,
        name: &'n str,
    ) -> impl Iterator<Item = &'s [u8]> + use<'s, 'n> {
        self.headers()
            .filter(move |(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v)
    }

    /// Every field in the order set: `(name, value)`.
    #[must_use]
    pub fn headers(&self) -> Fields<'_> {
        Fields {
            inner: FieldSource::Reply(&self.names, &self.values, self.spans.iter()),
        }
    }

    /// The body: the static one, or the bytes copied in. For a streamed
    /// reply, the part not yet sent.
    #[must_use]
    pub fn body(&self) -> &[u8] {
        self.body_static.unwrap_or(&self.body)
    }

    /// Whether the service opened a streamed reply ([`Reply::stream`](crate::Reply::stream)).
    #[must_use]
    pub fn is_streamed(&self) -> bool {
        self.streaming
    }

    /// Whether the connection ends after this reply (`close`).
    #[must_use]
    pub fn closes(&self) -> bool {
        self.close
    }

    /// The `Retry-After` set, in whole seconds.
    #[must_use]
    pub fn retry_after(&self) -> Option<Duration> {
        self.retry_after.map(Duration::from_secs)
    }

    /// Keeps the stream open and drops the part already encoded.
    fn next_part(&mut self, wipe: bool) {
        self.sent += self.body.len() as u64;
        self.head_sent = true;
        self.wipe = wipe;
        if wipe {
            crate::engine::wipe_bytes(&mut self.values);
            crate::engine::wipe_bytes(&mut self.body);
        }
        // The head left with the first part: fields set again go nowhere.
        self.names.clear();
        self.values.clear();
        self.spans.clear();
        self.body.clear();
    }

    fn clear(&mut self, wipe: bool) {
        if wipe {
            crate::engine::wipe_bytes(&mut self.values);
            crate::engine::wipe_bytes(&mut self.body);
        }
        self.status = 0;
        self.names.clear();
        self.values.clear();
        self.spans.clear();
        self.body.clear();
        self.body_static = None;
        self.close = false;
        self.retry_after = None;
        self.invalid = false;
        self.streaming = false;
        self.sent = 0;
        self.sized = None;
        self.head_sent = false;
        self.fault = None;
        self.send_body = false;
        self.wipe = wipe;
        self.switch = None;
    }

    /// Whether the reply asks to switch protocols (unit tests).
    #[cfg(test)]
    pub(crate) fn switch_asked(&self) -> Option<Option<&str>> {
        self.switch.as_ref().map(|s| s.as_deref())
    }

    /// Empties the copied body, zeroing it first on a wiping profile.
    #[inline]
    fn drop_body(&mut self) {
        if self.wipe {
            crate::engine::wipe_bytes(&mut self.body);
        }
        self.body.clear();
    }

    /// Checks a sized stream's next part against its length before any of
    /// it is written: more than the length fails at once; ending short fails
    /// on the last part. Nothing of a failing part leaves, so the client
    /// never sees a body that looks whole.
    fn check_sized(&mut self, last: bool, head_only: bool) -> Result<(), EngineError> {
        let Some(len) = self.sized else {
            return Ok(());
        };
        let total = self.sent.saturating_add(self.body.len() as u64);
        let fault = if total > len {
            "a sized reply sent more than its length"
        } else if last && total < len && !head_only {
            "a sized reply ended short of its length"
        } else {
            return Ok(());
        };
        self.fault = Some(fault);
        Err(EngineError {
            kind: RefusalKind::Internal,
            status: 500,
        })
    }
}

impl fmt::Debug for HttpParts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Field values may hold credentials (set-cookie): only names and sizes.
        let names: Vec<&str> = self
            .spans
            .iter()
            .map(|&(s, e, _, _)| {
                core::str::from_utf8(&self.names[s as usize..e as usize]).unwrap_or("?")
            })
            .collect();
        f.debug_struct("HttpParts")
            .field("status", &self.status)
            .field("fields", &names)
            .field(
                "body_len",
                &self.body_static.map_or(self.body.len(), <[u8]>::len),
            )
            .finish()
    }
}

/// A reply sent in parts; see [`HttpReply::stream`].
#[derive(Debug)]
pub struct ReplyStream<'a> {
    parts: &'a mut HttpParts,
}

impl ReplyStream<'_> {
    /// Adds bytes to this part. They are copied, and leave when `call` returns.
    pub fn send(&mut self, bytes: &[u8]) -> &mut Self {
        let p = &mut *self.parts;
        if p.wipe {
            crate::engine::extend_wiping(&mut p.body, bytes, true);
        } else {
            p.body.extend_from_slice(bytes);
        }
        self
    }

    /// The bytes sent in earlier parts: where a service that keeps no state
    /// of its own picks up.
    #[must_use]
    pub fn sent(&self) -> u64 {
        self.parts.sent
    }

    /// For a sized stream ([`HttpReply::stream_sized`]), the bytes still to
    /// send after this part; `None` for a chunked one.
    #[must_use]
    pub fn remaining(&self) -> Option<u64> {
        let sent = self.parts.sent.saturating_add(self.parts.body.len() as u64);
        self.parts.sized.map(|len| len.saturating_sub(sent))
    }
}

impl Reply<HttpFamily> {
    /// Switches protocols: to the target `head` gave with
    /// [`HeadAction::UpgradeLater`](crate::HeadAction::UpgradeLater), once
    /// the control line and the checkpoint pass again. In `call`, or
    /// through a deferred reply's token (`token.reply().upgrade()`, then
    /// `complete()`). Whatever else the reply holds is not sent; how the
    /// request ended comes to `done` (`RequestEnd::Upgraded`, or the
    /// refusal's end). On a request that did not ask with `UpgradeLater`,
    /// the reply is the 500 refusal. (0.12.16)
    pub fn upgrade(&mut self) {
        self.parts.switch = Some(None);
    }

    /// [`upgrade`](Self::upgrade), naming the subprotocol in the 101 (over
    /// HTTP/2, the 200): one the client offered, else the 500 refusal. The
    /// name is copied for this connection only. (0.12.16)
    pub fn upgrade_subprotocol(&mut self, name: &str) {
        self.parts.switch = Some(Some(name.into()));
    }

    /// Sends the reply in parts with chunked encoding (close-delimited to an
    /// HTTP/1.0 client), for bodies too large to hold or not yet known.
    ///
    /// Call it in every `call` of the reply and add the next part. Return
    /// [`Outcome::More`] to be called again once the client has taken this
    /// part, so a slow reader holds back the service and not memory; return
    /// [`Outcome::Done`] with the last part. The status and fields go with
    /// the first part, and each part passes `CheckpointAt::BeforeReply`.
    ///
    /// Once the head has left no refusal can follow it, so a panic, a denial,
    /// a timeout, or a service error closes the connection abortively and
    /// the client sees a truncated body.
    ///
    /// A part can be made on another thread, as a whole reply can: defer in
    /// that call ([`defer`](Self::defer)), add the part through the token, and
    /// hand it over with [`ReplyToken::complete_part`](crate::ReplyToken::complete_part),
    /// or with [`complete`](crate::ReplyToken::complete) for the last part.
    /// The part must still come within `reply_timeout`. Under `Offload` an
    /// `Io` or `Cpu` service makes every part on the pool. While a streamed
    /// request body is read, a piece's call can defer the same way (see
    /// [`BodyPolicy::Stream`](crate::BodyPolicy::Stream)).
    ///
    /// Cost: one call and one copy per part, nothing per byte held back.
    ///
    /// ```
    /// use serve_net::Outcome;
    /// const BLOCK: &[u8] = &[b'x'; 4096];
    ///
    /// struct Download;
    ///
    /// impl serve_net::HttpService for Download {
    ///     fn call(
    ///         &self,
    ///         _req: &serve_net::HttpRequest<'_>,
    ///         _env: &serve_net::Envelope,
    ///         reply: &mut serve_net::HttpReply,
    ///     ) -> Outcome {
    ///         reply.header("content-type", "application/octet-stream");
    ///         let mut stream = reply.stream();
    ///         stream.send(BLOCK);
    ///         if stream.sent() + 4096 < 1 << 20 { Outcome::More } else { Outcome::Done }
    ///     }
    /// }
    /// # let _ = Download;
    /// ```
    pub fn stream(&mut self) -> ReplyStream<'_> {
        self.parts.streaming = true;
        self.parts.body_static = None;
        ReplyStream {
            parts: &mut self.parts,
        }
    }

    /// Sends the reply in parts, like [`stream`](Self::stream), with a
    /// declared length: the head carries `content-length: len` and no
    /// chunked framing, so the client knows the size (a download's progress
    /// bar) and the connection can be reused after it.
    ///
    /// The parts must add up to exactly `len`. A part that would go past it
    /// fails the reply before any of that part is written, and a last part
    /// ([`Outcome::Done`] or [`Outcome::Close`]) that leaves it short fails
    /// it the same way. Either is reported to the observer as a
    /// `service_error`, the connection is never reused, and the client sees
    /// a body shorter than `len`: a 500 when nothing has left yet, otherwise
    /// an abortive close. To a `HEAD` request the head is the whole reply
    /// and the service is not called again.
    ///
    /// The length is fixed by the first part; later calls may use
    /// `stream_sized` or `stream`, and the `len` they pass is ignored.
    ///
    /// Cost: one compare per part; nothing per byte.
    ///
    /// ```
    /// use serve_net::Outcome;
    /// const SIZE: u64 = 1 << 20;
    /// const BLOCK: &[u8] = &[b'x'; 4096];
    ///
    /// struct Download;
    ///
    /// impl serve_net::HttpService for Download {
    ///     fn call(
    ///         &self,
    ///         _req: &serve_net::HttpRequest<'_>,
    ///         _env: &serve_net::Envelope,
    ///         reply: &mut serve_net::HttpReply,
    ///     ) -> Outcome {
    ///         let mut stream = reply.stream_sized(SIZE);
    ///         stream.send(BLOCK);
    ///         if stream.remaining() == Some(0) { Outcome::Done } else { Outcome::More }
    ///     }
    /// }
    /// # let _ = Download;
    /// ```
    pub fn stream_sized(&mut self, len: u64) -> ReplyStream<'_> {
        if !self.parts.head_sent {
            self.parts.sized = Some(len);
        }
        self.stream()
    }

    /// Sets the status (default 200).
    pub fn status(&mut self, status: u16) -> &mut Self {
        self.parts.status = status;
        self
    }

    /// Adds a field. An invalid name or value (a CR or LF, a control byte, a
    /// framing field such as `content-length`) turns the reply into the 500
    /// refusal when it is written.
    pub fn header(&mut self, name: &str, value: impl AsRef<[u8]>) -> &mut Self {
        let p = &mut self.parts;
        if p.spans.len() >= MAX_FIELDS {
            p.invalid = true;
            return self;
        }
        let value = value.as_ref();
        let (ns, vs) = (p.names.len() as u32, p.values.len() as u32);
        p.names.extend_from_slice(name.as_bytes());
        if p.wipe {
            crate::engine::extend_wiping(&mut p.values, value, true);
        } else {
            p.values.extend_from_slice(value);
        }
        p.spans
            .push((ns, p.names.len() as u32, vs, p.values.len() as u32));
        self
    }

    /// Sets the body, copied into the reply's reused buffer.
    pub fn body(&mut self, bytes: &[u8]) -> &mut Self {
        let p = &mut self.parts;
        if p.wipe {
            crate::engine::wipe_bytes(&mut p.body);
            p.body.clear();
            crate::engine::extend_wiping(&mut p.body, bytes, true);
        } else {
            p.body.clear();
            p.body.extend_from_slice(bytes);
        }
        p.body_static = None;
        self
    }

    /// Sets a static body, not copied.
    pub fn body_static(&mut self, bytes: &'static [u8]) -> &mut Self {
        self.parts.drop_body();
        self.parts.body_static = Some(bytes);
        self
    }

    /// Status, `content-type: text/plain; charset=utf-8`, and the text as body.
    pub fn text(&mut self, status: u16, text: &str) -> &mut Self {
        self.status(status)
            .header("content-type", "text/plain; charset=utf-8")
            .body(text.as_bytes())
    }

    /// Status, `content-type: text/html; charset=utf-8`, and the HTML as body.
    pub fn html(&mut self, status: u16, html: &str) -> &mut Self {
        self.status(status)
            .header("content-type", "text/html; charset=utf-8")
            .body(html.as_bytes())
    }

    /// Ends the connection after this reply.
    pub fn close(&mut self) -> &mut Self {
        self.parts.close = true;
        self
    }

    /// Adds `Retry-After` in whole seconds (at least 1).
    pub fn retry_after(&mut self, after: Duration) -> &mut Self {
        self.parts.retry_after = Some(after.as_secs().max(1));
        self
    }
}

/// Reads forwarding fields from an http-net head.
impl<'h> FieldLines<'h> for RequestHead<'h> {
    fn field_lines(&self, name: &str, out: &mut Lines<'h>) -> Result<(), WalkError> {
        for v in self.header_all(name) {
            out.push(v)?;
        }
        Ok(())
    }
}

/// `HttpFamily::head` behind a proxy: the forwarded walk, or the PROXY
/// header's facts, and the authority the source may set.
#[inline(never)]
fn behind_proxy<'a>(
    raw: RequestHead<'a>,
    cx: &HeadContext<'a>,
    base: ClientInfo,
    proxy: &crate::ProxySource,
) -> Result<(HttpHead<'a>, ClientInfo), EngineError> {
    let ingress_error = EngineError {
        kind: RefusalKind::Ingress,
        status: 400,
    };
    match proxy.kind {
        ProxyKind::Headers(source) => {
            if let Some(client) = cx.resolved {
                // Built again for the call: the walk already ran at the
                // head. The host is the proxy's only when that walk went
                // through a trusted hop; from any other peer the
                // forwarded fields are the client's own words (T-17).
                let host = if proxy.trust_host && client.ingress() == IngressKind::Forwarded {
                    forwarded::trusted_host(source, &raw)
                } else {
                    None
                };
                let authority = host.or_else(|| raw.host());
                return Ok((
                    HttpHead {
                        raw,
                        client,
                        authority,
                        from_host: false,
                        h2_websocket: false,
                    },
                    client,
                ));
            }
            // A Unix socket peer has no address; it passed its credential
            // check, so the walk starts from a trusted hop.
            let unix = base.ingress() == IngressKind::Unix;
            let peer = match base.peer() {
                Some(p) => Some(p),
                None if unix => None,
                None => return Err(ingress_error),
            };
            let rules = forwarded::Rules {
                source,
                trusted: &proxy.trusted,
                max_hops: proxy.max_hops,
                missing: proxy.missing,
                unknown: proxy.unknown,
                trust_scheme: proxy.trust_scheme,
                trust_host: proxy.trust_host,
            };
            let found = forwarded::resolve_from(
                peer.map(|p| p.ip()),
                peer.map_or(0, |p| p.port()),
                &rules,
                &raw,
            )
            .map_err(|_| ingress_error)?;
            let client = if found.forwarded {
                base.behind_proxy(found.client, found.port, found.hops, IngressKind::Forwarded)
                    .with_scheme(found.scheme.unwrap_or(cx.declared_scheme))
            } else {
                base
            };
            let authority = found.host.or_else(|| raw.host());
            Ok((
                HttpHead {
                    raw,
                    client,
                    authority,
                    from_host: false,
                    h2_websocket: false,
                },
                client,
            ))
        }
        ProxyKind::ProxyProtocol(_) => {
            // The session built the client from net-io's PROXY facts.
            let client = base;
            let tlv = if proxy.trust_host {
                cx.proxy_facts
                    .and_then(|f| f.authority())
                    .filter(|a| forwarded::valid_authority(a.as_bytes()))
            } else {
                None
            };
            Ok((
                HttpHead {
                    raw,
                    client,
                    authority: tlv.or_else(|| raw.host()),
                    from_host: false,
                    h2_websocket: false,
                },
                client,
            ))
        }
    }
}

impl Family for HttpFamily {
    type Engine = Http1;
    type Head<'a> = HttpHead<'a>;
    type Request<'a> = HttpRequest<'a>;
    type Parts = HttpParts;

    fn engine(&self, profile: &Profile, limits: &Limits) -> Http1 {
        let engine_limits = limits
            .engine
            .with_max_body(limits.max_body.min(limits.engine.max_body()));
        Http1::new(engine_limits, profile.wipe_buffers)
    }

    // Inline: passed through memory, the head's halves were written as two
    // words and read back as one, a store-forwarding stall on every view
    // (D-154). The proxy paths stay out of line in `behind_proxy`.
    #[inline]
    fn head<'a>(
        &self,
        raw: RequestHead<'a>,
        cx: &HeadContext<'a>,
    ) -> Result<(HttpHead<'a>, ClientInfo), EngineError> {
        let base = *cx.client;
        // T-42: the client's own `Host` against the name it gave the TLS
        // layer, before any service code sees the request. Checked once, at
        // the head; the view built again for the call is the same request.
        if cx.resolved.is_none() && cx.sni_check {
            if let Some(sni) = cx.tls.and_then(net_io::TlsInfo::sni) {
                if raw.host().is_some_and(|host| !same_host(host, sni)) {
                    return Err(EngineError {
                        kind: RefusalKind::Misdirected,
                        status: 421,
                    });
                }
            }
        }
        let Some(proxy) = cx.proxy else {
            return Ok((
                HttpHead {
                    raw,
                    client: base,
                    authority: None,
                    from_host: true,
                    h2_websocket: false,
                },
                base,
            ));
        };
        // Behind a proxy: out of line, so the direct path stays small (D-154).
        behind_proxy(raw, cx, base, proxy)
    }

    fn request<'a>(&self, head: HttpHead<'a>, body: &'a [u8]) -> HttpRequest<'a> {
        HttpRequest {
            head,
            body,
            chunk: None,
        }
    }

    fn request_chunk<'a>(&self, head: HttpHead<'a>, body: &'a [u8], last: bool) -> HttpRequest<'a> {
        HttpRequest {
            head,
            body,
            chunk: Some(last),
        }
    }

    fn reply_stream(&self, parts: &HttpParts) -> bool {
        parts.streaming
    }

    fn respond_stream(
        &self,
        engine: &mut Http1,
        parts: &mut HttpParts,
        first: bool,
        last: bool,
        unix_secs: u64,
        out: &mut OutBuf,
    ) -> Result<u16, EngineError> {
        let mut status = 0;
        if first {
            let head_only = engine
                .conn
                .request()
                .is_some_and(|r| r.method() == Method::Head);
            parts.check_sized(last, head_only)?;
            let (written, plan) = encode(engine, parts, true, unix_secs, out)?;
            status = written;
            if !matches!(plan, BodyPlan::Stream) {
                // A status without a body: the head was the reply.
                parts.streaming = false;
                return Ok(status);
            }
            if head_only {
                // `HEAD`: the head is the whole reply, and the service is
                // not asked for parts the client would never see.
                engine.conn.end_body(&mut out.bytes).map_err(engine_error)?;
                parts.streaming = false;
                return Ok(status);
            }
        } else {
            parts.check_sized(last, false)?;
        }
        if !parts.body.is_empty() {
            engine
                .conn
                .send_body(&parts.body, &mut out.bytes)
                .map_err(engine_error)?;
        }
        if last {
            engine.conn.end_body(&mut out.bytes).map_err(engine_error)?;
        }
        Ok(status)
    }

    fn next_stream_part(&self, parts: &mut HttpParts, wipe: bool) {
        parts.next_part(wipe);
    }

    fn reply_fault(&self, parts: &HttpParts) -> Option<&'static str> {
        parts.fault
    }

    fn detach(&self, request: &HttpRequest<'_>) -> Option<Box<dyn DetachedRequest<Self>>> {
        Some(Box::new(OwnedRequest {
            head: Some(request.head.raw.to_owned()),
            client: request.head.client,
            authority: request.head.authority().map(Box::from),
            body: Box::from(request.body),
            chunk: request.chunk,
        }))
    }

    fn new_parts(&self) -> HttpParts {
        HttpParts::default()
    }

    fn clear_parts(&self, parts: &mut HttpParts, wipe: bool) {
        parts.clear(wipe);
    }

    fn respond(
        &self,
        engine: &mut Http1,
        parts: &mut HttpParts,
        unix_secs: u64,
        out: &mut OutBuf,
    ) -> Result<u16, EngineError> {
        let (status, plan) = encode(engine, parts, false, unix_secs, out)?;
        // The body stays where the service put it (D-111).
        parts.send_body = matches!(plan, BodyPlan::Raw);
        Ok(status)
    }

    fn reply_body<'p>(&self, parts: &'p HttpParts) -> &'p [u8] {
        if !parts.send_body {
            return &[];
        }
        match parts.body_static {
            Some(b) => b,
            None => &parts.body,
        }
    }

    #[cfg(feature = "h2")]
    fn h2_head<'a>(
        &self,
        raw: http_net::RequestHead<'a>,
        cx: &HeadContext<'a>,
    ) -> Option<Result<(HttpHead<'a>, ClientInfo), EngineError>> {
        Some(self.head(raw, cx).map(|(mut head, client)| {
            head.h2_websocket = cx.h2_websocket;
            (head, client)
        }))
    }

    #[cfg(feature = "h2")]
    fn h2_reply<'p>(&self, parts: &'p HttpParts) -> Option<crate::engine::H2Reply<'p>> {
        Some(crate::engine::H2Reply {
            status: parts.status(),
            fields: parts.headers().collect(),
            body: parts.body(),
            streamed: parts.streaming,
            sized: parts.sized,
            sent: parts.sent,
            close: parts.close,
            retry_after: parts.retry_after,
            invalid: parts.invalid,
        })
    }

    fn upgrade_allowed(
        &self,
        head: &HttpHead<'_>,
        target: &UpgradeTarget,
    ) -> Result<(), EngineError> {
        let _ = &head;
        match *target {
            #[cfg(feature = "ws")]
            UpgradeTarget::WebSocket(ref t) => crate::ws::origin_allowed(head, t),
        }
    }

    fn upgrade(
        &self,
        engine: &mut Http1,
        target: &UpgradeTarget,
        unix_secs: u64,
        out: &mut OutBuf,
    ) -> Result<(), EngineError> {
        let _ = (&engine, unix_secs, &out);
        match *target {
            #[cfg(feature = "ws")]
            UpgradeTarget::WebSocket(ref t) => crate::ws::switch_http1(engine, t, unix_secs, out),
        }
    }

    fn upgrade_later_allowed(
        &self,
        head: &HttpHead<'_>,
        target: &UpgradeTarget,
    ) -> Result<(), EngineError> {
        let _ = &head;
        match *target {
            #[cfg(feature = "ws")]
            UpgradeTarget::WebSocket(ref t) => {
                crate::ws::origin_allowed(head, t)?;
                crate::ws::late_handshake(head, t)
            }
        }
    }

    fn take_switch(&self, parts: &mut HttpParts) -> Option<Option<Box<str>>> {
        parts.switch.take()
    }
}

/// Whether an authority (`host`, `host:port`, `[v6]:port`) names the TLS
/// server name `sni`: letter case, a port, and one trailing dot are ignored.
pub(crate) fn same_host(authority: &str, sni: &str) -> bool {
    let host = match authority.strip_prefix('[') {
        Some(rest) => rest.split_once(']').map_or(rest, |(h, _)| h),
        None => authority
            .rsplit_once(':')
            .filter(|(_, port)| port.bytes().all(|b| b.is_ascii_digit()))
            .map_or(authority, |(h, _)| h),
    };
    let host = host.strip_suffix('.').unwrap_or(host);
    let sni = sni.strip_suffix('.').unwrap_or(sni);
    !host.is_empty() && host.eq_ignore_ascii_case(sni)
}

/// Writes the reply's head. A streamed reply (`streamed`) is framed by its
/// declared length or chunked, and its parts follow through
/// `respond_stream`; a whole reply's body is sent from the parts by
/// serve-net (`Family::reply_body`), so it is never copied into the
/// connection's buffer.
fn encode(
    engine: &mut Http1,
    parts: &HttpParts,
    streamed: bool,
    unix_secs: u64,
    out: &mut OutBuf,
) -> Result<(u16, BodyPlan), EngineError> {
    if parts.invalid {
        return Err(EngineError {
            kind: RefusalKind::Internal,
            status: 500,
        });
    }
    let status = if parts.status == 0 { 200 } else { parts.status };
    // Filling an array sized for `MAX_FIELDS` cost every reply about 570
    // instructions (D-154); a reply with more than `INLINE_FIELDS` fields
    // pays one allocation instead.
    let wanted = parts.spans.len() + usize::from(parts.retry_after.is_some());
    let mut inline: [(&str, &[u8]); INLINE_FIELDS] = [("", &[]); INLINE_FIELDS];
    let mut spilled: Vec<(&str, &[u8])> = Vec::new();
    let fields: &mut [(&str, &[u8])] = if wanted <= INLINE_FIELDS {
        &mut inline
    } else {
        spilled.resize(wanted, ("", &[]));
        &mut spilled
    };
    let internal = EngineError {
        kind: RefusalKind::Internal,
        status: 500,
    };
    let mut n = 0;
    for &(ns, ne, vs, ve) in &parts.spans {
        let Ok(name) = core::str::from_utf8(&parts.names[ns as usize..ne as usize]) else {
            return Err(internal);
        };
        let Some(slot) = fields.get_mut(n) else {
            return Err(internal);
        };
        *slot = (name, &parts.values[vs as usize..ve as usize]);
        n += 1;
    }
    let mut digits = [0u8; 20];
    if let Some(secs) = parts.retry_after {
        let Some(slot) = fields.get_mut(n) else {
            return Err(internal);
        };
        *slot = ("retry-after", format_secs(secs, &mut digits));
        n += 1;
    }
    let body: &[u8] = match parts.body_static {
        Some(b) => b,
        None => &parts.body,
    };
    let outgoing = if streamed {
        parts
            .sized
            .map_or(OutgoingBody::Chunked, OutgoingBody::Length)
    } else if body.is_empty() {
        OutgoingBody::Empty
    } else {
        OutgoingBody::Full(body.len() as u64)
    };
    let mut head = ResponseHeadRef::new(status, &fields[..n], outgoing);
    head.close = parts.close;
    let date = engine.dates.update(unix_secs);
    let start = out.len();
    match engine.conn.write_head(&head, Some(date), out) {
        Ok(plan) => Ok((status, plan)),
        Err(e) => {
            out.bytes.truncate(start);
            let mut err = engine_error(e);
            err.kind = RefusalKind::Internal;
            err.status = 500;
            Err(err)
        }
    }
}

fn format_secs(mut n: u64, buf: &mut [u8; 20]) -> &[u8] {
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    &buf[i..]
}

/// The contract between serve-net and an HTTP service, in the order serve-net
/// calls it per request: `head`, then (after admission) `call`, then `done`.
pub trait HttpService: Send + Sync {
    /// How the service behaves.
    const WORK: WorkClass = WorkClass::Quick;

    /// The head is complete; before admission and before any body byte.
    fn head(&self, head: &HttpHead<'_>, env: &mut Envelope) -> HeadAction {
        let _ = (head, env);
        HeadAction::Proceed
    }

    /// The request is complete.
    fn call(&self, request: &HttpRequest<'_>, env: &Envelope, reply: &mut HttpReply) -> Outcome;

    /// After the 101 for an upgrade this service asked for in `head` left,
    /// and after `done` for that request. The conversation itself belongs to
    /// the upgrade target (a `WebSocketService`, feature `ws`).
    fn upgraded(&self, env: &Envelope, conn: UpgradedConn) {
        let _ = (env, conn);
    }

    /// Exactly once per request that reached `head`, on every path.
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

impl<S: HttpService> Service<HttpFamily> for S {
    const WORK: WorkClass = <S as HttpService>::WORK;
    fn head(&self, head: &HttpHead<'_>, env: &mut Envelope) -> HeadAction {
        HttpService::head(self, head, env)
    }
    fn call(&self, request: &HttpRequest<'_>, env: &Envelope, reply: &mut HttpReply) -> Outcome {
        HttpService::call(self, request, env, reply)
    }
    fn upgraded(&self, env: &Envelope, conn: UpgradedConn) {
        HttpService::upgraded(self, env, conn);
    }
    fn done(&self, env: &Envelope, finished: &Finished) {
        HttpService::done(self, env, finished);
    }
    fn reads_replied_at(&self) -> bool {
        HttpService::reads_replied_at(self)
    }
}

/// A closure as an [`HttpService`].
pub struct Handler<F> {
    f: F,
}

/// Starts an HTTP/1.1 server and returns it running: one direct TCP listener
/// per resolved address (`http-0`, `http-1`, ...), the default limits,
/// keep-alive, workers, and hooks, and net-io's `AllowAll` gate.
///
/// ```no_run
/// let server = serve_net::http("127.0.0.1:8080", |req, reply| {
///     match req.path() {
///         "/" => { reply.html(200, "<h1>It works</h1>"); }
///         _ => { reply.text(404, "not found"); }
///     }
/// })?;
/// server.wait();
/// # Ok::<(), serve_net::ServeError>(())
/// ```
///
/// # Errors
///
/// [`ServeError::Bind`](crate::ServeError::Bind) naming the address;
/// [`ServeError::Config`](crate::ServeError::Config) with
/// `RuleId::AddressResolve` when the address resolved to nothing.
pub fn http<A, F>(addr: A, handler: F) -> Result<crate::Running, crate::ServeError>
where
    A: std::net::ToSocketAddrs,
    F: Fn(&HttpRequest<'_>, &mut HttpReply) + Send + Sync + 'static,
{
    tier1(addr, None, handler)
}

/// As [`http`], behind a reverse proxy on the same host: the real client
/// comes from `X-Forwarded-For`, walked right to left and believed only when
/// the socket peer is in `trusted` (addresses and CIDR blocks separated by
/// commas or whitespace, `"127.0.0.1, ::1"`). A trusted peer that sends no
/// `X-Forwarded-For` is refused with 400; scheme and host are not taken from
/// the proxy (Tier 2 has `trust_scheme` and `trust_host`).
///
/// ```
/// // Refused at start-up: a trusting listener on every interface.
/// let err = serve_net::http_behind_proxy("0.0.0.0:8080", "127.0.0.1", |_req, reply| {
///     reply.text(200, "x");
/// })
/// .unwrap_err();
/// assert!(err.to_string().contains("public"));
/// ```
///
/// # Errors
///
/// As [`http`], plus [`ServeError::Config`](crate::ServeError::Config) with
/// `RuleId::PublicBind`, `TrustParse`, `TrustEmpty`, `TrustTooBroad`, or
/// `TrustWildcard`.
pub fn http_behind_proxy<A, F>(
    addr: A,
    trusted: &str,
    handler: F,
) -> Result<crate::Running, crate::ServeError>
where
    A: std::net::ToSocketAddrs,
    F: Fn(&HttpRequest<'_>, &mut HttpReply) + Send + Sync + 'static,
{
    use crate::error::{ConfigError, ConfigErrors, RuleId, Subject};
    let trusted = crate::TrustedProxies::parse(trusted).map_err(|e| {
        let error = match e {
            crate::AddrError::Empty => ConfigError::new(
                RuleId::TrustEmpty,
                Subject::Listener("http-0".to_owned()),
                "the trusted proxy list is empty",
                "list the proxies' addresses, for example \"127.0.0.1, ::1\"",
            ),
            _ => ConfigError::new(
                RuleId::TrustParse,
                Subject::Listener("http-0".to_owned()),
                "the trusted proxy list does not parse",
                "use addresses or CIDR blocks separated by commas, for example \"10.0.0.0/8\"",
            ),
        };
        crate::ServeError::Config(
            ConfigErrors::from_vec(vec![error]).unwrap_or_else(|| unreachable!()),
        )
    })?;
    tier1(addr, Some(trusted), handler)
}

/// The listeners of Tier 1: one per resolved address, `http-0`, `http-1`, ...
fn tier1<A, F>(
    addr: A,
    trusted: Option<crate::TrustedProxies>,
    handler: F,
) -> Result<crate::Running, crate::ServeError>
where
    A: std::net::ToSocketAddrs,
    F: Fn(&HttpRequest<'_>, &mut HttpReply) + Send + Sync + 'static,
{
    let addrs: Vec<std::net::SocketAddr> = addr
        .to_socket_addrs()
        .map(Iterator::collect)
        .unwrap_or_default();
    let spec = |name: &str, a: &[std::net::SocketAddr]| {
        let l = crate::ListenerSpec::tcp(name, a);
        match &trusted {
            None => l,
            Some(t) => l.ingress(crate::Ingress::Proxy(crate::ProxySource::forwarded_for(
                t.clone(),
            ))),
        }
    };
    let mut builder = crate::Server::builder();
    if addrs.is_empty() {
        // Resolves to nothing: validation names the rule.
        builder = builder.listener(spec("http-0", &[]));
    }
    for (i, a) in addrs.iter().enumerate() {
        builder = builder.listener(spec(&format!("http-{i}"), core::slice::from_ref(a)));
    }
    builder.serve(Handler { f: handler })
}

/// Turns a closure into an [`HttpService`] where a type is expected; the
/// closure needs no annotations.
///
/// ```
/// let site = serve_net::handler(|req, reply| { reply.text(200, req.path()); });
/// let reply = serve_net::testing::respond(&site, b"GET /hi HTTP/1.1\r\nHost: a\r\n\r\n");
/// assert_eq!(reply.text(), "/hi");
/// ```
pub fn handler<F>(f: F) -> Handler<F>
where
    F: Fn(&HttpRequest<'_>, &mut HttpReply) + Send + Sync + 'static,
{
    Handler { f }
}

impl<F> HttpService for Handler<F>
where
    F: Fn(&HttpRequest<'_>, &mut HttpReply) + Send + Sync + 'static,
{
    fn call(&self, request: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        (self.f)(request, reply);
        Outcome::Done
    }
    /// A handler has no `done`.
    fn reads_replied_at(&self) -> bool {
        false
    }
}

impl<F> fmt::Debug for Handler<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Handler")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `Offload` copies for a job, timed: the head (a browser-like
    /// GET, 12 fields, about 600 bytes), the authority, and the body, then
    /// the drop, which zeroes both copies. Run by hand with --release and
    /// --nocapture.
    #[test]
    #[ignore = "a timing loop; run by hand with --release and --nocapture"]
    fn test_detach_cost_on_a_parsed_head() {
        use crate::engine::Family;
        use std::hint::black_box;
        use std::time::Instant;
        let mut conn = http_net::ServerConn::new();
        let _ = conn.feed(
            b"GET /account/orders?page=2&sort=date HTTP/1.1\r\nHost: shop.example.com\r\n\
              User-Agent: Mozilla/5.0 (X11; Linux x86_64; rv:128.0) Gecko/20100101 Firefox/128.0\r\n\
              Accept: text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8\r\n\
              Accept-Language: en-US,en;q=0.5\r\nAccept-Encoding: gzip, deflate, br, zstd\r\n\
              Referer: https://shop.example.com/account\r\n\
              Cookie: sid=3f9a1c7e5b2d4f6a8c0e1b3d5f7a9c2e; theme=dark; consent=1\r\n\
              Connection: keep-alive\r\nUpgrade-Insecure-Requests: 1\r\nSec-Fetch-Dest: document\r\n\
              Sec-Fetch-Mode: navigate\r\nSec-Fetch-Site: same-origin\r\n\r\n",
        );
        let http_net::ServerEvent::Request(raw) = conn.poll().unwrap() else {
            panic!("no request head");
        };
        let client = ClientInfo::direct("127.0.0.1:4000".parse().unwrap(), false);
        let family = HttpFamily;
        // The empty body again last: the first sizes warm the allocator.
        for size in [0usize, 4 * 1024, 64 * 1024, 0] {
            let body = vec![b'b'; size];
            let req = HttpRequest {
                head: HttpHead {
                    raw,
                    client,
                    authority: Some("shop.example.com"),
                    from_host: false,
                    h2_websocket: false,
                },
                body: &body,
                chunk: None,
            };
            let n = if size > 4096 { 50_000u32 } else { 1_000_000 };
            for _ in 0..3 {
                let start = Instant::now();
                for _ in 0..n {
                    drop(black_box(family.detach(black_box(&req))));
                }
                let all = start.elapsed().as_secs_f64() * 1e9 / f64::from(n);
                let start = Instant::now();
                for _ in 0..n {
                    let mut copy: Box<[u8]> = Box::from(black_box(&body[..]));
                    // The copy is read before the wipe, so it is not elided.
                    black_box(&mut copy);
                    crate::engine::wipe_bytes(&mut copy);
                    drop(black_box(copy));
                }
                let body_ns = start.elapsed().as_secs_f64() * 1e9 / f64::from(n);
                eprintln!(
                    "detach and drop, {size}-byte body: {all:.0} ns, of which the body copy and its wipe {body_ns:.0} ns"
                );
            }
        }
    }

    /// T-42 and T-41's costs (D-149): the `Host` against the TLS server name
    /// per TLS request, and a WebSocket upgrade's `Origin` check.
    #[test]
    #[ignore = "a timing loop; run by hand with --release and --nocapture"]
    fn test_sni_and_origin_check_cost() {
        use std::hint::black_box;
        use std::time::Instant;
        let ns_per = |n: u32, f: &mut dyn FnMut()| {
            let mut best = f64::MAX;
            for _ in 0..5 {
                let start = Instant::now();
                for _ in 0..n {
                    f();
                }
                best = best.min(start.elapsed().as_secs_f64() * 1e9 / f64::from(n));
            }
            best
        };
        let sni = ns_per(20_000_000, &mut || {
            black_box(same_host(
                black_box("Chat.Example.com:443"),
                black_box("chat.example.com"),
            ));
        });
        eprintln!("Host against the TLS server name: {sni:.1} ns");
        #[cfg(feature = "ws")]
        {
            let mut conn = http_net::ServerConn::new();
            let _ = conn.feed(
                b"GET /chat HTTP/1.1\r\nHost: chat.example.com\r\n\
                  User-Agent: Mozilla/5.0 (X11; Linux x86_64; rv:128.0) Gecko/20100101 Firefox/128.0\r\n\
                  Accept: */*\r\nAccept-Language: en-US,en;q=0.5\r\n\
                  Accept-Encoding: gzip, deflate, br, zstd\r\nSec-WebSocket-Version: 13\r\n\
                  Origin: https://chat.example.com\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\
                  Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nConnection: keep-alive, Upgrade\r\n\
                  Cookie: sid=3f9a1c7e5b2d4f6a8c0e1b3d5f7a9c2e\r\nUpgrade: websocket\r\n\r\n",
            );
            let http_net::ServerEvent::Request(raw) = conn.poll().unwrap() else {
                panic!("no request head");
            };
            let head = HttpHead {
                raw,
                client: ClientInfo::direct("127.0.0.1:4000".parse().unwrap(), false),
                authority: Some("chat.example.com"),
                from_host: false,
                h2_websocket: false,
            };
            struct Quiet;
            impl crate::WebSocketService for Quiet {
                fn message(
                    &self,
                    _: &Envelope,
                    _: crate::WsMessage<'_>,
                    _: &mut crate::WebSocketConn<'_>,
                ) {
                }
            }
            let target = crate::WebSocketTarget::new(Quiet);
            assert!(crate::ws::origin_allowed(&head, &target).is_ok());
            let origin = ns_per(5_000_000, &mut || {
                black_box(crate::ws::origin_allowed(black_box(&head), &target).is_ok());
            });
            eprintln!("WebSocket Origin check, same-origin rule, 12 fields: {origin:.1} ns");
        }
    }

    #[test]
    fn test_same_host_ignores_case_port_and_one_trailing_dot() {
        assert!(same_host("admin.example.test", "admin.example.test"));
        assert!(same_host("ADMIN.Example.test:8443", "admin.example.test"));
        assert!(same_host("admin.example.test.", "admin.example.test"));
        assert!(same_host("admin.example.test", "admin.example.test."));
        assert!(same_host("[::1]:443", "::1"));
        assert!(!same_host("www.example.test", "admin.example.test"));
        assert!(!same_host("admin.example.test.evil", "admin.example.test"));
        assert!(!same_host("admin.example.tes", "admin.example.test"));
        assert!(!same_host(":443", "admin.example.test"));
        assert!(!same_host("", ""));
    }

    #[test]
    fn test_reply_debug_redacts_values() {
        let mut r = HttpReply::new(HttpParts::default());
        r.header("set-cookie", "sid=secret").text(200, "x");
        let text = format!("{r:?}");
        assert!(!text.contains("secret"));
        assert!(text.contains("set-cookie"));
    }

    #[test]
    fn test_reply_too_many_fields_is_invalid() {
        let mut r = HttpReply::new(HttpParts::default());
        for _ in 0..=MAX_FIELDS {
            r.header("x-a", "1");
        }
        assert!(r.parts.invalid);
    }

    #[test]
    fn test_parts_clear_wipes() {
        let mut r = HttpReply::new(HttpParts::default());
        r.header("x", "secret").body(b"secret");
        r.parts.clear(true);
        assert!(r.parts.values.is_empty() && r.parts.body.is_empty() && r.parts.spans.is_empty());
    }

    #[test]
    fn test_parts_readied_on_a_wiping_profile_grow_through_the_wipe() {
        let mut r = HttpReply::new(HttpParts::default());
        assert!(!r.parts.wipe);
        r.parts.clear(true);
        assert!(r.parts.wipe);
        // Values and the body outgrow their first blocks; the copies are
        // whole after each move (the old block is zeroed by `grow_wiping`).
        let long = vec![b'v'; 300];
        r.header("x-a", "1").header("x-b", &long[..]);
        assert_eq!(r.parts.header("x-b"), Some(&long[..]));
        r.body(b"short").body(&long);
        assert_eq!(r.parts.body(), &long[..]);
        r.body_static(b"static");
        assert!(r.parts.body.is_empty());
        assert_eq!(r.parts.body(), b"static");
        r.stream().send(b"a").send(&long);
        assert_eq!(r.parts.body().len(), 301);
        r.parts.next_part(false);
        assert!(!r.parts.wipe);
        r.parts.clear(true);
        assert!(r.parts.wipe);
        r.parts.clear(false);
        assert!(!r.parts.wipe);
    }
}
