//! Replies and deferred replies.
//!
//! A service fills a [`Reply`]. `defer()` moves its data into a
//! [`ReplyToken`] that another thread completes; the completion goes through
//! a per-connection slot (allocated once per connection, reused for every
//! later deferral) and wakes the worker that owns the connection.

use core::fmt;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use crate::sync::{AtomicBool, Mutex};

use crate::engine::Family;
use crate::hooks::JobService;
use crate::net::ConnectionId;
use crate::service::Outcome;

/// The wake token serve-net uses for deferred replies.
pub(crate) const WAKE_REPLY: u32 = 1;
/// An upgraded connection's outbox has messages (`WsSender`).
#[cfg(feature = "ws")]
pub(crate) const WAKE_PUSH: u32 = 2;
/// A drain began: an upgraded connection closes with its protocol's goodbye.
pub(crate) const WAKE_DRAIN: u32 = 3;

/// Why a wake could not be posted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PostFail {
    /// The worker's completion queue is full.
    Full,
    /// The server stopped.
    Stopped,
}

/// Wakes the worker that owns a connection (net-io's `Completer`).
pub(crate) trait Waker: Send + Sync + 'static {
    fn post(&self, connection: ConnectionId, token: u32, value: u64) -> Result<(), PostFail>;
}

/// How a completed reply goes on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Ending {
    /// The reply, or a streamed reply's last part.
    Done,
    /// As `Done`, and the connection closes after it.
    Close,
    /// A streamed reply's part: the service is called again for the next.
    More,
}

impl Ending {
    /// What `call` would have returned for the same reply.
    pub(crate) fn outcome(self) -> Outcome {
        match self {
            Ending::Done => Outcome::Done,
            Ending::Close => Outcome::Close,
            Ending::More => Outcome::More,
        }
    }
}

/// The state of one connection's deferred reply.
pub(crate) enum SlotState<P> {
    /// Nothing is deferred.
    Idle,
    /// A reply with this generation is outstanding.
    Waiting(u64),
    /// The reply with this generation was completed, and how it goes on.
    Completed(u64, P, Ending),
    /// The token of this generation was dropped without completing.
    Dropped(u64),
}

/// Zeroes reply data that leaves serve-net's hands unsent: a token dropped
/// or expired with its reply still filled.
pub(crate) trait WipeParts<P>: Send + Sync {
    fn wipe(&self, parts: &mut P);
}

/// One connection's deferred-reply slot.
pub(crate) struct DeferSlot<P> {
    pub(crate) state: Mutex<SlotState<P>>,
    pub(crate) waker: Arc<dyn Waker>,
    pub(crate) connection: ConnectionId,
    /// Set when the connection's profile wipes buffers.
    pub(crate) wiper: Option<Arc<dyn WipeParts<P>>>,
    /// The connection's worker is inside the service call that deferred.
    /// A completion or drop seen while it is set is not posted: the worker
    /// looks at the slot when the call returns (D-174). Read and cleared
    /// only with `state` locked.
    in_call: AtomicBool,
}

impl<P> DeferSlot<P> {
    pub(crate) fn new(waker: Arc<dyn Waker>, connection: ConnectionId) -> Self {
        DeferSlot {
            state: Mutex::new(SlotState::Idle),
            waker,
            connection,
            wiper: None,
            in_call: AtomicBool::new(false),
        }
    }

    /// The worker enters the service call. No token of the coming
    /// generation exists yet, so nobody reads the flag concurrently.
    pub(crate) fn enter_call(&self) {
        self.in_call.store(true, Ordering::Relaxed);
    }

    /// The worker left the service call; from here on a completion wakes it.
    /// When the call deferred, a completer may be reading the flag: it is
    /// cleared with `state` locked, and the worker looks at the slot after.
    /// When it did not, no token of this generation exists and a plain
    /// store is enough.
    pub(crate) fn leave_call(&self, deferred: bool) {
        if deferred {
            let _state = self.lock();
            self.in_call.store(false, Ordering::Relaxed);
        } else {
            self.in_call.store(false, Ordering::Relaxed);
        }
    }

    /// Whether a completion made now needs a wake. Call with `state` locked.
    fn needs_wake(&self) -> bool {
        !self.in_call.load(Ordering::Relaxed)
    }

    /// Tokens of this slot zero their reply data when dropped unsent.
    pub(crate) fn wiping(mut self, wiper: Arc<dyn WipeParts<P>>) -> Self {
        self.wiper = Some(wiper);
        self
    }

    pub(crate) fn lock(&self) -> crate::sync::MutexGuard<'_, SlotState<P>> {
        // A panic while the lock is held cannot leave a half-written state:
        // every write replaces the whole value.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What a `Reply` needs to defer: the connection's slot and the generation
/// the next deferral gets.
pub(crate) struct Link<P> {
    pub(crate) slot: Arc<DeferSlot<P>>,
    pub(crate) generation: u64,
}

/// The reply a service fills: its family's reply data plus what serve-net
/// needs to defer it. For HTTP this is `HttpReply` (feature `http1`).
pub struct Reply<F: Family> {
    pub(crate) parts: F::Parts,
    pub(crate) link: Option<Link<F::Parts>>,
    pub(crate) deferred: bool,
    /// The service as an `Offload` job needs it; `None` keeps it on the worker.
    pub(crate) job: Option<Arc<dyn JobService<F>>>,
    /// Inside an offload job: the slot already waits for this generation.
    pub(crate) offloaded: bool,
    /// `Offload` found its pool full.
    pub(crate) pool_full: bool,
}

impl<F: Family> Reply<F> {
    pub(crate) fn new(parts: F::Parts) -> Self {
        Reply {
            parts,
            link: None,
            deferred: false,
            job: None,
            offloaded: false,
            pool_full: false,
        }
    }

    /// The family's reply data.
    pub fn parts(&self) -> &F::Parts {
        &self.parts
    }

    /// The family's reply data, to fill.
    pub fn parts_mut(&mut self) -> &mut F::Parts {
        &mut self.parts
    }

    /// Moves the reply into a token that another thread completes. The
    /// service then returns `Outcome::Deferred`.
    pub fn defer(&mut self) -> ReplyToken<F> {
        let parts = core::mem::take(&mut self.parts);
        let inner = match self.link.take() {
            Some(link) if !self.deferred => {
                if !self.offloaded {
                    *link.slot.lock() = SlotState::Waiting(link.generation);
                }
                self.deferred = true;
                Some(TokenInner {
                    slot: link.slot,
                    generation: link.generation,
                })
            }
            other => {
                // A second defer in one call, or a reply that cannot be
                // deferred: the token can only expire.
                self.link = other;
                None
            }
        };
        ReplyToken {
            reply: Some(Reply::new(parts)),
            inner,
        }
    }
}

impl<F: Family> fmt::Debug for Reply<F>
where
    F::Parts: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reply")
            .field("parts", &self.parts)
            .field("deferred", &self.deferred)
            .finish()
    }
}

struct TokenInner<P> {
    slot: Arc<DeferSlot<P>>,
    generation: u64,
}

macro_rules! define_token {
    ($($default:tt)*) => {
        /// A reply completed on another thread.
        ///
        /// Fill [`reply`](Self::reply) and call [`complete`](Self::complete).
        /// Dropping the token without completing it closes the connection
        /// with the 500 refusal.
        pub struct ReplyToken<F: Family $($default)*> {
            reply: Option<Reply<F>>,
            inner: Option<TokenInner<F::Parts>>,
        }

        /// Why a completion was not accepted. The token comes back.
        #[non_exhaustive]
        pub enum CompleteError<F: Family $($default)*> {
            /// Too late: the connection already got the timeout refusal or closed.
            Expired(ReplyToken<F>),
            /// The worker's completion queue is full: retry, or drop the token.
            Busy(ReplyToken<F>),
        }
    };
}

#[cfg(feature = "http1")]
define_token!(= crate::http::HttpFamily);
#[cfg(not(feature = "http1"))]
define_token!();

impl<F: Family> ReplyToken<F> {
    /// The reply to fill.
    pub fn reply(&mut self) -> &mut Reply<F> {
        // `reply` is `None` only after `complete` took it, which consumes the token.
        self.reply
            .get_or_insert_with(|| Reply::new(F::Parts::default()))
    }

    /// Whether nobody waits for the reply any more: the deadline passed, the
    /// peer left, or the server is stopping.
    ///
    /// An HTTP/1.1 client that resets its connection while its reply is
    /// deferred is noticed at once, on both drivers. A FIN is not a reset: the
    /// client sends nothing more and may still wait for its answer (a client
    /// that closes only its sending side), so the reply is kept and this stays
    /// false until the reply's deadline. A client that closes its socket the
    /// ordinary way sends a FIN too, so it is noticed only when its reply is
    /// written or at the deadline.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        match &self.inner {
            None => true,
            Some(inner) => {
                !matches!(*inner.slot.lock(), SlotState::Waiting(g) if g == inner.generation)
            }
        }
    }

    /// Hands the reply to the worker that owns the connection and wakes it.
    ///
    /// # Errors
    ///
    /// `Expired` when nobody waits any more; `Busy` when the worker's
    /// completion queue is full.
    pub fn complete(self) -> Result<(), CompleteError<F>> {
        self.finish(Ending::Done)
    }

    /// Goes on as `Outcome::More` does from `call`. For a streamed reply:
    /// serve-net sends the part, with the head if it has not left, and
    /// calls the service again once the client has taken it;
    /// [`complete`](Self::complete) sends the last part. In the call for a
    /// streamed request body's piece: the piece was taken, and the service
    /// is called with the next one. Anywhere else the reply is answered
    /// with the 500 refusal, as `More` from `call` is.
    ///
    /// # Errors
    ///
    /// As for [`complete`](Self::complete).
    pub fn complete_part(self) -> Result<(), CompleteError<F>> {
        self.finish(Ending::More)
    }

    /// Lets a service inside an offload job defer this reply further.
    pub(crate) fn link_reply(&mut self) {
        let link = self.inner.as_ref().map(|inner| Link {
            slot: Arc::clone(&inner.slot),
            generation: inner.generation,
        });
        let reply = self.reply();
        reply.link = link;
        reply.offloaded = true;
    }

    /// Stops answering for the reply: another token holds it now.
    pub(crate) fn release(&mut self) {
        self.inner = None;
    }

    /// Takes the reply back before anyone ran it.
    pub(crate) fn release_to_idle(&mut self) {
        if let Some(inner) = self.inner.take() {
            *inner.slot.lock() = SlotState::Idle;
        }
    }

    /// [`complete`](Self::complete), going on as `ending` says.
    pub(crate) fn finish(mut self, ending: Ending) -> Result<(), CompleteError<F>> {
        let Some(inner) = self.inner.take() else {
            return Err(CompleteError::Expired(self));
        };
        let parts = self.reply.take().map(|r| r.parts).unwrap_or_default();
        {
            let mut state = inner.slot.lock();
            if !matches!(*state, SlotState::Waiting(g) if g == inner.generation) {
                drop(state);
                self.reply = Some(Reply::new(parts));
                self.inner = Some(inner);
                return Err(CompleteError::Expired(self));
            }
            *state = SlotState::Completed(inner.generation, parts, ending);
            if !inner.slot.needs_wake() {
                // Completed inside the call that deferred: the worker takes
                // it when the call returns, with no wake to queue (D-174).
                return Ok(());
            }
        }
        match inner
            .slot
            .waker
            .post(inner.slot.connection, WAKE_REPLY, inner.generation)
        {
            Ok(()) => Ok(()),
            Err(fail) => {
                // Take the reply back so the caller can retry or drop it,
                // unless the connection took it between the store and the
                // post (it looks at its slots on every wake and when it
                // parks): then it was delivered, and the slot may already
                // wait for the next part, which must not be touched.
                let mut state = inner.slot.lock();
                let parts = match core::mem::replace(&mut *state, SlotState::Idle) {
                    SlotState::Completed(g, p, _) if g == inner.generation => p,
                    other => {
                        *state = other;
                        return Ok(());
                    }
                };
                if fail == PostFail::Full {
                    *state = SlotState::Waiting(inner.generation);
                }
                drop(state);
                self.reply = Some(Reply::new(parts));
                self.inner = Some(inner);
                Err(match fail {
                    PostFail::Full => CompleteError::Busy(self),
                    PostFail::Stopped => CompleteError::Expired(self),
                })
            }
        }
    }
}

impl<F: Family> Drop for ReplyToken<F> {
    fn drop(&mut self) {
        // Whatever the reply holds never leaves now: zeroed on a wiping
        // profile (D-111).
        if let (Some(inner), Some(reply)) = (self.inner.as_ref(), self.reply.as_mut()) {
            if let Some(wiper) = &inner.slot.wiper {
                wiper.wipe(&mut reply.parts);
            }
        }
        if let Some(inner) = self.inner.take() {
            let mut state = inner.slot.lock();
            if matches!(*state, SlotState::Waiting(g) if g == inner.generation) {
                *state = SlotState::Dropped(inner.generation);
                if !inner.slot.needs_wake() {
                    return;
                }
                drop(state);
                // Wake the worker so the connection is answered at once; when
                // the queue is full the reply deadline answers it instead.
                let _ = inner
                    .slot
                    .waker
                    .post(inner.slot.connection, WAKE_REPLY, inner.generation);
            }
        }
    }
}

impl<F: Family> fmt::Debug for ReplyToken<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplyToken")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

impl<F: Family> fmt::Debug for CompleteError<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CompleteError::Expired(_) => f.write_str("Expired"),
            CompleteError::Busy(_) => f.write_str("Busy"),
        }
    }
}

impl<F: Family> fmt::Display for CompleteError<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CompleteError::Expired(_) => f.write_str(
                "the reply came too late: the connection was already answered or closed",
            ),
            CompleteError::Busy(_) => {
                f.write_str("the worker's completion queue is full: retry or drop the token")
            }
        }
    }
}

impl<F: Family> std::error::Error for CompleteError<F> {}

#[cfg(all(test, feature = "http1"))]
mod tests {
    use std::sync::{Mutex as StdMutex, Weak};

    use super::*;
    use crate::http::{HttpFamily, HttpParts};

    /// A queue that is full, after the connection took the completion and
    /// deferred its next part: the race between the store and the post.
    struct TakenThenFull(StdMutex<Weak<DeferSlot<HttpParts>>>);

    impl Waker for TakenThenFull {
        fn post(&self, _: ConnectionId, _: u32, value: u64) -> Result<(), PostFail> {
            if let Some(slot) = self.0.lock().unwrap().upgrade() {
                let mut state = slot.lock();
                assert!(matches!(*state, SlotState::Completed(g, ..) if g == value));
                *state = SlotState::Waiting(value + 1);
            }
            Err(PostFail::Full)
        }
    }

    fn deferred(waker: Arc<dyn Waker>) -> (Arc<DeferSlot<HttpParts>>, ReplyToken<HttpFamily>) {
        let connection = ConnectionId::new(1).unwrap();
        let slot = Arc::new(DeferSlot::new(waker, connection));
        let mut reply: Reply<HttpFamily> = Reply::new(HttpParts::default());
        reply.link = Some(Link {
            slot: Arc::clone(&slot),
            generation: 7,
        });
        let token = reply.defer();
        (slot, token)
    }

    #[test]
    fn test_full_queue_after_the_connection_took_the_reply_is_ok() {
        let waker = Arc::new(TakenThenFull(StdMutex::new(Weak::new())));
        let (slot, token) = deferred(waker.clone());
        *waker.0.lock().unwrap() = Arc::downgrade(&slot);
        assert!(token.finish(Ending::More).is_ok());
        // The next part's wait is left alone.
        assert!(matches!(*slot.lock(), SlotState::Waiting(8)));
    }

    struct Full;

    impl Waker for Full {
        fn post(&self, _: ConnectionId, _: u32, _: u64) -> Result<(), PostFail> {
            Err(PostFail::Full)
        }
    }

    /// A late upgrade handed over while the worker's queue is full stays in
    /// the token, to retry or drop; the slot waits for it again.
    #[test]
    fn test_full_queue_keeps_an_upgrade_in_the_token() {
        let (slot, mut token) = deferred(Arc::new(Full));
        token.reply().upgrade_subprotocol("chat");
        let Err(CompleteError::Busy(mut back)) = token.finish(Ending::Done) else {
            panic!("expected Busy");
        };
        assert!(matches!(*slot.lock(), SlotState::Waiting(7)));
        assert_eq!(back.reply().parts().switch_asked(), Some(Some("chat")));
        let Err(CompleteError::Busy(mut again)) = back.finish(Ending::Done) else {
            panic!("expected Busy");
        };
        assert_eq!(again.reply().parts().switch_asked(), Some(Some("chat")));
    }

    #[test]
    fn test_full_queue_gives_the_reply_back_and_waits_again() {
        let (slot, mut token) = deferred(Arc::new(Full));
        token.reply().text(200, "kept");
        let Err(CompleteError::Busy(mut back)) = token.finish(Ending::Done) else {
            panic!("expected Busy");
        };
        assert!(matches!(*slot.lock(), SlotState::Waiting(7)));
        assert_eq!(back.reply().parts().body(), b"kept");
    }
}
