//! Soft connection caps, the seat a connection holds under them, and the
//! shedding of silent connections when a cap is full (D-131).
//!
//! A connection takes a seat at accept and keeps it until it closes. Until
//! its first full request head it is "quiet", and its seat sits in a
//! per-worker list as well. When a new connection finds a cap full, the
//! oldest quiet seat under that cap that is past its grace is shed: its
//! seats come back at once, net-io closes it after a short flush, and the
//! new connection is served instead of refused. A connection that sent a
//! full head (a request in progress, a reply, a WebSocket, a parked reply,
//! a keep-alive connection between requests) is never in the list.
//!
//! A connection that answered its last request in full and has handed every
//! byte to the kernel gives its seats back when its close begins, and holds
//! a place in the closing allowance instead until net-io has sent its FIN and
//! run out the linger (D-178). The allowance is bounded; when it is full the
//! connection keeps its seats until it is closed, as before.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU8, AtomicU32, Ordering};
use std::sync::{Arc, PoisonError, Weak};
use std::time::{Duration, Instant};

/// One soft cap: a limit and the connections holding a seat under it.
#[derive(Debug)]
pub(crate) struct Cap {
    limit: AtomicU32,
    open: AtomicU32,
}

impl Cap {
    pub(crate) fn new(limit: Option<u32>) -> Arc<Cap> {
        Arc::new(Cap {
            limit: AtomicU32::new(limit.unwrap_or(u32::MAX)),
            open: AtomicU32::new(0),
        })
    }

    /// A new limit; connections over it stay, new ones are refused.
    pub(crate) fn set_limit(&self, limit: Option<u32>) {
        self.limit
            .store(limit.unwrap_or(u32::MAX), Ordering::Release);
    }

    /// Takes a seat; `true` when the cap is now exceeded.
    fn take(&self) -> bool {
        self.open.fetch_add(1, Ordering::AcqRel) >= self.limit.load(Ordering::Acquire)
    }

    /// Takes a seat only if one is free.
    fn try_take(&self) -> bool {
        let limit = self.limit.load(Ordering::Acquire);
        let mut open = self.open.load(Ordering::Acquire);
        while open < limit {
            match self.open.compare_exchange_weak(
                open,
                open + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => open = actual,
            }
        }
        false
    }

    fn give_back(&self) {
        self.open.fetch_sub(1, Ordering::AcqRel);
    }

    #[cfg(test)]
    pub(crate) fn open(&self) -> u32 {
        self.open.load(Ordering::Acquire)
    }
}

/// Registered and silent: no full request head yet. May be shed.
const QUIET: u8 = 0;
/// Sent a full head, or was never registered. Never shed.
const SPOKE: u8 = 1;
/// Shed: the shedder gave the seats back.
const SHED: u8 = 2;
/// The connection closed and its seats are back.
const DONE: u8 = 3;
/// Closing after a full answer: the seats are back, and the connection holds
/// a place in the closing allowance until it is closed.
const CLOSING: u8 = 4;

/// Which of a new seat's caps were over their limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Over(u8);

impl Over {
    pub(crate) fn any(self) -> bool {
        self.0 != 0
    }
}

/// What [`Seat::close_early`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Early {
    /// The seats went back; a place in the closing allowance is held.
    Moved,
    /// The allowance was full: the seats stay until the close ends.
    Full,
    /// Nothing to move: the seat never spoke, or already moved, was shed,
    /// or was released.
    Stays,
}

/// A connection's seats under the pool (global or a profile's dedicated
/// seats), listener, and profile caps. Shared between the connection and,
/// while it is quiet, the shedding list; exactly one of them gives the seats
/// back: the shedder when it sheds, the connection when it closes.
#[derive(Debug)]
pub(crate) struct Seat {
    caps: [Option<Arc<Cap>>; 3],
    /// The closing allowance this seat moves to when its close begins.
    closing: Option<Arc<Cap>>,
    state: AtomicU8,
    /// When the grace runs from: the accept, as for `head_timeout`.
    since: Instant,
    /// How long it may stay silent before it can be shed.
    grace: Duration,
    id: net_io::ConnectionId,
}

impl Seat {
    /// Takes the seats; the second value says which caps are now over.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn take(
        global: &Arc<Cap>,
        dedicated: Option<&Arc<Cap>>,
        listener: &Arc<Cap>,
        profile: Option<&Arc<Cap>>,
        closing: Option<&Arc<Cap>>,
        id: net_io::ConnectionId,
        since: Instant,
        grace: Option<Duration>,
    ) -> (Arc<Seat>, Over) {
        // A profile's own seats first; they do not count against the others.
        let mut over = 0u8;
        let pool = match dedicated {
            Some(own) if own.try_take() => own,
            _ => {
                over |= u8::from(global.take());
                global
            }
        };
        over |= u8::from(listener.take()) << 1;
        if let Some(c) = profile {
            over |= u8::from(c.take()) << 2;
        }
        let seat = Seat {
            caps: [
                Some(Arc::clone(pool)),
                Some(Arc::clone(listener)),
                profile.cloned(),
            ],
            closing: closing.cloned(),
            // Quiet until it speaks, when shedding is on; a seat that is
            // never registered is never looked at.
            state: AtomicU8::new(if grace.is_some() { QUIET } else { SPOKE }),
            since,
            grace: grace.unwrap_or(Duration::MAX),
            id,
        };
        (Arc::new(seat), Over(over))
    }

    /// Whether this seat sits under every cap of `new` that is over.
    fn covers(&self, new: &Seat, over: Over) -> bool {
        new.caps.iter().enumerate().all(|(i, cap)| {
            over.0 & (1 << i) == 0
                || cap
                    .as_ref()
                    .is_some_and(|c| self.caps.iter().flatten().any(|mine| Arc::ptr_eq(mine, c)))
        })
    }

    /// Whether the seat can still be shed (it is registered and silent).
    pub(crate) fn is_quiet(&self) -> bool {
        self.state.load(Ordering::Acquire) == QUIET
    }

    /// Never shed: a connection refused at the cap, or one that spoke.
    pub(crate) fn settle(&self) {
        let _ = self.speak();
    }

    fn give_back(&self) {
        for c in self.caps.iter().flatten() {
            c.give_back();
        }
    }

    fn sheddable(&self, now: Instant) -> bool {
        self.state.load(Ordering::Acquire) == QUIET
            && now.saturating_duration_since(self.since) >= self.grace
    }

    /// The connection sent a full head: `false` if it was shed first, in
    /// which case it must not serve the request.
    pub(crate) fn speak(&self) -> bool {
        match self
            .state
            .compare_exchange(QUIET, SPOKE, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => true,
            Err(now) => now == SPOKE || now == CLOSING,
        }
    }

    /// The connection answered in full and its close begins: gives the seats
    /// back now and takes a place in the closing allowance, which `release`
    /// gives back. Nothing changes when the allowance is full (`Full`), or
    /// when the seat never spoke or already moved, was shed, or was released
    /// (`Stays`).
    pub(crate) fn close_early(&self) -> Early {
        let Some(allowance) = &self.closing else {
            return Early::Stays;
        };
        if self.state.load(Ordering::Acquire) != SPOKE {
            return Early::Stays;
        }
        if !allowance.try_take() {
            return Early::Full;
        }
        match self
            .state
            .compare_exchange(SPOKE, CLOSING, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => {
                self.give_back();
                Early::Moved
            }
            Err(_) => {
                allowance.give_back();
                Early::Stays
            }
        }
    }

    /// The connection closed: gives the seats back unless the shedder did,
    /// or its place in the closing allowance if the seats went back when the
    /// close began. `true` when it was shed.
    pub(crate) fn release(&self) -> bool {
        let before = self.state.swap(DONE, Ordering::AcqRel);
        match before {
            SHED => true,
            DONE => false,
            CLOSING => {
                if let Some(allowance) = &self.closing {
                    allowance.give_back();
                }
                false
            }
            _ => {
                self.give_back();
                false
            }
        }
    }
}

/// Gives the seats back when the session drops, so a panicking session
/// cannot leak them; `ServeSession::on_close` releases earlier, before the
/// end is reported (D-130).
pub(crate) struct SeatGuard(pub(crate) Arc<Seat>);

impl Drop for SeatGuard {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// The closing allowance's bound (D-178): half the headroom between the
/// soft cap and net-io's hard cap. A closing connection is still open, so it
/// must fit under the hard cap, and the other half of the headroom stays for
/// the busy refusals written over the soft cap (on the blocking driver each
/// of them, and each closing connection, holds a thread). A headroom of 0
/// gives no allowance: every close keeps its seats, as before.
pub(crate) fn closing_allowance(soft: u32, hard: u32) -> u32 {
    hard.saturating_sub(soft) / 2
}

/// How net-io is asked to close a shed connection. The code tells nothing
/// to serve-net (the seat's state does); it is what a gate's `closed` and
/// net-io's logs see.
pub(crate) const SHED_KILL: net_io::KillReason = net_io::KillReason(503);

/// How long a shed connection gets to send what it queued (an HTTP/2
/// server preface, TLS tickets) and see its FIN answered before net-io
/// resets it. Its seats are back already; this bounds the descriptor.
pub(crate) const SHED_FLUSH: Duration = Duration::from_millis(100);

/// The most entries one look at a lane passes over, so a refusal costs a
/// bounded scan however many quiet connections other caps hold.
const SCAN: usize = 64;

/// One worker's quiet seats, oldest first.
#[repr(align(64))]
struct Lane {
    seats: crate::sync::Mutex<LaneSeats>,
}

struct LaneSeats {
    list: VecDeque<Arc<Seat>>,
    /// The length at which spoken and closed entries are swept out.
    sweep_at: usize,
}

/// Every quiet seat of one server, in one lane per worker.
pub(crate) struct Quiet {
    lanes: Box<[Lane]>,
    /// net-io's handle, set once the server is built. Weak: the handle
    /// holds net-io's shared state, which holds the session factory, which
    /// holds this; a strong reference would keep the server alive forever.
    handle: std::sync::OnceLock<Weak<net_io::ServerHandle>>,
}

impl Quiet {
    pub(crate) fn new(workers: u16) -> Quiet {
        Quiet {
            lanes: (0..workers.max(1))
                .map(|_| Lane {
                    seats: crate::sync::Mutex::new(LaneSeats {
                        list: VecDeque::new(),
                        sweep_at: SCAN,
                    }),
                })
                .collect(),
            handle: std::sync::OnceLock::new(),
        }
    }

    /// Lets the list close what it sheds.
    pub(crate) fn connect(&self, handle: &Arc<net_io::ServerHandle>) {
        let _ = self.handle.set(Arc::downgrade(handle));
    }

    fn lane(&self, worker: u16) -> &Lane {
        &self.lanes[usize::from(worker) % self.lanes.len()]
    }

    /// Puts a quiet seat on `worker`'s list. The list is swept of seats that
    /// spoke or closed when it doubles past its last sweep, so it holds at
    /// most about twice the quiet seats (or `SCAN`) whatever the accept rate.
    pub(crate) fn register(&self, worker: u16, seat: &Arc<Seat>) {
        if !seat.is_quiet() {
            return;
        }
        let mut lane = self
            .lane(worker)
            .seats
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        while lane.list.front().is_some_and(|s| !s.is_quiet()) {
            lane.list.pop_front();
        }
        lane.list.push_back(Arc::clone(seat));
        if lane.list.len() >= lane.sweep_at {
            lane.list.retain(|s| s.is_quiet());
            lane.sweep_at = (lane.list.len() * 2).max(SCAN);
        }
    }

    /// Sheds the oldest quiet seat past its grace that sits under every cap
    /// `new` found over: its seats come back now and net-io closes it after
    /// a short flush. `false` when there is none (or no server to close it
    /// through), and the new connection is refused as before.
    pub(crate) fn shed_for(&self, new: &Seat, over: Over, now: Instant) -> bool {
        let Some(handle) = self.handle.get().and_then(Weak::upgrade) else {
            return false;
        };
        // `false` from net-io means it has the connection closing already;
        // the seats are back either way.
        self.shed_with(new, over, now, |id| {
            let _ = handle.close_after_flush(id, SHED_KILL, SHED_FLUSH);
        })
    }

    fn shed_with(
        &self,
        new: &Seat,
        over: Over,
        now: Instant,
        close: impl FnOnce(net_io::ConnectionId),
    ) -> bool {
        // A seat found here can speak or close before the swap below; then
        // the next oldest is looked for. Bounded: each try passes over at
        // least the seat that was lost.
        for _ in 0..4 {
            let Some(victim) = self.oldest(new, over, now) else {
                return false;
            };
            if victim
                .state
                .compare_exchange(QUIET, SHED, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                victim.give_back();
                close(victim.id);
                return true;
            }
        }
        false
    }

    fn oldest(&self, new: &Seat, over: Over, now: Instant) -> Option<Arc<Seat>> {
        let mut best: Option<Arc<Seat>> = None;
        for lane in &*self.lanes {
            let mut lane = lane.seats.lock().unwrap_or_else(PoisonError::into_inner);
            while lane.list.front().is_some_and(|s| !s.is_quiet()) {
                lane.list.pop_front();
            }
            // A lane is in the order its worker opened the sessions, which
            // is not always the order of accept: the oldest in the window.
            let found = lane
                .list
                .iter()
                .take(SCAN)
                .filter(|s| s.sheddable(now) && s.covers(new, over))
                .min_by_key(|s| s.since);
            if let Some(s) = found {
                if best.as_ref().is_none_or(|b| s.since < b.since) {
                    best = Some(Arc::clone(s));
                }
            }
        }
        best
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.lanes
            .iter()
            .map(|l| {
                l.seats
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .list
                    .len()
            })
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u64) -> net_io::ConnectionId {
        net_io::ConnectionId::new(n).unwrap()
    }

    struct Caps {
        global: Arc<Cap>,
        a: Arc<Cap>,
        b: Arc<Cap>,
    }

    fn caps(limit: u32) -> Caps {
        Caps {
            global: Cap::new(Some(limit)),
            a: Cap::new(None),
            b: Cap::new(None),
        }
    }

    const GRACE: Duration = Duration::from_millis(100);

    fn seat(c: &Caps, listener: &Arc<Cap>, n: u64, at: Instant) -> (Arc<Seat>, Over) {
        Seat::take(
            &c.global,
            None,
            listener,
            None,
            None,
            id(n),
            at,
            Some(GRACE),
        )
    }

    #[test]
    fn test_seat_the_oldest_silent_connection_past_its_grace_is_shed() {
        let c = caps(2);
        let q = Quiet::new(2);
        let t0 = Instant::now();
        let (first, _) = seat(&c, &c.a, 1, t0);
        q.register(0, &first);
        let (second, _) = seat(&c, &c.a, 2, t0 + Duration::from_millis(10));
        q.register(1, &second);
        let later = t0 + Duration::from_millis(200);
        let (third, over) = seat(&c, &c.a, 3, later);
        assert!(over.any());
        assert_eq!(c.global.open(), 3);
        let mut closed = Vec::new();
        assert!(q.shed_with(&third, over, later, |i| closed.push(i)));
        assert_eq!(closed, vec![id(1)]);
        // The shed seat's places came back at once; its own close does not
        // give them back twice.
        assert_eq!(c.global.open(), 2);
        assert!(first.release());
        assert_eq!(c.global.open(), 2);
        assert!(!first.speak());
    }

    #[test]
    fn test_seat_a_silent_connection_inside_its_grace_is_not_shed() {
        let c = caps(1);
        let q = Quiet::new(1);
        let t0 = Instant::now();
        let (first, _) = seat(&c, &c.a, 1, t0);
        q.register(0, &first);
        let soon = t0 + Duration::from_millis(50);
        let (second, over) = seat(&c, &c.a, 2, soon);
        assert!(!q.shed_with(&second, over, soon, |_| panic!("shed inside the grace")));
        assert!(first.speak());
    }

    #[test]
    fn test_seat_a_connection_that_spoke_is_never_shed() {
        let c = caps(1);
        let q = Quiet::new(1);
        let t0 = Instant::now();
        let (first, _) = seat(&c, &c.a, 1, t0);
        q.register(0, &first);
        assert!(first.speak());
        let later = t0 + Duration::from_secs(5);
        let (second, over) = seat(&c, &c.a, 2, later);
        assert!(!q.shed_with(&second, over, later, |_| panic!("shed after a head")));
        // A refused seat is settled and gives its places back on close.
        second.settle();
        assert!(!second.release());
        assert!(!first.release());
        assert_eq!(c.global.open(), 0);
    }

    #[test]
    fn test_seat_only_a_seat_under_the_full_cap_is_shed() {
        // Listener `b` is full; a silent connection on listener `a` frees
        // nothing there, so the older one on `a` is passed over.
        let c = Caps {
            global: Cap::new(None),
            a: Cap::new(None),
            b: Cap::new(Some(1)),
        };
        let q = Quiet::new(1);
        let t0 = Instant::now();
        let (on_a, _) = seat(&c, &c.a, 1, t0);
        q.register(0, &on_a);
        let (on_b, _) = seat(&c, &c.b, 2, t0 + Duration::from_millis(1));
        q.register(0, &on_b);
        let later = t0 + Duration::from_secs(1);
        let (new, over) = seat(&c, &c.b, 3, later);
        assert_eq!(over, Over(0b10));
        let mut closed = Vec::new();
        assert!(q.shed_with(&new, over, later, |i| closed.push(i)));
        assert_eq!(closed, vec![id(2)]);
        assert_eq!(c.b.open(), 1);
        assert!(on_a.is_quiet());
    }

    #[test]
    fn test_seat_shedding_off_registers_nothing() {
        let c = caps(1);
        let q = Quiet::new(1);
        let t0 = Instant::now();
        let (first, _) = Seat::take(&c.global, None, &c.a, None, None, id(1), t0, None);
        q.register(0, &first);
        assert_eq!(q.len(), 0);
        let later = t0 + Duration::from_secs(5);
        let (second, over) = seat(&c, &c.a, 2, later);
        assert!(!q.shed_with(&second, over, later, |_| panic!("shed with shedding off")));
    }

    #[test]
    fn test_seat_the_list_stays_near_the_quiet_count() {
        let c = caps(u32::MAX - 1);
        let q = Quiet::new(1);
        let t0 = Instant::now();
        let (kept, _) = seat(&c, &c.a, 1, t0);
        q.register(0, &kept);
        for n in 2..10_000 {
            let (s, _) = seat(&c, &c.a, n, t0);
            q.register(0, &s);
            assert!(s.speak());
            s.release();
        }
        assert!(q.len() <= SCAN, "{}", q.len());
        assert!(kept.is_quiet());
    }

    /// The soft caps' cost per connection (D-149): seats taken at accept,
    /// the head that settles them, and the release at close.
    #[test]
    #[ignore = "a timing loop; run by hand with --release and --nocapture"]
    fn test_seat_take_and_release_cost() {
        use std::hint::black_box;
        let c = caps(1_000_000);
        let profile = Cap::new(Some(1_000_000));
        let t0 = Instant::now();
        for (label, with_profile) in [
            ("global and listener caps", false),
            ("and a profile cap", true),
        ] {
            let mut best = f64::MAX;
            for _ in 0..5 {
                let n = 2_000_000u32;
                let start = Instant::now();
                for i in 0..n {
                    let (s, over) = Seat::take(
                        &c.global,
                        None,
                        &c.a,
                        with_profile.then_some(&profile),
                        None,
                        id(u64::from(i) + 1),
                        t0,
                        Some(GRACE),
                    );
                    black_box(over);
                    assert!(s.speak());
                    black_box(s.release());
                }
                best = best.min(start.elapsed().as_secs_f64() * 1e9 / f64::from(n));
            }
            eprintln!("soft caps, {label}: {best:.1} ns per connection");
        }
    }

    #[test]
    fn test_seat_size() {
        // D-131's cost per connection: this plus the `Arc` counts (16 bytes).
        let size = std::mem::size_of::<Seat>();
        eprintln!("SEAT {size}");
        assert!(size <= 80, "{size}");
    }

    fn spoken(c: &Caps, profile: &Arc<Cap>, allowance: &Arc<Cap>, n: u64) -> Arc<Seat> {
        let (s, _) = Seat::take(
            &c.global,
            None,
            &c.a,
            Some(profile),
            Some(allowance),
            id(n),
            Instant::now(),
            Some(GRACE),
        );
        assert!(s.speak());
        s
    }

    fn all_zero(c: &Caps, profile: &Arc<Cap>, allowance: &Arc<Cap>) {
        assert_eq!(
            (
                c.global.open(),
                c.a.open(),
                profile.open(),
                allowance.open()
            ),
            (0, 0, 0, 0)
        );
    }

    #[test]
    fn test_seat_a_close_after_an_answer_moves_to_the_allowance() {
        let c = caps(10);
        let profile = Cap::new(Some(10));
        let allowance = Cap::new(Some(2));
        let s = spoken(&c, &profile, &allowance, 1);
        assert_eq!(s.close_early(), Early::Moved);
        assert_eq!(
            (
                c.global.open(),
                c.a.open(),
                profile.open(),
                allowance.open()
            ),
            (0, 0, 0, 1)
        );
        assert!(!s.release());
        all_zero(&c, &profile, &allowance);
    }

    #[test]
    fn test_seat_given_back_twice_or_killed_while_closing_leaves_every_count_at_zero() {
        let c = caps(10);
        let profile = Cap::new(Some(10));
        let allowance = Cap::new(Some(4));
        // Twice at the close, then the close itself, twice.
        let s = spoken(&c, &profile, &allowance, 1);
        assert_eq!(s.close_early(), Early::Moved);
        assert_eq!(s.close_early(), Early::Stays);
        assert!(!s.release());
        assert!(!s.release());
        all_zero(&c, &profile, &allowance);
        // Killed during the linger: `on_close` and then the guard's drop.
        let s = spoken(&c, &profile, &allowance, 2);
        assert_eq!(s.close_early(), Early::Moved);
        drop(SeatGuard(Arc::clone(&s)));
        assert_eq!(s.close_early(), Early::Stays);
        assert!(!s.release());
        all_zero(&c, &profile, &allowance);
        // Released first: the move at close changes nothing.
        let s = spoken(&c, &profile, &allowance, 3);
        assert!(!s.release());
        assert_eq!(s.close_early(), Early::Stays);
        all_zero(&c, &profile, &allowance);
    }

    #[test]
    fn test_seat_a_full_allowance_keeps_the_seats_until_the_close() {
        let c = caps(10);
        let profile = Cap::new(Some(10));
        let allowance = Cap::new(Some(1));
        let first = spoken(&c, &profile, &allowance, 1);
        let second = spoken(&c, &profile, &allowance, 2);
        assert_eq!(first.close_early(), Early::Moved);
        assert_eq!(second.close_early(), Early::Full);
        assert_eq!((c.global.open(), allowance.open()), (1, 1));
        assert!(!second.release());
        assert!(!first.release());
        all_zero(&c, &profile, &allowance);
    }

    #[test]
    fn test_seat_an_allowance_of_zero_is_always_full() {
        let c = caps(10);
        let profile = Cap::new(Some(10));
        let allowance = Cap::new(Some(0));
        let s = spoken(&c, &profile, &allowance, 1);
        assert_eq!(s.close_early(), Early::Full);
        assert_eq!((c.global.open(), allowance.open()), (1, 0));
        assert!(!s.release());
        all_zero(&c, &profile, &allowance);
    }

    #[test]
    fn test_seat_only_a_seat_that_spoke_moves_at_close() {
        let c = caps(1);
        let profile = Cap::new(None);
        let allowance = Cap::new(Some(4));
        let q = Quiet::new(1);
        let t0 = Instant::now();
        // Quiet: never answered.
        let (quiet, _) = Seat::take(
            &c.global,
            None,
            &c.a,
            Some(&profile),
            Some(&allowance),
            id(1),
            t0,
            Some(GRACE),
        );
        assert_eq!(quiet.close_early(), Early::Stays);
        assert_eq!(allowance.open(), 0);
        // Shed: its seats went back with the shed.
        q.register(0, &quiet);
        let later = t0 + Duration::from_secs(5);
        let (next, over) = Seat::take(
            &c.global,
            None,
            &c.a,
            Some(&profile),
            Some(&allowance),
            id(2),
            later,
            Some(GRACE),
        );
        let shed = q.shed_with(&next, over, later, |_| {});
        assert!(shed);
        assert_eq!(quiet.close_early(), Early::Stays);
        assert!(quiet.release());
        assert!(next.speak());
        assert!(!next.release());
        all_zero(&c, &profile, &allowance);
        // No allowance configured (a seat taken without one).
        let (none, _) = Seat::take(&c.global, None, &c.a, None, None, id(3), t0, None);
        assert_eq!(none.close_early(), Early::Stays);
        assert!(!none.release());
        assert_eq!(c.global.open(), 0);
    }

    #[test]
    fn test_seat_the_closing_allowance_bound() {
        // Blocking(8): soft 6, hard 22. The default pool of 256: soft 192,
        // hard 256. The reactor's default room: soft 8,750, hard 10,000;
        // with max_connections(6): hard 22.
        assert_eq!(closing_allowance(6, 22), 8);
        assert_eq!(closing_allowance(192, 256), 32);
        assert_eq!(closing_allowance(8_750, 10_000), 625);
        assert_eq!(closing_allowance(6, 6), 0);
        assert_eq!(closing_allowance(7, 0), 0);
    }

    #[test]
    fn test_seat_shed_without_a_server_is_a_refusal() {
        let c = caps(1);
        let q = Quiet::new(1);
        let t0 = Instant::now();
        let (first, _) = seat(&c, &c.a, 1, t0);
        q.register(0, &first);
        let later = t0 + Duration::from_secs(5);
        let (second, over) = seat(&c, &c.a, 2, later);
        assert!(!q.shed_for(&second, over, later));
        assert!(first.is_quiet());
    }
}
