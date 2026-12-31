//! loom models of serve-net's concurrency primitives. Run with
//! `RUSTFLAGS="--cfg serve_net_loom" cargo test --lib --release loom_tests`.

use std::sync::Arc;

use loom::thread;

use crate::config::{Budget, KeepAlive, Limits, Profile, ProfileId, ProfileTable};
use crate::engine::Family;
use crate::hooks::{Admit, InFlightCap};
use crate::http::{HttpFamily, HttpReply};
use crate::net::ConnectionId;
use crate::reply::{DeferSlot, Link, PostFail, SlotState, Waker};
use crate::snapshot::Snapshot;

#[test]
fn loom_snapshot_reader_sees_whole_values() {
    loom::model(|| {
        let s = Arc::new(Snapshot::new((1u32, 1u32)));
        let writer = {
            let s = Arc::clone(&s);
            thread::spawn(move || s.publish((2, 2)))
        };
        let mut r = s.reader();
        let v = *r.get(&s);
        assert!(v == (1, 1) || v == (2, 2), "a mixed value {v:?}");
        writer.join().unwrap();
        assert_eq!(*r.get(&s), (2, 2));
    });
}

struct Quiet;

impl Waker for Quiet {
    fn post(&self, _c: ConnectionId, _t: u32, _v: u64) -> Result<(), PostFail> {
        Ok(())
    }
}

fn token() -> (
    Arc<DeferSlot<<HttpFamily as Family>::Parts>>,
    crate::ReplyToken,
) {
    let id = ConnectionId::new(1).unwrap();
    let slot = Arc::new(DeferSlot::new(Arc::new(Quiet), id));
    let mut reply = HttpReply::new(Default::default());
    reply.link = Some(Link {
        slot: Arc::clone(&slot),
        generation: 7,
    });
    let token = reply.defer();
    (slot, token)
}

#[test]
fn loom_complete_races_cancel() {
    // A completion on another thread against the connection cancelling (a
    // deadline, the peer leaving): either the reply lands or it expires;
    // never both, never a lost reply the slot still claims to wait for.
    loom::model(|| {
        let (slot, mut token) = token();
        let completer = thread::spawn(move || {
            token.reply().text(200, "x");
            token.complete().is_ok()
        });
        // The connection gives up.
        *slot.lock() = SlotState::Idle;
        let completed = completer.join().unwrap();
        let state = slot.lock();
        match &*state {
            SlotState::Idle => {}
            SlotState::Completed(7, ..) => assert!(completed),
            SlotState::Waiting(_) | SlotState::Dropped(_) | SlotState::Completed(..) => {
                panic!("unexpected slot state")
            }
        }
    });
}

/// Counts the wakes posted.
struct Counting(loom::sync::atomic::AtomicU32);

impl Waker for Counting {
    fn post(&self, _c: ConnectionId, _t: u32, _v: u64) -> Result<(), PostFail> {
        self.0.fetch_add(1, loom::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn loom_complete_during_call_is_never_lost() {
    // A completion on another thread while the worker leaves the call that
    // deferred: either the worker finds it when it looks at the slot after
    // the call, or the completion posts a wake. Never neither (D-174).
    loom::model(|| {
        let id = ConnectionId::new(1).unwrap();
        let waker = Arc::new(Counting(loom::sync::atomic::AtomicU32::new(0)));
        let slot = Arc::new(DeferSlot::<<HttpFamily as Family>::Parts>::new(
            Arc::clone(&waker) as Arc<dyn Waker>,
            id,
        ));
        slot.enter_call();
        let mut reply = HttpReply::new(Default::default());
        reply.link = Some(Link {
            slot: Arc::clone(&slot),
            generation: 7,
        });
        let mut token = reply.defer();
        let completer = thread::spawn(move || {
            token.reply().text(200, "x");
            assert!(token.complete().is_ok());
        });
        slot.leave_call(true);
        let seen = matches!(&*slot.lock(), SlotState::Completed(7, ..));
        completer.join().unwrap();
        let woken = waker.0.load(loom::sync::atomic::Ordering::SeqCst) > 0;
        assert!(seen || woken, "a completion neither seen nor woken");
    });
}

#[test]
fn loom_drop_without_complete_marks_dropped() {
    loom::model(|| {
        let (slot, token) = token();
        let dropper = thread::spawn(move || drop(token));
        dropper.join().unwrap();
        assert!(matches!(&*slot.lock(), SlotState::Dropped(7)));
    });
}

#[test]
fn loom_in_flight_shared_cap_is_exact() {
    // Two workers race for the last slot of a small shared profile cap:
    // exactly one wins, and the counter returns to zero after release.
    loom::model(|| {
        let profiles = ProfileTable::compile(
            &[Profile::new(ProfileId(0)).budget(Budget::new().max_in_flight(1))],
            Limits::new(),
            KeepAlive::new(),
        );
        let mut cap = InFlightCap::new();
        cap.prepare(2, &profiles);
        let cap = Arc::new(cap);
        let env = crate::envelope::tests::sample();
        let other = {
            let cap = Arc::clone(&cap);
            let env = env.clone();
            thread::spawn(move || cap.admit_at(1, &env).ok().map(|a| (a, env)))
        };
        let mine = cap.admit_at(0, &env).ok();
        let theirs = other.join().unwrap();
        assert!(mine.is_some() != theirs.is_some(), "exactly one admission");
        if let Some(a) = mine {
            cap.release_at(0, &env, a);
        }
        if let Some((a, e)) = theirs {
            cap.release_at(1, &e, a);
        }
        assert!(cap.admit_at(0, &env).is_ok(), "the slot came back");
    });
}

#[test]
fn loom_in_flight_reload_races_an_admission() {
    // A reload moves a profile from a shared cap of 1 to local shares of 32
    // and an overflow of 64 while a worker admits and releases: the request
    // gives back to the counter it took from, whichever cap it saw, and
    // nothing stays counted. Filling the new shares afterwards is 96
    // admissions on one thread, past loom's default path length.
    let mut model = loom::model::Builder::new();
    model.max_branches = 10_000;
    model.check(|| {
        let table = |cap| {
            ProfileTable::compile(
                &[Profile::new(ProfileId(0)).budget(Budget::new().max_in_flight(cap))],
                Limits::new(),
                KeepAlive::new(),
            )
        };
        let mut cap = InFlightCap::new();
        cap.prepare(2, &table(1));
        let cap = Arc::new(cap);
        let next = table(128);
        let reloader = {
            let cap = Arc::clone(&cap);
            thread::spawn(move || cap.reload(&next))
        };
        let env = crate::envelope::tests::sample();
        let a = cap.admit_at(0, &env).expect("a free slot under either cap");
        cap.release_at(0, &env, a);
        reloader.join().unwrap();
        // Under the new shares worker 0 takes exactly its 32 and the 64.
        let held: Vec<_> = (0..96).map(|_| cap.admit_at(0, &env).unwrap()).collect();
        assert!(cap.admit_at(0, &env).is_err(), "the share is exact");
        for a in held {
            cap.release_at(0, &env, a);
        }
        assert!(cap.admit_at(0, &env).is_ok(), "nothing stayed counted");
    });
}

#[test]
fn loom_two_drains_the_shorter_deadline_wins() {
    // `Running::drain` and a `DrainHandle` on another thread at once: the
    // shorter deadline stands, whichever order they land in.
    use crate::running::{DrainSwitch, Merged};
    loom::model(|| {
        let line = Arc::new(Merged::new(Arc::new(net_io::NoControl)));
        let now = std::time::Instant::now();
        let (short, long) = (
            now + std::time::Duration::from_secs(1),
            now + std::time::Duration::from_secs(9),
        );
        let other = {
            let line = Arc::clone(&line);
            thread::spawn(move || line.request(long))
        };
        line.request(short);
        other.join().unwrap();
        assert_eq!(line.own_deadline(), Some(short));
        assert!(line.is_draining());
    });
}

#[cfg(feature = "ws")]
#[test]
fn loom_sender_close_races_a_close_and_the_end() {
    // Two `WsSender::close` calls race the connection ending: at most one
    // close is ever queued, and none is left once the connection ended.
    use crate::ws::Outbox;
    loom::model(|| {
        let outbox = Arc::new(Outbox::new(
            Arc::new(Quiet),
            ConnectionId::new(1).unwrap(),
            1024,
        ));
        let first = {
            let outbox = Arc::clone(&outbox);
            thread::spawn(move || outbox.request_close(4001, "a"))
        };
        let second = {
            let outbox = Arc::clone(&outbox);
            thread::spawn(move || outbox.request_close(4002, "b"))
        };
        outbox.close(false);
        first.join().unwrap();
        second.join().unwrap();
        let state = outbox.lock();
        assert!(state.closed);
        assert!(state.close.is_none(), "a close survived the end");
        drop(state);
        assert_eq!(
            outbox.push_text_for_tests("late"),
            Err(crate::ws::WsSendError::Closed)
        );
    });
}

#[cfg(feature = "ws")]
#[test]
fn loom_sender_races_the_connection_closing() {
    // A `WsSender` pushes while the connection closes: a push either lands
    // before the close (and is dropped with the queue) or is refused; nothing
    // stays queued after the close.
    use crate::ws::Outbox;
    loom::model(|| {
        let outbox = Arc::new(Outbox::new(
            Arc::new(Quiet),
            ConnectionId::new(1).unwrap(),
            1024,
        ));
        let pusher = {
            let outbox = Arc::clone(&outbox);
            thread::spawn(move || outbox.push_text_for_tests("hi"))
        };
        outbox.close(true);
        let pushed = pusher.join().unwrap();
        let state = outbox.lock();
        assert!(state.closed);
        assert!(
            state.items.is_empty() && state.bytes == 0,
            "a message survived the close"
        );
        assert!(pushed.is_ok() || pushed == Err(crate::ws::WsSendError::Closed));
    });
}
