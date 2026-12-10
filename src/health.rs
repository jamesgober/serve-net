//! Health and listener state, computed on call from net-io's transport
//! events and serve-net's own counters.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use net_io::{Endpoint, Event, EventSink};

use crate::client::IngressKind;
use crate::config::ProfileId;
use crate::stats::Counters;

/// Whether a running server is doing its job.
///
/// ```no_run
/// # #[cfg(feature = "http1")]
/// # fn main() -> Result<(), serve_net::ServeError> {
/// # let server = serve_net::http("127.0.0.1:0", |_req, reply| { reply.text(200, "ok"); })?;
/// match server.health() {
///     serve_net::Health::Ok => {}
///     other => eprintln!("health: {other:?}"),
/// }
/// # Ok(())
/// # }
/// # #[cfg(not(feature = "http1"))]
/// # fn main() {}
/// ```
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Health {
    /// Every listener accepts and every worker makes progress.
    Ok,
    /// Serving, with these issues.
    Degraded(Vec<HealthIssue>),
    /// Not serving: no listener accepts, or every worker is stalled.
    Failing(Vec<HealthIssue>),
}

impl Health {
    /// Whether it is `Ok`.
    #[must_use]
    pub fn is_ok(&self) -> bool {
        matches!(self, Health::Ok)
    }
}

/// One reason a server is not fully healthy.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HealthIssue {
    /// The listener has reported accept errors for longer than
    /// `accept_failure_window`, or net-io gave it up.
    ListenerAcceptFailing {
        /// The listener's name.
        listener: String,
    },
    /// The worker has been inside one service call, with no progress, since
    /// the last check and for at least a second.
    WorkerStalled {
        /// The worker's index.
        index: u16,
    },
    /// More than 20% of arrivals (requests, and connections refused before
    /// their first request) were refused as busy since the last check that
    /// weighed at least 20 of them.
    Overloaded {
        /// The refused share, in thousandths.
        shed_permille: u16,
    },
    /// A drain is running.
    Draining,
    /// The service manager could not be told about a state change (0.4).
    NotifyFailing,
}

/// Where a listener is.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListenerState {
    /// Bound; the door is not open yet.
    Bound,
    /// Accepting.
    Accepting,
    /// The door is closed (a drain, or `close_door`).
    DoorClosed,
    /// Accept errors for longer than `accept_failure_window`.
    Failing,
}

/// One listener of a running server.
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct ListenerInfo {
    /// Its name.
    pub name: String,
    /// The bound address.
    pub local: Endpoint,
    /// How clients reach it.
    pub ingress: IngressKind,
    /// The profile its connections use.
    pub profile: ProfileId,
    /// Where it is.
    pub state: ListenerState,
    /// The reason given to `allow_public_bind`, if any.
    pub public_bind_reason: Option<&'static str>,
}

/// Listener ids tracked for accept failures; a server sees at most 64 at
/// once, and this covers years of reloads.
const MAX_TRACKED: usize = 1024;

/// Milliseconds since the server started; 0 means "never".
type Millis = AtomicU64;

/// How long a worker must stay in one service call without progress before
/// `health` calls it stalled, however often `health` is called. On the
/// reactor a call that long holds every connection of its worker.
const STALL_AFTER: Duration = Duration::from_secs(1);

/// The fewest arrivals `health` weighs for overload; fewer since the last
/// weighing carry over to the next call, so one refusal in two requests is
/// not 50%.
const MIN_ARRIVALS: u64 = 20;

/// What the event tap and `health` share.
pub(crate) struct HealthState {
    started: Instant,
    /// Per listener: when accept errors began (0: accepting normally).
    failing_since: Box<[Millis]>,
    window: Duration,
    memory: Mutex<Memory>,
}

/// What earlier `health` calls saw.
#[derive(Default)]
struct Memory {
    /// Per worker: its progress counter, whether it was in a call, and when
    /// that pair was first seen.
    workers: Vec<(u64, bool, Instant)>,
    /// Busy refusals and arrivals at the last weighing.
    busy: u64,
    arrivals: u64,
}

impl HealthState {
    pub(crate) fn new(listeners: usize, window: Duration) -> HealthState {
        HealthState {
            started: Instant::now(),
            // Listener ids grow with reloads and are never reused.
            failing_since: (0..listeners.max(MAX_TRACKED))
                .map(|_| AtomicU64::new(0))
                .collect(),
            window,
            memory: Mutex::new(Memory::default()),
        }
    }

    fn now_ms(&self) -> u64 {
        // At least 2: 0 means "never" and 1 means "given up".
        (self.started.elapsed().as_millis() as u64).max(2)
    }

    fn on_event(&self, event: &Event) {
        match event {
            Event::AcceptError { listener, .. } => {
                if let Some(c) = self.failing_since.get(usize::from(listener.get())) {
                    let _ =
                        c.compare_exchange(0, self.now_ms(), Ordering::AcqRel, Ordering::Relaxed);
                }
            }
            Event::ListenerFailed { listener, .. } => {
                if let Some(c) = self.failing_since.get(usize::from(listener.get())) {
                    // Given up by net-io: failing at once.
                    c.store(1, Ordering::Release);
                }
            }
            Event::Accepted { listener, .. } => {
                if let Some(c) = self.failing_since.get(usize::from(listener.get())) {
                    if c.load(Ordering::Relaxed) > 1 {
                        c.store(0, Ordering::Release);
                    }
                }
            }
            _ => {}
        }
    }

    /// Whether the listener with this index counts as failing.
    pub(crate) fn listener_failing(&self, index: usize) -> bool {
        let Some(c) = self.failing_since.get(index) else {
            return false;
        };
        match c.load(Ordering::Acquire) {
            0 => false,
            1 => true,
            since => Duration::from_millis(self.now_ms().saturating_sub(since)) >= self.window,
        }
    }

    /// Computes health. `names` are the listener names in declaration order.
    pub(crate) fn compute(
        &self,
        names: &[(usize, String)],
        counters: &Counters,
        draining: bool,
        notify_failing: bool,
    ) -> Health {
        self.compute_at(names, counters, draining, notify_failing, Instant::now())
    }

    fn compute_at(
        &self,
        names: &[(usize, String)],
        counters: &Counters,
        draining: bool,
        notify_failing: bool,
        at: Instant,
    ) -> Health {
        let mut issues = Vec::new();
        if notify_failing {
            issues.push(HealthIssue::NotifyFailing);
        }
        let mut failing_listeners = 0;
        for (i, name) in names {
            if self.listener_failing(*i) {
                failing_listeners += 1;
                issues.push(HealthIssue::ListenerAcceptFailing {
                    listener: name.clone(),
                });
            }
        }
        let mut memory = self.memory.lock().unwrap_or_else(PoisonError::into_inner);
        let now: Vec<(u64, bool)> = counters.workers().collect();
        if memory.workers.len() != now.len() {
            memory.workers = now.iter().map(|&(p, c)| (p, c, at)).collect();
        }
        let mut stalled = 0;
        for (i, (&(progress, in_call), seen)) in now.iter().zip(&mut memory.workers).enumerate() {
            // A worker stalls when one call goes on with nothing counted:
            // the time runs from when this progress and call were first
            // seen, so a second caller of `health` does not restart it.
            if (progress, in_call) != (seen.0, seen.1) {
                *seen = (progress, in_call, at);
            } else if in_call && at.saturating_duration_since(seen.2) >= STALL_AFTER {
                stalled += 1;
                issues.push(HealthIssue::WorkerStalled {
                    index: u16::try_from(i).unwrap_or(u16::MAX),
                });
            }
        }
        let (busy_now, arrivals_now) = counters.busy_and_arrivals();
        let busy = busy_now.saturating_sub(memory.busy);
        let arrivals = arrivals_now.saturating_sub(memory.arrivals);
        let weighed = arrivals >= MIN_ARRIVALS;
        if weighed {
            memory.busy = busy_now;
            memory.arrivals = arrivals_now;
        }
        drop(memory);
        if weighed {
            let permille = (busy.saturating_mul(1000) / arrivals).min(1000);
            if permille > 200 {
                issues.push(HealthIssue::Overloaded {
                    shed_permille: permille as u16,
                });
            }
        }
        if draining {
            issues.push(HealthIssue::Draining);
        }
        let all_workers_stalled = !now.is_empty() && stalled == now.len();
        if (!names.is_empty() && failing_listeners == names.len()) || all_workers_stalled {
            Health::Failing(issues)
        } else if issues.is_empty() {
            Health::Ok
        } else {
            Health::Degraded(issues)
        }
    }
}

/// The owner's event sink with serve-net's health tap in front.
pub(crate) struct Tap<E: EventSink> {
    pub(crate) inner: E,
    pub(crate) state: Arc<HealthState>,
    pub(crate) notifier: Arc<crate::notify::Notifier>,
}

impl<E: EventSink> EventSink for Tap<E> {
    #[inline]
    fn event(&self, event: &Event) {
        self.state.on_event(event);
        if let Event::DrainStarted { open } = event {
            self.notifier.drain_started(*open);
        }
        self.inner.event(event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::RefusalKind;
    use crate::stats::Count;

    fn busy(counters: &Counters, n: usize) {
        for _ in 0..n {
            counters.count(0, Count::Requests);
            counters.count(0, Count::Shed);
            counters.count(
                0,
                Count::Refused {
                    kind: RefusalKind::Busy,
                    draining: false,
                },
            );
        }
    }

    fn served(counters: &Counters, n: usize) {
        for _ in 0..n {
            counters.count(0, Count::Requests);
            counters.count(0, Count::Replied);
        }
    }

    #[test]
    fn test_health_ok_then_overloaded_then_stalled() {
        let state = HealthState::new(1, Duration::from_secs(30));
        let counters = Counters::new(1);
        let names = vec![(0, "web".to_owned())];
        let t = Instant::now();
        let at = |ms: u64| t + Duration::from_millis(ms);
        assert_eq!(
            state.compute_at(&names, &counters, false, false, at(0)),
            Health::Ok
        );
        served(&counters, 30);
        busy(&counters, 10);
        let h = state.compute_at(&names, &counters, false, false, at(10));
        assert!(
            matches!(&h, Health::Degraded(i) if matches!(i[0], HealthIssue::Overloaded { shed_permille: 250 })),
            "{h:?}"
        );
        // A worker inside a call with no progress for a second: stalled; the
        // whole server, its only worker, is failing.
        counters.in_call(0, true);
        assert_eq!(
            state.compute_at(&names, &counters, false, false, at(20)),
            Health::Ok
        );
        let h = state.compute_at(&names, &counters, true, false, at(1_020));
        assert!(matches!(h, Health::Failing(_)), "{h:?}");
        counters.in_call(0, false);
        assert_eq!(
            state.compute_at(&names, &counters, false, false, at(1_030)),
            Health::Ok
        );
    }

    /// A caller that polls faster than a slow service call does not see a
    /// stall until the call has gone on for `STALL_AFTER`, and a second
    /// caller does not restart the time.
    #[test]
    fn test_stall_needs_a_second_whatever_the_polling() {
        let state = HealthState::new(1, Duration::from_secs(30));
        let counters = Counters::new(1);
        let names = vec![(0, "web".to_owned())];
        let t = Instant::now();
        let at = |ms: u64| t + Duration::from_millis(ms);
        let _ = state.compute_at(&names, &counters, false, false, at(0));
        counters.count(0, Count::BytesIn(80));
        counters.in_call(0, true);
        for ms in (10..1_000).step_by(10) {
            assert_eq!(
                state.compute_at(&names, &counters, false, false, at(ms)),
                Health::Ok,
                "at {ms} ms"
            );
        }
        let h = state.compute_at(&names, &counters, false, false, at(1_010));
        assert!(
            matches!(&h, Health::Failing(i) if i == &[HealthIssue::WorkerStalled { index: 0 }]),
            "{h:?}"
        );
        // Progress clears it at once.
        counters.count(0, Count::BytesOut(120));
        assert_eq!(
            state.compute_at(&names, &counters, false, false, at(1_020)),
            Health::Ok
        );
    }

    /// A call that begins after the worker sat idle with no events is timed
    /// from the call, not from the idle.
    #[test]
    fn test_stall_is_timed_from_the_call() {
        let state = HealthState::new(1, Duration::from_secs(30));
        let counters = Counters::new(1);
        let names = vec![(0, "web".to_owned())];
        let t = Instant::now();
        let at = |ms: u64| t + Duration::from_millis(ms);
        let _ = state.compute_at(&names, &counters, false, false, at(0));
        let _ = state.compute_at(&names, &counters, false, false, at(5_000));
        counters.in_call(0, true);
        assert_eq!(
            state.compute_at(&names, &counters, false, false, at(5_010)),
            Health::Ok
        );
        assert_eq!(
            state.compute_at(&names, &counters, false, false, at(5_500)),
            Health::Ok
        );
        let h = state.compute_at(&names, &counters, false, false, at(6_010));
        assert!(matches!(h, Health::Failing(_)), "{h:?}");
    }

    /// Too few arrivals carry over instead of reading as a large share.
    #[test]
    fn test_overload_waits_for_twenty_arrivals() {
        let state = HealthState::new(1, Duration::from_secs(30));
        let counters = Counters::new(1);
        let names = vec![(0, "web".to_owned())];
        let _ = state.compute(&names, &counters, false, false);
        served(&counters, 1);
        busy(&counters, 1);
        assert_eq!(state.compute(&names, &counters, false, false), Health::Ok);
        served(&counters, 14);
        busy(&counters, 4);
        // 20 arrivals, 5 busy: 25%.
        let h = state.compute(&names, &counters, false, false);
        assert!(
            matches!(&h, Health::Degraded(i) if i == &[HealthIssue::Overloaded { shed_permille: 250 }]),
            "{h:?}"
        );
        assert_eq!(state.compute(&names, &counters, false, false), Health::Ok);
    }

    /// A refusal at a full soft cap counts once, as an arrival refused; a
    /// silent connection closed to make room counts not at all.
    #[test]
    fn test_overload_share_counts_refusals_before_a_request() {
        let state = HealthState::new(1, Duration::from_secs(30));
        let counters = Counters::new(1);
        let names = vec![(0, "web".to_owned())];
        let _ = state.compute(&names, &counters, false, false);
        served(&counters, 80);
        for _ in 0..20 {
            counters.count(0, Count::ShedBeforeRequest);
        }
        for _ in 0..50 {
            counters.count(0, Count::ShedSilent);
        }
        // 100 arrivals, 20 refused: 20%, not over.
        assert_eq!(state.compute(&names, &counters, false, false), Health::Ok);
        served(&counters, 70);
        for _ in 0..30 {
            counters.count(0, Count::ShedBeforeRequest);
        }
        let h = state.compute(&names, &counters, false, false);
        assert!(
            matches!(&h, Health::Degraded(i) if i == &[HealthIssue::Overloaded { shed_permille: 300 }]),
            "{h:?}"
        );
    }
}
