//! Building a server: configuration, hooks, and validation.

use std::sync::Arc;
use std::time::Duration;

use crate::client::IngressKind;
use crate::config::ProxyKind;
use crate::config::validate::{self, Draft};
use crate::config::{
    EngineChoice, Ingress, KeepAlive, Limits, ListenerSource, ListenerSpec, Profile, ProfileId,
    ProfileTable, ProxySource, REACTOR_CONNECTIONS, Workers,
};
use crate::conn::session::{Cap, Factory, Runtime};
use crate::conn::{ListenerRuntime, Shared, Tables, UnixRuntime};
use crate::engine::{Family, Service};
use crate::error::{
    ConfigError, ConfigErrors, ConfigWarning, RuleId, ServeError, StartFailed, Subject,
};
use crate::health::{HealthState, Tap};
use crate::hooks::{Admit, Checkpoint, DefaultHooks, Dispatch, HookSet, Hooks, Observer};
use crate::net::{ControlLine, DriverKind, EventSink, Gate};
use crate::notify::{Notifier, Notify, ServerEvents};
use crate::reload::{Reloader, ServerConfig, transport_key};
#[cfg(feature = "http1")]
use crate::running::Running;
use crate::running::{Bound, DrainSwitch, ListenerMeta, Merged, Parts};
use crate::snapshot::Snapshot;
use crate::stats::Counters;

/// The entry point for Tier 2.
///
/// ```
/// use serve_net::{ListenerSpec, Server};
/// let built = Server::builder().listener(ListenerSpec::tcp("web", "127.0.0.1:0")).build()?;
/// assert!(built.warnings().is_empty());
/// # Ok::<(), serve_net::ConfigErrors>(())
/// ```
#[derive(Debug)]
pub struct Server;

impl Server {
    /// A builder with no listeners, no profiles (profile 0 is created with
    /// defaults when none is added), default limits, workers, and hooks.
    pub fn builder() -> ServerBuilder {
        ServerBuilder {
            config: Config {
                listeners: Vec::new(),
                profiles: Vec::new(),
                limits: Limits::new(),
                keep_alive: KeepAlive::new(),
                workers: Workers::auto(),
                drain_deadline: Duration::from_secs(30),
                accept_failure_window: Duration::from_secs(30),
                has_control: false,
                has_tls: false,
                catch_panics: false,
                reserved_percent: 0,
                notify: Arc::new(crate::NoNotify),
                transport: None,
                clock: None,
            },
            hooks: DefaultHooks::default(),
        }
    }
}

/// Everything a builder holds except the hooks.
struct Config {
    listeners: Vec<ListenerSpec>,
    profiles: Vec<Profile>,
    limits: Limits,
    keep_alive: KeepAlive,
    workers: Workers,
    drain_deadline: Duration,
    accept_failure_window: Duration,
    has_control: bool,
    has_tls: bool,
    catch_panics: bool,
    reserved_percent: u32,
    notify: Arc<dyn Notify>,
    transport: Option<net_io::Limits>,
    clock: Option<Arc<dyn net_io::Clock>>,
}

/// Configuration and hooks; nothing is checked until [`build`](Self::build).
#[must_use]
pub struct ServerBuilder<H = DefaultHooks> {
    config: Config,
    hooks: H,
}

impl<H> ServerBuilder<H> {
    /// Adds a listener (at most 64).
    pub fn listener(mut self, spec: ListenerSpec) -> Self {
        self.config.listeners.push(spec);
        self
    }

    /// Adds a profile (at most 255).
    pub fn profile(mut self, profile: Profile) -> Self {
        self.config.profiles.push(profile);
        self
    }

    /// Server-wide limits; profiles may override them.
    pub fn limits(mut self, limits: Limits) -> Self {
        self.config.limits = limits;
        self
    }

    /// Server-wide keep-alive; profiles may override it.
    pub fn keep_alive(mut self, policy: KeepAlive) -> Self {
        self.config.keep_alive = policy;
        self
    }

    /// The driver and worker count.
    pub fn workers(mut self, workers: Workers) -> Self {
        self.config.workers = workers;
        self
    }

    /// The deadline `wait` uses when a drain is requested without one (default 30 s).
    pub fn drain_deadline(mut self, deadline: Duration) -> Self {
        self.config.drain_deadline = deadline;
        self
    }

    /// Catches a panicking service: the 500 refusal, the connection closes,
    /// `done` runs with `RequestEnd::ServicePanic`. Effective in
    /// `panic = "unwind"` builds; `build` warns in an abort build.
    pub fn catch_service_panics(mut self, on: bool) -> Self {
        self.config.catch_panics = on;
        self
    }

    /// The base net-io limits for every listener; what serve-net maps from
    /// its own limits is set on top.
    pub fn transport_limits(mut self, limits: net_io::Limits) -> Self {
        self.config.transport = Some(limits);
        self
    }

    /// The clock net-io's deadlines run on; serve-net reads time from net-io,
    /// so a `net_io::ManualClock` makes every deadline deterministic in tests.
    pub fn clock<K: net_io::Clock>(mut self, clock: Arc<K>) -> Self {
        self.config.clock = Some(clock);
        self
    }

    /// Everything [`ServerConfig`] holds, replacing what was set so far: the
    /// same value serves at start-up and at `Running::reload`.
    pub fn config(mut self, config: ServerConfig) -> Self {
        self.config.listeners = config.listeners;
        self.config.profiles = config.profiles;
        self.config.limits = config.limits;
        self.config.keep_alive = config.keep_alive;
        self.config.workers = config.workers;
        self.config.drain_deadline = config.drain_deadline;
        self
    }

    /// Readiness for a service manager or a supervisor (default `NoNotify`).
    pub fn notify<N: Notify>(mut self, notify: N) -> Self {
        self.config.notify = Arc::new(notify);
        self
    }

    /// How long a listener may report accept errors before health is
    /// `Degraded` (default 30 s).
    pub fn accept_failure_window(mut self, window: Duration) -> Self {
        self.config.accept_failure_window = window;
        self
    }
}

// Each setter changes one slot of the hook set, so every hook is a static
// call that inlines (docs/API.md, "ServerBuilder: hooks").
#[allow(clippy::type_complexity)]
impl<A, D, K, O, G, E, C, T> ServerBuilder<HookSet<A, D, K, O, G, E, C, T>> {
    /// Replaces admission.
    pub fn admit<A2: Admit>(
        mut self,
        admit: A2,
    ) -> ServerBuilder<HookSet<A2, D, K, O, G, E, C, T>> {
        self.config.reserved_percent = admit.reserved_percent();
        let HookSet {
            dispatch,
            checkpoint,
            observer,
            gate,
            events,
            control,
            tls,
            ..
        } = self.hooks;
        ServerBuilder {
            config: self.config,
            hooks: HookSet {
                admit,
                dispatch,
                checkpoint,
                observer,
                gate,
                events,
                control,
                tls,
            },
        }
    }

    /// Replaces dispatch.
    pub fn dispatch<D2: Dispatch>(
        self,
        dispatch: D2,
    ) -> ServerBuilder<HookSet<A, D2, K, O, G, E, C, T>> {
        let HookSet {
            admit,
            checkpoint,
            observer,
            gate,
            events,
            control,
            tls,
            ..
        } = self.hooks;
        ServerBuilder {
            config: self.config,
            hooks: HookSet {
                admit,
                dispatch,
                checkpoint,
                observer,
                gate,
                events,
                control,
                tls,
            },
        }
    }

    /// Replaces the revocation checkpoint.
    pub fn checkpoint<K2: Checkpoint>(
        self,
        checkpoint: K2,
    ) -> ServerBuilder<HookSet<A, D, K2, O, G, E, C, T>> {
        let HookSet {
            admit,
            dispatch,
            observer,
            gate,
            events,
            control,
            tls,
            ..
        } = self.hooks;
        ServerBuilder {
            config: self.config,
            hooks: HookSet {
                admit,
                dispatch,
                checkpoint,
                observer,
                gate,
                events,
                control,
                tls,
            },
        }
    }

    /// Replaces the observer.
    pub fn observer<O2: Observer>(
        self,
        observer: O2,
    ) -> ServerBuilder<HookSet<A, D, K, O2, G, E, C, T>> {
        let HookSet {
            admit,
            dispatch,
            checkpoint,
            gate,
            events,
            control,
            tls,
            ..
        } = self.hooks;
        ServerBuilder {
            config: self.config,
            hooks: HookSet {
                admit,
                dispatch,
                checkpoint,
                observer,
                gate,
                events,
                control,
                tls,
            },
        }
    }

    /// The connection gate net-io consults at accept, before every
    /// write, and at close (default `AllowAll`).
    pub fn gate<G2: Gate>(self, gate: G2) -> ServerBuilder<HookSet<A, D, K, O, G2, E, C, T>> {
        let HookSet {
            admit,
            dispatch,
            checkpoint,
            observer,
            events,
            control,
            tls,
            ..
        } = self.hooks;
        ServerBuilder {
            config: self.config,
            hooks: HookSet {
                admit,
                dispatch,
                checkpoint,
                observer,
                gate,
                events,
                control,
                tls,
            },
        }
    }

    /// The sink for net-io's transport events (default `NoopSink`);
    /// serve-net also reads them for `health`.
    pub fn events<E2: EventSink>(
        self,
        events: E2,
    ) -> ServerBuilder<HookSet<A, D, K, O, G, E2, C, T>> {
        let HookSet {
            admit,
            dispatch,
            checkpoint,
            observer,
            gate,
            control,
            tls,
            ..
        } = self.hooks;
        ServerBuilder {
            config: self.config,
            hooks: HookSet {
                admit,
                dispatch,
                checkpoint,
                observer,
                gate,
                events,
                control,
                tls,
            },
        }
    }

    /// The TLS acceptor for `Ingress::DirectTls` listeners (tls-net, or any
    /// `net_io::TlsAcceptor`).
    pub fn tls<T2: net_io::TlsAcceptor>(
        mut self,
        acceptor: T2,
    ) -> ServerBuilder<HookSet<A, D, K, O, G, E, C, T2>> {
        self.config.has_tls = true;
        let HookSet {
            admit,
            dispatch,
            checkpoint,
            observer,
            gate,
            events,
            control,
            ..
        } = self.hooks;
        ServerBuilder {
            config: self.config,
            hooks: HookSet {
                admit,
                dispatch,
                checkpoint,
                observer,
                gate,
                events,
                control,
                tls: acceptor,
            },
        }
    }

    /// The process-wide control line, shared with net-io.
    pub fn control<C2: ControlLine>(
        mut self,
        line: Arc<C2>,
    ) -> ServerBuilder<HookSet<A, D, K, O, G, E, C2, T>> {
        self.config.has_control = true;
        let HookSet {
            admit,
            dispatch,
            checkpoint,
            observer,
            gate,
            events,
            tls,
            ..
        } = self.hooks;
        ServerBuilder {
            config: self.config,
            hooks: HookSet {
                admit,
                dispatch,
                checkpoint,
                observer,
                gate,
                events,
                control: line,
                tls,
            },
        }
    }
}

impl<H: Hooks> ServerBuilder<H> {
    /// Runs every validation rule and collects every failure; compiles the
    /// profile table. Nothing is bound and no thread is started.
    ///
    /// # Errors
    ///
    /// [`ConfigErrors`], never empty: every rule that failed.
    pub fn build(self) -> Result<Built<H>, ConfigErrors> {
        let findings = self.check();
        if let Some(errors) = ConfigErrors::from_vec(findings.errors) {
            return Err(errors);
        }
        Ok(self.compile(findings.warnings))
    }

    /// As [`build`](Self::build), but a refused configuration gives back
    /// every socket passed in with
    /// [`ListenerSpec::handed_off`](crate::ListenerSpec::handed_off), still
    /// listening, where `build` closes them.
    ///
    /// # Errors
    ///
    /// [`StartFailed`] with [`ServeError::Config`] and the sockets.
    pub fn build_or_give_back(mut self) -> Result<Built<H>, StartFailed> {
        let findings = self.check();
        if let Some(errors) = ConfigErrors::from_vec(findings.errors) {
            let adopted = self
                .config
                .listeners
                .iter_mut()
                .filter_map(|l| Some((l.name.clone(), l.handle.take()?)))
                .collect();
            return Err(StartFailed {
                error: ServeError::Config(errors),
                adopted,
            });
        }
        Ok(self.compile(findings.warnings))
    }

    fn check(&self) -> validate::Findings {
        let c = &self.config;
        validate::check(&Draft {
            listeners: &c.listeners,
            profiles: &c.profiles,
            limits: &c.limits,
            keep_alive: &c.keep_alive,
            workers: &c.workers,
            drain_deadline: c.drain_deadline,
            has_control: c.has_control,
            has_tls: c.has_tls,
            catch_panics: c.catch_panics,
            reserved_percent: c.reserved_percent,
            dialed: max_dialed(c.transport.as_ref()),
        })
    }

    /// The profile table and the validated configuration.
    fn compile(self, warnings: Vec<ConfigWarning>) -> Built<H> {
        let c = self.config;
        let mut profiles = c.profiles;
        if profiles.is_empty() {
            profiles.push(Profile::new(ProfileId(0)));
        }
        let table = ProfileTable::compile(&profiles, c.limits, c.keep_alive);
        Built {
            listeners: c.listeners,
            profiles: table,
            limits: c.limits,
            keep_alive: c.keep_alive,
            workers: c.workers,
            drain_deadline: c.drain_deadline,
            accept_failure_window: c.accept_failure_window,
            notify: c.notify,
            transport: c.transport,
            clock: c.clock,
            has_control: c.has_control,
            has_tls: c.has_tls,
            catch_panics: c.catch_panics,
            warnings,
            hooks: self.hooks,
        }
    }
}

impl<A, D, K, O, G, E, C, T> ServerBuilder<HookSet<A, D, K, O, G, E, C, T>>
where
    A: Admit,
    D: Dispatch,
    K: Checkpoint,
    O: Observer,
    G: Gate,
    E: EventSink,
    C: ControlLine,
    T: net_io::TlsAcceptor,
{
    /// `build`, `bind`, and `open` in one call.
    ///
    /// # Errors
    ///
    /// [`ServeError::Config`] from validation, then as [`Built::bind`] and
    /// [`Bound::open`].
    #[cfg(feature = "http1")]
    pub fn serve<S: crate::HttpService + 'static>(self, service: S) -> Result<Running, ServeError> {
        self.build()?.bind(service)?.open()
    }
}

impl<H> core::fmt::Debug for ServerBuilder<H> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("ServerBuilder")
            .field("listeners", &self.config.listeners)
            .field("profiles", &self.config.profiles.len())
            .finish()
    }
}

/// A validated configuration: nothing bound, no thread started.
#[must_use]
#[allow(dead_code)] // `keep_alive` is read by reload (0.4)
pub struct Built<H: Hooks = DefaultHooks> {
    pub(crate) listeners: Vec<ListenerSpec>,
    pub(crate) profiles: ProfileTable,
    pub(crate) limits: Limits,
    pub(crate) keep_alive: KeepAlive,
    pub(crate) workers: Workers,
    pub(crate) drain_deadline: Duration,
    pub(crate) accept_failure_window: Duration,
    pub(crate) notify: Arc<dyn Notify>,
    pub(crate) transport: Option<net_io::Limits>,
    pub(crate) clock: Option<Arc<dyn net_io::Clock>>,
    pub(crate) has_control: bool,
    pub(crate) has_tls: bool,
    pub(crate) catch_panics: bool,
    pub(crate) warnings: Vec<ConfigWarning>,
    pub(crate) hooks: H,
}

impl<H: Hooks> Built<H> {
    /// Values that are allowed but questionable.
    #[must_use]
    pub fn warnings(&self) -> &[ConfigWarning] {
        &self.warnings
    }

    /// The compiled profile table.
    #[must_use]
    pub fn profiles(&self) -> &ProfileTable {
        &self.profiles
    }
}

impl<A, D, K, O, G, E, C, T> Built<HookSet<A, D, K, O, G, E, C, T>>
where
    A: Admit,
    D: Dispatch,
    K: Checkpoint,
    O: Observer,
    G: Gate,
    E: EventSink,
    C: ControlLine,
    T: net_io::TlsAcceptor,
{
    /// Builds net-io's server for `service`: every listener is bound and the
    /// workers start with the door closed. A failure closes the sockets passed
    /// in; [`bind_or_give_back`](Self::bind_or_give_back) returns them.
    ///
    /// # Errors
    ///
    /// [`ServeError::Bind`] naming the listener, [`ServeError::Start`].
    #[cfg(feature = "http1")]
    pub fn bind<S: crate::HttpService + 'static>(self, service: S) -> Result<Bound, ServeError> {
        self.bind_family(crate::HttpFamily, service)
    }

    /// As [`bind`](Self::bind), but a failure gives back every socket passed
    /// in (handed off, or inherited from systemd), still listening.
    ///
    /// # Errors
    ///
    /// [`StartFailed`]: as `bind`, with the sockets.
    #[cfg(feature = "http1")]
    pub fn bind_or_give_back<S: crate::HttpService + 'static>(
        self,
        service: S,
    ) -> Result<Bound, StartFailed> {
        self.bind_family_or_give_back(crate::HttpFamily, service)
    }

    /// As `bind` (feature `http1`), for a custom protocol family.
    ///
    /// # Errors
    ///
    /// As `bind`.
    pub fn bind_family<F: Family, S: Service<F> + 'static>(
        self,
        family: F,
        service: S,
    ) -> Result<Bound, ServeError> {
        self.bind_family_or_give_back(family, service)
            .map_err(ServeError::from)
    }

    /// As `bind_or_give_back` (feature `http1`), for a custom protocol family.
    ///
    /// # Errors
    ///
    /// As `bind_or_give_back`.
    pub fn bind_family_or_give_back<F: Family, S: Service<F> + 'static>(
        self,
        family: F,
        service: S,
    ) -> Result<Bound, StartFailed> {
        let Built {
            mut listeners,
            profiles,
            limits,
            workers,
            drain_deadline,
            accept_failure_window,
            notify,
            transport,
            clock,
            has_control,
            has_tls,
            catch_panics,
            hooks,
            ..
        } = self;
        // Every passed socket leaves its spec first, so each failure below can
        // give it back (D-153): the handed-off ones here, systemd's next.
        let mut passed: Vec<Option<net_io::ListenerHandle>> =
            listeners.iter_mut().map(|l| l.handle.take()).collect();
        macro_rules! fail {
            ($error:expr) => {
                return Err(StartFailed {
                    error: $error,
                    adopted: give_back(&listeners, passed),
                })
            };
        }
        // systemd's sockets, matched to inherited listeners by name or position.
        if listeners
            .iter()
            .any(|l| matches!(l.source, ListenerSource::Inherited { .. }))
        {
            match net_io::systemd() {
                Ok(sockets) => {
                    let matched = match_inherited(&listeners, sockets);
                    for (slot, handle) in passed.iter_mut().zip(matched) {
                        if handle.is_some() {
                            *slot = handle;
                        }
                    }
                }
                Err(_) => fail!(ServeError::Inherited {
                    listener: first_inherited(&listeners),
                    reason: "the systemd environment (LISTEN_FDS, LISTEN_FDNAMES) is malformed, or a passed descriptor is not a listening socket",
                }),
            }
        }
        let http = is_http::<F>();
        let mismatched = engine_family(&listeners, |id| profiles.get(id).map(|p| p.engine), http);
        if let Some(errors) = ConfigErrors::from_vec(mismatched) {
            fail!(ServeError::Config(errors));
        }
        // Read once: net-io checks its hard cap against the limit at start, and
        // a reload keeps to what was checked.
        let descriptors = net_io::descriptor_limit();
        let dialed = max_dialed(transport.as_ref());
        if let Err(e) = check_dial_room(&limits, &workers, descriptors, dialed) {
            fail!(e);
        }
        let (soft, hard, threads) = connection_caps(&limits, &workers, descriptors, dialed);
        // net-io numbers a listener's own workers after the shared ones, so
        // every per-worker table covers them too.
        let all_workers = listeners
            .iter()
            .filter_map(|l| l.workers)
            .fold(threads, u16::saturating_add);

        let mut admit = hooks.admit;
        admit.driver(workers.resolved(), soft);
        admit.prepare(all_workers, &profiles);
        let counters = Arc::new(Counters::new(all_workers));
        let runtime_listeners = listeners
            .iter()
            .map(|l| listener_runtime(l, Cap::new(l.max_connections)))
            .collect::<Vec<_>>();
        // Filled after bind, once the socket files exist.
        let same_users: Vec<_> = runtime_listeners
            .iter()
            .map(|l| l.unix.as_ref().map(|u| Arc::clone(&u.same_user)))
            .collect();
        let profile_caps = profiles
            .iter()
            .map(|p| Cap::new(p.budget.max_connections))
            .collect();
        let dedicated = profiles
            .iter()
            .map(|p| p.budget.dedicated.map(|n| Cap::new(Some(u32::from(n)))))
            .collect();
        let rt = Arc::new(Runtime::new(
            Some(shared_seats(soft, &profiles)),
            crate::conn::closing_allowance(soft, hard),
            all_workers,
            workers.resolved() == DriverKind::Blocking,
            clock.clone(),
        ));

        let mut global = transport
            .as_ref()
            .map_or_else(net_io::Limits::builder, net_io::Limits::to_builder)
            .drain_timeout(drain_deadline);
        let reactor = workers.resolved() == DriverKind::Reactor;
        // Every worker's completion queue holds at least MIN_COMPLETIONS
        // posts: net-io before 0.8.12 could not hold one post safely in one
        // slot (a second post before the first was taken broke the queue),
        // and a blocking worker posts for more than one thing (D-115, D-166).
        let completions = if reactor {
            limits.max_deferred_per_worker
        } else {
            transport
                .as_ref()
                .and_then(net_io::Limits::completion_queue)
                .unwrap_or(0)
        };
        global = global.completion_queue(completions.max(MIN_COMPLETIONS));
        // The hard cap is always serve-net's, so the soft cap sits under it
        // and the busy refusal is written before net-io refuses (D-108).
        global = global.max_connections(hard);
        let global = match global.build() {
            Ok(global) => global,
            Err(e) => fail!(ServeError::Start(e)),
        };
        let merged = Arc::new(Merged::new(Arc::clone(&hooks.control)));
        let mut net = net_io::ServerBuilder::new()
            .driver(workers.resolved())
            .workers(threads)
            .limits(global)
            .control(Arc::clone(&merged));
        if let Some(clock) = clock {
            net = net.clock(Arc::new(SharedClock(clock)));
        }
        // Every check of a passed socket runs before net-io's build, so nothing
        // after it can fail and close one.
        let mut exposed = Vec::new();
        for (spec, handle) in listeners.iter().zip(&passed) {
            let Some(handle) = handle else {
                if matches!(
                    spec.source,
                    ListenerSource::Inherited { fallback: None, .. }
                ) {
                    fail!(ServeError::Inherited {
                        listener: spec.name.clone(),
                        reason: "no socket was passed for this listener and no fallback_bind is set; check the unit's FileDescriptorName=",
                    });
                }
                continue;
            };
            let unix = handle.kind() == net_io::Transport::Unix;
            if unix != spec.ingress.is_unix() {
                let reason = if unix {
                    "the socket is a Unix socket; use Ingress::Unix"
                } else {
                    "the socket is a TCP socket; Ingress::Unix needs a Unix socket"
                };
                let listener = spec.name.clone();
                fail!(match spec.source {
                    ListenerSource::HandedOff => ServeError::HandOff { listener, reason },
                    _ => ServeError::Inherited { listener, reason },
                });
            }
            // A passed socket's address is known only from the socket: one
            // that trusts a front end on a public address is refused, as a
            // configured one is at build (D-111).
            if let net_io::Endpoint::Ip(addr) = handle.local() {
                if matches!(spec.ingress, Ingress::Proxy(_))
                    && spec.public_bind.is_none()
                    && validate::is_public(addr.ip())
                {
                    exposed.push(ConfigError::new(
                        RuleId::PublicBind,
                        Subject::Listener(spec.name.clone()),
                        validate::PUBLIC_BIND.0,
                        validate::PUBLIC_BIND.1,
                    ));
                }
            }
        }
        if let Some(errors) = ConfigErrors::from_vec(exposed) {
            fail!(ServeError::Config(errors));
        }
        // What net-io fixed for each listener, for a reload to compare.
        let net_limits = match listeners
            .iter()
            .map(|l| listener_limits(l, &profiles, &limits, transport.as_ref(), hard))
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(limits) => limits,
            Err(e) => fail!(e),
        };
        // Which listeners hand net-io a socket, in order: net-io gives them
        // back in that order when its build fails.
        let mut adopted_at = Vec::new();
        for (index, spec) in listeners.iter().enumerate() {
            if passed[index].is_some() {
                adopted_at.push(index);
            }
            match net_listener(
                spec,
                &mut passed[index],
                &profiles,
                &limits,
                transport.as_ref(),
                hard,
                true,
            ) {
                Ok(net_spec) => net = net.listener(net_spec),
                Err(e) => fail!(e),
            }
        }
        let tables = Arc::new(Snapshot::new(Tables {
            profiles,
            listeners: runtime_listeners.into_iter().map(Some).collect(),
            profile_caps,
            dedicated,
        }));
        let shared = Arc::new(Shared::<F, S, HookSet<A, D, K, O, G, E, C, T>> {
            family,
            service,
            admit,
            dispatch: hooks.dispatch,
            checkpoint: hooks.checkpoint,
            observer: hooks.observer,
            control: Arc::clone(&merged),
            tables: Arc::clone(&tables),
            counters: Arc::clone(&counters),
            catch_panics,
            adaptive_keep_alive: !reactor,
        });
        for l in &listeners {
            if let Some(reason) = l.public_bind {
                shared.observer.public_bind(&l.name, reason);
            }
        }
        let notifier = Arc::new(Notifier::new(
            notify,
            Arc::clone(&shared) as Arc<dyn ServerEvents>,
        ));
        let factory = Factory {
            shared,
            rt: Arc::clone(&rt),
            readers: (0..all_workers.max(1))
                .map(|_| {
                    crate::conn::session::TableReader(crate::sync::Mutex::new(tables.reader()))
                })
                .collect(),
        };
        let health = Arc::new(HealthState::new(listeners.len(), accept_failure_window));
        let events = Tap {
            inner: hooks.events,
            state: Arc::clone(&health),
            notifier: Arc::clone(&notifier),
        };
        let server = net
            .sessions(factory)
            .gate(hooks.gate)
            .events(events)
            .tls(hooks.tls)
            .build_or_give_back();
        let server = match server {
            Ok(server) => server,
            Err(failed) => {
                for (index, handle) in adopted_at.iter().zip(failed.adopted) {
                    passed[*index] = Some(handle);
                }
                fail!(bind_error(&listeners, failed.error));
            }
        };
        // SameUser: the uid this process runs as is the owner of the socket
        // file it created (or was given; an inherited file is the service's).
        for info in server.listeners() {
            let cell = same_users
                .get(usize::from(info.id.get()))
                .and_then(Option::as_ref);
            if let (net_io::Endpoint::Unix(path), Some(cell)) = (&info.local, cell) {
                if let Some(uid) = file_owner(path) {
                    let _ = cell.set(uid);
                }
            }
        }
        let listeners = listeners
            .iter()
            .zip(net_limits)
            .map(|(l, n)| listener_meta(l, n))
            .collect();
        let reloader = Reloader {
            transport,
            tables,
            rt: Arc::clone(&rt),
            notifier: Arc::clone(&notifier),
            has_control,
            has_tls,
            workers,
            threads,
            descriptors,
            http,
        };
        Ok(Bound::new(Parts {
            server,
            listeners,
            switch: merged as Arc<dyn DrainSwitch>,
            counters,
            health,
            notifier,
            reloader,
        }))
    }
}

/// How far net-io's read timeout sits behind serve-net's request deadlines,
/// so the deadline with an answer fires first.
const READ_MARGIN: Duration = Duration::from_secs(1);

/// The owner's clock, type-erased in the builder.
struct SharedClock(Arc<dyn net_io::Clock>);

impl net_io::Clock for SharedClock {
    fn now(&self) -> std::time::Instant {
        self.0.now()
    }
}

/// Whether `F` is the built-in HTTP family; every other family is custom.
pub(crate) fn is_http<F: Family>() -> bool {
    #[cfg(feature = "http1")]
    {
        core::any::TypeId::of::<F>() == core::any::TypeId::of::<crate::HttpFamily>()
    }
    #[cfg(not(feature = "http1"))]
    {
        // Without the feature every family is custom.
        let _ = core::any::TypeId::of::<F>();
        false
    }
}

/// One error per listener whose profile's engine belongs to another family
/// than the one being bound (D-110): an HTTP engine choice needs the HTTP
/// family, `EngineChoice::Custom` needs a custom one. A listener naming a
/// missing profile is `UnknownProfile`'s, not this rule's.
pub(crate) fn engine_family(
    listeners: &[ListenerSpec],
    engine_of: impl Fn(ProfileId) -> Option<EngineChoice>,
    http: bool,
) -> Vec<ConfigError> {
    listeners
        .iter()
        .filter(|l| {
            engine_of(l.profile)
                .is_some_and(|e| matches!(e, EngineChoice::Custom { .. }) == http)
        })
        .map(|l| {
            let (message, hint) = if http {
                (
                    "the profile serves a custom engine, but bind serves the HTTP family",
                    "give the listener an HTTP profile, or serve the custom family with bind_family",
                )
            } else {
                (
                    "the profile serves HTTP, but bind_family serves a custom family",
                    "give the listener a profile with EngineChoice::Custom (the default profile 0 is HTTP)",
                )
            };
            ConfigError::new(RuleId::EngineFamily, Subject::Listener(l.name.clone()), message, hint)
        })
        .collect()
}

/// The fewest posts a worker's completion queue holds (D-115). A blocking
/// worker has one connection at a time, and it posts for a deferred reply,
/// a `WsSender` push, and a drain: four covers those with one to spare, at
/// 32 bytes a slot.
const MIN_COMPLETIONS: u32 = 4;

/// The soft connection cap, net-io's hard cap, and the pool size, under
/// `descriptors` (the process's soft `RLIMIT_NOFILE`, `None` when unlimited
/// or on Windows).
///
/// On the blocking driver every open connection holds a thread, and net-io
/// refuses at accept once every thread is busy, so the busy refusal can only
/// be written when the pool covers the soft cap plus its headroom (D-043,
/// D-044). There the soft cap is three quarters of the pool by default, and
/// a configured cap gets a third more threads: a full soft cap with refusals
/// going out then stays under the pressure close (90% of the pool busy), so
/// the clients it holds keep their connections under overload (D-157). On
/// the reactor with no cap asked for, both caps fit the descriptors the
/// process has, so a low limit lowers the soft cap with the hard one instead
/// of leaving clients to be reset (D-108).
pub(crate) fn connection_caps(
    limits: &Limits,
    workers: &Workers,
    descriptors: Option<u64>,
    dialed: u32,
) -> (u32, u32, u16) {
    let blocking = workers.resolved() == DriverKind::Blocking;
    let asked = workers.blocking_threads();
    let pool = if blocking {
        u32::from(asked)
    } else {
        reactor_room(workers.reactor_workers(), descriptors, dialed)
    };
    let soft = limits.max_connections.unwrap_or_else(|| {
        // A small pool keeps most of its threads for clients.
        let kept = if blocking && limits.hard_cap_headroom.is_none() {
            pool / 4
        } else {
            limits.headroom_for(pool).min(pool / 4)
        };
        pool.saturating_sub(kept).max(1)
    });
    let headroom = if blocking {
        limits.blocking_headroom_for(soft)
    } else {
        limits.headroom_for(soft)
    };
    let mut hard = soft.saturating_add(headroom);
    if !blocking && limits.max_connections.is_none() {
        // The room itself, as net-io would pick it: 10,000 by default.
        hard = pool;
    }
    let threads = if blocking {
        u16::try_from(hard).unwrap_or(u16::MAX).max(asked)
    } else {
        workers.reactor_workers()
    };
    (soft, hard, threads)
}

/// The connections the reactor's default caps hold: 10,000, less where the
/// descriptor limit would not hold them. The same room net-io 0.7 leaves for
/// its own default: two wake descriptors per worker and 64 spare (listeners,
/// the accept reserve, files the service opens), at least 16. Dialed
/// connections (`max_dialed`) come out of the room first: net-io counts
/// them against the same limit.
pub(crate) fn reactor_room(workers: u16, descriptors: Option<u64>, dialed: u32) -> u32 {
    let wanted = REACTOR_CONNECTIONS;
    descriptors.map_or(wanted, |have| {
        let room = client_room(workers, have, dialed).clamp(16, u64::from(wanted));
        u32::try_from(room).unwrap_or(wanted)
    })
}

/// Descriptors left for client connections under `have`, after the spare
/// `reactor_room` keeps and `dialed` dialed connections.
fn client_room(workers: u16, have: u64, dialed: u32) -> u64 {
    let spare = u64::from(workers).saturating_mul(2).saturating_add(64);
    have.saturating_sub(spare).saturating_sub(u64::from(dialed))
}

/// The fewest client connections the reactor's default caps leave room for
/// beside `max_dialed`; fewer is refused at start rather than capped.
const MIN_CLIENT_ROOM: u64 = 16;

/// Refuses a reactor whose default caps would leave `max_dialed` so little
/// room under the descriptor limit that clients get fewer than
/// [`MIN_CLIENT_ROOM`] connections. An explicit `max_connections` is
/// checked by net-io against the same limit.
pub(crate) fn check_dial_room(
    limits: &Limits,
    workers: &Workers,
    descriptors: Option<u64>,
    dialed: u32,
) -> Result<(), ServeError> {
    let (Some(have), true) = (descriptors, dialed > 0) else {
        return Ok(());
    };
    if workers.resolved() != DriverKind::Reactor || limits.max_connections.is_some() {
        return Ok(());
    }
    let room = client_room(workers.reactor_workers(), have, dialed);
    if room < MIN_CLIENT_ROOM {
        return Err(ServeError::DialRoom {
            descriptors: have,
            max_dialed: dialed,
            room: u32::try_from(room).unwrap_or(0),
        });
    }
    Ok(())
}

/// The dialed connections net-io allows at once: its `max_dialed`, 0 when
/// the transport limits leave it unset.
pub(crate) fn max_dialed(transport: Option<&net_io::Limits>) -> u32 {
    transport.and_then(net_io::Limits::max_dialed).unwrap_or(0)
}

/// The soft cap left for connections without a dedicated seat.
pub(crate) fn shared_seats(soft: u32, profiles: &ProfileTable) -> u32 {
    let kept: u32 = profiles
        .iter()
        .filter_map(|p| p.budget.dedicated)
        .map(u32::from)
        .sum();
    soft.saturating_sub(kept)
}

/// A listener's entry in the tables.
pub(crate) fn listener_runtime(l: &ListenerSpec, cap: Arc<Cap>) -> ListenerRuntime {
    ListenerRuntime {
        name: l.name.clone(),
        profile: l.profile,
        proxy: l.ingress.proxy().cloned(),
        declared_scheme: l.scheme,
        unix: match &l.ingress {
            Ingress::Unix(trust, _) => Some(UnixRuntime {
                trust: trust.clone(),
                same_user: Arc::default(),
            }),
            _ => None,
        },
        sni_check: l.sni_mismatch.is_none(),
        cap,
    }
}

/// What `listeners()` and a reload need to know about a listener.
pub(crate) fn listener_meta(l: &ListenerSpec, net_limits: net_io::Limits) -> ListenerMeta {
    ListenerMeta {
        ingress: match l.ingress.proxy().map(|p| p.kind) {
            None if l.ingress.is_unix() => IngressKind::Unix,
            None if matches!(l.ingress, Ingress::DirectTls) => IngressKind::DirectTls,
            None => IngressKind::Direct,
            Some(ProxyKind::Headers(_)) => IngressKind::Forwarded,
            Some(ProxyKind::ProxyProtocol(_)) => IngressKind::ProxyProtocol,
        },
        profile: l.profile,
        public_bind: l.public_bind,
        name: l.name.clone(),
        source: l.source.clone(),
        transport: transport_key(&l.ingress),
        settings: format!("{:?} {:?} {:?}", l.ingress, l.scheme, l.max_connections),
        net_limits,
        workers: l.workers,
    }
}

/// net-io's listener for a spec.
pub(crate) fn net_listener(
    spec: &ListenerSpec,
    adopted: &mut Option<net_io::ListenerHandle>,
    profiles: &ProfileTable,
    limits: &Limits,
    base: Option<&net_io::Limits>,
    hard: u32,
    named: bool,
) -> Result<net_io::ListenerSpec, ServeError> {
    // Checked before the socket is taken, so an error leaves it with the
    // caller.
    let fixed = listener_limits(spec, profiles, limits, base, hard)?;
    let net_spec = match (&spec.source, adopted.take()) {
        (_, Some(handle)) => net_io::ListenerSpec::adopt(handle),
        (
            ListenerSource::Inherited {
                fallback: Some(addr),
                ..
            },
            None,
        ) => net_io::ListenerSpec::tcp(*addr),
        (ListenerSource::HandedOff | ListenerSource::Inherited { .. }, None) => {
            return Err(ServeError::HandOff {
                listener: spec.name.clone(),
                reason: "the listener has no socket",
            });
        }
        (ListenerSource::Tcp(addr), None) => match &spec.listen_options {
            Some(options) => net_io::ListenerSpec::tcp_with(*addr, *options),
            None => net_io::ListenerSpec::tcp(*addr),
        },
        (ListenerSource::Unix(path), None) => {
            let m = spec.unix_mode;
            let mut options = net_io::LocalOptions::new().mode(m.mode);
            if let Some(uid) = m.owner {
                options = options.owner(uid);
            }
            if let Some(gid) = m.group {
                options = options.group(gid);
            }
            net_io::ListenerSpec::unix(path.clone(), options)
        }
        (ListenerSource::Unresolved, None) => {
            return Err(ServeError::Bind {
                listener: spec.name.clone(),
                source: net_io::NetError::NoAddresses,
            });
        }
    };
    let mut net_spec = net_spec.limits(fixed);
    if named {
        // A reload that replaces a listener binds it before the old one goes,
        // and net-io wants names unique.
        net_spec = net_spec.name(&spec.name);
    }
    if matches!(spec.ingress, Ingress::DirectTls) {
        net_spec = net_spec.tls(true);
    }
    if let Some(n) = spec.workers {
        net_spec = net_spec.workers(n);
    }
    if let Some(ProxySource {
        kind: ProxyKind::ProxyProtocol(versions),
        trusted,
        ..
    }) = spec.ingress.proxy()
    {
        net_spec = net_spec.proxy(net_io::ProxyMode::Required {
            versions: *versions,
        });
        // Over a Unix socket every peer that passed its credential check is
        // trusted; net-io ignores the list there.
        if !spec.ingress.is_unix() {
            net_spec = net_spec.trusted_proxies(trusted.clone());
        }
    }
    Ok(net_spec)
}

/// The limits net-io enforces on a listener's connections, from the spec,
/// its profile, and the server's limits. net-io fixes them when it binds the
/// listener, so a reload compares them and refuses a change it cannot make
/// (D-111).
pub(crate) fn listener_limits(
    spec: &ListenerSpec,
    profiles: &ProfileTable,
    limits: &Limits,
    base: Option<&net_io::Limits>,
    hard: u32,
) -> Result<net_io::Limits, ServeError> {
    let compiled = profiles.compiled(spec.profile);
    let behind = spec.ingress.proxy().is_some();
    let idle = compiled.map_or_else(
        || KeepAlive::new().idle_for(behind),
        |c| c.keep_alive.idle_for(behind),
    );
    let effective = compiled.map_or(limits, |c| &c.limits);
    let stall = effective.write_stall;
    // serve-net's own deadlines decide how long a head and a body may take,
    // and they answer 408; net-io's read timeout only backs them up.
    let read = effective.head_timeout.max(effective.request_timeout) + READ_MARGIN;
    let mut own = spec
        .transport
        .as_ref()
        .map_or_else(net_io::Limits::builder, net_io::Limits::to_builder)
        .idle_timeout(idle)
        .write_timeout(stall)
        .output_budget(effective.max_pending_output)
        .min_rate(if effective.min_rate_bytes == 0 {
            net_io::MinRate::off()
        } else {
            net_io::MinRate::new(effective.min_rate_bytes, effective.min_rate_window)
        })
        .graceful_linger(effective.linger_total, effective.linger_bytes);
    let read_set = spec
        .transport
        .as_ref()
        .or(base)
        .is_some_and(|t| t.read_timeout().is_some());
    if !read_set {
        own = own.read_timeout(read);
    }
    if let Some(n) = spec.backlog {
        own = own.backlog(n);
    }
    let listener_hard = spec
        .max_connections
        .map_or(hard, |n| n.saturating_add(limits.headroom_for(n)).min(hard));
    if spec.max_connections.is_some() {
        own = own.max_per_listener(listener_hard);
    }
    let proxy = spec.ingress.proxy();
    if proxy.is_some_and(|p| matches!(p.kind, ProxyKind::Headers(_))) {
        // Every connection comes from the front end, so a per-source cap
        // would cap the whole listener; per-client limits behind a proxy
        // belong to a gate that sees the forwarded client (D-046, per listener
        // since net-io 0.4). Behind the PROXY protocol net-io moves the slot
        // to the real client, so the cap stays.
        own = own.max_per_source(listener_hard, net_io::PrefixPolicy::DEFAULT);
    }
    own.build().map_err(ServeError::Start)
}

/// The first inherited listener's name, for an error about the environment.
/// The passed sockets still held, each with its listener's name, in
/// listener order.
fn give_back(
    listeners: &[ListenerSpec],
    passed: Vec<Option<net_io::ListenerHandle>>,
) -> Vec<(String, net_io::ListenerHandle)> {
    listeners
        .iter()
        .zip(passed)
        .filter_map(|(l, h)| Some((l.name.clone(), h?)))
        .collect()
}

fn first_inherited(listeners: &[ListenerSpec]) -> String {
    listeners
        .iter()
        .find(|l| matches!(l.source, ListenerSource::Inherited { .. }))
        .map_or_else(String::new, |l| l.name.clone())
}

/// Gives each inherited listener its socket: by name first, then the
/// unnamed sockets in order to the listeners left. Sockets no listener takes
/// are dropped (closed).
fn match_inherited(
    listeners: &[ListenerSpec],
    passed: Vec<net_io::InheritedListener>,
) -> Vec<Option<net_io::ListenerHandle>> {
    let mut pool: Vec<Option<net_io::InheritedListener>> = passed.into_iter().map(Some).collect();
    let mut out: Vec<Option<net_io::ListenerHandle>> = (0..listeners.len()).map(|_| None).collect();
    for (i, l) in listeners.iter().enumerate() {
        let ListenerSource::Inherited { name, .. } = &l.source else {
            continue;
        };
        let found = pool.iter_mut().find(|p| {
            p.as_ref()
                .is_some_and(|p| p.name.as_deref() == Some(name.as_str()))
        });
        if let Some(slot) = found {
            out[i] = slot.take().map(|p| p.handle);
        }
    }
    for (i, l) in listeners.iter().enumerate() {
        if !matches!(l.source, ListenerSource::Inherited { .. }) || out[i].is_some() {
            continue;
        }
        let unnamed = pool
            .iter_mut()
            .find(|p| p.as_ref().is_some_and(|p| p.name.is_none()));
        if let Some(slot) = unnamed {
            out[i] = slot.take().map(|p| p.handle);
        }
    }
    out
}

/// The owner of a file, where the platform has one.
#[cfg(unix)]
pub(crate) fn file_owner(path: &net_io::UnixPath) -> Option<u32> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path.as_path()).ok().map(|m| m.uid())
}

#[cfg(not(unix))]
pub(crate) fn file_owner(_path: &net_io::UnixPath) -> Option<u32> {
    None
}

/// Names the listener a net-io bind error is about.
fn bind_error(listeners: &[ListenerSpec], e: net_io::NetError) -> ServeError {
    use net_io::NetError;
    let addr = match &e {
        NetError::Bind { addr, .. }
        | NetError::AddrInUse { addr }
        | NetError::AddrNotAvailable { addr } => Some(*addr),
        NetError::PermissionDenied { .. } => None,
        _ => return ServeError::Start(e),
    };
    let named = listeners
        .iter()
        .find(|l| matches!(l.source, ListenerSource::Tcp(a) if Some(a) == addr))
        .or(listeners.first());
    ServeError::Bind {
        listener: named.map_or_else(String::new, |l| l.name.clone()),
        source: e,
    }
}

impl<H: Hooks> core::fmt::Debug for Built<H> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Built")
            .field("listeners", &self.listeners)
            .field("warnings", &self.warnings)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ProxySource, RuleId, TrustedProxies};

    /// Listening sockets, released by a throwaway net-io server.
    fn handles(n: usize) -> Vec<net_io::ListenerHandle> {
        let mut b = net_io::ServerBuilder::new();
        for _ in 0..n {
            b = b.listener(net_io::ListenerSpec::tcp("127.0.0.1:0"));
        }
        let s = b
            .handler(|_c: &mut net_io::TcpConnection| Ok(()))
            .gate(net_io::AllowAll)
            .build()
            .unwrap();
        s.release_listeners().unwrap()
    }

    #[test]
    fn test_match_inherited_by_name_then_by_position() {
        let mut h = handles(3);
        let passed = vec![
            net_io::InheritedListener {
                name: None,
                handle: h.pop().unwrap(),
            },
            net_io::InheritedListener {
                name: Some("api".into()),
                handle: h.pop().unwrap(),
            },
            net_io::InheritedListener {
                name: Some("unused".into()),
                handle: h.pop().unwrap(),
            },
        ];
        let api_addr = passed[1].handle.local().clone();
        let listeners = vec![
            ListenerSpec::inherited("web"),
            ListenerSpec::tcp("plain", "127.0.0.1:0"),
            ListenerSpec::inherited("api"),
            ListenerSpec::inherited("extra"),
        ];
        let got = match_inherited(&listeners, passed);
        // "api" by name; "web" takes the unnamed socket; "extra" gets none,
        // and the socket named "unused" is dropped.
        assert_eq!(got[2].as_ref().map(|h| h.local().clone()), Some(api_addr));
        assert!(got[0].is_some());
        assert!(got[1].is_none());
        assert!(got[3].is_none());
    }

    #[test]
    fn test_build_reports_every_error_at_once() {
        let errors = Server::builder()
            .listener(ListenerSpec::tcp("Bad Name", "127.0.0.1:0"))
            .listener(
                ListenerSpec::tcp("site", "0.0.0.0:8080").ingress(Ingress::Proxy(
                    ProxySource::forwarded_for(TrustedProxies::loopback()),
                )),
            )
            .build()
            .unwrap_err();
        assert!(errors.has(RuleId::BadName));
        assert!(errors.has(RuleId::PublicBind));
    }

    #[test]
    fn test_build_creates_profile_zero() {
        let built = Server::builder()
            .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
            .build()
            .unwrap();
        assert_eq!(built.profiles().len(), 1);
        assert!(built.warnings().is_empty());
    }

    #[test]
    fn test_hook_setters_change_types() {
        let built = Server::builder()
            .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
            .admit(crate::InFlightCap::new().per_worker(8))
            .dispatch(crate::Inline)
            .checkpoint(crate::NoCheckpoint)
            .observer(crate::NoObserver)
            .control(Arc::new(crate::SimpleControl::new()))
            .profile(Profile::new(ProfileId(0)).critical(true))
            .build()
            .unwrap();
        assert!(built.warnings().is_empty());
    }

    /// D-108: on the reactor with no cap asked for, both caps fit the
    /// descriptor limit, and net-io accepts the hard cap against it.
    #[test]
    fn test_reactor_default_caps_fit_the_descriptor_limit() {
        let limits = Limits::new();
        let reactor = Workers::reactor(8);
        assert_eq!(
            connection_caps(&limits, &reactor, None, 0),
            (8_750, 10_000, 8)
        );
        assert_eq!(
            connection_caps(&limits, &reactor, Some(1 << 20), 0),
            (8_750, 10_000, 8)
        );
        // A stock macOS: 256 descriptors, less 2 per worker and 64 spare.
        for (have, want) in [(256, (154, 176)), (1_024, (826, 944)), (50, (12, 16))] {
            let (soft, hard, _) = connection_caps(&limits, &reactor, Some(have), 0);
            assert_eq!((soft, hard), want, "{have} descriptors");
            assert!(soft < hard, "the busy refusal comes before net-io's");
            if have >= 256 {
                let net = net_io::Limits::builder()
                    .max_connections(hard)
                    .build()
                    .unwrap();
                assert!(net.validate(8, Some(have)).is_ok(), "{have} descriptors");
            }
        }
    }

    /// Dialed connections come out of the reactor's default room, and
    /// net-io accepts the caps with `max_dialed` counted; one that leaves
    /// clients fewer than 16 descriptors is refused with every number.
    #[test]
    fn test_max_dialed_comes_out_of_the_default_room() {
        let limits = Limits::new();
        let reactor = Workers::reactor(8);
        let (_, hard, _) = connection_caps(&limits, &reactor, Some(256), 0);
        let (soft, dialed_hard, _) = connection_caps(&limits, &reactor, Some(256), 64);
        assert_eq!(dialed_hard, hard - 64);
        assert!(soft < dialed_hard);
        let net = net_io::Limits::builder()
            .max_connections(dialed_hard)
            .max_dialed(64)
            .build()
            .unwrap();
        assert!(net.validate(8, Some(256)).is_ok());
        // Nothing changes without a descriptor limit, or without dials.
        assert_eq!(
            connection_caps(&limits, &reactor, None, 64),
            connection_caps(&limits, &reactor, None, 0)
        );
        assert!(check_dial_room(&limits, &reactor, Some(256), 0).is_ok());
        assert!(check_dial_room(&limits, &reactor, Some(256), 160).is_ok());
        // 256 less 80 spare less 250 dialed: no room for clients.
        match check_dial_room(&limits, &reactor, Some(256), 250) {
            Err(ServeError::DialRoom {
                descriptors: 256,
                max_dialed: 250,
                room: 0,
            }) => {}
            other => panic!("{other:?}"),
        }
        let text = check_dial_room(&limits, &reactor, Some(256), 250)
            .unwrap_err()
            .to_string();
        assert!(text.contains("250") && text.contains("256"), "{text}");
        // An explicit cap and the blocking pool are net-io's to check.
        let asked = Limits::new().max_connections(100);
        assert!(check_dial_room(&asked, &reactor, Some(256), 250).is_ok());
        assert!(check_dial_room(&limits, &Workers::blocking(8), Some(256), 250).is_ok());
    }

    /// An explicit cap, and the blocking pool, do not move with the limit:
    /// an explicit cap the descriptors cannot hold is refused at start.
    #[test]
    fn test_explicit_and_blocking_caps_ignore_the_descriptor_limit() {
        let asked = Limits::new().max_connections(500);
        let reactor = Workers::reactor(8);
        assert_eq!(
            connection_caps(&asked, &reactor, Some(256), 0),
            connection_caps(&asked, &reactor, None, 0)
        );
        assert_eq!(connection_caps(&asked, &reactor, None, 0).1, 562);
        let pool = Workers::blocking(256);
        assert_eq!(
            connection_caps(&Limits::new(), &pool, Some(256), 0),
            connection_caps(&Limits::new(), &pool, None, 0)
        );
    }

    /// The blocking pool keeps a quarter of its threads for refusals, so a
    /// full soft cap stays under the pressure close (D-157).
    #[test]
    fn test_blocking_soft_cap_is_three_quarters_of_the_pool() {
        let none = Limits::new();
        assert_eq!(
            connection_caps(&none, &Workers::blocking(256), None, 0),
            (192, 256, 256)
        );
        assert_eq!(
            connection_caps(&none, &Workers::blocking(32), None, 0),
            (24, 40, 40)
        );
        let asked = Limits::new().max_connections(1_000);
        assert_eq!(
            connection_caps(&asked, &Workers::blocking(256), None, 0),
            (1_000, 1_334, 1_334)
        );
        // An explicit headroom is kept, as before.
        let explicit = Limits::new().hard_cap_headroom(32);
        assert_eq!(
            connection_caps(&explicit, &Workers::blocking(256), None, 0),
            (224, 256, 256)
        );
        for (soft, _, threads) in [
            connection_caps(&none, &Workers::blocking(256), None, 0),
            connection_caps(&none, &Workers::blocking(1_000), None, 0),
            connection_caps(&asked, &Workers::blocking(16), None, 0),
        ] {
            assert!(
                f64::from(soft) / f64::from(threads) <= 0.75,
                "{soft} of {threads} threads"
            );
        }
    }
}
