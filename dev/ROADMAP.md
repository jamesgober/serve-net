# serve-net - Roadmap

> Path from scaffold to a stable 1.0. Hard parts are front-loaded; each phase has hard exit criteria.
> Design and decisions: [`PLAN.md`](./PLAN.md). The public API, item by item with the version that ships it: [`../docs/API.md`](../docs/API.md).
>
> **Anti-deferral rule:** no listed hard task moves to a later phase unless this file records the move and the reason.
>
> **After every version:** the release routine (section "Release routine" below), then the next version starts.

## Upstream versions each serve-net version needs

A serve-net version is published only when every first-party crate it depends on is on crates.io at the version it needs. serve-net never uses a `path` dependency to get around a wait: a version that is built but blocked is finished, recorded here, and released the day its dependency is published.

| serve-net | Needs |
|---|---|
| 0.2 | net-io 0.2 design lock (published 2026-10-23); http-net 0.6 (published) |
| 0.3 | **net-io 0.3 published** (TCP, the blocking driver, sessions, completer, control line, events); http-net 0.6 |
| 0.4 | net-io 0.4 (PROXY, Unix sockets, the TLS seam with ALPN, inherited and handed-off listeners, descriptor 0); fcgi-net 0.3; ws-net 0.2; tls-net for direct TLS; net-io runtime listener add and remove for reload |
| 0.5 | net-io 0.5 (the reactor, Windows AF_UNIX): published 2026-11-02 |
| 0.6 | http-net 0.6 or later (reply reuse: done); ws-net 0.2 (published); fcgi-net and tls-net for the items moved from 0.5 (D-078) |
| 0.7 to 1.0 | net-io 0.7 or later (its hardening), so serve-net's soak runs on hardened transport |
| 0.11 | net-io 0.8 (`on_drain`, workers of a listener's own, the drain grace); ws-net 0.10; for TLS, tls-net 0.11.1 (the first that accepts net-io 0.8; every earlier tls-net takes `<0.8`) |

## Reconciliation with the 0.1 roadmap (recorded 2026-10-23)

| 0.1 roadmap | Now | Change and reason |
|---|---|---|
| 0.2 design lock with pipeline slots and a core contract | 0.2 design lock | the fixed security pipeline and the service core are no longer serve-net's (D-006); the lock is reconciled with net-io's 0.2 lock instead (D-007 to D-035) |
| 0.3 thin slice behind Apache with door, egress, and every pipeline slot | 0.3 core | the gate and the pipeline are the owner's; 0.3 serves a browser on localhost on Windows and Linux, behind a proxy with forwarded headers |
| 0.4 every ingress mode including CGI | 0.4 extended | CGI dropped (D-006); PROXY, Unix, FastCGI, TLS, WebSocket, hand-off, systemd, reload |
| 0.5 scale | 0.5 feature complete | adds every remaining P0 to P2 item |
| (none) | 0.6 optimisation | new, required by the portfolio standard |
| 0.9 hardening | 0.7 hardening | moved earlier, where the standard places it; 0.9 becomes beta |
| (none) | 0.8 alpha, 0.9 beta | new |

No hard task moved later.

---

## v0.1.0 - Scaffold (DONE, 2026-10-13)
- [x] Manifest, README, CHANGELOG, REPS, dual license, CI, deny, clippy, rustfmt, DIRECTIVES, ROADMAP, PLAN.

## v0.2.0 - Design lock (DONE, 2026-10-29)
Exit: James approves `docs/API.md`; every open decision answered or carried with a reason; CI green.
- [x] `docs/API.md`: every public item with signature, behaviour, errors, cost, grade, tier, version, examples.
- [x] `dev/PLAN.md` rewritten: role (D-006), the division of work with net-io (8.2), requirements FR-1 to FR-69 and NFR-1 to NFR-24, threats T-1 to T-40, validation rules, enterprise and distributed (section 6), decisions D-006 to D-035.
- [x] Stale text removed: CGI and the fixed security pipeline out of `Cargo.toml`, `README.md`, `src/lib.rs`, `dev/PLAN.md`, `dev/DIRECTIVES.md`, this file.
- [x] Engine and family traits checked against http-net's `ServerConn`, ws-net's `Connection`, fcgi-net's planned responder, and several requests per connection (HTTP/2, multiplexed FastCGI).
- [x] Hook names agreed with net-io's 0.2 API (`ControlLine`, `Gate`, `EventSink`, `Lane`, `TrustedProxies`, `ListenerHandle`, `Completer`).
- [x] Upstream requests written (PLAN section 12): `TrustedProxies` in net-io 0.3; a per-connection idle override; runtime listener add and remove; per-listener PROXY trust; the raw monotonic clock. http-net reply reuse (OD-3) found already done in 0.5 and 0.6.
- [ ] James approves `docs/API.md` (PLAN O-4).
- [ ] Release routine: 0.2.0 tagged, released, published to claim the name (PLAN O-5).

## v0.3.0 - Core (DONE, 2026-10-29)
Exit: a browser and curl get a page from `serve_net::http("127.0.0.1:8080", ...)` on Windows and WSL Ubuntu; malformed requests are refused; a drain with a slow request in flight works; every state of the connection state machine is covered by the simulated-connection suite; CI green on three OSes.

**Released 2026-10-29.** net-io 0.3.0 reached crates.io on 2026-10-26. The parts that did not need net-io's code were built first on branch `feature/0.3-core`; the wire-up followed on `feature/0.3-net-io` (PR #2), written against net-io's 0.3 code before it was published and then built against the published crate. 0.2.0 was released first (PR #1), the same day.

| Area | Items (`docs/API.md`) | Needs net-io code |
|---|---|---|
| Tier 1 | `http`, `http_behind_proxy`, `handler`, `VERSION` | yes (start) |
| Building | `Server`, `ServerBuilder` (configuration and hooks), `build`, `Built`, `ConfigWarning` | no |
| Running | `bind`, `bind_family`, `Bound`, `open`, `serve`, `Running`, `close_door`, `drain`, `wait`, `DrainHandle`, `DrainReport`, `ListenerInfo`, `health`, `stats` | yes |
| Listeners | `ListenerSpec::tcp` and options, `ListenerSource` (`Tcp`) | no (the translation into net-io's specs: yes) |
| Ingress | `Ingress::Direct`, `Ingress::Proxy` with forwarded headers, `ProxySource`, `ForwardedSource`, `MissingHeader`, `UnknownClient` | no (the trust list type: net-io's `TrustedProxies`, requested for 0.3) |
| Normalization | `ClientInfo`, `Scheme`, `IngressKind`, the trusted walk | no |
| Requests | `Envelope`, `RequestSeq`, `HttpService`, `HttpHead`, `Fields`, `HeadAction`, `BodyPolicy` (`Buffer`, `Discard`), `HttpRequest`, `HttpBody`, `HttpReply`, `Outcome`, `Finished`, `RequestEnd`, `WorkClass`, `DetachedHead` | no |
| Deferral | `ReplyToken`, `CompleteError` | the completer: yes |
| Profiles | `Profile`, `ProfileId`, `Budget`, `ProfileTable`, `EngineChoice` (`Http1`, `Custom`) | no |
| Limits | `Limits`, `KeepAlive`, `Workers` (blocking, auto) | no (mapping onto net-io limits: yes) |
| Hooks | `Hooks`, `HookSet`, `DefaultHooks`, `Admit`, `InFlightCap`, `Dispatch`, `Inline`, `Checkpoint`, `NoCheckpoint`, `Observer`, `NoObserver` | no |
| Errors | `ServeError`, `ConfigErrors`, `ConfigError`, `RuleId`, `Subject`, `EndReason` | `ServeError::Bind` carries net-io's error |
| Engines | `Engine`, `EngineEvent`, `EngineProgress`, `EngineError`, `Refusal`, `RefusalKind`, `OutBuf`, `Family`, `HttpFamily`, `Reply`, `Service`, `NoCustom`, `engine::Http1` | no |
| Connection | the state machine (events in, actions out), deadlines, body buffering, pipelining, refusals | no |
| Session | the net-io `Session` and `SessionFactory` over the state machine; soft caps; the merged control line | yes |
| Snapshots | `Snapshot`, `SnapshotReader` | no |
| Testing | `testing::respond`, `TestRequest`, `TestReply` | no |

Tests: threats T-1 to T-9, T-11 to T-17, T-22 to T-24, T-26, T-28, T-29, T-32 to T-36, T-40; invariants 1 to 10 of PLAN section 11; the simulated-connection suite; validation rules; fuzz targets `forwarded_xff`, `forwarded_rfc7239`, `forwarded_proto_host`, `conn_sim`, `config` in CI smoke mode; loom models for `Snapshot`, the deferred-reply slot, the soft-cap counters, and drain; the counting-allocator test; benchmarks for the walk, the checkpoint, `InFlightCap`, `Snapshot`, and the null-engine loop.

net-io answered every request (2026-10-23, net-io D-081): `TrustedProxies` and `SessionContext::set_idle_timeout` ship in net-io 0.3.0; listener add and remove, per-listener PROXY trust, and the raw monotonic clock in 0.4.0. Keep-alive under pressure is now as specified (D-043).

**Progress (branch `feature/0.3-core`, 2026-10-23).** Built and tested without net-io: the forwarded-header parser and trusted walk; `ClientInfo`, `Scheme`, `IngressKind`; `Limits`, `KeepAlive`, `Profile`, `Budget`, `ProfileTable`, `EngineChoice`, `Workers`, `ListenerSpec`, `Ingress`, `ProxySource`; every validation rule that applies to 0.3; `Server::builder()` to `build()` with every hook setter; `Envelope`; the engine and family traits, `OutBuf`, refusals; `engine::Http1` over http-net 0.6; the HTTP family (`HttpService`, `HttpHead`, `HttpRequest`, `HttpReply`, `handler`); deferred replies (`Reply`, `ReplyToken`, `CompleteError`); `InFlightCap`, `Inline`, `Checkpoint`, `Observer`; `Snapshot`; the connection state machine with its simulated-connection suite (T-1, T-2, T-5, T-7, T-8, T-9, T-22, T-23, T-24, T-26, T-28, T-36; invariants 1, 4, 7); `testing` with `TestConnection`. Also done: the counting-allocator tests (zero allocations per request in steady state: GET, 4 KiB POST, pipelined batches, refusals; NFR-2, P-14); property tests for the walk and the machine (invariants 1 and 6 under arbitrary splits and output budgets); fuzz targets `forwarded_xff`, `forwarded_rfc7239`, `conn_sim`, `config` (clean after 60 s each, and a CI smoke job); loom models for `Snapshot`, the deferred-reply slot (complete against cancel, drop), and the shared in-flight counter, with a CI job; criterion benchmarks for the request path, the walk, the snapshot reader, and the control check. Measured on a shared development machine (only for comparing builds): keep-alive GET about 0.9 µs through engine and machine, the 3-entry walk about 165 ns (target 100 ns [est.], met or explained at 0.6), snapshot read and control check about 1 ns. Local gate green on Windows and WSL, stable and 1.85.

**Wire-up items.** On branch `feature/0.3-net-io` (stacked on `feature/0.3-core`). Written against net-io's 0.3 code before it reached crates.io with a command-line `[patch]` (never a path dependency in the repository); since 2026-10-26 it builds against the published net-io 0.3.0.
- [x] `net-io = "0.3"` in `Cargo.toml`; `src/net.rs` is `pub use net_io::{..}` (D-037); the `allow(dead_code)` notes that named net-io are gone. The crate-level `cfg_attr(not(feature = "http1"), allow(dead_code))` stays for another reason: without the HTTP family the forwarded walk has no reader.
- [x] `conn/session.rs`: net-io `Session` and `SessionFactory` over `Conn` (maps `Step`, `Phase`, `Timeout`, `set_idle_timeout`); soft caps (global, listener, profile) taken in `SessionFactory::open` and given back on drop; one `Completer` waker per worker; queued output flushed before `Read` or `Park` (D-045).
- [x] The merged control line (D-032) with `wake_all` after a drain request; `soft cap + headroom` workers on the blocking driver (D-043, D-044); the per-source cap behind a front end (D-046).
- [x] `Built::bind`, `bind_family`, `Bound` (`local_addrs`, `open`), `ServerBuilder::serve`, `Running` (`local_addr`, `local_addrs`, `close_door`, `drain`, `drain_handle`, `wait`, `server_handle`, abortive `Drop`), `DrainHandle`, `DrainReport`; `ServeError::Bind` naming the listener, `ServeError::Start`.
- [x] Tier 1 `http`.
- [x] Loopback tests (`tests/loopback.rs`): routes and keep-alive, pipelining, sequential connections, drain through `DrainHandle` closing an idle keep-alive connection, a bind conflict naming the listener, 24 connections from one peer behind a proxy.
- [x] A browser-style check: a local demo (not in the repository) served a page, `/health`, and a 404 on 127.0.0.1 with keep-alive, about 17,000 requests per second on one connection and 190,000 on 15 (p99 0.37 ms), and stopped cleanly on Ctrl+C.
- [x] Gate denials: every reply is marked as a response start, and a denial before its first byte is answered with the engine's refusal for the gate's code (D-050); gate and event-sink hooks (`gate`, `events`) passed to net-io, the event sink behind serve-net's health tap; `EndReason::Transport(CloseReason)`.
- [x] `Running::stats` and `Stats` (per-worker request counters plus net-io's, D-048), `health` (D-049), `listeners` and `Bound::listeners` (`ListenerInfo`, `ListenerState`); `DrainReport::requests_finished` and `refused_while_draining`; replies in flight during a drain carry the close signal (D-047).
- [x] Tier 1 `http_behind_proxy`; the `hello` and `behind_proxy` examples.
- [x] Loopback tests on Windows, Linux, and macOS in CI: Tier 1 behind a proxy, stats, health and listener state, a malformed request refused and counted, a gate denial on the second reply of a keep-alive connection, net-io's events and end reasons, a drain with a slow request in flight, and the leak test (rounds at the soft cap: every round fully served, the one over the cap answered 503, no connection left open).
- [x] `InFlightCap` benchmarks through the request path: per-worker shares about 4 ns over no cap, the shared counter about 14 ns (keep-alive GET about 330 ns on a shared machine; numbers for comparing builds only).

## v0.4.0 - Extended (DONE, 2026-11-02)
Exit: the ingress cases run for direct, PROXY v1 and v2, forwarded headers, and Unix sockets; the restart test passes with a shared socket (zero refused or reset); the interop CI job (nginx, Apache, HAProxy containers) is green.
- API: `ServerConfig`, `ServerBuilder::config`, `reload`, `ReloadSummary`, `ListenerSpec::{unix, inherited, handed_off}`, `fallback_bind`, `unix_mode`, `UnixMode`, `Ingress::{DirectTls, Unix}`, `ProxySource::proxy_protocol`, `UnixPeerTrust`, `ServerBuilder::{tls, notify}`, `Notify`, `NoNotify`, `SystemdNotify`, `Finished::head_reads`, `ClientInfo::peer_credentials`, `ServeError::{Inherited, HandOff, Reload, ReloadBind}`; and what 0.3.0 missed: `transport_limits`, `clock`, `listen_options`, `detach_head`, `DetachedHead`, the observer's lifecycle events (D-061, D-065).
- Threat tests T-10, T-18, T-20, T-30, T-31, T-38, T-39.
- `docs/DEPLOYMENT.md`: Apache, nginx, HAProxy, Unix sockets, systemd, reload, the restart model.
- Moved to 0.5.0 (D-066, a hard reason: the crates do not exist yet): FastCGI, WebSocket upgrades, `Http1OrH2ByAlpn`, threat tests T-19 and T-21, the `fastcgi_mapping` fuzz target, a TLS test with a real engine, a `Type=notify-reload` run under real systemd.

## v0.5.0 - Reactor (DONE, 2026-11-03)
Exit: on net-io's reactor, 10,000 idle keep-alive connections with bounded memory on Linux, macOS, and Windows; deferred replies through an `Offload` pool; every P0, P1, and P2 item of `docs/API.md` implemented and documented; `docs/PLATFORM-NOTES.md` written.

Released as "Reactor", not "Feature complete": the items over other crates moved to 0.6.0 (D-078). The rest of the exit is met.
- [x] net-io 0.5's reactor (D-075): `Workers::reactor`, and `Workers::auto()` picks it; `max_deferred_per_worker` reaches its completion queue. CI runs the whole suite on both drivers.
- [x] 10,000 idle keep-alive connections in CI on Linux, macOS, and Windows: 76 to 90 MiB, every connection answering afterwards (`tests/idle.rs`). Bounded, at about 9 KB each against NFR-3's 4 KiB, due at 0.6 (D-076).
- [x] API done: `Budget::dedicated_workers` (blocking driver, D-074), `BodyPolicy::Stream`, `HttpBody::Chunk`, `HttpReply::stream`, `ReplyStream`, `Outcome::More` (D-073), `catch_service_panics`, `InFlightCap::reserve` (D-069), `Offload`, `OffloadPool`, `OffloadJob` (D-071), `WatchdogPinger` (D-068).
- [x] Threat tests T-25, T-27, T-37.
- [x] `docs/PLATFORM-NOTES.md`.
- Moved to 0.6.0 (D-078): WebSocket upgrades, FastCGI, `Http1OrH2ByAlpn` with an end-to-end TLS test, a `Type=notify-reload` run under real systemd.
- Carried, each in the register below: the drain workaround of D-072 until net-io fixes the accept race; `dedicated_workers` on the reactor is a connection seat, not a worker set of its own, because net-io 0.5 has none.
- Open on Windows, named in the release notes: T-30. `tests/restart.rs` passes on a 24-core machine and fails on CI's small runners with connection resets and connects that time out, in net-io 0.5's in-process hand-off of one socket to two servers. Reported to net-io; the test stays Unix only until it passes there. Closed in 0.7.0 (D-100).

## v0.6.0 - Upgrades (DONE, 2026-11-04)
Exit: NFR-1, NFR-2, NFR-3, NFR-5 met, or each gap recorded in `docs/PERFORMANCE.md` with its cause and the plan to close it before 1.0 (a missed 20% target blocks 1.0); `docs/PERFORMANCE.md` published; every item moved from 0.5 done, or recorded here as waiting for a crate that is not on crates.io.
- [x] WebSocket upgrades over ws-net 0.2 (D-079): `HeadAction::Upgrade`, `UpgradeTarget`, `UpgradedConn`, `HttpService::upgraded`, `WebSocketTarget`, `WebSocketService`, `WebSocketConn`, `WsMessage`, `WsSendError`, `Family::upgrade`, `RequestEnd::Upgraded`, feature `ws`; T-21 (`tests/websocket.rs`, on both drivers).
- [x] A `Type=notify-reload` unit reloading under load under real systemd, in CI on Linux: `examples/systemd.rs` as a transient unit with `WatchdogSec=2`, ten reloads under 2,000 requests, every answer 200, a clean stop (`.github/systemd/run.sh`). Every external call in the script and every CI job has a time limit (D-080).
- [x] `docs/PERFORMANCE.md` with the method, the hardware, and every target's status (D-081). NFR-1: 172 ns against 150 ns, down from about 220 ns; NFR-2 met; NFR-3 waits on net-io (D-076); NFR-11 met (0.32 ns).
- [x] Idea I-3 measured and decided: the copy is 1.7 ns per head and about 6.5 ns per KiB, not worth an http-net API for heads (D-081).
- Benchmarks against hyper with hyper-util, actix-web, may-minihttp, nginx, h2o, and Pingora (restart and idle memory only), the overload targets P-6 and P-7, P-12, and idea I-6: waiting for reference hardware (a load generator on a separate machine, PLAN section 10.2), a hard reason: a shared development machine measures its own load generator.
- Released as "Upgrades" with the items over other crates moved to 0.7.0 (D-082): FastCGI and TLS with ALPN wait for fcgi-net and tls-net, which are not on crates.io; the idle trim and WebSocket push wait for net-io 0.6.0, which carries the fixes. The competitor benchmarks (NFR-5) are a 1.0 blocker in `docs/STABILITY-1.0.md`.
- Settled during the release: a local run of the systemd job that looked stuck for over 280 s. A stale failed unit left the user manager `degraded`, the script fell back to `sudo`, and sudo's password prompt under `timeout` stopped the job with `SIGTTIN`. Fixed in the script and with a time limit on every CI job (D-080); CI was not affected.

## v0.7.0 - Hardening (DONE, 2026-11-07)
Exit: zero open findings; the 24 h soak clean (NFR-18); `docs/SECURITY.md` written; every item moved from 0.6 done, or recorded here as waiting for a crate that is not on crates.io.
- FastCGI moves to 0.8.0 (D-097): fcgi-net is not on crates.io, a hard reason.
- [x] Moved from 0.6 (D-082): an end-to-end TLS test (tls-net 0.5 on ring, `tests/tls_net.rs`) and `EngineChoice::Http1OrH2ByAlpn`, with every profile's ALPN result checked at open (D-085).
- [x] Moved from 0.6 (D-082): the idle trim (D-087), on net-io 0.6.1: 4,049 bytes per idle connection, NFR-3 met.
- [x] Moved from 0.6 (D-082): WebSocket push from another thread through a bounded queue (`WsSender`), and a 1001 Close at drain start (D-092).
- [x] 0.6.2 (D-084): T-17 fixed (an untrusted peer could set the authority `call` saw with `trust_host` on), found by the new `forwarded_proto_host` fuzz target; attack tests for T-3, T-6, T-8, T-13, T-17, T-29, T-34, T-35 in `tests/threats.rs`.
- [x] Attack tests for T-15 (a dual-stack listener reports and caps `::ffff:127.0.0.1` as `127.0.0.1`; IPv6 listeners are v6-only unless asked) and T-18 (the default socket mode is `0o660`).
- [x] Attack tests for T-32 (descriptor exhaustion: no accept spin, serving resumes; Linux, under `ulimit -n 128`), T-33 (64 connections of 256 KiB replies, the heap flat across rounds), T-40 (one deadline per connection, a fixed number of sets per request). Every threat now has an attack test except T-19, which waits for FastCGI. `RuleId::FastCgiTrust` lands with FastCGI; `RuleId::ForwardedOnDirect` cannot occur because `Ingress::Direct` carries no forwarded source, so it is documented as such or removed at the 0.9 API review.
- [x] NFR-5 tooling (D-086): `compare/` against hyper, pinned on the development host and on a hosted runner; first hosted numbers in `docs/PERFORMANCE.md` (about 5% behind hyper, against 20% ahead). The pinned run waits for a quiet window.
- [x] The 24 h soak (`compare soak`, D-086) on net-io 0.6.2 (D-099): clean (D-101). 24.0 h, 183,854,328 requests, 0 unexpected, 0 transient; RSS 18,700 KiB at the 10-minute baseline, worst 20,736 KiB; descriptors 143 at the baseline, worst 148. The run on net-io 0.6.1 as well: 134,516,832 requests, 0 transient, RSS 15,584 KiB at the baseline falling to about 8.7 MiB.
- [x] Loom models complete (D-096): two concurrent drains, a drain against an upgraded connection closing (which found a race, fixed), a sender against the close, with the snapshot, deferral slot, and in-flight cap.
- [x] Kill-at-every-step restart testing (idea I-9, D-095): four kill points under load; nothing refused, nothing begun after the kill lost.
- [x] The leak test (NFR-19, D-093): 100,000 connections opened and closed, the heap flat (0 bytes over the second half at 40,000).
- [x] The adversarial review (0.7): seven findings, each fixed with a test that fails without it. Three affected released versions and shipped in 0.6.3 (D-088, GHSA-jcp7-qqq6-xw24); V-24 and the `AnyLocalPeer` warning (D-089); a reload's limit for streamed bodies (D-090); a time bound per WebSocket message (D-091).
- [x] `docs/SECURITY.md` (the security model, defaults, a deployment checklist, what is not defended, testing, advisories) and a root `SECURITY.md` (reporting and supported versions).
- [x] Every fuzz target running with an out-of-repo corpus (CI's fuzz smoke, `RUNNER_TEMP`); every threat with its attack test except T-19, which waits for FastCGI; loom models complete; the leak test; kill-at-every-step restart testing (idea I-9); an adversarial review with every finding fixed test-first.
- 0.7.1 (D-102): the busy refusal at the soft cap closed without the linger and drew a reset (Windows: an aborted connection instead of the 503); found by main CI after 0.7.0, fixed with a test that fails without it.

## v0.8.0 - Trust (DONE, 2026-11-11)
Exit: every finding of the independent review of 0.7.1 fixed with a test that fails without it (D-111); the dependency moves the fixes need (ws-net 0.9); `docs/ARCHITECTURE.md` draft. The alpha items that wait on others moved to 0.9.0 (D-112): the WebSocket fix needs ws-net 0.9, whose types are serve-net's API, so it cannot ship as a 0.7 patch, and none of those items has a date.
- [x] T-42 (D-111): a request whose `Host` differs from the TLS server name is answered 421 before `head` (`ListenerSpec::allow_sni_mismatch`); the handshake's facts reach the service (`Envelope::tls`, `HeadContext::tls`).
- [x] Panics outside `call` (D-111): admission released through a guard; `head`, `done`, `upgraded` caught under `catch_service_panics`; `done` follows a panicking `head`; a panicking WebSocket handler still gets `closed`, its senders close, and it leaves the drain registry; the in-call mark cleared on unwind.
- [x] A reload that changes the transport limits net-io fixed for a kept listener is refused (`ReloadListener`) instead of reported as applied (D-111).
- [x] A reply body is sent from the reply data, never copied into the connection's buffer (`Family::reply_body`, D-111).
- [x] `max_deferred_per_worker` caps parked requests (T-26); `Discard` counts body bytes only; `PublicBind` checks passed-in sockets; wiping covers grown buffers, unsent deferred replies, and offload copies; each worker reads the tables through its own cache at accept; `Running::drain` is bounded (`DrainReport::stuck`); the docs claim nothing the code does not do (D-111).
- [x] `docs/ARCHITECTURE.md` draft: the layers, threads, one request's path through the machine, states, families, shared state, memory, reload, and drain, as the code stands.
- [x] A custom-family prototype for a database wire protocol (D-110): a key-value line protocol through `bind_family` from the public API alone; it found and fixed two gaps (`RuleId::EngineFamily`, `Profile::wipes_buffers`).
- [x] ws-net 0.8, then 0.9 (D-104, D-107), and tls-net 0.6; ws-net's buffers wiped under a wiping profile.
- [x] net-io 0.7.1 and tls-net 0.9 (D-108); `descriptor_limit()` places the reactor's default soft cap under the hard cap, so a low `RLIMIT_NOFILE` meets the 503, not resets (D-075 closed).
- [x] WebSocket upgrades same-origin by default (D-103, T-41): `WebSocketTarget::origins`, `RefusalKind::CrossOrigin`, `Family::upgrade_allowed`.
- [x] A gate denial of the 101 is answered with its status; the switch waits for the 101 to leave (D-105).

## v0.8.x - Patches
- [x] 0.8.1 (2026-11-12): net-io 0.7.2, its security release (D-113). No serve-net 0.7.x patch for net-io 0.6.3: serve-net 0.7's `net-io = "0.6.2"` already takes it with `cargo update`.
- [x] 0.8.2 (2026-11-18): read-only accessors on `HttpParts` so a reply can be read back (D-114).
- [x] 0.8.3 (2026-11-19): `WsSender` pushes no longer wait for the next ping while the client sends; a WebSocket's input left by a full output budget is read once the output drains (D-115). `tests/ws_push.rs` covers ws and wss on both drivers.
- [x] 0.8.4 (2026-11-19): a connection that never sends a byte closes on the head deadline, not as a slow peer; the inbound rate starts with the first byte (D-116). `tests/preconnect.rs` covers it.
- [x] ws-net 0.10 (it fixes a frame-header reservation bug in 0.9): in 0.11.0, since ws-net is re-exported (D-127).

## v0.9.0 - HTTP/2 (DONE, 2026-11-20)
A minor version because http-net 0.10 changes what serve-net re-exports; the beta moves to 0.10.0 (D-123).
- [x] HTTP/2 over h2-net 0.3.1 (feature `h2`): ALPN `h2`, and cleartext with prior knowledge behind a trusted proxy (D-120, D-121). The HTTP/2 section below has what is left.
- [x] `WsSender::close`: a WebSocket closed from any thread with the close handshake (D-122).
- [x] A request's state in an exchange record (D-119); http-net 0.10 (D-118).

## v0.10.0 - Streams
Sized streamed replies and streamed replies over HTTP/2, which web-net's `Body::from_reader` needs for downloads; the beta moves to 0.11.0 (D-125).
- [x] `stream_sized(len)`: `content-length` framing, each part checked against the length before it is written, a failure reported and the connection never reused (HTTP/1.1) or the stream reset (HTTP/2); `HEAD` gets the head only (D-124). `tests/stream_sized.rs`.
- [x] Streamed replies over HTTP/2, paced by the flow-control windows; a stream whose window stays shut past `write_stall` is reset (D-124). `tests/h2_stream.rs`.
- [x] 64 streams of 100 MB at once hold flat memory over HTTP/1.1 and HTTP/2 (`tests/stream_memory.rs`, ignored; run optimized).

## v0.10.x - Patches
- [x] 0.10.1 (2026-12-03): a deadline set while output is queued waits until the output is sent, so the idle trim, the next request's deadline, a WebSocket ping, or an HTTP/2 stream deadline no longer resets a connection whose client is slow to read the last of a reply; a reply that runs out of `reply_timeout` before its first byte is a 503 with `retry-after: 1` (D-126). `tests/deadlines.rs`.

## v0.11.0 - Drains (DONE, 2026-12-07)
net-io 0.8 and ws-net 0.10, both re-exported, so a minor version; the beta moves to 0.12.0 (D-127).
- [x] net-io 0.8 (D-127): `Session::on_drain` gives a WebSocket between messages its close handshake and an idle HTTP/2 connection a GOAWAY; the drain grace for a connection with nothing sent yet (`first_request_grace`, net-io's default); `ListenerSpec::workers`; the linger after a reply sent while idle (D-102's `set_phase(Sending)` kept, harmless). `DrainReport::stuck` reads net-io's count of threads left behind. `tests/drain.rs`, `tests/websocket.rs`, `tests/reload.rs`.
- [x] ws-net 0.10.
- [x] A WebSocket member that pauses reading past the next ping is not cut (the 0.10.1 fix, now tested: `tests/deadlines.rs`).
- [x] tls-net 0.11.1 (2026-12-04), the first that accepts net-io 0.8: serve-net's TLS and ALPN tests, and any program that pairs serve-net with tls-net, need both on one net-io.
- [x] The 24 h soak (`compare soak`) on net-io 0.8 (D-108), since 0.8 changes the drain and the linger: on GitHub Actions as a chain of runs of 330 minutes (`.github/workflows/soak.yml`), one long job at a time, so it does not share a machine with other work. 0.11.0 is tagged and published once it is clean. `tests/restart.rs` and the soft-cap loopback test run in every gate.

## v0.11.x - Patches
- [x] 0.11.1 (2026-12-07): a full soft cap sheds the oldest connection that has not sent a full request head and is past `Limits::silent_grace` (1 s by default) instead of refusing the new one; counted in `Stats::shed` and `Stats::shed_silent`, ended as `EndReason::ShedSilent` (D-131). `tests/loopback.rs`, `tests/websocket.rs`. T-32's test kept connections that filled the default cap; it keeps a quarter now, and a seat comes back before the connection's end is reported (D-130).
- [x] 0.11.2 (2026-12-07): a streamed request body (`BodyPolicy::Stream`) over HTTP/2, which answered 501: the same calls as over HTTP/1.1, one per read's worth of DATA and one empty last piece; the window held until the service has the bytes; an early answer resets the stream with `NO_ERROR` (D-132). `tests/h2_upload.rs`. An HTTP/2 buffered body is wiped when it grows.
- [x] 0.11.3 (2026-12-07): HTTP/2 replies in priority order (RFC 9218): urgency, then non-incremental in stream order, then incremental taking turns; a `PRIORITY_UPDATE` reorders replies in flight, and the reply's own `priority` field outranks the client's (D-133). `tests/h2_priority.rs`.
- [x] 0.11.4 (2026-12-07): WebSocket over HTTP/2 (RFC 8441) on h2-net 0.3.2: an extended `CONNECT` for `websocket` is upgraded on its stream with a `200`, and the stream carries the WebSocket with the same checks, calls, close, pings, and drain as over HTTP/1.1; another `:protocol` is a 501 (D-136). `tests/h2_websocket.rs`.
- [x] 0.11.5 (2026-12-07): a reload's new `max_in_flight` reaches `InFlightCap` (`Admit::reload`, D-141); an offload job's head copy is zeroed when dropped, and a wiping profile's reply data zeroes what it leaves when it grows (D-140).
- [x] 0.11.6 (2026-12-08): a drain starts as soon as the door is closed, without waiting for accepting to settle (D-142); the trusted forwarded walk meets P-9, 41 ns for three entries (D-144); `dedicated_workers` documented as a seat (D-144).
- [x] 0.11.7 (2026-12-09): an open WebSocket gives its buffers back after a quiet second, 8 KB to 3.8 KB, and a wiping profile zeroes a WebSocket's whole backlog block (D-145); the offload copy and hand-off measured and documented (D-146).
- [x] 0.11.10 (2026-12-10): net-io 0.8.11; a failed start gives back the sockets it was given, through `build_or_give_back`, `bind_or_give_back`, `bind_family_or_give_back`, and `StartFailed`, and every check of a passed socket runs before net-io's build (D-153).
- [x] 0.11.9 (2026-12-10): net-io 0.8.10, whose reactor TLS fixes let the two reactor wss push tests run in CI again (D-152); the soak checks live heap against NFR-18's 1% and covers streamed replies, uploads, and a reserve (D-151).
- [x] 0.11.8 (2026-12-09): net-io 0.8.9, whose Windows wakes hold no port, and the restart tests' pool of 64 again (D-150); every estimated defence cost measured (D-149).

## v0.12.0 - Request path and idle record
- [x] 0.12.0 (2026-12-10): serve-net's own work per request about 119 ns against NFR-1's 150 ns (D-154); an idle connection drops its engine, 528 bytes less per idle connection (D-155); the beta moves to 0.13.0 (D-156).

## v0.12.x - Patches
- [ ] 0.12.1: the blocking pool's default soft cap is three quarters of the pool, measured at 10x overload (D-157); `health` independent of how often it is called (D-158); no signal handling in serve-net, decided (D-159).

## v0.13.0 - Beta
Exit: a production site served for two weeks without a serve-net defect; no API change needed by the first real wrapper that is not already made; no API change across two beta releases; every document complete.
- Moved from 0.8 (D-112), with 0.8's reasons. When fcgi-net is published: FastCGI on Linux and macOS first (`fastcgi`, `FastCgiListen`, `FastCgiIngress`, `Ingress::FastCgi`, `engine::FastCgi`, `ListenerSpec::fastcgi_descriptor_zero`, T-19, the `fastcgi_mapping` fuzz target, the T-19 attack test, `mod_proxy_fcgi`, nginx `fastcgi_pass`, `mod_fcgid` descriptor 0). Windows waits for the decision on a Windows FastCGI deployment.
- Moved from 0.8 (D-112): a real application wrapper built on serve-net's hooks.
- API freeze candidate; one non-HTTP service end to end; the Windows service status adapter (outside serve-net) exercised.

## HTTP/2 (feature `h2`, D-120)

h2-net reached 0.3, so HTTP/2 comes before 1.0 as a minor version.

- [x] A request's state in an exchange record, one per request in flight (D-119).
- [x] ALPN `h2` under `Http1OrH2ByAlpn`; each stream an `HttpRequest` through the same head, hooks, admission, checkpoints, and service; deferred replies per stream; refusals per stream; deadlines, drain, and stop; h2-net's abuse budgets end the connection as `EndReason::Abuse`.
- [x] End-to-end tests over TLS on both drivers, rapid reset included.
- [x] On a published h2-net: 0.3.1, the first on crates.io (2026-11-20).
- [x] Released in 0.9.0 (2026-11-20).
- [x] A streamed reply over HTTP/2 (0.10.0, D-124).
- [x] A streamed request body over HTTP/2 (0.11.2, D-132).
- [x] Fixed in h2-net 0.3.2, which serve-net requires from 0.11.4: h2-net counted a `WINDOW_UPDATE` for a stream that just closed against its control-frame budget. RFC 9113 lets a client send one after the stream ended, and a client that gives window back for every DATA frame on many streams at once was ended with `ENHANCE_YOUR_CALM` when the streams finished (found by `tests/stream_memory.rs` before its client batched as browsers and nghttp2 do). The fix belongs in h2-net (exempt updates for recently closed streams, which it already remembers for resets); it waits for the next h2-net release because clients in use batch their updates and none has been seen to trip it.
- [x] Prior-knowledge cleartext HTTP/2 behind a trusted proxy: `EngineChoice::Http1OrH2ByPreface`, refused elsewhere by validation (D-121).
- [x] Priority signals (RFC 9218) used by the order replies are written in (0.11.3, D-133).
- [x] WebSocket over HTTP/2 (RFC 8441), on h2-net 0.3.2's extended `CONNECT` (0.11.4, D-136).

## v0.13.x - Pre-1.0 polish (before any 1.0 release candidate)
James's standing rule (2026-10-29): "make sure to go back and fix any issues / perf tune / etc before we get close to release." Nothing accepted during the 0.x series becomes final silently: each item below is fixed, measured, or written into the 1.0 readiness note for James with the reason it stays.

Exit: every item in the register below is closed or carried into `docs/STABILITY-1.0.md` (the 1.0 readiness note) with a reason and a cost; the performance pass and the security and edge-case review are recorded; no `-rc` tag before this exit.

**1. Revisit every accepted gap, deferred item, known issue, and missed target.** The register (kept current as versions land; add to it instead of accepting a gap quietly):

| Item | From | What to decide or do |
|---|---|---|
| Closed in 0.11.x (D-144): the forwarded walk measured about 165 ns for three entries against a 100 ns target [est.]; 137 ns at 0.6 (`docs/PERFORMANCE.md`) | 0.3 progress, D-040 | met: 41 ns for the walk alone over a parsed head (61 ns before), and about 85 ns as the noisy difference of two request benchmarks (about 115 ns before, in the same rounds). IPv4 entries are read from their bytes with the standard parser's exact rules, an empty field is found by the walk itself, and one line is held without the 32-slot array |
| Closed in 0.7: the two manual-clock loopback tests (`test_loopback_a_slow_body_is_answered_by_the_request_deadline`, `test_loopback_manual_clock_drives_the_head_deadline`) failed under full machine load because a wake could land before the worker waited and the test trusted one wake inside a 5 s window | 0.6.1 and 0.7 gates | both now wake again until the reply arrives, up to 30 s; 8 of 8 runs passed at 100% CPU |
| Closed in 0.8 (D-106): the two manual-clock loopback tests failed on the local Windows blocking driver under load (near 500 on 2026-11-06, and about 70 on 2026-11-08: v0.7.0 2 of 6 runs, v0.7.1 3 of 6, the 0.8 branch 3 of 6). A race in the tests: they moved the manual clock 100 ms after writing, and a connection accepted after the move took the moved time as its accept time, so its deadline lay in a future the frozen clock never reached | the 0.7.0 and 0.8 gates | the tests now wait until the server has read what they sent before moving the clock; 6 of 6 at the same load |
| Closed in 0.7 (D-100): the I-9 kill tests failed on hosted Windows CI on the blocking driver (a request begun after the kill unanswered past the client's 5 s read timeout; once a connect timeout). net-io traced it: nothing was lost, the new server's 256-thread pool took 11 s to start on a starved core while the requests waited in the backlog | the 0.7.0 CI | the test servers run a 64-thread pool on the blocking driver and the clients wait 30 s; every restart test runs on every system and driver. A connect that times out is not counted as a loss: with four clients the backlog cannot fill, so it is the host's TIME_WAIT (net-io R-44), seen once on the Windows reactor in CI; refusals and resets still fail the test. net-io adds the case as a regression test (its D-188) |
| Closed in 0.11.0 (D-127): net-io: a graceful drain on Linux could close a just-accepted connection whose first request had not arrived (the client saw EOF with no reply) | net-io, 2026-11-06 | net-io 0.8 keeps such a connection for `first_request_grace` (1 s by default); serve-net 0.11.0 runs on it. `tests/restart.rs` passes on it in both gates |
| Closed in 0.7: the restart test `test_i9_kill_before_the_new_server_starts` failed once on Linux at load 500 because it stopped its clients 300 ms after the kill, before any request begun after the kill had finished | the 0.7.0 gate on net-io 0.6.2 | the I-9 tests now run until a request begun after the kill is served, up to 30 s, then check the same guarantees |
| Closed in 0.11.x (D-151): NFR-18's "RSS growth under 1% after warm-up" is not what `compare soak` checks (it fails at 25% over the baseline), and RSS cannot answer it on a shared host: on net-io 0.6.2 the hourly mean rose from about 18.5 to 19.3 MiB (4%) while on 0.6.1 the same mix fell from 15.2 to 8.7 MiB, so the kernel's and the allocator's page handling dominate a 1% bound (D-101) | the 0.7.0 soak | the soak's server counts live heap with a counting allocator (`/heap`), and a run of two hours or more fails on 1% growth from the mean of minutes 10 to 60 to the mean of the last hour; RSS stays a coarse bound. A 2.5 h Linux run on net-io 0.8.9 grew 0.026% (16,955,658 to 16,960,048 bytes) over 109,585,242 requests |
| Closed in 0.7: the soak's 540 MB under concurrent 256 KiB replies was net-io 0.6.0's buffer-budget defect; on net-io 0.6.1 the same mix holds 15 MB | the 0.7 soak | the static-body copy into the reply buffer stays a performance item |
| Closed in 0.12.0 (D-154): serve-net's own work per keep-alive request was 172 ns against NFR-1's 150 ns | D-081 | about 119 ns, measured in one binary against 0.11.10 (191 to 207 ns): the replied-at clock read only when something reads it, the head view inline without a store-forwarding stall, `Host` read on demand, and reply fields from a list on the stack |
| NFR-5 and the overload targets are not measured | D-081 | run PLAN section 10.2 on reference hardware before 1.0; a missed 20% target blocks 1.0. NFR-6 on the blocking pool is measured (D-157); the reactor's request-level overload (P-6, T-35, the 2 us refusal) needs an open-loop generator, since the overload tool's clients are a thread each and cannot offer ten times a reactor's capacity from one machine |
| Closed in 0.11.x (D-149): every [est.] cost in `dev/PLAN.md` | PLAN section 9 and the threat table | measured by timing loops run by hand (`src/costs.rs`, the seat and `http.rs` loops) or given net-io's figures; `docs/PERFORMANCE.md` has each. Left as estimates: the overload targets (NFR-6, P-6, T-35), which wait for the load generator in the NFR-5 row, and a CGI host's process start, another program's cost |
| The connection record: 1,416 bytes for the HTTP family in 0.11 (64 in net-io's slot, 1,352 boxed, of which the engine 536), not the 300 PLAN estimated | D-149, D-155 | 0.12.0 boxes the engine apart and drops it while idle: 824 boxed, 2,616 bytes per idle connection on Linux against 3,144. Next: the exchange (504 bytes), dead while idle too, once the deferral generation, the gate tag, and the TLS facts live on the connection, so a recreated exchange can never reuse a generation (D-155) |
| Closed in 0.11.x (D-146): the engine keeps its buffer between keep-alive requests; idle memory returned only through the reactor's per-worker pools | D-041 | answered by D-087's idle trim: a connection quiet for a second gives its engine, output, body, and reply buffers back, `tests/idle.rs` holds an idle connection to 4 KiB in CI on every platform, and `tests/alloc.rs` keeps a busy one at zero allocations per request |
| Closed in 0.12.1: `test_reload_adds_and_removes_listeners` failed once in the local Windows gate ("the removed port still accepts"); 30 runs alone passed | the 0.12.1 gate, 2026-12-10 | the Linux gate ran at the same time, and WSL forwards a Linux program's loopback port to Windows: its copy of the test picks ports from the same range (20,000 plus the process id), so a Linux listener on the freed port answered the connect. The test now checks that the server accepts nothing more on the removed listener (its accepted count), which is what it means |
| Closed in 0.12.1 (D-157): with no soft cap configured, the blocking pool's soft cap was the pool minus its headroom (224 of 256) | D-044 | measured with `compare overload` at 10x: at 224 a full cap plus a few refusals passed the 90% pressure close, admitted connections were closed into the flood, and the admitted p99 was 1.7 to 10 times unloaded; the default is now three quarters of the pool (192 of 256), where it was 1.0 to 1.05 times with no resets |
| Closed in 0.11.x (D-143): the per-source connection cap behind a front end | D-046, D-053 | applied per listener since 0.4 (net-io 0.4); `test_loopback_mixed_server_keeps_per_source_cap_on_direct_listener` holds a direct listener to 16 per address while a proxied listener on the same server takes 20 from one peer, in every gate and CI run |
| Closed in 0.11.x (D-143): the machine reads the live control line because net-io's `draining()` is fixed for one callback | D-047, hello-serve feedback 6 | kept: net-io 0.8.8's `SessionContext::draining()` is still the value taken when the callback began, by design (one callback sees one state). The live line costs one acquire load per checkpoint, and without it a reply written while a drain starts goes out without `Connection: close` |
| Closed in 0.11.x (D-135): the timeout-to-close-reason table is copied from net-io (`CloseReason::for_timeout` is crate-private) | hello-serve feedback 7 | the copy stays (it is needed where a refusal is flushed before the close) and debug builds assert net-io closed a timed-out connection with the table's reason; breaking the table fails `tests/loopback.rs`. Use net-io's if it becomes public |
| Closed in 0.12.1 (D-158): `health`: stall = inside a service call without progress since the previous call; overload = more than 20% busy refusals since the previous call | D-049 | tuned: a stall needs a second in one call whatever the polling, overload weighs at least 20 arrivals and counts refusals at a full cap as arrivals; `tests/operations.rs` checks a stalled worker under load with `health` polled every 5 ms |
| Closed in 0.11.x (D-138): `DrainReport::deadline_hit` is derived from `killed > 0` | 0.3 | net-io 0.8's report has no deadline field, and its `killed` counts exactly the connections closed at the deadline, so `killed > 0` is the deadline state, not an estimate |
| Closed in 0.11.x (D-138): gate denials with a status outside 400 to 599 become 403 | D-050 | bouncer-io 0.12 denies with 401, 403, 404, 429, or 503 (`DenialCode::http_status`), all answered as given; the 403 is only for another gate's mistake. net-io's `Denial` carries only the status, so no `Retry-After` is lost |
| Closed in 0.11.x (D-135): the crate-level `allow(dead_code)` without the `http1` feature | 0.3 | removed; the forwarded walk, the HTTP-only head context fields, and their test helpers are gated on the feature |
| Closed in 0.11.x (D-135): `Running` keeps its server in an `Option` and reaches it through `unreachable!()` after `drain` or `wait` took it | 0.3 | stays, with the reason: the server is moved out by value and a drop must shut it down at once, which safe Rust allows only through `Option::take`; only `Drop` sees the empty state |
| Closed in 0.11.0 (D-128): idle memory over NFR-3's 4 KiB on Windows (4,153 bytes, D-094), and on Linux CI once net-io 0.8 grew its per-connection state (4,108). The session's state is boxed out of net-io's doubling slot vector: 3,075 bytes on Linux, 3,286 on Windows, and `tests/idle.rs` holds 4 KiB on every platform | D-076, D-094, D-128 | done |
| Closed in 0.7 (D-100): T-30 on Windows. net-io traced the lost requests to the new server refusing at its own caps (the per-source cap of 16 on the blocking driver) while it took over the old server's clients on a slow host; two servers on one socket in one process are supported | CI, 0.4 and 0.5; known issue in the 0.5.0 release notes | `tests/restart.rs` runs on every system with per-source room of 64; `docs/DEPLOYMENT.md` says to start the new server with the old one's caps or more |
| Closed in 0.11.x (D-144): `dedicated_workers` on the reactor keeps connection seats, not workers: a flood on another profile still shares the dedicated profile's worker threads | D-074, 0.5 | the seat is the guarantee for 1.0, and the docs say so: a profile is fixed by its listener at accept, so threads of its own come from serving it on a listener with `ListenerSpec::workers` (0.11.0, D-127), which a flood on other listeners cannot reach |
| Closed in 0.7 (D-092): a WebSocket service sends from any thread through `WsSender`, and a drain through `Running::drain` or `DrainHandle` closes open sockets with 1001; a drain started only on the owner's control line still closes a quiet socket without one | D-079 | decide at the 0.9 review whether the owner's line needs a notice hook |
| Closed in 0.8 (D-104): ws-net kept message and input buffers that a wiping profile did not zero; ws-net's `Connection::wipe` now runs when an upgraded connection ends | D-079 | done |
| Closed in 0.11.0 (D-127): a drain waited at most 250 ms (`GOODBYE_MAX`, D-092) for open WebSockets to send their 1001, and on a starved host a worker could miss that window | the 0.8 gate, 2026-11-08 | net-io 0.8's `Session::on_drain` hands the goodbye to the drain itself: an idle WebSocket sends its 1001 there and stays open until the client answers or the drain deadline passes, so no bound is raced. The wait and its bookkeeping are gone; the drain wake stays for a socket busy writing |
| `restart::test_i9_kill_after_the_door_closed` failed once in the local Windows gate on net-io 0.7.1 (reactor, Rust 1.85): a request begun after the kill failed with an error other than a connect timeout. The gate's filter cut the message. 52 runs since passed: 30 of the restart tests alone in the same configuration, 20 on the blocking driver, and two full 1.85 suites. It failed again in CI on 2026-11-12 (windows-latest, stable, reactor) with the message: 18 requests begun within 3.5 ms after the kill were answered `503` busy with `Retry-After: 1`, and requests after them were served. The same day main CI on 0.8.0 (windows-latest, 1.85) saw one such `503` in `test_restart_under_load_refuses_and_resets_nothing`, a graceful hand-off with no kill. serve-net's own caps cannot trip with four clients (soft caps of 10,000 and unlimited, `InFlightCap` 1024 per worker, the worker count the same on both sides) and a drain does not answer busy; 200 local runs of the restart tests did not reproduce it: 60 unpinned (30 per driver), 60 pinned to two cores, 80 pinned to one (two of those failed to build the test's own socket holder on the starved core, a different failure). Which server refused is not in those messages; both restart tests now record each shed or capacity refusal with its server and time, so the next failure says whether the old server refused after its kill returned (net-io's accept on Windows) or the new one refused at a cap | the 0.8 gate, 2026-11-08; CI, 2026-11-12 | on the next failure, take the refusal record to net-io with the test's timing. Not closed: three failures is not a pass, and the I-9 tests are the zero-loss restart guarantee. 0.8.0 ships with it open: it was first seen before 0.8.0's fixes, only on Windows, and it costs a retried request, not a lost connection |
| Closed (D-117): `restart::test_i9_kill_before_the_new_server_starts` failed on main CI (windows-latest, blocking driver) with nothing served after the kill. The clients' connects collided with TIME_WAIT pairs left by earlier runs on the same host and waited about 21 s each | main CI, 2026-11-19 | the restart tests pace their clients and give each connect 2 s. 180 local Windows runs of the restart tests since: 60 of 60 on the reactor, and 119 of 120 on the blocking driver pinned to two cores. The one failure was in setting up a server (`WSAENOBUFS`) while the host had 161,020 TIME_WAIT pairs from loops run beside it, not this failure; the 60 run alone afterwards all passed |
| Closed in 0.11.9 (D-152): the reactor wss variants of the `WsSender` push tests (`test_wss_pushes_go_out_while_the_client_sends`, `test_wss_big_pushes_go_out_while_the_client_sends`) fail now and then in ways traced to net-io 0.7's reactor, not to serve-net; the blocking wss and every plain ws variant pass | the 0.8.3 work, 2026-11-19 | reported to net-io. The two tests are ignored (run by hand) until net-io ships its fix, then run in CI again. Hard reason: the defect is in net-io and serve-net cannot work around it. Rechecked on net-io 0.8.9 (2026-12-09): still failing, 2 of 5 runs on Windows with the connection closed as `TlsFailed` while a push was in flight; asked net-io again for the fix; net-io 0.8.10 fixed both causes (a record arriving while the records buffer was lent to a send, and buffered input handed on one stack level per record), and the two tests run in CI again: 230 runs on Windows and 230 on Linux, every one passing, where 0.8.9 failed 2 of 5 on Windows |
| Closed in 0.8 (D-105): a gate denial of the 101 closed the connection instead of answering 403; the 101 is a reply start, and the switch happens only after it left | D-079 | done |
| Closed in 0.11.x (D-137): `UpgradeTarget::Custom` from the locked text is not built | D-079 | dropped from the API: `UpgradeTarget` is `#[non_exhaustive]`, so a custom variant can come after 1.0 without a break |
| Closed in 0.11.x (D-145): WebSocket idle memory and per-message cost were estimates | D-079 | measured by `tests/ws_idle.rs`: an open WebSocket kept about 8 KB of heap for its whole life, and now gives ws-net's buffers and the message copies back after a quiet second (3.9 KB on Windows, 3.7 KB on Linux; the test holds 5 KiB). A message round trip is level with a keep-alive request on both systems |
| D-134's `WSAENOBUFS` at server start came back three times: #45's CI (windows-latest, stable, blocking driver) in `tests/stream_sized.rs`, and the local Windows gate twice in `tests/streaming.rs`, once on the blocking driver and once on the reactor (Rust 1.85, default features) after D-147. Every time a server start in the binaries right after `tests/restart.rs` | CI and the local gate, 2026-12-09 | checked (D-147, D-148): no test or binary holds sockets past its end; the failing call was net-io's wake setup, a loopback UDP socket per worker. net-io 0.8.9 makes Windows wakes AF_UNIX, which hold no port, and gives reactor workers none (D-150): the restart tests at a pool of 64 now hold no more loopback ports than the machine's baseline (5, from 516), and D-147's smaller pool is reverted. Watch: close once the gates and CI have run on 0.8.9 through the next releases without it; whenever a server start fails with a buffer or queue error (`WSAENOBUFS`, `ENOBUFS`), first check again that the tests release their sockets promptly |
| Closed in 0.11.x (D-142): a drain settled accepts by watching counters (at most 150 ms), and a listener removed by reload could reset connections in the accept window | D-072 | net-io fixed both: `close_door` returns once no accept is under way (0.8.1), `remove_listener` joins the listener's accept thread before its drain, and a drain keeps a just-accepted connection that has sent nothing for `first_request_grace` (0.8). The settle loop and its per-connection `opened` counter are gone; the wait for the accept thread to start the drain (at most 100 ms) stays, since the control line is how the drain reaches it |
| Closed in 0.11.x (D-146): an offload job copies the head and the body | D-071 | measured: about 50 ns for a browser's head, and the body's copy and zeroing about 60 ns per 4 KiB and 830 ns per 64 KiB on Linux, against a hand-off of about 16 us on Windows and 80 us on Linux under WSL2 (two thread wake-ups). Kept as a copy: going without it needs `Family::detach` to take the request by value and makes the connection's next body allocate, to save under a microsecond. Both copies are zeroed when the job drops them, on every profile (D-111, D-140) |
| A service that streams stays on the worker, and a slow generator on the reactor stalls that worker; a streamed reply cannot be deferred once its head has left | D-073 | decide with real use whether parts should go through a pool or a token |
| Closed in 0.11.x (D-137): `DetachedHead` keeps its own copy format while http-net now has `OwnedRequestHead` | D-071 | kept: `DetachedHead` zeroes its bytes on drop, which `OwnedRequestHead` cannot |
| Closed in 0.11.x (D-151): `tests/loopback.rs` exhausts loopback ports next to a restart loop, and `Outcome::More` or a reserve under a real flood has no soak yet | 0.5 | the soak's mix now has streamed replies (`Outcome::More` per part) and streamed uploads (`BodyPolicy::Stream`), and its server holds an `InFlightCap` of 16 per worker with a reserve, so a slot not given back shows as 503s, which fail the soak; the flood itself is T-25's test. The ports half is D-117's pacing, and the `WSAENOBUFS` row watches it |
| Closed in 0.11.x (D-137): two `impl InFlightCap` blocks (the index-based internals for tests) | 0.3 | folded into one |
| Closed in 0.12.1 (D-159): serve-net handles no signals; every first program writes a stop channel | OD-8, hello-serve API friction | kept: a signal handler is one per process, and installing one takes foreign code this crate forbids or a third-party crate; programs map `SIGTERM` to `DrainHandle::drain` with the signal code they already have (`docs/DEPLOYMENT.md`). Revisit only if net-io gains an opt-in signal facility |
| Closed in 0.11.x (D-138): showing transport counters by close reason needed hand-built `CloseReason` values | hello-serve API friction | `Stats::transport` is net-io's `Stats`, whose `closes()` and `refusals()` iterate every reason with its count; serve-net's own refusals are `refused_for(kind)` |
| Closed in 0.11.5 (D-141): `InFlightCap` budgets (`max_in_flight`) kept their start-up values across a reload, and http-net's engine limits apply to new connections only | D-063 | `Admit::reload` (defaulted) runs with the new profile table before it is published; `InFlightCap` keeps each profile's cap in one word sized for all 256 ids at start, so the next request sees a changed, added, or removed cap with the same one relaxed load, and requests already admitted give back what their token says. Engine limits stay per connection: a connection keeps the engine it was built with, as every other connection-level limit does |
| Closed in 0.11.x (D-137): `DetachedHead` makes one plain copy per detach; the API described pooled buffers | D-065 | the API is corrected: a detached head is usually dropped on another thread, where a return to its worker's pool would need a shared queue |
| Closed in 0.11.x (D-143): net-io's PROXY listeners and TLS cannot change on a live listener | D-063 | final for 1.0: a reload refuses the change (`ReloadListener`) and nothing applies, and the documented path (add the listener under a new name, remove the old one) drains the old listener's connections under the drain deadline. Changing trust under live connections would mix two trust settings on one listener, which the all-or-nothing reload exists to prevent |
| Closed in 0.11.x (D-138): the test suite needs `RUST_TEST_THREADS=4`: 256 threads per default server exhaust descriptors | 0.4 | kept, for the test runs only: on the reactor a test server is cheap, but every gate and CI also runs the suite on the blocking driver (`serve_net_blocking_tests`), where each worker holds a wake socket from the start (D-134), and more servers at once ran Windows out of socket buffers. Programs are not affected |
| Closed in 0.11.10 (D-153): a failed `bind` closes inherited and handed-off sockets instead of releasing them to the owner | 0.4, D-059 | net-io 0.8.11's `build_or_give_back` returns adopted sockets from a failed build; serve-net's `build_or_give_back`, `bind_or_give_back`, and `bind_family_or_give_back` return every passed socket in a `StartFailed`, and every check of a passed socket now runs before net-io's build. `ServeError` is unchanged: its variants' fields cannot grow before 1.0 without a break, so the sockets travel beside it |
| Closed in 0.11.5 (D-140): an offload job's copy of the request head is http-net's `OwnedRequestHead`, which had no way to zero it, so on a wiping profile the head (cookies, authorization) stayed in freed memory after the job; the body copy is zeroed (D-111). The reply data a service builds (`HttpParts`) grew without zeroing the blocks it left | the 0.7.1 review | http-net 0.10's `OwnedRequestHead::wipe` zeroes the head with its spare capacity, and the job's copy calls it when dropped, on every profile, like the body. `HttpParts` learns the profile's wipe each time it is readied for a call: a field value, a body, or a streamed part that outgrows its block zeroes the block it leaves, and a body set again zeroes the one it replaces. Measured on the reply path: within the bench's noise on both profiles |
| Closed in 0.11.x (D-139): `test_t33_large_replies_on_many_connections_stay_bounded` failed once in CI (ubuntu-latest) at +1.38 MB against its 1 MiB bound, and once in 12 local Linux runs at +1.23 MB, with no leak: settled readings fall anywhere between 3.2 MB and 5.7 MB as the pools hold more or fewer 64 KiB buffers, a wider spread than the bound | the 0.9.0 work, 2026-11-20 | the warm side is now the highest of three settled sets and the later side the lowest of three, each after twice the rounds; 20 of 20 local Linux runs passed (the closest at +328 KB), and a leak of 2 KB a reply fails it by 4.6 MB |
| Closed in 0.11.0: `ws_push::test_ws_big_pushes_go_out_while_the_client_sends` failed once in the local Windows gate (Rust 1.85) with the client's own send failing with error 997 ("Overlapped I/O operation is in progress") while the server ended every connection as `ClientClose`. The test client polled with a 2 ms read timeout, and on Windows a receive that times out leaves the socket in an indeterminate state | the 0.11.0 gate, 2026-12-04 | the client polls a non-blocking socket instead; 16 of 16 runs passed on stable and 1.85 after the change |
| Anything else listed as "not yet" or "deferred" in this file, `dev/PLAN.md`, or `CHANGELOG.md` | all versions | sweep the documents for open wording before the exit |

**2. A fresh performance tuning pass.** Profile the request path, admission, the forwarded walk, the drain, and connection setup on the reactor and the blocking driver; compare against the 0.6 baselines and the NFR-5 competitor numbers; fix regressions, take the wins that cost no security, and record every change with its security impact (NFR, `docs/PERFORMANCE.md`).

**3. Re-run the security and edge-case review.** Every threat T-1 to T-40 re-tested against the release candidate's code, every validation rule V-1 to V-26, the fuzz targets with a long run on an out-of-repository corpus, the loom models, the leak test at 100k connections (NFR-19), and an adversarial review of every hook seam; findings fixed test first.

## v1.0.0 - Stable
- Release candidates (`1.0.0-rc.N`) only after the v0.13.x polish exit, with no API change across two of them.
- API frozen until 2.0; the full audit (API, docs, tests, benchmarks, security) recorded in `docs/STABILITY-1.0.md`; `dev/DIRECTIVES.md` definition of done item 10 satisfied. James decides the release.

## After 1.0
`engine::H2` beyond its first version (see the HTTP/2 section above), multiplexed FastCGI, systemd `FDSTORE`, lane queues with weighted deficit round robin, mod_fcgid on Windows (named pipes), `Workers::uring`.

---

## Release routine

1. Finish the version: every item of its entry done; version bumped everywhere it appears (`Cargo.toml`, README install snippet, `docs/API.md`, rustdoc examples); `CHANGELOG.md` rolled; `docs/release/vX.Y.Z.md` written; README and `docs/API.md` checked against the build.
2. `python dev/api-audit.py`: every item `docs/API.md` tags for this version or earlier exists in the source.
3. Local gate on Windows and WSL, stable and 1.85: fmt, clippy (default, all, no default features), tests, `cargo doc` with default and all features under `-D warnings`, `cargo package` in a fresh target directory.
4. Commit as James Gober and push a `feature/` branch; open a pull request.
5. Wait for CI on every platform; fix in place if it fails (never a follow-up patch release for a red version).
6. Squash-merge; tag `vX.Y.Z` (lightweight) and push it.
7. `gh release create vX.Y.Z --title "vX.Y.Z - <Name>" --notes-file docs/release/vX.Y.Z.md --prerelease` (0.x).
8. `cargo doc --no-deps` with default and all features: no warnings.
9. `cargo publish --dry-run`, then `cargo publish`.
10. Confirm the version on crates.io and the docs.rs build.
