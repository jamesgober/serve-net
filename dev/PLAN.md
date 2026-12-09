# serve-net - Project Plan

> The design, strategy, and decision record for `serve-net`. A living document: every design decision, idea, or open question about serve-net is written here or in [`ROADMAP.md`](./ROADMAP.md) before it is acted on.
>
> **Read order:** [`../REPS.md`](../REPS.md) &rarr; [`DIRECTIVES.md`](./DIRECTIVES.md) &rarr; **this file** &rarr; [`ROADMAP.md`](./ROADMAP.md) &rarr; [`../docs/API.md`](../docs/API.md).
>
> **Status:** `0.2.0`, design lock. The public API is written in `docs/API.md`; this file holds the design behind it and every decision taken to get there (section 16).
>
> Numbers marked **[est.]** are estimates from typical hardware behaviour. A benchmark replaces each one at `0.6.0`, and `docs/PERFORMANCE.md` then holds the measured value with method and hardware.

---

## Contents

1. [Purpose](#1-purpose)
2. [What serve-net is not](#2-what-serve-net-is-not)
3. [Position in the stack](#3-position-in-the-stack)
4. [Scope](#4-scope)
5. [Requirements](#5-requirements)
6. [Enterprise and distributed](#6-enterprise-and-distributed)
7. [Standards and approved exceptions](#7-standards-and-approved-exceptions)
8. [Design](#8-design)
9. [Security](#9-security)
10. [Performance](#10-performance)
11. [Testing](#11-testing)
12. [What serve-net needs from other crates](#12-what-serve-net-needs-from-other-crates)
13. [Ideas and experiments](#13-ideas-and-experiments)
14. [Open decisions](#14-open-decisions)
15. [Superseded plan text](#15-superseded-plan-text)
16. [Decision log](#16-decision-log)

---

## 1. Purpose

serve-net is the engine a network service runs on. It takes listeners from net-io, learns the real client behind any front end, runs a sans-IO protocol engine over each connection, and hands one normalized request at a time to a service through one small trait. It owns everything between "a request is arriving" and "the service has it": request deadlines, keep-alive, request limits, admission, the order of the hand-off, drain, readiness, and the switch to another protocol engine after an upgrade.

It is generic. The same engine serves HTTP/1.1 through http-net, FastCGI through fcgi-net, WebSocket after an upgrade through ws-net, HTTP/2 through h2-net when that exists, and any other request-and-reply wire protocol whose engine implements serve-net's `Engine` trait (a database wire format, for example).

It is a library. It never owns `main()`. Once opened it runs live work (listeners, workers, connections) until its owner drains it.

The rule that decides what belongs here: **serve-net decides when and whether a request reaches a service, never what the service does with it.** Everything that knows a route, a credential, a contract, or a ban sits above serve-net (the service, or a wrapper built on serve-net's hooks) or beside it (a connection gate installed on net-io).

---

## 2. What serve-net is not

| Not | Because | Lives in |
|---|---|---|
| a web framework | no routing, handlers, middleware, or templates | the service; `web-net` for public users |
| a security pipeline | the order of inspection, authentication, and authorization belongs to the application that wraps serve-net | a wrapper built on serve-net's hooks |
| a transport | sockets, socket options, drivers, worker threads, the accept loop, PROXY parsing, descriptor passing, transport deadlines, the egress check, the TLS seam | `net-io` |
| a protocol parser | turning bytes into requests is a sans-IO engine's job | `http-net`, `fcgi-net`, `ws-net`, `h2-net`, a service's own engine |
| a TLS implementation | TLS is never written in-house | `tls-net` (over rustls) through net-io's TLS seam |
| a process supervisor | restarts, crash loops, memory watch, holding listening sockets during a restart | a supervisor process, systemd, the Windows service host |
| a signal handler | `std` has no safe signal API; signals belong to the owner's process kernel | the owner's code |
| a CGI host | a process start per request costs 1-10 ms [est.] and loses every in-memory defence; FastCGI covers shared hosting | none (dropped, D-006) |
| a rate limiter or ban list | per-source policy | a connection gate (bouncer-io) through net-io's gate seam |

---

## 3. Position in the stack

### 3.1 Who uses it

| User | How |
|---|---|
| a private application wrapper | implements `HttpService` with its own request pipeline, `Admit` over its own per-request slot pool, `Checkpoint` over its revocation tickets, `Dispatch` with its offload pool, `Observer` into its metrics, `Notify` towards its supervisor or systemd; owns the net-io control line and passes it in; builds serve-net's profile table from its own configuration |
| a database network layer | a non-HTTP engine in the slot (`Engine`, `Family`, `Service<F>`); profiles, deadlines, and drain unchanged |
| public users | Tier 1: `serve_net::http(addr, handler)`; Tier 2: `Server::builder()`; Tier 3: custom engines and hooks |
| `web-net` (public framework, planned) | runs inside serve-net as an `HttpService` |

### 3.2 What it uses

| Crate | Why | Required |
|---|---|---|
| `net-io` | the server: listeners, workers per driver, the door, sessions, transport limits and deadlines, caps, the gate seam, the control line, the completer, kill, drain, events, PROXY, the TLS seam, inherited and handed-off listeners, `TrustedProxies` | yes |
| `http-net` | HTTP/1.1 engine (`ServerConn`), the request view, response encoding | feature `http1` (default) |
| `fcgi-net` | FastCGI responder engine and the CGI meta-variable mapping | feature `fastcgi` |
| `ws-net` | WebSocket engine after an upgrade | feature `ws` |
| `h2-net` | HTTP/2 engine | feature `h2` (after 1.0 unless h2-net reaches 0.3 sooner) |

TLS reaches serve-net only through net-io's seam: the owner passes a `net_io::TlsAcceptor` (tls-net provides one). serve-net reads only "TLS on" and the ALPN result.

No third-party runtime dependency. No async runtime.

### 3.3 Dependency direction

```
 owner (application, wrapper, supervisor glue)
   |  installs: a net-io Gate (bouncer-io), a net-io EventSink, a net-io ControlLine,
   |            serve-net hooks (Admit, Dispatch, Checkpoint, Observer, Notify)
   v
 serve-net ---------> http-net, fcgi-net, ws-net, h2-net   (engines, sans-IO)
   |
   v
 net-io               (transport, server, sessions, gate seam, control line)
```

serve-net never depends on bouncer-io. A connection gate reaches every connection through net-io's gate (installed by the owner through serve-net's builder) and every request through serve-net's `Checkpoint` hook. serve-net stays usable without a gate, and dependencies point one way.

### 3.4 The boot and shutdown contract

serve-net separates the steps an owner orders during boot and shutdown:

| Owner step | serve-net call | Effect |
|---|---|---|
| configuration | `Server::builder()` ... `.build()` | every rule validated, every error collected; nothing bound, no thread started |
| bind | `Built::bind(service)` | listeners bound, inherited, or received; workers started with the door closed; nothing accepted. The owner may drop privileges here |
| open | `Bound::open()` | the door opens; `Notify::ready()` once every listener accepts |
| shutdown step 1 | `Running::close_door()` | stop accepting on every listener; listening sockets stay open, so a process that received them keeps the backlog |
| shutdown step 2 | `Running::drain(deadline)` | in-flight work finishes until the deadline, then forced close; `Notify::stopping()` |

Listeners open last and close first, because the owner calls `open` after everything else is ready and `close_door` before anything else stops. The service is given at `bind` rather than at `open` because net-io needs the session factory when it builds the server (D-008).

---

## 4. Scope

### 4.1 In scope

| Area | Covers |
|---|---|
| Listeners | named TCP and Unix listeners through net-io: bound by address or path, inherited (systemd `LISTEN_FDS`, mod_fcgid descriptor 0), or handed off by a supervisor; each with one ingress mode, one profile, trusted proxies where the mode needs them, and a public-bind policy |
| Ingress modes | direct (plain or TLS); reverse proxy over TCP or a Unix socket with PROXY protocol v1/v2 (parsed by net-io) or trusted forwarded headers (`Forwarded`, `X-Forwarded-For`, one named single-address header; scheme and host when enabled); FastCGI including the mod_fcgid descriptor-0 start |
| Normalization | one `ClientInfo` and one request view per protocol family (`HttpRequest` for every HTTP ingress) regardless of how the request arrived |
| Per-connection engine | a net-io `Session` that runs the protocol engine: request deadlines, keep-alive, request limits, pipelining order, refusals, the upgrade switch |
| Protocol engine slot | the `Engine` and `Family` traits; adapters for http-net, fcgi-net, ws-net (h2-net later); custom engines; ALPN selection after TLS |
| Hand-off | `HttpService` and the generic `Service<F>`: head decision, call, deferred replies, upgrade, completion |
| Seams | request state is `Send`; one `Dispatch` call before every service call (`Inline` default); `WorkClass` on every service; profiles, limits, and trust lists read through `Snapshot<T>` |
| Admission and lanes | soft connection caps (global, listener, profile) answered with a busy refusal; the `Admit` hook after the head with the default `InFlightCap`; a `Lane` on every request; reserved per-lane capacity |
| Control | the owner's net-io control line read at request checkpoints (one atomic load when unchanged) |
| Profiles | listener -> `ProfileId`; per-profile engine, lane, budget, limits, keep-alive, critical flag, opaque tag |
| Drain and restarts | close the door, drain with a deadline, forced close; socket hand-off restarts; systemd socket activation |
| Hot reload | profiles, limits, and trust lists swapped through snapshots; listeners added and removed; all-or-nothing validation |
| Readiness | the `Notify` hook; systemd `sd_notify` in safe `std` code |
| Observability | the `Observer` hook (request level, no-op default compiled away), the owner's net-io event sink (transport level), `Counters`, `health()`, `stats()` |
| Startup validation | every configuration error collected and reported at once; insecure configurations refused (section 9.3) |

### 4.2 Out of scope, and where each item lives

| Item | Lives in |
|---|---|
| inspection, authentication, authorization, per-route lanes, tenant fairness | the application or its wrapper, on serve-net's hooks |
| bans, per-source rates, revocation | a connection gate through net-io's gate seam and serve-net's `Checkpoint` |
| accept loops, worker threads, socket options, transport deadlines and minimum rates, PROXY parsing, descriptor passing, `LISTEN_FDS` parsing, the egress check | net-io |
| TLS | tls-net over net-io's TLS seam |
| CGI | dropped; the CGI meta-variable mapping stays in fcgi-net for FastCGI |
| HTTP/2 | h2-net (planned); the slot and the ALPN path are designed now |
| HTTP/3, QUIC | quic-net and h3-net (later); UDP, not a stream listener |
| outbound proxying, load balancing | proxy-net (later) |
| signals, process supervision, watchdog restarts | the owner, a supervisor, systemd, the Windows service host |
| the Windows service control dispatcher (needs FFI) | a crate with confined `unsafe` (sys-lib, OD-6); serve-net calls `Notify` at the right moments |
| compression, static files, routing, cookies | the service or web-net |
| logging | the owner, through `Observer` and the event sink; serve-net never prints |

---

## 5. Requirements

Each requirement is numbered so it can be checked off and tested; test names refer to these ids. "Default" values are final as of this design lock; the reasons are in section 8 and the comparison with other servers in `docs/API.md`.

### 5.1 Functional requirements

**Listeners**

| Id | Requirement |
|---|---|
| FR-1 | Bind TCP listeners (IPv4 and IPv6) by address through net-io, with backlog and net-io listen options passed through |
| FR-2 | Bind Unix-domain listeners by path through net-io, with mode (default `0o660`), owner and group, and net-io's stale-socket rule |
| FR-3 | Accept inherited listeners by name from systemd socket activation (net-io parses the variables). A spec naming an inherited socket that is not present is a startup error unless a fallback address is set |
| FR-4 | Accept the mod_fcgid start: a listening socket on descriptor 0, detected by net-io |
| FR-5 | Accept listening sockets handed off by a supervisor and match them to listener specs by name; a spec with no socket is a startup error |
| FR-6 | Every listener has a unique name (1 to 64 bytes of `[a-z0-9._-]`), one ingress mode, one profile, and trusted proxies where the mode needs them |
| FR-7 | Binding is separate from opening. After `bind` nothing is accepted (the OS backlog may queue connections); the owner can drop privileges between the two |
| FR-8 | `close_door` stops accepting on every listener within one worker loop iteration and keeps the sockets for a hand-off; `drain` closes them at the end |
| FR-9 | Transient accept errors back off without spinning (net-io); a listener failing for longer than `accept_failure_window` (default 30 s) makes health `Degraded`; never a panic |

**Ingress and normalization**

| Id | Requirement |
|---|---|
| FR-10 | Direct: the client is the socket peer (IPv4-mapped IPv6 normalized); the scheme is `https` when TLS is on, else `http` |
| FR-11 | PROXY protocol: net-io parses v1 and v2 from trusted peers only and closes connections from untrusted peers or with a missing or malformed header. serve-net takes the client from net-io's real peer; a v2 `LOCAL` command means the proxy itself, flagged by `ClientInfo::is_proxy_local()` |
| FR-12 | Forwarded headers: exactly one configured source (`Forwarded` per RFC 7239, `X-Forwarded-For`, or one named single-address header). Applied only when the socket peer is trusted. Walked right to left; trusted entries are skipped; the first untrusted entry is the client; if every walked entry is trusted, the leftmost is the client. At most `max_hops` entries (default 16) are walked; more is a refusal. A malformed entry is a refusal (400) |
| FR-13 | A trusted peer that sends no forwarded header is refused (400) by default; `MissingHeader::UsePeer` treats the peer as the client |
| FR-14 | Scheme and authority come from the forwarded headers only when `trust_scheme` / `trust_host` is set and the peer is trusted; `proto` must be `http` or `https`, `host` a valid RFC 3986 authority; anything else is a refusal |
| FR-15 | Unix-socket ingress: the peer is trusted by peer credentials (uid and gid allowlist) or by an explicit `AnyLocalPeer`; then PROXY or forwarded headers as on TCP |
| FR-16 | FastCGI ingress: client from `REMOTE_ADDR` / `REMOTE_PORT`, scheme from `HTTPS` / `REQUEST_SCHEME`, authority from `HTTP_HOST` or `SERVER_NAME` and `SERVER_PORT`; trusted only when the FastCGI peer is trusted; `FCGI_WEB_SERVER_ADDRS` further restricts peers when set |
| FR-17 | For every HTTP-family ingress the service sees the same `HttpRequest` and the same `ClientInfo` for equivalent input |
| FR-18 | Forwarded headers are never trusted on a direct listener; such a configuration is refused |
| FR-19 | Client addresses are parsed into `IpAddr` and `u16`, never kept as raw strings; IPv6 zone identifiers are refused; IPv4-mapped IPv6 is normalized to IPv4 |

**Per-connection engine**

| Id | Requirement |
|---|---|
| FR-20 | Head deadline: from accept (first request) or from the first byte of a later request, to a complete head. Default 10 s. On expiry: the engine's timeout refusal (408) if no byte of a response was sent, then close |
| FR-21 | Request deadline: from the first byte of the head to the end of the request body. Default 30 s |
| FR-22 | Minimum transfer rate while a request is received or a reply is sent: default 256 B/s over 10 s (net-io's meter); below it the connection is closed |
| FR-23 | Write progress: output that makes no progress for `write_stall` (default 30 s) closes the connection abortively (slow-read defence, net-io's write deadline) |
| FR-24 | Keep-alive idle timeout between requests: default 20 s on direct listeners, 60 s behind a front end (OD-9); on expiry the connection closes without a response |
| FR-25 | Requests per connection: default 1,000; the last allowed response carries the close signal |
| FR-26 | Connection age: default 1 h; the first response after the age carries the close signal; an idle connection past its age is closed |
| FR-27 | Pipelined requests are answered in order. At most `max_pipelined_per_wake` (default 16) requests are processed per input event; pending output is bounded by `max_pending_output` (default 256 KiB): input is not processed until it drains |
| FR-28 | `Expect: 100-continue` is answered only after `Service::head` accepted the request and `Admit` admitted it; otherwise the final status is sent and the connection closes |
| FR-29 | A response sent before the request body was read closes the connection afterwards |
| FR-30 | Lingering close after a closing response with unread input, bounded by `linger` (default 2 s, 64 KiB, net-io's graceful linger) |
| FR-31 | Every connection end carries one `EndReason`, reported to the `Observer` |
| FR-32 | Upgrade hand-off: when the service accepts an upgrade, the engine writes the switch (101), serve-net replaces the engine (ws-net or a custom engine), feeds the bytes that arrived with the request, applies the target profile's limits, and keeps the connection on its worker. `Upgrade: h2c` is never honoured |
| FR-33 | After TLS, ALPN selects the engine (`http/1.1`; `h2` with feature `h2`); no ALPN result uses the profile's engine; an ALPN result with no compiled engine closes the connection |
| FR-34 | The HTTP adapter adds a `Date` field from a per-worker cached value unless the service set one; no `Server` field is added |

**Hand-off to the service**

| Id | Requirement |
|---|---|
| FR-35 | `head` is called once per request when the head is complete, before admission and before any body byte is read; it returns proceed (with a body policy), refuse (status), or upgrade |
| FR-36 | Body policies: `Buffer { max }` (default; the whole body is read under the deadlines before `call`), `Stream` (chunks pushed as they arrive), `Discard { max }` |
| FR-37 | `call` receives the request, the `Envelope`, and the reply; it returns `Done`, `Deferred(ReplyToken)`, or `Close` |
| FR-38 | Deferred replies: a `ReplyToken` completes from any thread; the completion is posted to the owning worker through net-io's completer; the connection is parked meanwhile; deadlines still apply; a per-worker cap bounds parked requests |
| FR-39 | `done` is called exactly once per request that reached `head`, with the outcome and timings |
| FR-40 | Refusals produced by serve-net use the engine's generic refusal bytes: status, a fixed body that never names the reason, and the close signal |

**Seams**

| Id | Requirement |
|---|---|
| FR-41 | `Envelope`, `ReplyToken`, `ClientInfo`, and `DetachedHead` are `Send`, checked at compile time; serve-net keeps no request state in thread-locals |
| FR-42 | One `Dispatch` call sits between "request complete" and the service call; the default `Inline` calls the service directly |
| FR-43 | Every service declares a `WorkClass` (`Quick` default, `Io`, `Cpu`); `Dispatch` implementations use it; `Quick` always runs in place |
| FR-44 | Profiles, limits, and trust lists are read through `Snapshot<T>`; a reader sees a whole old or a whole new table; the refresh check is one atomic load when nothing changed |

**Admission and lanes**

| Id | Requirement |
|---|---|
| FR-45 | Soft connection caps (global, per listener, per profile) are checked when net-io hands serve-net a connection; over a cap the busy refusal (503 with `Retry-After`) is written without reading the request, then the connection closes. net-io's hard caps sit above them and reset connections beyond (D-013) |
| FR-46 | Request admission runs after the head is complete and `head` has classified the request, before any body byte is read: control checkpoint, `head`, `Admit::admit`, `Checkpoint`, 100-continue, body, `Dispatch`, call |
| FR-47 | The default `Admit` is `InFlightCap`: a real per-worker and per-profile in-flight cap (reactor 1,024 per worker; blocking: one per thread). A refusal is the busy refusal with `Retry-After` = base plus jitter in `[0, base)` (default base 1 s) |
| FR-48 | Every request carries a `Lane` from its profile; `head` may change it. Reserved per-lane capacity inside `InFlightCap`: lanes without a reservation never take reserved slots |
| FR-49 | Under the control state `Shed { from_lane }`, admission refuses requests in that lane and every less important one, and new responses carry the close signal |

**Control**

| Id | Requirement |
|---|---|
| FR-50 | The owner's control line is read at request checkpoints: at head complete, before dispatch, before a reply is written, and when a connection returns to idle (net-io reads it before each accept batch). When unchanged, a checkpoint is one atomic load and compare |
| FR-51 | `Normal`; `Shed` (FR-49); `Lockdown` (only profiles marked critical admit requests); `Draining` (as FR-52); `Stopping` (abortive close of everything now) |

**Drain and restarts**

| Id | Requirement |
|---|---|
| FR-52 | `drain(deadline)`: close the door; idle keep-alive connections close at once; responses in flight carry the close signal; deferred and streaming requests continue until the deadline; then remaining connections are closed abortively; a `DrainReport` gives counts. A later shorter deadline wins, a longer one is ignored |
| FR-53 | Socket hand-off restart: the new process receives the sockets and opens; the old process closes its door and drains. The old process never closes a listening socket in a way that drops connections queued in the shared backlog |
| FR-54 | Zero connections refused or reset during a hand-off restart under steady load (restart test T-RST) |

**Hot reload**

| Id | Requirement |
|---|---|
| FR-55 | `reload(config)`: full validation first; listeners diffed by name; new listeners bound before anything changes; any failure rolls back and the old configuration stays; then snapshots are published; removed listeners close their door and drain with the drain deadline |
| FR-56 | Connection-level limits apply to connections accepted after the swap; request-level limits apply to requests whose head completes after the swap; work in flight keeps the table it started with |
| FR-57 | `Notify::reloading(monotonic_usec)` before and `Notify::ready()` after a reload |

**Workers**

| Id | Requirement |
|---|---|
| FR-58 | Blocking driver: a bounded number of connection threads (net-io). Under pressure keep-alive is shortened (above `under_pressure_at`, default 0.75 of threads busy) and above 0.9 every response carries the close signal |
| FR-59 | Reactor driver (net-io 0.5): one worker per core, shared-nothing, zero CPU when idle |
| FR-60 | io_uring driver when net-io provides it |
| FR-61 | A panic in a service call: with `panic = "unwind"` and `catch_service_panics` on, the panic is caught, the request answered with the 500 refusal, the connection closed, and `done` called; with `panic = "abort"` the process aborts and the supervisor restarts it |

**Readiness, health, observability**

| Id | Requirement |
|---|---|
| FR-62 | `Notify`: `ready`, `reloading`, `stopping`, `status`, `watchdog`, `extend_timeout`. `SystemdNotify` sends one `SOCK_DGRAM` datagram per call to `NOTIFY_SOCKET` (a path, or `@` for the Linux abstract namespace) using only safe `std`; an unset variable makes every call a no-op |
| FR-63 | Watchdog pinger: when `WATCHDOG_USEC` is set (and `WATCHDOG_PID`, if set, matches), ping at half the interval and only if every worker progressed or is idle |
| FR-64 | `Observer` events: request head, admitted, shed, finished (with timings); connection ended (`EndReason`, request count); drain progress; reload result; public-bind exceptions. The default observer is a no-op compiled away |
| FR-65 | `health()` returns `Ok`, `Degraded`, or `Failing` with reasons; `stats()` returns a counters snapshot when `Counters` is installed |

**Validation**

| Id | Requirement |
|---|---|
| FR-66 | `build()` collects every configuration error into `ConfigErrors`, each naming the listener or profile and saying what to change |
| FR-67 | Insecure configurations are refused (section 9.3) |
| FR-68 | The same validation runs on reload; an invalid reload changes nothing |

**Tier 1**

| Id | Requirement |
|---|---|
| FR-69 | `serve_net::http(addr, handler)`, `serve_net::http_behind_proxy(addr, trusted, handler)`, and `serve_net::fastcgi(listen, handler)` start a working server in one call with safe defaults and return a `Running` |

### 5.2 Non-functional requirements

| Id | Requirement | How checked |
|---|---|---|
| NFR-1 | serve-net's own work per keep-alive HTTP request (excluding engine parse and encode, the service, and system calls) at most 150 ns p50 on the reactor driver | criterion with a null engine and null service |
| NFR-2 | No allocation per request in steady state, proved with a counting allocator | 100k requests after warm-up |
| NFR-3 | Memory per idle keep-alive connection on the reactor at most 4 KiB, excluding kernel socket buffers | 10k and 100k idle connections, RSS delta |
| NFR-4 | Zero CPU when idle: no periodic tick without connections; with idle connections, wake-ups only at deadlines | wake-up count over 60 s idle |
| NFR-5 | Throughput at least 20% above the best Rust competitor (hyper 1.x with hyper-util on tokio) on plaintext keep-alive and pipelined workloads, at equal or stronger strictness, reactor driver, reference hardware. Measured and published at 0.6 | benchmark suite (section 10) |
| NFR-6 | Under 10x offered overload with admission on, admitted requests keep p99 within 2x of the unloaded p99; a refusal costs at most 2 µs of server CPU [est.] | overload test at a constant rate |
| NFR-7 | Drain: idle connections closed at once; drain returns within deadline plus one timer tick | drain tests with a manual clock and with sockets |
| NFR-8 | Hand-off restart: zero refused or reset connections under steady load | T-RST |
| NFR-9 | Reload: new tables visible at the next checkpoint; zero connections dropped | reload test under load |
| NFR-10 | Memory bounded by configuration; nothing grows with input | soak, counting allocator |
| NFR-11 | A control checkpoint costs at most 2 ns when nothing changed | criterion |
| NFR-12 | `InFlightCap` take and release at most 5 ns uncontended [est.] | criterion |
| NFR-13 | No panics in library code; every error a `Result`; error enums `#[non_exhaustive]` | clippy, review |
| NFR-14 | Linux, macOS, Windows first class on stable and MSRV; FreeBSD in CI once net-io's reactor runs there | CI |
| NFR-15 | MSRV 1.85 (edition 2024) | CI |
| NFR-16 | `#![forbid(unsafe_code)]`; every OS call that needs `unsafe` lives in net-io | crate attribute |
| NFR-17 | Every deadline is tested with a manual clock | unit tests |
| NFR-18 | 24 h soak with mixed hostile and normal peers: RSS growth under 1% after warm-up, descriptor count flat | soak job before 0.12 (the beta) |
| NFR-19 | Opening and closing 100k connections returns the descriptor count to baseline | leak test |
| NFR-20 | Validation of 64 listeners and 255 profiles in at most 1 ms [est.] | criterion |
| NFR-21 | `READY=1` sent within 1 ms after the last listener starts accepting [est.] | integration test with a fake notify socket |
| NFR-22 | Public types `Send` and `Sync` where that makes sense, checked at compile time | static assertions |
| NFR-23 | Every public item documented with a runnable example | `deny(missing_docs)`, doctests |
| NFR-24 | At most 2 system calls per keep-alive request on the reactor (one receive, one send) excluding wake-ups | syscall count |

---

## 6. Enterprise and distributed

serve-net holds per-process runtime state (open connections, in-flight counts, the drain state) and no durable state. It is therefore a stateful crate whose state is local by nature: a connection belongs to one process. What "distributed by default" means for it:

| Point | How serve-net meets it |
|---|---|
| Correct under concurrency and load | per-worker state with single-writer counters; shared state only in `Snapshot<T>`, the control line, and the soft-cap atomics; every queue bounded; soak and overload tests before 1.0 |
| Observable | `Observer` (request level) and the owner's net-io event sink (transport level), both free when unused; `health()` and `stats()`; stable `EndReason` and `RuleId` names for logs |
| Operable | every limit configurable with a safe default; behaviour under overload defined (busy refusal with jittered `Retry-After`, never a fall-over); capacity numbers documented per driver |
| Secure | fail-closed ingress; insecure configurations refused at build and reload; buffers wiped on return by default; nothing secret in errors or events |
| Long-lived | semantic versioning, deprecation before removal, MSRV policy, `docs/STABILITY-1.0.md` at 1.0 |
| State behind traits | admission (`Admit`), revocation (`Checkpoint`), dispatch (`Dispatch`), readiness (`Notify`), and the control line are traits, so a deployment can back them by shared or replicated state (a cluster-wide in-flight budget, a shared revocation list, a cluster control plane driving the control line) without changing serve-net |
| Many nodes | serve-net makes no single-process assumption beyond its own connections: the same configuration runs on every node, profiles and trust lists come from the owner (any configuration source), and restarts hand sockets over without dropping connections |
| Clock skew | serve-net uses only the monotonic clock for deadlines and never compares times across nodes |
| Idempotence | reload is idempotent (the same configuration twice changes nothing the second time); drain with the same or a longer deadline is a no-op |
| Partition | each node keeps protecting itself locally: caps, admission, deadlines, and validation never wait on another node. A hook backed by remote state must answer from local state when the remote is unreachable (fail closed for `Checkpoint`, the hook's choice for `Admit`), which `docs/API.md` states for each hook |
| Multi-node tests | the restart test runs two processes sharing one socket; a two-node reload test with a shared control line runs before 1.0 |

---

## 7. Standards and approved exceptions

The portfolio standard applies in full (REPS and `dev/DIRECTIVES.md`), with these recorded adaptations:

| Item | Adaptation | Reason |
|---|---|---|
| REPS "MUST use tokio" | not followed: no async runtime | the clause is a known mistake in REPS; the portfolio's rule is no async runtime and sans-IO cores (approved exception, D-007) |
| 20% faster than the best Rust competitor | measured on the reactor driver (net-io 0.5 and later); the blocking driver is compared with thread-per-connection servers (http-net's `blocking::Server`) | a thread per connection cannot win idle-heavy workloads against an event loop; the blocking driver is the portable first-run driver |
| no secrets of its own | `wipe_buffers` per profile zeroes serve-net's pooled buffers on return, on by default (D-021) | request and reply buffers may hold the service's secrets |
| persistence discipline | serve-net persists nothing; the "kill mid-operation" rule applies to restarts: the hand-off test kills the old process at every step | |
| `no_std` | not applicable: serve-net runs threads and clocks. The `forwarded` module has no OS dependency and is tested without sockets so it could move to a `no_std` crate | |
| FreeBSD | joins CI when net-io's kqueue reactor does | serve-net reaches OS event mechanisms only through net-io |
| release profile `panic = "abort"` | kept; `catch_service_panics` is effective only in builds that choose `unwind`, and `build` warns otherwise | |
| public files | name no private product; hooks are described generically | serve-net is public |

---

## 8. Design

### 8.1 Module map

```
src/
  lib.rs            crate docs, Tier-1 functions, re-exports, VERSION
  error.rs          ServeError, ConfigErrors, ConfigError, ConfigWarning, RuleId, Subject, EndReason
  config/
    mod.rs          ServerBuilder, Built, Bound, validation driver (collects every error)
    listener.rs     ListenerSpec, ListenerSource, UnixMode
    ingress.rs      Ingress, ProxySource, ForwardedSource, MissingHeader, UnknownClient, UnixPeerTrust, FastCgiIngress
    limits.rs       Limits, KeepAlive (serve-net's budgets; engine and transport limits stay in their crates)
    profile.rs      Profile, ProfileId, ProfileTable, Budget
    workers.rs      Workers
    validate.rs     one function per rule of section 9.3, each unit tested
  forwarded.rs      sans-IO parsers: Forwarded (RFC 7239), X-Forwarded-For, single-address header,
                    X-Forwarded-Proto, X-Forwarded-Host; the right-to-left trusted walk
  client.rs         ClientInfo, Scheme, IngressKind; normalization from net-io facts and engine facts
  envelope.rs       Envelope, RequestSeq
  engine/
    mod.rs          Engine, EngineEvent, EngineError, Refusal, RefusalKind, OutBuf, Family, Service, NoCustom
    slot.rs         the Slot enum (static dispatch)
    http1.rs        adapter over http_net::ServerConn          (feature http1)
    fastcgi.rs      adapter over fcgi-net                      (feature fastcgi)
    websocket.rs    adapter over ws-net                        (feature ws)
    alpn.rs         EngineChoice, ALPN result -> engine
  http.rs           HttpService, HttpHead, HttpRequest, HttpBody, HttpReply, HeadAction, BodyPolicy, Fields
  service.rs        Outcome, Finished, RequestEnd, WorkClass
  reply.rs          Reply<F>, ReplyToken, CompleteError, the deferred-reply slot
  detached.rs       DetachedHead
  conn/
    mod.rs          the connection state machine (section 8.4), driver independent: events in, actions out
    deadline.rs     deadline arithmetic (saturating)
    body.rs         body buffering, discard with bound
    session.rs      the net-io Session and SessionFactory over the state machine
  hooks/
    mod.rs          Hooks, HookSet, DefaultHooks
    admit.rs        Admit, Admitted, Shed, InFlightCap
    dispatch.rs     Dispatch, Inline, Offload, OffloadPool
    checkpoint.rs   Checkpoint, CheckpointAt, Verdict, NoCheckpoint
    observe.rs      Observer, NoObserver, Stats (per-worker request counters)
    notify.rs       Notify, NoNotify, SystemdNotify, WatchdogPinger
  snapshot.rs       Snapshot<T>, SnapshotReader<T>
  run.rs            Running, DrainHandle, DrainReport, Health, ListenerInfo, reload
  testing.rs        testing::respond and friends: call a service with raw request bytes, no sockets
```

Every module is `pub(crate)` unless `docs/API.md` lists its items.

### 8.2 What net-io does and what serve-net does

net-io's 0.2 design lock gives its `Server` the accept loop, the worker pools, the door, the transport deadlines, caps, kill, and drain mechanics, and drives a sans-IO `Session` per connection. serve-net therefore builds on net-io's server instead of running loops of its own (D-007):

| Concern | net-io | serve-net |
|---|---|---|
| binding, inheriting, adopting listeners | `ListenerSpec`, `ServerBuilder::build` | names, ingress, profile, validation; translates its specs into net-io's |
| worker threads, accept, accept backoff, accept batches | yes | chooses the driver and worker count |
| the door | `open_door`, `close_door` | calls them in the boot and shutdown order |
| gate admission and egress check | `Gate` | passes the owner's gate through |
| PROXY header, TLS handshake | yes | reads the results from `ConnectionInfo` |
| idle, read, write deadlines, minimum rate, park deadline | yes, per listener | sets them per listener from the profile; sets the exchange deadline per request |
| hard connection caps (global, listener, per source) | yes, reset | sets them above serve-net's soft caps |
| soft connection caps (global, listener, profile) with a busy refusal | | yes (D-013) |
| reading and writing bytes, output budget, vectored writes | yes | pushes whole replies into `Output` |
| protocol engine, keep-alive, pipelining, request deadlines, admission, the hand-off order | | yes |
| deferred work | `Step::Park`, `Completer`, `on_wake` | `ReplyToken` on top |
| the control line | reads it per loop iteration and per accept; refuses new connections under `Shed` and `Lockdown`; drains and stops | reads the same line at request checkpoints |
| drain | closes idle connections, tells sessions, kills at the deadline | sets the close signal on in-flight replies, counts requests |
| events | transport events to the owner's sink | request events to `Observer`; health from both |

### 8.3 Data flow of one HTTP request

```
 net-io accept -> net-io hard caps -> Gate::admit (owner's gate) --refuse--> reset, nothing read
       |
 net-io handshake: PROXY header (trusted peers only) -> Gate::readmit -> TLS
       |
 SessionFactory::open -> serve-net soft caps (global, listener, profile) --over--> busy refusal, close
       |
 Session::on_open: engine chosen (profile engine, or ALPN result); head deadline armed from accept
       |
 +---- keep-alive loop --------------------------------------------------------------------------+
 | on_data(input) -> engine.feed -> engine.poll                                                  |
 |   NeedInput       -> keep the exchange deadline, Step::Read                                   |
 |   Head(head)      -> CHECKPOINT A: control line                                               |
 |      -> ingress normalization: ClientInfo (forwarded headers, FastCGI params) --fail--> 400   |
 |      -> Envelope { connection, seq, profile, tag, lane, client, arrived, deadline }           |
 |      -> Service::head -> Proceed(policy) | Refuse | Upgrade                                   |
 |      -> Admit::admit --shed--> busy refusal, close signal, done(Shed)                         |
 |      -> Checkpoint(Admitted) --deny--> refusal                                                 |
 |      -> 100-continue if expected -> body per policy (request deadline, minimum rate)          |
 |   RequestEnd      -> CHECKPOINT B: control line -> Checkpoint(BeforeDispatch)                  |
 |                   -> Dispatch::run -> Service::call                                           |
 |      -> Done      -> CHECKPOINT C: control line, Checkpoint(BeforeReply) -> engine encodes     |
 |                      into OutBuf -> pushed whole into net-io Output -> Step::Write            |
 |      -> Deferred  -> Step::Park { until: reply deadline } ... on_wake -> as Done              |
 |   on_writable     -> done(), Admit::release -> next request (pipelined input) or idle         |
 |   idle            -> CHECKPOINT D: control line; close if draining, past age, or over count    |
 +-----------------------------------------------------------------------------------------------+
       |
 on_close(reason) -> EndReason -> Observer -> engine and buffers back to the worker pools
```

Order rules that make classes of mistakes impossible:

1. No request byte beyond the head is processed before `Admit` admitted the request. A slow or half-sent head never holds an admission slot.
2. `Service::call` never runs for a request that failed ingress normalization, was refused by `head`, was not admitted, or was denied by `Checkpoint`.
3. A refusal skips every later step and goes straight to the engine's refusal bytes and the close signal.
4. `done` runs exactly once for every request that reached `head`, on every path (drain, timeout, peer close, kill, `Stopping`).
5. A reply is pushed into net-io's output whole before the session returns `Step::Write`, so the gate's egress check and a `Checkpoint` denial can never split a reply.

### 8.4 The connection state machine

The state machine lives in `conn/` and is written against events and actions, not against net-io: its inputs are "bytes arrived", "output flushed", "deadline passed", "woken with a completion", "peer closed", and "closing with reason"; its outputs are "read", "write these bytes", "park until", "set deadline", "close", "abort". The net-io session is a thin translation (`conn/session.rs`). Tests drive the machine with scripted events and a manual clock, so every deadline and ordering rule is deterministic and runs without sockets.

| State | Entered when | Deadline (net-io mechanism) | Leaves to |
|---|---|---|---|
| `AwaitHead` | first request: on open; later requests: after the previous reply | first request: `head_timeout` from accept (exchange deadline); later: keep-alive idle (net-io idle timeout, phase `Idle`) | `ReadHead` on first byte; closed on deadline (quiet) |
| `ReadHead` | first byte of a head | `head_timeout` from that byte (exchange deadline, total, never extended by input) | `HeadDone`, `Refusing` |
| `HeadDone` | engine reported a head | `request_timeout` from the first head byte | `Refusing`, `ReadBody`, `Dispatching`, `Upgrading` |
| `ReadBody` | body policy `Buffer`, `Stream`, or `Discard` | `request_timeout`; net-io's minimum inbound rate | `Dispatching`, `Refusing` |
| `Dispatching` | request complete (buffered) or head (streaming) | `request_timeout` | `Writing`, `Parked`, `Refusing` |
| `Parked` | `Outcome::Deferred` | `reply_timeout` (net-io park deadline) | `Writing`, `Refusing` (503, or 504 per engine) |
| `Writing` | reply pushed | `write_stall` (net-io write deadline) and the minimum outbound rate | `AwaitHead`, `Lingering`, closed |
| `Upgrading` | the service accepted an upgrade | `write_stall` for the 101 | `Upgraded` |
| `Upgraded` | new engine in the slot | the new engine's profile limits | closed |
| `Refusing` | any refusal | `write_stall` | `Lingering`, closed |
| `Lingering` | closing reply sent with unread input | net-io graceful linger | closed |

Drain overlays every state: `AwaitHead` closes at once (net-io closes idle connections); every other state continues with the close signal set; at the drain deadline net-io kills what remains.

At most one serve-net deadline exists per connection at a time (the exchange or park deadline), on net-io's per-worker timing wheel, so timer memory is bounded by the connection cap.

### 8.5 Ingress normalization

#### 8.5.1 `ClientInfo`

| Field | Direct | PROXY | Forwarded headers | Unix socket | FastCGI |
|---|---|---|---|---|---|
| address | socket peer | PROXY source (v2 `LOCAL`: socket peer) | walk result (8.5.2) | as the inner mode | `REMOTE_ADDR` |
| port | socket peer port | PROXY source port | `Forwarded for=` port if present, else 0 | inner mode | `REMOTE_PORT`, else 0 |
| scheme | TLS on: `https`, else `http` | `PP2_TYPE_SSL` when `trust_scheme`, else the listener's declared scheme | `X-Forwarded-Proto` / `proto=` when `trust_scheme`, else declared | inner mode | `HTTPS=on` or `REQUEST_SCHEME`, else declared |
| authority | the request's `Host` or absolute-form authority | same (`PP2_TYPE_AUTHORITY` when `trust_host`) | `X-Forwarded-Host` / `host=` when `trust_host`, else the request's | same | `HTTP_HOST`, else `SERVER_NAME:SERVER_PORT` |
| hops | 0 | 1 | trusted entries skipped plus 1 | inner mode | 1 |
| ingress | `Direct` / `DirectTls` | `ProxyProtocol` | `Forwarded` | `Unix` | `FastCgi` |
| peer | socket peer, always kept | same | same | peer credentials | same |

The declared scheme is a per-listener setting (`ListenerSpec::scheme(Scheme::Https)`) for a front end that terminates TLS and sends nothing about it; it defaults to `Http`, and `build` warns when a proxy listener leaves it at `Http` with `trust_scheme` off.

#### 8.5.2 The trusted walk

Input: the socket peer `p`, the trusted list `T`, the configured header `H`, `max_hops`.

```
 if p not in T                         -> client = p; header ignored; hops = 0
 values = every field line of H, joined in order (RFC 9110 section 5.3 list semantics)
 if values is empty                    -> MissingHeader: Refuse (400, default) | UsePeer
 entries = split on ',' (Forwarded: outside quoted strings), trim OWS, empty elements skipped
 walked = 0
 for e in entries, right to left:
     walked += 1; if walked > max_hops -> refuse (400)
     addr = parse(e)                    -> malformed: refuse (400)
         X-Forwarded-For: an IPv4 or IPv6 literal, optional brackets for IPv6, no port
         Forwarded for=: token or quoted string; "[v6]:port", "v4:port", "unknown",
                         obfuscated "_name" (RFC 7239 section 6.3) -> stop: client unknown
     if addr in T                       -> continue
     else                               -> client = addr; done
 all entries trusted                   -> client = leftmost entry
```

- A walk that stops at `unknown` or an obfuscated identifier gives `ClientInfo::addr() == None` and `is_unknown() == true`; `UnknownClient::Refuse` turns that into a refusal.
- IPv4-mapped IPv6 entries are normalized before the trust test, so `::ffff:10.0.0.1` cannot pass as untrusted or escape a ban.
- Zone identifiers (`fe80::1%eth0`) are refused: they name a local interface, never a remote client.
- Work is linear in the header length and bounded by `max_hops` and the engine's header budget. The parser never allocates: it walks the engine's borrowed field bytes from the end.
- The walk is written against a small internal trust predicate (`contains(IpAddr) -> bool`), implemented for `net_io::TrustedProxies`, so the module has no OS dependency and is fuzzed without sockets.

#### 8.5.3 FastCGI mapping

fcgi-net maps the parameters to an HTTP-shaped request (method, target from `REQUEST_URI` or `SCRIPT_NAME` + `PATH_INFO` + `QUERY_STRING`, fields from `HTTP_*`, `CONTENT_TYPE`, `CONTENT_LENGTH`). serve-net's FastCGI adapter presents that as the same `HttpRequest` the http1 adapter produces and takes the client facts from 8.5.1. `REMOTE_ADDR` is believed only because the listener accepts only trusted front ends (rule V-3). Under mod_fcgid one process gets one request at a time, so serve-net answers `FCGI_GET_VALUES` with `FCGI_MPXS_CONNS=0` and `FCGI_MAX_REQS` equal to the profile's in-flight cap; multiplexed FastCGI connections are after 1.0.

### 8.6 The engine slot

**Families.** A family is a set of engines that produce the same request view. The HTTP family (http1, fastcgi, h2) produces `HttpRequest`; that is what makes "one normalized request regardless of ingress" a type fact. A custom family (a database wire protocol) defines its own request and reply types.

**Static dispatch.** The slot is an enum with one variant per compiled-in engine plus one generic variant (`Custom(C)`, where `C = NoCustom` is uninhabited unless the owner adds a family). A `match` on a value fixed per connection is predicted by the CPU (about 1 ns [est.]); no trait objects on the hot path. An upgrade replaces the variant in place.

**Input.** net-io reads into its pooled `Input` buffer and calls the session with a borrowed view. Engines that own a buffer (http-net's `ServerConn`, ws-net, fcgi-net) are fed from that view and the session consumes what they took, so each byte is copied once (about 10-30 ns per KiB [est.]). Removing that copy needs an engine that parses from a caller's buffer; it is idea I-3 (section 13), measured at 0.6.

**Request heads.** The request view borrows from the engine's buffer. Inline dispatch (the default) needs nothing more. Work that must outlive the borrow (deferred or offloaded) takes a `DetachedHead`: an owned, `Send` copy of the head bytes and spans made from pooled vectors through http-net's `copy_into` (one copy of the head, typically under 1 KiB, about 20-60 ns [est.]). The head is copied, not swapped, because the connection buffer still holds pipelined input and the body window (D-024). Bodies and WebSocket messages that outlive the call use net-io's O(1) `Input::swap` where the engine allows it.

**Output.** Engines encode into an `OutBuf`: a pooled, per-worker byte buffer bounded by `max_pending_output`. The session pushes the whole reply into net-io's `Output` before returning `Step::Write` (rule 5 of 8.3). Static bodies go straight to `Output::push_static` with no copy; a full body above 4 KiB goes after the head with `respond_head_only`, so it is copied once, into net-io's pool. An `OutBuf` is zeroed on return when the profile wipes buffers.

**Upgrades.**

```
 Service::head returns HeadAction::Upgrade(target)
   -> serve-net validates the handshake through the target engine (ws-net) before anything is written
   -> engine writes the switch response (101)
   -> remaining_input(): bytes of the new protocol that already arrived
   -> slot replaced (ws-net engine with the target's limits), leftover bytes fed first
   -> deadlines and limits switch to the target profile
   -> HttpService::upgraded(envelope, conn) owns the conversation
```

`Upgrade: h2c` is never honoured; the request is served as HTTP/1.1 (RFC 9110 lets a server ignore `Upgrade`; RFC 9113 section 3.1 deprecates the h2c token; h2c upgrades forwarded by proxies are a known access-control bypass). A 2xx to `CONNECT` is refused unless a profile allows tunnels (after 1.0).

**ALPN.** With TLS, net-io copies the negotiated protocol into `ConnectionInfo::tls`. serve-net maps `http/1.1` to http1, `h2` to h2 (feature `h2`), anything else to the profile's custom engine if it declared that protocol id; otherwise the connection closes (`EndReason::NoEngine`). The protocols offered to the TLS layer come from the profile's engines, so a profile without h2 never offers `h2`.

**Several requests per connection.** HTTP/2 multiplexes; FastCGI can. `Envelope` and `ReplyToken` therefore never assume one request per connection: a request is identified by connection id plus `RequestSeq`.

### 8.7 The hand-off

The whole contract between serve-net and what runs above it is five calls per request, in this order:

| Call | When | May | Must not |
|---|---|---|---|
| `head(&head, &mut Envelope) -> HeadAction` | head complete, before admission and body | choose the lane and body policy, refuse, ask for an upgrade, store one word in the envelope (`set_user_word`) | block, read the body |
| `Admit::admit` (serve-net) | after `head` | admit or shed | |
| `Checkpoint::check` (serve-net) | after admission, before dispatch, before the reply | deny or kill | |
| `call(&request, &Envelope, &mut HttpReply) -> Outcome` | body complete (or head, for streaming) | answer, defer, close | keep borrowed request data past return (use `detach_head`) |
| `done(&Envelope, &Finished)` | exactly once, after the last reply byte was handed to net-io or the request ended any other way | return per-request resources, record metrics | fail (it returns `()`) |

Plus `upgraded(&Envelope, UpgradedConn)` for upgrades. A wrapper maps its own pipeline onto these: take its per-request slot in `Admit`, link it through the envelope's user word, run its pipeline in `call`, return and wipe the slot in `done`.

### 8.8 Admission and lanes

**Connection level, two tiers (D-013).** serve-net's soft caps (global, per listener, per profile) are checked in `SessionFactory::open`. Over a soft cap the session writes the busy refusal (503 with a jittered `Retry-After` and the close signal) from `on_open`, before reading anything, and closes. net-io's hard caps are set above the soft caps by a headroom (default one eighth of the soft cap, at least 16); beyond them net-io resets the connection without involving serve-net. Normal overload therefore gets a clean answer a proxy can relay, and a flood large enough to pass the headroom costs one reset per connection. Counters: one `AtomicU32` per profile and one global, one add at open and one subtract at close (two atomics per connection, never per request).

**Request level.** `Admit::admit(&self, worker, &Envelope) -> Result<Admitted, Shed>` runs after `head`; `release(worker, Admitted)` runs after `done` on every path. Both run on the worker that owns the connection (net-io calls a session only on its worker), so per-worker state written by one worker needs no read-modify-write: `InFlightCap` keeps one cache-line-padded counter per worker per profile, read and written with plain relaxed loads and stores (no lock, no contended atomic). Per-profile caps are per-worker shares (`cap / workers`, rounded up, at least 1). On the blocking driver each worker serves one connection at a time, so the per-worker cap is 1 by construction.

**Lanes.** `net_io::Lane(u8)`, lower is more important (D-010). The profile gives the default; `head` may change it. `InFlightCap::reserve(lane, percent)` reserves a share of each worker's cap for one lane; a request takes from its own lane's reserve first, then the shared pool; lanes without a reserve use only the shared pool, so they can never take reserved slots. Under `Shed { from_lane }` requests in that lane and every less important one are refused.

**Retry-After jitter.** Each busy refusal adds a jitter in `[0, base)` seconds from a per-worker xorshift state seeded at start (not secret; it only spreads retries). Base 1 s.

### 8.9 The control line

serve-net uses net-io's `ControlLine` trait and `ControlState` rather than a second control type (D-009): one line, one epoch, read by net-io per loop iteration and by serve-net at its request checkpoints. The owner passes it once (`ServerBuilder::control(Arc<C>)`); serve-net hands the same `Arc` to net-io. A checkpoint is `epoch()` (one acquire load) compared with the epoch the worker saw last; only when it moved does serve-net read `state()`.

| State | net-io does | serve-net does |
|---|---|---|
| `Normal` | accepts | admits per `Admit` |
| `Shed { from_lane }` | refuses new connections in those lanes; `pressure()` reports 1.0 | refuses requests in those lanes (busy refusal); every response carries the close signal |
| `Lockdown` | refuses new connections on listeners not marked `lockdown_allowed` (serve-net marks critical profiles' listeners) | refuses requests on profiles not marked critical |
| `Draining` | closes the door and drains with the line's deadline | close signal on every response; `DrainReport` counts |
| `Stopping` | kills every connection | `done` for every open request with `RequestEnd::Killed` |

serve-net does not hand the owner's line to net-io as it is: it hands a merged line, the owner's line plus serve-net's own drain state (D-032). The merged epoch is the sum of both epochs (each only grows), the state is the stricter of the two, the deadline the earlier. `DrainHandle::drain(deadline)` sets serve-net's half to `Draining` with that deadline and wakes every worker, so net-io drains with exactly that deadline and `Running::wait` returns its report, whatever line the owner uses (including `NoControl`, whose epoch is a constant 0, so the merged read is still one load). Two acquire loads cost about 1 ns on x86-64 [est.], inside NFR-11.

### 8.10 Deadlines and limits, mapped

| serve-net value | Default | Implemented by |
|---|---|---|
| `head_timeout` | 10 s, 100 ms to 300 s | exchange deadline from accept (first request) or first byte (later requests) |
| `request_timeout` | 30 s, at least `head_timeout`, at most 1 h | exchange deadline from the first head byte to the end of the body |
| `reply_timeout` | 30 s | `Step::Park { until }` |
| keep-alive idle | 20 s direct, 60 s behind a front end | net-io `idle_timeout` per listener |
| `write_stall` | 30 s | net-io `write_timeout` per listener |
| `min_rate` | 256 B/s over 10 s | net-io `MinRate` per listener (inbound while receiving, outbound while sending) |
| `max_pending_output` | 256 KiB | net-io `output_budget` per listener, plus serve-net's own bound on queued pipelined replies |
| `max_deferred_per_worker` | 4,096 | net-io `completion_queue` |
| `linger` | 2 s, 64 KiB | net-io `graceful_linger` |
| soft `max_connections` | blocking: worker count; reactor: 10,000 | serve-net (8.8); net-io's cap set above it |
| `max_body` | 1 MiB | the http1 engine's `max_body` (the smaller of the two wins) |
| engine limits | http-net defaults | `Limits::engine_limits` |
| any other transport limit | net-io defaults per driver | `ServerBuilder::transport_limits`, `ListenerSpec::transport_limits` |

On a request deadline the session writes the engine's timeout refusal (408) if no byte of a response has left, then closes; net-io's own deadlines close abortively with their own reasons. The head deadline is armed from accept for the first request, so a client that connects and sends its first byte late is closed earlier (idea I-1, in effect from 0.3).

**Keep-alive under pressure (blocking driver).** Above `under_pressure_at` of busy threads (default 0.75) the idle timeout for a connection returning to idle is shortened to `under_pressure` (default 2 s); above 0.9 every response carries the close signal. The shortened idle uses net-io's `SessionContext::set_idle_timeout`, set at each response (`None` restores the listener's value below 0.75).

### 8.11 Workers

`Workers::blocking(threads)` and `Workers::reactor(workers)` choose net-io's driver and worker count; `Workers::auto()` picks net-io's `Auto` (the reactor where net-io provides it, from net-io 0.5; the blocking pool before). Blocking: a connection holds a thread for its life, which is why keep-alive shortens under pressure. Reactor: one worker per core, each owning its connections; deferred completions through net-io's per-worker completer.

### 8.12 Memory

| Object | Pool | Bound | Held by an idle connection? |
|---|---|---|---|
| net-io read buffer | net-io, per worker | net-io read classes (16 KiB, growing to 64 KiB) | reactor: no; blocking: yes (the thread's) |
| engine state (`ServerConn`) | per worker free list | the engine's limits (64 KiB buffer with http-net defaults) | no: `shrink_idle` releases the buffer while idle |
| `OutBuf` | per worker | grows to `max_pending_output`, shrinks to 16 KiB on return | no |
| body buffer (`Buffer` policy) | per worker | the request's `max_body` | no |
| detached heads | per worker | the engine's head budget | only while deferred |
| connection record | inside the session | fixed (about 300 bytes [est.]) | yes |
| deferred-reply slot | one per connection that ever deferred, reused | fixed | yes, after the first deferral |

`wipe_buffers` (per profile, on by default) zeroes the used length of every serve-net buffer returned to a pool and turns on http-net's request wipe, matching net-io's own default (D-021). Cost about 50-100 ns per 2 KiB [est.].

### 8.13 Drain, the door, and restarts

**close_door.** net-io's `close_door` stops accepting and keeps the listening sockets open until shutdown, so connections queued in the backlog stay for a process that holds the same socket. There is no separate "keep for hand-off" mode (D-016).

**Hand-off restart.**

```
 supervisor holds :443 (one socket)
 1. supervisor starts NEW with the socket (descriptor passing, net-io)
 2. NEW: build -> bind (ListenerSpec::handed_off) -> open -> Notify::ready -> supervisor
 3. supervisor tells OLD to retire (its own channel; serve-net is not involved)
 4. OLD: close_door -> drain(deadline) -> Notify::stopping
 5. OLD: in-flight requests finish; idle keep-alive connections close (clients reconnect to NEW)
 6. OLD exits; the supervisor keeps the socket
```

Between 2 and 4 both processes accept from the same backlog; each connection belongs to exactly one of them. serve-net never uses separate `SO_REUSEPORT` sockets for restarts: on Linux each has its own accept queue, and connections queued on a closed one are reset [verified by the restart test before 0.4 ships].

**systemd without a supervisor.** Socket activation gives the same shared-socket property across restarts; `FDSTORE=1` keeps sockets in the manager during a restart (after 1.0; needs descriptor passing over the notify socket, which is net-io's).

**drain(deadline).** serve-net sets its drain flag and calls net-io's `drain`: the door closes, idle connections close at once, sessions see `draining()` and set the close signal, net-io kills what remains at the deadline. The `DrainReport` combines net-io's connection counts with serve-net's request counts.

### 8.14 Hot reload

```
 reload(next):
   1. validate(next) with every rule of 9.3           fail: Err(ConfigErrors), nothing changed
   2. diff listeners by name: added, removed, changed (address or source changed = removed + added;
      ingress, trust, profile, limits changed = in place through snapshots)
   3. bind every added listener (door closed)          fail: close only the new ones, Err
   4. Notify::reloading(monotonic_usec)
   5. publish snapshots: profile table, per-listener runtime (ingress, trust, profile id), limits
   6. open the door on added listeners
   7. removed listeners: close their door; their connections drain with the drain deadline
   8. Notify::ready(); Observer::reloaded(summary)
```

Snapshots are cached per worker (`SnapshotReader`) and refreshed at the next checkpoint. Steps 3, 6, and 7 need net-io to add and remove listeners on a running server, which its 0.2 API does not offer (requested, section 12); changes to profiles, limits, and trust lists need nothing from net-io.

### 8.15 Profiles

A profile is the answer to "connections on this listener use this engine, this lane, this budget, these limits". serve-net's `Profile` holds only what serve-net uses, plus an opaque `tag: u8` that a wrapper reads back from the envelope.

| Field | Use |
|---|---|
| `id: ProfileId(u8)` | dense, `0..count`, at most 255 profiles (`ProfileId::MAX` reserved) |
| `tag: u8` | opaque; copied into every envelope |
| `engine: EngineChoice` | default engine and ALPN offer list |
| `lane: Lane` | default lane |
| `budget: Budget` | soft `max_connections`, `max_in_flight`, dedicated workers (0.5) |
| `limits`, `keep_alive` | overrides of the server values |
| `critical: bool` | admitted under `Lockdown`; its listeners marked `lockdown_allowed` |
| `wipe_buffers: bool` | zero buffers on return (default on) |
| `body: BodyPolicy` | default body policy before `head` changes it |

A single-service install has one profile (created with defaults if none is added), or two (a public and an admin listener).

### 8.16 Readiness

`SystemdNotify` reads `NOTIFY_SOCKET` once at construction and sends one datagram of newline-separated assignments per call (`READY=1`, `RELOADING=1` with `MONOTONIC_USEC=`, `STOPPING=1`, `STATUS=`, `WATCHDOG=1`, `EXTEND_TIMEOUT_USEC=`). Path sockets use `UnixDatagram::send_to`; `@name` uses `SocketAddrExt::from_abstract_name` and `send_to_addr` (stable since Rust 1.70). The manager reads sender credentials itself; serve-net sends no ancillary data. Failures go to the observer and never stop the server. On Windows and macOS `from_env()` returns `None`; the Windows service status is the same moments through the `Notify` trait, implemented outside serve-net because it needs FFI (OD-6).

`MONOTONIC_USEC` must be the raw `CLOCK_MONOTONIC` value, which `std::time::Instant` does not expose, so `Notify::reloading` takes it as a parameter supplied by the owner (OD-7); a source in net-io or sys-lib is requested.

### 8.17 Observability

`Observer` has one method per request-level event, each with an empty default body, and serve-net is generic over it, so `NoObserver` inlines to nothing. Transport events (listener opened, accepted, refused, accept errors, descriptor pressure, kills, egress denials, closes) are net-io's and go to the owner's net-io event sink, which serve-net passes through and taps for health (D-012). `Running::stats()` is always available (D-033): serve-net keeps a few request counters per worker, cache-line padded and written only by their worker with relaxed stores, summed on request, so the hot path pays one local increment per counter (about 1 ns [est.]).

`health()` is computed on request from: listeners accepting (net-io accept-error and listener-failed events within `accept_failure_window`), workers alive (each worker's progress counter moved since the last call, or the worker is idle), overload (refusal rate over the last interval above 0.2), and drain state.

### 8.18 Errors

- `ServeError` (start-up and run-time): `Config(ConfigErrors)`, `Bind { listener, source: net_io::NetError }`, `Start(net_io::NetError)`, `Inherited { listener, reason }`, `HandOff { listener, reason }`, `Draining`, `Reload(ConfigErrors)`, `ReloadBind { listener, source }`. `#[non_exhaustive]`, `std::error::Error` with sources, `Display` names the listener and what to do.
- `ConfigErrors`: every `ConfigError { rule: RuleId, subject: Subject, message, hint }` found, sorted by subject; never empty.
- `EndReason` for connection ends: serve-net's own reasons, and `Transport(net_io::CloseReason)` for every end net-io decided.
- No error or event carries request bytes or header values (they may hold credentials): they name the rule and the listener or profile only.

---

## 9. Security

### 9.1 Trust boundaries

| Boundary | Untrusted side | serve-net's job |
|---|---|---|
| the network peer | every byte, every timing, every connection count | request deadlines, request limits, soft caps, admission, refusal (transport deadlines and hard caps are net-io's) |
| the front end (proxy, FastCGI process manager) | trusted only when its address or credentials are on the list | believe its client facts only then; refuse to listen where untrusted parties can reach a trusting listener |
| the service | trusted code that may be slow, panic, or forget work | deadlines on deferred replies, bounded queues, `done` on every path, panic policy |
| the owner's configuration | may be wrong | refuse insecure and inconsistent configurations at build and reload |
| other processes on the host | may connect to Unix sockets or the notify socket | socket modes, peer credentials; notify is send-only |

### 9.2 Threats

Each test is an attack test that must fail to get through. Costs are per request unless stated; [est.] until measured.

| Id | Threat | Defence | Test | Cost |
|---|---|---|---|---|
| T-1 | Slowloris: a head sent one byte at a time | total head deadline from the first byte (from accept for the first request), never extended by input; net-io's minimum rate | `test_head_trickle_one_byte_per_second_closed_at_deadline` | one exchange deadline per request (wheel insert about 20 ns [est.]) |
| T-2 | Slow body: a large declared body sent slowly | request deadline plus the minimum rate | `test_body_below_min_rate_closed` | one meter update per read (net-io) |
| T-3 | Slow read: replies pile up while the client does not read | net-io write deadline and outbound minimum rate; `max_pending_output` stops input processing | `test_client_never_reads_connection_killed_after_stall` | one meter update per write (net-io) |
| T-4 | Idle keep-alive hoarding | idle timeout; adaptive keep-alive on the blocking driver; idle connections hold no buffers on the reactor; caps | `test_idle_flood_blocking_pool_shortens_keep_alive` | none per request |
| T-5 | Connection flood | the owner's gate, net-io's hard caps, serve-net's soft caps with a busy refusal written without reading; a full cap sheds the oldest connection that has not spoken past `silent_grace` before it refuses (D-131) | `test_connection_cap_plus_one_gets_503_without_read`, `test_loopback_silent_connections_make_room_for_a_real_client` | two atomics per connection; with shedding one allocation of 88 bytes and one uncontended lock at accept, one compare-and-swap at the first head |
| T-6 | Pipelining flood | `max_pipelined_per_wake`, `max_pending_output` back-pressure, requests per connection | `test_10k_pipelined_requests_bounded_memory_and_fair` | none |
| T-7 | Request smuggling through framing ambiguity | http-net refuses every ambiguous message; after any parse error one refusal and close; serve-net never re-frames or forwards | http-net's smuggling corpus run end to end through serve-net | none beyond http-net |
| T-8 | Desync after an early response with an unread body | the connection closes after a response sent before the body was read | `test_early_reply_unread_body_closes` | none |
| T-9 | Spoofed client address through forwarded headers | headers used only from trusted peers; right-to-left walk; first untrusted entry wins | `test_xff_from_untrusted_peer_ignored`, `test_xff_left_injection_not_used` | walk under 100 ns for 3 entries [est.] |
| T-10 | Spoofed client address through PROXY | net-io accepts PROXY only from trusted peers and requires it from them; serve-net checks the listener's own list | `test_proxy_listener_untrusted_peer_closed_before_read` | once per connection |
| T-11 | Trust list too broad | refused at build (V-4, V-5) | validation tests | none at run time |
| T-12 | Proxy or FastCGI port reachable from the internet | refused at build unless loopback, private, or local; override needs a reason and is reported (V-1) | `test_build_proxy_listener_public_bind_refused` | none |
| T-13 | Forwarded header trusted on a direct listener | refused at build (V-2) | validation test | none |
| T-14 | Header-list parsing DoS | the engine's header budget bounds bytes; `max_hops` bounds the walk; linear scan from the end | fuzz target `forwarded`; `test_xff_1000_entries_refused_at_hop_limit` | bounded |
| T-15 | IPv4-mapped IPv6 to dodge a trust rule or a ban | normalization before every trust test and in `ClientInfo` | `test_mapped_v6_trusted_as_v4` | a few ns |
| T-16 | Zone identifiers or malformed literals in headers | refused (400) | fuzz and unit tests | none |
| T-17 | Scheme or host spoofing | taken only from trusted peers and only when enabled; values validated | `test_xfp_from_untrusted_ignored`, `test_xfh_invalid_authority_refused` | a few ns |
| T-18 | Unix-socket hijack by another local user | mode `0o660` default, world-writable refused (V-9), peer credential allowlist | `test_unix_peer_wrong_uid_closed` | once per connection |
| T-19 | FastCGI `REMOTE_ADDR` forgery | FastCGI listeners accept only trusted peers; `FCGI_WEB_SERVER_ADDRS` honoured | `test_fastcgi_untrusted_peer_closed` | once per connection |
| T-20 | h2c upgrade smuggling through a proxy | `Upgrade: h2c` never honoured; only upgrades the service accepted in `head` | `test_upgrade_h2c_served_as_http11` | none |
| T-21 | Upgrade to an unexpected protocol or an invalid WebSocket handshake | the service must accept the target; ws-net validates the handshake before 101 | `test_ws_bad_key_refused_400` | none |
| T-22 | `Expect: 100-continue` used to commit the server to a huge body | 100 sent only after the head decision and admission; declared length checked first | `test_expect_continue_shed_gets_503_no_100` | none |
| T-23 | Admission bypass: a slow head holds a slot | the slot is taken only after the head is complete | `test_partial_head_holds_no_admission_slot` | none |
| T-24 | Overload collapse | `InFlightCap`, busy refusal in microseconds, jittered `Retry-After`, keep-alive closed under shed | overload test (NFR-6) | about 1-2 µs per refusal [est.] |
| T-25 | Low-priority flood starves health checks and administrators | reserved lanes; critical profiles under `Lockdown`; dedicated workers per profile | `test_bulk_flood_critical_lane_still_admitted` | an array index |
| T-26 | Deferred-reply leak | `reply_timeout`; `max_deferred_per_worker`; a dropped token closes the connection with 500 | `test_token_dropped_connection_closed_500`, `test_deferred_cap_plus_one_refused` | none |
| T-27 | Offload queue growth | bounded `OffloadPool::try_submit`; full means busy refusal | `test_offload_full_refused_503` | none |
| T-28 | Revoked request still answered | `Checkpoint` after admission, before dispatch, and before the reply; the owner's gate before every write | `test_checkpoint_deny_before_reply_no_bytes_of_reply` | `NoCheckpoint`: zero |
| T-29 | Drain abuse: a request kept open to block shutdown | drain deadline then abortive close | `test_drain_deadline_kills_slow_request` | none |
| T-30 | Restart window refuses or resets connections | shared-socket hand-off; no separate reuse-port sockets across processes | T-RST: steady load through a restart, zero errors; kill at every step | none per request |
| T-31 | Reload to an insecure configuration | the same validation on reload; all-or-nothing | `test_reload_public_bind_refused_old_config_kept` | none |
| T-32 | Descriptor exhaustion makes the accept loop spin | net-io's accept backoff; health `Degraded` from its events | `test_emfile_accept_backs_off_no_spin` (Linux) | none |
| T-33 | Memory growth from many connections or large replies | per-connection bounds, pooled buffers shrink on return, caps; nothing sized by input | soak (NFR-18), counting allocator | none |
| T-34 | Information leak in refusals | fixed generic refusal bodies; no `Server` field; errors carry no request bytes | snapshot tests of every refusal's bytes | none |
| T-35 | Log or metrics injection through client-supplied address strings | addresses parsed to `IpAddr`; observers never receive raw header bytes | review plus a test with control bytes in a forwarded header | none |
| T-36 | Secrets left in pooled buffers | `wipe_buffers` on by default | `test_wipe_buffers_pool_holds_only_zeroes` | 50-100 ns per 2 KiB [est.] |
| T-37 | A panicking service takes down a worker silently | `catch_service_panics` (unwind builds) or abort and restart; net-io closes a panicking session; health reports stalled workers | `test_panic_caught_500_and_done_called` | `catch_unwind` about 1-2 ns without a panic [est.] |
| T-38 | Notify-socket misuse | `NOTIFY_SOCKET` read once from the environment; only fixed assignments sent, never request data | unit test of the datagram bytes | none |
| T-39 | Hand-off socket substitution | net-io checks the sender's credentials and verifies every received socket; serve-net checks kind and name | `test_handed_off_wrong_kind_refused` | start-up only |
| T-40 | Timer flood | one serve-net deadline per connection on net-io's wheel, bounded by the cap | wheel property test (net-io), connection test | O(1) |
| T-41 | Cross-site WebSocket hijacking: a page on another site opens a WebSocket with the visitor's cookies (CWE-1385) | the target's `OriginPolicy`, same-origin by default, judged on the trusted authority before admission; 403, nothing switched | `origins::test_ws_cross_origin_page_is_refused_403`, `origins::test_ws_origin_is_judged_on_the_trusted_authority` | about 100 ns per upgrade [est.] |
| T-42 | Host against the TLS server name: a client asks the TLS layer for one host and the request for another, stepping around a policy the acceptor chose by name (client certificates per host) | on a listener serve-net decrypts, a request whose `Host` differs from the handshake's server name is answered 421 before `head`; `allow_sni_mismatch(reason)` per listener; the facts reach the service through `Envelope::tls` | `test_t42_host_that_differs_from_the_tls_server_name_is_misdirected`, `test_t42_allow_sni_mismatch_serves_and_shows_both_names` | one compare of two short strings per TLS request, about 10 ns [est.] |

### 9.3 Validation rules (build and reload)

| Rule | Refuses | Override |
|---|---|---|
| V-1 `PublicBind` | a TCP listener with `Proxy` or `FastCgi` ingress bound to an unspecified (`0.0.0.0`, `::`) or public address. Allowed without override: loopback (`127.0.0.0/8`, `::1`), private ranges (`10/8`, `172.16/12`, `192.168/16`, `fc00::/7`), link-local, Unix paths, descriptor 0, inherited and handed-off sockets | `allow_public_bind(reason)` |
| V-2 `ForwardedOnDirect` | forwarded-header trust on a `Direct` listener | none |
| V-3 `FastCgiTrust` | a FastCGI TCP listener with an empty trust list | none |
| V-4 `TrustWildcard` | any trust entry of prefix length 0 | none |
| V-5 `TrustTooBroad` | IPv4 entries shorter than /8, IPv6 entries shorter than /32 | `allow_broad_trust(reason)` |
| V-6 `TwoClientSources` | PROXY and forwarded headers both as the client-address source | none |
| V-7 `TrustEmpty` | a proxy listener with no trusted entries | none |
| V-8 `TrustParse` | a trust entry that is not an address or CIDR, or has host bits set (Tier 1 text only; typed lists are checked by net-io) | none |
| V-9 `WorldWritableSocket` | a Unix socket mode with write permission for others | `allow_world_writable(reason)` |
| V-10 `PeerCredentialsUnavailable` | a uid or gid allowlist on a platform without peer credentials | use `AnyLocalPeer` explicitly |
| V-11 `DuplicateName` | two listeners with one name | none |
| V-12 `BadName` | a name outside 1 to 64 bytes of `[a-z0-9._-]` | none |
| V-13 `ProfileIdReserved`, `ProfileGap` | `ProfileId(255)`; ids not dense from 0; two profiles with one id | none |
| V-14 `UnknownProfile` | a listener naming a profile that does not exist | none |
| V-15 `DeadlineOrder` | `request_timeout` below `head_timeout`; keep-alive idle 0 with keep-alive on | none |
| V-16 `DeadlineRange` | any value outside its documented range | none |
| V-17 `ZeroCap` | any connection or in-flight cap of 0 | none |
| V-18 `DuplicateBind` | two listeners on the same address or path | none |
| V-19 `DriverUnavailable` | a driver this build or platform does not provide | none |
| V-20 `ReloadWorkers` | a reload that changes `Workers` | restart instead |
| V-21 `DrainRange` | drain deadline 0 or above 1 h | none |
| V-22 `AlpnWithoutTls` | ALPN engine choice on a listener without TLS | none |
| V-23 `TlsOnFastCgi` | TLS on a FastCGI listener (front ends do not speak TLS to the application) | none |
| V-24 `SchemeTrustWithoutSource` | `trust_scheme` or `trust_host` with no source that can carry them | none |
| V-25 `AddressResolve` | a listener address that resolved to nothing | none |
| V-26 `TlsWithoutAcceptor` | a TLS listener when no TLS acceptor was given | none |

Warnings, which do not refuse: a proxy listener with `Scheme::Http` declared and `trust_scheme` off; `min_rate` 0; `catch_service_panics` in an abort build; `Offload` on the blocking driver; keep-alive idle under 5 s on a proxy listener (front-end reuse races); `Lockdown` configured with no critical profile; a removed last listener on reload.

### 9.4 What serve-net does not defend

- Floods larger than the link: upstream filtering is needed.
- Bytes already written cannot be recalled; buffered replies (the default) make the egress check see the whole reply first.
- A trusted front end that lies: serve-net believes trusted peers by definition.
- Application-level abuse (credential stuffing, scraping): the gate and the application.
- Kernel-level SYN floods: the OS and net-io (backlog, SYN cookies).

---

## 10. Performance

### 10.1 Targets

| Id | Measure | Target | Driver |
|---|---|---|---|
| P-1 | serve-net's own work per keep-alive request (null engine, null service, no system calls) | at most 150 ns p50 | reactor |
| P-2 | plaintext, keep-alive, one request per round trip, 256 connections | at least 1.2x hyper 1.x with hyper-util on tokio (multi-thread), same box, same strictness | reactor |
| P-3 | plaintext, pipelined 16 | at least 1.2x hyper | reactor |
| P-4 | connection churn (a new connection per request) | at least 1.2x hyper | reactor |
| P-5 | idle memory per keep-alive connection (100k idle) | at most 4 KiB excluding kernel buffers | reactor |
| P-6 | refusal cost under overload | at most 2 µs CPU per busy refusal [est.] | both |
| P-7 | admitted p99 under 10x overload | within 2x of unloaded p99 | reactor |
| P-8 | control checkpoint | at most 2 ns | both |
| P-9 | trusted walk, 3-entry `X-Forwarded-For` | at most 100 ns [est.] | both |
| P-10 | restart hand-off | 0 refused, 0 reset under steady load | both |
| P-11 | reload visible | next checkpoint; 0 dropped | both |
| P-12 | blocking driver plaintext keep-alive | at least equal to http-net `blocking::Server` with every serve-net defence on | blocking |
| P-13 | idle CPU | 0 wake-ups per second with no connections | both |
| P-14 | allocations per request after warm-up | 0 | both |

### 10.2 Competitors

hyper 1.x with hyper-util (the 20% reference; configure equal timeouts, since hyper has no idle timeout by default), actix-web 4.x (minimal handler), may-minihttp (reported separately as an upper bound: it does not apply serve-net's validation), nginx (`return 200`, the C reference for keep-alive and idle memory), h2o, and Pingora (restart behaviour and idle memory only). Every run: 30 s warm-up, 60 s measure, five runs, median and spread, p50 to p99.9 from a coordinated-omission-corrected load generator, server and load generator on separate machines or separate NUMA nodes. Laptop numbers only compare serve-net builds with each other.

### 10.3 Cost of each defence

| Defence | Cost |
|---|---|
| request deadlines | one exchange-deadline update per request on net-io's wheel (about 20 ns [est.]) |
| minimum rates, write deadline | net-io's (under 50 ns per check [est.]) |
| soft connection caps | two atomics per connection (5-20 ns [est.]) |
| `InFlightCap` | under 5 ns [est.] |
| control checkpoints (4 per request) | about 4 ns total when unchanged [est.] |
| `Checkpoint` with `NoCheckpoint` | 0 |
| trusted walk | under 100 ns for 3 entries [est.]; 0 on direct and PROXY listeners |
| `Date` field | under 5 ns (cached per second) [est.] |
| `wipe_buffers` | 50-100 ns per 2 KiB [est.] |
| buffered replies | one copy of the body into net-io's pool unless static |
| feeding the engine from net-io's buffer | one copy of each input byte, about 10-30 ns per KiB [est.] (idea I-3) |

A hot-path change runs the criterion benchmarks against the stored baseline; a regression over 5% blocks it.

---

## 11. Testing

| Layer | What | Where |
|---|---|---|
| unit | every function, every `Ok` and `Err` path, every validation rule, every `EndReason` | bottom of each file |
| simulated connection | the state machine driven with scripted events and a manual clock: every deadline, rate, ordering rule, and invariant, without sockets | `src/conn/` tests, `tests/sim_*.rs` |
| loopback integration | real sockets per ingress mode on Linux, macOS, Windows | `tests/ingress_*.rs` |
| interop | behind Apache `mod_proxy_http` (TCP and `unix:`), `mod_proxy_fcgi`, `mod_fcgid`, nginx `proxy_pass` and `fastcgi_pass`, nginx `stream` with `proxy_protocol on`, HAProxy `send-proxy` and `send-proxy-v2` | Linux CI containers, from 0.4 |
| property | the invariants below | proptest |
| fuzz | `forwarded_xff`, `forwarded_rfc7239`, `forwarded_proto_host`, `fastcgi_mapping`, `conn_sim`, `config` | cargo-fuzz, corpus outside the repository |
| concurrency | loom models: `Snapshot` publish against readers, the deferred-reply slot against the deadline, soft-cap counters at the boundary, drain against the last connection closing, two concurrent drains | `tests/loom_*.rs` |
| allocation | counting allocator for NFR-2 and P-14 | `tests/alloc.rs` |
| restart and drain | the T-RST harness: two processes, one socket, steady load, kill at every step | `tests/restart.rs` |
| soak and leak | 24 h mixed load; 100k open and close | scheduled job before 0.12 (the beta) |

**Ingress equivalence (FR-17).** One table of request cases (method, target, fields, body, client address and port, scheme, authority) is rendered into the wire form of each ingress (direct; PROXY v1 and v2; `X-Forwarded-For` behind one and two trusted hops; `Forwarded`; Unix socket with PROXY and with headers; FastCGI parameters as Apache and nginx produce them) and fed through serve-net with a recording service. The recorded request (method, path, query, fields excluding hop-by-hop and forwarding fields, body) and `ClientInfo` must be identical across ingresses for every case.

**Invariants.**

1. `done` is called exactly once for every request that reached `head`.
2. No service call without an admitted head and a `Pass` from `Checkpoint`.
3. No body byte is processed before admission.
4. Replies are written in request order on a connection.
5. Pending output never exceeds `max_pending_output` plus one reply.
6. Every connection ends with exactly one `EndReason`.
7. After a parse error, no later request on that connection reaches the service.
8. Admission counters return to zero when every connection is closed.
9. Deadlines are never extended by input.
10. With the default hooks, the event order is identical across the blocking and simulated reactor runs for the same script.

The complete edge-case list (listeners, ingress, deadlines, keep-alive, admission, hand-off, upgrades, drain, platforms, resources) is kept with the tests that implement it; every case named in the threats above has a test.

---

## 12. What serve-net needs from other crates

| From | Needs | Needed by | Status (2026-10-23) |
|---|---|---|---|
| net-io 0.3 | TCP listeners, the blocking driver, sessions, `Completer`, the control line, events, `Limits`, `Cidr` | serve-net 0.3 | net-io 0.2 design lock published; 0.3 in progress |
| net-io 0.3 | `TrustedProxies` in 0.3 rather than 0.4 (forwarded headers are a 0.3 ingress) | serve-net 0.3 | agreed: ships in net-io 0.3.0 (net-io D-081) |
| net-io | a per-connection idle timeout override in `SessionContext` (keep-alive shortened under pressure, FR-58) | serve-net 0.3 | agreed: `set_idle_timeout(Option<Duration>)` ships in net-io 0.3.0 |
| net-io | adding and removing listeners on a running server (reload, FR-55) | serve-net 0.4 | agreed for net-io 0.4.0 |
| net-io | per-listener trusted proxies for PROXY (today one list per server; serve-net checks the listener's own list itself) | serve-net 0.4 | agreed for net-io 0.4.0 |
| net-io or sys-lib | the raw monotonic clock value for `RELOADING=1` (OD-7) | serve-net 0.4 | agreed for net-io 0.4.0 |
| net-io 0.4 | PROXY, Unix sockets with peer credentials, the TLS seam with ALPN, inherited listeners, descriptor 0, hand-off | serve-net 0.4 | planned in net-io |
| net-io 0.5 | the reactor, Windows AF_UNIX | serve-net 0.5 | planned in net-io |
| http-net | reply reuse without allocation (OD-3) | NFR-2 | done: `Response::clear` (0.5), `write_head` with borrowed fields and the `Output` trait (0.5), `respond_head_only` (0.6) |
| http-net | a mode that parses from a caller's buffer (idea I-3) | 0.6 measurement | to request after measuring |
| fcgi-net 0.3 | the responder engine with the same feed and poll shape, the `cgi` mapping, configurable `GET_VALUES` answers | serve-net 0.4 | planned in fcgi-net |
| ws-net | `Connection::server()` with limits and the feed, poll, output shape | serve-net 0.4 | exists in 0.2 |
| tls-net | an acceptor on net-io's TLS seam | serve-net 0.4 (direct TLS) | planned |
| sys-lib | Windows service control (FFI) behind a `Notify` adapter | 0.12 | planned |

---

## 13. Ideas and experiments

At least one new defence idea per version, written as hypothesis, method, and expected cost.

| Id | Version | Hypothesis | Method | Expected cost |
|---|---|---|---|---|
| I-1 | 0.3 | Most slowloris tools send their first head byte late; a head deadline from accept (not from the first byte) for the first request closes them earlier | designed in; measure against a slowloris tool | none |
| I-2 | 0.3 | A two-tier cap (soft cap answered with 503, hard cap reset by net-io) gives proxies a clean answer under normal overload and keeps floods cheap | overload test with a proxy in front: count 502s versus 503s and server CPU per refused connection | two atomics per connection |
| I-3 | 0.6 | Feeding the engine from net-io's buffer costs one copy per byte; an engine that parses from the caller's buffer removes it and halves read memory per connection | benchmark B-5 with and without the copy (prototype on http-net's stateless parsers) | none if it works; an http-net API addition |
| I-4 | 0.4 | A client that sends a full head in one packet behaves differently from a tool; a "head arrived in N reads" count in `Finished` gives a gate a cheap strike signal | count reads per head; correlate with tool traffic | one integer per request |
| I-5 | 0.5 | Under shed, closing keep-alive is gentler than refusing heads; `Connection: close` alone may restore p99 before any 503 | overload experiments with both orders | none |
| I-6 | 0.6 | A per-worker "consecutive refusals" damper (shorter idle, smaller pipelining budget while refusing) keeps CPU for admitted work | A/B on the overload benchmark | a few ns per refusal |
| I-7 | 0.7 | An accept-time tarpit for peers over a strike threshold costs the attacker more than the server | delayed refusal through net-io's timing wheel, bounded count | one timer per tarpitted connection |
| I-8 | 0.8 | Front-end misconfiguration can be detected at run time (a trusted proxy that never sends the forwarded header, or sends private client addresses for every request) | observer event when ratios cross thresholds | sampled, off the hot path |
| I-9 | 0.9 | Kill-at-every-step restart testing finds hand-off windows the design missed | fault injection in the T-RST harness | test only |

---

## 14. Open decisions

All technical decisions are taken (section 16). None is open for James.

| Id | Question | Answer |
|---|---|---|
| O-4 | Approve `docs/API.md` as the 0.2 design lock | approved by James on 2026-10-29: "I approve ... serve-net's design lock PR #1 including publishing serve-net 0.2.0" |
| O-5 | Publish 0.2.0 to crates.io to claim the name (it was never published) | approved by James on 2026-10-29 in the same words; published with the 0.2.0 release |

The earlier O-1 (name), O-2 (core contract with the system kernel), and O-3 (publish 0.1.0) are closed: O-1 by use, O-2 by D-006 (serve-net has no core of its own; its owner calls the boot and shutdown steps of 3.4), O-3 by O-5.

---

## 15. Superseded plan text

The 0.1 plan described serve-net as a bundle of net-io, bouncer-io, and a protocol engine with a fixed security pipeline (inspection, authentication, identity checkpoint, authorization, body inspection, application, export inspection, egress), a CGI start mode, and a service core that registers with the system kernel. Those moved: the pipeline belongs to the application that wraps serve-net and is built on serve-net's hooks; the connection gate is installed on net-io by the owner; CGI is dropped; the owner calls serve-net's boot and shutdown steps directly. D-002, D-003, and D-005 are superseded by D-006.

---

## 16. Decision log

| Id | Date | Decision | Reason |
|---|---|---|---|
| D-001 | 2026-10-13 | serve-net is a generic engine with a protocol slot, not an HTTP-only server | one infrastructure for web, databases, and other services |
| D-002 | 2026-10-13 | Fixed pipeline slots; adapters fill them. **Superseded by D-006** | |
| D-003 | 2026-10-13 | bouncer-io is consulted, not flowed through. **Superseded by D-006** (a gate is installed on net-io; serve-net offers `Checkpoint`) | |
| D-004 | 2026-10-13 | All ingress modes normalize to one request type | nothing above serve-net depends on deployment |
| D-005 | 2026-10-13 | serve-net has a core that joins the system core. **Superseded by D-006** | |
| D-006 | 2026-10-23 | serve-net is the public, generic engine wrapped by its owners: no fixed security pipeline (it moves to the wrapping application, on serve-net's hooks), no dependency on bouncer-io, no CGI mode (persistent processes only; FastCGI covers shared hosting), no service core (the owner calls build, bind, open, close_door, drain) | the security order is the application's design; a per-request process loses every in-memory defence and costs 1-10 ms per request [est.]; one-way dependencies |
| D-007 | 2026-10-23 | serve-net runs on net-io's `Server`: its per-connection engine is a net-io `Session` built by a `SessionFactory`; net-io owns accept, workers, the door, transport deadlines, hard caps, kill, and drain mechanics; serve-net owns the protocol engine, request deadlines (through the exchange and park deadlines), admission, and the hand-off. No async runtime (approved exception to the REPS tokio clause) | net-io's 0.2 lock already provides the loops and their defences; running a second set of loops would duplicate them and split the drain and kill paths |
| D-008 | 2026-10-23 | The service is given at bind: `build() -> Built`, `Built::bind(service) -> Bound` (listeners bound, workers started, door closed), `Bound::open() -> Running`. Tier 2 shortcut `ServerBuilder::serve(service)` does all three | net-io needs the session factory (which holds the service) when it builds the server; the privilege-drop window between bind and open is kept |
| D-009 | 2026-10-23 | serve-net uses net-io's `ControlLine` trait and `ControlState` instead of its own `Control` trait and `Directive`; the owner passes one `Arc` and serve-net gives the same line to net-io. `Restrict` is net-io's `Lockdown`; `Drain` is `Draining`; `Stop` is `Stopping` | one control line and one epoch for the process; no mirroring between two types |
| D-010 | 2026-10-23 | Lanes are `net_io::Lane(u8)` (lower is more important), re-exported; no separate `LaneId` | the same lane value is compared by net-io at accept and by serve-net at admission |
| D-011 | 2026-10-23 | The owner's net-io `Gate` is passed through `ServerBuilder::gate`; the default is net-io's `AllowAll`, named in the documentation of every entry point that uses it. A denial is answered by the session's `on_denied` with the engine's refusal for the code | the gate is a transport concern; serve-net only formats the protocol's refusal |
| D-012 | 2026-10-23 | Transport events are net-io's (`EventSink`, passed through `ServerBuilder::events`, tapped by serve-net for health). serve-net's `Observer` carries request-level events only: listener, accept-error, and connection-refused events of the earlier sketch are dropped from it | one source per event; no duplicate counts |
| D-013 | 2026-10-23 | Two-tier connection caps: serve-net's soft caps (global, listener, profile) answer with the busy refusal before reading; net-io's hard caps sit above them by a headroom (default one eighth, at least 16) and reset | a 503 with `Retry-After` is relayed by proxies as 503 (a reset becomes 502); floods past the headroom stay cheap (idea I-2) |
| D-014 | 2026-10-23 | serve-net's `Limits` holds protocol budgets and the transport values it maps onto net-io per listener (8.10); every other transport limit is set with `ServerBuilder::transport_limits` / `ListenerSpec::transport_limits` taking `net_io::Limits`. `Limits` stays `Copy` with `const` setters | one place per limit; no second copy of net-io's table |
| D-015 | 2026-10-23 | No `AcceptPolicy`: accept batches and backoff are net-io's; `accept_failure_window` stays in serve-net for health | net-io implements the accept loop |
| D-016 | 2026-10-23 | No `CloseMode`: `close_door()` takes no argument | net-io's `close_door` keeps listening sockets open until shutdown and hand-off uses duplicated sockets, so "release" and "keep for hand-off" behave the same |
| D-017 | 2026-10-23 | Per-request deadlines use net-io's exchange deadline; deferred replies use `Step::Park { until }`; keep-alive idle uses net-io's per-listener idle timeout; on a request deadline the session writes the 408 refusal and closes gracefully | the deadlines run on net-io's timing wheel, one per connection, with no second timer system |
| D-018 | 2026-10-23 | Keep-alive idle defaults by ingress: 20 s on direct listeners, 60 s behind a proxy or FastCGI front end (OD-9) | the backend must outlive the front end's reuse window, or the front end reuses a closing connection and answers 502; browsers hold many idle connections to a direct server |
| D-019 | 2026-10-23 | Replies are encoded into a pooled `OutBuf` and pushed whole into net-io's `Output` before `Step::Write`; static bodies with `push_static`; large full bodies after the head with `respond_head_only` | the egress check and `Checkpoint` see the whole reply; one copy of a body at most |
| D-020 | 2026-10-23 | `ReplyToken` completes through net-io's `Completer` (`post(connection, token, value)`), with the reply moved into a per-connection slot reused across requests; `Busy` when the completer is full; `Expired` when the generation moved | the completer carries a `u64`, not the reply; one slot per connection keeps steady state free of allocation |
| D-021 | 2026-10-23 | `wipe_buffers` is on by default (per profile), and turns on http-net's request wipe | matches net-io's default (its D-027); request buffers may hold credentials |
| D-022 | 2026-10-23 | `Admit` takes `&self` and the worker id (`admit(&self, worker, env)`), with `prepare(&mut self, workers)` before the server starts; `InFlightCap` keeps single-writer per-worker counters | net-io calls a session only on its worker, so per-worker state needs neither a lock nor a contended atomic (NFR-12); a `&mut Worker` argument would need a lock per call |
| D-023 | 2026-10-23 | Tier 1 entry points take a closure `Fn(&HttpRequest<'_>, &mut HttpReply)` so its argument types are inferred; a type implementing `HttpService` goes through `Server::builder()...serve(service)` | a closure passed to a generic `S: HttpService` parameter cannot infer higher-ranked argument types, which would force annotations on every Tier 1 user |
| D-024 | 2026-10-23 | Detached heads are copied (http-net `copy_into` into pooled vectors), never swapped (OD-2) | the connection buffer still holds pipelined input and the body window; about 20-60 ns per head [est.] |
| D-025 | 2026-10-23 | The engine trait is feed-based (`feed`, `feed_eof`, `poll`), matching http-net, ws-net, and fcgi-net; serve-net feeds it from net-io's input view | every engine in the stack has this shape; a borrowed-input mode is idea I-3 |
| D-026 | 2026-10-23 | `Running` and `Bound` are not generic; the hook types live inside the session factory | the type a program holds stays `Running` (net-io made the same choice for `Server`) |
| D-027 | 2026-10-23 | `Running::drain(self, deadline)` consumes the server; `DrainHandle::drain` starts a drain from any thread and `Running::wait` returns its report; dropping `Running` without a drain closes everything at once (OD-21) | a `Drop` must not block for seconds; a consumed server cannot be used after its drain |
| D-028 | 2026-10-23 | `ClientInfo::peer()` returns `Option<SocketAddr>` (the socket peer when it is an IP socket); Unix peers are described by `peer_credentials()` | keeps `ClientInfo` `Copy` and under 64 bytes; net-io's `Endpoint` holds 108-byte path arrays |
| D-029 | 2026-10-23 | `ProxySource` is a struct with constructors (`forwarded_for`, `headers`, `proxy_protocol`) and setters (`trust_scheme`, `trust_host`, `max_hops`, `missing`, `unknown`), not an enum with struct variants | a `#[non_exhaustive]` enum with struct variants cannot be built outside the crate; constructors read as one line |
| D-030 | 2026-10-23 | A `testing` module calls a service with raw request bytes and returns the reply, without sockets | services built on serve-net need unit tests that run the real view and reply types |
| D-031 | 2026-10-23 | Open decisions of the specification answered: OD-1 public and generic (D-006); OD-2 copy (D-024); OD-3 resolved by http-net 0.5 and 0.6; OD-4 push on the reactor, a pull reader on the blocking driver; OD-5 a trait (net-io's, D-009); OD-6 Windows service control in sys-lib behind a `Notify` adapter; OD-7 `MONOTONIC_USEC` as a parameter; OD-8 no signals in serve-net (examples show the owner's stop channel; revisit at 0.9); OD-9 ingress-dependent idle (D-018); OD-10 refuse a trusted peer without the forwarded header by default; OD-11 abort in release builds, `catch_service_panics` for unwind builds; OD-12 per-worker reuse-port sockets when net-io offers them, decided by benchmark at 0.6; OD-13 net-io's `Clock` and `ManualClock` (no clock of serve-net's own); OD-14 lanes are net-io's `Lane` (D-010); OD-15 FastCGI multiplexing after 1.0; OD-16 blocking default 256 threads; OD-17 publish 0.2.0 after approval (O-5); OD-18 503 with `Retry-After` over the soft cap (D-013); OD-19 ignore `Upgrade: h2c`; OD-20 serve-net's own wipe (D-021); OD-21 immediate close on drop (D-027); OD-22 `Workers::auto()` follows net-io's `Auto`; OD-23 directives rewritten as hook-order invariants | each recommendation was checked against net-io's 0.2 lock and http-net 0.6 |
| D-032 | 2026-10-23 | serve-net hands net-io a merged control line: the owner's line plus serve-net's own drain state (epoch = sum, state = the stricter, deadline = the earlier). `DrainHandle::drain` sets serve-net's half and wakes the workers | net-io's `request_stop` carries no deadline; with the merged line a drain requested from any thread uses its own deadline, and the owner's line keeps working unchanged |
| D-033 | 2026-10-23 | `Running::stats()` is always available from per-worker single-writer request counters; no separate `Counters` observer | operators expect counts without installing anything; one local increment per counter is about 1 ns [est.] |
| D-034 | 2026-10-23 | Deferral: `reply.defer()` returns the token and `call` returns a plain `Outcome::Deferred`. Generic families fill a `Reply<F>` (their `Family::Parts` plus the link serve-net needs to defer it); `HttpReply` is `Reply<HttpFamily>` with HTTP methods | with `Outcome::Deferred(token)` a service could not both hand the token to another thread and return it; one wrapper gives every family deferral |
| D-035 | 2026-10-23 | `ListenerSpec` and `ServerConfig` are not `Clone` | a handed-off socket (`net_io::ListenerHandle`) is move-only; a reload configuration is built anew from the program's configuration |
| D-036 | 2026-10-23 | Refinements found while building 0.3 against http-net 0.6: `EngineEvent::Head` carries no value (the head is read with `Engine::head()`); `Engine` gains `declared_length`, `expects_continue`, `head_len`, `keep_alive`; `Family::engine` also takes the profile's limits; `Family::head` takes a `HeadContext` (the connection's client and the listener's ingress rules) and returns the request's client with the view; `Family::respond` takes the time as Unix seconds and returns the status; `Family::Parts: Default`; `ClientInfo::direct` is public | a generic head view may have drop glue, so a head carried inside the event would keep the engine borrowed past the point where serve-net writes refusals; ingress normalization belongs to the family because only HTTP has forwarded headers |
| D-037 | 2026-10-23 | Until net-io 0.3 is published, `src/net.rs` defines the handful of net-io items serve-net names (`Lane`, `ConnectionId`, `WorkerId`, `Cidr`, `TrustedProxies`, `ControlLine`, `ControlState`, `NoControl`, `SimpleControl`, `DriverKind`, `ProxyVersions`) with net-io's documented shapes; the day net-io 0.3 is on crates.io the module becomes `pub use net_io::{..}`. The 0.3 work stays on its branch until then | lets the 0.3 code that does not need net-io's behaviour be final and tested now, with no `path` dependency |
| D-038 | 2026-10-23 | `HttpService` and `Service<F>` require `Send + Sync`, not `'static`; `bind` requires `'static` | `testing::respond(&service, ..)` borrows a service; a running server still needs an owned one |
| D-040 | 2026-10-23 | The forwarded walk scans each line once from the right with no storage (quoted strings tracked by toggling, which is exact because a backslash inside a forwarding field is refused), and the client resolved at the head is passed to the second view built for the service call (`HeadContext::resolved`) | measured on a shared development machine: the walk went from about 204 ns to about 165 ns for a 3-entry `X-Forwarded-For`, it runs once per request instead of twice, and a 1,000-entry header costs the same as a 17-entry one (the scan stops at the hop limit) |
| D-039 | 2026-10-23 | The per-wake pipelining bound yields with `Step::Write` (flush, then `on_writable` continues with input already inside the engine) | the engine takes all buffered input at once, so returning `Read` would wait for bytes that may never come and stall buffered requests |
| D-041 | 2026-10-23 | The engine keeps its buffer between keep-alive requests; idle memory goes back through per-worker engine pools with the reactor driver (0.5), not through `shrink_idle` on every return to idle. A connection's output buffer starts at 1 KiB | releasing and reallocating the buffer would cost an allocation per keep-alive request; the counting-allocator tests prove zero allocations per request in steady state for GET, a 4 KiB POST, pipelined batches, and refusals |
| D-042 | 2026-10-23 | `testing::TestConnection` keeps one simulated keep-alive connection across requests (`new`, `with_profile`, `behind`, `send`, `send_into`, `is_open`) | service authors test keep-alive and pipelining with it; the allocation tests, fuzz targets, and benchmarks use it from outside the crate, so they need no hidden API |
| D-043 | 2026-10-23 | Adjustments to net-io 0.3's final behaviour (net-io D-065, D-067, D-074, D-075, D-081): keep-alive under pressure calls `set_idle_timeout` at each response (the interim close at 0.75 is gone); on the blocking driver serve-net asks net-io for `soft cap + headroom` workers, because net-io refuses at accept once every worker is busy and the 503 can only be written by a worker; `DrainHandle::drain` calls `ServerHandle::wake_all` after setting serve-net's half of the merged line, since net-io's accept thread runs the drain itself; the machine keeps setting phases explicitly | net-io answered every request; these are the places serve-net's design meets net-io's real 0.3 code |
| D-044 | 2026-10-23 | On the blocking driver the soft connection cap defaults to the pool size minus its headroom (256 threads: soft cap 224, net-io hard cap 252), and a configured `max_connections` raises the pool to soft cap plus headroom | every open connection holds a thread, and net-io refuses at accept once every thread is busy, so a 503 over the soft cap can only be written if threads remain for it (D-043); with no configured cap the pool size is the real limit |
| D-045 | 2026-10-23 | The net-io session turns a `Read` or `Park` step into `Write` while output is queued, and resumes the step after the flush (a parked reply keeps waiting; anything else continues with `on_writable`) | the machine counts a reply as handed over once `push` takes it, but net-io sends queued output only on `Write` and `Close`; without this every keep-alive reply waited in the output buffer forever (found by the first loopback test). The machine and its simulated suite stay unchanged |
| D-046 | 2026-10-23 | When any listener is behind a front end, serve-net lifts net-io's per-source connection cap for the server (sets it to the hard cap); direct-only servers keep net-io's default (16 per address on the blocking driver) | behind a proxy every connection comes from the proxy, so a per-source cap caps the whole site; net-io 0.3 applies the cap server-wide only (a per-listener value is accepted and ignored, reported to net-io), so a server mixing direct and proxied listeners loses the per-source cap on its direct listeners until net-io applies it per listener. Per-client limits behind a proxy belong to a gate that sees the forwarded client |
| D-047 | 2026-10-29 | The machine reads the merged control line (the owner's line plus serve-net's drain request) at each checkpoint, and `Running::drain` sets serve-net's half before net-io drains | net-io's `SessionContext::draining()` is fixed for the length of one callback, so a drain that starts while the service runs was invisible to the reply being written; a loopback test found a reply in flight without `Connection: close`. The line costs one more acquire load per checkpoint (the sum of two epochs) |
| D-048 | 2026-10-29 | `Stats` and the drain report's request counts come from per-worker counters written only by their worker (a relaxed load and store per event, no read-modify-write) and summed on call; `refused_while_draining` counts every refusal written while a drain ran | the hot path pays one local store per counter; the 0.3 benchmark shows no measurable change in the keep-alive request path (about 330 ns on a shared machine) |
| D-049 | 2026-10-29 | `health` is computed on call: a listener is failing after accept errors for longer than `accept_failure_window` (or at once when net-io gives it up), read from a tap in front of the owner's event sink; a worker is stalled when it is inside a service call and its progress counter has not moved since the previous call; overload is more than 20% busy refusals since the previous call | no background thread and no per-request cost beyond the progress counter; a worker waiting on an idle keep-alive connection is not stalled, so only a service call that never returns is reported |
| D-050 | 2026-10-29 | The machine marks the start of every reply (`Io::begin_reply`, net-io's `Output::begin_response`), and a gate denial before the reply's first byte is answered with the engine's refusal for the gate's code (400 to 599, else 403) and a close | without the marker net-io can only tell whether any byte of the connection left, so only the first reply of a keep-alive connection could be refused cleanly |
| D-051 | 2026-10-29 | The hook set carries all eight slots of the locked API now, `HookSet<A, D, K, O, G, E, C, T>`, with the TLS slot fixed to `NoTls` until `tls` arrives in 0.4; the examples stop on Enter (the owner's channel, OD-8) | the type programs never name but whose shape is public stays the same from 0.3 to 1.0; no signal library enters the dependency tree |
| D-052 | 2026-10-29 | A pre-1.0 polish milestone (0.9.x, before any 1.0 release candidate) revisits every accepted gap, deferred item, known issue, and missed target, runs a fresh performance pass, and re-runs the security and edge-case review; what stays open goes into the 1.0 readiness note for James | James's standing rule for every crate: "make sure to go back and fix any issues / perf tune / etc before we get close to release"; the register in `dev/ROADMAP.md` (v0.9.x) is where a gap goes instead of being accepted quietly |
| D-053 | 2026-10-29 | serve-net 0.4 depends on net-io 0.4; the per-source lift of D-046 moves to each proxy listener's own limits, and direct listeners on the same server keep net-io's per-source default | net-io 0.4 counts the per-source cap per listener, which closes the gap D-046 recorded for servers that mix direct and proxied listeners |
| D-054 | 2026-10-29 | `Family::head` takes `cx: &HeadContext<'a>`, the same lifetime as the raw head, so a head view may borrow from the connection's context (the PROXY header's authority for `trust_host`) | the authority from a PROXY v2 TLV lives in the connection's facts, not in the engine's buffer; tying the lifetimes costs nothing at the call sites, which borrow both from the connection; no family outside serve-net exists yet |
| D-055 | 2026-10-29 | PROXY protocol ingress is Tier 2 (`ProxySource::proxy_protocol` on a listener); `http_behind_proxy` stays the forwarded-header shortcut its signature describes | the Tier 1 function takes a trust list and a handler, nothing that says which header format the front end speaks; a PROXY front end (HAProxy, a load balancer) is configured deliberately, so one builder call is the right tier |
| D-056 | 2026-10-29 | Unix listeners: `UnixPeerTrust` is checked in the session factory against net-io's peer credentials (refused with `RefusalCause::Credentials` before any byte is read); `SameUser` is the owner of the socket file read after bind, and no peer passes until it is known; a proxy on the socket is trusted by those credentials, so its source's trust list covers only further hops and may be empty | the crate forbids `unsafe`, so the process's uid comes from the file it just created rather than `getuid`; fail closed covers the window before it is read (the door is closed then anyway) |
| D-057 | 2026-10-29 | `RuleId::IngressSource` refuses an ingress that does not fit the listener's socket (`Unix` on TCP, `Direct` or `Proxy` on a Unix socket) | no locked rule covered it, and guessing (treating `Direct` on a socket as `Unix(SameUser, None)`) would choose a trust policy silently; adding a variant to the non-exhaustive `RuleId` is additive |
| D-058 | 2026-10-29 | `ClientInfo` keeps the socket peer and a local peer's credentials in one slot (an IP address, or three ids with `u32::MAX` for none) | a Unix peer has no address, so the two never coexist; the client stays `Copy` and within the 64 bytes the API states |
| D-059 | 2026-10-29 | Inherited listeners take systemd's sockets once per bind (`net_io::systemd`): by `LISTEN_FDNAMES` name first, then unnamed sockets in order; `fallback_bind` binds when nothing was passed; a socket no listener takes is closed; a handed-off or inherited socket whose kind does not fit the ingress is `ServeError::HandOff` or `Inherited`; `SameUser` on an adopted Unix socket reads the owner of the socket's file | net-io takes systemd's descriptors once per process, so the whole set is matched in one place; checking the kind at bind keeps a TCP socket out of a credential-checked Unix ingress |
| D-060 | 2026-11-02 | The TLS seam ships with `Ingress::DirectTls` and `ServerBuilder::tls` over net-io's `TlsAcceptor`; serve-net holds no TLS code and no dependency on tls-net; a test engine exercises the seam until tls-net is published | the acceptor is a trait of net-io's, so serve-net needs nothing from tls-net to ship the hook; an end-to-end test with real TLS waits for tls-net (dev/ROADMAP.md, v0.4.0) |
| D-061 | 2026-11-02 | `Notify` gains a provided `take_error`, read after each call so a failure reaches `Observer::notify_failed` and `HealthIssue::NotifyFailing`; `stopping` and `Observer::drain_started` come from net-io's `DrainStarted` event, which every way of starting a drain produces; the observer events the API listed for 0.3 (`drain_started`, `drain_finished`, and the calls to `capacity_refused` and `public_bind`) ship here | the locked methods return nothing, so the server had no other way to learn of a failure without a callback back into itself; 0.3.0 shipped without those observer events, a gap in that release that this one closes |
| D-062 | 2026-11-02 | Profiles, per-listener ingress and trust, and soft caps live in `Tables` behind a `Snapshot`: a connection keeps a whole table and takes a new one at its next request head (one acquire load when nothing changed); caps keep their seat counts across a reload because the same `Cap` carries over; a connection on a removed listener keeps the tables it has | a request never sees half a reload, and a reload does not touch connections it has no reason to; the keep-alive benchmark measured the same before and after |
| D-063 | 2026-11-02 | `Running::reload` validates everything first, binds added listeners with the door closed, publishes, opens doors, then removes listeners with the drain deadline; a changed source is a removal plus an addition; what net-io fixes at bind (PROXY trust, TLS) is refused with the new rule `ReloadListener` rather than applied in part; the server sits behind a `Mutex` that only reload and `listeners` take, never a request; `InFlightCap` budgets and engine limits apply to the running server at start only (admission is prepared once) | all-or-nothing is the contract (T-31); a silent partial apply of trust would be worse than a refusal; the admission gap is in the v0.9.x register |
| D-064 | 2026-11-02 | A refusal written from `on_timeout` is flushed before the close: the session answers `Write` and closes from `on_writable`, because net-io turns a `Close` from `on_timeout` into an immediate close. serve-net maps `read_timeout` (the larger of the head and request deadlines plus 1 s), `min_rate`, `output_budget`, and `graceful_linger` to net-io for each listener; `transport_limits` still wins on `read_timeout`; `completion_queue` maps from the reactor driver on | 0.3.0 closed silently on a head, body, or reply timeout instead of answering 408 or 503, and left net-io's defaults in place of serve-net's limits; both found by real-socket tests with a manual clock. net-io's 30 s read timeout would also have cut off a profile with a longer `request_timeout` |
| D-065 | 2026-11-02 | The items the API listed for 0.3 and 0.3.0 missed ship in 0.4.0: `ServerBuilder::transport_limits` and `clock`, `ListenerSpec::listen_options` and `transport_limits`, `HttpRequest::detach_head` and `DetachedHead`, and the observer events of D-061. An audit of `docs/API.md` against the source is now a release step | found by that audit; the release routine checked what was built, not what was promised. `DetachedHead` holds one plain copy per detach rather than pooled buffers (in the v0.9.x register) |
| D-066 | 2026-11-02 | FastCGI (`fastcgi`, `Ingress::FastCgi`, `engine::FastCgi`, `fastcgi_descriptor_zero`), WebSocket upgrades (`HeadAction::Upgrade`, `UpgradeTarget`, `UpgradedConn`, `engine::WebSocket`), `Http1OrH2ByAlpn`, a TLS test with a real engine, and a real systemd run move from 0.4.0 to 0.5.0 | a hard external reason: fcgi-net and tls-net are scaffolds at 0.1.0 and ws-net is at its 0.2.0 design lock, so none of them can be built against; everything in 0.4 that needs only net-io is released rather than held behind them. The hooks they plug into (the engine traits, `tls`, `Notify`) are in 0.4.0 |
| D-145 | 2026-12-09 | An open WebSocket gives its buffers back after a quiet second, as a quiet HTTP connection does (D-087), and its memory and message cost are measured. (1) `tests/ws_idle.rs` holds 400 sockets that each sent one message: 8,060 bytes of heap each on Windows and 7,861 on Linux just after the message, unchanged however long they stayed quiet, against about 3.1 KB for an idle HTTP connection. Most of it was ws-net's 4 KiB input buffer, its output, and the message copies, which an upgraded connection kept for its whole life. (2) `WsLink` arms a trim (`IDLE_TRIM_AFTER`, 1 s) when a drive leaves it holding any heap; at the link's timer, past that time and a quiet second after the last input, it calls ws-net's `Connection::release_memory` (input fully read, no message part-way, output fully written), drops the message copies, and frees an empty backlog. Input since moves the trim on; output not yet sent and a message part-way in are kept. The trim's time is folded into the link's wake (`wake_at`) only while the socket is open with no close under way, so it never calls a close's timer early. HTTP/1.1 upgrades and HTTP/2 tunnels share it. Measured after a quiet 1.5 s: 3,916 bytes each on Windows, 3,717 on Linux; the test holds 5 KiB. (3) Under a wiping profile the backlog was zeroed only up to its length when the connection ended, while a `drain` of what ws-net took leaves those bytes in the spare capacity; it is now zeroed over its whole block before it is freed, at the end and at a trim. (4) The cost of a message, timed by the ignored `test_message_cost_next_to_a_request` (an echoed 20-byte text message against a keep-alive GET, each a round trip on one loopback connection, release build): level with the request, 16 to 17 us each on Windows and about 80 us for a message against 82 us for a request on Linux (WSL), so the system calls and wake-ups dominate and serve-net's work per message is within the noise of its work per request. | D-079 left both as estimates and the register asked for numbers. Security: an idle-socket flood costs the server about half the heap per socket it did, and a wiping profile no longer leaves moved backlog bytes in freed memory; ws-net zeroes every buffer it frees. Cost: nothing per message; one clock read and one timer wake per quiet spell; after a trim the next message allocates the input buffer and the output again (about 100 ns [est.]), and ws-net zeroes the 4 KiB it frees (about 100 ns [est.]). A client that stops reading keeps its unsent output, so its link wakes once a second while the output stays, which is bounded by the output budget and the write stall |
| D-144 | 2026-12-08 | The forwarded walk meets P-9, and `dedicated_workers` stays a seat for 1.0. (1) The walk: an `X-Forwarded-For` or `Forwarded` entry that is a dotted-quad IPv4 address is read straight from its bytes, and anything else goes to the standard parser; the list walks find an empty field themselves instead of scanning every line first (a single-address field still checks first, where a bare comma is no address rather than a list); the collected lines hold one line without filling the 32-slot array, which is built only when a second line arrives; the walk is generic over its entry parser instead of calling it through a pointer. 61 ns to 41 ns for three entries over a parsed head; as the difference of two request benchmarks, about 115 ns to about 85 ns in the same interleaved rounds. (2) `dedicated_workers` on the reactor keeps a connection seat, not threads, and that is the guarantee: a profile is fixed when its connection is accepted, so threads of its own come from serving it on a listener with `ListenerSpec::workers` (0.11.0); the doc comment and `docs/API.md` say so. | (1) the register asked to meet the target or record why not; no limit or rule changed. Security: the fast IPv4 reader accepts exactly what `Ipv4Addr::from_str` accepts, with the same value, checked over every one-to-four-digit octet text and by a property test over arbitrary bytes, and returns nothing on anything else, which the standard parser then decides; `MAX_LINES`, the hop limit, and every refusal are unchanged, and the walk still never allocates. Cost: none added. (2) a per-profile worker set would move a connection between workers after accept, which net-io does not do and a listener already gives. Cost: none; the seat is one atomic per connection, as before |
| D-143 | 2026-12-07 | Three more pre-1.0 register items closed by checking them. (1) The per-source cap on a server that mixes direct and proxied listeners: applied per listener since net-io 0.4, and `test_loopback_mixed_server_keeps_per_source_cap_on_direct_listener` holds the direct listener to 16 per address while the proxied one takes 20 from one peer. (2) The machine keeps reading the live control line at each checkpoint: net-io 0.8.8's `SessionContext::draining()` is still the value taken when the callback began, by design, so a drain that starts while a reply is written is seen only through the line. (3) PROXY trust and TLS stay fixed on a live listener (`ReloadListener`) for 1.0: changing them under live connections would mix two trust settings on one listener, and the add-and-remove path drains the old listener under the drain deadline. | each row asked a question the code, a test, or net-io's current release now answers. Cost: (2) one acquire load per checkpoint, as before. Security: (3) keeps reload all or nothing (T-31) |
| D-142 | 2026-12-07 | `Running::drain` closes the door with net-io's `close_door` and no longer waits for accepting to go quiet (D-072's settle: 1 ms looks, three quiet looks, at most 50 ms). net-io fixed both windows the settle covered: `close_door` returns only once no accept is under way (0.8.1), and a drain keeps a connection that was just accepted and has sent nothing for `first_request_grace` (0.8, 1 s by default), so one that has not reached `on_open` is not closed as idle. `remove_listener` joins the listener's accept thread before draining it, under the same grace, so a reload's removed listener has the same guarantee. The per-connection `opened` counter, kept only for the settle, is removed. The wait for an accept thread to start the drain from the control line (at most 100 ms) stays. | the register asked to drop the workaround once net-io fixed the race. Measured: the restart, drain, and WebSocket drain tests passed 10 of 10 runs on each driver on Windows and on Linux, 42 tests a run. Cost: a drain starts about 3 ms sooner (up to 50 ms on a busy accept loop); one relaxed atomic add less per connection. Security: the zero-loss restart guarantee (I-9) now rests on net-io's door and grace, which `tests/restart.rs` exercises on every run |
| D-141 | 2026-12-07 | A reload's profile budgets reach admission. `Admit` gains `reload(&self, profiles)`, with a default that does nothing, called by `Running::reload` once nothing can fail any more and before the new table is published, so a connection that sees the table sees its caps. `InFlightCap` keeps each profile's cap in one `AtomicU64` (the kind in the top two bits; for per-worker shares the floor and how many workers take one more, for a small cap the cap itself), and its per-worker and shared counters are sized for all 256 profile ids at `prepare`, so a reload that adds profiles finds them. `prepare` computes the words through `reload`. A changed, added, or removed `max_in_flight` applies from the next admission; a request admitted before gives back what its `Admitted` token says (share or shared counter), so moving a profile between shares and a shared counter, or lowering a cap under what is in flight, never miscounts: new requests are refused until enough finish. `per_worker` and lane reserves stay start-up settings of the cap itself, and an engine's limits stay per connection (a connection keeps the engine it was built with), so neither is reloaded. | the D-063 gap: a reload that changed `max_in_flight` was reported as applied and did nothing until a restart. Hot path: one relaxed load of a word per admission where a plain load of an enum was, and the per-worker share is `floor + (worker < rest)` instead of an index into a `profiles x workers` table. Measured (`request/keep_alive_get_in_flight_shares`, four interleaved rounds on Windows): 340 ns before, 341 ns after, with 30 ns between rounds. Memory: 1 KiB of counters per worker and 3 KiB per server, where it was 4 bytes per profile per worker. Security: a cap an operator lowers in an incident now takes effect without a restart; the reload runs on the reloading thread with relaxed stores ordered before the table's publish |
| D-140 | 2026-12-07 | The last two copies the 0.7.1 review left unzeroed are zeroed. (1) An offload job's copy of the request head (http-net's `OwnedRequestHead`) is dropped through `OwnedRequestHead::wipe` (http-net 0.10), which zeroes its bytes and spare capacity, on every profile, as the body copy already was (D-111). (2) `HttpParts` keeps the connection's wipe setting, set each time it is readied for a call (`clear` and `next_part`, which run before every dispatch): on a wiping profile a field value, a body, or a streamed part that outgrows its block moves to a larger one and zeroes the old (`grow_wiping`, as `OutBuf` does), and a body set again zeroes the one it replaces, whose tail would otherwise stay in the reused block past the next `clear`. Field names are not zeroed, as before. The growth helpers are `#[inline]` with the growth itself `#[cold]`, and the reply setters branch on the setting at the call, so a profile that does not wipe runs the same `extend_from_slice` as before. | the register's last open zeroing gaps, closed now that http-net has the wipe. Measured (`request/keep_alive_get_copied_body` and `_wiping`, a field value and a 34-byte copied body, two interleaved rounds of 10 s each on Windows): 348.5 ns before and 349.0 ns after without wiping, 345.9 and 347.5 with it, with 8 ns between rounds; a first version that called the helpers on both profiles measured about 10 ns slower without wiping in four of four rounds and was replaced. Cost on a wiping profile: zeroing only on growth, which a reused buffer reaches once per larger reply, and on a body set twice. The head wipe: one zeroing of the head's capacity per offloaded request, under 1 us for a typical head [est.]. Security: cookies, authorization, and set-cookie values no longer survive in freed blocks from these two paths |
| D-139 | 2026-12-07 | T-33's memory test compares the top of the warm noise with the bottom of the later readings. With no leak, a settled live-heap reading after 64 connections of 256 KiB replies falls anywhere between 3.2 MB and 5.7 MB (12 local Linux runs), because the pools keep a varying number of 64 KiB buffers; one warm reading at the bottom against three later ones near the top failed the 1 MiB bound once in CI and once locally. The warm side is now the highest of three settled sets, the later side the lowest of three, each set after four rounds instead of two, and the bound stays 1 MiB over the warm side. | a leak raises every reading with the rounds, so its lowest later reading still passes the highest warm one: the test catches about 1.2 KB a reply over the 6,144 replies between the sides, and the net-io 0.6.0 defect it was written for grew by hundreds of MB. Measured: 20 of 20 runs pass (the closest at +328 KB), and an injected 2 KB leak a reply fails at +4.6 MB. The first plan (the lowest of three warm sets) could only lower the warm side and would not have fixed it. Cost: the ignored test takes about 13 s instead of 9 s. Security: the threat test still fails on any leak that grows with traffic |
| D-138 | 2026-12-07 | Four more pre-1.0 register items closed by checking them against what ships. (1) Gate denials: bouncer-io 0.12 denies with 401, 403, 404, 429, or 503, each answered as given; the 403 for a status outside 400 to 599 only covers another gate's mistake, and net-io's `Denial` carries only the status, so no `Retry-After` is lost. (2) `DrainReport::deadline_hit` stays `killed > 0`: net-io 0.8's report has no deadline field, and `killed` counts exactly the connections closed at the deadline. (3) Close reasons in `Stats` need no hand-built values: `Stats::transport` is net-io's `Stats`, with `closes()` and `refusals()` iterators. (4) `RUST_TEST_THREADS=4` stays in CI and the gates: the suite also runs on the blocking driver, where each worker holds a wake socket from the start (D-134), and more test servers at once ran Windows out of socket buffers. | each row asked a question the current code or a sibling crate now answers. Security and cost: no change |
| D-137 | 2026-12-07 | Four pre-1.0 register items closed. (1) `DetachedHead` keeps its own copy format instead of being built on http-net's `OwnedRequestHead`: it zeroes its bytes on drop on every profile (D-111), which `OwnedRequestHead` cannot, and the accessors are the same either way. (2) `DetachedHead` is one plain allocation, not pooled; the API text that said pooled is corrected. A detached head is usually dropped on another thread (an offload job, a deferred reply), so a return to its worker's pool would need a shared queue on every drop, and the allocator already keeps per-thread caches. (3) `UpgradeTarget::Custom` from the first locked text is not built and the API no longer lists it: `UpgradeTarget` is `#[non_exhaustive]`, so a variant for a custom family can come after 1.0 without breaking anyone. (4) The two `impl InFlightCap` blocks are one. | each closes a register row with the code or the text matching what ships. Security: unchanged; (1) keeps the zeroing that a switch to `OwnedRequestHead` would lose. Cost: none at run time; (2) is one allocation per detach, about 20-60 ns [est.], as before |
| D-136 | 2026-12-07 | WebSocket over HTTP/2 (RFC 8441), on h2-net 0.3.2's extended `CONNECT`, with features `h2` and `ws`. With `ws` on, the HTTP/2 preface carries `SETTINGS_ENABLE_CONNECT_PROTOCOL`; without it, h2-net still refuses `:protocol`. An extended `CONNECT` for `websocket` reaches the service as the `GET` it stands for, with `HttpHead::is_upgrade()` true, through the same head, origin policy, admission, and checkpoints as an HTTP/1.1 upgrade; any other `:protocol` is answered 501. When `head` returns `HeadAction::Upgrade`, the switch runs the `BeforeDispatch` checkpoint, requires one `sec-websocket-version: 13` (else 400) and a subprotocol the client offered (else 500 and a `service_error`), and answers `200` without `END_STREAM`, with `sec-websocket-protocol` when one was chosen. No key and no accept: the stream is the proof (RFC 8441 section 5). The upgrade request then ends as `RequestEnd::Upgraded` and the stream carries ws-net in DATA both ways. The HTTP/1.1 WebSocket's steps run unchanged on the stream (`upgraded.rs`): while they run, the stream's exchange stands in for the connection's, so they see the stream's envelope, and an end reason they record is the stream's and is dropped, since the connection goes on. `upgraded`, `opened`, messages, `WsSender` queues and close, the close handshake, pings, the slow-message 1008, and `closed` exactly once, however the stream ends (a close, a reset, the client ending its side, a drain's 1001, the connection closing). A finished close ends the stream with `END_STREAM` (and `RST_STREAM NO_ERROR` when the client had not ended its side); a close that ran out of time or an unanswered ping resets it with `CANCEL`. The connection goes on either way. An extended `CONNECT` the service does not upgrade is answered at once, since it has no body to wait for. A tunnel's timer is one of the streams' deadlines; while tunnels are open, the connection's idle wait is twice the longest ping interval plus the close wait, so pings bound a quiet tunnel as over HTTP/1.1. The connection joins the drain registry once, with its first tunnel, and leaves it when it closes. | the HTTP/1.1 machine is the reviewed one; running its steps on the stream keeps one implementation of the checks, the close, and the timers instead of two. Security: every check an HTTP/1.1 upgrade passes, an HTTP/2 one passes too, plus h2-net's own (RFC 8441 section 4: `:scheme`, `:path`, `:authority` required, `:protocol` a token, only on `CONNECT`). A tunnel's input waits in its backlog with its window shut until ws-net takes it, so a client that sends faster than the service reads is held by flow control: at most one stream window (256 KiB) per tunnel and the connection window per connection, where HTTP/1.1 holds one read buffer. Each tunnel is a stream under h2-net's concurrent-stream cap and its abuse budgets. Cost: per tunnel, the same `WsLink` as over HTTP/1.1 plus the stream's exchange; each sending pass drives every open tunnel [est. under 1 us per idle tunnel, not benchmarked]; one copy of each DATA frame into the backlog, as HTTP/1.1 copies what a drive cannot take. With `ws` off nothing changes |
| D-135 | 2026-12-07 | Three items of the pre-1.0 register closed. (1) The crate-level `allow(dead_code)` without `http1` is gone: the forwarded walk (`mod forwarded`), the HTTP-only `HeadContext` fields (`proxy`, `declared_scheme`, `proxy_facts`), `Conn::new` (used by `testing`), and two test helpers are gated on the feature, so a build without `http1` is checked for dead code like any other. (2) `Running` keeps `Option<Inner>` and its `unreachable!()`, with the reason: `drain` and `wait` move net-io's server out (into the drain thread, or into `wait_for_stop`, both by value) and a drop must shut it down at once, while net-io's own drop waits up to the drain timeout; a type with a `Drop` cannot be taken apart, and under `forbid(unsafe_code)` `ManuallyDrop::take` is out, so `Option::take` is the safe shape. The empty state is seen only by `Drop`, since `drain` and `wait` take `self` by value. (3) The timeout-to-close-reason table stays a copy (net-io's `CloseReason::for_timeout` is crate-private, and the copy is needed where a refusal is flushed before the close, D-064, so the close reason net-io reports is no longer the timeout's), and debug builds check it: a transport timeout that closes the connection directly records the table's reason, and `on_close` asserts net-io closed with the same. Breaking the table on purpose fails `test_loopback_events_and_transport_end_reason` | Cost: none in release builds (the check is `cfg(debug_assertions)`; the gated items were already unused without `http1`). Debug builds carry one `Option<CloseReason>` (2 bytes [est.]) per session. Security: none; the check makes a net-io change to its close reasons fail serve-net's tests instead of misreporting end reasons |
| D-134 | 2026-12-07 | CI's Windows runs of the suite on the blocking driver failed twice in a day (#34's `deadlines`, #36's `restart`) with `Start(DriverSetup { driver: Blocking, source: WSAENOBUFS })`. Cause: net-io's blocking driver gives each worker a wake channel from the start, on Windows a loopback UDP socket bound to an ephemeral port, and a test server on `Workers::auto()` under `serve_net_blocking_tests` got the default pool of 256 threads, so 256 threads and 257 sockets per server, four tests at a time: measured locally, a peak of 1,028 UDP sockets in one test binary (`loopback`, `h2_stream`), returning to zero between tests, so nothing leaked. The runners are small, and that step is the job's fourth full run, so they ran out of socket buffers. Fix: under `serve_net_blocking_tests` only, `Auto`'s pool is 64 (peak measured at 260, a quarter); a test that needs a pool size sets `Workers::blocking(n)`, and the default in a real build stays 256. A start that fails for lack of sockets or socket buffers (`WSAENOBUFS`, `WSAEMFILE`, `ENOBUFS`, `EMFILE`, `ENFILE`) now says so in `ServeError`'s message, with what to change. Nothing in 0.11.3's scheduler holds sockets or streams. | a flaky red on unrelated PRs, and a startup error that named an OS code but not what to do. Security: none; the hint names no address or path. Performance: none in a real build; the blocking test run starts 4x fewer threads and sockets per server |
| D-133 | 2026-12-07 | HTTP/2 replies are scheduled by priority (RFC 9218). h2-net parses the signals (the request's `priority` field, `PRIORITY_UPDATE`, and `SETTINGS_NO_RFC7540_PRIORITIES`) and leaves the scheduling to the driver; serve-net's scheduler is the sending pass (`h2_resume_sending`), which now sorts the streams with something to do by urgency, then non-incremental before incremental, then stream id, so the first in order gets the connection window and the output room first. Incremental streams of one urgency take turns: the first incremental stream that wrote in a pass is remembered (`H2Link::turn`), and the next pass starts after it. A pass that wrote nothing (no window, no room) moves no one; found by the test, since the pass after the output drains would otherwise flip the order back each time. The share is coarse, one pass's worth (the windows and `max_pending_output`, 256 KiB by default), not frame by frame: finer would mean capping each stream per pass and looping, for a gain no client has been seen to need. A reply's body no longer leaves from `h2_respond` at dispatch: the head goes out there, the body in the same drive's sending pass in its place in the order, so requests that arrive together are answered by priority, not by arrival; a whole reply that a streamed body's piece brought is sent in its place in that pass. An empty body still ends at once. The service can set `priority` on its reply; it outranks the client's signal for scheduling (RFC 9218 section 8 lets the server's view win) and goes to the client as a field. Strict order: a lower urgency gets only what the higher ones leave. | RFC 9218 signals were parsed and ignored, so a page's critical CSS could wait behind a large image requested first. Security: the order is per connection, so a client can starve only its own streams; the signals cost nothing to send and nothing new to hold (h2-net already bounds `PRIORITY_UPDATE`s for streams not yet open); the reply's field is the service's own. Cost: per sending pass, one priority lookup (a `BTreeMap` read in h2-net) per stream with something to do and one sort of them [est. under 5 us for 100 streams; none when one stream waits]; per stream, 3 bytes; per connection, 4 bytes. With no signals the order is stream order, as before |
| D-132 | 2026-12-07 | A streamed request body (`BodyPolicy::Stream`) over HTTP/2, which answered 501 since D-120. The service gets the same calls as over HTTP/1.1: one per piece with `HttpBody::Chunk { last: false }`, then one empty piece with `last: true` at `END_STREAM` (or trailers), so a service written against one protocol behaves the same on the other; a request with no body gets the one empty last piece. A piece is what one read brought on that stream, however many DATA frames carried it: the pieces go to the service in the pass after the input (`h2_resume_sending`), not per frame, so a client that cuts its body into one-byte frames gets no call per byte. Flow control is the backpressure: a piece's bytes are not released to h2-net until the service has had them, and while a part of a streamed reply waits on the client's window (`Phase2::Sending`) the service is not called; the body that arrives meanwhile is held and comes in the next call. Held bytes are bounded by the stream window (the body limit, 64 KiB to 256 KiB) per stream and by the connection window (1 MiB) per connection, because the peer cannot send past them. While the body is open its pieces drive the calls (`Phase2::Next` waits for a piece, under the request deadline); after the last piece, the client taking each reply part does, as before. `BeforeDispatch` runs for each piece; once a reply's head left, a `Deny` there resets the stream (`CANCEL`). An answer before the last piece (or a deferral) drops the rest: held bytes are released, later DATA is counted and released at once, and the stream is reset with `NO_ERROR` once the reply is out (RFC 9113 section 8.1); the connection goes on, where HTTP/1.1 has to close. Every stream that ends `Replied` before its peer ended gets that reset, which only a streamed body can reach. The body limit (`bytes_in_limit`, the head plus `max_body`) is a 413 while no reply left, a `CANCEL` reset after (counted as a `TooLarge` refusal). A body that stops arriving is the 408 at the request deadline, or a `CANCEL` reset once a reply's head left. Found on the way and fixed: an HTTP/2 buffered body grew with `extend_from_slice`, so with `wipe` on, a reallocation left the old copy of the body unwiped; it uses `extend_wiping` as HTTP/1.1 does. | the API promised `BodyPolicy::Stream` on every engine, and HTTP/2 refused it, so an upload service could not run over HTTP/2 at all. Security: nothing the client sends is trusted more than over HTTP/1.1: the same limit, deadline, and checkpoint per piece; held memory is capped by the windows serve-net already advertises, so a fast sender is slowed, not buffered; an early answer stops the sender without closing the other streams; coalescing per read bounds service calls by reads, not by frames. Cost: per stream, two fields (16 bytes); per piece, one service call and one `release`; a client's body bytes are copied once into the exchange's body, as for a buffered body; one more service call per request than a buffered body (the empty last piece). No change for `Buffer` or `Discard` |
| D-131 | 2026-12-07 | When a soft connection cap is full, a new connection first sheds the oldest connection under that cap that has not sent a full request head and was accepted more than `Limits::silent_grace` ago (default 1 s, `None` turns it off, at least 10 ms, per profile like the other limits; a grace at or past `head_timeout` is allowed and never sheds, because refusing it would refuse every `head_timeout` under 1 s that 0.11.0 accepted). The shed connection's seats come back at once, net-io closes it with `close_after_flush` (FIN after what it queued, a linger bounded at 100 ms, then a reset; on both drivers), it ends as `EndReason::ShedSilent`, and it counts in `Stats::shed` and the new `Stats::shed_silent`. The new connection is served; only when no connection qualifies is it refused with the 503 as before. Never shed: a connection that sent a full head (a request in progress, a reply going out, a parked reply, a WebSocket, an HTTP/2 connection after its first stream, a keep-alive connection between requests), or one answering a refusal. How: the seat a connection takes at accept is shared with a per-worker list while it is quiet; its first head swaps it from quiet to spoken, and a shedder swaps it from quiet to shed, so exactly one side gives the seats back and a connection that completes its head as it is shed does not serve that request (HTTP/2 resets the stream with `REFUSED_STREAM`, safe to retry). "Oldest" is by accept time, as `head_timeout` counts; a shed looks at up to 64 entries per worker, and each list is swept of spoken entries when it doubles, so it holds about twice the quiet connections at most. bouncer-io's door budget and net-io's `max_per_source` bound silent connections per source; they do not cover silent connections spread over many sources, which is what fills a soft cap, so this does not duplicate them. | T-32's cause (D-130) showed it: idle connections that filled the default cap (47 under 128 descriptors) turned every real client away with a 503 until `head_timeout` (10 s), so a slowloris-style flood of silent connections held a server shut at about cap/10 s new connections a second. With a 1 s grace it has to open them ten times as fast, and anything past the grace is taken back the moment a real client needs its seat. Security: no client input decides who is shed beyond being silent; spoken connections are never touched, so a flood cannot evict real work; the cost to an attacker rises with the grace ratio (`head_timeout` / `silent_grace`). A request whose head was in flight as its connection was shed gets no reply, the race every server's idle close has, and HTTP clients retry only what is safe to; on the blocking driver a connection net-io has not yet registered for kills keeps running without a seat until its head (then closes) or `head_timeout`. Cost: per connection one allocation of 88 bytes for the shared seat (72 and the `Arc` counts, on 64-bit), where the seat was 24 bytes inside the session, so about 80 bytes more per connection, and one uncontended lock to put it on its worker's list at accept; one compare-and-swap at the first head; nothing per later request. A shed (only when a cap is full) locks each worker's list in turn for a scan of at most 64 entries [est. a few microseconds]. Idle memory measured in the gate (`tests/idle.rs`, 4 KiB budget). | T-5, T-32, D-013, D-130 |
| D-130 | 2026-12-07 | T-32's test failure was the test, not the accept loop. Instrumented on Linux 1.85 under `ulimit -n 128` until it reproduced: net-io kept accepting after the descriptors came free (6 at exhaustion, 158 by the end of the run) and its listen queue drained, but every try was the busy 503. The test kept half of its held connections open as idle ones, and when the server was slow at exhaustion those were connections it had accepted, so they filled the default soft cap (47 with 1 worker under 128 descriptors) until `head_timeout` (10 s), past the test's wait. The test now keeps a quarter, under the cap whatever was accepted, and prints what accept and the cap saw when it fails (`SERVE_NET_T32_REPORT` prints it always): 320 runs of the loopback tests, 4 at once on Linux 1.85, passed it every time. The same stress found the soft-cap rounds test starting a round with seats still held: net-io lets go of a connection before it calls the session's `on_close`, and the seat came back only when the session dropped after that. The seat now comes back in `on_close`, before the end is reported, and the test waits for serve-net's end count rather than net-io's open count. Cost: none; the seat is given back a few instructions earlier. Security: none; every seat still comes back on every path, a panicking session included (the seat is still dropped with it). That idle connections filling the cap refuse a real client until `head_timeout` is the server's behaviour, not the test's; D-131 takes it up. | T-32 |
| D-129 | 2026-12-04 | A WebSocket's deadline is set again whenever a push leaves output queued with net-io. On open the link's deadline (the first ping) was set before `opened` ran, with nothing queued, so D-126 did not hold it back; what `opened` then queued waited for a client that was not reading, and net-io's check of the deadline in its wait to write cut the connection when the ping came due (`Transport(ExchangeDeadline)`). Linux socket buffers took a 250,000-byte push whole, so only macOS showed it; a 2,000,000-byte push shows it on every platform and is now tested on both drivers. Set again with output queued, a ping's deadline waits until the output is sent, and the write is bounded by `write_stall` and the minimum rate; a close's deadline still bounds the write. Cost: one deadline set per push that fills the transport's output budget, nothing per byte. Security: a client that stops reading is still cut by `write_stall` (30 s by default), as on HTTP since D-126. The change stays in the WebSocket path rather than in the transport adapter: HTTP/1.1 arms the request deadline for a streamed body while output may be queued, and holding it there would relax the bound on reading the body. | D-126 |
| D-128 | 2026-12-04 | A session keeps its per-connection state (`Conn`, about 1.3 KB) behind one `Box`. net-io's reactor stores sessions inline in a slot vector that grows by doubling, so every byte of session cost up to two on an idle connection; net-io 0.8's larger per-connection state took Linux CI to 4,108 bytes per idle connection, over NFR-3's 4 KiB. Measured with 10,000 idle connections: Linux 3,925 to 3,075 bytes, Windows 4,153 (D-094) to 3,286, so the Windows allowance of 4.25 KiB is dropped and `tests/idle.rs` holds 4 KiB everywhere. Cost: one allocation of about 1.3 KB at accept and none per request; one pointer hop per callback, within noise of the request benchmarks. Security: none; the state is the same and freed with the session. The alternative, raising the budget, was refused: the growth bought nothing a deployment wants. | NFR-3, D-094 |
| D-127 | 2026-12-04 | serve-net moves to net-io 0.8 and ws-net 0.10 and tests against tls-net 0.11.1, the first tls-net that takes net-io 0.8. Both crates are re-exported, so this is 0.11.0 ("Drains"); the beta moves to 0.12.0 with its exit unchanged, and the pre-1.0 polish to 0.12.x. From net-io 0.8: `Session::on_drain` gives a WebSocket between messages its close handshake (the 1001, then the client's Close) and an idle HTTP/2 connection a GOAWAY with `NO_ERROR`, each bounded by the drain deadline; HTTP/1.1 closes as before. The 250 ms goodbye wait in `drain` (D-092) and its bookkeeping go; the drain wake stays, so a socket busy writing sends its 1001 at once. `ListenerSpec::workers(n)` passes net-io's workers of a listener's own through: reactor only, at least 1, fixed at start (`RuleId::ListenerWorkers`, also for a reload that adds or changes them). net-io numbers those workers after the shared ones, so every per-worker table (admission shards, counters, wakers, table readers) is sized for all of them; without that, admission failed closed with a 503 on the extra workers. `DrainReport::stuck` reads net-io's `workers_detached`: net-io now bounds a stop held by a stuck worker at about 2 s past the deadline, so serve-net's 5 s bound (D-111) stays only as a backstop for what net-io does not bound (a gate's `admit`). The drain grace for a connection with nothing sent (`first_request_grace`, 1 s) comes from net-io's defaults and is set through `transport_limits`. D-102's `set_phase(Sending)` stays: harmless beside net-io's linger after a reply sent while idle. The 24 h soak on net-io 0.8 (D-108) runs on GitHub Actions as a chain of runs of 330 minutes (`.github/workflows/soak.yml`, as tls-net does), not on the shared development machine, and 0.11.0 is published after it is clean. | a drain could close a WebSocket before its client answered the 1001, and closed an idle HTTP/2 connection with no GOAWAY, so a client could not tell a clean shutdown from a failure; an admin listener shared its worker threads with a flooded public one (D-074's open item); a drain could close a connection accepted as it began before its first request (net-io's Linux finding, 2026-11-06). Security: the drain deadline still bounds every kept connection, so a client that never answers the 1001 or never finishes its streams holds its connection at most until then; workers of a listener's own keep an operator's listener answering in a flood. Cost: nothing per request; a drain no longer sleeps up to 250 ms; a WebSocket or HTTP/2 connection stays open through its close handshake (one round trip, at most the drain deadline); per listener with workers of its own, `n` threads and event loops, and per extra worker one admission shard, one counter set and one table reader (about 200 bytes each [est.]) |
| D-126 | 2026-12-03 | An exchange deadline set while output is still queued in net-io is held back and set once net-io has sent the output (`on_writable`); the write is bounded meanwhile by `write_stall` (net-io's write timeout) and the minimum outbound rate. This covers the idle trim armed when a keep-alive reply is done, the next request's deadline, a WebSocket's ping timer, and HTTP/2's per-stream deadlines (each writable pass also answers HTTP/2 streams past their deadline, so a long reply on one stream does not hide another's). Deadlines that are meant to bound the queued output keep doing so (`Io::bound_write`): a refusal's `write_stall`, and a WebSocket close's 5 s wait. A deferred reply that runs past `reply_timeout` before any of it left is answered 503 with `retry-after: 1` (and `connection: close` over HTTP/1.1, closed cleanly; on its stream only over HTTP/2). Mid-reply failures stay abortive, as D-124 has them. HTTP/2 does not use `REFUSED_STREAM` for a reply that timed out: the service was already called, and `REFUSED_STREAM` tells a client no processing happened, so it may resend even a non-idempotent request (RFC 9113 section 8.7); it stays for streams refused before dispatch | gateway-io's soak saw 21 resets in an hour under overload, all `Transport(ExchangeDeadline)`, which proxies read as a crash. The cause, reproduced over a Unix socket (`tests/deadlines.rs`): net-io checks the exchange deadline in its wait to write too, and a deadline that passes there closes the connection abortively without calling the session. Once a keep-alive reply's last part was with net-io, serve-net armed the 1 s idle trim, so a client (or proxy) that took more than a second to read the last of a reply was reset mid-reply. A deadline for the next wait for input has no business bounding the write before it. Security: a client that stops reading is still cut after `write_stall` (tested), and the minimum outbound rate still applies; no deadline is dropped, only moved past the write it was never meant to bound. Cost: one check that net-io's output is empty per deadline set, one `Option<Instant>` per connection, and on HTTP/2 one pass over the open streams per write (allocating nothing unless one is late). Measured on Linux (WSL), optimized, 4 keep-alive clients on loopback for 4 s a run, before and after interleaved: medians 55,955 and 55,304 requests/s on the reactor (9 and 12 runs), 45,931 and 45,444 on the blocking driver, inside the 10% spread between runs, so no cost is measurable. The 503's `retry-after` is written only on a timeout |
| D-125 | 2026-12-03 | 0.10.0 is released as "Streams": sized streamed replies and streamed replies over HTTP/2 (D-124). The beta moves to 0.11.0 with its exit unchanged, the pre-1.0 polish to 0.11.x, and FastCGI and the beta's soak jobs with them | web-net's `Body::from_reader` needs both now to serve file downloads, and adding public items means a minor version; the beta's exit is still weeks away (as in D-123), so the beta takes the next number rather than holding a finished feature back |
| D-124 | 2026-12-03 | A streamed reply may declare its length: `HttpReply::stream_sized(len)` writes `content-length: len` instead of chunked framing (`ReplyStream::remaining` gives what is left). Each part is checked against the length before any of it is written: a part that would go past it, or a last part (`Done` or `Close`) that leaves it short, fails the reply with a `service_error` (`a sized reply sent more than its length`, `... ended short of its length`). Nothing of the failing part leaves. Over HTTP/1.1 the first part's failure is a 500 and a later part's an abortive close; the connection is never reused. Over HTTP/2 the first part's failure is a 500 on that stream and a later part's resets the stream with `INTERNAL_ERROR`; the connection goes on. To `HEAD` the head (with the length) is the whole reply and the service is not called again, chunked or sized. Streamed replies now run over HTTP/2: the service is asked for the next part only once h2-net took the last one whole under the stream's and the connection's windows, one part per stream per pass, made once the output is with the transport (as HTTP/1.1 makes a part once the client took the last); a sized stream maps to `content-length` and `END_STREAM`, which h2-net checks again. An HTTP/2 stream whose reply makes no progress (its window shut) for `write_stall` is reset with `CANCEL` and ends as `TimedOut`, for whole replies too. `Family::reply_fault` lets a family name why `respond_stream` failed. On HTTP/2, `More` without a stream is now the 500 it is on HTTP/1.1 | a download's size belongs in its head (progress, resumable clients, and the connection kept), and a declared length is a promise the server must not break silently: a body that goes past its length would be read as the next response, and a short body ending cleanly would look whole. Checking before writing means a client never sees a body that looks complete when it is not. The windows are HTTP/2's own backpressure, so a part is made only when the client can take it, and memory per stream is one part plus h2-net's bounded output. Security: a client that never opens its window held a stream (and its part) for as long as the connection lived; the stall bound ends that. Memory per streamed reply: one part (the service's size) on both protocols, plus `max_pending_output` per connection, measured flat across 64 streams of 1 GB at once (`tests/stream_memory.rs`, Windows, optimized): 21 MB above idle over HTTP/1.1 (64 connections) and 5.5 MB over HTTP/2 (64 streams on one connection), the same over the second half of the bytes as over the first. Cost: one compare per part; on HTTP/2 one `Vec` of stream ids per pass (as before) and one deadline per sending stream |
| D-123 | 2026-11-20 | 0.9.0 is released as "HTTP/2": HTTP/2 over h2-net (D-120, D-121), `WsSender::close` (D-122), the exchange record (D-119), and http-net 0.10 (D-118). The beta moves to 0.10.0 with its exit unchanged, and the pre-1.0 polish to 0.10.x; FastCGI, planned for the beta, moves with it | http-net 0.10 changes what serve-net re-exports, so semver needs a minor version for anything released from main; the beta's exit (two weeks on a production site, a real wrapper, no API change across two beta releases) is weeks away, while HTTP/2 is done and gateway-io needs the close now. A version number is cheap before 1.0; the beta's criteria are not, so they stay as they were |
| D-122 | 2026-11-20 | `WsSender::close(code, reason)` ends a WebSocket from any thread with the close handshake. The close is queued after the messages already queued (the first close wins; a repeat, or a close once the connection closed or began closing from either side, does nothing and returns `Ok`); sends are refused with `Closed` from then on. The worker sends the queued messages, then the Close, and waits 5 s (`CLOSE_WAIT`) for the client's answer, as for a close the service starts. When messages ahead of the Close cannot leave (the client does not read), the connection ends 5 s after the worker took the close, without the handshake. The end is `EndReason::ServiceClosed` | a revocation or a session's end decided on another thread could only eject the socket abortively, so the client could not tell a revocation from a network fault. Queued order keeps what the service sent before the close (as a browser's `close` sends what it buffered first); the bound keeps a client that does not read from holding a revoked connection open for the two ping intervals it would otherwise get. Security: a revoked connection ends within 5 s of the worker seeing the close, plus the time for messages queued before it to leave, which the output budget bounds; nothing is sent after the Close. Cost: one flag check per outbox drain, and one allocation (the reason, at most 123 bytes) per close |
| D-121 | 2026-11-20 | Cleartext HTTP/2 with prior knowledge is an engine choice, `EngineChoice::Http1OrH2ByPreface` (feature `h2`): a connection whose first 24 bytes are the HTTP/2 preface is served as HTTP/2, any other first bytes as HTTP/1.1. Validation refuses it on a listener whose ingress is not a trusted proxy (`RuleId::PriorKnowledgeWithoutProxy`). The bytes are waited for while fewer than 24 have arrived, under the head deadline that runs from accept | behind a proxy that speaks HTTP/2 to its backends, TLS ends at the proxy and there is no ALPN to ask; the preface is the only signal (RFC 9113 section 3.3). On an open port it would let any client skip TLS, so the rule makes the choice impossible there rather than a documented risk. Security: `Upgrade: h2c` is still never honoured; the client facts come from the proxy's forwarded header or PROXY header exactly as for HTTP/1.1 (tested). Cost: one compare of at most 24 bytes at the first read of a connection on such a listener, none elsewhere |
| D-120 | 2026-11-20 | HTTP/2 over h2-net, feature `h2` (h2-net 0.3, optional): a connection speaks HTTP/2 when its profile picks the engine by ALPN (`Http1OrH2ByAlpn`) and the handshake negotiated `h2`. Each stream runs on its own exchange (D-119) through the family's head, the service's `head`, the control line, admission, the checkpoints, and the service, as an `HttpRequest` whose `RequestSeq` is the stream id; the reply is read from its parts (`Family::h2_reply`, with `date`, `content-length`, and `retry-after` added as HTTP/1.1 adds them) and written with h2-net. A deferred reply has its own slot per stream, woken by its generation. A refusal answers that stream with its status and the connection goes on. The exchange deadline is the earliest stream deadline (the request deadline while a body is read, the reply deadline while a reply is deferred); while only deferred replies are open, the idle wait is stretched past the reply deadline. A drain is h2-net's two-step `GOAWAY`; a stop closes at once; an h2-net error that `is_abuse()` ends the connection as `EndReason::Abuse`, which a gate can count. h2-net's settings come from the profile: the header list from the engine's header budget, the stream window from the body limit (at most 256 KiB), the output from `max_pending_output`. Not yet: a streamed request body or a streamed reply over HTTP/2 (answered 501 and 500 with a `service_error`), and upgrades (refused with 501; WebSocket over HTTP/2, RFC 8441, is later) | one engine slot cannot carry several requests; the exchange is what makes `Envelope` and `ReplyToken` mean what the API already says they mean. Security: every check an HTTP/1.1 request passes, an HTTP/2 one passes too, after h2-net's own budgets; a refused stream does not end the connection, so one bad request costs its sender no more than it costs the server. Cost: one exchange per open stream (reused through a spare list of 16), one `Vec` of field references per reply, and h2-net's own costs |
| D-119 | 2026-11-20 | A request's state (envelope, request record, body, reply, deferral slot and generation, parked place) moves out of `Conn` into an exchange record (`conn/exchange.rs`), and the steps that do not depend on the protocol run on an exchange and return a decision instead of writing: `begin` (the per-request envelope facts, the record, the observer, `head` with its panic caught), `admit` (the head's action, the control line, admission, the admitted checkpoint, a declared body over a buffered limit), `ready_reply` (the generation, the deferral link, the parts), `call` (the dispatch hook, the in-call mark, the panic, the misdeclared check), and `finish` (the counters, `done`, the observer, admission's release). HTTP/1.1 holds one exchange and writes the answers as before | a protocol with several requests in flight on one connection (HTTP/2) needs these steps once per request; one copy of them, used by every protocol, cannot drift the way two would. No change in behaviour: the whole suite passes unchanged. Security: the same checks, in the same order. Cost: none; the same work, through a field of `Conn` instead of on it |
| D-118 | 2026-11-20 | serve-net moves to http-net 0.10 | h2-net is built on http-net 0.10 and hands requests over as its `OwnedRequestHead`; serve-net's `HttpHead` wraps `RequestHead`, so both must be the same http-net for an HTTP/2 request to reach an `HttpService` unchanged. 0.10 also carries http-net's review fixes (a linear `forward_from`, trailers without framing fields, wider `Debug` redaction). The only code change is the test helper's `Asked`, now a `Method`. Because serve-net re-exports `http_net`, the change is breaking for code that uses the re-export, so the next release is 0.9.0. Security: the review fixes; nothing in serve-net checks less. Cost: none measured on the request path |
| D-117 | 2026-11-20 | The restart tests pace their clients (5 ms between one client's requests) and give each connect 2 s (`CONNECT_WAIT`) | `test_i9_kill_before_the_new_server_starts` failed on main CI (windows-latest, blocking driver, 2026-11-19) with nothing served after the kill, 43 s into the test. Each request is a new connection the server closes, so each leaves a server-side TIME_WAIT pair for 2 minutes on Windows. Unpaced, a restart test opened about 1,500 connections; a CI job runs the suite four times within minutes, and a local loop showed 12,608 live TIME_WAIT pairs on one server port against 16,384 client ports, because later runs got server ports earlier runs had used. On the hosted image a connect to a pair in TIME_WAIT is dropped and retried for about 21 s (net-io R-44), counted as the host's failure; two in a row on every client outlast the 30 s window. Paced, a test opens about 300 connections, still dozens in each 50 ms step of a hand-off; a dropped handshake costs 2 s and the next try takes a new pair. Nothing in the library changed: the server answered every connection it was given. Security and cost: test only |
| D-116 | 2026-11-19 | A new connection stays in net-io's `Idle` phase until its first byte; only the head deadline runs (from accept, `head_timeout`). The first byte of every head, the first request's included, moves it to `Receiving`, which starts the inbound rate; the first request's deadline still runs from accept, a later request's from its first byte | Chrome opens a spare preconnected socket per page load and often never writes to it. With `Receiving` at accept, net-io's inbound rate ran from accept and closed the silent socket after its fixed 5 s grace as `SlowPeer { In }`, which bouncer-io counts as a strike: normal visitors were banned once enforcement was on. In `Idle` the rate does not run, so the head deadline closes it as `ExchangeDeadline` (no strike), or the idle timeout does if it is shorter. net-io already moves `Idle` to `Receiving` on the first plaintext byte on both drivers; serve-net sets it too so the contract is its own. TLS: the handshake does not start the rate either (tested). `tests/preconnect.rs` covers silent, and one byte then nothing, over plain and TLS on both drivers. Security: a byte that starts a head starts the rate as before, so slow-header trickling still closes as a slow peer. A silent socket is held up to `head_timeout` (10 s default) instead of the 5 s grace, but it holds no request buffer, the per-source caps and the soft cap count it, and a drain or a shed now takes it at once (net-io closes `Idle` connections with no input first). It no longer earns a gate strike; a gate that wants to catch floods of silent sockets can count `ExchangeDeadline` closes with no bytes in at its own, higher threshold. Cost: none on the request path (one phase set per connection, as before); a silent socket can hold its seat up to `head_timeout` minus 5 s longer |
| D-115 | 2026-11-19 | `WsSender` pushes reach the client while it sends, on both drivers, without waiting for a ping: serve-net asks net-io for a completion queue of at least 4 posts on every worker (`MIN_COMPLETIONS`); on the blocking driver a write on an upgraded connection is followed by a park of no length before the next read; `waker()` takes net-io's completer for every connection that asks; and a WebSocket drive stopped by the output budget keeps the rest of its input in the backlog and reads on once the output drains | proxy-net's bridge found pushes held until the next ping (Windows, and wss on loaded Linux). `tests/ws_push.rs` reproduced it on the blocking driver and traced three causes. (1) net-io 0.7's blocking default is a one-slot completion queue, and its queue cannot hold one post in one slot: a second post before the first is taken looks like a free slot, overwrites it, and the worker never sees a post again. Four slots is the fix; the reactor keeps `max_deferred_per_worker`, now never under 4. (2) net-io drains the wake channel when it fires during a wait to write and goes on writing, so the post stays queued and its pending flag blocks every later wake until one is taken; only a park or a read woken another way takes it. The park after a write takes it (as `on_wake`) or finds none (its timeout goes on as the write's `on_writable` did). With it off the 32 KiB-reply tests stalled every run; with it on, none in 40. (3) Found by reading, not by a failing test: `cx.completer()` is what tells net-io a connection waits for posts while it reads, and the cached per-worker waker skipped it after the first connection; it matters on the blocking driver on Linux while a WebSocket is part-way through a message (an idle one waits for posts anyway). (4) A drive that returned `(0, Write)` left input in net-io's buffer, which net-io hands back only when more arrives; seen on Linux as a server that read 42 of 200 messages. All three of net-io's parts are reported to net-io. Security: nothing checks less. The backlog is bounded: it takes input only on a drive that returns `Write`, at most one read buffer, and the connection reads again only once a drive emptied it; the drive's read loop stops when a pass moves nothing. Cost [est.]: the park is one atomic swap, a queue check, and a clock read per write that completes on an upgraded blocking connection, no sleep; the queue is 32 bytes a slot (128 bytes a blocking worker); the backlog copy happens only when the output budget is full; on Linux the blocking driver polls once before each receive for a connection that took the completer, as net-io documents |
| D-114 | 2026-11-18 | A reply can be read back: read-only accessors on `HttpParts` (`status`, `header`, `header_all`, `headers`, `body`, `is_streamed`, `closes`, `retry_after`), reached through the existing `Reply::parts`, ship in 0.8.2 | an application that caches whole pages needs the status, fields, and body a service set; `HttpReply`'s setters already own the names `status`, `header`, and `body`, so the getters go on `HttpParts`, where they read the same names as the request side. `headers` returns the request side's `Fields` through a new private source, so no new public type. Additive only (cargo-semver-checks clean). Security: the getters expose what the service itself set, including `set-cookie` values, to the service; `Debug` still redacts them. Cost: none on the request path; each accessor borrows the reply's buffers, `header` is a scan of at most 64 fields |
| D-113 | 2026-11-12 | 0.8.1 takes net-io 0.7.2, its security release, and raises the requirement to it; there is no serve-net 0.7.x patch for net-io 0.6.3 | serve-net 0.8.0's `net-io = "0.7.1"` already resolves to 0.7.2, but raising the floor keeps a stale lock file or a pinned build from staying on the defects, and the full gate ran against 0.7.2. serve-net 0.7's `net-io = "0.6.2"` takes 0.6.3 with `cargo update`, and a 0.7 user needs 0.8.0 anyway for its two high advisories, so a 0.7 patch would only repeat what the resolver does. Security: the five net-io fixes reach every 0.8 build. Cost: none at run time; a Unix listener in a world-writable directory without the sticky bit is now refused at bind |
| D-112 | 2026-11-11 | The review's fixes ship as 0.8.0 now, not as a 0.7.x patch, and 0.8.0's exit items that wait on others move to 0.9.0: net-io 0.8 (drain grace, `on_drain`, per-listener workers, the idle-reply linger), FastCGI (fcgi-net is not published), the two-week production site, and a real application wrapper | the WebSocket fix needs ws-net 0.9, whose types are part of serve-net's API, so it cannot be a 0.7 patch (a 0.x patch must not break the API); none of the moved items has a date, and two high-severity fixes cannot wait on them. Security: the fixes reach users now. Cost: 0.9.0's exit carries what 0.8.0's did, and 0.8.x patches take net-io's security releases as they land |
| D-111 | 2026-11-11 | An independent review of 0.7.1 found two high, four medium, and six low defects; each is fixed with a test that fails without it. (1) T-42: the TLS server name was dropped, never compared with `Host`, and not shown to services, so a per-host client-certificate policy in the TLS acceptor could be stepped around with one name in the handshake and another in the request. A request whose host differs from the server name is now answered 421 (`RefusalKind::Misdirected`) before `head`; `ListenerSpec::allow_sni_mismatch(reason)` turns it off; `Envelope::tls` and `HeadContext::tls` give the handshake's facts (net-io's `TlsInfo`, shared, no allocation), the verified client key hash among them. (2) WebSocket origins: already fixed on this branch (D-103, ws-net 0.9, same-origin by default). (3) Panics outside `call`: admission is released through a guard, so a panic in `done` or the observer cannot keep a permit; `head`, `done`, and `upgraded` are caught under `catch_service_panics`; the request record exists before `head`, so `done` follows a panicking `head`. (4) A panicking WebSocket handler with catching off skipped `closed`, left its senders open, and stayed in the drain registry: the drive now catches the unwind, puts the link back, and resumes it, so the close that follows cleans up; nothing new is caught. (5) A reload's transport limits never reached a kept listener (net-io fixes them at bind and has no way to change them): such a reload is refused with `ReloadListener` instead of reported as applied. (6) A reply body, `body_static` included, was copied whole into the connection's output buffer and held until the client took it (eight stalled clients of an 8 MiB body held 64 MiB): `Family::reply_body` (provided) names the body, and serve-net sends it from the reply data as net-io's budget takes it. (7) `Discard { max }` counted the head; (8) a panic in `call` left the worker marked in a call, so health reported it stalled; (9) `max_deferred_per_worker` capped nothing: each worker now counts its parked requests and refuses past the cap with the busy refusal (T-26); (10) wiping missed grown buffers, unsent deferred replies, and offload copies; (11) `PublicBind` skipped inherited and handed-off sockets: the fallback is checked at build and a passed socket's address at bind; (12) the docs advertised FastCGI and other behaviour the code did not have: corrected. Also: each worker reads the tables through its own cache at accept (one atomic, not two lock pairs); `Running::drain` waits at most 5 s past its deadline (`DrainReport::stuck`); the real-clock loopback timeout test uses deadlines a loaded machine meets. Not fixed here: http-net's `OwnedRequestHead` (the head an offload job copies) has no way to zero it; net-io's security patches on its 0.6 and 0.7 lines are not yet published (0.8.1 takes them) | each finding is a gap between what the docs promised and what the code did, and most are reachable by a client or a misbehaving service. Costs: the host check, one string compare per TLS request (about 10 ns [est.]); the admission guard and the in-call guard, nothing measurable (a drop at the end of a scope); the WebSocket catch, a landing pad, free until a panic; the reply body, one copy fewer per reply byte and one more push call per reply; the parked count, a load and a store per deferral; wiping growth, one extra copy only when a wiping buffer grows (rare once pools are warm); offload and `DetachedHead` zeroing on every profile, about 2 to 5 us per 64 KiB of offloaded body and 50 ns per head [est.]; the drain bound, one thread per drain. Security: every item narrows what a client or a broken service can do; the reload refusal makes an operator re-add a listener to change its transport limits, where before the change silently did nothing |
| D-110 | 2026-11-09 | The first custom family, built from the public API alone as an outside crate would build one: a line-based key-value protocol (`GET`, `PUT` with a declared value length, `QUIT`) in `tests/custom_family.rs`, served through `bind_family` with pipelining, a value split across reads, refusals in the protocol's own terms (`-413` for a value over `max_body`, `-400` malformed, `-431` for a line that never ends), a drain, and a reload. It runs with and without the `http1` feature. Two gaps found and fixed. (1) Nothing tied a profile's engine choice to the family being bound: `bind` served HTTP on a profile marked `EngineChoice::Custom`, and `bind_family` served its family on HTTP profiles, against `docs/API.md`. New rule `RuleId::EngineFamily`, checked at `bind`, `bind_family`, and reload before anything binds or changes; a custom family's server gives profile 0 `EngineChoice::Custom`, since the default profile is HTTP. (2) A custom engine holds the client's bytes but could not read the profile's wipe setting (`Profile` had no getter), so it could not honour a wiping profile. New `Profile::wipes_buffers`. Friction left as it is: `Refusal::status` is HTTP-shaped (400 to 599), which a family maps to its own codes, and a body slice must stay valid until the next engine call, which the engine meets by dropping handed-out bytes at the next `feed` or `poll` | the prototype is the 0.8 plan's custom-family item and the only check that the Tier 3 API works for anything but HTTP before the 0.9 freeze. The family is told apart from HTTP by `TypeId`, so the `Family` trait does not change. Security: a listener can no longer serve a protocol its profile does not name, so a profile's limits, ALPN ids, and ingress rules (`IngressNeedsHttp`) describe what it actually serves; a custom engine can zero client bytes under a wiping profile. Costs: one `TypeId` compare and one pass over the listeners at bind and at reload; nothing per connection or per request |
| D-109 | 2026-11-09 | The tests in `tests/idle.rs` run one at a time (a shared lock), because each measures the whole process's live heap: run together, one test's connections and replies were counted in another's numbers. Linux CI read 1,429, 3,087 and 4,214 bytes per idle connection for the same code, and failed the 4 KiB bound on the last; run alone, the same build measures 3,783 bytes in three of three runs (net-io 0.7.1, WSL), and macOS and Windows CI stayed within 20 bytes of their earlier 2,990 and 4,020. D-094's 3,909 on Linux was read the same way and is replaced by 3,783 | a bound checked against a number that moves by 2.8 KB from run to run proves nothing either way; serial costs the CI job about 20 s. NFR-3 still holds on Linux, with 313 bytes to spare |
| D-108 | 2026-11-08 | serve-net moves to net-io 0.7.1 (0.7.0 plus idle TLS connections giving their buffers back on the reactor, its D-200) and tests against tls-net 0.9 (0.7.1 first accepted net-io `>=0.4, <0.8`, closing D-107's wait; 0.9 fixes a client-reachable panic in a session's `encrypt` and `close`, and the end-to-end TLS tests pass on it unchanged). On the reactor with no `max_connections`, serve-net now picks the hard cap itself from `net_io::descriptor_limit()` with net-io's own rule (10,000, or the soft `RLIMIT_NOFILE` less two descriptors per worker and 64 spare, at least 16) and sets the soft cap under it with the usual headroom: 8,750 of 10,000 by default, 154 of 176 on a stock macOS with 8 workers. The hard cap is always passed to net-io, so serve-net and net-io agree on it. The limit is read once at start; a reload keeps to it, because net-io checked its hard cap against that value. An explicit `max_connections` and the blocking pool do not move with the limit: an explicit cap the descriptors cannot hold is still refused at start, which names the problem | D-075 left the soft cap at 8,750 under a hard cap net-io could lower to 176, so on a low limit every connection between the two was reset instead of answered 503, and the soft and per-profile caps never ran. Now the busy refusal always comes first. Security: the busy refusal and the profile caps hold under a low limit, where before a flood past the hard cap met only resets; no new input is trusted (the limit is the process's own). Cost: one `getrlimit` at start and one at each `validate`, none per connection. The 24 h soak reruns on net-io 0.8 before 0.8.0 ships, since 0.8 changes the drain and the linger again |
| D-107 | 2026-11-08 | serve-net 0.8 takes ws-net 0.9 (its beta, the API it means to freeze) in place of 0.8, and moves to net-io 0.7 as soon as tls-net accepts it; until then the branch stays on net-io 0.6.2. `net_io::descriptor_limit()` (net-io 0.7) then places serve-net's default soft cap under the hard cap net-io picks from `RLIMIT_NOFILE` (D-075) | ws-net 0.9 builds and passes every test unchanged; it arms the 5 s close timeout from the start (a peer that never answers a Close no longer holds a connection) and validates a single-frame text once, and its surface is the one 1.0 freezes, so serve-net's own API review in 0.9 works against it. net-io 0.7 is the hardened transport the upstream table asks for from serve-net 0.7 on, but tls-net 0.6.0 depends on net-io `>=0.4, <0.7`, so serve-net's end-to-end TLS test cannot build against 0.7 (two net-io versions, two `TlsAcceptor` traits); tls-net was asked for a release that accepts 0.7. Shipping 0.8 without the TLS test is not an option. Cost: none until the move; then the 0.7 soak numbers decide whether the 24 h soak reruns |
| D-106 | 2026-11-08 | The two manual-clock loopback tests (`test_loopback_a_slow_body_is_answered_by_the_request_deadline`, `test_loopback_manual_clock_drives_the_head_deadline`) wait until the server's `bytes_in` shows what they sent before they move the clock, instead of sleeping 100 ms | net-io stamps a connection's accept time from the server's clock when it accepts. On a loaded machine the accept came after the test's move, so the connection took the moved time, its deadline lay ahead of a clock that never moves again, and no wake could ever fire it: the tests saw nothing in 30 s. An A/B of v0.7.0, v0.7.1, and the 0.8 branch failed at the same rate, so it was the tests, not a change. A wait on what the server has done replaces a guess at how long it takes, which is the event-based wait the register asked for. Test only; no cost in the crate |
| D-105 | 2026-11-08 | The 101 of an upgrade is a reply start (`begin_reply`), and the upgrade request ends as `Upgraded`, with `HttpService::upgraded` and `opened` called, only after net-io reports the 101 flushed (`Step::Write`, then `on_writable`). A gate denial before then is answered with the HTTP refusal for the gate's status (403 when it gives none in range), the request ends `Denied`, and no service hears of a switch | the gate decides at the socket write, after the session's step returns, so the old order told the service a socket was open, sent its first frames behind the 101, and reported `Upgraded` for a connection the client never saw switch; with no reply start marked, net-io could not even offer the refusal. Security: the gate's denial reaches the client as a status, as it does for every other reply, and a denied upgrade never runs WebSocket code. Cost: one more step per upgrade (the flush callback), about 1 µs [est.], and frames sent from `opened` leave in a second write instead of sharing the 101's |
| D-104 | 2026-11-08 | serve-net 0.8 takes ws-net 0.8 (from 0.2) and tests against tls-net 0.6 (from 0.5). Under a wiping profile an upgraded connection's end now zeroes ws-net's own input, message, and output buffers (`Connection::wipe`) besides serve-net's copies and backlog, which closes the wipe gap D-079 recorded | ws-net 0.3 to 0.8 carry security fixes serve-net's users had no way to take while it pinned 0.2: allocation failure answered 1011 instead of aborting the process, the wipe that covers spare capacity, a head error that sticks instead of resuming the scan, and the origin policy D-103 uses. `ws_net` types are in serve-net's public API (`WebSocketTarget::limits`, `origins`), so the bump is a minor version. The build and every test pass unchanged. Cost: the wipe runs once per upgraded connection at its end, only under a wiping profile, linear in ws-net's buffer sizes (a few KiB for a quiet socket) [est. about 1 µs] |
| D-103 | 2026-11-08 | A WebSocket upgrade is judged by the target's origin policy (`WebSocketTarget::origins`, ws-net's `OriginPolicy`) before admission: same-origin by default, with a missing `Origin` accepted; a disallowed page is 403 (`RefusalKind::CrossOrigin`), more than one `Origin` is 400. The page is compared with the request's authority as serve-net resolves it (the trusted proxy's with `trust_host` on, else the `Host` field), through a new provided method `Family::upgrade_allowed` that sees the head view; the default allows, so custom families are unchanged | a browser attaches cookies and HTTP credentials to an upgrade from any site, so without a check any page could act as its visitor over the socket (T-41, CWE-1385); ws-net's own server path refuses that by default and serve-net's did not since 0.6, which left the defence to every service. Comparing with the resolved authority, not the raw `Host` (ws-net's choice), keeps a site behind a proxy that rewrites `Host` working when `trust_host` is on, and fails closed when it is off. A missing `Origin` is accepted because only browsers carry ambient credentials and every browser sends one; `allow_missing(false)` is there for those who want it. The check sits in `head`'s borrow because the upgrade call later sees only the engine. Cost: one scan of the fields and two small parses per upgrade, about 100 ns [est.]; the default policy is a constant, and an allowlist lives behind an `Arc` shared by clones of its target, so nothing allocates per upgrade for a target built once. `any_origin` is loud on purpose |
| D-102 | 2026-11-07 | A refusal written before any request was read (the busy refusal at open, and the head-stage refusals through `refuse_without_request`) sets the phase to `Sending` before it flushes, so net-io closes it with the graceful linger; released as 0.7.1 | net-io skips the linger for a connection in `Idle` with nothing readable, which is right between exchanges but not at open: the busy refusal (D-013) is written before the client's request arrives, the close came first, the request drew a reset, and Windows drops received data on a reset, so the client saw error 10053 instead of the 503 (9 of 40 local runs of `test_loopback_rounds_at_the_soft_cap_leak_nothing` on the Windows blocking driver, 0 of 40 with the fix; once in main CI after 0.7.0). A reset is what D-013's 503 exists to avoid (a proxy turns it into 502). Cost: a refused client that keeps sending holds its place up to the linger (2 s or 64 KiB by default) inside the soft-to-hard headroom, a blocking-pool thread on that driver; past the hard cap net-io resets as before; a client that reads the 503 and closes is released at once; nothing per request. Security: a flood past the soft cap is still bounded by the hard cap, and a connection could already hold its place until the head timeout before this change |
| D-101 | 2026-11-07 | The 24 h soak on net-io 0.6.2 and the final 0.7.0 code passes 0.7's exit: 183,854,328 requests, no unexpected answer, no transient failure, descriptors 143 to at most 148, RSS 18,700 KiB at the baseline and at most 20,736 KiB. 0.7.0 releases on it. NFR-18's 1% bound is checked on live heap, not RSS, from a counting allocator in the soak's server before 0.9 (ROADMAP register) | RSS on a shared, loaded host moves with the kernel and the allocator, not with what serve-net holds: the 0.6.2 run's hourly mean rose 4% (18.5 to 19.3 MiB) while the 0.6.1 run under the same mix fell 43% (15.2 to 8.7 MiB), and the leak test (D-093) shows the heap flat over 100,000 connections. A 1% RSS bound would pass or fail on host noise; a heap count is exact. Cost: the counting allocator is in the soak's server only, not in serve-net; about 2 atomic adds per allocation there [est.] |
| D-100 | 2026-11-06 | T-30 is closed on Windows in 0.7.0: `tests/restart.rs` runs on every system, each server in it with a per-source cap of 64 (and a 64-thread pool on the blocking driver), and `docs/DEPLOYMENT.md` and `docs/PLATFORM-NOTES.md` say to start the new server with the old one's caps and workers or more. The I-9 kill tests run until a request begun after the kill is served (up to 30 s) instead of for a fixed 300 ms | net-io (R-43) traced every reset in the Windows failures to the new server refusing at its own caps: on the blocking driver one connection per worker and 16 per source, while the old server's clients move over on a loaded host; two servers on one socket in one process are supported. Every test client comes from 127.0.0.1, so the per-source cap is the one a test hits; 64 is net-io's own figure (0 of 60 failures), and 256 is above the blocking driver's global cap, which net-io refuses. The fix is in test configuration and docs, not in code, so it does not touch the soak's build. A fixed 300 ms window after the kill failed once at load 500 with nothing yet served; waiting for the first served request keeps the same guarantee. Hosted Windows CI then failed the kill tests on the blocking driver: requests begun after the kill went unanswered past the client's 5 s read timeout. net-io traced it with an event sink on one starved core: the new server's 256-thread pool took 11 s to open its door while the requests waited in the backlog, then answered each in about 1 ms; nothing was held or lost. So the test servers run a 64-thread pool on the blocking driver (a hard cap of 64, which the per-source 64 fits) and the clients wait 30 s, and every restart test runs on every driver. A connect that times out is not counted as a loss: four clients hold at most four queued connections, so the backlog cannot fill, and an unanswered handshake is Windows loopback dropping a port pair still in TIME_WAIT (net-io R-44, once on the Windows reactor in CI); a refusal or reset still fails. Cost: none at run time; the guidance asks a deployment to size the incoming server at least like the outgoing one, which a restart already needs |
| D-099 | 2026-11-06 | serve-net 0.7.0 requires net-io 0.6.2, and its release waits for a fresh 24 h soak on 0.6.2 and the final 0.7.0 code (gate tag included). The soak on 0.6.1 runs to its end as extra evidence; `compare soak` takes a port so the two run side by side | net-io 0.6.2 changes how a drain is decided (by the connection's owner through its wake channel) and how a drain waits for admissions, both on the path the soak and the restart tests exercise; with no lockfile, every new build resolves 0.6.2 already, so a soak on 0.6.1 would not describe what users run. The cost is about ten hours on the release date. net-io's B-13 (3 system calls per echo round trip on the Linux pool, from 2) is the pool driver, not the reactor serve-net uses by default |
| D-098 | 2026-11-06 | `Envelope::gate_tag()` returns the `GateTag` from `Gate::admit` (net-io's `ConnectionInfo::gate`), copied into the envelope when the session opens; `GateTag` is re-exported. It ships in 0.7.0 rather than 0.7.1 | bouncer-io's 1.0 readiness asked for it: without it each integration keeps a map from connection id to tag, a lock and a lookup per request. Cost: 8 bytes per connection (envelope 120 to 128 bytes, measured) and one copy at open; nothing per request. It is additive and off the request path, so it does not change what the soak measured; the release notes say the soak ran the code before it. The tag is the gate's own value, set server side, never from the client |
| D-097 | 2026-11-07 | 0.7.0 is released as "Hardening" with FastCGI moved to 0.8.0 (its items, T-19, and the `fastcgi_mapping` fuzz target); everything else in the 0.7 exit is met: the 24 h soak clean on net-io 0.6.1, `docs/SECURITY.md`, an attack test for every threat but T-19, the leak test, kill-at-every-step restarts, the loom models, the adversarial review with every finding fixed test first, and TLS with ALPN, the idle trim, and WebSocket push from 0.6 | fcgi-net is not on crates.io, a hard reason recorded in the ROADMAP; the 0.7 exit allows a moved item to wait for a crate that does not exist. NFR-5 stays a 1.0 blocker (`docs/STABILITY-1.0.md`) |
| D-096 | 2026-11-06 | The loom models are complete for 0.7: besides the snapshot, the deferral slot, and the in-flight cap, two concurrent drains (the shorter deadline wins), a drain against an upgraded connection closing (no goodbye left waiting), and a `WsSender` push against the close (nothing queued survives). `Merged` and the outbox use the `crate::sync` shim so loom explores them, and CI runs the models with every feature. The drain model found a race: `request` collected the registry and then recorded the goodbyes under a second lock, so a connection that closed between the two left an id nothing would clear, and the drain waited out its whole 250 ms; the registry now stays locked while the goodbyes are recorded | written test first: the model fails with the old lock order and passes with the new one. Cost: one lock held a few instructions longer, once per drain |
| D-095 | 2026-11-06 | Idea I-9, kill-at-every-step restart testing: `tests/restart.rs` kills the old server (a drop: shutdown with no deadline) before the new one starts, right after it starts, after the old door closed, and mid-drain, under steady load. What must hold at every step: no connection refused, no failure of a request begun after the kill, and requests served after it | the graceful hand-off (T-RST) promises zero refused or reset; a kill cannot keep requests the old process had taken, so what is tested is that the loss stays inside them and the socket never stops accepting. A reset seen at `connect` for a connection the old server had taken when it died is that in-flight loss. Unix only, as T-RST is (T-30 on Windows) |
| D-094 | 2026-11-06 | Idle memory per connection, measured in CI: 3,116 bytes on macOS, 3,909 on Linux, 4,153 on Windows (local). The upgrade target is boxed (8 bytes inline instead of 104, allocated only for an upgrade request) and the streamed-body limit is one field; `tests/idle.rs` enforces 4 KiB on Linux and macOS and 4.25 KiB on Windows | NFR-3 (4 KiB) is met on Linux and macOS. On Windows the same serve-net code measures about 150 bytes more, which is net-io's per-connection completion-port bookkeeping; the remaining serve-net candidates (`Request` and the reply parts held inline) would need a box on the request path, against NFR-2. Recorded in the polish register: ask net-io for a smaller idle footprint on Windows, or move `Request` into a slot reused across requests |
| D-093 | 2026-11-06 | The leak test (NFR-19): `tests/idle.rs` opens, answers, and closes 100,000 connections on Linux (the server closes each, so client ports are not held), and the live heap over the second half must not grow by more than 32 KiB. Two reactor workers, so their buffer pools fill in the warm-up | measured at 40,000: 0 bytes in each half. With 32 workers the first halves grew in whole 16 KiB pool buffers (pools still filling across workers), which is not a leak but would hide one; two workers separate the two. Linux only: macOS and Windows have about 16,000 ephemeral ports. Runs in the CI idle job |
| D-092 | 2026-11-06 | WebSocket push and the drain's goodbye, on net-io 0.6.1's wakes for reading connections. `WebSocketConn::sender()` gives a `WsSender` (Clone, any thread) over an outbox bounded by `max_pending_output`; a push posts one wake per batch and the worker moves the queue into ws-net while the output budget allows, so a slow reader fills the queue and later sends are refused (`Full`). Upgraded connections register with the drain switch; a drain through `Running::drain` or `DrainHandle` posts a drain wake to each, which closes with 1001, and `Running::drain` waits for those goodbyes (at most 250 ms, never past the deadline) before net-io's shutdown closes idle connections | an owned handle that receives would need a thread per socket (D-079); a sender that only queues keeps the reads on the worker. One wake per batch keeps a burst of sends at one post. The goodbye wait exists because net-io closes idle-phase connections at drain start without a callback, and the drain wake and that sweep would otherwise race (seen on Linux in the tests). Security: the queue is bounded per connection, so pushes cannot outgrow the budget a client's reads set; queued copies are zeroed under a wiping profile when the connection closes. Cost: one lock and at most one post per send; a hash-map insert and remove per upgraded connection; up to 250 ms more drain time when upgraded connections are open. A drain started only on the owner's control line is not seen at its start, so a quiet socket closes there without a 1001 |
| D-091 | 2026-11-06 | A WebSocket message has `WebSocketTarget::message_timeout` (30 s by default, at least 1 s) from its first byte to its last; past it the connection closes with 1008. serve-net infers a message in progress from ws-net (bytes fed, no message out) and ends it on a text or binary message; ping and pong do not end it | from the 0.7 review: every byte refreshed the quiet timer, so a client that trickled a fragmented message held up to `max_message` (1 MiB by default) of ws-net buffer per connection for as long as it liked, multiplied by the connection cap. A time bound per message keeps that to what an honest client sends in 30 s. Cost: one comparison per read and the earlier of two deadlines; none for whole messages |
| D-090 | 2026-11-06 | A reload's limits reach an open connection at its next request for streamed bodies too: serve-net counts streamed pieces against the profile's `max_body` as the tables stood at the head (`Request::max_body`), where only the engine counted them before, with limits fixed when the connection opened. A connection keeps the profile it opened with: a reload that moves its listener to another profile reaches it when it reconnects | from the 0.7 review. Moving an open connection to another profile would leave its connection seat counted in the old profile's cap and its admission in flight under the old lane, so the profile is fixed at open and documented; the limits within the profile are what a reload changes. Cost: one comparison per streamed piece |
| D-089 | 2026-11-06 | Two more findings of the 0.7 review: V-24 is enforced (`trust_scheme` or `trust_host` on a single-address header or PROXY v1, which carry neither, is refused at build), and forwarded headers on a Unix socket with `UnixPeerTrust::AnyLocalPeer` raise the warning `AnyLocalPeerForwarded` | V-24 was declared and never checked, so a configuration that could not do what it asked built silently. The Unix case is a warning, not an error, because `AnyLocalPeer` is the only option on platforms without peer credentials; the warning names the socket mode as the only guard. Cost: build time only |
| D-088 | 2026-11-06 | Three findings of the 0.7 adversarial review are released at once as 0.6.3: input after a 101 goes to the upgraded protocol, never back to the HTTP engine (`process` returns when the state is `Upgraded`); with the RFC 7239 source and `UsePeer`, no `X-Forwarded-*` field is read when there is no `Forwarded` element; a PROXY v2 SSL TLV sets `https` only with its `PP2_CLIENT_SSL` bit | each is a client-controlled fact reaching the service: a smuggled request (with a spoofed client behind a trusted proxy), a host and scheme the configured proxy never manages, and a scheme a plain client gets. Cost: one state comparison per step in `process`, one source comparison on a rare path, one bit test per PROXY connection. The review's other findings (reload not moving open connections to a new profile, a WebSocket message held open by a trickle, forwarded headers on an `AnyLocalPeer` Unix socket, V-24 unchecked) are 0.7 work, recorded in `dev/ROADMAP.md` |
| D-087 | 2026-11-06 | serve-net 0.7 requires net-io 0.6.1, and an idle keep-alive connection is trimmed after `IDLE_TRIM_AFTER` (1 s) of quiet: the trim timer is the idle phase's exchange deadline, set after the phase; when it fires with no byte of a new head the connection drops its engine buffer, output buffer, body buffer, reply parts, and deferral slot, and keeps waiting. Measured: 4,049 bytes per idle connection for 10,000 on Linux (from about 8.9 KB), so NFR-3's 4 KiB is met; `tests/idle.rs` now enforces 4 KiB | net-io 0.6.1 hands back the output buffer when a session step ends in `Read` with a receive pending (serve-net request 4), which made the trim cost less than it frees. A busy connection never reaches the timer, so NFR-2 (no allocation per request) holds; the first request after a quiet second allocates its buffers again, about 1 µs [est.]. Security: none lost; wiped buffers were zeroed when cleared, and a token from an earlier deferral keeps its own reference to the old slot, whose generation no new deferral matches. The earlier soak on net-io 0.6.0 held about 540 MB and saw rare connection resets: net-io's buffer-budget defect, fixed in 0.6.1 (15 MB and no resets under the same mix), so D-086's "host noise" reading of the transients was wrong |
| D-086 | 2026-11-06 | NFR-5 is measured with `compare/` (unpublished, its own workspace, its own dependencies: hyper, hyper-util, tokio, mio): serve-net and hyper in processes of their own, one closed-loop `mio` load generator, equal replies and timeouts. The runs that count for 0.x: the server and the generator pinned to separate core sets on the 32-thread host (CPUs 0-15 and 16-31, separate cores and L3) in a quiet window, plus a hosted-runner workflow (`.github/workflows/compare.yml`) as a second view; a run on two machines is open in `docs/STABILITY-1.0.md`. The 24 h soak (NFR-18) is `compare soak`: a rate-limited mix (keep-alive GETs, 256 KiB replies, POST bodies, churn, malformed requests) checked every minute for RSS and descriptor growth past the 10-minute baseline and for any unexpected answer; a fresh connection that fails once and then succeeds is counted as transient and reported, and fails the soak above 0.1% | James's decision (relayed 2026-11-05) on the single-host method. Closed-loop numbers suit throughput; latency from a closed loop understates the tail, so no p99 claim is made from them. The transient class exists because a shared, loaded host resets about one fresh connection in 10,000 for both servers' clients; a kept-alive connection reset, or a fresh one failing twice, is still a failure |
| D-085 | 2026-11-05 | ALPN picks the engine in the session factory: net-io opens the session after the TLS handshake on both drivers, so `ConnectionInfo::tls` holds the negotiated id, and `EngineChoice::admits` decides before a seat is taken or any byte reaches an engine; a protocol with no engine refuses the session and reports `EndReason::NoEngine`. `Http1OrH2ByAlpn` runs HTTP/1.1 for `http/1.1`, `http/1.0`, or no ALPN, and closes `h2` until the HTTP/2 engine exists; `Http1` applies the same check. The acceptor, not serve-net, decides what is offered, so the docs tell deployments to offer only `http/1.1` until then. The end-to-end test uses tls-net 0.5 on ring as a dev-dependency only | serve-net takes any `net_io::TlsAcceptor`, so a runtime dependency on tls-net (and through it rustls) would break the no-third-party-runtime rule for no gain. Security: an HTTP/2 preface no longer reaches the HTTP/1 parser at all, and a protocol a deployment did not plan for (for example `acme-tls/1`) is closed rather than parsed. Cost: one comparison of at most 32 bytes per TLS connection, at open; none on plain listeners |
| D-084 | 2026-11-04 | The view of a request built again for `call` takes the authority from a forwarded field only when the client was resolved through a trusted hop (`ClientInfo::ingress() == Forwarded`); released at once as 0.6.2 | the `forwarded_proto_host` fuzz target found that the shortcut reused the resolved client but read `X-Forwarded-Host` or `Forwarded: host=` without the trust check, so an untrusted peer chose the authority `call` saw whenever `trust_host` was on (T-17), since 0.3.0. The walk itself was right, so `head` was never affected, and neither the client address nor the scheme. Cost: one comparison per request behind forwarded headers. The fuzz oracle now requires `head` and `call` to agree, which catches any future drift between the two views |
| D-083 | 2026-11-04 | serve-net 0.6.1 moves to net-io 0.6 as a patch release, before any 0.7 work | net-io 0.5.0 is yanked for a reactor slowloris (the minimum rate was not checked against a peer sending more often than the check interval), and with no 0.5.1 serve-net 0.5.0 and 0.6.0 fail to resolve in a new project. serve-net compiles unchanged on 0.6, so the patch carries no API change. Security impact: the minimum-rate defence serve-net configures (`Limits::min_rate`) now holds on the reactor. Cost: net-io checks the rate on every arrival and send completion, a comparison per event |
| D-082 | 2026-11-04 | 0.6.0 is released as "Upgrades" without the items over other crates, which move to 0.7.0: FastCGI (Linux and macOS first) and `Http1OrH2ByAlpn` with an end-to-end TLS test wait for fcgi-net and tls-net; the idle trim (D-076), WebSocket sends from another thread, and the 1001 Close at drain start (D-079) wait for net-io 0.6.0. NFR-5 and the overload targets are recorded as 1.0 blockers in `docs/STABILITY-1.0.md`, which starts now and lists blockers as they become known | fcgi-net and tls-net are not on crates.io and net-io 0.6.0 is not yet published, a hard reason for each; everything else in the 0.6 exit is met or recorded in `docs/PERFORMANCE.md`. NFR-5 needs a load generator on separate hardware (PLAN section 10.2), which is not a 0.6 blocker but is a 1.0 one, so it gets the 1.0 note rather than the polish register alone |
| D-081 | 2026-11-04 | The 0.6 performance pass. NFR-1 is measured by subtraction: the keep-alive GET through `TestConnection` less http-net's `ServerConn` alone with the same request and reply (`engine/http_net_alone_keep_alive_get`), an upper bound because the test transport copies the output once more. On a shared machine, benchmarks are pinned to one core and judged on the minimum and 10th percentile of criterion's samples, with the engine-alone benchmark as the control. Changes kept: the request path borrows `shared` and `tables` instead of cloning their `Arc`s (six clone and drop pairs per request), the service-call clock read runs only in debug builds, the reply keeps its deferral link between calls. Result: serve-net's own work about 220 ns to 172 ns against 150 ns, recorded as a gap in `docs/PERFORMANCE.md` for the v0.9.x pass. Dropped: a smaller field array for short replies (no measurable change). Idea I-3 decided against for heads: the copy is 1.7 ns for an 80-byte head and 26 ns for 4 KiB | the server-wide `Arc` count is one cache line every worker wrote several times per request, a cost that grows with cores; borrowing is the same read of the same state, so no security impact. The clock read fed a check that runs only in debug builds. A per-sample minimum is what a quiet machine would show; means moved 10-40% between identical runs under other sessions' load. NFR-5 is not measured: its method needs a load generator on separate hardware |
| D-080 | 2026-11-04 | The real-systemd check is a CI job on Linux (`.github/systemd/run.sh`): `examples/systemd.rs` runs as a transient `Type=notify-reload` unit with `WatchdogSec=2`, `NotifyAccess=all`, and `KillMode=mixed`, behind a shell wrapper that turns `SIGHUP` and `SIGTERM` into `reload` and `stop` lines on its stdin; ten `systemctl reload` calls under 2,000 keep-alive requests must all succeed with every answer 200, the unit must stay active past two watchdog intervals, and the stop must drain and not fail. A user unit where a user manager answers (any state, `degraded` included), otherwise root through `sudo -n`; every external call in the script has a time limit (30 s, then a kill), and every CI job has one (30 minutes, 15 for this job) | serve-net handles no signals (OD-8), so the wrapper is the deployment's signal code. `KillMode=mixed` because the default sends the stop's `SIGTERM` to the example too, which then dies without draining. The time limits come from a local run that hung for a day: the user manager reported `degraded` (a stale failed unit), the script took that for no manager and ran `sudo`, and sudo's password prompt under `timeout` stopped the process tree with `SIGTTIN`, where `timeout`'s `SIGTERM` never acts. GitHub's default job limit is six hours. Cost: about 10 s of CI and none at run time; security impact: none, the example binds loopback only |
| D-079 | 2026-11-03 | WebSocket upgrades: the upgrade request passes admission and the checkpoints like any request; ws-net checks the handshake and http-net writes the 101, so the HTTP engine knows it switched; then the target's `WebSocketService` is called on the worker once per complete message with a `WebSocketConn` to send through. Each message passes the control line (1001 draining, 1013 lockdown or shed) and `Checkpoint` at `BeforeDispatch` (1008 on a denial). The connection waits in net-io's idle phase, so a drain or the idle timeout closes it, with serve-net's exchange deadline pacing pings (a ping after `ping_interval` of quiet, a close after another). Output past `max_pending_output` refuses sends with `WsSendError::Full` and stops reads. Changes to the locked text: `UpgradeTarget::WebSocket` holds a `WebSocketTarget` builder (the service, budgets, subprotocol, profile, pacing); `UpgradedConn` gives the envelope and protocol and has no `into_websocket`; `UpgradeTarget::Custom` is not built; `HeadAction` is `Clone` without `Copy` and `PartialEq`; `RequestEnd::Upgraded`, `Family::upgrade`, and `Service::upgraded` are new | an owned handle that receives would need a thread per socket or a read outside the machine (the reason D-073 gave for streaming), and net-io 0.5 delivers a wake only to a parked connection, so a handle could not send from another thread either: server push and a 1001 Close at drain start wait for net-io (asked). Calls on the worker keep 10,000 sockets on the reactor's threads. Security: every message gets the checks a request gets, so a session revoked while the socket is open stops at its next message; bytes after the request go to ws-net, never the HTTP parser (T-21); budgets are checked from frame headers, 64 KiB frames and 1 MiB messages by default rather than ws-net's 16 MiB (10,000 sockets at 16 MiB is 160 GB). Costs: one SHA-1 and one 101 per upgrade, about 1-2 µs [est.]; one copy per message, because ws-net's message borrows the connection the service sends through; a control-line load and a checkpoint call per message, about 50 ns [est.]. Not covered yet, each in the polish register: ws-net's buffers are not wiped under a wiping profile (asked of ws-net); a drain closes an open socket without a Close frame; a gate denial of the 101 closes without a 403; `Custom` waits for a custom family that needs it |
| D-078 | 2026-11-03 | 0.5.0 is released as "Reactor" without the items over other crates, which move to 0.6.0: WebSocket upgrades (`HeadAction::Upgrade`, `UpgradeTarget`, `UpgradedConn`, `HttpService::upgraded`, `engine::WebSocket`, T-21), FastCGI (`fastcgi`, `FastCgiListen`, `FastCgiIngress`, `Ingress::FastCgi`, `engine::FastCgi`, `fastcgi_descriptor_zero`, T-19, the `fastcgi_mapping` fuzz target), `Http1OrH2ByAlpn` with an end-to-end TLS test, and a `Type=notify-reload` run under real systemd. FastCGI is planned for Linux and macOS first; Windows waits for the answer on whether a Windows FastCGI deployment is planned. T-30 stays open on Windows, in the polish register and the release notes | fcgi-net and tls-net are not on crates.io, a hard reason for those. ws-net 0.2.0 is published with a server `Connection` and `ServerHandshake::from_request`, so the upgrades are not blocked (D-066 called it a design lock; that was out of date) and come first in 0.6. The reactor, streaming, `Offload`, and the drain fix do not depend on any of them and are useful now |
| D-077 | 2026-11-02 | Keep-alive under pressure applies to the blocking driver only | that is what FR-58 and `KeepAlive::under_pressure` say, and net-io's `pressure()` on the reactor is connection occupancy, so at 7,500 of 10,000 connections every idle client would be cut to 2 s for a resource that is not short: the 10,000 idle test lost 3 percent of its connections that way. On the reactor the soft cap alone bounds a hoarder: no cost per request |
| D-076 | 2026-11-02 | The 0.5 exit holds at about 8.9 KB per idle keep-alive connection, 89 MB for 10,000, with no trim of idle connections yet; `tests/idle.rs` enforces 12 KiB, and NFR-3's 4 KiB stays the target for 0.6 | a histogram shows about 2.9 KB is the session and its small allocations and the rest is the engine buffer, the output buffer, and reply data, kept so a keep-alive request allocates nothing. A timer that trims a connection after 1 s of quiet was built and measured: it frees those, but net-io 0.5 gives each session call an output buffer and returns it only when no read is pending, so `on_timeout` pins 16 KiB to free 6 KiB (14 KB each). It waits for that fix (requested). Trim cost when it lands: one timer per return to idle, and the first request after a trim allocates; security impact: none, buffers are cleared under a wiping profile as now |
| D-075 | 2026-11-02 | serve-net moves to net-io 0.5 and `Workers::auto()` means the reactor. With no `max_connections` the soft cap is 8,750 and net-io keeps choosing the hard cap (10,000, or what descriptors allow), because a fixed cap refuses to start on a low `RLIMIT_NOFILE`: 256 on a stock macOS. Under a low limit net-io's hard cap can sit below the soft cap, and clients then get a reset, not a 503, until net-io exposes the limit (requested). `--cfg serve_net_blocking_tests` makes `Auto` the blocking pool, and CI runs the whole suite both ways | the reactor is what the 10,000 idle connection target needs, and it serves a blocking service badly, which is why `Offload` and `WorkClass` exist; one test suite on two drivers keeps the blocking pool honest without duplicating tests |
| D-074 | 2026-11-02 | `Budget::dedicated_workers` on the blocking driver is a seat under the soft connection cap: other profiles get the cap less every dedication, the profile takes its own seats first and then the shared ones, and the rule `ReserveOverflow` refuses dedications that leave other profiles nothing. A worker set of its own on the reactor waits for net-io 0.5 | on the blocking driver a connection owns a thread, so a seat that stays free is a thread that stays free, which is what an admin listener needs in a flood. Cost: one atomic per connection on the profile, and the capacity other profiles give up; the seat check runs after accept, so a flood still costs an accept and a refusal |
| D-073 | 2026-11-02 | Streaming is one push model on every driver: the machine calls the service once per piece of the body and once per reply part, `Outcome::More` asks for the next call, and `ReplyStream` holds one part. The locked text had a parking reader on the blocking driver, and left `ReplyStream` undefined | a parking reader would put a read inside `call` and split the machine by driver, while the machine already owns reads and writes; asking again only after a flush gives back-pressure with no thread and no queue, and a service that keeps no state resumes from `ReplyStream::sent`. Security: each part passes `BeforeDispatch`, `BeforeReply`, and the gate, so a revocation stops a long reply at the next part; after the head a refusal cannot be written, so every failure is an abortive close and a cut body never looks complete. Cost: one service call and one copy per part, nothing while a reply is not streamed beyond one branch per reply. Streams stay on the worker, so a slow generator on a reactor blocks that worker: mark it and keep it short |
| D-072 | 2026-11-02 | `Running::drain` closes the door, waits until accepting is quiet for 3 ms and every accepted connection reached `on_open` (at most 50 ms), asks for the drain on the control line, and waits for the accept thread to start it (at most 100 ms) before shutting down | net-io 0.4's accept thread finishes its batch after the door closes and a link starts idle until `on_open`, so a drain could count nothing open and reset connections with their request unread: 4 percent of restarts lost requests in `tests/restart.rs`. The control line's path runs the drain between batches. Cost: about 3 ms per drain, 150 ms at worst when no accept thread is alive, nothing per request. The real fix belongs in net-io (reported); `remove_listener` keeps the window and serve-net cannot close it |
| D-071 | 2026-11-02 | `Offload` runs real jobs on every driver, not `Inline` on the blocking driver as the locked text said, and `build` does not warn | the machine parks a blocking worker the same way it parks a deferred reply, so no driver branch is needed; the pool still bounds how many slow calls run at once, which 256 threads otherwise would not, and the busy refusal for a full pool is testable today. A job holds `OwnedRequestHead` (http-net), so `Family::detach` is a provided method and custom families keep working; the service reaches the job through a per-connection handle set by the session factory, one `Arc` clone per connection and none per request; a job always catches a panic so the pool keeps its thread. Cost about 2-10 microseconds per offloaded request plus a copy of head and body [est.], `Quick` services nothing. Security: the copy outlives the worker's wipe of its own buffers |
| D-070 | 2026-11-02 | On the blocking driver with no `max_connections`, the soft cap's headroom is at most a quarter of the pool (256 threads: 224, as before; 8 threads: 6, was 1) | the 16-slot floor on headroom left any pool of 17 threads or fewer with a soft cap of 1, one client at a time, which is a defect and not a limit anyone asked for; an explicit `max_connections` or `hard_cap_headroom` is unchanged |
| D-069 | 2026-11-02 | `InFlightCap::reserve` counts per worker when each reserve fits a worker's cap (an array index, single writer), and across all workers otherwise; the blocking driver always counts across workers and takes the shares of its soft connection cap, because each worker holds one request and the soft cap is what a flood reaches first; `Admit` gains provided `driver` and `reserved_percent` so `InFlightCap` learns both and `build` can enforce `ReserveOverflow`; a reserve keeps at least one slot, but other lanes keep one unless the reserves sum to 100% | a per-worker reserve on blocking workers would be silently empty, the only driver net-io has today; the cross-worker counter costs one contended atomic per request, about 20 ns [est.], only with a reserve set; `Admit` changes are additive |
| D-068 | 2026-11-02 | `WatchdogPinger` judges a worker as `health` does (inside a service call with no progress since the last wake), sends through the owner's `Notify` but records failures on the server's `Notifier`, keeps pinging through a drain, and ends when the server is gone; `Drop` stops it, so a forgotten handle cannot ping forever | a drain must not be killed by the manager, and pings after the server has gone would vouch for nothing; cost is one thread and one relaxed read per worker per wake, and a service call longer than the interval counts as stuck, by design |
| D-067 | 2026-11-02 | `catch_service_panics` wraps the service call in `catch_unwind` only when turned on (one branch per call otherwise); a caught panic clears the reply, answers the 500 refusal, and ends with `RequestEnd::ServicePanic` and `EndReason::ServicePanic`; in an abort build `build` warns (`CatchPanicsInAbortBuild`) | a half-built reply must never leave, and the machine's state is safe to end after an unwind because it ends the connection; off by default, since net-io already closes a panicking session |
