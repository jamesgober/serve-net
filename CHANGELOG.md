<h1 align="center">
    <img width="90px" height="auto" src="https://raw.githubusercontent.com/jamesgober/jamesgober/main/media/icons/hexagon-3.svg" alt="Triple Hexagon">
    <br><b>CHANGELOG</b>
</h1>
<p>
  All notable changes to <code>serve-net</code> will be documented in this file. The format is based on <a href="https://keepachangelog.com/en/1.1.0/">Keep a Changelog</a>,
  and this project adheres to <a href="https://semver.org/spec/v2.0.0.html/">Semantic Versioning</a>.
</p>

---

## [Unreleased]

---

## [0.12.16] - 2027-01-02

### Added
- `HeadAction::UpgradeLater(target)`: an upgrade decided after `call`, for
  a proxy that may switch only once the server behind it has. Every check
  `Upgrade` makes runs before `call`; then `HttpReply::upgrade` (or
  `upgrade_subprotocol`, naming a subprotocol the client offered)
  switches, from `call` or through a deferred reply's token, after the
  control line and the checkpoint are asked again. Any other reply is sent
  as it is, and over HTTP/1.1 the connection closes after it. Works over
  HTTP/1.1 and HTTP/2.
- `UpgradedConn::subprotocol_name`, which also reports a subprotocol named
  when switching.

### Fixed
- A deferred reply handed over just before `reply_timeout` is sent.
  Before, when the deadline was handled ahead of the reply's wake, the
  client got the 503 although `complete` had returned `Ok`.

## [0.12.15] - 2027-01-02

### Fixed
- An open WebSocket where only the server sends is checked again. The
  checkpoint and the control line ran only before each message from the
  client, so a feed whose client just answers pings was never checked
  after it opened, and a revoked session went on receiving. Now a
  connection no message has asked for a whole `ping_interval` is asked on
  the timer: a revocation is seen within one interval (30 s by default),
  and closes with 1008.
- A `WsSender` is refused with `Closed` as soon as the server sends its
  Close, for any reason (a denial, a drain, the service's own close).
  Before, its messages were taken and then dropped unsent until the
  connection ended, up to 5 s later.

## [0.12.14] - 2027-01-02

### Changed
- Over HTTP/2, a body dropped past `BodyPolicy::Discard`'s `max` no longer
  opens its stream's window again. The client stops at that window and
  gets its reply (or the 503 at `reply_timeout` if none comes), then the
  reset; before, it could keep sending bytes nobody reads until the reply.
  The connection's window still comes back, so other streams never wait.
- Requires h2-net 0.3.3.

## [0.12.13] - 2027-01-02

### Fixed
- Connections are no longer closed as idle because the server itself stood
  still. When a worker was held up past a connection's timeout (a service
  call that blocked it, or a busy host), the connections whose request,
  end of stream, or room to send arrived meanwhile were closed as if they
  had been idle. Now what is already waiting is taken before a deadline is
  judged. The request and handshake deadlines still count from their
  start: a stall longer than those still ends the connection.
- Windows: a worker that moved to another thread while the previous one
  was still busy could wait for as long as that thread ran.

### Changed
- Requires net-io 0.8.20, which has both fixes.

## [0.12.12] - 2027-01-01

### Fixed
- Over HTTP/2, a request body under `BodyPolicy::Discard { max }` that went
  past `max` was refused with 413, and the service's own reply never went
  out. It is now answered as over HTTP/1.1 and as documented: the service
  is called at once, its reply goes out whole, and the stream is reset with
  `NO_ERROR`. The window of every dropped byte goes back, so the
  connection's other streams never wait on it, and the connection goes on.
- A request with `Expect: 100-continue` whose body is only dropped got
  `100 Continue`, inviting a body nobody reads. It now gets none: the
  service is called at once, and the connection closes after the reply.

## [0.12.11] - 2027-01-01

### Added
- `Bound::server_handle` returns net-io's handle before `open`, so a service
  that opens connections to other servers holds it before the first request.
  The workers already run then, so a dial made before `open` connects at
  once.
- `ServeError::DialRoom`: on the reactor with the default connection caps,
  a `max_dialed` that leaves fewer than 16 of the process's descriptors for
  client connections stops the server from starting, naming the limit,
  `max_dialed`, and the room left.
- The API documents connections a service dials through net-io: how to
  dial on the service's own worker, and which limits, counters, caps and
  gate checks apply to them.

### Changed
- Requires net-io 0.8.18.
- On the reactor with the default connection caps, net-io's `max_dialed`
  comes out of the room those caps fill under the descriptor limit. Before,
  setting it on a low limit stopped the server from starting.

## [0.12.10] - 2027-01-01

### Added
- `Stats::closes_kept_seats` counts closes that found the closing allowance
  full and kept their seats. When it grows under load, raise
  `Limits::hard_cap_headroom`.

### Changed
- Requires net-io 0.8.17.
- Pieces of a streamed request body count against
  `Limits::max_pipelined_per_wake` like requests. After that many pieces in
  one turn the connection gives its worker to other connections, then goes on
  with the input it already has. A client that streams a body in many small
  chunks no longer keeps a reactor worker for a whole receive buffer of them.
- A connection that answered its last request in full and is closing gives
  its connection seats back as soon as its whole answer is with the kernel,
  rather than after the FIN and the linger. It holds a place in a closing
  allowance until it is closed: half the headroom between the soft cap and the
  hard cap, 8 places for `Workers::blocking(8)`. When that is full, a close
  keeps its seats until it ends, as before. Clients that open a connection per
  request are refused as busy far less often, and only when more closes are
  waiting for their clients than the allowance holds. A client still reading
  its answer keeps its seat.
- `Envelope::worker` documents that it is net-io's own worker id.

---

## [0.12.9] - 2027-01-01

### Changed
- Requires net-io 0.8.14.

### Fixed
- An HTTP/1.1 client that resets its connection while its reply is deferred
  is noticed at once on both drivers: `ReplyToken::is_cancelled` turns true
  and the reply is dropped, where before it was noticed only at the reply's
  deadline. A client that sends a FIN still gets its reply: it may have
  closed only its sending side and be waiting for the answer. A client that
  closes its socket the ordinary way sends a FIN too, so it is still noticed
  only when its reply is written or at the reply's deadline.

---

## [0.12.8] - 2026-12-31

### Fixed
- Pipelined requests with deferred replies use constant stack. A deferred
  reply completed before `call` returns is taken in the worker's request
  loop, so any number of pipelined requests, pieces of a streamed body, or
  parts of a streamed reply that follow it on one connection are handled at
  the same depth. Such replies now count against `max_pipelined_per_wake`
  like any other.
- Completing or dropping a `ReplyToken` inside the `call` that deferred no
  longer queues a wake for the worker, which takes the reply when `call`
  returns. `complete` there no longer returns `Busy` when many requests are
  pipelined.
- An HTTP/1.1 reply completed on another thread is taken when a wake for
  the connection arrives, even when an earlier request's completion posted
  its wake late and replaced the newer one. The reply used to wait until
  `reply_timeout` and end as a 503.
- A request pipelined behind a sized streamed reply whose last part is
  empty is served at once. It used to wait until the client sent more.

### Documented
- `ReplyToken::is_cancelled`: an HTTP/1.1 client that closes its connection
  while its reply is deferred is noticed at the reply's deadline, not when it
  leaves: the transport does not yet watch a waiting connection's socket on
  either driver. A client that closes only its sending side after the request
  gets its reply, as before.

---

## [0.12.7] - 2026-12-11

### Fixed
- `InFlightCap` no longer refuses requests while a profile has room. Each
  worker had a fixed share of a profile cap, so a worker whose requests
  bunched refused while others sat idle: with a cap of 64 over 8 workers it
  refused 2% of requests at half the cap's rate and 19% at 0.9 of it. Now a
  profile cap of at least 64 per worker keeps half of an even split on each
  worker and the rest on one counter the workers share, borrowed from once a
  worker's half is full; a smaller cap uses the shared counter alone. The cap
  is still exact. Measured with an open-loop load, nothing is refused at half
  or 0.7 of the cap's rate, and at 0.9 of it no more than a single shared
  counter refuses (about 0.1% at 8 per worker, none at 64).

---

## [0.12.6] - 2026-12-11

### Fixed
- A busy refusal from admission that does not ask to close (`Shed::close`
  false, which is what the default `InFlightCap` returns) keeps an HTTP/1.1
  keep-alive connection open for the next request, as `docs/API.md` says.
  Before, every busy refusal closed the connection: a refused client came
  back on a new connection, and the requests it had pipelined were lost.
  Under ten times a reactor's capacity this cut the server's CPU per refusal
  from about 32 us to about 10 us and brought the admitted p99 from 8.4
  times the unloaded one to 1.3 times. A request with a body still to come,
  a client that asked to close, a drain, a shed lane, and the pressure close
  still close the connection.

### Added
- `Engine::refuse_keeping`, a provided method: writes a refusal that leaves
  the connection open when the protocol allows it. The default returns
  `false`, so other engines keep closing.

---

## [0.12.5] - 2026-12-10

### Added

- A streamed request body's piece can be taken on another thread. In the
  call for a piece, defer the reply and take the piece's bytes along; the
  token's `complete_part` asks for the next piece, as `Outcome::More` does,
  and `complete` answers. No more of the body is read while the token is
  out.

### Changed

- Under `Offload`, an `Io` or `Cpu` service with a streamed request body
  takes every piece on the pool, over HTTP/1.1 and HTTP/2. Before, those
  calls ran on the worker.
- The request deadline does not run while the service holds a piece, so a
  slow service no longer turns into a 408 for the client.
- `testing::respond`, `TestRequest::send` and `TestConnection::send` wait
  for a reply, part or piece completed through a token on another thread,
  up to the profile's `reply_timeout`. Before, the harness gave up at once
  and answered the 503 refusal, so a service that deferred to a reader or
  storage thread could not be tested in memory.
- net-io 0.8.12. On the blocking driver, a completion posted right behind
  another one no longer waits for the client's next bytes.

---

## [0.12.4] - 2026-12-10

### Added

- `ReplyToken::complete_part`: a streamed reply's part can be made on
  another thread. Defer in the call for the part, add the part through the
  token, and hand it over; serve-net calls the service again for the next
  part once the client has taken it. `complete` hands over the last part.

### Changed

- Under `Offload`, an `Io` or `Cpu` service that streams its reply makes
  every part on the pool, over HTTP/1.1 and HTTP/2. Before, `More` from a
  job was answered with a 500, and deferring a later part closed the
  connection.

### Fixed

- Over HTTP/2, when two streams' deferred replies completed while the
  connection was writing, one stream could miss its wake-up and wait until
  `reply_timeout`. Every wake now picks up each reply that has arrived.
- A WebSocket push posted while a drain began could hide the drain's
  wake-up, so the 1001 waited for the connection to go idle. Any wake-up
  now checks for the drain.
- `ReplyToken::complete` could answer `Busy` for a reply the connection had
  already taken, so a retry sent an empty reply. It now returns `Ok` then.

---

## [0.12.3] - 2026-12-10

### Fixed

- Over HTTP/2, including h2c, `Offload` ran an `Io` or `Cpu` service on the
  reactor worker instead of sending it to the pool, so one slow call held
  every connection on that worker. Calls over HTTP/2 now go to the pool as
  they do over HTTP/1.1.

---

## [0.12.2] - 2026-12-10

### Fixed

- Over HTTP/2, a deferred reply could wake the wrong stream when several
  streams were deferred at once, and the stream it belonged to waited until
  `reply_timeout` and was answered 503. Every deferral on a connection now
  has its own number, across requests and streams.

### Changed

- An idle keep-alive connection gives back its request state (the
  envelope, the body, the reply data) with its other buffers after a quiet
  second, and an HTTP/2 connection no longer holds one it never used: about
  2,160 bytes per idle connection on Linux, down from 2,616.

---

## [0.12.1] - 2026-12-10

### Changed

- On the blocking pool the default soft connection cap is three quarters of
  the pool: 192 of 256 threads, down from 224. A configured
  `max_connections` gets a third more threads, up from an eighth, for the
  busy refusals. At ten times more clients than seats, the clients already
  served keep their connections and their p99 stays within 5% of the
  unloaded p99; at 224 a few refusals pushed the pool past the point where
  every reply closes, and the p99 reached 1.7 to 10 times. An explicit
  `hard_cap_headroom` is kept as given; the reactor is unchanged.
- `health` gives the same answer however often it is called. A worker is
  stalled when one service call has gone on for at least a second with
  nothing counted, and a second caller does not restart that time.
  Overload is the share of busy refusals over at least 20 arrivals, where
  arrivals include connections refused at a full cap, and a silent
  connection closed to make room no longer counts as a refusal.

### Fixed

- The README said FastCGI was planned for 0.12.0; it is planned for 0.13.0.

---

## [0.12.0] - 2026-12-10

### Added

- `Engine::fresh_when_idle`, default `false`: an engine that returns `true`
  is dropped while its connection is idle and made again at the next byte.
  serve-net's HTTP/1.1 engine returns `true`.
- `reads_replied_at` on `Service`, `HttpService`, and `Observer`, default
  `true`. When neither the service nor the observer reads
  `Finished::replied_at`, serve-net skips the clock read for it and leaves it
  `None`. `handler` and `NoObserver` return `false`.

### Changed

- serve-net's own work per keep-alive request is about 119 ns, down from
  about 200 ns measured the same way for 0.11.10.
- An idle connection does not keep its HTTP engine: about 2.6 KB per idle
  connection on Linux, down from 3.1 KB. A connection makes its engine at the
  first byte instead of at accept, and drops it after a WebSocket switch.
- `HttpHead::authority` reads the request's `Host` when it is called.
- A reply with more than 16 fields takes one allocation to write its head.
- The beta milestone moves to 0.13.0.

---

## [0.11.10] - 2026-12-10

### Added

- `ServerBuilder::build_or_give_back`, `Built::bind_or_give_back`, and
  `Built::bind_family_or_give_back`: when a start fails, every socket passed
  in with `ListenerSpec::handed_off` or inherited from systemd comes back
  still listening, in a `StartFailed` beside the error, instead of being
  closed. A supervisor can try again or keep the old process serving. The
  existing `build`, `bind`, and `bind_family` are unchanged.

### Changed

- serve-net requires net-io 0.8.11.
- A passed socket behind a proxy on a public address is refused before
  net-io starts the server's workers, where it was refused just after; the
  door was closed either way.

---

## [0.11.9] - 2026-12-10

### Fixed

- serve-net requires net-io 0.8.10, which fixes two faults in TLS on the
  reactor. A WebSocket over TLS could be closed as `TlsFailed` when a record
  arrived while a push was being sent; the record now waits for the send.
  Input already buffered, such as decrypted TLS records, is handed to the
  connection in a loop, where it took one level of the worker's stack per
  record. The two tests of TLS WebSocket pushes on the reactor run in CI
  again.
- The `HttpFamily` docs and `docs/API.md` still called HTTP/2 a later
  addition; it ships behind the `h2` feature. `docs/API.md` also named 0.7.1
  as the current release.

---

## [0.11.8] - 2026-12-09

### Changed

- serve-net requires net-io 0.8.9. On Windows a worker's wake is now an AF_UNIX
  connection that holds no port, where it was a loopback UDP socket: a default
  blocking server held 257 of those. Reactor workers on Windows need no wake
  socket at all. Starting a default blocking server takes about 5 ms longer
  on Windows, as net-io measured.
- `docs/PERFORMANCE.md` gives a measured cost for every defence that had an
  estimate: the buffer wipe is 6.3 ns per 2 KiB, the `Date` field 4 ns, a
  WebSocket `Origin` check 103 ns per upgrade, the soft connection caps 48 ns
  per connection, and `InFlightCap` 2.4 ns, or 9.2 ns for a profile cap under
  four per worker. Validating 64 listeners and 255 profiles takes 43 us, and
  `Bound::open` sends `READY=1` 7 us after it starts. No code path changed.

---

## [0.11.7] - 2026-12-09

### Changed

- An open WebSocket gives its buffers back after a quiet second, as an idle
  HTTP connection does. It kept about 8 KB of heap for its whole life; quiet,
  it now keeps about 3.8 KB. Over HTTP/1.1 and HTTP/2 alike. The next message
  allocates the buffers again.
- The `Offload` documentation gives measured costs in place of estimates: the
  hand-off to the pool and back is two thread wake-ups, about 16 us per request
  on Windows, and the copy of the head and body is about 50 ns for a head and
  under 1.1 us per 64 KiB of body. It no longer says a wiping profile misses
  the job's copies: they have been zeroed when the job drops them, on every
  profile, since 0.8.0 (the body) and 0.11.5 (the head).

### Fixed

- Under a wiping profile, a WebSocket's unread input was zeroed only up to its
  length when the connection ended, and bytes already handed on could stay in
  the spare capacity. The whole block is zeroed now before it is freed.

---

## [0.11.6] - 2026-12-08

### Changed

- `Running::drain` starts the drain as soon as the door is closed. It no
  longer waits up to 50 ms for accepting to go quiet: net-io 0.8 closes the
  door only once no accept is under way, and its drain gives a just-accepted
  connection up to a second (`first_request_grace`) to send its first request.
- The trusted `X-Forwarded-For` and `Forwarded` walk is about a third
  faster: 41 ns for three entries, down from 61 ns. IPv4 entries are read
  straight from their bytes, with exactly the rules of the standard parser,
  and a field with one line skips the 32-line array. Every limit and refusal
  is the same.
- The `Budget::dedicated_workers` documentation says what it keeps on the
  reactor: a connection seat, with worker threads shared. A profile that
  needs threads of its own is served on a listener with
  `ListenerSpec::workers`.

---

## [0.11.5] - 2026-12-07

### Added

- `Admit::reload`, with a default that changes nothing: a reload that
  applies calls it with the new profile table before any connection can
  see it.

### Changed

- `InFlightCap` takes a reload's `max_in_flight` values from the next
  request: a changed, added, or removed profile cap applies at once, and
  requests already admitted keep their slots. Before, the caps stayed as
  they were at start until a restart. Its counters are now sized for every
  profile id at start: about 1 KiB per worker.

### Security

- An offload job's copy of the request head is zeroed when the job drops
  it, on every profile, as its body already was.
- On a profile that wipes buffers, the reply a service builds zeroes the
  block it leaves when a field value or the body grows, and a body set
  again zeroes the one it replaces.

## [0.11.4] - 2026-12-07

### Added

- WebSocket over HTTP/2 (RFC 8441), with the `h2` and `ws` features. The
  server's settings offer extended `CONNECT`; a request for `websocket`
  reaches `head` as the `GET` it stands for, with `is_upgrade()` true, and
  `HeadAction::Upgrade` answers `200` on its stream, which then carries the
  WebSocket. The checks, the service calls, `WsSender`, the close
  handshake, pings, and the drain's 1001 are the same as over HTTP/1.1, and
  one connection carries many WebSockets and requests at once. A tunnel's
  window opens only as the service takes its messages. Any other
  `:protocol` is answered 501.

### Changed

- Requires h2-net 0.3.2. It fixes a client that gives window back for
  every DATA frame on many streams being ended with `ENHANCE_YOUR_CALM`
  when those streams finished.

## [0.11.3] - 2026-12-07

### Added

- HTTP/2 replies are sent in priority order (RFC 9218). A request's
  `priority` field, or a later `PRIORITY_UPDATE`, decides which reply
  gets the connection first: the most urgent first, then replies that are
  only useful whole one at a time, then incremental ones taking turns. A
  `priority` field the service sets on its reply outranks the client's.
  Without signals, the order is stream order, as before.

### Changed

- A server that cannot start because the system is out of sockets or
  socket buffers now says so in its error message, and what to change: a
  smaller blocking pool, fewer servers at once, or the reactor.

## [0.11.2] - 2026-12-07

### Added

- A streamed request body (`BodyPolicy::Stream`) over HTTP/2. It was
  refused with a 501; now the service gets the same calls as over
  HTTP/1.1: one per piece of the body, then one empty last piece. The
  client's window opens again only once the service has a piece, so a
  client that sends faster than the service takes is slowed down rather
  than buffered. An answer before the body ended resets the stream with
  `NO_ERROR` once the reply is out, and the connection goes on.

### Fixed

- An HTTP/2 request body read into a buffer, with `wipe` on, could leave
  an old copy in memory when the buffer grew. It is wiped now, as over
  HTTP/1.1.

## [0.11.1] - 2026-12-07

### Added

- `Limits::silent_grace`: when a soft connection cap is full, a new
  connection now sheds the oldest connection under that cap that has not
  sent a full request head and was accepted more than the grace ago, and
  is served, instead of being refused with a 503 while those connections
  sit until `head_timeout`. Default 1 s; `None` turns it off. A connection
  with a request in progress, a reply going out, a WebSocket, or one
  between keep-alive requests is never shed.
- `Stats::shed_silent` counts the connections shed this way (they count
  in `Stats::shed` too), and they end with `EndReason::ShedSilent`.

### Fixed

- A connection's seat under the soft caps comes back before
  `Observer::connection_ended` reports its end. Before, an observer could
  see the end while the seat was still counted, and a client arriving
  just then could be refused.

## [0.11.0] - 2026-12-04

serve-net now runs on net-io 0.8 and ws-net 0.10. Both are re-exported
(`serve_net::net_io`, `serve_net::ws_net`), so a program that names their
types through serve-net, or hands serve-net a TLS acceptor, moves with
them. For TLS through tls-net, use tls-net 0.11.1 or later, the first
that accepts net-io 0.8.

### Added

- `ListenerSpec::workers(n)`: on the reactor, `n` workers of the
  listener's own besides the server's. Its connections run only there and
  no other listener's do, so a flood on a public listener cannot take an
  admin listener's threads. Refused on the blocking driver, for 0, and in a
  reload that adds or changes it (`RuleId::ListenerWorkers`).

### Changed

- A drain that reaches an open WebSocket between messages keeps it until
  the client answers the 1001 Close, or the drain deadline passes. Before,
  the drain waited at most 250 ms for the 1001 to leave and then closed the
  connection, sometimes before the client had answered.
- A drain that reaches an idle HTTP/2 connection sends GOAWAY with
  `NO_ERROR` and closes once its streams are done, so the client knows
  nothing it sent was lost. Before, the connection closed without one.
- A connection accepted as a drain began, which has sent nothing yet, now
  gets its first request answered within net-io's `first_request_grace`
  (1 s by default, set through `transport_limits`).
- `drain` with a worker that never comes back returns about 2 s past its
  deadline, not 5 s: net-io bounds the stop itself and reports the thread
  it leaves behind, which sets `DrainReport::stuck`.
- An idle keep-alive connection holds less: about 3.1 KB on Linux and
  3.3 KB on Windows, down from 3.9 KB and 4.1 KB. The per-connection state
  is allocated once at accept instead of stored inline in net-io's
  connection table, which grows by doubling. Windows now meets the same
  4 KiB budget as the other platforms.

### Fixed

- A WebSocket whose service queued more in `opened` than the socket
  takes at once, to a client that did not read for a ping interval, was
  cut when the first ping came due (`Transport(ExchangeDeadline)`). The
  ping now waits until the queued messages are sent; a client that stops
  reading is still cut after `write_stall`. On Linux the socket buffers
  usually took the whole push, so this showed mostly on macOS.

## [0.10.1] - 2026-12-03

### Fixed

- A keep-alive reply could be cut with a reset when the client took more
  than a second to read its last part. Once a reply was handed to net-io,
  serve-net counted it done and armed the next wait's deadline (the 1 s
  idle trim between requests), and net-io checks that deadline while it
  waits to write too: when the client was slow to read the last of the
  reply, the deadline passed mid-write and net-io reset the connection. A
  proxy in front saw a crash, and the observer heard
  `Transport(ExchangeDeadline)`. A deadline set while output is still
  queued now waits until the output is sent; the write is bounded by
  `write_stall` and the minimum outbound rate, as before. The same holds
  for the next request's deadline, a WebSocket's ping timer, and HTTP/2's
  per-stream deadlines, which could reset the whole HTTP/2 connection the
  same way.

### Changed

- A deferred reply that runs past `reply_timeout` before any of it is sent
  is answered 503 with `retry-after: 1`, over HTTP/1.1 (with
  `connection: close`, closed cleanly) and HTTP/2 (on its stream only).

---

## [0.10.0] - 2026-12-03

Streamed replies with a declared length, and streamed replies over HTTP/2.

### Added

- `HttpReply::stream_sized(len)` sends a reply in parts with
  `content-length: len` instead of chunked framing, so a download's size is
  in its head and the connection can be reused after it.
  `ReplyStream::remaining` gives the bytes still to send. Every part is
  checked against the length before any of it is written: a part that would
  go past it, or a last part that leaves it short, fails the reply and is
  reported to the observer as a `service_error`. The client never sees a
  body that looks whole when it is not: a 500 when nothing has left yet,
  otherwise an abortive close (HTTP/1.1, and the connection is not reused)
  or a reset of the stream (HTTP/2, and the connection goes on).
- Streamed replies (`stream` and `stream_sized`) over HTTP/2. The service
  is asked for the next part only once the last one was taken under the
  stream's and the connection's flow-control windows, so a client that
  reads slowly holds back the service and not memory. A sized stream ends
  with `END_STREAM` after exactly `len` bytes.
- `Family::reply_fault`, so a family can say why `respond_stream` failed.

### Changed

- To a `HEAD` request, a streamed reply's head is the whole reply: the
  service is called once and not asked for parts the client would never
  see. Before, it was called for every part and the parts were dropped.
- An HTTP/2 stream whose reply makes no progress for `write_stall`,
  because the client keeps its window shut, is reset with `CANCEL` and
  ends as `TimedOut`. Before, it was held as long as the connection lived.
- On HTTP/2, `Outcome::More` from a reply that is not streamed is answered
  500 with a `service_error`, as on HTTP/1.1.
- The beta moves to 0.11.0, with its exit unchanged; FastCGI moves with it.

---

## [0.9.0] - 2026-11-20

HTTP/2, and closing a WebSocket from any thread. A minor version because
of http-net 0.10, which serve-net re-exports.

### Added

- `WsSender::close(code, reason)` closes a WebSocket from any thread with
  the close handshake: the Close goes out after the messages already
  queued, the client's answer ends the connection, and a client that does
  not answer, or does not read, is closed after 5 s. Calling it again, or
  after the connection closed, does nothing.
- HTTP/2 over h2-net (feature `h2`): a TLS connection that negotiates `h2`
  under `EngineChoice::Http1OrH2ByAlpn` is served as HTTP/2. Each stream is
  an `HttpRequest` through the same `head`, admission, checkpoints, and
  service as an HTTP/1.1 request, with its own `Envelope` (`RequestSeq` is
  the stream id); deferred replies work per stream, and a refusal answers
  its own stream. h2-net's budgets against HTTP/2 attacks (rapid reset,
  `CONTINUATION` and control frame floods, a peer that does not read) end
  the connection as the new `EndReason::Abuse`. A streamed request body or
  reply over HTTP/2 comes later.
- `EngineChoice::Http1OrH2ByPreface` (feature `h2`): cleartext HTTP/2 with
  prior knowledge behind a trusted proxy. A connection whose first bytes
  are the HTTP/2 preface is HTTP/2, any other HTTP/1.1. Validation refuses
  it on a listener that is not behind a trusted proxy
  (`RuleId::PriorKnowledgeWithoutProxy`).

### Changed

- A request's state moved into an exchange record inside the connection.
  No change in behaviour.
- http-net 0.10, re-exported as `serve_net::http_net`. Code that uses the
  re-export directly follows http-net's migration guide: `Asked` is gone and
  `parse_response_head` takes the request's `Method`; incoming trailers no
  longer carry `content-length`, `transfer-encoding`, or `host`; `Debug`
  redacts more credential fields. Nothing in serve-net's own API changed.

---

## [0.8.4] - 2026-11-19

### Fixed

- A connection that never sent a byte closed as a slow peer after 5 s,
  because the inbound rate check ran from accept. Browsers open a spare
  connection ahead of need and often never use it, so every page load could
  look like a slow peer to a connection gate, and repeat visitors could be
  banned. The rate check now starts with the first byte. A silent connection
  closes on the head deadline (10 s from accept by default), which is not a
  slow-peer close. A peer that sends a byte and then stalls is still closed
  as a slow peer.

---

## [0.8.3] - 2026-11-19

### Fixed

- WebSocket messages queued through `WsSender` could wait for the next ping
  before going out, most often while the client was sending too. Every send
  returned `Ok`, so nothing reported the delay. On the blocking driver there
  were two causes: a worker's completion queue could lose a wake when two
  arrived close together, and a wake that came in while the worker waited
  to write was used up without being seen. Both are fixed.
- A WebSocket whose output budget filled part-way through the client's
  input could leave the rest of that input unread until the client sent
  more. It is now read as soon as the output drains, on both drivers.

---

## [0.8.2] - 2026-11-18

### Added

- A reply can be read back: `reply.parts()` gives `status()`, `header()`,
  `header_all()`, `headers()`, `body()`, `is_streamed()`, `closes()`, and
  `retry_after()`, as the service set them. Useful for caching whole pages
  and in tests. The fields serve-net adds on the wire (`content-length`,
  `date`, `retry-after`, `connection`) are not among them.

---

## [0.8.1] - 2026-11-12

net-io 0.7.2, its security release.

### Security

- net-io 0.7.2 (from 0.7.1) fixes two critical and three high-severity bugs: on
  Windows, a crash or memory corruption when the gate
  denied a write on a named-pipe connection, and a forged listener hand-off
  message; on the reactor with TLS, silent connections holding the shared
  buffer budget; Unix sockets bound in a directory other users can write to;
  and named-pipe names Windows rewrites into file or network paths.

### Changed

- A Unix listener in a directory every user can write to, without the sticky
  bit, is refused at bind (net-io's `ConfigReason::InsecureDirectory`).

---

## [0.8.0] - 2026-11-11

Security fixes on the edges a client controls, and the 0.8 work below, each
with a regression test. FastCGI, net-io 0.8, and the production-site exit
move to 0.9.0.

### Security

- On a TLS listener, a request could name another host in `Host` than the
  server name the client asked the TLS layer for, and serve-net served it as
  that host. A TLS acceptor that chose its policy by name (client
  certificates required for one host and not another) could be stepped
  around this way. Such a request is now answered `421 Misdirected Request`
  before `head` runs (T-42); `ListenerSpec::allow_sni_mismatch(reason)` turns
  the check off for a listener whose hosts share one TLS policy. Affects 0.4.0
  to 0.7.1 with `Ingress::DirectTls`. Advisory: [GHSA-2px9-pm7v-j3cj](https://github.com/jamesgober/serve-net/security/advisories/GHSA-2px9-pm7v-j3cj).
- WebSocket upgrades accepted any `Origin`, so a page on another site could
  open a socket with the visitor's cookies (cross-site WebSocket hijacking).
  Upgrades are now same-origin by default (`WebSocketTarget::origins`, below).
  Affects 0.6.0 to 0.7.1 with feature `ws`. Advisory: [GHSA-cjcj-vccf-cxfj](https://github.com/jamesgober/serve-net/security/advisories/GHSA-cjcj-vccf-cxfj).
  0.4.0 to 0.7.1 are yanked from crates.io.
- A panic in `done` (or the observer) kept the request's admission for the
  life of the server, so a few such requests made every later one a 503.
  Admission is now released on every path, a panic included.
- A panicking WebSocket handler with `catch_service_panics` off skipped
  `closed`, left every `WsSender` accepting sends into a queue nobody
  drained, and stayed in the drain registry. The connection now closes them,
  and `closed` runs once after `opened`.
- A reply body was copied whole into the connection's output buffer and held
  until the client read it: slow readers of a large body could hold one copy
  each (eight clients of an 8 MiB `body_static` held 64 MiB). The body is now
  sent from where the service put it, and a slow reader holds at most the
  output budget.
- `Limits::max_deferred_per_worker` did not cap parked requests as
  documented; it now does, and a deferral past it gets the busy refusal (T-26).
- `RuleId::PublicBind` did not check sockets passed in by systemd or a
  supervisor, or an inherited listener's fallback address; it now does, at
  build for the fallback and at bind, before the door opens, for a passed
  socket.
- On a wiping profile, a buffer that grows now zeroes the block it leaves
  (the request body, the reply head, WebSocket messages); a deferred reply
  that is replaced, never sent, or dropped with its token is zeroed; an
  offloaded request's body and a `DetachedHead` are zeroed when dropped.

### Added

- `WebSocketTarget::origins`: which web pages may open a WebSocket, checked
  before admission. Same-origin by default; a page on another origin is
  answered 403 (`RefusalKind::CrossOrigin`), so a browser's cookies no longer
  let another site's page talk to a WebSocket service as its visitor
  (cross-site WebSocket hijacking). The page is compared with the request's
  authority as serve-net resolves it, the trusted proxy's with `trust_host`
  on. A request with no `Origin` (not a browser) is accepted.
- `Family::upgrade_allowed`, a provided method that judges an upgrade on the
  head view; the default allows it.
- `docs/ARCHITECTURE.md`: how the crate fits together, from the builder to
  one request's path through the connection machine.
- A complete custom family in `tests/custom_family.rs`: a key-value line
  protocol served through `bind_family`, built from the public API alone.
- `Profile::wipes_buffers`, so a custom family's engine can zero the
  client's bytes it holds under a wiping profile, as the HTTP engine does.
- `Envelope::tls` and `HeadContext::tls`: the TLS handshake's facts (the
  server name, ALPN, version, cipher suite, and the SHA-256 of a verified
  client certificate's public key) on a connection serve-net decrypts.
- `ListenerSpec::allow_sni_mismatch`, `HeadContext::checks_sni`, and
  `RefusalKind::Misdirected`.
- `Family::reply_body`, a provided method: the body that follows what
  `respond` wrote, sent by serve-net from the reply data.
- `DrainReport::stuck`: `Running::drain` waits at most 5 s past its deadline
  for net-io's shutdown, and returns with this set when a worker never came
  back.

### Changed

- `catch_service_panics` covers `head`, `done`, and `upgraded` too: a panic
  in `head` answers the 500 refusal instead of a reset, and `done` still runs
  for that request with the option on or off.
- A reload that changes the transport limits net-io enforces on a kept
  listener (`write_stall`, `min_rate`, `max_pending_output`, `linger`,
  keep-alive idle, the read timeout, its hard and per-source caps, which
  moving it between direct and forwarded ingress changes) is refused with
  `ReloadListener`. Before, it was reported as applied and never took effect.
  Re-add the listener under a new name, or restart.
- Each worker reads the server's tables through its own cache when it
  accepts a connection: one atomic when nothing changed, instead of two
  takes of a lock all workers share.
- The README, the crate description, and the docs no longer present FastCGI
  as available; it is planned for 0.9.0.
- ws-net 0.9 (from 0.2): its fixes since 0.2 reach serve-net's WebSocket
  connections, among them an allocation failure answered with 1011 instead of
  aborting the process, and a 5 s close timeout armed from the start.
  `ws_net` types are part of serve-net's API, so code that names them moves
  to ws-net 0.9 too.
- net-io 0.7.1 (from 0.6.2): its hardening reaches every connection, among
  them TLS gate denials sent as an encrypted record and released buffers
  wiped in full, and idle TLS connections give their buffers back on the
  reactor. `net_io` types are part of serve-net's API, so code that
  names them moves to net-io 0.7 too.
- On the reactor with no `max_connections`, the soft cap now follows the
  process's descriptor limit along with net-io's hard cap: under a low
  `RLIMIT_NOFILE` (256 on a stock macOS) connections past the soft cap get
  the busy refusal (503) instead of a reset, and the profile caps still
  apply. The default stays 8,750 of 10,000 where descriptors allow.
- The TLS tests use tls-net 0.9. serve-net takes any `net_io::TlsAcceptor`
  and does not depend on tls-net; a service that uses tls-net should move
  to 0.9, which fixes a panic any client could cause in a session's
  `encrypt` or `close`.

### Fixed

- `BodyPolicy::Discard { max }` counted the head toward `max`, so a long head
  closed a connection whose small body was well under it.
- After a panic in `call` with `catch_service_panics` off, `Running::health`
  reported the worker stalled while it sat idle.
- A listener is refused when its profile's engine belongs to another
  family than the one being bound (`RuleId::EngineFamily`): `bind` served
  HTTP on a profile marked `EngineChoice::Custom`, and `bind_family` served
  a custom family on HTTP profiles. Checked at `bind`, `bind_family`, and
  reload. A server for a custom family now needs its own profile 0 with
  `EngineChoice::Custom`, since the default profile is HTTP.
- A wiping profile now zeroes ws-net's own input, message, and output
  buffers when an upgraded connection ends, not only serve-net's copies.
- A gate that denied the 101 of a WebSocket upgrade closed the connection
  with nothing written, after the service had already been told the socket
  was open. The 101 is now a reply like any other until it leaves: a denial
  is answered with the gate's status, the request ends `Denied`, and
  `upgraded` and `opened` run only after the 101 has gone out.

---

## [0.7.1] - 2026-11-07

### Fixed

- The busy refusal at the soft connection cap closed without the linger: it
  is written before anything is read, while net-io still counted the
  connection idle, so the client's request on its way drew a reset, and on
  Windows the client saw an aborted connection instead of the 503. The
  refusal now marks the connection as sending and closes with the linger
  like every other reply.

---

## [0.7.0] - 2026-11-07

Hardening: TLS with ALPN, the idle trim, WebSocket push, a 24-hour soak, and
an adversarial review with every finding fixed.

### Added

- `EngineChoice::Http1OrH2ByAlpn`: the engine by the TLS handshake's ALPN
  result. HTTP/1.1 for `http/1.1` or no ALPN; `h2` closes with
  `EndReason::NoEngine` until the HTTP/2 engine exists. Only on TLS listeners
  (`RuleId::AlpnWithoutTls`).
- An end-to-end TLS test with a real engine (tls-net 0.5 on ring, a
  dev-dependency only) and the ALPN cases.
- `docs/SECURITY.md` and a root `SECURITY.md`; attack tests for T-15, T-18,
  T-32, T-33, and T-40; kill-at-every-step restart tests; the leak test; loom
  models for the drain and the WebSocket sender.
- `WsSender` (`WebSocketConn::sender`): send on an open WebSocket from any
  thread, through a queue bounded by the connection's output budget.
- A drain closes open WebSockets with 1001 first.
- `WebSocketTarget::message_timeout` (30 s by default): a message trickled past
  it closes with 1008.
- `RuleId::AnyLocalPeerForwarded`, a build warning for forwarded headers on a
  Unix socket open to any local peer.
- `Envelope::gate_tag`: the `GateTag` the gate returned in `Gate::admit`, so a
  gate integration needs no map from connection id to tag. 8 bytes per
  connection (the envelope grows from 120 to 128 bytes on 64-bit targets).
  `GateTag` is re-exported.

### Fixed

- A reload that lowers `max_body` reaches a streamed body (`BodyPolicy::Stream`)
  on an open connection at its next request, as it already did for buffered
  bodies.
- V-24 is enforced: `trust_scheme` or `trust_host` with a single-address
  header or PROXY v1, which carry neither, is refused at build
  (`RuleId::SchemeTrustWithoutSource`).
- Restarts on Windows (T-30): the restart tests run on Windows as well. The
  resets once seen there were the new server's own per-source cap refusing
  the old server's clients; `docs/DEPLOYMENT.md` now says to start the new
  server with the old one's caps or more.

### Changed

- net-io 0.6.2. An idle keep-alive connection gives back its buffers after one
  second of quiet: about 4 KB per idle connection, from about 9 KB. A drain no
  longer cuts a request that has already arrived, and on Windows a worker no
  longer deadlocks at thread exit and the listen backlog is no longer capped
  at 200.
- A connection whose ALPN result names a protocol its profile has no engine for
  is closed with `EndReason::NoEngine` before any byte reaches an engine. Before,
  an `Http1` profile fed an HTTP/2 connection to the HTTP/1.1 parser, which
  answered 400.

### Moved

- To 0.8.0: FastCGI (with T-19 and the `fastcgi_mapping` fuzz target), which
  waits for fcgi-net.

---

## [0.6.3] - 2026-11-06

Three findings of an adversarial review, each fixed with a regression test.

### Security

- After a WebSocket upgrade, input the HTTP engine had not yet taken in the
  same read was fed back to it and parsed as a new HTTP request: a request
  smuggled behind about 64 KiB of frames reached `call`, and behind a trusted
  proxy (which forwards an upgraded connection as a tunnel) its own
  `X-Forwarded-For` was believed. It now goes to the upgraded protocol.
  Affects 0.6.0 to 0.6.2 with feature `ws`, when net-io reads more than the
  HTTP engine's free buffer at once (above net-io's default 16 KiB read size),
  and the test transport.
- With `ForwardedSource::Forwarded` and `MissingHeader::UsePeer`, a request
  from a trusted peer with no `Forwarded` element had `X-Forwarded-Host` and
  `X-Forwarded-Proto` believed at `head`, fields an RFC 7239 proxy neither sets
  nor strips; `call` saw the `Host` field. Neither is read for that source now.
  Affects 0.3.0 to 0.6.2 with that source, `UsePeer`, and `trust_host` or
  `trust_scheme` on.
- A PROXY v2 SSL TLV marked the client `https` whenever it was present. A
  proxy that sends the TLV on every connection (HAProxy's
  `send-proxy-v2-ssl`) sets the `PP2_CLIENT_SSL` bit only for TLS clients, so
  plain clients were reported as `https`. The bit is checked now. Affects 0.4.0
  to 0.6.2 on PROXY listeners with `trust_scheme` on.
- Advisory: [GHSA-jcp7-qqq6-xw24](https://github.com/jamesgober/serve-net/security/advisories/GHSA-jcp7-qqq6-xw24). 0.6.2 is yanked from crates.io.

---

## [0.6.2] - 2026-11-04

### Security

- With `ProxySource::trust_host(true)`, a client that was not a trusted proxy
  could set the authority the service saw in `call` by sending
  `X-Forwarded-Host` or `Forwarded: host=`. `head` saw the right authority; the
  view of the request built again for `call` took the host field without
  checking that the walk had passed a trusted hop. The authority now comes from
  a forwarded field only when the peer is a trusted proxy, at `head` and at
  `call` alike. Affects 0.3.0 to 0.6.1 on listeners behind forwarded headers
  with `trust_host` on; the client address and the scheme were not affected.
  Advisory: [GHSA-7vvv-g6cw-p8gj](https://github.com/jamesgober/serve-net/security/advisories/GHSA-7vvv-g6cw-p8gj). 0.3.0 to 0.6.1 are yanked from
  crates.io.

### Added

- `tests/threats.rs`: attack tests for T-3 (a client that never reads),
  T-6 (10,000 pipelined requests), T-8, T-13, T-17, T-29 (a request kept
  open through a drain), T-34, and T-35.
- The `forwarded_proto_host` fuzz target (T-17), which found the issue above;
  its oracle requires `head` and `call` to see the same request.

---

## [0.6.1] - 2026-11-04

### Security

- net-io 0.6. net-io 0.5.0 did not apply the minimum transfer rate on the
  reactor to a peer that sent more often than the check interval, so a client
  trickling a byte every 40 ms kept its connection (slowloris). The reactor is
  serve-net's default driver, so 0.5.0 and 0.6.0 were affected with default
  settings; the blocking pool was not.

### Fixed

- serve-net 0.5.0 and 0.6.0 could not be added to a new project: they require
  net-io 0.5, whose only release is yanked. 0.6.1 requires net-io 0.6.

---

## [0.6.0] - 2026-11-04

Upgrades: WebSocket on the same listener, a run under real systemd in CI,
and less work per request.

### Added

- WebSocket upgrades (feature `ws`, over ws-net 0.2): `HeadAction::Upgrade`
  with `WebSocketTarget`, `WebSocketService` called once per message on the
  worker, `WebSocketConn` to send, `WsMessage`, `WsSendError`;
  `UpgradedConn`, `HttpService::upgraded`, `Family::upgrade`, and
  `RequestEnd::Upgraded`. Each message passes the control line and the
  checkpoint; pings after a quiet interval; output bounded per connection.
- `examples/systemd.rs` and a CI job that runs it under real systemd as a
  `Type=notify-reload` unit with a watchdog, reloaded ten times under load.
- `docs/PERFORMANCE.md`: the method, the hardware, and each performance
  target's status; `docs/STABILITY-1.0.md`, the blockers to 1.0 as they
  become known.

### Changed

- `HeadAction` is `Clone` and no longer `Copy` or `PartialEq`.
- About a fifth less of serve-net's own work per keep-alive request (about
  220 to 172 ns; 308 to 267 ns for the whole request): the request path no longer
  clones the server's shared state per request, and release builds no longer
  read the clock around every service call.
- Every CI job has a time limit.

### Fixed

- The systemd CI script could hang: a user manager reporting `degraded` made
  it fall back to `sudo`, whose password prompt under `timeout` stopped the
  job with `SIGTTIN`. It now counts any manager state as up, runs `sudo -n`,
  and limits every call; the unit uses `KillMode=mixed` so the stop reaches
  the wrapper and the server drains. Found in a local run; CI and the library
  were not affected.

### Moved

- To 0.7.0: FastCGI and `Http1OrH2ByAlpn` with an end-to-end TLS test, which
  wait for fcgi-net and tls-net; the idle memory trim, WebSocket sends from
  another thread, and a 1001 Close at drain start, which wait for net-io 0.6.

---

## [0.5.0] - 2026-11-03

The reactor: thousands of connections per worker, streaming bodies, an
offload pool for slow work, and restarts that no longer lose requests under
load.

### Added

- `ServerBuilder::catch_service_panics`: a caught panic answers 500, closes
  the connection, and reports `RequestEnd::ServicePanic`.
- `InFlightCap::reserve`: capacity kept for one lane; ordinary traffic cannot
  take it. Rule `ReserveOverflow` is now checked. `Admit::driver` and
  `Admit::reserved_percent`, both with defaults.
- `Offload`, `OffloadPool`, `OffloadJob`: `Io` and `Cpu` services run on a
  bounded pool the owner provides; a full pool answers the busy refusal.
  `Family::detach` and `DetachedRequest` for custom families.
- Streaming: `BodyPolicy::Stream` with `HttpBody::Chunk`, `HttpReply::stream`
  and `ReplyStream`, and `Outcome::More`. A slow reader holds back the service,
  not memory. Provided `Family` methods for custom families.
- `Budget::dedicated_workers`: workers kept for one profile, out of reach of
  a flood on other listeners.
- `Workers::reactor`, and `Workers::auto()` now picks the reactor: one worker
  per logical CPU, thousands of connections on each. A service that blocks
  delays every connection of its worker; use `Offload`, or `Workers::blocking`.
- `WatchdogPinger`: pings a service manager only while every worker is
  healthy, so a stuck worker gets the process restarted.

### Changed

- http-net 0.9, net-io 0.5.
- The default driver is the reactor, and `Limits::max_deferred_per_worker`
  reaches net-io's completion queue on it.
- `Outcome` and `BodyPolicy` gain a variant each; both are `#[non_exhaustive]`.

### Fixed

- A drain could reset connections accepted as the door closed, with their
  request unread, so a restart under load lost requests.
- A blocking pool of 17 threads or fewer with no `max_connections` had a soft
  connection cap of 1 and served one client at a time; the headroom is now at
  most a quarter of the pool.

### Moved

- WebSocket upgrades, FastCGI, `Http1OrH2ByAlpn`, and an end-to-end TLS test
  move to 0.6.0. FastCGI and TLS wait for fcgi-net and tls-net.

---

## [0.4.0] - 2026-11-02

Deployment: behind any front end, over Unix sockets, under systemd, and
through a restart or a reload without dropping a connection.

### Added

- PROXY protocol ingress (`ProxySource::proxy_protocol`): v1 and v2, `LOCAL`,
  a trusted list per listener, the SSL and authority fields.
- Unix socket listeners: `ListenerSpec::unix`, `UnixMode`, `UnixPeerTrust`,
  `Ingress::Unix`, `ClientInfo::peer_credentials`.
- `ListenerSpec::inherited` with `fallback_bind` (systemd socket activation)
  and `handed_off`; `ServeError::Inherited` and `HandOff`.
- The TLS seam: `Ingress::DirectTls` and `ServerBuilder::tls`, for any
  `net_io::TlsAcceptor`.
- `Running::reload`, `ServerConfig`, `ReloadSummary`, `ServerBuilder::config`;
  `ServeError::Reload` and `ReloadBind`.
- `Notify`, `NoNotify`, `SystemdNotify`, `ServerBuilder::notify`.
- `Finished::head_reads`.
- From the 0.3 API, missing in 0.3.0: `ServerBuilder::transport_limits` and
  `clock`, `ListenerSpec::listen_options` and `transport_limits`,
  `HttpRequest::detach_head` and `DetachedHead`, `Observer::drain_started`,
  `drain_finished`, and calls to `capacity_refused` and `public_bind`.
- `Observer::reloaded`, `reload_refused`, `notify_failed`.
- Rules `IngressSource` and `ReloadListener`.
- `docs/DEPLOYMENT.md`; an interop CI job with real nginx, Apache, and HAProxy.

### Changed

- net-io 0.4.
- `Family::head` takes `&HeadContext<'a>`, the head's own lifetime.
- `ListenerSource` gains `Unix`, `Inherited`, and `HandedOff`.

### Fixed

- A head, body, or reply timeout closed the connection silently on real
  sockets; the 408 or 503 now reaches the client.
- serve-net's `min_rate`, `max_pending_output`, and `linger` were not passed
  to net-io, and net-io's 30 s read timeout could cut off a longer
  `request_timeout`.

### Moved

- FastCGI, WebSocket upgrades, `Http1OrH2ByAlpn`, and an end-to-end TLS test
  move to 0.5.0: fcgi-net, ws-net, and tls-net are not built yet.

---

## [0.3.0] - 2026-10-29

The first working server: HTTP/1.1 over net-io 0.3's blocking driver, with
every default limit and defence on, behind a reverse proxy or facing clients
directly.

### Added

- Tier 1: `serve_net::http(addr, handler)` and
  `serve_net::http_behind_proxy(addr, trusted, handler)`.
- Building and running: `Server::builder()` with listeners, profiles,
  limits, keep-alive, workers, and every hook (`admit`, `dispatch`,
  `checkpoint`, `observer`, `gate`, `events`, `control`); `build`, `Built`,
  `bind`, `bind_family`, `Bound`, `open`, `serve`; `Running` with
  `local_addr`, `listeners`, `close_door`, `drain`, `drain_handle`, `wait`,
  `stats`, `health`, `server_handle`; `DrainHandle`, `DrainReport`,
  `ListenerInfo`, `ListenerState`, `Health`, `HealthIssue`, `Stats`.
- Ingress: direct clients and trusted forwarded headers (`X-Forwarded-For`,
  RFC 7239 `Forwarded`, a single address header) with the right-to-left
  walk, client normalization (`ClientInfo`, `Scheme`, `IngressKind`).
- The HTTP family over http-net 0.6 (`HttpService`, `HttpHead`,
  `HttpRequest`, `HttpReply`, `handler`), deferred replies (`ReplyToken`),
  admission (`InFlightCap`), checkpoints, observation, `Snapshot`, and the
  engine and family traits for custom protocols.
- Two-tier connection caps: soft caps answered with 503 and a jittered
  `Retry-After`, net-io's hard caps above them; keep-alive shortened under
  pressure; gate denials answered with the engine's refusal.
- `testing`: `respond`, `TestRequest`, `TestReply`, `TestConnection`.
- Examples `hello` and `behind_proxy`.
- Tests: the simulated-connection suite, loopback socket tests on three
  operating systems (keep-alive, pipelining, drain with a request in flight,
  gate denial, proxies, the leak test), counting-allocator tests (zero
  allocations per request in steady state), property tests, fuzz targets,
  loom models, and criterion benchmarks.

### Changed

- The net-io items serve-net names (`ConnectionId`, `WorkerId`, `Lane`,
  `Cidr`, `TrustedProxies`, `ControlLine`, `ControlState`, `Gate`,
  `EventSink`, `CloseReason`, and the rest) are re-exported from net-io, and
  the `net_io` and `http_net` crates themselves.

---

## [0.2.0] - 2026-10-29

The design lock: the public API is written down in full and the design
behind it recorded, reconciled with net-io's own 0.2 design lock. Still no
functional code; `0.3.0` is the first working server.

### Added

- `docs/API.md`: every public item from `0.3.0` to `1.0.0` with its
  signature, behaviour, errors, cost target, grade, tier, the version that
  ships it, and examples. Tier 1 is `http`, `http_behind_proxy`, and
  `fastcgi`; Tier 2 is `Server::builder()`; Tier 3 covers custom protocol
  engines and families, admission, dispatch, revocation checkpoints,
  observation, readiness, and live tables.
- `dev/PLAN.md`: the requirements (FR-1 to FR-69, NFR-1 to NFR-24), what
  net-io does and what serve-net does, the connection state machine, ingress
  normalization and the trusted walk, admission and lanes, the control line,
  drain and restarts, reload, 40 threats each with its defence, test, and
  cost, 26 validation rules, performance targets, the testing plan, the
  enterprise and distributed requirements, upstream requests, and decisions
  D-006 to D-035.
- `dev/ROADMAP.md`: core (0.3), extended (0.4), feature complete (0.5),
  optimisation (0.6), hardening (0.7), alpha (0.8), beta (0.9), stable
  (1.0), with the upstream version each one needs.

### Changed

- serve-net is now the public, generic engine that applications wrap: the
  fixed security pipeline and the service core were removed from its scope
  (the wrapping application builds them on serve-net's hooks), and the
  connection gate is installed on net-io by the owner.
- serve-net runs on net-io's server: its per-connection engine is a net-io
  session, and net-io owns accepting, worker threads, the door, transport
  deadlines, hard caps, kill, and drain mechanics.
- `dev/DIRECTIVES.md`: the project invariants were rewritten as hand-off
  order invariants.
- The crate description, README, and crate documentation were brought in
  line with the new scope.

### Removed

- CGI mode. Services run as persistent processes; FastCGI covers shared
  hosting.

---

## [0.1.0] - 2026-10-13

The scaffold and the plan. No functional code yet.

### Added

- Crate manifest (edition 2024, MSRV 1.85, no dependencies), `Apache-2.0 OR MIT`
  license, README, REPS, CI (Linux, macOS, Windows on stable and 1.85; audit
  and deny), `deny.toml`, `clippy.toml`, `rustfmt.toml`, `.gitattributes`.
- `dev/PLAN.md` (purpose, scope, architecture, threats, ecosystem, open
  decisions, decision log), `dev/DIRECTIVES.md`, and `dev/ROADMAP.md`.

[Unreleased]: https://github.com/jamesgober/serve-net/compare/v0.12.16...HEAD
[0.12.16]: https://github.com/jamesgober/serve-net/compare/v0.12.15...v0.12.16
[0.12.15]: https://github.com/jamesgober/serve-net/compare/v0.12.14...v0.12.15
[0.12.14]: https://github.com/jamesgober/serve-net/compare/v0.12.13...v0.12.14
[0.12.13]: https://github.com/jamesgober/serve-net/compare/v0.12.12...v0.12.13
[0.12.12]: https://github.com/jamesgober/serve-net/compare/v0.12.11...v0.12.12
[0.12.11]: https://github.com/jamesgober/serve-net/compare/v0.12.10...v0.12.11
[0.12.10]: https://github.com/jamesgober/serve-net/compare/v0.12.9...v0.12.10
[0.12.9]: https://github.com/jamesgober/serve-net/compare/v0.12.8...v0.12.9
[0.12.8]: https://github.com/jamesgober/serve-net/compare/v0.12.7...v0.12.8
[0.12.7]: https://github.com/jamesgober/serve-net/compare/v0.12.6...v0.12.7
[0.12.6]: https://github.com/jamesgober/serve-net/compare/v0.12.5...v0.12.6
[0.12.5]: https://github.com/jamesgober/serve-net/compare/v0.12.4...v0.12.5
[0.12.4]: https://github.com/jamesgober/serve-net/compare/v0.12.3...v0.12.4
[0.12.3]: https://github.com/jamesgober/serve-net/compare/v0.12.2...v0.12.3
[0.12.2]: https://github.com/jamesgober/serve-net/compare/v0.12.1...v0.12.2
[0.12.1]: https://github.com/jamesgober/serve-net/compare/v0.12.0...v0.12.1
[0.12.0]: https://github.com/jamesgober/serve-net/compare/v0.11.10...v0.12.0
[0.11.10]: https://github.com/jamesgober/serve-net/compare/v0.11.9...v0.11.10
[0.11.9]: https://github.com/jamesgober/serve-net/compare/v0.11.8...v0.11.9
[0.11.8]: https://github.com/jamesgober/serve-net/compare/v0.11.7...v0.11.8
[0.11.7]: https://github.com/jamesgober/serve-net/compare/v0.11.6...v0.11.7
[0.11.6]: https://github.com/jamesgober/serve-net/compare/v0.11.5...v0.11.6
[0.11.5]: https://github.com/jamesgober/serve-net/compare/v0.11.4...v0.11.5
[0.11.4]: https://github.com/jamesgober/serve-net/compare/v0.11.3...v0.11.4
[0.11.3]: https://github.com/jamesgober/serve-net/compare/v0.11.2...v0.11.3
[0.11.2]: https://github.com/jamesgober/serve-net/compare/v0.11.1...v0.11.2
[0.11.1]: https://github.com/jamesgober/serve-net/compare/v0.11.0...v0.11.1
[0.11.0]: https://github.com/jamesgober/serve-net/compare/v0.10.1...v0.11.0
[0.10.1]: https://github.com/jamesgober/serve-net/compare/v0.10.0...v0.10.1
[0.10.0]: https://github.com/jamesgober/serve-net/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/jamesgober/serve-net/compare/v0.8.4...v0.9.0
[0.8.3]: https://github.com/jamesgober/serve-net/compare/v0.8.2...v0.8.3
[0.8.2]: https://github.com/jamesgober/serve-net/compare/v0.8.1...v0.8.2
[0.8.1]: https://github.com/jamesgober/serve-net/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/jamesgober/serve-net/compare/v0.7.1...v0.8.0
[0.7.1]: https://github.com/jamesgober/serve-net/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/jamesgober/serve-net/compare/v0.6.3...v0.7.0
[0.6.3]: https://github.com/jamesgober/serve-net/compare/v0.6.2...v0.6.3
[0.6.2]: https://github.com/jamesgober/serve-net/compare/v0.6.1...v0.6.2
[0.6.1]: https://github.com/jamesgober/serve-net/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/jamesgober/serve-net/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/jamesgober/serve-net/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/jamesgober/serve-net/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/jamesgober/serve-net/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/jamesgober/serve-net/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/jamesgober/serve-net/releases/tag/v0.1.0
