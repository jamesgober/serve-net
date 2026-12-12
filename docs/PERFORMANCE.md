# Performance

What serve-net costs, measured, and where it misses a target. The targets are `dev/PLAN.md` section 5.2
(NFR) and section 10 (P-1 to P-14). Every number here names its method and hardware. A target that is
not met says why and what closes it; a missed throughput target blocks 1.0.

Status at 0.11.7. The request-path numbers are from the 0.6 pass, the defence and start-up costs
from 2026-12-09 (D-149), and idle memory as of 0.11. Numbers from a development machine compare serve-net builds with each
other. They are not the competitor comparison (NFR-5), which needs the reference hardware described at
the end.

## Method

- `cargo bench --bench core` (criterion, `benches/core.rs`), release profile, pinned to one core with
  `taskset -c 6`, 3 s warm-up, 10 s measurement, 200 samples.
- The machine is shared with other work, so the tables report the minimum and the 10th percentile of
  the per-sample means rather than criterion's mean, which moved by 10% to 40% between identical runs
  under load. A change is accepted on the minimum and the 10th percentile moving together, with the
  untouched `engine/http_net_alone_keep_alive_get` as the control.
- The request path is measured through `serve_net::testing::TestConnection`: the real connection state
  machine with a simulated transport. It includes one extra copy of the output into the test buffer, so
  the result is an upper bound for serve-net's own work.

Hardware: AMD Ryzen 9 9950X3D (16 cores, 32 threads), 62 GiB, Linux 6.6 (WSL2 on Windows 11),
rustc 1.99.0. 2026-11-04.

## Request path (P-1, NFR-1)

Measured in 0.12.0 with one binary that links 0.11.10 and 0.12.0 side by side and times them in
alternating blocks of 10,000 requests on one pinned core, with http-net's `ServerConn` alone in the
same process: the same keep-alive GET and 11-byte reply as `request/keep_alive_get`. Three runs,
2026-12-10:

| Build | Whole request, min / median | serve-net's own work, min / median |
|---|---|---|
| 0.11.10 | 278 to 294 ns / 286 to 302 ns | 191 to 207 ns / 196 to 212 ns |
| 0.12.0 | 204 to 206 ns / 212 to 215 ns | 118 to 119 ns / 122 to 125 ns |
| http-net alone | 85 to 87 ns / 88 to 90 ns | |

**Target: at most 150 ns. Met: about 119 ns.** A run with 0.11.10 in both places differs by at most
11 ns, so the gap is the change, not where the code sits. Separate runs of one build vary by 25 to
50 ns on this machine (0.11.10 measured from 155 to 228 ns on one day), which is why the comparison
is made inside one process. Instructions per request, read from the hardware counters: 6,563 in
0.11.10, 5,499 in 0.12.0, of which http-net alone 3,132.

| Change | Effect | Security impact |
|---|---|---|
| `Finished::replied_at`, the one clock read of a request, is taken only when the service or the observer reads it (`reads_replied_at`, `true` by default; `false` for `handler` and `NoObserver`) | about 20 ns a request where nothing reads it | none: a service or observer that reads the time gets it as before |
| The head view is built inline, with the proxy paths out of line: called out of line, the head's halves were written as two words and read back as one, a store-forwarding stall in each of the two views per request | about 8% of the request's cycles | none: the same checks on the same head |
| The view reads `Host` when a service asks for the authority, not on every view | about 100 instructions a view | none: the same value; the TLS name check still reads it on a connection with a server name |
| Reply fields are written from a list of 16 on the stack instead of an array of 65 filled per reply | about 570 instructions a reply; a reply with more than 16 fields takes one allocation | none: the same fields, the same 64-field limit |

Earlier, in 0.6: the request path borrows the server's shared state instead of cloning its `Arc`s
(308 ns to 267 ns for the whole request), the debug-only clock read for a service call, and the
reply's deferral link kept between calls.

## Defences (section 10.3)

| Defence | Target | Measured |
|---|---|---|
| Control checkpoint, nothing changed (P-8, NFR-11) | at most 2 ns | 0.32 ns |
| Snapshot reader, nothing changed | | 0.30 ns |
| Trusted walk, 3-entry `X-Forwarded-For` (P-9) | at most 100 ns | 41 ns for the walk alone over a parsed head, in a loop (61 ns in 0.11.5; `test_walk_cost_on_a_parsed_head`, run by hand). As the difference of two request benchmarks (`keep_alive_get_xff_3_entries` less `keep_alive_get_xff_header_direct`), about 85 ns in four interleaved rounds, where the same rounds gave the 0.11.5 walk about 115 ns. That difference moves by 30 ns or more between rounds on this machine. With the walk replaced by a fixed answer the two benchmarks are level, so all of it is the walk, which costs more inside a request than in a loop that keeps its branches and data hot. One entry (`keep_alive_get_xff_1_entry`) is about 25 ns cheaper than three, and a peer the listener does not trust (`keep_alive_get_xff_untrusted_peer`) costs nothing measurable. Met |
| Busy refusal, serve-net's own work (P-6, T-24) | at most 2 us | 153 to 154 ns on Linux, 176 ns on Windows: in memory, from the request's bytes to the 503 written and the connection reading again, http-net's parse and write included (205 ns for a served request of the same shape; `test_cost_busy_refusal_in_memory`, run by hand). The whole process at 10x: the overload section |
| `InFlightCap` take and release (NFR-12) | at most 5 ns | 2.3 ns; 2.9 ns on a worker's own half of a profile cap. Borrowed from the profile's shared rest, or on the shared counter a profile cap under 64 per worker uses: 9.2 ns, two atomic read-modify-writes, the least a shared counter takes (D-149, D-170); up to about 115 ns with four workers taking from it back to back. Inside a request, within noise of the request without a cap |
| Soft connection caps, per connection | 5-20 ns [est.] | 48 ns on Linux, 61 ns on Windows; with a profile cap 62 ns and 75 ns. Seats taken at accept, settled by the head, given back at close, including the seat's one allocation. Nothing per request |
| `wipe_buffers` (T-36) | 50-100 ns per 2 KiB [est.] | 6.3 ns per 2 KiB, 47 ns per 16 KiB, 255 ns per 64 KiB; Windows the same within 5% |
| `Date` field | under 5 ns [est.] | 4.0 ns in the second the cache holds (4.4 ns on Windows); 19 ns once a second, when the field is formatted again |
| `catch_service_panics` (T-37) | 1-2 ns [est.] | about 0.1 ns around a call that does not panic (0.28 ns against 0.19 ns for the call alone) |
| WebSocket `Origin` check (T-41) | about 100 ns per upgrade [est.] | 103 ns on Linux, 103 to 105 ns on Windows: the same-origin rule over a browser's 12-field upgrade |
| `Host` against the TLS server name (T-42) | about 10 ns [est.] | 5.4 ns on Linux, 4.4 ns on Windows |
| Request counters (`Running::stats`) | about 1 ns per counter [est.] | 0.31 ns per event, 1.0 ns for a keep-alive request's four |
| Feeding the engine from net-io's buffer (idea I-3) | 10-30 ns per KiB [est.] | 1.7 ns for an 80-byte head, 26 ns for 4 KiB (about 6.5 ns per KiB) |
| Request deadlines | about 20 ns [est.] | net-io's timer wheel: an insert 17 to 30 ns, a lazy extend 1.5 to 4.7 ns (net-io's `docs/PERFORMANCE.md`, B-8) |
| Minimum rates, write deadline | under 50 ns [est.] | net-io's, not measured alone: net-io's whole cost per round trip, with every deadline, the rate check, the kill guard, and the gate seam, is 0.1 to 0.4 us over a bare `std` echo (net-io's B-2) |

The rows from `wipe_buffers` to the request counters, and the soft caps, are timing loops run by hand
(D-149), each the best of five rounds: `src/costs.rs`, `test_seat_take_and_release_cost` in
`src/conn/seat.rs`, and `test_sni_and_origin_check_cost` in `src/http.rs`:

```
taskset -c 6 cargo test --release --all-features --lib costs:: -- --ignored --nocapture --test-threads 1
taskset -c 6 cargo test --release --all-features --lib test_seat_take_and_release_cost -- --ignored --nocapture
taskset -c 6 cargo test --release --all-features --lib test_sni_and_origin_check_cost -- --ignored --nocapture
```

Linux (WSL2, Rust 1.100) and Windows 11 (Rust 1.95) on the same machine, 2026-12-09.

## Start-up (NFR-20, NFR-21)

| Target | Measured |
|---|---|
| Validation of 64 listeners and 255 profiles in at most 1 ms (NFR-20) | 43 us median on Linux (best 40 us, worst 87 us in 50 builds); 44 to 66 us median on Windows. Met |
| `READY=1` within 1 ms after the last listener accepts (NFR-21) | `Bound::open`, which opens net-io's door and then sends `READY=1`, takes 7 us median and 0.4 ms at worst in 20 starts, Linux only (systemd's protocol). The send itself, with the manager's receive, is 2.1 us. Met |

`test_cost_validation_of_64_listeners_and_255_profiles` and `test_cost_ready_after_the_door_opens`
in `src/costs.rs`, run as above.

**Idea I-3, decided:** the copy into the engine is about 1% of a keep-alive GET, so a borrowed-input
mode in http-net is not worth its API for heads. Its other claim, half the read memory per connection,
is the idle-memory question below and is decided there.

## Offload (D-071, D-146)

Two ignored timing tests, release build, run by hand:

| What | Windows | Linux (WSL2) |
|---|---|---|
| The job's copy of a browser-like head (about 600 bytes, 12 fields), made and zeroed | about 0.2 us | 48 ns |
| The same with a 4 KiB body | 174 ns | 108 ns |
| The same with a 64 KiB body | about 1.1 us | 877 ns |
| A keep-alive GET on the worker, round trip | 16 us | 77 us |
| The same GET through a pool of two threads fed by a channel | 32 us | 154 to 171 us |

The copy is `test_detach_cost_on_a_parsed_head` in `src/http.rs`; the round trips are
`test_offload_hand_off_cost` in `tests/operations.rs`. The hand-off costs two thread wake-ups, the
pool thread's and the worker's for the completion, and the copy is a small part of it: under 1% at
4 KiB, about 7% at 64 KiB. Offload pays for work that takes much longer than that. WSL2's wake-ups are
slow, so its round trips are several times Windows'.

## Allocation (P-14, NFR-2)

Zero allocations per request after warm-up, enforced by `tests/alloc.rs` with a counting allocator:
10,000 keep-alive GETs, 5,000 POSTs with a 4 KiB buffered body, 2,000 batches of 8 pipelined requests,
and a refusal. Met for requests that follow each other within a second: a connection quiet for a
second gives its engine, output, body, and reply buffers back (the idle trim, D-087), so its next
request allocates them again, by design.

## Reply bodies (0.8.0)

A reply body is sent from where the service put it (`body` into the reply's buffer, `body_static` with
no copy at all), as net-io's output budget takes it; it is no longer copied whole into the connection's
output buffer. That removes one copy of every reply byte, and a slow reader holds at most the output
budget (`max_pending_output`, 256 KiB by default) instead of the whole body: eight stalled clients of
an 8 MiB static body held 64 MiB before and hold the budget now (`tests/reply_memory.rs`). Cost: one
more push into net-io per reply.

## Idle memory (P-5, NFR-3)

About 2.2 KB per idle keep-alive connection on Linux from 0.12.2 (2.6 KB in 0.12.0, 3.1 KB in 0.11; Windows and macOS
in the CI idle job), enforced by `tests/idle.rs` in CI with 10,000 connections at 4 KiB on every
platform. Met everywhere since 0.11, when the per-connection state moved behind one box (D-128): net-io
keeps sessions in a slot vector that grows by doubling, so a session stored inline cost up to twice
its size. The connection record is 368 bytes boxed for the HTTP family and 64 to 72 in net-io's slot
(`test_cost_connection_record_size`). http-net's engine state, 536 bytes, is in its own box, made at
the first byte that needs it and dropped when the connection goes idle or switches protocol (D-155);
before 0.12.0 it was part of the record (1,416 bytes then). The request's own state (the envelope,
the body, the reply data, the deferral slot: 504 bytes) is in a box of its own too, made at the first
request and dropped with the engine when the connection goes idle (D-160); 824 bytes boxed in 0.12.0. The idle trim (D-087) releases the engine,
output, body, and reply buffers after a quiet second, on net-io 0.6.1 or later, which returns the
buffer a timer callback held.

| 10,000 idle connections, Linux | Bytes per connection |
|---|---|
| 0.11.10 | 3,144 |
| 0.12.0 | 2,616 |
| 0.12.2 | 2,160 |

## WebSocket memory and message cost (D-079, D-145)

`tests/ws_idle.rs` holds 400 open WebSockets that each sent and received one message, with a counting
allocator, and runs in CI on every platform:

| | Windows | Linux (WSL2) |
|---|---|---|
| Heap per WebSocket just after a message | 8,060 bytes | 7,861 bytes |
| Heap per WebSocket after a quiet second (the idle trim) | 3,916 bytes | 3,717 bytes |

Up to 0.11.6 an open WebSocket kept the first figure for its whole life: ws-net's 4 KiB input buffer,
its output, and the message copies. It now gives them back after a quiet second, as an idle HTTP
connection does, and the test holds 5 KiB. Cost: nothing per message; the next message after a trim
allocates the input and output buffers again (about 100 ns [est.]).

A message's cost, timed by the ignored `test_message_cost_next_to_a_request` (release build, an echoed
20-byte text message against a keep-alive GET, each a round trip on one loopback connection): 16 to
17 us for either on Windows, and about 80 us for a message against 82 us for a request on Linux (WSL2).
The system calls and wake-ups dominate both, and serve-net's work per message is within the noise of
its work per request.

## Throughput against other servers (P-2 to P-4, NFR-5)

The target is at least 20% above hyper 1.x with hyper-util on tokio, on plaintext keep-alive,
pipelined, and connection-churn workloads. `compare/` (unpublished, its own workspace) runs both
servers in processes of their own against one closed-loop load generator on `mio`. Both answer `200`,
`content-type: text/plain`, and the 11-byte body `hello world`, keep connections alive, and time out a
slow head; the generator counts every non-`200` and every dropped connection as an error.

The runs that count (D-086): the server pinned to one set of cores and the generator to another, on
the 32-thread development host in a quiet window (CPUs 0-15 and 16-31: separate cores and separate L3
caches), and the hosted runner as a second view. A run on two machines stays open in
`docs/STABILITY-1.0.md`; it does not block 0.x.

**Hosted-runner run** (GitHub `ubuntu-latest`, AMD EPYC 9V45, 4 vCPUs: 2 for the server, 2 for
the generator; 5 rounds of 10 s, median; 2026-11-06). serve-net's per-source cap (256 connections
from one address by default, a defence hyper does not have) is lifted for the run, since every
benchmark connection comes from 127.0.0.1; no errors on either side.

| Row | serve-net | hyper | serve-net against hyper |
|---|---|---|---|
| P-2 keep-alive, 256 connections | 248,358/s | 252,690/s | -1.7% |
| P-2 keep-alive, 1,000 connections | 219,107/s | 240,785/s | -9% |
| P-3 pipelined 16, 256 connections | 1,856,846/s | 2,021,318/s | -8% |
| P-4 churn, 64 connections | 41,111/s | 40,857/s | +0.6% |

**Not met: serve-net is level with hyper to 9% behind it, against a target of 20% ahead.** The gap
grows with concurrency and pipelining, which points at per-request work on the worker rather than
the transport: the request path (172 ns of serve-net's own work against 150 ns then; about 119 ns from 0.12.0) and the reply's
copy of a static body into the output buffer are the first two items of the pre-1.0 performance
pass. The pinned run on the development host waits for a quiet window: other work held the machine
at full load through 0.7. NFR-5 is a 1.0 blocker (`docs/STABILITY-1.0.md`).

## Overload on the reactor (NFR-6, P-6, P-7)

`compare reactor-overload` (in `compare/`, not part of the crate) runs the reactor with a service
that answers every request after 2 ms through a reply token completed on a timer thread, as a
service waiting on storage would, under `Budget::max_in_flight(64)`: the cap admits 32,000 requests
a second. Its load generator is open loop (`compare open`): each load thread owns a share of the
rate, and a request goes out at its slot whether or not earlier ones were answered, on a connection
with nothing outstanding when one of the thread's has none, else pipelined. Latency counts from the
slot, so a stall is not hidden by a generator that waits for it, and the lag from slot to write is
reported so a run where the generator fell behind shows. 1,024 keep-alive connections; refused
clients ask again at once, ignoring `Retry-After`. Unloaded is half the cap's rate, overload ten
times it. Server on CPUs 0-7, generator (16 threads) on 8-31, Linux under WSL2, three rounds of 10 s
after 2 s of warm-up, the 0.12.6 binary run twice for the A/A spread.

| | 0.12.5 | 0.12.6 (run 1) | 0.12.6 (run 2) |
|---|---|---|---|
| Unloaded p99 (2 ms service) | 2.29 to 3.60 ms | 2.29 ms | 2.29 ms |
| Admitted p99 at 10x | 19.4 to 21.0 ms | 2.75 to 3.34 ms | 2.75 to 3.28 ms |
| Admitted p99 at 10x over unloaded (P-7, at most 2) | 8.44 (5.82 to 8.46) | 1.23 (1.20 to 1.46) | 1.29 (1.20 to 1.43) |
| Requests admitted at 10x | about 22,900 a second | about 29,300 a second | about 29,300 a second |
| Lost on closed connections | about 135,000 a second | none | none |
| Server CPU per refusal | 31.7 us (31.4 to 33.3) | 9.75 us (9.51 to 9.84) | 9.72 us (9.71 to 10.09) |
| of which user time | 7.5 us | 3.96 us | 3.43 us |
| Server CPUs busy at 10x | 6.9 of 8 | 4.9 of 8 | 4.9 of 8 |

CPU per refusal is the overload phase's server CPU less what the admitted requests cost in the
unloaded phase, over the refusals. Before 0.12.6 every busy refusal closed the connection
(`dev/PLAN.md` D-169), so the refused client's next request was a new connection and the requests it
had pipelined were lost: the server spent most of the overload on connection set-up and tear-down,
and the admitted requests waited behind it. P-7 is met.

Of the 9.7 us a refusal costs the whole process, about 6 us is system time: the kernel's two
loopback system calls per refusal (a read, and a write that delivers to the generator on the same
machine) and the wake. The 3.4 to 4 us of user time, sampled on the worker threads with
`perf_event_open` (cycles, user mode, about 170,000 samples over 10 s): net-io and std 52%, libc and
the vdso 19% (system call wrappers, copies, the clock), serve-net 17%, http-net and parse-net 12%.
P-6 counts serve-net's own work, as P-1 does for a request (`dev/PLAN.md` D-171): 153 to 154 ns on
Linux in memory, below. In the loaded server serve-net's share is about 0.65 us, the cost of cold
per-connection state over 1,024 connections, spread so thin that no line takes more than 0.75%. At
half the cap's rate 0.12.6 refused 2% to 4% of requests; 0.12.7 refuses none (next section).

## Admission under the cap's rate (`InFlightCap`)

`compare reactor-admission` runs the same server as `reactor-overload` at half, 0.7, and 0.9 of the
cap's rate, where a cap that admits whenever the server as a whole has room refuses nothing or
almost nothing; with `one` the server admits through a single counter all workers share, the
reference. `OPEN_CAP` and `OPEN_SERVICE_MS` set the cap and the service time (64 and 2 ms by
default; 512 and 16 ms offer the same rate with 64 per worker). Server on CPUs 0-7, generator on
8-31, three rounds of 10 s after 2 s of warm-up; the 0.12.7 binary run twice. Requests refused:

| | 0.5x | 0.7x | 0.9x |
|---|---|---|---|
| cap 64, 2 ms: 0.12.6 (a fixed share of 8 per worker) | 2.36% (1.64 to 2.95) | 9.33% (9.32 to 9.42) | 19.46% (19.32 to 20.61) |
| cap 64, 2 ms: 0.12.7 (run 1) | 0% (0 to 0.019) | 0% (0 to 0.009) | 0.105% (0.102 to 0.134) |
| cap 64, 2 ms: 0.12.7 (run 2) | 0% | 0% | 0.086% (0.084 to 0.094) |
| cap 64, 2 ms: one shared counter (two runs) | 0% | 0% | 0.092% and 0.125% |
| cap 512, 16 ms: 0.12.6 | 0% | 0% | 1.61% (1.45 to 5.22) |
| cap 512, 16 ms: 0.12.7 (two runs) | 0% | 0% | 0% (0 to 0.021) |
| cap 512, 16 ms: one shared counter | 0% | 0% | 0% |

A fixed share refuses whenever one worker's requests bunch while others have room. 0.12.7 keeps
half of an even split on each worker and lets a worker borrow the rest from one shared counter
(`dev/PLAN.md` D-170). The half a worker keeps is the only waste left, and it matters only when a
worker's count falls below it: kept local at 8 per worker, half, a quarter, and an eighth of the
split refused 5.7% to 6.1%, 2.1%, and 0.67% at 0.9x, so a profile cap under 64 per worker uses the
shared counter alone. Server CPU per answer is unchanged within the spread (about 68, 62, and 58 us
at the three rates, most of it the service's timer thread and the loopback I/O), and the 10x
overload run gives a P-7 ratio of 1.14 (1.14 to 1.17) and 9.90 us per refusal (9.73 to 9.91).

## Overload on the blocking pool (NFR-6, T-24)

`compare overload` (in `compare/`, not part of the crate) runs the blocking pool at its default size,
256 threads, with a service that takes 2 ms. Every client is a keep-alive connection that asks once
every 10 ms. The unloaded phase runs 100 clients; the overload phase runs ten clients per seat, each
retrying 100 ms after a refusal without honouring `Retry-After`, the worst case for the server. Each
phase measures 10 s after a 2 s warm-up. The server runs on 8 pinned CPUs and the generator on 24
others, Linux under WSL2, three runs. "Seats lost" counts admitted connections closed by the
pressure close (every reply closes once 90% of the pool is busy).

| Soft cap | Unloaded p99 | Admitted p99 at 10x | Resets at 10x | Seats lost | Requests answered |
|---|---|---|---|---|---|
| 224 of 256 (0.12.0) | 2.25 to 2.31 ms | 3.82 to 23.46 ms | 3% to 4% of attempts | about 40,000 a run | about 283,000 |
| 192 of 256 (from 0.12.1) | 2.37 to 2.41 ms | 2.39 to 2.53 ms | 1 in three runs | none | about 228,000 |
| 248 of 256 (headroom 8, one run) | 2.42 ms | 8.04 ms | 10% | about 200,000 | about 408,000 |

At 224 seats a full soft cap is 87.5% of the pool, so a few busy refusals going out pass 90%, every
reply closes, and the clients that had seats compete with the flood again: the admitted p99 met
NFR-6's 2x in two runs of three, by under 10%, and was 10x in the third. At 192 seats the refusals
have a quarter of the pool, and the admitted p99 stays within 5% of the unloaded one. Fewer requests
are answered because fewer clients hold seats; the rest get the 503.

Server CPU per flood connection, most of them refused, with the seats held: about 4 to 8 us of user
time and 60 us of system time on this machine. The system time is the kernel's connection set-up and
tear-down and the hand-off to a thread; the canned 503 is a small part of the user time.

## The blocking driver against http-net's blocking server (P-12)

`compare blocking` (in `compare/`) runs serve-net's blocking driver and http-net 0.10's
`blocking::Server` from one binary. Both answer `200` with an 11-byte `text/plain` body, keep
connections alive without a request cap, and serve at most 64 connections at once. serve-net runs
with every defence at its default except the per-source cap of 16 connections, lifted to 64 because
every client here is 127.0.0.1. The server runs on 8 pinned CPUs and the generator on 16 others,
Linux under WSL2. Each repeat starts a fresh server for serve-net, then http-net, then serve-net
again, so the two serve-net runs give the A/A spread. Three repeats of 10 s after a 2 s warm-up;
median (min to max).

| Connections | Server | Requests/s | Requests per server CPU-second |
|---|---|---|---|
| 16 | serve-net | 187,211 (168,967 to 189,286) | 31,867 (29,154 to 32,237) |
| 16 | http-net | 197,374 (196,837 to 198,585) | 36,006 (35,927 to 36,220) |
| 16 | serve-net again | 188,861 (188,573 to 189,218) | 32,159 (32,132 to 32,231) |
| 64 | serve-net | 464,685 (463,447 to 469,425) | 58,117 (58,006 to 58,710) |
| 64 | http-net | 582,930 (580,719 to 584,344) | 72,979 (72,712 to 73,147) |
| 64 | serve-net again | 464,359 (452,567 to 468,031) | 58,070 (56,608 to 58,544) |

P-12 is not met. At 64 connections http-net answers 25.4% more requests a second and 25.6% more per
CPU-second, against an A/A spread of 2.4%; at 16, 4.5% more a second and 12% more per CPU-second
(the A/A spread was 3.6% to 4.4% in two other runs; one slow repeat widened it here).

Per request at 64 connections, from the kernel's user and system counters over two 8 s runs:

| Server | User | System | All |
|---|---|---|---|
| serve-net | 2.25 us | 15.2 us | 17.45 us |
| serve-net on a net-io without the wait before an idle receive (measurement only) | 1.95 us | 13.2 us | 15.15 us |
| http-net | 1.12 us | 12.87 us | 14.0 us |

On Linux net-io's blocking driver waits in `poll` on the socket and its wake channel before every
receive between exchanges, so a drain reaches the connection's thread. serve-net makes three system
calls per request (`poll`, `recvfrom`, `sendmsg`) and http-net four cheaper ones (two `setsockopt`,
`recvfrom`, `sendto`). Without the wait, in a scratch build of net-io, http-net leads by 10% at 64
connections (A/A 1.3%) and 2.9% at 16: the wait is 2.3 us of the 3.45 us difference. serve-net
cannot drop it alone, since its blocking workers need the wake channel for deferred replies and
WebSocket pushes. The rest, about 0.8 us of user and 0.3 us of system time, is spread over
serve-net, net-io, and libc with no line above 0.5% of the samples: per-connection state that is
cold each time one of 64 threads gets one of 8 CPUs. P-12 is measured again on the next net-io
release.

## Not measured yet

| Target | Why | When |
|---|---|---|
| P-13, NFR-4: idle wake-ups | needs a wake-up counter from net-io | 0.7 soak |
