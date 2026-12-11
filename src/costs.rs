//! Timing loops for costs `dev/PLAN.md` gave as estimates (D-149). Each is
//! ignored and run by hand, one at a time:
//!
//! ```text
//! cargo test --release --all-features --lib costs:: -- --ignored --nocapture --test-threads 1
//! ```
//!
//! They print what they measure and assert nothing about time: a shared
//! machine moves every figure, so the record in `docs/PERFORMANCE.md` takes
//! the best of several rounds, as the criterion tables do.

use std::hint::black_box;
use std::time::Instant;

/// Nanoseconds per run of `f`: the best of five rounds of `n` runs.
fn ns_per(n: u32, mut f: impl FnMut()) -> f64 {
    let mut best = f64::MAX;
    for _ in 0..5 {
        let start = Instant::now();
        for _ in 0..n {
            f();
        }
        best = best.min(start.elapsed().as_secs_f64() * 1e9 / f64::from(n));
    }
    best
}

#[test]
#[ignore = "a timing loop; run by hand with --release and --nocapture"]
fn test_cost_wipe_buffers() {
    for size in [2 * 1024usize, 16 * 1024, 64 * 1024] {
        let mut buf = vec![0xa5u8; size];
        let n = if size > 16 * 1024 { 20_000 } else { 200_000 };
        let ns = ns_per(n, || crate::engine::wipe_bytes(black_box(&mut buf)));
        eprintln!("wipe_buffers: {size} bytes zeroed in {ns:.1} ns");
    }
}

#[cfg(feature = "http1")]
#[test]
#[ignore = "a timing loop; run by hand with --release and --nocapture"]
fn test_cost_date_field() {
    let mut dates = http_net::DateCache::new();
    let now = 1_765_000_000u64;
    let _ = dates.update(now);
    // Most replies land in the second the cache already holds.
    let same = ns_per(10_000_000, || {
        black_box(dates.update(black_box(now)).as_str().len());
    });
    // Once a second, the field is formatted again.
    let mut t = now;
    let next = ns_per(1_000_000, || {
        t += 1;
        black_box(dates.update(black_box(t)).as_str().len());
    });
    eprintln!("Date field: {same:.1} ns in the same second, {next:.1} ns when the second changed");
}

#[test]
#[ignore = "a timing loop; run by hand with --release and --nocapture"]
fn test_cost_catch_unwind_without_a_panic() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    let mut x = 0u64;
    let plain = ns_per(50_000_000, || {
        x = black_box(black_box(x).wrapping_add(1));
    });
    let caught = ns_per(50_000_000, || {
        let r = catch_unwind(AssertUnwindSafe(|| {
            x = black_box(black_box(x).wrapping_add(1));
        }));
        black_box(r.is_ok());
    });
    eprintln!(
        "catch_unwind: {caught:.2} ns around a call that does not panic, {plain:.2} ns for the call alone"
    );
}

#[test]
#[ignore = "a timing loop; run by hand with --release and --nocapture"]
fn test_cost_request_counters() {
    use crate::stats::{Count, Counters};
    let counters = Counters::new(4);
    let one = ns_per(50_000_000, || counters.count(black_box(1), Count::Requests));
    // What a keep-alive request records: its input, the request, the reply,
    // and its output.
    let request = ns_per(20_000_000, || {
        let w = black_box(1);
        counters.count(w, Count::BytesIn(black_box(80)));
        counters.count(w, Count::Requests);
        counters.count(w, Count::Replied);
        counters.count(w, Count::BytesOut(black_box(120)));
    });
    eprintln!("request counters: {one:.2} ns for one event, {request:.2} ns for a request's four");
}

#[test]
#[ignore = "a timing loop; run by hand with --release and --nocapture"]
fn test_cost_in_flight_cap_take_and_release() {
    use crate::Admit;
    use crate::config::{Budget, KeepAlive, Limits, Profile, ProfileId, ProfileTable};
    for (label, cap) in [
        ("no profile cap", None),
        ("a profile cap of 256, in local shares", Some(256)),
        ("a profile cap of 2, one shared counter", Some(2)),
    ] {
        let budget = match cap {
            Some(n) => Budget::new().max_in_flight(n),
            None => Budget::new(),
        };
        let table = ProfileTable::compile(
            &[Profile::new(ProfileId(0)).budget(budget)],
            Limits::new(),
            KeepAlive::new(),
        );
        let mut in_flight = crate::InFlightCap::new();
        in_flight.prepare(4, &table);
        let env = crate::envelope::tests::sample();
        let ns = ns_per(20_000_000, || {
            let a = in_flight.admit_at(black_box(1), &env).unwrap();
            in_flight.release_at(1, &env, a);
        });
        eprintln!("InFlightCap take and release, {label}: {ns:.2} ns");
        if cap == Some(256) {
            // Worker 1's local share of 32 full: the next one borrows.
            let held: Vec<_> = (0..32)
                .map(|_| in_flight.admit_at(1, &env).unwrap())
                .collect();
            let ns = ns_per(20_000_000, || {
                let a = in_flight.admit_at(black_box(1), &env).unwrap();
                in_flight.release_at(1, &env, a);
            });
            eprintln!("InFlightCap take and release, {label}, borrowed: {ns:.2} ns");
            for a in held {
                in_flight.release_at(1, &env, a);
            }
            // All four workers borrowing at once, each on its own thread:
            // the shared counter's cache line moves between cores.
            let local: Vec<Vec<_>> = (0..4u16)
                .map(|k| {
                    (0..32)
                        .map(|_| in_flight.admit_at(k, &env).unwrap())
                        .collect()
                })
                .collect();
            let per_thread = std::thread::scope(|scope| {
                let runs: Vec<_> = (0..4u16)
                    .map(|k| {
                        let (cap, env) = (&in_flight, &env);
                        scope.spawn(move || {
                            ns_per(5_000_000, || {
                                let a = cap.admit_at(black_box(k), env).unwrap();
                                cap.release_at(k, env, a);
                            })
                        })
                    })
                    .collect();
                runs.into_iter()
                    .map(|r| r.join().unwrap())
                    .fold(0.0, f64::max)
            });
            eprintln!(
                "InFlightCap take and release, {label}, four workers borrowing at once: {per_thread:.2} ns"
            );
            for (k, held) in local.into_iter().enumerate() {
                for a in held {
                    in_flight.release_at(k as u16, &env, a);
                }
            }
        }
    }
}

/// P-6, serve-net's part: one busy refusal on a keep-alive connection, from
/// the request's bytes to the 503 written and the connection reading again,
/// in memory (http-net's parse and write included; net-io and the system
/// calls are not). A served request of the same shape for comparison.
#[cfg(feature = "http1")]
#[test]
#[ignore = "a timing loop; run by hand with --release and --nocapture"]
fn test_cost_busy_refusal_in_memory() {
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    use crate::client::ClientInfo;
    use crate::config::{KeepAlive, Profile, ProfileId};
    use crate::conn::{Conn, Step};
    use crate::testing::{SimIo, shared_with};
    use crate::{
        Admit, Admitted, Envelope, HookSet, InFlightCap, Inline, NoCheckpoint, NoObserver, Scheme,
        Shed, WorkerId,
    };

    struct Never;
    impl Admit for Never {
        fn admit(&self, _w: WorkerId, _e: &Envelope) -> Result<Admitted, Shed> {
            Err(Shed {
                retry_after: Some(Duration::from_secs(1)),
                close: false,
            })
        }
        fn release(&self, _w: WorkerId, _e: &Envelope, _a: Admitted) {}
    }

    const GET: &[u8] = b"GET / HTTP/1.1\r\nHost: open\r\n\r\n";
    #[allow(clippy::type_complexity)] // the hook set's eight slots
    fn hooks<A: Admit>(
        admit: A,
    ) -> HookSet<
        A,
        Inline,
        NoCheckpoint,
        NoObserver,
        crate::net::AllowAll,
        crate::net::NoopSink,
        crate::net::NoControl,
        net_io::NoTls,
    > {
        HookSet {
            admit,
            dispatch: Inline,
            checkpoint: NoCheckpoint,
            observer: NoObserver,
            control: Arc::new(crate::net::NoControl),
            gate: crate::net::AllowAll,
            events: crate::net::NoopSink,
            tls: net_io::NoTls,
        }
    }
    fn run<A: Admit>(label: &str, admit: A, want: &str) {
        let site = crate::handler(|_req, reply| {
            reply.text(200, "hello world");
        });
        let forever =
            Profile::new(ProfileId(0)).keep_alive(KeepAlive::new().max_requests(u32::MAX));
        let (shared, _) = shared_with(site, forever, None, Scheme::Http, hooks(admit));
        let mut io = SimIo::new(Instant::now());
        let client = ClientInfo::direct(SocketAddr::from(([127, 0, 0, 1], 40000)), false);
        let mut conn = Conn::new(shared, 0, io.connection, client, io.now, io.worker);
        assert_eq!(conn.on_open(&mut io, false), Step::Read);
        let mut one = || {
            let (n, mut step) = conn.on_data(&mut io, black_box(GET));
            while step == Step::Write {
                step = conn.on_writable(&mut io);
            }
            assert!(
                n == GET.len() && step == Step::Read,
                "{step:?} {n} {}",
                String::from_utf8_lossy(&io.written)
            );
            io.written.clear();
        };
        one();
        let ns = ns_per(2_000_000, &mut one);
        let (n, _) = conn.on_data(&mut io, GET);
        assert_eq!(n, GET.len());
        assert!(io.written.starts_with(want.as_bytes()), "{label}");
        eprintln!("{label}: {ns:.0} ns");
    }
    run("busy refusal, in memory", Never, "HTTP/1.1 503 ");
    run(
        "served request of the same shape, in memory",
        InFlightCap::new(),
        "HTTP/1.1 200 ",
    );
}

#[cfg(feature = "http1")]
#[test]
#[ignore = "a timing loop; run by hand with --release and --nocapture"]
fn test_cost_validation_of_64_listeners_and_255_profiles() {
    use crate::config::{Profile, ProfileId};
    let make = || {
        let mut b = crate::Server::builder();
        for id in 0..255u8 {
            b = b.profile(Profile::new(ProfileId(id)));
        }
        for i in 0..64u16 {
            let id = ProfileId(u8::try_from(i % 255).unwrap());
            b = b.listener(
                crate::ListenerSpec::tcp(&format!("web-{i}"), ("127.0.0.1", 20_000 + i))
                    .profile(id),
            );
        }
        b
    };
    let built = make().build().expect("the configuration is valid");
    assert_eq!(built.profiles().len(), 255);
    drop(built);
    let mut runs = Vec::new();
    for _ in 0..50 {
        let b = make();
        let start = Instant::now();
        let built = b.build();
        runs.push(start.elapsed());
        assert!(built.is_ok());
    }
    runs.sort();
    eprintln!(
        "validation of 64 listeners and 255 profiles: best {:?}, median {:?}, worst {:?}",
        runs[0], runs[25], runs[49]
    );
}

#[cfg(all(target_os = "linux", feature = "http1"))]
#[test]
#[ignore = "a timing loop; run by hand with --release and --nocapture"]
fn test_cost_ready_after_the_door_opens() {
    use crate::Notify;
    use std::os::unix::net::UnixDatagram;
    let path = std::env::temp_dir().join(format!("serve-net-ready-{}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let manager = UnixDatagram::bind(&path).unwrap();
    manager
        .set_read_timeout(Some(std::time::Duration::from_secs(2)))
        .unwrap();
    let target = path.to_str().unwrap();
    let mut buf = [0u8; 128];
    // `Bound::open` sends READY=1 as soon as net-io's door is open: this is
    // the whole delay between the two, with the manager's receive added.
    let notify = crate::SystemdNotify::to(target).unwrap();
    let send = ns_per(20_000, || {
        notify.ready();
        let n = manager.recv(&mut buf).unwrap();
        black_box(n);
    });
    let mut opens = Vec::new();
    for _ in 0..20 {
        let bound = crate::Server::builder()
            .listener(crate::ListenerSpec::tcp("web", "127.0.0.1:0"))
            .notify(crate::SystemdNotify::to(target).unwrap())
            .build()
            .unwrap()
            .bind(crate::handler(|_, reply| {
                reply.text(200, "ok");
            }))
            .unwrap();
        let start = Instant::now();
        let running = bound.open().unwrap();
        opens.push(start.elapsed());
        loop {
            let n = manager.recv(&mut buf).unwrap();
            if &buf[..n] == b"READY=1" {
                break;
            }
        }
        drop(running);
    }
    opens.sort();
    let _ = std::fs::remove_file(&path);
    eprintln!(
        "READY=1: {send:.0} ns to send and receive; Bound::open (door and READY=1) best {:?}, median {:?}, worst {:?}",
        opens[0], opens[10], opens[19]
    );
}

#[cfg(feature = "http1")]
#[test]
#[ignore = "prints sizes; run by hand with --nocapture"]
fn test_cost_connection_record_size() {
    type Svc = crate::Handler<fn(&crate::HttpRequest<'_>, &mut crate::HttpReply)>;
    let inline = size_of::<
        crate::conn::session::ServeSession<crate::HttpFamily, Svc, crate::DefaultHooks>,
    >();
    let boxed = size_of::<crate::conn::Conn<crate::HttpFamily, Svc, crate::DefaultHooks>>();
    let engine = size_of::<<crate::HttpFamily as crate::engine::Family>::Engine>();
    eprintln!(
        "connection record: {inline} bytes in net-io's slot, {boxed} bytes boxed (HTTP family, default hooks); the engine, {engine} more, in its own box while the connection is busy (D-155)"
    );
    for (name, size) in crate::conn::record_pieces() {
        eprintln!("  {name}: {size}");
    }
}
