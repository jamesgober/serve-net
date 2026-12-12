//! P-12: serve-net's blocking driver against http-net's blocking server,
//! plaintext keep-alive.
//!
//! Both run a thread per connection and serve at most `POOL` connections:
//! serve-net from its pool with every defence at its default except
//! the per-source cap (every client here is 127.0.0.1), http-net spawning a
//! thread per connection. Both answer `200` with
//! `content-type: text/plain` and the 11-byte body `hello world`, and keep
//! connections alive without a request cap. Each repeat starts a fresh
//! server for serve-net, then http-net, then serve-net again, so the two
//! serve-net runs give the A/A spread beside the A/B difference.
//!
//! ```text
//! taskset -c 16-31 cargo run --release -- blocking 0-7 8
//! ```

use std::net::SocketAddr;
use std::time::Duration;

use crate::{BODY, cpu_ticks, load, start_with};

const POOL: u16 = 64;
const REPEATS: usize = 3;
const RUN: Duration = Duration::from_secs(10);
const WARM: Duration = Duration::from_secs(2);
const ROWS: &[(&str, usize)] = &[
    ("P-12 keep-alive, 16 connections", 16),
    ("P-12 keep-alive, 64 connections", 64),
];
/// `(label, stack)`, in the order each repeat runs them.
const ORDER: &[(&str, &str)] = &[
    ("A", "serve-net-blocking"),
    ("B", "http-net-blocking"),
    ("A'", "serve-net-blocking"),
];

/// serve-net's blocking pool with every defence at its default, and its
/// connection cap set to http-net's: `max` connections served, the pool
/// grown by serve-net's own headroom so the busy refusal can still be
/// written past the cap.
pub fn serve_net(addr: SocketAddr, max: u16) {
    use serve_net::{KeepAlive, Limits, ListenerSpec, Server, Workers};
    let max = if max == 0 { POOL } else { max };
    let running = Server::builder()
        .listener(ListenerSpec::tcp("blocking", addr.to_string()))
        .workers(Workers::blocking(max))
        .limits(Limits::new().max_connections(u32::from(max)))
        // Every benchmark connection comes from 127.0.0.1, and net-io caps a
        // source at 16 connections on the blocking driver, a defence http-net
        // does not have: lifted to the connection cap so both serve the same
        // connections.
        .transport_limits(
            serve_net::net_io::Limits::builder()
                .max_per_source(u32::from(max), serve_net::net_io::PrefixPolicy::DEFAULT)
                .build()
                .expect("transport limits"),
        )
        .keep_alive(KeepAlive::new().max_requests(u32::MAX))
        .serve(serve_net::handler(|_req, reply| {
            reply
                .status(200)
                .header("content-type", "text/plain")
                .body_static(BODY);
        }))
        .expect("serve-net blocking server");
    running.wait();
}

/// http-net's blocking server, at most `max` connections at once.
pub fn http_net(addr: SocketAddr, max: u16) {
    use http_net::Response;
    use http_net::blocking::{Server, ServerConfig};
    let max = if max == 0 { POOL } else { max };
    Server::bind(addr)
        .expect("bind")
        .with_config(ServerConfig::new().with_max_connections(usize::from(max)))
        .serve(|_head, _body| {
            Response::new(200)
                .header("content-type", "text/plain")
                .body(BODY)
        })
        .expect("http-net blocking server");
}

/// Every row: each repeat runs A, B, A' on fresh servers.
pub fn run(cpus: Option<&str>, load_threads: usize) {
    println!(
        "server CPUs: {}; pool {POOL}; load threads: {load_threads}; {REPEATS} repeats of {} s after {} s warm-up, each on a fresh server; median (min to max)\n",
        cpus.unwrap_or("unpinned"),
        RUN.as_secs(),
        WARM.as_secs()
    );
    println!("| Row | Run | Requests/s | Requests per server CPU-second | Errors |");
    println!("|---|---|---|---|---|");
    let mut port = 9_600;
    let mut summary = Vec::new();
    for &(row, conns) in ROWS {
        let mut rates = vec![Vec::new(); ORDER.len()];
        let mut per_cpu = vec![Vec::new(); ORDER.len()];
        let mut errors = vec![0u64; ORDER.len()];
        for _ in 0..REPEATS {
            for (i, &(_, stack)) in ORDER.iter().enumerate() {
                port += 1;
                let mut child = start_with(stack, port, cpus, &POOL.to_string());
                let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
                let _ = load(addr, conns, 1, load_threads, WARM);
                let before = cpu_ticks(child.id());
                let m = load(addr, conns, 1, load_threads, RUN);
                if let (Some(a), Some(b)) = (before, cpu_ticks(child.id())) {
                    let secs = b.saturating_sub(a) as f64 / 100.0;
                    if secs > 0.0 {
                        per_cpu[i].push(m.done as f64 / secs);
                    }
                }
                rates[i].push(m.rate());
                errors[i] += m.errors;
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        for (i, &(label, stack)) in ORDER.iter().enumerate() {
            println!(
                "| {row} | {label} {stack} | {} | {} | {} |",
                show(&rates[i]),
                show(&per_cpu[i]),
                errors[i]
            );
        }
        summary.push((row, ab(&rates), ab(&per_cpu)));
    }
    println!(
        "\n| Row | Requests/s: B against A and A' | A/A spread | Per CPU-second: B against A and A' | A/A spread |"
    );
    println!("|---|---|---|---|---|");
    for (row, (rate_ab, rate_aa), (cpu_ab, cpu_aa)) in summary {
        println!("| {row} | {rate_ab:+.1}% | {rate_aa:.1}% | {cpu_ab:+.1}% | {cpu_aa:.1}% |");
    }
}

fn show(v: &[f64]) -> String {
    if v.is_empty() {
        return "n/a".into();
    }
    let mut v = v.to_vec();
    v.sort_by(f64::total_cmp);
    format!(
        "{:.0} ({:.0} to {:.0})",
        v[v.len() / 2],
        v[0],
        v[v.len() - 1]
    )
}

fn median(v: &[f64]) -> f64 {
    let mut v = v.to_vec();
    v.sort_by(f64::total_cmp);
    v.get(v.len() / 2).copied().unwrap_or(f64::NAN)
}

/// B's median against the median of every A and A' run, in percent, and the
/// A/A spread: the largest gap between a repeat's A and A' over their mean.
fn ab(runs: &[Vec<f64>]) -> (f64, f64) {
    let a: Vec<f64> = runs[0].iter().chain(&runs[2]).copied().collect();
    let b = median(&runs[1]);
    let base = median(&a);
    let spread = runs[0]
        .iter()
        .zip(&runs[2])
        .map(|(x, y)| (x - y).abs() / ((x + y) / 2.0) * 100.0)
        .fold(0.0, f64::max);
    ((b / base - 1.0) * 100.0, spread)
}
