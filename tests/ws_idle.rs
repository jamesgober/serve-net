//! WebSocket memory: what an open, quiet WebSocket keeps on the server, and
//! what one message costs next to one keep-alive request (D-079).
//!
//! The client side holds only its socket: the handshake and the frames are
//! written by hand, so the process heap the counter sees is the server's.

#![cfg(feature = "ws")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serve_net::{
    Envelope, HeadAction, HttpHead, HttpReply, HttpRequest, HttpService, KeepAlive, Limits,
    ListenerSpec, Outcome, Server, WebSocketConn, WebSocketService, WebSocketTarget, Workers,
    WsMessage,
};

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);

// SAFETY: forwards to the system allocator; the counter does not allocate.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size(), Ordering::Relaxed);
        // SAFETY: the caller's layout is passed on unchanged.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: `ptr` came from `alloc` above with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// `LIVE` counts the whole process: the tests here run one at a time.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

fn alone() -> std::sync::MutexGuard<'static, ()> {
    ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Echoes every message.
struct Echo;

impl WebSocketService for Echo {
    fn message(&self, _env: &Envelope, message: WsMessage<'_>, conn: &mut WebSocketConn<'_>) {
        match message {
            WsMessage::Text(t) => conn.send_text(t).unwrap(),
            WsMessage::Binary(b) => conn.send_binary(b).unwrap(),
            _ => {}
        }
    }
}

struct App(Arc<dyn WebSocketService>);

impl HttpService for App {
    fn head(&self, head: &HttpHead<'_>, _env: &mut Envelope) -> HeadAction {
        if head.path() == "/ws" {
            HeadAction::Upgrade(WebSocketTarget::shared(Arc::clone(&self.0)).into())
        } else {
            HeadAction::Proceed
        }
    }

    fn call(&self, _req: &HttpRequest<'_>, _env: &Envelope, reply: &mut HttpReply) -> Outcome {
        reply.text(200, "ok");
        Outcome::Done
    }
}

/// A server for `count` sockets, all from 127.0.0.1: the per-source cap
/// (256 by default) and the connection cap are lifted to fit.
fn start(count: usize) -> (serve_net::Running, SocketAddr) {
    let room = u32::try_from(count).unwrap() + 64;
    let server = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        // Two workers: their buffer pools fill in the warm-up, so what the
        // measurement sees is what sockets keep, not pools still filling.
        .workers(Workers::reactor(2))
        .limits(Limits::new().max_connections(room))
        // The timing loop sends 60,000 requests on one connection.
        .keep_alive(KeepAlive::new().max_requests(1_000_000))
        .transport_limits(
            net_io::Limits::builder()
                .max_per_source(room, net_io::PrefixPolicy::DEFAULT)
                .build()
                .unwrap(),
        )
        .serve(App(Arc::new(Echo)))
        .unwrap();
    let addr = server.local_addr().unwrap();
    (server, addr)
}

/// Reads until `want` bytes arrived; returns them in `buf`.
fn read_exact_into(s: &mut TcpStream, buf: &mut [u8]) {
    s.read_exact(buf).unwrap();
}

/// Opens a WebSocket by hand: the request, then the 101 head read byte by
/// byte so nothing after it is taken.
fn open(addr: SocketAddr) -> TcpStream {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
    s.set_nodelay(true).unwrap();
    s.write_all(
        b"GET /ws HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
          Sec-WebSocket-Key: c2VydmUtbmV0LW5vbmNlIQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
    )
    .unwrap();
    let mut head = [0u8; 512];
    let mut n = 0;
    while !head[..n].ends_with(b"\r\n\r\n") {
        assert!(n < head.len(), "a 101 head past 512 bytes");
        read_exact_into(&mut s, &mut head[n..=n]);
        n += 1;
    }
    assert!(
        head.starts_with(b"HTTP/1.1 101"),
        "{}",
        String::from_utf8_lossy(&head[..n])
    );
    s
}

/// One masked text frame of at most 125 bytes, written by hand.
fn text_frame(payload: &[u8], out: &mut [u8; 131]) -> usize {
    assert!(payload.len() <= 125);
    let mask = [0x37, 0xfa, 0x21, 0x3d];
    out[0] = 0x81;
    out[1] = 0x80 | payload.len() as u8;
    out[2..6].copy_from_slice(&mask);
    for (i, b) in payload.iter().enumerate() {
        out[6 + i] = b ^ mask[i % 4];
    }
    6 + payload.len()
}

/// Sends `payload` as text and reads the echo, an unmasked frame.
fn echo(s: &mut TcpStream, payload: &[u8]) {
    let mut frame = [0u8; 131];
    let n = text_frame(payload, &mut frame);
    s.write_all(&frame[..n]).unwrap();
    let mut back = [0u8; 127];
    read_exact_into(s, &mut back[..2 + payload.len()]);
    assert_eq!(back[0], 0x81);
    assert_eq!(usize::from(back[1]), payload.len());
    assert_eq!(&back[2..2 + payload.len()], payload);
}

/// The live heap once it stops moving.
fn settle(server: &serve_net::Running, open: u64) -> usize {
    let mut last = LIVE.load(Ordering::Relaxed);
    for _ in 0..50 {
        std::thread::sleep(Duration::from_millis(100));
        let now = LIVE.load(Ordering::Relaxed);
        if now == last && server.stats().transport.open == open {
            break;
        }
        last = now;
    }
    LIVE.load(Ordering::Relaxed)
}

/// An open WebSocket that sent and received one message and then stayed
/// quiet past the idle trim keeps at most this much heap on the server,
/// besides kernel buffers: the connection's state, the session, and
/// ws-net's connection with its buffers given back (D-145). Measured at
/// about 3.9 KB on Windows; 8 KB before the trim.
const MAX_BYTES_PER_IDLE_WS: usize = 5 * 1024;

#[test]
fn test_idle_websockets_stay_bounded() {
    let _alone = alone();
    // 400 sockets is 800 descriptors with the clients, under the common soft
    // limit of 1,024. `SERVE_NET_WS_IDLE` sets another count.
    let count: usize = std::env::var("SERVE_NET_WS_IDLE").map_or(400, |n| n.parse().unwrap());
    let (server, addr) = start(count);
    // Warm the pools and the per-worker caches with sockets that close again.
    for _ in 0..64 {
        let mut s = open(addr);
        echo(&mut s, b"warm");
    }
    let before = settle(&server, 0);
    let mut held = Vec::with_capacity(count);
    for _ in 0..count {
        let mut s = open(addr);
        echo(&mut s, b"one message, then quiet");
        held.push(s);
    }
    // The client's own Vec of sockets is the one client allocation counted.
    let client = held.capacity() * std::mem::size_of::<TcpStream>();
    let each = |live: usize| live.saturating_sub(before).saturating_sub(client) / count;
    let fresh = each(settle(&server, count as u64));
    // A quiet second later the idle trim has given the buffers back.
    std::thread::sleep(Duration::from_millis(1500));
    let quiet = each(settle(&server, count as u64));
    eprintln!(
        "{count} WebSockets: {fresh} bytes each just after a message, {quiet} bytes each when quiet"
    );
    assert!(
        quiet <= MAX_BYTES_PER_IDLE_WS,
        "{quiet} bytes per idle WebSocket, over {MAX_BYTES_PER_IDLE_WS}"
    );
    // A trimmed socket still works: its buffers come back with the next message.
    for s in held.iter_mut().take(16) {
        echo(s, b"after the trim");
    }
    drop(held);
    let _ = server.drain(Duration::from_secs(5));
}

/// One echoed message against one keep-alive request, each a round trip over
/// loopback on one connection. Most of either is the two system calls and
/// the wake-up; the difference is what serve-net does for each.
#[test]
#[ignore = "a timing loop; run by hand with --release and --nocapture"]
fn test_message_cost_next_to_a_request() {
    let _alone = alone();
    let (server, addr) = start(2);
    let rounds = 20_000u32;
    let mut ws = open(addr);
    let mut http = TcpStream::connect(addr).unwrap();
    http.set_nodelay(true).unwrap();
    let get = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n";
    let mut reply = Vec::new();
    // One reply, to learn its length.
    http.write_all(get).unwrap();
    let mut buf = [0u8; 512];
    let n = http.read(&mut buf).unwrap();
    reply.extend_from_slice(&buf[..n]);
    let reply_len = reply.len();
    for _ in 0..3 {
        let start = Instant::now();
        for _ in 0..rounds {
            echo(&mut ws, b"a short chat message");
        }
        let message = start.elapsed().as_secs_f64() * 1e9 / f64::from(rounds);
        let start = Instant::now();
        for _ in 0..rounds {
            http.write_all(get).unwrap();
            read_exact_into(&mut http, &mut buf[..reply_len]);
        }
        let request = start.elapsed().as_secs_f64() * 1e9 / f64::from(rounds);
        eprintln!("round trip: message {message:.0} ns, keep-alive request {request:.0} ns");
    }
    drop((ws, http));
    let _ = server.drain(Duration::from_secs(5));
}
