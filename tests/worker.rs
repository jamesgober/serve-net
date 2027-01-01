//! `Envelope::worker` is the net-io worker that runs the connection: the id
//! a service passes on when it opens a connection on its own worker.

#![cfg(feature = "http1")]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};

use serve_net::{
    Envelope, HttpReply, HttpRequest, HttpService, ListenerSpec, Outcome, Server, Workers,
};

/// Answers with the worker its envelope names and the thread it runs on.
struct Where(Arc<Mutex<Vec<(u16, String)>>>);

impl HttpService for Where {
    fn call(&self, _req: &HttpRequest<'_>, env: &Envelope, reply: &mut HttpReply) -> Outcome {
        let thread = std::thread::current().name().unwrap_or("").to_owned();
        self.0.lock().unwrap().push((env.worker().get(), thread));
        reply.text(200, "ok");
        Outcome::Done
    }
}

fn each_worker(workers: Workers) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let running = Server::builder()
        .listener(ListenerSpec::tcp("web", "127.0.0.1:0"))
        .workers(workers)
        .serve(Where(Arc::clone(&seen)))
        .unwrap();
    let addr = running.local_addr().unwrap();
    // Several connections at once, so more than one worker takes them.
    let mut open: Vec<TcpStream> = (0..16).map(|_| TcpStream::connect(addr).unwrap()).collect();
    for s in &mut open {
        s.write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .unwrap();
    }
    for s in &mut open {
        let mut got = String::new();
        s.read_to_string(&mut got).unwrap();
        assert!(got.starts_with("HTTP/1.1 200"), "{got}");
    }
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 16);
    for (worker, thread) in seen.iter() {
        assert_eq!(*thread, format!("net-io-worker-{worker}"));
    }
}

#[test]
fn test_the_envelope_names_the_worker_it_runs_on_reactor() {
    each_worker(Workers::reactor(4));
}

#[test]
fn test_the_envelope_names_the_worker_it_runs_on_blocking() {
    // A soft cap of 24 admits all 16 at once.
    each_worker(Workers::blocking(32));
}
