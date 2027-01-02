//! A small cleartext HTTP/2 client for the tests: frames over plain TCP,
//! HPACK, and the flow-control windows given back as it reads, or held back
//! when a test plays a slow reader.

#![allow(dead_code)]

use std::collections::HashMap;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use h2_net::ErrorCode;
use h2_net::frame::{self, Decoded, Frame, SettingId, StreamId};
use h2_net::hpack::{Decoder, Encoder, HeaderField, HeaderList};

/// One stream's answer, as the client saw it.
#[derive(Debug, Default)]
pub struct Answer {
    pub status: Option<u16>,
    pub fields: Vec<(String, String)>,
    /// The body, when the client keeps bodies.
    pub body: Vec<u8>,
    /// Body bytes received.
    pub received: u64,
    pub ended: bool,
    pub reset: Option<ErrorCode>,
}

impl Answer {
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }
}

pub struct H2c {
    sock: TcpStream,
    buf: Vec<u8>,
    chunk: Vec<u8>,
    enc: Encoder,
    dec: Decoder,
    pub answers: HashMap<u32, Answer>,
    /// Keep body bytes (off for the large transfers).
    pub keep_bodies: bool,
    /// Give window back as DATA arrives, once `grant_at` bytes are owed on
    /// a stream (or twice that on the connection), as real clients
    /// batch it; off, the bytes are owed until [`give_back`](Self::give_back).
    pub grant: bool,
    pub grant_at: u32,
    owed: HashMap<u32, u32>,
    owed_conn: u32,
    pub goaway: Option<ErrorCode>,
    pub closed: bool,
    /// The server's settings, in the order sent.
    pub settings: Vec<(SettingId, u32)>,
    /// Window the server granted, by stream (0: the connection).
    pub granted: HashMap<u32, u64>,
}

impl H2c {
    /// Connects and sends the preface with `settings`.
    pub fn connect(addr: SocketAddr, settings: &[(SettingId, u32)]) -> H2c {
        let sock = TcpStream::connect(addr).unwrap();
        sock.set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        sock.set_nodelay(true).unwrap();
        let mut c = H2c {
            sock,
            buf: Vec::new(),
            chunk: vec![0; 256 * 1024],
            enc: Encoder::new(4096),
            dec: Decoder::new(4096),
            answers: HashMap::new(),
            keep_bodies: true,
            grant: true,
            grant_at: 16 * 1024,
            owed: HashMap::new(),
            owed_conn: 0,
            goaway: None,
            closed: false,
            settings: Vec::new(),
            granted: HashMap::new(),
        };
        let mut hello = frame::PREFACE.to_vec();
        frame::settings_frame(settings, 16_384, &mut hello).unwrap();
        c.send(&hello);
        c
    }

    pub fn send(&mut self, bytes: &[u8]) {
        if self.sock.write_all(bytes).is_err() {
            self.closed = true;
        }
    }

    fn frame(&mut self, f: &Frame<'_>) {
        let mut wire = Vec::new();
        frame::encode(f, 1 << 24, &mut wire).unwrap();
        self.send(&wire);
    }

    /// A request without a body.
    pub fn request(&mut self, stream: u32, method: &str, path: &str) {
        self.head(stream, method, path, true);
    }

    /// A request without a body and with a `priority` field (RFC 9218).
    pub fn request_priority(&mut self, stream: u32, path: &str, priority: &str) {
        self.head_with(stream, "GET", path, true, &[("priority", priority)]);
    }

    /// A `PRIORITY_UPDATE` for `stream` (RFC 9218 section 7).
    pub fn priority_update(&mut self, stream: u32, priority: &str) {
        self.frame(&Frame::PriorityUpdate {
            prioritized: StreamId::new(stream).unwrap(),
            field: priority.as_bytes(),
        });
    }

    /// A request whose body follows in [`data`](Self::data).
    pub fn open(&mut self, stream: u32, method: &str, path: &str) {
        self.head(stream, method, path, false);
    }

    /// A piece of a request body; `end` ends the stream.
    pub fn data(&mut self, stream: u32, bytes: &[u8], end: bool) {
        self.frame(&Frame::Data {
            stream: StreamId::new(stream).unwrap(),
            end_stream: end,
            data: bytes,
            padding: None,
        });
    }

    /// An extended `CONNECT` (RFC 8441) for `protocol` at `path`, with
    /// `extra` fields; the stream stays open for the tunnel.
    pub fn extended_connect(
        &mut self,
        stream: u32,
        protocol: &str,
        path: &str,
        extra: &[(&str, &str)],
    ) {
        let mut fields = vec![
            (":method", "CONNECT"),
            (":protocol", protocol),
            (":scheme", "http"),
            (":authority", "example.test"),
            (":path", path),
            ("x-forwarded-for", "203.0.113.9"),
        ];
        fields.extend_from_slice(extra);
        self.fields(stream, &fields, false);
    }

    /// A header block of exactly `fields`.
    pub fn fields(&mut self, stream: u32, fields: &[(&str, &str)], end_stream: bool) {
        let list: Vec<HeaderField<'_>> = fields
            .iter()
            .map(|(n, v)| HeaderField::new(n.as_bytes(), v.as_bytes()))
            .collect();
        let mut block = Vec::new();
        self.enc.encode(list, &mut block);
        self.frame(&Frame::Headers {
            stream: StreamId::new(stream).unwrap(),
            end_stream,
            end_headers: true,
            priority: None,
            fragment: &block,
            padding: None,
        });
    }

    fn head(&mut self, stream: u32, method: &str, path: &str, end_stream: bool) {
        self.head_with(stream, method, path, end_stream, &[]);
    }

    fn head_with(
        &mut self,
        stream: u32,
        method: &str,
        path: &str,
        end_stream: bool,
        extra: &[(&str, &str)],
    ) {
        let mut fields = vec![
            HeaderField::new(b":method", method.as_bytes()),
            HeaderField::new(b":scheme", b"http"),
            HeaderField::new(b":authority", b"example.test"),
            HeaderField::new(b":path", path.as_bytes()),
            // The listener is behind a trusted proxy, which names the client.
            HeaderField::new(b"x-forwarded-for", b"203.0.113.9"),
        ];
        for (n, v) in extra {
            fields.push(HeaderField::new(n.as_bytes(), v.as_bytes()));
        }
        let mut block = Vec::new();
        self.enc.encode(fields, &mut block);
        self.frame(&Frame::Headers {
            stream: StreamId::new(stream).unwrap(),
            end_stream,
            end_headers: true,
            priority: None,
            fragment: &block,
            padding: None,
        });
    }

    pub fn reset(&mut self, stream: u32, code: ErrorCode) {
        self.frame(&Frame::RstStream {
            stream: StreamId::new(stream).unwrap(),
            code,
        });
    }

    /// Opens a window: `stream` 0 is the connection's.
    pub fn window(&mut self, stream: u32, increment: u32) {
        if increment == 0 {
            return;
        }
        self.frame(&Frame::WindowUpdate {
            stream: StreamId::new(stream).unwrap_or(StreamId::masked(0)),
            increment,
        });
    }

    /// Gives back every byte read so far.
    pub fn give_back(&mut self) {
        let owed: Vec<(u32, u32)> = self.owed.drain().collect();
        for (stream, n) in owed {
            if !self.finished(stream) {
                self.window(stream, n);
            }
        }
        let n = core::mem::take(&mut self.owed_conn);
        self.window(0, n);
    }

    /// One read and the frames it completes; false once the connection is
    /// gone. A read that times out is not an error.
    pub fn pump(&mut self) -> bool {
        if self.closed {
            return false;
        }
        match self.sock.read(&mut self.chunk) {
            Ok(0) => {
                self.closed = true;
                return false;
            }
            Ok(n) => self.buf.extend_from_slice(&self.chunk[..n]),
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                return true;
            }
            Err(_) => {
                self.closed = true;
                return false;
            }
        }
        self.read_frames();
        true
    }

    fn read_frames(&mut self) {
        let buf = core::mem::take(&mut self.buf);
        let mut at = 0;
        let mut replies = Vec::new();
        while let Ok(Decoded::Frame { frame, len }) = frame::decode(&buf[at..], 1 << 24) {
            match frame {
                Frame::Settings(s) if !s.is_ack() => {
                    self.settings.extend(s.iter());
                    frame::encode(
                        &Frame::Settings(frame::Settings::ack()),
                        16_384,
                        &mut replies,
                    )
                    .unwrap();
                }
                Frame::Ping {
                    ack: false,
                    payload,
                } => {
                    frame::encode(&Frame::Ping { ack: true, payload }, 16_384, &mut replies)
                        .unwrap();
                }
                Frame::Headers {
                    stream,
                    end_stream,
                    fragment,
                    ..
                } => {
                    let mut list = HeaderList::new(1 << 20);
                    self.dec.decode(fragment, &mut list).unwrap();
                    let a = self.answers.entry(stream.value()).or_default();
                    for f in list.iter() {
                        let n = String::from_utf8_lossy(f.name).into_owned();
                        let v = String::from_utf8_lossy(f.value).into_owned();
                        if n == ":status" {
                            a.status = v.parse().ok();
                        } else {
                            a.fields.push((n, v));
                        }
                    }
                    a.ended |= end_stream;
                }
                Frame::Data {
                    stream,
                    end_stream,
                    data,
                    ..
                } => {
                    let id = stream.value();
                    let n = data.len() as u32;
                    let a = self.answers.entry(id).or_default();
                    a.received += u64::from(n);
                    if self.keep_bodies {
                        a.body.extend_from_slice(data);
                    }
                    a.ended |= end_stream;
                    if n > 0 {
                        let owed = self.owed.entry(id).or_default();
                        *owed += n;
                        self.owed_conn += n;
                        if end_stream {
                            *owed = 0;
                        }
                        if self.grant && *owed >= self.grant_at {
                            frame::encode(
                                &Frame::WindowUpdate {
                                    stream,
                                    increment: core::mem::take(owed),
                                },
                                16_384,
                                &mut replies,
                            )
                            .unwrap();
                        }
                        if self.grant && self.owed_conn >= 2 * self.grant_at {
                            frame::encode(
                                &Frame::WindowUpdate {
                                    stream: StreamId::masked(0),
                                    increment: core::mem::take(&mut self.owed_conn),
                                },
                                16_384,
                                &mut replies,
                            )
                            .unwrap();
                        }
                    }
                }
                Frame::RstStream { stream, code } => {
                    self.answers.entry(stream.value()).or_default().reset = Some(code);
                }
                Frame::GoAway { code, .. } => self.goaway = Some(code),
                Frame::WindowUpdate { stream, increment } => {
                    *self.granted.entry(stream.value()).or_default() += u64::from(increment);
                }
                _ => {}
            }
            at += len;
        }
        self.buf = buf;
        self.buf.drain(..at);
        if !replies.is_empty() {
            self.send(&replies);
        }
    }

    /// Reads until `done` holds, the connection ends, or `within` passes.
    pub fn until_within(&mut self, within: Duration, done: impl Fn(&H2c) -> bool) -> bool {
        let deadline = Instant::now() + within;
        loop {
            if done(self) {
                return true;
            }
            if !self.pump() || Instant::now() >= deadline {
                return done(self);
            }
        }
    }

    pub fn until(&mut self, done: impl Fn(&H2c) -> bool) -> bool {
        self.until_within(Duration::from_secs(20), done)
    }

    pub fn finished(&self, stream: u32) -> bool {
        self.answers
            .get(&stream)
            .is_some_and(|a| a.ended || a.reset.is_some())
    }
}
