//! Integration tests for [`Serve`] against a real socket.
//!
//! Each test accepts one loopback connection and hands it to a `Serve`. The
//! client end is a non-blocking `TcpStream` on the same thread, written to and
//! polled between steps of the connection and the I/O loop, so a test decides
//! exactly when each side gets to move.

#![feature(allocator_api)]

use std::{
    alloc::Global,
    io::{self, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    time::{Duration, Instant},
};

use betelgeuse::{AcceptCompletion, IO, IOLoop, IOLoopHandle, io_loop};
use betelgeuse_http::{Request, Response, Serve};

const DEADLINE: Duration = Duration::from_secs(10);

/// One accepted connection: the server end as a `Serve`, the client end as a
/// plain stream.
struct Pair {
    io_loop: IOLoopHandle<Global>,
    // Boxed so the completion slots stay put when the pair is moved.
    serve: Box<Serve<Global>>,
    client: TcpStream,
    /// Bytes the client has read but no test has consumed yet.
    received: Vec<u8>,
}

fn pair() -> Pair {
    pair_with(|serve| serve)
}

fn pair_with(configure: impl FnOnce(Serve<Global>) -> Serve<Global>) -> Pair {
    let io_loop = io_loop(Global).expect("io_loop construction failed");
    let io = io_loop.io();

    let (listener, addr) = loop {
        let addr = free_addr();
        let listener = io.socket().expect("socket");
        match listener.bind(addr) {
            Ok(()) => break (listener, addr),
            // Another test took the port between the probe and the bind.
            Err(err) if err.kind() == io::ErrorKind::AddrInUse => continue,
            Err(err) => panic!("bind failed: {err}"),
        }
    };
    let mut accept = AcceptCompletion::new();
    listener.accept(&mut accept).expect("accept");

    let client = TcpStream::connect(addr).expect("connect");
    client.set_nonblocking(true).expect("nonblocking");
    client.set_nodelay(true).expect("nodelay");

    let deadline = Instant::now() + DEADLINE;
    let socket = loop {
        io_loop.step().expect("io loop step");
        if let Some(result) = accept.take_result() {
            break result.expect("accept failed");
        }
        assert!(Instant::now() < deadline, "accept did not complete in time");
    };
    listener.close();

    Pair {
        io_loop,
        serve: Box::new(configure(Serve::new(Global, socket))),
        client,
        received: Vec::new(),
    }
}

/// Asks the kernel for a port nobody is using right now.
fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("probe for a free port")
}

impl Pair {
    /// Writes `bytes` from the client.
    fn send(&mut self, bytes: &[u8]) {
        let deadline = Instant::now() + DEADLINE;
        let mut rest = bytes;
        while !rest.is_empty() {
            match self.client.write(rest) {
                Ok(n) => rest = &rest[n..],
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    assert!(self.tick().is_none(), "request arrived mid-send");
                }
                Err(err) => panic!("client write failed: {err}"),
            }
            assert!(Instant::now() < deadline, "client could not send in time");
        }
    }

    /// Steps the connection and the I/O loop once, and collects whatever the
    /// client can read. Returns false once the server has closed the
    /// connection and the client has read everything it sent.
    fn tick(&mut self) -> Option<Request<Global>> {
        let request = self.serve.step().expect("serve step");
        self.io_loop.step().expect("io loop step");
        self.read_available();
        request
    }

    /// Reads what has arrived at the client. Returns true at end of stream.
    fn read_available(&mut self) -> bool {
        let mut chunk = [0_u8; 16 * 1024];
        loop {
            match self.client.read(&mut chunk) {
                Ok(0) => return true,
                Ok(n) => self.received.extend_from_slice(&chunk[..n]),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => return false,
                // The server closing with input still unread resets the
                // connection; for these tests that is an ordinary close.
                Err(err) if err.kind() == io::ErrorKind::ConnectionReset => return true,
                Err(err) => panic!("client read failed: {err}"),
            }
        }
    }

    /// Runs until the connection hands out a request.
    fn request(&mut self) -> Request<Global> {
        let deadline = Instant::now() + DEADLINE;
        loop {
            if let Some(request) = self.tick() {
                return request;
            }
            assert!(Instant::now() < deadline, "no request arrived in time");
        }
    }

    /// Runs until `done` holds, with no request expected in the meantime.
    fn run_until(&mut self, mut done: impl FnMut(&mut Pair) -> bool) {
        let deadline = Instant::now() + DEADLINE;
        while !done(self) {
            assert!(self.tick().is_none(), "unexpected request");
            assert!(Instant::now() < deadline, "condition not reached in time");
        }
    }

    /// Runs until the client has a whole response, and returns it.
    fn reply(&mut self) -> Reply {
        self.reply_to(false)
    }

    /// Like [`reply`](Self::reply), for a response to `HEAD`, whose
    /// `Content-Length` describes a body that is not sent.
    fn reply_to(&mut self, head_request: bool) -> Reply {
        let mut reply = None;
        self.run_until(|pair| {
            reply = Reply::take(&mut pair.received, head_request);
            reply.is_some()
        });
        reply.expect("run_until waits for a reply")
    }

    /// Runs until the server has closed the connection, and returns whatever
    /// the client received that no test had consumed.
    fn until_closed(&mut self) -> Vec<u8> {
        self.run_until(|pair| pair.serve.is_done() && pair.read_available());
        std::mem::take(&mut self.received)
    }
}

struct Reply {
    status: u16,
    head: String,
    body: Vec<u8>,
}

impl Reply {
    /// Removes one complete response from the front of `raw`, if there is one.
    fn take(raw: &mut Vec<u8>, head_request: bool) -> Option<Reply> {
        let end = raw.windows(4).position(|window| window == b"\r\n\r\n")?;
        let head = String::from_utf8(raw[..end].to_vec()).expect("head is UTF-8");
        let status = head
            .split(' ')
            .nth(1)
            .and_then(|code| code.parse().ok())
            .expect("status code");
        let mut reply = Reply {
            status,
            head,
            body: Vec::new(),
        };

        let length = match reply.header("content-length") {
            Some(value) if !head_request => value.parse().expect("content-length"),
            _ => 0,
        };
        let total = end + 4 + length;
        if raw.len() < total {
            return None;
        }
        reply.body = raw[end + 4..total].to_vec();
        raw.drain(..total);
        Some(reply)
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.head.lines().skip(1).find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name).then(|| value.trim())
        })
    }
}

/// Copies test bytes into an explicitly allocated body.
fn body(bytes: &[u8]) -> Vec<u8, Global> {
    let mut body = Vec::new_in(Global);
    body.extend_from_slice(bytes);
    body
}

fn ok(content: &[u8]) -> Response<Global> {
    Response::with_status(Global, 200).with_body(body(content))
}

#[test]
fn hands_out_a_request_and_sends_the_response() {
    let mut pair = pair();
    pair.send(b"GET /index.html?q=1 HTTP/1.1\r\nHost: example\r\nAccept: */*\r\n\r\n");

    let request = pair.request();
    assert_eq!(request.method(), "GET");
    assert_eq!(request.target(), "/index.html?q=1");
    assert_eq!(request.header("host"), Some("example"));
    assert_eq!(request.header("ACCEPT"), Some("*/*"));
    assert!(request.body().is_empty());

    let response = ok(b"hello").with_header("Content-Type", "text/plain");
    pair.serve.respond(&response).expect("respond");

    let reply = pair.reply();
    assert_eq!(
        reply.head,
        "HTTP/1.1 200 OK\r\n\
         Content-Type: text/plain\r\n\
         Content-Length: 5\r\n\
         Connection: keep-alive"
    );
    assert_eq!(reply.body, b"hello");
    assert!(!pair.serve.is_done());
}

#[test]
fn a_request_may_arrive_a_byte_at_a_time() {
    let mut pair = pair();
    for byte in b"GET / HTTP/1.1\r\nHost: h\r\n\r\n" {
        assert!(pair.tick().is_none());
        pair.send(&[*byte]);
    }
    assert_eq!(pair.request().target(), "/");
}

#[test]
fn reads_a_body_announced_by_content_length() {
    let mut pair = pair();
    pair.send(b"POST /items HTTP/1.1\r\nHost: h\r\nContent-Length: 11\r\n\r\nhello");
    // The head is complete, the body is not.
    pair.run_until(|_| true);
    for _ in 0..50 {
        assert!(pair.tick().is_none());
    }
    pair.send(b" world");

    let request = pair.request();
    assert_eq!(request.method(), "POST");
    assert_eq!(request.body(), b"hello world");
}

#[test]
fn reads_a_chunked_body() {
    let mut pair = pair();
    pair.send(
        b"POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n\
          5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n",
    );
    assert_eq!(pair.request().body(), b"hello world");
}

#[test]
fn keeps_the_connection_open_between_requests() {
    let mut pair = pair();
    for content in [&b"one"[..], b"two", b"three"] {
        pair.send(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n");
        pair.request();
        pair.serve.respond(&ok(content)).expect("respond");
        assert_eq!(pair.reply().body, content);
    }
    assert!(!pair.serve.is_done());
}

#[test]
fn serves_pipelined_requests_in_order() {
    let mut pair = pair();
    // A request with a body, so that the next one starts mid-buffer.
    pair.send(
        b"POST /a HTTP/1.1\r\nHost: h\r\nContent-Length: 3\r\n\r\nabc\
          GET /b HTTP/1.1\r\nHost: h\r\n\r\n\
          GET /c HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n",
    );

    for target in ["/a", "/b", "/c"] {
        let request = pair.request();
        assert_eq!(request.target(), target);
        pair.serve.respond(&ok(target.as_bytes())).expect("respond");
    }

    let raw = pair.until_closed();
    let mut raw = raw;
    for (target, connection) in [("/a", "keep-alive"), ("/b", "keep-alive"), ("/c", "close")] {
        let reply = Reply::take(&mut raw, false).expect("a complete response");
        assert_eq!(reply.body, target.as_bytes());
        assert_eq!(reply.header("connection"), Some(connection));
    }
    assert!(raw.is_empty());
}

#[test]
fn closes_when_the_client_asks() {
    let mut pair = pair();
    pair.send(b"GET / HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n");
    pair.request();
    pair.serve.respond(&ok(b"bye")).expect("respond");

    let mut raw = pair.until_closed();
    let reply = Reply::take(&mut raw, false).expect("a complete response");
    assert_eq!(reply.header("connection"), Some("close"));
    assert_eq!(reply.body, b"bye");
    assert!(raw.is_empty());
}

#[test]
fn http_1_0_closes_unless_asked_to_stay() {
    let mut pair = pair();
    pair.send(b"GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n");
    pair.request();
    pair.serve.respond(&ok(b"one")).expect("respond");
    assert_eq!(pair.reply().header("connection"), Some("keep-alive"));

    pair.send(b"GET / HTTP/1.0\r\n\r\n");
    pair.request();
    pair.serve.respond(&ok(b"two")).expect("respond");
    let mut raw = pair.until_closed();
    let reply = Reply::take(&mut raw, false).expect("a complete response");
    assert_eq!(reply.header("connection"), Some("close"));
}

#[test]
fn a_head_request_gets_the_head_alone() {
    let mut pair = pair();
    pair.send(b"HEAD /a HTTP/1.1\r\nHost: h\r\n\r\n");
    pair.request();
    pair.serve.respond(&ok(b"hello")).expect("respond");
    let reply = pair.reply_to(true);
    assert_eq!(reply.header("content-length"), Some("5"));

    // The same holds for a streamed response: no body is awaited.
    pair.send(b"HEAD /b HTTP/1.1\r\nHost: h\r\n\r\n");
    pair.request();
    pair.serve
        .respond_streaming(&Response::with_status(Global, 200), 1_000_000)
        .expect("respond");
    assert!(!pair.serve.awaits_body());
    let reply = pair.reply_to(true);
    assert_eq!(reply.header("content-length"), Some("1000000"));

    // Nothing but the two heads went out, and the connection is still usable.
    pair.send(b"GET /c HTTP/1.1\r\nHost: h\r\n\r\n");
    assert_eq!(pair.request().target(), "/c");
    assert!(pair.received.is_empty());
}

#[test]
fn a_no_content_response_has_no_length() {
    let mut pair = pair();
    pair.send(b"DELETE /item HTTP/1.1\r\nHost: h\r\n\r\n");
    pair.request();
    pair.serve
        .respond(&Response::with_status(Global, 204))
        .expect("respond");

    pair.run_until(|pair| pair.received.ends_with(b"\r\n\r\n"));
    assert_eq!(
        String::from_utf8(std::mem::take(&mut pair.received)).unwrap(),
        "HTTP/1.1 204 No Content\r\nConnection: keep-alive\r\n\r\n"
    );
}

#[test]
fn streams_a_body_one_piece_at_a_time() {
    let mut pair = pair();
    pair.send(b"GET /big HTTP/1.1\r\nHost: h\r\n\r\n");
    pair.request();

    // Large enough that the socket cannot take it in one go.
    let content: Vec<u8> = (0..4_000_003_u32).map(|i| (i % 251) as u8).collect();
    let response = Response::with_status(Global, 200).with_header("Content-Type", "x/y");
    pair.serve
        .respond_streaming(&response, content.len() as u64)
        .expect("respond");

    let mut pieces = content.chunks(64 * 1024);
    let mut waits = 0;
    let deadline = Instant::now() + DEADLINE;
    loop {
        if pair.serve.awaits_body() {
            match pieces.next() {
                Some(piece) => pair.serve.send_body(piece),
                None => panic!("body awaited past its announced length"),
            }
        } else {
            waits += 1;
        }
        if let Some(reply) = Reply::take(&mut pair.received, false) {
            assert_eq!(reply.header("content-length"), Some("4000003"));
            assert!(reply.body == content, "body differs from what was sent");
            break;
        }
        assert!(pair.tick().is_none());
        assert!(Instant::now() < deadline, "response did not finish in time");
    }
    assert!(pieces.next().is_none());
    assert!(waits > 0, "the connection never made the caller wait");

    // The connection is back to reading requests.
    pair.send(b"GET /next HTTP/1.1\r\nHost: h\r\n\r\n");
    assert_eq!(pair.request().target(), "/next");
}

#[test]
fn an_empty_streamed_body_awaits_nothing() {
    let mut pair = pair();
    pair.send(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n");
    pair.request();
    pair.serve
        .respond_streaming(&Response::with_status(Global, 200), 0)
        .expect("respond");
    assert!(!pair.serve.awaits_body());

    let reply = pair.reply();
    assert_eq!(reply.header("content-length"), Some("0"));
    assert!(reply.body.is_empty());
}

#[test]
fn abort_ends_a_response_short_of_its_length() {
    let mut pair = pair();
    pair.send(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n");
    pair.request();
    pair.serve
        .respond_streaming(&Response::with_status(Global, 200), 10)
        .expect("respond");
    pair.serve.send_body(b"only");
    pair.run_until(|pair| pair.serve.awaits_body());

    pair.serve.abort();
    assert!(pair.serve.is_done());
    let raw = pair.until_closed();
    assert!(raw.ends_with(b"\r\n\r\nonly"));
}

#[test]
fn tells_a_waiting_client_to_send_its_body() {
    let mut pair = pair();
    pair.send(
        b"PUT /upload HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n",
    );
    pair.run_until(|pair| !pair.received.is_empty());
    assert_eq!(pair.received, b"HTTP/1.1 100 Continue\r\n\r\n");
    pair.received.clear();

    pair.send(b"hello");
    assert_eq!(pair.request().body(), b"hello");
    pair.serve.respond(&ok(b"stored")).expect("respond");
    assert_eq!(pair.reply().body, b"stored");
}

#[test]
fn does_not_interrupt_a_client_that_did_not_wait() {
    let mut pair = pair();
    pair.send(
        b"PUT /upload HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\nhello",
    );
    assert_eq!(pair.request().body(), b"hello");
    assert!(pair.received.is_empty());
}

#[test]
fn answers_a_request_it_cannot_serve_and_closes() {
    let oversized_head = format!("GET /{} HTTP/1.1\r\n", "a".repeat(600));
    let cases: [(&[u8], u16, &str); 6] = [
        (b"GET / HTTP/1.1\r\n\r\n", 400, "Bad Request"),
        (b"nonsense\r\n\r\n", 400, "Bad Request"),
        (
            oversized_head.as_bytes(),
            431,
            "Request Header Fields Too Large",
        ),
        (
            b"GET / HTTP/2.0\r\nHost: h\r\n\r\n",
            505,
            "HTTP Version Not Supported",
        ),
        (
            b"POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: gzip\r\n\r\n",
            501,
            "Not Implemented",
        ),
        (
            b"POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 2000\r\n\r\n",
            413,
            "Content Too Large",
        ),
    ];

    for (request, status, reason) in cases {
        let mut pair = pair_with(|serve| serve.with_max_head_bytes(512).with_max_body_bytes(1024));
        pair.send(request);
        let mut raw = pair.until_closed();
        let reply = Reply::take(&mut raw, false).expect("a complete response");
        assert_eq!(reply.status, status);
        assert_eq!(reply.header("connection"), Some("close"));
        assert_eq!(reply.body, format!("{status} {reason}\n").as_bytes());
        assert!(raw.is_empty());
    }
}

#[test]
fn caps_a_chunked_body_too() {
    let mut pair = pair_with(|serve| serve.with_max_body_bytes(8));
    pair.send(
        b"POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n\
          5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n",
    );
    let mut raw = pair.until_closed();
    assert_eq!(
        Reply::take(&mut raw, false).expect("a response").status,
        413
    );
}

#[test]
fn rejects_a_malformed_chunked_body() {
    let mut pair = pair();
    pair.send(b"POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n");
    let mut raw = pair.until_closed();
    assert_eq!(
        Reply::take(&mut raw, false).expect("a response").status,
        400
    );
}

#[test]
fn a_bad_request_behind_a_good_one_is_answered_in_turn() {
    let mut pair = pair();
    pair.send(b"GET /ok HTTP/1.1\r\nHost: h\r\n\r\nnonsense\r\n\r\n");
    pair.request();
    pair.serve.respond(&ok(b"fine")).expect("respond");

    let mut raw = pair.until_closed();
    assert_eq!(Reply::take(&mut raw, false).expect("first").status, 200);
    assert_eq!(Reply::take(&mut raw, false).expect("second").status, 400);
    assert!(raw.is_empty());
}

#[test]
fn a_malformed_response_is_refused_and_can_be_replaced() {
    let mut pair = pair();
    pair.send(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n");
    pair.request();

    for response in [
        ok(b"").with_header("Content-Length", "99"),
        ok(b"").with_header("Connection", "close"),
        ok(b"").with_header("X", "a\r\nInjected: 1"),
        Response::with_status(Global, 204).with_body(body(b"content")),
    ] {
        assert!(pair.serve.respond(&response).is_err());
    }
    // Nothing was sent, and the request can still be answered.
    pair.run_until(|_| true);
    assert!(pair.received.is_empty());

    pair.serve.respond(&ok(b"fine")).expect("respond");
    assert_eq!(pair.reply().body, b"fine");
}

#[test]
fn a_client_that_goes_away_ends_the_connection_quietly() {
    // Between requests.
    let mut pair = pair();
    pair.send(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n");
    pair.request();
    pair.serve.respond(&ok(b"hello")).expect("respond");
    pair.reply();
    pair.client
        .shutdown(std::net::Shutdown::Both)
        .expect("shutdown");
    pair.run_until(|pair| pair.serve.is_done());

    // Part way through a request.
    let mut pair = self::pair();
    pair.send(b"GET / HTTP/1.1\r\nHo");
    pair.run_until(|_| true);
    pair.client
        .shutdown(std::net::Shutdown::Both)
        .expect("shutdown");
    pair.run_until(|pair| pair.serve.is_done());
    // Done stays done.
    assert!(pair.tick().is_none());
    assert!(pair.serve.is_done());
}
