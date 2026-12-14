//! End-to-end tests: a real server on a loopback socket, real files on disk.
//!
//! Everything runs on the test's own thread. The client is a non-blocking
//! `TcpStream` that is polled between steps of the server and the I/O loop,
//! which is the same loop `main` runs.

use std::{
    alloc::Global,
    fs,
    io::{self, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    time::{Duration, Instant},
};

use betelgeuse::{IOLoop, IOLoopHandle, io_loop};
use betelgeuse_http::{Fetch, Request};
use tempfile::TempDir;

use crate::server::Server;

const DEADLINE: Duration = Duration::from_secs(10);
const SECRET: &str = "outside the document root";

struct Fixture {
    // Holds the document root on disk for as long as the server runs.
    _dir: TempDir,
    io_loop: IOLoopHandle<Global>,
    // Boxed so the listener's armed completion stays put when the fixture
    // is moved.
    server: Box<Server<Global>>,
    addr: SocketAddr,
    big: Vec<u8>,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("www");
        fs::create_dir_all(root.join("docs")).unwrap();
        fs::create_dir_all(root.join("empty")).unwrap();
        fs::create_dir_all(root.join("nested/index.html")).unwrap();
        fs::write(root.join("index.html"), "<h1>home</h1>").unwrap();
        fs::write(root.join("hello world.txt"), "hello").unwrap();
        fs::write(root.join("empty.txt"), "").unwrap();
        fs::write(root.join("docs/index.html"), "<h1>docs</h1>").unwrap();
        fs::write(root.join("docs/guide.txt"), "guide").unwrap();
        fs::write(dir.path().join("secret.txt"), SECRET).unwrap();

        // Several file chunks long, and not a multiple of the chunk size.
        let big: Vec<u8> = (0..1_000_003_u32).map(|i| (i % 251) as u8).collect();
        fs::write(root.join("big.bin"), &big).unwrap();

        let io_loop = io_loop(Global).expect("io loop");
        let (server, addr) = loop {
            let addr = free_addr();
            match Server::start(Global, io_loop.io(), addr, root.clone()) {
                Ok(server) => break (Box::new(server), addr),
                // Another test took the port between the probe and the bind.
                Err(err) if err.kind() == io::ErrorKind::AddrInUse => continue,
                Err(err) => panic!("server start failed: {err}"),
            }
        };

        Self {
            _dir: dir,
            io_loop,
            server,
            addr,
            big,
        }
    }

    fn step(&mut self) {
        self.server.step().expect("server step");
        self.io_loop.step().expect("io loop step");
    }

    /// Sends `request` and returns everything the server writes until it
    /// closes the connection.
    fn exchange(&mut self, request: &str) -> Vec<u8> {
        self.exchange_slowly(request, 0)
    }

    /// Like [`exchange`](Self::exchange), but lets the server run for
    /// `idle_steps` before the client reads anything, so that the socket
    /// buffer fills up and the server has to wait for it to drain.
    fn exchange_slowly(&mut self, request: &str, idle_steps: usize) -> Vec<u8> {
        let mut stream = TcpStream::connect(self.addr).expect("connect");
        stream.write_all(request.as_bytes()).expect("send request");
        stream.set_nonblocking(true).expect("nonblocking");

        for _ in 0..idle_steps {
            self.step();
        }

        let deadline = Instant::now() + DEADLINE;
        let mut received = Vec::new();
        let mut chunk = [0_u8; 16 * 1024];
        loop {
            self.step();
            match stream.read(&mut chunk) {
                Ok(0) => return received,
                Ok(n) => received.extend_from_slice(&chunk[..n]),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
                Err(err) => panic!("client read failed: {err}"),
            }
            assert!(Instant::now() < deadline, "server did not finish in time");
        }
    }

    /// One `GET` on a connection of its own.
    fn get(&mut self, target: &str) -> Reply {
        let raw = self.exchange(&format!(
            "GET {target} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"
        ));
        let (reply, rest) = Reply::parse(&raw);
        assert!(rest.is_empty(), "unexpected bytes after the response");
        reply
    }
}

/// Asks the kernel for a port nobody is using right now.
fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("probe for a free port")
}

struct Reply {
    status: u16,
    head: String,
    body: Vec<u8>,
}

impl Reply {
    /// Splits one response off the front of `raw`, using `Content-Length` to
    /// find where its body ends. Returns the response and what follows it.
    fn parse(raw: &[u8]) -> (Reply, &[u8]) {
        let end = raw
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .expect("response head is complete");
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
        let rest = &raw[end + 4..];
        let length: usize = reply
            .header("content-length")
            .and_then(|value| value.parse().ok())
            .expect("content-length");
        let length = length.min(rest.len());
        reply.body = rest[..length].to_vec();
        (reply, &rest[length..])
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.head.lines().skip(1).find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name).then(|| value.trim())
        })
    }
}

#[test]
fn serves_a_file() {
    let mut fixture = Fixture::new();
    let reply = fixture.get("/docs/guide.txt");
    assert_eq!(reply.status, 200);
    assert_eq!(
        reply.header("content-type"),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(reply.header("content-length"), Some("5"));
    assert_eq!(reply.header("connection"), Some("close"));
    assert_eq!(reply.body, b"guide");
}

#[test]
fn serves_the_index_for_a_directory() {
    let mut fixture = Fixture::new();
    let root = fixture.get("/");
    assert_eq!(root.status, 200);
    assert_eq!(
        root.header("content-type"),
        Some("text/html; charset=utf-8")
    );
    assert_eq!(root.body, b"<h1>home</h1>");

    assert_eq!(fixture.get("/docs/").body, b"<h1>docs</h1>");
    assert_eq!(fixture.get("/docs/?page=2").body, b"<h1>docs</h1>");
}

#[test]
fn redirects_a_directory_without_a_trailing_slash() {
    let mut fixture = Fixture::new();
    let reply = fixture.get("/docs?page=2");
    assert_eq!(reply.status, 301);
    assert_eq!(reply.header("location"), Some("/docs/?page=2"));
}

#[test]
fn a_directory_without_an_index_is_not_found() {
    let mut fixture = Fixture::new();
    assert_eq!(fixture.get("/empty/").status, 404);
    // Here the index exists but is itself a directory: answering with another
    // redirect would send the client around in circles.
    assert_eq!(fixture.get("/nested/").status, 404);
}

#[test]
fn decodes_percent_escapes_and_ignores_the_query() {
    let mut fixture = Fixture::new();
    let reply = fixture.get("/hello%20world.txt?download=1");
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body, b"hello");
}

#[test]
fn serves_an_empty_file() {
    let mut fixture = Fixture::new();
    let reply = fixture.get("/empty.txt");
    assert_eq!(reply.status, 200);
    assert_eq!(reply.header("content-length"), Some("0"));
    assert!(reply.body.is_empty());
}

#[test]
fn serves_a_file_larger_than_one_chunk() {
    let mut fixture = Fixture::new();
    let reply = fixture.get("/big.bin");
    assert_eq!(reply.status, 200);
    assert_eq!(
        reply.header("content-type"),
        Some("application/octet-stream")
    );
    assert_eq!(reply.body.len(), fixture.big.len());
    assert!(reply.body == fixture.big, "body differs from the file");
}

#[test]
fn waits_for_a_client_that_reads_slowly() {
    let mut fixture = Fixture::new();
    let request = "GET /big.bin HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n";
    let raw = fixture.exchange_slowly(request, 2_000);
    let (reply, rest) = Reply::parse(&raw);
    assert!(rest.is_empty());
    assert_eq!(reply.status, 200);
    assert!(reply.body == fixture.big, "body differs from the file");
}

#[test]
fn head_sends_the_headers_without_the_body() {
    let mut fixture = Fixture::new();
    let raw = fixture.exchange("HEAD /big.bin HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n");
    let text = String::from_utf8(raw).expect("a HEAD response is all head");
    assert!(text.starts_with("HTTP/1.1 200 OK\r\n"));
    assert!(text.contains("\r\nContent-Length: 1000003\r\n"));
    assert!(text.ends_with("\r\n\r\n"));

    let raw = fixture.exchange("HEAD /nope HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n");
    let text = String::from_utf8(raw).unwrap();
    assert!(text.starts_with("HTTP/1.1 404 Not Found\r\n"));
    assert!(text.ends_with("\r\n\r\n"));
}

#[test]
fn missing_files_are_not_found() {
    let mut fixture = Fixture::new();
    let reply = fixture.get("/nope.txt");
    assert_eq!(reply.status, 404);
    assert_eq!(reply.body, b"404 Not Found\n");
    // A path that runs through a regular file.
    assert_eq!(fixture.get("/index.html/more").status, 404);
}

#[test]
fn does_not_serve_files_outside_the_root() {
    let mut fixture = Fixture::new();
    for target in [
        "/../secret.txt",
        "/docs/../../secret.txt",
        "/%2e%2e/secret.txt",
        "/..%2fsecret.txt",
        "/docs/%2E%2E/%2E%2E/secret.txt",
    ] {
        let raw = fixture.exchange(&format!(
            "GET {target} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"
        ));
        let (reply, _) = Reply::parse(&raw);
        assert_eq!(reply.status, 400, "{target}");
        assert!(
            !String::from_utf8_lossy(&raw).contains(SECRET),
            "{target} leaked a file from outside the root"
        );
    }
}

#[test]
fn keeps_the_connection_open_between_requests() {
    let mut fixture = Fixture::new();
    // Both requests are written before the server has answered the first.
    let raw = fixture.exchange(
        "GET /docs/guide.txt HTTP/1.1\r\nHost: test\r\n\r\n\
         GET /nope HTTP/1.1\r\nHost: test\r\n\r\n\
         GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n",
    );

    let (first, rest) = Reply::parse(&raw);
    assert_eq!(first.status, 200);
    assert_eq!(first.header("connection"), Some("keep-alive"));
    assert_eq!(first.body, b"guide");

    let (second, rest) = Reply::parse(rest);
    assert_eq!(second.status, 404);
    assert_eq!(second.header("connection"), Some("keep-alive"));

    let (third, rest) = Reply::parse(rest);
    assert_eq!(third.status, 200);
    assert_eq!(third.header("connection"), Some("close"));
    assert_eq!(third.body, b"<h1>home</h1>");
    assert!(rest.is_empty());
}

#[test]
fn http_1_0_closes_after_one_response() {
    let mut fixture = Fixture::new();
    let raw = fixture.exchange("GET /docs/guide.txt HTTP/1.0\r\n\r\n");
    let (reply, rest) = Reply::parse(&raw);
    assert_eq!(reply.status, 200);
    assert_eq!(reply.header("connection"), Some("close"));
    assert_eq!(reply.body, b"guide");
    assert!(rest.is_empty());
}

#[test]
fn other_methods_are_not_allowed() {
    let mut fixture = Fixture::new();
    // The body is read and discarded, so the connection is still in step for
    // the request that follows.
    let raw = fixture.exchange(
        "POST /index.html HTTP/1.1\r\nHost: test\r\nContent-Length: 5\r\n\r\nhello\
         GET /docs/guide.txt HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n",
    );

    let (first, rest) = Reply::parse(&raw);
    assert_eq!(first.status, 405);
    assert_eq!(first.header("allow"), Some("GET, HEAD"));
    assert_eq!(first.body, b"405 Method Not Allowed\n");

    let (second, rest) = Reply::parse(rest);
    assert_eq!(second.status, 200);
    assert_eq!(second.body, b"guide");
    assert!(rest.is_empty());
}

#[test]
fn a_malformed_request_is_answered_and_the_connection_closed() {
    let mut fixture = Fixture::new();
    // No `Connection: close`: the exchange only returns because the server
    // hangs up by itself.
    let raw = fixture.exchange("GET / HTTP/1.1\r\n\r\n");
    let (reply, rest) = Reply::parse(&raw);
    assert_eq!(reply.status, 400);
    assert_eq!(reply.header("connection"), Some("close"));
    assert!(rest.is_empty());
}

#[test]
fn serves_many_connections_at_once() {
    let mut fixture = Fixture::new();
    let request = "GET /big.bin HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n";
    let mut clients: Vec<(TcpStream, Vec<u8>, bool)> = (0..8)
        .map(|_| {
            let mut stream = TcpStream::connect(fixture.addr).expect("connect");
            stream.write_all(request.as_bytes()).expect("send request");
            stream.set_nonblocking(true).expect("nonblocking");
            (stream, Vec::new(), false)
        })
        .collect();

    let deadline = Instant::now() + DEADLINE;
    let mut chunk = [0_u8; 16 * 1024];
    while clients.iter().any(|(_, _, done)| !done) {
        fixture.step();
        for (stream, received, done) in clients.iter_mut().filter(|(_, _, done)| !done) {
            match stream.read(&mut chunk) {
                Ok(0) => *done = true,
                Ok(n) => received.extend_from_slice(&chunk[..n]),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
                Err(err) => panic!("client read failed: {err}"),
            }
        }
        assert!(Instant::now() < deadline, "server did not finish in time");
    }

    for (_, received, _) in &clients {
        let (reply, _) = Reply::parse(received);
        assert_eq!(reply.status, 200);
        assert!(reply.body == fixture.big, "body differs from the file");
    }
}

#[test]
fn serves_the_fetch_client_on_the_same_loop() {
    let mut fixture = Fixture::new();
    let request = Request::get(Global, "/docs/guide.txt");
    let mut fetch =
        Fetch::new(Global, &fixture.io_loop.io(), fixture.addr, request).expect("fetch");

    let deadline = Instant::now() + DEADLINE;
    let response = loop {
        if let Some(response) = fetch.step().expect("fetch step") {
            break response;
        }
        fixture.step();
        assert!(Instant::now() < deadline, "fetch did not finish in time");
    };
    assert_eq!(response.status(), 200);
    assert_eq!(response.body(), b"guide");
}
