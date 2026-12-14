//! Request construction, encoding, and parsing.

use std::{alloc::Allocator, io, io::Write as _};

use crate::{
    response::{Headers, crlf_lines, find, invalid, is_tchar, parse_header_lines},
    text::Text,
};

/// An HTTP/1.1 request.
///
/// A client builds one up front and hands it to
/// [`Fetch::new`](crate::Fetch::new), which encodes it once and sends it. Field
/// values are validated at that point, so a header carrying a stray CRLF fails
/// the request instead of splitting it. A server is handed one by
/// [`Serve::step`](crate::Serve::step) once it has arrived in full.
///
/// Every constructor takes the allocator the request owns its bytes in: the
/// method, the target, each header field, and the body all live in `A`.
pub struct Request<A: Allocator + Clone> {
    allocator: A,
    method: Text<A>,
    target: Text<A>,
    headers: Headers<A>,
    body: Vec<u8, A>,
}

impl<A: Allocator + Clone> Request<A> {
    /// Creates a request for `target`, which must be an origin-form path such
    /// as `/index.html?q=1`.
    pub fn new(allocator: A, method: &str, target: &str) -> Self {
        Self {
            method: Text::from_str_in(method, allocator.clone()),
            target: Text::from_str_in(target, allocator.clone()),
            headers: Headers::new_in(allocator.clone()),
            body: Vec::new_in(allocator.clone()),
            allocator,
        }
    }

    /// Assembles a request from a parsed head and the body that followed it.
    pub fn from_head(head: RequestHead<A>, body: Vec<u8, A>) -> Self {
        Self {
            allocator: body.allocator().clone(),
            method: head.method,
            target: head.target,
            headers: head.headers,
            body,
        }
    }

    /// Creates a `GET` request.
    pub fn get(allocator: A, target: &str) -> Self {
        Self::new(allocator, "GET", target)
    }

    /// Creates a `HEAD` request, whose response carries headers but no body.
    pub fn head(allocator: A, target: &str) -> Self {
        Self::new(allocator, "HEAD", target)
    }

    /// Creates a `POST` request carrying `body`.
    pub fn post(allocator: A, target: &str, body: Vec<u8, A>) -> Self {
        Self::new(allocator, "POST", target).with_body(body)
    }

    /// Creates a `PUT` request carrying `body`.
    pub fn put(allocator: A, target: &str, body: Vec<u8, A>) -> Self {
        Self::new(allocator, "PUT", target).with_body(body)
    }

    /// Creates a `DELETE` request.
    pub fn delete(allocator: A, target: &str) -> Self {
        Self::new(allocator, "DELETE", target)
    }

    /// Adds a header field. Fields are sent in the order they are added, and
    /// one added here overrides the default this client would otherwise send.
    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push(name, value);
        self
    }

    /// Sets the request body, which must already be allocated in `A`.
    pub fn with_body(mut self, body: Vec<u8, A>) -> Self {
        self.body = body;
        self
    }

    /// Returns the request method.
    pub fn method(&self) -> &str {
        &self.method
    }

    /// Returns the request target.
    pub fn target(&self) -> &str {
        &self.target
    }

    /// Returns every header field.
    pub fn headers(&self) -> &Headers<A> {
        &self.headers
    }

    /// Returns the value of the first header field named `name`.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name)
    }

    /// Returns the request body.
    pub fn body(&self) -> &[u8] {
        &self.body
    }

    /// Returns the allocator the request owns its bytes in.
    pub fn allocator(&self) -> &A {
        &self.allocator
    }

    /// True when this request is a `HEAD`, whose response has no body.
    pub fn is_head(&self) -> bool {
        self.method.eq_ignore_ascii_case("HEAD")
    }

    /// Encodes the request into the bytes to put on the wire.
    ///
    /// Supplies three defaults the caller did not set: `Host` (required by
    /// HTTP/1.1, defaulted to the peer address), `Content-Length` when the
    /// request carries content, and `Connection: close`, since this client
    /// uses one connection per request.
    ///
    /// The returned buffer is allocated in `A`, sized up front so the whole
    /// request costs a single allocation.
    pub fn encode(&self, default_host: &str) -> io::Result<Vec<u8, A>> {
        self.validate()?;

        let mut out =
            Vec::with_capacity_in(self.encoded_size_hint(default_host), self.allocator.clone());
        // Writing to a `Vec` never fails, so the results are discarded the way
        // `write!` to a `String` would be.
        let _ = write!(out, "{} {} HTTP/1.1\r\n", self.method, self.target);
        if !self.headers.contains("host") {
            let _ = write!(out, "Host: {default_host}\r\n");
        }
        for (name, value) in self.headers.iter() {
            let _ = write!(out, "{name}: {value}\r\n");
        }
        if !self.headers.contains("content-length") && self.sends_content() {
            let _ = write!(out, "Content-Length: {}\r\n", self.body.len());
        }
        if !self.headers.contains("connection") {
            out.extend_from_slice(b"Connection: close\r\n");
        }
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(&self.body);
        Ok(out)
    }

    /// Upper bound on the encoded size, so [`Request::encode`] allocates once.
    ///
    /// The three defaults are counted whether or not they are emitted: a few
    /// unused bytes of capacity are cheaper than a realloc.
    fn encoded_size_hint(&self, default_host: &str) -> usize {
        /// `Host: ` + `\r\n`, `Content-Length: ` + 20 digits + `\r\n`, and
        /// `Connection: close\r\n`.
        const DEFAULTS: usize = 8 + 38 + 19;

        let headers: usize = self
            .headers
            .iter()
            .map(|(name, value)| name.len() + value.len() + 4)
            .sum();
        self.method.len()
            + self.target.len()
            + "  HTTP/1.1\r\n\r\n".len()
            + default_host.len()
            + DEFAULTS
            + headers
            + self.body.len()
    }

    /// True when the request should announce a body length, which methods
    /// defined to carry content do even when that content is empty.
    fn sends_content(&self) -> bool {
        !self.body.is_empty()
            || ["POST", "PUT", "PATCH"]
                .iter()
                .any(|method| self.method.eq_ignore_ascii_case(method))
    }

    /// Rejects anything that would produce a malformed or ambiguous request.
    fn validate(&self) -> io::Result<()> {
        if self.method.is_empty() || !self.method.bytes().all(is_tchar) {
            return Err(invalid("malformed request method"));
        }
        if !self.target.starts_with('/') {
            return Err(invalid("request target must be an origin-form path"));
        }
        if self
            .target
            .bytes()
            .any(|b| b <= b' ' || b == 0x7f || b >= 0x80)
        {
            return Err(invalid("malformed request target"));
        }
        self.headers.validate()
    }
}

impl<A: Allocator + Clone> Clone for Request<A> {
    fn clone(&self) -> Self {
        Self {
            method: self.method.clone(),
            target: self.target.clone(),
            headers: self.headers.clone(),
            body: self.body.clone(),
            allocator: self.allocator.clone(),
        }
    }
}

impl<A: Allocator + Clone> std::fmt::Debug for Request<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Request")
            .field("method", &self.method)
            .field("target", &self.target)
            .field("headers", &self.headers)
            .field("body", &self.body.len())
            .finish()
    }
}

impl<A: Allocator + Clone, B: Allocator + Clone> PartialEq<Request<B>> for Request<A> {
    fn eq(&self, other: &Request<B>) -> bool {
        self.method == other.method
            && self.target == other.target
            && self.headers == other.headers
            && self.body == other.body
    }
}

impl<A: Allocator + Clone> Eq for Request<A> {}

/// Why a request cannot be served: the status code to answer it with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reject(pub u16);

/// The request line and header fields of a request, without its body.
pub struct RequestHead<A: Allocator + Clone> {
    pub method: Text<A>,
    pub target: Text<A>,
    pub headers: Headers<A>,
    /// Whether the request was sent as HTTP/1.1 rather than HTTP/1.0, which
    /// decides what the absence of a `Connection` field means.
    pub http11: bool,
}

impl<A: Allocator + Clone> RequestHead<A> {
    /// Whether the client wants the connection to stay open after the
    /// response (RFC 9112 §9.3): the default in HTTP/1.1, opt-in before it.
    pub fn keep_alive(&self) -> bool {
        let has = |option: &str| {
            self.headers
                .get_all("connection")
                .flat_map(|value| value.split(','))
                .any(|token| token.trim().eq_ignore_ascii_case(option))
        };
        if self.http11 {
            !has("close")
        } else {
            has("keep-alive") && !has("close")
        }
    }

    /// Whether the client is holding its body back until it is told to go
    /// ahead (RFC 9110 §10.1.1).
    pub fn expects_continue(&self) -> bool {
        self.http11
            && self
                .headers
                .get_all("expect")
                .flat_map(|value| value.split(','))
                .any(|token| token.trim().eq_ignore_ascii_case("100-continue"))
    }
}

/// Parses a request head out of `buf`, allocating its text in `allocator`.
///
/// Returns `Ok(None)` while the terminating empty line has not arrived yet, and
/// otherwise the parsed head plus the number of bytes it occupied in `buf`.
/// Unlike a response, a request that cannot be parsed still deserves an
/// answer, so the error is the status to send rather than an [`io::Error`].
///
/// The parser is strict where leniency has a history of being exploited: a
/// bare CR or LF, a NUL, whitespace around a field name, a repeated `Host`.
/// A peer that frames a request differently from the proxy in front of it is
/// how requests get smuggled, and refusing the ambiguous forms closes that.
pub fn parse_head<A: Allocator + Clone>(
    buf: &[u8],
    max_head_bytes: usize,
    allocator: A,
) -> Result<Option<(RequestHead<A>, usize)>, Reject> {
    // A client may send an empty line before the request line; RFC 9112 §2.2
    // asks servers to skip it.
    let mut start = 0;
    while buf[start..].starts_with(b"\r\n") {
        start += 2;
    }

    let Some(end) = find(&buf[start..], b"\r\n\r\n") else {
        if buf.len() > max_head_bytes {
            return Err(Reject(431));
        }
        return Ok(None);
    };
    if end > max_head_bytes {
        return Err(Reject(431));
    }
    let head = &buf[start..start + end];
    if crlf_lines(head).any(|line| line.iter().any(|b| matches!(b, b'\r' | b'\n' | 0))) {
        return Err(Reject(400));
    }

    let mut lines = crlf_lines(head);
    let request_line = lines.next().ok_or(Reject(400))?;
    let (method, target, http11) = parse_request_line(request_line, allocator.clone())?;
    let headers = parse_header_lines(lines, allocator).map_err(|_| Reject(400))?;

    // The target of an HTTP/1.1 request is only meaningful together with the
    // one host it was sent to.
    let hosts = headers.get_all("host").count();
    if hosts > 1 || (http11 && hosts == 0) {
        return Err(Reject(400));
    }

    Ok(Some((
        RequestHead {
            method,
            target,
            headers,
            http11,
        },
        start + end + 4,
    )))
}

/// Parses `<method> <target> HTTP/1.x`.
fn parse_request_line<A: Allocator + Clone>(
    line: &[u8],
    allocator: A,
) -> Result<(Text<A>, Text<A>, bool), Reject> {
    let mut parts = line.split(|b| *b == b' ');
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(Reject(400));
    };

    if method.is_empty() || !method.iter().all(|b| is_tchar(*b)) {
        return Err(Reject(400));
    }
    if target.is_empty() || !target.iter().all(u8::is_ascii_graphic) {
        return Err(Reject(400));
    }
    let http11 = match version {
        b"HTTP/1.1" => true,
        b"HTTP/1.0" => false,
        other if other.starts_with(b"HTTP/") => return Err(Reject(505)),
        _ => return Err(Reject(400)),
    };

    Ok((
        Text::from_utf8_lossy_in(method, allocator.clone()),
        Text::from_utf8_lossy_in(target, allocator),
        http11,
    ))
}

#[cfg(test)]
mod tests {
    use std::alloc::Global;

    use super::*;

    fn encode(request: Request<Global>) -> String {
        String::from_utf8(request.encode("example.com:8080").expect("encode").to_vec()).unwrap()
    }

    fn body(bytes: &[u8]) -> Vec<u8, Global> {
        let mut body = Vec::new_in(Global);
        body.extend_from_slice(bytes);
        body
    }

    const MAX_HEAD: usize = 1024;

    fn parse(buf: &[u8]) -> Result<Option<(RequestHead<Global>, usize)>, Reject> {
        parse_head(buf, MAX_HEAD, Global)
    }

    fn parsed(head: &str) -> RequestHead<Global> {
        let (parsed, consumed) = parse(head.as_bytes())
            .expect("valid request")
            .expect("complete request");
        assert_eq!(consumed, head.len());
        parsed
    }

    fn rejected(head: &str) -> u16 {
        match parse(head.as_bytes()) {
            Err(Reject(status)) => status,
            Ok(_) => panic!("expected rejection: {head:?}"),
        }
    }

    #[test]
    fn parses_the_request_line_and_fields() {
        let head = parsed("GET /a/b.html?x=1 HTTP/1.1\r\nHost: example\r\nX-A:  1 \r\n\r\n");
        assert_eq!(head.method, "GET");
        assert_eq!(head.target, "/a/b.html?x=1");
        assert!(head.http11);
        assert_eq!(head.headers.get("host"), Some("example"));
        assert_eq!(head.headers.get("x-a"), Some("1"));
    }

    #[test]
    fn a_request_head_is_incomplete_until_the_empty_line() {
        assert!(parse(b"").unwrap().is_none());
        assert!(parse(b"\r\n").unwrap().is_none());
        assert!(parse(b"GET / HTTP/1.1\r\nHost: h\r\n").unwrap().is_none());
    }

    #[test]
    fn reports_how_much_of_the_buffer_one_head_used() {
        let first = "GET /one HTTP/1.1\r\nHost: h\r\n\r\n";
        let buf = format!("{first}GET /two HTTP/1.1\r\n");
        let (head, consumed) = parse(buf.as_bytes()).unwrap().unwrap();
        assert_eq!(head.target, "/one");
        assert_eq!(consumed, first.len());
    }

    #[test]
    fn skips_empty_lines_before_the_request_line() {
        let buf = b"\r\n\r\nGET / HTTP/1.1\r\nHost: h\r\n\r\n";
        let (head, consumed) = parse(buf).unwrap().unwrap();
        assert_eq!(head.method, "GET");
        assert_eq!(consumed, buf.len());
    }

    #[test]
    fn caps_the_size_of_a_request_head() {
        assert_eq!(parse(&[b'a'; MAX_HEAD + 1]).err(), Some(Reject(431)));
        assert_eq!(parse(&b"\r\n".repeat(MAX_HEAD)).err(), Some(Reject(431)));

        let padding = "a".repeat(MAX_HEAD);
        let head = format!("GET / HTTP/1.1\r\nHost: h\r\nX-Pad: {padding}\r\n\r\n");
        assert_eq!(rejected(&head), 431);
    }

    #[test]
    fn keep_alive_follows_the_version_default() {
        let keep_alive = |head: &str| parsed(head).keep_alive();
        assert!(keep_alive("GET / HTTP/1.1\r\nHost: h\r\n\r\n"));
        assert!(!keep_alive(
            "GET / HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n"
        ));
        assert!(!keep_alive(
            "GET / HTTP/1.1\r\nHost: h\r\nConnection: Upgrade, CLOSE\r\n\r\n"
        ));
        assert!(!keep_alive("GET / HTTP/1.0\r\n\r\n"));
        assert!(keep_alive(
            "GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n"
        ));
        assert!(!keep_alive(
            "GET / HTTP/1.0\r\nConnection: keep-alive\r\nConnection: close\r\n\r\n"
        ));
    }

    #[test]
    fn only_http_1_1_can_expect_a_continue() {
        let expects = |head: &str| parsed(head).expects_continue();
        assert!(expects(
            "PUT / HTTP/1.1\r\nHost: h\r\nExpect: 100-Continue\r\n\r\n"
        ));
        assert!(!expects("PUT / HTTP/1.1\r\nHost: h\r\n\r\n"));
        assert!(!expects("PUT / HTTP/1.0\r\nExpect: 100-continue\r\n\r\n"));
    }

    #[test]
    fn rejects_malformed_request_heads() {
        for head in [
            "GET /\r\n\r\n",
            "GET  / HTTP/1.1\r\nHost: h\r\n\r\n",
            "GET / HTTP/1.1 extra\r\nHost: h\r\n\r\n",
            "G@T / HTTP/1.1\r\nHost: h\r\n\r\n",
            "GET /a\tb HTTP/1.1\r\nHost: h\r\n\r\n",
            "GET /\u{e9} HTTP/1.1\r\nHost: h\r\n\r\n",
            "GET / FTP/1.1\r\nHost: h\r\n\r\n",
            "GET / HTTP/1.1\r\n\r\n",
            "GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n",
            "GET / HTTP/1.1\r\nHost : h\r\n\r\n",
            "GET / HTTP/1.1\r\nHost: h\r\n folded\r\n\r\n",
            "GET / HTTP/1.1\r\nHost: h\r\nno-colon\r\n\r\n",
            "GET / HTTP/1.1\r\nHost: h\nX: y\r\n\r\n",
            "GET / HTTP/1.1\r\nHost: h\r\nX: a\rb\r\n\r\n",
            "GET / HTTP/1.1\r\nHost: h\r\nX: a\0b\r\n\r\n",
        ] {
            assert_eq!(rejected(head), 400, "{head:?}");
        }
    }

    #[test]
    fn rejects_other_http_versions() {
        assert_eq!(rejected("GET / HTTP/2.0\r\nHost: h\r\n\r\n"), 505);
    }

    #[test]
    fn get_carries_the_defaults() {
        assert_eq!(
            encode(Request::get(Global, "/index.html")),
            "GET /index.html HTTP/1.1\r\n\
             Host: example.com:8080\r\n\
             Connection: close\r\n\r\n"
        );
    }

    #[test]
    fn post_announces_its_content_length() {
        assert_eq!(
            encode(Request::post(Global, "/api", body(b"hi"))),
            "POST /api HTTP/1.1\r\n\
             Host: example.com:8080\r\n\
             Content-Length: 2\r\n\
             Connection: close\r\n\r\nhi"
        );
    }

    #[test]
    fn empty_post_still_announces_zero_length() {
        assert!(
            encode(Request::post(Global, "/api", Vec::new_in(Global)))
                .contains("Content-Length: 0\r\n")
        );
        assert!(!encode(Request::get(Global, "/")).contains("Content-Length"));
    }

    #[test]
    fn caller_headers_override_the_defaults() {
        let encoded = encode(
            Request::get(Global, "/")
                .with_header("Host", "override.example")
                .with_header("Connection", "keep-alive")
                .with_header("Accept", "*/*"),
        );
        assert_eq!(encoded.matches("Host:").count(), 1);
        assert!(encoded.contains("Host: override.example\r\n"));
        assert!(encoded.contains("Connection: keep-alive\r\n"));
        assert!(!encoded.contains("Connection: close"));
        assert!(encoded.contains("Accept: */*\r\n"));
    }

    #[test]
    fn header_fields_can_be_read_back() {
        let request = Request::get(Global, "/")
            .with_header("Accept", "text/html")
            .with_header("accept", "*/*");
        assert_eq!(request.header("ACCEPT"), Some("text/html"));
        assert_eq!(
            request.headers().get_all("accept").collect::<Vec<_>>(),
            ["text/html", "*/*"]
        );
        assert_eq!(request.header("host"), None);
    }

    #[test]
    fn the_size_hint_covers_the_encoding() {
        let request = Request::post(Global, "/api/items", body(&[b'x'; 256]))
            .with_header("Content-Type", "application/json");
        let host = "example.com:8080";
        let encoded = request.encode(host).expect("encode");
        assert!(encoded.len() <= request.encoded_size_hint(host));
        // A single allocation, sized once: the buffer never grew.
        assert_eq!(encoded.capacity(), request.encoded_size_hint(host));
    }

    #[test]
    fn rejects_requests_that_would_be_malformed() {
        let host = "example.com";
        assert!(Request::get(Global, "index.html").encode(host).is_err());
        assert!(Request::get(Global, "/a b").encode(host).is_err());
        assert!(
            Request::new(Global, "BAD METHOD", "/")
                .encode(host)
                .is_err()
        );
        assert!(
            Request::get(Global, "/")
                .with_header("X", "a\r\nInjected: 1")
                .encode(host)
                .is_err()
        );
        assert!(
            Request::get(Global, "/")
                .with_header("Bad Name", "1")
                .encode(host)
                .is_err()
        );
    }
}
