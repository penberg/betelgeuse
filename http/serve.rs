//! The server state machine.

use std::{alloc::Allocator, io, io::Write as _};

use betelgeuse::{IOSocket, RecvCompletion, SendCompletion};

use crate::{
    body::{BodyDecoder, BodyStatus},
    request::{Reject, Request, RequestHead, parse_head},
    response::{Response, invalid},
};

/// Default number of bytes requested per `recv`.
const DEFAULT_RECV_CHUNK: usize = 8 * 1024;

/// Default ceiling on the size of a request head.
const DEFAULT_MAX_HEAD_BYTES: usize = 16 * 1024;

/// Default ceiling on the size of a decoded request body.
const DEFAULT_MAX_BODY_BYTES: usize = 1024 * 1024;

/// The interim response that tells a client to go ahead and send its body.
const CONTINUE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";

/// Connection processing state.
enum State {
    /// Nothing submitted yet. The first `recv` is armed on the first `step`,
    /// once the completion slots have stopped moving.
    Init,
    /// Reading until a request head is complete.
    ReceivingHead,
    /// Writing the `100 Continue` a client asked for before sending its body.
    Continuing,
    /// Reading until the body framing says the request is complete.
    ReceivingBody,
    /// A request has been handed to the caller, who has not answered it yet.
    AwaitingResponse,
    /// Writing a response, or waiting for the caller to supply more of one.
    Responding,
    /// The connection is closed.
    Done,
}

/// The server side of one HTTP/1.1 connection, driven by the caller.
///
/// A `Serve` takes over an accepted socket and turns it into a sequence of
/// exchanges: `step` returns each request once it has arrived in full, and the
/// caller answers it before the next one is read.
///
/// ```text
/// loop {
///     if let Some(request) = serve.step()? {
///         serve.respond(&handle(request))?;
///     }
///     if serve.is_done() { break; }
///     io_loop.step()?;
/// }
/// ```
///
/// Each `step` consumes at most one completion and arms at most one new
/// operation. Between requests the connection is kept open for as long as the
/// client asks, and requests that were pipelined behind the current one are
/// served in order.
///
/// # Responding
///
/// [`Serve::respond`] sends a response whose body is already in memory. A
/// body that is not, such as a file, is sent with [`Serve::respond_streaming`]
/// followed by [`Serve::send_body`] for each piece, whenever
/// [`Serve::awaits_body`] says the previous one has gone out. That is the
/// backpressure: the connection never holds more of a streamed body than the
/// caller hands it at once.
///
/// `Content-Length` and `Connection` are written by the connection, which is
/// the one that knows how the message is framed and whether another will
/// follow. A response that sets either is refused. A response to `HEAD` is
/// sent without its body, so a caller can answer one exactly as it would the
/// equivalent `GET`.
///
/// # Requests the caller never sees
///
/// A request that cannot be parsed, is larger than the configured limits, or
/// is framed in a way this crate does not support is answered here with the
/// matching 4xx or 5xx status, and the connection is closed. If the client
/// has sent more than was read by then, closing resets the connection, and
/// the client may see that instead of the answer.
///
/// A peer that goes away is not an error either. The connection is simply
/// done, which is the one thing a caller has to check for.
///
/// # Memory
///
/// `A` owns everything the connection buffers: the receive buffer, each
/// decoded request body and the request handed out, and the bytes of the
/// response not yet sent. The one exception is the transfer buffer each `send`
/// and `recv` uses, which belongs to the I/O backend: [`IOSocket`] moves a
/// plain `Vec<u8>` across that boundary, so the backend allocates it in the
/// global allocator.
///
/// # Lifetime rules
///
/// A `Serve` owns the completion slots the backend writes into, so it must not
/// move once it has been stepped, and must not be dropped while an operation is
/// in flight. Nothing is in flight once [`Serve::is_done`] is true, nor while
/// the connection is waiting on the caller: after `step` has returned a
/// request, and while [`Serve::awaits_body`] is true. [`Serve::abort`] closes
/// the connection from either of those.
pub struct Serve<A: Allocator + Clone> {
    allocator: A,
    socket: Box<dyn IOSocket>,
    state: State,
    recv: RecvCompletion,
    send: SendCompletion,
    rx: Vec<u8, A>,
    tx: Vec<u8, A>,
    tx_offset: usize,
    /// Whether a `send` is in flight.
    sending: bool,
    head: Option<RequestHead<A>>,
    decoder: BodyDecoder,
    body: Vec<u8, A>,
    /// Whether the request being answered is a `HEAD`.
    head_request: bool,
    /// Whether another request may follow the one being answered.
    keep_alive: bool,
    /// How much of a streamed response body the caller has yet to supply.
    owed: u64,
    /// Whether a piece of streamed body has been supplied and not yet sent.
    piece_queued: bool,
    recv_chunk: usize,
    max_head_bytes: usize,
    max_body_bytes: usize,
}

impl<A: Allocator + Clone> Serve<A> {
    /// Takes over an accepted `socket`, buffering everything the connection
    /// owns in `allocator`.
    ///
    /// Nothing is submitted until the first [`Serve::step`].
    pub fn new(allocator: A, socket: Box<dyn IOSocket>) -> Self {
        Self {
            socket,
            state: State::Init,
            recv: RecvCompletion::new(),
            send: SendCompletion::new(),
            rx: Vec::new_in(allocator.clone()),
            tx: Vec::new_in(allocator.clone()),
            tx_offset: 0,
            sending: false,
            head: None,
            decoder: BodyDecoder::Empty,
            body: Vec::new_in(allocator.clone()),
            head_request: false,
            keep_alive: false,
            owed: 0,
            piece_queued: false,
            recv_chunk: DEFAULT_RECV_CHUNK,
            max_head_bytes: DEFAULT_MAX_HEAD_BYTES,
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            allocator,
        }
    }

    /// Sets how many bytes each `recv` asks for. Defaults to 8 KiB.
    pub fn with_recv_chunk(mut self, bytes: usize) -> Self {
        assert!(bytes > 0, "recv chunk must be non-zero");
        self.recv_chunk = bytes;
        self
    }

    /// Sets the largest request head accepted before the request is answered
    /// with `431`. Defaults to 16 KiB.
    pub fn with_max_head_bytes(mut self, bytes: usize) -> Self {
        self.max_head_bytes = bytes;
        self
    }

    /// Sets the largest request body accepted before the request is answered
    /// with `413`. Defaults to 1 MiB.
    pub fn with_max_body_bytes(mut self, bytes: usize) -> Self {
        self.max_body_bytes = bytes;
        self
    }

    /// Returns the allocator this connection buffers in.
    pub fn allocator(&self) -> &A {
        &self.allocator
    }

    /// True once the connection is closed: the peer went away, the last
    /// response it was promised has been sent, or it failed.
    pub fn is_done(&self) -> bool {
        matches!(self.state, State::Done)
    }

    /// True when a streamed response still lacks part of its body and every
    /// piece supplied so far has been sent, so [`Serve::send_body`] can take
    /// the next one.
    ///
    /// It is true straight after [`Serve::respond_streaming`], before the
    /// head has gone out, so that the head and the first piece can leave in
    /// one `send`.
    pub fn awaits_body(&self) -> bool {
        matches!(self.state, State::Responding)
            && self.owed > 0
            && !self.piece_queued
            && !self.sending
    }

    /// Advances the connection by one step.
    ///
    /// Returns `Ok(Some(_))` when a request has arrived in full. It must be
    /// answered with [`Serve::respond`] or [`Serve::respond_streaming`] before
    /// the connection reads any further. Returns `Ok(None)` when there is
    /// nothing for the caller to do yet, and `Err` on a transport failure,
    /// after which the socket is closed and further steps return `Ok(None)`.
    pub fn step(&mut self) -> io::Result<Option<Request<A>>> {
        let result = self.advance();
        if result.is_err() {
            self.finish();
        }
        result
    }

    /// Answers the pending request with `response`, body included.
    ///
    /// Fails without changing anything if the response is malformed, in which
    /// case the request is still waiting for an answer.
    ///
    /// # Panics
    ///
    /// Panics unless `step` has returned a request that is still unanswered.
    pub fn respond(&mut self, response: &Response<A>) -> io::Result<()> {
        self.begin(response, response.body().len() as u64)?;
        // Nothing is owed for a `HEAD`, which gets the head alone.
        if self.owed > 0 {
            self.tx.extend_from_slice(response.body());
            self.owed = 0;
        }
        Ok(())
    }

    /// Starts answering the pending request with the head of `response`,
    /// announcing a body of `content_length` bytes that the caller supplies
    /// afterwards through [`Serve::send_body`].
    ///
    /// Check [`Serve::awaits_body`] before sending any: nothing is awaited
    /// when the body is empty or the request was a `HEAD`.
    ///
    /// Fails without changing anything if the response is malformed.
    ///
    /// # Panics
    ///
    /// Panics unless `step` has returned a request that is still unanswered,
    /// or if `response` carries a body of its own.
    pub fn respond_streaming(
        &mut self,
        response: &Response<A>,
        content_length: u64,
    ) -> io::Result<()> {
        assert!(
            response.body().is_empty(),
            "a streamed response takes its body through send_body()",
        );
        self.begin(response, content_length)
    }

    /// Queues the next piece of a streamed response body.
    ///
    /// The response is complete once the announced length has been supplied.
    ///
    /// # Panics
    ///
    /// Panics unless [`Serve::awaits_body`] is true, or if `bytes` would take
    /// the body past the length announced for it.
    pub fn send_body(&mut self, bytes: &[u8]) {
        assert!(self.awaits_body(), "no response body is awaited");
        assert!(
            bytes.len() as u64 <= self.owed,
            "response body exceeds its announced content length",
        );
        self.tx.extend_from_slice(bytes);
        self.owed -= bytes.len() as u64;
        self.piece_queued = true;
    }

    /// Closes the connection without completing the exchange.
    ///
    /// This is for a response that cannot be finished, such as a streamed
    /// body whose source failed part way. The client sees the connection end
    /// short of the announced length, which is the only way left to tell it.
    ///
    /// # Panics
    ///
    /// Panics if an operation is in flight. None is while the connection is
    /// waiting on the caller: after `step` has returned a request, and while
    /// [`Serve::awaits_body`] is true.
    pub fn abort(&mut self) {
        let waiting_on_caller = match self.state {
            State::AwaitingResponse | State::Done => true,
            State::Responding => !self.sending,
            _ => false,
        };
        assert!(waiting_on_caller, "abort() while an operation is in flight");
        self.finish();
    }

    fn advance(&mut self) -> io::Result<Option<Request<A>>> {
        match self.state {
            State::Init => {
                self.state = State::ReceivingHead;
                self.arm_recv()?;
                Ok(None)
            }
            State::ReceivingHead | State::ReceivingBody => self.step_receiving(),
            State::Continuing | State::Responding => self.step_sending(),
            State::AwaitingResponse | State::Done => Ok(None),
        }
    }

    fn step_receiving(&mut self) -> io::Result<Option<Request<A>>> {
        let Some(result) = self.recv.take_result() else {
            return Ok(None);
        };
        let bytes = match result {
            Ok(bytes) => bytes,
            Err(err) => return self.lost(err),
        };
        if bytes.is_empty() {
            self.finish();
            return Ok(None);
        }
        self.rx.extend_from_slice(&bytes);
        self.consume_rx()
    }

    /// Parses as much of the buffered bytes as possible, returning the request
    /// once its body is complete and asking for more input otherwise.
    fn consume_rx(&mut self) -> io::Result<Option<Request<A>>> {
        if matches!(self.state, State::ReceivingHead) {
            let head = match parse_head(&self.rx, self.max_head_bytes, self.allocator.clone()) {
                Ok(Some((head, consumed))) => {
                    self.rx.drain(..consumed);
                    head
                }
                Ok(None) => {
                    self.arm_recv()?;
                    return Ok(None);
                }
                Err(reject) => return self.reject(reject),
            };
            let decoder = match BodyDecoder::for_request(&head.headers) {
                Ok(decoder) => decoder,
                Err(reject) => return self.reject(reject),
            };
            if let BodyDecoder::Length { remaining } = decoder
                && remaining > self.max_body_bytes as u64
            {
                return self.reject(Reject(413));
            }

            // A client that asked first is waiting to be told to send its
            // body. One that has started sending anyway needs no telling.
            let waiting = head.expects_continue() && !decoder.is_empty() && self.rx.is_empty();
            self.keep_alive = head.keep_alive();
            self.head_request = head.method == "HEAD";
            self.head = Some(head);
            self.decoder = decoder;
            if waiting {
                self.tx.extend_from_slice(CONTINUE);
                self.state = State::Continuing;
                return self.step_sending();
            }
            self.state = State::ReceivingBody;
        }

        let (consumed, status) = match self.decoder.decode(&self.rx, &mut self.body) {
            Ok(progress) => progress,
            Err(_) => return self.reject(Reject(400)),
        };
        self.rx.drain(..consumed);
        if self.body.len() > self.max_body_bytes {
            return self.reject(Reject(413));
        }
        match status {
            BodyStatus::NeedMore => {
                self.arm_recv()?;
                Ok(None)
            }
            BodyStatus::Complete => {
                self.state = State::AwaitingResponse;
                Ok(Some(self.take_request()))
            }
        }
    }

    fn take_request(&mut self) -> Request<A> {
        let head = self.head.take().expect("head is parsed before the body");
        let body = std::mem::replace(&mut self.body, Vec::new_in(self.allocator.clone()));
        Request::from_head(head, body)
    }

    /// Drives the queued bytes out, then moves on to whatever follows them.
    fn step_sending(&mut self) -> io::Result<Option<Request<A>>> {
        if self.sending {
            let Some(result) = self.send.take_result() else {
                return Ok(None);
            };
            self.sending = false;
            match result {
                Ok(0) => {
                    self.finish();
                    return Ok(None);
                }
                Ok(sent) => self.tx_offset += sent,
                Err(err) => return self.lost(err),
            }
        }
        if self.tx_offset < self.tx.len() {
            self.arm_send()?;
            return Ok(None);
        }
        self.tx.clear();
        self.tx_offset = 0;
        self.piece_queued = false;

        if matches!(self.state, State::Continuing) {
            self.state = State::ReceivingBody;
            return self.consume_rx();
        }
        if self.owed > 0 {
            // The rest of the body is the caller's to supply.
            return Ok(None);
        }
        if !self.keep_alive {
            self.finish();
            return Ok(None);
        }
        // The next request may have been pipelined behind the one just
        // answered, in which case it is already buffered.
        self.state = State::ReceivingHead;
        self.consume_rx()
    }

    /// Validates `response` and queues its head.
    fn begin(&mut self, response: &Response<A>, content_length: u64) -> io::Result<()> {
        assert!(
            matches!(self.state, State::AwaitingResponse),
            "no request is awaiting a response",
        );
        let content_length = if response.forbids_content() {
            if content_length > 0 {
                return Err(invalid("a 204 or 304 response cannot carry content"));
            }
            None
        } else {
            Some(content_length)
        };
        response.encode_head(&mut self.tx, content_length, self.keep_alive)?;

        self.owed = match content_length {
            Some(length) if !self.head_request => length,
            _ => 0,
        };
        self.state = State::Responding;
        Ok(())
    }

    /// Answers a request that cannot be served, and arranges for the
    /// connection to close once the answer is out: after a framing error
    /// there is no telling where the next request would start.
    fn reject(&mut self, Reject(status): Reject) -> io::Result<Option<Request<A>>> {
        self.head = None;
        self.body.clear();
        self.head_request = false;
        self.keep_alive = false;
        self.owed = 0;

        let response = Response::with_status(self.allocator.clone(), status)
            .with_header("Content-Type", "text/plain; charset=utf-8");
        let mut body = Vec::new_in(self.allocator.clone());
        // Writing to a `Vec` never fails.
        let _ = writeln!(body, "{} {}", response.status(), response.reason());
        response
            .encode_head(&mut self.tx, Some(body.len() as u64), false)
            .expect("a status response is well formed");
        self.tx.extend_from_slice(&body);

        self.state = State::Responding;
        self.step_sending()
    }

    /// Handles a failed `send` or `recv`. A peer that went away ends the
    /// connection quietly; anything else is reported.
    fn lost(&mut self, err: io::Error) -> io::Result<Option<Request<A>>> {
        if is_peer_disconnect(&err) {
            self.finish();
            Ok(None)
        } else {
            Err(err)
        }
    }

    fn arm_recv(&mut self) -> io::Result<()> {
        self.socket.recv(&mut self.recv, self.recv_chunk)
    }

    /// Hands the unsent tail of the queued bytes to the backend.
    ///
    /// The copy is the I/O boundary, not a stray allocation: [`IOSocket::send`]
    /// takes ownership of a globally allocated `Vec<u8>` for the duration of
    /// the operation, and reports only how much of it was sent.
    fn arm_send(&mut self) -> io::Result<()> {
        let pending = self.tx[self.tx_offset..].to_vec();
        self.socket.send(&mut self.send, pending)?;
        self.sending = true;
        Ok(())
    }

    /// Releases the connection. No operation is in flight at this point: every
    /// transition here happens while consuming a completion result, or while
    /// the connection is waiting on the caller.
    fn finish(&mut self) {
        self.state = State::Done;
        self.socket.close();
    }
}

fn is_peer_disconnect(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::NotConnected
    )
}
