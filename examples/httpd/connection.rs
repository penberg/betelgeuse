//! One client connection: take a request, serve a file, repeat.
//!
//! HTTP itself is `betelgeuse-http`'s business. [`Serve`] owns the socket,
//! hands over each request as it arrives, and writes the response. What is
//! left for this module is the file: opening what the request names, and
//! feeding it to the response one chunk at a time.
//!
//! ```text
//! Http ──request──▶ Stat ──size──▶ Reading ──chunk──▶ Http
//!                                     ▲                 │
//!                                     └── chunk sent ───┘
//! ```
//!
//! A file is never held in memory whole. The next chunk is not read until
//! `Serve` reports that the previous one has gone out, so a connection
//! buffers at most one chunk however large the file is and however slowly the
//! client reads.
//!
//! The connection has one operation in flight at a time: either `Serve` is
//! working the socket, or a `stat` or `pread` is working the file. That is
//! what makes closing safe. The backend holds a raw pointer to an armed
//! completion, so a slot may only be released once nothing is in flight, and
//! every `Close` below is returned from a state where that holds.

use std::{alloc::Allocator, io, io::Write as _, path::Path};

use betelgeuse::{
    IO, IOFile, IOHandle, IOSocket, OpenOptions, PReadCompletion, StatCompletion, slab::SlabEntry,
};
use betelgeuse_http::{Request, Response, Serve};

use crate::resource;

const FILE_CHUNK: usize = 64 * 1024;
const NO_SERVE: &str = "an open connection has a Serve";

/// Outcome of advancing a connection's state machine for one tick.
pub enum ConnectionStep {
    /// Slot is still alive — either nothing was ready or it advanced.
    Continue,
    /// The connection is over and the slot can be released.
    Close,
}

enum State {
    Free {
        next: Option<usize>,
    },
    /// `Serve` has the next move: a request is on its way in, or a response
    /// on its way out.
    Http,
    /// The file is open; waiting for its size.
    Stat,
    /// Waiting for the next chunk of the file.
    Reading,
}

/// The file being served on this connection.
struct Transfer<A: Allocator + Clone> {
    request: Request<A>,
    file: Box<dyn IOFile>,
    content_type: &'static str,
    /// The target named a directory, so the file is its index.
    index: bool,
    /// Whether the response has been started. Until then a failure can still
    /// be reported with a status; afterwards the only signal left is closing
    /// the connection.
    started: bool,
    offset: u64,
    remaining: u64,
}

pub struct Connection<A: Allocator + Clone> {
    state: State,
    http: Option<Serve<A>>,
    transfer: Option<Transfer<A>>,
    stat: StatCompletion,
    pread: PReadCompletion,
}

impl<A: Allocator + Clone> Connection<A> {
    /// Takes over an accepted socket. Nothing is submitted until the first
    /// `step()`, by which time the `Serve` is where it is going to stay.
    pub fn open(&mut self, allocator: A, socket: Box<dyn IOSocket>) {
        self.http = Some(Serve::new(allocator, socket));
        self.state = State::Http;
    }

    /// Advances the connection by at most one completed operation.
    ///
    /// Failures stay on the connection: whatever goes wrong here ends this
    /// exchange, not the server.
    pub fn step(&mut self, io: &IOHandle, root: &Path) -> ConnectionStep {
        match self.advance(io, root) {
            Ok(step) => step,
            Err(err) => {
                eprintln!("closing connection: {err}");
                ConnectionStep::Close
            }
        }
    }

    fn advance(&mut self, io: &IOHandle, root: &Path) -> io::Result<ConnectionStep> {
        match self.state {
            State::Free { .. } => Ok(ConnectionStep::Continue),
            State::Http => self.step_http(io, root),
            State::Stat => match self.stat.take_result() {
                Some(result) => self.on_stat(result),
                None => Ok(ConnectionStep::Continue),
            },
            State::Reading => match self.pread.take_result() {
                Some(result) => self.on_read(result),
                None => Ok(ConnectionStep::Continue),
            },
        }
    }

    fn step_http(&mut self, io: &IOHandle, root: &Path) -> io::Result<ConnectionStep> {
        let serve = self.http.as_mut().expect(NO_SERVE);
        if let Some(request) = serve.step()? {
            return self.serve(request, io, root);
        }
        if serve.is_done() {
            return Ok(ConnectionStep::Close);
        }
        if self.transfer.is_some() && serve.awaits_body() {
            return self.arm_read();
        }
        Ok(ConnectionStep::Continue)
    }

    fn serve(
        &mut self,
        request: Request<A>,
        io: &IOHandle,
        root: &Path,
    ) -> io::Result<ConnectionStep> {
        let allocator = request.allocator().clone();
        if !matches!(request.method(), "GET" | "HEAD") {
            let response = status_response(allocator, 405).with_header("Allow", "GET, HEAD");
            return self.respond(&response);
        }
        let Some(resource) = resource::resolve(request.target()) else {
            return self.respond(&status_response(allocator, 400));
        };

        let path = root.join(&resource.path);
        let options = OpenOptions {
            read: true,
            ..OpenOptions::default()
        };
        let file = match io.open(&path, options) {
            Ok(file) => file,
            Err(err) => return self.respond(&status_response(allocator, open_status(&path, &err))),
        };

        file.stat(&mut self.stat)?;
        self.transfer = Some(Transfer {
            request,
            file,
            content_type: resource::content_type(&resource.path),
            index: resource.index,
            started: false,
            offset: 0,
            remaining: 0,
        });
        self.state = State::Stat;
        Ok(ConnectionStep::Continue)
    }

    fn on_stat(&mut self, result: io::Result<u64>) -> io::Result<ConnectionStep> {
        let mut transfer = self.transfer.take().expect("Stat state owns a transfer");
        match result {
            Ok(size) => {
                transfer.remaining = size;
                self.transfer = Some(transfer);
                self.arm_read()
            }
            Err(err) => {
                eprintln!("stat {}: {err}", transfer.request.target());
                self.respond(&status_response(transfer.allocator(), 500))
            }
        }
    }

    fn on_read(&mut self, result: io::Result<Vec<u8>>) -> io::Result<ConnectionStep> {
        let mut transfer = self.transfer.take().expect("Reading state owns a transfer");
        let target = transfer.request.target();

        let mut chunk = match result {
            Ok(chunk) => chunk,
            // `open` succeeds on a directory; the first read is what says so.
            Err(err) if !transfer.started && err.kind() == io::ErrorKind::IsADirectory => {
                let response = if transfer.index {
                    status_response(transfer.allocator(), 404)
                } else {
                    status_response(transfer.allocator(), 301)
                        .with_header("Location", &resource::directory_location(target))
                };
                return self.respond(&response);
            }
            Err(err) => {
                eprintln!("read {target}: {err}");
                return self.fail(&transfer);
            }
        };

        // The file may have changed size since it was measured. The length is
        // already decided, so never send more than that, and give up if there
        // is less.
        chunk.truncate(usize::try_from(transfer.remaining).unwrap_or(usize::MAX));
        if chunk.is_empty() && transfer.remaining > 0 {
            eprintln!("read {target}: file shrank while being served");
            return self.fail(&transfer);
        }

        let serve = self.http.as_mut().expect(NO_SERVE);
        if !transfer.started {
            let response = Response::with_status(transfer.allocator(), 200)
                .with_header("Content-Type", transfer.content_type);
            serve.respond_streaming(&response, transfer.remaining)?;
            transfer.started = true;
        }
        // No body is awaited for a `HEAD` or for an empty file, and the
        // transfer ends here.
        if serve.awaits_body() {
            serve.send_body(&chunk);
            transfer.offset += chunk.len() as u64;
            transfer.remaining -= chunk.len() as u64;
            if transfer.remaining > 0 {
                self.transfer = Some(transfer);
            }
        }
        self.state = State::Http;
        Ok(ConnectionStep::Continue)
    }

    /// Gives up on a transfer whose file cannot be read.
    fn fail(&mut self, transfer: &Transfer<A>) -> io::Result<ConnectionStep> {
        if transfer.started {
            // The client has been promised a length this response can no
            // longer deliver. Ending the connection short of it says so.
            self.http.as_mut().expect(NO_SERVE).abort();
            return Ok(ConnectionStep::Close);
        }
        self.respond(&status_response(transfer.allocator(), 500))
    }

    fn respond(&mut self, response: &Response<A>) -> io::Result<ConnectionStep> {
        self.http.as_mut().expect(NO_SERVE).respond(response)?;
        self.state = State::Http;
        Ok(ConnectionStep::Continue)
    }

    fn arm_read(&mut self) -> io::Result<ConnectionStep> {
        let transfer = self.transfer.as_ref().expect("reading requires a transfer");
        // Ask for at least one byte even from an empty file: the first read is
        // also how a directory is told apart from a file.
        let len = transfer.remaining.clamp(1, FILE_CHUNK as u64) as usize;
        transfer.file.pread(&mut self.pread, len, transfer.offset)?;
        self.state = State::Reading;
        Ok(ConnectionStep::Continue)
    }
}

impl<A: Allocator + Clone> Transfer<A> {
    fn allocator(&self) -> A {
        self.request.allocator().clone()
    }
}

impl<A: Allocator + Clone> SlabEntry for Connection<A> {
    fn new_free(next: Option<usize>) -> Self {
        Self {
            state: State::Free { next },
            http: None,
            transfer: None,
            stat: StatCompletion::new(),
            pread: PReadCompletion::new(),
        }
    }

    fn is_free(&self) -> bool {
        matches!(self.state, State::Free { .. })
    }

    fn next_free(&self) -> Option<usize> {
        match self.state {
            State::Free { next } => next,
            _ => None,
        }
    }

    fn release(&mut self, next: Option<usize>) {
        // Dropping the `Serve` closes its socket, and dropping the transfer
        // closes its file.
        *self = Self::new_free(next);
    }
}

/// Builds a response that consists of a status alone, such as an error or a
/// redirect, with the status spelled out as its body.
fn status_response<A: Allocator + Clone>(allocator: A, status: u16) -> Response<A> {
    let response = Response::with_status(allocator.clone(), status)
        .with_header("Content-Type", "text/plain; charset=utf-8");
    let mut body = Vec::new_in(allocator);
    // Writing to a `Vec` never fails.
    let _ = writeln!(body, "{status} {}", response.reason());
    response.with_body(body)
}

/// Maps a failure to open the requested file to the status the client sees.
fn open_status(path: &Path, err: &io::Error) -> u16 {
    match err.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory | io::ErrorKind::InvalidFilename => {
            404
        }
        io::ErrorKind::PermissionDenied => 403,
        _ => {
            eprintln!("open {}: {err}", path.display());
            500
        }
    }
}
