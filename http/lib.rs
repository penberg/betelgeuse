//! HTTP/1.1 for Betelgeuse.
//!
//! The crate provides the two ends of an HTTP exchange, each as a
//! caller-driven state machine over a Betelgeuse socket. They follow the same
//! model as the rest of the project: nothing advances unless the caller asks.
//!
//! # Client
//!
//! [`Fetch`] performs a single request:
//!
//! ```no_run
//! # #![feature(allocator_api)]
//! # use std::alloc::Global;
//! # use betelgeuse::{IOLoop, io_loop};
//! # use betelgeuse_http::{Fetch, Request};
//! # fn main() -> std::io::Result<()> {
//! let io_loop = io_loop(Global)?;
//! let addr = "127.0.0.1:8080".parse().unwrap();
//! let mut fetch = Fetch::new(Global, &io_loop.io(), addr, Request::get(Global, "/"))?;
//!
//! let response = loop {
//!     if let Some(response) = fetch.step()? {
//!         break response;
//!     }
//!     io_loop.step()?;
//! };
//! println!("{} {}", response.status(), response.body().len());
//! # Ok(())
//! # }
//! ```
//!
//! [`Fetch`] also implements [`betelgeuse::op::StepOp`], so the same request
//! composes with `spawn!`/`io_await!` when a coroutine is more convenient than
//! an explicit state machine.
//!
//! # Server
//!
//! [`Serve`] is the other end: it takes over a socket the caller has accepted
//! and hands back each request as it arrives, for the caller to answer.
//!
//! ```no_run
//! # #![feature(allocator_api)]
//! # use std::alloc::Global;
//! # use betelgeuse::{IOLoop, IOSocket, io_loop};
//! # use betelgeuse_http::{Response, Serve};
//! # fn main() -> std::io::Result<()> {
//! # let io_loop = io_loop(Global)?;
//! # let socket: Box<dyn IOSocket> = unimplemented!();
//! let mut serve = Serve::new(Global, socket);
//!
//! while !serve.is_done() {
//!     if let Some(request) = serve.step()? {
//!         let status = if request.target() == "/" { 200 } else { 404 };
//!         serve.respond(&Response::with_status(Global, status))?;
//!     }
//!     io_loop.step()?;
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Accepting connections and deciding how many to hold is left to the caller,
//! as it is everywhere else in Betelgeuse: a server keeps its `Serve`s wherever
//! it keeps its connections and steps each one every tick.
//!
//! # Scope
//!
//! Plain HTTP/1.1 over TCP. No TLS, no content decoding, no name resolution:
//! the client is given an already-resolved
//! [`SocketAddr`](std::net::SocketAddr).
//!
//! The client makes one request per connection, buffers the response in
//! memory, and does not follow redirects.
//!
//! The server keeps a connection alive across requests and serves pipelined
//! ones in order. It buffers each request in memory, and sends a response
//! either from memory or in pieces the caller supplies as the socket drains.
//! A response is always framed by `Content-Length`; chunked responses and
//! timeouts are not implemented.
//!
//! # Memory
//!
//! Nothing in this crate allocates implicitly. Every type is generic over an
//! [`Allocator`](std::alloc::Allocator) and every buffer it owns is created
//! with an explicit `*_in` constructor, so a caller that runs on an arena, a
//! per-connection pool, or a failure-injecting allocator gets the whole
//! request and response out of it. That extends to text: [`Text`] stands in
//! for [`String`](std::string::String), which is hard-wired to the global
//! allocator.
//!
//! Two allocations remain global, and both belong to somebody else's API: the
//! transfer buffer [`betelgeuse::IOSocket`] moves in and out of the backend on
//! every `send` and `recv`, and whatever [`std::io::Error`] does internally
//! with the message of a protocol failure.

#![feature(allocator_api)]

mod body;
mod fetch;
mod request;
mod response;
mod serve;
mod text;

pub use fetch::Fetch;
pub use request::Request;
pub use response::{Head, Headers, Response};
pub use serve::Serve;
pub use text::Text;
