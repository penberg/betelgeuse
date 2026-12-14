//! Static file HTTP/1.1 server built on Betelgeuse.
//!
//! The first example that uses both halves of the I/O interface at once.
//! `betelgeuse-http` speaks HTTP on the socket; this example supplies the
//! files, read from disk with `stat` and `pread` one completion at a time.
//!
//! - `resource` maps a request target to a path under the document root. It
//!   is pure, so it is unit-tested without a socket or a file.
//! - `connection` is the per-connection state machine: it hands each request
//!   it gets from `Serve` a file, and feeds that file to the response.
//! - `server` owns the listener and a fixed-capacity `Slab` of connections,
//!   and steps every one of them each tick.
//!
//! Run:
//!     cargo run --example httpd -- [ROOT] [ADDR]
//!
//! `ROOT` defaults to the `www/` directory next to this file and `ADDR` to
//! `127.0.0.1:8080`. Then open http://127.0.0.1:8080/ in a browser, or:
//!     curl -i http://127.0.0.1:8080/

#![feature(allocator_api)]

mod connection;
mod listener;
mod resource;
mod server;
#[cfg(test)]
mod tests;

use std::{alloc::Global, io, net::SocketAddr, path::PathBuf, process::ExitCode};

use betelgeuse::{IO, IOLoop, io_loop};

use server::Server;

const DEFAULT_ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/httpd/www");
const DEFAULT_ADDR: &str = "127.0.0.1:8080";

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let root = args.next().unwrap_or_else(|| DEFAULT_ROOT.to_string());
    let addr = args.next().unwrap_or_else(|| DEFAULT_ADDR.to_string());
    if args.next().is_some() {
        eprintln!("usage: httpd [ROOT] [ADDR]");
        return ExitCode::FAILURE;
    }

    match run(&root, &addr) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("httpd failed: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run(root: &str, addr: &str) -> io::Result<()> {
    let addr: SocketAddr = addr
        .parse()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "expected an ip:port address"))?;
    let root = document_root(root)?;

    let allocator = Global;
    let io_loop = io_loop(allocator)?;
    let mut server = Server::start(allocator, io_loop.io(), addr, root.clone())?;
    println!(
        "httpd serving {} on http://{addr} (backend: {})",
        root.display(),
        io_loop.backend_name()
    );

    loop {
        server.step()?;
        io_loop.step()?;
    }
}

/// Resolves the document root once, before the loop starts, so a mistyped
/// path fails at startup rather than as a 404 on every request.
fn document_root(root: &str) -> io::Result<PathBuf> {
    let root = std::fs::canonicalize(root)
        .map_err(|err| io::Error::new(err.kind(), format!("document root {root}: {err}")))?;
    if !root.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::NotADirectory,
            format!("document root {} is not a directory", root.display()),
        ));
    }
    Ok(root)
}
