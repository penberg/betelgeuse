use std::{alloc::Allocator, io, net::SocketAddr, path::PathBuf};

use betelgeuse::{IOHandle, IOSocket, slab::Slab};

use crate::connection::{Connection, ConnectionStep};
use crate::listener::{Listener, ListenerStep};

const MAX_CONNECTIONS: usize = 1024;

pub struct Server<A: Allocator + Clone> {
    allocator: A,
    io: IOHandle,
    root: PathBuf,
    listener: Listener,
    connections: Slab<A, Connection<A>>,
    /// Kind of the last accept failure reported, so that a condition which
    /// persists across ticks (running out of descriptors, say) is logged once.
    accept_error: Option<io::ErrorKind>,
}

impl<A: Allocator + Clone> Server<A> {
    /// Binds `addr` and prepares to serve the files under `root`.
    ///
    /// The server must not be moved once `step()` has been called: the
    /// listener's accept is armed from then on.
    pub fn start(allocator: A, io: IOHandle, addr: SocketAddr, root: PathBuf) -> io::Result<Self> {
        Ok(Self {
            listener: Listener::start(&io, addr)?,
            connections: Slab::new(allocator.clone(), MAX_CONNECTIONS),
            accept_error: None,
            allocator,
            io,
            root,
        })
    }

    pub fn step(&mut self) -> io::Result<()> {
        // A failed accept costs one client its connection, not the server.
        match self.listener.step() {
            Ok(ListenerStep::Accepted(socket)) => {
                self.accept_error = None;
                self.register_connection(socket);
            }
            Ok(ListenerStep::Idle) => {}
            Err(err) => {
                if self.accept_error != Some(err.kind()) {
                    eprintln!("accept failed: {err}");
                    self.accept_error = Some(err.kind());
                }
            }
        }

        for mut conn in self.connections.entries_mut() {
            if let ConnectionStep::Close = conn.step(&self.io, &self.root) {
                conn.release();
            }
        }

        Ok(())
    }

    fn register_connection(&mut self, socket: Box<dyn IOSocket>) {
        let Some(mut conn) = self.connections.acquire_mut() else {
            eprintln!("connection pool exhausted, dropping accepted socket");
            socket.close();
            return;
        };
        // A response is queued whole before it is sent, so there is nothing
        // for Nagle's algorithm to coalesce; it would only delay the tail.
        if let Err(err) = socket.set_nodelay(true) {
            eprintln!("set_nodelay failed: {err}");
        }
        conn.open(self.allocator.clone(), socket);
    }
}
