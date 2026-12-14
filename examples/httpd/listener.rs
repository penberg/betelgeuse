use std::io;
use std::net::SocketAddr;

use betelgeuse::{AcceptCompletion, IO, IOSocket};

pub enum ListenerStep {
    Accepted(Box<dyn IOSocket>),
    Idle,
}

pub struct Listener {
    socket: Box<dyn IOSocket>,
    accept_completion: AcceptCompletion,
}

impl Listener {
    /// Binds the listening socket.
    ///
    /// Nothing is submitted here. The backend keeps a raw pointer to an armed
    /// completion, and the listener is still going to be moved into the
    /// server that owns it, so the accept is armed by `step()`.
    pub fn start(io: &impl IO, addr: SocketAddr) -> io::Result<Self> {
        let socket = io.socket()?;
        socket.bind(addr)?;
        Ok(Self {
            socket,
            accept_completion: AcceptCompletion::new(),
        })
    }

    pub fn step(&mut self) -> io::Result<ListenerStep> {
        let result = self.accept_completion.take_result();
        // Arm the next accept before looking at this one, so that a failed
        // accept does not leave the listener deaf.
        if self.accept_completion.is_idle() {
            self.arm_accept()?;
        }
        match result {
            Some(result) => result.map(ListenerStep::Accepted),
            None => Ok(ListenerStep::Idle),
        }
    }

    fn arm_accept(&mut self) -> io::Result<()> {
        self.socket.accept(&mut self.accept_completion)
    }
}
