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
    pub fn start(io: &impl IO, addr: SocketAddr) -> io::Result<Self> {
        let socket = io.socket()?;
        socket.bind(addr)?;
        Ok(Self {
            socket,
            accept_completion: AcceptCompletion::new(),
        })
    }

    pub fn step(&mut self) -> io::Result<ListenerStep> {
        let step = match self.accept_completion.take_result() {
            Some(result) => ListenerStep::Accepted(result?),
            None => ListenerStep::Idle,
        };
        if self.accept_completion.is_idle() {
            self.arm_accept()?;
        }
        Ok(step)
    }

    fn arm_accept(&mut self) -> io::Result<()> {
        self.socket.accept(&mut self.accept_completion)
    }
}
