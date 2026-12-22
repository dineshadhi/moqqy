//! Two endpoints joined in memory, with a simulated clock.
//!
//! Because every layer of moqqy is sans-io, whole sessions can run inside a
//! test without sockets or sleeping. [`Loopback`] moves packets between two
//! endpoints and jumps the clock straight to the next timer when nothing is
//! in flight.

use super::{Endpoint, Transmit};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

/// Decides whether a packet from the first address to the second is
/// delivered. Return false to drop it.
pub type PacketFilter = Box<dyn FnMut(SocketAddr, SocketAddr, &[u8]) -> bool + Send>;

pub struct Loopback {
    pub a: Endpoint,
    pub b: Endpoint,
    pub a_addr: SocketAddr,
    pub b_addr: SocketAddr,
    pub now: Instant,
    /// Return false to drop a packet: `(from, to, bytes)`.
    pub filter: Option<PacketFilter>,
    buf: Vec<u8>,
}

impl Loopback {
    pub fn new(a: Endpoint, a_addr: SocketAddr, b: Endpoint, b_addr: SocketAddr) -> Self {
        Self {
            a,
            b,
            a_addr,
            b_addr,
            now: Instant::now(),
            filter: None,
            buf: Vec::new(),
        }
    }

    fn deliver(&mut self, from_a: bool, t: Transmit) {
        let (from, to) = if from_a {
            (self.a_addr, self.b_addr)
        } else {
            (self.b_addr, self.a_addr)
        };
        if t.destination != to {
            return;
        }
        let data = self.buf[..t.len].to_vec();
        if let Some(f) = &mut self.filter {
            if !f(from, to, &data) {
                return;
            }
        }
        let dst = if from_a { &mut self.b } else { &mut self.a };
        dst.handle_datagram(self.now, from, &data);
    }

    /// Delivers every packet either side wants to send. Returns true if any moved.
    pub fn flush(&mut self) -> bool {
        let mut moved = false;
        loop {
            let mut any = false;
            while let Some(t) = self.a.poll_transmit(self.now, &mut self.buf) {
                self.deliver(true, t);
                any = true;
            }
            while let Some(t) = self.b.poll_transmit(self.now, &mut self.buf) {
                self.deliver(false, t);
                any = true;
            }
            if !any {
                return moved;
            }
            moved = true;
        }
    }

    /// Flushes; if nothing moved, advances the clock to the next timer and
    /// fires it. Returns false when there is nothing left to do.
    pub fn step(&mut self) -> bool {
        if self.flush() {
            return true;
        }
        let next = [self.a.poll_timeout(), self.b.poll_timeout()]
            .into_iter()
            .flatten()
            .min();
        match next {
            Some(t) => {
                // quiche reads the real clock inside `on_timeout`, so a
                // timer only fires once real time has reached it. Wait for
                // it rather than jumping ahead of the wall clock.
                let real = Instant::now();
                if t > real {
                    std::thread::sleep(t - real);
                }
                self.now = self.now.max(t).max(Instant::now());
                self.a.handle_timeout(self.now);
                self.b.handle_timeout(self.now);
                true
            }
            None => false,
        }
    }

    /// Advances the simulated clock without firing timers.
    pub fn advance(&mut self, d: Duration) {
        self.now += d;
    }
}
