//! Ports for the programs that a test starts. Such a program is told where to listen, so
//! its port is chosen before it is bound, and nobody else may take it in between.
//!
//! What holds: a port is given to one process alone, and by it once. The ports from
//! [`FIRST`] on, below those that the system hands out by itself, are cut into blocks,
//! and a block is the process's that listens on the block's first port, which it does
//! until it ends. Only the block's owner gives out the others. So it is among all that
//! take their ports here, of other crates and other runs too. A port that somebody else
//! listens on is passed over.

use std::collections::BTreeSet;
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::ops::Range;
use std::sync::{LazyLock, Mutex};

/// The first block's first port.
const FIRST: u16 = 10_000;
/// How many ports a block has.
const BLOCK: u16 = 64;
/// How many blocks there are: up to port 20 000, from where on
/// `scripts/test-coordinator.sh` picks its containers' ports.
const BLOCKS: u16 = 156;

/// What one taker gives out.
struct Ports {
    /// Listening on the first port of each block that is its own.
    owned: Vec<TcpListener>,
    /// Those of its last block that it has not given yet.
    left: Range<u16>,
    /// The block that it tries next.
    next: u16,
}

impl Ports {
    /// Those of a taker that tries the block of `number` first.
    fn from(number: u32) -> Ports {
        let next = u16::try_from(number % u32::from(BLOCKS)).expect("a block");
        Ports {
            owned: Vec::new(),
            left: 0..0,
            next,
        }
    }

    fn free(&mut self) -> SocketAddr {
        loop {
            if let Some(port) = self.left.find(|port| listen(*port).is_some()) {
                return SocketAddr::from((Ipv4Addr::LOCALHOST, port));
            }
            self.own_another();
        }
    }

    /// The next block that is nobody's made its own.
    fn own_another(&mut self) {
        let mut blocks = (self.next..BLOCKS).chain(0..self.next);
        let owned = blocks.find_map(|block| Some((block, listen(FIRST + block * BLOCK)?)));
        let (block, listener) = owned.expect("a block that is nobody's");
        self.owned.push(listener);
        self.next = (block + 1) % BLOCKS;
        let first = FIRST + block * BLOCK;
        self.left = first + 1..first + BLOCK;
    }
}

/// `port` listened on; none where somebody does already.
fn listen(port: u16) -> Option<TcpListener> {
    TcpListener::bind((Ipv4Addr::LOCALHOST, port)).ok()
}

/// An address that nothing listens on, and that no other test is given.
pub fn free() -> SocketAddr {
    static PORTS: LazyLock<Mutex<Ports>> =
        LazyLock::new(|| Mutex::new(Ports::from(std::process::id())));
    PORTS.lock().expect("there are blocks enough").free()
}

/// Why: tests run beside each other, each in a process of its own and of several runs
/// at once, and nothing keeps two from beginning at one number. Given one port, the
/// program of one of them could not listen, and its test would wait for it in vain.
/// More are taken than a block has, so that the next block is not shared either.
#[test]
fn two_that_begin_at_one_number_are_given_different_ports() {
    let mut takers = [Ports::from(7), Ports::from(7)];
    let mut given = BTreeSet::new();
    for _ in 0..=BLOCK {
        for taker in &mut takers {
            let at = taker.free();
            assert!(given.insert(at), "{at} is given twice");
        }
    }
}
