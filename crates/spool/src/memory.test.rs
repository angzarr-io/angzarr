//! The memory queue: the conformance suite over it.

use std::sync::{Arc, Mutex, PoisonError};

use super::*;
use crate::contract::Bit;
use crate::fixture::TestClock;

/// The memory queue's built-in test: each create a new queue, kept (by a
/// consumer of its own that never claims) for the next open.
struct MemoryBit {
    clock: Arc<TestClock>,
    last: Mutex<Option<Memory<String>>>,
}

impl MemoryBit {
    fn new() -> MemoryBit {
        MemoryBit {
            clock: TestClock::at(1),
            last: Mutex::new(None),
        }
    }
}

impl Bit for MemoryBit {
    type Q = Memory<String>;

    fn create(&self, guarantee: Guarantee) -> Result<Memory<String>, QueueError> {
        let queue = Memory::create(guarantee, self.clock.clone())?;
        let kept = queue.open(guarantee)?;
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = Some(kept);
        Ok(queue)
    }

    fn open(&self, guarantee: Guarantee) -> Result<Memory<String>, QueueError> {
        let last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        last.as_ref().expect("a queue was created").open(guarantee)
    }

    fn clock(&self) -> &TestClock {
        &self.clock
    }

    fn dead(&self) -> Vec<String> {
        let last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        last.as_ref().expect("a queue was created").dead_keys()
    }
}

crate::queue_contract!(MemoryBit::new());
