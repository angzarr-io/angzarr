//! [`Memory`]: a queue in one process, for tests and in-process use. Its
//! bodies go through its codec as a Maildir's do, so a body that would not
//! survive a Maildir does not survive it either.
//!
//! A consumer is a `Memory` value ([`Memory::create`], then
//! [`Memory::open`] for each other one); dropping one that holds claims
//! leaves them leftovers, as a process that dies leaves a Maildir's.

use std::future::{ready, Future};
use std::marker::PhantomData;
use std::sync::{Arc, Mutex};

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::{Clock, Codec, Guarantee, Json, MaybeSend, Next, Queue, QueueError, Settle, Settled};

/// A claimed entry's handle: its sequence, and its claimant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryToken {
    sequence: u64,
    consumer: u64,
}

/// The queue's state, shared by its consumers.
#[derive(Debug, Default)]
struct State;

/// A queue in memory, as one consumer (and writer) holds it.
pub struct Memory<M, C = Json> {
    shared: Arc<Mutex<State>>,
    guarantee: Guarantee,
    clock: Arc<dyn Clock>,
    codec: C,
    body: PhantomData<fn() -> M>,
}

impl<M: Serialize + DeserializeOwned> Memory<M, Json> {
    /// A new queue under `guarantee`, its bodies serde's JSON, and its
    /// first consumer. `exactly-once` is refused
    /// ([`QueueError::Unsupported`]).
    pub fn create(guarantee: Guarantee, clock: Arc<dyn Clock>) -> Result<Self, QueueError> {
        Memory::create_with(guarantee, clock, Json)
    }
}

impl<M, C: Codec<M> + Clone> Memory<M, C> {
    /// [`Memory::create`], its bodies through `codec`.
    pub fn create_with(
        guarantee: Guarantee,
        clock: Arc<dyn Clock>,
        codec: C,
    ) -> Result<Self, QueueError> {
        let _ = (guarantee, clock, codec);
        unimplemented!("red: Memory::create_with")
    }

    /// Another consumer of this queue, refused unless `guarantee` is the
    /// one it was created with.
    pub fn open(&self, guarantee: Guarantee) -> Result<Self, QueueError> {
        let Memory {
            shared,
            clock,
            codec,
            body,
            ..
        } = self;
        let _ = (shared, clock, codec, body, guarantee);
        unimplemented!("red: Memory::open")
    }

    fn put_now(&self, key: &str, ordering_key: Option<&str>, body: &M) -> Result<u64, QueueError> {
        let _ = (key, ordering_key, body);
        unimplemented!("red: Memory::put")
    }

    fn next_now(&self) -> Result<Option<Next<MemoryToken, M>>, QueueError> {
        unimplemented!("red: Memory::next")
    }

    fn settle_now(&self, token: MemoryToken, settle: Settle) -> Result<Settled, QueueError> {
        let MemoryToken { sequence, consumer } = token;
        let _ = (sequence, consumer, settle);
        unimplemented!("red: Memory::settle")
    }
}

impl<M, C> Memory<M, C> {
    /// The keys of the entries dead-lettered, by sequence.
    #[cfg(test)]
    pub(crate) fn dead_keys(&self) -> Vec<String> {
        unimplemented!("red: Memory::dead_keys")
    }
}

/// Each call does its work when it is called, and its future is ready.
impl<M: MaybeSend, C: Codec<M> + Clone> Queue<M> for Memory<M, C> {
    type Token = MemoryToken;

    fn guarantee(&self) -> Guarantee {
        self.guarantee
    }

    fn put(
        &self,
        key: &str,
        ordering_key: Option<&str>,
        body: &M,
    ) -> impl Future<Output = Result<u64, QueueError>> + MaybeSend {
        ready(self.put_now(key, ordering_key, body))
    }

    fn next(
        &self,
    ) -> impl Future<Output = Result<Option<Next<MemoryToken, M>>, QueueError>> + MaybeSend {
        ready(self.next_now())
    }

    fn settle(
        &self,
        token: MemoryToken,
        settle: Settle,
    ) -> impl Future<Output = Result<Settled, QueueError>> + MaybeSend {
        ready(self.settle_now(token, settle))
    }
}

#[cfg(test)]
#[path = "memory.test.rs"]
mod tests;
