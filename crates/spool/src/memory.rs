//! [`Memory`]: a queue in one process, for tests and in-process use. Its
//! bodies go through its codec as a Maildir's do, so a body that would not
//! survive a Maildir does not survive it either.
//!
//! A consumer is a `Memory` value ([`Memory::create`], then
//! [`Memory::open`] for each other one); dropping one that holds claims
//! leaves them leftovers, as a process that dies leaves a Maildir's.

use std::collections::{BTreeMap, BTreeSet};
use std::future::{ready, Future};
use std::marker::PhantomData;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;

use crate::{
    name, order, Clock, Codec, Delivery, Guarantee, Json, MaybeSend, Next, Queue, QueueError,
    Settle, Settled, Undecoded, Unreadable, BAD,
};

/// What the errors and the entries set aside call a memory queue.
const MEMORY: &str = "memory";

/// A claimed entry's handle: its sequence, and its claimant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryToken {
    sequence: u64,
    consumer: u64,
}

/// One entry: its envelope's fields, its body as its codec wrote it, and
/// where it stands.
#[derive(Clone, Debug)]
struct Slot {
    key: String,
    ordering_key: Option<String>,
    group: String,
    attempt: u32,
    not_before: u64,
    time: u64,
    payload: Value,
    /// Its claimant, while it is claimed.
    claimed_by: Option<u64>,
}

/// The queue's state, shared by its consumers.
#[derive(Debug)]
struct State {
    guarantee: Guarantee,
    sequence: u64,
    next_consumer: u64,
    /// The consumers not dropped.
    alive: BTreeSet<u64>,
    /// The entries waiting or claimed, by sequence.
    slots: BTreeMap<u64, Slot>,
    /// The entries dead-lettered, by sequence.
    dead: BTreeMap<u64, Slot>,
    /// The entries the codec could not read, by sequence.
    bad: BTreeMap<u64, Slot>,
}

/// A queue in memory, as one consumer (and writer) holds it.
pub struct Memory<M, C = Json> {
    shared: Arc<Mutex<State>>,
    consumer: u64,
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
        let guarantee = order::supported(guarantee)?;
        let state = State {
            guarantee,
            sequence: 0,
            next_consumer: 1,
            alive: BTreeSet::from([0]),
            slots: BTreeMap::new(),
            dead: BTreeMap::new(),
            bad: BTreeMap::new(),
        };
        Ok(Memory {
            shared: Arc::new(Mutex::new(state)),
            consumer: 0,
            guarantee,
            clock,
            codec,
            body: PhantomData,
        })
    }

    /// Another consumer of this queue, refused unless `guarantee` is the
    /// one it was created with.
    pub fn open(&self, guarantee: Guarantee) -> Result<Self, QueueError> {
        let guarantee = order::supported(guarantee)?;
        let mut state = self.state();
        if state.guarantee != guarantee {
            return Err(QueueError::GuaranteeMismatch {
                queue: MEMORY.to_string(),
                stamped: state.guarantee.name().to_string(),
                asked: guarantee.name().to_string(),
            });
        }
        let consumer = state.next_consumer;
        state.next_consumer += 1;
        state.alive.insert(consumer);
        Ok(Memory {
            shared: self.shared.clone(),
            consumer,
            guarantee,
            clock: self.clock.clone(),
            codec: self.codec.clone(),
            body: PhantomData,
        })
    }

    fn put_now(&self, key: &str, ordering_key: Option<&str>, body: &M) -> Result<u64, QueueError> {
        if key.is_empty() {
            return Err(QueueError::KeyEmpty);
        }
        let group = name::group_of(ordering_key)?;
        let payload = self.codec.encode(body)?;
        let time = order::nanos(self.clock.now());
        let mut state = self.state();
        state.sequence += 1;
        let sequence = state.sequence;
        let slot = Slot {
            key: key.to_string(),
            ordering_key: ordering_key.map(str::to_string),
            group,
            attempt: 0,
            not_before: 0,
            time,
            payload,
            claimed_by: None,
        };
        state.slots.insert(sequence, slot);
        Ok(sequence)
    }

    fn try_next_now(&self) -> Result<Option<Next<MemoryToken, M>>, QueueError> {
        let now = order::nanos(self.clock.now());
        let mut state = self.state();
        let leftover = (state.slots.iter())
            .find(|(_, slot)| slot.claimed_by.is_some_and(|c| !state.alive.contains(&c)))
            .map(|(sequence, _)| *sequence);
        if let Some(sequence) = leftover {
            return Ok(Some(self.adopt(&mut state, sequence)));
        }
        let blocked: BTreeSet<String> = (state.slots.values())
            .filter(|slot| slot.claimed_by.is_some())
            .map(|slot| slot.group.clone())
            .collect();
        let waiting = (state.slots.iter())
            .filter(|(_, slot)| slot.claimed_by.is_none())
            .map(|(sequence, slot)| order::Waiting {
                sequence: *sequence,
                group: slot.group.clone(),
                not_before: slot.not_before,
                handle: *sequence,
            })
            .collect();
        Ok(order::next(waiting, &blocked, now)
            .map(|sequence| self.hand(&mut state, sequence, false)))
    }

    /// The leftover `sequence`, claimed by this consumer: delivered again
    /// (at least once) or reported (at most once).
    fn adopt(&self, state: &mut State, sequence: u64) -> Next<MemoryToken, M> {
        let again = self.guarantee == Guarantee::AtLeastOnce;
        if let Some(slot) = state.slots.get_mut(&sequence) {
            slot.attempt += u32::from(again);
        }
        self.hand(state, sequence, !again)
    }

    /// `sequence` claimed by this consumer and decoded: delivered, reported
    /// unconfirmed, or set aside when the codec cannot read it.
    fn hand(&self, state: &mut State, sequence: u64, unconfirmed: bool) -> Next<MemoryToken, M> {
        let Some(slot) = state.slots.get_mut(&sequence) else {
            unreachable!("a sequence chosen under the lock is there")
        };
        slot.claimed_by = Some(self.consumer);
        match self.codec.decode(slot.payload.clone()) {
            Ok(body) => {
                let token = MemoryToken {
                    sequence,
                    consumer: self.consumer,
                };
                let delivery = Delivery {
                    key: slot.key.clone(),
                    ordering_key: slot.ordering_key.clone(),
                    attempt: slot.attempt,
                    sequence,
                    time: order::time_of(slot.time),
                    body,
                };
                if unconfirmed {
                    Next::Unconfirmed(token, delivery)
                } else {
                    Next::Delivery(token, delivery)
                }
            }
            Err(why) => {
                if let Some(mut slot) = state.slots.remove(&sequence) {
                    slot.claimed_by = None;
                    state.bad.insert(sequence, slot);
                }
                let file = format!("{MEMORY}/{BAD}/{sequence}");
                Next::Unreadable(match why {
                    Undecoded::UnknownType { type_url } => {
                        Unreadable::UnknownType { file, type_url }
                    }
                    Undecoded::Undecodable { ext_err_txt } => {
                        Unreadable::Undecodable { file, ext_err_txt }
                    }
                })
            }
        }
    }

    fn settle_now(&self, token: MemoryToken, settle: Settle) -> Result<Settled, QueueError> {
        let now = order::nanos(self.clock.now());
        let mut state = self.state();
        let claimed = (state.slots.get(&token.sequence))
            .is_some_and(|slot| slot.claimed_by == Some(self.consumer));
        if token.consumer != self.consumer || !claimed {
            return Err(QueueError::NotClaimed {
                token: token.sequence.to_string(),
            });
        }
        match order::action(self.guarantee, settle) {
            order::Action::Spend(settled) => {
                state.slots.remove(&token.sequence);
                Ok(settled)
            }
            order::Action::Dead => {
                if let Some(slot) = state.slots.remove(&token.sequence) {
                    state.dead.insert(token.sequence, slot);
                }
                Ok(Settled::DeadLettered)
            }
            order::Action::Hold(after) => {
                if let Some(slot) = state.slots.get_mut(&token.sequence) {
                    slot.claimed_by = None;
                    slot.attempt += 1;
                    slot.not_before = order::not_before(now, after);
                }
                Ok(Settled::Held)
            }
        }
    }
}

impl<M, C> Memory<M, C> {
    /// The shared state, locked (a panic elsewhere does not lose it).
    fn state(&self) -> MutexGuard<'_, State> {
        self.shared.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The keys of the entries dead-lettered, by sequence.
    #[cfg(test)]
    pub(crate) fn dead_keys(&self) -> Vec<String> {
        self.state()
            .dead
            .values()
            .map(|slot| slot.key.clone())
            .collect()
    }
}

/// A consumer dropped is gone: its claims are leftovers.
impl<M, C> Drop for Memory<M, C> {
    fn drop(&mut self) {
        let consumer = self.consumer;
        self.state().alive.remove(&consumer);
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

    fn try_next(
        &self,
    ) -> impl Future<Output = Result<Option<Next<MemoryToken, M>>, QueueError>> + MaybeSend {
        ready(self.try_next_now())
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
