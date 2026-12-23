//! A subscription's positions: the record of what its handler has handled,
//! one mark per stream (every sequence below it handled). Where that record
//! lives is the subscription's choice, made at run time, so one bus serves a
//! durable subscription and an ephemeral one side by side.
//!
//! - [`DurablePositions`]: the event store's own positions
//!   ([`PositionStore`](angzarr_ports::PositionStore)), under the subscription's name. They outlive the
//!   process; a policy's or a process manager's is written by its dispatch
//!   in the same write as its outputs (and a process manager's events),
//!   which only a tracker in the store can make atomic.
//! - A subscriber's own: a durable tracker that keeps its marks outside the
//!   store (a projector's database, its view and marks in one transaction).
//!   Its transport starts at its own marks; it is not atomic with outputs,
//!   so projectors only.
//! - [`MemoryPositions`]: in this process only, empty at the start of every
//!   serve. Nothing is written to any store, so a restart (a new process, a
//!   new serve) is handed the whole history again: its handler must be
//!   idempotent. Projectors only.
//!
//! A tracker is a trait object (`Arc<dyn Positions>`) so the choice is a
//! subscription's value and a new tracker (a coordinator-held durable one, a
//! remote one) needs no change to the hub. Its calls return boxed futures
//! for that: one allocation per handled event, beside the store write each
//! already makes, and one per subscription per serve for its
//! [marks](Positions::marks).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use angzarr_ports::{
    BoxFuture, EventStore, Mark, MaybeSend, MaybeSync, Processed, StoreError, StreamRef, Write,
};
use angzarr_proto::v1::Cover;

/// Where a subscription's positions live. See the module.
pub trait Positions: MaybeSend + MaybeSync {
    /// Whether a position can be committed in the same write as a policy's
    /// or a process manager's outputs. Only then may either be served on
    /// it: the hub refuses a policy subscription (a policy's or a process
    /// manager's) on a tracker that cannot. Such a tracker keeps
    /// its marks in the store, so a tracker made again over the same store
    /// lists them ([`Positions::marks`]). A tracker that keeps durable marks
    /// of its own (a projector's database) is not atomic with outputs:
    /// projectors only.
    fn atomic_with_outputs(&self) -> bool;

    /// A serve begins: a tracker that does not outlive it starts empty.
    /// Nothing, by default.
    fn begin(&self) {}

    /// Whether its handler records each of its marks itself, in its own
    /// commit (a projector keeping its own position, decision 14.172): the
    /// hub then records no mark after its handler answered an event
    /// handled, and reads the mark back instead ([`Positions::mark`]),
    /// reporting one not past the event
    /// ([`Anomalous::Unmoved`](crate::Anomalous::Unmoved)); an event its
    /// handler did not handle (dead-lettered and passed) it records as
    /// any ([`Positions::record`]). False, by default.
    fn self_recorded(&self) -> bool {
        false
    }

    /// Move subscription `name`'s mark on `stream` from `moved.0` (the
    /// mark as it read it) to `moved.1`, after its handler answered. 0 forgets the
    /// stream. Conditional: a mark that is no longer `moved.0` (another
    /// instance moved it) is refused [`StoreError::PositionMoved`] and
    /// nothing is recorded.
    fn record<'a>(
        &'a self,
        name: &'a str,
        stream: &'a Cover,
        moved: (u64, u64),
    ) -> BoxFuture<'a, Result<(), StoreError>>;

    /// Every mark subscription `name` holds, one per stream (an edition's
    /// stream apart from main's), none at 0: where its transport starts
    /// each stream ([`Opening::marks`](crate::Opening::marks)). The hub
    /// reads them once per subscription per serve, after
    /// [`Positions::begin`] and before the transport runs, and keeps them
    /// for the run: one read of every stream the subscription ever marked,
    /// held in memory, whatever its scope (the store's tracker: one
    /// `processed` query).
    fn marks<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>>;

    /// Subscription `name`'s mark on `stream` alone, 0 where it holds
    /// none: what a drive ([`Hub::drive`](crate::Hub::drive)) reads of a
    /// stream it is to hand, never every mark. By default, found among
    /// [`Positions::marks`]; a tracker that can read one mark overrides
    /// it.
    fn mark<'a>(
        &'a self,
        name: &'a str,
        stream: &'a Cover,
    ) -> BoxFuture<'a, Result<u64, StoreError>> {
        Box::pin(async move {
            let marks = self.marks(name).await?;
            let found = marks.into_iter().find(|(cover, _)| cover == stream);
            Ok(found.map_or(0, |(_, mark)| mark))
        })
    }
}

/// Positions in the event store's position records. See the module.
pub struct DurablePositions<'s, S> {
    store: Backing<'s, S>,
}

/// The store a [`DurablePositions`] writes: borrowed for a serve, or owned
/// so the tracker is `'static` and can sit behind an `Arc<dyn Positions>`.
enum Backing<'s, S> {
    Borrowed(&'s S),
    Owned(Arc<S>),
}

impl<'s, S> DurablePositions<'s, S> {
    /// Positions in `store`.
    pub fn new(store: &'s S) -> DurablePositions<'s, S> {
        DurablePositions {
            store: Backing::Borrowed(store),
        }
    }

    /// Positions in `store`, owned: a tracker that outlives any borrow.
    pub fn owning(store: Arc<S>) -> DurablePositions<'static, S> {
        DurablePositions {
            store: Backing::Owned(store),
        }
    }

    fn store(&self) -> &S {
        match &self.store {
            Backing::Borrowed(store) => store,
            Backing::Owned(store) => store,
        }
    }
}

impl<S: EventStore + Processed> Positions for DurablePositions<'_, S> {
    fn atomic_with_outputs(&self) -> bool {
        true
    }

    fn record<'a>(
        &'a self,
        name: &'a str,
        stream: &'a Cover,
        (from, to): (u64, u64),
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            let marks = [Mark {
                stream: StreamRef::try_from(stream)?,
                expected: from,
                next: to,
                waiting: None,
            }];
            self.store().write(Write::marks(name, &marks)).await?;
            Ok(())
        })
    }

    fn marks<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
        Box::pin(self.store().processed(name))
    }
}

/// Positions in memory, empty at the start of every serve. See the module.
#[derive(Debug, Default)]
pub struct MemoryPositions {
    marks: Mutex<Held>,
}

/// Each mark held, by subscription and stream: the stream and the mark.
type Held = BTreeMap<(String, Vec<u8>), (Cover, u64)>;

impl MemoryPositions {
    /// No positions.
    pub fn new() -> MemoryPositions {
        MemoryPositions::default()
    }
}

/// A stream as a tracker tells streams apart: aggregate, root and edition.
fn identity(stream: &Cover) -> Vec<u8> {
    let root = stream.root.as_ref().map(|root| root.value.to_vec());
    let mut id = stream.aggregate.clone().into_bytes();
    id.push(0);
    id.extend(root.unwrap_or_default());
    id.push(0);
    id.extend(stream.edition.clone().unwrap_or_default().into_bytes());
    id
}

impl Positions for MemoryPositions {
    fn atomic_with_outputs(&self) -> bool {
        false
    }

    fn begin(&self) {
        self.marks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    fn record<'a>(
        &'a self,
        name: &'a str,
        stream: &'a Cover,
        (from, to): (u64, u64),
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        let mut marks = self.marks.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (name.to_string(), identity(stream));
        let actual = marks.get(&key).map_or(0, |(_, mark)| *mark);
        if actual != from {
            let moved = StoreError::position_moved(name, stream.clone(), from, actual);
            return Box::pin(std::future::ready(Err(moved)));
        }
        match to {
            0 => marks.remove(&key),
            to => marks.insert(key, (stream.clone(), to)),
        };
        Box::pin(std::future::ready(Ok(())))
    }

    fn marks<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
        let marks = self.marks.lock().unwrap_or_else(PoisonError::into_inner);
        let listed = (marks.iter())
            .filter(|((owner, _), _)| owner == name)
            .map(|(_, held)| held.clone())
            .collect();
        Box::pin(std::future::ready(Ok(listed)))
    }
}

#[cfg(test)]
#[path = "positions.test.rs"]
mod tests;
