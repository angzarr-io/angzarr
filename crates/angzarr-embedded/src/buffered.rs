//! An ingester's buffer as a hub reads it ([`angzarr_bus::event_hub`]): each line of facts
//! ([`angzarr_ports::buffer`]) in a stream's place, handed on by the outbox's rules. What is
//! done with a fact is [`EventHandler`](crate::EventHandler)'s step.

use std::sync::Arc;

use angzarr_bus::event_hub::{Positions, StreamKey};
use angzarr_ports::buffer::{Buffer, LineFacts};
use angzarr_ports::{
    EventRead, Head, Mark, Pending, PositionKey, Slice, Store, StoreError, StreamRef, Write,
};
use angzarr_proto::v1::Cover;
use angzarr_proto::BoxFuture;

/// The facts of every ingester of a store. See the module.
pub(crate) struct Buffered<S>(pub(crate) Arc<S>);

impl<S: Store + Buffer> EventRead for Buffered<S> {
    /// # Errors
    ///
    /// The store's; and [`StoreError::PositionMoved`] for a fact that is gone since the hub
    /// read where its ingester stands: another copy sent it.
    async fn read(
        &self,
        line: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        let facts = self.0.buffered_facts(line, from, to).await?;
        let first = facts.pages.first().map(|page| page.plain_sequence());
        if first == Some(from) || facts.next_sequence <= from {
            return Ok(slice(facts));
        }
        let ingester = line.aggregate;
        let key = PositionKey {
            handler: ingester,
            stream: line,
        };
        match self.0.position(key).await? {
            stands if stands > from => {
                Err(StoreError::position_moved(ingester, line, from, stands))
            }
            _ => Ok(slice(facts)),
        }
    }

    /// Its next number, and when its last fact was recorded is not said.
    async fn head(&self, line: StreamRef<'_>) -> Result<Head, StoreError> {
        let none = self.0.buffered_facts(line, 0, Some(0)).await?;
        Ok(Head {
            next_sequence: none.next_sequence,
            last_recorded_at: None,
        })
    }

    /// None: a line is no stream, and nobody catches up on it.
    async fn covers(&self, _: &str) -> Result<Vec<Cover>, StoreError> {
        Ok(Vec::new())
    }
}

/// `facts` as a hub reads a stream's events.
fn slice(facts: LineFacts) -> Slice {
    Slice {
        pages: facts.pages,
        last_recorded_at: None,
    }
}

/// Where the ingester `name` stands on each of its lines in `store`.
pub(crate) struct OfLines<S> {
    pub(crate) store: Arc<S>,
    pub(crate) name: String,
}

impl<S: Store + Buffer> Positions for OfLines<S> {
    fn position<'a>(&'a self, line: &'a StreamKey) -> BoxFuture<'a, Result<u64, StoreError>> {
        Box::pin(self.store.position(PositionKey {
            handler: &self.name,
            stream: line.at(),
        }))
    }

    fn open<'a>(
        &'a self,
        after: Option<&'a StreamKey>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
        let after = after.map(StreamKey::at);
        Box::pin(self.store.open_lines(&self.name, after, limit))
    }

    fn save<'a>(&'a self, marks: &'a [Mark<'a>]) -> BoxFuture<'a, Result<(), StoreError>> {
        let sent = Write {
            pending: Pending::Buffer,
            ..Write::marks(&self.name, marks)
        };
        Box::pin(async move { self.store.write(sent).await.map(drop) })
    }
}

#[cfg(test)]
#[path = "buffered.test.rs"]
mod tests;
