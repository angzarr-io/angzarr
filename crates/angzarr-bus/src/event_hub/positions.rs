//! [`Positions`]: where one handler stands.

use std::sync::Arc;

use angzarr_ports::{
    BoxFuture, EventStore, Mark, MaybeSend, MaybeSync, PositionKey, PositionStore, StoreError,
    Write,
};

use angzarr_proto::v1::Cover;

use super::StreamKey;

/// Where one handler stands on each stream: the one thing asked, whoever asks
/// and wherever the handler's record is kept (its event store, a projector's
/// own database, memory). It is one handler's: whose, was settled when the
/// handler was registered.
pub trait Positions: MaybeSend + MaybeSync {
    /// The handler's position on `stream`: the sequence of the next event it
    /// has to handle there, 0 where nothing was ever written.
    fn position<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<u64, StoreError>>;

    /// The streams on which an event waits for the handler that it was saved with
    /// ([`EventStore::open_streams`]), at most `limit`, after `after` in the store's
    /// order: each with how far that goes. None where nothing keeps that.
    fn open<'a>(
        &'a self,
        after: Option<&'a StreamKey>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>>;

    /// Save `marks` in one write, all of them or none: each lands only where
    /// the position is still the one it expects
    /// ([`StoreError::PositionMoved`] otherwise). For a handler whose step
    /// writes nothing else, or that moves past what it is not handed.
    fn save<'a>(&'a self, marks: &'a [Mark<'a>]) -> BoxFuture<'a, Result<(), StoreError>>;
}

/// `handler`'s [`Positions`] in `store`, its own.
pub fn positions_of<S>(store: Arc<S>, handler: &str) -> Arc<dyn Positions>
where
    S: EventStore + PositionStore + 'static,
{
    Arc::new(InStore {
        store,
        handler: handler.to_string(),
    })
}

/// One handler's records in a store.
struct InStore<S> {
    store: Arc<S>,
    handler: String,
}

impl<S: EventStore + PositionStore> Positions for InStore<S> {
    fn position<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<u64, StoreError>> {
        Box::pin(self.store.position(PositionKey {
            handler: &self.handler,
            stream: stream.at(),
        }))
    }

    fn open<'a>(
        &'a self,
        after: Option<&'a StreamKey>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
        let after = after.map(StreamKey::at);
        Box::pin(self.store.open_streams(&self.handler, after, limit))
    }

    fn save<'a>(&'a self, marks: &'a [Mark<'a>]) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            self.store.write(Write::marks(&self.handler, marks)).await?;
            Ok(())
        })
    }
}
