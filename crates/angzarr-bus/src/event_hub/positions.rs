//! [`Positions`]: where one handler stands, and why it is not moving.

use std::sync::Arc;

use angzarr_ports::{
    BoxFuture, EventStore, Mark, MaybeSend, MaybeSync, Position, PositionKey, PositionStore,
    StoreError, Write,
};

use super::StreamKey;

/// Where one handler stands on each stream: the one thing asked, whoever asks
/// and wherever the handler's record is kept (its event store, a projector's
/// own database, memory). It is one handler's: whose, was settled when the
/// handler was registered.
pub trait Positions: MaybeSend + MaybeSync {
    /// The handler's position on `stream`, and its waiting mark there. What
    /// was never written is the default.
    fn position<'a>(&'a self, stream: &'a StreamKey)
        -> BoxFuture<'a, Result<Position, StoreError>>;

    /// Every stream the handler waits on: those with a waiting mark, and no
    /// other. It costs what waits, not what was handled.
    fn waiting(&self) -> BoxFuture<'_, Result<Vec<WaitingStream>, StoreError>>;

    /// Save `marks` in one write, all of them or none: each lands only where
    /// the position is still the one it expects
    /// ([`StoreError::PositionMoved`] otherwise). What the hub writes of its
    /// own: a mark, or a position moved past what no handler is handed. A
    /// handler's step writes its own ([`Book::mark`](super::Book::mark)).
    fn save<'a>(&'a self, marks: &'a [Mark<'a>]) -> BoxFuture<'a, Result<(), StoreError>>;
}

/// One stream a handler waits on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaitingStream {
    /// The stream.
    pub stream: StreamKey,
    /// Where the handler is on it, and why it waits.
    pub position: Position,
    /// Whether a dead letter parks it: a person is awaited, and it is tried
    /// again only once released.
    pub parked: bool,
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
    fn position<'a>(
        &'a self,
        stream: &'a StreamKey,
    ) -> BoxFuture<'a, Result<Position, StoreError>> {
        Box::pin(self.store.position(PositionKey {
            handler: &self.handler,
            stream: stream.at(),
        }))
    }

    fn waiting(&self) -> BoxFuture<'_, Result<Vec<WaitingStream>, StoreError>> {
        Box::pin(async move {
            let waiting = self.store.waiting(&self.handler).await?.into_iter();
            waiting
                .map(|(stream, position, letters)| {
                    Ok(WaitingStream {
                        stream: StreamKey::try_from(&stream)?,
                        position,
                        parked: !letters.is_empty(),
                    })
                })
                .collect()
        })
    }

    fn save<'a>(&'a self, marks: &'a [Mark<'a>]) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            self.store.write(Write::marks(&self.handler, marks)).await?;
            Ok(())
        })
    }
}
