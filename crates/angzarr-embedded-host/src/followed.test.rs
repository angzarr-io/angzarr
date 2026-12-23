//! A store whose change feed is counted: how a test holds the App's bus to
//! following a store's change feed (CLAUDE.md: where a resource is the
//! contract, a test counts it). It is SQLite, every port the App and its
//! bus take passed through, and each answer of its feed after a cursor
//! ([`Changes::changed_since`]) counted.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use angzarr_embedded::v1::{Cover, EventPage, Snapshot};
use angzarr_ports::{
    ChangeCursor, ChangeToken, Changed, Changes, CommitNotify, CommitWait, EventStore, FeedCursors,
    Head, ListStreams, Outbox, OutboxEntry, Position, PositionKey, PositionStore, Processed,
    ReadStore, Slice, SnapshotStore, StoreError, StreamRef, Uuid, Watch, Write, Written,
};
use angzarr_store_sqlite::{connect, SqliteStore};

/// A SQLite store in memory whose change feed is counted. See the module.
pub(crate) struct Followed {
    inner: SqliteStore,
    since: Arc<AtomicUsize>,
}

impl Followed {
    /// A fresh SQLite store in memory, counted.
    pub(crate) async fn in_memory() -> Followed {
        let connections = connect::in_memory(&Default::default())
            .await
            .expect("a SQLite store in memory opens");
        Followed {
            inner: SqliteStore::over(connections),
            since: Arc::default(),
        }
    }

    /// How many times its change feed has been asked what changed after a
    /// cursor, counted from now on: shared with the store, which the App
    /// takes.
    pub(crate) fn since(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.since)
    }
}

impl Changes for Followed {
    async fn changes_cursor(&self) -> Result<ChangeCursor, StoreError> {
        self.inner.changes_cursor().await
    }

    async fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> Result<Changed, StoreError> {
        self.since.fetch_add(1, Ordering::SeqCst);
        self.inner.changed_since(since, limit).await
    }
}

/// Its cursors are SQLite's, uncounted: the bus's restart cursor.
impl FeedCursors for Followed {
    async fn feed_cursor(&self, key: &str) -> Result<Option<ChangeCursor>, StoreError> {
        self.inner.feed_cursor(key).await
    }

    async fn keep_feed_cursor(&self, key: &str, cursor: &ChangeCursor) -> Result<(), StoreError> {
        self.inner.keep_feed_cursor(key, cursor).await
    }
}

impl EventStore for Followed {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.inner.write(write).await
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        EventStore::read(&self.inner, stream, from, to).await
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        EventStore::head(&self.inner, stream).await
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.inner.find_command(stream, command_id).await
    }

    async fn probe(&self) -> Result<(), StoreError> {
        EventStore::probe(&self.inner).await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        EventStore::covers(&self.inner, aggregate).await
    }

    fn outbox(&self) -> Option<&dyn angzarr_ports::DynOutbox> {
        self.inner.outbox()
    }
}

impl SnapshotStore for Followed {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        SnapshotStore::read_snapshot(&self.inner, stream).await
    }

    async fn read_reactor_state(
        &self,
        key: PositionKey<'_>,
    ) -> Result<angzarr_ports::ReactorState, StoreError> {
        self.inner.read_reactor_state(key).await
    }
}

impl PositionStore for Followed {
    async fn position(&self, key: PositionKey<'_>) -> Result<Position, StoreError> {
        self.inner.position(key).await
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, Position, Vec<angzarr_embedded::LetterId>)>, StoreError> {
        self.inner.waiting(handler).await
    }
}

impl Outbox for Followed {
    async fn pending(&self, limit: usize) -> Result<Vec<OutboxEntry>, StoreError> {
        self.inner.pending(limit).await
    }

    async fn clear(&self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        self.inner.clear(owner, ids).await
    }
}

impl Processed for Followed {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.inner.processed(handler).await
    }
}

impl ListStreams for Followed {
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.inner.list_streams(aggregate).await
    }
}

impl ReadStore for Followed {
    type Reads<'s> = <SqliteStore as ReadStore>::Reads<'s>;

    async fn begin_read(&self) -> Result<Self::Reads<'_>, StoreError> {
        self.inner.begin_read().await
    }
}

impl Watch for Followed {
    async fn change_token(&self) -> Result<ChangeToken, StoreError> {
        self.inner.change_token().await
    }
}

impl CommitNotify for Followed {
    fn next_commit(&self) -> CommitWait {
        self.inner.next_commit()
    }

    fn follow(&self) -> angzarr_ports::Follower {
        self.inner.follow()
    }
}
