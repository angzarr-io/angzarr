//! Who closes a store (the owner's ruling, 2026-12-16): the host closes
//! what it opened, so the App never closes a store the host handed it,
//! and a [`Stores`] that opens stores itself closes those. Which stores a
//! start resumes is the builder's setting, by default those the set names.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use angzarr_embedded::v1::{Cover, EventPage, Snapshot, Uuid};
use angzarr_embedded::{
    EventStore, ListStreams, Position, PositionKey, PositionStore, Processed, Registry, Sampled,
    SnapshotStore, StoreError, StreamRef, Timestamp, Write, Written,
};
use angzarr_ports::contract::{append, main_stream, page};
use angzarr_ports::memory::MemoryStore;
use angzarr_store_sqlite::SqliteStore;
use test_dir::TestDir;

use super::Stores;
use crate::App;

/// A store per tenant, each a [`MemoryStore`] opened at its first use, as
/// a [`Stores`] that opens its own stores does, and closed by the set's
/// close: every open and every close recorded. `on_close` is told when
/// the set closes.
#[derive(Clone, Default)]
pub(crate) struct Opening {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    at_start: Vec<String>,
    open: Mutex<BTreeMap<String, Arc<MemoryStore>>>,
    opened: Mutex<Vec<String>>,
    closed: Mutex<Vec<String>>,
    closes: AtomicUsize,
    on_close: Option<Box<dyn Fn() + Send + Sync>>,
}

impl Opening {
    /// Naming `keys` to resume at start ([`Stores::at_start`]).
    pub(crate) fn resuming(keys: &[&str]) -> Opening {
        Opening {
            inner: Arc::new(Inner {
                at_start: keys.iter().map(|k| k.to_string()).collect(),
                ..Inner::default()
            }),
        }
    }

    /// Telling `on_close` when the set closes.
    pub(crate) fn on_close(on_close: impl Fn() + Send + Sync + 'static) -> Opening {
        Opening {
            inner: Arc::new(Inner {
                on_close: Some(Box::new(on_close)),
                ..Inner::default()
            }),
        }
    }

    /// Each key whose store was opened, at its first open, in order.
    pub(crate) fn opened(&self) -> Vec<String> {
        lock(&self.inner.opened).clone()
    }

    /// Each key whose store the set's close closed.
    pub(crate) fn closed(&self) -> Vec<String> {
        lock(&self.inner.closed).clone()
    }

    /// How many times the set was closed.
    pub(crate) fn closes(&self) -> usize {
        self.inner.closes.load(Ordering::SeqCst)
    }
}

fn lock<T>(held: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    held.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Stores for Opening {
    type Key = String;
    type Store = Arc<MemoryStore>;

    async fn store(&self, key: &String) -> Result<Arc<MemoryStore>, StoreError> {
        let mut open = lock(&self.inner.open);
        let store = open.entry(key.clone()).or_insert_with(|| {
            lock(&self.inner.opened).push(key.clone());
            Arc::default()
        });
        Ok(Arc::clone(store))
    }

    fn named(&self, key: &String) -> String {
        format!("tenant {key}")
    }

    fn at_start(&self) -> Vec<String> {
        self.inner.at_start.clone()
    }

    async fn close_opened(self) -> Result<(), StoreError> {
        self.inner.closes.fetch_add(1, Ordering::SeqCst);
        if let Some(on_close) = &self.inner.on_close {
            on_close();
        }
        let open = std::mem::take(&mut *lock(&self.inner.open));
        lock(&self.inner.closed).extend(open.into_keys());
        Ok(())
    }
}

/// A host's store in memory with a close of its own, counted: what the
/// App would have to call to close it. Once closed it refuses every
/// write, so a close nobody counted would still show.
#[derive(Default)]
struct Closable {
    store: MemoryStore,
    closes: AtomicUsize,
}

impl Closable {
    /// The host's close.
    async fn close(&self) {
        self.closes.fetch_add(1, Ordering::SeqCst);
    }

    fn closes(&self) -> usize {
        self.closes.load(Ordering::SeqCst)
    }
}

impl EventStore for Closable {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        match self.closes() {
            0 => self.store.write(write).await,
            _ => Err(StoreError::Lost {
                cause: angzarr_ports::Cause::new("x-closed", []),
            }),
        }
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<angzarr_ports::Slice, StoreError> {
        self.store.read(stream, from, to).await
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<angzarr_ports::Head, StoreError> {
        self.store.head(stream).await
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: angzarr_ports::Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.store.find_command(stream, command_id).await
    }

    async fn probe(&self) -> Result<(), StoreError> {
        self.store.probe().await
    }

    async fn covers(
        &self,
        aggregate: &str,
    ) -> Result<Vec<angzarr_embedded::v1::Cover>, StoreError> {
        self.store.covers(aggregate).await
    }

    fn name(&self) -> &str {
        "closable"
    }
}

impl SnapshotStore for Closable {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.store.read_snapshot(stream).await
    }

    async fn read_reactor_state(
        &self,
        key: PositionKey<'_>,
    ) -> Result<angzarr_ports::ReactorState, StoreError> {
        self.store.read_reactor_state(key).await
    }
}

impl PositionStore for Closable {
    async fn position(&self, key: PositionKey<'_>) -> Result<Position, StoreError> {
        self.store.position(key).await
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, Position, Vec<angzarr_embedded::LetterId>)>, StoreError> {
        self.store.waiting(handler).await
    }
}

impl Processed for Closable {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.store.processed(handler).await
    }
}

impl ListStreams for Closable {
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.store.list_streams(aggregate).await
    }
}

impl angzarr_embedded::CommitNotify for Closable {
    fn next_commit(&self) -> angzarr_embedded::angzarr_ports::CommitWait {
        self.store.next_commit()
    }

    fn follow(&self) -> angzarr_embedded::angzarr_ports::Follower {
        self.store.follow()
    }
}

impl angzarr_embedded::Outbox for Closable {
    async fn pending(
        &self,
        limit: usize,
    ) -> Result<Vec<angzarr_embedded::OutboxEntry>, StoreError> {
        angzarr_embedded::Outbox::pending(&self.store, limit).await
    }

    async fn clear(
        &self,
        owner: &str,
        ids: &[angzarr_embedded::angzarr_ports::Uuid],
    ) -> Result<u64, StoreError> {
        angzarr_embedded::Outbox::clear(&self.store, owner, ids).await
    }
}

impl angzarr_embedded::angzarr_ports::Changes for Closable {
    async fn changes_cursor(
        &self,
    ) -> Result<angzarr_embedded::angzarr_ports::ChangeCursor, StoreError> {
        self.store.changes_cursor().await
    }

    async fn changed_since(
        &self,
        since: &angzarr_embedded::angzarr_ports::ChangeCursor,
        limit: usize,
    ) -> Result<angzarr_embedded::angzarr_ports::Changed, StoreError> {
        self.store.changed_since(since, limit).await
    }
}

impl angzarr_embedded::angzarr_ports::FeedCursors for Closable {
    async fn feed_cursor(
        &self,
        key: &str,
    ) -> Result<Option<angzarr_embedded::angzarr_ports::ChangeCursor>, StoreError> {
        self.store.feed_cursor(key).await
    }

    async fn keep_feed_cursor(
        &self,
        key: &str,
        cursor: &angzarr_embedded::angzarr_ports::ChangeCursor,
    ) -> Result<(), StoreError> {
        self.store.keep_feed_cursor(key, cursor).await
    }
}

fn sampled() -> Sampled {
    Sampled {
        now: Timestamp {
            seconds: 1,
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x71; 16]),
    }
}

/// The size of the file beside `db` named with `suffix` (its `-wal`), 0
/// when there is none.
fn beside(db: &std::path::Path, suffix: &str) -> u64 {
    let mut name = db.as_os_str().to_owned();
    name.push(suffix);
    crate::disk::metadata(name).map(|m| m.len).unwrap_or(0)
}

/// Why: the owner's ruling (2026-12-16): the host closes what it opened.
/// A host hands the App an `Arc` of its SQLite store and keeps one; the
/// App's shutdown leaves it open (its WAL still there, a write still
/// lands), and the host's own close then checkpoints it, so the file is
/// whole on its own. A store held elsewhere is never reported closed
/// while it is open.
#[tokio::test(flavor = "multi_thread")]
async fn a_host_closes_its_store_itself_after_the_app_shut_down() {
    let dir = TestDir::new("angzarr-host-stores");
    let path = dir.join("host.db");
    let connections = angzarr_store_sqlite::connect::to_write(&path, &Default::default())
        .await
        .unwrap();
    let store = Arc::new(SqliteStore::over(connections));
    let app = App::builder(Arc::clone(&store), Registry::new())
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the app starts");
    append(&*store, main_stream("table", 1), 0, &[page(0, 1)])
        .await
        .unwrap();
    assert!(beside(&path, "-wal") > 0, "the store writes ahead");
    let shutdown = app.shutdown(std::time::Duration::ZERO).await;
    assert_eq!(shutdown.stores, Ok(()));
    assert!(beside(&path, "-wal") > 0, "the App closed nothing");
    append(&*store, main_stream("table", 1), 1, &[page(1, 1)])
        .await
        .expect("the host's store is still open");
    store.close().await.expect("the host closes it");
    assert_eq!(beside(&path, "-wal"), 0, "checkpointed and removed");
}

/// Why: the owner's ruling (2026-12-16; CLAUDE.md: where a resource is the
/// contract, a test counts it): nothing in the App closes a store the
/// host handed it, not its start, its calls, its resume or its shutdown.
/// The host's own close is the one counted, and the store refuses a write
/// only after it.
#[tokio::test(flavor = "multi_thread")]
async fn nothing_in_the_app_closes_a_hosts_store() {
    let store = Arc::new(Closable::default());
    let app = App::builder(Arc::clone(&store), Registry::new())
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the app starts");
    app.resume_in(&(), &sampled()).await.expect("resumed");
    let shutdown = app.shutdown(std::time::Duration::ZERO).await;
    assert_eq!(shutdown.stores, Ok(()));
    assert_eq!(store.closes(), 0, "the App closed it");
    append(&*store, main_stream("table", 1), 0, &[page(0, 1)])
        .await
        .expect("still open after the shutdown");
    store.close().await;
    assert_eq!(store.closes(), 1, "the host's close");
}

/// Why: readiness names a store by the name it gives itself (decision
/// 14.164): one store handed over as an `Arc` is named by the store's own
/// name, a file's path for SQLite, not by anything the App makes up.
#[test]
fn one_store_is_named_by_its_own_name() {
    let store = Arc::new(Closable::default());
    assert_eq!(store.named(&()), "closable");
    let memory = Arc::new(MemoryStore::new());
    assert_eq!(memory.named(&()), angzarr_ports::memory::MEMORY_STORE);
}

/// Why: the owner's ruling (2026-12-16): which stores a start resumes is
/// the builder's setting. By default those the set names; a host naming
/// others has those resumed; a host that resumes nothing (a one-shot
/// command line) has its start open no store, so it reads nothing at
/// start.
#[tokio::test(flavor = "multi_thread")]
async fn the_builder_says_which_stores_a_start_resumes() {
    let cases: [(Option<Vec<&str>>, Vec<&str>); 3] = [
        (None, vec!["a", "b"]),
        (Some(vec!["b"]), vec!["b"]),
        (Some(vec![]), vec![]),
    ];
    for (resumed, opened) in cases {
        let stores = Opening::resuming(&["a", "b"]);
        let mut builder =
            App::builder(stores.clone(), Registry::new()).spawn_on(crate::counted::current());
        if let Some(keys) = &resumed {
            builder = builder.resume_at_start(keys.iter().map(|k| k.to_string()));
        }
        let app = builder.start().await.expect("the app starts");
        assert_eq!(stores.opened(), opened, "{resumed:?}");
        assert!(app.resumed().is_empty());
        app.shutdown(std::time::Duration::ZERO).await;
    }
}

/// Why: the owner's ruling (2026-12-16): a [`Stores`] that opens stores
/// itself (lazily, per tenant) still closes them at the App's shutdown,
/// those opened at start and those opened on a call alike, once.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_set_closes_the_stores_it_opened() {
    let stores = Opening::resuming(&["a"]);
    let app = App::builder(stores.clone(), Registry::new())
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the app starts");
    app.resume_in(&"b".to_string(), &sampled())
        .await
        .expect("b opened on a call");
    assert!(stores.closed().is_empty(), "open while the App runs");
    let shutdown = app.shutdown(std::time::Duration::ZERO).await;
    assert_eq!(shutdown.stores, Ok(()));
    assert_eq!(stores.closes(), 1);
    assert_eq!(stores.closed(), ["a", "b"]);
}
