//! The shared handles and the read-side capabilities (coordinator slice C1):
//! `Arc<T>` forwards the opt-in ports a reader holds
//! (`ReadUntilTime`, `Watch`, `ReadStore`), `dyn DynReadUntilTime`
//! is `ReadUntilTime`, `EventRead` is the read half of `EventStore` (a
//! handle with no `write` is one).
//!
//! Run over `MemoryStore`. The `Arc` tests re-run the ports' own contract
//! on `Arc<MemoryStore>`: a forwarding that answers anything else than its
//! target fails the suite itself.

#![cfg(not(target_arch = "wasm32"))]

#[cfg(not(all(feature = "contract", feature = "memory", feature = "faulty")))]
compile_error!("run `just test` (every feature)");

use std::sync::Arc;

use angzarr_ports::angzarr_proto::v1::Cover;
use angzarr_ports::contract::{self, at, correlated, main_stream, page};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    DynReadUntilTime, EventRead, EventStore, Head, ReadUntilTime, Slice, StoreError, StreamRef,
    Write,
};

// ------------------------------------------------------------ Arc forwards

#[tokio::test]
async fn arc_forwards_read_until_time() {
    contract::read_until_time_is_the_prefix_recorded_by_then(Arc::new(MemoryStore::new())).await;
}

/// The token is the target's own: a watcher through one `Arc` sees what a
/// writer through another commits, and no commit leaves it unchanged.
#[tokio::test]
async fn arc_forwards_watch_change_token() {
    contract::a_change_token_changes_when_its_own_store_commits(Arc::new(MemoryStore::new())).await;
    let a = Arc::new(MemoryStore::new());
    contract::a_change_token_changes_when_another_handle_commits((a.clone(), a)).await;
}

/// The hand-over is the target's own, through an `Arc` and as `dyn
/// CommitNotify`: a follower of a signal nothing commits on would hear of
/// nothing.
#[tokio::test]
async fn arc_and_dyn_forward_commit_follow() {
    contract::a_follower_misses_no_commit_after_it_attached(Arc::new(MemoryStore::new())).await;
    let store = MemoryStore::new();
    let pushing: Arc<dyn angzarr_ports::CommitNotify> = Arc::new(store.clone());
    let mut follower = pushing.follow();
    let s = contract::main_stream("account", 1);
    contract::append(&store, s, 0, &[contract::page(0, 1)])
        .await
        .unwrap();
    let handed = follower.next().await;
    assert_eq!(handed.len(), 1, "{handed:?}");
}

/// The push is the target's own: a wait through one `Arc` is woken by a
/// commit through another, and `dyn CommitNotify` is the port as it is.
#[tokio::test]
async fn arc_and_dyn_forward_commit_notify() {
    contract::a_commit_wakes_a_wait_armed_before_it(Arc::new(MemoryStore::new())).await;
    let a = Arc::new(MemoryStore::new());
    contract::a_commit_through_another_handle_wakes_a_wait((a.clone(), a)).await;
    let store = MemoryStore::new();
    let pushing: Arc<dyn angzarr_ports::CommitNotify> = Arc::new(store.clone());
    let wait = pushing.next_commit();
    contract::append(&store, main_stream("account", 1), 0, &[page(0, 1)])
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(300), wait)
        .await
        .expect("the commit wakes the wait through dyn");
}

/// Why: a read unit begun through the shared handle is the store's own,
/// one moment through any handle: a write through another `Arc` after it
/// began is not seen in it.
#[tokio::test]
async fn arc_forwards_read_store() {
    let a = Arc::new(MemoryStore::new());
    contract::a_read_unit_sees_the_store_as_it_began((a.clone(), a)).await;
    let b = Arc::new(MemoryStore::new());
    contract::a_read_unit_heads_and_snapshots_as_it_began((b.clone(), b)).await;
}

// ------------------------------------------------------- dyn is the trait

/// A generic reader, which is all `dyn` must satisfy.
async fn until<R: ReadUntilTime + ?Sized>(r: &R, s: StreamRef<'_>) -> Slice {
    r.read_until_time(s, at(0)).await.unwrap()
}

#[tokio::test]
async fn dyn_read_until_time_implements_the_base_trait() {
    let store = MemoryStore::new();
    let s = main_stream("account", 1);
    let pages = [correlated(0, 1, 7), correlated(1, 2, 8)];
    contract::append(&store, s, 0, &pages).await.unwrap();
    let t: Arc<dyn DynReadUntilTime> = Arc::new(store);
    let slice = until(&*t, s).await;
    assert_eq!(slice.pages, [correlated(0, 1, 7)]);
    assert_eq!(until(&t, s).await, slice);
}

// --------------------------------------------------------------- EventRead

/// What a reader does with nothing but `EventRead`.
async fn read_all<R: EventRead + ?Sized>(r: &R, s: StreamRef<'_>) -> (Slice, Head, Vec<Cover>) {
    let slice = r.read(s, 0, None).await.unwrap();
    let head = r.head(s).await.unwrap();
    let covers = r.covers(s.aggregate).await.unwrap();
    (slice, head, covers)
}

#[tokio::test]
async fn an_event_store_is_an_event_read() {
    let store = MemoryStore::new();
    let s = main_stream("account", 1);
    let pages = [page(0, 1), page(1, 2)];
    contract::append(&store, s, 0, &pages).await.unwrap();
    let (slice, head, covers) = read_all(&store, s).await;
    assert_eq!(slice.pages, pages);
    assert_eq!(head.next_sequence, 2);
    assert_eq!(covers, [s.to_cover()]);
    // the shared handle is a store, so a reader too
    let shared = Arc::new(store);
    assert_eq!(read_all(&shared, s).await.0.pages, pages);
    // a range and an absent stream read as the store's own do
    assert_eq!(
        EventRead::read(&shared, s, 1, Some(2)).await.unwrap().pages,
        [page(1, 2)]
    );
    assert_eq!(
        EventRead::head(&shared, main_stream("account", 9))
            .await
            .unwrap(),
        Head::default()
    );
}

/// The blanket forwards `head` to the store's own, which may answer it
/// without reading: a store that overrides `head` is asked, not bypassed.
#[tokio::test]
async fn an_event_read_head_is_the_stores_own_head() {
    struct Marked(MemoryStore);
    impl EventStore for Marked {
        async fn write(&self, write: Write<'_>) -> Result<angzarr_ports::Written, StoreError> {
            EventStore::write(&self.0, write).await
        }
        async fn read(
            &self,
            stream: StreamRef<'_>,
            from: u64,
            to: Option<u64>,
        ) -> Result<Slice, StoreError> {
            EventStore::read(&self.0, stream, from, to).await
        }
        async fn head(&self, _stream: StreamRef<'_>) -> Result<Head, StoreError> {
            Ok(Head {
                next_sequence: 41,
                last_recorded_at: None,
            })
        }
        async fn find_command(
            &self,
            stream: StreamRef<'_>,
            id: angzarr_ports::Uuid,
        ) -> Result<Vec<angzarr_ports::angzarr_proto::v1::EventPage>, StoreError> {
            EventStore::find_command(&self.0, stream, id).await
        }
        async fn probe(&self) -> Result<(), StoreError> {
            EventStore::probe(&self.0).await
        }

        async fn covers(
            &self,
            aggregate: &str,
        ) -> Result<Vec<angzarr_ports::angzarr_proto::v1::Cover>, StoreError> {
            EventStore::covers(&self.0, aggregate).await
        }

        async fn open_streams(
            &self,
            hearer: &str,
            after: Option<StreamRef<'_>>,
            limit: usize,
        ) -> Result<Vec<(angzarr_ports::angzarr_proto::v1::Cover, u64)>, StoreError> {
            self.0.open_streams(hearer, after, limit).await
        }

        async fn waiting(
            &self,
            stream: StreamRef<'_>,
            hearer: &str,
            from: u64,
            limit: usize,
        ) -> Result<Vec<u64>, StoreError> {
            self.0.waiting(stream, hearer, from, limit).await
        }

        async fn backlog(
            &self,
            hearers: &[&str],
        ) -> Result<Vec<angzarr_ports::Backlog>, StoreError> {
            self.0.backlog(hearers).await
        }
    }
    let marked = Marked(MemoryStore::new());
    let head = EventRead::head(&marked, main_stream("account", 1))
        .await
        .unwrap();
    assert_eq!(head.next_sequence, 41);
}

/// A handle that can only read: it implements `EventRead` and nothing of
/// `EventStore`'s `write`; the blanket impl does not stand in its way.
struct Window(MemoryStore);

impl EventRead for Window {
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        EventStore::read(&self.0, stream, from, to).await
    }
    async fn covers(
        &self,
        aggregate: &str,
    ) -> Result<Vec<angzarr_ports::angzarr_proto::v1::Cover>, StoreError> {
        EventStore::covers(&self.0, aggregate).await
    }
}

#[tokio::test]
async fn a_read_only_handle_implements_event_read_without_write() {
    let store = MemoryStore::new();
    let s = main_stream("account", 1);
    let pages = [page(0, 1), page(1, 2), page(2, 3)];
    contract::append(&store, s, 0, &pages).await.unwrap();
    let window = Window(store);
    let (slice, head, covers) = read_all(&window, s).await;
    assert_eq!(slice.pages, pages);
    assert_eq!(
        head.next_sequence, 3,
        "the default head is a read of it all"
    );
    assert_eq!(covers, [s.to_cover()]);
}

/// Why: a host shares its store as an `Arc`. One that answered a test write
/// itself, and did not ask the store it shares, would report a full disk
/// writable.
#[tokio::test]
async fn an_arc_forwards_the_probe() {
    use angzarr_ports::faulty::FaultyStore;
    let store = Arc::new(FaultyStore::new(MemoryStore::new()));
    let full = StoreError::unwritable(angzarr_ports::Cause::new("x-disk-full", []));
    store.refuse_writes(Some(full.clone()));
    assert_eq!(EventStore::probe(&store).await, Err(full));
    assert_eq!(store.probes(), 1);
}

/// Why (788): a host wraps its store, and shares it as an `Arc`. Were what the store says of
/// other copies lost on the way, what a copy leaves that is gone would wait for a start; and
/// a store that says nothing must not have every program woken for nobody.
#[test]
fn a_store_handed_on_says_whether_other_copies_use_it() {
    use angzarr_ports::{faulty::FaultyStore, Store};
    let alone = FaultyStore::new(MemoryStore::new());
    let shared = FaultyStore::new(MemoryStore::new()).shared();
    let over = FaultyStore::new(Arc::new(shared.clone()));
    let said = [
        Store::is_shared(&Arc::new(alone)),
        Store::is_shared(&Arc::new(shared)),
        Store::is_shared(&over),
    ];
    assert_eq!(said, [false, true, true]);
}
