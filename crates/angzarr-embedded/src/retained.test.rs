//! A write the store's medium refused, kept and retried until it lands,
//! never applied twice, and never retried in place on a store lost or
//! damaged (decision 14.164; C-1188, C-1192, C-1193).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{BoxFuture, Cause, EventStore, StoreError, StreamRef, Uuid, Write};
use angzarr_proto::v1::event_meta::Causation;
use angzarr_proto::v1::{command_cause, ClientCause, CommandCause, EventMeta, EventPage, Sequence};

use super::*;

/// The host's timer, each wait recorded and passed at once, its jitter's
/// every draw 0.5: each wait the backoff's own, moved neither way.
#[derive(Clone, Default)]
struct Waited(Arc<Mutex<Vec<Duration>>>);

impl Time for Waited {
    fn sleep(&self, backoff: Duration) -> BoxFuture<'_, ()> {
        self.0.lock().unwrap().push(backoff);
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.5
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::EPOCH
    }
}

/// gRPC's connection backoff, with no jitter drawn.
const BACKOFF: crate::Backoff = crate::Backoff {
    initial: Duration::from_secs(1),
    multiplier: 1.6,
    max: Duration::from_secs(120),
    jitter: 0.2,
};

fn stream() -> StreamRef<'static> {
    StreamRef::main("order", Uuid::from_bytes([1; 16]))
}

/// The event at `sequence` that command `n` caused.
fn page(sequence: u64, n: u8) -> EventPage {
    EventPage {
        meta: Some(EventMeta {
            causation: Some(Causation::Command(CommandCause {
                command_id: Some(Uuid::from_bytes([n; 16]).into()),
                provenance: Some(command_cause::Provenance::Client(ClientCause {})),
            })),
            ..EventMeta::default()
        }),
        sequence: Some(Sequence::at(sequence)),
        ..EventPage::default()
    }
}

fn full() -> StoreError {
    StoreError::unwritable(Cause::new("x-disk-full", []))
}

/// The sequences stream `stream()` holds in `store`.
async fn landed(store: &FaultyStore<MemoryStore>) -> usize {
    store.read(stream(), 0, None).await.unwrap().pages.len()
}

/// C-1188, decision 14.164 (`health.md` §4): the failed write is the
/// probe. A write the medium refuses is answered as it failed and kept;
/// its retry, on the host's timer and gRPC's backoff (1 s, then 1.6 times
/// longer), redoes it whole until it lands, and nothing is kept after.
#[tokio::test]
async fn a_write_the_medium_refuses_is_kept_and_retried_until_it_lands() {
    let store = Arc::new(FaultyStore::new(MemoryStore::new()));
    store.fail([Fault::Error(full()), Fault::Error(full())]);
    let retention = Retention::new();
    let pages = [page(0, 7)];
    let refused = Retained::new(Arc::clone(&store), &retention)
        .write(Write::append("order", stream(), 0, &pages))
        .await;
    assert_eq!(refused, Err(full()), "its caller is answered as it failed");
    assert_eq!(retention.pending().len(), 1);
    assert!(retention.start_retry());
    assert!(!retention.start_retry(), "one retry at a time");
    let waited = Waited::default();
    retention.retry(&*store, &waited, BACKOFF, None).await;
    assert_eq!(landed(&store).await, 1, "landed once");
    assert!(retention.pending().is_empty());
    assert_eq!(
        *waited.0.lock().unwrap(),
        [Duration::from_secs(1), Duration::from_millis(1600)]
    );
    assert!(!retention.start_retry(), "nothing kept, nothing to start");
}

/// Why (owner ruling, 2026-12-22): a snapshot and a reactor's state are
/// parts of their one write, and so is what its marks say of a wait. A
/// write kept for its medium and redone without them lands events or a
/// position whose state is lost, or a stream no start finds again, which
/// the store would never have done.
#[tokio::test]
async fn a_kept_write_is_redone_with_its_snapshot_and_reactor_state() {
    let store = Arc::new(FaultyStore::new(MemoryStore::new()));
    store.fail([Fault::Error(full()), Fault::Error(full())]);
    let retention = Retention::new();
    let retained = Retained::new(Arc::clone(&store), &retention);
    let snapshot = Snapshot {
        sequence: Some(Sequence::at(0)),
        ..Snapshot::default()
    };
    let pages = [page(0, 7)];
    let appends = Write {
        events: Some(angzarr_ports::Append {
            stream: stream(),
            expected: 0,
            pages: &pages,
            snapshot: Some(&snapshot),
        }),
        ..Write::by("order")
    };
    assert_eq!(retained.write(appends).await, Err(full()));
    let marks = [Mark {
        stream: stream(),
        expected: 0,
        next: 1,
        waiting: Some(angzarr_ports::Waiting::Unfinished),
    }];
    let reacted = Write {
        reactor_state: Some(angzarr_ports::StateWrite {
            stream: stream(),
            expected: 0,
            state: &snapshot,
        }),
        ..Write::marks("order-mailer", &marks)
    };
    assert_eq!(retained.write(reacted).await, Err(full()));
    let waited = Waited::default();
    retention.retry(&*store, &waited, BACKOFF, None).await;
    assert_eq!(landed(&store).await, 1, "its events landed");
    let key = PositionKey {
        handler: "order-mailer",
        stream: stream(),
    };
    let held = store.inner();
    let position = held.position(key).await.unwrap();
    assert_eq!(position.next, 1, "its position landed");
    let owed = Some(angzarr_ports::Waiting::Unfinished);
    assert_eq!(position.waiting, owed, "with what it waits on");
    let kept = held.read_snapshot(stream()).await;
    assert_eq!(kept, Ok(Some(snapshot.clone())), "its snapshot with them");
    let kept = held.read_reactor_state(key).await.unwrap();
    assert_eq!(kept.state, Some(snapshot), "the reactor's state with it");
}

/// C-1188: the caller resends the command it was answered UNAVAILABLE for;
/// the resend lands first. The kept write, retried, finds the command
/// landed and is dropped: the events are never applied twice.
#[tokio::test]
async fn a_kept_write_whose_command_landed_by_its_resend_is_dropped() {
    let store = Arc::new(FaultyStore::new(MemoryStore::new()));
    store.fail([Fault::Error(full())]);
    let retention = Retention::new();
    let pages = [page(0, 7)];
    let write = Write::append("order", stream(), 0, &pages);
    let _ = Retained::new(Arc::clone(&store), &retention)
        .write(write)
        .await;
    store.write(write).await.expect("the resend lands");
    retention
        .retry(&*store, &Waited::default(), BACKOFF, None)
        .await;
    assert_eq!(landed(&store).await, 1, "once, not twice");
    assert_eq!(store.attempts(), 2, "the retry wrote nothing");
}

/// C-1192 and C-1193, decision 14.164 (`health.md` §5): a store lost for
/// good, or damaged, is never retried in place. A write failing so is not
/// kept; a retry that meets either drops every kept write, and none is
/// dead-lettered (nothing here writes one).
#[tokio::test]
async fn lost_and_damaged_are_never_kept_nor_retried_in_place() {
    let lost = StoreError::Lost {
        cause: Cause::new("x-moved", []),
    };
    let damaged = StoreError::Damaged {
        cause: Cause::new("x-corrupt", []),
    };
    for error in [lost.clone(), damaged] {
        let store = Arc::new(FaultyStore::new(MemoryStore::new()));
        store.fail([Fault::Error(error.clone())]);
        let retention = Retention::new();
        let pages = [page(0, 7)];
        let write = Write::append("order", stream(), 0, &pages);
        let answered = Retained::new(Arc::clone(&store), &retention)
            .write(write)
            .await;
        assert_eq!(answered, Err(error));
        assert!(retention.pending().is_empty(), "never kept");
    }
    let store = Arc::new(FaultyStore::new(MemoryStore::new()));
    store.fail([
        Fault::Error(full()),
        Fault::Error(full()),
        Fault::Error(lost),
    ]);
    let retention = Retention::new();
    let (first, second) = ([page(0, 7)], [page(0, 8)]);
    let other = StreamRef::main("order", Uuid::from_bytes([2; 16]));
    let retained = Retained::new(Arc::clone(&store), &retention);
    let _ = retained
        .write(Write::append("order", stream(), 0, &first))
        .await;
    let _ = retained
        .write(Write::append("order", other, 0, &second))
        .await;
    assert_eq!(retention.pending().len(), 2);
    retention
        .retry(&*store, &Waited::default(), BACKOFF, None)
        .await;
    assert!(retention.pending().is_empty(), "every kept write dropped");
    assert_eq!(landed(&store).await, 0);
}

/// Contention passes: a write the store answers busy (the transient
/// class) is not kept, its caller's retry being the kernel's.
#[tokio::test]
async fn a_busy_store_keeps_nothing() {
    let store = Arc::new(FaultyStore::new(MemoryStore::new()));
    store.fail([Fault::Unavailable]);
    let retention = Retention::new();
    let pages = [page(0, 7)];
    let answered = Retained::new(Arc::clone(&store), &retention)
        .write(Write::append("order", stream(), 0, &pages))
        .await;
    assert!(answered.is_err());
    assert!(retention.pending().is_empty());
}

/// Why (silent-error audit F8): a kept write whose retry the store
/// refuses for good (not unavailable, lost or damaged: here a write that
/// no longer continues its stream) is abandoned, its caller answered long
/// before, and nothing said why it was dropped. Each is logged at warn
/// under the retention's target, naming the stream and the store's
/// failure.
#[tokio::test]
async fn a_kept_write_its_retry_abandons_is_logged() {
    let store = Arc::new(FaultyStore::new(MemoryStore::new()));
    store.fail([Fault::Error(full()), Fault::Discontinuous]);
    let retention = Retention::new();
    let pages = [page(0, 7)];
    let _ = Retained::new(Arc::clone(&store), &retention)
        .write(Write::append("order", stream(), 0, &pages))
        .await;
    assert_eq!(retention.pending().len(), 1, "kept");
    let logged = crate::testing::Logged::new();
    let waited = Waited::default();
    let retry = retention.retry(&*store, &waited, BACKOFF, None);
    logged.during(retry).await;

    assert!(retention.pending().is_empty(), "abandoned");
    let abandoned = logged.of(crate::log::RETENTION);
    assert_eq!(abandoned.len(), 1, "{abandoned:?}");
    assert_eq!(abandoned[0].level.to_string(), "WARN");
    let discontinuous = abandoned[0].field("reason");
    assert!(discontinuous.is_some(), "{abandoned:?}");
}
