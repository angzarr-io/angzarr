//! `FaultyStore` over the `MemoryStore`: each scripted fault, each
//! interleaving point, what it records, and every port passed through.

#![cfg(not(target_arch = "wasm32"))]

#[cfg(not(all(feature = "contract", feature = "memory", feature = "faulty")))]
compile_error!("FaultyStore's tests run on MemoryStore: run `just test` (every feature)");

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use angzarr_ports::contract::{command, dead_letter, main_stream, page, put_snapshot, snapshot};
use angzarr_ports::faulty::{At, Fault, FaultyStore, PositionTouch, WriteRecord, INJECTED};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::Purge;
use angzarr_ports::{
    Cause, DeadLetterAt, DeadLetterKey, DeadLetterStore, EventStore, ListStreams, Mark,
    PositionKey, PositionStore, Processed, ReadStore, ReadUnit, SnapshotStore, StoreError,
    StreamRef, Watch, Write,
};

fn stream() -> StreamRef<'static> {
    main_stream("ledger", 1)
}

fn other() -> StreamRef<'static> {
    main_stream("ledger", 2)
}

fn injected() -> StoreError {
    StoreError::transient(Cause::new(INJECTED, []))
}

/// Append one event to `stream` at `expected` through `store`.
async fn append<S: EventStore>(
    store: &S,
    stream: StreamRef<'_>,
    expected: u64,
) -> Result<(), StoreError> {
    let pages = [page(expected, 1)];
    store
        .write(Write::append(stream.aggregate, stream, expected, &pages))
        .await
        .map(drop)
}

/// How many events `stream` holds, as the store underneath has it.
async fn length(store: &MemoryStore, stream: StreamRef<'_>) -> u64 {
    store.read(stream, 0, None).await.unwrap().next_sequence
}

/// A store underneath already holding `n` events on [`stream`].
async fn holding(n: u64) -> FaultyStore<MemoryStore> {
    let store = FaultyStore::new(MemoryStore::new());
    for expected in 0..n {
        append(store.inner(), stream(), expected).await.unwrap();
    }
    store
}

#[tokio::test]
async fn an_unscripted_store_lands_every_write() {
    let store = holding(0).await;
    append(&store, stream(), 0).await.unwrap();
    append(&store, stream(), 1).await.unwrap();
    assert_eq!(length(store.inner(), stream()).await, 2);
    assert_eq!(store.attempts(), 2);
}

#[tokio::test]
async fn an_unavailable_write_lands_nothing() {
    let store = holding(0).await;
    store.fail([Fault::Unavailable]);
    assert_eq!(append(&store, stream(), 0).await, Err(injected()));
    assert_eq!(length(store.inner(), stream()).await, 0);
    assert!(!store.writes()[0].landed);
    assert_eq!(store.landed(), Vec::<Option<_>>::new());
}

#[tokio::test]
async fn a_lost_answer_lands_and_reports_failure() {
    let store = holding(0).await;
    store.fail([Fault::LandsThenFails]);
    assert_eq!(append(&store, stream(), 0).await, Err(injected()));
    assert_eq!(length(store.inner(), stream()).await, 1);
    assert_eq!(store.landed(), vec![Some(stream().to_cover())]);
}

#[tokio::test]
async fn a_conflict_names_the_writes_stream_one_past_its_expectation() {
    let store = holding(3).await;
    store.fail([Fault::Conflict]);
    assert_eq!(
        append(&store, stream(), 3).await,
        Err(StoreError::conflict(stream(), 3, 4))
    );
    assert_eq!(length(store.inner(), stream()).await, 3);
}

#[tokio::test]
async fn a_discontinuity_names_the_writes_stream_and_a_sequence_past_the_next() {
    let store = holding(3).await;
    store.fail([Fault::Discontinuous]);
    assert_eq!(
        append(&store, stream(), 3).await,
        Err(StoreError::discontinuous(stream(), 3, 5))
    );
    assert_eq!(length(store.inner(), stream()).await, 3);
}

#[tokio::test]
async fn a_scripted_error_is_answered_as_given() {
    let store = holding(0).await;
    let error = StoreError::MigrationFailed { version: 7 };
    store.fail([Fault::Error(error.clone())]);
    assert_eq!(append(&store, stream(), 0).await, Err(error));
    assert_eq!(length(store.inner(), stream()).await, 0);
}

#[tokio::test]
async fn faults_run_in_order_then_nothing_goes_wrong() {
    let store = holding(0).await;
    store.fail([Fault::Sound, Fault::Unavailable]);
    append(&store, stream(), 0).await.unwrap();
    assert_eq!(append(&store, stream(), 1).await, Err(injected()));
    append(&store, stream(), 1).await.unwrap();
    assert_eq!(length(store.inner(), stream()).await, 2);
}

#[tokio::test]
async fn a_new_script_replaces_the_faults_still_due() {
    let store = holding(0).await;
    store.fail([Fault::Unavailable, Fault::Unavailable]);
    store.fail([Fault::Sound]);
    append(&store, stream(), 0).await.unwrap();
    append(&store, stream(), 1).await.unwrap();
}

#[cfg(feature = "purge")]
#[tokio::test]
async fn a_purge_takes_the_next_fault_and_counts_as_an_attempt() {
    let store = holding(2).await;
    store.fail([Fault::Unavailable, Fault::LandsThenFails]);
    assert_eq!(store.purge(stream(), 2).await, Err(injected()));
    assert_eq!(length(store.inner(), stream()).await, 2);
    assert_eq!(store.purge(stream(), 2).await, Err(injected()));
    assert_eq!(length(store.inner(), stream()).await, 3, "the tombstone");
    assert_eq!(store.attempts(), 2);
}

/// Why: the wrapper passes the purge port through in every build (the
/// owner's rule, 2026-12-12: the port is visible where purge is not
/// enabled). There the store underneath refuses and keeps the stream, and
/// the wrapper answers its refusal unchanged and counts it as an attempt.
#[cfg(not(feature = "purge"))]
#[tokio::test]
async fn a_purge_where_it_is_not_enabled_answers_the_refusal_underneath() {
    let store = holding(2).await;
    assert_eq!(
        store.purge(stream(), 2).await,
        Err(StoreError::PurgeNotEnabled)
    );
    assert_eq!(length(store.inner(), stream()).await, 2, "nothing removed");
    assert_eq!(store.attempts(), 1);
}

#[cfg(feature = "purge")]
#[tokio::test]
async fn a_purge_conflict_names_the_purged_stream() {
    let store = holding(2).await;
    store.fail([Fault::Conflict]);
    assert_eq!(
        store.purge(stream(), 2).await,
        Err(StoreError::conflict(stream(), 2, 3))
    );
    assert_eq!(store.purge(stream(), 2).await, Ok(2));
}

#[tokio::test]
async fn the_nth_read_fails_and_no_other() {
    let store = holding(1).await;
    store.fail_read(2);
    assert!(store.read(stream(), 0, None).await.is_ok());
    assert_eq!(store.read(stream(), 0, None).await, Err(injected()));
    assert!(store.read(stream(), 0, None).await.is_ok());
}

/// A hook that appends to [`other`] and counts its runs.
fn appending(runs: &Arc<AtomicU32>) -> impl FnOnce(&MemoryStore) + Send + 'static {
    let runs = Arc::clone(runs);
    move |inner: &MemoryStore| {
        let n = u64::from(runs.fetch_add(1, Ordering::SeqCst));
        let pages = [page(n, 9)];
        ready(inner.write(Write::append(other().aggregate, other(), n, &pages))).unwrap();
    }
}

/// Run a future the in-memory store answers at once.
fn ready<F: std::future::Future>(future: F) -> F::Output {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    match std::pin::pin!(future).poll(&mut cx) {
        std::task::Poll::Ready(out) => out,
        std::task::Poll::Pending => panic!("the in-memory store never waits"),
    }
}

#[tokio::test]
async fn an_interleaving_runs_once_just_before_the_next_write() {
    let store = holding(0).await;
    let runs = Arc::new(AtomicU32::new(0));
    store.before(At::Write, {
        let runs = Arc::clone(&runs);
        move |inner: &MemoryStore| {
            assert_eq!(runs.fetch_add(1, Ordering::SeqCst), 0);
            ready(append(inner, stream(), 0)).unwrap();
        }
    });
    store.read(stream(), 0, None).await.unwrap();
    assert!(!store.ran(At::Write));
    assert_eq!(
        append(&store, stream(), 0).await,
        Err(StoreError::conflict(stream(), 0, 1))
    );
    assert!(store.ran(At::Write));
    append(&store, stream(), 1).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_interleaving_waits_for_the_nth_call() {
    let store = holding(1).await;
    let runs = Arc::new(AtomicU32::new(0));
    store.before_nth(At::Read, 2, appending(&runs));
    store.read(stream(), 0, None).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 0);
    assert!(!store.ran(At::Read));
    store.read(stream(), 0, None).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert!(store.ran(At::Read));
}

/// What a purge of a stream holding `n` events at its head answers: `n`,
/// or, where purge is not enabled, its refusal.
fn purged(n: u64) -> Result<u64, StoreError> {
    if cfg!(feature = "purge") {
        Ok(n)
    } else {
        Err(StoreError::PurgeNotEnabled)
    }
}

#[tokio::test]
async fn an_interleaving_at_any_runs_before_the_first_read_or_write() {
    for call in [At::Read, At::Write, At::Purge] {
        let store = holding(1).await;
        let runs = Arc::new(AtomicU32::new(0));
        store.before(At::Any, appending(&runs));
        let mut unit = store.begin_read().await.unwrap();
        unit.read(stream(), 0, None).await.unwrap();
        drop(unit);
        assert_eq!(
            runs.load(Ordering::SeqCst),
            0,
            "{call:?}: not at a unit's read"
        );
        match call {
            At::Read => drop(store.read(stream(), 0, None).await.unwrap()),
            At::Write => append(&store, stream(), 1).await.unwrap(),
            _ => assert_eq!(store.purge(stream(), 1).await, purged(1)),
        }
        assert_eq!(runs.load(Ordering::SeqCst), 1, "{call:?}");
        assert!(store.ran(At::Any));
    }
}

/// A position read is a point of its own: what a test runs another writer
/// at, between a commit and the policy run it sets off (which reads its
/// positions first). `Any` does not name it, so an interleaving armed at
/// `Any` still runs at the next read, write or purge.
#[tokio::test]
async fn an_interleaving_at_a_position_read_runs_just_before_it_and_not_at_any() {
    let store = holding(1).await;
    let runs = Arc::new(AtomicU32::new(0));
    store.before(At::Any, appending(&runs));
    store.before(At::Position, appending(&runs));
    let key = PositionKey {
        handler: "h",
        stream: stream(),
    };
    store.position(key).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 1, "at the position read");
    assert!(store.ran(At::Position));
    assert!(!store.ran(At::Any), "not at a position read");
    store.read(stream(), 0, None).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 2, "Any, at the read");
    assert!(store.ran(At::Any));
}

#[tokio::test]
async fn an_interleaving_at_a_write_waits_out_a_read_and_a_unit_read() {
    let store = holding(1).await;
    let runs = Arc::new(AtomicU32::new(0));
    store.before(At::Write, appending(&runs));
    store.before(At::UnitRead, appending(&runs));
    store.read(stream(), 0, None).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 0);
    append(&store, stream(), 1).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert!(!store.ran(At::UnitRead));
    let mut unit = store.begin_read().await.unwrap();
    unit.covers("ledger").await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 1, "not at a unit's covers");
    unit.read(stream(), 0, None).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 2);
}

#[cfg(feature = "purge")]
#[tokio::test]
async fn an_interleaving_at_one_kind_of_call_waits_out_the_others() {
    let store = holding(1).await;
    let runs = Arc::new(AtomicU32::new(0));
    store.before(At::Purge, appending(&runs));
    store.before(At::UnitRead, appending(&runs));
    append(&store, stream(), 1).await.unwrap();
    store.read(stream(), 0, None).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 0);
    store.purge(stream(), 2).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert!(!store.ran(At::UnitRead));
    let mut unit = store.begin_read().await.unwrap();
    unit.covers("ledger").await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 1, "not at a unit's covers");
    unit.read(stream(), 0, None).await.unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_hollow_store_reads_every_stream_empty_where_it_ends() {
    let store = holding(2).await;
    store.hollow(true);
    let slice = store.read(stream(), 0, None).await.unwrap();
    assert_eq!((slice.pages.len(), slice.next_sequence), (0, 2));
    let mut unit = store.begin_read().await.unwrap();
    assert_eq!(unit.read(stream(), 0, None).await.unwrap().pages.len(), 0);
    drop(unit);
    store.hollow(false);
    assert_eq!(store.read(stream(), 0, None).await.unwrap().pages.len(), 2);
}

#[tokio::test]
async fn read_units_and_the_pages_they_read_are_counted() {
    let store = holding(3).await;
    let mut unit = store.begin_read().await.unwrap();
    unit.read(stream(), 1, None).await.unwrap();
    unit.read(stream(), 0, None).await.unwrap();
    drop(unit);
    store.begin_read().await.unwrap();
    assert_eq!((store.units(), store.unit_pages()), (2, 5));
}

#[tokio::test]
async fn every_write_is_recorded_as_it_was_made() {
    let store = holding(0).await;
    let pages = [page(0, 1), page(1, 1)];
    let positions = [Mark {
        stream: other(),
        expected: 0,
        next: 4,
        waiting: None,
    }];
    let letters = [dead_letter(
        other(),
        DeadLetterAt::Sequence(3),
        "balances",
        1,
    )];
    store.fail([Fault::Sound, Fault::Unavailable]);
    let write = Write {
        marks: &positions,
        dead_letters: &letters,
        ..Write::append("balances", stream(), 0, &pages)
    };
    store.write(write).await.unwrap();
    let positions_only = Write {
        marks: &positions,
        ..Write::by("balances")
    };
    assert!(store.write(positions_only).await.is_err());
    assert_eq!(
        store.writes(),
        vec![
            WriteRecord {
                wrote: Some((stream().to_cover(), 2)),
                positions: vec![("balances".to_string(), other().to_cover(), 4)],
                letters: vec![(
                    other().to_cover(),
                    DeadLetterAt::Sequence(3),
                    "balances".to_string()
                )],
                snapshot: None,
                landed: true,
            },
            WriteRecord {
                wrote: None,
                positions: vec![("balances".to_string(), other().to_cover(), 4)],
                letters: vec![],
                snapshot: None,
                landed: false,
            },
        ]
    );
}

/// Why: a caller's test that its step fails whole when its snapshot cannot
/// be written needs a store refusing the write that carries it, and a
/// record of which write that was.
#[tokio::test]
async fn a_write_carrying_a_snapshot_fails_whole_as_its_snapshot_write_does() {
    let store: FaultyStore<MemoryStore> = FaultyStore::default();
    let refused = StoreError::discontinuous(stream(), 7, 9);
    store.fail_snapshot_write_with(1, refused.clone());
    append(&store, stream(), 0).await.unwrap();
    let (kept, pages) = (snapshot(1, "1.0.0"), [page(1, 6)]);
    let carrying = Write {
        events: Some(angzarr_ports::Append {
            stream: stream(),
            expected: 1,
            pages: &pages,
            snapshot: Some(&kept),
        }),
        ..Write::by("ledger")
    };
    assert_eq!(store.write(carrying).await, Err(refused));
    assert_eq!(length(store.inner(), stream()).await, 1, "nothing landed");
    let made: Vec<_> = (store.writes().into_iter())
        .map(|w| (w.snapshot, w.landed))
        .collect();
    assert_eq!(made, [(None, true), (Some(kept), false)]);
}

#[tokio::test]
async fn clones_share_one_store_and_one_script() {
    let store = holding(0).await;
    let clone = store.clone();
    clone.fail([Fault::Unavailable]);
    assert!(append(&store, stream(), 0).await.is_err());
    append(&clone, stream(), 0).await.unwrap();
    assert_eq!(store.attempts(), 2);
    assert_eq!(length(store.inner(), stream()).await, 1);
}

#[tokio::test]
async fn every_other_port_is_the_inner_stores() {
    let store: FaultyStore<MemoryStore> = FaultyStore::default();
    let pages = [page(0, 6)];
    let letters = [
        dead_letter(stream(), DeadLetterAt::Sequence(0), "balances", 2),
        dead_letter(stream(), DeadLetterAt::Sequence(1), "balances", 3),
    ];
    let key = PositionKey {
        handler: "balances",
        stream: stream(),
    };
    let positions = [Mark {
        stream: key.stream,
        expected: 0,
        next: 4,
        waiting: None,
    }];
    let token = store.change_token().await.unwrap();
    store
        .write(Write {
            marks: &positions,
            dead_letters: &letters,
            ..Write::append(key.handler, stream(), 0, &pages)
        })
        .await
        .unwrap();
    put_snapshot(&store, stream(), &snapshot(0, "1.0.0"))
        .await
        .unwrap();
    assert_ne!(store.change_token().await.unwrap(), token);
    assert_eq!(
        store.find_command(stream(), command(6)).await.unwrap(),
        pages
    );
    assert_eq!(
        store.covers("ledger").await.unwrap(),
        vec![stream().to_cover()]
    );
    assert_eq!(
        store.list_streams(None).await.unwrap(),
        vec![(stream().to_cover(), 1)]
    );
    assert_eq!(
        store.read_snapshot(stream()).await.unwrap(),
        Some(snapshot(0, "1.0.0"))
    );
    assert_eq!(store.position(key).await.unwrap().next, 4);
    assert_eq!(
        store.processed("balances").await.unwrap(),
        vec![(stream().to_cover(), 4)]
    );
    let mut unit = store.begin_read().await.unwrap();
    assert_eq!(
        unit.covers("ledger").await.unwrap(),
        vec![stream().to_cover()]
    );
    assert_eq!(
        unit.read_snapshot(stream()).await.unwrap(),
        Some(snapshot(0, "1.0.0"))
    );
    assert_eq!(unit.head(stream()).await.unwrap().next_sequence, 1);
    drop(unit);
    assert_eq!(store.dead_letters(stream()).await.unwrap(), letters);
    let letter_key = DeadLetterKey {
        stream: stream(),
        at: DeadLetterAt::Sequence(0),
        component: "balances",
    };
    assert_eq!(
        store.dead_letter(letter_key).await.unwrap(),
        Some(letters[0].clone())
    );
    assert_eq!(
        store.dead_lettered("ledger").await.unwrap(),
        vec![stream().to_cover()]
    );
    let totals = DeadLetterKey {
        at: DeadLetterAt::Sequence(1),
        ..letter_key
    };
    assert_eq!(
        store
            .remove_dead_letters(&[letter_key, totals])
            .await
            .unwrap(),
        2
    );
    store
        .write(Write {
            dead_letters: &letters,
            ..Write::by("balances")
        })
        .await
        .unwrap();
    assert_eq!(store.drain_dead_letters(stream()).await.unwrap(), letters);
    assert_eq!(store.dead_letters(stream()).await.unwrap(), vec![]);
}

/// The outbox passes through: entries written in a write are pending until
/// cleared, read and cleared through the faulty store.
#[tokio::test]
async fn the_outbox_passes_through() {
    use angzarr_ports::{Outbox, OutboxEntry};
    let store = FaultyStore::new(MemoryStore::new());
    let id = angzarr_ports::Uuid::from_bytes([9; 16]);
    let entry = OutboxEntry {
        id,
        origin: "relay".to_string(),
        message: angzarr_proto::Any::default(),
        edition: None,
        trigger: Default::default(),
    };
    let positions = [Mark {
        stream: stream(),
        expected: 0,
        next: 1,
        waiting: None,
    }];
    let write = Write {
        marks: &positions,
        outbox: std::slice::from_ref(&entry),
        ..Write::by("relay")
    };
    store.write(write).await.unwrap();
    assert_eq!(store.pending(10).await.unwrap(), [entry]);
    assert_eq!(store.clear("relay", &[id]).await.unwrap(), 1);
    assert!(store.pending(10).await.unwrap().is_empty());
}

/// `relay`'s entry `id` (a byte), written pending through `store`.
async fn owed_entry(store: &FaultyStore<MemoryStore>, id: u8) -> angzarr_ports::Uuid {
    let id = angzarr_ports::Uuid::from_bytes([id; 16]);
    let entry = angzarr_ports::OutboxEntry {
        id,
        origin: "relay".to_string(),
        message: angzarr_proto::Any::default(),
        edition: None,
        trigger: Default::default(),
    };
    let write = Write {
        outbox: std::slice::from_ref(&entry),
        ..Write::by("relay")
    };
    store.write(write).await.unwrap();
    id
}

/// The nth outbox clear fails, clearing nothing, and no other: through the
/// outbox [`EventStore::outbox`] offers (what a coordinator holding the
/// store as a plain store clears with) and the store's own `Outbox` alike,
/// counted as one sequence of clears. Guards a caller's handling of a
/// failed clear left untestable: the entry must stay pending, sent again.
#[tokio::test]
async fn the_nth_outbox_clear_fails_and_clears_nothing() {
    use angzarr_ports::Outbox;
    let store = FaultyStore::new(MemoryStore::new());
    let (first, second) = (owed_entry(&store, 1).await, owed_entry(&store, 2).await);
    store.fail_clear(2);
    let offered = store
        .outbox()
        .expect("the store underneath keeps an outbox");
    assert_eq!(offered.clear("relay", &[first]).await, Ok(1), "the first");
    assert_eq!(
        Outbox::clear(&store, "relay", &[second]).await,
        Err(injected()),
        "the second fails"
    );
    let pending: Vec<_> = (store.pending(10).await.unwrap().into_iter())
        .map(|entry| entry.id)
        .collect();
    assert_eq!(pending, [second], "it cleared nothing");
    assert_eq!(
        offered.clear("relay", &[second]).await,
        Ok(1),
        "the next is sound"
    );
    assert_eq!(store.attempts(), 2, "a clear is no write's attempt");
}

/// A store underneath keeping no outbox is offered none through the faulty
/// store either: the outbox is passed through, never made up.
#[tokio::test]
async fn no_outbox_is_offered_over_a_store_that_keeps_none() {
    let store = FaultyStore::new(Bare(MemoryStore::new()));
    assert!(store.outbox().is_none());
}

/// A store keeping no outbox: [`MemoryStore`]'s events, its outbox not
/// offered.
struct Bare(MemoryStore);

impl EventStore for Bare {
    async fn write(&self, write: Write<'_>) -> Result<angzarr_ports::Written, StoreError> {
        self.0.write(write).await
    }
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<angzarr_ports::Slice, StoreError> {
        self.0.read(stream, from, to).await
    }
    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: angzarr_ports::Uuid,
    ) -> Result<Vec<angzarr_proto::v1::EventPage>, StoreError> {
        self.0.find_command(stream, command_id).await
    }
    async fn probe(&self) -> Result<(), StoreError> {
        self.0.probe().await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<angzarr_proto::v1::Cover>, StoreError> {
        self.0.covers(aggregate).await
    }
}

/// The ports `FaultyStore` implements over its inner store, read from its
/// source (`impl<S: X> X for FaultyStore<S>`), the std traits a wrapper
/// passes through (`Default`, `Clone`) not being ports.
fn passed_through(source: &str) -> std::collections::BTreeSet<String> {
    (source.lines())
        .filter_map(|l| l.strip_prefix("impl<S: "))
        .filter_map(|l| l.split_once("> ")?.1.split_once(" for FaultyStore<S>"))
        .map(|(port, _)| port.trim_start_matches("crate::").to_string())
        .filter(|port| !["Default", "Clone"].contains(&port.as_str()))
        .collect()
}

/// The ports a stretch of doc links to (`[`Port`]`).
fn linked(doc: &str) -> std::collections::BTreeSet<String> {
    (doc.split("[`").skip(1))
        .filter_map(|l| l.split_once("`]"))
        .map(|(port, _)| port.to_string())
        .collect()
}

/// Why: a test author wraps a store to inject faults and reads the module
/// doc to learn which ports survive the wrapping; a port the doc names
/// that the wrapper lacks does not compile, or is silently lost where it
/// is probed at the dyn layer. The doc names exactly the ports passed
/// through, and none it lacks among them.
#[test]
fn the_module_doc_names_exactly_the_ports_it_passes_through() {
    let source = include_str!("../../src/faulty.rs");
    let doc: String = (source.lines())
        .filter_map(|l| l.strip_prefix("//!"))
        .collect::<Vec<_>>()
        .join("\n");
    let ports = passed_through(source);
    assert!(ports.len() > 5, "the impls are read: {ports:?}");
    let (has, lacks) = (doc.split_once("passed through:"))
        .and_then(|(_, rest)| rest.split_once("It has no other"))
        .expect("the doc lists the ports passed through, then those it lacks");
    assert_eq!(linked(has), ports, "the ports the doc says it has");
    let named_but_had: Vec<String> = linked(lacks).intersection(&ports).cloned().collect();
    assert!(
        named_but_had.is_empty(),
        "named as lacking: {named_but_had:?}"
    );
}

/// A store with a write lock of its own: [`MemoryStore`]'s events, each
/// hooked write telling its hook it took the lock and let it go, its lock
/// wait one second.
struct Locking(MemoryStore);

impl EventStore for Locking {
    async fn write(&self, write: Write<'_>) -> Result<angzarr_ports::Written, StoreError> {
        self.0.write(write).await
    }
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<angzarr_ports::Slice, StoreError> {
        self.0.read(stream, from, to).await
    }
    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: angzarr_ports::Uuid,
    ) -> Result<Vec<angzarr_proto::v1::EventPage>, StoreError> {
        self.0.find_command(stream, command_id).await
    }
    async fn probe(&self) -> Result<(), StoreError> {
        self.0.probe().await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<angzarr_proto::v1::Cover>, StoreError> {
        self.0.covers(aggregate).await
    }
    async fn write_hooked(
        &self,
        write: Write<'_>,
        hook: &dyn angzarr_ports::WriteLockHook,
    ) -> Result<angzarr_ports::Written, StoreError> {
        let _held = angzarr_ports::LockHeld::taken(Some(hook));
        self.0.write(write).await
    }
    fn lock_wait(&self) -> Option<std::time::Duration> {
        Some(std::time::Duration::from_secs(1))
    }
}

/// What a write lock hook was told: each lock taken and let go.
#[derive(Default)]
struct Told {
    taken: AtomicU32,
    released: AtomicU32,
}

impl angzarr_ports::WriteLockHook for Told {
    fn taken(&self) -> u64 {
        u64::from(self.taken.fetch_add(1, Ordering::Relaxed))
    }
    fn released(&self, _taken: u64) {
        self.released.fetch_add(1, Ordering::Relaxed);
    }
}

/// Why: a runtime watches its writes holding the store's write lock
/// through the hook a hooked write is made with, against the store's lock
/// wait (decision 14.164, the wedge bound). A store wrapped to inject
/// faults that dropped the hook, or the lock wait, would hide every write
/// from the watch, and a test of the wedge over it would prove nothing.
/// The faulty store hands both through, its faults still applied: a
/// faulted hooked write fails before the store underneath takes its lock.
#[tokio::test]
async fn a_hooked_write_and_the_lock_wait_are_the_store_underneath_s() {
    let store = FaultyStore::new(Locking(MemoryStore::new()));
    assert_eq!(store.lock_wait(), Some(std::time::Duration::from_secs(1)));
    let told = Told::default();
    let pages = [page(0, 1)];
    let write = Write::append("ledger", stream(), 0, &pages);
    store.write_hooked(write, &told).await.unwrap();
    assert_eq!(told.taken.load(Ordering::Relaxed), 1, "the lock taken");
    assert_eq!(told.released.load(Ordering::Relaxed), 1, "and let go");
    store.fail([Fault::Unavailable]);
    let pages = [page(1, 1)];
    let write = Write::append("ledger", stream(), 1, &pages);
    assert_eq!(store.write_hooked(write, &told).await, Err(injected()));
    assert_eq!(
        told.taken.load(Ordering::Relaxed),
        1,
        "a faulted write takes no lock"
    );
    assert_eq!(store.writes().len(), 2, "both recorded");
}

/// Why: a caller's test of what it does when a read meets a store lost or
/// damaged (decision 14.164: never retried in place, never dead-lettered
/// for) needs that read to fail with that error, not only with the
/// injected unavailable one. The `nth` read fails with the error given;
/// the reads around it are sound.
#[tokio::test]
async fn a_read_fails_with_the_error_it_is_given() {
    let store = FaultyStore::new(MemoryStore::new());
    append(&store, stream(), 0).await.unwrap();
    let damaged = StoreError::Damaged {
        cause: Cause::new("toy-damaged", []),
    };
    store.fail_read_with(2, damaged.clone());
    assert!(store.read(stream(), 0, None).await.is_ok(), "the first");
    assert_eq!(store.read(stream(), 0, None).await, Err(damaged));
    assert!(store.read(stream(), 0, None).await.is_ok(), "the third");
}

/// Why: a host serves a bus woken by its store's commits
/// (`CommitNotify`), and a test that wraps that store to fail it must not
/// lose the wake: a commit made through the wrapper resolves a wait armed
/// on it, as it would on the store underneath.
#[tokio::test]
async fn a_commit_through_the_wrapper_wakes_a_wait_armed_on_it() {
    use angzarr_ports::CommitNotify;
    let store = FaultyStore::new(MemoryStore::new());
    let woken = store.next_commit();
    append(&store, stream(), 0).await.unwrap();
    let woke = tokio::time::timeout(std::time::Duration::from_secs(5), woken).await;
    assert!(woke.is_ok(), "the commit woke the wait");
}

/// Why: the guard a test of a self-positioned projector (decision 14.172)
/// runs under must see every way a handler's position reaches the store
/// (a read, a listing, a write of its marks) and nothing of any other
/// handler's, or a path that touches it passes unseen.
#[tokio::test]
async fn a_forbidden_handlers_every_position_call_is_recorded_and_no_others() {
    let store = holding(1).await;
    store.forbid_positions("kept");
    let marks = [Mark {
        stream: stream(),
        expected: 0,
        next: 1,
        waiting: None,
    }];
    store.write(Write::marks("kept", &marks)).await.unwrap();
    store.write(Write::marks("tracked", &marks)).await.unwrap();
    let key = |handler| PositionKey {
        handler,
        stream: stream(),
    };
    assert_eq!(
        store.position(key("kept")).await.unwrap().next,
        1,
        "passed through"
    );
    store.position(key("tracked")).await.unwrap();
    store.processed("kept").await.unwrap();
    store.waiting("kept").await.unwrap();
    store.processed("tracked").await.unwrap();
    let cover = stream().to_cover();
    let handler = || "kept".to_string();
    assert_eq!(
        store.position_touches(),
        [
            PositionTouch::Marked {
                handler: handler(),
                streams: vec![cover.clone()]
            },
            PositionTouch::Read {
                handler: handler(),
                stream: cover
            },
            PositionTouch::Listed { handler: handler() },
            PositionTouch::Listed { handler: handler() },
        ]
    );
}

/// Why: a reader that reads park marks and then another source (a bus's
/// held streams) is only right if it never pairs a stale park-marks
/// answer with a fresher read of the other: its test needs the store to
/// change between the read and its answer, deterministically. The next
/// park-marks read answers what the store held when it read, though a
/// park lands before it answers; the read after it answers the park.
#[tokio::test]
async fn a_park_marks_read_answers_what_it_read_before_its_meantime() {
    use angzarr_ports::Park;
    let store = FaultyStore::new(MemoryStore::new());
    let underneath = store.clone();
    store.after_park_marks(async move {
        let letters = [dead_letter(
            stream(),
            DeadLetterAt::Sequence(0),
            "toy-handler",
            1,
        )];
        let parks = [Park {
            stream: stream(),
            letter: 0,
        }];
        let write = Write {
            dead_letters: &letters,
            parks: &parks,
            ..Write::by("toy-handler")
        };
        underneath.inner().write(write).await.unwrap();
    });
    let stale = store.park_marks("toy-handler").await.unwrap();
    assert!(stale.is_empty(), "read before the park landed");
    let fresh = store.park_marks("toy-handler").await.unwrap();
    assert_eq!(fresh.len(), 1, "the meantime ran once, and its park landed");
}

/// The nth replay record fails, recording nothing, and no other: what a
/// crash between a replay's delivery and its record leaves (a
/// self-positioned projector applied the event, the letter is unreplayed).
/// Guards the window being untestable: a caller's reconciliation of it
/// needs the record lost while the delivery landed.
#[tokio::test]
async fn the_nth_replay_record_fails_and_records_nothing() {
    use angzarr_ports::{Replay, ReplayOutcome};
    let store: FaultyStore<MemoryStore> = FaultyStore::default();
    let letters = [dead_letter(
        stream(),
        DeadLetterAt::Sequence(0),
        "balances",
        2,
    )];
    store
        .write(Write {
            dead_letters: &letters,
            ..Write::by("balances")
        })
        .await
        .unwrap();
    let id = store.kept_letters(None, 1).await.unwrap()[0].id;
    let replay = Replay {
        replayed_at: Default::default(),
        outcome: ReplayOutcome::Applied,
        outcome_at: None,
        why: None,
        warnings: Vec::new(),
        preview: None,
        held_by: None,
    };
    store.fail_replay_record(2);
    assert_eq!(
        store.record_replay(id, &replay).await,
        Ok(true),
        "the first"
    );
    assert_eq!(
        store.record_replay(id, &replay).await,
        Err(injected()),
        "the second fails"
    );
    let kept = store.kept_letter(id).await.unwrap().expect("kept");
    assert_eq!(kept.replays.len(), 1, "the failed one recorded nothing");
    assert_eq!(store.record_replay(id, &replay).await, Ok(true), "the next");
}

/// A replay record is a point of its own: what a test runs another
/// writer's replay at, between a caller's read of a letter and the record
/// it decided on, so two writers that each read it unreplayed can be made
/// to meet. The interleaving runs before the record, its replay landing
/// first; `Any` does not name it.
#[tokio::test]
async fn an_interleaving_at_a_replay_record_runs_just_before_it_and_not_at_any() {
    use angzarr_ports::{Replay, ReplayOutcome};
    let store = holding(1).await;
    let letters = [dead_letter(
        stream(),
        DeadLetterAt::Sequence(0),
        "balances",
        2,
    )];
    let write = Write {
        dead_letters: &letters,
        ..Write::by("balances")
    };
    store.write(write).await.unwrap();
    let id = store.kept_letters(None, 1).await.unwrap()[0].id;
    let applied = Replay::decided(Default::default(), ReplayOutcome::Applied);
    let failed = Replay::decided(Default::default(), ReplayOutcome::Failed);
    let runs = Arc::new(AtomicU32::new(0));
    store.before(At::Any, appending(&runs));
    let other = applied.clone();
    store.before(At::ReplayRecord, move |inner: &MemoryStore| {
        let recorded = ready(inner.record_replay(id, &other));
        assert_eq!(recorded, Ok(true), "the other writer's");
    });
    assert_eq!(store.record_replay(id, &failed).await, Ok(true));
    assert!(store.ran(At::ReplayRecord));
    assert!(!store.ran(At::Any), "not at a replay record");
    let kept = store.kept_letter(id).await.unwrap().expect("kept");
    let outcomes: Vec<ReplayOutcome> = kept.replays.iter().map(|r| r.outcome).collect();
    assert_eq!(
        outcomes,
        [ReplayOutcome::Applied, ReplayOutcome::Failed],
        "the other writer's first"
    );
}

/// Why: a runtime's recovery from a full disk is tested on this store, so
/// while its medium refuses, every kind of write must fail and land
/// nothing, the test write with them; and when it takes writes again, each
/// lands. A kind left out would let a test pass whose runtime writes past a
/// full disk. A scripted fault is one write's: a test write is not failed
/// by it, as a small write may land where a larger one did not.
#[tokio::test]
async fn a_medium_that_refuses_fails_every_write_and_the_probe_until_it_takes_them() {
    use angzarr_ports::{Changes, FeedCursors, Outbox};
    let store = holding(1).await;
    let full = StoreError::unwritable(Cause::new("x-disk-full", []));
    let cursor = store.changes_cursor().await.unwrap();
    store.refuse_writes(Some(full.clone()));
    assert_eq!(append(&store, stream(), 1).await, Err(full.clone()));
    assert_eq!(store.probe().await, Err(full.clone()));
    assert_eq!(store.clear("ledger", &[]).await, Err(full.clone()));
    let kept = store.keep_feed_cursor("bus", &cursor).await;
    assert_eq!(kept, Err(full.clone()));
    assert_eq!(store.purge(stream(), 1).await, Err(full));
    assert_eq!(length(store.inner(), stream()).await, 1);
    assert_eq!(store.inner().feed_cursor("bus").await, Ok(None));

    store.refuse_writes(None);
    assert_eq!(append(&store, stream(), 1).await, Ok(()));
    store.fail([Fault::Unavailable]);
    assert_eq!(store.probe().await, Ok(()), "a scripted fault is a write's");
    assert_eq!(append(&store, stream(), 2).await, Err(injected()));
    assert_eq!(store.probes(), 2);
}
