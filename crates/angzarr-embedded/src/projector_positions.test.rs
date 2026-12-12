//! An inline projector's position: every event reader records how far it
//! is on each stream and is handed every event at least once (the owner's
//! ruling, 2026-12-11), an inline projector through the same reads and
//! the same conditional mark as an inline policy. A projector with no
//! position starts each stream at 0; one behind a commit is handed what it
//! missed first; a restart resumes each stream from its mark.

use std::sync::{Arc, Mutex};

use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::Uuid;
use angzarr_proto::v1::{Cover, Snapshot};

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::toys::prelude::*;
use crate::toys::{at, command, cover, no_retries, registry, Account, AccountCmd, Edit as _};
use crate::v1::{CommandBook, EventPage};
use crate::{
    DeadLetterStore, Failure, Kernel, MemoryDeadLetters, Payload as _, PositionKey, Registry,
    Slice, Store, StoreError, StreamRef, Written,
};

/// The projector's name: its position's handler.
const SEEN: &str = "projector-account-seen";

/// A projector keeping the sequences of each book it is handed, one list
/// per book, failing every book that holds `fails_on`.
#[derive(Clone, Default)]
struct Sequences {
    fails_on: Option<u64>,
    books: Arc<Mutex<Vec<Vec<u64>>>>,
}

impl Sequences {
    /// A projector failing every book that holds the event at `sequence`.
    fn failing_on(sequence: u64) -> Sequences {
        Sequences {
            fails_on: Some(sequence),
            ..Sequences::default()
        }
    }

    /// The books handed, each as its events' sequences, in order.
    fn books(&self) -> Vec<Vec<u64>> {
        self.books.lock().unwrap().clone()
    }
}

impl crate::angzarr_router::router::ProjectorHandler for Sequences {
    fn name(&self) -> &str {
        SEEN
    }

    async fn dispatch(
        &self,
        request: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        let pages = request.events.clone().unwrap_or_default().pages;
        let sequences: Vec<u64> = pages.iter().map(EventPage::plain_sequence).collect();
        self.books.lock().unwrap().push(sequences.clone());
        if self
            .fails_on
            .is_some_and(|fails| sequences.contains(&fails))
        {
            return Err(CodedError::bug("toy-view-down", []));
        }
        Ok(cpb::ProjectResponse::default())
    }
}

/// The toys' registry with `projector` registered over the account.
fn projecting(projector: &Sequences) -> Registry {
    let mut registry = registry();
    registry
        .handler_projector(&["account"], projector.clone())
        .unwrap();
    registry
}

/// `book` handled through `registry` over `store` at `seconds`, with no
/// retries.
fn handled(
    store: &impl Store,
    registry: &Registry,
    book: CommandBook,
    seconds: i64,
) -> Result<crate::Answer, Failure<std::convert::Infallible>> {
    let log = MemoryDeadLetters::new();
    Kernel::new(registry)
        .log_with(&log)
        .on_retryable(no_retries())
        .handle::<Account, _>(store, book, &at(seconds))
        .ready()
}

/// `registry`'s resume over `store`, with no retries.
fn resumed(
    store: &MemoryStore,
    registry: &Registry,
) -> Result<crate::Recorded, Failure<std::convert::Infallible>> {
    let log = MemoryDeadLetters::new();
    Kernel::new(registry)
        .log_with(&log)
        .on_retryable(no_retries())
        .resume(store, &at(50))
        .ready()
}

/// Account 1's command `n`: its opening for 1, a deposit of `n` cents
/// after.
fn nth(n: u128) -> CommandBook {
    let payload = match n {
        1 => AccountCmd::Open,
        _ => AccountCmd::Deposit(n as i64),
    };
    command(cover("account", 1), payload.to_any()).id(n)
}

/// Why: a projector registered after its source has history has no
/// position, so it starts each stream at 0 (the owner's ruling): the
/// application's resume hands it the whole history, and marks it past,
/// or a projection added to a running system would never see what came
/// before it.
#[test]
fn a_projector_registered_after_history_is_handed_it_on_resume() {
    let store = MemoryStore::new();
    let without = registry();
    handled(&store, &without, nth(1), 1).unwrap();
    handled(&store, &without, nth(2), 2).unwrap();

    let seen = Sequences::default();
    resumed(&store, &projecting(&seen)).expect("resumed");
    assert_eq!(seen.books(), [vec![0, 1]], "the history, from 0");
    assert_eq!(position(&store, SEEN, &cover("account", 1)), 2);
}

/// Why: a restart is a new process holding nothing in memory: it must
/// resume each projector from its recorded mark, handing nothing below it
/// again, and within one process an event is handed once, not again by a
/// resume after the commit that handed it.
#[test]
fn a_restart_resumes_each_projector_from_its_mark() {
    let store = MemoryStore::new();
    let first = Sequences::default();
    let before = projecting(&first);
    handled(&store, &before, nth(1), 1).unwrap();
    handled(&store, &before, nth(2), 2).unwrap();
    resumed(&store, &before).expect("resumed");
    assert_eq!(first.books(), [vec![0], vec![1]], "each once");

    let restarted = Sequences::default();
    let after = projecting(&restarted);
    resumed(&store, &after).expect("resumed");
    assert!(restarted.books().is_empty(), "{:?}", restarted.books());
    handled(&store, &after, nth(3), 3).unwrap();
    assert_eq!(restarted.books(), [vec![2]], "from its mark");
    assert_eq!(position(&store, SEEN, &cover("account", 1)), 3);
}

/// Why: another writer (another process sharing the store, or a kernel
/// without the projector) commits to a stream the projector reads; the
/// projector must be handed that commit, before the next commit's own
/// events and in stream order, or its read model has a hole it never
/// learns of.
#[test]
fn a_projector_behind_a_gap_is_caught_up_before_the_commit() {
    let store = MemoryStore::new();
    let seen = Sequences::default();
    let ours = projecting(&seen);
    handled(&store, &ours, nth(1), 1).unwrap();
    handled(&store, &registry(), nth(2), 2).unwrap();
    handled(&store, &ours, nth(3), 3).unwrap();
    assert_eq!(seen.books(), [vec![0], vec![1], vec![2]]);
    assert_eq!(position(&store, SEEN, &cover("account", 1)), 3);
}

/// Why: a projector's failure is dead-lettered and the stream goes on: its
/// mark moves past the failed book with the dead letter, so the event is
/// kept as a letter and never handed again (a mark only on success or
/// with a dead letter), and the call is still the caller's
/// `Failure::Projection`.
#[test]
fn a_failing_projectors_mark_moves_past_with_its_dead_letter() {
    let store = MemoryStore::new();
    let seen = Sequences::failing_on(0);
    let ours = projecting(&seen);
    let failure = handled(&store, &ours, nth(1), 1).expect_err("the projection failed");
    assert!(matches!(failure, Failure::Projection { .. }), "{failure:?}");
    let stream = cover("account", 1);
    let letters = store.dead_letters(sref(&stream)).ready().unwrap();
    assert_eq!(letters.len(), 1, "dead-lettered: {letters:?}");
    assert_eq!(position(&store, SEEN, &stream), 1, "past the letter");

    handled(&store, &ours, nth(2), 2).unwrap();
    assert_eq!(seen.books(), [vec![0], vec![1]], "never handed again");
}

/// What a [`Faulted`] store does at the projector's next position read.
enum AtSeen {
    /// The read fails: the store could not say.
    Fails,
    /// The next stream read after it fails: the events between its
    /// position and a commit cannot be read.
    GapFails,
}

/// A store over a [`FaultyStore`] of a [`MemoryStore`] that fails the
/// projector's ([`SEEN`]'s) next position read, or the stream read after
/// it, as a test says: a store failing between a commit and its
/// projection.
#[derive(Clone, Default)]
struct Faulted {
    inner: FaultyStore<MemoryStore>,
    at_seen: Arc<Mutex<Option<AtSeen>>>,
}

impl Faulted {
    /// The memory store underneath, for a test's reads.
    fn memory(&self) -> &MemoryStore {
        self.inner.inner()
    }

    /// What the projector's next position read meets.
    fn at_seen(&self, fault: AtSeen) {
        *self.at_seen.lock().unwrap() = Some(fault);
    }
}

/// A store failure, injected.
fn injected() -> StoreError {
    StoreError::Unavailable(angzarr_ports::Cause::new(
        angzarr_ports::faulty::INJECTED,
        [],
    ))
}

impl EventStore for Faulted {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.inner.write(write).await
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.inner.read(stream, from, to).await
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.inner.find_command(stream, command_id).await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.inner.covers(aggregate).await
    }
}

impl SnapshotStore for Faulted {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }

    async fn write_snapshot(
        &self,
        stream: StreamRef<'_>,
        snapshot: &Snapshot,
    ) -> Result<(), StoreError> {
        self.inner.write_snapshot(stream, snapshot).await
    }
}

impl PositionStore for Faulted {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        let due = match key.handler == SEEN {
            true => self.at_seen.lock().unwrap().take(),
            false => None,
        };
        match due {
            Some(AtSeen::Fails) => Err(injected()),
            Some(AtSeen::GapFails) => {
                self.inner.fail_read(1);
                self.inner.position(key).await
            }
            None => self.inner.position(key).await,
        }
    }
}

/// A projector at its mark 1 on account 1, with the account's event 1
/// committed by a writer without it: what a commit of event 2 finds.
fn behind_a_gap(seen: &Sequences) -> (Faulted, Registry) {
    let store = Faulted::default();
    let ours = projecting(seen);
    handled(&store, &ours, nth(1), 1).unwrap();
    handled(&store, &registry(), nth(2), 2).unwrap();
    (store, ours)
}

/// Why: a projector is handed a stream's events in stream order. When the
/// store cannot say where the projector is, handing it the commit's book
/// could hand an event before the ones below it, or one it was already
/// handed; the book stays owed instead, and the stream's next commit hands
/// it, the events between first, from the mark.
#[test]
fn a_position_the_store_cannot_read_leaves_the_commit_owed_in_order() {
    let seen = Sequences::default();
    let (store, ours) = behind_a_gap(&seen);
    store.at_seen(AtSeen::Fails);
    handled(&store, &ours, nth(3), 3).expect("the commit stands");
    assert_eq!(seen.books(), [vec![0]], "nothing handed out of order");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 1, "unmoved");

    handled(&store, &ours, nth(4), 4).unwrap();
    assert_eq!(seen.books(), [vec![0], vec![1, 2], vec![3]], "in order");
    assert_eq!(position(store.memory(), SEEN, &stream), 4);
}

/// Why: a projector behind a commit is handed the events between first,
/// in stream order. When the store cannot read them, handing the commit's
/// book alone would hand an event before the ones below it; the book
/// stays owed instead, and the stream's next commit hands it, the events
/// between first, from the mark.
#[test]
fn a_gap_the_store_cannot_read_leaves_the_commit_owed_in_order() {
    let seen = Sequences::default();
    let (store, ours) = behind_a_gap(&seen);
    store.at_seen(AtSeen::GapFails);
    handled(&store, &ours, nth(3), 3).expect("the commit stands");
    assert_eq!(seen.books(), [vec![0]], "nothing handed out of order");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 1, "unmoved");

    handled(&store, &ours, nth(4), 4).unwrap();
    assert_eq!(seen.books(), [vec![0], vec![1, 2], vec![3]], "in order");
    assert_eq!(position(store.memory(), SEEN, &stream), 4);
}
