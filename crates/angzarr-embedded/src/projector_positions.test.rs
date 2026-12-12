//! An inline projector's position: every event reader records how far it
//! is on each stream and is handed every event at least once (the owner's
//! ruling, 2026-12-11), an inline projector through the same reads and
//! the same conditional mark as an inline policy. A projector with no
//! position starts each stream at 0; one behind a commit is handed what it
//! missed first; a restart resumes each stream from its mark.

use std::sync::{Arc, Mutex};

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::toys::prelude::*;
use crate::toys::{at, command, cover, no_retries, registry, Account, AccountCmd, Edit as _};
use crate::v1::{CommandBook, EventPage};
use crate::{DeadLetterStore, Failure, Kernel, MemoryDeadLetters, Payload as _, Registry};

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
    store: &MemoryStore,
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
