//! What a handler is given, in what order, and what waits, told by the
//! store's own commits. A feed's messages are in `event_hub_feed.test.rs`,
//! and a crash at every point in `event_hub_crash.test.rs`.

use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::faulty::{At, Fault};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{CommitNotify, Position, StoreError, StreamRef, Waiting, Write};
use angzarr_proto::v1::{
    event_page, meta_event, Cover, EditionCreated, EventPage, MetaEvent, Sequence,
};

use super::fixture::{
    append_to, event, failure, key, ledger, now, position_in, put_in, Does, World, UNREAD,
};
use super::stopping::PIECE;
use super::{Saved, StreamKey, Turned, Unhandled, MISSING};

const SECOND: Duration = Duration::from_secs(1);

fn at(next: u64) -> Position {
    Position {
        next,
        waiting: None,
    }
}

fn unfinished(next: u64) -> Position {
    Position {
        next,
        waiting: Some(Waiting::Unfinished),
    }
}

fn failed(next: u64, code: &str) -> Position {
    Position {
        next,
        waiting: Some(Waiting::Failed(code.to_string())),
    }
}

/// The sequences from `from` up to `to`.
fn events(from: u64, to: u64) -> Vec<u64> {
    (from..to).collect()
}

// -------------------------------------------------------- what is handed

/// Why: the plain case, and its cost. A commit is handed once, from the
/// position on, and the step's own write is the only one: no mark, no second
/// write of the hub's (ruling 66: normal running writes nothing more).
#[test]
fn normal_running_writes_no_mark() {
    let mut world = World::new();
    let _hub = world.start(1);
    world.disk.commit(1, 3);
    world.run();
    world.disk.commit(1, 1);
    world.run();

    assert_eq!(world.ledger.books_of(1), [events(0, 3), events(3, 4)]);
    assert_eq!(world.disk.position(1), at(4));
    assert_eq!(world.disk.faulty.attempts(), 2, "the two steps' writes");
}

/// Why: events that were committed while nobody listened are a gap before the
/// one that is told of. The hub reads them from the store and hands them
/// first; an event is never skipped, and none handled is handed again.
#[test]
fn a_gap_before_the_event_told_of_is_read_from_the_store() {
    let mut world = World::new();
    world.disk.commit(1, 5);
    world.disk.put(1, 2, None);
    let _hub = world.start(1);

    world.disk.commit(1, 1);
    world.run();

    assert_eq!(world.ledger.books_of(1), [events(2, 6)]);
}

/// Why: a stream with a long history must not keep the others out (8a.2). It
/// goes to the back of the line after each book.
#[test]
fn a_long_gap_lets_other_streams_in() {
    let mut world = World::new();
    let _hub = world.start(1);
    let gate = world.ledger.waits_on(1);
    world.disk.commit(1, 500);
    world.run();
    world.disk.commit(2, 1);
    world.run();
    drop(gate);
    world.run();

    let books = world.ledger.books();
    let second = books.iter().position(|(stream, _)| *stream == ledger(2));
    assert_eq!(second, Some(1), "after one book of the long one");
    assert!(world.ledger.books_of(1).len() > 1);
    let handed: Vec<u64> = world.ledger.books_of(1).concat();
    assert_eq!(handed, events(0, 500), "each once, in order");
}

/// Why: a handler that declares one event a call is never handed two.
#[test]
fn a_handler_of_one_event_a_call_is_handed_one() {
    let mut world = World::one_a_call();
    let _hub = world.start(1);
    world.disk.commit(1, 3);
    world.run();
    assert_eq!(world.ledger.books_of(1), [[0], [1], [2]]);
}

/// Why (upcasting.md, section 7): an upcaster may make two events of a stored
/// one, both at its sequence, and a position there passes both. Handed the
/// first alone, the handler would never have the second: no later event brings
/// it, and nothing says so. So they come together, at the end of a full book
/// too, and to a handler of one event a call.
#[test]
fn the_parts_of_a_split_event_are_handed_together() {
    let mut world = World::new();
    world.disk.split(&ledger(1), 63);
    let _hub = world.start(1);
    world.disk.commit(1, 65);
    world.run();
    let mut whole = events(0, 64);
    whole.push(63);
    assert_eq!(world.ledger.books_of(1), [whole, vec![64]]);

    let mut world = World::one_a_call();
    world.disk.split(&ledger(1), 0);
    let _hub = world.start(1);
    world.disk.commit(1, 2);
    world.run();
    assert_eq!(world.ledger.books_of(1), [vec![0, 0], vec![1]]);
}

/// Why: a part the handler could not handle is one it still owes. The event is
/// handled when all of it is, so all of it is handed again.
#[test]
fn a_split_event_that_fails_is_handed_again_whole() {
    let mut world = World::new();
    world.disk.split(&ledger(1), 0);
    world.ledger.next_on(1, Does::Fails("busy"));
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    assert_eq!(world.disk.position(1), failed(0, "busy"));
    world.pass(SECOND);
    assert_eq!(world.ledger.books_of(1), [[0, 0], [0, 0]]);
    assert_eq!(world.disk.position(1), at(1));
}

/// Why: a step may have to end inside its book (a manager's book holds one
/// instance's events). What it did not handle is handed again, and it alone.
#[test]
fn what_a_step_left_of_its_book_is_handed_again() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::StopsAt(2));
    let _hub = world.start(1);
    world.disk.commit(1, 5);
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(0, 5), events(2, 5)]);
    assert_eq!(world.disk.position(1), at(5));
}

/// Why: a step that says it handled something and moved nothing would be
/// given the same book for ever, at full speed. It is the handler's bug, and
/// held like any failure.
#[test]
fn a_step_that_handles_nothing_and_says_it_did_is_held() {
    let mut world = World::new();
    world.disk.commit(1, 5);
    world.disk.put(1, 2, None);
    world.ledger.next_on(1, Does::StopsAt(2));
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    assert_eq!(world.ledger.books_of(1).len(), 1);
    assert!(world.disk.position(1).waiting.is_some());
}

/// Why: the other end of the same bug. A position past the book's events would
/// be believed, and events nobody was handed counted as handled.
#[test]
fn a_step_that_says_it_handled_more_than_its_book_is_held() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Claims(9));
    let _hub = world.start(1);
    world.disk.commit(1, 5);
    world.run();
    assert!(world.disk.position(1).waiting.is_some());
    world.pass(SECOND);
    assert_eq!(world.ledger.books_of(1), [events(0, 5), events(0, 5)]);
    assert_eq!(world.disk.position(1), at(5));
}

/// Why: a commit names every stream of the store. One the handler does not
/// read costs it nothing.
#[test]
fn a_stream_the_handler_does_not_read_is_left_alone() {
    let mut world = World::new();
    let _hub = world.start(1);
    let stream = Cover {
        aggregate: UNREAD.to_string(),
        ..ledger(1)
    };
    world.disk.commit_to(&stream, 1);
    world.run();
    assert!(world.ledger.books().is_empty());
    assert!(world.disk.reads().is_empty());
}

/// Why: two spellings of one stream would be two entries, and two steps on it
/// side by side. The empty edition is malformed wherever a Cover is accepted
/// (types.proto), so it is refused, not read as main; so is a root that is
/// none.
#[test]
fn a_stream_has_one_key_and_a_malformed_one_has_none() {
    let main = ledger(1);
    let named = |edition: &str| Cover {
        edition: Some(edition.to_string()),
        ..ledger(1)
    };
    let key = StreamKey::try_from(&main).expect("a stream");
    assert_eq!(key.cover(), &main);
    assert_eq!(key.at(), StreamRef::try_from(&main).expect("a stream"));
    assert_ne!(StreamKey::try_from(&named("trial")), Ok(key));
    let rootless = Cover { root: None, ..main };
    for malformed in [named(""), rootless] {
        let refused = StreamKey::try_from(&malformed);
        assert!(matches!(refused, Err(StoreError::MalformedStream { .. })));
    }
}

/// The ledger of `root` forked at `sequence`, from main into "trial".
pub(super) fn forked(store: &MemoryStore, root: u8, sequence: u64) -> Cover {
    forked_from(store, root, None, "trial", sequence)
}

/// The ledger of `root` in the edition `parent` forked at `sequence` into
/// `edition`.
fn forked_from(
    store: &MemoryStore,
    root: u8,
    parent: Option<&str>,
    edition: &str,
    sequence: u64,
) -> Cover {
    let stream = Cover {
        edition: Some(edition.to_string()),
        ..ledger(root)
    };
    let parent = parent.map(str::to_string);
    let fork = EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(EditionCreated { parent })),
        })),
        meta: None,
    };
    let at = StreamRef::try_from(&stream).expect("a stream");
    now(angzarr_ports::EventStore::write(
        store,
        Write::append("ledger", at, sequence, &[fork]),
    ))
    .expect("forked");
    stream
}

/// Why: an edition's stream reads its parent's events below its fork, and
/// those are the parent's, handed under the parent's name. As the edition's
/// they would be handled twice (event-receivers.md 1). Its fork is handed to
/// nobody, and counts as handled: a stream that is nothing but a fork is not
/// left behind.
#[test]
fn an_editions_stream_is_handed_from_its_fork_which_is_not() {
    let mut world = World::new();
    world.disk.commit(1, 5);
    let _hub = world.start(1);
    let stream = forked(world.disk.plain(), 1, 3);
    world.run();
    assert!(world.ledger.books().is_empty());
    assert_eq!(position_in(world.disk.plain(), &stream), at(4));

    world.disk.commit_to(&stream, 2);
    world.run();
    assert_eq!(world.ledger.books(), [(stream.clone(), events(4, 6))]);
    assert_eq!(position_in(world.disk.plain(), &stream), at(6));
}

/// Why: the reason a stream waits at a hole reaches an operator as text, so
/// the crate's catalog has a message for it, using exactly its args.
#[test]
fn a_missing_event_has_its_message() {
    let (name, text) = crate::EN_US;
    let missing = coded_diagnostic::Report::new(MISSING.to_string()).arg("sequence", 4u64);
    let samples: Vec<Box<dyn coded_diagnostic::Diagnostic>> = vec![Box::new(missing)];
    assert_eq!(coded_diagnostic::catalog::check(name, text, &samples), []);
}

/// Why: a stream with a hole has lost an event. Handing what follows it would
/// skip one in silence (bus-interface.md 15.5): the stream is held at the
/// hole, marked, and tried again, since a store may be restored.
#[test]
fn a_missing_event_holds_its_stream_and_is_never_skipped() {
    let mut world = World::new();
    let _hub = world.start(1);
    world.disk.faulty.hollow(true);
    world.disk.commit(1, 2);
    world.run();
    assert!(world.ledger.books().is_empty());
    assert_eq!(world.disk.position(1), failed(0, MISSING));

    world.disk.faulty.hollow(false);
    world.pass(SECOND);
    assert_eq!(world.ledger.books_of(1), [events(0, 2)]);
    assert_eq!(world.disk.position(1), at(2));
}

/// Why: the same edition with more behind it than one read brings, on either
/// side of its fork. Looked for in the first events alone, the fork is not
/// found, or is forgotten by the next read, and the edition's events are
/// handed to nobody.
#[test]
fn an_editions_fork_is_found_however_far_it_is() {
    for (fork, own) in [(100, 2), (3, 150)] {
        let mut world = World::new();
        world.disk.commit(1, 100);
        let stream = forked(world.disk.plain(), 1, fork);
        let hub = world.start(1);
        world.disk.commit_to(&stream, own);
        world.run();
        let books = world.ledger.books().into_iter();
        let handed: Vec<u64> = books.flat_map(|(_, book)| book).collect();
        assert_eq!(handed, events(fork + 1, fork + 1 + own));
        drop(hub);
    }
}

/// Why: an edition forked from an edition reads that one's fork and events as
/// well. Its own begin at the last fork; from the first, its parent's would
/// be handed twice.
#[test]
fn an_edition_of_an_edition_is_handed_its_own_events_alone() {
    let mut world = World::new();
    world.disk.commit(1, 5);
    let parent = forked(world.disk.plain(), 1, 3);
    world.disk.commit_to(&parent, 2);
    let stream = forked_from(world.disk.plain(), 1, Some("trial"), "retrial", 5);
    let _hub = world.start(1);
    world.disk.commit_to(&stream, 1);
    world.run();
    assert_eq!(world.ledger.books(), [(stream, vec![6])]);
}

/// Why: a fork is handed to nobody, and the hub itself moves the position past
/// it. That write is like a step's: short of the end of a marked stream it
/// keeps the mark, or a crash there leaves nothing that says the rest is owed.
#[test]
fn a_mark_outlives_a_book_that_was_only_a_fork() {
    let mut world = World::one_a_call();
    world.disk.commit(1, 5);
    let stream = forked(world.disk.plain(), 1, 3);
    world.disk.commit_to(&stream, 1);
    let owed = Some(Waiting::Unfinished);
    put_in(world.disk.plain(), &stream, 0, owed);
    let hub = world.start(1);
    now(hub.take_up()).expect("read");
    world.fuse.cut(1);
    world.run();
    assert_eq!(position_in(world.disk.plain(), &stream), unfinished(4));
}

/// Why: an event lost from the middle of a stream, with later ones there. It
/// is what the gap a purge leaves looks like, and is none: what is before it
/// is handed, nothing after it, and the mark says which it is.
#[test]
fn an_event_missing_in_the_middle_is_never_skipped() {
    let mut world = World::new();
    let _hub = world.start(1);
    world.disk.lose(&ledger(1), 2);
    world.disk.commit(1, 5);
    world.run();
    world.pass(SECOND);
    assert_eq!(world.ledger.books_of(1), [events(0, 2)]);
    assert_eq!(world.disk.position(1), failed(2, MISSING));
}

/// Why: a purge keeps an ended edition's `EditionEnded`, so that one may
/// follow a gap; but only with a tombstone after it. With none, the event
/// before the end is lost, not purged.
#[test]
fn an_editions_end_after_a_lost_event_is_no_purge() {
    let mut world = World::new();
    world.disk.commit(1, 5);
    let stream = forked(world.disk.plain(), 1, 3);
    world.disk.commit_to(&stream, 2);
    let _hub = world.start(1);
    world.disk.lose(&stream, 5);
    ended(world.disk.plain());
    world.run();
    world.pass(SECOND);
    assert_eq!(world.ledger.books(), [(stream.clone(), vec![4])]);
    let position = position_in(world.disk.plain(), &stream);
    assert_eq!(position, failed(5, MISSING));
}

/// The edition "trial" ended.
fn ended(store: &MemoryStore) {
    let meta = angzarr_proto::v1::EventMeta::default();
    now(angzarr_ports::Editions::end_edition(store, "trial", &meta)).expect("ended");
}

/// Why: the edition's end that does follow a purge's gap. Taken for a lost
/// event, the handler would never be handed the purge, and its stream would be
/// held for ever.
#[cfg(feature = "purge")]
#[test]
fn a_purged_ended_edition_goes_on_from_its_end() {
    use angzarr_ports::Purge as _;
    let mut world = World::new();
    world.disk.commit(1, 5);
    let stream = forked(world.disk.plain(), 1, 3);
    world.disk.commit_to(&stream, 2);
    let _hub = world.start(1);
    ended(world.disk.plain());
    let at = StreamRef::try_from(&stream).expect("a stream");
    now(world.disk.plain().purge(at, 7)).expect("purged");
    world.run();
    assert_eq!(world.ledger.books(), [(stream.clone(), events(6, 8))]);
    assert_eq!(position_in(world.disk.plain(), &stream).next, 8);
}

/// Why: the mark itself says that an event is missing; then a restart, which
/// knows no head but the position. "Nothing here" is what the mark says, not
/// the end of the stream: taken for the end, the known loss would leave
/// readiness, and nobody would hear of it again. A store restored from an
/// older backup does this.
#[test]
fn a_start_does_not_take_a_missing_event_for_the_end() {
    let mut world = World::new();
    world.disk.put(1, 0, Some(Waiting::Failed(MISSING.into())));
    let hub = world.start(1);
    now(hub.take_up()).expect("read");
    world.run();
    assert_eq!(world.disk.position(1), failed(0, MISSING));
    world.disk.commit(1, 1);
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), at(1));
}

/// Why: a purge deletes a stream's events and leaves its tombstone at the
/// next sequence. To a handler behind it that is no hole: the tombstone is
/// its next event, whatever was deleted before it, and what follows it runs
/// on.
#[cfg(feature = "purge")]
#[test]
fn a_purged_stream_goes_on_from_its_tombstone() {
    use angzarr_ports::Purge as _;
    let mut world = World::new();
    world.disk.commit(1, 200);
    world.disk.put(1, 3, None);
    let _hub = world.start(1);
    now(world.disk.plain().purge(key(1).at(), 200)).expect("purged");
    world.disk.commit(1, 1);
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(200, 202)]);
    assert_eq!(world.disk.position(1), at(202));
}

// ------------------------------------------------------- what is held

/// Why: a target that is away must not stop the handler's other streams
/// (8a.2). The held one leaves its instance to them.
#[test]
fn a_held_stream_gives_its_slot_to_another() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Fails("target-away"));
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.disk.commit(2, 1);
    world.run();
    assert_eq!(world.disk.position(1), failed(0, "target-away"));
    assert_eq!(world.disk.position(2), at(1));
}

/// Why: a failure must not need a person, or another command, to be tried
/// again. The delays are the host's curve, and each attempt is told how many
/// failed before it, which a limit counts by.
#[test]
fn a_held_stream_is_retried_with_no_further_call() {
    let mut world = World::new();
    for _ in 0..3 {
        world.ledger.next_on(1, Does::Fails("target-away"));
    }
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    world.pass(SECOND);
    world.pass(SECOND);
    assert_eq!(
        world.ledger.attempts(),
        [0, 1],
        "the second delay is longer"
    );
    world.pass(SECOND);
    world.pass(4 * SECOND);

    assert_eq!(world.ledger.attempts(), [0, 1, 2, 3]);
    assert_eq!(world.disk.position(1), at(1), "and the mark is gone");
}

/// Why: an outage of an hour must not write once a minute for each stream it
/// stopped (write amplification). The mark is written at the first failure,
/// and stands, whatever the later ones are called.
#[test]
fn a_second_failure_writes_nothing() {
    let mut world = World::new();
    for code in ["target-away", "target-slow", "target-away"] {
        world.ledger.next_on(1, Does::Fails(code));
    }
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    world.pass(SECOND);
    world.pass(2 * SECOND);

    assert_eq!(world.ledger.attempts(), [0, 1, 2]);
    assert_eq!(world.disk.faulty.attempts(), 1);
    assert_eq!(world.disk.position(1), failed(0, "target-away"));
}

/// Why: the one exception. A stream marked as only unfinished that then fails
/// would not be named by readiness, which names failures.
#[test]
fn an_unfinished_stream_that_fails_says_why() {
    let mut world = World::new();
    world.disk.commit(1, 1);
    world.disk.put(1, 0, Some(Waiting::Unfinished));
    world.ledger.next_on(1, Does::Fails("target-away"));
    let hub = world.start(1);
    now(hub.take_up()).expect("read");
    world.run();
    assert_eq!(world.disk.position(1), failed(0, "target-away"));
}

/// Why: a failure's args can quote an event, and a purge erases the event and
/// not the position. So the mark holds the code alone.
#[test]
fn a_mark_holds_no_content_of_the_event() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Fails("target-away"));
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    let error = failure("target-away");
    assert!(!error.args.is_empty(), "the failure quotes something");
    let waiting = world.disk.position(1).waiting.expect("marked");
    assert_eq!(waiting.code(), error.key);
}

/// Why: business code that panics is a failure as any other. If only the
/// tasks underneath caught it, the stream would be held with no mark, and a
/// restart would lose it.
#[test]
fn a_panic_is_held_and_marked_as_a_failure() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Panics);
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    assert!(world.disk.position(1).waiting.is_some());
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), at(1));
}

/// Why: a store that cannot be read for a moment is no failure of the
/// handler's, and must not lose the stream either: held, marked where the
/// mark can be saved, and tried again.
#[test]
fn events_that_cannot_be_read_hold_their_stream() {
    let mut world = World::new();
    let _hub = world.start(1);
    world.disk.faulty.fail_read(1);
    world.disk.commit(1, 1);
    world.run();
    assert!(world.ledger.books().is_empty());
    assert!(world.disk.position(1).waiting.is_some());
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), at(1));
}

/// Why: on a store that takes no write the mark cannot be saved. The stream is
/// held all the same, and the mark is tried again at each attempt, so it is
/// there as soon as there is room.
#[test]
fn a_mark_that_cannot_be_saved_is_tried_again_at_each_attempt() {
    let mut world = World::new();
    for _ in 0..2 {
        world.ledger.next_on(1, Does::Fails("target-away"));
    }
    let _hub = world.start(1);
    world.disk.faulty.fail([Fault::Unavailable]);
    world.disk.commit(1, 1);
    world.run();
    assert_eq!(world.disk.position(1), at(0));
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), failed(0, "target-away"));
}

/// Why: two copies of a handler. The other handled the stream while this
/// one's step ran, and this one then fails: its mark would say a stream waits
/// that does not, and stand until somebody read it. The mark lands only where
/// the position is still what the step read.
#[test]
fn a_slow_copy_cannot_mark_a_stream_that_moved() {
    let mut world = World::new();
    let (open, gate) = futures_channel::oneshot::channel();
    let does = Does::WaitsAndFails(gate, "target-away");
    world.ledger.next_on(1, does);
    let _hub = world.start(1);
    world.disk.commit(1, 2);
    world.run();
    world.disk.put(1, 2, None);
    open.send(()).expect("it waits");
    world.run();
    assert_eq!(world.disk.position(1), at(2));
    assert_eq!(world.ledger.books_of(1).len(), 1, "nothing is left to hand");
}

/// Why: the same race, lost by a step that succeeded. Nothing of it landed,
/// and it is no failure: the stream is read again from where the other copy
/// left it, at once.
#[test]
fn a_step_another_copy_overtook_goes_on_from_where_that_one_is() {
    let mut world = World::new();
    let gate = world.ledger.waits_on(1);
    let _hub = world.start(1);
    world.disk.commit(1, 4);
    world.run();
    world.disk.put(1, 3, None);
    drop(gate);
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(0, 4), events(3, 4)]);
    assert_eq!(world.disk.position(1), at(4));
    assert!(world.time.asked().is_empty(), "no delay");
}

/// Why: a slow handler must cost a commit nothing, and the hub one entry a
/// stream however many events come (8a.2). A thousand commits land while it
/// has the stream, and are handed in as many books as they fill.
#[test]
fn a_slow_handler_delays_no_commit_and_is_handed_all_of_them_after() {
    let mut world = World::new();
    let gate = world.ledger.waits_on(1);
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    for _ in 1..1000 {
        world.disk.commit(1, 1);
        world.run();
    }
    assert_eq!(world.ledger.books_of(1).len(), 1, "it has not moved");
    drop(gate);
    world.run();
    assert_eq!(world.ledger.books_of(1).concat(), events(0, 1000));
    assert!(world.ledger.books_of(1).len() < 25, "books, not events");
}

// ------------------------------------------------- the mark, and a restart

/// Why: 8d.2's first sequence. A stream is held at 0 with 200 events. The
/// target returns, and the first book moves the position without reaching the
/// end. Were the mark removed at that move, a crash now would leave nothing
/// that says the rest is owed: it stays, as unfinished, and the next start
/// handles the rest with no new event.
#[test]
fn a_mark_outlives_a_first_book_that_did_not_reach_the_end() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Fails("target-away"));
    let _hub = world.start(1);
    world.disk.commit(1, 200);
    world.run();
    world.fuse.cut(1);
    world.pass(SECOND);
    let position = world.disk.position(1);
    assert!((1..200).contains(&position.next), "one book: {position:?}");
    assert_eq!(position.waiting, Some(Waiting::Unfinished));

    world.crash();
    let hub = world.start(1);
    now(hub.take_up()).expect("read");
    world.run();
    assert_eq!(world.disk.position(1), at(200));
}

/// Why: ruling 66. A stream held when the process ended carries on after it,
/// with no new event, from the mark alone.
#[test]
fn a_held_stream_carries_on_after_a_restart_with_no_new_event() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Fails("target-away"));
    let _hub = world.start(1);
    world.disk.commit(1, 2);
    world.run();
    world.crash();
    let hub = world.start(1);
    now(hub.take_up()).expect("read");
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(0, 2)]);
    assert_eq!(world.disk.position(1), at(2));
}

/// Why: ruling 39. A start reads the handler's marks and looks for nothing
/// else: an event a crash left with no mark waits for its stream's next one,
/// which hands both. Listing every stream at a start is what this replaces.
#[test]
fn an_event_committed_before_a_crash_is_handed_by_its_streams_next_one() {
    let mut world = World::new();
    world.disk.commit(1, 1);
    let hub = world.start(1);
    now(hub.take_up()).expect("read");
    world.run();
    assert!(world.ledger.books().is_empty());
    assert!(world.disk.reads().is_empty(), "no stream is looked at");
    world.disk.commit(1, 1);
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(0, 2)]);
}

/// Why: a stop may mark a stream that is handled after all, a mark with
/// nothing behind it. The start reads the stream once, finds its end, and the
/// mark goes; or every start would read it, and readiness name it, for ever.
#[test]
fn a_mark_on_a_stream_already_read_to_its_end_goes_at_the_first_look() {
    let mut world = World::new();
    world.disk.commit(1, 2);
    world.disk.put(1, 2, Some(Waiting::Unfinished));
    let hub = world.start(1);
    now(hub.take_up()).expect("read");
    world.run();
    assert!(world.ledger.books().is_empty());
    assert_eq!(world.disk.position(1), at(2));
}

/// Why: marks that cannot be read are not an empty list: the host has to hear
/// of it, and ask again, or every held stream is lost to this run.
#[test]
fn a_start_that_cannot_read_its_marks_says_so() {
    struct Unreadable;
    impl super::Positions for Unreadable {
        fn position<'a>(
            &'a self,
            _: &'a StreamKey,
        ) -> angzarr_ports::BoxFuture<'a, Result<Position, StoreError>> {
            Box::pin(std::future::ready(Ok(Position::default())))
        }
        fn waiting(
            &self,
        ) -> angzarr_ports::BoxFuture<'_, Result<Vec<super::WaitingStream>, StoreError>> {
            Box::pin(std::future::ready(Err(StoreError::PurgeNotEnabled)))
        }
        fn save<'a>(
            &'a self,
            _: &'a [angzarr_ports::Mark<'a>],
        ) -> angzarr_ports::BoxFuture<'a, Result<(), StoreError>> {
            Box::pin(std::future::ready(Ok(())))
        }
    }
    let world = World::new();
    let hub = world.start_on(Arc::new(Unreadable));
    assert_eq!(now(hub.take_up()), Err(StoreError::PurgeNotEnabled));
}

// ------------------------------------------------ parked, halted, suspended

/// Why: ruling 76. A stream that gets an event while its handler is halted or
/// suspended is not handed it; it is marked, once, and the end of the halt
/// goes on with the marked streams, with no look through every stream.
#[test]
fn a_stream_met_while_halted_is_handled_after_the_release() {
    let mut world = World::new();
    world.ledger.pause(1, true);
    let hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    world.disk.commit(1, 1);
    world.run();
    assert!(world.ledger.books().is_empty());
    assert_eq!(world.disk.position(1), unfinished(0));
    assert_eq!(world.disk.faulty.attempts(), 1, "marked once");

    world.ledger.pause(1, false);
    now(hub.take_up()).expect("read");
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(0, 2)]);
    assert_eq!(world.disk.position(1), at(2));
}

/// Why: 8d.6's first race. The hub sees the halt; the halt ends and its
/// release lists the marks, which do not have the stream yet; then the
/// stream's mark is saved. Nobody would run it until a restart. So the hub
/// looks again once the mark is saved, and goes on with the stream itself.
#[test]
fn a_release_between_the_look_and_the_mark_misses_no_stream() {
    let mut world = World::new();
    world.ledger.pause(1, true);
    let hub = Arc::new(world.start(1));
    let (ledger, releasing) = (Arc::clone(&world.ledger), Arc::clone(&hub));
    world.disk.faulty.before(At::Write, move |store| {
        assert_eq!(position_in(store, &super::fixture::ledger(1)), at(0));
        ledger.pause(1, false);
        now(releasing.take_up()).expect("read");
    });
    world.disk.commit(1, 1);
    world.run();

    assert!(world.disk.faulty.ran(At::Write), "the race was forced");
    assert_eq!(world.ledger.books_of(1), [events(0, 1)]);
    assert_eq!(world.disk.position(1), at(1));
}

/// Why: the same race on a long stream. The mark just saved is the stream's
/// now, though the turn found none when it began: a first book short of the
/// end keeps it, or a crash after it leaves nothing that says the rest is owed.
#[test]
fn a_mark_saved_in_a_turn_outlives_its_book_too() {
    let mut world = World::new();
    world.ledger.pause(1, true);
    let _hub = world.start(1);
    let ledger = Arc::clone(&world.ledger);
    (world.disk.faulty).before(At::Write, move |_| ledger.pause(1, false));
    world.disk.commit(1, 200);
    world.fuse.cut(2);
    world.run();
    let position = world.disk.position(1);
    assert!((1..200).contains(&position.next), "one book: {position:?}");
    assert_eq!(position.waiting, Some(Waiting::Unfinished));
}

/// Why: a halted stream whose mark cannot be saved is known to nobody: the
/// release would not find it. The hub keeps it and tries the mark again, and
/// hands nothing meanwhile.
#[test]
fn a_halted_stream_whose_mark_is_not_saved_is_kept() {
    let mut world = World::new();
    world.ledger.pause(1, true);
    let hub = world.start(1);
    world
        .disk
        .faulty
        .fail([Fault::Unavailable, Fault::Unavailable]);
    world.disk.commit(1, 1);
    world.run();
    assert_eq!(world.disk.position(1), at(0));
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), unfinished(0));
    assert!(world.ledger.books().is_empty());

    world.ledger.pause(1, false);
    now(hub.take_up()).expect("read");
    world.run();
    assert_eq!(world.disk.position(1), at(1));
}

/// Why: whether a stream is parked, halted or suspended is read from a store,
/// which can fail. Not knowing is not "no": a stream a person stopped would be
/// handed on.
#[test]
fn a_stream_whose_pause_cannot_be_read_is_not_handed() {
    use std::sync::atomic::Ordering;
    let mut world = World::new();
    let _hub = world.start(1);
    (world.ledger.pauses_hidden).store(true, Ordering::Relaxed);
    world.disk.commit(1, 1);
    world.run();
    assert!(world.ledger.books().is_empty());
    assert!(world.disk.position(1).waiting.is_some());
    (world.ledger.pauses_hidden).store(false, Ordering::Relaxed);
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), at(1));
}

/// Why: a parked stream waits for a person. Its later events are dropped, the
/// store having them, and neither time nor a start tries it. When its letter
/// is deleted the store itself says the stream is unfinished and tells of it,
/// and everything dropped is handed.
#[test]
fn a_parked_stream_waits_for_its_release_and_then_misses_nothing() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Parks("undecodable"));
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    world.disk.commit(1, 1);
    world.run();
    world.pass(100 * SECOND);
    assert_eq!(world.ledger.books_of(1), [events(0, 1)]);
    assert_eq!(world.disk.position(1), failed(0, "undecodable"));

    world.crash();
    let hub = world.start(1);
    now(hub.take_up()).expect("read");
    world.run();
    assert!(
        world.ledger.books().is_empty(),
        "a start tries no parked one"
    );

    world.disk.delete_letters(1);
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(0, 2)]);
    assert_eq!(world.disk.position(1), at(2));
}

/// Why: found while the store was built. A commit names streams with an event
/// in ITS store. A handler of another process's events has none of them, so
/// the release of its parked stream is told to nobody. The mark is there, and
/// the release asks for the marks.
#[test]
fn a_released_stream_whose_events_are_elsewhere_is_found_by_its_mark() {
    let mut world = World::new();
    let elsewhere = World::new().disk;
    world.ledger.next_on(1, Does::Parks("undecodable"));
    let hub = world.start_with(1, elsewhere.plain().follow(), &elsewhere);
    elsewhere.commit(1, 1);
    world.run();
    elsewhere.commit(1, 1);
    world.run();
    world.disk.delete_letters(1);
    world.run();
    assert_eq!(world.ledger.books_of(1).len(), 1, "nobody told");

    now(hub.take_up()).expect("read");
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(0, 1), events(0, 2)]);
    assert_eq!(world.disk.position(1), at(2));
}

/// Why: a stream that is told of again by a release or a start keeps the
/// delay it is held with: a halt that ends on one stream must not send every
/// held one at a target that is away.
#[test]
fn taking_up_the_marks_cuts_no_hold_short() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Fails("target-away"));
    let hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    now(hub.take_up()).expect("read");
    world.run();
    assert_eq!(world.ledger.books_of(1).len(), 1);
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), at(1));
}

/// Why: a position reset to 0 (a rebuild) is a mark, as the plan recommends:
/// the reset writes `Unfinished` at 0, and asks for the marks. A quiet stream
/// is then handed again from its start with no new event, and a crash after
/// the reset changes nothing.
#[test]
fn a_stream_reset_to_its_start_is_handed_again_whole() {
    let mut world = World::new();
    let _hub = world.start(1);
    world.disk.commit(1, 3);
    world.run();
    world.disk.put(1, 0, Some(Waiting::Unfinished));

    world.crash();
    let hub = world.start(1);
    now(hub.take_up()).expect("read");
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(0, 3)]);
    assert_eq!(world.disk.position(1), at(3));
}

/// Why: the reset can land while a step runs on the stream. The step's write
/// must not undo it: it expects the position it read, so it is refused, and
/// the stream is read again from 0.
#[test]
fn a_reset_under_a_running_step_is_not_undone_by_it() {
    let mut world = World::new();
    let hub = world.start(1);
    world.disk.commit(1, 3);
    world.run();
    let gate = world.ledger.waits_on(1);
    world.disk.commit(1, 1);
    world.run();
    world.disk.put(1, 0, Some(Waiting::Unfinished));
    now(hub.take_up()).expect("read");
    drop(gate);
    world.run();

    let books = world.ledger.books_of(1);
    assert_eq!(books, [events(0, 3), events(3, 4), events(0, 4)]);
    assert_eq!(world.disk.position(1), at(4));
}

// ------------------------------------------------------ told of by the host

/// Why: a person asks for one stream to be caught up, or a host for a read
/// model to be, and has to hear when it is: when every event below the head
/// it named is handled, however many turns that takes.
#[test]
fn a_stream_told_of_by_the_host_answers_once_it_is_handled() {
    let mut world = World::new();
    world.disk.commit(1, 200);
    let hub = world.start(1);
    let gate = world.ledger.waits_on(1);
    let told = world.pool.spawn_watched(hub.tell(&key(1), 200));
    world.run();
    assert_eq!(told.take(), None);
    drop(gate);
    world.run();
    assert_eq!(told.take(), Some(Turned::To { next: 200 }));
    assert_eq!(world.ledger.books_of(1).concat(), events(0, 200));

    let again = hub.tell(&key(1), 200);
    assert_eq!(world.finish(again), Turned::To { next: 200 });
    assert_eq!(world.ledger.books_of(1).concat().len(), 200);
}

/// Why: a turn that began before the event was there says nothing of it. The
/// answer is the next one's.
#[test]
fn a_running_step_does_not_answer_for_a_later_event() {
    let mut world = World::new();
    let hub = world.start(1);
    let first = world.ledger.waits_on(1);
    let second = world.ledger.waits_on(1);
    world.disk.commit(1, 1);
    world.run();
    world.disk.commit(1, 1);
    let told = world.pool.spawn_watched(hub.tell(&key(1), 2));
    drop(first);
    world.run();
    assert_eq!(world.disk.position(1), at(1));
    assert_eq!(told.take(), None);
    drop(second);
    world.run();
    assert_eq!(told.take(), Some(Turned::To { next: 2 }));
}

/// Why: a caller that waits for a stream that fails would wait for as long as
/// the target is away. It is told why, whole: the mark has the code alone.
/// The stream's own retries go on.
#[test]
fn a_stream_that_fails_tells_whoever_told_of_it() {
    let mut world = World::new();
    world.disk.commit(1, 1);
    let hub = world.start(1);
    for _ in 0..2 {
        world.ledger.next_on(1, Does::Fails("target-away"));
    }
    let why = Turned::Held(failure("target-away"));
    let first = hub.tell(&key(1), 1);
    assert_eq!(world.finish(first), why);

    let during = world.pool.spawn_watched(hub.tell(&key(1), 1));
    world.run();
    assert_eq!(during.take(), None, "held: its next attempt says");
    world.pass(SECOND);
    assert_eq!(during.take(), Some(why));
    world.pass(2 * SECOND);
    assert_eq!(world.disk.position(1), at(1));
}

/// Why: three streams nothing will be handled on: one a person stopped, one
/// the handler does not read, one the stop came before. Each caller hears it,
/// and none waits for ever.
#[test]
fn a_stream_that_gets_no_turn_tells_whoever_told_of_it() {
    let mut world = World::new();
    let hub = world.start(1);
    world.disk.commit(1, 1);
    world.ledger.pause(1, true);
    let paused = hub.tell(&key(1), 1);
    assert_eq!(world.finish(paused), Turned::Paused);

    let unread = Cover {
        aggregate: UNREAD.to_string(),
        ..ledger(1)
    };
    let unread = StreamKey::try_from(&unread).expect("a stream");
    let unread = hub.tell(&unread, 1);
    assert_eq!(world.finish(unread), Turned::Unread);

    let gate = world.ledger.waits_on(2);
    world.disk.commit(2, 1);
    world.run();
    let late = world.pool.spawn_watched(hub.tell(&key(3), 1));
    let stopping = world.pool.spawn_watched(hub.stop());
    drop(gate);
    world.run();
    world.finish(stopping.take().expect("stopped").mark());
    assert_eq!(late.take(), Some(Turned::Stopped));
}

// -------------------------------------------------------------- the stop

/// Why: ruling 75. A normal stop keeps what only waited its turn: marked, and
/// named to the host, and the next start handles it with no new event.
#[test]
fn a_stop_marks_what_only_waited_and_the_next_start_handles_it() {
    let mut world = World::new();
    let gate = world.ledger.waits_on(1);
    let hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    world.disk.commit(2, 3);
    world.run();
    let stopping = world.pool.spawn_watched(hub.stop());
    world.run();
    drop(gate);
    world.run();
    let stopping = stopping.take().expect("the running step has ended");
    let left = world.finish(stopping.mark());

    let waited = Unhandled {
        stream: key(2),
        from: Some(0),
        head: 3,
        held: None,
        saved: Saved::Now,
    };
    assert_eq!(left, [waited]);
    assert_eq!(world.disk.position(1), at(1), "it finished");
    assert_eq!(world.disk.position(2), unfinished(0));

    world.crash();
    let hub = world.start(1);
    now(hub.take_up()).expect("read");
    world.run();
    assert_eq!(world.disk.position(2), at(3));
}

/// Why: 8d.6's second race. An aggregate still finishing a call commits after
/// the handler has stopped. The handler's follower goes on being told, and the
/// marks are made last, so the event is found.
#[test]
fn an_event_committed_while_stopping_is_marked() {
    let mut world = World::new();
    let hub = world.start(1);
    world.run();
    let stopping = world.finish(hub.stop());
    world.disk.commit(1, 1);
    let left = world.finish(stopping.mark());
    assert_eq!(left.len(), 1);
    assert_eq!(world.disk.position(1), unfinished(0));
}

/// Why: 8d.6's third. The stop marks every stream in one write, and each mark
/// is conditional. One stream another process has moved since would refuse
/// them all: it is left out, being handled there, and the rest are saved.
#[test]
fn a_stream_another_process_moved_does_not_lose_the_others_marks() {
    let mut world = World::new();
    let hub = world.start(1);
    world.run();
    let stopping = world.finish(hub.stop());
    for root in 1..=3 {
        world.disk.commit(root, 1);
    }
    world.disk.faulty.before(At::Write, |store| {
        put_in(store, &ledger(2), 1, None);
    });
    let left = world.finish(stopping.mark());

    let mut named: Vec<StreamKey> = left.into_iter().map(|one| one.stream).collect();
    named.sort_by_key(|stream| stream.at().root);
    assert_eq!(named, [key(1), key(3)]);
    assert_eq!(world.disk.position(1), unfinished(0));
    assert_eq!(world.disk.position(2), at(1));
    assert_eq!(world.disk.position(3), unfinished(0));
}

/// Why: the same, but the other process moved it only part of the way. It was
/// told nothing of the events committed here, so nobody would handle the rest:
/// the stream is still owed, from where it stands now.
#[test]
fn a_stream_another_process_moved_part_of_the_way_is_still_marked() {
    let mut world = World::new();
    let hub = world.start(1);
    world.run();
    let stopping = world.finish(hub.stop());
    world.disk.commit(1, 5);
    world.disk.faulty.before(At::Write, |store| {
        put_in(store, &ledger(1), 2, None);
    });
    let left = world.finish(stopping.mark());
    assert_eq!(left.len(), 1);
    assert_eq!((left[0].from, left[0].saved), (Some(2), Saved::Now));
    assert_eq!(world.disk.position(1), unfinished(2));
}

/// `count` streams, each with an event nobody has handled.
fn crowd(world: &World, count: usize) {
    for number in 0..count as u64 {
        let mut stream = ledger(1);
        let root = stream.root.as_mut().expect("a root");
        let mut bytes = root.value.to_vec();
        bytes[..8].copy_from_slice(&number.to_be_bytes());
        root.value = bytes.into();
        world.disk.commit_to(&stream, 1);
    }
}

/// Why: a disk that is nearly full refuses a large write where a small one
/// lands, and a store can be busy for a moment. Neither may cost every stream
/// its mark: they are written in pieces, a refused piece is tried once more,
/// and only its own streams are left without.
#[test]
fn a_refused_write_at_the_stop_costs_only_its_own_streams() {
    for (refusals, unsaved) in [(1, 0), (2, PIECE)] {
        let mut world = World::new();
        let hub = world.start(1);
        world.run();
        let stopping = world.finish(hub.stop());
        crowd(&world, PIECE + 50);
        let faults = (0..refusals).map(|_| Fault::Unavailable);
        world.disk.faulty.fail(faults.collect::<Vec<_>>());
        let left = world.finish(stopping.mark());
        assert_eq!(left.len(), PIECE + 50);
        let not = left.iter().filter(|one| one.saved == Saved::Not);
        assert_eq!(not.count(), unsaved);
    }
}

/// Why: a position that cannot be read is not "nothing is owed": the host has
/// to be told of the stream. Its mark may be kept elsewhere than the position
/// (a projector's own database), so it is written all the same, and only
/// where that is refused is the stream not saved.
#[test]
fn a_stop_that_cannot_read_a_position_marks_the_stream_and_says_so() {
    for (faults, saved) in [(vec![], Saved::Now), (vec![Fault::Unavailable], Saved::Not)] {
        let mut world = World::new();
        let hub = world.start(1);
        world.run();
        let stopping = world.finish(hub.stop());
        world.disk.commit(1, 1);
        world.disk.hide_positions(1);
        world.disk.faulty.fail(faults);
        let left = world.finish(stopping.mark());
        assert_eq!(left.len(), 1);
        assert_eq!((left[0].from, left[0].saved), (None, saved));
    }
}

/// Why: the commits since the stop name every stream of the store. A mark on
/// one the handler does not read would be named by readiness for ever: no step
/// will clear it.
#[test]
fn a_stop_marks_no_stream_the_handler_does_not_read() {
    let mut world = World::new();
    let hub = world.start(1);
    world.run();
    let stopping = world.finish(hub.stop());
    let unread = Cover {
        aggregate: UNREAD.to_string(),
        ..ledger(1)
    };
    world.disk.commit_to(&unread, 1);
    assert_eq!(world.finish(stopping.mark()), []);
    assert_eq!(position_in(world.disk.plain(), &unread), at(0));
}

/// Why: a stop writes nothing for a stream that is already marked (it was not
/// the stop that stopped it), and the host is told which it was: a warning is
/// for what readiness has not been naming.
#[test]
fn a_stream_held_before_the_stop_is_named_with_its_failure() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Fails("target-away"));
    let hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    let writes = world.disk.faulty.attempts();
    let stopping = world.finish(hub.stop());
    let left = world.finish(stopping.mark());

    assert_eq!(left.len(), 1);
    assert_eq!(left[0].saved, Saved::Before);
    let held = left[0].held.as_ref().map(|hold| &hold.error);
    assert_eq!(held, Some(&failure("target-away")));
    assert_eq!(world.disk.faulty.attempts(), writes);
    assert_eq!(world.disk.position(1), failed(0, "target-away"));
}

/// Why: a held stream whose mark no attempt could save is saved by the stop,
/// if the store has room again, and under its failure's code: as unfinished,
/// readiness would not name it.
#[test]
fn a_held_stream_with_no_mark_is_given_its_failures_at_the_stop() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Fails("target-away"));
    let hub = world.start(1);
    world.disk.faulty.fail([Fault::Unavailable]);
    world.disk.commit(1, 1);
    world.run();
    let stopping = world.finish(hub.stop());
    let left = world.finish(stopping.mark());
    assert_eq!(left[0].saved, Saved::Now);
    assert_eq!(world.disk.position(1), failed(0, "target-away"));
}

/// The mark of a stream that waits at `next` for the aggregate `kitchen`.
fn awaits_kitchen(next: u64) -> Position {
    Position {
        next,
        waiting: Some(Waiting::Target {
            code: "target-away".to_string(),
            target: "kitchen".to_string(),
        }),
    }
}

/// Why (ruling 89): an operator who reads that a stream is held has to be
/// told where the fault is. A handler that says whose failure it met has it
/// in the mark, and still once it has failed again: that mark stands, and
/// writing it at each attempt would cost a write for as long as the target
/// is away.
#[test]
fn a_stream_held_by_its_targets_failure_names_the_target() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::FailsAt("kitchen"));
    let hub = world.start(1);
    world.disk.commit(1, 1);
    let turned = world.pool.spawn_watched(hub.tell(&key(1), 1));
    world.run();
    assert_eq!(turned.take(), Some(Turned::Held(failure("target-away"))));
    assert_eq!(world.disk.position(1), awaits_kitchen(0));
    world.ledger.next_on(1, Does::FailsAt("kitchen"));
    let writes = world.disk.faulty.attempts();
    world.pass(SECOND);
    assert_eq!(world.ledger.books_of(1).len(), 2, "tried again");
    assert_eq!(world.disk.faulty.attempts(), writes);
    assert_eq!(world.disk.position(1), awaits_kitchen(0));
}

/// Why: a mark no attempt could save is the stop's to save, and it is read
/// after the restart by the same operator: the target is named there too.
#[test]
fn a_stop_names_the_target_of_a_hold_it_saves() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::FailsAt("kitchen"));
    let hub = world.start(1);
    world.disk.faulty.fail([Fault::Unavailable]);
    world.disk.commit(1, 1);
    world.run();
    let stopping = world.finish(hub.stop());
    let left = world.finish(stopping.mark());
    assert_eq!(left[0].saved, Saved::Now);
    assert_eq!(world.disk.position(1), awaits_kitchen(0));
}

/// Why: the host's warning has to be true. What a stop could not save is lost
/// to the next start, and says so.
#[test]
fn a_stop_that_cannot_save_says_so() {
    let mut world = World::new();
    let hub = world.start(1);
    world.run();
    let stopping = world.finish(hub.stop());
    world.disk.commit(1, 1);
    let twice = [Fault::Unavailable, Fault::Unavailable];
    world.disk.faulty.fail(twice);
    let left = world.finish(stopping.mark());
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].saved, Saved::Not);
}

/// Why: a commit told of and handled before the stop leaves nothing: a stop
/// of a handler that kept up reads no more than it must, writes nothing and
/// warns of nothing.
#[test]
fn a_stop_with_nothing_owed_writes_nothing() {
    let mut world = World::new();
    let hub = world.start(2);
    world.disk.commit(1, 1);
    world.run();
    let writes = world.disk.faulty.attempts();
    let stopping = world.finish(hub.stop());
    assert_eq!(world.finish(stopping.mark()), []);
    assert_eq!(world.disk.faulty.attempts(), writes);
}

/// Why: a hub that is dropped stops, as every component does: its tasks end,
/// and none is left on the host's executor.
#[test]
fn a_dropped_hub_leaves_no_task() {
    let mut world = World::new();
    let hub = world.start(3);
    world.run();
    drop(hub);
    world.run();
    assert_eq!(world.pool.live(), 0);
}

/// Why: the fixture's own store helpers name events by sequence; a test above
/// that reads them wrong would prove nothing.
#[test]
fn the_fixtures_events_are_dense_from_zero() {
    let store = MemoryStore::default();
    append_to(&store, &ledger(1), 2);
    let read = now(angzarr_ports::EventStore::read(
        &store,
        key(1).at(),
        0,
        None,
    ));
    assert_eq!(read.expect("read").pages, [event(0), event(1)]);
}
