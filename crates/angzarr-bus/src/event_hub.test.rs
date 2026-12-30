//! What a handler is given, in what order, and what waits, told by the
//! store's own commits. A feed's messages are in `event_hub_feed.test.rs`,
//! and a crash at every point in `event_hub_crash.test.rs`.

use std::time::Duration;

use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{StoreError, StreamRef};
use angzarr_proto::v1::Cover;

use super::fixture::{append_to, event, key, ledger, now, tell, Does, World, UNREAD};
use super::{StreamKey, Turned, MISSING};
use crate::component::Deadline;

const SECOND: Duration = Duration::from_secs(1);

/// The sequences from `from` up to `to`.
fn events(from: u64, to: u64) -> Vec<u64> {
    (from..to).collect()
}

// -------------------------------------------------------- what is handed

/// Why: the plain case, and its cost. A commit is handed once, from the
/// position on, and the step's own write is the only one: the hub writes
/// nothing (ruling 66: normal running writes nothing more).
#[test]
fn normal_running_writes_the_steps_own_write_alone() {
    let mut world = World::new();
    let _hub = world.start(1);
    world.disk.commit(1, 3);
    world.run();
    world.disk.commit(1, 1);
    world.run();

    assert_eq!(world.ledger.books_of(1), [events(0, 3), events(3, 4)]);
    assert_eq!(world.disk.position(1), 4);
    assert_eq!(world.disk.faulty.attempts(), 2, "the two steps' writes");
}

/// Why: events that were committed while nobody listened are a gap before the
/// one that is told of. The hub reads them from the store and hands them
/// first; an event is never skipped, and none handled is handed again.
#[test]
fn a_gap_before_the_event_told_of_is_read_from_the_store() {
    let mut world = World::new();
    world.disk.commit(1, 5);
    world.disk.put(1, 2);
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
    assert_eq!(world.disk.position(1), 5);
}

/// Why: a step that says it handled something and moved nothing would be
/// given the same book for ever, at full speed. It is the handler's bug, and
/// waits as long as anything that is away.
#[test]
fn a_step_that_handles_nothing_and_says_it_did_is_held() {
    let mut world = World::new();
    world.disk.commit(1, 5);
    world.disk.put(1, 2);
    world.ledger.next_on(1, Does::StopsAt(2));
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    assert_eq!(world.ledger.books_of(1).len(), 1);
    assert_eq!(world.ledger.held().len(), 1);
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
    assert_eq!(world.ledger.held().len(), 1);
    world.pass(SECOND);
    assert_eq!(world.ledger.books_of(1), [events(0, 5), events(0, 5)]);
    assert_eq!(world.disk.position(1), 5);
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

/// Why (C-2288): a handler that tried three times before it said that what it
/// needs is away has spent its quick tries. Counted as one, the host's alert
/// would come two attempts late.
#[test]
fn a_held_stream_counts_the_tries_its_handler_made() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::AwayAfter(3, "target-away"));
    world.ledger.next_on(1, Does::Away("target-away"));
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    world.pass(SECOND);
    let away = |failures| (Some(0), "target-away".to_string(), failures);
    assert_eq!(world.ledger.held(), [away(3), away(2)]);
}

/// Why (C-2421, C-2423): the other copy may have died, and nobody says so: the pauses
/// grow, and would go on long after its time is up. Until then they are the usual ones,
/// for it may be done sooner; and so where no time is known, or the store would be asked
/// without a pause. It is no failure, so the host hears nothing.
#[test]
fn a_stream_another_copy_is_at_is_tried_when_its_time_is_up_at_the_latest() {
    for (left, tried) in [(400, 400), (9_000, 1_000), (0, 1_000)] {
        let mut world = World::new();
        world.ledger.next_on(1, Does::Elsewhere(left));
        let _hub = world.start(1);
        world.disk.commit(1, 1);
        world.run();
        world.pass(Duration::from_millis(tried - 1));
        assert_eq!(world.disk.position(1), 0, "{left} ms left: not yet");
        world.pass(Duration::from_millis(1));
        assert_eq!(world.disk.position(1), 1, "{left} ms left");
        assert_eq!(world.ledger.held(), []);
    }
}

/// Why: a handler has few places, and one that tries again by itself keeps its own
/// while it pauses. It can leave that to the hub only if it is told that the stream
/// waits already; told so of an event that never did, it would not try that again.
#[test]
fn a_handler_is_told_that_its_stream_has_waited() {
    let mut world = World::one_a_call();
    for _ in 0..2 {
        world.ledger.next_on(1, Does::Away("target-away"));
    }
    let _hub = world.start(1);
    world.disk.commit(1, 2);
    world.disk.commit(2, 1);
    world.run();
    for _ in 0..8 {
        world.pass(SECOND);
    }
    assert_eq!(world.ledger.waited_on(1), [false, true, true, false]);
    assert_eq!(world.ledger.waited_on(2), [false]);
}

/// Why: the reason a stream waits at a hole reaches an operator as text, so
/// the crate's catalog has a message for it, using exactly its args.
#[test]
fn a_missing_event_has_its_message() {
    let (name, text) = crate::EN_US;
    let missing = coded_diagnostic::Report::new(MISSING.to_string())
        .arg("sequence", 4u64)
        .arg("stream", "ledger/00000000-0000-0000-0000-000000000001");
    let samples: Vec<Box<dyn coded_diagnostic::Diagnostic>> = vec![Box::new(missing)];
    assert_eq!(coded_diagnostic::catalog::check(name, text, &samples), []);
}

/// Why (ruling 436, C-1192): a stream with a hole has lost an event. Handing what
/// follows it would skip one in silence: the stream is held at the hole, its
/// host told at every attempt that the store is damaged, and tried again, since a
/// store may be restored.
#[test]
fn a_missing_event_holds_its_stream_and_is_never_skipped() {
    let mut world = World::new();
    world.disk.commit(1, 1);
    let _hub = world.start(1);
    world.disk.faulty.hollow(true);
    world.disk.commit(1, 1);
    world.run();
    world.pass(SECOND);
    assert!(world.ledger.books().is_empty());
    let missing = |failures| (Some(0), "angzarr-ports-store-damaged".to_string(), failures);
    assert_eq!(world.ledger.held(), [missing(1), missing(2)]);
    assert_eq!(world.disk.letter(1), None, "there is no event to keep");

    world.disk.faulty.hollow(false);
    world.pass(2 * SECOND);
    assert_eq!(world.ledger.books_of(1), [events(0, 2)]);
    assert_eq!(world.disk.position(1), 2);
}

/// Why (C-1192): events lost, more of them than one read takes, with a later one
/// there. A hole is damage however long it is: read as a store that lags, it would
/// have nobody repair it.
#[test]
fn a_long_hole_is_damage_too() {
    let mut world = World::new();
    let hole = 3 * super::events::PAGE;
    world.disk.lose(&ledger(1), 0..hole);
    world.disk.commit(1, hole + 1);
    let hub = world.start_fed(1);
    tell(&hub, 1, hole + 1);
    world.run();
    let damaged = (Some(0), "angzarr-ports-store-damaged".to_string(), 1);
    assert_eq!(world.ledger.held(), [damaged]);
    assert!(world.ledger.books().is_empty());
}

/// Why (C-1192): the hub can be told of an event that never landed, or of one that a copy does not
/// have yet.
/// Nothing later is there, so nothing says that it was lost: the store cannot tell
/// for now. The stream waits, and goes on once the event is there.
#[test]
fn an_event_told_of_that_nothing_follows_is_waited_for_and_no_damage() {
    let mut world = World::new();
    world.disk.commit(1, 1);
    world.disk.put(1, 1);
    let hub = world.start_fed(1);
    tell(&hub, 1, 2);
    world.run();
    world.pass(SECOND);
    let waits = |failures| {
        let away = "angzarr-ports-store-unavailable".to_string();
        (Some(1), away, failures)
    };
    assert_eq!(world.ledger.held(), [waits(1), waits(2)]);

    world.disk.commit(1, 1);
    world.pass(2 * SECOND);
    assert_eq!(world.ledger.books_of(1), [[1]]);
    assert_eq!(world.disk.position(1), 2);
}

/// Why: an event lost from the middle of a stream, with later ones there. It
/// is what the gap a delete leaves looks like, and is none: what is before it
/// is handed, and nothing after it.
#[test]
fn an_event_missing_in_the_middle_is_never_skipped() {
    let mut world = World::new();
    world.disk.lose(&ledger(1), 2..3);
    world.disk.commit(1, 4);
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    world.pass(SECOND);
    assert_eq!(world.ledger.books_of(1), [events(0, 2)]);
    assert_eq!(world.disk.position(1), 2);
}

/// Why: a delete removes a stream's events and leaves its tombstone at the
/// next sequence. To a handler behind it that is no hole: the tombstone is
/// its next event, whatever was deleted before it, and what follows it runs
/// on.
#[test]
fn a_deleted_stream_goes_on_from_its_tombstone() {
    use angzarr_ports::Delete as _;
    let mut world = World::new();
    world.disk.commit(1, 200);
    world.disk.put(1, 3);
    let _hub = world.start(1);
    now(world
        .disk
        .plain()
        .delete(key(1).at(), 200, &Default::default(), &[]))
    .expect("deleted");
    world.disk.commit(1, 1);
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(200, 202)]);
    assert_eq!(world.disk.position(1), 202);
}

// ------------------------------------------------------- what is held

/// Why: a target that is away must not stop the handler's other streams
/// (8a.2). The held one leaves its instance to them.
#[test]
fn a_held_stream_gives_its_slot_to_another() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Away("target-away"));
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.disk.commit(2, 1);
    world.run();
    assert_eq!((world.disk.position(1), world.disk.position(2)), (0, 1));
}

/// Why (C-2288): what is away must not need a person, or another event, to be
/// tried again. The delays are the host's curve; each attempt is told to the
/// host with how many failed, which its alerts count by; and an outage writes
/// nothing, however long.
#[test]
fn a_held_stream_is_retried_with_no_further_call() {
    let mut world = World::new();
    for _ in 0..3 {
        world.ledger.next_on(1, Does::Away("target-away"));
    }
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    world.pass(SECOND);
    world.pass(SECOND);
    let away = |failures| (Some(0), "target-away".to_string(), failures);
    assert_eq!(
        world.ledger.held(),
        [away(1), away(2)],
        "the second delay is longer"
    );
    world.pass(SECOND);
    assert_eq!(world.disk.faulty.attempts(), 0);
    assert_eq!(world.disk.letter(1), None);
    world.pass(4 * SECOND);

    assert_eq!(world.ledger.held(), [away(1), away(2), away(3)]);
    assert_eq!(world.disk.position(1), 1);
}

/// Why: a panic of the step's own, outside the business code it catches, is
/// not known to be the event's. If only the tasks underneath caught it, the
/// host would not be told, nor its own curve kept.
#[test]
fn a_panic_of_the_step_is_held_and_told() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Panics);
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    let panicked = angzarr_proto::CodedError::panicked().key;
    assert_eq!(world.ledger.held(), [(Some(0), panicked, 1)]);
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), 1);
}

/// Why (C-2288): a store that cannot be read for a moment is no failure of the
/// handler's, and must not lose the stream either: no letter, held, and gone
/// on with by itself. It is so for the events and for the position, which then
/// nobody can say.
#[test]
fn a_store_that_cannot_be_read_holds_the_stream() {
    for hides_position in [false, true] {
        let mut world = World::new();
        // Nobody was told of the first: the second finds it missing.
        world.disk.commit(1, 1);
        let _hub = world.start(1);
        match hides_position {
            true => world.disk.hide_positions(1),
            false => world.disk.faulty.fail_read(1),
        }
        world.disk.commit(1, 1);
        world.run();
        assert!(world.ledger.books().is_empty());
        let held = world.ledger.held();
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].0, (!hides_position).then_some(0));
        assert_eq!(world.disk.letter(1), None);
        world.pass(SECOND);
        assert_eq!(world.disk.position(1), 2);
    }
}

/// Why: two copies of a handler. The other handled the event while this one's
/// step ran, and this one then gives it up: its letter would be of an event
/// that was handled, and nothing would ever remove it. It is refused, and the
/// stream read again from where it is.
#[test]
fn a_slow_copy_leaves_no_letter_of_an_event_that_was_handled() {
    let mut world = World::new();
    let (open, gate) = futures_channel::oneshot::channel();
    world
        .ledger
        .next_on(1, Does::WaitsAndGivesUp(gate, "bad-event"));
    let _hub = world.start(1);
    world.disk.commit(1, 2);
    world.run();
    world.disk.put(1, 2);
    open.send(()).expect("it waits");
    world.run();
    assert_eq!(world.disk.position(1), 2);
    assert_eq!(world.disk.letter(1), None);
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
    world.disk.put(1, 3);
    drop(gate);
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(0, 4), events(3, 4)]);
    assert_eq!(world.disk.position(1), 4);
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

// ------------------------------------------------- given up, and a restart

/// Why (C-1158): an event that was given up holds what follows it, and is
/// handed again with the stream's next event, before it. Neither time nor a
/// start hands it, its dead letter having taken it out of what waits; and the
/// handler's other streams go on.
#[test]
fn an_event_given_up_is_handed_again_with_its_streams_next_one() {
    let mut world = World::new();
    for _ in 0..2 {
        world.ledger.next_on(1, Does::GivesUp("bad-event"));
    }
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    world.disk.commit(2, 1);
    world.pass(100 * SECOND);
    assert_eq!(world.ledger.books_of(1), [events(0, 1)]);
    assert_eq!(world.disk.position(2), 1);

    world.crash();
    world.ledger.next_on(1, Does::GivesUp("bad-event"));
    let _hub = world.start(1);
    world.run();
    assert!(world.ledger.books().is_empty(), "nothing waits behind it");

    world.disk.commit(1, 1);
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(0, 2)]);
    assert_eq!(world.disk.position(1), 0);
    assert_eq!(world.disk.letter(1).map(|letter| letter.failures), Some(2));
    world.disk.commit(1, 1);
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(0, 2), events(0, 3)]);
    assert_eq!(world.disk.position(1), 3);
    assert_eq!(world.disk.letter(1), None);
}

/// Why: who asks for a stream may not know its head, and names one that is far
/// enough. What the turn saw is what it read and what came, not what it was
/// told: else an event committed once its letter was being written would be taken
/// for one it saw.
#[test]
fn a_head_told_of_past_the_stream_hides_no_later_event() {
    let mut world = World::new();
    let (open, gate) = futures_channel::oneshot::channel();
    (world.ledger).next_on(1, Does::GivesUpInTheWrite(gate, "bad-event"));
    world.disk.commit(1, 1);
    let hub = world.start(1);
    tell(&hub, 1, u64::MAX);
    world.run();
    world.disk.commit(1, 1);
    world.run();
    open.send(()).expect("it waits");
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(0, 1), events(0, 2)]);
}

/// Why: a start looks at no stream of itself: an event that was saved for nobody, before
/// the handler was there, waits for its stream's next one, which hands both.
#[test]
fn an_event_that_was_saved_for_nobody_is_handed_by_its_streams_next_one() {
    let mut world = World::new();
    world.disk.commit(1, 1);
    let _hub = world.start(1);
    world.run();
    assert!(world.ledger.books().is_empty());
    assert!(world.disk.reads().is_empty(), "no stream is looked at");
    world.disk.commit(1, 1);
    world.run();
    assert_eq!(world.ledger.books_of(1), [events(0, 2)]);
}

// ------------------------------------------------ suspended, and reset

/// Why: a stream that gets an event while its handler is suspended is not
/// handed it, and nothing is written for it. Whatever ends the suspension
/// tells of the stream, and what waited is handed.
#[test]
fn a_stream_met_while_suspended_is_handled_after_the_release() {
    let mut world = World::new();
    world.ledger.pause(1, true);
    let hub = world.start(1);
    for _ in 0..2 {
        world.disk.commit(1, 1);
        world.run();
    }
    assert!(world.ledger.books().is_empty());
    assert_eq!(world.disk.faulty.attempts(), 0);

    world.ledger.pause(1, false);
    assert_eq!(world.called(&hub, 1, 2), Turned::To { next: 2 });
    assert_eq!(world.ledger.books_of(1), [events(0, 2)]);
}

/// Why: whether a stream is suspended is read from a store, which can fail.
/// Not knowing is not "no": a stream a person stopped would be handed on.
#[test]
fn a_stream_whose_pause_cannot_be_read_is_not_handed() {
    use std::sync::atomic::Ordering;
    let mut world = World::new();
    let _hub = world.start(1);
    (world.ledger.pauses_hidden).store(true, Ordering::Relaxed);
    world.disk.commit(1, 1);
    world.run();
    assert!(world.ledger.books().is_empty());
    assert_eq!(world.ledger.held().len(), 1);
    (world.ledger.pauses_hidden).store(false, Ordering::Relaxed);
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), 1);
}

/// Why: a held stream that is told of again keeps the delay it is held with:
/// a busy stream must not send every event at a target that is away.
#[test]
fn an_event_cuts_no_hold_short() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Away("target-away"));
    let _hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    world.disk.commit(1, 1);
    world.run();
    assert_eq!(world.ledger.books_of(1).len(), 1);
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), 2);
}

/// Why: a position reset to 0 (a rebuild) has the stream handed again from its
/// start once it is told of, whatever the hub did with it before.
#[test]
fn a_stream_reset_to_its_start_is_handed_again_whole() {
    let mut world = World::new();
    let hub = world.start(1);
    world.disk.commit(1, 3);
    world.run();
    world.disk.put(1, 0);
    assert_eq!(world.called(&hub, 1, 3), Turned::To { next: 3 });
    assert_eq!(world.ledger.books_of(1), [events(0, 3), events(0, 3)]);
}

/// Why: the reset can land while a step runs on the stream. The step's write
/// must not undo it: it expects the position it read, so it is refused, and
/// the stream is read again from 0.
#[test]
fn a_reset_under_a_running_step_is_not_undone_by_it() {
    let mut world = World::new();
    let _hub = world.start(1);
    world.disk.commit(1, 3);
    world.run();
    let gate = world.ledger.waits_on(1);
    world.disk.commit(1, 1);
    world.run();
    world.disk.put(1, 0);
    drop(gate);
    world.run();

    let books = world.ledger.books_of(1);
    assert_eq!(books, [events(0, 3), events(3, 4), events(0, 4)]);
    assert_eq!(world.disk.position(1), 4);
}

// ------------------------------------------------------ asked for by the host

/// Why: a person asks for one stream to be caught up, or a host for a read
/// model to be, and has to hear when it is: when every event below the head
/// it named is handled, however many turns that takes.
#[test]
fn a_call_is_answered_once_all_its_events_are_handled() {
    let mut world = World::new();
    world.disk.commit(1, 200);
    let hub = world.start(1);
    let gate = world.ledger.waits_on(1);
    let called = (world.pool).spawn_watched(hub.call(&key(1), 200, Deadline::NONE));
    world.run();
    assert!(called.take().is_none());
    drop(gate);
    world.run();
    let called = called.take().expect("answered").expect("by the handler");
    assert_eq!(called.turned, Turned::To { next: 200 });
    assert_eq!(world.ledger.books_of(1).concat(), events(0, 200));

    assert_eq!(world.called(&hub, 1, 200), Turned::To { next: 200 });
    assert_eq!(world.ledger.books_of(1).concat().len(), 200);
}

/// Why: a synchronous call for the first event of a stream beside a commit's
/// notice of all of them. The call ends at its own event; the notice's others
/// are still owed, or they would wait for the stream's next event.
#[test]
fn a_call_that_stops_short_leaves_the_rest_of_the_notice_owed() {
    let mut world = World::one_a_call();
    let hub = world.start(1);
    let open = world.ledger.waits_on(2);
    world.disk.commit(2, 1);
    world.run();
    world.disk.commit(1, 3);
    world.run();
    let called = world
        .pool
        .spawn_watched(hub.call(&key(1), 1, Deadline::NONE));
    world.run();
    drop(open);
    world.run();
    assert!(called.take().is_some_and(|called| called.is_ok()));
    assert_eq!(world.ledger.books_of(1), [vec![0], vec![1], vec![2]]);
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
    let called = (world.pool).spawn_watched(hub.call(&key(1), 2, Deadline::NONE));
    drop(first);
    world.run();
    assert_eq!(world.disk.position(1), 1);
    assert!(called.take().is_none());
    drop(second);
    world.run();
    let called = called.take().expect("answered").expect("by the handler");
    assert_eq!(called.turned, Turned::To { next: 2 });
}

// -------------------------------------------------------------- the stop

/// Why (C-1477): a stop lets the step that runs finish and begins no other. It
/// writes nothing for what only waited: what was saved for nobody, the stream's next
/// event brings.
#[test]
fn a_stop_finishes_its_step_and_writes_nothing_for_the_rest() {
    let mut world = World::new();
    let gate = world.ledger.waits_on(1);
    let hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    world.disk.commit(2, 3);
    world.run();
    let stopping = world.pool.spawn_watched(hub.stop());
    world.run();
    assert_eq!(stopping.take(), None, "the step still runs");
    drop(gate);
    world.run();
    assert_eq!(stopping.take(), Some(1), "the other stream's is left");
    assert_eq!(world.pool.live(), 0);
    assert_eq!((world.disk.position(1), world.disk.position(2)), (1, 0));
    assert_eq!(world.disk.faulty.attempts(), 1, "the step's own");

    world.crash();
    let _hub = world.start(1);
    world.disk.commit(2, 1);
    world.run();
    assert_eq!(world.ledger.books_of(2), [events(0, 4)]);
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

/// Why (BUS-AWAY-002): another copy handled the event while this one could not read where
/// it stands. Told of a position alone, the handler's host could not know whether an event
/// waits there still, and an alert would stay open on a stream that owes nothing.
// @spec BUS-AWAY-002
#[test]
fn a_stream_with_nothing_left_is_told_of_as_one_where_nothing_waits() {
    let mut world = World::new();
    let hub = world.start_fed(1);
    world.disk.commit(1, 1);
    world.disk.hide_positions(1);
    tell(&hub, 1, 1);
    world.run();
    assert_eq!(world.ledger.stands(1), None, "nobody knows");
    world.disk.put(1, 1);
    world.pass(SECOND);
    assert_eq!(world.ledger.stands(1), Some((1, false)));
    world.disk.commit(1, 1);
    let gate = world.ledger.waits_on(1);
    tell(&hub, 1, 2);
    world.run();
    assert_eq!(world.ledger.stands(1), Some((1, true)), "an event waits");
    drop(gate);
    world.run();
    assert_eq!(world.disk.position(1), 2);
}
