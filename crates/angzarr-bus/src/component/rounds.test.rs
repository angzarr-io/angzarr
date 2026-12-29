//! What a round promises who waits for it, and what the component promises while one may
//! still come.

use angzarr_ports::Touched;
use angzarr_proto::v1::Cover;

use super::super::fixture::{held, ledger, more, Book, Rig};
use super::super::local_pool::Watched;
use super::super::{Outcome, Running};
use super::{More, Opening};
use std::time::Duration;

/// Each of `roots`, with events up to 5.
fn streams(roots: impl IntoIterator<Item = u8>) -> Vec<Touched> {
    let told = |root| Touched {
        stream: ledger(root),
        from: 4,
        head: 5,
        pages: Vec::new(),
        causes: Default::default(),
    };
    roots.into_iter().map(told).collect()
}

fn begun(
    rig: &Rig,
    opening: &Opening<u32, u32>,
    roots: impl IntoIterator<Item = u8>,
) -> Watched<Option<More>> {
    rig.pool.spawn_watched(opening.round(streams(roots)))
}

fn asked(rig: &Rig, running: &Running<u32, u32>) -> Watched<u64> {
    rig.pool.spawn_watched(running.quiet())
}

fn heads(rig: &Rig) -> Vec<(Cover, u64)> {
    rig.gated.handed()
}

/// Why: who has ten thousand streams to tell of tells of the next ones once these have
/// made room. One that waited for a stream's last event, or for one that is held, would
/// keep all that follow for as long; and a stream with more to do that stayed here would
/// go before those that had no turn at all.
#[test]
fn a_round_ends_once_each_stream_had_one_turn_however_it_ended() {
    let (running, mut rig) = Rig::new(0, 1);
    let opening = running.opening();
    rig.gated.unwanted(ledger(9));
    for comes in [
        more(1, 5),
        held(Duration::from_secs(1)),
        Outcome::Parked,
        more(5, 5),
    ] {
        rig.gated.book(Book::Comes(comes));
    }
    rig.gated.book(Book::Waits(7));
    let over = begun(&rig, &opening, [1, 2, 3, 4, 5, 9]);
    rig.run();
    assert_eq!(over.take(), None, "one had no turn yet");
    rig.gated.open(7);
    rig.run();
    assert_eq!(over.take(), Some(Some(vec![(ledger(1), 5)])));
    let each: Vec<_> = (1..=5).map(|root| (ledger(root), 5)).collect();
    assert_eq!(heads(&rig), each, "one turn each, the first no second");

    rig.time.pass(Duration::from_secs(1));
    rig.run();
    assert_eq!(heads(&rig).last(), Some(&(ledger(2), 5)), "the held one");
    opening.end();
}

/// Why: an event recorded while the program starts may have met a target that is away, and
/// its stream is held for minutes by then. A round that waited for that hold would keep
/// all the streams behind it for as long; one that tried the stream itself would be a
/// second owner of the pause, and try it twice in it.
#[test]
fn a_round_waits_for_no_stream_that_is_held_already_nor_tries_it() {
    let (running, mut rig) = Rig::new(0, 1);
    let opening = running.opening();
    rig.gated.book(Book::Comes(held(Duration::from_secs(60))));
    rig.wrote(1, 5);
    rig.run();
    let over = begun(&rig, &opening, [1, 2]);
    rig.run();
    assert_eq!(over.take(), Some(Some(vec![])));
    assert_eq!(heads(&rig), [(ledger(1), 5), (ledger(2), 5)]);
    rig.time.pass(Duration::from_secs(60));
    rig.run();
    assert_eq!(heads(&rig).last(), Some(&(ledger(1), 5)), "by its hold");
    assert_eq!(heads(&rig).len(), 3);
    opening.end();
}

/// Why: a stream that is written while a round has it is told of by its commit, and what
/// that brings is no part of the round: it must not be lost with it.
#[test]
fn a_stream_written_during_its_turn_has_another() {
    let (running, mut rig) = Rig::new(0, 1);
    let opening = running.opening();
    rig.gated.book(Book::Waits(7));
    let over = begun(&rig, &opening, [1]);
    rig.run();
    rig.wrote(1, 6);
    rig.gated.open(7);
    rig.run();
    assert_eq!(over.take(), Some(Some(vec![])));
    assert_eq!(heads(&rig), [(ledger(1), 5), (ledger(1), 6)]);
    opening.end();
}

/// Why: a client's new event would wait with its stream for whoever waits for the round, and
/// so for the slowest turn of all the others. One that a commit told of has its next turn
/// here, whether that came before the round, or in it before its turn.
#[test]
fn a_stream_that_a_commit_told_of_is_not_the_rounds() {
    let (running, mut rig) = Rig::new(0, 2);
    let opening = running.opening();
    for comes in [
        Book::Waits(7),
        Book::Waits(8),
        Book::Comes(more(1, 6)),
        Book::Comes(more(1, 5)),
    ] {
        rig.gated.book(comes);
    }
    rig.wrote(4, 5);
    rig.run();
    let over = begun(&rig, &opening, [1, 2, 3, 4]);
    rig.run();
    rig.wrote(2, 6);
    rig.run();
    rig.gated.open(8);
    rig.run();
    let of = |root| {
        heads(&rig)
            .iter()
            .filter(|(of, _)| *of == ledger(root))
            .count()
    };
    assert_eq!([of(1), of(2), of(3), of(4)], [1, 2, 1, 1]);
    let left = vec![(ledger(3), 5)];
    assert_eq!(over.take(), Some(Some(left)), "4 is at its call yet");
    rig.gated.open(7);
    rig.run();
    opening.end();
}

/// Why: a program that says that it is at rest while a start has not asked yet, or has
/// more to tell, is stopped or read too early.
#[test]
fn a_component_is_not_quiet_while_more_may_be_told() {
    let (running, mut rig) = Rig::new(0, 1);
    let opening = running.opening();
    let quiet = asked(&rig, &running);
    rig.run();
    assert_eq!(quiet.take(), None);
    let over = begun(&rig, &opening, [1]);
    rig.run();
    assert_eq!(over.take(), Some(Some(vec![])));
    assert_eq!(quiet.take(), None, "another may come");
    let none = begun(&rig, &opening, []);
    rig.run();
    assert_eq!(none.take(), Some(Some(vec![])), "a round of none is over");
    opening.end();
    rig.run();
    assert!(quiet.take().is_some());
    assert_eq!(running.lost(), 0);
}

/// Why: a start whose task the host's executor dropped leaves streams untold of. Whoever
/// waits must not wait for ever, and the host has to see that a task is gone.
#[test]
fn one_that_is_dropped_before_its_end_counts_as_lost() {
    let (running, mut rig) = Rig::new(0, 1);
    drop(running.opening());
    let quiet = asked(&rig, &running);
    rig.run();
    assert!(quiet.take().is_some());
    assert_eq!(running.lost(), 1);
}

/// Why: a stop begins no other turn, so a round that runs never ends. Who waits for it
/// would hold the store past the stop.
#[test]
fn a_stop_ends_the_wait_for_a_round() {
    let (running, mut rig) = Rig::new(0, 1);
    let opening = running.opening();
    rig.gated.book(Book::Waits(7));
    let over = begun(&rig, &opening, [1, 2]);
    rig.run();
    let _stopped = rig.pool.spawn_watched(running.stop());
    rig.run();
    assert_eq!(over.take(), Some(None));
    let late = begun(&rig, &opening, [3]);
    rig.run();
    assert_eq!(late.take(), Some(None));
    rig.gated.open(7);
    rig.run();
    assert_eq!(heads(&rig), [(ledger(1), 5)]);
}
