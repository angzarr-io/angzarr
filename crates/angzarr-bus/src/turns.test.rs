//! Turns on a subscription and a stream: one pair at a time, every other
//! pair at once.

use std::future::Future;
use std::task::{Context, Poll, Waker};

use angzarr_proto::v1::{Cover, Uuid};

use super::Turns;

/// Stream `n` of the account.
fn account(n: u8) -> Cover {
    Cover {
        aggregate: "account".to_string(),
        root: Some(Uuid {
            value: vec![n; 16].into(),
        }),
        edition: None,
    }
}

/// Why: two drives over one store each hand a stream from the mark they
/// read; run at once on one subscription and stream, both hand the same
/// events. A second turn on the same pair waits, forced here by polling it
/// while the first is held, and takes it once the first ends.
#[test]
fn a_drive_waits_for_the_turn_before_it_to_end() {
    let turns = Turns::new();
    let stream = account(1);
    let mut cx = Context::from_waker(Waker::noop());
    let first = std::pin::pin!(turns.turn("p", &stream));
    let Poll::Ready(first) = first.poll(&mut cx) else {
        panic!("none is held: the first takes it");
    };
    let mut second = std::pin::pin!(turns.turn("p", &stream));
    assert!(
        second.as_mut().poll(&mut cx).is_pending(),
        "the first holds it"
    );
    assert!(second.as_mut().poll(&mut cx).is_pending(), "still held");
    drop(first);
    assert!(second.as_mut().poll(&mut cx).is_ready(), "its turn now");
}

/// Why: a turn over the whole store queued every concurrent call behind
/// each other's drives (16 callers: 0.6 to 2.9 s for a 70 ms call). A
/// turn held on one subscription and stream never keeps one on another
/// stream, another edition of it, or another subscription of it.
#[test]
fn a_turn_never_waits_for_one_on_another_pair() {
    let turns = Turns::new();
    let mut cx = Context::from_waker(Waker::noop());
    let stream = account(1);
    let held = std::pin::pin!(turns.turn("p", &stream));
    let Poll::Ready(_held) = held.poll(&mut cx) else {
        panic!("none is held: the first takes it");
    };
    let edition = Cover {
        edition: Some("e".to_string()),
        ..account(1)
    };
    let others = [("p", account(2)), ("q", account(1)), ("p", edition)];
    for (name, other) in &others {
        let turn = std::pin::pin!(turns.turn(name, other));
        assert!(turn.poll(&mut cx).is_ready(), "{name} on {other:?}");
    }
}
