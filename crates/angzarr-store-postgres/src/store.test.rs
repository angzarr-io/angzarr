//! What a write waits for before it reads. What needs a server is tests/it's.

use angzarr_ports::contract::{fails, main_stream, page};
use angzarr_ports::{Append, Mark, Pending, SignedDuration, Write};

use super::{millis, named, stream_name, Locks};

fn waits(locks: &Locks) -> Vec<(&str, bool)> {
    let names = locks.names.iter().map(String::as_str);
    names.zip(locks.alone.iter().copied()).collect()
}

/// Two writes that wait for the same locks in two orders wait for each other for
/// ever: the order is the names', whatever the write's. A stream that a write both
/// appends to and fails on is its alone, or two such would each share it and wait
/// for the other to let go.
#[test]
fn locks_are_waited_for_in_one_order_whatever_the_write() {
    let (s, t) = (main_stream("task", 1), main_stream("task", 2));
    let from_start = |stream| Mark {
        stream,
        expected: 0,
        next: 1,
    };
    let marks = [from_start(t), from_start(s)];
    let failure = fails(s, 0, 1, 1);
    let pages = [page(0, 1)];
    let write = Write {
        taken: &[],
        events: Some(Append {
            stream: s,
            expected: 0,
            pages: &pages,
            snapshot: None,
            hearers: &[],
        }),
        marks: &marks,
        failure: Some(failure.failed()),
        owner: "h",
        pending: Pending::Outbox,
        trace: None,
    };
    let position = |stream| named("angzarr position", "h", stream);
    assert_eq!(
        waits(&Locks::of(&write)),
        [
            (Locks::FORMAT, false),
            (position(s).as_str(), true),
            (position(t).as_str(), true),
            (stream_name(s).as_str(), true),
            (Locks::DEAD_LETTERS, true),
        ]
    );
    let only_fails = Write {
        marks: &[],
        ..write
    };
    let waited = Locks::of(&only_fails).names;
    let dead_letters = Locks::DEAD_LETTERS.to_string();
    assert!(
        !waited.contains(&dead_letters),
        "every handler's failures share it: waited for when all else is read"
    );
}

/// Postgres takes 0 for no limit, and nothing above an `i32`: the least limit is a
/// millisecond.
#[test]
fn no_setting_is_no_limit() {
    assert_eq!(millis(SignedDuration::ZERO), 1);
    assert_eq!(millis(SignedDuration::from_micros(1)), 1);
    assert_eq!(millis(SignedDuration::from_secs(5)), 5_000);
    assert_eq!(millis(SignedDuration::MAX), i128::from(i32::MAX));
}
