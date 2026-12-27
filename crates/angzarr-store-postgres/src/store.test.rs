//! What a write waits for before it reads. What needs a server is tests/it's.

use angzarr_ports::contract::{fails, main_stream, page};
use angzarr_ports::{Append, Mark, Write};

use super::{named, stream_name, Locks};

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
        events: Some(Append {
            stream: s,
            expected: 0,
            pages: &pages,
            snapshot: None,
        }),
        marks: &marks,
        failure: Some(failure.failed()),
        owner: "h",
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
}
