//! Between the wire's times and jiff's: what is written is byte for byte what
//! Protobuf says, and what no instant is, is none.

use std::time::Duration;

use super::{SignedDuration, StoredInstant, TimeLimit, Timestamp, WireTime};

fn wire(seconds: i64, nanos: i32) -> prost_types::Timestamp {
    prost_types::Timestamp { seconds, nanos }
}

fn span(seconds: i64, nanos: i32) -> prost_types::Duration {
    prost_types::Duration { seconds, nanos }
}

/// The last instant of the year 9999, Protobuf's last.
const LAST: i64 = 253_402_300_799;

/// Why: jiff gives an instant before 1970 a negative fraction, and Protobuf
/// wants one that is never negative: half a second before the epoch is second
/// -1 and half a second. Written wrongly, every other reader refuses it.
#[test]
fn an_instant_is_written_with_a_fraction_that_is_never_negative() {
    let at = |nanos| Timestamp::from_nanosecond(nanos).expect("in range");
    let half = 500_000_000;
    let written = [
        (at(0), wire(0, 0)),
        (at(1), wire(0, 1)),
        (at(-1), wire(-1, 999_999_999)),
        (at(-half), wire(-1, 500_000_000)),
        (at(-1_000_000_000), wire(-1, 0)),
        (at(-1_000_000_001), wire(-2, 999_999_999)),
        (at(1_500_000_000), wire(1, 500_000_000)),
    ];
    for (time, stamp) in written {
        assert_eq!(prost_types::Timestamp::of(time), stamp, "{time}");
        assert_eq!(stamp.time(), Some(time), "{time}");
    }
}

/// Why: each end of jiff's range is written and read back the same: the first
/// second there is no whole second below for a fraction to be counted from.
#[test]
fn the_ends_of_the_range_are_written_and_read_back() {
    for time in [Timestamp::MIN, Timestamp::MAX] {
        assert_eq!(prost_types::Timestamp::of(time).time(), Some(time));
    }
}

/// Why (ruling 543): a message with nanoseconds out of range names no instant,
/// and one past what jiff holds, the last day or so of the year 9999, none that
/// can be used: both are refused, never carried or cut to another instant.
#[test]
fn what_is_no_instant_or_past_what_is_held_is_none() {
    let last = prost_types::Timestamp::of(Timestamp::MAX);
    for stamp in [
        wire(0, 2_000_000_000),
        wire(0, 1_000_000_000),
        wire(0, -1),
        wire(-1, -1),
        wire(last.seconds + 1, 0),
        wire(LAST, 0),
        wire(i64::MAX, 0),
        wire(i64::MIN, 0),
    ] {
        assert_eq!(stamp.time(), None, "{stamp:?}");
    }
}

/// Why: a store whose rows hold such an instant stays readable, as it was: the
/// nanoseconds carried, and the nearest instant there is.
#[test]
fn a_stored_instant_that_does_not_exist_is_the_nearest_one() {
    let nearest = [
        (wire(1, 1_500_000_000), Timestamp::constant(2, 500_000_000)),
        (wire(0, -1), Timestamp::constant(0, -1)),
        (wire(5, 6), Timestamp::constant(5, 6)),
        (wire(LAST, 999_999_999), Timestamp::MAX),
        (wire(i64::MAX, i32::MAX), Timestamp::MAX),
        (wire(i64::MIN, 0), Timestamp::MIN),
    ];
    for (stamp, time) in nearest {
        assert_eq!(stamp.nearest(), time, "{stamp:?}");
    }
}

/// Why: a duration's two parts have one sign on the wire and in jiff alike.
#[test]
fn a_duration_is_written_and_read_back_with_parts_of_one_sign() {
    for (seconds, nanos) in [(0, 0), (3, 5), (0, -500_000_000), (-1, -1), (-4, 0)] {
        let time = SignedDuration::new(seconds, nanos);
        assert_eq!(prost_types::Duration::of(time), span(seconds, nanos));
        assert_eq!(span(seconds, nanos).time(), Some(time));
    }
    for time in [SignedDuration::MIN, SignedDuration::MAX] {
        assert_eq!(prost_types::Duration::of(time).time(), Some(time));
    }
}

/// Why (ruling 543): Protobuf has no duration with a second or more of
/// nanoseconds, or with parts of two signs, and jiff would make another of it.
#[test]
fn what_is_no_duration_is_none() {
    for wrong in [
        span(0, 1_000_000_000),
        span(0, -1_000_000_000),
        span(1, -1),
        span(-1, 1),
        span(i64::MAX, i32::MAX),
    ] {
        assert_eq!(wrong.time(), None, "{wrong:?}");
    }
}

/// Why (ruling 544): whatever takes a duration takes jiff's or Rust's own, and
/// a negative one counts as zero, never as a panic or a limit without end.
#[test]
fn a_limit_is_made_of_either_kind_and_a_negative_one_is_zero() {
    let limits: [(TimeLimit, Duration); 5] = [
        (Duration::new(3, 4).into(), Duration::new(3, 4)),
        (SignedDuration::new(3, 4).into(), Duration::new(3, 4)),
        (SignedDuration::from_nanos(-1).into(), Duration::ZERO),
        (SignedDuration::MIN.into(), Duration::ZERO),
        (Duration::MAX.into(), Duration::MAX),
    ];
    for (limit, held) in limits {
        assert_eq!(Duration::from(limit), held);
    }
}

/// Why: what is read back is jiff's: one of Rust's that is longer than jiff
/// holds is the longest that it does.
#[test]
fn a_limit_is_read_back_as_jiffs() {
    let back = |span: Duration| SignedDuration::from(TimeLimit::from(span));
    assert_eq!(back(Duration::new(3, 4)), SignedDuration::new(3, 4));
    assert_eq!(back(Duration::MAX), SignedDuration::MAX);
}
