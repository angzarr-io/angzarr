//! The types that angzarr's public interface has for instants and durations,
//! and the one way between them and the wire's.
//!
//! An instant is `jiff`'s [`Timestamp`] and a duration its [`SignedDuration`]:
//! both can be compared and calculated with, which prost-types' two cannot. On
//! the wire and in a store a time stays Protobuf's: [`WireTime`] goes between
//! the two. What takes a duration takes `impl Into<`[`TimeLimit`]`>`, so either
//! jiff's or Rust's own.
//!
//! jiff is taken without its features: it knows no time zones here, and has no
//! clock. The only clock is the host's.

use std::time::Duration;

pub use jiff::{SignedDuration, Timestamp};

/// Nanoseconds in a second.
const SECOND: i32 = 1_000_000_000;

/// A time as the wire has it, and jiff's type for the same.
pub trait WireTime: Sized {
    /// jiff's type for it.
    type Time;

    /// `time` as the wire has it.
    fn of(time: Self::Time) -> Self;

    /// The time it is: none where it is none, its nanoseconds out of range (or,
    /// a duration's, of the other sign), and none past what jiff holds, the last
    /// day or so of the year 9999.
    fn time(&self) -> Option<Self::Time>;
}

/// jiff's fraction has its instant's sign, and Protobuf's is never negative: an
/// instant before 1970 is counted from the second below it.
impl WireTime for prost_types::Timestamp {
    type Time = Timestamp;

    fn of(time: Timestamp) -> Self {
        let (seconds, nanos) = (time.as_second(), time.subsec_nanosecond());
        match nanos < 0 {
            true => prost_types::Timestamp {
                seconds: seconds - 1,
                nanos: nanos + SECOND,
            },
            false => prost_types::Timestamp { seconds, nanos },
        }
    }

    fn time(&self) -> Option<Timestamp> {
        let exists = (0..SECOND).contains(&self.nanos);
        exists
            .then(|| Timestamp::new(self.seconds, self.nanos).ok())
            .flatten()
    }
}

impl WireTime for prost_types::Duration {
    type Time = SignedDuration;

    fn of(time: SignedDuration) -> Self {
        prost_types::Duration {
            seconds: time.as_secs(),
            nanos: time.subsec_nanos(),
        }
    }

    fn time(&self) -> Option<SignedDuration> {
        let one_sign = self.seconds.signum() * i64::from(self.nanos.signum()) >= 0;
        let exists = one_sign && self.nanos.unsigned_abs() < SECOND.unsigned_abs();
        exists.then(|| SignedDuration::new(self.seconds, self.nanos))
    }
}

/// An instant that angzarr reads back from a store, where one that does not
/// exist must not keep the rest from being read.
pub trait StoredInstant {
    /// The instant it is: its nanoseconds carried into its seconds, and past
    /// what jiff holds the nearest that it does.
    fn nearest(&self) -> Timestamp;
}

impl StoredInstant for prost_types::Timestamp {
    fn nearest(&self) -> Timestamp {
        let nanos = i128::from(self.seconds) * i128::from(SECOND) + i128::from(self.nanos);
        let past = match nanos < 0 {
            true => Timestamp::MIN,
            false => Timestamp::MAX,
        };
        Timestamp::from_nanosecond(nanos).unwrap_or(past)
    }
}

/// How long something may take, or is to wait: what every method that takes a
/// duration takes, made of jiff's [`SignedDuration`] or of Rust's own
/// [`Duration`]. A negative one is zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimeLimit(Duration);

impl From<Duration> for TimeLimit {
    fn from(limit: Duration) -> Self {
        TimeLimit(limit)
    }
}

impl From<SignedDuration> for TimeLimit {
    fn from(limit: SignedDuration) -> Self {
        TimeLimit(Duration::try_from(limit).unwrap_or(Duration::ZERO))
    }
}

impl From<TimeLimit> for Duration {
    fn from(limit: TimeLimit) -> Self {
        limit.0
    }
}

/// Past what jiff holds, the longest that it does.
impl From<TimeLimit> for SignedDuration {
    fn from(limit: TimeLimit) -> Self {
        SignedDuration::try_from(limit.0).unwrap_or(SignedDuration::MAX)
    }
}

#[cfg(test)]
#[path = "time.test.rs"]
mod tests;
