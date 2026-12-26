//! The port's own parts: what a part given no time runs on.

use angzarr_proto::time::SignedDuration;
use std::time::Duration;

use prost_types::Timestamp;

use super::{Backoff, Inert, Time, UnixTime};

/// Poll `future` once, with a waker that does nothing.
fn poll_once<F: std::future::Future + ?Sized>(
    future: std::pin::Pin<&mut F>,
) -> std::task::Poll<F::Output> {
    future.poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
}

/// Why: a part given no time (the embedded kernel by default) must never
/// wait on a clock it does not have: every sleep, however long, is done
/// at its first poll, so a retry runs at once and nothing is timed out.
#[test]
fn an_inert_sleep_is_done_at_once_whatever_its_length() {
    for after in [Duration::ZERO, Duration::from_secs(30), Duration::MAX] {
        let mut sleep = Inert.sleep(after);
        assert!(poll_once(sleep.as_mut()).is_ready(), "{after:?}");
    }
}

/// Why: the inert time reads no wall clock and keys no random source: its
/// clock stands at the epoch and its draw moves no jitter, so what runs on
/// it is the same every run.
#[test]
fn an_inert_clock_stands_at_the_epoch_and_draws_the_middle() {
    assert_eq!(Inert.now(), UnixTime::EPOCH);
    assert_eq!([Inert.draw(), Inert.draw()], [0.5, 0.5]);
}

/// Why: a host shares one time across every part it hands it to: an
/// `Arc` of a time is that time, its sleep, clock and draws its own.
#[test]
fn a_shared_time_is_the_time_it_shares() {
    let shared: std::sync::Arc<dyn Time> = std::sync::Arc::new(Inert);
    assert_eq!(Time::now(&shared), UnixTime::EPOCH);
    assert_eq!(Time::draw(&shared), 0.5);
    assert!(poll_once(Time::sleep(&shared, Duration::from_secs(1)).as_mut()).is_ready());
}

/// A curve as gRPC's connection backoff draws it: from a second, 1.6
/// times each, at most two minutes, a fifth either side.
fn grpc() -> Backoff {
    Backoff {
        initial: SignedDuration::from_secs(1),
        multiplier: 1.6,
        max: SignedDuration::from_secs(120),
        jitter: 0.2,
    }
}

/// Why: every retry of angzarr's waits on this one curve, so its growth
/// and its ceiling are the contract: `initial * multiplier^n`, at most
/// `max`, the ceiling held however many retries (an attempt past what an
/// exponent holds included).
#[test]
fn a_curve_grows_by_its_multiplier_to_its_ceiling() {
    let curve = grpc();
    assert_eq!(curve.base(0), SignedDuration::from_secs(1));
    assert_eq!(curve.base(1), SignedDuration::from_millis(1600));
    assert_eq!(curve.base(2), SignedDuration::from_millis(2560));
    assert_eq!(curve.base(20), SignedDuration::from_secs(120));
    assert_eq!(curve.base(u32::MAX), SignedDuration::from_secs(120));
}

/// Why: a multiplier below one (or not a number) would shrink each delay
/// to nothing, a busy loop: it is one, every delay the first.
#[test]
fn a_multiplier_below_one_or_nan_is_one() {
    for multiplier in [0.5, 0.0, -2.0, f64::NAN] {
        let curve = Backoff {
            multiplier,
            ..grpc()
        };
        assert_eq!(curve.base(5), SignedDuration::from_secs(1), "{multiplier}");
    }
}

/// Why (ruling 544): a negative duration counts as zero, so a curve made of one
/// waits for nothing, and is no panic.
#[test]
fn a_negative_delay_is_none() {
    let negative = SignedDuration::from_secs(-1);
    let first = Backoff {
        initial: negative,
        ..grpc()
    };
    assert_eq!(first.base(3), SignedDuration::ZERO);
    let longest = Backoff {
        max: negative,
        ..grpc()
    };
    assert_eq!(longest.delay(3, 1.0), SignedDuration::ZERO);
}

/// Why: jitter spreads many retries either side of the curve, never only
/// shorter: a draw of 0 is the least (`1 - jitter` of it), 0.5 the
/// curve's own, near 1 the most.
#[test]
fn a_delay_is_moved_either_side_by_its_draw() {
    let curve = grpc();
    assert_eq!(curve.delay(0, 0.0), SignedDuration::from_millis(800));
    assert_eq!(curve.delay(0, 0.5), SignedDuration::from_secs(1));
    assert_eq!(curve.delay(0, 1.0), SignedDuration::from_millis(1200));
}

/// Why: a time waits out a curve's delay drawn from its own randomness:
/// the inert time, drawing the middle and sleeping not at all, is done at
/// once whatever the attempt.
#[test]
fn a_time_waits_out_a_curves_delay() {
    let mut waited = Inert.backoff(&grpc(), 3);
    assert!(poll_once(waited.as_mut()).is_ready());
}

/// A host's clock that reads the wall clock through a port of its own
/// (one handing out what a stored event is stamped with): nothing in it
/// names `std::time::SystemTime`.
struct Recorded {
    stamp: Timestamp,
}

impl Time for Recorded {
    fn sleep(&self, _after: Duration) -> super::BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn now(&self) -> UnixTime {
        UnixTime::from(self.stamp)
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// Why: a host whose lints forbid the wall clock's std type outside its
/// one clock port must be able to implement [`Time`] without naming it:
/// its now is angzarr's [`UnixTime`], made from the time since the epoch
/// or from the protobuf timestamp the host already stamps with.
#[test]
fn a_time_is_written_without_the_system_clock_type() {
    let host = Recorded {
        stamp: Timestamp {
            seconds: 1_793_000_000,
            nanos: 42,
        },
    };
    let since = Duration::new(1_793_000_000, 42);
    assert_eq!(host.now(), UnixTime::from_since_epoch(since));
    assert_eq!(host.now().since_epoch(), since);
}

/// Why: what angzarr stamps and stores is a protobuf timestamp: an
/// instant hands it on whole, to the nanosecond, and comes back the same.
#[test]
fn an_instant_and_its_timestamp_are_the_same_instant() {
    let at = UnixTime::from_since_epoch(Duration::new(951_825_600, 999_999_999));
    let stamp = Timestamp::from(at);
    assert_eq!(
        stamp,
        Timestamp {
            seconds: 951_825_600,
            nanos: 999_999_999
        }
    );
    assert_eq!(UnixTime::from(stamp), at);
}

/// Why: the clock's floor is the epoch: a timestamp before it, or one
/// with nanos out of range (a wire value is not checked), never makes an
/// instant earlier than the epoch or one that wraps.
#[test]
fn a_timestamp_before_the_epoch_is_the_epoch_and_stray_nanos_carry() {
    let before = Timestamp {
        seconds: -5,
        nanos: 0,
    };
    assert_eq!(UnixTime::from(before), UnixTime::EPOCH);
    let carried = Timestamp {
        seconds: 1,
        nanos: 1_500_000_000,
    };
    assert_eq!(
        UnixTime::from(carried).since_epoch(),
        Duration::from_millis(2_500)
    );
}

/// Why: a held delivery's due time, a supervisor's elapsed wait and a
/// vital's uptime are the instant moved on, and the time between two:
/// moving past what can be counted is none (`checked_add`), and the time
/// since a later instant is none, never a panic.
#[test]
fn an_instant_moves_on_and_measures_back_saturating() {
    let at = UnixTime::from_since_epoch(Duration::from_secs(10));
    let later = at.checked_add(Duration::from_secs(5)).expect("in range");
    assert!(later > at);
    assert_eq!(later.duration_since(at), Duration::from_secs(5));
    assert_eq!(at.duration_since(later), Duration::ZERO);
    assert_eq!(at.checked_add(Duration::MAX), None);
}

/// Why: the one clock that reads std's wall clock (a tokio host's) makes
/// the same instant of it; one before the epoch is the epoch.
#[test]
fn a_system_time_is_the_same_instant() {
    let since = Duration::new(1_793_000_000, 7);
    let system = std::time::UNIX_EPOCH + since;
    assert_eq!(UnixTime::from(system).since_epoch(), since);
    let before = std::time::UNIX_EPOCH - Duration::from_secs(1);
    assert_eq!(UnixTime::from(before), UnixTime::EPOCH);
}
