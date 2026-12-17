//! The port's own parts: what a part given no time runs on.

use std::time::{Duration, SystemTime};

use super::{Backoff, Inert, Time};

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
    assert_eq!(Inert.now(), SystemTime::UNIX_EPOCH);
    assert_eq!([Inert.draw(), Inert.draw()], [0.5, 0.5]);
}

/// Why: a host shares one time across every part it hands it to: an
/// `Arc` of a time is that time, its sleep, clock and draws its own.
#[test]
fn a_shared_time_is_the_time_it_shares() {
    let shared: std::sync::Arc<dyn Time> = std::sync::Arc::new(Inert);
    assert_eq!(Time::now(&shared), SystemTime::UNIX_EPOCH);
    assert_eq!(Time::draw(&shared), 0.5);
    assert!(poll_once(Time::sleep(&shared, Duration::from_secs(1)).as_mut()).is_ready());
}

/// A curve as gRPC's connection backoff draws it: from a second, 1.6
/// times each, at most two minutes, a fifth either side.
fn grpc() -> Backoff {
    Backoff {
        initial: Duration::from_secs(1),
        multiplier: 1.6,
        max: Duration::from_secs(120),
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
    assert_eq!(curve.base(0), Duration::from_secs(1));
    assert_eq!(curve.base(1), Duration::from_millis(1600));
    assert_eq!(curve.base(2), Duration::from_millis(2560));
    assert_eq!(curve.base(20), Duration::from_secs(120));
    assert_eq!(curve.base(u32::MAX), Duration::from_secs(120));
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
        assert_eq!(curve.base(5), Duration::from_secs(1), "{multiplier}");
    }
}

/// Why: jitter spreads many retries either side of the curve, never only
/// shorter: a draw of 0 is the least (`1 - jitter` of it), 0.5 the
/// curve's own, near 1 the most.
#[test]
fn a_delay_is_moved_either_side_by_its_draw() {
    let curve = grpc();
    assert_eq!(curve.delay(0, 0.0), Duration::from_millis(800));
    assert_eq!(curve.delay(0, 0.5), Duration::from_secs(1));
    assert_eq!(curve.delay(0, 1.0), Duration::from_millis(1200));
}

/// Why: a time waits out a curve's delay drawn from its own randomness:
/// the inert time, drawing the middle and sleeping not at all, is done at
/// once whatever the attempt.
#[test]
fn a_time_waits_out_a_curves_delay() {
    let mut waited = Inert.backoff(&grpc(), 3);
    assert!(poll_once(waited.as_mut()).is_ready());
}
