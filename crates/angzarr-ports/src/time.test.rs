//! The port's own parts: what a part given no time runs on.

use std::time::{Duration, SystemTime};

use super::{Inert, Time};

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
