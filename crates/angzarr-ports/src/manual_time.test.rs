use std::task::{Context, Poll, Waker};
use std::time::Duration;

use super::ManualTime;
use crate::Time as _;

const MINUTE: Duration = Duration::from_secs(60);

/// Why: a test that waits for a real clock is slow, or fails on a slow computer. So a
/// sleep ends when the test has moved the time so far, counted from when it was made,
/// and not before.
#[test]
fn a_sleep_ends_when_the_time_was_moved_so_far() {
    let time = ManualTime::default();
    let started = time.now();
    time.pass(MINUTE);
    let mut sleep = time.sleep(MINUTE);
    let mut ended = || {
        let cx = &mut Context::from_waker(Waker::noop());
        sleep.as_mut().poll(cx) == Poll::Ready(())
    };
    assert!(!ended());
    time.pass(MINUTE / 2);
    assert!(!ended());
    time.pass(MINUTE / 2);
    assert!(ended());
    assert_eq!(time.now(), started + 2 * MINUTE);
    assert_eq!(time.steady(), 2 * MINUTE);
    assert_eq!(time.asked(), [MINUTE]);
}

/// Why: a computer's clock is set back by its operator. What is counted on it would
/// go wrong, and what sleeps must not: a test shows both by setting it back.
#[test]
fn a_clock_that_is_set_back_moves_no_sleep() {
    let time = ManualTime::default();
    let started = time.now();
    time.pass(MINUTE);
    time.set_back(2 * MINUTE);
    assert_eq!(time.now(), started - MINUTE);
    assert_eq!(time.steady(), MINUTE);
}
