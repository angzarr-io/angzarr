use std::time::Duration;

use super::*;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// One liveness failure is down: the parity fixture's threshold, which
/// names none but where it says otherwise (C-1202).
const AT_ONCE: std::num::NonZeroU32 = std::num::NonZeroU32::MIN;

/// Vitals of grace 1500 ms and restart limit `limit`, a child down at its
/// first liveness failure.
fn limited(limit: u32) -> Vitals {
    Vitals::new(&Supervision {
        unhealthy_grace_ms: 1_500,
        unhealthy_restart_limit: limit,
        liveness_failure_threshold: AT_ONCE,
        ..Supervision::default()
    })
}

/// A child seen SERVING is up, and one seen otherwise is down for its
/// grace, measured from when it was first seen so, unbroken; at the
/// grace's end it is restarted (C-0764, C-0765).
#[test]
fn an_unhealthy_child_is_down_for_its_grace_then_restarted() {
    let mut vitals = limited(3);
    assert_eq!(vitals.seen(true, ms(0)), Verdict::Up);
    assert_eq!(vitals.seen(false, ms(1_100)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(2_599)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(2_600)), Verdict::Restart);
}

/// A child healthy again within its grace starts its grace over the next
/// time it is unhealthy (C-0766).
#[test]
fn a_child_healthy_again_starts_its_grace_over() {
    let mut vitals = limited(3);
    assert_eq!(vitals.seen(false, ms(1_000)), Verdict::Down);
    assert_eq!(vitals.seen(true, ms(2_000)), Verdict::Up);
    assert_eq!(vitals.seen(false, ms(3_000)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(4_499)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(4_500)), Verdict::Restart);
}

/// A launched child is healthy until seen otherwise: its grace starts
/// when it is, not when the child before it was first unhealthy.
#[test]
fn a_launched_child_starts_healthy() {
    let mut vitals = limited(3);
    assert_eq!(vitals.seen(false, ms(0)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(1_500)), Verdict::Restart);
    vitals.launched();
    assert_eq!(vitals.seen(false, ms(2_000)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(3_499)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(3_500)), Verdict::Restart);
}

/// A component's children are restarted for their health as often as its
/// limit, counted over its life, then given up (C-0767); a limit of 0
/// restarts none.
#[test]
fn past_the_restart_limit_a_child_is_given_up() {
    let mut vitals = limited(2);
    for restart in 0..2 {
        vitals.launched();
        assert_eq!(vitals.seen(false, ms(0)), Verdict::Down, "{restart}");
        assert_eq!(vitals.seen(true, ms(10)), Verdict::Up, "{restart}");
        assert_eq!(vitals.seen(false, ms(20)), Verdict::Down, "{restart}");
        assert_eq!(vitals.seen(false, ms(1_520)), Verdict::Restart, "{restart}");
    }
    vitals.launched();
    assert_eq!(vitals.seen(false, ms(0)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(1_500)), Verdict::GiveUp);
    let mut none = limited(0);
    assert_eq!(none.seen(false, ms(0)), Verdict::Down);
    assert_eq!(none.seen(false, ms(1_500)), Verdict::GiveUp);
}

/// Vitals of grace 1500 ms, restart limit 1 and reset window 10 000 ms.
fn resetting() -> Vitals {
    Vitals::new(&Supervision {
        unhealthy_grace_ms: 1_500,
        unhealthy_restart_limit: 1,
        unhealthy_reset_ms: 10_000,
        liveness_failure_threshold: AT_ONCE,
        ..Supervision::default()
    })
}

/// The child after its component's one restart, seen healthy from `from`
/// to `to`, a check every second.
fn healthy(vitals: &mut Vitals, from: u64, to: u64) {
    for t in (from..=to).step_by(1_000) {
        assert_eq!(vitals.seen(true, ms(t)), Verdict::Up, "{t}");
    }
}

/// A child healthy for the whole reset window, unbroken, clears its
/// component's restart count, so it is restarted again, not given up
/// (C-0769; decision 14.67).
#[test]
fn a_child_healthy_for_the_reset_window_clears_the_count() {
    let mut vitals = resetting();
    assert_eq!(vitals.seen(false, ms(0)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(1_500)), Verdict::Restart);
    vitals.launched();
    healthy(&mut vitals, 2_000, 12_000);
    assert_eq!(vitals.seen(false, ms(13_000)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(14_500)), Verdict::Restart);
}

/// A child healthy for less than the window keeps the count, and one seen
/// unhealthy within it starts the window over (C-0770).
#[test]
fn a_child_unhealthy_within_the_reset_window_keeps_the_count() {
    let mut vitals = resetting();
    assert_eq!(vitals.seen(false, ms(0)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(1_500)), Verdict::Restart);
    vitals.launched();
    healthy(&mut vitals, 2_000, 11_999);
    assert_eq!(vitals.seen(false, ms(12_000)), Verdict::Down);
    healthy(&mut vitals, 12_500, 21_500);
    assert_eq!(vitals.seen(false, ms(22_000)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(23_500)), Verdict::GiveUp);
}

/// The window is a launched child's own: one launched starts it over.
#[test]
fn a_launched_child_starts_the_reset_window_over() {
    let mut vitals = resetting();
    assert_eq!(vitals.seen(false, ms(0)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(1_500)), Verdict::Restart);
    healthy(&mut vitals, 2_000, 2_000);
    vitals.launched();
    healthy(&mut vitals, 11_000, 11_000);
    assert_eq!(vitals.seen(false, ms(12_000)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(13_500)), Verdict::GiveUp);
}

/// A grace of 0 restarts a child the first time it is seen unhealthy.
#[test]
fn a_grace_of_zero_restarts_at_once() {
    let mut vitals = Vitals::new(&Supervision {
        unhealthy_grace_ms: 0,
        liveness_failure_threshold: AT_ONCE,
        ..Supervision::default()
    });
    assert_eq!(vitals.seen(false, ms(7)), Verdict::Restart);
}

/// C-1202 (decision 14.164; `health.md` §8, a Kubernetes probe's
/// `failureThreshold`): liveness failures below the threshold, 3 by
/// default, change nothing, the child up; the threshold's failure in a
/// row is down, its grace counted from the run's first failure; a check
/// answered SERVING between failures starts the run over.
#[test]
fn a_liveness_failure_below_the_threshold_changes_nothing() {
    let mut vitals = Vitals::new(&Supervision {
        unhealthy_grace_ms: 1_500,
        ..Supervision::default()
    });
    assert_eq!(vitals.seen(false, ms(0)), Verdict::Up, "one failure");
    assert_eq!(vitals.seen(true, ms(500)), Verdict::Up);
    assert_eq!(vitals.seen(false, ms(1_000)), Verdict::Up, "one again");
    assert_eq!(vitals.seen(false, ms(1_500)), Verdict::Up, "two in a row");
    assert_eq!(vitals.seen(false, ms(2_000)), Verdict::Down, "three");
    assert_eq!(vitals.seen(false, ms(2_499)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(2_500)), Verdict::Restart, "its grace");
}

/// A restart counted for liveness is the backoff's attempt: the first
/// waits the first delay, each after it the next, until the count
/// clears (C-1205).
#[test]
fn each_restart_for_liveness_is_counted_for_its_delay() {
    let mut vitals = limited(3);
    assert_eq!(vitals.restarts(), 0);
    assert_eq!(vitals.seen(false, ms(0)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(1_500)), Verdict::Restart);
    assert_eq!(vitals.restarts(), 1);
    vitals.launched();
    assert_eq!(vitals.seen(false, ms(2_000)), Verdict::Down);
    assert_eq!(vitals.seen(false, ms(3_500)), Verdict::Restart);
    assert_eq!(vitals.restarts(), 2);
}

/// C-1205 (decision 14.164; `health.md` §8, after gRPC's connection
/// backoff): the restart backoff's `attempt`th delay is the first times
/// the multiplier to the `attempt`, at most the cap, then more or less
/// its jitter's fraction of it at random (`draw` 0 the least, near 1 the
/// most, 0.5 none), so each restart waits longer than the one before; a
/// decimal multiplier is the host's to set.
#[test]
fn the_restart_backoff_grows_by_its_multiplier_to_its_cap_jittered() {
    let defaults = Supervision::default();
    let at = |attempt, draw| restart_delay(&defaults, attempt, draw);
    assert_eq!(at(0, 0.5), ms(1_000));
    assert_eq!(at(1, 0.5), ms(1_600));
    assert_eq!(at(2, 0.5), ms(2_560));
    assert_eq!(at(20, 0.5), ms(120_000), "capped");
    assert_eq!(at(u32::MAX, 0.5), ms(120_000), "capped, never overflowing");
    assert_eq!(at(0, 0.0), ms(800), "a fifth less");
    assert_eq!(at(0, 1.0), ms(1_200), "a fifth more");
    for attempt in 0..8 {
        assert!(
            at(attempt + 1, 0.0) > at(attempt, 1.0),
            "the next is longer even jittered: {attempt}"
        );
    }
    let set = Supervision {
        initial_backoff_ms: std::num::NonZeroU64::new(200).unwrap(),
        max_backoff_ms: std::num::NonZeroU64::new(1_000).unwrap(),
        restart_backoff_multiplier: crate::config::Multiplier::new(2.5).unwrap(),
        restart_backoff_jitter: crate::config::Fraction::new(0.0).unwrap(),
        ..Supervision::default()
    };
    let at = |attempt| restart_delay(&set, attempt, 0.9);
    assert_eq!([at(0), at(1), at(2)], [ms(200), ms(500), ms(1_000)]);
}

/// The manual clock's sleeps end when the test moves it, and not before.
#[test]
fn a_manual_clock_moves_when_the_test_moves_it() {
    let manual = crate::clock::ManualClock::new();
    let clock = Clock::manual(manual.clone());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (slept, woke) = std::sync::mpsc::channel();
    let sleeper = clock.clone();
    runtime.spawn(async move {
        sleeper.sleep(ms(1_000)).await;
        let _ = slept.send(sleeper.now());
    });
    manual.advance(ms(999));
    assert_eq!(clock.now(), ms(999));
    manual.advance(ms(1));
    assert_eq!(woke.recv_timeout(Duration::from_secs(20)), Ok(ms(1_000)));
}
