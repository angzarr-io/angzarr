//! The retry policy's delays.

use angzarr_proto::time::SignedDuration;

use super::*;

fn policy() -> RetryPolicy {
    RetryPolicy {
        backoff: Backoff {
            initial: SignedDuration::from_millis(100),
            multiplier: 2.0,
            max: SignedDuration::from_millis(300),
            jitter: 0.5,
        },
    }
}

#[test]
fn a_delay_grows_by_the_multiplier_up_to_the_max() {
    let policy = policy();
    assert_eq!(policy.after(0, 0.5), SignedDuration::from_millis(100));
    assert_eq!(policy.after(1, 0.5), SignedDuration::from_millis(200));
    assert_eq!(policy.after(2, 0.5), SignedDuration::from_millis(300));
    assert_eq!(policy.after(9, 0.5), SignedDuration::from_millis(300));
}

/// C-1205: the hub's jitter is the one every backoff takes, either side
/// of the delay: a draw of 0 the least, 0.5 none, near 1 the most. At the
/// cap it moves the delay past `max` as well as under it, so retries at
/// the cap do not bunch just under it.
#[test]
fn jitter_moves_a_delay_either_side_by_up_to_its_part() {
    let policy = policy();
    assert_eq!(policy.after(0, 0.0), SignedDuration::from_millis(50));
    assert_eq!(policy.after(0, 0.25), SignedDuration::from_millis(75));
    assert_eq!(policy.after(0, 1.0), SignedDuration::from_millis(150));
    assert_eq!(
        policy.after(0, 7.0),
        SignedDuration::from_millis(150),
        "a draw past 1 is 1"
    );
    assert_eq!(
        policy.after(9, 1.0),
        SignedDuration::from_millis(450),
        "past the cap"
    );
}

#[test]
fn a_hold_is_never_immediate_whatever_the_policy_says() {
    let zero = RetryPolicy {
        backoff: Backoff {
            initial: SignedDuration::ZERO,
            max: SignedDuration::ZERO,
            ..policy().backoff
        },
    };
    assert_eq!(zero.after(0, 0.0), RetryPolicy::MIN_DELAY);
    assert_eq!(zero.after(5, 0.9), RetryPolicy::MIN_DELAY);
    let full_jitter = RetryPolicy {
        backoff: Backoff {
            jitter: 1.0,
            ..policy().backoff
        },
    };
    assert_eq!(
        full_jitter.after(0, 0.0),
        RetryPolicy::MIN_DELAY,
        "all jitter"
    );
}

#[test]
fn the_default_policy_backs_off_from_a_second_to_a_minute() {
    let policy = RetryPolicy::default();
    assert_eq!(policy.after(0, 0.5), SignedDuration::from_secs(1));
    assert_eq!(policy.after(1, 0.5), SignedDuration::from_secs(2));
    assert_eq!(policy.after(30, 0.5), SignedDuration::from_secs(60));
    assert_eq!(
        policy.after(0, 0.0),
        SignedDuration::from_millis(800),
        "a fifth less"
    );
    assert_eq!(
        policy.after(0, 1.0),
        SignedDuration::from_millis(1_200),
        "a fifth more"
    );
}

/// Why: a retry policy's floats are the host's to set (from configuration,
/// or computed), and so is the jitter's draw. A NaN in one, or a delay too
/// long for a `Duration`, must not panic (`Duration::from_secs_f64` does on
/// either): in a release build (`panic = "abort"`) the first held delivery
/// would end the process. A NaN moves nothing; a delay past what a
/// `Duration` holds is the policy's longest.
#[test]
fn a_nan_or_an_endless_delay_in_the_policy_never_panics() {
    let nan_jitter = RetryPolicy {
        backoff: Backoff {
            jitter: f64::NAN,
            ..policy().backoff
        },
    };
    assert_eq!(nan_jitter.after(0, 0.0), SignedDuration::from_millis(100));
    assert_eq!(
        policy().after(0, f64::NAN),
        SignedDuration::from_millis(100),
        "a NaN draw moves nothing"
    );
    let nan_multiplier = RetryPolicy {
        backoff: Backoff {
            multiplier: f64::NAN,
            ..policy().backoff
        },
    };
    assert_eq!(
        nan_multiplier.after(1, 0.5),
        SignedDuration::from_millis(100),
        "a NaN multiplier is one"
    );
    let endless = RetryPolicy {
        backoff: Backoff {
            initial: SignedDuration::from_secs(1),
            max: SignedDuration::MAX,
            jitter: 0.0,
            ..policy().backoff
        },
    };
    assert_eq!(endless.after(200, 0.0), SignedDuration::MAX, "the longest");
}
