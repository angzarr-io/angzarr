//! The retry policy's last attempt and delays.

use std::future::{pending, ready};
use std::task::{Context, Waker};
use std::time::Duration;

use super::*;

fn policy() -> RetryPolicy {
    RetryPolicy {
        cap: Some(2),
        backoff: crate::Backoff {
            initial: Duration::from_millis(100),
            multiplier: 2.0,
            max: Duration::from_millis(300),
            jitter: 0.5,
        },
    }
}

#[test]
fn the_attempt_at_the_cap_is_the_last() {
    let policy = policy();
    assert!(!policy.last(0));
    assert!(!policy.last(1));
    assert!(policy.last(2));
    assert!(policy.last(3));
    assert!(
        !RetryPolicy::default().last(u32::MAX),
        "no cap, never the last"
    );
}

#[test]
fn a_delay_grows_by_the_multiplier_up_to_the_max() {
    let policy = policy();
    assert_eq!(policy.after(0, 0.5), Duration::from_millis(100));
    assert_eq!(policy.after(1, 0.5), Duration::from_millis(200));
    assert_eq!(policy.after(2, 0.5), Duration::from_millis(300));
    assert_eq!(policy.after(9, 0.5), Duration::from_millis(300));
}

/// C-1205: the bus's jitter is the one every backoff takes, either side
/// of the delay: a draw of 0 the least, 0.5 none, near 1 the most. At the
/// cap it moves the delay past `max` as well as under it, so retries at
/// the cap do not bunch just under it.
#[test]
fn jitter_moves_a_delay_either_side_by_up_to_its_part() {
    let policy = policy();
    assert_eq!(policy.after(0, 0.0), Duration::from_millis(50));
    assert_eq!(policy.after(0, 0.25), Duration::from_millis(75));
    assert_eq!(policy.after(0, 1.0), Duration::from_millis(150));
    assert_eq!(
        policy.after(0, 7.0),
        Duration::from_millis(150),
        "a draw past 1 is 1"
    );
    assert_eq!(
        policy.after(9, 1.0),
        Duration::from_millis(450),
        "past the cap"
    );
}

#[test]
fn a_hold_is_never_immediate_whatever_the_policy_says() {
    let zero = RetryPolicy {
        backoff: crate::Backoff {
            initial: Duration::ZERO,
            max: Duration::ZERO,
            ..policy().backoff
        },
        ..policy()
    };
    assert_eq!(zero.after(0, 0.0), RetryPolicy::MIN_DELAY);
    assert_eq!(zero.after(5, 0.9), RetryPolicy::MIN_DELAY);
    let full_jitter = RetryPolicy {
        backoff: crate::Backoff {
            jitter: 1.0,
            ..policy().backoff
        },
        ..policy()
    };
    assert_eq!(
        full_jitter.after(0, 0.0),
        RetryPolicy::MIN_DELAY,
        "all jitter"
    );
}

#[test]
fn the_default_policy_backs_off_from_a_second_to_a_minute_and_never_gives_up() {
    let policy = RetryPolicy::default();
    assert_eq!(policy.cap, None);
    assert_eq!(policy.after(0, 0.5), Duration::from_secs(1));
    assert_eq!(policy.after(1, 0.5), Duration::from_secs(2));
    assert_eq!(policy.after(30, 0.5), Duration::from_secs(60));
    assert_eq!(
        policy.after(0, 0.0),
        Duration::from_millis(800),
        "a fifth less"
    );
    assert_eq!(
        policy.after(0, 1.0),
        Duration::from_millis(1_200),
        "a fifth more"
    );
}

#[test]
fn patience_waits_grow_to_their_ceiling_and_the_budget_is_a_share_of_the_ack_wait() {
    let patience = Patience::default();
    assert_eq!(patience.wait(0, 0.0), Duration::from_millis(100));
    assert_eq!(patience.wait(1, 0.0), Duration::from_millis(200));
    assert_eq!(patience.wait(40, 1.0), Duration::from_secs(5), "unjittered");
    assert_eq!(patience.budget(None), None, "no ack wait, no bound");
    assert_eq!(
        patience.budget(Some(Duration::from_secs(30))),
        Some(Duration::from_secs(15))
    );
    let all = Patience {
        share: 7.0,
        ..patience
    };
    assert_eq!(
        all.budget(Some(Duration::from_secs(30))),
        Some(Duration::from_secs(30)),
        "never more than the ack wait"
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
        backoff: crate::Backoff {
            jitter: f64::NAN,
            ..policy().backoff
        },
        ..policy()
    };
    assert_eq!(nan_jitter.after(0, 0.0), Duration::from_millis(100));
    assert_eq!(
        policy().after(0, f64::NAN),
        Duration::from_millis(100),
        "a NaN draw moves nothing"
    );
    let nan_multiplier = RetryPolicy {
        backoff: crate::Backoff {
            multiplier: f64::NAN,
            ..policy().backoff
        },
        ..policy()
    };
    assert_eq!(
        nan_multiplier.after(1, 0.5),
        Duration::from_millis(100),
        "a NaN multiplier is one"
    );
    let endless = RetryPolicy {
        backoff: crate::Backoff {
            initial: Duration::from_secs(1),
            max: Duration::MAX,
            jitter: 0.0,
            ..policy().backoff
        },
        ..policy()
    };
    assert_eq!(endless.after(200, 0.0), Duration::MAX, "the longest");
}

/// Why: the hub's patience is the host's too, and it is read at every
/// serve's start (its budget) and at every retry in place (its wait): a NaN
/// share, or a wait or ack wait too long for a `Duration`, must not panic.
/// A NaN share leaves no part of the ack wait to retry in.
#[test]
fn a_nan_or_an_endless_wait_in_the_patience_never_panics() {
    let nan_share = Patience {
        share: f64::NAN,
        ..Patience::default()
    };
    assert_eq!(
        nan_share.budget(Some(Duration::from_secs(30))),
        Some(Duration::ZERO)
    );
    let endless = Patience {
        backoff: crate::Backoff {
            max: Duration::MAX,
            ..Patience::default().backoff
        },
        share: 1.0,
    };
    assert_eq!(endless.wait(200, 0.5), Duration::MAX, "the longest");
    assert_eq!(
        endless.budget(Some(Duration::MAX)),
        Some(Duration::MAX),
        "all of the ack wait"
    );
    let nan_multiplier = Patience {
        backoff: crate::Backoff {
            multiplier: f64::NAN,
            ..Patience::default().backoff
        },
        ..Patience::default()
    };
    assert_eq!(
        nan_multiplier.wait(1, 0.5),
        Duration::from_millis(100),
        "a NaN multiplier is one"
    );
}

/// A timer that has fired by the time it is asked, or never fires.
struct Fired(bool);

impl Time for Fired {
    fn sleep(&self, _: Duration) -> BoxFuture<'_, ()> {
        match self.0 {
            true => Box::pin(ready(())),
            false => Box::pin(pending()),
        }
    }

    fn now(&self) -> angzarr_ports::time::UnixTime {
        angzarr_ports::time::UnixTime::EPOCH
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

fn due<K>(held: &mut Delayed<'_, K>) -> Vec<K> {
    held.due(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn a_key_held_is_due_once_its_delay_passed() {
    let timer = Fired(true);
    let mut held = Delayed::default();
    assert!(held.is_empty());
    held.hold("a", Duration::from_secs(1), &timer);
    assert!(!held.is_empty());
    assert_eq!(due(&mut held), ["a"]);
    assert!(held.is_empty(), "taken out once due");
    assert_eq!(due(&mut held), Vec::<&str>::new(), "due once");
}

#[test]
fn a_key_held_stays_held_until_its_delay_passes() {
    let (never, soon) = (Fired(false), Fired(true));
    let mut held = Delayed::default();
    held.hold("late", Duration::from_secs(3600), &never);
    held.hold("early", Duration::from_secs(1), &soon);
    assert_eq!(due(&mut held), ["early"]);
    assert!(!held.is_empty(), "the late one is held");
    assert_eq!(due(&mut held), Vec::<&str>::new());
}
