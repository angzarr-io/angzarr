//! What two messages of one event make of it together.

use std::num::NonZeroU32;

use angzarr_ports::{LetterFailure, Why};

use super::{Ended, KernelError, Tried};
use crate::angzarr_router::error::{Code, CodedError};
use crate::toys::reason;

fn failed(times: u32, first: &str, latest: &str) -> Ended {
    let failure = |key: &str| LetterFailure {
        at: crate::toys::instant(1),
        why: reason(key, &[]),
    };
    Ended::Failed(Box::new(Tried {
        tries: NonZeroU32::new(times).unwrap(),
        first: failure(first),
        latest: failure(latest),
        error: KernelError::Router(CodedError::new(Code::Internal, latest, [])),
        counts: false,
        passes: false,
    }))
}

/// Why (ruling 436b): two messages of an event that both failed are one
/// letter, which counts the tries of both and says how it began and how it
/// ended.
#[test]
fn the_failed_tries_of_two_messages_add_up() {
    let Ended::Failed(both) = failed(3, "a", "b").and(failed(1, "c", "d")) else {
        panic!("failed");
    };
    assert_eq!(both.tries.get(), 4);
    let (first, latest): (Why, Why) = (both.first.why, both.latest.why);
    assert_eq!((first, latest), (reason("a", &[]), reason("d", &[])));
}

/// Why (C-1723): one of an event's two messages failed for good and the other for
/// a target that is away: a wait mends only the one, so the stream stays
/// stopped, and counts, whichever was sent last.
#[test]
fn one_message_that_fails_for_good_is_enough_to_count() {
    let counting = |counts| {
        let Ended::Failed(tried) = failed(1, "a", "a") else {
            panic!("failed");
        };
        Ended::Failed(Box::new(Tried { counts, ..*tried }))
    };
    for (one, other, want) in [
        (true, false, true),
        (false, true, true),
        (false, false, false),
    ] {
        let Ended::Failed(both) = counting(one).and(counting(other)) else {
            panic!("failed");
        };
        assert_eq!(both.counts, want, "{one} and {other}");
    }
}

/// Why (BUS-STUCK-005, C-1547): a dead letter is put back by its age only where a
/// wait can mend it. One message that failed for good would fail again however
/// often the event is given, whichever of the two was sent last.
#[test]
fn an_event_can_pass_only_if_each_of_its_messages_can() {
    let passing = |passes| {
        let Ended::Failed(tried) = failed(1, "a", "a") else {
            panic!("failed");
        };
        Ended::Failed(Box::new(Tried { passes, ..*tried }))
    };
    for (one, other, want) in [
        (true, true, true),
        (true, false, false),
        (false, true, false),
    ] {
        let Ended::Failed(both) = passing(one).and(passing(other)) else {
            panic!("failed");
        };
        assert_eq!(both.passes, want, "{one} and {other}");
    }
}

/// Why (C-2288): an event is not failed while what it needs is away, whatever
/// else went wrong with it: it is handed again by itself, which a letter would
/// say it is not.
#[test]
fn what_is_away_is_told_over_any_failure() {
    let away = || match failed(1, "x", "x") {
        Ended::Failed(tried) | Ended::Away(tried) => Ended::Away(tried),
    };
    for both in [
        away().and(failed(1, "a", "a")),
        failed(1, "a", "a").and(away()),
    ] {
        assert!(matches!(both, Ended::Away(_)), "{both:?}");
    }
}
