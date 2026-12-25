//! What two messages of one event make of it together.

use std::num::NonZeroU32;

use angzarr_ports::{Cause, LetterFailure, Why};

use super::{Ended, KernelError, StoreError, Tried};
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

/// Why (C-2288): an event is not failed while what it needs is away, whatever
/// else went wrong with it: it is handed again by itself, which a letter would
/// say it is not.
#[test]
fn what_is_away_is_told_over_any_failure() {
    let away = || {
        Ended::Away(KernelError::Store(StoreError::transient(Cause::new(
            "x",
            [],
        ))))
    };
    for both in [
        away().and(failed(1, "a", "a")),
        failed(1, "a", "a").and(away()),
    ] {
        assert!(matches!(both, Ended::Away(_)), "{both:?}");
    }
}
