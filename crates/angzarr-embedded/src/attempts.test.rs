//! What two messages of one event make of it together.

use std::num::NonZeroU32;

use angzarr_ports::{Cause, LetterFailure, StoreError, Unavailability};
use angzarr_proto::unreachable;
use angzarr_proto::v1::{reason_args, AngzarrReason};
use angzarr_proto_transport_distributed::v1::DistributedReason;

use super::{Ended, KernelError, Tried};
use crate::angzarr_router::error::{Code, CodedError};
use crate::toys::reason;

fn failed(times: u32, latest: &str) -> Ended {
    Ended::Failed(Box::new(Tried {
        tries: NonZeroU32::new(times).unwrap(),
        failure: LetterFailure {
            at: crate::toys::instant(1),
            reasons: reason(latest, &[]),
        },
        error: KernelError::Router(CodedError::new(Code::Internal, latest, [])),
        counts: false,
        at_target: false,
    }))
}

/// Why (ruling 436b): two messages of an event that both failed are one
/// letter, which says how it ended.
#[test]
fn the_failed_tries_of_two_messages_add_up() {
    let Ended::Failed(both) = failed(3, "b").and(failed(1, "d")) else {
        panic!("failed");
    };
    assert_eq!(both.tries.get(), 4);
    assert_eq!(both.failure.reasons, reason("d", &[]));
}

/// Why (C-1723): one of an event's two messages failed for good and the other for
/// a target that is away: a wait mends only the one, so the stream stays
/// stopped, and counts, whichever was sent last.
#[test]
fn one_message_that_fails_for_good_is_enough_to_count() {
    let counting = |counts| {
        let Ended::Failed(tried) = failed(1, "a") else {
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

/// `error`, which says that something is away.
fn away(error: KernelError) -> Ended {
    match failed(1, "x") {
        Ended::Failed(tried) | Ended::Away(tried) | Ended::Over(tried) => {
            Ended::Away(Box::new(Tried { error, ..*tried }))
        }
        Ended::Moved(_) => unreachable!("it failed"),
    }
}

fn target_away() -> Ended {
    let stopped = CodedError::spec(AngzarrReason::ComponentStopped, []);
    away(KernelError::Router(stopped))
}

/// Why (C-2456): a message whose tries are over will not mend with the target that
/// another one waits for, and nobody would hear of it before that one is back.
#[test]
fn a_failure_is_told_over_a_target_that_is_away() {
    for both in [
        target_away().and(failed(1, "a")),
        failed(1, "a").and(target_away()),
    ] {
        assert!(matches!(both, Ended::Failed(_)), "{both:?}");
    }
    let both = target_away().and(target_away());
    assert!(matches!(both, Ended::Away(_)), "{both:?}");
}

/// Why (HANDLER-ACT-002): a copy that lost its start says nothing of the event any
/// more. Were its other message's failure told, it would keep a dead letter of an event
/// that the copy at work there may handle.
#[test]
fn another_copy_at_work_is_told_over_any_failure() {
    let at_work = || away(KernelError::Router(crate::starts::at_work()));
    for both in [
        at_work().and(failed(1, "a")),
        failed(1, "a").and(at_work()),
        at_work().and(target_away()),
        target_away().and(at_work()),
    ] {
        let Ended::Away(tried) = both else {
            panic!("no failure: {both:?}");
        };
        assert!(tried.is_told_first(), "{tried:?}");
    }
}

/// Why (PLATFORM-CALL-002): an event whose own logic ended with it is a suspect, and is
/// given alone. A target that is away for its other message clears it of nothing.
#[test]
fn the_handlers_own_logic_is_told_over_a_target_that_is_away() {
    let at_target = || match target_away() {
        Ended::Away(tried) => Ended::Away(Box::new(Tried {
            at_target: true,
            ..*tried
        })),
        failed => failed,
    };
    for both in [
        target_away().and(at_target()),
        at_target().and(target_away()),
    ] {
        let Ended::Away(tried) = both else {
            panic!("no failure: {both:?}");
        };
        assert!(!tried.at_target);
    }
}

/// Why (ruling 607): another copy has handled the event, so whatever failed here is no
/// failure of it: told instead, an event that is done has a dead letter, or is waited for.
#[test]
fn an_event_that_another_copy_handled_failed_for_nothing_here() {
    let moved = || {
        let stream = angzarr_ports::StreamRef::main("order", angzarr_ports::Uuid::from_u128(1));
        Ended::Moved(StoreError::position_moved("notes", stream, 0, 1))
    };
    for other in [|| failed(1, "b"), target_away] {
        for both in [moved().and(other()), other().and(moved())] {
            assert!(matches!(both, Ended::Moved(_)), "{both:?}");
        }
    }
}

/// Why (C-2506): a message to a stream that is over is settled as soon as it is sent,
/// and the other one of the event is not. Told first, it would have the handler go on
/// past a message that nobody took.
#[test]
fn a_stream_that_is_over_is_told_last() {
    let over = || match failed(1, "over") {
        Ended::Failed(tried) | Ended::Away(tried) | Ended::Over(tried) => Ended::Over(tried),
        Ended::Moved(_) => unreachable!("it failed"),
    };
    for both in [target_away().and(over()), over().and(target_away())] {
        assert!(matches!(both, Ended::Away(_)), "{both:?}");
    }
    for both in [failed(2, "b").and(over()), over().and(failed(2, "b"))] {
        let Ended::Failed(both) = both else {
            panic!("failed: {both:?}");
        };
        assert_eq!(both.tries.get(), 2);
        let reasons = &both.failure.reasons;
        let codes: Vec<_> = reasons.items.iter().map(|one| &*one.code).collect();
        assert_eq!(codes, ["b", "over"], "both are named");
    }
    let Ended::Over(both) = over().and(over()) else {
        panic!("over");
    };
    assert_eq!(
        (both.tries.get(), both.failure.reasons),
        (1, reason("over", &[])),
        "one stream, named once"
    );
}

/// Why (C-2288): an event is not failed while the store is away, whatever else went
/// wrong with it: it is handed again by itself, and no dead letter can be kept.
#[test]
fn the_store_being_away_is_told_over_any_failure() {
    let store_away = || {
        away(KernelError::Store(StoreError::Unavailable {
            class: Unavailability::Transient,
            cause: Cause::new("test-locked", []),
        }))
    };
    for both in [
        store_away().and(failed(1, "a")),
        failed(1, "a").and(store_away()),
    ] {
        assert!(matches!(both, Ended::Away(_)), "{both:?}");
    }
}

/// Why (C-2457, C-2455, ruling 690): what a target's coordinator elsewhere answers is
/// all that says whether its logic was given the message. Taken for away, one that
/// crashes on it would be sent it for ever; not taken for it, a restart there leaves
/// a dead letter for each event.
// @spec BUS-AWAY-001
#[test]
fn a_target_is_away_if_its_logic_was_not_given_the_message() {
    use AngzarrReason::{
        ComponentBusy, ComponentStopped, DeadlinePassed, FormatUnsupported, HandlerUnavailable,
        StoreDamaged, StoreLost, StoreUnavailable, UnhandledHandlerError,
    };
    for (reason, cause, want) in [
        (ComponentBusy, "", true),
        (ComponentStopped, "", true),
        (StoreUnavailable, "locked", true),
        (StoreLost, "gone", true),
        (StoreDamaged, "torn", false),
        (FormatUnsupported, "", true),
        (HandlerUnavailable, unreachable::NOT_RUNNING, true),
        (HandlerUnavailable, unreachable::TRANSPORT, true),
        (HandlerUnavailable, unreachable::BROKEN_OFF, false),
        (HandlerUnavailable, unreachable::TIMEOUT, false),
        (DeadlinePassed, "", false),
        (UnhandledHandlerError, "", false),
    ] {
        let args = [(reason_args::CAUSE.to_string(), cause.to_string())];
        let error = KernelError::Router(CodedError::spec(reason, args));
        assert_eq!(super::away_at_target(&error), want, "{error:?}");
    }
}

/// Why (C-2457, ruling 690): a target that starts again answers before its program is
/// there, and says so. Taken for a failure, each event that waits for it is a dead letter
/// after its few tries, for a pod that takes some seconds to start.
// @spec BUS-AWAY-001
#[test]
fn a_target_whose_program_is_not_there_yet_is_away() {
    let reason = DistributedReason::ComponentNotRegistered;
    let named = [("aggregate".to_string(), "stock".to_string())];
    let early = CodedError::surfaced(reason.as_str_name(), reason.surface(), named);
    assert!(super::away_at_target(&KernelError::Router(early)));
}

/// Why (ruling 690): as of a target's logic, of its upcaster: one that crashes on the
/// target's events would have the message sent for ever, were it taken for away. Only
/// the cause says so, never a name: an aggregate named for a timeout would leave a dead
/// letter for each event of a restart.
// @spec BUS-AWAY-001
#[test]
fn a_targets_upcaster_is_away_if_it_was_not_given_the_event() {
    let unavailable = AngzarrReason::HandlerUnavailable;
    let crashed = AngzarrReason::UnhandledHandlerError;
    let panicked = AngzarrReason::HandlerPanicked.as_str_name();
    for (key, cause, want, ends) in [
        (unavailable, unreachable::NOT_RUNNING, true, false),
        (unavailable, unreachable::BROKEN_OFF, false, true),
        (unavailable, unreachable::TIMEOUT, false, false),
        (crashed, panicked, false, false),
    ] {
        for name in ["stock", "session-timeout", "broken-off"] {
            let error = KernelError::Upcast {
                stream: Box::new(crate::toys::cover(name, 1)),
                error: crate::UpcastError::Unavailable {
                    handler: None,
                    cause: coded_diagnostic::Report::new(key.as_str_name())
                        .arg(reason_args::CAUSE, cause),
                },
            };
            let answered = KernelError::Router(error.as_coded().expect("an answer"));
            for error in [&error, &answered] {
                assert_eq!(super::away_at_target(error), want, "{error:?}");
                let latest = LetterFailure {
                    at: crate::toys::instant(1),
                    reasons: crate::v1::DiagnosticList {
                        items: vec![super::reason(error)],
                    },
                };
                assert_eq!(crate::error::ended_at(&latest), ends, "{error:?}");
            }
        }
    }
}

/// Why (C-2482): a catch-up goes on past an event whose own need is away. Without the
/// handler's store or logic it would be told the same of every stream, one after the
/// other, however many there are; the store is the same one where a message was to be
/// written to it.
// @spec MANAGE-BACKFILL-001
#[test]
fn only_a_target_or_an_upcaster_is_what_one_event_alone_needs() {
    let own = || KernelError::Store(StoreError::transient(Cause::new("gone", [])));
    let of = |reason| KernelError::Router(CodedError::spec(reason, []));
    let upcaster = || KernelError::Upcast {
        stream: Box::new(crate::toys::cover("stock", 1)),
        error: crate::UpcastError::Unavailable {
            handler: None,
            cause: coded_diagnostic::Report::new("test-away"),
        },
    };
    for (error, at_target, want) in [
        (own(), false, false),
        (own(), true, false),
        (of(AngzarrReason::HandlerUnavailable), false, false),
        (of(AngzarrReason::HandlerUnavailable), true, true),
        (of(AngzarrReason::StoreUnavailable), true, true),
        (upcaster(), false, true),
    ] {
        let Ended::Failed(tried) = failed(1, "a") else {
            panic!("failed");
        };
        let tried = Tried {
            error,
            at_target,
            ..*tried
        };
        assert_eq!(tried.is_its_own_need(), want, "{tried:?}");
    }
}
