//! What two messages of one event make of it together.

use angzarr_ports::{Cause, LetterFailure, StoreError, Unavailability};
use angzarr_proto::unreachable;
use angzarr_proto::v1::{reason_args, AngzarrReason};
use angzarr_proto_transport_distributed::v1::DistributedReason;

use super::{Ended, KernelError, Tried};
use crate::angzarr_router::error::{Code, CodedError};
use crate::toys::reason;

fn failed(why: &str) -> Ended {
    Ended::Failed(Box::new(tried(why)))
}

fn tried(why: &str) -> Tried {
    Tried {
        failure: LetterFailure {
            at: crate::toys::instant(1),
            reasons: reason(why, &[]),
        },
        error: KernelError::Router(CodedError::new(Code::Internal, why, [])),
        crashed: false,
        away: false,
        at_target: false,
    }
}

/// `error`, which says that something is away.
fn away(error: KernelError) -> Ended {
    Ended::Away(Box::new(Tried {
        error,
        away: true,
        ..tried("x")
    }))
}

fn target_away() -> Ended {
    let stopped = CodedError::spec(AngzarrReason::ComponentStopped, []);
    away(KernelError::Router(stopped))
}

/// Why (C-2456): a message that failed for good will not mend with the target that
/// another one waits for, and nobody would hear of it before that one is back.
#[test]
fn a_failure_is_told_over_a_target_that_is_away() {
    for both in [
        target_away().and(failed("a")),
        failed("a").and(target_away()),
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
        at_work().and(failed("a")),
        failed("a").and(at_work()),
        at_work().and(target_away()),
        target_away().and(at_work()),
    ] {
        let Ended::Away(tried) = both else {
            panic!("no failure: {both:?}");
        };
        assert!(tried.is_told_first(), "{tried:?}");
    }
}

/// Why (BUS-STUCK-002): a crash that is not told is not counted, and the event of a handler
/// whose other message waits for a target would go on crashing for ever. Of any other two,
/// the handler's own says more: without its logic none of its streams goes on.
#[test]
fn a_crash_is_told_over_what_is_away_and_the_handlers_own_logic_over_a_target() {
    let away = |(crashed, at_target)| {
        Ended::Away(Box::new(Tried {
            crashed,
            at_target,
            ..tried("x")
        }))
    };
    let (crash_there, own, target) = ((true, true), (false, false), (false, true));
    for (first, last) in [(crash_there, own), (own, target)] {
        for both in [away(first).and(away(last)), away(last).and(away(first))] {
            let Ended::Away(tried) = both else {
                panic!("no failure: {both:?}");
            };
            assert_eq!((tried.crashed, tried.at_target), first);
        }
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
    for other in [|| failed("b"), target_away] {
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
    let over = || Ended::Over(Box::new(tried("over")));
    for both in [target_away().and(over()), over().and(target_away())] {
        assert!(matches!(both, Ended::Away(_)), "{both:?}");
    }
    for both in [failed("b").and(over()), over().and(failed("b"))] {
        let Ended::Failed(both) = both else {
            panic!("failed: {both:?}");
        };
        let reasons = &both.failure.reasons;
        let codes: Vec<_> = reasons.items.iter().map(|one| &*one.code).collect();
        assert_eq!(codes, ["b", "over"], "both are named");
    }
    let Ended::Over(both) = over().and(over()) else {
        panic!("over");
    };
    assert_eq!(both.failure.reasons, reason("over", &[]), "named once");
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
    for both in [store_away().and(failed("a")), failed("a").and(store_away())] {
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
/// there, and says so. Taken for a failure for good, each event that waits for it is a dead
/// letter, for a pod that takes some seconds to start.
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
    for (key, cause, want) in [
        (unavailable, unreachable::NOT_RUNNING, true),
        (unavailable, unreachable::BROKEN_OFF, false),
        (unavailable, unreachable::TIMEOUT, false),
        (crashed, panicked, false),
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
            }
        }
    }
}

/// Why (C-2482): a catch-up goes on past an event that failed on its own, what it needs
/// being away or its handler answering to it that it cannot. Without the
/// handler's store or logic it would be told the same of every stream, one after the
/// other, however many there are; the store is the same one where a message was to be
/// written to it.
// @spec MANAGE-BACKFILL-001
#[test]
fn without_its_store_or_its_logic_alone_a_handler_can_handle_no_other_event() {
    let own = || KernelError::Store(StoreError::transient(Cause::new("gone", [])));
    let of = |reason| KernelError::Router(CodedError::spec(reason, []));
    let upcaster = || KernelError::Upcast {
        stream: Box::new(crate::toys::cover("stock", 1)),
        error: crate::UpcastError::Unavailable {
            handler: None,
            cause: coded_diagnostic::Report::new("test-away"),
        },
    };
    let unavailable = AngzarrReason::HandlerUnavailable;
    for (error, away, at_target, want) in [
        (own(), true, false, false),
        (own(), true, true, false),
        (of(unavailable), true, false, false),
        (of(unavailable), true, true, true),
        (of(AngzarrReason::UnhandledHandlerError), false, false, true),
        (of(AngzarrReason::StoreUnavailable), true, true, true),
        (upcaster(), true, false, true),
    ] {
        let tried = Tried {
            error,
            away,
            at_target,
            ..tried("a")
        };
        assert_eq!(tried.is_its_own_need(), want, "{tried:?}");
    }
}
