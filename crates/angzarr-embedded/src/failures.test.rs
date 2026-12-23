//! The failure setting's halt (decisions 14.163 and 14.176) and each
//! handler's own setting (decision 14.163).

use std::num::NonZeroU32;

use super::*;

fn setting(mode: OnHandlerFailure, bound: u32) -> FailureSetting {
    FailureSetting {
        mode,
        park_bound: NonZeroU32::new(bound).unwrap(),
    }
}

/// The setting every handler follows unless told otherwise: PARK, at most
/// 100 streams. Guards a default that halts or skips.
#[test]
fn a_handler_parks_at_most_a_hundred_streams_by_default() {
    assert_eq!(
        FailureSetting::default(),
        setting(OnHandlerFailure::Park, 100)
    );
    assert_eq!(DEFAULT_PARK_BOUND.get(), 100);
}

/// Decision 14.176: the halt is a function of the parked streams alone,
/// read the same counting up or down: HALT at any, PARK past its bound.
/// Guards the halt and the bound disagreeing by one.
#[test]
fn a_halt_starts_where_the_setting_says() {
    let halts = |mode| -> Vec<bool> {
        (0..=3)
            .map(|held| setting(mode, 2).halts_at(held))
            .collect()
    };
    assert_eq!(halts(OnHandlerFailure::Park), [false, false, false, true]);
    assert_eq!(halts(OnHandlerFailure::Halt), [false, true, true, true]);
}

/// Decision 14.163: every event handler has its own setting; one not
/// named follows the application's. Guards one handler's setting applied
/// to another.
#[test]
fn a_handlers_own_setting_is_its_alone() {
    let halt = setting(OnHandlerFailure::Halt, 1);
    let failures = HandlerFailures::new().component("summary", halt);
    assert_eq!(failures.of("summary"), Some(halt));
    assert_eq!(failures.of("other"), None);
    assert_eq!(HandlerFailures::default().of("summary"), None);
}

/// A parked feed let go of is not a commit, so the memory signals it: a wait
/// armed before it resolves, and not until then. Guards a host watching
/// readiness never woken by it.
#[test]
fn a_feed_let_go_of_resolves_a_wait() {
    use std::future::Future as _;
    use std::task::{Context, Poll, Waker};
    let memory = RuntimeMemory::new();
    let mut wait = std::pin::pin!(memory.changed());
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Pending);
    memory.feed_released();
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(()));
}
