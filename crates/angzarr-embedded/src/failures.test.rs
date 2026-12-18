//! The failure setting's halt (decisions 14.163 and 14.176) and what the
//! runtime keeps in memory (decision 14.165).

use std::num::NonZeroU32;

use super::*;

fn setting(mode: OnHandlerFailure, bound: u32) -> FailureSetting {
    FailureSetting {
        mode,
        park_bound: NonZeroU32::new(bound).unwrap(),
    }
}

fn stream(root: u128) -> Cover {
    crate::toys::cover("order", root)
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
/// read the same counting up or down: HALT at any, PARK past its bound,
/// SKIP never. Guards the halt and the bound disagreeing by one.
#[test]
fn a_halt_starts_where_the_setting_says() {
    let halts = |mode| -> Vec<bool> {
        (0..=3)
            .map(|held| setting(mode, 2).halts_at(held))
            .collect()
    };
    assert_eq!(halts(OnHandlerFailure::Skip), [false; 4]);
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

/// Decision 14.165: an inline transient hold is memory, named until the
/// handler's next successful step on the stream releases it, each stream
/// once, one handler's not another's. Guards a hold never released, named
/// twice, or shown for the wrong handler.
#[test]
fn a_transient_hold_is_held_until_released() {
    let memory = RuntimeMemory::new();
    memory.hold("p", &stream(1));
    memory.hold("p", &stream(1));
    memory.hold("p", &stream(2));
    assert_eq!(memory.held_streams("p"), [stream(1), stream(2)]);
    assert!(memory.held_streams("q").is_empty());
    memory.release("p", &stream(1));
    assert_eq!(memory.held_streams("p"), [stream(2)]);
    memory.release("q", &stream(2));
    memory.release("p", &stream(2));
    assert!(memory.held_streams("p").is_empty());
}

/// Decision 14.165: a hold is not a commit, so the memory signals its own
/// changes: a wait armed before a stream is held or released resolves; a
/// hold or release that changes nothing does not. Guards a host watching
/// readiness never woken by what only the memory records, or woken for
/// nothing.
#[test]
fn a_change_of_what_the_memory_holds_resolves_a_wait() {
    use std::future::Future as _;
    use std::task::{Context, Poll, Waker};
    let memory = RuntimeMemory::new();
    let resolves = |change: &dyn Fn(&RuntimeMemory)| {
        let mut wait = std::pin::pin!(memory.changed());
        change(&memory);
        let mut cx = Context::from_waker(Waker::noop());
        wait.as_mut().poll(&mut cx) == Poll::Ready(())
    };
    assert!(resolves(&|m| m.hold("p", &stream(1))), "held");
    assert!(!resolves(&|m| m.hold("p", &stream(1))), "already held");
    assert!(resolves(&|m| m.release("p", &stream(1))), "released");
    assert!(!resolves(&|m| m.release("p", &stream(1))), "nothing held");
}
