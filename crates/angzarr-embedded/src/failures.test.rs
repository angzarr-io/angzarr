//! The failure setting's halt and what the runtime keeps of it in memory
//! (decisions 14.163 and 14.165).

use std::num::NonZeroU32;

use angzarr_ports::metrics::{Recorder, Unmeasured};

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

/// Where each mode's halt starts: HALT at the first held stream, PARK
/// one past its bound, SKIP never. Guards the halt and the bound
/// disagreeing by one.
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

/// Decision 14.165: a halt clears only when no letter holds the handler.
/// A PARK-bound halt, its letters cleared down to within the bound, stays
/// halted; at zero it runs again. Guards a halt that lifts as soon as the
/// count is back within the bound.
#[test]
fn a_halt_stays_until_no_letter_holds_the_handler() {
    let memory = RuntimeMemory::new();
    let park = setting(OnHandlerFailure::Park, 1);
    assert!(
        !memory.settle("p", (park, 1), &Unmeasured),
        "within the bound"
    );
    assert!(
        memory.settle("p", (park, 2), &Unmeasured),
        "past it: halted"
    );
    assert!(
        memory.settle("p", (park, 1), &Unmeasured),
        "one letter cleared: still halted"
    );
    assert!(
        !memory.settle("p", (park, 0), &Unmeasured),
        "the last cleared: runs again"
    );
    assert!(
        !memory.settle("p", (park, 1), &Unmeasured),
        "a fresh park within the bound"
    );
}

/// Decision 14.165: the halt is memory, re-derived at a restart from the
/// letters alone: a fresh memory with letters within the bound is not
/// halted, past it or under HALT it is. Guards a halt persisted, or one
/// a restart forgets though the letters still call for it.
#[test]
fn a_fresh_memory_re_derives_a_halt_from_the_letters() {
    let park = setting(OnHandlerFailure::Park, 1);
    let halt = setting(OnHandlerFailure::Halt, 1);
    assert!(RuntimeMemory::new().halted("p", (park, 2)));
    assert!(!RuntimeMemory::new().halted("p", (park, 1)));
    assert!(RuntimeMemory::new().halted("p", (halt, 1)));
    assert!(!RuntimeMemory::new().halted("p", (halt, 0)));
}

/// One handler's halt is its own. Guards a halt keyed by nothing.
#[test]
fn a_halt_is_one_handlers() {
    let memory = RuntimeMemory::new();
    let park = setting(OnHandlerFailure::Park, 1);
    assert!(memory.settle("p", (park, 2), &Unmeasured));
    assert!(!memory.settle("q", (park, 1), &Unmeasured));
    assert!(memory.settle("p", (park, 1), &Unmeasured));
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

/// Decision 14.165: neither a hold nor a halt is a commit, so the memory
/// signals its own changes: a wait armed before a stream is held, released
/// or a handler halted or cleared resolves; a hold or release that changes
/// nothing, or a halt asked again, does not. Guards a host watching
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
    let park = setting(OnHandlerFailure::Park, 1);
    assert!(resolves(&|m| m.hold("p", &stream(1))), "held");
    assert!(!resolves(&|m| m.hold("p", &stream(1))), "already held");
    assert!(resolves(&|m| m.release("p", &stream(1))), "released");
    assert!(!resolves(&|m| m.release("p", &stream(1))), "nothing held");
    assert!(
        resolves(&|m| {
            m.settle("p", (park, 2), &Unmeasured);
        }),
        "halted"
    );
    assert!(
        !resolves(&|m| {
            m.settle("p", (park, 2), &Unmeasured);
        }),
        "still halted"
    );
    assert!(
        resolves(&|m| {
            m.settle("p", (park, 0), &Unmeasured);
        }),
        "cleared"
    );
}

/// C-1195, decision 14.164 (`health.md` §7): a halt touches no health
/// status, so the runtime gauges it: 1 when the handler halts, 0 when its
/// halt clears, each change once. Guards a halt only logged, which an
/// alert rule on a lasting halt cannot see, and a gauge set on every ask,
/// which would flood the meter with repeats.
#[test]
fn each_halt_and_its_clearing_is_gauged_once() {
    let park = setting(OnHandlerFailure::Park, 1);
    let memory = RuntimeMemory::new();
    let recorder = Recorder::new();
    assert!(!memory.settle("p", (park, 1), &recorder));
    assert_eq!(recorder.halted("p"), None, "within the bound: no change");
    assert!(memory.settle("p", (park, 2), &recorder));
    assert!(memory.settle("p", (park, 1), &recorder));
    assert_eq!(recorder.halted("p"), Some(true));
    assert!(!memory.settle("p", (park, 0), &recorder));
    assert_eq!(recorder.halted("p"), Some(false));
    assert_eq!(recorder.measures().len(), 2, "one per change");
}

/// Decisions 14.164 and 14.165: asking whether a handler is halted changes
/// nothing, whatever count it is asked with: a halted handler asked at no
/// parked stream, or under SKIP, stays halted and nothing is gauged; and
/// raising a halt never lifts one. Guards a read that lifts a halt, which
/// a read made between a failure's halt and its mark's write would do,
/// and a raise below the bound that undoes a halt still held.
#[test]
fn asking_whether_a_handler_is_halted_changes_nothing() {
    let park = setting(OnHandlerFailure::Park, 1);
    let skip = setting(OnHandlerFailure::Skip, 1);
    let memory = RuntimeMemory::new();
    let recorder = Recorder::new();
    assert!(memory.raise("p", (park, 2), &recorder));
    assert!(!memory.halted("p", (park, 0)), "no mark counted");
    assert!(!memory.halted("p", (skip, 2)), "under SKIP");
    assert!(
        memory.halted("p", (park, 1)),
        "kept halted within the bound"
    );
    assert!(memory.is_halted("p"), "the reads left it halted");
    assert!(
        memory.raise("p", (park, 1), &recorder),
        "a raise lifts nothing"
    );
    assert_eq!(recorder.measures().len(), 1, "the halt alone gauged");
}
