//! The failure setting's halt and what the runtime keeps of it in memory
//! (decisions 14.163 and 14.165).

use std::future::Future;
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
        !memory.halted("p", (park, 1), &Unmeasured),
        "within the bound"
    );
    assert!(
        memory.halted("p", (park, 2), &Unmeasured),
        "past it: halted"
    );
    assert!(
        memory.halted("p", (park, 1), &Unmeasured),
        "one letter cleared: still halted"
    );
    assert!(
        !memory.halted("p", (park, 0), &Unmeasured),
        "the last cleared: runs again"
    );
    assert!(
        !memory.halted("p", (park, 1), &Unmeasured),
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
    assert!(RuntimeMemory::new().halted("p", (park, 2), &Unmeasured));
    assert!(!RuntimeMemory::new().halted("p", (park, 1), &Unmeasured));
    assert!(RuntimeMemory::new().halted("p", (halt, 1), &Unmeasured));
    assert!(!RuntimeMemory::new().halted("p", (halt, 0), &Unmeasured));
}

/// One handler's halt is its own. Guards a halt keyed by nothing.
#[test]
fn a_halt_is_one_handlers() {
    let memory = RuntimeMemory::new();
    let park = setting(OnHandlerFailure::Park, 1);
    assert!(memory.halted("p", (park, 2), &Unmeasured));
    assert!(!memory.halted("q", (park, 1), &Unmeasured));
    assert!(memory.halted("p", (park, 1), &Unmeasured));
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
            m.halted("p", (park, 2), &Unmeasured);
        }),
        "halted"
    );
    assert!(
        !resolves(&|m| {
            m.halted("p", (park, 2), &Unmeasured);
        }),
        "still halted"
    );
    assert!(
        resolves(&|m| {
            m.halted("p", (park, 0), &Unmeasured);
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
    assert!(!memory.halted("p", (park, 1), &recorder));
    assert_eq!(recorder.halted("p"), None, "within the bound: no change");
    assert!(memory.halted("p", (park, 2), &recorder));
    assert!(memory.halted("p", (park, 1), &recorder));
    assert_eq!(recorder.halted("p"), Some(true));
    assert!(!memory.halted("p", (park, 0), &recorder));
    assert_eq!(recorder.halted("p"), Some(false));
    assert_eq!(recorder.measures().len(), 2, "one per change");
}

/// Why: two drives over one store in the sync configuration (a call's and
/// a triggered catch-up's, or two calls') each hand a stream from its
/// mark; run at once, both would hand one handler the same events. A
/// drive's turn is the handler's on the stream: a second turn on the same
/// pair waits, forced here by polling it while the first is held, and
/// takes it once the first ends.
#[test]
fn a_drive_waits_for_the_turn_before_it_to_end() {
    let memory = RuntimeMemory::new();
    let stream = account(1);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let first = std::pin::pin!(memory.turn("p", &stream));
    let std::task::Poll::Ready(first) = first.poll(&mut cx) else {
        panic!("no drive holds the turn: the first takes it");
    };
    let mut second = std::pin::pin!(memory.turn("p", &stream));
    assert!(
        second.as_mut().poll(&mut cx).is_pending(),
        "the first holds it"
    );
    assert!(second.as_mut().poll(&mut cx).is_pending(), "still held");
    drop(first);
    assert!(second.as_mut().poll(&mut cx).is_ready(), "its turn now");
}

/// Why: a turn over the whole store queued every concurrent call behind
/// each other's drives (16 callers: 0.6 to 2.9 s for a 70 ms call). A
/// turn held on one handler and stream never keeps a drive from another
/// stream, another edition of it, or another handler of it.
#[test]
fn a_turn_never_waits_for_one_on_another_stream_or_handler() {
    let memory = RuntimeMemory::new();
    let stream = account(1);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let held = std::pin::pin!(memory.turn("p", &stream));
    let std::task::Poll::Ready(_held) = held.poll(&mut cx) else {
        panic!("no drive holds the turn: the first takes it");
    };
    let edition = Cover {
        edition: Some("e".to_string()),
        ..account(1)
    };
    let others = [("p", account(2)), ("q", account(1)), ("p", edition)];
    for (handler, other) in &others {
        let turn = std::pin::pin!(memory.turn(handler, other));
        assert!(turn.poll(&mut cx).is_ready(), "{handler} on {other:?}");
    }
}

/// Account stream `n`.
fn account(n: u8) -> Cover {
    Cover {
        aggregate: "account".to_string(),
        root: Some(angzarr_proto::v1::Uuid {
            value: vec![n; 16].into(),
        }),
        edition: None,
    }
}
