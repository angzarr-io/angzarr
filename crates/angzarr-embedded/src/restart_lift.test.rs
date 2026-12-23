use crate::Settings;
use std::num::NonZeroU32;
use std::sync::Arc;

use crate::toys::prelude::*;
use crate::toys::{at, caught_up, command, cover, opened, registry, Edit as _};
use crate::toys::{Account, AccountCmd, Unlucky};
use crate::v1::{CommandBook, Cover};
use crate::{Kernel, MemoryDeadLetters, OnHandlerFailure, Payload as _, Registry};

fn deposit_to(n: u128, cents: i64) -> CommandBook {
    command(cover("account", n), AccountCmd::Deposit(cents).to_any()).id(3)
}

/// `stream`'s letters removed from `store`, the handlers moved past
/// what they failed on, as an operator clears them.
fn delete_letters(store: &MemoryStore, registry: &Registry, stream: &Cover) {
    caught_up(store, registry, stream);
    let kept = crate::DeadLetterStore::dead_letters(store, sref(stream))
        .ready()
        .unwrap();
    let keys: Vec<_> = kept.iter().map(|l| l.key().unwrap()).collect();
    crate::DeadLetterStore::remove_dead_letters(store, &keys)
        .ready()
        .unwrap();
}

/// Accounts 1 to 3 opened in `store` and [`Unlucky`] caught up on each;
/// then, on `kernel`, accounts 1 and 2 handed an unlucky deposit each,
/// parking both streams.
fn two_parked(store: &MemoryStore, registry: &Registry, kernel: &crate::testing::Attended) {
    let plain = Arc::new(crate::toys::registry());
    for n in 1..=3 {
        opened(store, &plain, n, 0);
        caught_up(store, registry, &cover("account", n));
    }
    for n in 1..=2 {
        let handled = (kernel.handle::<Account, _>(store, deposit_to(n, 13), &at(30))).ready();
        assert!(handled.is_ok(), "account {n}: the call's own answer");
        assert!(parked(store, &cover("account", n)), "account {n}: parked");
    }
}

/// Whether [`Unlucky`]'s park mark holds `stream`.
fn parked(store: &MemoryStore, stream: &Cover) -> bool {
    let mark = crate::DeadLetterStore::park_mark(store, "unlucky", sref(stream));
    !mark.ready().unwrap().is_empty()
}

fn unlucky() -> Registry {
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    registry
}

/// C-1207, decision 14.176: a release that lifts a halt catches its
/// handler up, and a crash between the two leaves the events dropped
/// under the halt unread; a start catches up a handler its marks hold
/// within its bound, as the admin lift does. While halted, account 3's
/// deposit was dropped, its position kept; account 1's letter is then
/// removed in the store alone, no catch-up after it (the crash); the
/// start hands the deposit, and leaves account 2, still parked at its
/// letter, where it was. Guards a start that never reads the events
/// dropped under a lifted halt, so they wait for the stream's next event.
#[test]
fn a_restart_catches_up_a_handler_its_letters_hold_within_its_bound() {
    let registry = Arc::new(unlucky());
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = || {
        crate::testing::Attended::new(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_handler_failure(OnHandlerFailure::Park)
                .park_bound(NonZeroU32::MIN),
        ))
    };
    let store = MemoryStore::new();
    let running = kernel();
    two_parked(&store, &registry, &running);
    let dropped_at = position(&store, "unlucky", &cover("account", 3));
    let _dropped = (running.handle::<Account, _>(&store, deposit_to(3, 5), &at(31))).ready();
    assert_eq!(
        position(&store, "unlucky", &cover("account", 3)),
        dropped_at,
        "halted: the deposit dropped"
    );
    delete_letters(&store, &registry, &cover("account", 1));

    let restarted = kernel();
    let lifted = restarted.lift_at_restart(&store, &at(32)).ready();
    let names: Vec<&str> = lifted.iter().map(|l| l.handler.as_str()).collect();
    assert_eq!(names, ["unlucky"], "{lifted:?}");
    assert!(lifted[0].caught.is_ok(), "{lifted:?}");
    assert!(
        position(&store, "unlucky", &cover("account", 3)) > dropped_at,
        "the dropped deposit handed at the lift"
    );
    assert!(!restarted.halted("unlucky", 1));
}

/// Beside C-1207: a handler no letter holds is not caught up at a
/// restart, even behind on a stream, and one its marks hold past its
/// bound stays halted, none of its events read. Guards a restart that
/// catches every handler up (a start's cost growing with the store), or
/// that hands a still-halted handler its events.
#[test]
fn a_restart_catches_up_no_handler_without_letters_nor_one_still_halted() {
    let registry = Arc::new(unlucky());
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = || {
        crate::testing::Attended::new(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_handler_failure(OnHandlerFailure::Park)
                .park_bound(NonZeroU32::MIN),
        ))
    };
    let store = MemoryStore::new();
    opened(&store, &Arc::new(crate::toys::registry()), 1, 0);
    let behind = position(&store, "unlucky", &cover("account", 1));
    let lifted = kernel().lift_at_restart(&store, &at(20)).ready();
    assert!(lifted.is_empty(), "no letter: {lifted:?}");
    assert_eq!(
        position(&store, "unlucky", &cover("account", 1)),
        behind,
        "behind, and left behind"
    );

    let store = MemoryStore::new();
    two_parked(&store, &registry, &kernel());
    let restarted = kernel();
    let lifted = restarted.lift_at_restart(&store, &at(32)).ready();
    assert!(lifted.is_empty(), "past its bound: {lifted:?}");
    assert!(restarted.halted("unlucky", 2), "halted again");
}

/// `stream` parked for [`Unlucky`] by a letter keyed by a refused command's
/// id, its position past the stream's events, as a refusal callback's
/// failure found after its outbox write leaves it (decision 14.168): no
/// letter sits at the position, only the park mark says it is parked.
fn parked_by_a_refusal_letter(store: &MemoryStore, registry: &Registry, stream: &Cover) {
    caught_up(store, registry, stream);
    let letter = crate::DeadLetter {
        stream: stream.clone(),
        at: crate::DeadLetterAt::Command(angzarr_ports::Uuid::from_bytes([7; 16])),
        letter: crate::v1::AngzarrDeadLetter {
            source_component: "unlucky".to_string(),
            ..crate::v1::AngzarrDeadLetter::default()
        },
    };
    let parks = [angzarr_ports::Park {
        stream: sref(stream),
        letter: 0,
    }];
    let letters = [letter];
    let write = crate::Write {
        dead_letters: &letters,
        parks: &parks,
        ..crate::Write::by("unlucky")
    };
    crate::EventStore::write(store, write).ready().unwrap();
}

/// Decisions 14.168 and 14.176 (event-receivers.md §2): the halt is read
/// from the park marks, under HALT halted if any stream is parked, so a
/// stream parked by a refusal callback's letter, its position already past
/// the trigger, halts the handler again; under PARK within its bound it is
/// not halted, and its other streams are caught up. Guards a restart that
/// reads the halt from where letters sit, so a refusal letter's park is
/// forgotten and the handler runs on.
#[test]
fn a_restart_rederives_the_halt_from_a_park_mark_whatever_its_letter_is_keyed_by() {
    let registry = Arc::new(unlucky());
    let plain = Arc::new(crate::toys::registry());
    for (setting, halted) in [
        (OnHandlerFailure::Halt, true),
        (OnHandlerFailure::Park, false),
    ] {
        let store = MemoryStore::new();
        opened(&store, &plain, 1, 0);
        parked_by_a_refusal_letter(&store, &registry, &cover("account", 1));
        opened(&store, &plain, 2, 0);
        let restarted = crate::testing::Attended::new(Kernel::new(
            Settings::new(registry.clone()).on_handler_failure(setting),
        ));
        let lifted = restarted.lift_at_restart(&store, &at(32)).ready();
        assert_eq!(restarted.halted("unlucky", 1), halted, "{setting:?}");
        let names: Vec<&str> = lifted.iter().map(|l| l.handler.as_str()).collect();
        let caught: &[&str] = if halted { &[] } else { &["unlucky"] };
        assert_eq!(names, caught, "{setting:?}: {lifted:?}");
        let behind = position(&store, "unlucky", &cover("account", 2));
        assert_eq!(behind > 0, !halted, "{setting:?}: account 2 caught up");
    }
}

/// Decision 14.168 (event-receivers.md §2): the park bound counts parked
/// streams, read from the marks, so a stream parked by a refusal letter
/// counts: under PARK with a bound of one, a second stream parked by a
/// failure halts the handler, and a third stream's event is dropped.
/// Guards a bound counted from letters at their positions, which misses a
/// refusal letter's park and lets the handler run past its bound.
#[test]
fn a_stream_parked_by_a_refusal_letter_counts_toward_the_park_bound() {
    let registry = Arc::new(unlucky());
    let plain = Arc::new(crate::toys::registry());
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Park)
            .park_bound(NonZeroU32::MIN),
    ));
    let store = MemoryStore::new();
    for n in 1..=3 {
        opened(&store, &plain, n, 0);
        caught_up(&store, &registry, &cover("account", n));
    }
    parked_by_a_refusal_letter(&store, &registry, &cover("account", 1));
    let handled = (kernel.handle::<Account, _>(&store, deposit_to(2, 13), &at(30))).ready();
    assert!(handled.is_ok(), "account 2: the call's own answer");
    assert!(parked(&store, &cover("account", 2)), "account 2: parked");
    let before = position(&store, "unlucky", &cover("account", 3));
    let _dropped = (kernel.handle::<Account, _>(&store, deposit_to(3, 5), &at(31))).ready();
    assert_eq!(
        position(&store, "unlucky", &cover("account", 3)),
        before,
        "halted past its bound: account 3's deposit dropped"
    );
    assert!(kernel.halted("unlucky", 2));
}
