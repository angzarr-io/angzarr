//! A halt is read from the park marks, running and at a restart alike.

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
/// not halted, and is handed its other streams' events. Guards a restart that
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
        restarted.take_up(&store).ready().expect("started");
        assert_eq!(restarted.halted("unlucky", 1), halted, "{setting:?}");
        let _answered = (restarted.handle::<Account, _>(&store, deposit_to(2, 5), &at(32))).ready();
        let handled = position(&store, "unlucky", &cover("account", 2));
        assert_eq!(handled > 0, !halted, "{setting:?}: account 2 handed on");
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
