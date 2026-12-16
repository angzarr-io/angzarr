use std::num::NonZeroU32;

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
fn two_parked(store: &MemoryStore, registry: &Registry, kernel: &Kernel<'_>) {
    let plain = crate::toys::registry();
    for n in 1..=3 {
        opened(store, &plain, n, 0);
        caught_up(store, registry, &cover("account", n));
    }
    for n in 1..=2 {
        let failed = (kernel.handle::<Account, _>(store, deposit_to(n, 13), &at(30))).ready();
        assert!(failed.is_err(), "account {n}: the policy's failure");
    }
}

fn unlucky() -> Registry {
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    registry
}

/// C-1207, under the owner's ruling of 2026-12-16: a halt lives only in
/// memory, so a restart lifts it once the letters hold the handler within
/// its bound, and the lift catches it up as the admin lift does. While
/// halted, account 3's deposit was dropped, its position kept; the
/// restart's lift hands it, and leaves account 2, still parked at its
/// letter, where it was. Guards a restart that re-derives the lifted halt
/// but never reads the events dropped under it, so they wait for the
/// stream's next event.
#[test]
fn a_restart_catches_up_a_handler_its_letters_hold_within_its_bound() {
    let registry = unlucky();
    let log = MemoryDeadLetters::new();
    let kernel = || {
        Kernel::new(&registry)
            .log_with(&log)
            .on_handler_failure(OnHandlerFailure::Park)
            .park_bound(NonZeroU32::MIN)
    };
    let store = MemoryStore::new();
    let running = kernel();
    two_parked(&store, &registry, &running);
    delete_letters(&store, &registry, &cover("account", 1));
    let dropped_at = position(&store, "unlucky", &cover("account", 3));
    let _dropped = (running.handle::<Account, _>(&store, deposit_to(3, 5), &at(31))).ready();
    assert_eq!(
        position(&store, "unlucky", &cover("account", 3)),
        dropped_at,
        "halted: the deposit dropped"
    );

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

/// C-1211 beside C-1207: a handler no letter holds is not caught up at a
/// restart, even behind on a stream, and one its letters hold past its
/// bound stays halted, none of its events read. Guards a restart that
/// catches every handler up (a start's cost growing with the store), or
/// that hands a still-halted handler its events.
#[test]
fn a_restart_catches_up_no_handler_without_letters_nor_one_still_halted() {
    let registry = unlucky();
    let log = MemoryDeadLetters::new();
    let kernel = || {
        Kernel::new(&registry)
            .log_with(&log)
            .on_handler_failure(OnHandlerFailure::Park)
            .park_bound(NonZeroU32::MIN)
    };
    let store = MemoryStore::new();
    opened(&store, &crate::toys::registry(), 1, 0);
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
