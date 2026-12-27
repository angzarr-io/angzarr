//! Every check of the suite, run against a broker broken on purpose: each must fail a
//! broker with the flaw it exists to catch, so that no check is green by accident.
//! That the same broker without a flaw passes them all is `contract.rs`.

use std::future::Future;
use std::panic::AssertUnwindSafe;

use angzarr_bus::contract;

use crate::model::{Flaw, Model};

/// Whether `check` fails on the broker with `flaw`.
fn catches<F: Future<Output = ()>>(check: impl FnOnce(Model) -> F, flaw: Flaw) -> bool {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_time().start_paused(true).build();
    let runtime = runtime.expect("a runtime");
    let run = AssertUnwindSafe(|| runtime.block_on(check(Model::flawed(flaw))));
    std::panic::catch_unwind(run).is_err()
}

macro_rules! caught {
    ($($check:ident: $($flaw:ident)+;)+) => {
        $(
            /// Why: the check of this name says that it holds a driver to a promise, and
            /// is worth nothing if one that breaks it passes.
            #[test]
            fn $check() {
                for flaw in [$(Flaw::$flaw),+] {
                    assert!(catches(contract::$check, flaw), "{flaw:?} passes");
                }
            }
        )+
    };
}

caught! {
    a_message_brings_its_stream_its_event_and_a_ticket: Hollow NoTicket;
    a_message_asked_for_again_comes_with_its_event_and_no_sooner: HollowAgain TooSoon NeverAgain;
    only_a_message_that_is_done_is_forgotten: SentIsDone DoneIsKept HollowAgain;
    two_copies_share_the_messages: Broadcast OneHasAll;
    what_a_copy_holds_is_given_to_no_other: KeepsNothing SentIsDone;
    a_damaged_copy_says_whose_it_is_and_comes_again:
        DropsDamaged DamagedAsNotice DamagedIsNameless NeverAgain DoneIsKept;
    a_stream_with_many_waiting_events_stops_no_other: SmallWindow;
    an_event_that_failed_is_handled_when_the_broker_brings_it_again: NeverAgain SentIsDone NoTicket;
    a_suspended_streams_event_is_handled_once_it_goes_on: NeverAgain;
    a_damaged_copy_fails_nothing_and_its_event_comes_with_the_next: DropsDamaged DamagedAsNotice;
    a_copy_given_a_later_event_first_handles_the_one_another_is_at: OneHasAll NoTicket;
    an_event_that_failed_in_one_copy_and_was_handled_by_another_leaves_no_letter:
        OneHasAll NoTicket;
    what_a_copy_had_not_finished_when_it_ended_is_handled_by_another: SentIsDone;
}
