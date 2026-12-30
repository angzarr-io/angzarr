//! Every check that holds a driver, run against a broker broken on purpose: each must
//! fail a broker with the flaw it exists to catch, and say what is wrong with it, so that no
//! check is green by accident, nor for a failure on the way to what it holds. That the
//! same broker without a flaw passes them all is `contract.rs`.
//!
//! Two checks are not here: `a_copy_given_a_later_event_first_handles_the_one_another_is_at`
//! and `an_event_that_failed_in_one_copy_and_was_handled_by_another_leaves_no_letter` hold
//! the hub over the driver, and no driver's flaw reaches what they hold
//! (`src/event_hub_copies.test.rs` holds the hub to both).

use std::future::Future;
use std::panic::AssertUnwindSafe;

use angzarr_bus::contract;

use crate::model::{Flaw, Model};

/// What `check` says of the broker with `flaw`; nothing, if that passes it.
fn said<F: Future<Output = ()>>(check: impl FnOnce(Model) -> F, flaw: Flaw) -> String {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_time().start_paused(true).build();
    let runtime = runtime.expect("a runtime");
    let run = AssertUnwindSafe(|| runtime.block_on(check(Model::flawed(flaw))));
    let Err(panicked) = std::panic::catch_unwind(run) else {
        return String::new();
    };
    let text = panicked.downcast_ref::<String>().cloned();
    let fixed = || panicked.downcast_ref::<&str>().map(|text| text.to_string());
    text.or_else(fixed).expect("a panic with a text")
}

macro_rules! caught {
    ($($check:ident { $($flaw:ident: $says:literal,)+ })+) => {
        $(
            /// Why: the check of this name says that it holds a driver to a promise, and
            /// is worth nothing if one that breaks it passes.
            #[test]
            fn $check() {
                for (flaw, says) in [$((Flaw::$flaw, $says)),+] {
                    let said = said(contract::$check, flaw);
                    assert!(said.contains(says), "{flaw:?}: {said:?}");
                }
            }
        )+
    };
}

caught! {
    a_message_brings_its_stream_its_event_and_a_ticket {
        Hollow: "a message carries its event",
        NoTicket: "a broker expects an answer",
    }
    a_message_asked_for_again_comes_with_its_event_and_no_sooner {
        HollowAgain: "a message carries its event",
        TooSoon: "too soon",
        NeverAgain: "never came: the event, again",
        LimitedDeliveries: "never came: the event, again",
    }
    a_message_brings_the_trace_it_was_sent_with_each_time {
        Traceless: "the trace it was sent with",
        TracelessAgain: "the trace it was sent with",
    }
    a_message_says_whether_any_copy_was_brought_it_before {
        SaysFirst: "it was brought before",
        SaysAgain: "nobody was brought it",
        SentIsDone: "never came: the message that a copy gave back",
    }
    only_a_message_that_is_done_is_forgotten {
        SentIsDone: "never came: what had no answer",
        DoneIsKept: "in the order of its stream",
        HollowAgain: "a message carries its event",
    }
    what_a_copy_leaves_is_anothers_with_no_delay {
        LeftWaits: "never came: what the other left",
        SentIsDone: "never came: what the other left",
    }
    two_copies_share_the_messages {
        Broadcast: "each once",
        OneHasAll: "one copy has all",
    }
    what_a_copy_holds_is_given_to_no_other {
        KeepsNothing: "held, and given again",
        SentIsDone: "never came: what the ended copy had",
    }
    a_copy_that_comes_later_is_given_the_backlog_past_the_firsts_prefetch {
        NoPrefetch: "past its prefetch",
    }
    a_full_prefetch_goes_on_once_some_are_given_back {
        GivenBackIsHeld: "never came: another stream's event, once there is room",
    }
    a_full_copy_that_waits_is_brought_more_once_there_is_room {
        NotWoken: "never came: the next, once there is room",
        NoPrefetch: "it has no room",
    }
    a_damaged_copy_says_whose_it_is_and_comes_again {
        DropsDamaged: "never came: the damaged copy",
        DamagedAsNotice: "it cannot be read",
        DamagedIsNameless: "the event it is of",
        NeverAgain: "never came: the damaged copy",
        DoneIsKept: "it is whole",
    }
    a_message_brings_the_name_of_its_format {
        Formatless: "the event and its format's name",
        Hollow: "a message carries its event",
    }
    a_message_that_names_another_format_than_its_event_is_damaged {
        AnyFormat: "its event says another format than",
        DropsDamaged: "never came: the message",
    }
    a_stream_with_many_waiting_events_stops_no_other {
        SmallWindow: "never came: each that waits",
    }
    an_event_that_failed_is_handled_when_the_broker_brings_it_again {
        NeverAgain: "never came: the event, brought again and handled",
        SentIsDone: "never came: the event, brought again and handled",
    }
    a_suspended_streams_event_is_handled_once_it_goes_on {
        NeverAgain: "never came: the event, brought again",
    }
    streams_that_are_held_leave_room_for_another {
        GivenBackIsHeld: "never came: the event of the stream that is not held",
    }
    each_message_of_an_event_that_came_doubled_is_answered {
        DoneIsHeld: "never came: as many as it may hold",
    }
    an_event_that_is_announced_is_handled_as_the_store_has_it {
        AnnouncedAsWhole: "the event as the store has it",
    }
    a_damaged_copy_fails_nothing_and_its_event_comes_with_the_next {
        DropsDamaged: "never came: the damaged copy, and again",
        DamagedAsNotice: "never came: the damaged copy, and again",
    }
    what_a_copy_had_not_finished_when_it_ended_is_handled_by_another {
        SentIsDone: "never came: the event that the ended copy was at",
    }
    what_an_older_copy_does_not_read_is_handled_by_a_newer_one {
        KeepsItsScope: "never came: the older is brought some",
        NeverAgain: "never came: each of them, handled",
    }
}
