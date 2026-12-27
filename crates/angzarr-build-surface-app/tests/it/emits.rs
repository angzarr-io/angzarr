//! What a command's answer is made of, held by the compiler: a list of its own
//! events, never one of any event of the aggregate. Proved by compiling against this
//! crate, as an application's own code would be.

use crate::compiled::compile;

/// The wallet's answer to `Deposit`, whose events are `Deposited` and
/// `Rewarded`, of the list `events`.
fn answer(events: &str) -> String {
    format!(
        "use angzarr_build_surface_app::domain::surface::v1::*;\n\
         use angzarr_build_surface_app::default_wallet::DefaultWallet;\n\
         pub fn answer(events: {events}) -> DepositEmits<DefaultWallet> {{\n    \
             events.into_iter().collect()\n\
         }}\n"
    )
}

/// Why: a command that records several events, decided in a loop, answers with the
/// list as it is. Without it each author writes the same fold.
#[test]
fn a_list_of_a_commands_own_events_is_its_answer() {
    for events in ["Vec<Rewarded>", "Vec<DepositEmits<DefaultWallet>>"] {
        assert_eq!(compile(&answer(events)), None, "{events}");
    }
}

/// Why: what a command's `emits` lists is held when the application is built. A list
/// of any of the aggregate's events, or of one that another command
/// emits, would let through at build what the coordinator refuses at run.
#[test]
fn a_list_of_any_of_the_aggregates_events_is_no_commands_answer() {
    for (events, held) in [
        ("Vec<WalletEvent>", "WalletEvent"),
        ("Vec<Withdrew>", "Withdrew"),
    ] {
        let refused = compile(&answer(events)).expect(events);
        assert!(
            refused.contains("cannot be built from an iterator") && refused.contains(held),
            "{events}: {refused}"
        );
    }
}

/// Why: nothing is added after an end. A list of answers that each end the stream
/// would compile into one that records after it, the handler's bug at run.
#[test]
fn a_list_of_ends_is_no_commands_answer() {
    let ends = "Vec<angzarr_build_surface_app::angzarr_embedded::markup::Ended<\
                DepositEmits<DefaultWallet>>>";
    let refused = compile(&answer(ends)).expect("a list of ends is refused");
    assert!(
        refused.contains("cannot be built from an iterator"),
        "{refused}"
    );
}

/// Why: `Withdraw` and `Sweep` record the same event and refuse with the same
/// refusal, so a function that answers one answers the other. With a type
/// each, the author writes it twice.
#[test]
fn two_commands_of_the_same_events_and_refusal_have_one_answer() {
    let shared = "use angzarr_build_surface_app::domain::surface::v1::*;\n\
                  pub fn swept<S>(withdrawn: WithdrawEmits<S>) -> SweepEmits<S> { withdrawn }\n";
    assert_eq!(compile(shared), None);
}
