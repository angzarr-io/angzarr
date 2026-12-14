//! An answer outside its component's declarations is the handler's bug:
//! passed, it would record or send what no reader of the descriptor expects.

use super::*;
use crate::rules::support::Declared;

/// A refusal the command declares is the business's answer.
#[test]
fn a_declared_refusal_passes() {
    let declared = Declared {
        refuses: vec![("Cmd", "No")],
        ..Declared::default()
    };
    assert_eq!(refusal(&declared, "agg", "Cmd", "No"), Ok(()));
}

/// Decision 14.124: an undeclared refusal names the command and refusal.
#[test]
fn an_undeclared_refusal_is_the_handler_s_bug() {
    let declared = Declared {
        refuses: vec![("Cmd", "No")],
        ..Declared::default()
    };
    assert_eq!(
        refusal(&declared, "agg", "Cmd", "Other"),
        Err(Verdict::of(
            AngzarrReason::UndeclaredRefusal,
            [
                (args::COMMAND_TYPE, "Cmd".to_string()),
                (args::REFUSAL_TYPE, "Other".to_string()),
            ],
        ))
    );
}

/// Events the input emits pass, and so does no event at all.
#[test]
fn declared_events_pass() {
    let declared = Declared {
        emits: vec![("Cmd", "Done")],
        ..Declared::default()
    };
    assert_eq!(events(&declared, "agg", "Cmd", false, ["Done"]), Ok(()));
    assert_eq!(events(&declared, "agg", "Cmd", false, []), Ok(()));
}

/// Decision 14.146: the first undeclared event, named with its component
/// and input.
#[test]
fn an_undeclared_event_is_the_handler_s_bug() {
    let declared = Declared {
        emits: vec![("Cmd", "Done")],
        ..Declared::default()
    };
    assert_eq!(
        events(&declared, "agg", "Cmd", false, ["Done", "Odd", "Odder"]),
        Err(Verdict::of(
            AngzarrReason::UndeclaredEvent,
            [
                (args::COMPONENT, "agg".to_string()),
                (args::INPUT_TYPE, "Cmd".to_string()),
                (args::EVENT_TYPE, "Odd".to_string()),
            ],
        ))
    );
}

/// Decision 14.126: an output its policy sends passes.
#[test]
fn a_declared_output_passes() {
    let sends = ["Ship".to_string(), "Bill".to_string()];
    assert_eq!(output("policy", &sends, "Bill"), Ok(()));
}

/// An output its policy does not send names the policy and the type; a
/// policy that sends nothing sends no output.
#[test]
fn an_undeclared_output_is_the_policy_s_bug() {
    let refused = |sends: &[String]| output("policy", sends, "Ship");
    let verdict = Err(Verdict::of(
        AngzarrReason::UndeclaredOutput,
        [
            (args::COMPONENT, "policy".to_string()),
            (args::OUTPUT_TYPE, "Ship".to_string()),
        ],
    ));
    assert_eq!(refused(&["Bill".to_string()]), verdict);
    assert_eq!(refused(&[]), verdict);
}
