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

/// Decision 14.177: any input may end its stream, and no descriptor says so:
/// refused as undeclared, no aggregate could end one. A delete is not an
/// aggregate's to write.
#[test]
fn an_end_needs_no_declaration() {
    let declared = Declared {
        emits: vec![("Cmd", "Done")],
        ..Declared::default()
    };
    for fact in [false, true] {
        let judged = |answered: &[&'static str]| {
            events(&declared, "agg", "Cmd", fact, answered.iter().copied())
        };
        assert_eq!(judged(&["Done", ENDED]), Ok(()));
        assert_eq!(judged(&[ENDED]), Ok(()), "only the end");
        let undeclared = judged(&["Odd", ENDED]).expect_err("Odd is not declared");
        assert_eq!(undeclared.reason, AngzarrReason::UndeclaredEvent);
        let deleted = judged(&[DELETED]).expect_err("no delete");
        assert_eq!(deleted.reason, AngzarrReason::UndeclaredEvent);
    }
}

/// Decision 14.177: only a delete writes its mark. An aggregate that lists one
/// and answers it would have its stream read as deleted, its events still there.
#[test]
fn a_delete_in_an_answer_is_undeclared_whatever_is_listed() {
    let listed = Declared {
        emits: vec![("Cmd", "Done"), ("Cmd", DELETED)],
        ..Declared::default()
    };
    for answered in [&[DELETED][..], &["Done", DELETED, ENDED]] {
        assert_eq!(
            events(&listed, "agg", "Cmd", false, answered.iter().copied()),
            Err(Verdict::of(
                AngzarrReason::UndeclaredEvent,
                [
                    (args::COMPONENT, "agg".to_string()),
                    (args::INPUT_TYPE, "Cmd".to_string()),
                    (args::EVENT_TYPE, DELETED.to_string()),
                ],
            ))
        );
    }
}

/// Decision 14.177: nothing follows a stream's end. Recorded, what comes after
/// it would be an event of a stream that is over; so the answer is the
/// handler's bug, by its order and not by its events, two ends included.
#[test]
fn an_event_after_an_end_is_the_handler_s_bug() {
    let declared = Declared {
        emits: vec![("Cmd", "Done")],
        ..Declared::default()
    };
    // One that lists the end as its own is held to the same.
    let listed = Declared {
        emits: vec![("Cmd", "Done"), ("Cmd", ENDED)],
        ..Declared::default()
    };
    let answers = [
        &["Done", ENDED, "Done"][..],
        &[ENDED, ENDED],
        &[ENDED, "Odd"],
    ];
    let judged = answers
        .iter()
        .flat_map(|one| [(one, &declared), (one, &listed)]);
    for (answered, declares) in judged {
        assert_eq!(
            events(declares, "agg", "Cmd", false, answered.iter().copied()),
            Err(Verdict::of(
                AngzarrReason::TerminalEventNotLast,
                [
                    (args::COMPONENT, "agg".to_string()),
                    (args::INPUT_TYPE, "Cmd".to_string()),
                    (args::EVENT_TYPE, ENDED.to_string()),
                ],
            ))
        );
    }
}

/// Declarations that list no aggregate.
struct Unlisted;

impl Declarations for Unlisted {
    fn declares_refusal(&self, _: &str, _: &str, _: &str) -> bool {
        false
    }

    fn undeclared_event<'e>(
        &self,
        _: &str,
        _: &str,
        _: bool,
        _: impl IntoIterator<Item = &'e str>,
    ) -> Option<(String, String)> {
        None
    }

    fn commute(&self, _: &str, _: &str, _: &str) -> bool {
        false
    }
}

/// Why: what stands under `component` is a component's name, and of an aggregate that
/// nobody lists only its streams' name is known. The answer is refused as not
/// registered, by that name, and never passes for want of a component to name.
#[test]
fn an_answer_of_an_unlisted_aggregate_names_the_aggregate() {
    for answered in [&[DELETED][..], &[ENDED, "Done"]] {
        assert_eq!(
            events(&Unlisted, "agg", "Cmd", false, answered.iter().copied()),
            Err(Verdict::of(
                AngzarrReason::AggregateNotRegistered,
                [(args::AGGREGATE, "agg".to_string())],
            ))
        );
    }
}
