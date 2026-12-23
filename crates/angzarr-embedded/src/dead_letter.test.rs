//! angzarr-embedded's dead-letter queue is a logger whose every line warns that it
//! almost certainly indicates a problem.
use super::{Cause, Component};
use crate::toys::prelude::*;
use crate::v1::angzarr_dead_letter::Why;
use crate::v1::{angzarr_dead_letter, AngzarrDeadLetter, ComponentKind, Diagnostic};
use crate::Settings;
use crate::{
    check, dead_letter_line, pack, DeadLetterLog, Failure, Kernel, KernelError, MemoryDeadLetters,
    DEAD_LETTER_PREFIX,
};
use std::sync::Arc;

use crate::toys::{account, at, command, cover, fact, reason, registry, Account, Edit};
use crate::DiagnosticToWire;
use coded_diagnostic::code;

/// The stream of account 1, as a reason names it.
const ACCOUNT_1: &str = "account/0a000000-0000-0000-0000-000000000001";

#[test]
fn a_dead_letter_line_starts_with_the_warning_and_names_the_command() {
    let book = check(
        command(
            cover("account", 1),
            pack(&account::cmd::Deposit { cents: 1 }),
        )
        .id(5),
        registry().catalog(),
    )
    .unwrap()
    .identify(&at(30));
    let letter = AngzarrDeadLetter {
        payload: Some(angzarr_dead_letter::Payload::RejectedCommand(
            book.to_command().expect("a command"),
        )),
        why: Some(reason(
            "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
            &[("cause", "ANGZARR_REASON_HANDLER_PANICKED")],
        )),
        source_component: "account".to_string(),
        source_component_kind: ComponentKind::Aggregate as i32,
        ..AngzarrDeadLetter::default()
    };

    let line = dead_letter_line(&letter);
    assert!(
        line.starts_with(DEAD_LETTER_PREFIX),
        "an operator alerts on the prefix: {line}"
    );
    // A key to alert on, never English (decision 14.37).
    assert_eq!(DEAD_LETTER_PREFIX, "DEAD_LETTER");
    // The why is the letter's reason: its code, then its args (decision
    // 14.37).
    assert!(
        line.contains(
            "account: ANGZARR_REASON_UNHANDLED_HANDLER_ERROR cause=ANGZARR_REASON_HANDLER_PANICKED"
        ),
        "{line}"
    );
    assert!(
        line.contains(&crate::toys::command_id(5).to_string()),
        "the command id, as display text: {line}"
    );

    let log = MemoryDeadLetters::new();
    log.write(&line);
    assert_eq!(log.lines(), std::slice::from_ref(&line));
    assert!(log.letters().is_empty(), "a bare line is no letter");

    let log = MemoryDeadLetters::new();
    log.letter(&letter);
    assert_eq!(
        log.letters(),
        std::slice::from_ref(&letter),
        "the letter, whole"
    );
    assert_eq!(log.lines(), std::slice::from_ref(&line), "and its line");

    // A log that keeps lines only writes a letter as its line.
    #[derive(Default)]
    struct Lines(std::sync::Mutex<Vec<String>>);
    impl DeadLetterLog for Lines {
        fn write(&self, line: &str) {
            self.0.lock().unwrap().push(line.to_string());
        }
    }
    let lines = Lines::default();
    lines.letter(&letter);
    assert_eq!(*lines.0.lock().unwrap(), [line]);
}

/// A letter's why, each arm (decision 14.101): a reason by its code and
/// args; a typed refusal by its type, its key (decision 14.124: no
/// reason wraps a refusal); a transport failure by its type.
#[test]
fn a_line_shows_each_arm_of_its_why() {
    let of = |why| {
        dead_letter_line(&AngzarrDeadLetter {
            why: Some(why),
            source_component: "account".to_string(),
            ..AngzarrDeadLetter::default()
        })
    };
    assert_eq!(
        of(reason("toy-down", &[("seat", "3")])),
        "DEAD_LETTER account: toy-down seat=3"
    );
    let refusal = pack(&crate::toys::ToyRefusal {
        code: "toy-account-overdrawn".to_string(),
    });
    assert_eq!(
        of(Why::Refusal(refusal)),
        "DEAD_LETTER account: toy.v1.ToyRefusal"
    );
    let transport = crate::Any {
        type_url: "type.googleapis.com/toy.transport.v1.ClaimLost".to_string(),
        value: Default::default(),
    };
    assert_eq!(
        of(Why::Transport(transport)),
        "DEAD_LETTER account: toy.transport.v1.ClaimLost"
    );
}

/// A fact whose handler panics is never dead-lettered (decision 14.120):
/// the router catches the panic, a handler's bug (cause
/// ANGZARR_REASON_HANDLER_PANICKED; decision 14.37), and the kernel answers
/// its sender with it, keyed, never the panic's English, so the sender
/// retries; nothing is written and no letter is placed.
#[test]
fn a_panicking_ingest_is_answered_to_its_sender_and_never_dead_lettered() {
    let registry = Arc::new(registry());
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();

    let bad = fact(
        cover("account", 1),
        pack(&account::fact::PaymentReceived { cents: -1 }),
        "pi_bad",
    );
    let failure = kernel
        .record::<Account, _>(&store, bad, &at(30))
        .ready()
        .err()
        .expect("its sender is answered");
    let Failure::Kernel(KernelError::Router(coded)) = &failure else {
        panic!("the handler's bug, answered: {failure:?}");
    };
    assert_eq!(coded.key, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    assert_eq!(
        coded.args.get("cause").map(String::as_str),
        Some("ANGZARR_REASON_HANDLER_PANICKED")
    );
    assert!(
        coded.args.values().all(|v| !v.contains("negative")),
        "the panic's text stays out: {coded:?}"
    );
    assert!(streams(&store).is_empty(), "nothing written");
    assert!(log.letters().is_empty(), "a fact is never dead-lettered");
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// A dead letter's value that would not parse back is quoted (decision
/// 14.37's display rule), each of its reason's args: one empty, or
/// holding whitespace, `=`, `"` or `\`, double-quoted with its
/// `"` and `\` escaped; any other value bare.
#[test]
fn a_dead_letters_ambiguous_value_is_quoted() {
    let pairs = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    };
    let letter = AngzarrDeadLetter {
        why: Some(Why::Reason(Diagnostic::with_text_args(
            "toy-store-down",
            pairs(&[
                ("ext_err_txt", "database is locked"),
                ("empty", ""),
                ("path", "C:\\dir"),
                ("said", "say \"hi\""),
                ("seat", "3"),
                ("note", "k=v"),
            ]),
        ))),
        source_component: "account".to_string(),
        ..AngzarrDeadLetter::default()
    };
    assert_eq!(
        dead_letter_line(&letter),
        "DEAD_LETTER account: toy-store-down empty=\"\" ext_err_txt=\"database is locked\" \
         note=\"k=v\" path=\"C:\\\\dir\" said=\"say \\\"hi\\\"\" seat=3"
    );
}

/// A line has no room for structure: a number is its decimal text, a
/// nested cause is its code under the arg's name with each of its args
/// under `<name>.<arg>`, and a cause with no args is its code alone.
#[test]
fn a_dead_letters_typed_args_are_flattened_in_its_line() {
    use crate::v1::diagnostic_arg::Value;
    use crate::v1::DiagnosticArg;
    let letter = AngzarrDeadLetter {
        why: Some(Why::Reason(Diagnostic {
            code: "toy-store-down".to_string(),
            typed_args: vec![
                DiagnosticArg {
                    name: "seat".into(),
                    value: Some(Value::Uint(3)),
                },
                DiagnosticArg::nested(
                    "cause",
                    Diagnostic::with_text_args("toy-io", [("errno".to_string(), "10".to_string())]),
                ),
                DiagnosticArg::nested("bare", Diagnostic::with_text_args("toy-closed", [])),
            ],
        })),
        source_component: "account".to_string(),
        ..AngzarrDeadLetter::default()
    };
    assert_eq!(
        dead_letter_line(&letter),
        "DEAD_LETTER account: toy-store-down bare=toy-closed cause=toy-io cause.errno=10 seat=3"
    );
}

/// A step whose retryable failure outlasted its retries is dead-lettered
/// with its command, its failure's own key and args as its why, with how
/// many retries it had; its line shows the count.
#[test]
fn a_retried_steps_dead_letter_holds_its_command_failure_and_retry_count() {
    use crate::angzarr_router::error::{CodedError, RetryableStatus};
    let book = deposit_book();
    let error = KernelError::Router(CodedError::retryable_bug(
        RetryableStatus::Unavailable,
        "toy-down",
        [("seat".to_string(), "3".to_string())],
    ));
    let letter = super::at_cap(
        angzarr_dead_letter::Payload::RejectedCommand(book.clone()),
        ACCOUNT,
        Cause::Kernel(&error),
        3,
    );
    assert_eq!(
        letter.payload,
        Some(angzarr_dead_letter::Payload::RejectedCommand(book))
    );
    assert_eq!(
        letter.why,
        Some(reason(
            "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
            &[("cause", "toy-down"), ("cause.seat", "3")],
        ))
    );
    assert_eq!(letter.retry_count, 3);
    assert_eq!(letter.source_component, "account");
    let line = dead_letter_line(&letter);
    assert!(
        line.contains(
            "account: ANGZARR_REASON_UNHANDLED_HANDLER_ERROR cause=toy-down cause.seat=3 retry_count=3 command_id="
        ),
        "{line}"
    );
}

/// A command given up at the race re-run cap counts its retries, the runs
/// after the first (decision 14.48).
#[test]
fn a_letter_at_the_race_cap_counts_the_runs_after_the_first() {
    let error = KernelError::RetryCapExhausted {
        stream: Box::new(cover("account", 1)),
        attempts: 3,
        cap: 3,
    };
    let letter = letter_for(Cause::Kernel(&error));
    assert_eq!(letter.retry_count, 2);
    assert_eq!(
        letter.why,
        Some(reason(
            "ANGZARR_REASON_RETRY_CAP_EXHAUSTED",
            &[("attempts", "3"), ("cap", "3"), ("stream", ACCOUNT_1)],
        ))
    );
}

/// The account aggregate, as a letter names it.
const ACCOUNT: Component<'static> = Component {
    name: "account",
    kind: ComponentKind::Aggregate,
};

/// The policy every letter of a policy's names below.
const BOOKKEEPING: Component<'static> = Component {
    name: "bookkeeping",
    kind: ComponentKind::Policy,
};

/// A letter names the component that could not take its payload, and its
/// kind (`source_component`, `source_component_kind`), retried or not: a
/// policy, a projector, or an aggregate of the kind the registry holds it as.
#[test]
fn a_letter_names_its_component_and_its_kind() {
    let error = KernelError::UnregisteredAggregate {
        aggregate: "ledger".to_string(),
    };
    let payload = || angzarr_dead_letter::Payload::RejectedCommand(deposit_book());
    for component in [
        ACCOUNT,
        BOOKKEEPING,
        Component::projector("balances"),
        Component::aggregate(registry().catalog(), "account"),
    ] {
        for letter in [
            super::letter(payload(), component, Cause::Kernel(&error)),
            super::at_cap(payload(), component, Cause::Kernel(&error), 2),
        ] {
            assert_eq!(letter.source_component, component.name);
            assert_eq!(letter.source_component_kind(), component.kind);
        }
    }
    assert_eq!(
        Component::projector("balances").kind,
        ComponentKind::Projector
    );
    assert_eq!(
        Component::aggregate(registry().catalog(), "account").kind,
        ComponentKind::Aggregate
    );
    assert_eq!(
        Component::aggregate(registry().catalog(), "nowhere").kind,
        ComponentKind::Unspecified,
        "not registered here: no kind known"
    );
}

/// A command (5) to account 1, its ids assigned.
fn deposit_book() -> crate::v1::CommandBook {
    check(
        command(
            cover("account", 1),
            pack(&account::cmd::Deposit { cents: 1 }),
        )
        .id(5),
        registry().catalog(),
    )
    .unwrap()
    .identify(&at(30))
    .to_command()
    .expect("a command")
}

/// The letter for `cause`, about the deposit book.
fn letter_for(cause: Cause) -> AngzarrDeadLetter {
    super::letter(
        angzarr_dead_letter::Payload::RejectedCommand(deposit_book()),
        ACCOUNT,
        cause,
    )
}

/// A kernel error the spec has no key for keeps angzarr-embedded's code: a
/// delivery waiting on an event no source has, which the spec does not
/// have (embedded's own bound on a subscription's wait).
#[test]
fn a_kernel_error_with_no_spec_key_keeps_its_own_code() {
    let error = KernelError::PredecessorMissing {
        stream: Box::new(cover("account", 1)),
        sequence: 3,
        missing: 2,
    };
    let letter = letter_for(Cause::Kernel(&error));
    let diagnostic = error.to_wire();
    assert_eq!(diagnostic.code, code!("predecessor-missing"));
    assert_eq!(letter.why, Some(Why::Reason(diagnostic)));
    assert_eq!(letter.retry_count, 0);
}

/// The kernel's spec-keyed errors are keyed as the spec spells them
/// (decisions 14.49, 14.51): an unreachable handler,
/// a store that could not answer and an upcaster sidecar that could not be
/// reached, each with its key's args; never angzarr-ports' or
/// angzarr-embedded's code.
#[test]
fn a_spec_keyed_errors_letter_carries_its_key_and_args() {
    use coded_diagnostic::Report;
    let sqlite = angzarr_store_sqlite::SqlError::Unavailable {
        errno: Some(5),
        detail: String::new(),
    }
    .code();
    for (error, why) in [
        (
            KernelError::HandlerUnavailable {
                stream: Box::new(cover("account", 1)),
                cause: "not-running".to_string(),
            },
            reason(
                "ANGZARR_REASON_HANDLER_UNAVAILABLE",
                &[
                    ("cause", "not-running"),
                    ("aggregate", "account"),
                    ("stream", ACCOUNT_1),
                ],
            ),
        ),
        (
            KernelError::Store(crate::StoreError::transient(angzarr_ports::Cause::new(
                sqlite,
                [("errno", angzarr_ports::Arg::Uint(5))],
            ))),
            reason(
                "ANGZARR_REASON_STORE_UNAVAILABLE",
                &[("cause", sqlite), ("cause.errno", "5")],
            ),
        ),
        (
            KernelError::Upcast {
                stream: Box::new(cover("account", 1)),
                error: crate::UpcastError::Unavailable {
                    cause: Report::new("x-sidecar-down"),
                },
            },
            reason(
                "ANGZARR_REASON_UPCASTER_UNAVAILABLE",
                &[("cause", "x-sidecar-down"), ("aggregate", "account")],
            ),
        ),
    ] {
        let letter = letter_for(Cause::Kernel(&error));
        assert_eq!(letter.why, Some(why), "{error:?}");
    }
}

/// A reaction the kernel built that its check refused is keyed by the
/// coordinator's key where the spec has one, naming the reaction's aggregate
/// and its payload's type; otherwise by angzarr-embedded's code. Wrapped
/// as a kernel error, the same.
#[test]
fn a_malformed_kernel_books_letter_is_keyed_where_the_spec_has_a_key() {
    use crate::Malformed;
    let naming = [
        ("command_type", "toy.account.cmd.v1.Deposit"),
        ("aggregate", "account"),
    ];
    for (malformed, why) in [
        (
            Malformed::NoRoot,
            reason("ANGZARR_REASON_POLICY_COMMAND_NO_ROOT", &naming),
        ),
        (
            Malformed::BadRoot { len: 3 },
            reason("ANGZARR_REASON_POLICY_COMMAND_NO_ROOT", &naming),
        ),
        (
            Malformed::UnknownAggregate {
                aggregate: "account".to_string(),
            },
            reason("ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE", &naming),
        ),
        (
            Malformed::NoProvenance,
            reason(code!("malformed-no-provenance"), &[]),
        ),
    ] {
        let wrapped = KernelError::Malformed(malformed.clone());
        assert_eq!(
            letter_for(Cause::Kernel(&wrapped)).why,
            Some(why),
            "{malformed:?}"
        );
    }
}

/// A malformed command's letter names its payload's type and its
/// aggregate, a produced one's too; events name no command, and leave it
/// empty, unless the answer refused names the output.
#[test]
fn a_malformed_books_letter_names_its_payloads_type() {
    use crate::Malformed;
    let produced = crate::v1::CommandBook {
        cover: Some(cover("ledger", 1)),
        page: Some(crate::v1::CommandPage {
            payload: Some(pack(&crate::toys::ledger::Record {
                source_sequence: 4,
                cents: 1,
            })),
            provenance: Some(crate::v1::command_page::Provenance::Produced(
                crate::v1::Produced {
                    component: "bookkeeping".to_string(),
                    ..crate::v1::Produced::default()
                },
            )),
            ..crate::v1::CommandPage::default()
        }),
    };
    let letter = super::letter(
        angzarr_dead_letter::Payload::RejectedCommand(produced),
        BOOKKEEPING,
        Cause::Kernel(&crate::KernelError::Malformed(Malformed::NoRoot)),
    );
    assert_eq!(
        letter.why,
        Some(reason(
            "ANGZARR_REASON_POLICY_COMMAND_NO_ROOT",
            &[
                ("command_type", "toy.ledger.cmd.v1.Record"),
                ("aggregate", "ledger")
            ]
        ))
    );
    let events = || {
        angzarr_dead_letter::Payload::RejectedEvents(crate::v1::EventBook {
            cover: Some(cover("account", 1)),
            ..crate::v1::EventBook::default()
        })
    };
    let letter = super::letter(
        events(),
        ACCOUNT,
        Cause::Kernel(&crate::KernelError::Malformed(Malformed::NoRoot)),
    );
    assert_eq!(
        letter.why,
        Some(reason(
            "ANGZARR_REASON_POLICY_COMMAND_NO_ROOT",
            &[("command_type", ""), ("aggregate", "")]
        ))
    );
    let answered = super::letter(
        events(),
        BOOKKEEPING,
        Cause::MalformedReaction {
            malformed: &Malformed::NoRoot,
            named: ("ledger", "toy.ledger.cmd.v1.Record"),
        },
    );
    assert_eq!(
        answered.why,
        Some(reason(
            "ANGZARR_REASON_POLICY_COMMAND_NO_ROOT",
            &[
                ("command_type", "toy.ledger.cmd.v1.Record"),
                ("aggregate", "ledger")
            ]
        ))
    );
}

/// A line shows a letter's retry count only where it was retried.
#[test]
fn a_line_shows_no_retry_count_for_a_letter_never_retried() {
    let error = KernelError::UnregisteredAggregate {
        aggregate: "ledger".to_string(),
    };
    let line = dead_letter_line(&letter_for(Cause::Kernel(&error)));
    assert!(!line.contains("retry_count"), "{line}");
}

/// A failing refusal callback's letter (rejected_refusal; decision 14.151)
/// is about its trigger's stream, as dead-letters.md names it, and its line
/// names the refused command's id: an operator finds both the stream that
/// caused the command and the command the callback was handed.
#[test]
fn a_refusal_letters_line_names_the_refused_command_and_its_triggers_stream() {
    let trigger = crate::v1::EventBook {
        cover: Some(cover("ledger", 1)),
        ..crate::v1::EventBook::default()
    };
    let letter = AngzarrDeadLetter {
        payload: Some(angzarr_dead_letter::Payload::RejectedRefusal(Box::new(
            crate::v1::RefusedCommand {
                trigger: Some(trigger),
                command: Some(deposit_book()),
                refusal: Some(pack(&account::cmd::Deposit { cents: 2 })),
                instance: None,
                moved: None,
            },
        ))),
        why: Some(reason("ANGZARR_REASON_NO_REFUSAL_HANDLER", &[])),
        source_component: "bookkeeping".to_string(),
        source_component_kind: ComponentKind::Policy as i32,
        ..AngzarrDeadLetter::default()
    };
    let line = dead_letter_line(&letter);
    assert!(
        line.contains(&format!("command_id={}", crate::toys::command_id(5))),
        "{line}"
    );
    assert!(
        line.contains("stream=ledger/0a000000-0000-0000-0000-000000000001"),
        "{line}"
    );
}

/// An outbox entry that does not decode has no cover of its own (decision
/// 14.160): its line names its origin, the trigger it was written past, so
/// an operator finds the event whose output was lost.
#[test]
fn an_undecodable_entrys_line_names_its_origin() {
    let letter = AngzarrDeadLetter {
        payload: Some(angzarr_dead_letter::Payload::Undecodable(
            crate::v1::UndecodablePayload {
                payload: None,
                origin: Some(crate::v1::EventRef {
                    stream: Some(cover("ledger", 1)),
                    sequence: Some(crate::v1::Sequence::at(4)),
                }),
                component: "bookkeeping".to_string(),
            },
        )),
        why: Some(reason("ANGZARR_REASON_PAYLOAD_UNDECODABLE", &[])),
        source_component: "bookkeeping".to_string(),
        ..AngzarrDeadLetter::default()
    };
    let line = dead_letter_line(&letter);
    assert!(line.contains("sequence=4"), "{line}");
    assert!(
        line.contains("stream=ledger/0a000000-0000-0000-0000-000000000001"),
        "{line}"
    );
}

/// Why: a dead letter is the record a replay is decided from; a store
/// cascade's letter is the cascade's own code and keeps every error, each
/// typed, as its reason's list arm, never a count and indexed text.
#[test]
fn a_store_cascades_letter_lists_each_error_in_its_reason() {
    use crate::v1::diagnostic_arg::Value;
    let error = KernelError::Store(
        crate::StoreError::transient(angzarr_ports::Cause::new("x-down", [])).then(
            crate::StoreError::Lost {
                cause: angzarr_ports::Cause::new("x-rollback", []),
            },
        ),
    );
    let Some(Why::Reason(reason)) = letter_for(Cause::Kernel(&error)).why else {
        panic!("a reason");
    };
    assert_eq!(reason.code, "angzarr-ports-store-cascade");
    let names: Vec<&str> = reason.typed_args.iter().map(|a| a.name.as_str()).collect();
    assert_eq!(names, ["errors"], "{reason:?}");
    let Some(Value::List(list)) = &reason.typed_args[0].value else {
        panic!("the errors are the list arm: {reason:?}");
    };
    assert_eq!(list.items.len(), 2);
    assert!(dead_letter_line(&letter_for(Cause::Kernel(&error)))
        .contains("errors=\"[angzarr-ports-store-unavailable "));
}
