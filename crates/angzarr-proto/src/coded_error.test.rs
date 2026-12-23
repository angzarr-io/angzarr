use super::*;

fn arg(name: &str, value: &str) -> (String, String) {
    (name.to_string(), value.to_string())
}

/// A prost DecodeError, as undecodable bytes raise it.
fn decode_error() -> prost::DecodeError {
    <crate::v1::EventBook as prost::Message>::decode(&[0xff, 0xff, 0xff][..])
        .expect_err("undecodable")
}

/// A spec key goes out under the status its `(reason)` option declares
/// (decision 14.65), for EVERY key: the oracle is the generated surface.
#[test]
fn a_spec_key_takes_the_status_its_option_declares() {
    let mut seen = 0;
    for number in 0..200 {
        let Ok(reason) = AngzarrReason::try_from(number) else {
            continue;
        };
        seen += 1;
        let coded = CodedError::spec(reason, [arg("k", "v")]);
        assert_eq!(coded.key, reason.as_str_name());
        assert_eq!(coded.args.get("k").map(String::as_str), Some("v"));
        let expected = match reason.surface() {
            Some(ReasonSurface::GrpcStatus(status)) => status,
            Some(ReasonSurface::Readiness) | None => Code::Internal,
        };
        assert_eq!(coded.code, expected, "{}", reason.as_str_name());
    }
    assert!(seen > 40, "every key of the enum is walked: {seen}");
}

/// Independent of the generated surface: a few keys, each under the status
/// reasons.proto's comment gives it.
#[test]
fn spec_keys_spot_checked_against_the_spec() {
    let status = |reason| CodedError::spec(reason, []).code;
    assert_eq!(
        status(AngzarrReason::UpcasterUnavailable),
        Code::Unavailable
    );
    assert_eq!(status(AngzarrReason::StoreUnavailable), Code::Unavailable);
    assert_eq!(
        status(AngzarrReason::EditionNotForked),
        Code::FailedPrecondition
    );
    assert_eq!(status(AngzarrReason::PayloadUndecodable), Code::DataLoss);
    assert_eq!(
        status(AngzarrReason::NoComponentOfKind),
        Code::Unimplemented
    );
    assert_eq!(
        status(AngzarrReason::SyncNoProjectors),
        Code::InvalidArgument
    );
    // A readiness key never travels as a status: INTERNAL, the bug of
    // answering it.
    assert_eq!(status(AngzarrReason::MissingRulesVersion), Code::Internal);
    // The zero value is never answered either.
    assert_eq!(status(AngzarrReason::Unspecified), Code::Internal);
}

/// Any enum of keys whose `(reason)` option declares its surface (core's
/// AngzarrReason, the distributed transport's DistributedReason) goes out
/// as `CodedError::spec` sends a core key: one mapping, so the transports never
/// disagree on a key's status.
#[test]
fn a_surfaced_key_takes_the_status_its_surface_names() {
    let surfaced = |surface| CodedError::surfaced("K", surface, [arg("k", "v")]);
    let exhausted = surfaced(Some(ReasonSurface::GrpcStatus(Code::ResourceExhausted)));
    assert_eq!(exhausted.code, Code::ResourceExhausted);
    assert_eq!(exhausted.key, "K");
    assert_eq!(exhausted.args.get("k").map(String::as_str), Some("v"));
    let readiness = surfaced(Some(ReasonSurface::Readiness));
    assert_eq!(
        readiness.code,
        Code::Internal,
        "a readiness key is no status"
    );
    assert_eq!(
        surfaced(None).code,
        Code::Internal,
        "UNSPECIFIED is never answered"
    );
}

#[test]
fn a_bug_displays_its_cause_flattened() {
    let err = CodedError::bug("LEDGER_OFFLINE", [arg("ledger", "main")]);
    assert_eq!(
        err.to_string(),
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR cause=LEDGER_OFFLINE cause.ledger=main"
    );
}

// Decision 14.160: a payload that does not decode is one key, DATA_LOSS for
// every kind (the bytes are not what their type says, so no resend mends
// them), naming where it sat, its type URL, the type it was decoded as,
// and prost's own text as ext_err_txt.
#[test]
fn undecodable_bytes_name_the_kind_type_and_decoders_text() {
    let err = CodedError::undecodable(
        PayloadKind::Fact,
        "/io.angzarr.v1.EventBook",
        "io.angzarr.v1.EventBook",
        &decode_error().to_string(),
    );
    assert_eq!(err.code, Code::DataLoss);
    assert_eq!(err.key, AngzarrReason::PayloadUndecodable.as_str_name());
    assert_eq!(
        err.args,
        [
            arg("kind", "fact"),
            arg("type_url", "/io.angzarr.v1.EventBook"),
            arg("message_type", "io.angzarr.v1.EventBook"),
            arg("ext_err_txt", &decode_error().to_string()),
        ]
        .into()
    );
}

// The `kind` arg names where the payload sat, never the key (decision
// 14.160): each kind its own spelling.
#[test]
fn each_payload_kind_has_its_arg_value() {
    let kinds = [
        (PayloadKind::Event, "event"),
        (PayloadKind::Snapshot, "snapshot"),
        (PayloadKind::Command, "command"),
        (PayloadKind::Fact, "fact"),
    ];
    for (kind, value) in kinds {
        assert_eq!(kind.as_str(), value);
    }
}

// Decision 14.37: the fold's own failure is its `cause`, flattened.
#[test]
fn a_fold_failures_own_failure_is_its_cause_not_text() {
    let cause = crate::v1::Diagnostic::with_text_args("BAD_VARINT", [arg("offset", "3")]);
    let err = CodedError::fold_failed(
        AngzarrReason::FoldFailed,
        FoldAt::Page {
            sequence: 7,
            type_url: "/test.Evt",
        },
        "/test.State",
        Some(&cause),
    );
    let extra = |key: &str| err.args.get(key).map(String::as_str);
    assert_eq!(extra("cause"), Some("BAD_VARINT"), "{:?}", err.args);
    assert_eq!(extra("cause.offset"), Some("3"), "{:?}", err.args);
}

// Owner ruling 2026-10-19: a fold failing on an accepted event is a
// handler bug, named by the event and the state it folded into; decision
// 14.37 gives it its own key.
#[test]
fn fold_failed_is_internal_naming_the_event_and_state() {
    let err = CodedError::fold_failed(
        AngzarrReason::FoldFailed,
        FoldAt::Page {
            sequence: 7,
            type_url: "/test.Evt",
        },
        "/test.State",
        None,
    );
    assert_eq!(err.code, Code::Internal);
    assert_eq!(err.key, "ANGZARR_REASON_FOLD_FAILED");
    let extra = |key: &str| err.args.get(key).map(String::as_str);
    assert_eq!(extra(reason_args::SEQUENCE), Some("7"));
    assert_eq!(extra(reason_args::TYPE_URL), Some("/test.Evt"));
    assert_eq!(extra(reason_args::STATE_TYPE_URL), Some("/test.State"));
    assert_eq!(extra(reason_args::FIRST_SEQUENCE), None);
    assert_eq!(extra(reason_args::CAUSE), None, "no cause, no key");
}

#[test]
fn an_unlocated_fold_failure_names_the_batchs_range() {
    let err = CodedError::fold_failed(
        AngzarrReason::FoldFailedEmitted,
        FoldAt::Range { first: 3, last: 5 },
        "",
        None,
    );
    assert_eq!(err.code, Code::Internal);
    assert_eq!(err.key, "ANGZARR_REASON_FOLD_FAILED_EMITTED");
    let extra = |key: &str| err.args.get(key).map(String::as_str);
    assert_eq!(extra(reason_args::FIRST_SEQUENCE), Some("3"));
    assert_eq!(extra(reason_args::LAST_SEQUENCE), Some("5"));
    assert_eq!(extra(reason_args::SEQUENCE), None);
    assert_eq!(extra(reason_args::STATE_TYPE_URL), Some(""));
}

// Decision 14.37: a handler's bug goes out as ANGZARR_REASON_UNHANDLED_HANDLER_ERROR
// (INTERNAL), the handler's own code and args its cause, flattened as
// `cause=<code>` and `cause.<arg>=<value>`.
#[test]
fn a_bug_is_unhandled_handler_error_with_the_handlers_code_as_its_cause() {
    let err = CodedError::bug("LEDGER_INVARIANT_BROKEN", [arg("balance", "-1")]);
    assert_eq!(err.code, Code::Internal);
    assert_eq!(err.key, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert_eq!(
        err.args,
        [
            arg("cause", "LEDGER_INVARIANT_BROKEN"),
            arg("cause.balance", "-1"),
        ]
        .into()
    );
    assert_eq!(reason_args::CAUSE, "cause");
}

// The statuses a handler may pick for a retryable bug, and their wire codes.
const RETRYABLE_STATUSES: [(RetryableStatus, Code); 3] = [
    (RetryableStatus::Unavailable, Code::Unavailable),
    (RetryableStatus::DeadlineExceeded, Code::DeadlineExceeded),
    (RetryableStatus::ResourceExhausted, Code::ResourceExhausted),
];

// Decision 14.37 (owner's rulings, 2026-10-29, latest): a bug the handler
// marks retryable (its ledger service is down) goes out under the status
// the handler PICKS, under ANGZARR_REASON_UNHANDLED_HANDLER_ERROR with its own code and
// args as the cause. Never OnRefused.
#[test]
fn a_retryable_bug_goes_out_under_the_status_the_handler_picks() {
    for (status, grpc) in RETRYABLE_STATUSES {
        let err = CodedError::retryable_bug(status, "LEDGER_OFFLINE", [arg("ledger", "main")]);
        assert_eq!(err.code, grpc, "{status:?}: the status the handler picked");
        assert_eq!(
            err.key,
            AngzarrReason::UnhandledHandlerError.as_str_name(),
            "{status:?}"
        );
        assert_eq!(
            err.args,
            [arg("cause", "LEDGER_OFFLINE"), arg("cause.ledger", "main")].into(),
            "{status:?}"
        );
    }
}

// A value that would not parse back is quoted (decision 14.37's display
// rule, owner ruling 2026-10-29): one empty, or holding whitespace, `=`,
// `"` or `\`, is written double-quoted, its `"` and `\` escaped with a
// backslash; any other value stays bare.
#[test]
fn a_value_that_would_not_parse_back_is_quoted() {
    let err = CodedError::bug(
        "STORE_DOWN",
        [
            arg("ext_err_txt", "database is locked"),
            arg("empty", ""),
            arg("pair", "k=v"),
            arg("said", "say \"hi\""),
            arg("path", "C:\\dir"),
            arg("tab", "a\tb"),
            arg("bare", "account/7-x_y.z"),
        ],
    );
    assert_eq!(
        err.to_string(),
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR cause=STORE_DOWN cause.bare=account/7-x_y.z \
         cause.empty=\"\" cause.ext_err_txt=\"database is locked\" cause.pair=\"k=v\" \
         cause.path=\"C:\\\\dir\" cause.said=\"say \\\"hi\\\"\" cause.tab=\"a\tb\""
    );
}

/// A cascade: a write that failed, then its rollback that failed too.
fn cascade() -> CodedError {
    CodedError::spec(
        AngzarrReason::StoreUnavailable,
        [arg("cause", "store-conflict")],
    )
    .with_errors([
        CodedError::new(Code::Aborted, "store-conflict", [arg("expected", "1")]),
        CodedError::new(
            Code::Unavailable,
            "store-unavailable",
            [arg("class", "transient")],
        ),
    ])
}

/// Why: a failure whose rollback failed too is every error, and a reader
/// (a dead letter, a remote caller) needs each one's key and args as
/// typed as the first's, never an `errors=[N]` count and indexed text it
/// would have to put back together.
#[test]
fn an_errors_list_travels_as_its_diagnostics_list_arm_never_as_text() {
    let wire = cascade().diagnostic();
    let names: Vec<&str> = wire.typed_args.iter().map(|a| a.name.as_str()).collect();
    assert_eq!(names, ["cause", "errors"], "no count or indexed arg");
    let Some(crate::v1::diagnostic_arg::Value::List(list)) = &wire.typed_args[1].value else {
        panic!("the errors are the list arm: {wire:?}");
    };
    let codes: Vec<&str> = list.items.iter().map(|d| d.code.as_str()).collect();
    assert_eq!(codes, ["store-conflict", "store-unavailable"]);
    assert_eq!(
        list.items[0].flat_args(),
        [arg("expected", "1")],
        "each error keeps its own args"
    );
}

/// Why: an error read back from the wire (a child's status, a stored
/// reason) keeps the errors it lists as errors, not as text, and loses
/// nothing written: its args and every listed error's.
#[test]
fn an_error_read_from_its_diagnostic_keeps_its_listed_errors_typed() {
    let sent = cascade();
    let back = CodedError::from_diagnostic(Code::Unavailable, &sent.diagnostic());
    assert_eq!(back.key, sent.key);
    assert_eq!(back.args, sent.args);
    let listed: Vec<(&str, &BTreeMap<String, String>)> = back
        .errors
        .iter()
        .map(|e| (e.key.as_str(), &e.args))
        .collect();
    assert_eq!(
        listed,
        [
            ("store-conflict", &[arg("expected", "1")].into()),
            ("store-unavailable", &[arg("class", "transient")].into()),
        ]
    );
    assert!(back.args.keys().all(|name| !name.starts_with("errors")));
}

/// Why: a log line shows every error of a cascade as itself, in order,
/// in brackets: never a count and indexes.
#[test]
fn an_errors_list_displays_as_its_errors_in_brackets() {
    assert_eq!(
        cascade().to_string(),
        "ANGZARR_REASON_STORE_UNAVAILABLE cause=store-conflict \
         errors=[store-conflict expected=1, store-unavailable class=transient]"
    );
}

/// Why: one error says "this service has no such call", and what reads it
/// decides on the call it names alone: a service that passes on what
/// another answered it is not without its own call.
#[test]
fn a_missing_call_is_told_by_its_name() {
    let missing = CodedError::missing("some.v1.Service/Asked");
    assert_eq!(missing.code, Code::Unimplemented);
    assert!(missing.is_missing("some.v1.Service/Asked"));
    assert!(!missing.is_missing("some.v1.Service/Other"));
    let coded = CodedError::new(
        Code::Unimplemented,
        "toy-later",
        [arg("cause.call", "some.v1.Service/Asked")],
    );
    assert_eq!(coded.missing_call(), None, "an answer of the service's own");

    let required = missing.clone().of_required("some.v1.Service/Asked");
    assert_eq!(required.code, Code::Internal, "no retry writes the call");
    assert_eq!(
        (&required.key, &required.args),
        (&missing.key, &missing.args)
    );
    let other = missing.clone().of_required("some.v1.Service/Other");
    assert_eq!(other, missing);
}

/// Why: a client in this process and one over gRPC give a caller the same
/// class: a rejected credential is a fatal bug, a cancelled call a
/// retryable one, any other status its own.
#[test]
fn a_received_error_keeps_its_status_but_for_two() {
    let received = |code| CodedError::new(code, "toy", []).received().code;
    assert_eq!(received(Code::Unauthenticated), Code::Internal);
    assert_eq!(received(Code::Cancelled), Code::Unavailable);
    for code in [
        Code::Unavailable,
        Code::Internal,
        Code::NotFound,
        Code::Aborted,
    ] {
        assert_eq!(received(code), code);
    }
}
