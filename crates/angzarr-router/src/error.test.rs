//! The single error-mapping table, pinned: these wire codes are the
//! adapter-level contracts client-go's engine_test.go checks through its
//! gRPC handler (DATA_LOSS for corrupt persisted events, UNIMPLEMENTED
//! for a request the router hosts no component for, INTERNAL +
//! ANGZARR_REASON_UNHANDLED_HANDLER_ERROR for unclassified failures), asserted here
//! directly on the coded form the FFI boundary will serialize.
//!
//! Decision 14.37: every error is a key and an argument map, never English.
//! The status message IS the key; a wrapped cause is flattened into the
//! args as `cause` and `cause.<arg>`; no constructor takes or carries text.

use super::*;
use angzarr_proto::v1 as pb;

fn arg(name: &str, value: &str) -> (String, String) {
    (name.to_string(), value.to_string())
}

/// A prost DecodeError, as undecodable bytes raise it.
fn decode_error() -> prost::DecodeError {
    <pb::EventBook as prost::Message>::decode(&[0xff, 0xff, 0xff][..]).expect_err("undecodable")
}

fn typed_refusal() -> angzarr_proto::Any {
    angzarr_proto::Any {
        type_url: "/test.wallet.InsufficientFunds".to_string(),
        value: vec![8, 100, 16, 150].into(),
    }
}

/// Every handler- and router-facing constructor, called as decision 14.37
/// shapes them: a key and args, no text. (`HandlerError::Other`'s text is
/// the handler's own, handed in to prove it goes no further.)
fn every_constructor() -> Vec<(&'static str, CodedError)> {
    vec![
        (
            "internal",
            CodedError::keyed(AngzarrReason::NoHandlersRegistered, []),
        ),
        (
            "internal with args",
            CodedError::keyed(
                AngzarrReason::DuplicateComponent,
                [
                    arg(reason_args::REGISTERED, "order"),
                    arg(reason_args::REFUSED, "payment"),
                ],
            ),
        ),
        (
            "unimplemented",
            CodedError::keyed(AngzarrReason::NoComponentOfKind, []),
        ),
        (
            "unknown_type",
            CodedError::unknown_type(AngzarrReason::UnknownCommandType, "/a.Sent"),
        ),
        (
            "undecodable",
            CodedError::undecodable(
                PayloadKind::Fact,
                "/io.angzarr.v1.EventBook",
                "io.angzarr.v1.EventBook",
                &decode_error().to_string(),
            ),
        ),
        (
            "fold_failed",
            CodedError::fold_failed(
                AngzarrReason::FoldFailed,
                FoldAt::Range { first: 1, last: 2 },
                "/a.State",
                None,
            ),
        ),
        ("unhandled", CodedError::unhandled()),
        ("panicked", CodedError::panicked()),
        (
            "bug",
            CodedError::bug("LEDGER_OFFLINE", [arg("ledger", "main")]),
        ),
        (
            "retryable_bug",
            CodedError::retryable_bug(
                RetryableStatus::Unavailable,
                "LEDGER_OFFLINE",
                [arg("ledger", "main")],
            ),
        ),
        (
            "map_handler_error(Refused)",
            map_handler_error(HandlerError::Refused(Refusal::new(typed_refusal()))),
        ),
        (
            "map_handler_error(Other)",
            map_handler_error(HandlerError::Other("connection reset".to_string())),
        ),
    ]
}

// --- decision 14.37: a key and args, never English ------------------------------

#[test]
fn every_constructors_status_message_is_its_code() {
    let wrong: Vec<String> = every_constructor()
        .into_iter()
        .filter(|(_, err)| err.status_message() != err.code || err.code.is_empty())
        .map(|(name, err)| {
            format!(
                "{name}: status message {:?}, code {:?}",
                err.status_message(),
                err.code
            )
        })
        .collect();
    assert!(
        wrong.is_empty(),
        "the gRPC status message IS the reason key (decision 14.37):\n{}",
        wrong.join("\n")
    );
}

/// Every arg the router answers a spec key with is one the key declares
/// on its `(io.angzarr.v1.reason)` option (decision 14.60), a flattened
/// `cause.<arg>` counting as `cause`; a handler's own code (not a spec key)
/// is its own.
#[test]
fn every_spec_keys_args_are_the_ones_it_declares() {
    let mut checked = 0;
    for (name, err) in every_constructor() {
        let Some(declared) = angzarr_proto::reason_key_args(&err.code) else {
            continue;
        };
        checked += 1;
        for arg in err.extras.keys() {
            let base = arg.split_once('.').map_or(arg.as_str(), |(base, _)| base);
            assert!(
                declared.contains(&base),
                "{name}: {} answers {arg}, which it does not declare ({declared:?})",
                err.code
            );
        }
    }
    assert!(
        checked >= 10,
        "only {checked} constructors answer a spec key"
    );
}

/// `value` as a display shows it: bare, or, where it would not parse back
/// (empty, or holding whitespace, `=`, `"` or `\`), double-quoted with
/// its `"` and `\` escaped.
fn shown_value(value: &str) -> String {
    let ambiguous = value.is_empty()
        || value
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '=' | '"' | '\\'));
    if !ambiguous {
        return value.to_string();
    }
    format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
}

// In process too, an error shows as its code then its args, ` name=value`
// each (owner's clarification of 2026-10-29), a value quoted where it
// would not parse back.
#[test]
fn every_error_displays_as_its_code_then_its_args() {
    let wrong: Vec<String> = every_constructor()
        .into_iter()
        .filter_map(|(name, err)| {
            let expected: String = std::iter::once(err.code.clone())
                .chain(
                    err.extras
                        .iter()
                        .map(|(k, v)| format!(" {k}={}", shown_value(v))),
                )
                .collect();
            let shown = err.to_string();
            (shown != expected || shown.is_empty())
                .then(|| format!("{name}: displays {shown:?}, expected {expected:?}"))
        })
        .collect();
    assert!(
        wrong.is_empty(),
        "an error's Display is its code then its args, never English:\n{}",
        wrong.join("\n")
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

// A handler's unclassified error is a bug with no cause: what escaped stays
// in the handler's own log (C-0669).
#[test]
fn an_unclassified_handler_errors_text_never_leaves_the_handler() {
    let err = map_handler_error(HandlerError::Other("connection reset".to_string()));
    assert_eq!(err.grpc, GrpcCode::Internal);
    assert_eq!(err.code, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert!(
        !err.extras.contains_key(reason_args::CAUSE),
        "no cause: {:?}",
        err.extras
    );
    let carried = format!("{err:?}");
    assert!(
        !carried.contains("connection reset"),
        "the escaped error's text crossed: {carried}"
    );
}

// A panic's cause is ANGZARR_REASON_HANDLER_PANICKED; its message stays in the handler's
// log (decision 14.37).
#[test]
fn a_panic_is_unhandled_handler_error_caused_by_handler_panicked() {
    let err = CodedError::panicked();
    assert_eq!(err.grpc, GrpcCode::Internal);
    assert_eq!(err.code, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert_eq!(
        err.extras,
        [arg("cause", "ANGZARR_REASON_HANDLER_PANICKED")].into(),
        "the panic's cause"
    );
}

// Decision 14.124: a typed refusal is the business's answer, never a
// status; its key is its fully-qualified type, which is also its display
// (never English, decision 14.37), and it carries the packed object.
#[test]
fn a_refusal_is_its_packed_object_keyed_by_its_type() {
    let refusal = Refusal::new(typed_refusal());
    assert_eq!(refusal.key(), "test.wallet.InsufficientFunds");
    assert_eq!(refusal.to_string(), "test.wallet.InsufficientFunds");
    assert_eq!(refusal.packed(), &typed_refusal());
    assert_eq!(refusal.clone().into_packed(), typed_refusal());
    let of = Refusal::of(&pb::Cover::default());
    assert_eq!(of.packed().type_url, "/io.angzarr.v1.Cover");
    assert!(matches!(
        HandlerError::from(refusal.clone()),
        HandlerError::Refused(r) if r == refusal
    ));
}

// A refusal's key is read as every incoming type is (architecture.md,
// "Type URLs"): the fully-qualified name after the last `/`, whatever the
// prefix, and the whole URL when it has no `/`.
#[test]
fn a_refusals_key_is_its_type_name_whatever_the_prefix() {
    let keyed = |type_url: &str| {
        Refusal::new(angzarr_proto::Any {
            type_url: type_url.to_string(),
            value: Default::default(),
        })
        .key()
        .to_string()
    };
    for type_url in [
        "/test.wallet.InsufficientFunds",
        "type.googleapis.com/test.wallet.InsufficientFunds",
        "a/b/test.wallet.InsufficientFunds",
        "test.wallet.InsufficientFunds",
    ] {
        assert_eq!(
            keyed(type_url),
            "test.wallet.InsufficientFunds",
            "{type_url}"
        );
    }
    assert_eq!(keyed(""), "");
    assert_eq!(keyed("test.wallet/"), "", "nothing after the last /");
}

// A command's handler alone may refuse: its refusal is its answer through
// call_command, and every other failure the status it maps to.
#[test]
fn a_commands_refusal_is_its_answer_and_its_bugs_are_statuses() {
    let refused = call_command::<()>(|| Err(Refusal::new(typed_refusal()).into()))
        .expect("a refusal is an answer");
    assert_eq!(refused, Err(Refusal::new(typed_refusal())));
    assert_eq!(call_command(|| Ok(3)), Ok(Ok(3)));
    let bug = call_command::<()>(|| Err(HandlerError::Other("boom".to_string())))
        .expect_err("a bug is a status");
    assert_eq!(bug, CodedError::unhandled());
    let panicked = call_command::<()>(|| panic!("boom")).expect_err("a panic is a status");
    assert_eq!(panicked, CodedError::panicked());
}

// Where nothing may refuse (a fact, a policy, a process manager, a
// projector), a refusal is the bug it is: UNHANDLED_HANDLER_ERROR, its
// cause the refusal's key, the object dropped (C-0875).
#[test]
fn a_refusal_where_nothing_may_refuse_is_a_bug_caused_by_its_key() {
    let expected = CodedError::bug("test.wallet.InsufficientFunds", []);
    assert_eq!(
        call_handler::<()>(|| Err(Refusal::new(typed_refusal()).into())),
        Err(expected.clone())
    );
    assert_eq!(
        map_handler_error(HandlerError::Refused(Refusal::new(typed_refusal()))),
        expected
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
    assert_eq!(err.grpc, GrpcCode::DataLoss);
    assert_eq!(err.code, AngzarrReason::PayloadUndecodable.as_str_name());
    assert_eq!(
        err.extras,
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

// Decision 14.37: the fold's own failure is its `cause`, flattened; the
// `fold_message` text entry is gone.
#[test]
fn a_fold_failures_own_failure_is_its_cause_not_text() {
    let cause = pb::Diagnostic::with_text_args("BAD_VARINT", [arg("offset", "3")]);
    let err = CodedError::fold_failed(
        AngzarrReason::FoldFailed,
        FoldAt::Page {
            sequence: 7,
            type_url: "/test.Evt",
        },
        "/test.State",
        Some(&cause),
    );
    let extra = |key: &str| err.extras.get(key).map(String::as_str);
    assert_eq!(extra("cause"), Some("BAD_VARINT"), "{:?}", err.extras);
    assert_eq!(extra("cause.offset"), Some("3"), "{:?}", err.extras);
    assert_eq!(extra("fold_message"), None, "no fold text");
}

/// The keys reasons.proto says are "Raised by the router" (decision
/// 14.104): core's AngzarrReason holds the component host's and the
/// coordinator's too.
const ROUTER_KEYS: [AngzarrReason; 11] = [
    AngzarrReason::UnhandledHandlerError,
    AngzarrReason::HandlerPanicked,
    AngzarrReason::FoldFailed,
    AngzarrReason::FoldFailedEmitted,
    AngzarrReason::PayloadUndecodable,
    AngzarrReason::UnknownCommandType,
    AngzarrReason::NoFactHandler,
    AngzarrReason::NoRefusalHandler,
    AngzarrReason::NoComponentOfKind,
    AngzarrReason::NoHandlersRegistered,
    AngzarrReason::DuplicateComponent,
];

fn router_reasons() -> Vec<AngzarrReason> {
    ROUTER_KEYS.to_vec()
}

/// The answer the router gives with `reason`, from the constructor that
/// answers it, and the key it carries for it: its code, or for
/// ANGZARR_REASON_HANDLER_PANICKED, which travels only as a cause, its
/// `cause`. Exhaustive, so a value added to the enum fails to compile here
/// until the router answers it.
fn answer(reason: AngzarrReason) -> String {
    match reason {
        AngzarrReason::HandlerPanicked => CodedError::panicked().extras[reason_args::CAUSE].clone(),
        _ => answered(reason).code,
    }
}

/// The router's answer with `reason` as its key, from the constructor that
/// answers it (ANGZARR_REASON_HANDLER_PANICKED's is the bug it is the cause
/// of).
fn answered(reason: AngzarrReason) -> CodedError {
    match reason {
        AngzarrReason::UnhandledHandlerError => CodedError::unhandled(),
        AngzarrReason::HandlerPanicked => CodedError::panicked(),
        AngzarrReason::FoldFailed | AngzarrReason::FoldFailedEmitted => CodedError::fold_failed(
            reason,
            FoldAt::Range { first: 1, last: 2 },
            "/a.State",
            None,
        ),
        AngzarrReason::PayloadUndecodable => CodedError::undecodable(
            PayloadKind::Fact,
            "/io.angzarr.v1.EventBook",
            "io.angzarr.v1.EventBook",
            &decode_error().to_string(),
        ),
        AngzarrReason::UnknownCommandType | AngzarrReason::NoFactHandler => {
            CodedError::unknown_type(reason, "/a.Sent")
        }
        AngzarrReason::NoComponentOfKind => CodedError::keyed(reason, []),
        AngzarrReason::NoRefusalHandler
        | AngzarrReason::NoHandlersRegistered
        | AngzarrReason::DuplicateComponent => CodedError::keyed(reason, []),
        other => unreachable!("{other:?} is not raised by the router"),
    }
}

// Decision 14.65: each key travels under the status its (reason) option
// declares, generated into angzarr-proto, never one typed here.
#[test]
fn every_router_key_travels_under_its_declared_status() {
    for reason in ROUTER_KEYS {
        let declared = GrpcCode::of_surface(reason.surface());
        assert!(declared.is_some(), "{reason:?} travels as a status");
        let carrier = match reason {
            // A cause only: it travels as the bug it is the cause of.
            AngzarrReason::HandlerPanicked => AngzarrReason::UnhandledHandlerError,
            _ => reason,
        };
        assert_eq!(
            Some(answered(reason).grpc),
            GrpcCode::of_surface(carrier.surface()),
            "{reason:?}"
        );
    }
}

#[test]
fn a_status_is_its_wire_number_and_readiness_is_none() {
    use angzarr_proto::google::rpc::Code;
    use angzarr_proto::ReasonSurface;
    for (status, code) in [
        (Code::InvalidArgument, GrpcCode::InvalidArgument),
        (Code::FailedPrecondition, GrpcCode::FailedPrecondition),
        (Code::Aborted, GrpcCode::Aborted),
        (Code::Unimplemented, GrpcCode::Unimplemented),
        (Code::Internal, GrpcCode::Internal),
        (Code::Unavailable, GrpcCode::Unavailable),
        (Code::DataLoss, GrpcCode::DataLoss),
    ] {
        assert_eq!(
            GrpcCode::of_surface(Some(ReasonSurface::GrpcStatus(status))),
            Some(code)
        );
    }
    assert_eq!(GrpcCode::of_surface(Some(ReasonSurface::Readiness)), None);
    assert_eq!(GrpcCode::of_surface(None), None);
    assert_eq!(
        GrpcCode::of_surface(Some(ReasonSurface::GrpcStatus(Code::Ok))),
        None,
        "OK is no status the router emits"
    );
    for n in 2..=15 {
        assert_eq!(GrpcCode::from_wire(n).map(|c| c as i32), Some(n));
    }
    for n in [0, 1, 16, 100, -1] {
        assert_eq!(GrpcCode::from_wire(n), None, "{n}");
    }
}

// Decisions 14.42, 14.44 and 14.104: the router answers each of the keys
// raised by the router, under the value's full name, and no other key of
// core's: none the component host or the coordinator answers.
#[test]
fn the_router_answers_exactly_the_router_raised_keys() {
    let reasons = router_reasons();
    for reason in &reasons {
        assert_eq!(answer(*reason), reason.as_str_name(), "{reason:?}");
    }
    let unanswered: Vec<String> = every_constructor()
        .into_iter()
        .flat_map(|(name, err)| {
            let keys = std::iter::once(err.code.clone())
                .chain(err.extras.get(reason_args::CAUSE).cloned());
            keys.map(move |key| (name, key)).collect::<Vec<_>>()
        })
        .filter(|(_, key)| key.starts_with("ANGZARR_REASON_"))
        .filter(|(_, key)| {
            AngzarrReason::from_str_name(key).is_none_or(|r| !ROUTER_KEYS.contains(&r))
        })
        .map(|(name, key)| format!("{name}: {key}"))
        .collect();
    assert!(
        unanswered.is_empty(),
        "router keys outside the router-raised keys: {unanswered:?}"
    );
}

#[test]
fn every_router_reason_is_a_prefixed_screaming_snake_key_listed_once() {
    let mut seen = std::collections::BTreeSet::new();
    for reason in router_reasons() {
        let code = reason.as_str_name();
        assert!(
            code.strip_prefix("ANGZARR_REASON_")
                .is_some_and(|rest| !rest.is_empty())
                && code
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_'),
            "{code:?} is no ANGZARR_REASON_ SCREAMING_SNAKE key"
        );
        assert_eq!(AngzarrReason::from_str_name(code), Some(reason), "{code}");
        assert!(seen.insert(code), "{code} listed twice");
    }
}

// --- the mapping table ------------------------------------------------------------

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
    assert_eq!(err.grpc, GrpcCode::Internal);
    assert_eq!(err.code, "ANGZARR_REASON_FOLD_FAILED");
    let extra = |key: &str| err.extras.get(key).map(String::as_str);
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
    assert_eq!(err.grpc, GrpcCode::Internal);
    assert_eq!(err.code, "ANGZARR_REASON_FOLD_FAILED_EMITTED");
    let extra = |key: &str| err.extras.get(key).map(String::as_str);
    assert_eq!(extra(reason_args::FIRST_SEQUENCE), Some("3"));
    assert_eq!(extra(reason_args::LAST_SEQUENCE), Some("5"));
    assert_eq!(extra(reason_args::SEQUENCE), None);
    assert_eq!(extra(reason_args::STATE_TYPE_URL), Some(""));
}

// A request the router hosts no component for: a misroute or a stale
// deployment, not a malformed payload (C-0670).
#[test]
fn no_component_for_the_request_is_unimplemented() {
    let err = CodedError::keyed(AngzarrReason::NoComponentOfKind, []);
    assert_eq!(
        err.grpc,
        GrpcCode::Unimplemented,
        "misrouted request / stale deployment, not a malformed payload"
    );
    assert_eq!(err.code, "ANGZARR_REASON_NO_COMPONENT_OF_KIND");
}

// The router's own errors on malformed input are bugs (owner ruling on
// decision 14.37, 2026-10-29): INTERNAL, never a policy's OnRefused.
#[test]
fn the_routers_own_malformed_input_is_a_bug() {
    crate::test_support::assert_bug(&CodedError::keyed(AngzarrReason::NoRefusalHandler, []));
    crate::test_support::assert_bug(&CodedError::unknown_type(
        AngzarrReason::UnknownCommandType,
        "/a.B",
    ));
}

#[test]
fn coded_handler_error_passes_through_unchanged() {
    let original = CodedError::undecodable(
        PayloadKind::Fact,
        "/io.angzarr.v1.EventBook",
        "io.angzarr.v1.EventBook",
        &decode_error().to_string(),
    );
    let mapped = map_handler_error(HandlerError::Coded(original.clone()));
    assert_eq!(mapped, original);
}

// Decision 14.37: a handler's bug goes out as ANGZARR_REASON_UNHANDLED_HANDLER_ERROR
// (INTERNAL), the handler's own code and args its cause, flattened as
// `cause=<code>` and `cause.<arg>=<value>`.
#[test]
fn a_bug_is_unhandled_handler_error_with_the_handlers_code_as_its_cause() {
    let err = CodedError::bug("LEDGER_INVARIANT_BROKEN", [arg("balance", "-1")]);
    assert_eq!(err.grpc, GrpcCode::Internal);
    assert_eq!(err.code, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert_eq!(
        err.extras,
        [
            arg("cause", "LEDGER_INVARIANT_BROKEN"),
            arg("cause.balance", "-1"),
        ]
        .into()
    );
    assert_eq!(reason_args::CAUSE, "cause");
}

// --- the statuses a handler picks (owner ruling, 2026-10-29) ---------------------

// The statuses a handler may pick for a retryable bug, and their wire codes.
const RETRYABLE_STATUSES: [(RetryableStatus, GrpcCode); 3] = [
    (RetryableStatus::Unavailable, GrpcCode::Unavailable),
    (
        RetryableStatus::DeadlineExceeded,
        GrpcCode::DeadlineExceeded,
    ),
    (
        RetryableStatus::ResourceExhausted,
        GrpcCode::ResourceExhausted,
    ),
];

// The wire numbers are google.rpc.Code's.
#[test]
fn deadline_exceeded_and_resource_exhausted_carry_their_wire_numbers() {
    assert_eq!(GrpcCode::DeadlineExceeded as i32, 4);
    assert_eq!(GrpcCode::ResourceExhausted as i32, 8);
}

#[test]
fn a_bug_stays_internal_with_its_cause() {
    let err = CodedError::bug("LEDGER_OFFLINE", [arg("ledger", "main")]);
    assert_eq!(err.grpc, GrpcCode::Internal);
    assert_eq!(err.code, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert_eq!(
        err.extras,
        [arg("cause", "LEDGER_OFFLINE"), arg("cause.ledger", "main")].into()
    );
}

// Decision 14.37 (owner's rulings, 2026-10-29, latest): a bug the handler
// marks retryable (its ledger service is down) goes out under the status
// the handler PICKS, under ANGZARR_REASON_UNHANDLED_HANDLER_ERROR with its own code and
// args as the cause. Never OnRefused.
#[test]
fn a_retryable_bug_goes_out_under_the_status_the_handler_picks() {
    for (status, grpc) in RETRYABLE_STATUSES {
        let err = CodedError::retryable_bug(status, "LEDGER_OFFLINE", [arg("ledger", "main")]);
        assert_eq!(err.grpc, grpc, "{status:?}: the status the handler picked");
        assert_eq!(
            err.code,
            AngzarrReason::UnhandledHandlerError.as_str_name(),
            "{status:?}"
        );
        assert_eq!(
            err.status_message(),
            AngzarrReason::UnhandledHandlerError.as_str_name()
        );
        assert_eq!(
            err.extras,
            [arg("cause", "LEDGER_OFFLINE"), arg("cause.ledger", "main")].into(),
            "{status:?}"
        );
    }
}

// A handler's retryable bug crosses the handler boundary unchanged: the
// router neither reclasses it nor folds it into a fatal bug.
#[test]
fn a_handlers_retryable_bug_keeps_its_status_through_the_boundary() {
    let err = call_handler::<()>(|| {
        Err(CodedError::retryable_bug(
            RetryableStatus::ResourceExhausted,
            "LEDGER_OFFLINE",
            [arg("ledger", "main")],
        )
        .into())
    })
    .expect_err("the handler failed");
    assert_eq!(err.grpc, GrpcCode::ResourceExhausted);
    assert_eq!(err.code, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert_eq!(
        err.extras.get("cause").map(String::as_str),
        Some("LEDGER_OFFLINE")
    );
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

// --- Bug: a fact's one failure, a classified bug and never a refusal ----------------

#[test]
fn an_unclassified_bug_lowers_to_other_and_a_classified_one_to_its_bug_error() {
    assert!(matches!(
        HandlerError::from(Bug::new("log text")),
        HandlerError::Other(text) if text == "log text"
    ));
    let coded = Bug::coded("LEDGER_OFFLINE", [arg("ledger", "main")]);
    assert!(matches!(
        HandlerError::from(coded),
        HandlerError::Coded(e) if e == CodedError::bug("LEDGER_OFFLINE", [arg("ledger", "main")])
    ));
    let retry = Bug::retryable(RetryableStatus::Unavailable, "LEDGER_OFFLINE", []);
    assert!(matches!(
        HandlerError::from(retry),
        HandlerError::Coded(e) if e == CodedError::retryable_bug(RetryableStatus::Unavailable, "LEDGER_OFFLINE", [])
    ));
}

#[test]
fn a_bug_shows_its_text_or_its_code() {
    assert_eq!(Bug::new("log text").to_string(), "log text");
    assert_eq!(
        Bug::coded("LEDGER_OFFLINE", [arg("ledger", "main")]).to_string(),
        CodedError::bug("LEDGER_OFFLINE", [arg("ledger", "main")]).to_string()
    );
}

#[test]
fn from_error_makes_a_bug_of_any_error_and_a_refusal_needs_that_deliberate_call() {
    let plain = Bug::from_error(decode_error());
    assert!(matches!(HandlerError::from(plain), HandlerError::Other(t) if !t.is_empty()));
    // A router key that is already a bug keeps its code and status.
    let undecodable = CodedError::undecodable(
        PayloadKind::Fact,
        "/io.angzarr.v1.EventBook",
        "io.angzarr.v1.EventBook",
        &decode_error().to_string(),
    );
    assert_eq!(
        HandlerError::from(Bug::from_error(undecodable.clone())).into_coded(),
        undecodable
    );
    // C-0875: a refusal becomes the bug it is, its cause the refusal's
    // key, its fully-qualified type; the object is dropped.
    let bug = HandlerError::from(Bug::from_error(Refusal::new(typed_refusal()))).into_coded();
    assert_eq!(bug.grpc, GrpcCode::Internal);
    assert_eq!(bug.code, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert_eq!(
        bug.extras,
        [arg("cause", "test.wallet.InsufficientFunds")].into()
    );
}

#[test]
fn the_bug_extension_converts_a_results_error_deliberately() {
    let ok: Result<u8, CodedError> = Ok(3);
    assert_eq!(ok.bug().expect("ok"), 3);
    let refused: Result<(), Refusal> = Err(Refusal::new(typed_refusal()));
    let bug = refused.bug().expect_err("a bug");
    assert_eq!(
        HandlerError::from(bug).into_coded(),
        CodedError::bug("test.wallet.InsufficientFunds", [])
    );
}

impl HandlerError {
    /// The coded error a test expects.
    fn into_coded(self) -> CodedError {
        match self {
            HandlerError::Coded(e) => e,
            HandlerError::Other(t) => panic!("not coded: {t}"),
            HandlerError::Refused(r) => panic!("not coded: {r}"),
        }
    }
}

/// Decision 14.163: only the runtime answers INVALID_ARGUMENT and ABORTED.
/// A handler's own (its key, not one of the router's `AngzarrReason`
/// keys, for INVALID_ARGUMENT; any key for ABORTED) is its bug: INTERNAL
/// ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, its key the cause, its args
/// `cause.<arg>`, and `cause.status` the status it answered (C-1169).
/// Guards a handler's decision blaming its caller (INVALID_ARGUMENT), or
/// telling it to re-read and decide again (ABORTED).
#[test]
fn a_handlers_own_invalid_argument_or_aborted_is_its_bug() {
    for (grpc, status) in [
        (GrpcCode::InvalidArgument, "INVALID_ARGUMENT"),
        (GrpcCode::Aborted, "ABORTED"),
    ] {
        let own = CodedError {
            code: "ITEM_REJECTED".to_string(),
            extras: BTreeMap::from([arg("item", "apple")]),
            errors: Vec::new(),
            grpc,
        };
        let mapped = map_handler_error(HandlerError::Coded(own));
        assert_eq!(mapped.grpc, GrpcCode::Internal, "{status}");
        assert_eq!(
            mapped.code,
            AngzarrReason::UnhandledHandlerError.as_str_name()
        );
        assert_eq!(
            mapped.extras,
            BTreeMap::from([
                arg("cause", "ITEM_REJECTED"),
                arg("cause.item", "apple"),
                arg("cause.status", status),
            ]),
            "{status}"
        );
    }
}

/// The router's own INVALID_ARGUMENT, under one of its `AngzarrReason`
/// keys, is its answer and passes as it is, as does every other status a
/// handler answers. Guards the remap reaching the router's own keys.
#[test]
fn the_routers_own_invalid_argument_and_other_statuses_pass_as_answered() {
    let routers = CodedError {
        code: AngzarrReason::NotItsStream.as_str_name().to_string(),
        extras: BTreeMap::new(),
        errors: Vec::new(),
        grpc: GrpcCode::InvalidArgument,
    };
    assert_eq!(
        map_handler_error(HandlerError::Coded(routers.clone())),
        routers
    );
    let retryable = CodedError::retryable_bug(RetryableStatus::Unavailable, "DOWN", []);
    assert_eq!(
        map_handler_error(HandlerError::Coded(retryable.clone())),
        retryable
    );
}

/// A cascade: a write that failed, then its rollback that failed too.
fn cascade() -> CodedError {
    CodedError::keyed(
        AngzarrReason::StoreUnavailable,
        [arg("cause", "store-conflict")],
    )
    .with_errors([
        CodedError::coded("store-conflict", [arg("expected", "1")], GrpcCode::Aborted),
        CodedError::coded(
            "store-unavailable",
            [arg("class", "transient")],
            GrpcCode::Unavailable,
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
    let Some(pb::diagnostic_arg::Value::List(list)) = &wire.typed_args[1].value else {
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
    let back = CodedError::from_diagnostic(GrpcCode::Unavailable, &sent.diagnostic());
    assert_eq!(back.code, sent.code);
    assert_eq!(back.extras, sent.extras);
    let listed: Vec<(&str, &BTreeMap<String, String>)> = back
        .errors
        .iter()
        .map(|e| (e.code.as_str(), &e.extras))
        .collect();
    assert_eq!(
        listed,
        [
            ("store-conflict", &[arg("expected", "1")].into()),
            ("store-unavailable", &[arg("class", "transient")].into()),
        ]
    );
    assert!(back.extras.keys().all(|name| !name.starts_with("errors")));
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

/// Why: a handler's own ABORTED becomes its bug; the errors it listed are
/// still the bug's, not dropped on the way.
#[test]
fn a_handlers_own_status_taken_as_its_bug_keeps_its_listed_errors() {
    let own = CodedError::coded("toy-moved", [], GrpcCode::Aborted)
        .with_errors([CodedError::coded("first", [], GrpcCode::Aborted)]);
    let bug = own_status(own);
    assert_eq!(bug.code, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert_eq!(bug.errors.len(), 1, "{bug:?}");
}
