//! The kernel's errors on the wire and in a log.

/// An unreachable handler on the wire, under decision 14.49's key,
/// UNAVAILABLE (a retryable bug) with its aggregate and cause. A stored
/// stream of an aggregate the application did not register is a
/// misconfiguration, under decision 14.157's key, INTERNAL, naming the
/// aggregate. A delivery waiting on an event no source has is embedded's
/// own error, which the spec has no key for: it keeps its own code and has
/// no coordinator's answer.
#[test]
fn an_own_error_keeps_its_own_code_and_an_unreachable_handler_is_coded_under_its_key() {
    use coded_diagnostic::{code, Diagnostic};
    use std::collections::BTreeMap;

    use angzarr_router::error::Code;

    use super::KernelError;
    use angzarr_proto::v1::AngzarrReason;
    let stream = || angzarr_proto::v1::Cover {
        aggregate: "shelf".to_string(),
        ..Default::default()
    };
    let coded = |error: KernelError| {
        error
            .as_coded()
            .map(|c| (c.key, c.args, c.code))
            .expect("one of the coordinator's answers")
    };
    let extras = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    };
    let unregistered = KernelError::UnregisteredAggregate {
        aggregate: "ledger".to_string(),
    };
    assert_eq!(
        unregistered.to_string(),
        "ANGZARR_REASON_AGGREGATE_NOT_REGISTERED aggregate=ledger"
    );
    assert_eq!(
        coded(unregistered),
        (
            AngzarrReason::AggregateNotRegistered
                .as_str_name()
                .to_string(),
            extras(&[("aggregate", "ledger")]),
            Code::Internal
        )
    );
    let deep = KernelError::Unreadable {
        stream: Box::new(stream()),
        sequence: 3,
        reason: coded_diagnostic::Report::new("toy-unread".to_string()),
    };
    assert_eq!(deep.code(), code!("unreadable"));
    assert!(deep.as_coded().is_none(), "no spec key: no wire answer");
    assert_eq!(
        coded(KernelError::HandlerUnavailable {
            stream: Box::new(stream()),
            cause: "timeout".to_string(),
            ext_err_txt: None,
        }),
        (
            AngzarrReason::HandlerUnavailable.as_str_name().to_string(),
            extras(&[
                ("stream", "shelf/"),
                ("name", "shelf"),
                ("aggregate", "shelf"),
                ("cause", "timeout")
            ]),
            Code::Unavailable
        )
    );
}

/// The retryable failures of the store and the upcaster sidecar on the
/// wire, under decision 14.51's keys, each UNAVAILABLE (a retryable bug):
/// a store that could not answer, its failure the `cause`; a sidecar that
/// could not be reached, its aggregate and cause. A race the store lost that
/// reaches a caller is the store's conflict, ABORTED, as the edge answers
/// it (a race the kernel runs again is given up at the race re-run cap as
/// ANGZARR_REASON_RETRY_CAP_EXHAUSTED; decision 14.84), and a store's bug is
/// its own code, INTERNAL.
#[test]
fn the_retryable_store_and_sidecar_failures_are_coded_under_their_keys() {
    use std::collections::BTreeMap;

    use angzarr_router::error::Code;
    use coded_diagnostic::Report;

    use super::{KernelError, UpcastError};
    use angzarr_proto::v1::AngzarrReason;
    let stream = || angzarr_proto::v1::Cover {
        aggregate: "shelf".to_string(),
        ..Default::default()
    };
    let coded = |error: KernelError| {
        error
            .as_coded()
            .map(|c| (c.key, c.args, c.code))
            .expect("one of the coordinator's answers")
    };
    let extras = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    };
    let status = |error| {
        let (key, _, code) = coded(KernelError::Store(error));
        (key, code)
    };
    assert_eq!(
        status(angzarr_ports::StoreError::conflict(stream(), 3, 4)),
        ("angzarr-ports-store-conflict".to_string(), Code::Aborted)
    );
    assert_eq!(
        coded(KernelError::Store(angzarr_ports::StoreError::transient(
            angzarr_ports::Cause::new(
                "x-down",
                [(
                    "ext_err_txt",
                    angzarr_ports::Arg::Str("database is locked".to_string())
                )]
            )
        ))),
        (
            AngzarrReason::StoreUnavailable.as_str_name().to_string(),
            extras(&[
                ("cause", "x-down"),
                ("cause.ext_err_txt", "database is locked")
            ]),
            Code::Unavailable
        )
    );
    // The aggregate's by the name of its streams, a handler's own by the handler's.
    for (handler, named) in [
        (None, ("aggregate", "shelf")),
        (Some("summary".to_string()), ("component", "summary")),
    ] {
        assert_eq!(
            coded(KernelError::Upcast {
                stream: Box::new(stream()),
                error: UpcastError::Unavailable {
                    handler,
                    cause: Report::new("x-sidecar-down").arg("port", 50051u64),
                },
            }),
            (
                AngzarrReason::UpcasterUnavailable.as_str_name().to_string(),
                extras(&[
                    ("name", named.1),
                    named,
                    ("cause", "x-sidecar-down"),
                    ("cause.port", "50051")
                ]),
                Code::Unavailable
            )
        );
    }
    assert_eq!(
        status(angzarr_ports::StoreError::discontinuous(stream(), 3, 5)),
        (
            "angzarr-ports-store-discontinuous".to_string(),
            Code::Internal
        )
    );
    assert!(KernelError::Upcast {
        stream: Box::new(stream()),
        error: UpcastError::Rule {
            source: "a".to_string(),
            error: Report::new("x-rule"),
        },
    }
    .as_coded()
    .is_none());
}

/// A kernel error the spec keys is its key, verbatim, in process and on the
/// wire alike, with exactly the args the key declares and the status its
/// key travels with (decision 14.60). Of the two that name whose logic gave no answer
/// (reason-keys.md section 10.8) it has `aggregate`, for it is an aggregate's; every other has no wire answer of the
/// coordinator's, or answers under the coordinator's key for it.
#[test]
fn a_spec_keyed_kernel_error_is_its_key_with_its_declared_args() {
    use coded_diagnostic::Diagnostic;

    use super::KernelError;
    let stream = || angzarr_proto::v1::Cover {
        aggregate: "shelf".to_string(),
        ..Default::default()
    };
    for (error, status) in spec_keyed(stream) {
        let declared = angzarr_proto::reason_key_args(error.code())
            .unwrap_or_else(|| panic!("{} is no spec key", error.code()));
        let is_an_aggregates = matches!(error, KernelError::HandlerUnavailable { .. });
        let mut declared = declared.to_vec();
        declared.retain(|arg| !(is_an_aggregates && *arg == "component"));
        let given: Vec<&str> = error.args().iter().map(|(n, _)| *n).collect();
        assert_eq!(given, declared, "{error:?}");
        let coded = error.as_coded().expect("a coordinator's answer");
        assert_eq!(coded.key, error.code());
        assert_eq!(coded.code, status, "{error:?}");
        let names: Vec<&str> = coded.args.keys().map(String::as_str).collect();
        let mut sorted = declared;
        sorted.sort_unstable();
        assert_eq!(names, sorted, "{error:?}");
    }
    let unkeyed = KernelError::BeforeSnapshot {
        stream: Box::new(stream()),
        first: 4,
    };
    assert_eq!(angzarr_proto::reason_key_args(unkeyed.code()), None);
    assert!(unkeyed.as_coded().is_none());
}

/// Why: a generated client's failure is what a component answered or the client refused
/// itself, coded already. Were it none of a coordinator's answers, whoever tells failures
/// apart by [`KernelError::as_coded`](super::KernelError::as_coded) would find no reason in
/// any of an ingester's.
#[test]
fn a_failure_that_was_coded_already_is_answered_as_it_is() {
    let coded = angzarr_proto::CodedError::unhandled();
    let error = super::KernelError::Router(coded.clone());
    assert_eq!(error.as_coded(), Some(coded));
}

/// Every kernel error the spec keys, on `stream`, with the status its key
/// travels with.
fn spec_keyed(
    stream: impl Fn() -> angzarr_proto::v1::Cover,
) -> Vec<(super::KernelError, angzarr_router::error::Code)> {
    use angzarr_router::error::Code;

    use super::KernelError;
    vec![
        (
            KernelError::RetryCapExhausted {
                stream: Box::new(stream()),
                attempts: 3,
                cap: 3,
            },
            Code::Aborted,
        ),
        (
            KernelError::ProgramVersionMismatch {
                stream: Box::new(stream()),
                registered: "1".to_string(),
                reported: "2".to_string(),
            },
            Code::Internal,
        ),
        (
            KernelError::StateTypeMismatch {
                stream: Box::new(stream()),
                registered: "a.State".to_string(),
                state_type: "a.Other".to_string(),
            },
            Code::Internal,
        ),
        (
            KernelError::HandlerUnavailable {
                stream: Box::new(stream()),
                cause: "not-running".to_string(),
                ext_err_txt: None,
            },
            Code::Unavailable,
        ),
    ]
}

/// Every store error a step's reads and write, or an open migrating the
/// store, can meet is among the crate's diagnostic samples, forwarded
/// under its angzarr-ports code (`KernelError::Store`), so the catalog
/// check holds each forwarded code to angzarr-ports' messages.
#[test]
fn every_forwarded_store_error_is_sampled() {
    let sampled: Vec<String> = crate::diagnostic_samples()
        .iter()
        .map(|d| d.code().to_string())
        .collect();
    use angzarr_ports::{Cause, StoreError};
    let stream = || Box::new(angzarr_proto::v1::Cover::default());
    let cause = || Cause::new("x-cause", []);
    for error in [
        StoreError::Conflict {
            stream: stream(),
            expected: 1,
            actual: 2,
        },
        StoreError::Discontinuous {
            stream: stream(),
            expected: 1,
            found: 2,
        },
        StoreError::MalformedStream { stream: stream() },
        StoreError::transient(cause()),
        StoreError::Unreadable {
            stream: stream(),
            sequence: 1,
            reason: cause(),
        },
        StoreError::NewerThanBuild {
            applied: 2,
            build: 1,
        },
        StoreError::MigrationFailed { version: 1 },
        StoreError::MigrationChanged {
            version: 1,
            name: "initial schema".to_string(),
        },
        StoreError::MigrationMissing { version: 1 },
        StoreError::MigrationUnknown { version: 1 },
        StoreError::MigrationIrreversible { version: 1 },
        StoreError::BackupExists {
            target: "state.db.backup".to_string(),
        },
    ] {
        let code = error.code();
        assert!(sampled.iter().any(|c| c == code), "{code} is not sampled");
    }
}

/// Every message the crate's catalog defines has a sample under its code,
/// so the catalog check judges each one; and the samples name the stream and
/// aggregate they say they do.
#[test]
fn every_catalog_message_has_a_sample_and_the_samples_name_their_stream() {
    let samples = crate::diagnostic_samples();
    let sampled: std::collections::BTreeSet<&str> = samples.iter().map(|d| d.code()).collect();
    let (_, text) = crate::EN_US;
    for line in text.lines() {
        let Some((id, _)) = line.split_once(" =") else {
            continue;
        };
        if id.is_empty() || id.starts_with(' ') || id.starts_with('#') || id.ends_with("-fix") {
            continue;
        }
        let code = id;
        assert!(sampled.contains(code), "{code} has no sample");
    }
    let arg = |code: &str, key: &str| -> String {
        let sample = samples
            .iter()
            .find(|d| d.code() == code)
            .unwrap_or_else(|| panic!("{code} is sampled"));
        match sample.args().into_iter().find(|(k, _)| *k == key) {
            Some((_, coded_diagnostic::Arg::Str(text))) => text,
            other => panic!("{code}.{key}: {other:?}"),
        }
    };
    assert_eq!(
        arg("angzarr-embedded-malformed-unknown-aggregate", "aggregate"),
        "account"
    );
    let streams: Vec<String> = samples
        .iter()
        .flat_map(|d| d.args())
        .filter_map(|(key, value)| match (key, value) {
            ("stream", coded_diagnostic::Arg::Str(text)) => Some(text),
            _ => None,
        })
        .collect();
    assert!(!streams.is_empty(), "some sample names a stream");
    assert!(
        streams
            .iter()
            .filter(|s| *s != "1")
            .all(|s| s == "account/07070707-0707-0707-0707-070707070707@what-if"),
        "{streams:?}: the sampled stream is the account's what-if root 7"
    );
}

/// clippy's `result_large_err` bound: an `Err` arm of this many bytes or
/// more trips it in every host function that returns it.
const RESULT_LARGE_ERR: usize = 128;

/// Why: a host's `Result<_, Failure<_>>` and `Result<_, KernelError>` must
/// not trip clippy's `result_large_err` (128 bytes), or every host function
/// returning one needs an allow. A chain's failure carries a path, a step
/// error and dead letters, a kernel error a stream's cover, and a rejection
/// its report: each is boxed so the error stays small. Holds the public
/// answer's failure (`Failure<Infallible>`), one over an application's
/// refusal type, a stream's (`Failure<Rejected>`, `Stream::execute`'s),
/// `Rejected` and `KernelError` themselves.
#[test]
fn a_failure_stays_under_clippys_result_large_err_bound() {
    use std::mem::size_of;
    let sizes = [
        (
            "Failure<Infallible>",
            size_of::<crate::Failure<std::convert::Infallible>>(),
        ),
        (
            "Failure<toys::Refused>",
            size_of::<crate::Failure<crate::toys::Refused>>(),
        ),
        (
            "Failure<Rejected>",
            size_of::<crate::Failure<crate::Rejected>>(),
        ),
        ("Rejected", size_of::<crate::Rejected>()),
        ("KernelError", size_of::<crate::KernelError>()),
    ];
    for (name, size) in sizes {
        assert!(size < RESULT_LARGE_ERR, "{name} is {size} bytes");
    }
}

/// Decision 14.164: the kernel answers a store's failure by its class, as
/// a coordinator does. Its medium refusing is the same key as contention,
/// STORE_UNAVAILABLE (the caller sends again); its connection lost for
/// good is STORE_LOST, UNAVAILABLE, which the caller resends to the
/// restarted runtime; a damaged store is STORE_DAMAGED, DATA_LOSS. Each
/// key's args are `cause` alone: the class is the runtime's to read, not
/// the key's.
#[test]
fn a_store_failure_is_coded_under_its_classs_key_with_its_cause_alone() {
    use angzarr_ports::{Cause, StoreError};
    use angzarr_proto::v1::AngzarrReason;
    use angzarr_router::error::Code;

    use super::KernelError;
    let cause = || Cause::new("x-disk", []);
    let coded = |error: StoreError| {
        let coded = KernelError::Store(error)
            .as_coded()
            .expect("one of the coordinator's answers");
        let extras: Vec<_> = coded.args.into_iter().collect();
        (coded.key, extras, coded.code)
    };
    let only_cause = vec![("cause".to_string(), "x-disk".to_string())];
    for (error, key, grpc) in [
        (
            StoreError::unwritable(cause()),
            AngzarrReason::StoreUnavailable,
            Code::Unavailable,
        ),
        (
            StoreError::Lost { cause: cause() },
            AngzarrReason::StoreLost,
            Code::Unavailable,
        ),
        (
            StoreError::Damaged { cause: cause() },
            AngzarrReason::StoreDamaged,
            Code::DataLoss,
        ),
    ] {
        assert_eq!(
            coded(error),
            (key.as_str_name().to_string(), only_cause.clone(), grpc)
        );
    }
}

/// Decision 14.164: nothing is tried again on a store lost for good, which
/// a host knows by the kernel's error, so the kernel's forwarding of the
/// store's error must keep it lost, and nothing else may read as lost (a
/// passing store taken for lost would end what should have waited).
#[test]
fn a_kernel_error_is_lost_only_when_the_store_is_lost() {
    use angzarr_bus::Lost as _;
    use angzarr_ports::{Cause, StoreError};

    use super::KernelError;
    let cause = || Cause::new("x-cause", []);
    assert!(KernelError::Store(StoreError::Lost { cause: cause() }).is_lost());
    for passing in [
        StoreError::transient(cause()),
        StoreError::unwritable(cause()),
        StoreError::Damaged { cause: cause() },
    ] {
        assert!(!KernelError::Store(passing).is_lost());
    }
    assert!(!KernelError::SyncNoProjectors.is_lost());
}

/// A store lost for good whose rollback then failed (a cascade, the loss
/// first) is still lost: a contention whose rollback met a lost store is still contention,
/// classified by its first error, the cause.
#[test]
fn a_cascade_is_lost_only_when_its_first_error_is() {
    use angzarr_bus::Lost as _;
    use angzarr_ports::{Cause, StoreError};

    use super::KernelError;
    let cause = || Cause::new("x-cause", []);
    let rollback = || StoreError::transient(Cause::new("x-rollback", []));
    let lost = KernelError::Store(StoreError::Lost { cause: cause() }.then(rollback()));
    assert!(lost.is_lost());
    let contended = KernelError::Store(rollback().then(StoreError::Lost { cause: cause() }));
    assert!(!contended.is_lost());
}

/// Why: a store that could not answer, whose rollback then failed too, is
/// answered as a cascade under its first error's status, and every error of
/// it is listed, each coded as it is alone: a reader sees the rollback's
/// failure too, and never an `errors=[N]` count and indexed text in place
/// of the errors.
#[test]
fn a_store_cascade_is_answered_with_each_of_its_errors_listed() {
    use super::KernelError;
    use angzarr_ports::{Arg, Cause, StoreError};
    use angzarr_proto::v1::AngzarrReason;
    let down = StoreError::transient(Cause::new("x-down", [("errno", Arg::Uint(5))]));
    let lost = StoreError::Lost {
        cause: Cause::new("x-rollback", []),
    };
    let coded = KernelError::Store(down.then(lost))
        .as_coded()
        .expect("a store's error is answered");
    assert_eq!(coded.key, "angzarr-ports-store-cascade");
    assert_eq!(coded.code, angzarr_router::error::Code::Unavailable);
    assert!(coded.args.is_empty(), "no list as text: {coded:?}");
    let listed: Vec<(&str, Option<&String>)> = (coded.errors.iter())
        .map(|e| (e.key.as_str(), e.args.get("cause")))
        .collect();
    assert_eq!(
        listed,
        [
            (
                AngzarrReason::StoreUnavailable.as_str_name(),
                Some(&"x-down".to_string())
            ),
            (
                AngzarrReason::StoreLost.as_str_name(),
                Some(&"x-rollback".to_string())
            ),
        ]
    );
}

/// Why (handler-contract.md section 9): that a call broke off is a crash of the
/// logic, which counts, and that nothing was sent is its being away, which does
/// not, whoever was called and however the kernel holds the error. A logic that
/// ran out of its time is neither. Taken for away, an event that ends its
/// process would never be given up.
#[test]
fn a_call_that_broke_off_is_a_crash_and_one_never_sent_is_the_logic_being_away() {
    use super::{crashed, logic_away, KernelError, UpcastError, UpcasterUndescribed};
    use crate::angzarr_router::error::CodedError;
    use angzarr_proto::unreachable as causes;
    use angzarr_proto::v1::{reason_args as args, AngzarrReason, Cover};
    use coded_diagnostic::Report;
    let stream = Cover::default;
    let unanswered = AngzarrReason::HandlerUnavailable;
    let coded = |key: AngzarrReason, cause: &str| {
        CodedError::spec(key, [(args::CAUSE.to_string(), cause.to_string())])
    };
    let kernels = |key: AngzarrReason, cause: &str| {
        let report = Report::new(key.as_str_name()).arg(args::CAUSE, cause);
        let upcast = UpcastError::Unavailable {
            handler: None,
            cause: report,
        };
        [
            KernelError::Router(coded(key, cause)),
            KernelError::Upcast {
                stream: Box::new(stream()),
                error: upcast,
            },
        ]
    };
    for (cause, crash, away) in [
        (causes::NOT_RUNNING, false, true),
        (causes::NOT_SERVING, false, true),
        (causes::TRANSPORT, false, true),
        (causes::BROKEN_OFF, true, false),
        (causes::TIMEOUT, false, false),
    ] {
        let commands = KernelError::HandlerUnavailable {
            stream: Box::new(stream()),
            cause: cause.to_string(),
            ext_err_txt: None,
        };
        for error in kernels(unanswered, cause).into_iter().chain([commands]) {
            assert_eq!(
                (crashed(&error), logic_away(&error)),
                (crash, away),
                "{error:?}"
            );
        }
    }
    let panicked = AngzarrReason::HandlerPanicked.as_str_name();
    for error in kernels(AngzarrReason::UnhandledHandlerError, panicked) {
        assert_eq!(
            (crashed(&error), logic_away(&error)),
            (true, false),
            "{error:?}"
        );
    }
    // Logic that has not the format gets it with its next release.
    for error in kernels(AngzarrReason::FormatUnsupported, "") {
        assert_eq!(
            (crashed(&error), logic_away(&error)),
            (false, true),
            "{error:?}"
        );
    }
    for whose in [
        UpcasterUndescribed::Aggregates("shelf".to_string()),
        UpcasterUndescribed::Handlers("summary".to_string()),
    ] {
        let undescribed = KernelError::Upcast {
            stream: Box::new(stream()),
            error: UpcastError::Unavailable {
                handler: None,
                cause: Report::of(&whose),
            },
        };
        let is_known = (crashed(&undescribed), logic_away(&undescribed));
        assert_eq!(is_known, (false, true), "{whose:?}");
    }
}

/// Why (C-2494): a label that a handler can fill makes a series of each order that failed,
/// and shows a name to whoever sees the measures. What tells a code from a text is only its
/// shape, so each of the ways to break it is one here.
// @spec MANAGE-MEASURE-006
#[test]
fn what_is_not_shaped_as_a_code_is_none() {
    let longest = "x".repeat(100);
    let too_long = "x".repeat(101);
    for code in ["LEDGER_BUSY", "toy-bug", "orders.v1.Late2", &longest] {
        assert!(super::is_code(code), "{code}");
    }
    let broken = [
        "",
        "two words",
        "a@b",
        "late:1",
        "line\n",
        "caf\u{e9}",
        &too_long,
    ];
    for text in broken {
        assert!(!super::is_code(text), "{text}");
    }
}
