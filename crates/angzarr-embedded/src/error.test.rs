//! The kernel's own classification of a status (decisions 14.37, 14.42).

use super::{class, Class};

#[test]
fn the_kernel_classifies_every_status_itself() {
    // Every gRPC status by its wire number, OK (0) to UNAUTHENTICATED (16).
    let expected = [
        (0, Class::BugRetryable),
        (1, Class::BugRetryable),       // CANCELLED
        (2, Class::BugFatal),           // UNKNOWN
        (3, Class::BusinessFatal),      // INVALID_ARGUMENT
        (4, Class::BugRetryable),       // DEADLINE_EXCEEDED
        (5, Class::BusinessFatal),      // NOT_FOUND
        (6, Class::BusinessFatal),      // ALREADY_EXISTS
        (7, Class::BusinessFatal),      // PERMISSION_DENIED
        (8, Class::BugRetryable),       // RESOURCE_EXHAUSTED
        (9, Class::BusinessFatal),      // FAILED_PRECONDITION
        (10, Class::BusinessImmediate), // ABORTED
        (11, Class::BusinessFatal),     // OUT_OF_RANGE
        (12, Class::BugRetryable),      // UNIMPLEMENTED
        (13, Class::BugFatal),          // INTERNAL
        (14, Class::BugRetryable),      // UNAVAILABLE
        (15, Class::BugFatal),          // DATA_LOSS
        (16, Class::BugRetryable),      // UNAUTHENTICATED
        (99, Class::BugRetryable),      // none at all
    ];
    for (code, class_of) in expected {
        assert_eq!(class(code), class_of, "status {code}");
    }
}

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

    use angzarr_router::error::GrpcCode;

    use super::KernelError;
    use angzarr_proto::v1::AngzarrReason;
    let stream = || angzarr_proto::v1::Cover {
        aggregate: "shelf".to_string(),
        ..Default::default()
    };
    let coded = |error: KernelError| {
        error
            .as_coded()
            .map(|c| (c.code, c.extras, c.grpc))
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
            GrpcCode::Internal
        )
    );
    let deep = KernelError::PredecessorMissing {
        stream: Box::new(stream()),
        sequence: 3,
        missing: 2,
    };
    assert_eq!(deep.code(), code!("predecessor-missing"));
    assert!(deep.as_coded().is_none(), "no spec key: no wire answer");
    assert_eq!(
        coded(KernelError::HandlerUnavailable {
            stream: Box::new(stream()),
            cause: "timeout".to_string()
        }),
        (
            AngzarrReason::HandlerUnavailable.as_str_name().to_string(),
            extras(&[
                ("stream", "shelf/"),
                ("aggregate", "shelf"),
                ("cause", "timeout")
            ]),
            GrpcCode::Unavailable
        )
    );
}

/// The retryable failures of the store and the upcaster sidecar on the
/// wire, under decision 14.51's keys, each UNAVAILABLE (a retryable bug):
/// a store that could not answer, its failure the `cause`; a sidecar that
/// could not be reached, its aggregate and cause. A race the store lost is
/// never answered as itself (it is run again, and given up at the race
/// re-run cap as ANGZARR_REASON_RETRY_CAP_EXHAUSTED; decision 14.84), and a
/// store error that is not retryable has no wire answer here.
#[test]
fn the_retryable_store_and_sidecar_failures_are_coded_under_their_keys() {
    use std::collections::BTreeMap;

    use angzarr_router::error::GrpcCode;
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
            .map(|c| (c.code, c.extras, c.grpc))
            .expect("one of the coordinator's answers")
    };
    let extras = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    };
    assert!(
        KernelError::Store(angzarr_ports::StoreError::conflict(stream(), 3, 4))
            .as_coded()
            .is_none(),
        "a lost race is run again, never answered as itself"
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
            GrpcCode::Unavailable
        )
    );
    assert_eq!(
        coded(KernelError::Upcast {
            stream: Box::new(stream()),
            error: UpcastError::Unavailable {
                cause: Report::new("x-sidecar-down").arg("port", 50051u64),
            },
        }),
        (
            AngzarrReason::UpcasterUnavailable.as_str_name().to_string(),
            extras(&[
                ("aggregate", "shelf"),
                ("cause", "x-sidecar-down"),
                ("cause.port", "50051")
            ]),
            GrpcCode::Unavailable
        )
    );
    assert!(
        KernelError::Store(angzarr_ports::StoreError::discontinuous(stream(), 3, 5))
            .as_coded()
            .is_none()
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
/// key travels with (decision 14.60); every other has no wire answer of the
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
        let given: Vec<&str> = error.args().iter().map(|(n, _)| *n).collect();
        assert_eq!(given, declared, "{error:?}");
        let coded = error.as_coded().expect("a coordinator's answer");
        assert_eq!(coded.code, error.code());
        assert_eq!(coded.grpc, status, "{error:?}");
        let names: Vec<&str> = coded.extras.keys().map(String::as_str).collect();
        let mut sorted = declared.to_vec();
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

/// Every kernel error the spec keys, on `stream`, with the status its key
/// travels with.
fn spec_keyed(
    stream: impl Fn() -> angzarr_proto::v1::Cover,
) -> Vec<(super::KernelError, angzarr_router::error::GrpcCode)> {
    use angzarr_router::error::GrpcCode;

    use super::KernelError;
    vec![
        (
            KernelError::RetryCapExhausted {
                stream: Box::new(stream()),
                attempts: 3,
                cap: 3,
            },
            GrpcCode::Aborted,
        ),
        (
            KernelError::RulesVersionMismatch {
                stream: Box::new(stream()),
                registered: "1".to_string(),
                reported: "2".to_string(),
            },
            GrpcCode::Internal,
        ),
        (
            KernelError::StateTypeMismatch {
                stream: Box::new(stream()),
                registered: "a.State".to_string(),
                state_type: "a.Other".to_string(),
            },
            GrpcCode::Internal,
        ),
        (
            KernelError::HandlerUnavailable {
                stream: Box::new(stream()),
                cause: "not-running".to_string(),
            },
            GrpcCode::Unavailable,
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
        StoreError::EditionNotForked { stream: stream() },
        StoreError::EditionNotFound {
            name: "what-if".to_string(),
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

/// A store's refusal of a write to a stream its edition does not hold (a
/// fork whose parent edition holds no fork of the stream, decision 14.142,
/// as an application's ForkStream meets it) is answered under the
/// not-forked rule's key, FAILED_PRECONDITION, naming the stream and its
/// edition: never the store's own code.
#[test]
fn a_store_refusing_an_unforked_stream_is_the_not_forked_key() {
    use std::collections::BTreeMap;

    use angzarr_proto::v1::AngzarrReason;
    use angzarr_router::error::GrpcCode;

    use super::KernelError;
    let coded = |error: KernelError| {
        error
            .as_coded()
            .map(|c| (c.code, c.extras, c.grpc))
            .expect("one of the coordinator's answers")
    };
    let extras = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    };
    let forked_from = angzarr_proto::v1::Cover {
        aggregate: "shelf".to_string(),
        root: Some(angzarr_proto::v1::Uuid::from_bytes([7; 16])),
        edition: Some("what-if".to_string()),
    };
    assert_eq!(
        coded(KernelError::Store(
            angzarr_ports::StoreError::EditionNotForked {
                stream: Box::new(forked_from),
            }
        )),
        (
            AngzarrReason::EditionNotForked.as_str_name().to_string(),
            extras(&[
                ("edition", "what-if"),
                (
                    "stream",
                    "shelf/07070707-0707-0707-0707-070707070707@what-if"
                ),
            ]),
            GrpcCode::FailedPrecondition
        )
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
    use angzarr_router::error::GrpcCode;

    use super::KernelError;
    let cause = || Cause::new("x-disk", []);
    let coded = |error: StoreError| {
        let coded = KernelError::Store(error)
            .as_coded()
            .expect("one of the coordinator's answers");
        let extras: Vec<_> = coded.extras.into_iter().collect();
        (coded.code, extras, coded.grpc)
    };
    let only_cause = vec![("cause".to_string(), "x-disk".to_string())];
    for (error, key, grpc) in [
        (
            StoreError::unwritable(cause()),
            AngzarrReason::StoreUnavailable,
            GrpcCode::Unavailable,
        ),
        (
            StoreError::Lost { cause: cause() },
            AngzarrReason::StoreLost,
            GrpcCode::Unavailable,
        ),
        (
            StoreError::Damaged { cause: cause() },
            AngzarrReason::StoreDamaged,
            GrpcCode::DataLoss,
        ),
    ] {
        assert_eq!(
            coded(error),
            (key.as_str_name().to_string(), only_cause.clone(), grpc)
        );
    }
}

/// Decision 14.164: the bus ends its serve on a store lost for good, and
/// knows it by the kernel's error, so the kernel's forwarding of the
/// store's error must keep it lost, and nothing else may read as lost (a
/// passing store taken for lost would end a serve that should have waited).
#[test]
fn a_kernel_error_is_lost_to_the_bus_only_when_the_store_is_lost() {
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

/// Decision 14.164: a bus-served step that met a store lost for good must
/// answer it lost, at the originating stream or in a step down the chain,
/// for the bus to end its serve rather than hand the trigger again on a
/// store that can no longer be trusted; nothing else may read as lost.
#[test]
fn a_failure_names_the_lost_stores_cause_only_when_it_met_one() {
    use angzarr_ports::{Cause, StoreError};

    use super::{Downstream, Failure, KernelError, StepError};
    let cause = || Cause::new("x-cause", []);
    let lost = || KernelError::Store(StoreError::Lost { cause: cause() });
    let down = |error| {
        Failure::<()>::Downstream(Box::new(Downstream {
            path: Vec::new(),
            error,
            dead_letters: Vec::new(),
        }))
    };
    assert_eq!(lost().lost_cause(), Some(&cause()));
    assert_eq!(Failure::<()>::Kernel(lost()).lost_cause(), Some(&cause()));
    assert_eq!(down(StepError::Kernel(lost())).lost_cause(), Some(&cause()));
    let passing = KernelError::Store(StoreError::transient(cause()));
    assert_eq!(passing.lost_cause(), None);
    assert_eq!(Failure::<()>::Kernel(passing.clone()).lost_cause(), None);
    assert_eq!(down(StepError::Kernel(passing)).lost_cause(), None);
    let report = coded_diagnostic::Report::of(&lost());
    assert_eq!(down(StepError::Rejected(report.clone())).lost_cause(), None);
    assert_eq!(down(StepError::PolicyFailed(report)).lost_cause(), None);
    assert_eq!(Failure::Rejected(()).lost_cause(), None);
    let projection = Failure::<()>::Projection {
        committed: Vec::new(),
        failures: Vec::new(),
        dead_letters: Vec::new(),
    };
    assert_eq!(projection.lost_cause(), None);
}

/// A store lost for good whose rollback then failed (a cascade, the loss
/// first) is still lost: its cause is the loss's, and it is lost to the
/// bus; a contention whose rollback met a lost store is still contention,
/// classified by its first error, the cause.
#[test]
fn a_cascade_is_lost_only_when_its_first_error_is() {
    use angzarr_bus::Lost as _;
    use angzarr_ports::{Cause, StoreError};

    use super::KernelError;
    let cause = || Cause::new("x-cause", []);
    let rollback = || StoreError::transient(Cause::new("x-rollback", []));
    let lost = KernelError::Store(StoreError::Lost { cause: cause() }.then(rollback()));
    assert_eq!(lost.lost_cause(), Some(&cause()));
    assert!(lost.is_lost());
    let contended = KernelError::Store(rollback().then(StoreError::Lost { cause: cause() }));
    assert_eq!(contended.lost_cause(), None);
    assert!(!contended.is_lost());
}

/// Why: a store that could not answer, whose rollback then failed too, is
/// answered under the coordinator's key with its first error's cause, and
/// every error of the cascade is listed, each typed with its own args: a
/// reader sees the rollback's failure too, and never an `errors=[N]`
/// count and indexed text in place of the errors.
#[test]
fn a_store_cascade_is_answered_with_each_of_its_errors_listed() {
    use super::KernelError;
    use angzarr_ports::{Arg, Cause, StoreError};
    use angzarr_proto::v1::AngzarrReason;
    use std::collections::BTreeMap;
    let down = StoreError::transient(Cause::new("x-down", [("errno", Arg::Uint(5))]));
    let lost = StoreError::Lost {
        cause: Cause::new("x-rollback", []),
    };
    let coded = KernelError::Store(down.clone().then(lost.clone()))
        .as_coded()
        .expect("the store unavailable key");
    assert_eq!(coded.code, AngzarrReason::StoreUnavailable.as_str_name());
    assert_eq!(
        coded.extras,
        BTreeMap::from([
            ("cause".to_string(), "x-down".to_string()),
            ("cause.errno".to_string(), "5".to_string()),
        ]),
        "the first's cause, and no list as text"
    );
    let listed: Vec<(&str, Option<&String>)> = (coded.errors.iter())
        .map(|e| (e.code.as_str(), e.extras.get("cause")))
        .collect();
    assert_eq!(
        listed,
        [
            (
                coded_diagnostic::Diagnostic::code(&down),
                Some(&"x-down".to_string())
            ),
            (
                coded_diagnostic::Diagnostic::code(&lost),
                Some(&"x-rollback".to_string())
            ),
        ]
    );
}
