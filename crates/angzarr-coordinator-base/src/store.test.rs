use angzarr_ports::{Arg, Cause, StoreError};
use angzarr_proto::v1::{Cover, Uuid};

use super::*;
use crate::Code;

const ROOT: &str = "07070707-0707-0707-0707-070707070707";

fn cover(edition: Option<&str>) -> Cover {
    Cover {
        aggregate: "account".to_string(),
        root: Some(Uuid::from_bytes([7; 16])),
        edition: edition.map(str::to_string),
    }
}

fn io() -> Cause {
    Cause::new("angzarr-store-sqlite-io", [("errno", Arg::Uint(5))])
}

type Row = (StoreError, &'static str, Code, Vec<(&'static str, String)>);

fn row<const N: usize>(
    error: StoreError,
    key: &'static str,
    code: Code,
    args: [(&'static str, &str); N],
) -> Row {
    let args = args.into_iter().map(|(n, v)| (n, v.to_string())).collect();
    (error, key, code, args)
}

/// One row per `StoreError` variant: its key, its status and its args.
fn table() -> Vec<Row> {
    let mut rows = [race_rows(), stream_rows()].concat();
    rows.extend(edition_rows());
    rows.extend(migration_rows());
    rows.extend(import_rows());
    rows.extend(purge_rows());
    rows.extend(runtime_rows());
    rows.extend(failure_rows());
    rows.push(row(
        StoreError::conflict(cover(None), 1, 2).then(StoreError::transient(io())),
        "angzarr-ports-store-cascade",
        Code::Aborted,
        [],
    ));
    rows
}

/// The rows of a store's failures to answer and its refusals at open, by
/// class (decision 14.164).
fn failure_rows() -> Vec<Row> {
    vec![
        // Decision 14.164: the key follows the class. An unwritable
        // medium is the same key as contention (the caller sends again);
        // a lost connection is STORE_LOST, a damaged store STORE_DAMAGED
        // (DATA_LOSS); the class arg stays out of the key's args, which
        // are `cause` alone; the refusals at open keep their own codes.
        row(
            StoreError::Lost { cause: io() },
            "ANGZARR_REASON_STORE_LOST",
            Code::Unavailable,
            [("cause", "angzarr-store-sqlite-io"), ("cause.errno", "5")],
        ),
        row(
            StoreError::Damaged { cause: io() },
            "ANGZARR_REASON_STORE_DAMAGED",
            Code::DataLoss,
            [("cause", "angzarr-store-sqlite-io"), ("cause.errno", "5")],
        ),
        row(
            StoreError::MigrationsPending { pending: 2 },
            "angzarr-ports-store-migrations-pending",
            Code::FailedPrecondition,
            [("pending", "2")],
        ),
        row(
            StoreError::BackupUncreatable {
                target: "state.db.pre-3".to_string(),
                cause: io(),
            },
            "angzarr-ports-store-backup-uncreatable",
            Code::FailedPrecondition,
            [
                ("target", "state.db.pre-3"),
                ("cause", "angzarr-store-sqlite-io"),
                ("cause.errno", "5"),
            ],
        ),
    ]
}

/// The rows of the races a write lost.
fn race_rows() -> Vec<Row> {
    let stream = format!("account/{ROOT}");
    vec![
        row(
            StoreError::conflict(cover(None), 1, 2),
            "angzarr-ports-store-conflict",
            Code::Aborted,
            [("stream", &stream), ("expected", "1"), ("actual", "2")],
        ),
        row(
            StoreError::position_moved("feed", cover(None), 1, 2),
            "angzarr-ports-store-position-moved",
            Code::Aborted,
            [
                ("handler", "feed"),
                ("stream", &stream),
                ("expected", "1"),
                ("actual", "2"),
            ],
        ),
        row(
            StoreError::reactor_state_moved("mailer", cover(None), 1, 2),
            "angzarr-ports-store-reactor-state-moved",
            Code::Aborted,
            [
                ("reactor", "mailer"),
                ("stream", &stream),
                ("expected", "1"),
                ("actual", "2"),
            ],
        ),
        row(
            StoreError::NotPending {
                owner: "a".into(),
                id: angzarr_ports::Uuid::from_bytes([3; 16]),
            },
            "angzarr-ports-store-not-pending",
            Code::Aborted,
            [
                ("owner", "a"),
                ("id", "03030303-0303-0303-0303-030303030303"),
            ],
        ),
    ]
}

/// The rows of the append, read and open-store failures.
fn stream_rows() -> Vec<Row> {
    let stream = format!("account/{ROOT}");
    let in_edition = format!("account/{ROOT}@what-if");
    vec![
        row(
            StoreError::foreign_row("a", "outbox", "b"),
            "angzarr-ports-store-foreign-row",
            Code::Internal,
            [("owner", "a"), ("row", "outbox"), ("of", "b")],
        ),
        row(
            StoreError::discontinuous(cover(None), 2, 3),
            "angzarr-ports-store-discontinuous",
            Code::Internal,
            [("stream", &stream), ("expected", "2"), ("found", "3")],
        ),
        row(
            StoreError::malformed_stream(cover(None)),
            "angzarr-ports-store-malformed-stream",
            Code::InvalidArgument,
            [("stream", &stream)],
        ),
        row(
            StoreError::transient(io()),
            "ANGZARR_REASON_STORE_UNAVAILABLE",
            Code::Unavailable,
            [("cause", "angzarr-store-sqlite-io"), ("cause.errno", "5")],
        ),
        row(
            StoreError::unreadable(cover(None), 4, io()),
            "angzarr-ports-store-unreadable",
            Code::DataLoss,
            [
                ("stream", &stream),
                ("sequence", "4"),
                ("cause", "angzarr-store-sqlite-io"),
                ("cause.errno", "5"),
            ],
        ),
        row(
            StoreError::dead_letter_unreadable(cover(None), io()),
            "angzarr-ports-store-dead-letter-unreadable",
            Code::DataLoss,
            [
                ("stream", &stream),
                ("cause", "angzarr-store-sqlite-io"),
                ("cause.errno", "5"),
            ],
        ),
        row(
            StoreError::unknown_edition(cover(Some("what-if"))),
            "angzarr-ports-store-unknown-edition",
            Code::NotFound,
            [("stream", &in_edition)],
        ),
        row(
            StoreError::EditionNameRequired,
            "angzarr-ports-edition-name-required",
            Code::InvalidArgument,
            [],
        ),
        row(
            StoreError::EditionNotFound {
                name: "what-if".to_string(),
            },
            "angzarr-ports-edition-not-found",
            Code::NotFound,
            [("name", "what-if")],
        ),
    ]
}

/// The editions' rows.
fn edition_rows() -> Vec<Row> {
    let stream = format!("account/{ROOT}");
    let in_edition = format!("account/{ROOT}@what-if");
    vec![
        // The spec's key: `stream` is the stream, `edition` its edition.
        row(
            StoreError::edition_not_forked(cover(Some("what-if"))),
            "ANGZARR_REASON_EDITION_NOT_FORKED",
            Code::FailedPrecondition,
            [("stream", &stream), ("edition", "what-if")],
        ),
        // The owner's ruling Q4: an input to an ended edition's stream is
        // refused per stream under the spec's key, its stream and edition.
        row(
            StoreError::edition_ended(cover(Some("what-if"))),
            "ANGZARR_REASON_EDITION_ENDED",
            Code::FailedPrecondition,
            [("stream", &stream), ("edition", "what-if")],
        ),
        row(
            StoreError::edition_already_forked(cover(Some("what-if"))),
            "angzarr-ports-store-edition-already-forked",
            Code::AlreadyExists,
            [("stream", &in_edition)],
        ),
    ]
}

/// A purge in a build without the `purge` feature: the capability is
/// visible and not enabled there (the owner's ruling, 2026-12-12), which a
/// client is told as gRPC's "not enabled in this service", UNIMPLEMENTED,
/// under the ports' own code: retrying the call never purges.
fn purge_rows() -> Vec<Row> {
    vec![row(
        StoreError::PurgeNotEnabled,
        "angzarr-ports-store-purge-not-enabled",
        Code::Unimplemented,
        [],
    )]
}

/// The runtime's operational state: resuming a suspension that is not in
/// place is the spec's key ANGZARR_REASON_SUSPENSION_NOT_FOUND, NOT_FOUND,
/// naming what is not there by its declared args.
fn runtime_rows() -> Vec<Row> {
    vec![row(
        angzarr_ports::Suspension::of_aggregate("account")
            .for_component("projector-account-ledger")
            .not_found(),
        "ANGZARR_REASON_SUSPENSION_NOT_FOUND",
        Code::NotFound,
        [
            ("component", "projector-account-ledger"),
            ("aggregate", "account"),
            ("root", ""),
        ],
    )]
}

/// An import's refusals.
fn import_rows() -> Vec<Row> {
    let stream = format!("account/{ROOT}");
    vec![
        row(
            StoreError::ImportTargetNotEmpty,
            "angzarr-ports-store-import-target-not-empty",
            Code::FailedPrecondition,
            [],
        ),
        row(
            StoreError::import_duplicate_row(cover(None), "position", "h"),
            "angzarr-ports-store-import-duplicate-row",
            Code::InvalidArgument,
            [("stream", &stream), ("kind", "position"), ("place", "h")],
        ),
        row(
            StoreError::ImportSnapshotPastHead {
                stream: Box::new(cover(None)),
                sequence: 2,
                head: 2,
            },
            "angzarr-ports-store-import-snapshot-past-head",
            Code::InvalidArgument,
            [("stream", &stream), ("sequence", "2"), ("head", "2")],
        ),
        row(
            StoreError::ImportUnkeptRow {
                kind: "suspension".to_string(),
            },
            "angzarr-ports-store-import-unkept-row",
            Code::InvalidArgument,
            [("kind", "suspension")],
        ),
    ]
}

/// The migrations' and the wire's rows.
fn migration_rows() -> Vec<Row> {
    let stream = format!("account/{ROOT}");
    vec![
        row(
            StoreError::NewerThanBuild {
                applied: 6,
                build: 5,
            },
            "angzarr-ports-store-newer-than-build",
            Code::FailedPrecondition,
            [("applied", "6"), ("build", "5")],
        ),
        row(
            StoreError::MigrationFailed { version: 3 },
            "angzarr-ports-store-migration-failed",
            Code::Internal,
            [("version", "3")],
        ),
        row(
            StoreError::MigrationChanged {
                version: 2,
                name: "commit position".to_string(),
            },
            "angzarr-ports-store-migration-changed",
            Code::Internal,
            [("version", "2"), ("name", "commit position")],
        ),
        row(
            StoreError::MigrationMissing { version: 2 },
            "angzarr-ports-store-migration-missing",
            Code::Internal,
            [("version", "2")],
        ),
        row(
            StoreError::MigrationUnknown { version: 7 },
            "angzarr-ports-store-migration-unknown",
            Code::InvalidArgument,
            [("version", "7")],
        ),
        row(
            StoreError::MigrationIrreversible { version: 4 },
            "angzarr-ports-store-migration-irreversible",
            Code::InvalidArgument,
            [("version", "4")],
        ),
        row(
            StoreError::BackupExists {
                target: "state.db.bak".to_string(),
            },
            "angzarr-ports-store-backup-exists",
            Code::FailedPrecondition,
            [("target", "state.db.bak")],
        ),
        row(
            StoreError::WireNewerThanBuild {
                stamped: 2,
                build: 1,
            },
            "angzarr-ports-store-wire-newer-than-build",
            Code::FailedPrecondition,
            [("stamped", "2"), ("build", "1")],
        ),
        row(
            StoreError::WireUnrecognised {
                table: "events".to_string(),
                stream: Box::new(cover(None)),
                sequence: 4,
            },
            "angzarr-ports-store-wire-unrecognised",
            Code::DataLoss,
            [("table", "events"), ("stream", &stream), ("sequence", "4")],
        ),
        row(
            StoreError::WireUnknownVersion { wire: 9 },
            "angzarr-ports-store-wire-unknown-version",
            Code::DataLoss,
            [("wire", "9")],
        ),
        row(
            StoreError::WireLegacyTransient {
                outbox: 2,
                dead_letters: 1,
            },
            "angzarr-ports-store-wire-legacy-transient",
            Code::FailedPrecondition,
            [("outbox", "2"), ("dead_letters", "1")],
        ),
    ]
}

/// Every store error is a keyed Coded: the store failing to answer and an
/// unforked edition under the spec's keys, the rest under the ports' own
/// codes, each under its status, its args flattened.
#[test]
fn store_errors_convert_to_keyed_coded() {
    for (error, key, code, args) in table() {
        let coded = Coded::from(&error);
        assert_eq!(coded.key, key, "{error}");
        assert_eq!(coded.code, code, "{key}");
        let expected = args
            .into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect();
        assert_eq!(coded.args, expected, "{key}");
        // By value and as a Refusal, the same.
        assert_eq!(Coded::from(error.clone()), coded, "{key}");
        assert_eq!(error.coded(), coded, "{key}");
    }
}

/// The table has a row for every store error variant the ports have: one added
/// there without a row here fails this, not a client at run time.
#[test]
fn the_table_covers_every_store_error_variant() {
    let rows = table();
    // The ports' samples hold the codec's errors beside the store's; a
    // codec's code names it (`codec-*`), and only the store's are mapped here.
    let store_errors = angzarr_ports::diagnostic_samples()
        .into_iter()
        .filter(|sample| !sample.code().contains("-codec-"))
        .count();
    assert_eq!(rows.len(), store_errors);
    let codes: std::collections::BTreeSet<_> = rows.iter().map(|(e, ..)| e.code()).collect();
    assert_eq!(codes.len(), rows.len(), "one row per variant");
}

/// A key that is not a spec key is the store's own kebab-case code; a
/// spec key is a live `AngzarrReason` verbatim.
#[test]
fn a_spec_key_is_a_live_reason_and_the_rest_are_the_ports_codes() {
    for (error, key, ..) in table() {
        let spec = angzarr_proto::v1::AngzarrReason::from_str_name(key);
        match spec {
            Some(_) => assert!(key.starts_with("ANGZARR_REASON_"), "{key}"),
            None => assert_eq!(key, error.code()),
        }
    }
}

/// Decision 14.164: a store whose medium refuses is answered as contention
/// is, UNAVAILABLE `ANGZARR_REASON_STORE_UNAVAILABLE` with the cause alone:
/// the caller sends again either way, and the key's args are `cause`
/// only, never the class a runtime reads.
#[test]
fn an_unwritable_store_is_answered_store_unavailable_with_its_cause_alone() {
    let coded = Coded::from(&StoreError::unwritable(io()));
    let transient = Coded::from(&StoreError::transient(io()));
    assert_eq!(coded, transient);
}

/// Why (audit finding F10): a conflict whose rollback then failed is
/// answered under the status its first error is (ABORTED: re-read and run
/// again), and lists every error, each coded as it is alone (the rollback's
/// failure its spec key, STORE_UNAVAILABLE), each typed, in order.
#[test]
fn a_cascade_has_its_firsts_status_and_lists_each_error_coded_alone() {
    let conflict = StoreError::conflict(cover(None), 1, 2);
    let rollback = StoreError::transient(io());
    let coded = Coded::from(&conflict.clone().then(rollback.clone()));
    assert_eq!(coded.code, Code::Aborted);
    assert_eq!(
        coded.errors,
        [Coded::from(&conflict), Coded::from(&rollback)]
    );
    assert!(coded.args.is_empty(), "no count or indexed text: {coded:?}");
    let lost = Coded::from(&StoreError::Lost { cause: io() }.then(rollback));
    assert_eq!(
        lost.code,
        Code::Unavailable,
        "a lost store first: UNAVAILABLE"
    );
}
