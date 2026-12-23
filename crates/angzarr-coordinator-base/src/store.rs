//! A [`StoreError`] as a [`CodedError`]: the one table of what a store's
//! failure answers, the kernel's callers and the edge's clients alike.
//!
//! Five of the store's failures are a spec key, the status its option
//! declares: the store failing to answer, for contention or its medium, is
//! `ANGZARR_REASON_STORE_UNAVAILABLE`, its connection lost for good
//! `ANGZARR_REASON_STORE_LOST`, and its content damaged
//! `ANGZARR_REASON_STORE_DAMAGED` (each with its `cause`, the adapter's own
//! code and args; decision 14.164), a write to an edition
//! stream with no fork `ANGZARR_REASON_EDITION_NOT_FORKED`, and one to a
//! stream whose edition has ended `ANGZARR_REASON_EDITION_ENDED`. Every other
//! stays under its own `angzarr-ports-*` code, the args the error gives,
//! under the status the ports' docs give it: a conflict ABORTED (re-read
//! and run again), a malformed stream or an edition operation naming no
//! edition INVALID_ARGUMENT, an edition that does not exist NOT_FOUND, one
//! forked twice ALREADY_EXISTS, a stored event or dead letter that cannot be
//! read DATA_LOSS, a discontinuous append and a store a migration left dirty
//! INTERNAL, a store a newer build migrated or a backup that would
//! overwrite FAILED_PRECONDITION, as are a store with migrations pending and
//! a backup its open cannot create (refused at open), a migration the build cannot run to
//! INVALID_ARGUMENT, a purge in a build without the `purge` feature
//! UNIMPLEMENTED (the capability not enabled in this service).
//!
//! A cascade (a failure, then each in its wake) is coded under its own
//! `angzarr-ports-store-cascade`, with the status its first error is coded
//! under, and each of its errors listed ([`CodedError::errors`]), coded as it is
//! alone: on gRPC, the status's `DiagnosticList`, in order.

use angzarr_ports::StoreError;
use angzarr_proto::v1::{reason_args, AngzarrReason, Cover};

use crate::{flat_args, Code, CodedError, DiagnosticToWire, Refusal};

/// A stream as the spec's edition keys name it: `aggregate/root`, the edition
/// apart.
fn stream_text(stream: &Cover) -> String {
    let root = stream
        .root
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_default();
    format!("{}/{root}", stream.aggregate)
}

/// The status of a store error that is not a spec key. A race lost (a
/// stream's length, a handler's position or a reactor's state another
/// instance moved, an outbox entry another write cleared) is ABORTED. What is not listed is a bug or damage (INTERNAL): a
/// discontinuous append, a write holding another component's row, a store
/// a migration left dirty, changed or short of a version.
fn status(error: &StoreError) -> Code {
    match error {
        StoreError::Conflict { .. }
        | StoreError::PositionMoved { .. }
        | StoreError::ReactorStateMoved { .. }
        | StoreError::NotPending { .. } => Code::Aborted,
        StoreError::MalformedStream { .. }
        | StoreError::EditionNameRequired
        | StoreError::MigrationUnknown { .. }
        | StoreError::MigrationIrreversible { .. }
        | StoreError::ImportDuplicateRow { .. }
        | StoreError::ImportSnapshotPastHead { .. }
        | StoreError::ImportUnkeptRow { .. } => Code::InvalidArgument,
        StoreError::UnknownEdition { .. } | StoreError::EditionNotFound { .. } => Code::NotFound,
        StoreError::EditionAlreadyForked { .. } => Code::AlreadyExists,
        StoreError::Unreadable { .. }
        | StoreError::DeadLetterUnreadable { .. }
        | StoreError::WireUnrecognised { .. }
        | StoreError::WireUnknownVersion { .. } => Code::DataLoss,
        StoreError::NewerThanBuild { .. }
        | StoreError::BackupExists { .. }
        | StoreError::MigrationsPending { .. }
        | StoreError::BackupUncreatable { .. }
        | StoreError::ImportTargetNotEmpty
        | StoreError::WireNewerThanBuild { .. }
        | StoreError::WireLegacyTransient { .. } => Code::FailedPrecondition,
        StoreError::PurgeNotEnabled => Code::Unimplemented,
        _ => Code::Internal,
    }
}

impl Refusal for StoreError {
    fn coded(&self) -> CodedError {
        match self {
            StoreError::Cascade { errors } => {
                let code = self.first().coded().code;
                CodedError::new(code, self.code(), [])
                    .with_errors(errors.iter().map(StoreError::coded))
            }
            StoreError::Unavailable { .. } => {
                CodedError::spec(AngzarrReason::StoreUnavailable, cause_args(self))
            }
            StoreError::Lost { .. } => CodedError::spec(AngzarrReason::StoreLost, cause_args(self)),
            StoreError::Damaged { .. } => {
                CodedError::spec(AngzarrReason::StoreDamaged, cause_args(self))
            }
            StoreError::EditionNotForked { stream } => {
                edition_refused(AngzarrReason::EditionNotForked, stream)
            }
            StoreError::EditionEnded { stream } => {
                edition_refused(AngzarrReason::EditionEnded, stream)
            }
            StoreError::SuspensionNotFound { .. } => {
                CodedError::spec(AngzarrReason::SuspensionNotFound, flat_args(self))
            }
            other => CodedError::from_diagnostic(status(other), &other.to_wire()),
        }
    }
}

/// The args of a store's failure to answer as its key names them: its
/// `cause` alone (flattened), never the `class` a runtime reads (decision
/// 14.164).
fn cause_args(error: &StoreError) -> Vec<(String, String)> {
    (flat_args(error).into_iter())
        .filter(|(name, _)| name != "class")
        .collect()
}

/// The spec key `reason`, of `stream`'s edition: `stream` names the stream
/// (`aggregate/root`) and `edition` its edition, apart.
pub fn edition_refused(reason: AngzarrReason, stream: &Cover) -> CodedError {
    CodedError::spec(
        reason,
        [
            (reason_args::STREAM.to_string(), stream_text(stream)),
            (
                reason_args::EDITION.to_string(),
                stream.edition.clone().unwrap_or_default(),
            ),
        ],
    )
}

#[cfg(test)]
#[path = "store.test.rs"]
mod tests;
