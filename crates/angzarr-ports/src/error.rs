//! One error for every port, with stable codes.
//!
//! Every error is an [`coded_diagnostic::Diagnostic`]: a stable kebab-case
//! [`code`](StoreError::code) starting with this crate's name and named
//! [`args`](StoreError::args) that carry data. An error is a KEY and an
//! ARGUMENT MAP, never rendered English (decision 14.37): text is rendered
//! only where it is displayed, from a Fluent catalog keyed by the code (this
//! crate's en-US one is [`EN_US`](crate::EN_US)), and the `Display` (what a
//! log shows) is [`coded_diagnostic::display`]'s: the code followed by its
//! args, ` name=value` each, a nested [`Cause`] as ` name=<its code>` then
//! ` name.<arg>=value` for each of its args. A runtime forwards a wrapped
//! `StoreError` as a nested diagnostic, its code and args unchanged; core
//! maps the codes to gRPC statuses, the code as the reason and the args,
//! flattened the same way, as the `ErrorInfo` metadata.
//!
//! [`Arg`] and [`Cause`] are this crate's own, `Clone` and `Eq` so the error
//! is: the inherent [`StoreError::args`] gives them, and the `Diagnostic`
//! impls convert ([`Arg`] into `coded_diagnostic::Arg`, a [`Cause`] into a
//! nested diagnostic).

use std::fmt;

use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::{AngzarrReason, Cover};
use coded_diagnostic::code;

/// Why a store refused or failed. A refusal it is sure of and a failure to
/// answer are different variants: a [`Conflict`](StoreError::Conflict)
/// means "re-read and run again"; [`Unavailable`](StoreError::Unavailable)
/// means "the store could not say".
///
/// Every stream a variant names is boxed (owner ruling), so the
/// error stays small (pinned in `tests/it/error.rs`); build one with the
/// constructors ([`StoreError::conflict`], ...) and read its stream with
/// [`StoreError::stream`], and the box never shows.
#[derive(Clone, PartialEq, Eq, Debug)]
#[non_exhaustive]
pub enum StoreError {
    /// Someone else appended first: the stream is at `actual`, not
    /// `expected`. Nothing was appended. Core's `SequenceConflict`.
    Conflict {
        stream: Box<Cover>,
        expected: u64,
        actual: u64,
    },
    /// A write's mark expected `handler`'s position on `stream` at
    /// `expected`, and it is at `actual`: another instance of the handler
    /// moved it. Nothing was written; re-read and run again.
    PositionMoved {
        handler: String,
        stream: Box<Cover>,
        expected: u64,
        actual: u64,
    },
    /// More than the store takes in one write: a row past its limit. The same
    /// bytes are refused every time, and it says nothing of the medium, which
    /// takes others. Nothing was written.
    TooLarge { cause: Cause },
    /// The pages do not continue the stream: sequence `found` where
    /// `expected` was due. A caller bug; nothing was appended.
    Discontinuous {
        stream: Box<Cover>,
        expected: u64,
        found: u64,
    },
    /// A wire `Cover` that is no stream: no root, a root not 16 bytes, or an
    /// edition set to the empty string (INVALID_ARGUMENT).
    MalformedStream { stream: Box<Cover> },
    /// The store could not answer, for now: a write may or may not have
    /// landed, and the call is retried. `class` says whether it was
    /// contention, which passes, or the store's medium refusing it, which
    /// makes a runtime unwritable ([`Unavailability`]; decision 14.164,
    /// `health.md` §5).
    Unavailable { class: Unavailability, cause: Cause },
    /// The store's content is not what was written: a corrupt page or
    /// file, a truncated file, a corrupt filesystem. A bug's class, never
    /// retried in hope: an operator repairs or restores the store. Found
    /// at open, the open refuses it; found while running, the runtime
    /// reports the store damaged (decision 14.164).
    Damaged { cause: Cause },
    /// The store's connection is lost for good, or must be reopened (a
    /// moved file, a failed sync): every later call on it would fail or
    /// could not be trusted, so only a restart of the runtime mends it,
    /// which the caller's resend then reaches (decision 14.164).
    Lost { cause: Cause },
    /// A newer release has brought the store to its own format since this one
    /// opened it (`ANGZARR_REASON_STORE_FORMAT_CHANGED`, STORE-FORMAT-001):
    /// nothing was written, nor is by any later write. Only a restart of the
    /// runtime mends it, with a release that knows the format, as one mends a
    /// store that is [`Lost`](StoreError::Lost).
    FormatChanged,
    /// The store has `pending` migrations its open does not run: refused
    /// at open, the operator's to migrate.
    MigrationsPending { pending: u64 },
    /// The host's settings give `setting` as zero, with which the store would
    /// never answer a call: refused at open, untouched. No try changes it; the
    /// host gives it another.
    ZeroSetting { setting: String },
    /// A backup the open must take before it migrates cannot be created
    /// at `target`: refused at open.
    BackupUncreatable { target: String, cause: Cause },
    /// The store holds event `sequence` of `stream` but cannot give it back:
    /// bytes that do not decode as an `EventPage`, a row with metadata
    /// missing. Upcasting is never the store's: an unknown payload type is
    /// not this.
    Unreadable {
        stream: Box<Cover>,
        sequence: u64,
        reason: Cause,
    },
    /// The store holds a dead letter about `stream` but cannot give it
    /// back: a value of it is none that a store writes.
    DeadLetterUnreadable { stream: Box<Cover>, reason: Cause },
    /// A store a newer build migrated: its ledger's highest version,
    /// `applied`, is beyond the build's highest, `build` (a
    /// [`MigrationStatus::Newer`](crate::MigrationStatus::Newer) in its
    /// info). Refused at open and by a run, untouched: run a build at least
    /// as new.
    NewerThanBuild { applied: u64, build: u64 },
    /// A store a migration failed in part way: `version`'s row in its
    /// ledger is not a success, so the store is dirty. Refused at open and
    /// by a run, untouched: an operator repairs it (or restores a backup).
    MigrationFailed { version: u64 },
    /// An applied migration, `version` (the build's `name` for it), whose
    /// checksum is not the build's: the store is from before the first release,
    /// and before a breaking change, for no shipped migration is edited since.
    /// Refused at open and by a run, untouched: no build reads it, nor an
    /// export of it, so only a new store can be begun.
    MigrationChanged { version: u64, name: String },
    /// An applied migration, `version`, the build does not have, below the
    /// build's highest. Refused at open and by a run.
    MigrationMissing { version: u64 },
    /// A run or undo to `version`, which is neither 0 nor a version of the
    /// build. Nothing was changed.
    MigrationUnknown { version: u64 },
    /// An undo past `version`, an applied migration with no down to undo
    /// it (the highest such). Nothing was changed.
    MigrationIrreversible { version: u64 },
    /// A backup refused because something is already at its target, named
    /// as the adapter names it: a backup never overwrites. Nothing was
    /// written.
    BackupExists { target: String },
    /// An import ([`Import`](crate::Import)) into a store that holds a
    /// row: an import lands only into an empty store. Nothing was written.
    ImportTargetNotEmpty,
    /// An import holding a second row of one key on `stream`: a second
    /// snapshot, a second position or dead letter of one handler (`place`,
    /// the handler), or a second entry of one hearer for one event. An import is one file into an empty store, so a
    /// duplicate is a bad file. Nothing was written.
    ImportDuplicateRow {
        stream: Box<Cover>,
        kind: String,
        place: String,
    },
    /// An import's snapshot of `stream` at `sequence`, at or past the
    /// stream's head as imported (`head`): it holds events the import does
    /// not. Nothing was written.
    ImportSnapshotPastHead {
        stream: Box<Cover>,
        sequence: u64,
        head: u64,
    },
    /// An import's stream whose end, its event at `end`, is not its last, an event
    /// at `sequence` following it, or is covered by its snapshot, at `sequence`:
    /// there the stream would go on. Nothing was written.
    ImportPastEnd {
        stream: Box<Cover>,
        sequence: u64,
        end: u64,
    },
    /// An import's entry in the outbox says that `hearer` has yet to have the event of
    /// `stream` at `sequence`, and the import holds no such event. Nothing was written.
    ImportEventMissing {
        stream: Box<Cover>,
        sequence: u64,
        hearer: String,
    },
    /// A store a newer wire package wrote (decision 14.113): its stamp's
    /// newest version, `stamped`, is beyond the newest this build decodes,
    /// `build`. Refused at open, untouched: run a build at least as new.
    WireNewerThanBuild { stamped: u8, build: u8 },
    /// A store that holds something and notes no format, or whose tables
    /// something other than angzarr has changed: refused at open,
    /// untouched, for a guess would write over what it misread. An earlier
    /// release that can still tell such a store's format notes it by opening
    /// the store.
    WireUnrecognised,
    /// A row marked with a wire version this build has no decoder for.
    WireUnknownVersion { wire: u8 },
    /// A delete ([`Delete`](crate::Delete)) in a build without the `delete`
    /// feature: the port is in every build, and where delete is not enabled
    /// it refuses. Nothing was removed; the build has no code that
    /// removes history. A build with the feature deletes.
    DeleteNotEnabled,
    /// A lift of a suspension that is not in place
    /// ([`RuntimeStore::resume_suspension`](crate::RuntimeStore::resume_suspension)):
    /// none of its aggregate, root and component is
    /// kept (NOT_FOUND `ANGZARR_REASON_SUSPENSION_NOT_FOUND`). Nothing was
    /// changed.
    SuspensionNotFound {
        suspension: Box<crate::runtime_store::Suspension>,
    },
    /// A failure, then each that followed in its wake, in the order they
    /// happened: a transaction's failure, then its `ROLLBACK`'s. Every one
    /// is kept, none answered in another's place. The first is the cause,
    /// and the error is what the first is ([`StoreError::first`]): its
    /// recovery, its stream, its status; a runtime's conditions judge
    /// every one ([`StoreError::errors`]). Built with
    /// [`StoreError::then`], so it holds two or more, none of them a
    /// cascade.
    Cascade { errors: Vec<StoreError> },
}

impl From<crate::stream::StreamRef<'_>> for Cover {
    fn from(stream: crate::stream::StreamRef<'_>) -> Cover {
        stream.to_cover()
    }
}

impl StoreError {
    /// This error, then `next`, which followed in its wake: a
    /// [`StoreError::Cascade`] of every error in order, this one's first
    /// (a cascade on either side is spread into it, never nested).
    pub fn then(self, next: StoreError) -> StoreError {
        let mut errors = self.into_errors();
        errors.extend(next.into_errors());
        StoreError::Cascade { errors }
    }

    /// Every error this is, in order: a cascade's, or this one alone.
    fn into_errors(self) -> Vec<StoreError> {
        match self {
            StoreError::Cascade { errors } => errors,
            error => vec![error],
        }
    }

    /// Every error this is, in the order they happened: a
    /// [`StoreError::Cascade`]'s, or this one alone. What a judge of every
    /// error reads (a runtime's conditions), where [`StoreError::first`]
    /// is what classifies the error.
    pub fn errors(&self) -> &[StoreError] {
        match self {
            StoreError::Cascade { errors } => errors,
            error => std::slice::from_ref(error),
        }
    }

    /// The error that started it: a [`StoreError::Cascade`]'s first, or
    /// this one. What classifies the error, so a conflict whose rollback
    /// then failed is still a conflict.
    pub fn first(&self) -> &StoreError {
        match self {
            StoreError::Cascade { errors } => errors.first().map_or(self, StoreError::first),
            error => error,
        }
    }

    /// The code that a step and a measure give of it, for a person to tell causes apart:
    /// its cause's, where its own stands for several, as [`StoreError::Unavailable`]'s does.
    // @spec MANAGE-MEASURE-006
    pub fn cause_code(&self) -> &str {
        match self.first() {
            StoreError::Unavailable { cause, .. }
            | StoreError::Damaged { cause }
            | StoreError::Lost { cause }
            | StoreError::TooLarge { cause } => cause.code,
            error => error.code(),
        }
    }

    pub fn conflict(stream: impl Into<Cover>, expected: u64, actual: u64) -> StoreError {
        StoreError::Conflict {
            stream: Box::new(stream.into()),
            expected,
            actual,
        }
    }

    pub fn position_moved(
        handler: &str,
        stream: impl Into<Cover>,
        expected: u64,
        actual: u64,
    ) -> StoreError {
        StoreError::PositionMoved {
            handler: handler.to_string(),
            stream: Box::new(stream.into()),
            expected,
            actual,
        }
    }

    /// Whether this refuses a mark whose position another instance already
    /// moved to `next` or past ([`StoreError::PositionMoved`] with `actual`
    /// at least `next`): that instance covered the mark, and nothing is
    /// owed. A position it moved short of `next` is not covered.
    pub fn covers_mark(&self, next: u64) -> bool {
        matches!(self.first(), StoreError::PositionMoved { actual, .. } if *actual >= next)
    }

    pub fn discontinuous(stream: impl Into<Cover>, expected: u64, found: u64) -> StoreError {
        StoreError::Discontinuous {
            stream: Box::new(stream.into()),
            expected,
            found,
        }
    }

    /// The store could not answer for contention, a timeout or a dropped
    /// request: it passes ([`Unavailability::Transient`]).
    pub fn transient(cause: Cause) -> StoreError {
        StoreError::Unavailable {
            class: Unavailability::Transient,
            cause,
        }
    }

    /// The store's medium refused the call: full, an I/O error,
    /// read-only, a file that cannot be opened
    /// ([`Unavailability::Unwritable`]).
    pub fn unwritable(cause: Cause) -> StoreError {
        StoreError::Unavailable {
            class: Unavailability::Unwritable,
            cause,
        }
    }

    pub fn malformed_stream(stream: impl Into<Cover>) -> StoreError {
        StoreError::MalformedStream {
            stream: Box::new(stream.into()),
        }
    }

    pub fn unreadable(stream: impl Into<Cover>, sequence: u64, reason: Cause) -> StoreError {
        StoreError::Unreadable {
            stream: Box::new(stream.into()),
            sequence,
            reason,
        }
    }

    pub fn dead_letter_unreadable(stream: impl Into<Cover>, reason: Cause) -> StoreError {
        StoreError::DeadLetterUnreadable {
            stream: Box::new(stream.into()),
            reason,
        }
    }

    /// A second `kind` row (`snapshot`, `position`, `dead-letter`) of one
    /// key on `stream`, `place` naming it within the stream.
    pub fn import_duplicate_row(stream: impl Into<Cover>, kind: &str, place: &str) -> StoreError {
        StoreError::ImportDuplicateRow {
            stream: Box::new(stream.into()),
            kind: kind.to_string(),
            place: place.to_string(),
        }
    }

    /// The stream the error is about, if it names one (a cascade's first's).
    pub fn stream(&self) -> Option<&Cover> {
        match self.first() {
            StoreError::Conflict { stream, .. }
            | StoreError::PositionMoved { stream, .. }
            | StoreError::Discontinuous { stream, .. }
            | StoreError::MalformedStream { stream }
            | StoreError::Unreadable { stream, .. }
            | StoreError::DeadLetterUnreadable { stream, .. }
            | StoreError::ImportDuplicateRow { stream, .. }
            | StoreError::ImportSnapshotPastHead { stream, .. }
            | StoreError::ImportPastEnd { stream, .. }
            | StoreError::ImportEventMissing { stream, .. } => Some(stream),
            StoreError::Unavailable { .. }
            | StoreError::Damaged { .. }
            | StoreError::Lost { .. }
            | StoreError::FormatChanged
            | StoreError::MigrationsPending { .. }
            | StoreError::ZeroSetting { .. }
            | StoreError::BackupUncreatable { .. }
            | StoreError::TooLarge { .. }
            | StoreError::NewerThanBuild { .. }
            | StoreError::MigrationFailed { .. }
            | StoreError::MigrationChanged { .. }
            | StoreError::MigrationMissing { .. }
            | StoreError::MigrationUnknown { .. }
            | StoreError::MigrationIrreversible { .. }
            | StoreError::BackupExists { .. }
            | StoreError::ImportTargetNotEmpty
            | StoreError::WireNewerThanBuild { .. }
            | StoreError::WireUnknownVersion { .. }
            | StoreError::DeleteNotEnabled
            | StoreError::SuspensionNotFound { .. }
            | StoreError::WireUnrecognised
            | StoreError::Cascade { .. } => None,
        }
    }
}

/// Why a store could not answer, by what mends it (decision 14.164,
/// angzarr-project's `health.md` §5): the `class` arg of
/// [`StoreError::Unavailable`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Unavailability {
    /// Contention, a timeout, a request dropped: it passes. A runtime
    /// reports nothing for it.
    Transient,
    /// The store's medium refuses: full, an I/O error, read-only, a file
    /// that cannot be opened. A runtime is unwritable while it holds (on a
    /// write) or its store unreadable (on a read). It stays ready and is
    /// never restarted for it: a restart frees no disk.
    Unwritable,
}

impl Unavailability {
    /// The class as its arg: `transient` or `unwritable`.
    pub fn as_str(self) -> &'static str {
        match self {
            Unavailability::Transient => "transient",
            Unavailability::Unwritable => "unwritable",
        }
    }
}

/// What to do about a failure: decision 14.37's classes, as whoever holds
/// the failure acts on it. The one recovery of angzarr's crates: a store's
/// error ([`StoreError::recovery`]) and a runtime's alike, each mapping its
/// own errors onto it. Beside the code, never in it: a code names the
/// condition, its recovery says who must act.
///
/// A store error is never [`Business`](Recovery::Business): a conflict or
/// the store unavailable is `Retry`, a malformed request or one naming what
/// does not exist `Invalid`, a discontinuous append or an unreadable event
/// `Bug`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Recovery {
    /// Run it again, with the same identity, in a fresh unit of work: a
    /// write that lost a race, a stale read to re-read and re-decide, a
    /// dependency down for now (a store, a handler, a sidecar). Safe where
    /// a retry starts at deduplication, so work that landed after all is
    /// answered as a duplicate.
    Retry,
    /// The business said no, deliberately: the same request is refused the
    /// same way. Tell the person who made it.
    Business,
    /// The request was malformed, or names what does not exist: the
    /// caller's to fix.
    Invalid,
    /// A bug, damage or a misconfiguration: retrying will not help; an
    /// operator must act.
    Bug,
}

/// An adapter's own failure, captured as data so [`StoreError`] stays
/// `Clone` and `Eq`: the adapter's stable code (its own crate's prefix,
/// `annals-store-sql-io`) and its args, by name. Never its own English
/// (decision 14.37): an adapter maps what its driver reports (an errno, a
/// driver's own code) to args, and the driver's own text, a third-party
/// library's, travels verbatim as the arg `ext_err_txt` inside; the
/// outermost layer may adapt it to what carries or shows it (owner's
/// rulings).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Cause {
    pub code: &'static str,
    pub args: Vec<(&'static str, Arg)>,
}

impl Cause {
    pub fn new(code: &'static str, args: impl IntoIterator<Item = (&'static str, Arg)>) -> Cause {
        Cause {
            code,
            args: args.into_iter().collect(),
        }
    }
}

/// One named argument of an error's message: data, never English.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Arg {
    /// A sequence, a length, a count.
    Uint(u64),
    /// A name, a stream's text form, an id.
    Str(String),
    /// A wrapped cause, rendered in its own right.
    Cause(Cause),
    /// Errors, in the order they happened, each rendered in its own right.
    List(Vec<StoreError>),
}

/// A stream's text form, as its arg: `aggregate/root`, or
/// `aggregate/root@edition`.
fn stream_text(stream: &Cover) -> String {
    let root = stream
        .root
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_default();
    match &stream.edition {
        Some(edition) => format!("{}/{root}@{edition}", stream.aggregate),
        None => format!("{}/{root}", stream.aggregate),
    }
}

fn stream_arg(stream: &Cover) -> Arg {
    Arg::Str(stream_text(stream))
}

impl StoreError {
    /// The message id: kebab-case, starting `angzarr-ports-`, stable, never
    /// reused; or, for what the specification has a key of its own for, that
    /// key, whose message is the specification's.
    pub fn code(&self) -> &'static str {
        match self {
            StoreError::Conflict { .. } => code!("store-conflict"),
            StoreError::PositionMoved { .. } => code!("store-position-moved"),
            StoreError::TooLarge { .. } => code!("store-too-large"),
            StoreError::Discontinuous { .. } => code!("store-discontinuous"),
            StoreError::MalformedStream { .. } => code!("store-malformed-stream"),
            StoreError::Unavailable { .. } => code!("store-unavailable"),
            StoreError::Damaged { .. } => code!("store-damaged"),
            StoreError::Lost { .. } => code!("store-lost"),
            StoreError::FormatChanged => AngzarrReason::StoreFormatChanged.as_str_name(),
            StoreError::MigrationsPending { .. } => AngzarrReason::StoreUpdateNeeded.as_str_name(),
            StoreError::ZeroSetting { .. } => code!("store-zero-setting"),
            StoreError::BackupUncreatable { .. } => code!("store-backup-uncreatable"),
            StoreError::Unreadable { .. } => code!("store-unreadable"),
            StoreError::DeadLetterUnreadable { .. } => code!("store-dead-letter-unreadable"),
            StoreError::NewerThanBuild { .. } => code!("store-newer-than-build"),
            StoreError::MigrationFailed { .. } => code!("store-migration-failed"),
            StoreError::MigrationChanged { .. } => {
                AngzarrReason::StoreBeforeFirstRelease.as_str_name()
            }
            StoreError::MigrationMissing { .. } => code!("store-migration-missing"),
            StoreError::MigrationUnknown { .. } => code!("store-migration-unknown"),
            StoreError::MigrationIrreversible { .. } => {
                code!("store-migration-irreversible")
            }
            StoreError::BackupExists { .. } => code!("store-backup-exists"),
            StoreError::ImportTargetNotEmpty => AngzarrReason::ImportRefused.as_str_name(),
            StoreError::ImportDuplicateRow { .. } => code!("store-import-duplicate-row"),
            StoreError::ImportSnapshotPastHead { .. } => code!("store-import-snapshot-past-head"),
            StoreError::ImportPastEnd { .. } => code!("store-import-past-end"),
            StoreError::ImportEventMissing { .. } => code!("store-import-event-missing"),
            StoreError::WireNewerThanBuild { .. } => code!("store-wire-newer-than-build"),
            StoreError::WireUnrecognised => code!("store-wire-unrecognised"),
            StoreError::WireUnknownVersion { .. } => code!("store-wire-unknown-version"),
            StoreError::DeleteNotEnabled => code!("store-delete-not-enabled"),
            StoreError::SuspensionNotFound { .. } => code!("store-suspension-not-found"),
            StoreError::Cascade { .. } => code!("store-cascade"),
        }
    }

    /// The message's arguments, by name: the same names every time for a
    /// given code.
    pub fn args(&self) -> Vec<(&'static str, Arg)> {
        match self {
            StoreError::Conflict { .. } | StoreError::PositionMoved { .. } => {
                self.refused_write_args()
            }
            StoreError::Discontinuous {
                stream,
                expected,
                found,
            } => vec![
                ("stream", stream_arg(stream)),
                ("expected", Arg::Uint(*expected)),
                ("found", Arg::Uint(*found)),
            ],
            StoreError::MalformedStream { stream } => {
                vec![("stream", stream_arg(stream))]
            }
            StoreError::Unavailable { .. }
            | StoreError::TooLarge { .. }
            | StoreError::Damaged { .. }
            | StoreError::Lost { .. }
            | StoreError::BackupUncreatable { .. } => self.failure_args(),
            StoreError::Unreadable {
                stream,
                sequence,
                reason,
            } => vec![
                ("stream", stream_arg(stream)),
                ("sequence", Arg::Uint(*sequence)),
                ("cause", Arg::Cause(reason.clone())),
            ],
            StoreError::DeadLetterUnreadable { stream, reason } => vec![
                ("stream", stream_arg(stream)),
                ("cause", Arg::Cause(reason.clone())),
            ],
            StoreError::NewerThanBuild { .. }
            | StoreError::MigrationFailed { .. }
            | StoreError::MigrationMissing { .. }
            | StoreError::MigrationUnknown { .. }
            | StoreError::MigrationIrreversible { .. } => self.migration_args(),
            StoreError::ZeroSetting { setting } => {
                vec![("setting", Arg::Str(setting.clone()))]
            }
            StoreError::BackupExists { target } => vec![("target", Arg::Str(target.clone()))],
            StoreError::ImportTargetNotEmpty => {
                vec![("check", Arg::Str("store-not-empty".to_string()))]
            }
            StoreError::MigrationsPending { .. }
            | StoreError::MigrationChanged { .. }
            | StoreError::DeleteNotEnabled
            | StoreError::WireUnrecognised
            | StoreError::FormatChanged => Vec::new(),
            StoreError::ImportDuplicateRow { .. }
            | StoreError::ImportSnapshotPastHead { .. }
            | StoreError::ImportPastEnd { .. }
            | StoreError::ImportEventMissing { .. } => self.import_args(),
            StoreError::SuspensionNotFound { .. } => self.runtime_args(),
            StoreError::WireNewerThanBuild { stamped, build } => vec![
                ("stamped", Arg::Uint(u64::from(*stamped))),
                ("build", Arg::Uint(u64::from(*build))),
            ],
            StoreError::WireUnknownVersion { wire } => {
                vec![("wire", Arg::Uint(u64::from(*wire)))]
            }
            StoreError::Cascade { errors } => vec![("errors", Arg::List(errors.clone()))],
        }
    }

    /// The args of a write refused for a race.
    fn refused_write_args(&self) -> Vec<(&'static str, Arg)> {
        match self {
            StoreError::Conflict {
                stream,
                expected,
                actual,
            } => vec![
                ("stream", stream_arg(stream)),
                ("expected", Arg::Uint(*expected)),
                ("actual", Arg::Uint(*actual)),
            ],
            StoreError::PositionMoved {
                handler,
                stream,
                expected,
                actual,
            } => vec![
                ("handler", Arg::Str(handler.clone())),
                ("stream", stream_arg(stream)),
                ("expected", Arg::Uint(*expected)),
                ("actual", Arg::Uint(*actual)),
            ],
            _ => Vec::new(),
        }
    }

    /// The args of a migration's refusals of a store's ledger.
    /// The args of a failure to answer, by its class (decision 14.164).
    fn failure_args(&self) -> Vec<(&'static str, Arg)> {
        let cause = |cause: &Cause| ("cause", Arg::Cause(cause.clone()));
        match self {
            StoreError::Unavailable { class, cause: of } => {
                vec![("class", Arg::Str(class.as_str().to_string())), cause(of)]
            }
            StoreError::TooLarge { cause: of }
            | StoreError::Damaged { cause: of }
            | StoreError::Lost { cause: of } => vec![cause(of)],
            StoreError::BackupUncreatable { target, cause: of } => {
                vec![("target", Arg::Str(target.clone())), cause(of)]
            }
            _ => Vec::new(),
        }
    }

    fn migration_args(&self) -> Vec<(&'static str, Arg)> {
        match self {
            StoreError::NewerThanBuild { applied, build } => vec![
                ("applied", Arg::Uint(*applied)),
                ("build", Arg::Uint(*build)),
            ],
            StoreError::MigrationFailed { version }
            | StoreError::MigrationMissing { version }
            | StoreError::MigrationUnknown { version }
            | StoreError::MigrationIrreversible { version } => {
                vec![("version", Arg::Uint(*version))]
            }
            _ => Vec::new(),
        }
    }

    /// The args of the runtime store's refusals: a suspension named by
    /// its component, aggregate and stream ([`stream_text`]), the stream empty
    /// for the whole aggregate.
    fn runtime_args(&self) -> Vec<(&'static str, Arg)> {
        match self {
            StoreError::SuspensionNotFound { suspension } => vec![
                ("component", Arg::Str(suspension.component.clone())),
                ("aggregate", Arg::Str(suspension.aggregate.clone())),
                (
                    "stream",
                    Arg::Str(
                        (suspension.stream())
                            .map(|stream| stream_text(&stream.to_cover()))
                            .unwrap_or_default(),
                    ),
                ),
            ],
            _ => Vec::new(),
        }
    }

    /// The args of an import's refusals of a bad file.
    fn import_args(&self) -> Vec<(&'static str, Arg)> {
        match self {
            StoreError::ImportDuplicateRow {
                stream,
                kind,
                place,
            } => vec![
                ("stream", stream_arg(stream)),
                ("kind", Arg::Str(kind.clone())),
                ("place", Arg::Str(place.clone())),
            ],
            StoreError::ImportSnapshotPastHead {
                stream,
                sequence,
                head,
            } => vec![
                ("stream", stream_arg(stream)),
                ("sequence", Arg::Uint(*sequence)),
                ("head", Arg::Uint(*head)),
            ],
            StoreError::ImportPastEnd {
                stream,
                sequence,
                end,
            } => vec![
                ("stream", stream_arg(stream)),
                ("sequence", Arg::Uint(*sequence)),
                ("end", Arg::Uint(*end)),
            ],
            StoreError::ImportEventMissing {
                stream,
                sequence,
                hearer,
            } => vec![
                ("stream", stream_arg(stream)),
                ("sequence", Arg::Uint(*sequence)),
                ("hearer", Arg::Str(hearer.clone())),
            ],
            _ => Vec::new(),
        }
    }

    /// What the caller does about it (a cascade: what about its first).
    pub fn recovery(&self) -> Recovery {
        match self.first() {
            StoreError::Conflict { .. }
            | StoreError::PositionMoved { .. }
            | StoreError::Unavailable { .. }
            | StoreError::Lost { .. }
            | StoreError::FormatChanged => Recovery::Retry,
            StoreError::MigrationsPending { .. }
            | StoreError::ZeroSetting { .. }
            | StoreError::BackupUncreatable { .. } => Recovery::Invalid,
            StoreError::Damaged { .. }
            | StoreError::Discontinuous { .. }
            | StoreError::TooLarge { .. }
            | StoreError::Unreadable { .. }
            | StoreError::DeadLetterUnreadable { .. } => Recovery::Bug,
            StoreError::MalformedStream { .. }
            | StoreError::ImportDuplicateRow { .. }
            | StoreError::ImportSnapshotPastHead { .. }
            | StoreError::ImportPastEnd { .. }
            | StoreError::ImportEventMissing { .. }
            | StoreError::SuspensionNotFound { .. } => Recovery::Invalid,
            StoreError::NewerThanBuild { .. }
            | StoreError::BackupExists { .. }
            | StoreError::ImportTargetNotEmpty
            | StoreError::MigrationUnknown { .. }
            | StoreError::MigrationIrreversible { .. }
            | StoreError::MigrationChanged { .. }
            | StoreError::WireNewerThanBuild { .. }
            | StoreError::DeleteNotEnabled => Recovery::Invalid,
            StoreError::WireUnrecognised | StoreError::WireUnknownVersion { .. } => Recovery::Bug,
            StoreError::MigrationFailed { .. } | StoreError::MigrationMissing { .. } => {
                Recovery::Bug
            }
            // Only an empty cascade, which `then` never builds.
            StoreError::Cascade { .. } => Recovery::Bug,
        }
    }
}

/// The code, then its args (decision 14.37): the key and the map, never
/// English. Text is rendered only where it is displayed, from a Fluent
/// catalog keyed by the code ([`EN_US`](crate::EN_US)).
impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl From<Arg> for coded_diagnostic::Arg {
    fn from(arg: Arg) -> coded_diagnostic::Arg {
        match arg {
            Arg::Uint(n) => coded_diagnostic::Arg::Uint(n),
            Arg::Str(s) => coded_diagnostic::Arg::Str(s),
            Arg::Cause(cause) => coded_diagnostic::Arg::Nested(Box::new(cause)),
            Arg::List(errors) => coded_diagnostic::Arg::List(
                (errors.into_iter())
                    .map(|error| Box::new(error) as Box<dyn coded_diagnostic::Diagnostic>)
                    .collect(),
            ),
        }
    }
}

fn diagnostic_args(args: Vec<(&'static str, Arg)>) -> Vec<(&'static str, coded_diagnostic::Arg)> {
    args.into_iter()
        .map(|(name, arg)| (name, arg.into()))
        .collect()
}

impl coded_diagnostic::Diagnostic for StoreError {
    fn code(&self) -> &str {
        StoreError::code(self)
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        diagnostic_args(StoreError::args(self))
    }
}

/// The adapter's code, then its args: never English.
impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

/// An adapter's cause is a diagnostic of the adapter's own: its code, its
/// args.
impl coded_diagnostic::Diagnostic for Cause {
    fn code(&self) -> &str {
        self.code
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        diagnostic_args(self.args.clone())
    }
}

impl std::error::Error for StoreError {}

/// One of every [`StoreError`] variant, each once: for a table that must
/// answer every one, and for [`diagnostic_samples`](crate::diagnostic_samples).
pub fn store_error_samples() -> Vec<StoreError> {
    let stream = || Cover {
        aggregate: "account".to_string(),
        root: Some(angzarr_proto::v1::Uuid::from_bytes([7; 16])),
        edition: None,
    };
    let io = || Cause::new("angzarr-store-sqlite-io", [("errno", Arg::Uint(5))]);
    vec![
        StoreError::conflict(stream(), 1, 2),
        StoreError::position_moved("ledger-projector", stream(), 1, 3),
        StoreError::TooLarge { cause: io() },
        StoreError::discontinuous(stream(), 2, 3),
        StoreError::malformed_stream(stream()),
        StoreError::transient(io()),
        StoreError::Damaged { cause: io() },
        StoreError::Lost { cause: io() },
        StoreError::FormatChanged,
        StoreError::MigrationsPending { pending: 2 },
        StoreError::ZeroSetting {
            setting: "busy_timeout".to_string(),
        },
        StoreError::BackupUncreatable {
            target: "state.db.pre-3-20261031T000000Z".to_string(),
            cause: io(),
        },
        StoreError::unreadable(stream(), 4, io()),
        StoreError::dead_letter_unreadable(stream(), io()),
        StoreError::NewerThanBuild {
            applied: 6,
            build: 5,
        },
        StoreError::MigrationFailed { version: 3 },
        StoreError::MigrationChanged {
            version: 2,
            name: "editions".to_string(),
        },
        StoreError::MigrationMissing { version: 2 },
        StoreError::MigrationUnknown { version: 7 },
        StoreError::MigrationIrreversible { version: 4 },
        StoreError::BackupExists {
            target: "state.db.pre-3-20261031T000000Z".to_string(),
        },
        StoreError::ImportTargetNotEmpty,
        StoreError::import_duplicate_row(stream(), "position", "h"),
        StoreError::ImportSnapshotPastHead {
            stream: Box::new(stream()),
            sequence: 2,
            head: 2,
        },
        StoreError::ImportPastEnd {
            stream: Box::new(stream()),
            sequence: 3,
            end: 2,
        },
        StoreError::ImportEventMissing {
            stream: Box::new(stream()),
            sequence: 4,
            hearer: "account-summary".to_string(),
        },
        StoreError::WireNewerThanBuild {
            stamped: 2,
            build: 1,
        },
        StoreError::WireUnrecognised,
        StoreError::WireUnknownVersion { wire: 9 },
        StoreError::DeleteNotEnabled,
        crate::runtime_store::Suspension::of_stream(
            crate::stream::StreamRef::main("order", Uuid::from_bytes([7; 16])),
            "order-summary",
        )
        .not_found(),
        StoreError::conflict(stream(), 1, 2).then(StoreError::transient(io())),
    ]
}
