//! Errors, kept apart by whose they are: an aggregate's rejection is for the
//! person who gave the command; a [`Malformed`] book is the caller's; a
//! [`KernelError`] is a fault in delivery, storage or a log, for the
//! operator.
//!
//! Each is a [`Diagnostic`]. A condition the spec keys is coded under its
//! key, verbatim (`ANGZARR_REASON_RETRY_CAP_EXHAUSTED`), its args
//! the key's, and its English is the spec's catalog
//! (`angzarr_proto::REASONS_EN_US`; decision 14.60); every other is coded
//! under the crate's name (`code!("...")`), its messages in
//! `locales/en-US/messages.ftl` ([`EN_US`](crate::EN_US)). A wrapper of another error
//! ([`Failure::Rejected`], [`Failure::Kernel`], [`StepError`],
//! [`KernelError::Malformed`], [`KernelError::Replay`],
//! [`KernelError::Store`], [`KernelError::Router`], [`UpcastError::Payload`])
//! is that error's diagnostic. The store's errors are angzarr-ports'
//! `StoreError`, shared with angzarr: [`KernelError::Store`] forwards its
//! `angzarr-ports-*` code and args unchanged, rendered from angzarr-ports'
//! own catalog. Every error about a payload names its type URL; a stream
//! is named as `aggregate/root`, with `@edition` outside the main timeline.

use std::fmt;

use angzarr_ports::StoreError;
use angzarr_proto::v1::{Cover, EventBook, EventRef, Uuid};
use coded_diagnostic::{code, Arg, Diagnostic, Report};

use super::check::Malformed;
use super::route::SpecKey;
use super::store::DeadLetter;

/// Why a command, or a step its chain set off, failed.
#[derive(Clone, PartialEq, Debug)]
pub enum Failure<R> {
    /// The aggregate refused it, deliberately, with one of its command's
    /// declared typed refusals (decision 14.124): no status, the business's
    /// answer. Nothing was staged, appended or applied. Internal to the
    /// chain: the public verbs answer it as [`Answer::Refused`](super::Answer::Refused).
    Rejected(R),
    /// A step further down the chain failed ([`Downstream`]). Boxed, so a
    /// host's `Result<_, Failure<_>>` stays under clippy's
    /// `result_large_err` bound (128 bytes).
    Downstream(Box<Downstream>),
    /// The book was malformed, or the kernel or the store failed at the
    /// originating stream, its write included (a conflict). Nothing was
    /// committed, but for a SIMPLE call's named projector that failed
    /// ([`KernelError::SyncProjectionFailed`]): its decision committed.
    Kernel(KernelError),
    /// The chain COMMITTED, then generated projectors (run after the
    /// commit and awaited) failed: each `(projector, error)` in
    /// `failures`, in registration order; a failing projector does not
    /// stop the others. `committed` is what the chain appended, every
    /// stream's book: those events stay committed. Its recovery is
    /// [`Recovery::Retry`]: a retry is answered DUPLICATE. `dead_letters`
    /// are the letters the chain's steps and its projectors wrote.
    Projection {
        committed: Vec<EventBook>,
        failures: Vec<(String, Report)>,
        dead_letters: Vec<DeadLetter>,
    },
}

/// A step further down the chain that failed: a policy's command rejected
/// by its target, a malformed policy book, a gap, a chain too deep, a store
/// that failed a step's write. `path` runs from the first policy step to
/// the one that failed. Every step before it stays committed, the
/// originating command's included; the failed step wrote nothing but,
/// where it was refused, its position past it. `dead_letters` are the
/// letters the chain's steps wrote ([`Failure::dead_letters`]).
#[derive(Clone, PartialEq, Debug)]
pub struct Downstream {
    pub path: Vec<Step>,
    pub error: StepError,
    pub dead_letters: Vec<DeadLetter>,
}

/// One step of a command chain: a policy's command delivered to `stream`,
/// caused by `cause`. Policies are pure, so the step's command is the
/// policy's output for that cause, recomputable from the log.
#[derive(Clone, PartialEq, Debug)]
pub struct Step {
    pub stream: Cover,
    pub cause: EventRef,
}

/// Why a step down the chain failed.
#[derive(Clone, PartialEq, Debug)]
pub enum StepError {
    /// The target's decide rejected the command: its rejection, as a
    /// report.
    Rejected(Report),
    /// A kernel fault at that step. A malformed policy book is a bug here,
    /// not the caller's: it is also written to the dead-letter log.
    Kernel(KernelError),
    /// The policy itself failed: its `on_event` or its `on_refused` (its
    /// ReactToRefusal callback) answered an error, or a marked event did not decode. A defect, never a business refusal: policies react to
    /// events the application's own aggregates recorded, so an error is a
    /// bug. Its report (code and args) is the `cause` of the dead letter's
    /// reason, `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`, and the
    /// policy's position does as its failure setting says
    /// ([`OnHandlerFailure`](super::OnHandlerFailure)).
    PolicyFailed(Report),
}

/// A fault outside any aggregate's rules. Each `stream` is boxed, so a
/// host's `Result<_, KernelError>`, and a [`Failure`] carrying one, stays
/// under clippy's `result_large_err` bound (128 bytes).
#[derive(Clone, PartialEq, Debug)]
pub enum KernelError {
    /// The book was refused at step 1, before anything else ran.
    Malformed(Malformed),
    /// The kernel gave up on a command that lost a race at its write to
    /// another write to the same stream, every time, until the race re-run
    /// cap ([`OnRetryable::max_race_runs`](super::OnRetryable::max_race_runs);
    /// docs/design/pipeline.md §4): each run decided again on the new
    /// head, and a command with an expected sequence refused on its
    /// re-run instead. `attempts` is how many times business code ran,
    /// `cap` the limit reached. Nothing is persisted; a policy's step is
    /// dead-lettered under this error, and a command its caller waits for
    /// is the caller's (owner ruling, 2026-10-31). angzarr's ABORTED
    /// `ANGZARR_REASON_RETRY_CAP_EXHAUSTED`: a transient race its caller
    /// re-reads and resends (C-1011). A fact at the cap is answered so,
    /// never dead-lettered (decision 14.120).
    RetryCapExhausted {
        stream: Box<Cover>,
        attempts: u32,
        cap: u32,
    },
    /// The handler of `stream`'s aggregate answered reporting rules version
    /// `reported`, not `registered`, the version its aggregate is registered
    /// at (`HandleResponse.rules_version`, C-0558): a handler bug, refused
    /// with nothing persisted, and dead-lettered as every handler bug is.
    /// angzarr's INTERNAL, `ANGZARR_REASON_RULES_VERSION_MISMATCH`
    /// (decision 14.56), its `component` the stream's aggregate, with
    /// `registered` and `reported`.
    RulesVersionMismatch {
        stream: Box<Cover>,
        registered: String,
        reported: String,
    },
    /// The handler of `stream`'s aggregate answered a state of type
    /// `state_type`, not `registered`, the state type its aggregate is
    /// registered with (C-0818; decision 14.102): a handler bug, refused
    /// with nothing persisted, and dead-lettered. angzarr's INTERNAL,
    /// `ANGZARR_REASON_STATE_TYPE_MISMATCH`, its `component` the stream's
    /// aggregate.
    StateTypeMismatch {
        stream: Box<Cover>,
        registered: String,
        state_type: String,
    },
    /// A command's or fact's payload type that the aggregate does not decode,
    /// after the upcaster: refused naming its type URL (angzarr's
    /// INVALID_ARGUMENT). Found at step 5, after deduplication.
    UnknownType {
        stream: Box<Cover>,
        type_url: String,
    },
    /// A command's or fact's payload that decodes as a type the aggregate
    /// reads, but is not a valid value of it (a required field absent, an
    /// undefined enum value): the sender's to fix, as `UnknownType` is.
    InvalidPayload {
        stream: Box<Cover>,
        type_url: String,
        reason: Report,
    },
    /// A command's or fact's upcast rule failed.
    Upcast {
        stream: Box<Cover>,
        error: UpcastError,
    },
    /// A book or a log for `stream` was given to an `expected` aggregate's
    /// code.
    WrongAggregate {
        stream: Box<Cover>,
        expected: &'static str,
    },
    /// A dispatch from before a resumed stream's snapshot: those events are
    /// not held.
    BeforeSnapshot {
        stream: Box<Cover>,
        first: u64,
    },
    /// A stored stream of `aggregate` was replayed, resumed or dispatched, or
    /// its typed step run, but the registry does not hold `aggregate`: the
    /// application did not register it. A misconfiguration, unlike an
    /// incoming book for an unregistered aggregate
    /// ([`Malformed::UnknownAggregate`], the caller's):
    /// `ANGZARR_REASON_AGGREGATE_NOT_REGISTERED` (decision 14.157).
    UnregisteredAggregate {
        aggregate: String,
    },
    /// Event `sequence` of `stream` is stored but cannot be replayed as a
    /// current event: a payload type nothing upcasts or decodes (replay is
    /// strict), or bytes that do not decode as it. `reason` names what
    /// could not be read (the type URL). A bug or a missing upcaster.
    Unreadable {
        stream: Box<Cover>,
        sequence: u64,
        reason: Report,
    },
    /// Event `sequence` of `stream`, delivered to a subscription on a bus,
    /// waits on event `missing`, which no source has, past the retry cap:
    /// its delivery is dead-lettered and the stream held, never skipped.
    PredecessorMissing {
        stream: Box<Cover>,
        sequence: u64,
        missing: u64,
    },
    /// The registry holds `process_manager`, whose outputs go through the
    /// store's outbox, written with its events and position (decision
    /// 14.118), and the store keeps none: the call is refused before
    /// anything runs. A misconfiguration, never run without one:
    /// `ANGZARR_REASON_STORE_NO_OUTBOX`, naming the process manager as its
    /// `component` (decision 14.157).
    ProcessManagerWithoutOutbox {
        process_manager: String,
    },
    Replay(ReplayError),
    /// The store's own error, angzarr-ports' (codes `angzarr-ports-*`). On
    /// the wire ([`KernelError::as_coded`]) a store that could not answer
    /// is `ANGZARR_REASON_STORE_UNAVAILABLE`, UNAVAILABLE (decision 14.51).
    Store(StoreError),
    /// angzarr-router refused the input or a policy's answer: its
    /// `CodedError`, whose `code` (SCREAMING_SNAKE, angzarr's `ErrorInfo`
    /// reason) is this error's `reason`; or one of the kernel's own spec
    /// keys answered in the router's shape (an edition stream not forked,
    /// `ANGZARR_REASON_EDITION_NOT_FORKED`). A typed refusal is
    /// never this ([`Failure::Rejected`]); under a business status it is
    /// the framework's refusal, answered to a client and never a policy's
    /// ReactToRefusal; under INTERNAL a bug; under ABORTED the coordinator's
    /// own (a handler's own ABORTED is taken as its bug).
    Router(angzarr_router::error::CodedError),
    /// The aggregate's handler could not be reached (a remote handler whose
    /// process is not running, or whose transport failed: its
    /// `ANGZARR_REASON_HANDLER_UNAVAILABLE`, UNAVAILABLE). Nothing ran
    /// and nothing was written:
    /// run it again, as a catch-up
    /// ([`Kernel::catch_up`](super::Kernel::catch_up)) does for a policy's
    /// step.
    HandlerUnavailable {
        stream: Box<Cover>,
        cause: String,
    },
    /// A SIMPLE call ([`Kernel::handle_sync`](super::Kernel::handle_sync))
    /// named no projector to wait for: refused before anything ran.
    /// angzarr's INVALID_ARGUMENT, `ANGZARR_REASON_SYNC_NO_PROJECTORS`
    /// (decision 14.107: a caller that waits for none calls Handle).
    SyncNoProjectors,
    /// A SIMPLE call named `projector`, which is not registered for the
    /// events of the command's `aggregate` (an unknown name included): refused
    /// before anything ran. angzarr's INVALID_ARGUMENT,
    /// `ANGZARR_REASON_SYNC_PROJECTOR_NOT_SUBSCRIBED`.
    SyncProjectorNotSubscribed {
        aggregate: String,
        projector: String,
    },
    /// A SIMPLE call's named `projector` failed to project the events of
    /// `stream` the command committed, or was still running when the
    /// call's deadline passed: `cause` its failure's key, or
    /// [`DeadlinePassed`](super::DeadlinePassed). The decision stays
    /// committed; the call is answered with no projection at all, and is
    /// never dead-lettered: its caller resends it with the same command id,
    /// a DUPLICATE that waits on the projectors again (decision 14.105).
    /// angzarr's UNAVAILABLE, `ANGZARR_REASON_SYNC_PROJECTION_FAILED`.
    SyncProjectionFailed {
        stream: Box<Cover>,
        projector: String,
        cause: Report,
    },
    /// `projector`, which keeps its own position (decision 14.172), did not
    /// say where it is: it could not open its store, or its query failed,
    /// `cause` its own failure. Nothing is handed to it until it answers,
    /// and its silence is never read as "never seen". angzarr's
    /// UNAVAILABLE, `ANGZARR_REASON_PROJECTOR_POSITION_UNANSWERED`.
    PositionUnanswered {
        projector: String,
        cause: Report,
    },
}

/// Why a log could not be replayed.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ReplayError {
    /// The page at `index` claims sequence `found`.
    OutOfSequence { index: usize, found: u64 },
    /// Event `sequence` was recorded before the event before it.
    RecordedBackwards { sequence: u64 },
    /// Event `sequence`'s `EventMeta` lacks `field` (`causation`,
    /// `correlation_id` or `recorded_at`), or holds it malformed: every
    /// recorded event has all three.
    IncompleteMeta { sequence: u64, field: &'static str },
    /// The log is `found`'s, given to an `expected` aggregate's code.
    WrongAggregate {
        found: String,
        expected: &'static str,
    },
}

/// A payload that is not one of the types an aggregate decodes.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum PayloadError {
    /// No decoder for this type URL: not a current type of the aggregate's
    /// (strict: never skipped).
    UnknownType { type_url: String },
    /// The type is known, but its bytes do not decode as it.
    Decode {
        type_url: String,
        error: prost::DecodeError,
    },
    /// The bytes decode, but the message is not a valid aggregate value: a
    /// required field absent, an enum value the aggregate does not define
    /// ([`WireError`](super::WireError)), or a state's own invariant.
    Invalid { type_url: String, reason: Report },
}

/// An upcast rule that failed on one payload.
#[derive(Clone, PartialEq, Debug)]
pub enum UpcastError {
    /// The rule could not read its input.
    Payload(PayloadError),
    /// The rule from `source` failed for the aggregate's own reason.
    Rule { source: String, error: Report },
    /// The upcaster sidecar could not be reached, or answered under a
    /// retryable status (decision 14.39): what needs upcasting waits, and
    /// a caller is answered UNAVAILABLE, to retry. `cause` is why, as the
    /// sidecar's port reported it.
    Unavailable { cause: Report },
    /// The upcaster answered keys that are not exactly the payloads asked:
    /// for a stream's pages, each page's sequence once; for a lone payload,
    /// one payload keyed `NoSequence` (docs/design/upcasting.md §5 and §6:
    /// a rule bug, with no spec key of its own). A split is answered whole:
    /// parts 0, 1, ... with the count on part 0 alone (decision 14.123).
    AnswerKeys,
    /// The rules split a payload of `source` where none can be split: a
    /// lone payload, a command's or a fact's, into `parts` (it has no
    /// sequence to split under, decision 14.97), or any payload into no
    /// parts (which would drop a stored event; a merge is deferred,
    /// upcasting.md §7). A rule bug.
    LoneSplit { source: String, parts: usize },
    /// The upcaster answered a payload of type `from_type` with one of type
    /// `answered`, which its rules do not produce from it (`from_type`
    /// unchanged among them): the upcaster's rule bug, as a mis-keyed
    /// answer is (decision 14.155; upcasting.md §5 and §8), with no spec
    /// key of its own.
    AnswerType { from_type: String, answered: String },
}

/// An upcaster sidecar that holds no checked description yet, or no
/// longer: it counts as unreachable until it is described (decision
/// 14.155), the cause of [`UpcastError::Unavailable`].
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct UpcasterUndescribed {
    /// The aggregate whose payloads it upcasts.
    pub aggregate: String,
}

impl fmt::Display for UpcasterUndescribed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for UpcasterUndescribed {}

impl Diagnostic for UpcasterUndescribed {
    fn code(&self) -> &str {
        code!("upcaster-undescribed")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("aggregate", self.aggregate.as_str().into())]
    }
}

/// What to do about a failure: angzarr's one recovery (angzarr-ports'),
/// which a store's error shares. The kernel retries a step's
/// [`Recovery::Retry`] itself, with backoff, up to a cap, then dead-letters
/// it ([`OnRetryable`](super::OnRetryable)); the others it never retries.
/// Here, `Retry` is a store conflict, a stale or unresolved command (re-read
/// and re-issue against the new head), the store unavailable, a handler that
/// could not be reached or answered under a retryable status, a gap (catch
/// the target up first); `Business` a rejection, at the origin or
/// downstream; `Invalid` a malformed book or a payload type the aggregate does
/// not decode (angzarr's INVALID_ARGUMENT); `Bug` a malformed policy book, a
/// handler's bug or panic (a status of the bug class: INTERNAL, UNKNOWN,
/// DATA_LOSS), the router's own error on malformed input, a discontinuous
/// append, a key of the wrong aggregate, a chain too deep, unknown rules, a log
/// that does not replay, an event the store cannot read back.
pub use angzarr_ports::Recovery;

impl<R> Failure<R> {
    /// The dead letters the call wrote before it failed, whole and keyed
    /// as the store keeps them (owner ruling Q5): what its steps with no
    /// caller left gave up on. None for [`Failure::Rejected`] and
    /// [`Failure::Kernel`]: the command itself failed, and a command its
    /// caller waits for is answered, never dead-lettered here.
    pub fn dead_letters(&self) -> &[DeadLetter] {
        match self {
            Failure::Downstream(downstream) => &downstream.dead_letters,
            Failure::Projection { dead_letters, .. } => dead_letters,
            Failure::Rejected(_) | Failure::Kernel(_) => &[],
        }
    }

    pub fn recovery(&self) -> Recovery {
        match self {
            Failure::Rejected(_) => Recovery::Business,
            Failure::Downstream(downstream) => downstream.error.recovery(),
            Failure::Kernel(error) => error.recovery(),
            Failure::Projection { .. } => Recovery::Retry,
        }
    }
}

impl StepError {
    pub fn recovery(&self) -> Recovery {
        match self {
            StepError::Rejected(_) => Recovery::Business,
            StepError::PolicyFailed(_) => Recovery::Bug,
            StepError::Kernel(KernelError::Malformed(_)) => Recovery::Bug,
            StepError::Kernel(error) => error.recovery(),
        }
    }
}

impl KernelError {
    /// This error as the coordinator answers it on the wire, in the
    /// router's shape: its reason key, its args as metadata, and its
    /// status; `None` for an error that is not one of the coordinator's
    /// answers. A variant whose code is a spec key (decision 14.60) goes
    /// out as itself, under the status its key's option declares (decision
    /// 14.65): a command given up at the race re-run cap, a fact
    /// dead-lettered, a response of another rules version or state type
    /// and a chain too deep INTERNAL; a handler that could not be reached
    /// UNAVAILABLE (decision 14.49). The store failing to answer is
    /// `ANGZARR_REASON_STORE_UNAVAILABLE` (the store's failure its
    /// `cause`), its connection lost for good `ANGZARR_REASON_STORE_LOST`
    /// (UNAVAILABLE) and its content damaged `ANGZARR_REASON_STORE_DAMAGED`
    /// (DATA_LOSS) (decision 14.164), and an upcaster sidecar that could not be reached
    /// `ANGZARR_REASON_UPCASTER_UNAVAILABLE` (`aggregate` and `cause`), each
    /// UNAVAILABLE, so that when the retries are spent the key is what is
    /// reported (decision 14.51).
    pub fn as_coded(&self) -> Option<angzarr_router::error::CodedError> {
        if let Some(coded) = self.forwarded() {
            return Some(coded);
        }
        let CodedAs::Spec(key) = self.coded_as() else {
            return None;
        };
        Some(super::route::spec_coded(key, super::route::flat_args(self)))
    }

    /// The store's and the upcaster sidecar's failures the coordinator
    /// answers under its own keys: their own codes are angzarr-ports' and
    /// the kernel's, a level below the condition the coordinator reports.
    /// The store and the sidecar unavailable are UNAVAILABLE; a write to a
    /// stream its edition does not hold (a fork whose parent holds no fork
    /// of the stream, decision 14.142) is the not-forked rule's key,
    /// FAILED_PRECONDITION, naming the stream and its edition.
    fn forwarded(&self) -> Option<angzarr_router::error::CodedError> {
        use angzarr_proto::v1::reason_args as args;
        use angzarr_proto::v1::AngzarrReason;
        let (reason, extras): (_, Vec<(String, String)>) = match self {
            KernelError::Store(error) => {
                let (reason, extras) = store_forwarded(error.first())?;
                let coded = super::route::spec_coded(reason, extras);
                let grpc = coded.grpc;
                return Some(coded.with_errors(cascaded(error, grpc)));
            }
            KernelError::Upcast {
                stream,
                error: error @ UpcastError::Unavailable { .. },
            } => (
                AngzarrReason::UpcasterUnavailable,
                std::iter::once((args::AGGREGATE.to_string(), stream.aggregate.clone()))
                    .chain(super::route::flat_args(error))
                    .collect(),
            ),
            _ => return None,
        };
        Some(super::route::spec_coded(reason, extras))
    }

    /// What this error is coded under: the spec key a condition the spec
    /// keys travels as (decision 14.60), whose status its option declares
    /// (decision 14.65); angzarr-embedded's own code; or the code of the
    /// error it wraps.
    fn coded_as(&self) -> CodedAs<'_> {
        use angzarr_proto::v1::AngzarrReason as K;
        use CodedAs::{Own, Spec, Wrapped};
        match self {
            KernelError::RetryCapExhausted { .. } => Spec(K::RetryCapExhausted),
            KernelError::RulesVersionMismatch { .. } => Spec(K::RulesVersionMismatch),
            KernelError::StateTypeMismatch { .. } => Spec(K::StateTypeMismatch),
            KernelError::HandlerUnavailable { .. } => Spec(K::HandlerUnavailable),
            KernelError::SyncNoProjectors => Spec(K::SyncNoProjectors),
            KernelError::SyncProjectorNotSubscribed { .. } => Spec(K::SyncProjectorNotSubscribed),
            KernelError::SyncProjectionFailed { .. } => Spec(K::SyncProjectionFailed),
            KernelError::PositionUnanswered { .. } => Spec(K::ProjectorPositionUnanswered),
            KernelError::UnknownType { .. } => Own(code!("unknown-type")),
            KernelError::InvalidPayload { .. } => Own(code!("invalid-payload")),
            KernelError::Upcast { .. } => Own(code!("upcast")),
            KernelError::WrongAggregate { .. } => Own(code!("wrong-aggregate")),
            KernelError::BeforeSnapshot { .. } => Own(code!("before-snapshot")),
            KernelError::UnregisteredAggregate { .. } => Spec(K::AggregateNotRegistered),
            KernelError::Unreadable { .. } => Own(code!("unreadable")),
            KernelError::PredecessorMissing { .. } => Own(code!("predecessor-missing")),
            KernelError::ProcessManagerWithoutOutbox { .. } => Spec(K::StoreNoOutbox),
            KernelError::Malformed(m) => Wrapped(m.code()),
            KernelError::Replay(error) => Wrapped(error.code()),
            KernelError::Store(error) => Wrapped(error.code()),
            KernelError::Router(error) => Wrapped(&error.code),
        }
    }

    pub fn recovery(&self) -> Recovery {
        match self {
            KernelError::Malformed(_)
            | KernelError::UnknownType { .. }
            | KernelError::InvalidPayload { .. }
            | KernelError::SyncNoProjectors
            | KernelError::SyncProjectorNotSubscribed { .. } => Recovery::Invalid,
            KernelError::Store(error) => error.recovery(),
            KernelError::Router(error) => router_recovery(error),
            // ABORTED: a transient race its caller re-reads and resends
            // (C-1011).
            KernelError::HandlerUnavailable { .. }
            | KernelError::RetryCapExhausted { .. }
            | KernelError::SyncProjectionFailed { .. }
            | KernelError::PositionUnanswered { .. }
            | KernelError::Upcast {
                error: UpcastError::Unavailable { .. },
                ..
            } => Recovery::Retry,
            KernelError::Upcast { .. }
            | KernelError::RulesVersionMismatch { .. }
            | KernelError::StateTypeMismatch { .. }
            | KernelError::WrongAggregate { .. }
            | KernelError::BeforeSnapshot { .. }
            | KernelError::UnregisteredAggregate { .. }
            | KernelError::Unreadable { .. }
            | KernelError::PredecessorMissing { .. }
            | KernelError::ProcessManagerWithoutOutbox { .. }
            | KernelError::Replay(_) => Recovery::Bug,
        }
    }
}

/// A store's error as a report: angzarr-ports' code and args, as
/// [`KernelError::Store`] forwards them.
/// A store's failure to answer as its key's args: its `cause` alone,
/// flattened, never the `class` the runtime reads (decision 14.164).
/// The spec key and args a store's `error` (a cascade's first, the cause)
/// is forwarded under, if it is one the coordinator answers: a write to a
/// stream its edition does not hold, naming the stream and its edition;
/// the store unable to answer (decision 14.164), for contention or its
/// medium, lost for good, or damaged, its cause.
fn store_forwarded(
    error: &StoreError,
) -> Option<(angzarr_proto::v1::AngzarrReason, Vec<(String, String)>)> {
    use angzarr_proto::v1::reason_args as args;
    use angzarr_proto::v1::AngzarrReason;
    let reason = match error {
        StoreError::EditionNotForked { stream } => {
            let edition = stream.edition.clone().unwrap_or_default();
            return Some((
                AngzarrReason::EditionNotForked,
                vec![
                    (args::STREAM.to_string(), cover_text(stream)),
                    (args::EDITION.to_string(), edition),
                ],
            ));
        }
        StoreError::Unavailable { .. } => AngzarrReason::StoreUnavailable,
        StoreError::Lost { .. } => AngzarrReason::StoreLost,
        StoreError::Damaged { .. } => AngzarrReason::StoreDamaged,
        _ => return None,
    };
    Some((reason, store_cause_args(error)))
}

/// A cascade's every error, in order, each coded as it is alone under
/// `grpc`, so a failure in the first's wake (its rollback's) is answered
/// too; none for an error alone.
fn cascaded(
    error: &StoreError,
    grpc: angzarr_router::error::GrpcCode,
) -> Vec<angzarr_router::error::CodedError> {
    use super::diagnostic::DiagnosticToWire;
    match error {
        StoreError::Cascade { errors } => (errors.iter())
            .map(|error| {
                angzarr_router::error::CodedError::from_diagnostic(
                    grpc,
                    &store_report(error).to_wire(),
                )
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn store_cause_args(error: &StoreError) -> Vec<(String, String)> {
    (super::route::flat_args(&store_report(error)).into_iter())
        .filter(|(name, _)| name != "class")
        .collect()
}

fn store_report(error: &StoreError) -> Report {
    store_args(error)
        .into_iter()
        .fold(Report::new(error.code()), |report, (name, arg)| {
            report.arg(name, arg)
        })
}

/// A stream as an error names it: `aggregate/root`, then `@edition` outside
/// the main timeline.
pub(crate) fn cover_text(cover: &Cover) -> String {
    let root = cover.root.as_ref().map(Uuid::to_string).unwrap_or_default();
    match &cover.edition {
        Some(edition) => format!("{}/{root}@{edition}", cover.aggregate),
        None => format!("{}/{root}", cover.aggregate),
    }
}

fn stream(cover: &Cover) -> Arg {
    cover_text(cover).into()
}

// ---------------------------------------------------------------- Failure

impl<R: Diagnostic> fmt::Display for Failure<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl<R: Diagnostic> Diagnostic for Failure<R> {
    fn code(&self) -> &str {
        match self {
            Failure::Rejected(rejection) => rejection.code(),
            Failure::Downstream(_) => code!("downstream"),
            Failure::Kernel(error) => error.code(),
            Failure::Projection { .. } => code!("projection-failed"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            Failure::Rejected(rejection) => rejection.args(),
            Failure::Downstream(downstream) => vec![
                ("depth", downstream.path.len().into()),
                ("error", Arg::nested(&downstream.error)),
            ],
            Failure::Kernel(error) => error.args(),
            Failure::Projection { failures, .. } => {
                let mut args = vec![("failures", failures.len().into())];
                if let Some((projector, error)) = failures.first() {
                    args.push(("projector", projector.as_str().into()));
                    args.push(("error", Arg::nested(error)));
                }
                args
            }
        }
    }
}

impl fmt::Display for StepError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for StepError {
    fn code(&self) -> &str {
        match self {
            StepError::Rejected(rejection) | StepError::PolicyFailed(rejection) => rejection.code(),
            StepError::Kernel(error) => error.code(),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            StepError::Rejected(rejection) | StepError::PolicyFailed(rejection) => rejection.args(),
            StepError::Kernel(error) => error.args(),
        }
    }
}

// ---------------------------------------------------------------- KernelError

/// A store's error, as the kernel forwards it.
impl From<StoreError> for KernelError {
    fn from(error: StoreError) -> KernelError {
        KernelError::Store(error)
    }
}

/// A store lost for good, as the kernel forwards it, is lost to the bus
/// too: the bus ends its serve on it rather than retry it in place
/// (decision 14.164).
impl angzarr_bus::Lost for KernelError {
    fn is_lost(&self) -> bool {
        matches!(self, KernelError::Store(error) if angzarr_bus::Lost::is_lost(error))
    }
}

impl KernelError {
    /// The cause of the store lost for good this is (decision 14.164), if
    /// it is one.
    pub(crate) fn lost_cause(&self) -> Option<&angzarr_ports::Cause> {
        match self {
            KernelError::Store(error) => match error.first() {
                StoreError::Lost { cause } => Some(cause),
                _ => None,
            },
            _ => None,
        }
    }
}

impl<R> Failure<R> {
    /// The cause of the store lost for good this failure met (decision
    /// 14.164), at the originating stream or in a step down the chain, if
    /// it met one.
    pub(crate) fn lost_cause(&self) -> Option<&angzarr_ports::Cause> {
        match self {
            Failure::Kernel(error) => error.lost_cause(),
            Failure::Downstream(downstream) => match &downstream.error {
                StepError::Kernel(error) => error.lost_cause(),
                StepError::Rejected(_) | StepError::PolicyFailed(_) => None,
            },
            Failure::Rejected(_) | Failure::Projection { .. } => None,
        }
    }
}

impl fmt::Display for KernelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

/// A variant the spec keys is coded under its key, verbatim, with exactly
/// the args its `(io.angzarr.v1.reason)` option declares (decision 14.60);
/// the router's error under the key it answered, its metadata the args; a
/// store's error under angzarr-ports' code; every other under
/// angzarr-embedded's own.
impl Diagnostic for KernelError {
    fn code(&self) -> &str {
        match self.coded_as() {
            CodedAs::Spec(key) => key.key(),
            CodedAs::Own(code) | CodedAs::Wrapped(code) => code,
        }
    }

    /// The stream the error names first, then what else it names
    /// ([`KernelError::named_stream`], [`KernelError::details`]).
    fn args(&self) -> Vec<(&str, Arg)> {
        let named = self
            .named_stream()
            .map(|s| (angzarr_proto::v1::reason_args::STREAM, stream(s)));
        named.into_iter().chain(self.details()).collect()
    }
}

impl KernelError {
    /// The stream this error names first among its args: every error that
    /// concerns one stream, coded under a spec key that declares `stream`
    /// (decision 14.65) or under angzarr-embedded's own code.
    fn named_stream(&self) -> Option<&Cover> {
        match self {
            KernelError::RetryCapExhausted { stream, .. }
            | KernelError::RulesVersionMismatch { stream, .. }
            | KernelError::StateTypeMismatch { stream, .. }
            | KernelError::UnknownType { stream, .. }
            | KernelError::InvalidPayload { stream, .. }
            | KernelError::Upcast { stream, .. }
            | KernelError::WrongAggregate { stream, .. }
            | KernelError::BeforeSnapshot { stream, .. }
            | KernelError::Unreadable { stream, .. }
            | KernelError::PredecessorMissing { stream, .. }
            | KernelError::HandlerUnavailable { stream, .. }
            | KernelError::SyncProjectionFailed { stream, .. } => Some(stream),
            KernelError::Malformed(_)
            | KernelError::SyncNoProjectors
            | KernelError::SyncProjectorNotSubscribed { .. }
            | KernelError::UnregisteredAggregate { .. }
            | KernelError::ProcessManagerWithoutOutbox { .. }
            | KernelError::PositionUnanswered { .. }
            | KernelError::Replay(_)
            | KernelError::Store(_)
            | KernelError::Router(_) => None,
        }
    }

    /// The args after its stream: a spec key's as its option declares
    /// them, angzarr-embedded's own as its catalog does, a wrapped error's
    /// its own.
    fn details(&self) -> Vec<(&str, Arg)> {
        use angzarr_proto::v1::reason_args as args;
        match self {
            KernelError::Malformed(m) => m.args(),
            KernelError::RetryCapExhausted { attempts, cap, .. } => vec![
                (args::ATTEMPTS, (*attempts).into()),
                (args::CAP, (*cap).into()),
            ],
            KernelError::RulesVersionMismatch {
                stream: s,
                registered,
                reported,
            } => vec![
                (args::COMPONENT, s.aggregate.as_str().into()),
                (args::REGISTERED, registered.as_str().into()),
                (args::REPORTED, reported.as_str().into()),
            ],
            KernelError::StateTypeMismatch {
                stream: s,
                registered,
                state_type,
            } => vec![
                (args::COMPONENT, s.aggregate.as_str().into()),
                (args::REGISTERED, registered.as_str().into()),
                (args::STATE_TYPE, state_type.as_str().into()),
            ],
            KernelError::UnknownType { type_url, .. } => {
                vec![("type_url", type_url.as_str().into())]
            }
            KernelError::InvalidPayload {
                type_url, reason, ..
            } => vec![
                ("type_url", type_url.as_str().into()),
                ("reason", Arg::nested(reason)),
            ],
            KernelError::Upcast { error, .. } => vec![("error", Arg::nested(error))],
            KernelError::WrongAggregate { expected, .. } => vec![("expected", (*expected).into())],
            KernelError::BeforeSnapshot { first, .. } => vec![("first", (*first).into())],
            KernelError::UnregisteredAggregate { aggregate } => {
                vec![(args::AGGREGATE, aggregate.as_str().into())]
            }
            KernelError::Replay(error) => error.args(),
            KernelError::Unreadable {
                sequence, reason, ..
            } => vec![
                ("sequence", (*sequence).into()),
                ("reason", Arg::nested(reason)),
            ],
            KernelError::PredecessorMissing {
                sequence, missing, ..
            } => vec![
                ("sequence", (*sequence).into()),
                ("missing", (*missing).into()),
            ],
            KernelError::ProcessManagerWithoutOutbox { process_manager } => {
                vec![(args::COMPONENT, process_manager.as_str().into())]
            }
            KernelError::Store(error) => store_args(error),
            KernelError::Router(error) => error
                .extras
                .iter()
                .map(|(name, value)| (name.as_str(), Arg::Str(value.clone())))
                .collect(),
            KernelError::HandlerUnavailable { stream: s, cause } => vec![
                (args::AGGREGATE, s.aggregate.as_str().into()),
                (args::CAUSE, cause.as_str().into()),
            ],
            KernelError::SyncNoProjectors => Vec::new(),
            KernelError::SyncProjectorNotSubscribed {
                aggregate,
                projector,
            } => vec![
                (args::AGGREGATE, aggregate.as_str().into()),
                (args::PROJECTOR, projector.as_str().into()),
            ],
            KernelError::SyncProjectionFailed {
                projector, cause, ..
            } => vec![
                (args::PROJECTOR, projector.as_str().into()),
                (args::CAUSE, Arg::nested(cause)),
            ],
            KernelError::PositionUnanswered { projector, cause } => vec![
                (args::COMPONENT, projector.as_str().into()),
                (args::CAUSE, Arg::nested(cause)),
            ],
        }
    }
}

/// What a [`KernelError`] is coded under ([`KernelError::coded_as`]).
enum CodedAs<'a> {
    /// A spec key, verbatim: the condition the spec keys.
    Spec(angzarr_proto::v1::AngzarrReason),
    /// angzarr-embedded's own code.
    Own(&'static str),
    /// The code of the error the variant wraps.
    Wrapped(&'a str),
}

/// The four classes of error (decision 14.37), decided by gRPC status
/// alone, and by the kernel itself (decision 14.42): the router answers a
/// status and a key and never classifies.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Class {
    /// FAILED_PRECONDITION, INVALID_ARGUMENT, NOT_FOUND, ALREADY_EXISTS,
    /// OUT_OF_RANGE, PERMISSION_DENIED: a condition the input or the
    /// framework fails, final, never retried: answered to a waiting
    /// caller; an event handler's output refused so is never handed to its
    /// refusal callback. Never a typed refusal, which is an OK answer and
    /// no status at all (decision 14.124).
    BusinessFatal,
    /// ABORTED: re-read and re-decide. Returned at once to an outside
    /// caller; a policy step, whose caller is the kernel, is run again.
    BusinessImmediate,
    /// INTERNAL, UNKNOWN, DATA_LOSS: dead-lettered and alerted at once.
    BugFatal,
    /// Every other status (UNAVAILABLE, DEADLINE_EXCEEDED,
    /// RESOURCE_EXHAUSTED, UNIMPLEMENTED, CANCELLED, ...): retried under the
    /// capped backoff, then dead-lettered.
    BugRetryable,
}

/// The class of the gRPC status `code`, by its wire number.
pub fn class(code: i32) -> Class {
    match code {
        3 | 5 | 6 | 7 | 9 | 11 => Class::BusinessFatal,
        10 => Class::BusinessImmediate,
        2 | 13 | 15 => Class::BugFatal,
        _ => Class::BugRetryable,
    }
}

/// What to do about the router's error: its status decides its class
/// ([`class`], decision 14.37). A business refusal is
/// the caller's to hear, a fatal bug an operator's; ABORTED (reload) and a
/// retryable bug are run again.
fn router_recovery(error: &angzarr_router::error::CodedError) -> Recovery {
    match class(error.grpc as i32) {
        Class::BusinessFatal => Recovery::Business,
        Class::BugFatal => Recovery::Bug,
        Class::BusinessImmediate | Class::BugRetryable => Recovery::Retry,
    }
}

// ---------------------------------------------------------------- ReplayError

impl fmt::Display for ReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for ReplayError {
    fn code(&self) -> &str {
        match self {
            ReplayError::OutOfSequence { .. } => code!("replay-out-of-sequence"),
            ReplayError::RecordedBackwards { .. } => code!("replay-recorded-backwards"),
            ReplayError::IncompleteMeta { .. } => code!("replay-incomplete-meta"),
            ReplayError::WrongAggregate { .. } => code!("replay-wrong-aggregate"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            ReplayError::OutOfSequence { index, found } => {
                vec![("index", (*index).into()), ("found", (*found).into())]
            }
            ReplayError::RecordedBackwards { sequence } => vec![("sequence", (*sequence).into())],
            ReplayError::IncompleteMeta { sequence, field } => {
                vec![("sequence", (*sequence).into()), ("field", (*field).into())]
            }
            ReplayError::WrongAggregate { found, expected } => vec![
                ("found", found.as_str().into()),
                ("expected", (*expected).into()),
            ],
        }
    }
}

// ---------------------------------------------------------------- StoreError

/// A store error's args as angzarr-embedded's diagnostics carry them: angzarr-ports'
/// args by name, unchanged (`StoreError::args`), each converted by
/// angzarr-ports' own `From` (a `Uint` as a `Uint`, a `Str` as a `Str`, and
/// a wrapped `Cause`, the adapter's own code and args, as a nested
/// diagnostic under that code).
pub(crate) fn store_args(error: &StoreError) -> Vec<(&'static str, Arg)> {
    error
        .args()
        .into_iter()
        .map(|(name, arg)| (name, arg.into()))
        .collect()
}

/// A stored page the kernel cannot give back as a current event: its
/// payload upcasts or decodes as nothing the aggregate knows, or its bytes do
/// not decode as that type. The kernel's, never the store's (angzarr-ports'
/// `StoreError::Unreadable` is the store's: bytes it cannot return).
pub(crate) fn unreadable(stream: &Cover, sequence: u64, reason: Report) -> KernelError {
    KernelError::Unreadable {
        stream: Box::new(stream.clone()),
        sequence,
        reason,
    }
}

// ---------------------------------------------------------------- payloads

impl fmt::Display for PayloadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for PayloadError {}

impl PayloadError {
    /// [`PayloadError::Decode`]'s code: what the kernel tells a handler's
    /// input that does not decode by, as the cause of the handler's bug
    /// ([`route::is_unparseable`](super::route::is_unparseable)).
    pub(crate) const DECODE: &'static str = code!("payload-decode");
}

impl Diagnostic for PayloadError {
    fn code(&self) -> &str {
        match self {
            PayloadError::UnknownType { .. } => code!("payload-unknown-type"),
            PayloadError::Decode { .. } => PayloadError::DECODE,
            PayloadError::Invalid { .. } => code!("payload-invalid"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            PayloadError::UnknownType { type_url } | PayloadError::Decode { type_url, .. } => {
                vec![("type_url", type_url.as_str().into())]
            }
            PayloadError::Invalid { type_url, reason } => vec![
                ("type_url", type_url.as_str().into()),
                ("reason", Arg::nested(reason)),
            ],
        }
    }
}

impl fmt::Display for UpcastError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for UpcastError {
    fn code(&self) -> &str {
        match self {
            UpcastError::Payload(error) => error.code(),
            UpcastError::Rule { .. } => code!("upcast-rule"),
            UpcastError::Unavailable { .. } => code!("upcast-unavailable"),
            UpcastError::AnswerKeys => code!("upcast-answer-keys"),
            UpcastError::LoneSplit { .. } => code!("upcast-lone-split"),
            UpcastError::AnswerType { .. } => code!("upcast-answer-type"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            UpcastError::Payload(error) => error.args(),
            UpcastError::Rule { source, error } => vec![
                ("source", source.as_str().into()),
                ("error", Arg::nested(error)),
            ],
            UpcastError::Unavailable { cause } => vec![("cause", Arg::nested(cause))],
            UpcastError::AnswerKeys => Vec::new(),
            UpcastError::LoneSplit { source, parts } => vec![
                ("source", source.as_str().into()),
                ("parts", (*parts).into()),
            ],
            UpcastError::AnswerType {
                from_type,
                answered,
            } => vec![
                ("from_type", from_type.as_str().into()),
                ("answered", answered.as_str().into()),
            ],
        }
    }
}

#[cfg(test)]
#[path = "error.test.rs"]
mod tests;

/// The status a failure stands for on the wire, as its caller would be
/// answered: the router's own where the kernel gives one
/// ([`KernelError::as_coded`]), else its recovery's (a malformed input
/// INVALID_ARGUMENT, a business refusal FAILED_PRECONDITION, a retryable
/// failure UNAVAILABLE, a bug INTERNAL). What a bus's failure report
/// carries of a step that failed with no caller left (decision 14.171).
pub(crate) fn status_of_kernel(error: &KernelError) -> angzarr_proto::google::rpc::Code {
    match error {
        KernelError::Router(coded) => wire(coded.grpc),
        error => match error.as_coded() {
            Some(coded) => wire(coded.grpc),
            None => by_recovery(error.recovery()),
        },
    }
}

/// [`status_of_kernel`] of a policy step's failure: a rejection
/// FAILED_PRECONDITION, the policy's own failure INTERNAL, and so is a
/// malformed book the kernel refused of it: the policy's bug
/// ([`StepError::recovery`]), never its caller's invalid input.
pub(crate) fn status_of_step(error: &StepError) -> angzarr_proto::google::rpc::Code {
    match error {
        StepError::Kernel(KernelError::Malformed(_)) => angzarr_proto::google::rpc::Code::Internal,
        StepError::Kernel(error) => status_of_kernel(error),
        StepError::Rejected(_) => angzarr_proto::google::rpc::Code::FailedPrecondition,
        StepError::PolicyFailed(_) => angzarr_proto::google::rpc::Code::Internal,
    }
}

/// The status recovery `recovery` stands for.
fn by_recovery(recovery: Recovery) -> angzarr_proto::google::rpc::Code {
    use angzarr_proto::google::rpc::Code;
    match recovery {
        Recovery::Invalid => Code::InvalidArgument,
        Recovery::Business => Code::FailedPrecondition,
        Recovery::Retry => Code::Unavailable,
        Recovery::Bug => Code::Internal,
    }
}

/// The router's status as the wire's code.
fn wire(code: angzarr_router::error::GrpcCode) -> angzarr_proto::google::rpc::Code {
    use angzarr_proto::google::rpc::Code;
    Code::try_from(code as i32).unwrap_or(Code::Unknown)
}

/// `failure`, a served step's that no caller is left to be answered, as a
/// bus's fault: a step down the chain's own error (its reason and status,
/// not the chain's wrapper), else the kernel's.
pub(crate) fn fault_of<R>(failure: &Failure<R>) -> angzarr_bus::Fault
where
    Failure<R>: Diagnostic,
{
    match failure {
        Failure::Downstream(downstream) => angzarr_bus::Fault::of(
            Report::of(&downstream.error),
            status_of_step(&downstream.error),
        ),
        Failure::Kernel(error) => {
            angzarr_bus::Fault::of(Report::of(error), status_of_kernel(error))
        }
        failure => angzarr_bus::Fault::of(Report::of(failure), by_recovery(failure.recovery())),
    }
}

/// A kernel's failure in a served step, as a bus's fault: its reason and
/// its status ([`status_of_kernel`]).
pub(crate) fn fault_of_kernel(error: &KernelError) -> angzarr_bus::Fault {
    angzarr_bus::Fault::of(Report::of(error), status_of_kernel(error))
}
