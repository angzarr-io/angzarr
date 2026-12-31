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

use angzarr_coordinator_base::{by_recovery, flat_args, DiagnosticToWire as _, Refusal as _};
use angzarr_ports::StoreError;
use angzarr_proto::unreachable::{self, Logic};
use angzarr_proto::v1::reason_args::CAUSE;
use angzarr_proto::v1::AngzarrReason;
use angzarr_proto::v1::{Cover, Uuid};
use angzarr_router::error::CodedError;
use coded_diagnostic::{code, Arg, Diagnostic, Report};

use super::check::{Input, Malformed};
use super::route::SpecKey;

/// Why a command, or a step its chain set off, failed.
#[derive(Clone, PartialEq, Debug)]
pub enum Failure<R> {
    /// The aggregate refused it, deliberately, with one of its command's
    /// declared typed refusals (decision 14.124): no status, the business's
    /// answer. Nothing was staged, appended or applied. Internal to the
    /// chain: the public verbs answer it as [`Answer::Refused`](super::Answer::Refused).
    Rejected(R),
    /// The book was malformed, or the kernel or the store failed at the
    /// originating stream, its write included (a conflict). Nothing was
    /// committed.
    Kernel(KernelError),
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
    /// `cap` the limit reached. Nothing is persisted. angzarr's ABORTED
    /// `ANGZARR_REASON_RETRY_CAP_EXHAUSTED`: a transient race its caller
    /// re-reads and resends (C-1011).
    RetryCapExhausted {
        stream: Box<Cover>,
        attempts: u32,
        cap: u32,
    },
    /// The handler of `stream`'s aggregate answered reporting program version
    /// `reported`, not `registered`, the version its aggregate is registered
    /// at (`HandleResponse.program_version`, C-0558): a handler bug, refused
    /// with nothing persisted.
    /// angzarr's INTERNAL, `ANGZARR_REASON_PROGRAM_VERSION_MISMATCH`
    /// (decision 14.56), its `aggregate` the stream's, with
    /// `registered` and `reported`.
    ProgramVersionMismatch {
        stream: Box<Cover>,
        registered: String,
        reported: String,
    },
    /// The handler of `stream`'s aggregate answered a state of type
    /// `state_type`, not `registered`, the state type its aggregate is
    /// registered with (C-0818; decision 14.102): a handler bug, refused
    /// with nothing persisted. angzarr's INTERNAL,
    /// `ANGZARR_REASON_STATE_TYPE_MISMATCH`, its `aggregate` the stream's.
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
    /// A command, a fact or a stored event ([`UpcastError::OfEvent`]) could not be
    /// upcast.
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
    /// A call on `stream` was accepted, and its answer came without the events:
    /// they were too large for what carried it. What was recorded stands, and is
    /// read from the stream; the same call again is answered the same way.
    EventsNotSentBack {
        stream: Box<Cover>,
    },
    Replay(ReplayError),
    /// The store's own error, angzarr-ports' (codes `angzarr-ports-*`). On
    /// the wire ([`KernelError::as_coded`]) a store that could not answer
    /// is `ANGZARR_REASON_STORE_UNAVAILABLE`, UNAVAILABLE (decision 14.51).
    Store(StoreError),
    /// angzarr-router refused the input or a policy's answer: its
    /// `CodedError`, whose `code` (SCREAMING_SNAKE, angzarr's `ErrorInfo`
    /// reason) is this error's `reason`; or one of the kernel's own spec
    /// keys answered in the router's shape. A typed refusal is
    /// never this ([`Failure::Rejected`]); under a business status it is
    /// the framework's refusal, answered to a client and never a policy's
    /// HandleRefusal; under INTERNAL a bug; under ABORTED the coordinator's
    /// own (a handler's own ABORTED is taken as its bug).
    Router(angzarr_router::error::CodedError),
    /// The aggregate's handler could not be reached (a remote handler whose
    /// process is not running, or whose transport failed: its
    /// `ANGZARR_REASON_HANDLER_UNAVAILABLE`, UNAVAILABLE). Nothing ran
    /// and nothing was written:
    /// run it again, as a catch-up
    /// ([`Kernel::catch_up`](super::Kernel::catch_up)) does for a policy's
    /// step. `ext_err_txt` is the transport's own text, verbatim, where one
    /// failed.
    HandlerUnavailable {
        stream: Box<Cover>,
        cause: String,
        ext_err_txt: Option<String>,
    },
    /// A SIMPLE call ([`Kernel::handle_sync`](super::Kernel::handle_sync))
    /// named no handler to wait for: refused before anything ran.
    /// angzarr's INVALID_ARGUMENT, `ANGZARR_REASON_SYNC_NO_HANDLERS`
    /// (decision 14.107: a caller that waits for none calls Handle).
    SyncNoProjectors,
    /// A SIMPLE call named the handler `projector`, which is not registered for the
    /// events of the command's `aggregate` (an unknown name included): refused
    /// before anything ran. angzarr's INVALID_ARGUMENT,
    /// `ANGZARR_REASON_SYNC_HANDLER_NOT_SUBSCRIBED`.
    SyncProjectorNotSubscribed {
        aggregate: String,
        projector: String,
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
    /// sidecar's port reported it. `handler` is the event handler whose own
    /// upcaster it is; `None`: it is the aggregate's.
    Unavailable {
        handler: Option<String>,
        cause: Report,
    },
    /// The upcaster answered keys that are not exactly the payloads asked:
    /// for a stream's pages, each page's sequence once; for a lone payload,
    /// one payload keyed `NoSequence` (docs/design/upcasting.md §5 and §6:
    /// a rule bug, with no spec key of its own).
    AnswerKeys,
    /// The upcaster answered a payload of type `from_type` with one of type
    /// `answered`, which its rules do not produce from it (`from_type`
    /// unchanged among them): the upcaster's rule bug, as a mis-keyed
    /// answer is (decision 14.155; upcasting.md §5 and §8), with no spec
    /// key of its own.
    AnswerType { from_type: String, answered: String },
    /// The stored event at `sequence` could not be upcast, for `error` (C-2254):
    /// `error`'s own code, and its args beside `sequence`. A command's or a fact's
    /// failure is `error` alone, as is that of an upcaster that is away or answered
    /// for an event that it was not asked about.
    OfEvent {
        sequence: u64,
        error: Box<UpcastError>,
    },
}

/// An upcaster sidecar that holds no checked description yet, or no
/// longer: it counts as unreachable until it is described (decision
/// 14.155), the cause of [`UpcastError::Unavailable`].
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum UpcasterUndescribed {
    /// The aggregate's of this name.
    Aggregates(String),
    /// The own one of the event handler of this name.
    Handlers(String),
}

const UPCASTER_UNDESCRIBED: &str = code!("upcaster-undescribed");
const HANDLERS_UPCASTER_UNDESCRIBED: &str = code!("handlers-upcaster-undescribed");

impl fmt::Display for UpcasterUndescribed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for UpcasterUndescribed {}

impl Diagnostic for UpcasterUndescribed {
    fn code(&self) -> &str {
        match self {
            UpcasterUndescribed::Aggregates(_) => UPCASTER_UNDESCRIBED,
            UpcasterUndescribed::Handlers(_) => HANDLERS_UPCASTER_UNDESCRIBED,
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let whose = match self {
            UpcasterUndescribed::Aggregates(name) => Logic::Aggregate(name),
            UpcasterUndescribed::Handlers(name) => Logic::Component(name),
        };
        let (arg, name) = whose.arg();
        vec![(arg, name.into())]
    }
}

/// What to do about a failure: angzarr's one recovery (angzarr-ports'),
/// which a store's error shares. The kernel tries a
/// [`Recovery::Retry`] again itself, with backoff, up to a cap
/// ([`OnRetryable`](super::OnRetryable)); the others it never retries.
/// Here, `Retry` is a store conflict, a stale or unresolved command (re-read
/// and re-issue against the new head), the store unavailable, a handler that
/// could not be reached, crashed or answered under a retryable status, a gap
/// (catch the target up first); `Business` a rejection; `Invalid` a malformed book or a payload type the aggregate does
/// not decode (angzarr's INVALID_ARGUMENT); `Bug` a malformed policy book, a
/// handler's bug (a status of the bug class: INTERNAL, UNKNOWN,
/// DATA_LOSS), the router's own error on malformed input, a discontinuous
/// append, a key of the wrong aggregate, a chain too deep, unknown rules, a log
/// that does not replay, an event the store cannot read back, an answer too large
/// for what carries it.
pub use angzarr_ports::Recovery;

/// What a status means for a retry (decisions 14.37, 14.42): the
/// coordinators' one classification.
pub use angzarr_coordinator_base::{class, Class};

impl<R> Failure<R> {
    pub fn recovery(&self) -> Recovery {
        match self {
            Failure::Rejected(_) => Recovery::Business,
            Failure::Kernel(error) => error.recovery(),
        }
    }
}

impl UpcastError {
    /// This failure, of the upcaster that the event handler `handler` has of its own.
    pub(crate) fn of_handler(self, handler: &str) -> UpcastError {
        match self {
            UpcastError::Unavailable { cause, .. } => UpcastError::Unavailable {
                handler: Some(handler.to_string()),
                cause,
            },
            error => error,
        }
    }

    /// This failure for `aggregate`, as a coordinator answers it: an
    /// upcaster that cannot be reached
    /// `ANGZARR_REASON_UPCASTER_UNAVAILABLE` (`aggregate`, or `component` for an
    /// event handler's own; and its failure as `cause` and `cause.<arg>`), any other the upcaster's bug, INTERNAL
    /// under its own code.
    pub fn coded(&self, aggregate: &str) -> angzarr_router::error::CodedError {
        use angzarr_proto::v1::AngzarrReason;
        match self {
            UpcastError::Unavailable { handler, .. } => {
                let whose =
                    (handler.as_deref()).map_or(Logic::Aggregate(aggregate), Logic::Component);
                super::route::spec_coded(
                    AngzarrReason::UpcasterUnavailable,
                    std::iter::once(named(whose)).chain(flat_args(self)),
                )
            }
            bug => angzarr_router::error::CodedError::from_diagnostic(
                angzarr_router::error::Code::Internal,
                &bug.to_wire(),
            ),
        }
    }
}

impl KernelError {
    /// This error as the coordinator answers it on the wire: its key, its
    /// args and its status; `None` for an error that is not one of the
    /// coordinator's answers. A variant whose code is a spec key (decision
    /// 14.60) goes out as itself, under the status its key's option declares
    /// (decision 14.65): a command given up at the race re-run cap ABORTED, a
    /// response of another program version or state type INTERNAL; a handler that could not be reached
    /// UNAVAILABLE (decision 14.49). A store's error is answered as every
    /// coordinator answers it ([`angzarr_coordinator_base::store`], the one
    /// table), and an upcaster sidecar that could not be reached is
    /// `ANGZARR_REASON_UPCASTER_UNAVAILABLE` (`aggregate` or `component`, and `cause`),
    /// UNAVAILABLE, so that when the retries are spent the key is what is
    /// reported (decision 14.51).
    pub fn as_coded(&self) -> Option<angzarr_router::error::CodedError> {
        if let Some(coded) = self.forwarded() {
            return Some(coded);
        }
        let CodedAs::Spec(key) = self.coded_as() else {
            return None;
        };
        Some(super::route::spec_coded(key, flat_args(self)))
    }

    /// What another component answered, or a client of this one's own, coded already; and
    /// the store's and the upcaster sidecar's failures, which the
    /// coordinator answers under its own keys: their own codes are
    /// angzarr-ports' and the kernel's, a level below the condition the
    /// coordinator reports.
    fn forwarded(&self) -> Option<angzarr_router::error::CodedError> {
        match self {
            KernelError::Store(error) => Some(error.coded()),
            KernelError::Router(coded) => Some(coded.clone()),
            KernelError::Upcast {
                stream,
                error: error @ UpcastError::Unavailable { .. },
            } => Some(error.coded(&stream.aggregate)),
            _ => None,
        }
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
            KernelError::ProgramVersionMismatch { .. } => Spec(K::ProgramVersionMismatch),
            KernelError::StateTypeMismatch { .. } => Spec(K::StateTypeMismatch),
            KernelError::HandlerUnavailable { .. } => Spec(K::HandlerUnavailable),
            KernelError::SyncNoProjectors => Spec(K::SyncNoHandlers),
            KernelError::SyncProjectorNotSubscribed { .. } => Spec(K::SyncHandlerNotSubscribed),
            KernelError::UnknownType { .. } => Own(code!("unknown-type")),
            KernelError::InvalidPayload { .. } => Own(code!("invalid-payload")),
            KernelError::Upcast { .. } => Own(code!("upcast")),
            KernelError::WrongAggregate { .. } => Own(code!("wrong-aggregate")),
            KernelError::BeforeSnapshot { .. } => Own(code!("before-snapshot")),
            KernelError::UnregisteredAggregate { .. } => Spec(K::AggregateNotRegistered),
            KernelError::Unreadable { .. } => Own(code!("unreadable")),
            KernelError::EventsNotSentBack { .. } => Own(code!("events-not-sent-back")),
            KernelError::Malformed(m) => Wrapped(m.code()),
            KernelError::Replay(error) => Wrapped(error.code()),
            KernelError::Store(error) => Wrapped(error.code()),
            KernelError::Router(error) => Wrapped(&error.key),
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
            | KernelError::Upcast {
                error: UpcastError::Unavailable { .. },
                ..
            } => Recovery::Retry,
            KernelError::Upcast { .. }
            | KernelError::ProgramVersionMismatch { .. }
            | KernelError::StateTypeMismatch { .. }
            | KernelError::WrongAggregate { .. }
            | KernelError::BeforeSnapshot { .. }
            | KernelError::UnregisteredAggregate { .. }
            | KernelError::Unreadable { .. }
            | KernelError::EventsNotSentBack { .. }
            | KernelError::Replay(_) => Recovery::Bug,
        }
    }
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

impl<R: Diagnostic> std::error::Error for Failure<R> {}

impl<R: Diagnostic> Diagnostic for Failure<R> {
    fn code(&self) -> &str {
        match self {
            Failure::Rejected(rejection) => rejection.code(),
            Failure::Kernel(error) => error.code(),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            Failure::Rejected(rejection) => rejection.args(),
            Failure::Kernel(error) => error.args(),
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

/// A store lost for good, as the kernel forwards it, is lost to who runs it
/// too: nothing is tried again on it (decision 14.164).
impl angzarr_bus::Lost for KernelError {
    fn is_lost(&self) -> bool {
        matches!(self, KernelError::Store(error) if angzarr_bus::Lost::is_lost(error))
    }
}

impl fmt::Display for KernelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for KernelError {}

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
            | KernelError::ProgramVersionMismatch { stream, .. }
            | KernelError::StateTypeMismatch { stream, .. }
            | KernelError::UnknownType { stream, .. }
            | KernelError::InvalidPayload { stream, .. }
            | KernelError::Upcast { stream, .. }
            | KernelError::WrongAggregate { stream, .. }
            | KernelError::BeforeSnapshot { stream, .. }
            | KernelError::Unreadable { stream, .. }
            | KernelError::EventsNotSentBack { stream }
            | KernelError::HandlerUnavailable { stream, .. } => Some(stream),
            KernelError::Malformed(_)
            | KernelError::SyncNoProjectors
            | KernelError::SyncProjectorNotSubscribed { .. }
            | KernelError::UnregisteredAggregate { .. }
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
            KernelError::ProgramVersionMismatch {
                stream: s,
                registered,
                reported,
            } => vec![
                (args::AGGREGATE, s.aggregate.as_str().into()),
                (args::REGISTERED, registered.as_str().into()),
                (args::REPORTED, reported.as_str().into()),
            ],
            KernelError::StateTypeMismatch {
                stream: s,
                registered,
                state_type,
            } => vec![
                (args::AGGREGATE, s.aggregate.as_str().into()),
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
            KernelError::Upcast { error, .. } => {
                let (sequence, error) = match error {
                    UpcastError::OfEvent { sequence, error } => ((*sequence).into(), &**error),
                    error => ("none".into(), error),
                };
                vec![("sequence", sequence), ("error", Arg::nested(error))]
            }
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
            KernelError::Store(error) => store_args(error),
            KernelError::Router(error) => error
                .args
                .iter()
                .map(|(name, value)| (name.as_str(), Arg::Str(value.clone())))
                .collect(),
            KernelError::HandlerUnavailable {
                stream: s,
                cause,
                ext_err_txt,
            } => {
                let mut args = vec![
                    (args::AGGREGATE, s.aggregate.as_str().into()),
                    (args::CAUSE, cause.as_str().into()),
                ];
                let text = ext_err_txt.as_deref();
                args.extend(text.map(|text| (args::EXT_ERR_TXT, text.into())));
                args
            }
            KernelError::SyncNoProjectors | KernelError::EventsNotSentBack { .. } => Vec::new(),
            KernelError::SyncProjectorNotSubscribed {
                aggregate,
                projector,
            } => vec![
                (args::AGGREGATE, aggregate.as_str().into()),
                (args::HANDLER, projector.as_str().into()),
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

/// Whether `error` says that business code crashed: it panicked, or its call was
/// begun and broke off, as when its process ends (PLATFORM-CALL-002). An
/// upcaster's crash is one too.
pub(crate) fn crashed(error: &KernelError) -> bool {
    use angzarr_proto::v1::AngzarrReason::HandlerPanicked;
    match error {
        KernelError::Router(coded) if coded.is_crash() => true,
        KernelError::Upcast {
            error: UpcastError::Unavailable { cause, .. },
            ..
        } if cause_of(cause).as_deref() == Some(HandlerPanicked.as_str_name()) => true,
        error => unanswered(error).as_deref() == Some(unreachable::BROKEN_OFF),
    }
}

/// Whether `error` says that a program ended with the call open: it was begun and
/// broke off.
pub(crate) fn ended(error: &CodedError) -> bool {
    error.key == AngzarrReason::HandlerUnavailable.as_str_name()
        && error.args.get(CAUSE).map(String::as_str) == Some(unreachable::BROKEN_OFF)
}

/// [`ended`], of an upcaster's.
pub(crate) fn upcaster_ended(error: &angzarr_coordinator_base::UpcastError) -> bool {
    let angzarr_coordinator_base::UpcastError::Unavailable { cause } = error else {
        return false;
    };
    cause.code() == AngzarrReason::HandlerUnavailable.as_str_name()
        && cause_of(cause).as_deref() == Some(unreachable::BROKEN_OFF)
}

/// Whether `error` says that a program ended with a call open, for whomever it
/// was made.
pub(crate) fn broke_off(error: &KernelError) -> bool {
    unanswered(error).as_deref() == Some(unreachable::BROKEN_OFF)
}

/// Whether `letter`'s latest failure was that a program ended with its call open, an
/// upcaster's cause being told within its own.
pub(crate) fn ended_by(letter: &angzarr_ports::Letter) -> bool {
    ended_at(&letter.latest)
}

/// [`ended_by`], of one failure.
pub(crate) fn ended_at(failure: &angzarr_ports::LetterFailure) -> bool {
    match &failure.why {
        angzarr_ports::Why::Reasons(reasons) => reasons.items.iter().any(says_ended),
        angzarr_ports::Why::Transport(_) => false,
    }
}

/// Whether `reason` says that a program ended with its call open.
fn says_ended(reason: &angzarr_proto::v1::Diagnostic) -> bool {
    let error = CodedError::from_diagnostic(angzarr_router::error::Code::Unavailable, reason);
    let upcaster = error.key == AngzarrReason::UpcasterUnavailable.as_str_name()
        && why_of_upcaster(&error) == Some(unreachable::BROKEN_OFF);
    upcaster || ended(&error)
}

/// Whether `error` says that business logic, an upcaster's among it, was away:
/// nothing was sent to it, or nothing that it could read
/// (`ANGZARR_REASON_FORMAT_UNSUPPORTED`). It handled nothing, so no try was made
/// of what it was wanted for.
pub(crate) fn logic_away(error: &KernelError) -> bool {
    let unread = angzarr_proto::v1::AngzarrReason::FormatUnsupported.as_str_name();
    match error {
        KernelError::Router(coded) if coded.key == unread => true,
        KernelError::Upcast {
            error: UpcastError::Unavailable { cause, .. },
            ..
        } if [unread, UPCASTER_UNDESCRIBED, HANDLERS_UPCASTER_UNDESCRIBED]
            .contains(&cause.code()) =>
        {
            true
        }
        error => unanswered(error).is_some_and(|cause| unreachable::is_away(&cause)),
    }
}

/// [`logic_away`], of an upcaster's as a coordinator elsewhere answers it
/// ([`UpcastError::coded`]): it did not crash, and did not run out of its time.
pub(crate) fn upcaster_away(coded: &CodedError) -> bool {
    use angzarr_proto::v1::AngzarrReason::{HandlerPanicked, UpcasterUnavailable};
    let given = [
        unreachable::BROKEN_OFF,
        unreachable::TIMEOUT,
        HandlerPanicked.as_str_name(),
    ];
    coded.key == UpcasterUnavailable.as_str_name()
        && !why_of_upcaster(coded).is_some_and(|why| given.contains(&why))
}

/// Why the upcaster gave no answer, of `coded`, [`UpcastError::coded`]: its failure's
/// own cause.
fn why_of_upcaster(coded: &CodedError) -> Option<&str> {
    let nested = format!("{CAUSE}.{CAUSE}");
    coded.args.get(&nested).map(String::as_str)
}

/// Why business logic gave no answer (`ANGZARR_REASON_HANDLER_UNAVAILABLE`'s
/// `cause`, [`unreachable`]), where `error` says that it gave none.
pub(crate) fn unanswered(error: &KernelError) -> Option<String> {
    let key = angzarr_proto::v1::AngzarrReason::HandlerUnavailable.as_str_name();
    match error {
        KernelError::HandlerUnavailable { cause, .. } => Some(cause.clone()),
        KernelError::Router(coded) if coded.key == key => coded.args.get(CAUSE).cloned(),
        KernelError::Upcast {
            error: UpcastError::Unavailable { cause, .. },
            ..
        } if cause.code() == key => cause_of(cause),
        _ => None,
    }
}

/// What a step and a measure say of `error`, for a person to tell causes apart: its code,
/// or, where that stands for several, its cause's. Never a text: a cause that is not shaped
/// as a code is passed over, and a code that is not is the one of a failure that nobody
/// coded.
// @spec MANAGE-MEASURE-006
pub(crate) fn told_as(error: &KernelError) -> String {
    let told = match error {
        KernelError::Store(error) => error.cause_code().to_string(),
        KernelError::HandlerUnavailable { cause, .. } if is_code(cause) => cause.clone(),
        KernelError::Upcast {
            error: UpcastError::Unavailable { cause, .. },
            ..
        } => (cause_of(cause).filter(|cause| is_code(cause)))
            .unwrap_or_else(|| cause.code().to_string()),
        KernelError::Router(coded) => coded_told_as(coded).to_string(),
        error => error.code().to_string(),
    };
    match is_code(&told) {
        true => told,
        false => UNCODED.as_str_name().to_string(),
    }
}

/// What a failure is told as whose own code is none.
const UNCODED: AngzarrReason = AngzarrReason::UnhandledHandlerError;

/// The keys that stand for several causes, which their `cause` tells apart.
const OF_SEVERAL: [AngzarrReason; 5] = [
    AngzarrReason::HandlerUnavailable,
    AngzarrReason::UnhandledHandlerError,
    AngzarrReason::UpcasterUnavailable,
    AngzarrReason::StoreUnavailable,
    AngzarrReason::StoreLost,
];

/// [`told_as`], of what a handler or a coordinator answered, whose key anybody can write.
pub(crate) fn coded_told_as(coded: &CodedError) -> &str {
    if !is_code(&coded.key) {
        return UNCODED.as_str_name();
    }
    if !(OF_SEVERAL.iter()).any(|one| one.as_str_name() == coded.key) {
        return &coded.key;
    }
    let cause = why_of_upcaster(coded).or_else(|| coded.args.get(CAUSE).map(String::as_str));
    cause.filter(|cause| is_code(cause)).unwrap_or(&coded.key)
}

/// Whether `text` is shaped as a code: nothing else that somebody wrote can be a label.
fn is_code(text: &str) -> bool {
    let of_a_code = |byte: u8| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte);
    !text.is_empty() && text.len() <= LONGEST_CODE && text.bytes().all(of_a_code)
}

/// Longer than any code.
const LONGEST_CODE: usize = 100;

/// The text of `report`'s arg `cause`.
fn cause_of(report: &Report) -> Option<String> {
    report
        .args()
        .into_iter()
        .find_map(|(arg, value)| match value {
            Arg::Str(text) if arg == CAUSE => Some(text),
            _ => None,
        })
}

/// What to do about the router's error: its status decides its class
/// ([`class`], decision 14.37). A business refusal is
/// the caller's to hear, a fatal bug an operator's; ABORTED (reload) and a
/// retryable bug are run again.
fn router_recovery(error: &angzarr_router::error::CodedError) -> Recovery {
    match class(error.code as i32) {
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

impl Diagnostic for PayloadError {
    fn code(&self) -> &str {
        match self {
            PayloadError::UnknownType { .. } => code!("payload-unknown-type"),
            PayloadError::Decode { .. } => code!("payload-decode"),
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
            UpcastError::AnswerType { .. } => code!("upcast-answer-type"),
            UpcastError::OfEvent { error, .. } => error.code(),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            UpcastError::Payload(error) => error.args(),
            UpcastError::Rule { source, error } => vec![
                ("source", source.as_str().into()),
                ("error", Arg::nested(error)),
            ],
            UpcastError::Unavailable { cause, .. } => vec![("cause", Arg::nested(cause))],
            UpcastError::AnswerKeys => Vec::new(),
            UpcastError::OfEvent { sequence, error } => {
                let sequence = ("sequence", (*sequence).into());
                std::iter::once(sequence).chain(error.args()).collect()
            }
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
/// failure UNAVAILABLE, a bug INTERNAL). What a handler's failure report
/// carries of a step that failed with no caller left (decision 14.171).
pub(crate) fn status_of_kernel(error: &KernelError) -> angzarr_proto::google::rpc::Code {
    match error {
        KernelError::Router(coded) => coded.code,
        error => match error.as_coded() {
            Some(coded) => coded.code,
            None => by_recovery(error.recovery()),
        },
    }
}

/// A kernel's failure in a served step, as a fault: its reason and
/// its status ([`status_of_kernel`]).
pub(crate) fn fault_of_kernel(error: &KernelError) -> angzarr_bus::Fault {
    angzarr_bus::Fault::of(Report::of(error), status_of_kernel(error))
}

/// `whose` name, under the argument that a reason has for it.
fn named(whose: Logic<'_>) -> (String, String) {
    let (arg, name) = whose.arg();
    (arg.to_string(), name.to_string())
}

/// `error`, a write to `stream` of what `whose` logic gave, refused with it: a write
/// larger than the store takes is that logic's bug, INTERNAL
/// `ANGZARR_REASON_WRITE_TOO_LARGE`, never the store's (decision 14.189).
pub(crate) fn on_write(whose: Logic<'_>, stream: &Cover, error: StoreError) -> KernelError {
    use angzarr_proto::v1::{reason_args as args, AngzarrReason};
    if !matches!(error.first(), StoreError::TooLarge { .. }) {
        return KernelError::Store(error);
    }
    let named = [named(whose), (args::STREAM.to_string(), cover_text(stream))];
    KernelError::Router(super::route::spec_coded(
        AngzarrReason::WriteTooLarge,
        named.into_iter().chain(flat_args(error.first())),
    ))
}

/// `output`, one of an event handler's answer, refused as `malformed`: the
/// handler's bug, INTERNAL, by the coordinator's key where the spec has one,
/// naming the output's destination and its payload's type: one with no root
/// (`ANGZARR_REASON_POLICY_COMMAND_NO_ROOT`) or to an aggregate the kernel
/// cannot route (`ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE`); any other
/// under angzarr-embedded's code.
pub(crate) fn malformed_output(output: &Input, malformed: Malformed) -> KernelError {
    use angzarr_proto::v1::{reason_args as args, AngzarrReason};
    use angzarr_router::error::{Code, CodedError};
    let reason = match &malformed {
        Malformed::NoRoot | Malformed::BadRoot { .. } => AngzarrReason::PolicyCommandNoRoot,
        Malformed::UnknownAggregate { .. } => AngzarrReason::PolicyCommandUnknownAggregate,
        other => {
            let coded = CodedError::from_diagnostic(Code::Internal, &other.to_wire());
            return KernelError::Router(coded);
        }
    };
    let aggregate = output.cover().map_or("", |cover| &cover.aggregate);
    let payload = output.payload().map_or("", |any| &any.type_url);
    KernelError::Router(super::route::spec_coded(
        reason,
        [
            (args::AGGREGATE.to_string(), aggregate.to_string()),
            (
                args::COMMAND_TYPE.to_string(),
                super::payload::type_name(payload).to_string(),
            ),
        ],
    ))
}
