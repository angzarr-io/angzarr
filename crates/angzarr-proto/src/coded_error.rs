//! [`CodedError`]: the one coded form of an error, and core's own keys in
//! that form ([`CodedError::bug`], [`CodedError::undecodable`], ...).

use crate::time::{Timestamp, WireTime};
use std::collections::BTreeMap;

use crate::google::rpc::Code;
use crate::v1::diagnostic_arg::Value;
use crate::v1::{reason_args, AngzarrReason, Diagnostic, DiagnosticArg};
use crate::ReasonSurface;

/// The name a failure's list of errors travels under, as its
/// `Diagnostic`'s list arm.
const ERRORS: &str = "errors";

/// The arg naming a call its service does not implement.
const CALL: &str = "call";

/// An error as it crosses a boundary: a status, a KEY and an ARGUMENT MAP
/// (decision 14.37), never English, and never tonic's: a component's trait,
/// its in-process client and its gRPC client all answer it, and
/// angzarr-proto-status alone turns it into a gRPC status and back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodedError {
    /// The status it travels with. Never `Ok`.
    pub code: Code,
    /// The cross-language identifier: a spec key
    /// (`ANGZARR_REASON_UPCASTER_UNAVAILABLE`) or a crate's or an
    /// application's own code (`angzarr-ports-store-conflict`).
    pub key: String,
    /// Its args as text, a wrapped cause flattened into them as `cause` and
    /// `cause.<arg>`.
    pub args: BTreeMap<String, String>,
    /// The errors it lists, in the order they happened, each coded as it is
    /// alone: a store's cascade, its failed write then its rollback's
    /// failure. Empty for an error alone. Never text in `args`.
    pub errors: Vec<CodedError>,
}

impl CodedError {
    /// `key` under `code`, with `args`.
    pub fn new(
        code: Code,
        key: impl Into<String>,
        args: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        CodedError {
            code,
            key: key.into(),
            args: args.into_iter().collect(),
            errors: Vec::new(),
        }
    }

    /// This error listing `errors`, in the order they happened.
    pub fn with_errors(mut self, errors: impl IntoIterator<Item = CodedError>) -> Self {
        self.errors.extend(errors);
        self
    }

    /// The spec key `reason` with its args, under the status its
    /// `(io.angzarr.v1.reason)` option declares (decision 14.65).
    pub fn spec(reason: AngzarrReason, args: impl IntoIterator<Item = (String, String)>) -> Self {
        Self::surfaced(reason.as_str_name(), reason.surface(), args)
    }

    /// `key` with its args, under the status `surface` names: the
    /// `(reason)` option's surface of any enum of keys (core's, or a
    /// transport's). A readiness key, or one that declares none, is never
    /// answered so; it is INTERNAL here, the status of the bug answering it
    /// would be.
    pub fn surfaced(
        key: &str,
        surface: Option<ReasonSurface>,
        args: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        let code = surface.and_then(ReasonSurface::status);
        Self::new(code.unwrap_or(Code::Internal), key, args)
    }

    /// `diagnostic` under `code`: its code the key, its args as text (a
    /// number as its decimal text, a wrapped cause flattened as `cause` and
    /// `cause.<arg>`), and the errors its list arm holds as
    /// [`errors`](Self::errors), each under `code` too.
    pub fn from_diagnostic(code: Code, diagnostic: &Diagnostic) -> Self {
        let (lists, args): (Vec<_>, Vec<_>) = (diagnostic.typed_args.iter().cloned())
            .partition(|arg| matches!(arg.value, Some(Value::List(_))));
        let scalar = Diagnostic {
            code: String::new(),
            typed_args: args,
        };
        let errors = (lists.iter()).flat_map(|arg| match &arg.value {
            Some(Value::List(list)) => list.items.as_slice(),
            _ => &[],
        });
        Self::new(code, diagnostic.code.as_str(), scalar.flat_args())
            .with_errors(errors.map(|error| Self::from_diagnostic(code, error)))
    }

    /// This error as a key and args (types.proto, the diagnostic region):
    /// its args as text, then the errors it lists, if any, as its `errors`
    /// list arm, each in order and typed the same way.
    pub fn diagnostic(&self) -> Diagnostic {
        let mut wire = Diagnostic::with_text_args(self.key.clone(), self.args.clone());
        if !self.errors.is_empty() {
            wire.typed_args.push(DiagnosticArg::list(
                ERRORS,
                self.errors.iter().map(CodedError::diagnostic),
            ));
        }
        wire
    }

    /// A command or fact whose type URL reaches no registered handler
    /// (`code` ANGZARR_REASON_UNKNOWN_COMMAND_TYPE or ANGZARR_REASON_NO_FACT_HANDLER): a bug (INTERNAL;
    /// owner ruling), its one arg `type_url` the type it was
    /// given (C-0682). The coordinator upcast it, and relays the type as sent
    /// beside it (decision 14.39).
    pub fn unknown_type(reason: AngzarrReason, type_url: &str) -> Self {
        Self::spec(
            reason,
            [(reason_args::TYPE_URL.to_string(), type_url.to_string())],
        )
    }

    /// A payload of `kind` that does not decode: ANGZARR_REASON_PAYLOAD_UNDECODABLE
    /// (DATA_LOSS, decision 14.160), whatever the payload. `type_url` is
    /// its Any's type URL as held, `message_type` the fully-qualified type
    /// it was decoded as, and `ext_err_txt` the decoder's own text,
    /// verbatim (a third party's, decision 14.37). The bytes held, or sent,
    /// are not what their type says: no resend mends them, so it is never
    /// retried.
    pub fn undecodable(
        kind: PayloadKind,
        type_url: &str,
        message_type: &str,
        ext_err_txt: &str,
    ) -> Self {
        Self::spec(
            AngzarrReason::PayloadUndecodable,
            [
                (reason_args::KIND.to_string(), kind.as_str().to_string()),
                (reason_args::TYPE_URL.to_string(), type_url.to_string()),
                (
                    reason_args::MESSAGE_TYPE.to_string(),
                    message_type.to_string(),
                ),
                (
                    reason_args::EXT_ERR_TXT.to_string(),
                    ext_err_txt.to_string(),
                ),
            ],
        )
    }

    /// A fold of events that failed (INTERNAL), under `code`: ANGZARR_REASON_FOLD_FAILED
    /// for persisted events, ANGZARR_REASON_FOLD_FAILED_EMITTED for the events the command
    /// emitted. Those events were accepted (or emitted) by the same apply
    /// logic, so the failure is a handler regression, never corrupt data.
    /// `at` names the failing page or, when it is unknown, the batch's
    /// range; `cause`, the fold's own failure as a key and args, is
    /// flattened in as `cause` and `cause.<arg>`.
    pub fn fold_failed(
        reason: AngzarrReason,
        at: FoldAt<'_>,
        state_type_url: &str,
        cause: Option<&Diagnostic>,
    ) -> Self {
        let mut details = match at {
            FoldAt::Page { sequence, type_url } => vec![
                (reason_args::SEQUENCE.to_string(), sequence.to_string()),
                (reason_args::TYPE_URL.to_string(), type_url.to_string()),
            ],
            FoldAt::Range { first, last } => vec![
                (reason_args::FIRST_SEQUENCE.to_string(), first.to_string()),
                (reason_args::LAST_SEQUENCE.to_string(), last.to_string()),
            ],
        };
        details.push((
            reason_args::STATE_TYPE_URL.to_string(),
            state_type_url.to_string(),
        ));
        if let Some(cause) = cause {
            details.extend(cause.as_cause());
        }
        Self::spec(reason, details)
    }

    /// An unclassified error that escaped a business handler (INTERNAL):
    /// ANGZARR_REASON_UNHANDLED_HANDLER_ERROR with no cause. What escaped stays in the
    /// handler's own log.
    pub fn unhandled() -> Self {
        Self::spec(AngzarrReason::UnhandledHandlerError, [])
    }

    /// A business handler that panicked (UNAVAILABLE, a crash may pass:
    /// C-0786): ANGZARR_REASON_UNHANDLED_HANDLER_ERROR with cause
    /// ANGZARR_REASON_HANDLER_PANICKED. The panic's message stays in the
    /// handler's own log.
    pub fn panicked() -> Self {
        Self::retryable_bug(
            RetryableStatus::Unavailable,
            AngzarrReason::HandlerPanicked.as_str_name(),
            [],
        )
    }

    /// Whether this is [`CodedError::panicked`]'s, whoever tells of it.
    pub fn is_crash(&self) -> bool {
        let cause = self.args.get(reason_args::CAUSE);
        cause.is_some_and(|cause| cause == AngzarrReason::HandlerPanicked.as_str_name())
    }

    /// `call` (its gRPC path, `package.Service/Method`), which the service
    /// does not implement: UNIMPLEMENTED, as a gRPC server without the
    /// method answers, and naming the call, so that a service passing on
    /// what another answered it is not taken for one without the call.
    pub fn missing(call: &str) -> Self {
        CodedError {
            code: Code::Unimplemented,
            ..Self::bug(
                Code::Unimplemented.as_str_name(),
                [(CALL.to_string(), call.to_string())],
            )
        }
    }

    /// The call this error says its service does not implement
    /// ([`missing`](Self::missing), [`of_required`](Self::of_required)),
    /// whatever its language's server said beside it; none, it is another
    /// error.
    pub fn missing_call(&self) -> Option<&str> {
        let cause = reason_args::CAUSE;
        let unimplemented = self.args.get(cause)? == Code::Unimplemented.as_str_name();
        let call = self.args.get(&format!("{cause}.{CALL}"))?;
        unimplemented.then_some(call)
    }

    /// Whether the service asked has no `call`.
    pub fn is_missing(&self, call: &str) -> bool {
        self.missing_call() == Some(call)
    }

    /// This error, answered to `call`, which the service had to answer as
    /// it declares itself: one without the call is a bug no retry mends,
    /// INTERNAL and naming the call. Any other error is itself.
    pub fn of_required(self, call: &str) -> Self {
        match self.is_missing(call) {
            true => CodedError {
                code: Code::Internal,
                ..self
            },
            false => self,
        }
    }

    /// This error as every client of a service gives it to its caller, in
    /// this process and over gRPC alike: its own, but for the two statuses
    /// whose class there is not their own. UNAUTHENTICATED, a bad or revoked
    /// credential no retry mends, is INTERNAL; CANCELLED is UNAVAILABLE.
    pub fn received(self) -> Self {
        let code = match self.code {
            Code::Unauthenticated => Code::Internal,
            Code::Cancelled => Code::Unavailable,
            code => code,
        };
        CodedError { code, ..self }
    }

    /// This error, answered by business logic, as the runtime takes it.
    /// `ANGZARR_REASON_HANDLER_UNAVAILABLE` says of a component that it gave no
    /// answer, which only who called it can say, and a coordinator that is busy or
    /// stopping, or without its store or its upcaster, says that it did not give its
    /// logic the message. Logic that answers one of these, as where it passes on what
    /// another service told it, was reached and failed: a bug under the same status,
    /// that key its cause.
    pub fn of_logic(self) -> Self {
        let of_others = [
            AngzarrReason::HandlerUnavailable,
            AngzarrReason::ComponentBusy,
            AngzarrReason::ComponentStopped,
            AngzarrReason::StoreUnavailable,
            AngzarrReason::StoreLost,
            AngzarrReason::UpcasterUnavailable,
        ];
        if !of_others.iter().any(|one| self.key == one.as_str_name()) {
            return self;
        }
        CodedError {
            code: self.code,
            ..Self::bug(&self.key, self.args).with_errors(self.errors)
        }
    }

    /// A call not answered by its deadline, the instant `fell`:
    /// `ANGZARR_REASON_DEADLINE_PASSED`, naming it (RFC 3339, in UTC).
    pub fn deadline_passed(fell: Timestamp) -> Self {
        let deadline = (
            reason_args::DEADLINE.to_string(),
            prost_types::Timestamp::of(fell).to_string(),
        );
        Self::spec(AngzarrReason::DeadlinePassed, [deadline])
    }

    /// A bug: a defect, never a business answer, an aggregate's own key
    /// included (a rejection that is not a typed refusal is a bug). It
    /// goes out as ANGZARR_REASON_UNHANDLED_HANDLER_ERROR (INTERNAL), with `code` and `details` as its cause, flattened as
    /// `cause=<code>` and `cause.<arg>=<value>` (decision 14.37); the
    /// runtime alerts it and dead-letters the input, and it never reaches
    /// a policy's HandleRefusal.
    pub fn bug(code: &str, details: impl IntoIterator<Item = (String, String)>) -> Self {
        Self::spec(
            AngzarrReason::UnhandledHandlerError,
            Diagnostic::with_text_args(code, details).as_cause(),
        )
    }

    /// A bug the handler marks retryable (an external dependency that is
    /// down), under the status it picks (decision 14.37, owner's
    /// rulings): that status, ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, `code`
    /// and `details` as its cause, flattened as [`Self::bug`]'s are. The
    /// runtime retries it with capped backoff, then dead-letters it; it
    /// never reaches a policy's HandleRefusal.
    pub fn retryable_bug(
        status: RetryableStatus,
        code: &str,
        details: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        CodedError {
            code: status.into(),
            ..Self::bug(code, details)
        }
    }
}

/// Its key, then its args, ` name=value` each, a value quoted where it would
/// not parse back, then the errors it lists, each as it shows, in order, in
/// brackets (` errors=[a x=1, b]`): what its [`Diagnostic`] shows; never
/// English (decision 14.37).
impl std::fmt::Display for CodedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.diagnostic().fmt(f)
    }
}

/// A std error, so a fold's applier may fail with one: the failing fold then
/// carries it as its `cause`.
impl std::error::Error for CodedError {}

/// The status a handler picks for a bug it
/// marks retryable ([`CodedError::retryable_bug`]; decision 14.37, owner's
/// rulings). The statuses are not interchangeable, and
/// a retry loop honours the difference:
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryableStatus {
    /// UNAVAILABLE: resend. The dependency is down for now.
    Unavailable,
    /// DEADLINE_EXCEEDED: resend only if the call is idempotent; the work
    /// may have happened. (A command is idempotent by its `command_id`.)
    DeadlineExceeded,
    /// RESOURCE_EXHAUSTED: wait longer before resending; a quota or a
    /// capacity limit was hit.
    ResourceExhausted,
}

impl From<RetryableStatus> for Code {
    fn from(status: RetryableStatus) -> Self {
        match status {
            RetryableStatus::Unavailable => Code::Unavailable,
            RetryableStatus::DeadlineExceeded => Code::DeadlineExceeded,
            RetryableStatus::ResourceExhausted => Code::ResourceExhausted,
        }
    }
}

/// Where a failing fold failed: the page, when known, else the batch's
/// sequence range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoldAt<'a> {
    Page { sequence: u64, type_url: &'a str },
    Range { first: u64, last: u64 },
}

/// Where a payload that does not decode sat: the `kind` arg of
/// ANGZARR_REASON_PAYLOAD_UNDECODABLE (decision 14.160), never part of the
/// key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PayloadKind {
    /// A stored event.
    Event,
    /// A stored snapshot, or a delivered starting state.
    Snapshot,
    /// A command.
    Command,
    /// A fact.
    Fact,
}

impl PayloadKind {
    /// The `kind` arg's value: `event`, `snapshot`, `command` or `fact`.
    pub fn as_str(self) -> &'static str {
        match self {
            PayloadKind::Event => "event",
            PayloadKind::Snapshot => "snapshot",
            PayloadKind::Command => "command",
            PayloadKind::Fact => "fact",
        }
    }
}

#[cfg(test)]
#[path = "coded_error.test.rs"]
mod tests;
