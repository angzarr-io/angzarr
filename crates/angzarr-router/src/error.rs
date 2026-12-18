//! The coded error model: a SCREAMING_SNAKE key and an argument map, and
//! the single handler-error → gRPC mapping table (decision 14.37). No
//! English crosses a boundary: the gRPC status message IS the key, the
//! `google.rpc.ErrorInfo` (domain [`ERROR_INFO_DOMAIN`]) carries the same
//! key as its reason and the args as its metadata, and text is rendered only
//! where it is shown, from a catalog keyed by the code.
//!
//! A business answer is never one of these (decision 14.124): a command's
//! typed refusal is a [`Refusal`], answered OK in `HandleResponse`'s
//! refused arm. Every outcome with no business answer is a [`CodedError`]:
//! a bug ([`CodedError::bug`] and the router's own keys) or a bug the
//! handler marks retryable ([`CodedError::retryable_bug`]). There is no
//! untyped business rejection and no handler-chosen ABORTED (ABORTED is the
//! coordinator's alone): a key business code raises of its own is a bug's
//! cause.
//!
//! The router answers a status and a key, and never classifies (decision
//! 14.42): which of decision 14.37's four classes a status is, and what
//! reaches a policy's ReactToRefusal, are the coordinator's. No class,
//!
//! ```compile_fail
//! use angzarr_router::error::ErrorClass;
//! ```
//!
//! no status's class,
//!
//! ```compile_fail
//! let _ = angzarr_router::error::GrpcCode::Internal.class();
//! ```
//!
//! no business-refusal test,
//!
//! ```compile_fail
//! let _ = angzarr_router::error::GrpcCode::Internal.is_business_refusal();
//! ```
//!
//! and no refused policy's view of an answer:
//!
//! ```compile_fail
//! let _ = angzarr_router::error::CodedError::unhandled().refusal_response();
//! ```

use std::collections::BTreeMap;

/// google.rpc.ErrorInfo domain for all angzarr errors.
pub const ERROR_INFO_DOMAIN: &str = "angzarr.io";

/// gRPC status codes the router emits (numeric values are the wire codes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum GrpcCode {
    Unknown = 2,
    InvalidArgument = 3,
    DeadlineExceeded = 4,
    NotFound = 5,
    AlreadyExists = 6,
    PermissionDenied = 7,
    ResourceExhausted = 8,
    FailedPrecondition = 9,
    Aborted = 10,
    OutOfRange = 11,
    Unimplemented = 12,
    Internal = 13,
    Unavailable = 14,
    DataLoss = 15,
}

impl GrpcCode {
    /// The code whose wire number is `number`; `None` for OK, CANCELLED,
    /// UNAUTHENTICATED and any number that is no status the router emits.
    pub fn from_wire(number: i32) -> Option<Self> {
        Some(match number {
            2 => GrpcCode::Unknown,
            3 => GrpcCode::InvalidArgument,
            4 => GrpcCode::DeadlineExceeded,
            5 => GrpcCode::NotFound,
            6 => GrpcCode::AlreadyExists,
            7 => GrpcCode::PermissionDenied,
            8 => GrpcCode::ResourceExhausted,
            9 => GrpcCode::FailedPrecondition,
            10 => GrpcCode::Aborted,
            11 => GrpcCode::OutOfRange,
            12 => GrpcCode::Unimplemented,
            13 => GrpcCode::Internal,
            14 => GrpcCode::Unavailable,
            15 => GrpcCode::DataLoss,
            _ => return None,
        })
    }

    /// The code a spec key travels with, from the surface its
    /// `(io.angzarr.v1.reason)` option declares (`AngzarrReason::surface`
    /// and the transports' keys'; decisions 14.65 and 14.104): its
    /// `google.rpc.Code`. `None` for a readiness refusal, which never
    /// travels as a status, and for `UNSPECIFIED`, which declares none.
    pub fn of_surface(surface: Option<angzarr_proto::ReasonSurface>) -> Option<Self> {
        match surface? {
            angzarr_proto::ReasonSurface::GrpcStatus(code) => Self::from_wire(code as i32),
            angzarr_proto::ReasonSurface::Readiness => None,
        }
    }
}

/// The status a handler picks for a bug it
/// marks retryable ([`CodedError::retryable_bug`]; decision 14.37, owner's
/// rulings 2026-10-29, latest). The statuses are not interchangeable, and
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

impl From<RetryableStatus> for GrpcCode {
    fn from(status: RetryableStatus) -> Self {
        match status {
            RetryableStatus::Unavailable => GrpcCode::Unavailable,
            RetryableStatus::DeadlineExceeded => GrpcCode::DeadlineExceeded,
            RetryableStatus::ResourceExhausted => GrpcCode::ResourceExhausted,
        }
    }
}

/// The router's reason keys (decisions 14.37, 14.42, 14.44) are core's
/// [`AngzarrReason`], reasons.proto's one enum for core's layer (decision
/// 14.104): one value per condition, each answered as its full value name
/// ([`AngzarrReason::as_str_name`], `ANGZARR_REASON_` included), its own
/// status message and `ErrorInfo` reason. The router raises only the keys
/// whose comment says "Raised by the router"; the coordinator's are its
/// own.
pub use angzarr_proto::v1::AngzarrReason;

// The args' names: the `ErrorInfo` metadata keys of the reasons, each
// declared on its `AngzarrReason` value's `(io.angzarr.v1.reason)` option
// in reasons.proto and generated into angzarr-proto (decision 14.60), never
// typed here. A wrapped cause flattens under `cause` as `cause.<arg>`; a
// third-party library's own text travels verbatim as `ext_err_txt`
// (decision 14.37, owner's rulings 2026-10-29, late), the one text an arg
// may hold.
use angzarr_proto::v1::reason_args;

/// Where a failing fold failed: the page, when known, else the batch's
/// sequence range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoldAt<'a> {
    Page { sequence: u64, type_url: &'a str },
    Range { first: u64, last: u64 },
}

/// A coded business/framework error: the form every failure takes before
/// crossing a boundary, a KEY and an ARGUMENT MAP (decision 14.37). `code`
/// is the cross-language SCREAMING_SNAKE key: the `ErrorInfo.reason` and
/// the status message alike ([`Self::status_message`]); `extras` are the
/// args, the `ErrorInfo` metadata, a wrapped cause flattened into them as
/// `cause` and `cause.<arg>`; `errors` are the errors it lists, typed
/// ([`Self::with_errors`]); `grpc` is resolved at construction, and is the
/// status it travels with. No constructor takes text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodedError {
    pub code: String,
    pub extras: BTreeMap<String, String>,
    /// The errors this one lists, in the order they happened, each coded
    /// as it is alone: a store's cascade, its failed write then its
    /// rollback's failure. Empty for an error alone. On the wire they are
    /// the `errors` list arm of its `Diagnostic` ([`Self::diagnostic`]),
    /// never text in `extras`.
    pub errors: Vec<CodedError>,
    pub grpc: GrpcCode,
}

/// The name a failure's list of errors travels under, as its
/// `Diagnostic`'s list arm.
const ERRORS: &str = "errors";

/// The fully-qualified type name a type URL names: what follows its last
/// `/`, whatever the prefix, or the whole URL when it has none. The one
/// reader of an incoming type's name: a refusal's key, and the crate's
/// `type_name_from_url`. It lives here because the coded-error vocabulary
/// references nothing else in the router (archlint.toml).
pub(crate) fn type_name(type_url: &str) -> &str {
    match type_url.rfind('/') {
        Some(idx) => &type_url[idx + 1..],
        None => type_url,
    }
}

/// A command's TYPED refusal, packed: one of the command's
/// `CommandOptions.refuses` types (options.proto; decision 14.82). It is
/// the business's answer, never an error status (decision 14.124): the
/// router answers it OK, in `HandleResponse`'s refused arm, and the
/// refusing aggregate records nothing. Only a command may refuse; a fact's
/// handling, a policy, a process manager and a projector cannot, and a
/// refusal reaching one of them is a bug whose cause is the refusal's key,
/// its fully-qualified type ([`Bug::from_error`]).
///
/// Its display is that key, never English (decision 14.37).
#[derive(Debug, Clone, PartialEq)]
pub struct Refusal(angzarr_proto::Any);

impl Refusal {
    /// The refusal `packed` (an `Any` of one of the command's `refuses`
    /// types), as generated code packs it.
    pub fn new(packed: angzarr_proto::Any) -> Self {
        Refusal(packed)
    }

    /// `message` packed under the canonical type-URL prefix.
    pub fn of<M: prost::Message + prost::Name>(message: &M) -> Self {
        Refusal(angzarr_proto::Any {
            type_url: M::type_url(),
            value: message.encode_to_vec().into(),
        })
    }

    /// The packed refusal.
    pub fn packed(&self) -> &angzarr_proto::Any {
        &self.0
    }

    /// The packed refusal, owned.
    pub fn into_packed(self) -> angzarr_proto::Any {
        self.0
    }

    /// Its key: the refusal's fully-qualified type name, read as every
    /// incoming type is ([`type_name`]).
    pub fn key(&self) -> &str {
        type_name(&self.0.type_url)
    }

    /// The bug this refusal is where nothing may refuse:
    /// ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, its cause the refusal's key,
    /// the refusal object dropped.
    pub(crate) fn as_bug(&self) -> CodedError {
        CodedError::bug(self.key(), [])
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.key())
    }
}

impl std::error::Error for Refusal {}

/// What a business handler may answer besides its events: a command's
/// typed refusal ([`Refusal`], the business's answer), a coded error
/// (classified failures keep their code and gRPC code) or an unclassified
/// error, which the boundary maps to ANGZARR_REASON_UNHANDLED_HANDLER_ERROR
/// with no cause. `Other`'s text is for the handler's own log; it never
/// crosses a boundary (decision 14.37).
#[derive(Debug)]
pub enum HandlerError {
    Refused(Refusal),
    Coded(CodedError),
    Other(String),
}

impl From<Refusal> for HandlerError {
    fn from(refusal: Refusal) -> Self {
        HandlerError::Refused(refusal)
    }
}

impl From<CodedError> for HandlerError {
    fn from(e: CodedError) -> Self {
        HandlerError::Coded(e)
    }
}

/// A fact handler's failure: a CLASSIFIED BUG, the one failure a fact's
/// handling (its handler or any continuation step) may answer (decision
/// 14.121: Record's answer has no refused arm). It
/// carries a bug code, args and an optional retryable status, or bare text
/// for the handler's own log (which, like [`HandlerError::Other`]'s, never
/// crosses a boundary). It has no refusal: its constructors take a bug
/// code, args and a retryable status only, and [`Bug::from_error`] turns a
/// [`Refusal`] into the bug it is.
///
/// A refusal cannot be put into a `Bug`:
///
/// ```compile_fail
/// use angzarr_router::error::{Bug, Refusal};
/// let _ = Bug::coded(Refusal::new(angzarr_proto::Any::default()), []);
/// ```
///
/// nor the error itself (the representation is private):
///
/// ```compile_fail
/// use angzarr_router::error::{Bug, CodedError};
/// let _ = Bug(CodedError::bug("X", []));
/// ```
///
/// `?` does not convert a [`CodedError`] or a [`HandlerError`] into a
/// `Bug`: the conversion is the deliberate [`Bug::from_error`] or
/// [`BugExt::bug`].
///
/// ```compile_fail
/// use angzarr_router::error::{Bug, CodedError};
/// fn step(e: CodedError) -> Result<(), Bug> {
///     Err(e)?
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bug(BugRepr);

#[derive(Debug, Clone, PartialEq, Eq)]
enum BugRepr {
    /// Unclassified: text for the handler's own log.
    Text(String),
    /// Classified: a bug or retryable bug [`CodedError`], or a router key
    /// that is itself a bug; never a refusal.
    Coded(CodedError),
}

impl Bug {
    /// An unclassified bug: `text` is for the handler's own log and is
    /// never sent ([`HandlerError::Other`]'s rule).
    pub fn new(text: impl std::fmt::Display) -> Self {
        Bug(BugRepr::Text(text.to_string()))
    }

    /// A bug under the handler's own `code` and `args` ([`CodedError::bug`]):
    /// INTERNAL, the code and args as the cause.
    pub fn coded(code: &str, args: impl IntoIterator<Item = (String, String)>) -> Self {
        Bug(BugRepr::Coded(CodedError::bug(code, args)))
    }

    /// A bug the handler marks retryable, under the status it picks
    /// ([`CodedError::retryable_bug`]).
    pub fn retryable(
        status: RetryableStatus,
        code: &str,
        args: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        Bug(BugRepr::Coded(CodedError::retryable_bug(
            status, code, args,
        )))
    }

    /// The bug `err` is, by a deliberate call: a [`CodedError`] keeps its
    /// code, args and status (it is a bug or a router key already; an
    /// undecodable payload stays ANGZARR_REASON_PAYLOAD_UNDECODABLE), and a
    /// [`Refusal`] becomes a bug carrying its key, the refusal's type, as
    /// the cause (C-0875); any other error is an unclassified bug with its
    /// text for the log.
    pub fn from_error<E: std::error::Error + 'static>(err: E) -> Self {
        let any: &dyn std::any::Any = &err;
        if let Some(coded) = any.downcast_ref::<CodedError>() {
            return Bug(BugRepr::Coded(coded.clone()));
        }
        if let Some(refusal) = any.downcast_ref::<Refusal>() {
            return Bug(BugRepr::Coded(refusal.as_bug()));
        }
        Bug::new(err)
    }
}

impl std::fmt::Display for Bug {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            BugRepr::Text(text) => f.write_str(text),
            BugRepr::Coded(coded) => std::fmt::Display::fmt(coded, f),
        }
    }
}

/// A bug is what the boundary maps a fact's failure from: unclassified
/// text is [`HandlerError::Other`] (decision 14.72), a classified bug its
/// [`CodedError`].
impl From<Bug> for HandlerError {
    fn from(bug: Bug) -> Self {
        match bug.0 {
            BugRepr::Text(text) => HandlerError::Other(text),
            BugRepr::Coded(coded) => HandlerError::Coded(coded),
        }
    }
}

/// `.bug()` on a `Result` whose error is a std error: the deliberate
/// conversion into a [`Bug`] ([`Bug::from_error`]).
pub trait BugExt<T> {
    fn bug(self) -> Result<T, Bug>;
}

impl<T, E: std::error::Error + 'static> BugExt<T> for Result<T, E> {
    fn bug(self) -> Result<T, Bug> {
        self.map_err(Bug::from_error)
    }
}

/// `cause`'s code under `name`, each of its args under `<name>.<arg>`
/// (decision 14.37).
fn flatten(
    name: &str,
    code: &str,
    args: impl IntoIterator<Item = (String, String)>,
) -> impl Iterator<Item = (String, String)> {
    let name = name.to_string();
    std::iter::once((name.clone(), code.to_string())).chain(
        args.into_iter()
            .map(move |(arg, value)| (format!("{name}.{arg}"), value)),
    )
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

impl CodedError {
    fn coded(
        code: &str,
        extras: impl IntoIterator<Item = (String, String)>,
        grpc: GrpcCode,
    ) -> Self {
        CodedError {
            code: code.to_string(),
            extras: extras.into_iter().collect(),
            errors: Vec::new(),
            grpc,
        }
    }

    /// This error listing `errors`, in the order they happened.
    pub fn with_errors(mut self, errors: impl IntoIterator<Item = CodedError>) -> Self {
        self.errors.extend(errors);
        self
    }

    /// `diagnostic` under `grpc`: its code, its args as text (a number as
    /// its decimal text, a wrapped cause flattened as `cause` and
    /// `cause.<arg>`), and the errors its list arm holds as
    /// [`errors`](Self::errors), each under `grpc` too.
    pub fn from_diagnostic(grpc: GrpcCode, diagnostic: &angzarr_proto::v1::Diagnostic) -> Self {
        use angzarr_proto::v1::diagnostic_arg::Value;
        let (lists, args): (Vec<_>, Vec<_>) = (diagnostic.typed_args.iter().cloned())
            .partition(|arg| matches!(arg.value, Some(Value::List(_))));
        let scalar = angzarr_proto::v1::Diagnostic {
            code: diagnostic.code.clone(),
            typed_args: args,
        };
        let errors = (lists.iter()).flat_map(|arg| match &arg.value {
            Some(Value::List(list)) => list.items.as_slice(),
            _ => &[],
        });
        Self::coded(&diagnostic.code, scalar.flat_args(), grpc)
            .with_errors(errors.map(|error| Self::from_diagnostic(grpc, error)))
    }

    /// The gRPC status message: the reason key itself (decision 14.37).
    pub fn status_message(&self) -> &str {
        &self.code
    }

    /// This error as a key and args (types.proto, the diagnostic region):
    /// its extras as text, then the errors it lists, if any, as its
    /// `errors` list arm, each in order and typed the same way.
    pub fn diagnostic(&self) -> angzarr_proto::v1::Diagnostic {
        let mut wire =
            angzarr_proto::v1::Diagnostic::with_text_args(self.code.clone(), self.extras.clone());
        if !self.errors.is_empty() {
            wire.typed_args.push(angzarr_proto::v1::DiagnosticArg::list(
                ERRORS,
                self.errors.iter().map(CodedError::diagnostic),
            ));
        }
        wire
    }

    /// A command or fact whose type URL reaches no registered handler
    /// (`code` ANGZARR_REASON_UNKNOWN_COMMAND_TYPE or ANGZARR_REASON_NO_FACT_HANDLER): a bug (INTERNAL;
    /// owner ruling, 2026-10-29), its one arg `type_url` the type it was
    /// given (C-0682). The coordinator upcast it, and relays the type as sent
    /// beside it (decision 14.39).
    pub fn unknown_type(reason: AngzarrReason, type_url: &str) -> Self {
        Self::keyed(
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
        Self::keyed(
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
        cause: Option<&angzarr_proto::v1::Diagnostic>,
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
            details.extend(flatten(reason_args::CAUSE, &cause.code, cause.flat_args()));
        }
        Self::keyed(reason, details)
    }

    /// An unclassified error that escaped a business handler (INTERNAL):
    /// ANGZARR_REASON_UNHANDLED_HANDLER_ERROR with no cause. What escaped stays in the
    /// handler's own log.
    pub fn unhandled() -> Self {
        Self::keyed(AngzarrReason::UnhandledHandlerError, [])
    }

    /// A business handler that panicked (INTERNAL): ANGZARR_REASON_UNHANDLED_HANDLER_ERROR
    /// with cause ANGZARR_REASON_HANDLER_PANICKED. The panic's message stays in the
    /// handler's own log.
    pub fn panicked() -> Self {
        Self::bug(AngzarrReason::HandlerPanicked.as_str_name(), [])
    }

    /// A bug: a defect, never a business answer, an aggregate's own key
    /// included (a rejection that is not a typed refusal is a bug). It
    /// goes out as ANGZARR_REASON_UNHANDLED_HANDLER_ERROR (INTERNAL), with `code` and `details` as its cause, flattened as
    /// `cause=<code>` and `cause.<arg>=<value>` (decision 14.37); the
    /// runtime alerts it and dead-letters the input, and it never reaches
    /// a policy's ReactToRefusal.
    pub fn bug(code: &str, details: impl IntoIterator<Item = (String, String)>) -> Self {
        Self::keyed(
            AngzarrReason::UnhandledHandlerError,
            flatten(reason_args::CAUSE, code, details),
        )
    }

    /// A bug the handler marks retryable (an external dependency that is
    /// down), under the status it picks (decision 14.37, owner's rulings
    /// 2026-10-29, latest): that status, ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, `code`
    /// and `details` as its cause, flattened as [`Self::bug`]'s are. The
    /// runtime retries it with capped backoff, then dead-letters it; it
    /// never reaches a policy's ReactToRefusal.
    pub fn retryable_bug(
        status: RetryableStatus,
        code: &str,
        details: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        Self::coded(
            AngzarrReason::UnhandledHandlerError.as_str_name(),
            flatten(reason_args::CAUSE, code, details),
            status.into(),
        )
    }

    /// The router's own key `reason` with its args `extras`, under the
    /// status its `(io.angzarr.v1.reason)` option declares (decision
    /// 14.65): a type no handler claims, a component's misconfiguration, a
    /// request for a component the router does not host. Every router key
    /// travels as a status, so none is a readiness refusal.
    pub(crate) fn keyed(
        reason: AngzarrReason,
        extras: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        let grpc = GrpcCode::of_surface(reason.surface()).unwrap_or(GrpcCode::Internal);
        Self::coded(reason.as_str_name(), extras, grpc)
    }
}

/// In process too, an error shows as its code then its args, ` name=value`
/// each, a wrapped cause flattened as on the wire, a value quoted where it
/// would not parse back ([`write_value`]), then the errors it lists, each
/// as it shows, in order, in brackets (` errors=[a x=1, b]`); never English
/// (decision 14.37, owner's clarification of 2026-10-29).
impl std::fmt::Display for CodedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.code)?;
        for (name, value) in &self.extras {
            write!(f, " {name}=")?;
            write_value(f, value)?;
        }
        if self.errors.is_empty() {
            return Ok(());
        }
        write!(f, " {ERRORS}=[")?;
        for (i, error) in self.errors.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{error}")?;
        }
        f.write_str("]")
    }
}

/// `value` as a display writes it (decision 14.37, owner ruling
/// 2026-10-29): bare, unless it would not parse back (empty, or holding
/// whitespace, `=`, `"` or `\`), then double-quoted with its `"` and `\`
/// backslash-escaped.
fn write_value(f: &mut std::fmt::Formatter<'_>, value: &str) -> std::fmt::Result {
    let ambiguous = value.is_empty()
        || value
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '=' | '"' | '\\'));
    if !ambiguous {
        return f.write_str(value);
    }
    f.write_str("\"")?;
    for c in value.chars() {
        if matches!(c, '"' | '\\') {
            f.write_str("\\")?;
        }
        write!(f, "{c}")?;
    }
    f.write_str("\"")
}

/// A CodedError is a std error, so an applier may fail with one: a failing
/// fold then carries it as its `cause`.
impl std::error::Error for CodedError {}

/// The single handler-error mapping where nothing may refuse (a fact's
/// handling, a policy, a process manager, a projector, an upcaster): coded
/// errors pass through carrying their resolved gRPC code, but a handler's
/// own INVALID_ARGUMENT or ABORTED, which is its bug ([`own_status`]); a
/// [`Refusal`] is the bug it is there, its key the cause; unclassified
/// errors become ANGZARR_REASON_UNHANDLED_HANDLER_ERROR (INTERNAL) with
/// no cause, their text left to the handler's own log.
pub fn map_handler_error(err: HandlerError) -> CodedError {
    match err {
        HandlerError::Refused(refusal) => refusal.as_bug(),
        HandlerError::Coded(coded) => own_status(coded),
        HandlerError::Other(escaped) => {
            tracing::error!(
                code = AngzarrReason::UnhandledHandlerError.as_str_name(),
                escaped = %escaped,
                "a handler's unclassified error"
            );
            CodedError::unhandled()
        }
    }
}

/// A handler's `error` as the runtime takes it (decision 14.163): only the
/// runtime answers INVALID_ARGUMENT and ABORTED. ABORTED is the
/// coordinator's alone, and an INVALID_ARGUMENT blames the caller for the
/// handler's own decision, so a handler answering either under a key of
/// its own has a bug: INTERNAL ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, its
/// key the `cause` (the status's name when it has none), its args
/// `cause.<arg>`, `cause.status` the status's name, and the errors it
/// listed its own. An
/// INVALID_ARGUMENT under one of the router's own keys
/// ([`AngzarrReason`]) is the router's answer, and it and every other
/// status pass as answered.
pub fn own_status(error: CodedError) -> CodedError {
    let status = match error.grpc {
        GrpcCode::Aborted => "ABORTED",
        GrpcCode::InvalidArgument if AngzarrReason::from_str_name(&error.code).is_none() => {
            "INVALID_ARGUMENT"
        }
        _ => return error,
    };
    let cause = match error.code.as_str() {
        "" => status,
        code => code,
    };
    let mut args = error.extras;
    args.insert("status".to_string(), status.to_string());
    CodedError::bug(cause, args).with_errors(error.errors)
}

/// Runs a business handler, answering its panic as a bug
/// (ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, cause ANGZARR_REASON_HANDLER_PANICKED; decision 14.37) and
/// mapping its error ([`map_handler_error`]). The panic's message stays in
/// the handler's own log; the router answers rather than unwinding into its
/// host.
pub(crate) fn call_handler<T>(
    handler: impl FnOnce() -> Result<T, HandlerError>,
) -> Result<T, CodedError> {
    call_command(handler)?.map_err(|refusal| refusal.as_bug())
}

/// [`call_handler`] for a command's handler, the one that may refuse: its
/// [`Refusal`] is its business answer, `Ok(Err(refusal))`, and every other
/// failure the status it maps to.
pub(crate) fn call_command<T>(
    handler: impl FnOnce() -> Result<T, HandlerError>,
) -> Result<Result<T, Refusal>, CodedError> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(handler)) {
        Ok(Ok(answer)) => Ok(Ok(answer)),
        Ok(Err(HandlerError::Refused(refusal))) => Ok(Err(refusal)),
        Ok(Err(err)) => Err(map_handler_error(err)),
        Err(_) => Err(CodedError::panicked()),
    }
}

#[cfg(test)]
#[path = "error.test.rs"]
mod error_tests;
