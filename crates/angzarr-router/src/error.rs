//! The coded error model: a SCREAMING_SNAKE key and an argument map, and
//! the single handler-error → gRPC mapping table (decision 14.37). No
//! English crosses a boundary: the gRPC status message IS the key, the
//! `google.rpc.ErrorInfo` (domain `angzarr.io`) carries the same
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
//! reaches a policy's HandleRefusal, are the coordinator's. No class,
//!
//! ```compile_fail
//! use angzarr_router::error::ErrorClass;
//! ```
//!
//! no status's class,
//!
//! ```compile_fail
//! let _ = angzarr_router::error::Code::Internal.class();
//! ```
//!
//! no business-refusal test,
//!
//! ```compile_fail
//! let _ = angzarr_router::error::Code::Internal.is_business_refusal();
//! ```
//!
//! and no refused policy's view of an answer:
//!
//! ```compile_fail
//! let _ = angzarr_router::error::CodedError::unhandled().refusal_response();
//! ```

/// The coded error and its status, angzarr-proto's: the form every failure
/// takes before crossing a boundary.
pub use angzarr_proto::google::rpc::Code;
pub use angzarr_proto::{CodedError, FoldAt, PayloadKind, RetryableStatus};

/// The router's reason keys (decisions 14.37, 14.42, 14.44) are core's
/// [`AngzarrReason`], reasons.proto's one enum for core's layer (decision
/// 14.104): one value per condition, each answered as its full value name
/// ([`AngzarrReason::as_str_name`], `ANGZARR_REASON_` included), its own
/// status message and `ErrorInfo` reason. The router raises only the keys
/// whose comment says "Raised by the router"; the coordinator's are its
/// own.
pub use angzarr_proto::v1::AngzarrReason;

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
/// `CommandOptions.refuses` types (options.proto; decision 14.82). It is the
/// business's answer, never an error status (decision 14.124): the router
/// answers it OK, in `HandleResponse`'s refused arm, and the refusing aggregate
/// records nothing. Only a command may refuse; a fact's handling, a policy and
/// a projector cannot, and a refusal reaching one of them is a bug whose cause
/// is the refusal's key, its fully-qualified type ([`Bug::from_error`]).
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
    /// never sent ([`HandlerError::Other`]'s rule). The log keeps it when the
    /// stream is deleted: no person's data in it.
    pub fn new(text: impl std::fmt::Display) -> Self {
        Bug(BugRepr::Text(text.to_string()))
    }

    /// A bug under the handler's own `code` and `args` ([`CodedError::bug`]):
    /// INTERNAL, the code and args as the cause.
    ///
    /// **An arg outlives the stream**: its value goes to the log and into dead
    /// letters, other streams' too, and stays there when the stream is deleted. Give
    /// ids, and never a person's data.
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

    /// A bug under the handler's own `code` and `args` that answers
    /// UNIMPLEMENTED: the code to handle the event has not been written.
    pub fn unimplemented(code: &str, args: impl IntoIterator<Item = (String, String)>) -> Self {
        Bug(BugRepr::Coded(CodedError::new(
            Code::Unimplemented,
            code,
            args,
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

/// The single handler-error mapping where nothing may refuse (a fact's
/// handling, a policy, a projector, an upcaster): coded errors pass through
/// carrying their resolved gRPC code, but a handler's own INVALID_ARGUMENT or
/// ABORTED, which is its bug ([`own_status`]), or its word that somebody could
/// not be reached or could not read a format (`of_the_authors`); a [`Refusal`] is the bug it is
/// there, its key the cause; unclassified errors become
/// ANGZARR_REASON_UNHANDLED_HANDLER_ERROR (INTERNAL) with no cause, their text
/// left to the handler's own log.
pub fn map_handler_error(err: HandlerError) -> CodedError {
    match err {
        HandlerError::Refused(refusal) => refusal.as_bug(),
        HandlerError::Coded(coded) => own_status(of_the_authors(coded)),
        HandlerError::Other(escaped) => {
            // Outside every step: the text can quote the message, and no trace may
            // hold that (MANAGE-TRACE-003).
            tracing::error!(
                parent: None,
                code = AngzarrReason::UnhandledHandlerError.as_str_name(),
                escaped = %escaped,
                "a handler's unclassified error"
            );
            CodedError::unhandled()
        }
    }
}

/// `error`, answered by the author's code, which therefore ran: no word that
/// somebody did not run it ([`CodedError::of_logic`]), nor
/// `ANGZARR_REASON_FORMAT_UNSUPPORTED`, which a component library answers before
/// that code is called. Where only the answer is seen, which of the two said the
/// second cannot be told, so it is told here.
fn of_the_authors(error: CodedError) -> CodedError {
    if error.key != AngzarrReason::FormatUnsupported.as_str_name() {
        return error.of_logic();
    }
    CodedError {
        code: error.code,
        ..CodedError::bug(&error.key, error.args).with_errors(error.errors)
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
    let status = match error.code {
        Code::Aborted => "ABORTED",
        Code::InvalidArgument if AngzarrReason::from_str_name(&error.key).is_none() => {
            "INVALID_ARGUMENT"
        }
        _ => return error,
    };
    let cause = match error.key.as_str() {
        "" => status,
        code => code,
    };
    let mut args = error.args;
    args.insert("status".to_string(), status.to_string());
    CodedError::bug(cause, args).with_errors(error.errors)
}

/// Runs a business handler, answering its panic as a failure that may pass
/// (UNAVAILABLE, ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, cause ANGZARR_REASON_HANDLER_PANICKED; decision 14.37) and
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
