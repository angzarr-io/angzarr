//! Where the kernel meets angzarr-router: the router owns business
//! dispatch (handlers, typed refusals, a decision's continuations); this
//! module turns what the router answers into the kernel's terms.
//!
//! - The router's answers keep their codes: a spec key (an
//!   `AngzarrReason`, the router's or the kernel's own, answered in the
//!   router's shape) is the kernel's code too, verbatim, with its args, so
//!   [`KernelError::Router`](super::KernelError::Router) needs no table
//!   (decision 14.60).
//! - [`Rejected`]: an aggregate's typed refusal, as the caller receives it
//!   (decision 14.95: typed refusals only): its key and args, its typed
//!   refusal object and the business status it travelled as.
//! - The table a typed [`Aggregate`] is dispatched by: the router's
//!   `AggregateDispatch` over the aggregate's state, folding with the aggregate's
//!   own `apply`, with the state's codec; the aggregate's handlers are
//!   registered on it.

use std::fmt;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::task::Poll;

use angzarr_coordinator_base::{flat_args, DiagnosticToWire, Written};
use angzarr_ports::{tombstone, BoxFuture};
use angzarr_proto::v1::{AngzarrReason, Serialization};
use angzarr_proto::{payload, Any};
use angzarr_router::aggregate::AggregateDispatch;
use angzarr_router::cpb;
use angzarr_router::error::{
    Code, CodedError, HandlerError, PayloadKind, Refusal, RetryableStatus,
};
use angzarr_router::rebuild::{FoldFailure, Rebuilder};
use angzarr_router::{Deadline, PageContext};
use coded_diagnostic::{code, Arg, Diagnostic, Report};

use super::aggregate::{restored, Aggregate, State};
use super::error::PayloadError;
use super::markup::TypedRefusal;
use super::payload::{type_name, Payload};

/// An aggregate's typed refusal of a command, as its caller receives it
/// (decision 14.124): the refused arm of the answer, never a status. The
/// typed refusal object is one of the command's `refuses` types; its
/// report is its key (the refusal's fully-qualified type) with no args.
/// The refusing aggregate recorded nothing.
///
/// An aggregate's handler in this process refused with a value (a generated
/// aggregate's refusal object, a hand-written aggregate's own), which its packed
/// object still is, to match as a value ([`Rejected::rejection`]); a
/// refusal from another process is its object alone. Two rejections are
/// equal when their objects are. Its report is boxed, so a host's
/// `Result<_, Failure<Rejected>>` stays under clippy's `result_large_err`
/// bound.
#[derive(Clone, Debug)]
pub struct Rejected {
    report: Box<Report>,
    refusal: TypedRefusal,
    serialization: Option<Serialization>,
}

impl PartialEq for Rejected {
    fn eq(&self, other: &Rejected) -> bool {
        self.refusal == other.refusal && self.serialization == other.serialization
    }
}

impl Rejected {
    /// The typed refusal `refusal`, packed, as the kernel answers it.
    pub(crate) fn of(refusal: Written) -> Rejected {
        let Written {
            payload,
            serialization,
        } = refusal;
        Rejected {
            report: Box::new(Report::new(type_name(&payload.type_url).to_string())),
            refusal: TypedRefusal::packing(payload),
            serialization,
        }
    }

    /// The typed refusal, packed, and how its bytes were made: what whoever
    /// is told of the refusal elsewhere is sent.
    pub fn written(&self) -> Written {
        Written {
            payload: self.refusal_object().clone(),
            serialization: self.serialization.clone(),
        }
    }

    /// The aggregate's own refusal, as its handler in this process made it,
    /// if it is an `R`; or any that it made, as the [`TypedRefusal`] it is.
    /// `None` for a refusal from another process (its
    /// object alone: [`Rejected::refusal_object`]), and for any other type.
    pub fn rejection<R: std::any::Any>(&self) -> Option<&R> {
        let made = payload::object(self.refusal.packed())?;
        let packed: &dyn std::any::Any = &self.refusal;
        let beside = made.downcast_ref().map(|Beside(value)| value);
        (beside.or_else(|| made.downcast_ref())).or_else(|| packed.downcast_ref())
    }

    /// The refusal as a report: its key.
    pub fn report(&self) -> &Report {
        &self.report
    }

    /// The typed refusal object, packed: what a refused policy's HandleRefusal
    /// is handed.
    pub fn refusal_object(&self) -> &Any {
        self.refusal.packed()
    }

    /// The typed refusal object, as `T`, if it is one.
    pub fn refusal<T: super::markup::DomainMessage>(&self) -> Option<Arc<T>> {
        self.refusal.object()
    }
}

impl fmt::Display for Rejected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.report.fmt(f)
    }
}

impl Diagnostic for Rejected {
    fn code(&self) -> &str {
        self.report.code()
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        self.report.args()
    }
}

/// Whether the router's `error` is a fatal bug ([`class`](super::class):
/// INTERNAL, UNKNOWN, DATA_LOSS). A handler's bug is
/// ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, its own code and args its
/// `cause`; the router's own errors on malformed input are bugs too. The
/// kernel never tries it again.
pub(crate) fn is_handler_fault(error: &CodedError) -> bool {
    super::error::class(error.code as i32) == super::error::Class::BugFatal
}

/// A handler's failure as the kernel takes it (decision 14.163): only the
/// runtime answers INVALID_ARGUMENT and ABORTED. ABORTED is the
/// coordinator's alone (its three keys; the owner's ruling Q1), and a
/// destination's INVALID_ARGUMENT blames its sender, so a handler
/// answering either under a key of its own has a bug: INTERNAL
/// ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, its key the `cause` (the
/// status's name when it has none), its args `cause.<arg>` and
/// `cause.status` the status's name, never run again as a race would be. An INVALID_ARGUMENT under a key of
/// `AngzarrReason` is the router's own answer, and it and every other
/// failure are taken as answered: the router's one rule
/// ([`angzarr_router::error::own_status`]), applied again here to a
/// handler the router does not wrap (a remote one, one written by hand).
///
/// Nor is it a coordinator's word, that the handler was not given the message
/// ([`CodedError::of_logic`]). `ANGZARR_REASON_HANDLER_UNAVAILABLE` is taken as
/// answered: a remote handler's client says it here of one that it did not reach.
pub(crate) fn from_handler(error: CodedError) -> CodedError {
    let of_its_client = error.key == AngzarrReason::HandlerUnavailable.as_str_name();
    let error = if of_its_client {
        error
    } else {
        error.of_logic()
    };
    angzarr_router::error::own_status(error)
}

/// A hand-written handler's typed refusal (decision 14.124): `refusal`,
/// one of the command's `refuses` types, packed, as the router carries it
/// (the refused arm of its answer).
///
/// `rejection`, the refusal as the handler made it, is kept for the
/// kernel's caller, typed ([`Rejected::rejection`]), when the kernel
/// dispatched the handler in this process. Whoever reads the refusal as a
/// message is given what `refusal`'s bytes say.
pub fn rejection<R: Send + Sync + 'static>(rejection: R, refusal: Any) -> HandlerError {
    let type_url = refusal.type_url.clone();
    let encode = move |_: &Beside<R>| refusal.value.clone().into();
    let beside = Beside(rejection);
    HandlerError::Refused(Refusal::new(payload::made(type_url, beside, encode)))
}

/// A handler's own value beside the refusal it travels as: a type of its own,
/// so that it is never taken for that message, which nothing checks it says
/// the same as.
struct Beside<R>(R);

/// What the call of business code `call` makes answers, a panic of it (in
/// making it, or in any poll of it) answered as a crash
/// ([`CodedError::panicked`]): it unwinds into no caller, and its caller
/// tries it as it does any failure that may pass. A panicked call is not
/// polled again. One whose destructor panics once it has answered is a crash
/// too. One that is dropped before it has answered drops its work, whose panic is
/// whoever drops it to catch ([`guarded`], [`crashes`]).
pub(crate) async fn caught<T, F>(call: impl FnOnce() -> F) -> Result<T, CodedError>
where
    F: Future<Output = Result<T, CodedError>>,
{
    let Ok(mut work) = catch_unwind(AssertUnwindSafe(|| Box::pin(call()))) else {
        return Err(CodedError::panicked());
    };
    let answered = std::future::poll_fn(|cx| {
        catch_unwind(AssertUnwindSafe(|| work.as_mut().poll(cx)))
            .unwrap_or_else(|_| Poll::Ready(Err(CodedError::panicked())))
    })
    .await;
    match crashes(work) {
        true => Err(CodedError::panicked()),
        false => answered,
    }
}

/// [`caught`], whose panic as it is dropped unanswered goes no further: whoever
/// asked has left.
pub(crate) async fn guarded<T, F>(call: impl FnOnce() -> F) -> Result<T, CodedError>
where
    F: Future<Output = Result<T, CodedError>>,
{
    let mut work = Contained(Some(Box::pin(caught(call))));
    std::future::poll_fn(|cx| match work.0.as_mut() {
        Some(work) => work.as_mut().poll(cx),
        None => Poll::Ready(Err(CodedError::panicked())),
    })
    .await
}

/// What is dropped with no panic of it going further.
struct Contained<W>(Option<W>);

impl<W> Drop for Contained<W> {
    fn drop(&mut self) {
        let _crashed = crashes(self.0.take());
    }
}

/// Whether `work` panics as it is dropped, which goes no further.
pub(crate) fn crashes<T>(work: T) -> bool {
    catch_unwind(AssertUnwindSafe(|| drop(work))).is_err()
}

/// A handler's bug, as the router carries it (decision 14.37): INTERNAL
/// ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, the bug's code as its `cause`
/// and its args, flattened, as `cause.<arg>`; never a refusal.
pub(crate) fn bug(bug: &dyn Diagnostic) -> HandlerError {
    HandlerError::Coded(CodedError::bug(bug.code(), flat_args(bug)))
}

/// A spec key the kernel raises (decision 14.65): its full name, the code
/// it travels as, and how its `(io.angzarr.v1.reason)` option says it
/// surfaces, generated into angzarr-proto (or a transport's crate). A key
/// travels under its declared status and no other.
pub trait SpecKey: Copy {
    /// The key: its value's full name, prefix included.
    fn key(self) -> &'static str;
    /// How its option says it surfaces.
    fn surface(self) -> Option<angzarr_proto::ReasonSurface>;
    /// The gRPC code it travels with: its declared status's
    /// ([`angzarr_proto::ReasonSurface::status`]). A readiness key never
    /// travels as a status, so it has none.
    fn grpc(self) -> Option<Code> {
        self.surface()?.status()
    }
}

impl SpecKey for angzarr_proto::v1::AngzarrReason {
    fn key(self) -> &'static str {
        self.as_str_name()
    }
    fn surface(self) -> Option<angzarr_proto::ReasonSurface> {
        angzarr_proto::v1::AngzarrReason::surface(self)
    }
}

/// The spec key `key` with its args, as a coded error under the status its
/// option declares (decision 14.65; [`CodedError::surfaced`]).
pub fn spec_coded(
    key: impl SpecKey,
    args: impl IntoIterator<Item = (String, String)>,
) -> CodedError {
    CodedError::surfaced(key.key(), key.surface(), args)
}

/// A pipeline rule's `verdict` ([`angzarr_coordinator_base::rules::Verdict`]), its
/// spec key and args, in the router's shape ([`spec_coded`]).
pub(crate) fn verdict(verdict: angzarr_coordinator_base::rules::Verdict) -> CodedError {
    spec_coded(verdict.reason, verdict.args)
}

// ------------------------------------------------------------- the table

/// The router's table for typed aggregate `D`, before its handlers: named
/// `D::NAME`, folding through `D::apply` ([`rebuilder`]), answering
/// `program_version` (its descriptor's) ([`Offering`] drops the answer's
/// state when it offers none).
pub(crate) fn table<D: Aggregate>(
    fresh: Arc<dyn Fn() -> D::State + Send + Sync>,
    program_version: &str,
) -> AggregateDispatch<D::State> {
    AggregateDispatch::new(
        D::NAME,
        D::NAME,
        rebuilder::<D::State, D::Event>(fresh, D::apply),
    )
    .with_program_version(program_version)
}

/// The rebuilder of a typed state `S` whose stream stores `E`, an aggregate's:
/// folding each event, upcast by the kernel before it is handed over, through
/// `apply` (a tombstone puts the state back to a fresh one from `fresh`), its
/// state's type its anchor, with the state's codec: a delivered starting state
/// restored onto a fresh state, and the state every answer carries, as its
/// [`State::snapshot`] offers it.
pub(crate) fn rebuilder<S: State, E: Payload + 'static>(
    fresh: Arc<dyn Fn() -> S + Send + Sync>,
    apply: fn(&mut S, &E, &PageContext<'_>),
) -> Rebuilder<S> {
    let anchor = <S::Anchor as prost::Name>::full_name();
    let restore_fresh = Arc::clone(&fresh);
    let reset = Arc::clone(&fresh);
    Rebuilder::new(move || fresh())
        .with_fold(move |state, pages, cover| {
            for (index, page) in pages.iter().enumerate() {
                // A tombstone puts the state back to the default.
                if tombstone::is(page) {
                    *state = reset();
                    continue;
                }
                let Some(any) = angzarr_router::stream_event(page) else {
                    continue;
                };
                let event = E::from_any(any).map_err(|error| FoldFailure {
                    page_index: Some(index),
                    cause: Some(unread(any, error)),
                })?;
                apply(state, &event, &PageContext::of(cover, page));
            }
            Ok(())
        })
        .with_state_type(&anchor)
        .with_state_codec(
            move |any| Ok(restored(restore_fresh(), any)?),
            |state: &S| {
                state
                    .snapshot()
                    .map_or_else(Any::default, |anchor| super::payload::pack(&anchor))
            },
        )
}

/// Why the stored event `any` was not folded, `error` being why it was not
/// read, as [`stored_event`] tells the two apart: its type not one that this
/// release knows, or its content damaged.
fn unread(any: &Any, error: PayloadError) -> angzarr_proto::v1::Diagnostic {
    match error {
        PayloadError::UnknownType { .. } => error.to_wire(),
        damaged => super::markup::unreadable(PayloadKind::Event, any, Some(damaged)).diagnostic(),
    }
}

/// The router's `error`, but for a stored event that was not read
/// ([`unread`]), which is no bug of the fold: one that does not decode is lost
/// data, and one of a type that this release does not know may pass, since a
/// newer release may have recorded it.
// @spec AGG-STATE-001
fn stored_event(error: CodedError) -> CodedError {
    use angzarr_proto::v1::{reason_args, AngzarrReason};
    if error.key != AngzarrReason::FoldFailed.as_str_name() {
        return error;
    }
    let why = error.args.get(reason_args::CAUSE).map(String::as_str);
    let args = (error.args.iter()).filter_map(|(name, value)| {
        let name = name.strip_prefix(reason_args::CAUSE)?.strip_prefix('.')?;
        Some((name.to_string(), value.clone()))
    });
    match why {
        Some(why) if why == AngzarrReason::PayloadUndecodable.as_str_name() => {
            CodedError::spec(AngzarrReason::PayloadUndecodable, args)
        }
        Some(why @ code!("payload-unknown-type")) => {
            CodedError::retryable_bug(RetryableStatus::Unavailable, why, args)
        }
        _ => error,
    }
}

/// A typed aggregate's table, as the registry dispatches it: its answers as
/// the router's, but one whose state offers no snapshot carries none, and a
/// stored event that was not read is told as what it is ([`stored_event`]). The
/// router's codec answers a state with every answer, so the table's
/// encodes one that offers none as an `Any` with no type URL, which no
/// state is, and this drops it.
pub(crate) struct Offering<S>(pub(crate) AggregateDispatch<S>);

impl<S> cpb::CommandHandlerService for Offering<S> {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(std::future::ready(
            self.0
                .handle(req)
                .map_err(stored_event)
                .map(|mut response| {
                    if let Some(cpb::handle_response::Answer::Accepted(accepted)) =
                        &mut response.answer
                    {
                        accepted.state = offered(accepted.state.take());
                    }
                    response
                }),
        ))
    }

    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(std::future::ready(
            self.0
                .record(req)
                .map_err(stored_event)
                .map(|mut response| {
                    if let Some(accepted) = &mut response.accepted {
                        accepted.state = offered(accepted.state.take());
                    }
                    response
                }),
        ))
    }
}

/// `state`, unless it is the `Any` with no type URL a state that offers no
/// snapshot is encoded as.
fn offered(state: Option<Any>) -> Option<Any> {
    state.filter(|state| !state.type_url.is_empty())
}

#[cfg(test)]
#[path = "route.test.rs"]
mod tests;
