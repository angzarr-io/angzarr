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

use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::sync::Arc;

use angzarr_ports::{tombstone, Message, Typed};
use angzarr_proto::v1::Sequence;
use angzarr_proto::Any;
use angzarr_router::aggregate::AggregateDispatch;
use angzarr_router::cpb;
use angzarr_router::error::{CodedError, GrpcCode, HandlerError, Refusal};
use angzarr_router::rebuild::{FoldFailure, Rebuilder};
use angzarr_router::PageContext;
use coded_diagnostic::{Arg, Diagnostic, Report};
use prost::Message as _;

use super::aggregate::{Aggregate, State};
use super::diagnostic::DiagnosticToWire;
use super::error::PayloadError;
use super::payload::{type_name, Payload};

/// An aggregate's typed refusal of a command, as its caller receives it
/// (decision 14.124): the refused arm of the answer, never a status. The
/// typed refusal object is one of the command's `refuses` types; its
/// report is its key (the refusal's fully-qualified type) with no args.
/// The refusing aggregate recorded nothing.
///
/// An aggregate's handler in this process refused with a value (a generated
/// aggregate's refusal or choice of refusals, a hand-written aggregate's own), which is kept
/// beside the object, to match as a value ([`Rejected::rejection`]); a
/// refusal from another process is its object alone. Two rejections are
/// equal when their objects are. Its report is boxed, so a host's
/// `Result<_, Failure<Rejected>>` stays under clippy's `result_large_err`
/// bound.
#[derive(Clone, Debug)]
pub struct Rejected {
    report: Box<Report>,
    refusal: Any,
    kept: Option<Kept>,
}

impl PartialEq for Rejected {
    fn eq(&self, other: &Rejected) -> bool {
        self.refusal == other.refusal
    }
}

/// A [`Typed`] refusal, kept in a [`Rejected`]: shown as `..`, since its
/// report shows it.
#[derive(Clone)]
struct Kept(Typed);

impl fmt::Debug for Kept {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("..")
    }
}

impl Rejected {
    /// The typed refusal `refusal`, packed, as the kernel answers it.
    pub(crate) fn of(refusal: Any) -> Rejected {
        Rejected {
            report: Box::new(Report::new(type_name(&refusal.type_url).to_string())),
            refusal,
            kept: None,
        }
    }

    /// The same rejection, keeping `typed`, the refusal its handler made.
    pub(crate) fn kept(self, typed: Option<Typed>) -> Rejected {
        Rejected {
            kept: typed.map(Kept),
            ..self
        }
    }

    /// The aggregate's own refusal, as its handler in this process made it,
    /// if it is an `R`. `None` for a refusal from another process (its
    /// object alone: [`Rejected::refusal_object`]), and for any other type.
    pub fn rejection<R: std::any::Any>(&self) -> Option<&R> {
        let kept: &(dyn std::any::Any + Send + Sync) = &*self.kept.as_ref()?.0;
        kept.downcast_ref::<R>()
    }

    /// The refusal as a report: its key.
    pub fn report(&self) -> &Report {
        &self.report
    }

    /// The typed refusal object, packed: what a refused policy's ReactToRefusal
    /// is handed.
    pub fn refusal_object(&self) -> &Any {
        &self.refusal
    }

    /// The typed refusal object, as `T`, if it is one.
    pub fn refusal<T: super::markup::DomainMessage>(&self) -> Option<T> {
        super::markup::decode_message(&self.refusal).ok().flatten()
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

/// Whether an event handler's failure `error` is its input that does not
/// parse: under the one key for a payload that does not decode, whatever
/// its kind (ANGZARR_REASON_PAYLOAD_UNDECODABLE, decision 14.160), or with
/// it, or a payload's own decode failure ([`PayloadError::DECODE`]), as its
/// `cause` (a typed handler's trigger, read as its generated adapter reads
/// it, and its instance's history, as its state's fold reads it). Told by
/// key alone, never by status: a handler's own error under any other key
/// stays its bug. Such a failure fails the same on every run, so it is
/// dead-lettered and its step done whatever
/// [`OnHandlerFailure`](super::OnHandlerFailure) says (owner's ruling, 2026-12-14:
/// bad parsing never retries).
pub(crate) fn is_unparseable(error: &CodedError) -> bool {
    let cause = error.extras.get(angzarr_proto::v1::reason_args::CAUSE);
    unparsed(&error.code, cause.map(String::as_str))
}

/// [`is_unparseable`], of a failure as the kernel reports it: its code,
/// and its `cause` arg.
pub(crate) fn is_unparseable_report(failure: &Report) -> bool {
    let cause = failure
        .args()
        .into_iter()
        .find_map(|(name, arg)| match arg {
            Arg::Str(cause) if name == angzarr_proto::v1::reason_args::CAUSE => Some(cause),
            _ => None,
        });
    unparsed(failure.code(), cause.as_deref())
}

/// Whether `code`, or its `cause`, is the key of an input that does not
/// parse.
fn unparsed(code: &str, cause: Option<&str>) -> bool {
    use angzarr_proto::v1::AngzarrReason;
    let unparsed = [
        AngzarrReason::PayloadUndecodable.as_str_name(),
        PayloadError::DECODE,
    ];
    unparsed.contains(&code) || cause.is_some_and(|cause| unparsed.contains(&cause))
}

/// Whether the router's `error` is a fatal bug ([`class`](super::class):
/// INTERNAL, UNKNOWN, DATA_LOSS). A handler's bug is
/// ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, its own code and args its
/// `cause`; the router's own errors on malformed input are bugs too. The
/// kernel dead-letters it by its code and args at once, and an event
/// handler's position does as its failure setting says
/// ([`OnHandlerFailure`](super::OnHandlerFailure)). A retryable bug is
/// retried first, then dead-lettered.
pub(crate) fn is_handler_fault(error: &CodedError) -> bool {
    super::error::class(error.grpc as i32) == super::error::Class::BugFatal
}

/// A handler's failure as the kernel takes it (decision 14.163): only the
/// runtime answers INVALID_ARGUMENT and ABORTED. ABORTED is the
/// coordinator's alone (its three keys; the owner's ruling Q1), and a
/// destination's INVALID_ARGUMENT blames its sender, so a handler
/// answering either under a key of its own has a bug: INTERNAL
/// ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, its key the `cause` (the
/// status's name when it has none), its args `cause.<arg>` and
/// `cause.status` the status's name, dead-lettered at once and never run
/// again as a race would be. An INVALID_ARGUMENT under a key of
/// `AngzarrReason` is the router's own answer, and it and every other
/// failure are taken as answered: the router's one rule
/// ([`angzarr_router::error::own_status`]), applied again here to a
/// handler the router does not wrap (a remote one, a hand-written
/// `DynHandler`).
pub(crate) fn from_handler(error: CodedError) -> CodedError {
    angzarr_router::error::own_status(error)
}

/// A hand-written handler's typed refusal (decision 14.124): `refusal`,
/// one of the command's `refuses` types, packed, as the router carries it
/// (the refused arm of its answer).
///
/// `rejection`, the refusal as the handler made it, is kept for the
/// kernel's caller, typed ([`Rejected::rejection`]), when the kernel
/// dispatched the handler in this process.
pub fn rejection<R: Send + Sync + 'static>(rejection: R, refusal: Any) -> HandlerError {
    offer(rejection);
    HandlerError::Refused(Refusal::new(refusal))
}

/// What a dispatch to an aggregate's handlers made in this process, kept
/// beside its protobuf answer ([`catching`]): the refusal its handler
/// offered, as it made it, and the events it emitted, typed, in the order
/// the answer lists them. A handler in another process offers neither.
#[derive(Default)]
pub(crate) struct Caught {
    /// The refusal, as its handler made it.
    pub(crate) refusal: Option<Typed>,
    /// The events, as its handler made them.
    pub(crate) events: Vec<Message>,
}

thread_local! {
    /// What is kept for the dispatch being polled on this thread
    /// ([`catching`]): `None` outside one; inside, what its handler
    /// offered so far.
    static CATCHING: RefCell<Option<Caught>> = const { RefCell::new(None) };

    /// The typed payloads handed beside the dispatch to an event handler
    /// being polled on this thread ([`handing`]): `None` outside one.
    static HANDING: RefCell<Option<Handed>> = const { RefCell::new(None) };
}

/// Keep `rejection`, a handler's refusal as it made it, for the dispatch
/// being polled ([`catching`]); outside one, nothing is kept.
pub(crate) fn offer<R: std::any::Any + Send + Sync>(rejection: R) {
    CATCHING.with(|catching| {
        if let Some(caught) = catching.borrow_mut().as_mut() {
            caught.refusal = Some(Arc::new(rejection));
        }
    });
}

/// Keep `events`, a decision's events as its handler made them, after any
/// kept before them, for the dispatch being polled ([`catching`]);
/// outside one, nothing is kept.
pub(crate) fn offer_events(events: impl IntoIterator<Item = Message>) {
    CATCHING.with(|catching| {
        if let Some(caught) = catching.borrow_mut().as_mut() {
            caught.events.extend(events);
        }
    });
}

/// The dispatch to an aggregate's handlers `dispatch` makes, run, and what
/// its handler kept ([`offer`], [`offer_events`]) while it was made (a
/// handler in process may run as its future is made) or polled: on
/// whatever thread polls it, each poll sees only this dispatch's slot, so
/// concurrent dispatches never share one.
pub(crate) async fn catching<F: Future>(dispatch: impl FnOnce() -> F) -> (F::Output, Caught) {
    let mut caught = Caught::default();
    let work = {
        let _catch = Slot::enter(&CATCHING, &mut caught);
        dispatch()
    };
    let mut work = std::pin::pin!(work);
    let output = std::future::poll_fn(|cx| {
        let _catch = Slot::enter(&CATCHING, &mut caught);
        work.as_mut().poll(cx)
    })
    .await;
    (output, caught)
}

/// The typed payloads of the events a dispatch to an event handler hands
/// it ([`handing`]): each by its sequence (an upcast split's part by its
/// part too) and type URL, the event a handler in this process reads
/// without a decode ([`handed`]). A dispatch is of one stream, so they
/// name one event; a page whose payload is not held in memory (bytes no
/// codec read) is not among them.
#[derive(Clone, Debug, Default)]
pub(crate) struct Handed(Vec<((u64, u32), Message)>);

impl Handed {
    /// `message`, the payload of the event (or part) at `at`.
    pub(crate) fn push(&mut self, at: &Sequence, message: Message) {
        self.0.push(((at.sequence, at.sub), message));
    }

    /// The payload of the event (or part) at `at` whose type URL is
    /// `type_url`.
    fn of(&self, at: &Sequence, type_url: &str) -> Option<&Message> {
        let at = (at.sequence, at.sub);
        (self.0.iter())
            .find(|(held, message)| *held == at && message.type_url() == type_url)
            .map(|(_, message)| message)
    }
}

/// The dispatch to an event handler `dispatch` makes, to be run with
/// `handed`, its events' typed payloads, beside it: what its handler in
/// this process reads ([`handed`]) while the dispatch is made (a handler in
/// process may run then) and on every poll, on whatever thread polls it,
/// each seeing only this dispatch's.
pub(crate) fn handing<F: Future>(mut handed: Handed, dispatch: impl FnOnce() -> F) -> Handing<F> {
    let work = {
        let _hand = Slot::enter(&HANDING, &mut handed);
        dispatch()
    };
    Handing {
        handed,
        work: Box::pin(work),
    }
}

/// A dispatch to an event handler, polled with its events' typed payloads
/// beside it ([`handing`]).
pub(crate) struct Handing<F> {
    handed: Handed,
    work: std::pin::Pin<Box<F>>,
}

impl<F: Future> Future for Handing<F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<F::Output> {
        let this = &mut *self;
        let _hand = Slot::enter(&HANDING, &mut this.handed);
        this.work.as_mut().poll(cx)
    }
}

/// The typed payload of the event (or part) at `at` of type `type_url`, as the
/// dispatch being polled hands it ([`handing`]): `None` outside one, and
/// for an event it hands no payload of.
pub(crate) fn handed(at: &Sequence, type_url: &str) -> Option<Message> {
    HANDING.with(|handing| {
        let handing = handing.borrow();
        handing.as_ref()?.of(at, type_url).cloned()
    })
}

/// One poll's slot in `key`: entered with the dispatch's value so far,
/// and on drop (a panic included) handed back, the slot of whatever was
/// polling before restored.
struct Slot<'c, T: 'static> {
    key: &'static std::thread::LocalKey<RefCell<Option<T>>>,
    value: &'c mut T,
    outer: Option<T>,
}

impl<'c, T: Default + 'static> Slot<'c, T> {
    fn enter(
        key: &'static std::thread::LocalKey<RefCell<Option<T>>>,
        value: &'c mut T,
    ) -> Slot<'c, T> {
        let ours = std::mem::take(value);
        let outer = key.with(|slot| slot.replace(Some(ours)));
        Slot { key, value, outer }
    }
}

impl<T: 'static> Drop for Slot<'_, T> {
    fn drop(&mut self) {
        let outer = self.outer.take();
        if let Some(ours) = self.key.with(|slot| slot.replace(outer)) {
            *self.value = ours;
        }
    }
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
    /// ([`GrpcCode::of_surface`]). A readiness key never travels as a
    /// status, so it has none.
    fn grpc(self) -> Option<GrpcCode> {
        GrpcCode::of_surface(self.surface())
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

/// The spec key `key` with its args `extras`, in the router's shape, under
/// the status its option declares (decision 14.65). A readiness key is
/// never answered so; it is INTERNAL here, the status of the bug answering
/// it would be.
pub fn spec_coded(
    key: impl SpecKey,
    extras: impl IntoIterator<Item = (String, String)>,
) -> CodedError {
    CodedError {
        code: key.key().to_string(),
        extras: extras.into_iter().collect(),
        errors: Vec::new(),
        grpc: key.grpc().unwrap_or(GrpcCode::Internal),
    }
}

/// A pipeline rule's `verdict` ([`angzarr_coordinator_base::rules::Verdict`]), its
/// spec key and args, in the router's shape ([`spec_coded`]).
pub(crate) fn verdict(verdict: angzarr_coordinator_base::rules::Verdict) -> CodedError {
    spec_coded(verdict.reason, verdict.args)
}

/// A diagnostic's args as text pairs ([`angzarr_proto::v1::Diagnostic::flat_args`]):
/// the flat form a coded error's extras and a transport's metadata carry
/// (decision 14.37).
pub(crate) fn flat_args(diagnostic: &dyn Diagnostic) -> Vec<(String, String)> {
    diagnostic.to_wire().flat_args()
}

/// The router's `error` as a report: its key, its args, then the errors
/// it lists, if any, as its `errors` list, each a report the same way.
pub(crate) fn report(error: &CodedError) -> Report {
    let keyed = (error.extras.iter())
        .fold(Report::new(error.code.clone()), |keyed, (name, value)| {
            keyed.arg(name.clone(), value.as_str())
        });
    match error.errors.as_slice() {
        [] => keyed,
        errors => {
            let listed: Vec<Report> = errors.iter().map(report).collect();
            keyed.arg("errors", coded_diagnostic::Arg::list(&listed))
        }
    }
}

// ------------------------------------------------------------- the table

/// The router's table for typed aggregate `D`, before its handlers: named
/// `D::NAME`, folding through `D::apply` ([`rebuilder`]), answering
/// `rules_version` (its descriptor's) ([`Offering`] drops the answer's
/// state when it offers none).
pub(crate) fn table<D: Aggregate>(
    fresh: Arc<dyn Fn() -> D::State + Send + Sync>,
    rules_version: &str,
) -> AggregateDispatch<D::State> {
    AggregateDispatch::new(
        D::NAME,
        D::NAME,
        rebuilder::<D::State, D::Event>(fresh, D::apply),
    )
    .with_rules_version(rules_version)
}

/// The rebuilder of a typed state `S` whose stream stores `E`, an
/// aggregate's or a typed process manager's: folding each event, upcast by
/// the kernel before it is handed over, through `apply` (a tombstone puts
/// the state back to a fresh one from `fresh`), its state's type its
/// anchor, with the state's codec: a delivered starting state restored
/// onto a fresh state, and the state every answer carries, as its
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
                let Some(any) = angzarr_router::page_event(page) else {
                    continue;
                };
                let failed = |cause: &dyn Diagnostic| FoldFailure {
                    page_index: Some(index),
                    cause: Some(cause.to_wire()),
                };
                let event = E::from_any(any).map_err(|e| failed(&e))?;
                apply(state, &event, &PageContext::of(cover, page));
            }
            Ok(())
        })
        .with_state_type(&anchor)
        .with_state_codec(
            move |any| {
                if type_name(&any.type_url) != anchor {
                    return Err(Box::new(PayloadError::UnknownType {
                        type_url: any.type_url.clone(),
                    }));
                }
                let wire =
                    S::Anchor::decode(any.value.clone()).map_err(|error| PayloadError::Decode {
                        type_url: any.type_url.clone(),
                        error,
                    })?;
                let mut restored = restore_fresh();
                restored.restore(wire).map_err(Box::new)?;
                Ok(restored)
            },
            |state: &S| {
                state
                    .snapshot()
                    .map_or_else(Any::default, |anchor| super::payload::pack(&anchor))
            },
        )
}

/// A typed aggregate's table, as the registry dispatches it: its answers as
/// the router's, but one whose state offers no snapshot carries none. The
/// router's codec answers a state with every answer, so the table's
/// encodes one that offers none as an `Any` with no type URL, which no
/// state is, and this drops it.
pub(crate) struct Offering<S>(pub(crate) AggregateDispatch<S>);

impl<S> angzarr_router::router::CommandHandler for Offering<S>
where
    AggregateDispatch<S>: angzarr_router::router::CommandHandler,
{
    fn name(&self) -> &str {
        angzarr_router::router::CommandHandler::name(&self.0)
    }

    fn command_types(&self) -> Vec<String> {
        angzarr_router::router::CommandHandler::command_types(&self.0)
    }

    fn handle(
        &self,
        req: &cpb::HandleRequest,
    ) -> impl Future<Output = Result<cpb::HandleResponse, CodedError>> + angzarr_ports::MaybeSend
    {
        std::future::ready(self.0.handle(req).map(|mut response| {
            if let Some(cpb::handle_response::Answer::Accepted(accepted)) = &mut response.answer {
                accepted.state = offered(accepted.state.take());
            }
            response
        }))
    }

    fn record(
        &self,
        req: &cpb::RecordRequest,
    ) -> impl Future<Output = Result<cpb::RecordResponse, CodedError>> + angzarr_ports::MaybeSend
    {
        std::future::ready(self.0.record(req).map(|mut response| {
            if let Some(accepted) = &mut response.accepted {
                accepted.state = offered(accepted.state.take());
            }
            response
        }))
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
