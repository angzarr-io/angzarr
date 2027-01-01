//! What angzarr-codegen's generated adapters name: the runtime under a
//! generated aggregate, policy, reactor and projector, each adapter implementing the
//! kernel's traits ([`Aggregate`], [`Routed`], [`Policy`], [`AsyncProjector`])
//! over these functions. A hand-written component (the escape hatch,
//! [`GeneratedDescriptors`](super::GeneratedDescriptors)) uses the same
//! functions.
//!
//! - [`Context`]: an aggregate handler's third argument, what it may read
//!   besides itself and its input: one context, and its stream's root ([`Context::root`]).
//!   Whether an input is on the stream that its `(root)` field names is
//!   checked before its handler runs ([`run_command`], [`run_fact`]).
//! - [`PageContext`]: an applier's optional third argument, where its event
//!   sits: its stream, its sequence and its whole metadata.
//! - [`DomainMessage`]: a domain type (angzarr-codegen's domain layer) and
//!   the prost message it travels as, so the router decodes by type URL
//!   into domain types and never hands a handler a wire type.
//! - [`Emits`] and [`Emit`]: what a command handler's `Ok` may be. A shape
//!   (`E`, a tuple, `Option<E>`, `Vec<E>`) is events the router applies, in
//!   order; [`Emit::then`] adds a continuation step the router runs on the
//!   instance after them, within the same decision. It runs as
//!   angzarr-router's own `Emit` (decision 14.104), with no step cap.
//! - [`FactEmit`], [`Bug`] and [`BugExt`]: what a FACT handler returns,
//!   `Result<FactEmit<Self>, Bug>`, angzarr-router's own types. A fact is
//!   never refused, and the signature is the guarantee: its one failure is
//!   a bug. [`Emit`] is the command's.
//! - [`TypedRefusal`]: a command's refusal, one of its declared typed
//!   refusal objects (decision 14.95: typed
//!   refusals only), and [`Unrefusable`], what a command that declares
//!   none fails with.
//! - [`Failed`], [`RetryableStatus`] and [`Fails`]: what a command
//!   handler or a continuation step fails with, a business refusal (an OK
//!   answer, never a status), a fatal bug, or a retryable bug (under the
//!   status it picks).
//! - [`Refused`]: a refusal of a command a policy sent, as its ONE
//!   HandleRefusal callback reads it (decision 14.89).
//! - [`Routed`]: a generated aggregate's handlers, registered on
//!   angzarr-router's table.
//! - [`Policy`], [`Commands`] and [`PolicyContext`]: a policy, its output
//!   and its handler's context. [`Decides`] and [`Ingests`] say what an
//!   aggregate takes, for the checks on a policy.
//! - [`ReactorContext`] and [`Verdict`]: what a reactor's functions read, and
//!   its answer before each act. Its adapter is angzarr-router's
//!   `ReactorService`.
//! - [`AsyncProjector`] and [`ProjectionContext`]: a projector, its
//!   failure a [`Bug`] ([`IntoBug`]), fatal or retryable.
//! - [`assert_step_idempotent`]: the test helper for a continuation step,
//!   which must be idempotent on its own result (there is no step cap).
//! - [`TypeName`]: a message's package and name, as the generated
//!   constants list them.
//! - [`Snapshots`]: a generated aggregate's state,
//!   as its domain type, and its snapshots, [`Snapshots::snapshot`] and
//!   [`Snapshots::restore`], written for a declared state.
//! - The functions the generated adapters call, each stable and public,
//!   so anything they write can be written by hand
//!   (`src/hand_written.test.rs` registers an aggregate and a policy
//!   written so): packing and decoding ([`pack_message`],
//!   [`type_url_of`], [`decode_message`]); running an aggregate's handler as
//!   one decision ([`run_command`], [`run_fact`];
//!   an AGGREGATE_HANDLES command's handler through [`windowed`]);
//!   a policy's answers ([`policy_answer`]); a projector's run ([`projecting`]); a state's descriptor
//!   ([`state_descriptor`]); and its snapshot as its anchor's wire type
//!   ([`snapshot_wire`], [`restore_wire`]).
//! - [`Client`], [`Call`], [`Filled`], [`Takes`], [`IdFor`], [`required`] and [`Refusals`]:
//!   what a generated client of an aggregate calls with, over the coordinator of another program
//!   or of this one, and reads the answer by.
//!
//! Every component here assumes nothing about distribution: the same generated
//! aggregate, policy or projector runs in angzarr-embedded's process or as its
//! own service, with no change to its code.
//!
//! Its types are tested on their own (`markup.test.rs`) and under
//! components written by hand (`hand_written.test.rs`); generated
//! components on them, in angzarr-build's local test apps.

use crate::{Timestamp, WireTime};
use angzarr_ports::StoredInstant;
use std::fmt;
use std::sync::Arc;

use angzarr_proto::v1::event_meta::Causation;
use angzarr_proto::v1::{reason_args as args, AngzarrReason};
use angzarr_proto::v1::{Cover, EventMeta, EventRef, FactOrigin, Sequence, StreamEnded, Uuid};
use angzarr_proto::{ids, payload, Any};
use angzarr_router::cpb;
use angzarr_router::error::{HandlerError, PayloadKind};

use super::aggregate::Aggregate;
use super::error::PayloadError;
use super::payload::Payload as _;
use super::wire::WireError;

/// Where an applied event sits, angzarr-router's: an applier's optional
/// third argument, [`Aggregate::apply`]'s page.
pub use angzarr_router::PageContext;

/// The error a [`Snapshots::restore`] returns, re-exported so generated
/// code needs no dependency of its user's.
pub use coded_diagnostic::Report;

/// angzarr-router's context of the input a handler decides: a
/// [`Context`]'s `command`, and the input's arm with what it alone
/// carries; and the table a [`Routed`] aggregate routes its inputs on.
pub use angzarr_router::aggregate::{AggregateDispatch, CommandContext, InputArm};

/// The statuses a handler's retryable bug may go out under,
/// angzarr-router's: a [`Failed::RetryableBug`]'s status. They are not
/// interchangeable, and the kernel's capped retry and any caller of its
/// own honour the difference:
///
/// - `Unavailable` (UNAVAILABLE): resend; the dependency is down for now.
/// - `DeadlineExceeded` (DEADLINE_EXCEEDED): resend only if the call is
///   idempotent, since the work may have happened. A command is, by its
///   `command_id` (the kernel's deduplication).
/// - `ResourceExhausted` (RESOURCE_EXHAUSTED): wait longer before
///   resending; a quota or a capacity limit was hit.
pub use angzarr_router::error::RetryableStatus;

/// What a FACT handler returns, and its continuation steps (angzarr-router's
/// types, not the markup's): `Result<FactEmit<Self>, Bug>`. A fact already
/// happened, so it is never refused; its one failure is a [`Bug`], which a
/// handler may classify ([`Bug::coded`], [`Bug::retryable`]) and a decode
/// failure keeps its code through `.bug()` ([`BugExt`]). A fact's
/// `FactEmit::then` steps take the router's [`CommandContext`] and return
/// `Result<FactEmit<Self>, Bug>` as well.
pub use angzarr_router::aggregate::FactEmit;

/// A fact handler's, a projector's and a policy's failure: see
/// [`FactEmit`], [`Projecting`] and [`Policy::on_event`].
pub use angzarr_router::error::{Bug, BugExt};

/// What a handler, or a continuation step, reads besides the instance and
/// its input, all read-only: the ONE handler context of every aggregate.
///
/// - [`Context::command`]: angzarr-router's whole
///   [`CommandContext`](angzarr_router::aggregate::CommandContext), as the
///   router hands it to the handler: `cover` (the stream's aggregate, root and
///   edition), `had_prior_events` (events since the stream's
///   latest tombstone), `arm` (a command's
///   expected sequence as sent, or a fact's origin), the input's identity:
///   `command_id` (a client's, a policy's derived one, or, for a fact, the one derived from its origin; a
///   refusal callback's output's is derived from the refused command's)
///   and `correlation_id`, and,
///   for a policy's input, its `causation`, the event the policy reacted
///   to. Nothing the router knows of the input is withheld, and nothing it
///   knows is kept twice.
/// - [`Context::recorded_at`]: the instant the input was accepted and its
///   events will be recorded at, the router's `recorded_at`
///   (`HandleCall.recorded_at`, decision 14.37), sampled by the
///   application and stamped by the kernel, so the handler stays pure:
///   there is no wall clock.
#[derive(Clone, Debug, Default)]
pub struct Context {
    /// angzarr-router's context of the input this handler decides.
    pub command: CommandContext,
}

impl Context {
    /// A context for a handler's own unit tests, recorded at `recorded_at`
    /// with the router's default context otherwise
    /// ([`Context::with_command`] sets it); the kernel builds the real one
    /// from what angzarr-router hands the handler.
    pub fn new(recorded_at: Timestamp) -> Context {
        Context {
            command: CommandContext {
                recorded_at: Some(recorded_at),
                ..CommandContext::default()
            },
        }
    }

    /// This context, with `command` as the router's context of the input,
    /// its instant included.
    pub fn with_command(self, command: CommandContext) -> Context {
        Context { command }
    }

    /// When the events will be recorded (non-decreasing within the stream):
    /// the router's `recorded_at`.
    pub fn recorded_at(&self) -> Timestamp {
        self.command.recorded_at.unwrap_or_default()
    }

    /// The root of the stream the input is for, the router's cover's.
    /// `None` only for a context built by hand without one: the kernel's
    /// check refuses a command to a stream with no root.
    pub fn root(&self) -> Option<&Uuid> {
        self.command
            .cover
            .as_ref()
            .and_then(|cover| cover.root.as_ref())
    }
}

/// A domain type and the wire message it travels as. angzarr-codegen's
/// domain layer emits the impl beside each domain type; a prost message
/// does not implement it, so a handler or applier taking a wire type does
/// not compile.
pub trait DomainMessage: Clone + std::fmt::Debug + Send + Sync + Sized + 'static {
    /// The prost message: its [`prost::Name`] is the type URL the router
    /// routes by.
    type Wire: prost::Message + prost::Name + Default;

    /// This value on the wire.
    fn to_wire(&self) -> Self::Wire;

    /// The aggregate value a decoded message holds, or why it holds none.
    fn from_wire(wire: Self::Wire) -> Result<Self, WireError>;

    /// The stream that its `(root)` field names, if its type marks one: what
    /// [`run_command`] and [`run_fact`] hold an input to. Generated code's alone.
    #[doc(hidden)]
    fn its_root(&self) -> Option<Named> {
        None
    }

    /// The numbers of the fields that its type, a fact's, marks as the parts of
    /// its id: what [`marked_fact_id`] makes one of. Generated code's alone.
    #[doc(hidden)]
    fn id_parts() -> &'static [u32] {
        &[]
    }
}

/// What an input's `(root)` field says.
#[doc(hidden)]
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Named {
    /// The field's value, as text.
    pub key: String,
    /// The root that it names; none for an empty field.
    pub root: Option<Uuid>,
}

/// A continuation step: a pure `&self` method of the aggregate (or a
/// closure over one), run on the instance with every event so far applied.
/// It fails as a handler does ([`Fails`]): a refusal with one of its
/// command's typed refusals, as is or as a [`Failed`], or a bug.
type Step<A> = Box<dyn FnOnce(&A, &Context) -> Result<Emit<A>, Failed<TypedRefusal>>>;

/// Events for the router to apply, in order, and optionally one
/// continuation step to run on the instance after them.
///
/// ```text
/// fn deposit(&self, cmd: &Deposit, ctx: &Context) -> Result<Emit<Self>, Refused> {
///     Ok(Emit::of(Deposited { .. }).then(Self::settle))
/// }
///
/// fn settle(&self, ctx: &Context) -> Result<Option<Rewarded>, Refused> { .. }
/// ```
///
/// The router applies the events, calls the step on the updated instance,
/// applies what it returns, and repeats while there is a continuation: it
/// runs as angzarr-router's `Emit` (decision 14.104). All of it is **one
/// decision**: a refusal from the handler or from any step refuses it all,
/// a bug from any of them fails it all as the handler's bug would, and what
/// is committed is every step's events, in order, in one commit. There is
/// no step cap: a step that always continues never ends, so a step must be
/// idempotent on its own result ([`assert_step_idempotent`]).
///
/// [`Emit::and_end`] ends the stream after them.
///
/// A continuation is the only way a later event is decided from the state
/// after an earlier one. Applying an event never sets off processing: an
/// applier only assigns state.
pub struct Emit<A: Aggregate> {
    events: Vec<A::Event>,
    /// The stream ends after `events`.
    ends: bool,
    next: Option<Step<A>>,
}

/// An answer that ends its stream, after which nothing is added to it: what a
/// generated `and_end()`, and [`Emit::and_end`], makes of the answer `E`. It is
/// that answer again by [`Into`], as a handler returns it:
///
/// ```
/// # use angzarr_embedded::markup::{Emit, Ended};
/// # use angzarr_embedded::Aggregate;
/// # fn answered<A: Aggregate>(retired: Emit<A>) -> Ended<Emit<A>> {
/// retired.and_end()
/// # }
/// ```
///
/// ```compile_fail
/// # use angzarr_embedded::markup::{Emit, Ended};
/// # use angzarr_embedded::Aggregate;
/// # fn answered<A: Aggregate>(retired: Emit<A>, more: Emit<A>) -> Emit<A> {
/// retired.and_end().and(more)
/// # }
/// ```
///
/// An event added to the answer that it is again is the handler's bug,
/// `ANGZARR_REASON_TERMINAL_EVENT_NOT_LAST`, and nothing is recorded.
#[derive(Clone, Debug, PartialEq)]
#[must_use = "an end that is not answered ends nothing"]
pub struct Ended<E>(E);

impl<E> Ended<E> {
    /// `answer`, which says itself that it ends the stream.
    pub fn of(answer: E) -> Ended<E> {
        Ended(answer)
    }

    /// The answer.
    pub fn into_answer(self) -> E {
        self.0
    }
}

impl<A: Aggregate> Emit<A> {
    /// These events, and no continuation.
    pub fn of(events: impl Emits<A>) -> Emit<A> {
        events.into_emit()
    }

    /// Run `step` on the instance once these events are applied. The step
    /// may itself return an `Emit` with a continuation.
    pub fn then<S, O, E>(self, step: S) -> Emit<A>
    where
        S: FnOnce(&A, &Context) -> Result<O, E> + 'static,
        O: Emits<A>,
        E: Fails<A>,
    {
        self.push(Box::new(move |instance, ctx| {
            step(instance, ctx)
                .map(Emits::into_emit)
                .map_err(Fails::into_failed)
        }))
    }

    /// No events and no continuation: what a decision recording nothing
    /// answers.
    pub fn none() -> Emit<A> {
        emitted(Vec::new())
    }

    /// These events, then `next`'s, applied after them, its continuation
    /// after this one's.
    pub fn and(self, next: Emit<A>) -> Emit<A> {
        if self.next.is_none() && !self.ends {
            let mut events = self.events;
            events.extend(next.events);
            return Emit { events, ..next };
        }
        self.push(Box::new(move |_, _| Ok(next)))
    }

    // @spec AGG-OVER-001
    /// These events, and then the stream's end: it keeps its events, its
    /// handlers are told, and it takes no other command or fact. It is not
    /// reopened.
    pub fn and_end(self) -> Ended<Emit<A>> {
        let end = Emit {
            ends: true,
            ..Emit::none()
        };
        Ended(self.and(end))
    }

    /// `step` after this emit's continuation, if it has one, else as it.
    fn push(self, step: Step<A>) -> Emit<A> {
        let next: Step<A> = match self.next {
            None => step,
            Some(first) => {
                Box::new(move |instance, ctx| first(instance, ctx).map(|emit| emit.push(step)))
            }
        };
        Emit {
            next: Some(next),
            ..self
        }
    }
}

impl<A: Aggregate> fmt::Debug for Emit<A>
where
    A::Event: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Emit")
            .field("events", &self.events)
            .field("ends", &self.ends)
            .field("then", &self.next.is_some())
            .finish()
    }
}

/// What a handler's or a step's `Ok` may be, for aggregate `A`:
///
/// - an aggregate event `T`: one event;
/// - a tuple `(T1, T2)`, `(T1, T2, T3)`, `(T1, T2, T3, T4)`: a fixed set,
///   in order;
/// - `Option<T>`: one or none;
/// - `Vec<T>`: any number of one type;
/// - an [`Emit`]: events and a continuation;
/// - one [`Ended`]: these, and then the stream's end.
///
/// A variable list of different types is not a shape (deferred).
pub trait Emits<A: Aggregate> {
    /// The events and the continuation, if any.
    fn into_emit(self) -> Emit<A>;
}

impl<A: Aggregate> Emits<A> for Emit<A> {
    fn into_emit(self) -> Emit<A> {
        self
    }
}

impl<A: Aggregate> Emits<A> for Ended<Emit<A>> {
    fn into_emit(self) -> Emit<A> {
        self.0
    }
}

/// These events, with no continuation.
fn emitted<A: Aggregate>(events: Vec<A::Event>) -> Emit<A> {
    Emit {
        events,
        ends: false,
        next: None,
    }
}

impl<A: Aggregate, T: DomainMessage + Into<A::Event>> Emits<A> for T {
    fn into_emit(self) -> Emit<A> {
        emitted(vec![self.into()])
    }
}

impl<A, T1, T2> Emits<A> for (T1, T2)
where
    A: Aggregate,
    T1: DomainMessage + Into<A::Event>,
    T2: DomainMessage + Into<A::Event>,
{
    fn into_emit(self) -> Emit<A> {
        emitted(vec![self.0.into(), self.1.into()])
    }
}

impl<A, T1, T2, T3> Emits<A> for (T1, T2, T3)
where
    A: Aggregate,
    T1: DomainMessage + Into<A::Event>,
    T2: DomainMessage + Into<A::Event>,
    T3: DomainMessage + Into<A::Event>,
{
    fn into_emit(self) -> Emit<A> {
        emitted(vec![self.0.into(), self.1.into(), self.2.into()])
    }
}

impl<A, T1, T2, T3, T4> Emits<A> for (T1, T2, T3, T4)
where
    A: Aggregate,
    T1: DomainMessage + Into<A::Event>,
    T2: DomainMessage + Into<A::Event>,
    T3: DomainMessage + Into<A::Event>,
    T4: DomainMessage + Into<A::Event>,
{
    fn into_emit(self) -> Emit<A> {
        emitted(vec![
            self.0.into(),
            self.1.into(),
            self.2.into(),
            self.3.into(),
        ])
    }
}

impl<A: Aggregate, T: DomainMessage + Into<A::Event>> Emits<A> for Option<T> {
    fn into_emit(self) -> Emit<A> {
        emitted(self.into_iter().map(Into::into).collect())
    }
}

impl<A: Aggregate, T: DomainMessage + Into<A::Event>> Emits<A> for Vec<T> {
    fn into_emit(self) -> Emit<A> {
        emitted(self.into_iter().map(Into::into).collect())
    }
}

/// That `A` decides command `C`: generated for each command of its
/// adapter, or, for a remote aggregate's command set ([`CommandTarget`]),
/// beside it. What a policy's [`Commands`] is checked against.
pub trait Decides<C: DomainMessage>: CommandTarget {}

/// That `A` ingests fact `F`: generated for each fact of its adapter, or,
/// for a child-hosted aggregate's event set ([`EventSource`]), beside it.
/// What a policy's HandleRefusal callback is checked against: it must return a
/// fact its source ingests; and what a policy's fact for its target is
/// ([`Commands::fact`]).
pub trait Ingests<F: DomainMessage>: EventSource {}

// ---------------------------------------------------------------- refusals

/// A typed refusal object, packed: one of a command's `refuses` types (a
/// [`DomainMessage`] of the command's own aggregate), the refused arm of the
/// command's answer (decision 14.124), keyed by the object's full type
/// name: the object is the refusal's data. A generated aggregate's
/// `Aggregate::Rejection`: what its caller matches
/// ([`Rejected::rejection`](super::Rejected::rejection)).
#[derive(Clone, PartialEq, Debug)]
pub struct TypedRefusal {
    object: Any,
}

impl TypedRefusal {
    /// `object`, packed.
    pub fn of<T: DomainMessage>(object: T) -> TypedRefusal {
        TypedRefusal {
            object: pack_message(object),
        }
    }

    /// `object`, packed already.
    pub(crate) fn packing(object: Any) -> TypedRefusal {
        TypedRefusal { object }
    }

    /// The object's full type name: its `refusal_type`.
    fn refusal_type(&self) -> &str {
        super::payload::type_name(&self.object.type_url)
    }

    /// The object, packed.
    pub fn packed(&self) -> &Any {
        &self.object
    }

    /// The object, as `T`, if it is one.
    pub fn object<T: DomainMessage>(&self) -> Option<Arc<T>> {
        decode_message(&self.object).ok().flatten()
    }
}

impl fmt::Display for TypedRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

/// A typed refusal's key is its type's full name, with no args (decision
/// 14.124: the refusal object is the business's answer, not a reason).
impl coded_diagnostic::Diagnostic for TypedRefusal {
    fn code(&self) -> &str {
        self.refusal_type()
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        Vec::new()
    }
}

/// What a command that declares no refusal fails with: nothing it can
/// refuse with (decision 14.95: a command that lists no refusal cannot
/// refuse, C-0674). Its handler's `Err` is a [`Failed`] of it, so it can
/// still fail with a bug or ask for a re-run.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Unrefusable {}

impl From<Unrefusable> for TypedRefusal {
    fn from(never: Unrefusable) -> TypedRefusal {
        match never {}
    }
}

impl fmt::Display for Unrefusable {
    fn fmt(&self, _f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {}
    }
}

impl coded_diagnostic::Diagnostic for Unrefusable {
    fn code(&self) -> &str {
        match *self {}
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        match *self {}
    }
}

/// What a command handler or a continuation step fails with, one of
/// three classes. `X` is what it refuses with: for a command declaring
/// `refuses`, its refusal type or, for several, the generated choice of
/// them; for one declaring none, [`Unrefusable`].
///
/// - [`Failed::Rejected`]: the aggregate said no, with one of its command's
///   typed refusals. It is the business's answer, an OK answer in the
///   response's refused arm, never a status (decision 14.124), and it
///   reaches the issuing policy's HandleRefusal.
/// - [`Failed::Bug`]: a defect, never a business answer: the report of
///   the bug value (a policy's `Err` is the same), its code and args. It
///   goes out as INTERNAL ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, the code
///   as its `cause` and each arg as `cause.<arg>`, and the input is never
///   tried again.
/// - [`Failed::RetryableBug`]: a defect outside the handler that may
///   clear (a dependency that is down), under the [`RetryableStatus`] the
///   handler picks. It goes out under that status as
///   ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, its cause as a fatal bug's
///   (angzarr-router's `Bug::retryable_bug`); the kernel retries it with
///   capped backoff first. Never a
///   policy's refusal path.
///
/// A handler or step that only refuses keeps returning `X` as is: it
/// converts into a `Failed` by `From`, so `?` on a `Result<_, X>` works
/// inside one returning `Failed<X>`.
///
/// The refusal is boxed, as each refusal of a generated choice is, so a
/// `Failed` is the same small size however large its refusal message
/// grows, and a handler's `Result` stays under clippy's
/// `result_large_err` bound.
///
/// ```text
/// fn gauge(&self, cmd: &Gauge, ctx: &Context) -> Result<Gauged, Failed<Unrefusable>> {
///     if broken { return Err(Failed::bug(&MeterBroke { seat })); }
///     if offline { return Err(Failed::retryable_bug(RetryableStatus::Unavailable, &MeterOffline { seat })); }
///     ..
/// }
///
/// fn hold(&self, cmd: &Hold, ctx: &Context) -> Result<Held, Failed<InsufficientFunds>> {
///     if broken { return Err(Failed::bug(&WalletBroke {})); }
///     Err(Failed::rejected(InsufficientFunds { short }))
/// }
/// ```
#[derive(Clone, PartialEq, Debug)]
pub enum Failed<X> {
    Rejected(Box<X>),
    Bug(Report),
    RetryableBug {
        status: RetryableStatus,
        report: Report,
    },
}

impl<X> Failed<X> {
    /// A refusal with `rejection`.
    pub fn rejected(rejection: impl Into<X>) -> Failed<X> {
        Failed::Rejected(Box::new(rejection.into()))
    }

    /// A bug, keyed by `bug`'s code, with its args.
    pub fn bug(bug: &dyn coded_diagnostic::Diagnostic) -> Failed<X> {
        Failed::Bug(Report::of(bug))
    }

    /// A retryable bug under `status`, keyed by `bug`'s code, with its
    /// args.
    pub fn retryable_bug(
        status: RetryableStatus,
        bug: &dyn coded_diagnostic::Diagnostic,
    ) -> Failed<X> {
        Failed::RetryableBug {
            status,
            report: Report::of(bug),
        }
    }

    /// This failure, its refusal converted into `Y`: a typed refusal
    /// object's into its command's generated choice of refusals, say.
    pub fn widen<Y>(self) -> Failed<Y>
    where
        X: Into<Y>,
    {
        match self {
            Failed::Rejected(rejection) => Failed::Rejected(Box::new((*rejection).into())),
            Failed::Bug(report) => Failed::Bug(report),
            Failed::RetryableBug { status, report } => Failed::RetryableBug { status, report },
        }
    }
}

/// What a command handler that its author has not written fails with: a bug that says
/// where it is.
impl<X> crate::Unwritten for Failed<X> {
    fn unwritten(at: &'static str) -> Self {
        Failed::bug(&AnswerUnwritten { at })
    }
}

/// The failure of a command handler that has the marker `unwritten!`, `at` its file and
/// line.
#[derive(Debug)]
pub(crate) struct AnswerUnwritten {
    pub(crate) at: &'static str,
}

impl fmt::Display for AnswerUnwritten {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for AnswerUnwritten {}

impl coded_diagnostic::Diagnostic for AnswerUnwritten {
    fn code(&self) -> &str {
        coded_diagnostic::code!("answer-unwritten")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![("at", self.at.into())]
    }
}

/// A refusal: a handler's `Err` (or `?`) of what it refuses with.
impl<X> From<X> for Failed<X> {
    fn from(rejection: X) -> Self {
        Failed::rejected(rejection)
    }
}

/// The refusal's code and args, or the report's (decision 14.37): never
/// English.
impl<X: coded_diagnostic::Diagnostic> fmt::Display for Failed<X> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Failed::Rejected(rejection) => coded_diagnostic::display(&**rejection, f),
            Failed::Bug(report) | Failed::RetryableBug { report, .. } => {
                coded_diagnostic::display(report, f)
            }
        }
    }
}

/// What a command handler's or a continuation step's `Err` may be, for
/// aggregate `A`: a [`Failed`] of anything `Into` a [`TypedRefusal`] (a
/// typed refusal, a generated choice of them, [`Unrefusable`]), or a
/// hand-written aggregate's own refusal as is.
pub trait Fails<A: Aggregate> {
    /// This failure, its refusal as a typed refusal.
    fn into_failed(self) -> Failed<TypedRefusal>;
}

impl<A: Aggregate, X: Into<TypedRefusal>> Fails<A> for Failed<X> {
    fn into_failed(self) -> Failed<TypedRefusal> {
        self.widen()
    }
}

// ---------------------------------------------------------------- policies

/// A policy: the kernel's one [`Policy`](super::Policy) trait, which
/// a generated policy's adapter implements (answering refusals) and a hand-written policy
/// implements as it is. Policies should not fail for business reasons:
/// they react to events the application's own aggregates created, so an `Err`
/// is a [`Bug`], its event dead-lettered at once, or, marked retryable
/// ([`Bug::retryable`]), tried again after ever longer pauses until it is handled.
pub use super::policy::{no_refusal_handler, CommandTarget, EventSource, Policy, Refused};
pub use super::reactor::{ReactorContext, Verdict};

/// One output of a policy's answer as the router carries it (decision
/// 14.78): a root, and a payload in the arm its type declares.
pub use angzarr_router::cpb::Output;

/// What a generated client of an aggregate calls with: see
/// [`client`](super::client).
pub use super::client::{
    required, ByField, ByRoot, Call, Client, FactCall, FactName, Filled, IdFor, NamedByField,
    NamedByRoot, Refusals, Takes,
};

/// What a generated client of an ingester is made of: see [`ingest`](super::ingest).
pub use super::ingest::{Feed, FeedPosition, HandIn, HandsIn, IngestClient, IngesterClient};
pub use angzarr_proto_transport_distributed::v1::IngestService;

/// What a generated policy's reaction answers, and what generated code
/// implements for it: see [`outputs`](super::outputs).
pub use super::outputs::{
    natural_root, sent, uuid_root, AggregateRoot, Compensation, Continuation, Outputs, RootError,
    Rooted, Sendable, Sends, SharedFact, Unrooted, Unsendable,
};
/// What an aggregate's generated `fold` calls.
pub use super::stream::fold;

/// What a policy's reaction to an event returns as its `Ok` (its `Err`
/// is a [`Bug`]: tried again first when it is retryable): what it
/// sends its target `T` ([`CommandTarget`]: an aggregate here, or a remote
/// one's command set), each with the root of the stream it is for, in
/// order: commands of types `T` decides ([`Decides`],
/// [`Commands::to`]), and facts of types it ingests ([`Ingests`],
/// [`Commands::fact`]), which it records and never refuses (angzarr
/// decision 14.69).
pub struct Commands<T: CommandTarget> {
    orders: Vec<(Uuid, Any)>,
    /// Whether each of `orders` is a fact, by its index.
    facts: Vec<bool>,
    target: std::marker::PhantomData<fn() -> T>,
}

impl<T: CommandTarget> Commands<T> {
    /// No commands.
    pub fn none() -> Commands<T> {
        Commands {
            orders: Vec::new(),
            facts: Vec::new(),
            target: std::marker::PhantomData,
        }
    }

    /// These outputs and `command`, for the stream of `T` at `root`.
    pub fn to<C>(self, root: Uuid, command: C) -> Commands<T>
    where
        C: DomainMessage,
        T: Decides<C>,
    {
        self.then(root, pack_message(command), false)
    }

    /// These outputs and `fact`, a fact of a type `T` declares one, for
    /// the stream of `T` at `root`: recorded there and never refused.
    pub fn fact<F>(self, root: Uuid, fact: F) -> Commands<T>
    where
        F: DomainMessage,
        T: Ingests<F>,
    {
        self.then(root, pack_message(fact), true)
    }

    /// These outputs and `payload` for `root`, a fact or a command.
    fn then(self, root: Uuid, payload: Any, fact: bool) -> Commands<T> {
        let (mut orders, mut facts) = (self.orders, self.facts);
        orders.push((root, payload));
        facts.push(fact);
        Commands {
            orders,
            facts,
            target: self.target,
        }
    }

    /// Each output, packed, with the root of its stream, in order: a
    /// command, or a fact where [`Commands::is_fact`] says so.
    pub fn orders(&self) -> &[(Uuid, Any)] {
        &self.orders
    }

    /// Whether the output at `index` of [`Commands::orders`] is a fact.
    pub fn is_fact(&self, index: usize) -> bool {
        self.facts.get(index).copied().unwrap_or(false)
    }

    /// Each output as a reaction answers it
    /// ([`Policy::on_event`](super::Policy::on_event)): the Cover of `T`'s
    /// stream at its root and its payload in the arm of its kind, in order.
    pub fn into_outputs(self) -> Vec<cpb::Output> {
        (self.orders.into_iter().zip(self.facts))
            .map(|((root, payload), fact)| {
                super::outputs::output(T::AGGREGATE, root, payload, fact)
            })
            .collect()
    }
}

impl<T: Aggregate> Commands<T> {
    /// These commands and `command`, one of `T`'s, for the stream of `T` at
    /// `root`: a hand-written policy's way to send one of an aggregate's
    /// command payload.
    pub fn send(self, root: Uuid, command: <T as Aggregate>::Command) -> Commands<T> {
        self.then(root, command.into_any(), false)
    }
}

/// What a policy's handler reads besides the event: everything the router
/// delivers with it, none withheld (decision 14.61): the triggering
/// event's `EventRef` (its stream and sequence), the root of that stream,
/// and the event's whole `EventMeta` (its cause, correlation, fact origin,
/// program version and `recorded_at`).
#[derive(Clone, PartialEq, Debug)]
pub struct PolicyContext {
    trigger: EventRef,
    source_root: Uuid,
    correlation_id: Uuid,
    meta: EventMeta,
}

impl PolicyContext {
    /// A context for a policy's own unit tests, its metadata only a
    /// correlation and an instant ([`PolicyContext::of`] takes the whole
    /// of it).
    pub fn new(trigger: EventRef, correlation_id: Uuid, recorded_at: Timestamp) -> Self {
        let meta = EventMeta {
            correlation_id: Some(correlation_id),
            recorded_at: Some(WireTime::of(recorded_at)),
            ..EventMeta::default()
        };
        PolicyContext::of(trigger, meta)
    }

    /// A context for a policy's own unit tests: of the first event of the stream
    /// that `root` names, its instant the Unix epoch.
    pub fn about<R: AggregateRoot>(root: &R) -> Self {
        let trigger = EventRef {
            stream: Some(root.stream()),
            sequence: Some(Sequence::at(0)),
        };
        PolicyContext::new(trigger, root.uuid().clone(), Timestamp::UNIX_EPOCH)
    }

    /// The context of the event `trigger` names, delivered with `meta`:
    /// how the kernel builds it from the committed event.
    pub fn of(trigger: EventRef, meta: EventMeta) -> Self {
        let source_root = root_of(trigger.stream.as_ref());
        PolicyContext {
            trigger,
            source_root,
            correlation_id: meta.correlation_id.clone().unwrap_or_default(),
            meta,
        }
    }

    /// The event reacted to.
    pub fn trigger(&self) -> &EventRef {
        &self.trigger
    }

    /// The root of the stream the event was recorded on, the source's: the
    /// trigger's `stream.root`. A policy whose target stream is the source
    /// stream's counterpart (the same root in another aggregate) sends its
    /// command there. The kernel's trigger always names its stream; a
    /// context built by hand whose trigger names none has the empty root.
    pub fn source_root(&self) -> &Uuid {
        &self.source_root
    }

    /// The event's correlation.
    pub fn correlation_id(&self) -> &Uuid {
        &self.correlation_id
    }

    /// When the event was recorded.
    pub fn recorded_at(&self) -> Timestamp {
        recorded_at(&self.meta)
    }

    /// The event's whole metadata, as delivered.
    pub fn meta(&self) -> &EventMeta {
        &self.meta
    }

    /// The id of the command (or fact) that produced the event: its cause.
    pub fn command_id(&self) -> Option<&Uuid> {
        self.meta.causation.as_ref()?.input_id()
    }

    /// The fact the event records, for a fact's event.
    pub fn fact_origin(&self) -> Option<&FactOrigin> {
        fact_origin_of(&self.meta)
    }

    /// The full version of the build that decided the event.
    pub fn program_version(&self) -> &str {
        &self.meta.program_version
    }
}

/// The fact's origin `meta` names as the event's cause: `None` for a
/// command's event.
fn fact_origin_of(meta: &EventMeta) -> Option<&FactOrigin> {
    match &meta.causation {
        Some(Causation::Fact(cause)) => match &cause.provenance {
            Some(angzarr_proto::v1::fact_cause::Provenance::External(origin)) => Some(origin),
            _ => None,
        },
        _ => None,
    }
}

/// A generated projector: one or more source
/// aggregates, one instance per process, each event it marks handed to its
/// handler for the event's type. It reaches the kernel as any projector
/// does, on the projector port ([`Projected`]): registered with
/// [`Registry::projector`](super::Registry::projector), run apart
/// from the call that committed the events: an event it has a bug on is
/// dead-lettered at once, one it fails on retryably is tried again until it is handled.
/// Projectors run on the async
/// command path, the only one (async everywhere), so there is no guard
/// against blocking on a synchronous one. Several
/// projectors on one aggregate each receive every committed event of it they
/// mark; one's failure does not stop the others.
///
/// It works on one event at a time, whatever streams its events are of: its
/// handlers may change it. While one of them blocks, every stream that it reads
/// waits, and where the application limits a call
/// ([`Settings::logic_within`](super::Settings::logic_within)) an event that has
/// waited so long has a dead letter of its own. A projector that has to go on
/// with the other streams is a `ProjectorService` that takes several calls at
/// once.
///
/// Its name and the aggregates whose events it projects (at least one, each
/// stream's events in their order; [`ProjectionContext::stream`] says which
/// stream an event is from) are its generated descriptor's, never its
/// Rust's (ruling R9).
pub trait AsyncProjector: Send + 'static {
    /// Project `event` (an event of one of its sources, as it is received:
    /// typed when the kernel holds it), from its handler for the event's
    /// type; `None` for a type it does not mark. Generated.
    fn project<'a>(
        &'a mut self,
        event: &'a Received<'a>,
        ctx: &'a ProjectionContext,
    ) -> Option<Projecting<'a>>;
}

/// A generated projector ([`AsyncProjector`]) as its `ProjectorService`:
/// its ONE instance, handed a book,
/// runs its handler for each page it marks, in order, with
/// the page's [`ProjectionContext`]. A failure is its [`Bug`], answered
/// as a remote projector's is (angzarr-router's `map_handler_error`): a
/// coded bug INTERNAL, its code and args the cause, dead-lettered at once;
/// a retryable one ([`Bug::retryable`]) under its status, retried with
/// capped backoff, then dead-lettered.
/// [`Registry::projector`](super::Registry::projector) registers one.
pub struct Projected<P> {
    held: std::sync::Mutex<Held<P>>,
}

/// The one instance, when no dispatch has it out, and the dispatches
/// waiting for it.
struct Held<P> {
    instance: Option<P>,
    waiting: Vec<std::task::Waker>,
}

impl<P: AsyncProjector> Projected<P> {
    /// `projector`, served.
    pub fn new(projector: P) -> Projected<P> {
        Projected {
            held: std::sync::Mutex::new(Held {
                instance: Some(projector),
                waiting: Vec::new(),
            }),
        }
    }
}

impl<P: AsyncProjector> cpb::ProjectorService for Projected<P> {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        _deadline: angzarr_router::Deadline,
    ) -> angzarr_ports::BoxFuture<'a, Result<cpb::ProjectResponse, angzarr_router::error::CodedError>>
    {
        Box::pin(self.projected(request))
    }
}

impl<P: AsyncProjector> Projected<P> {
    /// `request`'s event through the one instance.
    async fn projected(
        &self,
        request: &cpb::EventCall,
    ) -> Result<cpb::ProjectResponse, angzarr_router::error::CodedError> {
        let mut taken = self.take().await;
        let ran = project_event(taken.instance(), request).await;
        drop(taken);
        ran.map_err(|bug| angzarr_router::error::map_handler_error(bug.into()))?;
        Ok(cpb::ProjectResponse::default())
    }
}

impl<P> Projected<P> {
    /// The one instance, out of the lock while it runs: a concurrent
    /// dispatch sleeps until it is back, a turn at a time. It comes back
    /// when its [`Taken`] drops, however the dispatch holding it ends:
    /// returned, dropped mid-run (a deadline, a caller gone) or unwound.
    async fn take(&self) -> Taken<'_, P> {
        std::future::poll_fn(|cx| self.try_take(cx)).await
    }

    /// The instance, if it is in; else `cx` woken when it is back.
    fn try_take(&self, cx: &std::task::Context<'_>) -> std::task::Poll<Taken<'_, P>> {
        let mut held = self.lock();
        match held.instance.take() {
            Some(instance) => std::task::Poll::Ready(Taken {
                from: self,
                instance: Some(instance),
            }),
            None => {
                if !held.waiting.iter().any(|w| w.will_wake(cx.waker())) {
                    held.waiting.push(cx.waker().clone());
                }
                std::task::Poll::Pending
            }
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Held<P>> {
        self.held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The one instance, out of its [`Projected`] while a dispatch runs it:
/// put back, and every waiting dispatch woken, when this drops.
struct Taken<'p, P> {
    from: &'p Projected<P>,
    instance: Option<P>,
}

impl<P> Taken<'_, P> {
    fn instance(&mut self) -> &mut P {
        self.instance
            .as_mut()
            .expect("the instance is out until its Taken drops")
    }
}

impl<P> Drop for Taken<'_, P> {
    fn drop(&mut self) {
        let waiting = {
            let mut held = self.from.lock();
            held.instance = self.instance.take();
            std::mem::take(&mut held.waiting)
        };
        for waker in waiting {
            waker.wake();
        }
    }
}

/// `call`'s event through `projector`'s handler for its type, with its context.
async fn project_event<P: AsyncProjector>(
    projector: &mut P,
    call: &cpb::EventCall,
) -> Result<(), Bug> {
    let page = &call.event;
    let Some(payload) = angzarr_router::page_event(page) else {
        return Ok(());
    };
    let meta = page.meta.clone().unwrap_or_default();
    let ctx = ProjectionContext::of(call.cover.clone(), page.plain_sequence(), meta);
    let event = Received::packed(payload);
    let run = projector.project(&event, &ctx);
    match run {
        Some(run) => run.await,
        None => Ok(()),
    }
}

/// A projector handler's run: awaited by the kernel after the commit. Its
/// failure is a [`Bug`]: coded ([`Bug::coded`]), dead-lettered at once, or
/// retryable ([`Bug::retryable`]), retried to the cap.
pub type Projecting<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Bug>> + Send + 'a>>;

/// The root of `stream`; the empty one, of a context built by hand that names none.
fn root_of(stream: Option<&Cover>) -> Uuid {
    let root = stream.and_then(|stream| stream.root.clone());
    root.unwrap_or_default()
}

/// When the event that `meta` is of was recorded; a context built by hand may
/// say nothing of it, which is the epoch.
fn recorded_at(meta: &EventMeta) -> Timestamp {
    let recorded = meta.recorded_at.as_ref();
    recorded.map(StoredInstant::nearest).unwrap_or_default()
}

/// What a projector's handler reads besides the event: everything the
/// router delivers with it, none withheld (decision 14.61): the stream it
/// is from, its sequence there, and its whole `EventMeta` (its cause,
/// correlation, fact origin, program version and `recorded_at`).
#[derive(Clone, PartialEq, Debug)]
pub struct ProjectionContext {
    stream: Cover,
    source_root: Uuid,
    sequence: u64,
    meta: EventMeta,
}

impl ProjectionContext {
    /// A context for a projector's own unit tests, its metadata only an
    /// instant ([`ProjectionContext::of`] takes the whole of it).
    pub fn new(stream: Cover, sequence: u64, recorded_at: Timestamp) -> Self {
        let meta = EventMeta {
            recorded_at: Some(WireTime::of(recorded_at)),
            ..EventMeta::default()
        };
        ProjectionContext::of(stream, sequence, meta)
    }

    /// A context for a projector's own unit tests: of the first event of the stream
    /// that `root` names, its instant the Unix epoch.
    pub fn about<R: AggregateRoot>(root: &R) -> Self {
        ProjectionContext::new(root.stream(), 0, Timestamp::UNIX_EPOCH)
    }

    /// The context of event `sequence` of `stream`, delivered with `meta`:
    /// how the kernel builds it from the committed event.
    pub fn of(stream: Cover, sequence: u64, meta: EventMeta) -> Self {
        ProjectionContext {
            source_root: root_of(Some(&stream)),
            stream,
            sequence,
            meta,
        }
    }

    /// The source stream.
    pub fn stream(&self) -> &Cover {
        &self.stream
    }

    /// The root of the stream the event was recorded on, the source's, as a policy's
    /// context has it ([`PolicyContext::source_root`]). The kernel's stream always has
    /// one; a context built by hand of a stream without one has the empty root.
    pub fn source_root(&self) -> &Uuid {
        &self.source_root
    }

    /// The event's sequence in its stream.
    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    /// When the event was recorded.
    pub fn recorded_at(&self) -> Timestamp {
        recorded_at(&self.meta)
    }

    /// The event's whole metadata, as delivered.
    pub fn meta(&self) -> &EventMeta {
        &self.meta
    }

    /// The id of the command (or fact) that produced the event: its cause.
    pub fn command_id(&self) -> Option<&Uuid> {
        self.meta.causation.as_ref()?.input_id()
    }

    /// The event's correlation.
    pub fn correlation_id(&self) -> Option<&Uuid> {
        self.meta.correlation_id.as_ref()
    }

    /// The fact the event records, for a fact's event.
    pub fn fact_origin(&self) -> Option<&FactOrigin> {
        fact_origin_of(&self.meta)
    }

    /// The full version of the build that decided the event.
    pub fn program_version(&self) -> &str {
        &self.meta.program_version
    }
}

/// The test helper for a continuation step: runs `step` on `instance`,
/// applies what it emits (following its continuations, as the router
/// does), then runs `step` again on the result and panics, saying the step
/// is not idempotent and naming what it emitted, unless it emits nothing
/// and continues nowhere (decision 14.104; angzarr-router's
/// `check_step_idempotent`). Returns the instance after the first run. A
/// step must be idempotent on its own result, or a chain through it never
/// settles: there is no step cap.
pub fn assert_step_idempotent<A, S, O, E>(instance: A, step: S, ctx: &Context) -> A
where
    A: Aggregate<State = A>,
    A::Event: fmt::Debug,
    S: Fn(&A, &Context) -> Result<O, E>,
    O: Emits<A>,
    E: Fails<A> + fmt::Debug,
{
    let mut instance = instance;
    let mut emit = match step(&instance, ctx) {
        Ok(first) => first.into_emit(),
        Err(rejection) => panic!("the step refused: {rejection:?}"),
    };
    let mut applied = 0;
    loop {
        for event in std::mem::take(&mut emit.events) {
            decided::<A>(&mut instance, &event, ctx, applied);
            applied += 1;
        }
        let Some(next) = emit.next.take() else {
            break;
        };
        emit = match next(&instance, ctx) {
            Ok(emit) => emit,
            Err(rejection) => panic!("the step's continuation refused: {rejection}"),
        };
    }
    let again = match step(&instance, ctx) {
        Ok(again) => again.into_emit(),
        Err(rejection) => panic!("the step refused on its own result: {rejection:?}"),
    };
    if !again.events.is_empty() || again.next.is_some() {
        panic!(
            "the step is not idempotent: re-run on its own result, it emitted {:?}{}",
            again.events,
            if again.next.is_some() {
                " and continued"
            } else {
                ""
            }
        );
    }
    instance
}

/// The test helper for a FACT's continuation step: the router's own
/// `AggregateDispatch::check_fact_step_idempotent` over `instance`'s table.
/// Runs `step` on `instance`, folds its own events in, runs it again there,
/// and panics, naming what the second run did, unless it emitted nothing
/// and continued nowhere. A step must be idempotent on its own result, or a
/// chain through it never settles: there is no step cap.
pub fn assert_fact_step_idempotent<A, S>(instance: &A, step: S, ctx: &CommandContext)
where
    A: Aggregate<State = A> + Clone + Send + Sync,
    S: Fn(&A, &CommandContext) -> Result<FactEmit<A>, Bug>,
{
    let seed = instance.clone();
    let table = super::route::table::<A>(
        std::sync::Arc::new(move || seed.clone()),
        UNIT_PROGRAM_VERSION,
    );
    if let Err(why) = table.check_fact_step_idempotent(instance, ctx, step) {
        panic!("the fact step is not idempotent: {why:?}");
    }
}

/// The program version the step helpers fold a handler's own events with:
/// none. A handler's unit test runs outside any registry, so no descriptor
/// names one; the kernel stamps the descriptor's.
const UNIT_PROGRAM_VERSION: &str = "";

/// Fold `event`, the decision's `index`th, into `working`: on the stream
/// `ctx` is for, at the sequence it would have in a new one, with the metadata the
/// kernel will stamp it with ([`CommandContext::event_meta`] of `ctx`),
/// under no program version ([`UNIT_PROGRAM_VERSION`]), so the state decided is the
/// state replayed.
fn decided<A: Aggregate>(working: &mut A::State, event: &A::Event, ctx: &Context, index: usize) {
    let meta = ctx.command.event_meta(UNIT_PROGRAM_VERSION);
    let page = PageContext {
        cover: ctx.command.cover.as_ref(),
        sequence: angzarr_proto::v1::Sequence::at(index as u64),
        meta: Some(&meta),
    };
    A::apply(working, event, &page);
}

// ---------------------------------------------------------------- the glue
//
// What the generated adapters call, and a hand-written aggregate, policy or
// projector calls the same way: stable, public API.

/// `value` as the `Any` of its wire message, under its type URL
/// (`/package.Name`): the object itself, encoded when its bytes are first read,
/// and read in this process as it is ([`decode_message`]). What a hand-written
/// payload enum's [`Payload::into_any`](super::Payload::into_any) does for a
/// domain type, and a fact handler for each event of its `FactEmit`.
pub fn pack_message<T: DomainMessage>(value: T) -> Any {
    payload::made(type_url_of::<T>(), value, |value| {
        prost::Message::encode_to_vec(&value.to_wire()).into()
    })
}

/// `T`'s type URL, its wire message's: `/package.Name`. What a
/// hand-written payload enum's
/// [`Payload::type_urls`](super::Payload::type_urls) lists.
pub fn type_url_of<T: DomainMessage>() -> String {
    format!("/{}", <T::Wire as prost::Name>::full_name())
}

/// An event as its handler receives it (a policy's, a projector's): its payload
/// packed. One made in this process is read as the object it is; one that came
/// as bytes is decoded once for all the handlers it is handed to.
#[derive(Clone, Debug)]
pub struct Received<'a> {
    any: &'a Any,
}

impl<'a> Received<'a> {
    /// `any`, received.
    pub fn packed(any: &'a Any) -> Received<'a> {
        Received { any }
    }

    /// Its payload, packed.
    pub fn any(&self) -> &'a Any {
        self.any
    }

    /// Its type URL.
    pub fn type_url(&self) -> &str {
        &self.any.type_url
    }

    /// The event as a `T`, as [`decode_message`] reads it.
    pub fn read<T: DomainMessage>(&self) -> Result<Option<Arc<T>>, PayloadError> {
        decode_message(self.any)
    }
}

/// `any` as a `T`, if it is one, shared: the object it was made from, else what
/// its bytes decode to. `Ok(None)` for a payload of another
/// type, so a caller tries each of its types in turn; a payload of `T`'s
/// type whose bytes do not decode is [`PayloadError::Decode`], and one
/// that decodes but is not a valid `T` ([`DomainMessage::from_wire`]
/// refused it) is [`PayloadError::Invalid`]. What a hand-written payload
/// enum's [`Payload::from_any`](super::Payload::from_any), a policy's
/// `on_event` and a projector's `project` decode with.
pub fn decode_message<T: DomainMessage>(any: &Any) -> Result<Option<Arc<T>>, PayloadError> {
    if super::payload::type_name(&any.type_url) != <T::Wire as prost::Name>::full_name() {
        return Ok(None);
    }
    let decode = |bytes: prost::bytes::Bytes| {
        let wire = <T::Wire as prost::Message>::decode(bytes);
        let wire = wire.map_err(|error| PayloadError::Decode {
            type_url: any.type_url.clone(),
            error,
        })?;
        T::from_wire(wire).map_err(|error| PayloadError::Invalid {
            type_url: any.type_url.clone(),
            reason: Report::of(&error),
        })
    };
    payload::read(any, decode).map(Some)
}

/// The event that led to what a handler is told of, as the `T` that its author asks
/// for: none where its stream was deleted meanwhile. One of another type, or one that
/// does not decode, is a fault, and no delete.
pub(crate) fn event_of<T: DomainMessage>(
    event: Option<&Any>,
) -> Result<Option<Arc<T>>, PayloadError> {
    let Some(event) = event else {
        return Ok(None);
    };
    match decode_message(event)? {
        Some(event) => Ok(Some(event)),
        None => Err(PayloadError::UnknownType {
            type_url: event.type_url.clone(),
        }),
    }
}

/// A generated aggregate's handlers, as angzarr-router dispatches them: what
/// its adapter generates, each handler
/// registered on the router's table for the aggregate (`on_command`,
/// `on_fact`).
pub trait Routed: Aggregate {
    /// `table`, with every handler registered on it.
    fn route(
        table: angzarr_router::aggregate::AggregateDispatch<Self::State>,
    ) -> angzarr_router::aggregate::AggregateDispatch<Self::State>;
}

/// The context a handler reads: the router's, its instant included.
fn context_of(cctx: &CommandContext) -> Context {
    Context {
        command: cctx.clone(),
    }
}

/// The input `any`, a `kind`, as a `T` on the stream that it names
/// ([`its_stream`]), or the router's
/// ANGZARR_REASON_PAYLOAD_UNDECODABLE for a payload that is not one:
/// malformed input, never a refusal (decision 14.160). Bytes that do not
/// decode carry prost's text as `ext_err_txt`; a payload of another type,
/// or not a valid `T`, its type and the reason it is not one.
fn input<T: DomainMessage>(
    kind: PayloadKind,
    any: &Any,
    ctx: &Context,
) -> Result<Arc<T>, HandlerError> {
    input_coded(kind, any, ctx).map_err(HandlerError::Coded)
}

/// [`input`], its failure as the router's [`CodedError`], which a fact's
/// [`Bug`] keeps (`.bug()`): the code survives to the boundary.
fn input_coded<T: DomainMessage>(
    kind: PayloadKind,
    any: &Any,
    ctx: &Context,
) -> Result<Arc<T>, angzarr_router::error::CodedError> {
    let input = match decode_message::<T>(any) {
        Ok(Some(value)) => value,
        Ok(None) => return Err(unreadable(kind, any, None)),
        Err(error) => return Err(unreadable(kind, any, Some(error))),
    };
    its_stream(&*input, ctx)?;
    Ok(input)
}

/// `input` refused when its `(root)` field names another stream than the one it
/// was sent to, or none: INVALID_ARGUMENT `ANGZARR_REASON_NOT_ITS_STREAM`,
/// whoever sent it (decision 14.150). The coordinator reads no business
/// message, so this is where it is seen.
fn its_stream<T: DomainMessage>(
    input: &T,
    ctx: &Context,
) -> Result<(), angzarr_router::error::CodedError> {
    let Some(named) = input.its_root() else {
        return Ok(());
    };
    if named.root.is_some() && named.root.as_ref() == ctx.root() {
        return Ok(());
    }
    let stream = ctx.command.cover.as_ref();
    let stream = stream.map(super::error::cover_text).unwrap_or_default();
    Err(super::route::spec_coded(
        AngzarrReason::NotItsStream,
        [
            (args::STREAM.to_string(), stream),
            (
                args::INPUT_TYPE.to_string(),
                <T::Wire as prost::Name>::full_name(),
            ),
            (args::KEY.to_string(), named.key),
        ],
    ))
}

/// The id of `fact` on `stream`, sent with no external id: made from the fields
/// that its type marks as the parts of one ([`ids::marked_fact_id`]), by its
/// sender, since the coordinator reads no business message. None where its type
/// marks none, or it has none of them set.
// @spec AGG-REPEAT-002
pub fn marked_fact_id<F: DomainMessage>(stream: &Cover, fact: &F) -> Option<Uuid> {
    let parts = F::id_parts();
    let root = stream.root.as_ref().filter(|_| !parts.is_empty())?;
    let bytes = prost::Message::encode_to_vec(&fact.to_wire());
    let name = <F::Wire as prost::Name>::full_name();
    ids::marked_fact_id(&stream.aggregate, root, &name, &bytes, parts)
}

/// `any`, a `kind`, which did not read as what it was handed as (`error`,
/// or `None` for another type), as the router's
/// ANGZARR_REASON_PAYLOAD_UNDECODABLE: bytes that do not decode carry
/// prost's text as `ext_err_txt`, a payload not valid as its type the
/// reason, and one of another type nothing.
pub(crate) fn unreadable(
    kind: PayloadKind,
    any: &Any,
    error: Option<PayloadError>,
) -> angzarr_router::error::CodedError {
    let message_type = super::payload::type_name(&any.type_url);
    let ext_err_txt = match error {
        Some(PayloadError::Decode { error, .. }) => error.to_string(),
        Some(other) => other.to_string(),
        None => String::new(),
    };
    angzarr_router::error::CodedError::undecodable(kind, &any.type_url, message_type, &ext_err_txt)
}

/// `emit`, the markup's typed decision, as angzarr-router's `Emit`
/// (decision 14.104): its events packed, and each continuation run on the
/// state the router folds them into, with the [`Context`] of the router's,
/// its failure as the router carries it ([`handler_error`]).
fn routed<A>(emit: Emit<A>) -> angzarr_router::aggregate::Emit<A>
where
    A: Aggregate<State = A>,
{
    let Emit { events, ends, next } = emit;
    let events = events.into_iter().map(super::Payload::into_any);
    let events = events.chain(ends.then(|| super::pack(&StreamEnded {})));
    let emitted = angzarr_router::aggregate::Emit::of(events);
    match next {
        None => emitted,
        Some(step) => emitted.then(move |state: &A, cctx: &CommandContext| {
            step(state, &context_of(cctx))
                .map(routed)
                .map_err(handler_error)
        }),
    }
}

/// A generated handler's failure, as the router carries it (decision
/// 14.124): a typed refusal (the business's answer, its object packed), a fatal bug
/// (`ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`, its code the cause), or a
/// retryable bug under the status it picked.
fn handler_error(failed: Failed<TypedRefusal>) -> HandlerError {
    use angzarr_router::error::CodedError;
    match failed {
        Failed::Rejected(rejection) => {
            HandlerError::Refused(angzarr_router::error::Refusal::new(rejection.object))
        }
        Failed::Bug(report) => super::route::bug(&report),
        Failed::RetryableBug { status, report } => HandlerError::Coded(CodedError::retryable_bug(
            status,
            coded_diagnostic::Diagnostic::code(&report),
            angzarr_coordinator_base::flat_args(&report),
        )),
    }
}

/// Runs a command handler as ONE decision, for angzarr-router's
/// `AggregateDispatch::on_command` (a [`Routed`] aggregate's table): decodes
/// `any` as the command `C` (a payload that is not one is the router's
/// ANGZARR_REASON_PAYLOAD_UNDECODABLE, DATA_LOSS), calls `handler` with the
/// instance, the command and the [`Context`] made of `cctx`, and answers
/// its decision as the router's `Emit`, which the router runs to its end:
/// each step's events applied, in order, before the next step runs on the
/// instance. A refusal, the handler's or any step's, refuses the whole
/// decision as the router carries a typed refusal, under its status; there
/// is no step cap.
///
/// What a generated adapter routes a command to; a hand-written [`Routed`]
/// aggregate registers its own handler with it the same way.
pub fn run_command<A, C, O, E>(
    any: &Any,
    state: &A,
    cctx: &CommandContext,
    handler: impl FnOnce(&A, &C, &Context) -> Result<O, E>,
) -> Result<angzarr_router::aggregate::Emit<A>, HandlerError>
where
    A: Aggregate<State = A>,
    C: DomainMessage,
    O: Emits<A>,
    E: Fails<A>,
{
    let ctx = context_of(cctx);
    let command = input::<C>(PayloadKind::Command, any, &ctx)?;
    decide(state, &*command, &ctx, handler)
}

/// An AGGREGATE_HANDLES command's window (decision 14.122, C-1048): the
/// events of its stream after the command's expected sequence, as the
/// aggregate's events `E` (upcast; a delete's tombstone is no event), empty at
/// the head. Its handler takes it by value and answers only through
/// [`Window::resolve`]: a [`Resolved`] has no other constructor, and a
/// window none but the kernel's ([`windowed`]), so a handler that ignores
/// its window does not compile. Only a command of that mode is handed one.
#[derive(Debug)]
pub struct Window<E> {
    events: Vec<E>,
}

/// The [`Window`] of aggregate `A`'s events: what an aggregate's
/// AGGREGATE_HANDLES handler takes, `window: WindowOf<Self>`.
pub type WindowOf<A> = Window<<A as Aggregate>::Event>;

impl<E> Window<E> {
    /// The window of `events`, oldest first: the kernel's ([`windowed`]),
    /// and a test's through [`crate::testing::window`], never a handler's.
    pub(crate) fn of(events: Vec<E>) -> Window<E> {
        Window { events }
    }

    /// The window's events, oldest first.
    pub fn events(&self) -> &[E] {
        &self.events
    }

    /// The handler's answer, given with the window it decided against: the
    /// one way to a [`Resolved`].
    pub fn resolve<O>(self, answer: O) -> Resolved<O> {
        Resolved { answer }
    }
}

/// An AGGREGATE_HANDLES handler's answer, `O` (an [`Emits`] shape),
/// resolved against its [`Window`]: built only by [`Window::resolve`].
#[derive(Debug)]
pub struct Resolved<O> {
    answer: O,
}

impl<O> Resolved<O> {
    /// The answer `f` makes of this one, still resolved: what a generated
    /// adapter widens its domain layer's answer with.
    pub fn map<P>(self, f: impl FnOnce(O) -> P) -> Resolved<P> {
        Resolved {
            answer: f(self.answer),
        }
    }
}

/// `handler`, an AGGREGATE_HANDLES command's (its generated route wraps
/// it), as [`run_command`] runs a handler: handed the window of `cctx`
/// (`CommandContext::window`, read by the kernel), its answer the one it
/// resolved. An event of the window that is not one of `A`'s is the
/// router's ANGZARR_REASON_PAYLOAD_UNDECODABLE, kind `event`.
pub fn windowed<A, C, O, E>(
    cctx: &CommandContext,
    handler: impl FnOnce(&A, &C, WindowOf<A>, &Context) -> Result<Resolved<O>, E>,
) -> Result<impl FnOnce(&A, &C, &Context) -> Result<O, E>, HandlerError>
where
    A: Aggregate,
{
    let pages = cctx
        .window
        .iter()
        .filter(|page| !angzarr_ports::tombstone::is(page));
    let events = pages
        .filter_map(angzarr_router::page_event)
        .map(|any| {
            A::Event::from_any(any)
                .map_err(|error| unreadable(PayloadKind::Event, any, Some(error)))
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(HandlerError::Coded)?;
    let window = Window::of(events);
    Ok(move |state: &A, command: &C, ctx: &Context| {
        handler(state, command, window, ctx).map(|resolved| resolved.answer)
    })
}

/// `handler`'s decision on `command`, as the router's `Emit`.
fn decide<A, C, O, E>(
    state: &A,
    command: &C,
    ctx: &Context,
    handler: impl FnOnce(&A, &C, &Context) -> Result<O, E>,
) -> Result<angzarr_router::aggregate::Emit<A>, HandlerError>
where
    A: Aggregate<State = A>,
    O: Emits<A>,
    E: Fails<A>,
{
    handler(state, command, ctx)
        .map(|emit| routed(emit.into_emit()))
        .map_err(|e| handler_error(e.into_failed()))
}

/// Runs a fact handler as ONE decision, for angzarr-router's
/// `AggregateDispatch::on_fact`: decodes `any` as the fact `F` and calls
/// `handler`, whose answer is the router's `Result<FactEmit<A>, Bug>`. A
/// payload that is not an `F` is a bug that keeps the router's code,
/// ANGZARR_REASON_PAYLOAD_UNDECODABLE (DATA_LOSS). A fact is never refused:
/// the handler's one failure is a [`Bug`], and what it classifies
/// ([`Bug::coded`], [`Bug::retryable`]) reaches the boundary with its code
/// and status.
///
/// What a generated adapter routes a fact to; a handler that returns a command's
/// `Emit`, or fails with anything but a `Bug`, does not compile:
///
/// ```compile_fail
/// # use angzarr_embedded::markup::{run_fact, Context, DomainMessage, Emit};
/// # use angzarr_embedded::angzarr_router::aggregate::CommandContext;
/// # use angzarr_embedded::{Any, Aggregate};
/// # fn commanding<A: Aggregate<State = A>, F: DomainMessage>(
/// #     any: &Any, state: &A, cctx: &CommandContext,
/// # ) {
/// let _ = run_fact::<A, F>(any, state, cctx, |_: &A, _: &F, _: &Context| {
///     Ok::<Emit<A>, angzarr_embedded::angzarr_router::error::Bug>(unimplemented!())
/// });
/// # }
/// ```
pub fn run_fact<A, F>(
    any: &Any,
    state: &A,
    cctx: &CommandContext,
    handler: impl FnOnce(&A, &F, &Context) -> Result<FactEmit<A>, Bug>,
) -> Result<FactEmit<A>, Bug>
where
    A: Aggregate<State = A>,
    F: DomainMessage,
{
    let ctx = context_of(cctx);
    let fact = input_coded::<F>(PayloadKind::Fact, any, &ctx).bug()?;
    handler(state, &fact, &ctx)
}

/// A policy's event handler's answer as [`Policy::on_event`] returns it:
/// its outputs, as handled (`Some`); or its error as a [`Bug`]
/// ([`IntoBug`]), retried first when it is retryable, or a root
/// field that names no stream or a field that nobody gave ([`RootError`]).
pub fn policy_answer<M, E: IntoBug>(
    answer: Result<Outputs<M>, E>,
) -> Result<Option<Vec<cpb::Output>>, Bug> {
    (answer.map_err(IntoBug::into_bug)?.into_outputs())
        .map(Some)
        .map_err(IntoBug::into_bug)
}

/// A projector handler's run, boxed as [`AsyncProjector::project`]
/// returns it for the kernel to await, its failure a [`Bug`]
/// ([`IntoBug`]): a [`Report`] or a [`Bug`].
pub fn projecting<'a, F, E>(run: F) -> Projecting<'a>
where
    F: std::future::Future<Output = Result<(), E>> + Send + 'a,
    E: IntoBug,
{
    Box::pin(async move { run.await.map_err(IntoBug::into_bug) })
}

/// What a projector handler's run, a policy's reaction or refusal callback may
/// fail with, as the [`Bug`] the kernel answers it by: a [`Report`], a bug
/// under its code and args, dead-lettered at once (a payload that does not
/// decode); or a [`Bug`] as it is, retryable when its handler marked it so. A
/// generated domain layer's `Bug` implements it too.
pub trait IntoBug {
    /// This failure as a bug.
    fn into_bug(self) -> Bug;
}

impl IntoBug for Report {
    fn into_bug(self) -> Bug {
        Bug::coded(
            coded_diagnostic::Diagnostic::code(&self),
            angzarr_coordinator_base::flat_args(&self),
        )
    }
}

impl IntoBug for Bug {
    fn into_bug(self) -> Bug {
        self
    }
}

/// The state descriptor of an aggregate whose anchor is `S`: `S`'s full name
/// (decision 14.101), what the registry lists a typed aggregate's state as.
pub fn state_descriptor<S: prost::Name>() -> angzarr_proto::v1::StateDescriptor {
    angzarr_proto::v1::StateDescriptor {
        type_name: S::full_name(),
    }
}

/// A message's protobuf package and name, as constants: what the generated
/// lists of a policy's events and sends and a projector's events hold, written
/// by the generator or read off a wire message's [`prost::Name`].
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct TypeName {
    pub package: &'static str,
    pub name: &'static str,
}

impl TypeName {
    /// `M`'s package and name.
    pub const fn of<M: prost::Name>() -> TypeName {
        TypeName {
            package: M::PACKAGE,
            name: M::NAME,
        }
    }

    /// `package.Name`: what type URLs are compared by
    /// ([`type_name`](super::type_name)).
    pub fn full_name(&self) -> String {
        match self.package.is_empty() {
            true => self.name.to_string(),
            false => format!("{}.{}", self.package, self.name),
        }
    }

    /// `/package.Name`, as angzarr writes type URLs.
    pub fn type_url(&self) -> String {
        format!("/{}", self.full_name())
    }
}

/// A generated aggregate's state, as its domain type, and whether it takes
/// snapshots: every generated aggregate's adapter implements it, and writes its
/// [`State`](super::State) from it. A component declaring no state (decision
/// 14.170) keeps both defaults, takes no snapshots, and every load replays from
/// the start:
///
/// ```text
/// impl Snapshots for Lamp {
///     type Anchor = LampState;
/// }
/// ```
///
/// One declaring its state implements both through its interface: it
/// offers its state with every answer, which the kernel stores as the
/// aggregate's storage policy says, and resumes a fresh instance from one
/// (docs/design/snapshots.md):
///
/// ```text
/// impl Snapshots for Wallet {
///     type Anchor = WalletState;
///
///     fn snapshot(&self) -> Option<WalletState> {
///         Some(self.state.clone())
///     }
///
///     fn restore(&mut self, state: WalletState) -> Result<(), Report> {
///         self.state = state;
///         Ok(())
///     }
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` names no anchor: a generated aggregate implements `Snapshots`",
    note = "`impl Snapshots for {Self} {{ type Anchor = ..; }}` names it and takes no snapshots; \
            a declared state implements `snapshot` and `restore`"
)]
pub trait Snapshots {
    /// The component's state, as its domain type: its wire type is the
    /// state type a component declaring it registers, and what a snapshot
    /// holds.
    type Anchor: DomainMessage;

    /// The state as its anchor, offered with every answer; `None` offers
    /// none, as the default does.
    fn snapshot(&self) -> Option<Self::Anchor> {
        None
    }

    /// Take the state `anchor`, a snapshot's, holds, keeping what it does
    /// not hold (the factory's configuration). The default refuses every
    /// snapshot ([`NotSnapshotted`](super::NotSnapshotted)): the kernel
    /// then offers it none, and replays the stream from its first event, a
    /// snapshot an earlier build stored ignored.
    fn restore(&mut self, _anchor: Self::Anchor) -> Result<(), Report> {
        Err(Report::of(&super::NotSnapshotted::of::<
            <Self::Anchor as DomainMessage>::Wire,
        >()))
    }
}

/// `state`'s [`Snapshots::snapshot`], as its anchor's wire type: what a
/// generated aggregate's [`State::snapshot`](super::State::snapshot) offers.
pub fn snapshot_wire<S: Snapshots>(state: &S) -> Option<<S::Anchor as DomainMessage>::Wire> {
    state.snapshot().map(|anchor| anchor.to_wire())
}

/// `wire` restored onto `state` ([`Snapshots::restore`]), once it reads as
/// the anchor's domain type: a value it cannot hold is refused, naming
/// the field, before `restore` sees it, the state left as it was. What a
/// generated aggregate's [`State::restore`](super::State::restore) does.
pub fn restore_wire<S: Snapshots>(
    state: &mut S,
    wire: <S::Anchor as DomainMessage>::Wire,
) -> Result<(), Report> {
    let anchor = S::Anchor::from_wire(wire).map_err(|error| Report::of(&error))?;
    state.restore(anchor)
}

#[cfg(test)]
#[path = "markup.test.rs"]
mod tests;
