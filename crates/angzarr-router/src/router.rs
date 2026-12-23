//! Router: the one component of one business process (owner ruling: one
//! coordinator, one component, one business process). A component is one
//! aggregate, policy, process manager or projector. An ingester
//! ([`IngesterComponent`], decision 14.173) is handed to the runtime that
//! pulls from it. It upcasts nothing: the
//! coordinator upcasts every payload and event through the component's
//! upcaster sidecar before the router sees it (decision 14.39).
//!
//! [`RouterBuilder`] takes the component and validates the configuration at
//! build time: no component is ANGZARR_REASON_NO_HANDLERS_REGISTERED (C-0060); a second
//! component, of any kind, is ANGZARR_REASON_DUPLICATE_COMPONENT, naming the
//! one registered and the one refused (C-0580).
//! The built [`Router`] dispatches to that component, on the component
//! contract's messages (decision 14.118):
//!
//! - `Handle`, a command, and `Record`, a fact (decision 14.121), to the
//!   aggregate, once the coordinator has admitted it (decision 14.42);
//! - `Record`, the trigger or refusal its coordinator wrapped as a fact, to
//!   the process manager (decision 14.168);
//! - `React`, one stream's book of events, and `HandleRefusal`, one refusal of
//!   a command it sent, to the policy;
//! - `Project`, one stream's run, to the projector.
//!
//! The component may be registered boxed (`Box<dyn DynCommandHandler>` and so
//! on). Transport (gRPC servers), health and readiness stay with the host.

use std::future::Future;

use crate::aggregate::AggregateDispatch;
use crate::cpb;
use crate::error::{AngzarrReason, CodedError};
use crate::pb;
use crate::policy::PolicyDispatch;
use crate::process_manager::ProcessManagerDispatch;
use crate::projector::ProjectorDispatch;
use crate::send::{BoxFuture, MaybeSend, MaybeSync};
use angzarr_proto::v1::reason_args;

/// An aggregate as the router sees it, whatever its state type.
///
/// Kernel-facing (owner ruling 2026-10-30): the coordinator awaits
/// [`handle`](Self::handle) and [`record`](Self::record). [`AggregateDispatch`]
/// implements it by running the business code's synchronous functions and
/// answering at once (a ready future); a hand-written aggregate (one in
/// another process, say) awaits its I/O. Business code is never async. Hold
/// one boxed as `Box<dyn DynCommandHandler>`, its object-safe twin.
pub trait CommandHandler: MaybeSend + MaybeSync {
    /// The component's name.
    fn name(&self) -> &str;
    /// The fully-qualified command types it handles.
    fn command_types(&self) -> Vec<String>;
    /// `CommandHandlerService.Handle`: a command, answered accepted or
    /// refused (decisions 14.121 and 14.124).
    fn handle(
        &self,
        req: &cpb::HandleRequest,
    ) -> impl Future<Output = Result<cpb::HandleResponse, CodedError>> + MaybeSend;
    /// `CommandHandlerService.Record`: a fact, answered accepted only.
    fn record(
        &self,
        req: &cpb::RecordRequest,
    ) -> impl Future<Output = Result<cpb::RecordResponse, CodedError>> + MaybeSend;
}

/// [`CommandHandler`], object-safe: its futures boxed. Every
/// `CommandHandler` is one, and `dyn DynCommandHandler` (boxed, too) is a
/// `CommandHandler` again, so a router or a coordinator holds any aggregate
/// as `Box<dyn DynCommandHandler>`.
pub trait DynCommandHandler: MaybeSend + MaybeSync {
    /// [`CommandHandler::name`].
    fn name(&self) -> &str;
    /// [`CommandHandler::command_types`].
    fn command_types(&self) -> Vec<String>;
    /// [`CommandHandler::handle`], boxed.
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleRequest,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>>;
    /// [`CommandHandler::record`], boxed.
    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>>;
}

impl<T: CommandHandler> DynCommandHandler for T {
    fn name(&self) -> &str {
        CommandHandler::name(self)
    }
    fn command_types(&self) -> Vec<String> {
        CommandHandler::command_types(self)
    }
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleRequest,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(CommandHandler::handle(self, req))
    }
    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(CommandHandler::record(self, req))
    }
}

impl CommandHandler for dyn DynCommandHandler + '_ {
    fn name(&self) -> &str {
        DynCommandHandler::name(self)
    }
    fn command_types(&self) -> Vec<String> {
        DynCommandHandler::command_types(self)
    }
    async fn handle(&self, req: &cpb::HandleRequest) -> Result<cpb::HandleResponse, CodedError> {
        DynCommandHandler::handle(self, req).await
    }
    async fn record(&self, req: &cpb::RecordRequest) -> Result<cpb::RecordResponse, CodedError> {
        DynCommandHandler::record(self, req).await
    }
}

impl<T: CommandHandler + ?Sized> CommandHandler for Box<T> {
    fn name(&self) -> &str {
        (**self).name()
    }
    fn command_types(&self) -> Vec<String> {
        (**self).command_types()
    }
    fn handle(
        &self,
        req: &cpb::HandleRequest,
    ) -> impl Future<Output = Result<cpb::HandleResponse, CodedError>> + MaybeSend {
        (**self).handle(req)
    }
    fn record(
        &self,
        req: &cpb::RecordRequest,
    ) -> impl Future<Output = Result<cpb::RecordResponse, CodedError>> + MaybeSend {
        (**self).record(req)
    }
}

impl<S> CommandHandler for AggregateDispatch<S> {
    fn name(&self) -> &str {
        AggregateDispatch::name(self)
    }
    fn command_types(&self) -> Vec<String> {
        AggregateDispatch::command_types(self)
    }
    /// [`AggregateDispatch::handle`]'s answer, ready.
    fn handle(
        &self,
        req: &cpb::HandleRequest,
    ) -> impl Future<Output = Result<cpb::HandleResponse, CodedError>> + MaybeSend {
        std::future::ready(AggregateDispatch::handle(self, req))
    }
    /// [`AggregateDispatch::record`]'s answer, ready.
    fn record(
        &self,
        req: &cpb::RecordRequest,
    ) -> impl Future<Output = Result<cpb::RecordResponse, CodedError>> + MaybeSend {
        std::future::ready(AggregateDispatch::record(self, req))
    }
}

/// A process manager as the router sees it, whatever its state type
/// (decision 14.168): its business process serves `CommandHandlerService`
/// and is called on `Record` only, with each event its coordinator
/// receives wrapped as a fact (`RecordTrigger`, `RecordRefusal`),
/// answering accepted: its events, its state and its outputs.
///
/// Kernel-facing, as [`CommandHandler`] is: its call is awaited, a
/// [`ProcessManagerDispatch`] answering at once. Held boxed as
/// `Box<dyn DynProcessManagerHandler>`.
pub trait ProcessManagerHandler: MaybeSend + MaybeSync {
    /// The component's name.
    fn name(&self) -> &str;
    /// `CommandHandlerService.Record`: one wrapped trigger or refusal.
    fn record(
        &self,
        req: &cpb::RecordRequest,
    ) -> impl Future<Output = Result<cpb::RecordResponse, CodedError>> + MaybeSend;
}

/// [`ProcessManagerHandler`], object-safe: its future boxed. Every
/// `ProcessManagerHandler` is one, and `dyn DynProcessManagerHandler` is a
/// `ProcessManagerHandler` again.
pub trait DynProcessManagerHandler: MaybeSend + MaybeSync {
    /// [`ProcessManagerHandler::name`].
    fn name(&self) -> &str;
    /// [`ProcessManagerHandler::record`], boxed.
    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>>;
}

impl<T: ProcessManagerHandler> DynProcessManagerHandler for T {
    fn name(&self) -> &str {
        ProcessManagerHandler::name(self)
    }
    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(ProcessManagerHandler::record(self, req))
    }
}

impl ProcessManagerHandler for dyn DynProcessManagerHandler + '_ {
    fn name(&self) -> &str {
        DynProcessManagerHandler::name(self)
    }
    async fn record(&self, req: &cpb::RecordRequest) -> Result<cpb::RecordResponse, CodedError> {
        DynProcessManagerHandler::record(self, req).await
    }
}

impl<T: ProcessManagerHandler + ?Sized> ProcessManagerHandler for Box<T> {
    fn name(&self) -> &str {
        (**self).name()
    }
    fn record(
        &self,
        req: &cpb::RecordRequest,
    ) -> impl Future<Output = Result<cpb::RecordResponse, CodedError>> + MaybeSend {
        (**self).record(req)
    }
}

impl<S> ProcessManagerHandler for ProcessManagerDispatch<S> {
    fn name(&self) -> &str {
        ProcessManagerDispatch::name(self)
    }
    /// [`ProcessManagerDispatch::record`]'s answer, ready.
    fn record(
        &self,
        req: &cpb::RecordRequest,
    ) -> impl Future<Output = Result<cpb::RecordResponse, CodedError>> + MaybeSend {
        std::future::ready(ProcessManagerDispatch::record(self, req))
    }
}

/// A policy as a runtime holds it (decisions 14.41, 14.42, 14.78): a
/// [`PolicyDispatch`], or one written by hand (a policy in another process,
/// behind its `PolicyService`). It answers its reactions and its refusals'
/// translations; the runtime addresses, stamps and checks its outputs and
/// delivers its refusal facts. It carries no descriptor (nor does any
/// component): descriptors are generated by angzarr-cli.
///
/// Kernel-facing, as [`CommandHandler`] is: its calls are awaited, a
/// [`PolicyDispatch`] answering at once. Held boxed as
/// `Box<dyn DynPolicyComponent>`.
pub trait PolicyComponent: MaybeSend + MaybeSync {
    /// The component's name.
    fn name(&self) -> &str;
    /// The aggregates whose events it reacts to (decision 14.118): its
    /// descriptor's `input_aggregates`. A refusal's fact goes to the stream of
    /// the event that caused the refused command, whichever it is.
    fn input_aggregates(&self) -> &[String];
    /// The full names of the commands and facts it sends, its descriptor's
    /// `sends` (decision 14.126): the runtime refuses any other output as
    /// its bug, ANGZARR_REASON_UNDECLARED_OUTPUT.
    fn sends(&self) -> &[String];
    /// `PolicyService.React`: the outputs for one stream's book of events.
    fn react(
        &self,
        req: &cpb::ReactRequest,
    ) -> impl Future<Output = Result<cpb::ReactResponse, CodedError>> + MaybeSend;
    /// `PolicyService.HandleRefusal`: one refusal of a command it sent,
    /// answered with the outputs that follow from it.
    fn handle_refusal(
        &self,
        req: &crate::pb::RefusedCommand,
    ) -> impl Future<Output = Result<cpb::HandleRefusalResponse, CodedError>> + MaybeSend;
}

/// [`PolicyComponent`], object-safe: its futures boxed. Every
/// `PolicyComponent` is one, and `dyn DynPolicyComponent` is a
/// `PolicyComponent` again.
pub trait DynPolicyComponent: MaybeSend + MaybeSync {
    /// [`PolicyComponent::name`].
    fn name(&self) -> &str;
    /// [`PolicyComponent::input_aggregates`].
    fn input_aggregates(&self) -> &[String];
    /// [`PolicyComponent::sends`].
    fn sends(&self) -> &[String];
    /// [`PolicyComponent::react`], boxed.
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactRequest,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>>;
    /// [`PolicyComponent::handle_refusal`], boxed.
    fn handle_refusal<'a>(
        &'a self,
        req: &'a crate::pb::RefusedCommand,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>>;
}

impl<T: PolicyComponent> DynPolicyComponent for T {
    fn name(&self) -> &str {
        PolicyComponent::name(self)
    }
    fn input_aggregates(&self) -> &[String] {
        PolicyComponent::input_aggregates(self)
    }
    fn sends(&self) -> &[String] {
        PolicyComponent::sends(self)
    }
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactRequest,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(PolicyComponent::react(self, req))
    }
    fn handle_refusal<'a>(
        &'a self,
        req: &'a crate::pb::RefusedCommand,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(PolicyComponent::handle_refusal(self, req))
    }
}

impl PolicyComponent for dyn DynPolicyComponent + '_ {
    fn name(&self) -> &str {
        DynPolicyComponent::name(self)
    }
    fn input_aggregates(&self) -> &[String] {
        DynPolicyComponent::input_aggregates(self)
    }
    fn sends(&self) -> &[String] {
        DynPolicyComponent::sends(self)
    }
    async fn react(&self, req: &cpb::ReactRequest) -> Result<cpb::ReactResponse, CodedError> {
        DynPolicyComponent::react(self, req).await
    }
    async fn handle_refusal(
        &self,
        req: &crate::pb::RefusedCommand,
    ) -> Result<cpb::HandleRefusalResponse, CodedError> {
        DynPolicyComponent::handle_refusal(self, req).await
    }
}

impl<T: PolicyComponent + ?Sized> PolicyComponent for Box<T> {
    fn name(&self) -> &str {
        (**self).name()
    }
    fn input_aggregates(&self) -> &[String] {
        (**self).input_aggregates()
    }
    fn sends(&self) -> &[String] {
        (**self).sends()
    }
    fn react(
        &self,
        req: &cpb::ReactRequest,
    ) -> impl Future<Output = Result<cpb::ReactResponse, CodedError>> + MaybeSend {
        (**self).react(req)
    }
    fn handle_refusal(
        &self,
        req: &crate::pb::RefusedCommand,
    ) -> impl Future<Output = Result<cpb::HandleRefusalResponse, CodedError>> + MaybeSend {
        (**self).handle_refusal(req)
    }
}

impl PolicyComponent for PolicyDispatch {
    fn name(&self) -> &str {
        PolicyDispatch::name(self)
    }
    fn input_aggregates(&self) -> &[String] {
        PolicyDispatch::input_aggregates(self)
    }
    fn sends(&self) -> &[String] {
        PolicyDispatch::sends(self)
    }
    /// [`PolicyDispatch::react`]'s answer, ready.
    fn react(
        &self,
        req: &cpb::ReactRequest,
    ) -> impl Future<Output = Result<cpb::ReactResponse, CodedError>> + MaybeSend {
        std::future::ready(PolicyDispatch::react(self, req))
    }
    /// [`PolicyDispatch::handle_refusal`]'s answer, ready.
    fn handle_refusal(
        &self,
        req: &crate::pb::RefusedCommand,
    ) -> impl Future<Output = Result<cpb::HandleRefusalResponse, CodedError>> + MaybeSend {
        std::future::ready(PolicyDispatch::handle_refusal(self, req))
    }
}

/// A projector that keeps its own position (decision 14.172): per stream,
/// the last sequence it applied, stored in the transaction that writes its
/// view, any page at or below it ignored. The runtime keeps no position
/// for it and asks it here wherever it needs one. Object-safe, its futures
/// boxed: a projector answers it through [`ProjectorHandler::keeper`].
pub trait PositionKeeper: MaybeSend + MaybeSync {
    /// `ProjectorService.Positions`: where it is on each of a batch of
    /// streams; a stream it has never seen is unanswered, or answered with
    /// no sequence.
    fn positions<'a>(
        &'a self,
        req: &'a cpb::PositionsRequest,
    ) -> BoxFuture<'a, Result<cpb::PositionsResponse, CodedError>>;
    /// `ProjectorService.ListPositions`: one page of every position it
    /// holds.
    fn list_positions<'a>(
        &'a self,
        req: &'a cpb::ListPositionsRequest,
    ) -> BoxFuture<'a, Result<cpb::ListPositionsResponse, CodedError>>;
    /// `ProjectorService.Clear`: its view and its positions on the streams
    /// named, or on all, cleared before a rebuild hands them from their
    /// start.
    fn clear<'a>(
        &'a self,
        req: &'a cpb::ClearRequest,
    ) -> BoxFuture<'a, Result<cpb::ClearResponse, CodedError>>;
    /// `ProjectorService.Advance`: one event of a stream recorded as
    /// applied without being handed (a letter deleted, a failure SKIP
    /// passes), from the position the runtime read; at or past it,
    /// nothing changes; anywhere else, refused
    /// `ANGZARR_REASON_POSITION_MOVED`.
    fn advance<'a>(
        &'a self,
        req: &'a cpb::AdvanceRequest,
    ) -> BoxFuture<'a, Result<cpb::AdvanceResponse, CodedError>>;
}

/// A projector as the router sees it, whatever its projection type.
///
/// Kernel-facing, as [`CommandHandler`] is: its dispatch is awaited, a
/// [`ProjectorDispatch`] answering at once. Held boxed as
/// `Box<dyn DynProjectorHandler>`.
pub trait ProjectorHandler: MaybeSend + MaybeSync {
    /// The component's name.
    fn name(&self) -> &str;
    /// `ProjectorService.Project`: one stream's run (decision 14.78).
    fn dispatch(
        &self,
        req: &cpb::ProjectRequest,
    ) -> impl Future<Output = Result<cpb::ProjectResponse, CodedError>> + MaybeSend;
    /// Its own position, when it keeps one (decision 14.172): the keeper
    /// the runtime asks instead of keeping a position for it. None, by
    /// default: the runtime tracks it.
    fn keeper(&self) -> Option<&dyn PositionKeeper> {
        None
    }
}

/// [`ProjectorHandler`], object-safe: its future boxed. Every
/// `ProjectorHandler` is one, and `dyn DynProjectorHandler` is a
/// `ProjectorHandler` again.
pub trait DynProjectorHandler: MaybeSend + MaybeSync {
    /// [`ProjectorHandler::name`].
    fn name(&self) -> &str;
    /// [`ProjectorHandler::dispatch`], boxed.
    fn dispatch<'a>(
        &'a self,
        req: &'a cpb::ProjectRequest,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>>;
    /// [`ProjectorHandler::keeper`].
    fn keeper(&self) -> Option<&dyn PositionKeeper>;
}

impl<T: ProjectorHandler> DynProjectorHandler for T {
    fn name(&self) -> &str {
        ProjectorHandler::name(self)
    }
    fn dispatch<'a>(
        &'a self,
        req: &'a cpb::ProjectRequest,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(ProjectorHandler::dispatch(self, req))
    }
    fn keeper(&self) -> Option<&dyn PositionKeeper> {
        ProjectorHandler::keeper(self)
    }
}

impl ProjectorHandler for dyn DynProjectorHandler + '_ {
    fn name(&self) -> &str {
        DynProjectorHandler::name(self)
    }
    async fn dispatch(
        &self,
        req: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        DynProjectorHandler::dispatch(self, req).await
    }
    fn keeper(&self) -> Option<&dyn PositionKeeper> {
        DynProjectorHandler::keeper(self)
    }
}

impl<T: ProjectorHandler + ?Sized> ProjectorHandler for Box<T> {
    fn name(&self) -> &str {
        (**self).name()
    }
    fn dispatch(
        &self,
        req: &cpb::ProjectRequest,
    ) -> impl Future<Output = Result<cpb::ProjectResponse, CodedError>> + MaybeSend {
        (**self).dispatch(req)
    }
    fn keeper(&self) -> Option<&dyn PositionKeeper> {
        (**self).keeper()
    }
}

impl<P> ProjectorHandler for ProjectorDispatch<P> {
    fn name(&self) -> &str {
        ProjectorDispatch::name(self)
    }
    /// [`ProjectorDispatch::dispatch`]'s answer, ready.
    fn dispatch(
        &self,
        req: &cpb::ProjectRequest,
    ) -> impl Future<Output = Result<cpb::ProjectResponse, CodedError>> + MaybeSend {
        std::future::ready(ProjectorDispatch::dispatch(self, req))
    }
}

/// An ingester as a runtime holds it (decision 14.173;
/// angzarr-project's `docs/design/ingesters.md`): the inbound mirror of a
/// projector, woken by an outside feed, never by angzarr's events. Its
/// business process holds the feed's client, which its host handed it;
/// the coordinator pulls ([`read`](Self::read)), records each fact it
/// answers, then tells it to move past them ([`advance`](Self::advance)).
/// It keeps its own position in each feed it reads, as a projector that
/// keeps its own position does ([`PositionKeeper`], decision 14.172): the
/// runtime keeps none and asks it ([`positions`](Self::positions)). What
/// it may record, its `sends`, is its descriptor's.
///
/// Kernel-facing, as [`CommandHandler`] is: its calls are awaited. Held
/// boxed as `Arc<dyn DynIngesterComponent>`.
pub trait IngesterComponent: MaybeSend + MaybeSync {
    /// The component's name.
    fn name(&self) -> &str;
    /// `IngesterService.Read`: one feed's records after a position, as
    /// facts, and the position past them; answered once the feed has
    /// records, or empty at the call's deadline.
    fn read(
        &self,
        req: &cpb::ReadRequest,
    ) -> impl Future<Output = Result<cpb::ReadResponse, CodedError>> + MaybeSend;
    /// `IngesterService.Positions`: where it is on every feed it reads.
    fn positions(
        &self,
        req: &cpb::FeedPositionsRequest,
    ) -> impl Future<Output = Result<cpb::FeedPositionsResponse, CodedError>> + MaybeSend;
    /// `IngesterService.Advance`: a feed's position moved past what the
    /// coordinator recorded, from the position it read; at or past it,
    /// nothing changes; anywhere else, refused
    /// `ANGZARR_REASON_POSITION_MOVED`.
    fn advance(
        &self,
        req: &cpb::FeedAdvanceRequest,
    ) -> impl Future<Output = Result<cpb::FeedAdvanceResponse, CodedError>> + MaybeSend;
}

/// [`IngesterComponent`], object-safe: its futures boxed. Every
/// `IngesterComponent` is one.
pub trait DynIngesterComponent: MaybeSend + MaybeSync {
    /// [`IngesterComponent::name`].
    fn name(&self) -> &str;
    /// [`IngesterComponent::read`], boxed.
    fn read<'a>(
        &'a self,
        req: &'a cpb::ReadRequest,
    ) -> BoxFuture<'a, Result<cpb::ReadResponse, CodedError>>;
    /// [`IngesterComponent::positions`], boxed.
    fn positions<'a>(
        &'a self,
        req: &'a cpb::FeedPositionsRequest,
    ) -> BoxFuture<'a, Result<cpb::FeedPositionsResponse, CodedError>>;
    /// [`IngesterComponent::advance`], boxed.
    fn advance<'a>(
        &'a self,
        req: &'a cpb::FeedAdvanceRequest,
    ) -> BoxFuture<'a, Result<cpb::FeedAdvanceResponse, CodedError>>;
}

impl<T: IngesterComponent> DynIngesterComponent for T {
    fn name(&self) -> &str {
        IngesterComponent::name(self)
    }
    fn read<'a>(
        &'a self,
        req: &'a cpb::ReadRequest,
    ) -> BoxFuture<'a, Result<cpb::ReadResponse, CodedError>> {
        Box::pin(IngesterComponent::read(self, req))
    }
    fn positions<'a>(
        &'a self,
        req: &'a cpb::FeedPositionsRequest,
    ) -> BoxFuture<'a, Result<cpb::FeedPositionsResponse, CodedError>> {
        Box::pin(IngesterComponent::positions(self, req))
    }
    fn advance<'a>(
        &'a self,
        req: &'a cpb::FeedAdvanceRequest,
    ) -> BoxFuture<'a, Result<cpb::FeedAdvanceResponse, CodedError>> {
        Box::pin(IngesterComponent::advance(self, req))
    }
}

/// The one component a router hosts.
enum Component {
    Aggregate(Box<dyn DynCommandHandler>),
    Policy(PolicyDispatch),
    ProcessManager(Box<dyn DynProcessManagerHandler>),
    Projector(Box<dyn DynProjectorHandler>),
}

impl Component {
    fn name(&self) -> &str {
        match self {
            Component::Aggregate(c) => DynCommandHandler::name(&**c),
            Component::Policy(c) => c.name(),
            Component::ProcessManager(c) => DynProcessManagerHandler::name(&**c),
            Component::Projector(c) => DynProjectorHandler::name(&**c),
        }
    }

    /// The refusal of a second component, `refused`, beside this one
    /// (ANGZARR_REASON_DUPLICATE_COMPONENT, C-0580 and C-0670): a
    /// misconfiguration, INTERNAL, naming this component as `registered`
    /// and the refused one's name as `refused` (decisions 14.87 and 14.88).
    fn refuse_another(&self, refused: &str) -> CodedError {
        CodedError::spec(
            AngzarrReason::DuplicateComponent,
            [
                (reason_args::REGISTERED.to_string(), self.name().to_string()),
                (reason_args::REFUSED.to_string(), refused.to_string()),
            ],
        )
    }
}

/// Collects the one component of a [`Router`], and the descriptor it
/// answers Describe with; [`RouterBuilder::build`] validates the
/// configuration.
#[derive(Default)]
pub struct RouterBuilder {
    components: Vec<Component>,
    descriptor: Option<pb::ComponentDescriptor>,
}

impl RouterBuilder {
    /// An empty configuration.
    pub fn new() -> Self {
        RouterBuilder::default()
    }

    /// Hosts an aggregate (command handler).
    pub fn aggregate(mut self, aggregate: impl CommandHandler + 'static) -> Self {
        self.components
            .push(Component::Aggregate(Box::new(aggregate)));
        self
    }

    /// Hosts a policy.
    pub fn policy(mut self, policy: PolicyDispatch) -> Self {
        self.components.push(Component::Policy(policy));
        self
    }

    /// Hosts a process manager: an event handler with its own state
    /// (decision 14.118).
    pub fn process_manager(mut self, pm: impl ProcessManagerHandler + 'static) -> Self {
        self.components
            .push(Component::ProcessManager(Box::new(pm)));
        self
    }

    /// Hosts a projector.
    pub fn projector(mut self, projector: impl ProjectorHandler + 'static) -> Self {
        self.components
            .push(Component::Projector(Box::new(projector)));
        self
    }

    /// The component's descriptor (types.proto, ComponentDescriptor), as
    /// angzarr-cli generated it at build time: what the business process
    /// answers `ComponentService.Describe` with, unchanged. The coordinator
    /// validates it (decision 14.42); the router builds and checks none.
    pub fn descriptor(mut self, descriptor: pb::ComponentDescriptor) -> Self {
        self.descriptor = Some(descriptor);
        self
    }

    /// Validates the configuration and builds the router.
    pub fn build(mut self) -> Result<Router, CodedError> {
        if self.components.is_empty() {
            return Err(CodedError::spec(AngzarrReason::NoHandlersRegistered, []));
        }
        let component = self.components.remove(0);
        if let Some(second) = self.components.first() {
            return Err(component.refuse_another(second.name()));
        }
        Ok(Router {
            component,
            descriptor: self.descriptor,
        })
    }
}

/// The one component of one business process, ready to dispatch. Dispatching
/// a kind the router does not host is ANGZARR_REASON_NO_COMPONENT_OF_KIND (UNIMPLEMENTED).
pub struct Router {
    component: Component,
    descriptor: Option<pb::ComponentDescriptor>,
}

fn wrong_kind() -> CodedError {
    CodedError::spec(AngzarrReason::NoComponentOfKind, [])
}

impl Router {
    /// The refusal of another component, `refused`, registered beside
    /// this one (ANGZARR_REASON_DUPLICATE_COMPONENT naming this one as
    /// `registered`; C-0580): what [`RouterBuilder::build`] answers a
    /// second component with, for a host offered one after the router is
    /// built.
    pub fn refuse_another_component(&self, refused: &str) -> CodedError {
        self.component.refuse_another(refused)
    }

    /// The descriptor `ComponentService.Describe` answers: the one the
    /// router was given ([`RouterBuilder::descriptor`]), unchanged; `None`
    /// when it was given none.
    pub fn component_descriptor(&self) -> Option<&pb::ComponentDescriptor> {
        self.descriptor.as_ref()
    }

    /// `Handle`: a command, with the aggregate (decision 14.121).
    pub async fn dispatch_handle(
        &self,
        req: &cpb::HandleRequest,
    ) -> Result<cpb::HandleResponse, CodedError> {
        match &self.component {
            Component::Aggregate(aggregate) => DynCommandHandler::handle(&**aggregate, req).await,
            _ => Err(wrong_kind()),
        }
    }

    /// `Record`: a fact, with the aggregate (decision 14.121), or the
    /// trigger or refusal a process manager's coordinator wrapped as one
    /// (decision 14.168).
    pub async fn dispatch_record(
        &self,
        req: &cpb::RecordRequest,
    ) -> Result<cpb::RecordResponse, CodedError> {
        match &self.component {
            Component::Aggregate(aggregate) => DynCommandHandler::record(&**aggregate, req).await,
            Component::ProcessManager(pm) => DynProcessManagerHandler::record(&**pm, req).await,
            _ => Err(wrong_kind()),
        }
    }

    /// `PolicyService.React`: the policy's outputs for one stream's book
    /// of events. The coordinator delivers only the events it names; the
    /// router guards no envelope (decision 14.42).
    pub async fn dispatch_react(
        &self,
        req: &cpb::ReactRequest,
    ) -> Result<cpb::ReactResponse, CodedError> {
        match &self.component {
            Component::Policy(policy) => PolicyComponent::react(policy, req).await,
            _ => Err(wrong_kind()),
        }
    }

    /// `PolicyService.HandleRefusal`: the policy's one refusal callback on a
    /// refusal of a command it sent (decision 14.89).
    pub async fn dispatch_handle_refusal(
        &self,
        req: &crate::pb::RefusedCommand,
    ) -> Result<cpb::HandleRefusalResponse, CodedError> {
        match &self.component {
            Component::Policy(policy) => PolicyComponent::handle_refusal(policy, req).await,
            _ => Err(wrong_kind()),
        }
    }

    /// `Project`: the projector over one stream's run.
    pub async fn dispatch_project(
        &self,
        req: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        match &self.component {
            Component::Projector(projector) => {
                DynProjectorHandler::dispatch(&**projector, req).await
            }
            _ => Err(wrong_kind()),
        }
    }
}

#[cfg(test)]
#[path = "router.test.rs"]
mod router_tests;
