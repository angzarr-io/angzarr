//! Router: the one component of one business process (owner ruling: one
//! coordinator, one component, one business process). A component is one
//! aggregate, policy, process manager or projector. A reactor and an
//! ingester (decision 14.173) are handed to the runtime that runs them. It
//! upcasts nothing: the coordinator upcasts every payload and event through the component's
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
//! A component is its service's generated trait
//! ([`cpb::CommandHandlerService`] and so on), which its dispatcher here
//! implements and which one written by hand, or reached in another process,
//! implements as well; a boxed one is one too. Transport (gRPC servers), health and readiness stay with the host.

use std::future::ready;

use crate::aggregate::AggregateDispatch;
use crate::cpb;
use crate::error::{AngzarrReason, CodedError};
use crate::pb;
use crate::policy::PolicyDispatch;
use crate::process_manager::ProcessManagerDispatch;
use crate::projector::ProjectorDispatch;
use crate::send::BoxFuture;
use crate::Deadline;
use angzarr_proto::v1::reason_args;

/// [`AggregateDispatch`]'s answers, ready: the business code's functions
/// are synchronous. An aggregate written by hand (one in another process,
/// say) awaits its I/O.
impl<S> cpb::CommandHandlerService for AggregateDispatch<S> {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(ready(AggregateDispatch::handle(self, req)))
    }

    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(ready(AggregateDispatch::record(self, req)))
    }
}

/// A process manager's business process serves `CommandHandlerService` and
/// is called on `Record` only (decision 14.168), with each event its
/// coordinator receives wrapped as a fact (`RecordTrigger`,
/// `RecordRefusal`): it implements no `Handle`.
impl<S> cpb::CommandHandlerService for ProcessManagerDispatch<S> {
    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(ready(ProcessManagerDispatch::record(self, req)))
    }
}

impl cpb::PolicyService for PolicyDispatch {
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(ready(PolicyDispatch::react(self, req)))
    }

    fn handle_refusal<'a>(
        &'a self,
        req: &'a pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(ready(PolicyDispatch::handle_refusal(self, req)))
    }
}

/// A projector the runtime keeps the position of: it implements none of
/// the calls about its own (decision 14.172).
impl<P> cpb::ProjectorService for ProjectorDispatch<P> {
    fn project<'a>(
        &'a self,
        req: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(ready(ProjectorDispatch::dispatch(self, req)))
    }
}

/// The one component a router hosts: its name and its service.
struct Component {
    name: String,
    service: Service,
}

/// The service of a component of each kind.
enum Service {
    Aggregate(Box<dyn cpb::CommandHandlerService>),
    Policy(PolicyDispatch),
    ProcessManager(Box<dyn cpb::CommandHandlerService>),
    Projector(Box<dyn cpb::ProjectorService>),
}

impl Component {
    /// The refusal of a second component, `refused`, beside this one
    /// (ANGZARR_REASON_DUPLICATE_COMPONENT, C-0580 and C-0670): a
    /// misconfiguration, INTERNAL, naming this component as `registered`
    /// and the refused one's name as `refused` (decisions 14.87 and 14.88).
    fn refuse_another(&self, refused: &str) -> CodedError {
        CodedError::spec(
            AngzarrReason::DuplicateComponent,
            [
                (reason_args::REGISTERED.to_string(), self.name.clone()),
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

    fn component(mut self, name: String, service: Service) -> Self {
        self.components.push(Component { name, service });
        self
    }

    /// Hosts the aggregate (command handler) `name`.
    pub fn aggregate(
        self,
        name: impl Into<String>,
        aggregate: impl cpb::CommandHandlerService + 'static,
    ) -> Self {
        self.component(name.into(), Service::Aggregate(Box::new(aggregate)))
    }

    /// Hosts a policy.
    pub fn policy(self, policy: PolicyDispatch) -> Self {
        self.component(policy.name().to_string(), Service::Policy(policy))
    }

    /// Hosts the process manager `name`: an event handler with its own
    /// state (decision 14.118), called on `Record` only.
    pub fn process_manager(
        self,
        name: impl Into<String>,
        pm: impl cpb::CommandHandlerService + 'static,
    ) -> Self {
        self.component(name.into(), Service::ProcessManager(Box::new(pm)))
    }

    /// Hosts the projector `name`.
    pub fn projector(
        self,
        name: impl Into<String>,
        projector: impl cpb::ProjectorService + 'static,
    ) -> Self {
        self.component(name.into(), Service::Projector(Box::new(projector)))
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
            return Err(component.refuse_another(&second.name));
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
        match &self.component.service {
            Service::Aggregate(aggregate) => aggregate.handle(req, Deadline::NONE).await,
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
        match &self.component.service {
            Service::Aggregate(aggregate) => aggregate.record(req, Deadline::NONE).await,
            Service::ProcessManager(pm) => pm.record(req, Deadline::NONE).await,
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
        match &self.component.service {
            Service::Policy(policy) => policy.react(req),
            _ => Err(wrong_kind()),
        }
    }

    /// `PolicyService.HandleRefusal`: the policy's one refusal callback on a
    /// refusal of a command it sent (decision 14.89).
    pub async fn dispatch_handle_refusal(
        &self,
        req: &crate::pb::RefusedCommand,
    ) -> Result<cpb::HandleRefusalResponse, CodedError> {
        match &self.component.service {
            Service::Policy(policy) => policy.handle_refusal(req),
            _ => Err(wrong_kind()),
        }
    }

    /// `Project`: the projector over one stream's run.
    pub async fn dispatch_project(
        &self,
        req: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        match &self.component.service {
            Service::Projector(projector) => projector.project(req, Deadline::NONE).await,
            _ => Err(wrong_kind()),
        }
    }
}

#[cfg(test)]
#[path = "router.test.rs"]
mod router_tests;
