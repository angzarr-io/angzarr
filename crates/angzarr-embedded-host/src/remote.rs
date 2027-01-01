//! A remote component as the kernel sees one: its service's generated trait, as
//! a component in this process is, over gRPC. An aggregate is a
//! [`CommandHandlerService`]; a policy a [`PolicyService`]; a projector a
//! [`ProjectorService`]; a reactor a [`ReactorService`]. Each is on its child's socket, its descriptor the one
//! its current child's `ComponentService.Describe` gave.
//!
//! Each call is its service's generated gRPC client's, on the child's
//! current channel, so what comes back is what any caller of a service
//! reads ([`angzarr_proto_status::call`]): a status its error, a call that
//! never arrived `ANGZARR_REASON_HANDLER_UNAVAILABLE` under
//! [`causes::TRANSPORT`], one that broke off the same under
//! [`causes::BROKEN_OFF`], the caller's own deadline
//! `ANGZARR_REASON_DEADLINE_PASSED`. Two answers are the host's:
//!
//! - a child that is not running, or whose health is not SERVING, is
//!   `ANGZARR_REASON_HANDLER_UNAVAILABLE`, which [`is_retryable`] says to
//!   retry: the child is being restarted;
//! - one that has not answered within the host's call timeout is too, under
//!   [`causes::TIMEOUT`]: the host's bound on a child that hangs, which no
//!   caller asked for.

use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use angzarr_embedded::Time;
use angzarr_proto::v1 as pb;
use angzarr_proto_status::call::{unavailable, Logic};
use angzarr_router::cpb::{
    self, CommandHandlerService, PolicyService, ProjectorService, ReactorService, UpcasterService,
};
use angzarr_router::error::{AngzarrReason, CodedError};
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;
use tonic::transport::Channel;

use angzarr_embedded::{Description, Misconfigured, Registry, UpcasterDescription};
use angzarr_proto_component::v1::command_handler_service_client::CommandHandlerServiceClient;
use angzarr_proto_component::v1::policy_service_client::PolicyServiceClient;
use angzarr_proto_component::v1::projector_service_client::ProjectorServiceClient;
use angzarr_proto_component::v1::reactor_service_client::ReactorServiceClient;
use angzarr_proto_component::v1::upcaster_service_client::UpcasterServiceClient;
use angzarr_proto_component::v1::{
    command_handler_service_grpc, policy_service_grpc, projector_service_grpc,
    reactor_service_grpc, upcaster_service_grpc,
};

/// The values of a remote handler's `cause` when it gave no answer
/// (`ANGZARR_REASON_HANDLER_UNAVAILABLE`).
pub use angzarr_proto::unreachable as causes;

/// Whether a remote handler's error is worth retrying: the child was
/// unreachable, and will be back.
pub fn is_retryable(error: &CodedError) -> bool {
    error.key == AngzarrReason::HandlerUnavailable.as_str_name()
}

/// A component's call timeout, and the time its calls are waited out on.
pub(crate) type Timed = (Duration, Arc<dyn Time>);

/// One remote component: its configured name, the descriptor `Describe`
/// gave when it first came up (what it is named, of which kind, and
/// routed by, for good), and the link to its current child.
struct Remote {
    name: String,
    descriptor: pb::ComponentDescriptor,
    link: Arc<Link>,
    call_timeout: Duration,
    /// What the call timeout and a call's own deadline are waited out on.
    time: Arc<dyn Time>,
}

/// The connection to a component's current child, which its supervisor
/// sets while the child is up (running, its gRPC health SERVING), and
/// otherwise holds why it is not: one of [`causes`].
pub(crate) struct Link {
    pub(crate) channel: RwLock<Result<Channel, &'static str>>,
    /// What the component is registered by: its current child's
    /// descriptor, and once [`Host::register`](crate::Host::register) has
    /// registered an aggregate, its registration's [`Description`]. The
    /// supervisor replaces both, under this lock, before it publishes a
    /// child described again (C-0563), so registering never misses a
    /// child's descriptor and a child never gets work before it is
    /// registered.
    pub(crate) registered: Mutex<Registered>,
    /// How many times a child has come up: the supervisor counts each one
    /// after setting its channel (a sidecar's each time its health turns
    /// SERVING), so a watcher that sees `n` reaches the `n`th.
    pub(crate) generation: tokio::sync::watch::Sender<u64>,
}

impl Default for Link {
    fn default() -> Self {
        Link {
            channel: RwLock::new(Err(causes::NOT_RUNNING)),
            registered: Mutex::new(Registered::default()),
            generation: tokio::sync::watch::channel(0).0,
        }
    }
}

/// What a component is registered by ([`Link::registered`]).
#[derive(Default)]
pub(crate) struct Registered {
    /// The descriptor its current child (or, while it is down, its last)
    /// answered `Describe` with.
    pub(crate) descriptor: pb::ComponentDescriptor,
    /// A registered aggregate's registration, which a child described again
    /// replaces its descriptor through.
    pub(crate) description: Option<Description>,
    /// A registered upcaster sidecar's registration, which its child,
    /// described once it is SERVING, describes again, and which is
    /// withdrawn while it is not (decision 14.155).
    pub(crate) upcaster: Option<UpcasterDescription>,
}

impl Link {
    /// [`Link::registered`], locked: never held across an await.
    pub(crate) fn registered(&self) -> std::sync::MutexGuard<'_, Registered> {
        self.registered
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// An upcaster's answer to `Describe`: held, and its registration, if it is
    /// registered by now, checked by it. A refusal leaves it unreachable, and is logged.
    pub(crate) fn describe_upcaster(
        &self,
        descriptor: pb::ComponentDescriptor,
    ) -> Result<(), Misconfigured> {
        let mut registered = self.registered();
        registered.descriptor = descriptor.clone();
        let upcaster = registered.upcaster.as_ref();
        upcaster.map_or(Ok(()), |upcaster| upcaster.replace(descriptor))
    }

    /// An upcaster's connection withdrawn, for `cause`, and its description with it.
    pub(crate) fn withdraw_upcaster(&self, cause: &'static str) {
        self.withdraw(cause);
        let mut registered = self.registered();
        registered.descriptor = pb::ComponentDescriptor::default();
        if let Some(upcaster) = &registered.upcaster {
            upcaster.withdraw();
        }
    }

    /// `channel` published: the component's calls go to it from here on.
    pub(crate) fn publish(&self, channel: Channel) {
        self.set(Ok(channel));
        self.generation.send_modify(|n| *n += 1);
    }

    /// The connection withdrawn, for `cause`, one of [`causes`]: every call
    /// fails with it, to be sent again.
    pub(crate) fn withdraw(&self, cause: &'static str) {
        self.set(Err(cause));
    }

    fn set(&self, channel: Result<Channel, &'static str>) {
        let mut held = (self.channel.write()).unwrap_or_else(std::sync::PoisonError::into_inner);
        *held = channel;
    }
}

impl Remote {
    /// The descriptor its current child answered `Describe` with.
    fn current(&self) -> pb::ComponentDescriptor {
        self.link.registered().descriptor.clone()
    }

    /// Whose logic the child runs, as its descriptor says.
    fn logic(&self) -> Logic<'_> {
        match self.aggregate() {
            Some(aggregate) => Logic::Aggregate(aggregate),
            None => Logic::Component(&self.name),
        }
    }

    /// The aggregate that its component owns, if it is one's.
    fn aggregate(&self) -> Option<&str> {
        match &self.descriptor.kind {
            Some(pb::component_descriptor::Kind::Aggregate(owned)) => Some(&owned.aggregate),
            _ => None,
        }
    }

    /// `call` on the current child's channel, awaited on the caller's
    /// runtime until it answers or the call timeout passes on the host's
    /// time (retryable, [`causes::TIMEOUT`]). No thread is blocked: the
    /// caller's task yields while the call is out. The caller is on a tokio
    /// runtime with its timer enabled: tonic times a call with a deadline on it
    /// besides, and panics on one without.
    async fn call<T, Fut>(
        &self,
        call: impl FnOnce(String, Channel, Arc<dyn Time>) -> Fut,
    ) -> Result<T, CodedError>
    where
        Fut: std::future::Future<Output = Result<T, CodedError>>,
    {
        let logic = self.logic();
        let channel = self
            .link
            .channel
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let channel = channel.map_err(|cause| unavailable(logic, cause))?;
        let asked = call(logic.name().to_string(), channel, Arc::clone(&self.time));
        tokio::select! {
            biased;
            answer = asked => answer,
            () = self.time.sleep(self.call_timeout) => Err(unavailable(logic, causes::TIMEOUT)),
        }
    }
}

/// A remote aggregate's handler. Cloning it is cheap; every clone reaches
/// the same supervised child, whichever process it currently is.
#[derive(Clone)]
pub struct RemoteCommandHandler {
    inner: Arc<Remote>,
}

impl RemoteCommandHandler {
    pub(crate) fn new(
        name: String,
        descriptor: pb::ComponentDescriptor,
        link: Arc<Link>,
        (call_timeout, time): Timed,
    ) -> Self {
        RemoteCommandHandler {
            inner: Arc::new(Remote {
                name,
                descriptor,
                link,
                call_timeout,
                time,
            }),
        }
    }

    /// Watches how many children of this aggregate have come up.
    #[cfg(test)]
    pub(crate) fn generations(&self) -> tokio::sync::watch::Receiver<u64> {
        self.inner.link.generation.subscribe()
    }

    /// The aggregate that its component owns, as its first child described it.
    pub fn aggregate(&self) -> &str {
        self.inner.aggregate().unwrap_or_default()
    }

    /// The descriptor its current child answered `Describe` with (its
    /// last, while it is down): what the kernel registers the aggregate by.
    pub fn descriptor(&self) -> pb::ComponentDescriptor {
        self.inner.current()
    }

    /// The link to its children, which [`Host::register`](crate::Host::register)
    /// registers the aggregate through.
    pub(crate) fn link(&self) -> &Link {
        &self.inner.link
    }
}

impl std::fmt::Debug for RemoteCommandHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteCommandHandler")
            .field("aggregate", &self.aggregate())
            .finish_non_exhaustive()
    }
}

impl CommandHandlerService for RemoteCommandHandler {
    /// `CommandHandlerService.Handle` on the child, awaited until it
    /// answers or the call timeout passes (retryable).
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleCall,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(self.inner.call(move |name, channel, time| async move {
            let client = command_handler_service_grpc::Client::new(
                name,
                CommandHandlerServiceClient::new(channel),
                time,
            );
            client.handle(req, deadline).await
        }))
    }

    /// `CommandHandlerService.Record` on the child, as `handle`.
    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordCall,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(self.inner.call(move |name, channel, time| async move {
            let client = command_handler_service_grpc::Client::new(
                name,
                CommandHandlerServiceClient::new(channel),
                time,
            );
            client.record(req, deadline).await
        }))
    }
}

/// A remote policy's handler: its child serves `PolicyService`, and the
/// kernel runs it as any policy of its sources, its descriptor's inputs.
/// Cloning it is cheap.
#[derive(Clone)]
pub struct RemotePolicyHandler {
    inner: Arc<Remote>,
}

impl RemotePolicyHandler {
    pub(crate) fn new(
        name: String,
        descriptor: pb::ComponentDescriptor,
        link: Arc<Link>,
        (call_timeout, time): Timed,
    ) -> Self {
        RemotePolicyHandler {
            inner: Arc::new(Remote {
                name,
                descriptor,
                link,
                call_timeout,
                time,
            }),
        }
    }

    /// Its name in the config's `components`.
    pub fn configured(&self) -> &str {
        &self.inner.name
    }
}

impl std::fmt::Debug for RemotePolicyHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemotePolicyHandler")
            .field("component", &self.inner.name)
            .finish_non_exhaustive()
    }
}

impl PolicyService for RemotePolicyHandler {
    /// `PolicyService.React` on the child: its outputs for the one
    /// trigger event, which the kernel addresses and checks.
    fn react<'a>(
        &'a self,
        req: &'a cpb::EventCall,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(self.inner.call(move |name, channel, time| async move {
            let client =
                policy_service_grpc::Client::new(name, PolicyServiceClient::new(channel), time);
            client.react(req, deadline).await
        }))
    }

    /// `PolicyService.HandleRefusal` on the child: the refused command, its
    /// trigger and the typed refusal in, a fact's payload out, which the
    /// kernel addresses and identifies (decisions 14.42 and 14.89).
    fn handle_refusal<'a>(
        &'a self,
        req: &'a pb::RefusedCommand,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(self.inner.call(move |name, channel, time| async move {
            let client =
                policy_service_grpc::Client::new(name, PolicyServiceClient::new(channel), time);
            client.handle_refusal(req, deadline).await
        }))
    }
}

impl RemotePolicyHandler {
    /// The descriptor its current child answered `Describe` with (its
    /// last, while it is down).
    pub fn descriptor(&self) -> pb::ComponentDescriptor {
        self.inner.current()
    }
}

/// A remote upcaster sidecar (decision 14.39): its child serves
/// `ComponentService`, `UpcasterService` and gRPC health, for
/// [`Self::upcasts`], and the kernel upcasts that aggregate's inputs through
/// it, as its `UpcasterService`, while its health reports SERVING and it is
/// described: only the payloads its description's rules take are sent to
/// it (decision 14.155). Cloning it is cheap.
#[derive(Clone)]
pub struct RemoteUpcaster {
    inner: Arc<Remote>,
    upcasts: String,
    /// Whether what it upcasts for is an aggregate, not an event handler.
    is_aggregates: bool,
}

impl RemoteUpcaster {
    pub(crate) fn new(
        name: String,
        upcasts: String,
        link: Arc<Link>,
        (call_timeout, time): Timed,
    ) -> Self {
        RemoteUpcaster {
            inner: Arc::new(Remote {
                name,
                descriptor: pb::ComponentDescriptor::default(),
                link,
                call_timeout,
                time,
            }),
            upcasts,
            is_aggregates: true,
        }
    }

    /// This one, for what `registry` has of the component that it upcasts for: the
    /// aggregate that the component owns, or an event handler, which an error names each
    /// in its own way.
    pub(crate) fn within(&self, registry: &Registry) -> Self {
        let catalog = registry.catalog();
        let its_own = |of: &&str| catalog.component_name(of).as_ref() == Some(&self.upcasts);
        let aggregate = catalog.aggregates().find(its_own);
        RemoteUpcaster {
            is_aggregates: aggregate.is_some(),
            upcasts: aggregate.unwrap_or(&self.upcasts).to_string(),
            ..self.clone()
        }
    }

    /// The name it is known by, its component's with `-upcaster` after it.
    pub fn configured(&self) -> &str {
        &self.inner.name
    }

    /// Whose payloads it upcasts: its component, and of one that is
    /// [`RemoteUpcaster::within`] a registry the aggregate, or the event handler.
    pub(crate) fn upcasts(&self) -> &str {
        &self.upcasts
    }

    /// The link to its children, which [`Host::register`](crate::Host::register)
    /// registers the sidecar through.
    pub(crate) fn link(&self) -> &Link {
        &self.inner.link
    }
}

impl std::fmt::Debug for RemoteUpcaster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteUpcaster")
            .field("component", &self.inner.name)
            .field("upcasts", &self.upcasts)
            .finish_non_exhaustive()
    }
}

impl UpcasterService for RemoteUpcaster {
    /// `Upcast` on the child. A child that cannot be reached is
    /// [`is_retryable`], naming whom it upcasts for.
    fn upcast<'a>(
        &'a self,
        request: &'a cpb::UpcastCall,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Vec<cpb::UpcastResponse>, CodedError>> {
        Box::pin(async move {
            self.inner
                .call(move |name, channel, time| async move {
                    let client = UpcasterServiceClient::new(channel);
                    let client = upcaster_service_grpc::Client::new(name, client, time);
                    client.upcast(request, deadline).await
                })
                .await
                .map_err(|error| self.naming_whom_it_serves(error))
        })
    }
}

impl RemoteUpcaster {
    /// `error`, one of a child that cannot be reached naming whom it upcasts for in its
    /// own name's place.
    fn naming_whom_it_serves(&self, mut error: CodedError) -> CodedError {
        if is_retryable(&error) {
            let served = match self.is_aggregates {
                true => Logic::Aggregate(&self.upcasts),
                false => Logic::Component(&self.upcasts),
            };
            let (own, _) = self.inner.logic().arg();
            error.args.remove(own);
            error.args.extend(served.args());
        }
        error
    }
}

/// A remote projector's handler: its child serves `ProjectorService`, and
/// the kernel runs it after each commit that records events of any of its
/// [`Self::sources`]. Cloning it is cheap.
#[derive(Clone)]
pub struct RemoteProjectorHandler {
    inner: Arc<Remote>,
}

impl RemoteProjectorHandler {
    pub(crate) fn new(
        name: String,
        descriptor: pb::ComponentDescriptor,
        link: Arc<Link>,
        (call_timeout, time): Timed,
    ) -> Self {
        RemoteProjectorHandler {
            inner: Arc::new(Remote {
                name,
                descriptor,
                link,
                call_timeout,
                time,
            }),
        }
    }

    /// Its name in the config's `components`.
    pub fn configured(&self) -> &str {
        &self.inner.name
    }

    /// The descriptor its child answered `Describe` with: its name and
    /// sources, as it is registered.
    pub fn descriptor(&self) -> pb::ComponentDescriptor {
        self.inner.descriptor.clone()
    }

    /// The aggregates whose events it projects: its descriptor's inputs, in
    /// order.
    pub fn sources(&self) -> Vec<&str> {
        match &self.inner.descriptor.kind {
            Some(pb::component_descriptor::Kind::Projector(projector)) => projector
                .input_aggregates
                .iter()
                .map(String::as_str)
                .collect(),
            _ => Vec::new(),
        }
    }
}

impl std::fmt::Debug for RemoteProjectorHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteProjectorHandler")
            .field("component", &self.inner.name)
            .finish_non_exhaustive()
    }
}

/// `Project`, on the child. The runtime keeps its position, and asks it
/// nothing else.
impl ProjectorService for RemoteProjectorHandler {
    fn project<'a>(
        &'a self,
        req: &'a cpb::EventCall,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(self.inner.call(move |name, channel, time| async move {
            let client = projector_service_grpc::Client::new(
                name,
                ProjectorServiceClient::new(channel),
                time,
            );
            client.project(req, deadline).await
        }))
    }
}

/// A remote reactor's handler: its child serves `ReactorService`, and the kernel
/// runs it on a policy's step, its verdict asked first unless it is declared
/// idempotent. Cloning it is cheap.
#[derive(Clone)]
pub struct RemoteReactorHandler {
    inner: Arc<Remote>,
}

impl RemoteReactorHandler {
    pub(crate) fn new(
        name: String,
        descriptor: pb::ComponentDescriptor,
        link: Arc<Link>,
        (call_timeout, time): Timed,
    ) -> Self {
        RemoteReactorHandler {
            inner: Arc::new(Remote {
                name,
                descriptor,
                link,
                call_timeout,
                time,
            }),
        }
    }

    /// Its name in the config's `components`.
    pub fn configured(&self) -> &str {
        &self.inner.name
    }

    /// The descriptor its child answered `Describe` with, as it is registered.
    pub fn descriptor(&self) -> pb::ComponentDescriptor {
        self.inner.descriptor.clone()
    }

    /// After how long each of its calls is given up.
    pub(crate) fn call_timeout(&self) -> Duration {
        self.inner.call_timeout
    }

    /// Whether it declares that each act tolerates being done again.
    pub fn is_idempotent(&self) -> bool {
        use pb::component_descriptor::Kind;
        matches!(&self.inner.descriptor.kind, Some(Kind::Reactor(reactor)) if reactor.idempotent)
    }

    /// `call` made of its child.
    async fn call<T, Fut>(
        &self,
        call: impl FnOnce(reactor_service_grpc::Client<Channel>) -> Fut,
    ) -> Result<T, CodedError>
    where
        Fut: std::future::Future<Output = Result<T, CodedError>>,
    {
        let called = self.inner.call(|name, channel, time| {
            let client = ReactorServiceClient::new(channel);
            call(reactor_service_grpc::Client::new(name, client, time))
        });
        called.await
    }
}

impl std::fmt::Debug for RemoteReactorHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteReactorHandler")
            .field("component", &self.inner.name)
            .finish_non_exhaustive()
    }
}

impl ReactorService for RemoteReactorHandler {
    /// `ReactorService.Verdict` on the child: whether the act was done already.
    fn verdict<'a>(
        &'a self,
        req: &'a cpb::VerdictRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        Box::pin(self.call(move |client| async move { client.verdict(req, deadline).await }))
    }

    /// `ReactorService.React` on the child: the act for one event, and its outputs.
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactorTrigger,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(self.call(move |client| async move { client.react(req, deadline).await }))
    }

    /// `ReactorService.HandleRefusal` on the child: the act for a refused command.
    fn handle_refusal<'a>(
        &'a self,
        req: &'a cpb::ReactorRefusal,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(self.call(move |client| async move { client.handle_refusal(req, deadline).await }))
    }
}

#[cfg(test)]
#[path = "remote.test.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[path = "remote_delivery.test.rs"]
mod delivery_tests;
