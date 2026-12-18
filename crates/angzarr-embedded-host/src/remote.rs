//! A remote component as angzarr-router sees one: an aggregate as a
//! [`CommandHandler`] over `CommandHandlerService`, a process manager as a
//! [`ProcessManagerHandler`] over the same `CommandHandlerService`, called
//! on `Record` only with each event wrapped as a fact (decision 14.168), a
//! policy as a [`PolicyComponent`] over
//! `PolicyService`, a projector as a [`ProjectorHandler`] over
//! `ProjectorService`, each on its child's socket, its descriptor the one
//! its current child's `ComponentService.Describe` gave.
//!
//! What comes back is in the router's terms:
//!
//! - every status keeps its gRPC code, so the status decides the error's
//!   class (decision 14.37), and its `google.rpc.ErrorInfo` detail's
//!   reason and metadata are the code and extras. Its
//!   `io.angzarr.v1.DiagnosticList` detail holds its errors typed: the
//!   error itself alone, read from its item, or the errors it lists (a
//!   store's cascade), each in order. A status with an `ErrorInfo` and no
//!   list (a client that does not send one) is its `ErrorInfo` alone. The
//!   message of a status that carries an `ErrorInfo` is never forwarded:
//!   its key and args are what crosses;
//! - a status with no `ErrorInfo` is a failure the child did not classify
//!   (a Python server's uncaught exception):
//!   `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`, its `cause` the status code's
//!   name and the status's message, the child's own text, verbatim as the
//!   cause's `ext_err_txt`, a third party's;
//! - a refusal is never an error status: it is an OK answer's `refused`
//!   arm, the typed refusal (decision 14.124), which the router reads from
//!   the answer;
//! - a child that is not running or whose health is not SERVING, a
//!   connection that fails, and an UNAVAILABLE status with no details are
//!   `ANGZARR_REASON_HANDLER_UNAVAILABLE`, which [`is_retryable`] says to
//!   retry: the child is being restarted. A transport's failure carries the
//!   transport's text verbatim as `ext_err_txt`, a third party's;
//! - UNAUTHENTICATED (a bad or revoked credential, which no retry mends) is
//!   INTERNAL: a fatal bug, never retried, so the caller reports and stops;
//! - the other status angzarr-router's `GrpcCode` has no variant for
//!   (CANCELLED) arrives UNAVAILABLE: a retryable bug, as the owner ruled.

use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use angzarr_proto::v1 as pb;
use angzarr_router::cpb;
use angzarr_router::error::{AngzarrReason, CodedError, GrpcCode};
use angzarr_router::router::{
    CommandHandler, PolicyComponent, ProcessManagerHandler, ProjectorHandler,
};
use angzarr_router::send::BoxFuture;
use prost::Message;
use tonic::transport::Channel;
use tonic::Code;

use crate::rpc::google_rpc::{ErrorInfo, Status as RpcStatus, ERROR_INFO_NAME};
use angzarr_embedded::{Description, KernelError, UpcastError, UpcastPort, UpcasterDescription};
use angzarr_proto::v1::reason_args as args;
use angzarr_proto_component::v1::command_handler_service_client::CommandHandlerServiceClient;
use angzarr_proto_component::v1::policy_service_client::PolicyServiceClient;
use angzarr_proto_component::v1::projector_service_client::ProjectorServiceClient;
use angzarr_proto_component::v1::upcaster_service_client::UpcasterServiceClient;
use coded_diagnostic::Report;

/// The values of a remote handler's `cause` when it could not be reached
/// (`ANGZARR_REASON_HANDLER_UNAVAILABLE`, whose `aggregate` names the
/// component's).
pub mod causes {
    /// No child is up: it exited and is being restarted.
    pub const NOT_RUNNING: &str = "not-running";
    /// Its child is running, but its gRPC health does not report SERVING:
    /// it is not ready, or no longer (shutting down, a readiness probe
    /// failing, its health watch ended).
    pub const NOT_SERVING: &str = "not-serving";
    /// The call did not reach the child, or its answer did not come back.
    pub const TRANSPORT: &str = "transport";
    /// The child did not answer within the call timeout
    /// (`Supervision::call_timeout_ms`).
    pub const TIMEOUT: &str = "timeout";
}

/// Whether a remote handler's error is worth retrying: the child was
/// unreachable, and will be back.
pub fn is_retryable(error: &CodedError) -> bool {
    error.code == AngzarrReason::HandlerUnavailable.as_str_name()
}

/// One remote component: its configured name, the descriptor `Describe`
/// gave when it first came up (what it is named, of which kind, and
/// routed by, for good), and the link to its current child.
struct Remote {
    name: String,
    descriptor: pb::ComponentDescriptor,
    link: Arc<Link>,
    call_timeout: Duration,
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
}

impl Remote {
    /// The descriptor its current child answered `Describe` with.
    fn current(&self) -> pb::ComponentDescriptor {
        self.link.registered().descriptor.clone()
    }

    /// `rpc` on the current child's channel, awaited on the caller's
    /// runtime until it answers or the call timeout passes (retryable). No
    /// thread is blocked: the caller's task yields while the call is out.
    /// The caller is on a tokio runtime with its timer enabled.
    async fn call<T, F, Fut>(&self, rpc: F) -> Result<T, CodedError>
    where
        F: FnOnce(Channel) -> Fut,
        Fut: std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
    {
        let name = &self.name;
        let channel = self
            .link
            .channel
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let channel = channel.map_err(|cause| unavailable(name, cause))?;
        match tokio::time::timeout(self.call_timeout, rpc(channel)).await {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(status)) => Err(status_to_coded(name, &status)),
            Err(_elapsed) => Err(unavailable(name, causes::TIMEOUT)),
        }
    }

    /// The aggregates its descriptor names as its inputs: a policy's
    /// sources. Empty for any other kind.
    fn inputs(&self) -> &[String] {
        match &self.descriptor.kind {
            Some(pb::component_descriptor::Kind::Policy(policy)) => &policy.input_aggregates,
            _ => &[],
        }
    }

    /// What its descriptor says it sends: a policy's `sends`. Empty for
    /// any other kind.
    fn sends(&self) -> &[String] {
        match &self.descriptor.kind {
            Some(pb::component_descriptor::Kind::Policy(policy)) => &policy.sends,
            _ => &[],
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
        call_timeout: Duration,
    ) -> Self {
        RemoteCommandHandler {
            inner: Arc::new(Remote {
                name,
                descriptor,
                link,
                call_timeout,
            }),
        }
    }

    /// Watches how many children of this aggregate have come up.
    #[cfg(test)]
    pub(crate) fn generations(&self) -> tokio::sync::watch::Receiver<u64> {
        self.inner.link.generation.subscribe()
    }

    /// The aggregate this handler is configured for: its `component` entry
    /// name.
    pub fn aggregate(&self) -> &str {
        &self.inner.name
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
            .field("aggregate", &self.inner.name)
            .finish_non_exhaustive()
    }
}

impl CommandHandler for RemoteCommandHandler {
    /// The component's name, as its descriptor gives it (an aggregate's
    /// component is named for itself, not for the aggregate:
    /// `PlayerAggregate` for `player`).
    fn name(&self) -> &str {
        &self.inner.descriptor.name
    }

    /// None: the wire descriptor carries no command types, and the router
    /// hosts one component, which every command reaches.
    fn command_types(&self) -> Vec<String> {
        Vec::new()
    }

    /// `CommandHandlerService.Handle` on the child, awaited until it
    /// answers or the call timeout passes (retryable).
    async fn handle(&self, req: &cpb::HandleRequest) -> Result<cpb::HandleResponse, CodedError> {
        let req = req.clone();
        self.inner
            .call(move |channel| async move {
                CommandHandlerServiceClient::new(channel).handle(req).await
            })
            .await
    }

    /// `CommandHandlerService.Record` on the child, as
    /// [`RemoteCommandHandler::handle`].
    async fn record(&self, req: &cpb::RecordRequest) -> Result<cpb::RecordResponse, CodedError> {
        let req = req.clone();
        self.inner
            .call(move |channel| async move {
                CommandHandlerServiceClient::new(channel).record(req).await
            })
            .await
    }
}

/// A remote policy's handler: its child serves `PolicyService`, and the
/// kernel runs it as any policy of its sources
/// ([`PolicyComponent::input_aggregates`], its descriptor's inputs).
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
        call_timeout: Duration,
    ) -> Self {
        RemotePolicyHandler {
            inner: Arc::new(Remote {
                name,
                descriptor,
                link,
                call_timeout,
            }),
        }
    }

    /// The `component` entry name it is configured as.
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

impl PolicyComponent for RemotePolicyHandler {
    /// The component's name, as its descriptor gives it.
    fn name(&self) -> &str {
        &self.inner.descriptor.name
    }

    /// The aggregates whose events it handles: its descriptor's inputs.
    fn input_aggregates(&self) -> &[String] {
        self.inner.inputs()
    }

    /// What it sends: its descriptor's `sends`, which the kernel holds
    /// every output to.
    fn sends(&self) -> &[String] {
        self.inner.sends()
    }

    /// `PolicyService.React` on the child: its outputs for the one
    /// trigger event, which the kernel addresses and checks.
    async fn react(&self, req: &cpb::ReactRequest) -> Result<cpb::ReactResponse, CodedError> {
        let req = req.clone();
        self.inner
            .call(move |channel| async move { PolicyServiceClient::new(channel).react(req).await })
            .await
    }

    /// `PolicyService.ReactToRefusal` on the child: the refused command, its
    /// trigger and the typed refusal in, a fact's payload out, which the
    /// kernel addresses and identifies (decisions 14.42 and 14.89).
    async fn react_to_refusal(
        &self,
        req: &angzarr_router::pb::RefusedCommand,
    ) -> Result<cpb::ReactResponse, CodedError> {
        let req = req.clone();
        self.inner
            .call(move |channel| async move {
                PolicyServiceClient::new(channel)
                    .react_to_refusal(req)
                    .await
            })
            .await
    }
}

impl RemotePolicyHandler {
    /// The descriptor its current child answered `Describe` with (its
    /// last, while it is down).
    pub fn descriptor(&self) -> pb::ComponentDescriptor {
        self.inner.current()
    }
}

/// A remote process manager's handler (decision 14.168): its child serves
/// `CommandHandlerService`, called on `Record` only, and the kernel hands
/// it each event of its sources (its descriptor's inputs) wrapped as the
/// fact `RecordTrigger`, and each refusal of a command it sent as
/// `RecordRefusal`, never a command or any other fact. Cloning it is
/// cheap.
#[derive(Clone)]
pub struct RemoteProcessManagerHandler {
    inner: Arc<Remote>,
}

impl RemoteProcessManagerHandler {
    pub(crate) fn new(
        name: String,
        descriptor: pb::ComponentDescriptor,
        link: Arc<Link>,
        call_timeout: Duration,
    ) -> Self {
        RemoteProcessManagerHandler {
            inner: Arc::new(Remote {
                name,
                descriptor,
                link,
                call_timeout,
            }),
        }
    }

    /// The `component` entry name it is configured as.
    pub fn configured(&self) -> &str {
        &self.inner.name
    }

    /// The descriptor its current child answered `Describe` with (its
    /// last, while it is down): what the kernel registers it by.
    pub fn descriptor(&self) -> pb::ComponentDescriptor {
        self.inner.current()
    }
}

impl std::fmt::Debug for RemoteProcessManagerHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteProcessManagerHandler")
            .field("component", &self.inner.name)
            .finish_non_exhaustive()
    }
}

impl ProcessManagerHandler for RemoteProcessManagerHandler {
    /// The component's name, as its descriptor gives it.
    fn name(&self) -> &str {
        &self.inner.descriptor.name
    }

    /// `CommandHandlerService.Record` on the child: the wrapped trigger or
    /// refusal, with its instance's history, answered accepted, its own
    /// events and its outputs, which the kernel checks, stamps and writes
    /// in one write.
    async fn record(&self, req: &cpb::RecordRequest) -> Result<cpb::RecordResponse, CodedError> {
        let req = req.clone();
        self.inner
            .call(move |channel| async move {
                CommandHandlerServiceClient::new(channel).record(req).await
            })
            .await
    }
}

/// A remote upcaster sidecar (decision 14.39): its child serves
/// `ComponentService`, `UpcasterService` and gRPC health, for
/// [`Self::upcasts`], and the kernel upcasts that aggregate's inputs through
/// it, as its `UpcastPort`, while its health reports SERVING and it is
/// described: only the payloads its description's rules take are sent to
/// it (decision 14.155). Cloning it is cheap.
#[derive(Clone)]
pub struct RemoteUpcaster {
    inner: Arc<Remote>,
    upcasts: String,
}

impl RemoteUpcaster {
    pub(crate) fn new(
        name: String,
        upcasts: String,
        link: Arc<Link>,
        call_timeout: Duration,
    ) -> Self {
        RemoteUpcaster {
            inner: Arc::new(Remote {
                name,
                descriptor: pb::ComponentDescriptor::default(),
                link,
                call_timeout,
            }),
            upcasts,
        }
    }

    /// The `component` entry name it is configured as.
    pub fn configured(&self) -> &str {
        &self.inner.name
    }

    /// The aggregate whose payloads it upcasts.
    pub fn upcasts(&self) -> &str {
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

impl UpcastPort for RemoteUpcaster {
    /// `UpcasterService.Upcast` on the child. A child that cannot be
    /// reached ([`is_retryable`]) is not serving: [`UpcastError::Unavailable`],
    /// retried. Any other status is the failure of the rule it ran on the
    /// request's first payload, a bug ([`UpcastError::Rule`]), carrying the
    /// child's reason.
    fn upcast<'a>(
        &'a self,
        request: &'a cpb::UpcastRequest,
    ) -> BoxFuture<'a, Result<cpb::UpcastResponse, UpcastError>> {
        Box::pin(async move {
            let sent = request.clone();
            self.inner
                .call(move |channel| async move {
                    UpcasterServiceClient::new(channel).upcast(sent).await
                })
                .await
                .map_err(|error| self.refused(request, error))
        })
    }
}

impl RemoteUpcaster {
    /// The sidecar's failed `Upcast` of `request`, in the kernel's terms
    /// (see [`UpcastPort::upcast`]).
    fn refused(&self, request: &cpb::UpcastRequest, error: CodedError) -> UpcastError {
        if is_retryable(&error) {
            let cause = error.extras.get("cause").cloned().unwrap_or_default();
            return UpcastError::Unavailable {
                cause: Report::of(&KernelError::HandlerUnavailable {
                    stream: Box::new(pb::Cover {
                        aggregate: self.upcasts.clone(),
                        ..Default::default()
                    }),
                    cause,
                }),
            };
        }
        let source = match &request.input {
            Some(cpb::upcast_request::Input::LonePayload(payload)) => Some(payload),
            Some(cpb::upcast_request::Input::Pages(pages)) => {
                pages.events.first().and_then(angzarr_router::page_event)
            }
            None => None,
        }
        .map(|payload| angzarr_embedded::type_name(&payload.type_url).to_string())
        .unwrap_or_default();
        UpcastError::Rule {
            source,
            error: Report::of(&KernelError::Router(error)),
        }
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
        call_timeout: Duration,
    ) -> Self {
        RemoteProjectorHandler {
            inner: Arc::new(Remote {
                name,
                descriptor,
                link,
                call_timeout,
            }),
        }
    }

    /// The `component` entry name it is configured as.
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

impl ProjectorHandler for RemoteProjectorHandler {
    /// The component's name, as its descriptor gives it.
    fn name(&self) -> &str {
        &self.inner.descriptor.name
    }

    /// `ProjectorService.Project` on the child.
    async fn dispatch(
        &self,
        req: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        let req = req.clone();
        self.inner
            .call(move |channel| async move {
                ProjectorServiceClient::new(channel).project(req).await
            })
            .await
    }
}

/// A non-OK status from the child's `Handle`, in the router's terms (see
/// the module's docs).
pub(crate) fn status_to_coded(aggregate: &str, status: &tonic::Status) -> CodedError {
    if let Some(text) = unreached(status) {
        let mut error = unavailable(aggregate, causes::TRANSPORT);
        error.extras.insert(args::EXT_ERR_TXT.to_string(), text);
        return error;
    }
    let details = RpcStatus::decode(status.details())
        .map(|rpc| rpc.details)
        .unwrap_or_default();
    let detail = |name: &str| {
        let named = |detail: &&prost_types::Any| {
            angzarr_router::type_name_from_url(&detail.type_url) == name
        };
        details
            .iter()
            .find(named)
            .map(|detail| detail.value.as_slice())
    };
    let info = detail(ERROR_INFO_NAME).and_then(|value| ErrorInfo::decode(value).ok());
    let listed = detail(&<pb::DiagnosticList as prost::Name>::full_name())
        .and_then(|value| pb::DiagnosticList::decode(value).ok());
    let grpc = grpc_of(status.code());
    match info {
        Some(info) => answered(info, listed, grpc),
        None => CodedError {
            code: AngzarrReason::UnhandledHandlerError
                .as_str_name()
                .to_string(),
            extras: unclassified(status),
            errors: Vec::new(),
            grpc,
        },
    }
}

/// The router's code for a child's status `code`.
fn grpc_of(code: Code) -> GrpcCode {
    match code {
        Code::InvalidArgument => GrpcCode::InvalidArgument,
        Code::NotFound => GrpcCode::NotFound,
        Code::FailedPrecondition => GrpcCode::FailedPrecondition,
        Code::AlreadyExists => GrpcCode::AlreadyExists,
        Code::OutOfRange => GrpcCode::OutOfRange,
        Code::PermissionDenied => GrpcCode::PermissionDenied,
        Code::Aborted => GrpcCode::Aborted,
        Code::Unimplemented => GrpcCode::Unimplemented,
        Code::DataLoss => GrpcCode::DataLoss,
        Code::Internal => GrpcCode::Internal,
        Code::Unknown => GrpcCode::Unknown,
        Code::DeadlineExceeded => GrpcCode::DeadlineExceeded,
        Code::ResourceExhausted => GrpcCode::ResourceExhausted,
        // A rejected credential stays rejected: a fatal bug, not retried.
        Code::Unauthenticated => GrpcCode::Internal,
        // The status angzarr-router's GrpcCode has no variant for
        // (CANCELLED): a retryable bug, as UNAVAILABLE is.
        _ => GrpcCode::Unavailable,
    }
}

/// A classified status's error: its `ErrorInfo`'s reason and metadata,
/// and its `DiagnosticList`'s errors, typed. A list of one error under the
/// reason is the error itself, read from its item; any other list is the
/// errors the reason lists, in order. A status with no list (a client
/// that sends the `ErrorInfo` alone) is its `ErrorInfo`.
fn answered(info: ErrorInfo, listed: Option<pb::DiagnosticList>, grpc: GrpcCode) -> CodedError {
    let items = listed.map(|list| list.items).unwrap_or_default();
    if let [item] = items.as_slice() {
        if item.code == info.reason {
            return CodedError::from_diagnostic(grpc, item);
        }
    }
    let coded = CodedError {
        code: info.reason,
        extras: info.metadata.into_iter().collect(),
        errors: Vec::new(),
        grpc,
    };
    coded.with_errors(
        items
            .iter()
            .map(|item| CodedError::from_diagnostic(grpc, item)),
    )
}

/// The `cause` of a child's status that carries no `ErrorInfo`, a failure
/// no one classified (a Python server's uncaught exception): its status
/// code's name, and its message, the child's own text, verbatim as the
/// cause's `ext_err_txt` when there is one.
fn unclassified(status: &tonic::Status) -> std::collections::BTreeMap<String, String> {
    let code = angzarr_proto::google::rpc::Code::try_from(status.code() as i32)
        .unwrap_or(angzarr_proto::google::rpc::Code::Unknown);
    let mut cause = std::collections::BTreeMap::from([(
        args::CAUSE.to_string(),
        code.as_str_name().to_string(),
    )]);
    if !status.message().is_empty() {
        let text = format!("{}.{}", args::CAUSE, args::EXT_ERR_TXT);
        cause.insert(text, status.message().to_string());
    }
    cause
}

/// The transport's text, when `status` is one the child never sent: the
/// call failed on the way (the connection refused or reset, the child gone
/// mid-call), which tonic reports with no details and the transport's
/// error as its source. `None` for a status the child answered.
pub(crate) fn unreached(status: &tonic::Status) -> Option<String> {
    let sent = RpcStatus::decode(status.details()).is_ok_and(|rpc| !rpc.details.is_empty());
    let on_the_way = status.code() == Code::Unavailable
        || (status.code() == Code::Unknown && std::error::Error::source(status).is_some());
    (!sent && on_the_way).then(|| transport_text(status))
}

/// The transport's own text for a status the call failed with on the
/// way: its source's, else the status's message (tonic's).
fn transport_text(status: &tonic::Status) -> String {
    match std::error::Error::source(status) {
        Some(source) => source.to_string(),
        None => status.message().to_string(),
    }
}

/// `ANGZARR_REASON_HANDLER_UNAVAILABLE` for `aggregate`, for `cause`.
pub(crate) fn unavailable(aggregate: &str, cause: &str) -> CodedError {
    angzarr_embedded::spec_coded(
        AngzarrReason::HandlerUnavailable,
        [
            (args::AGGREGATE.to_string(), aggregate.to_string()),
            (args::CAUSE.to_string(), cause.to_string()),
        ],
    )
}

#[cfg(test)]
#[path = "remote.test.rs"]
mod tests;
