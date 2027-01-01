//! One component served from a program of its own: what the `main` of a business
//! process calls, so that the coordinator beside it, or one that launches it, asks
//! what it is and gives it work (docs/intent/platform/platform-design.md,
//! "Business logic, wherever it is").
//!
//! ```no_run
//! use angzarr_component_serve::{Component, ServeError, terminated};
//! # mod adapters { pub fn Order(_: super::DefaultOrder) -> fn(&mut angzarr_embedded::Registry) -> Result<(), angzarr_embedded::Misconfigured> { |_| Ok(()) } }
//! # struct DefaultOrder;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), ServeError> {
//!     let at = std::env::var_os("ANGZARR_SOCKET");
//!     let order = Component::registered(adapters::Order(DefaultOrder))?;
//!     order.serve(at, terminated()?).await
//! }
//! ```
//!
//! `adapters::Order` is the generated adapter of the component, over what its author
//! wrote. Of a crate with one component, its `Components` serve as well. A component's
//! upcaster, which brings what is stored in an old form to its present one, is a program
//! of its own beside it, served in the same way by a `main` that begins with
//! [`Component::upcaster`]. An ingester's program is its author's own, and calls its
//! coordinator ([`coordinator`]); it serves what it is beside that
//! ([`Component::ingester`]). Served are `ComponentService`, which answers
//! `Describe` with the generated descriptor unchanged (C-0565), the service of its
//! kind, and gRPC health. The program knows no store, no bus and no other
//! component, and keeps nothing between two calls.
//!
//! The library reads no environment, hears no signal and starts no runtime by
//! itself: `main` hands in where to serve and when to stop. Its tasks and its time
//! are those of the tokio runtime that it is awaited on.
//!
//! A call may take long, and may block its thread: the program answers its coordinator's
//! health checks meanwhile, and one that does not is taken to hang, given no work and,
//! in Kubernetes, restarted. For that it needs tokio's runtime of several threads, as
//! `#[tokio::main]` is; one of a single thread (`flavor = "current_thread"`) answers
//! nothing while a call blocks.
//!
//! It ends when it is told to, and with the host that launched it, should that be
//! killed: whoever is launched belongs to that host ([`Component::serve`]). In a pod, or
//! started by hand, it stays, though its input may be empty from the start.

use std::ffi::OsString;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator_grpc::{Listener, Server};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::{Deadline, cpb};
use angzarr_embedded::v1::{ComponentDescriptor, ComponentKind};
use angzarr_embedded::{BoxFuture, Logic, Register, Registry, TimeLimit, Upcaster, kind_of, log};
use angzarr_embedded_host::{MayBlock, Signals, TokioSpawn, TokioTime};
use angzarr_proto_component::v1::command_handler_service_server::CommandHandlerServiceServer;
use angzarr_proto_component::v1::component_service_server::ComponentServiceServer;
use angzarr_proto_component::v1::policy_service_server::PolicyServiceServer;
use angzarr_proto_component::v1::projector_service_server::ProjectorServiceServer;
use angzarr_proto_component::v1::reactor_service_server::ReactorServiceServer;
use angzarr_proto_component::v1::upcaster_service_server::UpcasterServiceServer;
use angzarr_proto_component::v1::{
    command_handler_service_grpc, component_service_grpc, policy_service_grpc,
    projector_service_grpc, reactor_service_grpc, upcaster_service_grpc,
};
use coded_diagnostic::Diagnostic;

mod error;
mod ingester;
mod launched;
mod upcaster;

pub use error::ServeError;
pub use ingester::coordinator;

/// How long the calls under way have to end once the program is told to stop,
/// until it says otherwise: within the 30 seconds that Kubernetes gives.
const STOP_WITHIN: Duration = Duration::from_secs(20);

/// What a program does: a component's own work, or the upcasting for one.
enum Does {
    Logic(Logic),
    Upcasts(Arc<Upcaster>),
    /// Nothing that its coordinator asks for: an ingester's.
    HandsIn,
}

/// The one component of a program, or its upcaster, to be served.
pub struct Component {
    descriptor: ComponentDescriptor,
    does: Does,
    stop_within: TimeLimit,
}

impl Component {
    /// The one component that `component` is: its generated adapter over what its
    /// author wrote, or the `Components` of a crate that has one. An ingester, which has
    /// no adapter, is [`Component::ingester`]'s.
    ///
    /// # Errors
    ///
    /// What the registry refuses it for ([`ServeError::Refused`]); none, several, or an
    /// aggregate with an upcaster ([`ServeError::NotOneComponent`]).
    pub fn registered(component: impl Register) -> Result<Component, ServeError> {
        let mut registry = Registry::of_a_served_one();
        (component.register(&mut registry)).map_err(ServeError::Refused)?;
        let registered = registry.descriptors();
        let does = match (registered, registry.logic()) {
            ([_], Some(logic)) => Does::Logic(logic),
            ([one], None) if kind_of(one) == ComponentKind::Ingester => Does::HandsIn,
            _ => return Err(ServeError::not_one(registered)),
        };
        Ok(Component {
            descriptor: registered[0].clone(),
            does,
            stop_within: STOP_WITHIN.into(),
        })
    }

    /// How long the calls under way have to end once it is told to stop, before
    /// they are cut off: 20 seconds until given.
    pub fn stop_within(mut self, grace: impl Into<TimeLimit>) -> Component {
        self.stop_within = grace.into();
        self
    }

    /// Serves the component `at` a place until `stop` ends, then lets the calls
    /// under way end. `at` is what the program was told, in `ANGZARR_SOCKET`: the
    /// absolute path of a Unix socket, in a directory that is this user's alone,
    /// made if it is missing; or an address with a port, as `0.0.0.0:50051`, which
    /// anyone who reaches it may call. It takes no host name: a program listens on
    /// its own machine, and a name is for whoever calls it.
    ///
    /// At a socket that an angzarr host named for its child, with the pipe for its input
    /// that such a host holds open, it is served until that host is gone too, and the log
    /// says so. **Warning:** the whole process then ends, at the latest a second after the
    /// time that the calls under way have ([`Component::stop_within`]), also in the middle
    /// of work that does not end, or that `main` does after this.
    ///
    /// # Errors
    ///
    /// No such place ([`ServeError::NoPlace`]), or one that cannot be listened on
    /// ([`ServeError::Listen`]); the system's, where the host's end cannot be heard
    /// ([`ServeError::Signal`]).
    ///
    /// # Panics
    ///
    /// Outside a tokio runtime.
    pub async fn serve(
        self,
        at: Option<OsString>,
        stop: impl Future<Output = ()>,
    ) -> Result<(), ServeError> {
        let at = at.unwrap_or_default();
        let host_gone = launched::host_gone(at.as_ref()).map_err(unheard)?;
        let component = self.descriptor.name.clone();
        let listener = listener(at)?;
        let spawn = Arc::new(TokioSpawn::current());
        let time = Arc::new(TokioTime::new());
        let describes = component_service_grpc::Server(Arc::new(Describes(self.descriptor)));
        let server =
            Server::builder(spawn, time).add_service(ComponentServiceServer::new(describes));
        let server = match self.does {
            Does::HandsIn => server,
            Does::Upcasts(upcaster) => {
                let service = upcaster_service_grpc::Server(Arc::new(MayBlock(upcaster)));
                server.add_service(UpcasterServiceServer::new(service))
            }
            Does::Logic(Logic::Aggregate(service)) => {
                let service = command_handler_service_grpc::Server(Arc::new(MayBlock(service)));
                server.add_service(CommandHandlerServiceServer::new(service))
            }
            Does::Logic(Logic::Policy(service)) => {
                let service = policy_service_grpc::Server(Arc::new(MayBlock(service)));
                server.add_service(PolicyServiceServer::new(service))
            }
            Does::Logic(Logic::Projector(service)) => {
                let service = projector_service_grpc::Server(Arc::new(MayBlock(service)));
                server.add_service(ProjectorServiceServer::new(service))
            }
            Does::Logic(Logic::Reactor(service)) => {
                let service = reactor_service_grpc::Server(Arc::new(MayBlock(service)));
                server.add_service(ReactorServiceServer::new(service))
            }
        };
        let running = server.listen(listener).bind().await;
        let running = running.map_err(ServeError::Listen)?;
        tokio::select! {
            () = stop => {}
            () = host_gone => {
                let grace = self.stop_within.into();
                launched::end_after(grace, &TokioSpawn::current(), TokioTime::new());
                log::host_gone(&component);
            }
        }
        let stopped = running.shutdown_within(self.stop_within).await;
        stopped.map_err(ServeError::Listen)
    }
}

/// The listener at `place`. Its connections live as long as their coordinator
/// keeps them: one cut for its age would take the coordinator out of service until
/// it has described the component again.
fn listener(place: OsString) -> Result<Listener, ServeError> {
    let path = PathBuf::from(&place);
    let listener = match path.is_absolute() {
        true => Listener::uds(path),
        false => {
            let address = place.to_str().and_then(|place| place.parse().ok());
            let address: SocketAddr = address.ok_or_else(|| ServeError::NoPlace {
                place: place.to_string_lossy().into_owned(),
            })?;
            Listener::tcp(address)
        }
    };
    Ok(listener.max_connection_age(Duration::MAX))
}

/// `ComponentService` over a component's generated descriptor.
struct Describes(ComponentDescriptor);

impl cpb::ComponentService for Describes {
    // @spec C-0565
    fn describe<'a>(
        &'a self,
        _: &'a cpb::DescribeRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<ComponentDescriptor, CodedError>> {
        Box::pin(async { Ok(self.0.clone()) })
    }
}

/// Ends once the program is told to stop: by SIGTERM, as Kubernetes and an
/// angzarr host do, or by Ctrl-C. Calling it is what has the program hear them.
///
/// # Errors
///
/// The system's, where they cannot be heard ([`ServeError::Signal`]).
///
/// # Panics
///
/// Outside a tokio runtime.
pub fn terminated() -> Result<impl Future<Output = ()>, ServeError> {
    let mut signals = Signals::heard().map_err(unheard)?;
    Ok(async move { signals.told().await })
}

/// What tells the program to stop cannot be heard, `error` the reason.
fn unheard(error: std::io::Error) -> ServeError {
    ServeError::Signal {
        ext_err_txt: error.to_string(),
    }
}

/// This crate's en-US Fluent catalog, its name first: the text of
/// `locales/en-US/messages.ftl`, its ids under the crate's package name.
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// One value of every error of this crate's own, for the catalog's parity test.
pub fn diagnostic_samples() -> Vec<Box<dyn Diagnostic>> {
    error::samples()
}
