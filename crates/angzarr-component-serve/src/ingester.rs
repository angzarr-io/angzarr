//! An ingester's program: what it is, told to its coordinator ([`Component::ingester`]),
//! and the way to that coordinator, for its generated client ([`coordinator`]).

use std::ffi::OsString;
use std::path::Path;
use std::sync::Arc;

use angzarr_embedded::Registry;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::ingest_service_client::IngestServiceClient;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    IngestService, ingest_service_grpc,
};
use angzarr_embedded::v1::ComponentDescriptor;
use angzarr_embedded_host::TokioTime;
use tonic::transport::Endpoint;

use crate::{Component, ServeError};

impl Component {
    /// The ingester that `descriptor`, its generated one, declares, for a program that hands
    /// facts in. The program serves what it is, by which its coordinator knows what it may
    /// send, and that it is alive; what it reads and when is its own:
    ///
    /// ```no_run
    /// use angzarr_component_serve::{Component, coordinator, terminated};
    /// # use angzarr_embedded::angzarr_proto_transport_distributed::v1::IngestService;
    /// # use angzarr_embedded::{Misconfigured, v1::ComponentDescriptor};
    /// # struct Descriptors; const DESCRIPTORS: Descriptors = Descriptors;
    /// # impl Descriptors { fn descriptor(&self, _: &str) -> Result<ComponentDescriptor, Misconfigured> { todo!() } }
    /// # struct BankFeedClient; impl BankFeedClient { fn new(_: impl IngestService) -> Self { todo!() } }
    /// # type Ended = Result<(), Box<dyn std::error::Error + Send + Sync>>;
    /// # async fn run(_: BankFeedClient) -> Ended { todo!() }
    ///
    /// #[tokio::main]
    /// async fn main() -> Ended {
    ///     let at = std::env::var_os("ANGZARR_SOCKET");
    ///     let bank_feed = Component::ingester(DESCRIPTORS.descriptor("bank-feed")?)?;
    ///     let served = bank_feed.serve(at, terminated()?);
    ///     let coordinator = coordinator(std::env::var_os("ANGZARR_COORDINATOR_SOCKET"))?;
    ///     let feed = BankFeedClient::new(coordinator);
    ///     tokio::select! {
    ///         stopped = served => Ok(stopped?),
    ///         ended = run(feed) => ended, // what the author wrote
    ///     }
    /// }
    /// ```
    ///
    /// Both at once, as here: the coordinator answers the first call only once the program
    /// has told it what it is. A program that is told to stop is dropped where it stands;
    /// what it had not been answered for its source gives again.
    ///
    /// **Serve first, and wait for the source inside `run`**, asking it again, instead of
    /// ending. After a restart the coordinator sends the facts that it confirmed only once
    /// the program has said what it is. One that ends at once because its source is away
    /// keeps them waiting for as long as that lasts, and a release stands still, for the new
    /// pod is never ready.
    ///
    /// # Errors
    ///
    /// What the registry refuses it for ([`ServeError::Refused`]).
    pub fn ingester(descriptor: ComponentDescriptor) -> Result<Component, ServeError> {
        Component::registered(|registry: &mut Registry| {
            registry.described_ingester(descriptor)?;
            Ok(())
        })
    }
}

/// The coordinator beside an ingester's program, for the program's generated client. `at` is
/// what the program was told, in `ANGZARR_COORDINATOR_SOCKET`: the absolute path of the
/// coordinator's socket. It is connected to at the first call, and again at the first one
/// after the connection was lost; a call that finds no coordinator there fails, with an error
/// that names the variable and the path.
///
/// # Errors
///
/// `at` is no such path ([`ServeError::NoCoordinator`]).
///
/// # Panics
///
/// Outside a tokio runtime.
pub fn coordinator(at: Option<OsString>) -> Result<impl IngestService + Clone, ServeError> {
    let at = at.unwrap_or_default();
    let place = at.to_string_lossy();
    let endpoint = Endpoint::from_shared(format!("unix://{place}")).ok();
    let endpoint = endpoint.filter(|_| Path::new(&at).is_absolute());
    let endpoint = endpoint.ok_or_else(|| ServeError::NoCoordinator {
        place: place.to_string(),
    })?;
    let client = IngestServiceClient::new(endpoint.connect_lazy());
    let time = Arc::new(TokioTime::new());
    // In an error it stands where a component's name does, and is read by the author.
    let name = format!("ANGZARR_COORDINATOR_SOCKET={place}");
    Ok(ingest_service_grpc::Client::new(name, client, time))
}
