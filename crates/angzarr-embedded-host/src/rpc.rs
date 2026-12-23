//! The Unix-socket channel a remote component's gRPC stubs run on, the
//! tasks it keeps handed to the host's spawner (`OnSpawn`). The stubs
//! themselves (`CommandHandlerService`, `ComponentService`,
//! `PolicyService`, `ProjectorService`, `UpcasterService`) are
//! angzarr-proto's, generated from the spec's service protos (its `grpc`
//! feature): `angzarr_proto::v1::<service>_client` and `_server`.

#[cfg(unix)]
use std::path::PathBuf;
use std::sync::Arc;

use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::Spawn;

#[cfg(unix)]
use hyper_util::rt::TokioIo;
#[cfg(unix)]
use tokio::net::UnixStream;
#[cfg(unix)]
use tonic::transport::{Channel, Endpoint, Uri};

/// The host's spawner as hyper's executor ([`hyper::rt::Executor`]), what
/// a tonic channel is given (`Endpoint::executor`): the tasks the channel
/// keeps (tonic's connection and request buffer, hyper's HTTP/2 connection
/// and one per call) are handed to the host, never spawned on the runtime
/// the channel is made on.
#[derive(Clone)]
pub(crate) struct OnSpawn(pub(crate) Arc<dyn Spawn>);

impl hyper::rt::Executor<BoxFuture<'static, ()>> for OnSpawn {
    fn execute(&self, task: BoxFuture<'static, ()>) {
        self.0.spawn(task);
    }
}

/// A channel to the server listening on the Unix socket at `socket`, its
/// tasks handed to `spawn`, the host's spawner. The endpoint's URI is a
/// placeholder tonic requires; every connection is the socket.
#[cfg(unix)]
pub(crate) async fn connect_unix(
    socket: PathBuf,
    spawn: Arc<dyn Spawn>,
) -> Result<Channel, tonic::transport::Error> {
    Endpoint::from_static("http://[::]:0")
        .executor(OnSpawn(spawn))
        .connect_with_connector(tower::service_fn(move |_: Uri| {
            let socket = socket.clone();
            async move { Ok::<_, std::io::Error>(TokioIo::new(UnixStream::connect(socket).await?)) }
        }))
        .await
}

#[cfg(all(test, unix))]
#[path = "rpc.test.rs"]
mod tests;
