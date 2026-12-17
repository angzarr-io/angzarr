//! What the listener tests share: a probe service that answers the arrival
//! its listener declared (and a call that never returns), clients over TCP
//! and over a Unix socket, and raw HTTP/2 frames for the tests that must
//! speak below a client.

#![allow(dead_code)]

pub mod frames;

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use angzarr_coordinator_grpc::arrival_of;
use angzarr_ports::{BoxFuture, Spawn};
use hyper_util::rt::TokioIo;
use tonic::codegen::http::{self, Uri};
use tonic::codegen::{Body, Service, StdError};
use tonic::server::NamedService;
use tonic::transport::{Channel, Endpoint};
use tonic::Status;
use tonic_prost::ProstCodec;

#[derive(Clone, PartialEq, prost::Message)]
pub struct Reply {
    #[prost(string, tag = "1")]
    pub arrival: String,
}

/// `probe.Probe/Arrival`: answers the arrival the request came in under.
#[derive(Clone)]
pub struct Probe;

impl NamedService for Probe {
    const NAME: &'static str = "probe.Probe";
}

type Boxed<T> = Pin<Box<dyn Future<Output = T> + Send>>;

impl<B> Service<http::Request<B>> for Probe
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = Boxed<Result<Self::Response, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        match request.uri().path() {
            "/probe.Probe/Arrival" => {
                struct Arrival;
                impl tonic::server::UnaryService<()> for Arrival {
                    type Response = Reply;
                    type Future = Boxed<Result<tonic::Response<Reply>, Status>>;
                    fn call(&mut self, request: tonic::Request<()>) -> Self::Future {
                        let arrival = arrival_of(&request).as_str().to_string();
                        Box::pin(async move { Ok(tonic::Response::new(Reply { arrival })) })
                    }
                }
                Box::pin(async move {
                    let mut grpc = tonic::server::Grpc::new(ProstCodec::<Reply, ()>::default());
                    Ok(grpc.unary(Arrival, request).await)
                })
            }
            // A handler that never answers: what a request timeout cuts.
            "/probe.Probe/Hang" => Box::pin(std::future::pending()),
            _ => Box::pin(async { Ok(Status::unimplemented("").into_http()) }),
        }
    }
}

/// A client over TCP to `addr`.
pub async fn tcp(addr: SocketAddr) -> Channel {
    Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .expect("connects over tcp")
}

/// Connects to a Unix socket, whatever URI it is given.
#[derive(Clone)]
struct Uds(PathBuf);

impl Service<Uri> for Uds {
    type Response = TokioIo<tokio::net::UnixStream>;
    type Error = io::Error;
    type Future = Boxed<io::Result<Self::Response>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: Uri) -> Self::Future {
        let path = self.0.clone();
        Box::pin(async move { Ok(TokioIo::new(tokio::net::UnixStream::connect(path).await?)) })
    }
}

/// A client over the Unix socket at `path`.
pub async fn uds(path: &Path) -> Channel {
    Endpoint::from_static("http://uds.invalid")
        .connect_with_connector(Uds(path.to_path_buf()))
        .await
        .expect("connects over the socket")
}

/// The arrival the server declared for this connection's requests.
pub async fn arrival(channel: Channel) -> String {
    try_arrival(channel).await.expect("the probe answers")
}

/// The same call, the failure returned.
pub async fn try_arrival(channel: Channel) -> Result<String, Status> {
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready()
        .await
        .map_err(|e| Status::unavailable(e.to_string()))?;
    let reply = grpc
        .unary(
            tonic::Request::new(()),
            http::uri::PathAndQuery::from_static("/probe.Probe/Arrival"),
            ProstCodec::<(), Reply>::default(),
        )
        .await?;
    Ok(reply.into_inner().arrival)
}

/// `probe.Probe/Hang` on `channel`: its handler never answers, so this ends
/// only with the status that cut it.
pub async fn try_hang(channel: Channel) -> Result<String, Status> {
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready()
        .await
        .map_err(|e| Status::unavailable(e.to_string()))?;
    let reply = grpc
        .unary(
            tonic::Request::new(()),
            http::uri::PathAndQuery::from_static("/probe.Probe/Hang"),
            ProstCodec::<(), Reply>::default(),
        )
        .await?;
    Ok(reply.into_inner().arrival)
}

/// `name` in `dir`, which is first made private (a `TestDir` is made with
/// the umask's mode, and the policy refuses a socket in a directory that is
/// not 0700).
pub fn socket_in(dir: &test_dir::TestDir, name: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))
        .expect("the test directory is ours");
    dir.path().join(name)
}

/// The host's spawner as a test hands it in: each task counted, then run
/// on the runtime the test runs on.
#[derive(Default)]
pub struct Counting(AtomicUsize);

impl Counting {
    /// How many tasks were handed to it.
    pub fn handed(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl Spawn for Counting {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.0.fetch_add(1, Ordering::SeqCst);
        drop(tokio::spawn(task));
    }
}

/// The host's spawner on the test's runtime, uncounted.
pub fn spawner() -> Arc<dyn Spawn> {
    Arc::new(Counting::default())
}

/// The host's time on the test's runtime: tokio's timer
/// ([`OnTokio`](crate::on_tokio::OnTokio)).
pub fn time() -> Arc<dyn angzarr_ports::Time> {
    Arc::new(crate::on_tokio::OnTokio::new())
}
