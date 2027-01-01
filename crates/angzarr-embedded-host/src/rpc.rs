//! The channels a remote component's gRPC stubs run on, each over one connection, to a
//! child's Unix socket or to a process that something else runs, the
//! tasks they keep handed to the host's spawner (`OnSpawn`). The stubs
//! themselves (`CommandHandlerService`, `ComponentService`,
//! `PolicyService`, `ProjectorService`, `UpcasterService`) are
//! angzarr-proto's, generated from the spec's service protos (its `grpc`
//! feature): `angzarr_proto::v1::<service>_client` and `_server`.

use std::convert::Infallible;
use std::io;
#[cfg(unix)]
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::Spawn;

use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::sync::oneshot;
use tonic::transport::{Channel, Endpoint, Uri};

use crate::attach::{At, Place};
#[cfg(not(unix))]
use crate::without_unix::dial_unix;

/// The host's spawner as hyper's executor ([`hyper::rt::Executor`]), what
/// a tonic channel is given (`Endpoint::executor`): the tasks the channel
/// keeps (tonic's connection and request buffer, hyper's HTTP/2 connection
/// and one per call) are handed to the host, never spawned on the runtime
/// the channel is made on.
#[derive(Clone)]
struct OnSpawn(Arc<dyn Spawn>);

impl hyper::rt::Executor<BoxFuture<'static, ()>> for OnSpawn {
    fn execute(&self, task: BoxFuture<'static, ()>) {
        self.0.spawn(task);
    }
}

/// Ends, with nothing sent, once the connection it was handed out with takes no more calls:
/// it was closed, or its server lets only what is open on it finish.
pub(crate) type Ended = oneshot::Receiver<Infallible>;

/// A channel of one connection, and that connection's end ([`connect_once`]).
pub(crate) type Made = (Channel, Ended);

/// A channel over one connection to the process at `place`, dialled here and
/// never again, and that connection's end: once it has ended, every call on the
/// channel fails as one that did not arrive. The end is heard of as the connection is
/// closed, or as a call finds that it needs another, whichever is first: what is still
/// open on it, as a health watch is for good, may keep it from closing. Its tasks are
/// handed to `spawn`, the host's spawner. Refused with the system's text, or the
/// transport's.
pub(crate) async fn connect_once(place: &Place, spawn: Arc<dyn Spawn>) -> Result<Made, String> {
    let (endpoint, io) = match &place.0 {
        At::Socket(path) => (
            Endpoint::from_static("http://[::]:0"),
            dial_unix(path).await.map(boxed),
        ),
        At::Address(endpoint) => (
            Endpoint::clone(endpoint),
            dial_tcp(endpoint.uri()).await.map(boxed),
        ),
    };
    let (alive, ended) = oneshot::channel();
    let io = io.map_err(|error| error.to_string())?;
    let alive = Alive(Arc::new(Mutex::new(Some(alive))));
    let mut connection = Some(TokioIo::new(Connection {
        io,
        alive: alive.clone(),
    }));
    let only = tower::service_fn(move |_: Uri| {
        let connection = connection.take();
        if connection.is_none() {
            alive.ends();
        }
        async move { connection.ok_or(io::Error::from(io::ErrorKind::NotConnected)) }
    });
    let endpoint = endpoint.executor(OnSpawn(spawn));
    let channel = endpoint.connect_with_connector(only).await;
    Ok((channel.map_err(|error| innermost(&error))?, ended))
}

/// The text of the error that `error` began with: tonic's own names none.
fn innermost(error: &dyn std::error::Error) -> String {
    let mut error = error;
    while let Some(source) = error.source() {
        error = source;
    }
    error.to_string()
}

#[cfg(unix)]
async fn dial_unix(path: &Path) -> io::Result<UnixStream> {
    UnixStream::connect(path).await
}

/// A connection to the address of `uri`, its port the scheme's when it names
/// none.
async fn dial_tcp(uri: &Uri) -> io::Result<TcpStream> {
    let usual = match uri.scheme_str() {
        Some("https") => 443,
        _ => 80,
    };
    // An IPv6 address stands in brackets in a URI, and in none for the system.
    let host = uri.host().unwrap_or_default();
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let stream = TcpStream::connect((host, uri.port_u16().unwrap_or(usual))).await?;
    stream.set_nodelay(true)?;
    Ok(stream)
}

/// A connection's bytes, whatever carries them.
trait Io: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

fn boxed(io: impl Io + 'static) -> Box<dyn Io> {
    Box::new(io)
}

/// Holds [`Ended`] back until the first to see the end says so.
#[derive(Clone)]
struct Alive(Arc<Mutex<Option<oneshot::Sender<Infallible>>>>);

impl Alive {
    fn ends(&self) {
        let mut alive = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        drop(alive.take());
    }
}

/// A connection whose closing is heard of ([`Ended`]): whoever drives it drops it
/// then.
struct Connection {
    io: Box<dyn Io>,
    alive: Alive,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.alive.ends();
    }
}

impl AsyncRead for Connection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Connection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
}

#[cfg(all(test, unix))]
#[path = "rpc.test.rs"]
mod tests;
