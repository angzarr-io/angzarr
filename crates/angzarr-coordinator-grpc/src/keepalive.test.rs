use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
use tokio::time::timeout;
use tonic::codegen::http::Uri;
use tonic::codegen::Service;
use tonic::transport::{Channel, Endpoint, Server};
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;
use tonic_health::server::HealthReporter;
use tonic_health::ServingStatus;

use super::Keepalive;

const HOUR: Duration = Duration::from_secs(3600);

/// The network between the two: once gone, what is written to it is lost, and
/// nothing comes, and nobody is told.
#[derive(Clone, Default)]
struct Network {
    gone: Arc<AtomicBool>,
    /// How many writes were given to it.
    written: Arc<AtomicUsize>,
}

struct Wire {
    network: Network,
    end: DuplexStream,
}

impl AsyncRead for Wire {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.network.gone.load(Ordering::SeqCst) {
            return Poll::Pending;
        }
        Pin::new(&mut self.end).poll_read(cx, buf)
    }
}

impl AsyncWrite for Wire {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.network.written.fetch_add(1, Ordering::SeqCst);
        if self.network.gone.load(Ordering::SeqCst) {
            return Poll::Ready(Ok(bytes.len()));
        }
        Pin::new(&mut self.end).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.end).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.end).poll_shutdown(cx)
    }
}

/// A connection to be made once.
struct Once(Option<Wire>);

impl Service<Uri> for Once {
    type Response = TokioIo<Wire>;
    type Error = std::io::Error;
    type Future = std::future::Ready<Result<TokioIo<Wire>, std::io::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), std::io::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: Uri) -> Self::Future {
        let wire = self.0.take().map(TokioIo::new);
        std::future::ready(wire.ok_or_else(|| std::io::Error::other("it is gone")))
    }
}

/// A component of another machine, the network to it, and a coordinator's
/// connection.
async fn component() -> (HealthReporter, Network, HealthClient<Channel>) {
    let (reporter, health) = tonic_health::server::health_reporter();
    let (here, there) = tokio::io::duplex(1 << 16);
    let arrives = tokio_stream::iter([Ok::<_, std::io::Error>(there)]);
    let served = Server::builder().add_service(health);
    tokio::spawn(served.serve_with_incoming(tokio_stream::StreamExt::chain(
        arrives,
        tokio_stream::pending(),
    )));
    let network = Network::default();
    let connector = Once(Some(Wire {
        network: network.clone(),
        end: here,
    }));
    let endpoint = Keepalive::default().on(Endpoint::from_static("http://component"));
    let channel = endpoint.connect_with_connector(connector).await;
    (reporter, network, HealthClient::new(channel.unwrap()))
}

fn whole() -> HealthCheckRequest {
    HealthCheckRequest::default()
}

/// Why: a machine that vanished closes nothing, so nothing but the pings ever
/// ends the call that was open to it, and the stream that waits for its answer
/// would stand still for good. It is noticed about a minute after the last sign
/// of it, and not sooner than it was given to answer.
#[tokio::test(start_paused = true)]
async fn a_call_to_a_machine_that_vanished_ends_after_a_minute() {
    let (_reporter, network, mut component) = component().await;
    let mut open = component.watch(whole()).await.unwrap().into_inner();
    open.message().await.unwrap().expect("its first word");
    network.gone.store(true, Ordering::SeqCst);

    let since = tokio::time::Instant::now();
    let ended = timeout(HOUR, open.message()).await.expect("it ends");

    let status = ended.expect_err("broken off");
    assert!(std::error::Error::source(&status).is_some(), "nobody's own");
    let after = since.elapsed().as_secs();
    assert!((45..=61).contains(&after), "after {after} s");
}

/// Why: business code may take as long as it needs. A component that is only slow
/// still answers the pings, so its call is not ended, however long it lasts.
#[tokio::test(start_paused = true)]
async fn a_call_to_a_component_that_is_only_slow_goes_on() {
    let (reporter, _network, mut component) = component().await;
    let mut open = component.watch(whole()).await.unwrap().into_inner();
    open.message().await.unwrap().expect("its first word");
    timeout(HOUR, open.message()).await.expect_err("it waits");

    reporter
        .set_service_status("", ServingStatus::NotServing)
        .await;
    open.message().await.unwrap().expect("its answer");
}

/// Why: a connection that nobody uses is not kept alive for its own sake: pings
/// with no call open are what servers end a connection for.
#[tokio::test(start_paused = true)]
async fn nothing_is_sent_while_no_call_is_open() {
    let (_reporter, network, mut component) = component().await;
    component.check(whole()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let written = network.written.load(Ordering::SeqCst);
    tokio::time::sleep(HOUR).await;
    assert_eq!(network.written.load(Ordering::SeqCst), written);
}

/// Why: a server that is asked more often than it permits ends the connection, and
/// every call on it. What it is to permit follows from the one setting, so that no
/// platform can set the two against each other.
#[test]
fn what_the_other_end_permits_is_always_below_what_is_asked() {
    assert_eq!(Keepalive::default().permitted(), Duration::from_secs(30));
    for time in [Duration::ZERO, Duration::from_secs(7), HOUR] {
        let set = Keepalive::after(time, Duration::ZERO);
        assert!(set.permitted() < set.time);
        assert!(!set.timeout.is_zero());
    }
}
