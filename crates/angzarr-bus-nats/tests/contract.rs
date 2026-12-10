//! angzarr-bus's conformance suites over a real nats-server: the bus suite
//! (the generic bus, its live feed JetStream) and the transport suite, each
//! exact and broker-like, as `bus_contract!` and `transport_contract!`
//! stamp them. Each check runs on its own server ([`NatsServer`]) and on
//! angzarr-bus's reference run: events are committed to its in-memory store
//! and published through the adapter's publish side, as a coordinator
//! publishes after its commit.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use angzarr_bus::coded_diagnostic::{Arg, Diagnostic};
use angzarr_bus::contract::reference::{Live, ReferenceRun, Store};
use angzarr_bus::contract::Wake;
use angzarr_bus::{Patience, Publish};
use angzarr_bus_nats::{NatsError, NatsTransport, Settings};
use angzarr_ports::{BoxFuture, StoreError};
use angzarr_proto::v1::{Cover, EventPage};

#[path = "contract/server.rs"]
mod server;

use server::NatsServer;

/// How long a check may take before it is a hang: real time, as the server
/// runs on it.
const DEADLINE: Duration = Duration::from_secs(20);

/// JetStream as the reference run's live feed: a nats-server of the check's
/// own, and the adapter over a client whose connection runs on a runtime
/// apart from the check's, so the run is built outside any runtime.
struct NatsLive {
    transport: NatsTransport,
    runtime: Option<tokio::runtime::Runtime>,
    _server: NatsServer,
}

impl NatsLive {
    fn start() -> NatsLive {
        let server = NatsServer::start();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("a runtime");
        let url = server.url().to_string();
        let transport = std::thread::scope(|scope| {
            let connected = scope.spawn(|| {
                runtime.block_on(async {
                    let client = async_nats::connect(url).await.expect("connected");
                    let transport = NatsTransport::new(client, Settings::default());
                    transport.ensure_stream().await.expect("the stream");
                    transport
                })
            });
            connected.join().expect("connected")
        });
        NatsLive {
            transport,
            runtime: Some(runtime),
            _server: server,
        }
    }
}

impl Drop for NatsLive {
    fn drop(&mut self) {
        // Dropped inside a check's runtime, where a runtime may not block.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl Live for NatsLive {
    type TransportError = NatsError;
    type Transport<'h> = NatsTransport;
    type Error = Failure;

    fn transport<'h>(&'h self, _: &'h Store, _: Wake) -> NatsTransport {
        self.transport.clone()
    }

    fn committed<'a>(&'a self, stream: &'a Cover, pages: &'a [EventPage]) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.transport.publish(stream, pages).await.unwrap();
        })
    }

    /// Milliseconds, not the default's seconds: the checks run on real
    /// time, and a check that waits out the hub's own retries would wait
    /// that long.
    fn patience(&self) -> Patience {
        Patience {
            initial: Duration::from_millis(1),
            multiplier: 2.0,
            max: Duration::from_millis(10),
            share: 0.5,
        }
    }

    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        Box::pin(tokio::time::sleep(DEADLINE))
    }
}

/// Why a serve over JetStream stopped: the store's failure or the
/// adapter's, each as it is.
#[derive(Debug)]
enum Failure {
    Store(StoreError),
    Nats(NatsError),
}

impl From<StoreError> for Failure {
    fn from(error: StoreError) -> Failure {
        Failure::Store(error)
    }
}

impl From<NatsError> for Failure {
    fn from(error: NatsError) -> Failure {
        Failure::Nats(error)
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        angzarr_bus::coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Failure {
    fn code(&self) -> &str {
        match self {
            Failure::Store(error) => Diagnostic::code(error),
            Failure::Nats(error) => error.code(),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            Failure::Store(error) => Diagnostic::args(error),
            Failure::Nats(error) => error.args(),
        }
    }
}

/// A reference run over a fresh nats-server.
fn run() -> ReferenceRun<NatsLive> {
    ReferenceRun::new(NatsLive::start())
}

mod bus {
    use super::run;
    angzarr_bus::bus_contract!(#[tokio::test], run());
    #[cfg(feature = "purge")]
    angzarr_bus::bus_contract!(purge, #[tokio::test], run());
}

mod transport {
    use super::run;
    angzarr_bus::transport_contract!(#[tokio::test], run());
    #[cfg(feature = "purge")]
    angzarr_bus::transport_contract!(purge, #[tokio::test], run());
}
