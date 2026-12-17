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
use std::num::NonZeroUsize;
use std::sync::Arc;

use angzarr_bus::contract::reference::{Live, ReferenceRun, Store};
use angzarr_bus::contract::{Carry, Delivery, Failing, Harness, Sink, Wake};
use angzarr_bus::{Bus, Credit, Report, Scope, Subscription};
use angzarr_bus::{Patience, Publish};
use angzarr_bus_nats::{NatsError, NatsTransport, Settings};
use angzarr_ports::{BoxFuture, StoreError};
use angzarr_proto::v1::{Cover, EventPage, Uuid};

use crate::server;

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
    /// The server's client address.
    url: String,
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
                    let client = async_nats::connect(&url).await.expect("connected");
                    let transport = NatsTransport::new(
                        client,
                        Settings::default(),
                        Arc::new(angzarr_bus::Opaque),
                    );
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
            url,
        }
    }

    /// Every message of the stream gone from the server, as a retention
    /// window passed or a broker wiped leaves it.
    async fn expire_everything(&self) {
        let client = async_nats::connect(&self.url).await.expect("connected");
        let context = async_nats::jetstream::new(client);
        let name = &self.transport.settings().stream;
        let stream = context.get_stream(name).await.expect("the stream");
        stream.purge().await.expect("purged");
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
            // The store's pages as the kernel hands them: in memory.
            let pages: Vec<angzarr_bus::Page> = (pages.iter())
                .map(|page| angzarr_bus::Page::decoded(page.clone(), &angzarr_bus::Opaque))
                .collect();
            self.transport.publish(stream, &pages).await.unwrap();
        })
    }

    /// Milliseconds, not the default's seconds: the checks run on real
    /// time, and a check that waits out the hub's own retries would wait
    /// that long.
    fn patience(&self) -> Patience {
        Patience {
            share: 0.5,
            backoff: angzarr_bus::Backoff {
                initial: Duration::from_millis(1),
                multiplier: 2.0,
                max: Duration::from_millis(10),
                jitter: 0.0,
            },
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

/// Lost when the store is: a broker that fails is no lost store.
impl angzarr_bus::Lost for Failure {
    fn is_lost(&self) -> bool {
        matches!(self, Failure::Store(error) if angzarr_bus::Lost::is_lost(error))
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

// ---------------------------------------------------------------- retention

/// What the retention test's projector was handed, its stream and
/// sequence, each a wake for the test.
#[derive(Default)]
struct Handed {
    seen: std::sync::Mutex<Vec<(Cover, u64)>>,
    woken: tokio::sync::Notify,
}

impl Sink for Handed {
    fn handle(&self, delivery: Delivery) -> BoxFuture<'_, Result<(), Failing>> {
        let Delivery::Event { stream, sequence } = delivery;
        self.seen.lock().unwrap().push((stream, sequence));
        self.woken.notify_one();
        Box::pin(std::future::ready(Ok(())))
    }
}

/// Why: a bounded stream (the defaults keep an hour, 256 MiB) drops what a
/// subscriber behind it has not taken, and a wiped or replaced broker holds
/// nothing; the subscriber still reaches every event, its stream filled
/// from the store when an event of it arrives (angzarr-project's A23;
/// decision 14.166: never at the serve's start), the broker's copy only
/// the live feed.
#[tokio::test]
async fn a_subscriber_behind_the_streams_retention_catches_up_from_the_store() {
    let run = run();
    let aggregate = run.aggregates().first;
    let stream = Cover {
        aggregate: aggregate.clone(),
        root: Some(Uuid {
            value: vec![7_u8; 16].into(),
        }),
        edition: None,
    };
    for _ in 0..3 {
        run.append(&stream).await;
    }
    run.live().expire_everything().await;
    let handed = Arc::new(Handed::default());
    let mut bus = run.bus(Wake::Poll, Carry::Exact);
    let projector = run.projector("behind", handed.clone());
    let credit = Credit::new(NonZeroUsize::MIN);
    let subscription = Subscription::projector(Scope::aggregate(&aggregate), credit, projector);
    bus.subscribe(subscription).expect("subscribed");
    let standing = bus.standing();
    let (handle, stop) = angzarr_bus::stop();
    let all = async {
        standing.wait("behind").await;
        run.append(&stream).await;
        while handed.seen.lock().unwrap().len() < 4 {
            handed.woken.notified().await;
        }
        handle.fire();
    };
    let serving = bus.serve(stop, |_: &Report<'_>| {});
    let (served, ()) = tokio::time::timeout(DEADLINE, async { tokio::join!(serving, all) })
        .await
        .expect("caught up within the deadline");
    served.expect("served");
    let seen = handed.seen.lock().unwrap().clone();
    let expected: Vec<_> = (0..4).map(|sequence| (stream.clone(), sequence)).collect();
    assert_eq!(
        seen, expected,
        "every event, the first three from the store"
    );
    assert_eq!(run.position("behind", &stream).await, 4);
}
