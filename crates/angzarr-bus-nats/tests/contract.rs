//! angzarr-bus's transport conformance suite over a real nats-server: each
//! check on its own server ([`NatsServer`]), the events committed to
//! angzarr-ports' in-memory store and published through the adapter's
//! publish side, as a coordinator publishes after its commit. Exact and
//! broker-like, as `transport_contract!` stamps them.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use angzarr_bus::contract::transport::TransportHarness;
use angzarr_bus::contract::{Brokerish, Carry};
use angzarr_bus::{Publish, Pumped};
use angzarr_bus_nats::{NatsTransport, Settings};
use angzarr_ports::memory::MemoryStore;
#[cfg(feature = "purge")]
use angzarr_ports::Purge;
use angzarr_ports::{is_fork, EventStore, StreamRef, Write};
use angzarr_proto::v1::{event_page, meta_event, Cover, EditionCreated, EventPage, MetaEvent};
use prost_types::Any;

#[path = "contract/server.rs"]
mod server;

use server::NatsServer;

/// How long a check may take before it is a hang: real time, as the server
/// runs on it.
const DEADLINE: Duration = Duration::from_secs(20);

/// One check's world: a nats-server, the client's own runtime, the store.
struct Nats {
    store: MemoryStore,
    transport: NatsTransport,
    /// Where the client's connection runs, apart from each check's runtime,
    /// so the harness is built outside any.
    runtime: Option<tokio::runtime::Runtime>,
    _server: NatsServer,
}

impl Nats {
    fn start() -> Nats {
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
        Nats {
            store: MemoryStore::new(),
            transport,
            runtime: Some(runtime),
            _server: server,
        }
    }

    async fn pages(&self, stream: &Cover) -> Vec<EventPage> {
        let sref = StreamRef::try_from(stream).unwrap();
        self.store.read(sref, 0, None).await.unwrap().pages
    }

    async fn head(&self, stream: &Cover) -> u64 {
        let sref = StreamRef::try_from(stream).unwrap();
        self.store.read(sref, 0, None).await.unwrap().next_sequence
    }

    /// Commit `page` at `stream`'s head, then publish it.
    async fn commit(&self, stream: &Cover, page: EventPage) {
        let sref = StreamRef::try_from(stream).unwrap();
        let pages = [page];
        let head = pages[0].sequence;
        self.store
            .write(Write::append(sref, head, &pages))
            .await
            .unwrap();
        self.transport.publish(stream, &pages).await.unwrap();
    }
}

impl Drop for Nats {
    fn drop(&mut self) {
        // Dropped inside a check's runtime, where a runtime may not block.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl TransportHarness for Nats {
    type Transport<'h> = Brokerish<Pumped<NatsTransport>>;

    fn domain(&self) -> String {
        "first".to_string()
    }

    fn transport(&self, carry: Carry) -> Self::Transport<'_> {
        Brokerish::new(Pumped::new(self.transport.clone()), carry)
    }

    async fn append(&self, stream: &Cover) {
        let unforked = stream.edition.is_some() && !self.pages(stream).await.iter().any(is_fork);
        if unforked {
            let created = EventPage {
                sequence: self.head(stream).await,
                body: Some(event_page::Body::MetaEvent(MetaEvent {
                    kind: Some(meta_event::Kind::Created(EditionCreated {})),
                })),
                ..EventPage::default()
            };
            self.commit(stream, created).await;
        }
        let event = EventPage {
            sequence: self.head(stream).await,
            body: Some(event_page::Body::Event(Any {
                type_url: "type.googleapis.com/angzarr.bus.nats.test.Happened".to_string(),
                value: Vec::new(),
            })),
            ..EventPage::default()
        };
        self.commit(stream, event).await;
    }

    #[cfg(feature = "purge")]
    async fn purge(&self, stream: &Cover) {
        let head = self.head(stream).await;
        let sref = StreamRef::try_from(stream).unwrap();
        self.store.purge(sref, head).await.unwrap();
        let tombstone: Vec<EventPage> = (self.pages(stream).await.into_iter())
            .filter(|page| page.sequence >= head)
            .collect();
        self.transport.publish(stream, &tombstone).await.unwrap();
    }

    async fn stored(&self, stream: &Cover, sequence: u64) -> Option<EventPage> {
        (self.pages(stream).await.into_iter()).find(|page| page.sequence == sequence)
    }

    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        Box::pin(tokio::time::sleep(DEADLINE))
    }
}

mod transport {
    use super::Nats;
    angzarr_bus::transport_contract!(#[tokio::test], Nats::start());
    #[cfg(feature = "purge")]
    angzarr_bus::transport_contract!(purge, #[tokio::test], Nats::start());
}
