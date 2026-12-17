//! angzarr-bus's transport suite over [`SubscribeTransport`]: the writer is
//! angzarr-coordinator-grpc's own edge (`ListStreams`, `GetEvents` and
//! `Subscribe`), served on loopback TCP over an in-memory store whose
//! commits push its followers, so every transport faces the same checks,
//! the credit rule among them.

use std::collections::BTreeMap;
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::contract::transport::TransportHarness;
use angzarr_bus::contract::{Brokerish, Carry};
use angzarr_coordinator::{Coordinator, NoCommands, Reach, Trusted};
use angzarr_coordinator_grpc::{BoundEndpoint, Edge, Listener, Running, ServedReads, Server};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{BoxFuture, EventRead, EventStore, Purge, Spawn, StreamRef, Write};
use angzarr_proto::v1::event_meta::Causation;
use angzarr_proto::v1::{
    command_cause, event_page, meta_event, ClientCause, CommandCause, Cover, EditionCreated,
    EventMeta, EventPage, MetaEvent, Sequence,
};
use angzarr_proto::Any;
use angzarr_reads::Reads;
use angzarr_store_remote::{RemoteStore, SubscribeTransport};
use tokio::runtime::Handle;
use tonic::transport::Endpoint;

/// The aggregate the checks append to.
const AGGREGATE: &str = "first";

/// Longer than any check should take: the checks run on real time, over a
/// real connection.
const DEADLINE: Duration = Duration::from_secs(20);

/// The writer, served, and a client of it.
struct Served {
    store: Arc<MemoryStore>,
    remote: RemoteStore,
    /// How many events were appended: each its own command id.
    commands: AtomicU64,
    _running: Running,
}

/// The host's spawner, as this test (the host) gives it to the edge and
/// its server: each task on the tokio runtime the test runs on.
struct OnTestRuntime(Handle);

impl Spawn for OnTestRuntime {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        drop(self.0.spawn(task));
    }
}

impl Served {
    /// The edge over a fresh store, on a free loopback port.
    async fn start() -> Served {
        let store = Arc::new(MemoryStore::new());
        let served: BTreeMap<String, Reach> = [(AGGREGATE.to_string(), Reach::Loopback)].into();
        let reads = ServedReads::new(Reads::new(Arc::clone(&store)), served);
        let spawn: Arc<dyn Spawn> = Arc::new(OnTestRuntime(Handle::current()));
        let edge = Edge::new(
            Arc::new(Coordinator::new(NoCommands, reads, Trusted)),
            spawn.clone(),
            Arc::new(crate::on_tokio::OnTokio::new()),
        );
        let running = Server::builder(spawn, std::sync::Arc::new(crate::on_tokio::OnTokio::new()))
            .add_edge(edge.clone())
            .add_event_stream(edge)
            .listen(Listener::tcp(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))))
            .bind()
            .await
            .expect("binds");
        let addr = match running.bound().endpoints() {
            [BoundEndpoint::Tcp { addr, .. }] => *addr,
            other => panic!("one TCP endpoint, not {other:?}"),
        };
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .expect("an endpoint")
            .connect()
            .await
            .expect("connected");
        Served {
            store,
            remote: RemoteStore::new(channel),
            commands: AtomicU64::new(0),
            _running: running,
        }
    }

    async fn pages(&self, stream: &Cover) -> Vec<EventPage> {
        let sref = StreamRef::try_from(stream).unwrap();
        EventRead::read(&*self.store, sref, 0, None)
            .await
            .unwrap()
            .pages
    }

    async fn head(&self, stream: &Cover) -> u64 {
        let sref = StreamRef::try_from(stream).unwrap();
        EventRead::read(&*self.store, sref, 0, None)
            .await
            .unwrap()
            .next_sequence
    }

    /// `page` committed at `stream`'s head: the store pushes its followers.
    async fn commit(&self, stream: &Cover, page: EventPage) {
        let sref = StreamRef::try_from(stream).unwrap();
        let pages = [page];
        let head = pages[0].plain_sequence();
        let write = Write::append(sref.aggregate, sref, head, &pages);
        self.store.write(write).await.unwrap();
    }
}

/// An event at `sequence`, caused by the client command `n`.
fn event(sequence: u64, n: u64) -> EventPage {
    let id = angzarr_proto::v1::Uuid::from_bytes(u128::from(n).to_be_bytes());
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(Any {
            type_url: "type.invalid/contract.v1.Happened".to_string(),
            value: Default::default(),
        })),
        meta: Some(EventMeta {
            causation: Some(Causation::Command(CommandCause {
                command_id: Some(id),
                provenance: Some(command_cause::Provenance::Client(ClientCause {})),
            })),
            ..EventMeta::default()
        }),
    }
}

/// Whether `page` is an edition's fork.
fn is_fork(page: &EventPage) -> bool {
    matches!(
        &page.body,
        Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(_))
        }))
    )
}

impl TransportHarness for Served {
    type Transport<'h> = Brokerish<SubscribeTransport>;

    fn aggregate(&self) -> String {
        AGGREGATE.to_string()
    }

    fn transport(&self, carry: Carry) -> Self::Transport<'_> {
        Brokerish::new(
            SubscribeTransport::new(&self.remote, Arc::new(crate::on_tokio::OnTokio::new())),
            carry,
        )
    }

    async fn append(&self, stream: &Cover) {
        let unforked = stream.edition.is_some() && !self.pages(stream).await.iter().any(is_fork);
        if unforked {
            let created = EventPage {
                sequence: Some(Sequence::at(self.head(stream).await)),
                body: Some(event_page::Body::MetaEvent(MetaEvent {
                    kind: Some(meta_event::Kind::Created(EditionCreated { parent: None })),
                })),
                ..EventPage::default()
            };
            self.commit(stream, created).await;
        }
        let n = self.commands.fetch_add(1, Ordering::SeqCst) + 1;
        let head = self.head(stream).await;
        self.commit(stream, event(head, n)).await;
    }

    /// `stream` purged up to its head: its tombstone follows.
    async fn purge(&self, stream: &Cover) {
        let head = self.head(stream).await;
        let sref = StreamRef::try_from(stream).unwrap();
        Purge::purge(&*self.store, sref, head).await.unwrap();
    }

    async fn stored(&self, stream: &Cover, sequence: u64) -> Option<EventPage> {
        (self.pages(stream).await.into_iter()).find(|page| page.plain_sequence() == sequence)
    }

    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        Box::pin(tokio::time::sleep(DEADLINE))
    }
}

/// A writer served for one check.
async fn served() -> Served {
    Served::start().await
}

mod transport {
    use super::served;
    angzarr_bus::transport_contract!(#[tokio::test(flavor = "multi_thread")], served().await);
    angzarr_bus::transport_contract!(
        purge,
        #[tokio::test(flavor = "multi_thread")],
        served().await
    );
}
