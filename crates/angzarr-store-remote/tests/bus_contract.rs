//! The generic bus's conformance suite, run over a REMOTE PROJECTOR: the
//! bus (`Hub`) is fed by the writer's push (`RemoteProjectorService.Follow`,
//! over loopback gRPC, within credit) through `RemoteProjectorTransport`,
//! catches up and recovers by reading the writer's store through
//! `RemoteStore`'s `EventRead` (`GetEvents`, `ListStreams`), and keeps its
//! own positions, dead letters and policy outputs in a store of its own.
//! The harness is angzarr-bus's reference run (`contract::reference`: its
//! dispatch, reads and helpers) with the store split by role; every check is
//! the in-process check, unchanged.
//! The writer is a real SQLite file whose commits are published to the hub
//! as the kernel's projector step does.
//!
//! The pull transport's suite (`transport_contract!`) is not run: a remote
//! projector's transport is the push `Transport`, which the bus suite
//! exercises through the hub.

mod support;

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::contract::reference::{
    page, record, retry, Faulted, Policy, Reference, Sleeps, CAP,
};
use angzarr_bus::contract::{Brokerish, Carry, Domains, Harness, React, Scripted, Sink, Wake};
use angzarr_bus::{Hub, Pumped, StoreRead, Transport};
use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::{
    EventStore, PositionKey, PositionStore, Processed, StoreError, StreamRef, Write,
};
use angzarr_proto::v1::{Cover, EventPage};
use angzarr_store_remote::{RemoteProjectorTransport, RemoteStore};
use angzarr_store_sqlite::SqliteStore;
use support::{serve, Served};

/// The subscriber's own store: positions, dead letters, policy outputs.
type Store = FaultyStore<SqliteStore>;

/// The reference run: the writer's file served, the subscriber's store
/// apart. `served` is last, so it drops after what reads it.
struct Run {
    /// The subscriber's own store (its file, never the writer's).
    store: Arc<Store>,
    remote: RemoteStore,
    /// The next this many reads of the bus's recovery and resolution fail.
    reads_down: AtomicU32,
    letters: AtomicUsize,
    commands: AtomicU64,
    _own: test_dir::TestDir,
    served: Served,
}

/// How long a check may wait: a check takes milliseconds, so a hang is a
/// quick failure.
const DEADLINE: Duration = Duration::from_secs(3);

impl Run {
    async fn start() -> Run {
        let served = serve("remote-bus").await;
        let own = test_dir::TestDir::new("remote-bus-subscriber");
        let store = Arc::new(FaultyStore::new(
            SqliteStore::open(&own.path().join("own.db")).await.unwrap(),
        ));
        let remote = served.remote().await;
        Run {
            store,
            remote,
            reads_down: AtomicU32::new(0),
            letters: AtomicUsize::new(0),
            commands: AtomicU64::new(0),
            _own: own,
            served,
        }
    }

    /// The subscriber's store, apart from every fault.
    fn own(&self) -> &SqliteStore {
        self.store.inner()
    }

    /// A hub over `transport`, pumped: its positions in the faulty store,
    /// its recovery and resolution reading the memory store beneath, a
    /// reader apart from the position store.
    fn hub<T: Transport>(&self, transport: T, carry: Carry) -> ReferenceBus<'_, T> {
        let reads = Faulted::new(StoreRead::new(&self.remote), &self.reads_down);
        let carried = Brokerish::new(transport, carry);
        let hub = Hub::reading(carried, &*self.store, self.reference(), reads, Sleeps);
        hub.retrying(retry(), || 0.0)
    }

    fn reference(&self) -> Reference<'_, StoreError, Store> {
        Reference::new(&self.store, &self.letters)
    }

    /// The writer's pages of `stream`.
    async fn written(&self, stream: &Cover) -> Vec<EventPage> {
        let sref = StreamRef::try_from(stream).unwrap();
        let writer = &self.served.writer.store;
        EventStore::read(writer, sref, 0, None).await.unwrap().pages
    }

    /// The subscriber's own pages of `stream` (a policy's outputs).
    async fn pages(&self, stream: &Cover) -> Vec<EventPage> {
        let sref = StreamRef::try_from(stream).unwrap();
        EventStore::read(self.own(), sref, 0, None)
            .await
            .unwrap()
            .pages
    }
}

type ReferenceBus<'h, T> = Hub<
    'h,
    Brokerish<T>,
    Store,
    Reference<'h, StoreError, Store>,
    Faulted<'h, StoreRead<'h, RemoteStore>>,
>;

impl Harness for Run {
    type Projector = (String, Arc<dyn Sink>);
    type Policy = Policy;
    type Bus<'h> = ReferenceBus<'h, RemoteProjectorTransport>;
    type Scripted<'h> = ReferenceBus<'h, Pumped<Scripted>>;

    fn domains(&self) -> Domains {
        Domains {
            first: "first".to_string(),
            second: "second".to_string(),
            target: "target".to_string(),
        }
    }

    /// A push transport has no poll: `wake` is moot, every delivery is the
    /// writer's push (or the catch-up it announces).
    fn bus(&self, _wake: Wake, carry: Carry) -> Self::Bus<'_> {
        self.hub(RemoteProjectorTransport::new(&self.remote), carry)
    }

    fn bus_over(&self, transport: Scripted, carry: Carry) -> Self::Scripted<'_> {
        self.hub(Pumped::new(transport), carry)
    }

    fn projector(&self, name: &str, sink: Arc<dyn Sink>) -> Self::Projector {
        (name.to_string(), sink)
    }

    fn policy(&self, name: &str, source: &str, react: Arc<dyn React>) -> Policy {
        Policy {
            name: name.to_string(),
            source: source.to_string(),
            react,
        }
    }

    async fn append(&self, stream: &Cover) {
        let head = {
            let sref = StreamRef::try_from(stream).unwrap();
            EventStore::head(&self.served.writer.store, sref)
                .await
                .unwrap()
                .next_sequence
        };
        let n = self.commands.fetch_add(1, Ordering::SeqCst);
        let id = angzarr_proto::v1::Uuid::from_bytes(u128::from(n + 1).to_be_bytes());
        let sref = StreamRef::try_from(stream).unwrap();
        let writer = &self.served.writer;
        let page = [page(head, Some(id))];
        writer
            .store
            .write(Write::append(sref, head, &page))
            .await
            .unwrap();
        // The kernel's projector step: the committed book, to the hub.
        angzarr_bus::RemoteProjector::publish(
            &*self.served.hub,
            &angzarr_proto::v1::EventBook {
                cover: Some(stream.clone()),
                pages: page.to_vec(),
                next_sequence: head + 1,
                snapshot: None,
                notices: Vec::new(),
            },
        );
    }

    #[cfg(feature = "purge")]
    async fn purge(&self, stream: &Cover) {
        let sref = StreamRef::try_from(stream).unwrap();
        self.served.writer.purge(sref).await;
    }

    /// What landed on `stream`: a policy's outputs (`target`) in the
    /// subscriber's own store, every other stream in the writer's.
    async fn landed(&self, stream: &Cover) -> Vec<EventPage> {
        match stream.domain == "target" {
            true => self.pages(stream).await,
            false => self.written(stream).await,
        }
    }

    async fn position_rows(&self, name: &str) -> usize {
        self.own().processed(name).await.unwrap().len()
    }

    async fn position(&self, name: &str, stream: &Cover) -> u64 {
        let stream = StreamRef::try_from(stream).unwrap();
        let at = PositionKey {
            handler: name,
            stream,
        };
        self.own().position(at).await.unwrap()
    }

    async fn rewind(&self, name: &str, stream: &Cover, to: u64) {
        record(self.own(), name, stream, to).await;
    }

    fn fail_position_commit(&self, outputs: usize) {
        let sound = std::iter::repeat_n(Fault::Sound, outputs.saturating_sub(1));
        self.store.fail(sound.chain([Fault::Unavailable]));
    }

    fn fail_reads(&self, times: u32) {
        self.reads_down.store(times, Ordering::SeqCst);
    }

    fn retry_cap(&self) -> u32 {
        CAP
    }

    async fn dead_letters(&self) -> usize {
        self.letters.load(Ordering::SeqCst)
    }

    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        Box::pin(tokio::time::sleep(DEADLINE))
    }
}

mod bus {
    use super::Run;
    angzarr_bus::bus_contract!(#[tokio::test], Run::start().await);
    #[cfg(feature = "purge")]
    angzarr_bus::bus_contract!(purge, #[tokio::test], Run::start().await);
}
