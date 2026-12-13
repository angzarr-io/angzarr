//! A client's query of the kernel's store as an embedded application
//! serves it: angzarr-embedded-serve's reads (angzarr-reads' engine over
//! the store, upcast through the application's upcasters) behind
//! angzarr-coordinator-grpc's `EventQueryService.GetEvents`, the
//! application (angzarr-embedded-host's `App`) over the world's store and
//! registry, called in process. Upcasting's query (C-0585) is bound here.

use std::collections::BTreeMap;
use std::sync::Arc;

use cucumber::{then, when};

use angzarr_coordinator::{Allowlist, NoCommands, Reach, ReadOp};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{Cover, EventBook, EventPage};
use angzarr_embedded::Registry;
use angzarr_embedded_host::{App, OneStore, TokioSpawn};
use angzarr_embedded_serve::{edge, reads};
use angzarr_proto_transport_distributed::v1::event_query_service_server::EventQueryService;
use angzarr_proto_transport_distributed::v1::Query;
use tonic::codegen::tokio_stream::StreamExt as _;
use tonic::{Request, Status};

use crate::tests::edition_admin::Allowed;
use crate::tests::policy::bare;
use crate::tests::world::Coordinator as World;

/// What a client's query was answered: the books, or the status it was
/// refused with.
#[derive(Debug)]
pub(crate) struct Queried(Result<Vec<EventBook>, Status>);

impl Queried {
    /// The pages of every book answered, in order.
    fn pages(&self) -> Vec<EventPage> {
        match &self.0 {
            Ok(books) => books.iter().flat_map(|book| book.pages.clone()).collect(),
            Err(status) => panic!("the query was refused: {status:?}"),
        }
    }
}

/// The application the world's store and registry make, as an embedded
/// application serving its reads runs it.
pub(crate) type Served = App<OneStore<MemoryStore>>;

/// The application over `store` and `registry`, started on `runtime`.
pub(crate) fn app_of(
    runtime: &tokio::runtime::Runtime,
    store: &MemoryStore,
    registry: Registry,
) -> Arc<Served> {
    let spawn = Arc::new(TokioSpawn::new(runtime.handle().clone()));
    let started = runtime.block_on(async {
        App::builder(OneStore::new(store.clone()), registry)
            .spawn_on(spawn)
            .start()
            .await
    });
    Arc::new(started.expect("the app starts"))
}

/// `aggregates`, each served to every arrival.
pub(crate) fn served_to_all(aggregates: &[&str]) -> BTreeMap<String, Reach> {
    (aggregates.iter())
        .map(|aggregate| (aggregate.to_string(), Reach::Ip))
        .collect()
}

/// GetEvents of every event of `cover`, from a client allowed to read
/// events, served by the application over `store` and `registry`, the
/// cover's aggregate served: what the client is answered.
fn query_through(store: &MemoryStore, registry: Registry, cover: Cover) -> Queried {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("a runtime");
    let app = app_of(&runtime, store, registry);
    let served = reads(store.clone(), served_to_all(&[&cover.aggregate]), &app);
    Queried(runtime.block_on(async {
        let gate = Allowed(Allowlist::none().read(ReadOp::Events));
        let edge = edge(NoCommands, served, gate, Arc::new(TokioSpawn::current()));
        let request = Request::new(Query {
            cover: Some(cover),
            selection: None,
            correlation_id: None,
        });
        let books = edge.get_events(request).await?.into_inner();
        books.collect::<Result<Vec<EventBook>, Status>>().await
    }))
}

#[when(
    regex = r#"^a client queries the events of order "([\w-]+)" through the "order" coordinator$"#
)]
fn client_queries(w: &mut World, order: String) {
    let cover = w.cover("order", &order);
    let registry = w.registry();
    w.queried = Some(query_through(&w.store, registry, cover));
}

/// The page at `sequence` is the event `event`, by its bare name, as the
/// client is handed it: no older shape stands in its place.
#[then(regex = r"^the result carries an? (\w+) event at sequence (\d+)$")]
fn carries_event_at(w: &mut World, event: String, sequence: u64) {
    let pages = w.queried.as_ref().expect("a query").pages();
    let at: Vec<String> = (pages.iter())
        .filter(|page| page.plain_sequence() == sequence)
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect();
    assert_eq!(at, [event], "{pages:?}");
}
