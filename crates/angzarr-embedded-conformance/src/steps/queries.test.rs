//! A client's query of the kernel's store as an embedded application
//! serves it: angzarr-embedded-serve's reads (angzarr-reads' engine over
//! the store) behind angzarr-coordinator-grpc's
//! `EventQueryService.GetEvents`, the application (angzarr-embedded-host's
//! `App`) over the world's store and registry, the stream's aggregate
//! exposed, called in process. Upcasting's query (C-0585) is bound here.

use std::sync::Arc;

use cucumber::{then, when};

use angzarr_coordinator::{Allowlist, NoCommands, ReadOp};
use angzarr_embedded::v1::{Cover, EventBook, EventPage};
use angzarr_embedded::Registry;
use angzarr_embedded_host::{App, Expose, OneStore, TokioSpawn};
use angzarr_embedded_serve::{edge, exposed, reads};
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

/// GetEvents of every event of `cover`, from a client allowed to read
/// events, served by the application over `store` and `registry` with
/// `cover`'s aggregate exposed: what the client is answered.
fn query_through(
    store: &angzarr_embedded::testing::MemoryStore,
    registry: Registry,
    cover: Cover,
) -> Queried {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("a runtime");
    Queried(runtime.block_on(async {
        let app = App::builder(OneStore::new(store.clone()), registry)
            .spawn_on(Arc::new(TokioSpawn::current()))
            .exposed([(cover.aggregate.clone(), Expose::Ip)].into())
            .start()
            .await
            .expect("the app starts");
        let app = Arc::new(app);
        let served = reads(store.clone(), exposed(&app));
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
