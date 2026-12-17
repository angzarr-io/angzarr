//! A client's query of the kernel's store as an embedded application
//! serves it: angzarr-embedded-serve's reads (angzarr-reads' engine over
//! the store, upcast through the application's upcasters) behind
//! angzarr-coordinator-grpc's `EventQueryService.GetEvents`, the
//! application (angzarr-embedded-host's `App`) over the world's store and
//! registry, called in process; or a standalone query server, the store's
//! reads alone behind the same service, with no application and no command
//! half (query_server.feature). Bound here: upcasting's queries (C-0585,
//! C-1004, C-1116), the standalone server (C-0588, C-0589), the snapshot
//! rule's queries answered with no snapshot (rules_version.feature),
//! temporal queries answered with none (temporal_query.feature) and a
//! query in an edition (C-0634, C-0817).

use std::collections::BTreeMap;
use std::sync::Arc;

use angzarr_coordinator::{Allowlist, BodyKind, NoCommands, Reach, ReadOp};
use angzarr_coordinator_grpc::{error_info, ServedReads};
use angzarr_embedded::angzarr_router::error::GrpcCode;
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{Cover, EventBook, EventMeta, EventPage, Sequence};
use angzarr_embedded::{Registry, Timestamp};
use angzarr_embedded_host::{App, TokioSpawn, TokioTime};
use angzarr_embedded_serve::{edge, reads};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_server::CommandHandlerCoordinatorService;
use angzarr_proto_transport_distributed::v1::event_query_service_server::EventQueryService;
use angzarr_proto_transport_distributed::v1::temporal_query::PointInTime;
use angzarr_proto_transport_distributed::v1::{query, Query, TemporalQuery};
use angzarr_reads::Reads;
use tokio::runtime::Runtime;
use tonic::codegen::tokio_stream::StreamExt as _;
use tonic::{Request, Status};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::edition_admin::Allowed;
use crate::tests::editions::in_edition;
use crate::tests::policy::bare;
use crate::tests::world::Coordinator as World;

/// How the scenario's queries are served, and what they were answered.
#[derive(Debug, Default)]
pub(crate) struct Queried {
    /// A standalone query server: the store's reads alone, no
    /// application, no component, no command half.
    standalone: bool,
    /// The temporal background's stream and last sequence, written once
    /// the times its events were recorded at are given.
    untimed: Option<(Cover, u64)>,
    /// The last query's answer: its books, or the status it was refused.
    answered: Option<Result<Vec<EventBook>, Status>>,
    /// The status the last command sent to the query server was refused.
    refused: Option<Status>,
}

/// The application the world's store and registry make, as an embedded
/// application serving its reads runs it.
pub(crate) type Served = App<Arc<MemoryStore>>;

/// A runtime for served calls.
pub(crate) fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("a runtime")
}

/// The application over `store` and `registry`, started on `runtime`.
pub(crate) fn app_of(runtime: &Runtime, store: &MemoryStore, registry: Registry) -> Arc<Served> {
    let spawn = Arc::new(TokioSpawn::new(runtime.handle().clone()));
    let started = runtime.block_on(async {
        App::builder(Arc::new(store.clone()), registry)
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

/// The read half a query of `aggregate` reaches: the world's application's,
/// or a standalone server's, the store's reads alone.
fn read_half(w: &World, runtime: &Runtime, aggregate: &str) -> ServedReads<MemoryStore> {
    let served = served_to_all(&[aggregate]);
    if w.queried.standalone {
        return ServedReads::new(Reads::new(w.store.clone()), served);
    }
    let app = app_of(runtime, &w.store, w.registry());
    reads(w.store.clone(), served, &app)
}

/// GetEvents of the pages of `cover` that `selection` selects, from a
/// client allowed to read events: what it is answered, kept.
fn query_of(w: &mut World, cover: Cover, selection: Option<query::Selection>) {
    let runtime = runtime();
    let served = read_half(w, &runtime, &cover.aggregate);
    let answered = runtime.block_on(async {
        let gate = Allowed(Allowlist::none().read(ReadOp::Events));
        let edge = edge(
            NoCommands,
            served,
            gate,
            Arc::new(TokioSpawn::current()),
            Arc::new(TokioTime::new()),
        );
        let request = Request::new(Query {
            cover: Some(cover),
            selection,
            correlation_id: None,
        });
        let books = edge.get_events(request).await?.into_inner();
        books.collect::<Result<Vec<EventBook>, Status>>().await
    });
    w.queried.answered = Some(answered);
}

/// Every page of `cover` as a client's query of it is answered.
pub(crate) fn query_pages(w: &mut World, cover: Cover) -> Vec<EventPage> {
    query_of(w, cover, None);
    pages(w)
}

/// The last query's books.
fn books(w: &World) -> &[EventBook] {
    match w.queried.answered.as_ref().expect("a query") {
        Ok(books) => books,
        Err(status) => panic!("the query was refused: {status:?}"),
    }
}

/// The last query's pages, in order.
fn pages(w: &World) -> Vec<EventPage> {
    (books(w).iter())
        .flat_map(|book| book.pages.clone())
        .collect()
}

/// The sequences of the last query's pages, in order.
fn sequences(w: &World) -> Vec<u64> {
    pages(w).iter().map(EventPage::plain_sequence).collect()
}

/// A temporal query of `point`.
fn as_of(point: PointInTime) -> Option<query::Selection> {
    Some(query::Selection::Temporal(TemporalQuery {
        point_in_time: Some(point),
    }))
}

// ---------------------------------------------------------------- givens

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<World>] = &[
    given(
        r#"^a standalone query server over the "(\w+)" event store with no component behind it$"#,
        |w, c| {
            standalone_server(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^the answering query server holds no registration for the "(\w+)" aggregate$"#,
        |w, c| {
            holds_no_registration(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^a second "order" instance at rules version "[^"]+" behind its own coordinator$"#,
        |w, _| {
            second_instance(w);
            done()
        },
    ),
    given(
        r#"^an "order" aggregate with events at sequences 0 through (\d+)$"#,
        |w, c| {
            order_with_events(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^each event at sequence N was recorded \(EventMeta.recorded_at\) N minutes after "([^"]+)"$"#,
        |w, c| {
            recorded_minutes_apart(w, c.arg(0));
            done()
        },
    ),
    given(
        r"^the aggregate has a snapshot at sequence (\d+)$",
        |w, c| {
            aggregate_snapshot(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^a client queries the events of order "([\w-]+)"(?: through the "order" coordinator)?$"#,
        |w, c| {
            client_queries(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^a client queries order "([\w-]+)" (?:for all its events|as of sequence (\d+))$"#,
        |w, c| {
            client_queries_as_of(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    when(
        r#"^a client's query for the events of order "([\w-]+)" is answered by the coordinator of the instance at "([^"]+)"$"#,
        |w, c| {
            answered_by_instance(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    when(
        r#"^I query the aggregate as of (?:sequence (\d+)|time "([^"]+)")$"#,
        |w, c| {
            query_as_of(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    when(
        r#"^"([\w-]+)" "([\w-]+)" is queried in edition "([\w-]+)"$"#,
        |w, c| {
            queried_in_edition(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    when(
        r#"^a client queries the events of "([\w-]+)" "([\w-]+)" in edition "([\w-]+)"$"#,
        |w, c| {
            client_queries_in_edition(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    when(
        r#"^a client sends an AddItem command for order "([\w-]+)" to the query server$"#,
        |w, c| {
            sends_to_query_server(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^the result carries an? (\w+) event at sequence (\d+)$",
        |w, c| {
            carries_event_at(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the (\w+) event at sequence (\d+) is part 0 and carries no part count$",
        |w, c| {
            unsplit(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the result carries order "([\w-]+)"'s events as stored$"#,
        |w, c| {
            carries_as_stored(w, c.arg(0));
            done()
        },
    ),
    then(r"^the result carries no snapshot$", |w, _| {
        no_snapshot(w);
        done()
    }),
    then(
        r"^the result carries (?:no snapshot and )?events (\d+) to (\d+)$",
        |w, c| {
            carries_events(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the result contains pages at sequences (\d+) through (\d+)$",
        |w, c| {
            contains_pages(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^folding the result yields the same state as replaying sequences 0 through (\d+) without a snapshot$",
        |w, c| {
            folds_as_replay(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^the result is main's (\d+) events of "([\w-]+)" "([\w-]+)"$"#,
        |w, c| {
            main_events(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^the command is refused UNIMPLEMENTED with reason (\w+) and arg aggregate "(\w+)"$"#,
        |w, c| {
            command_refused(w, c.arg(0), c.arg(1));
            done()
        },
    ),
];

fn standalone_server(w: &mut World, _aggregate: String) {
    w.queried.standalone = true;
}

fn holds_no_registration(w: &mut World, aggregate: String) {
    w.absent.insert(aggregate);
}

/// Each instance is registered, at its version, when it answers.
fn second_instance(_w: &mut World) {}

/// The events are written when the times they were recorded at are given.
fn order_with_events(w: &mut World, last: u64) {
    w.queried.untimed = Some((w.order(), last));
}

fn recorded_minutes_apart(w: &mut World, start: String) {
    let (cover, last) = w.queried.untimed.take().expect("the events");
    let start: Timestamp = start.parse().expect("an RFC 3339 instant");
    for n in 0..=last {
        let recorded_at = Timestamp {
            seconds: start.seconds + 60 * i64::try_from(n).expect("small"),
            nanos: 0,
        };
        let meta = EventMeta {
            correlation_id: cover.root.clone(),
            recorded_at: Some(recorded_at),
            ..EventMeta::default()
        };
        w.write_recorded(&cover, "ItemAdded", meta);
    }
}

/// A snapshot the registered aggregate could start from: its state type,
/// its rules version.
fn aggregate_snapshot(w: &mut World, at: u64) {
    let cover = w.order();
    let order = w.aggregate("order");
    let (state, version) = (order.state_type.clone(), order.rules_version.clone());
    w.snapshot(&cover, at, &format!("/{state}"), &version);
}

// ----------------------------------------------------------------- whens

fn client_queries(w: &mut World, order: String) {
    let cover = w.cover("order", &order);
    query_of(w, cover, None);
}

fn client_queries_as_of(w: &mut World, order: String, at: String) {
    let cover = w.cover("order", &order);
    let point = at
        .parse()
        .ok()
        .map(Sequence::at)
        .map(PointInTime::AsOfSequence);
    query_of(w, cover, point.and_then(as_of));
}

fn answered_by_instance(w: &mut World, order: String, version: String) {
    w.registered_at("order", &version);
    client_queries(w, order);
}

fn query_as_of(w: &mut World, at: String, time: String) {
    let point = match at.parse() {
        Ok(at) => PointInTime::AsOfSequence(Sequence::at(at)),
        Err(_) => PointInTime::AsOfTime(time.parse().expect("an RFC 3339 instant")),
    };
    let cover = w.order();
    query_of(w, cover, as_of(point));
}

fn queried_in_edition(w: &mut World, aggregate: String, root: String, edition: String) {
    let cover = in_edition(&w.cover(&aggregate, &root), Some(&edition));
    query_of(w, cover, None);
}

fn client_queries_in_edition(w: &mut World, aggregate: String, root: String, edition: String) {
    queried_in_edition(w, aggregate, root, edition);
}

fn sends_to_query_server(w: &mut World, order: String) {
    let cover = w.cover("order", &order);
    let type_url = w.type_url("order", "AddItem");
    let book = w.command(&cover, "AddItem");
    let runtime = runtime();
    let served = read_half(w, &runtime, &cover.aggregate);
    let refused = runtime.block_on(async {
        let gate = Allowed(Allowlist::none().send(BodyKind::Command, type_url));
        let edge = edge(
            NoCommands,
            served,
            gate,
            Arc::new(TokioSpawn::current()),
            Arc::new(TokioTime::new()),
        );
        edge.handle(Request::new(book)).await.err()
    });
    w.queried.refused = refused;
}

// ----------------------------------------------------------------- thens

/// The page at `sequence` is the event `event`, by its bare name, as the
/// client is handed it: no older shape stands in its place.
fn carries_event_at(w: &mut World, event: String, sequence: u64) {
    let pages = pages(w);
    let at: Vec<String> = (pages.iter())
        .filter(|page| page.plain_sequence() == sequence)
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect();
    assert_eq!(at, [event], "{pages:?}");
}

/// A stored event no rule takes is answered whole: part 0, with no part
/// count, which only a split's first part carries.
fn unsplit(w: &mut World, event: String, sequence: u64) {
    let pages = pages(w);
    let page = (pages.iter())
        .find(|page| page.plain_sequence() == sequence)
        .expect("the page");
    let payload = angzarr_embedded::angzarr_router::page_event(page).map(bare);
    assert_eq!(payload, Some(event));
    assert_eq!(page.sequence, Some(Sequence::at(sequence)), "{page:?}");
}

fn carries_as_stored(w: &mut World, order: String) {
    let stored = w.pages(&w.cover("order", &order));
    assert_eq!(pages(w), stored);
}

fn no_snapshot(w: &mut World) {
    for book in books(w) {
        assert_eq!(book.snapshot, None, "{book:?}");
    }
}

fn carries_events(w: &mut World, first: u64, last: u64) {
    no_snapshot(w);
    assert_eq!(sequences(w), (first..=last).collect::<Vec<_>>());
}

fn contains_pages(w: &mut World, first: u64, last: u64) {
    assert_eq!(sequences(w), (first..=last).collect::<Vec<_>>());
}

/// With no snapshot the result is the stream's own pages up to the point:
/// the very events a full replay folds, so its fold is the replay's.
fn folds_as_replay(w: &mut World, last: u64) {
    no_snapshot(w);
    let stored = w.pages(&w.order());
    assert_eq!(pages(w), stored[..=last as usize]);
}

fn main_events(w: &mut World, count: usize, aggregate: String, root: String) {
    let main = w.pages(&w.cover(&aggregate, &root));
    assert_eq!(main.len(), count);
    assert_eq!(pages(w), main);
}

/// The status the last query was refused with, if a query was made: the
/// scenario's "the request is refused", which an EndEdition scenario reads
/// as its own (`steps/editions.test.rs`).
pub(crate) fn refused_with(w: &World) -> Option<GrpcCode> {
    let answered = w.queried.answered.as_ref()?;
    let status = answered.as_ref().expect_err("refused");
    Some(GrpcCode::from_wire(status.code() as i32).expect("a gRPC code"))
}

fn command_refused(w: &mut World, reason: String, aggregate: String) {
    let status = w.queried.refused.as_ref().expect("refused");
    assert_eq!(status.code(), tonic::Code::Unimplemented, "{status:?}");
    let info = error_info(status).expect("its error info");
    assert_eq!(info.reason, reason);
    assert_eq!(info.metadata.get("aggregate"), Some(&aggregate));
}
