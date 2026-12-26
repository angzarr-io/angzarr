//! A client's query of the kernel's store as an embedded application
//! serves it: angzarr-embedded-serve's reads (angzarr-reads' engine over
//! the store, upcast through the application's upcasters) behind
//! angzarr-coordinator-grpc's `EventQueryService.GetEvents`, the
//! application (angzarr-embedded-host's `App`) over the world's store and
//! registry, called in process; or a standalone query server, the store's
//! reads alone behind the same service, with no application and no command
//! half (query_server.feature). Bound here: upcasting's queries (C-0585,
//! C-1004, C-1116), the standalone server (C-0588, C-0589), the snapshot
//! rule's queries answered with no snapshot (rules_version.feature) and
//! temporal queries answered with none (temporal_query.feature).

use std::sync::Arc;

use angzarr_coordinator::{
    Allowlist, Arrival, BodyKind, Credential, Exposure, Gate, NoCommands, Principal, Reach, ReadOp,
    Unauthenticated,
};
use angzarr_coordinator_grpc::ServedReads;
use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{Cover, EventBook, EventMeta, EventPage, Sequence};
use angzarr_embedded::{Registry, Timestamp};
use angzarr_embedded_host::{App, TokioSpawn, TokioTime};
use angzarr_embedded_serve::{edge, reads};
use angzarr_proto_status::from_status;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_server::CommandHandlerCoordinatorService;
use angzarr_proto_transport_distributed::v1::event_query_service_server::EventQueryService;
use angzarr_proto_transport_distributed::v1::temporal_query::PointInTime;
use angzarr_proto_transport_distributed::v1::{query, Query, TemporalQuery};
use angzarr_reads::Reads;
use tokio::runtime::Runtime;
use tonic::codegen::tokio_stream::StreamExt as _;
use tonic::{Request, Status};

use crate::tests::answer::Answered;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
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
    pub(crate) answered: Option<Result<Vec<EventBook>, Status>>,
    /// The books that it was given before any status.
    pub(crate) given: Vec<EventBook>,
    /// What the platform loaded from the application that it runs.
    pub(crate) loaded: Vec<EventPage>,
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
        App::builder(
            Arc::new(store.clone()),
            registry,
            angzarr_embedded_host::TokioTime::new(),
        )
        .spawn_on(spawn)
        .start()
        .await
    });
    Arc::new(started.expect("the app starts"))
}

/// `aggregates`, each served to every arrival.
pub(crate) fn served_to_all(aggregates: &[&str]) -> Exposure {
    Exposure::new(aggregates.iter().map(|aggregate| (*aggregate, Reach::Ip)))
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
pub(crate) fn query_of(w: &mut World, cover: Cover, selection: Option<query::Selection>) {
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
        });
        let books = edge.get_events(request).await?.into_inner();
        Ok(books.collect::<Vec<Result<EventBook, Status>>>().await)
    });
    let each: Vec<Result<EventBook, Status>> =
        answered.unwrap_or_else(|refused| vec![Err(refused)]);
    let given = each.iter().map_while(|book| book.as_ref().ok());
    w.queried.given = given.cloned().collect();
    w.queried.answered = Some(each.into_iter().collect());
}

/// What a query of all events of `cover` is refused with.
pub(crate) fn refused_query(w: &mut World, cover: Cover) -> Answered {
    query_of(w, cover, None);
    let answered = w.queried.answered.take().expect("a query");
    Answered::of_status(&answered.expect_err("the query is refused"))
}

/// The last query's books.
pub(crate) fn books(w: &World) -> &[EventBook] {
    match w.queried.answered.as_ref().expect("a query") {
        Ok(books) => books,
        Err(status) => panic!("the query was refused: {status:?}"),
    }
}

/// The last query's pages, in order.
pub(crate) fn pages(w: &World) -> Vec<EventPage> {
    (books(w).iter())
        .flat_map(|book| book.pages.clone())
        .collect()
}

/// The sequences of the last query's pages, in order.
fn sequences(w: &World) -> Vec<u64> {
    pages(w).iter().map(EventPage::plain_sequence).collect()
}

/// A temporal query of `point`.
pub(crate) fn as_of(point: PointInTime) -> Option<query::Selection> {
    Some(query::Selection::Temporal(TemporalQuery {
        point_in_time: Some(point),
    }))
}

// ---------------------------------------------------------------- givens

/// A gate giving every caller one allowlist.
#[derive(Clone)]
pub(crate) struct Allowed(pub(crate) Allowlist);

impl Gate for Allowed {
    type Identity = ();

    fn identify<'a>(
        &'a self,
        _arrival: Arrival,
        _credential: Option<&'a Credential>,
    ) -> BoxFuture<'a, Result<Principal<()>, Unauthenticated>> {
        let allowlist = self.0.clone();
        Box::pin(async move { Ok(Principal::new((), allowlist)) })
    }

    fn owns(&self, _identity: &(), _cover: &Cover) -> bool {
        true
    }
}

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
        r#"^I query the aggregate as of (?:sequence (\d+)|time "([^"]+)")$"#,
        |w, c| {
            query_as_of(w, c.arg(0), c.arg(1));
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
        r"^the result carries an? (\w+) event at sequence (\d+), and no (\w+)$",
        |w, c| {
            carries_event_at(w, c.arg(0), c.arg(1));
            let all = pages(w);
            let old = (all.iter())
                .filter_map(angzarr_embedded::angzarr_router::page_event)
                .find(|event| bare(event) == c.text(2));
            assert_eq!(old, None);
            done()
        },
    ),
    then(r"^the stored event is still an? (\w+)$", |w, c| {
        let stored = w.pages(&w.order());
        let stored = (stored.iter())
            .filter_map(angzarr_embedded::angzarr_router::page_event)
            .map(bare);
        assert_eq!(stored.collect::<Vec<_>>(), [c.text(0)]);
        done()
    }),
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

/// The events are written when the times they were recorded at are given.
fn order_with_events(w: &mut World, last: u64) {
    // A stream of its own: a scenario may name another.
    w.speak_of("the aggregate");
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
pub(crate) fn aggregate_snapshot(w: &mut World, at: u64) {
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

fn query_as_of(w: &mut World, at: String, time: String) {
    let point = match at.parse() {
        Ok(at) => PointInTime::AsOfSequence(Sequence::at(at)),
        Err(_) => PointInTime::AsOfTime(time.parse().expect("an RFC 3339 instant")),
    };
    let cover = w.order();
    query_of(w, cover, as_of(point));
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

fn command_refused(w: &mut World, reason: String, aggregate: String) {
    let status = w.queried.refused.as_ref().expect("refused");
    assert_eq!(status.code(), tonic::Code::Unimplemented, "{status:?}");
    let info = from_status(status);
    assert_eq!(info.key, reason);
    assert_eq!(info.args.get("aggregate"), Some(&aggregate));
}
