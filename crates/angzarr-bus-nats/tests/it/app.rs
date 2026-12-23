//! An angzarr-embedded application delivering to its bus-run components
//! over NATS JetStream, with one builder call: the host connects its own
//! client and hands the transport to `AppBuilder::bus_over`, and the App
//! builds, serves and stops the bus (the owner's ruling, 2026-12-11). Over
//! a real nats-server ([`NatsServer`]).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::contract::Tally;
use angzarr_bus_nats::{NatsTransport, Settings};
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::{CommandHandlerService, ProjectorService};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
    CommandDescriptor, CommandPage, ComponentDescriptor, Cover, EventPage, ProjectorDescriptor,
    StateDescriptor, Uuid,
};
use angzarr_embedded::{Any, Registry, Sampled, Timestamp};
use angzarr_embedded_host::{App, TokioSpawn};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::FeedCursors;

use crate::server;

use server::NatsServer;

const SEATED: &str = "test.table.v1.Seated";

fn any(type_name: &str) -> Any {
    Any {
        type_url: format!("/{type_name}"),
        value: Default::default(),
    }
}

/// The table: each Seat answered with one Seated.
struct Table;

impl CommandHandlerService for Table {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![any(SEATED)],
                    state: None,
                    outputs: Vec::new(),
                    causes: Vec::new(),
                })),
                rules_version: "1".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("the table takes no facts") })
    }
}

fn registry() -> Registry {
    let descriptor = ComponentDescriptor {
        name: "Table".to_string(),
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: "table".to_string(),
            state: Some(StateDescriptor {
                type_name: "test.table.v1.State".to_string(),
            }),
            commands: vec![CommandDescriptor {
                type_name: "test.table.v1.Seat".to_string(),
                emits: vec![SEATED.to_string()],
                ..Default::default()
            }],
            ..AggregateDescriptor::default()
        })),
    };
    let mut registry = Registry::new();
    registry
        .command_handler("table", Table, descriptor)
        .expect("the table registers");
    registry
}

/// The table and `seen`, a projector of it, registered as every
/// configuration registers it: one call puts it on the bus.
fn seeing(seen: &Seen) -> Registry {
    let mut registry = registry();
    let descriptor = ComponentDescriptor {
        name: "projector-table-seen".to_string(),
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
            input_aggregates: vec!["table".to_string()],
            accepts_resequenced: false,
            keeps_position: false,
            per_call: 0,
        })),
    };
    (registry.described_projector(descriptor, seen.clone())).expect("the projector registers");
    registry
}

/// A projector keeping every event it is handed.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<EventPage>>>);

impl Seen {
    fn sequences(&self) -> Vec<u64> {
        let pages = self.0.lock().expect("unpoisoned");
        pages.iter().map(EventPage::plain_sequence).collect()
    }
}

impl ProjectorService for Seen {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let pages = request.events.clone().unwrap_or_default().pages;
            self.0.lock().expect("unpoisoned").extend(pages);
            Ok(cpb::ProjectResponse::default())
        })
    }
}

/// Seat command `n` for the table, as a client sends it.
fn seat(n: u8) -> (CommandBook, Sampled) {
    let book = CommandBook {
        cover: Some(Cover {
            aggregate: "table".to_string(),
            root: Some(Uuid::from_bytes([0x0a; 16])),
            edition: None,
        }),
        page: Some(CommandPage {
            payload: Some(any("test.table.v1.Seat")),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            command_id: Some(Uuid::from_bytes([n; 16])),
            ..CommandPage::default()
        }),
    };
    let sampled = Sampled {
        now: Timestamp {
            seconds: i64::from(n),
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x70 | n; 16]),
    };
    (book, sampled)
}

/// Polled until `done` holds, within a test's patience.
async fn until(mut done: impl FnMut() -> bool) {
    let waited = tokio::time::timeout(Duration::from_secs(20), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    waited.await.expect("delivered in time");
}

/// Why: ctxloom's projectors move to the bus, over JetStream; the host must
/// add NATS delivery with a builder call and never build or serve
/// angzarr's bus. One event committed before the bus's first serve is not
/// handed at its start (its restart cursor starts there); one committed after it is published to
/// JetStream by the kernel and delivered from the feed, and its stream is
/// filled from the store first: each reaches the bus-run projector once,
/// in order, and shutdown drains the bus.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_delivers_to_its_bus_run_projector_over_jetstream() {
    let server = NatsServer::start();
    let client = async_nats::connect(server.url()).await.expect("connected");
    let nats = NatsTransport::new(client, Settings::default(), Arc::new(angzarr_bus::Opaque));
    nats.ensure_stream().await.expect("the stream");
    let store = MemoryStore::new();
    let before = App::builder(Arc::new(store.clone()), registry())
        .spawn_on(Arc::new(TokioSpawn::current()))
        .start()
        .await
        .expect("the app starts");
    let (book, sampled) = seat(1);
    before.handle(book, &sampled).await.expect("handled");
    before.shutdown(std::time::Duration::ZERO).await;

    let seen = Seen::default();
    let told = Tally::new();
    let app = App::builder(Arc::new(store), seeing(&seen))
        .spawn_on(Arc::new(TokioSpawn::current()))
        .on_serve_report(telling(&told))
        .bus_over(nats)
        .start()
        .await
        .expect("the app starts");
    let standing = app.standing().expect("a bus");
    standing.wait("projector-table-seen").await;
    assert!(seen.sequences().is_empty(), "its start caught nothing up");

    let (book, sampled) = seat(2);
    app.handle(book, &sampled).await.expect("handled");
    until(|| seen.sequences() == [0, 1]).await;

    let stopped = app.shutdown(std::time::Duration::ZERO).await;
    stopped.bus.expect("its bus").expect("served");
    assert!(told.failures().is_empty(), "{told:?}");
    assert_eq!(seen.sequences(), [0, 1], "each once");
}

/// An App serving `seen` on a bus over `nats`, on `store`.
async fn served_over(
    nats: NatsTransport,
    store: &MemoryStore,
    (seen, told): (&Seen, &Tally),
) -> App<Arc<MemoryStore>> {
    App::builder(Arc::new(store.clone()), seeing(seen))
        .spawn_on(Arc::new(TokioSpawn::current()))
        .on_serve_report(telling(told))
        .bus_over(nats)
        .start()
        .await
        .expect("the app starts")
}

/// A host's report callback that adds what its bus's serve reports to
/// `told`: what a test reads of what the bus reported.
fn telling(
    told: &Tally,
) -> impl Fn(&angzarr_embedded_host::bus::Report<'_>) + Send + Sync + 'static {
    let told = told.clone();
    move |report| {
        if let angzarr_embedded_host::bus::Report::Served(report) = report {
            told.absorb(report);
        }
    }
}

/// Waited for until `store` keeps a restart cursor for `name`, within a
/// test's patience.
async fn cursor_kept(store: &MemoryStore, name: &str) {
    let waited = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let kept = store.feed_cursor(name).await.expect("the cursor reads");
            if kept.is_some() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    waited.await.expect("its cursor kept in time");
}

/// Why: the owner's amendment of decision 14.166 holds for every
/// transport, NATS included (C-1262): an App's bus over JetStream follows
/// a restart cursor kept in its store, so an event committed and never
/// published (a crash between the commit and its publish) is handed at
/// the bus's next start, though its stream gets no other event. Without
/// it the event waits for an operator for good. The crash is forced in
/// order: the first serve's cursor is in the store before it stops, and
/// the event is committed by an App with no bus, which publishes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_never_published_reaches_the_bus_over_jetstream_at_its_next_start() {
    let server = NatsServer::start();
    let client = async_nats::connect(server.url()).await.expect("connected");
    let nats = NatsTransport::new(client, Settings::default(), Arc::new(angzarr_bus::Opaque));
    nats.ensure_stream().await.expect("the stream");
    let store = MemoryStore::new();
    let seen = Seen::default();
    let first = served_over(nats.clone(), &store, (&seen, &Tally::new())).await;
    cursor_kept(&store, "projector-table-seen").await;
    first.shutdown(std::time::Duration::ZERO).await;

    let unpublished = App::builder(Arc::new(store.clone()), registry())
        .spawn_on(Arc::new(TokioSpawn::current()))
        .start()
        .await
        .expect("the app starts");
    let (book, sampled) = seat(1);
    unpublished.handle(book, &sampled).await.expect("handled");
    unpublished.shutdown(std::time::Duration::ZERO).await;
    assert!(seen.sequences().is_empty(), "nothing handed while down");

    let told = Tally::new();
    let app = served_over(nats, &store, (&seen, &told)).await;
    until(|| seen.sequences() == [0]).await;
    let stopped = app.shutdown(std::time::Duration::ZERO).await;
    stopped.bus.expect("its bus").expect("served");
    assert!(told.failures().is_empty(), "{told:?}");
    assert_eq!(seen.sequences(), [0], "handed once");
}
