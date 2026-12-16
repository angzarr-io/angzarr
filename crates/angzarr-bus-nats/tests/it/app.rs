//! An angzarr-embedded application delivering to its bus-run components
//! over NATS JetStream, with one builder call: the host connects its own
//! client and hands the transport to `AppBuilder::bus_over`, and the App
//! builds, serves and stops the bus (the owner's ruling, 2026-12-11). Over
//! a real nats-server ([`NatsServer`]).

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::{Credit, Scope, Subscription};
use angzarr_bus_nats::{NatsTransport, Settings};
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::router::{
    CommandHandler, DynProjectorHandler, ProjectorHandler,
};
use angzarr_embedded::v1::{
    command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
    CommandDescriptor, CommandPage, ComponentDescriptor, Cover, EventPage, StateDescriptor, Uuid,
};
use angzarr_embedded::{Any, Registry, Sampled, Timestamp};
use angzarr_embedded_host::{App, OneStore, TokioSpawn};
use angzarr_ports::memory::MemoryStore;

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

impl CommandHandler for Table {
    fn name(&self) -> &str {
        "Table"
    }

    fn command_types(&self) -> Vec<String> {
        vec!["test.table.v1.Seat".to_string()]
    }

    async fn handle(&self, _: &cpb::HandleRequest) -> Result<cpb::HandleResponse, CodedError> {
        Ok(cpb::HandleResponse {
            answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                events: vec![any(SEATED)],
                state: None,
            })),
            rules_version: "1".to_string(),
        })
    }

    async fn record(&self, _: &cpb::RecordRequest) -> Result<cpb::RecordResponse, CodedError> {
        unreachable!("the table takes no facts")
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

/// A projector keeping every event it is handed.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<EventPage>>>);

impl Seen {
    fn sequences(&self) -> Vec<u64> {
        let pages = self.0.lock().expect("unpoisoned");
        pages.iter().map(EventPage::plain_sequence).collect()
    }
}

impl ProjectorHandler for Seen {
    fn name(&self) -> &str {
        "projector-table-seen"
    }

    async fn dispatch(
        &self,
        request: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        let pages = request.events.clone().unwrap_or_default().pages;
        self.0.lock().expect("unpoisoned").extend(pages);
        Ok(cpb::ProjectResponse::default())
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
/// angzarr's bus. One event committed before the App starts is not handed
/// at its start (decision 14.166); one committed after it is published to
/// JetStream by the kernel and delivered from the feed, and its stream is
/// filled from the store first: each reaches the bus-run projector once,
/// in order, and shutdown drains the bus.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_delivers_to_its_bus_run_projector_over_jetstream() {
    let server = NatsServer::start();
    let client = async_nats::connect(server.url()).await.expect("connected");
    let nats = NatsTransport::new(client, Settings::default());
    nats.ensure_stream().await.expect("the stream");
    let store = MemoryStore::new();
    let before = App::builder(OneStore::new(store.clone()), registry())
        .spawn_on(Arc::new(TokioSpawn::current()))
        .start()
        .await
        .expect("the app starts");
    let (book, sampled) = seat(1);
    before.handle(book, &sampled).await.expect("handled");
    before.shutdown().await;

    let seen = Seen::default();
    let projector: Box<dyn DynProjectorHandler> = Box::new(seen.clone());
    let credit = Credit::new(NonZeroUsize::MIN);
    let app = App::builder(OneStore::new(store), registry())
        .spawn_on(Arc::new(TokioSpawn::current()))
        .bus_over(
            nats,
            [Subscription::projector(
                Scope::aggregate("table"),
                credit,
                projector,
            )],
        )
        .start()
        .await
        .expect("the app starts");
    let standing = app.standing().expect("a bus");
    standing.wait("projector-table-seen").await;
    assert!(seen.sequences().is_empty(), "its start caught nothing up");

    let (book, sampled) = seat(2);
    app.handle(book, &sampled).await.expect("handled");
    until(|| seen.sequences() == [0, 1]).await;

    let stopped = app.shutdown().await;
    let served = stopped.bus.expect("its bus").expect("served");
    assert!(served.failures().is_empty(), "{:?}", served.failures());
    assert_eq!(seen.sequences(), [0, 1], "each once");
}
