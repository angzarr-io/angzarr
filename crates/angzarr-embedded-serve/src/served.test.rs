//! [`ServedApp`] as the edge's command half: an application of one
//! aggregate, `table` (a hand-written router `CommandHandlerService`), on a
//! memory store.

use std::sync::{Arc, Mutex};

use angzarr_coordinator::angzarr_coordinator_base::{Answer, Code};
use angzarr_coordinator::{Commands, Exposure, Reach, Served};
use angzarr_embedded::angzarr_ports::{is_ended, EventStore as _, StreamRef, Write};
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::{CommandHandlerService, ProjectorService};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::testing::{MemoryStore, Samples};
use angzarr_embedded::v1::{
    command_page, component_descriptor, event_page, fact_page, meta_event, AggregateDescriptor,
    ClientProvenance, CommandBook, CommandDescriptor, CommandPage, ComponentDescriptor, Cover,
    DeliveryOutcome, EditionCreated, EventBook, EventDescriptor, EventPage, FactDescriptor,
    FactOrigin, FactPage, MetaEvent, ProjectorDescriptor, ReferenceBook, Sequence, StateDescriptor,
    Uuid,
};
use angzarr_embedded::{Any, Failure, KernelError, Registry, StepError};
use angzarr_embedded_host::{App, TokioSpawn};

use super::{failed, ServedApp};

const AGGREGATE: &str = "table";
const SEAT: &str = "test.table.v1.Seat";
/// The command the table accepts and records nothing of.
const WAIT: &str = "test.table.v1.Wait";
const SEATED: &str = "test.table.v1.Seated";
const GREETED: &str = "test.table.v1.Greeted";
const OVERFILL: &str = "test.table.v1.Overfill";
const TABLE_FULL: &str = "test.table.v1.TableFull";
const ARRIVE: &str = "test.table.v1.Arrive";
const ARRIVED: &str = "test.table.v1.Arrived";
/// The table's one projector.
pub(crate) const SUMMARY: &str = "table-summary";

fn any(type_name: &str) -> Any {
    Any {
        type_url: format!("type.googleapis.com/{type_name}"),
        value: Default::default(),
    }
}

/// The table: `Seat` is one `Seated`, `Wait` nothing, anything else refused `TableFull`;
/// a fact is one `Arrived`.
struct Table;

impl CommandHandlerService for Table {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            let sent = (req.command.as_ref())
                .and_then(|book| book.page.as_ref())
                .and_then(|page| page.payload.as_ref())
                .and_then(|any| any.type_url.rsplit('/').next());
            let accepted = |events| {
                cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events,
                    state: None,
                    outputs: Vec::new(),
                    causes: Vec::new(),
                })
            };
            let answer = match sent {
                Some(SEAT) => accepted(vec![any(SEATED)]),
                Some(WAIT) => accepted(Vec::new()),
                _ => cpb::handle_response::Answer::Refused(any(TABLE_FULL)),
            };
            Ok(cpb::HandleResponse {
                answer: Some(answer),
                rules_version: "table-1".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::RecordResponse {
                accepted: Some(cpb::Accepted {
                    events: vec![any(ARRIVED)],
                    state: None,
                    outputs: Vec::new(),
                    causes: Vec::new(),
                }),
                rules_version: "table-1".to_string(),
            })
        })
    }
}

/// The table's summary: a projector of `table` that projects nothing.
struct Summary;

impl ProjectorService for Summary {
    fn project<'a>(
        &'a self,
        _: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move { Ok(cpb::ProjectResponse::default()) })
    }
}

impl Summary {
    fn name(&self) -> &str {
        SUMMARY
    }
}

/// The table's descriptor, as an aggregate named `aggregate`.
fn descriptor_of(aggregate: &str) -> ComponentDescriptor {
    ComponentDescriptor {
        name: "Table".to_string(),
        rules_version: "table-1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: aggregate.to_string(),
            state: Some(StateDescriptor {
                type_name: "test.table.v1.State".to_string(),
            }),
            // Each input lists what it records: an empty emits records
            // nothing (decision 14.146).
            commands: vec![
                CommandDescriptor {
                    type_name: OVERFILL.to_string(),
                    refuses: vec![TABLE_FULL.to_string()],
                    ..CommandDescriptor::default()
                },
                CommandDescriptor {
                    type_name: WAIT.to_string(),
                    ..CommandDescriptor::default()
                },
                CommandDescriptor {
                    type_name: SEAT.to_string(),
                    emits: vec![SEATED.to_string()],
                    ..CommandDescriptor::default()
                },
            ],
            // Its events, its current types: what an upcaster's chain
            // ends in (decision 14.155), a split's second part among them.
            events: [SEATED, GREETED, ARRIVED]
                .map(|type_name| EventDescriptor {
                    type_name: type_name.to_string(),
                    commutes_with: Vec::new(),
                })
                .to_vec(),
            facts: vec![FactDescriptor {
                type_name: ARRIVE.to_string(),
                emits: vec![ARRIVED.to_string()],
                root: None,
            }],
        })),
    }
}

/// The summary projector's descriptor, as its proto would generate it:
/// its name its own, of `aggregates`.
fn summary_descriptor(aggregates: &[&str]) -> ComponentDescriptor {
    ComponentDescriptor {
        name: Summary.name().to_string(),
        rules_version: "v1".to_string(),
        kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
            input_aggregates: aggregates.iter().map(|a| a.to_string()).collect(),
            accepts_resequenced: false,
            keeps_position: false,
            per_call: 0,
        })),
    }
}

pub(crate) type TableApp = App<Arc<MemoryStore>>;

/// The table and its projector, registered.
pub(crate) fn table_registry() -> Registry {
    tables(&[AGGREGATE])
}

/// The table under each of `aggregates`' names, and its projector of them
/// all, registered.
pub(crate) fn tables(aggregates: &[&str]) -> Registry {
    let mut registry = Registry::new();
    for aggregate in aggregates {
        registry
            .command_handler(aggregate, Table, descriptor_of(aggregate))
            .expect("registers");
    }
    registry
        .described_projector(summary_descriptor(aggregates), Summary)
        .expect("registers");
    registry
}

/// The table on `store`, exposed to loopback, with its projector.
pub(crate) async fn table_app(store: MemoryStore) -> Arc<TableApp> {
    app_on(store, table_registry()).await
}

/// The application of `registry` on `store`, the table exposed to
/// loopback.
pub(crate) async fn app_on(store: MemoryStore, registry: Registry) -> Arc<TableApp> {
    let app = App::builder(Arc::new(store), registry)
        .spawn_on(Arc::new(TokioSpawn::current()))
        .exposed(Exposure::new([(AGGREGATE, Reach::Loopback)]))
        .start()
        .await
        .expect("the app starts");
    Arc::new(app)
}

/// `app` served, sampled from `Samples` at 1_700_000_000; the samples.
pub(crate) fn served(app: Arc<TableApp>) -> (ServedApp<Arc<MemoryStore>>, Arc<Mutex<Samples>>) {
    let samples = Arc::new(Mutex::new(Samples::starting_at(1_700_000_000)));
    let taken = Arc::clone(&samples);
    let served = ServedApp::new(app, move || taken.lock().unwrap().next_sample());
    (served, samples)
}

pub(crate) fn cover(n: u8) -> Cover {
    Cover {
        aggregate: AGGREGATE.to_string(),
        root: Some(Uuid::from_bytes([n; 16])),
        edition: None,
    }
}

pub(crate) fn command(n: u8, type_name: &str) -> CommandBook {
    CommandBook {
        cover: Some(cover(n)),
        page: Some(CommandPage {
            payload: Some(any(type_name)),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            command_id: Some(Uuid::from_bytes([n; 16])),
            ..CommandPage::default()
        }),
    }
}

pub(crate) fn fact(n: u8) -> ReferenceBook {
    ReferenceBook {
        cover: Some(cover(n)),
        page: Some(FactPage {
            payload: Some(any(ARRIVE)),
            provenance: Some(fact_page::Provenance::External(FactOrigin {
                external_id: format!("arrival-{n}"),
                description: "a test".to_string(),
            })),
            ..FactPage::default()
        }),
    }
}

/// The payload type names of `pages`.
fn types(pages: &[EventPage]) -> Vec<String> {
    pages
        .iter()
        .filter_map(|page| match &page.body {
            Some(event_page::Body::Event(any)) => Some(any.type_url.clone()),
            _ => None,
        })
        .collect()
}

/// Why: a command reaches the application's kernel through the edge and is
/// answered as `Handle` answers: accepted with the addressed stream's
/// events (persisted, applied), or refused with the aggregate's typed
/// refusal, nothing written.
#[tokio::test(flavor = "multi_thread")]
async fn a_command_is_handled_by_the_app_accepted_or_refused() {
    let app = table_app(MemoryStore::new()).await;
    let (served, _) = served(Arc::clone(&app));

    let accepted = served.handle(command(1, SEAT)).await.expect("handled");
    let Answer::Accepted(answered) = accepted else {
        panic!("accepted: {accepted:?}")
    };
    assert_eq!(answered.delivery, DeliveryOutcome::Applied);
    let events = answered.events.expect("the stream's events");
    assert_eq!(events.cover, Some(cover(1)));
    assert_eq!(types(&events.pages), [any(SEATED).type_url]);
    assert_eq!(
        types(&app.events(&cover(1)).await.unwrap()),
        [any(SEATED).type_url]
    );

    let refused = served.handle(command(2, OVERFILL)).await.expect("answered");
    assert_eq!(refused, Answer::Refused(any(TABLE_FULL)));
    assert!(app.events(&cover(2)).await.unwrap().is_empty());
}

/// Why: a fact reaches the application's kernel through the edge and is
/// answered accepted with the stream's events, recorded once.
#[tokio::test(flavor = "multi_thread")]
async fn a_fact_is_recorded_by_the_app() {
    let app = table_app(MemoryStore::new()).await;
    let (served, _) = served(Arc::clone(&app));
    let answered = served.record(fact(3)).await.expect("recorded");
    assert_eq!(answered.delivery, DeliveryOutcome::Applied);
    let events = answered.events.expect("the stream's events");
    assert_eq!(types(&events.pages), [any(ARRIVED).type_url]);
    let again = served.record(fact(3)).await.expect("again");
    assert_eq!(again.delivery, DeliveryOutcome::Duplicate);
    assert_eq!(app.events(&cover(3)).await.unwrap().len(), 1);
}

/// Why: who may reach an aggregate is configured once, so the edge asks the
/// App's own exposure; and an aggregate it refuses is answered exactly as
/// the App answers one that is not registered (the kernel's unknown
/// aggregate).
#[tokio::test(flavor = "multi_thread")]
async fn the_edge_asks_the_apps_exposure_and_refuses_as_the_app_does() {
    let app = table_app(MemoryStore::new()).await;
    let (served, _) = served(Arc::clone(&app));
    assert_eq!(served.exposure(), app.exposure());
    assert_eq!(
        app.exposure(),
        &Exposure::new([(AGGREGATE, Reach::Loopback)])
    );

    let mut elsewhere = command(4, SEAT);
    elsewhere.cover.as_mut().unwrap().aggregate = "elsewhere".to_string();
    let sampled = Samples::starting_at(0).next_sample();
    let unknown = app.handle(elsewhere, &sampled).await.unwrap_err();
    assert_eq!(served.unknown_aggregate("elsewhere"), failed(&unknown));
}

/// Why: a decision may record nothing (a command already met), and its
/// caller is answered as for any other: applied, with the stream it
/// addressed, empty.
#[tokio::test(flavor = "multi_thread")]
async fn a_decision_with_no_events_answers_the_addressed_stream_empty() {
    let (served, _) = served(table_app(MemoryStore::new()).await);
    let answered = served.handle(command(5, WAIT)).await.expect("handled");
    let Answer::Accepted(answered) = answered else {
        panic!("accepted: {answered:?}")
    };
    assert_eq!(answered.delivery, DeliveryOutcome::Applied);
    let empty = EventBook {
        cover: Some(cover(5)),
        ..EventBook::default()
    };
    assert_eq!(answered.events, Some(empty));
}

/// Why: a failure downstream of the input (a policy step's) keeps its own
/// code, under the status its recovery names.
#[test]
fn a_downstream_failure_is_its_own_code_under_its_recovery() {
    let failure = Failure::Downstream(Box::new(angzarr_embedded::Downstream {
        path: Vec::new(),
        error: StepError::Kernel(KernelError::UnregisteredAggregate {
            aggregate: "player".to_string(),
        }),
        dead_letters: Vec::new(),
    }));
    let answered = failed(&failure);
    assert_eq!(answered.code, Code::Internal);
    assert_eq!(
        answered.key,
        angzarr_embedded::coded_diagnostic::Diagnostic::code(&failure)
    );
}

/// Stream `root` of the table forked into `edition`.
fn fork(store: &MemoryStore, root: u8, edition: &'static str) -> StreamRef<'static> {
    use angzarr_embedded::testing::Ready as _;
    let forked = StreamRef {
        aggregate: AGGREGATE,
        root: angzarr_embedded::angzarr_ports::Uuid::from_bytes([root; 16]),
        edition: Some(edition),
    };
    let created = EventPage {
        sequence: Some(Sequence::at(0)),
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(EditionCreated { parent: None })),
        })),
        meta: None,
    };
    store
        .write(Write::append(AGGREGATE, forked, 0, &[created]))
        .ready()
        .expect("forked");
    forked
}

/// The `EditionEnded` pages of `stream`.
fn ended(store: &MemoryStore, stream: StreamRef<'_>) -> Vec<EventPage> {
    use angzarr_embedded::angzarr_ports::EventRead;
    use angzarr_embedded::testing::Ready as _;
    let read = EventRead::read(store, stream, 0, None)
        .ready()
        .expect("read");
    read.pages.into_iter().filter(is_ended).collect()
}

/// Why: EndEdition through the edge is the App's (decision 14.129): every
/// forked stream of the edition ended once, stamped with a sample taken
/// for that call; again, none, and no failure. An unknown edition is
/// NOT_FOUND (C-1055) and an empty name the caller's to fix.
#[tokio::test(flavor = "multi_thread")]
async fn end_edition_is_the_apps_sampled_afresh_each_call() {
    let store = MemoryStore::new();
    let (one, two) = (fork(&store, 1, "what-if"), fork(&store, 2, "what-if"));
    let other = fork(&store, 3, "elsewhere");
    let (served, samples) = served(table_app(store.clone()).await);

    served
        .end_edition("what-if".to_string())
        .await
        .expect("ended");
    for stream in [one, two] {
        let pages = ended(&store, stream);
        assert_eq!(pages.len(), 1, "{stream:?}");
        let meta = pages[0].meta.clone().unwrap_or_default();
        assert_eq!(meta.recorded_at.map(|t| t.seconds), Some(1_700_000_001));
        assert_eq!(meta.correlation_id, Some(Samples::command_id(1)));
    }
    assert!(ended(&store, other).is_empty(), "another edition untouched");
    served
        .end_edition("what-if".to_string())
        .await
        .expect("again");
    assert_eq!(ended(&store, one).len(), 1, "never ended twice");

    let unknown = served.end_edition("never".to_string()).await;
    assert_eq!(unknown.map_err(|c| c.code), Err(Code::NotFound));
    let empty = served.end_edition(String::new()).await;
    assert_eq!(empty.map_err(|c| c.code), Err(Code::InvalidArgument));
    let taken = samples.lock().unwrap().next_sample();
    assert_eq!(taken.now.seconds, 1_700_000_005, "one sample per call");
}

/// The projectors `projections` name, in order.
fn projectors(projections: &[angzarr_embedded::v1::Projection]) -> Vec<&str> {
    projections.iter().map(|p| p.projector.as_str()).collect()
}

/// Why: HandleSync is served (decision 14.121): handled as Handle, and
/// answered once each named projector has projected the events, one
/// projection per name (a name listed twice waited for once); a refused
/// command waits for nothing; naming none is INVALID_ARGUMENT
/// ANGZARR_REASON_SYNC_NO_PROJECTORS before anything runs (14.107).
#[tokio::test(flavor = "multi_thread")]
async fn handle_sync_answers_the_named_projectors_projections() {
    let app = table_app(MemoryStore::new()).await;
    let (served, _) = served(Arc::clone(&app));
    let twice = vec![SUMMARY.to_string(), SUMMARY.to_string()];

    let answer = served.handle_sync(command(1, SEAT), twice.clone()).await;
    let Answer::Accepted(synced) = answer.expect("handled") else {
        panic!("accepted")
    };
    assert_eq!(synced.answered.delivery, DeliveryOutcome::Applied);
    let events = synced.answered.events.expect("the stream's events");
    assert_eq!(types(&events.pages), [any(SEATED).type_url]);
    assert_eq!(projectors(&synced.projections), [SUMMARY]);

    let refused = served.handle_sync(command(2, OVERFILL), twice).await;
    assert_eq!(refused.expect("answered"), Answer::Refused(any(TABLE_FULL)));

    let none = served.handle_sync(command(3, SEAT), Vec::new()).await;
    let none = none.expect_err("no projector named");
    assert_eq!(none.code, Code::InvalidArgument);
    assert_eq!(none.key, "ANGZARR_REASON_SYNC_NO_PROJECTORS");
    assert!(app.events(&cover(3)).await.unwrap().is_empty());
}

/// Why: RecordSync is served: recorded as Record, and answered with the
/// named projectors' projections.
#[tokio::test(flavor = "multi_thread")]
async fn record_sync_answers_the_named_projectors_projections() {
    let app = table_app(MemoryStore::new()).await;
    let (served, _) = served(Arc::clone(&app));
    let synced = served
        .record_sync(fact(4), vec![SUMMARY.to_string()])
        .await
        .expect("recorded");
    assert_eq!(synced.answered.delivery, DeliveryOutcome::Applied);
    let events = synced.answered.events.expect("the stream's events");
    assert_eq!(types(&events.pages), [any(ARRIVED).type_url]);
    assert_eq!(projectors(&synced.projections), [SUMMARY]);
}
