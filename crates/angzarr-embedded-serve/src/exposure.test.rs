//! Who may reach an aggregate, asked of every edge: one table (the
//! aggregate, where the call arrived, the answer) run over every call an
//! embedded application is served through.
//!
//! The rule: an aggregate not served as far as the call arrived is
//! answered exactly as one that is served and is not there, so a caller
//! learns nothing from the answer; and a caller outside its scope is
//! refused, naming the operation alone.

use angzarr_proto::time::TimeLimit;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::{
    Allowlist, Arrival, BodyKind, Credential, Exposure, Gate, Principal, Reach, ReadOp,
    Unauthenticated,
};
use angzarr_coordinator_grpc::{Edge, Follow, ServedReads};
use angzarr_embedded::angzarr_ports::{BoxFuture, EventStore, StreamRef, Time, Timestamp, Write};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{event_page, Cover, EventBook, EventPage, Sequence, Uuid};
use angzarr_embedded::Any;
use angzarr_embedded_host::{config, App, AppBuilder, Configured, Host, TokioSpawn, TokioTime};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_server::CommandHandlerCoordinatorService as _;
use angzarr_proto_transport_distributed::v1::event_query_service_server::EventQueryService as _;
use angzarr_proto_transport_distributed::v1::event_stream_service_server::EventStreamService as _;
use angzarr_proto_transport_distributed::v1::{
    subscribe_request, AggregateFrom, HandleSyncRequest, ListStreamsRequest, Query,
    RecordSyncRequest, StreamFrom, SubscribeRequest,
};
use tokio::sync::watch;
use tonic::codegen::tokio_stream::StreamExt as _;
use tonic::{Code, Request, Status};

use crate::served::tests::{command, fact, register, tables, TableApp, SUMMARY};
use crate::ServedApp;

/// Exposed to the network, to this machine, to nobody; one nobody ever
/// named; and one exposed to the network that is not registered. The
/// names are of one length, so two answers differ in the name alone.
const PUBLIC: &str = "public";
const INSIDE: &str = "inside";
const HIDDEN: &str = "hidden";
const NOBODY: &str = "nobody";
const ABSENT: &str = "absent";

/// How an aggregate is answered to a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    /// It is there: the call reaches it.
    There,
    /// It is not there: as an aggregate that is served and that nobody
    /// registered.
    NotThere,
}
use Answer::{NotThere, There};

/// The table: the aggregate, where the call arrived, whether the exposure
/// admits it, and its answer. The last two differ for [`ABSENT`] alone,
/// which is what every other `NotThere` must be indistinguishable from.
const TABLE: [(&str, Arrival, bool, Answer); 10] = [
    (PUBLIC, Arrival::Loopback, true, There),
    (PUBLIC, Arrival::Ip, true, There),
    (INSIDE, Arrival::Loopback, true, There),
    (INSIDE, Arrival::Ip, false, NotThere),
    (HIDDEN, Arrival::Loopback, false, NotThere),
    (HIDDEN, Arrival::Ip, false, NotThere),
    (NOBODY, Arrival::Loopback, false, NotThere),
    (NOBODY, Arrival::Ip, false, NotThere),
    (ABSENT, Arrival::Loopback, true, NotThere),
    (ABSENT, Arrival::Ip, true, NotThere),
];

/// The application's exposure.
fn exposure() -> Exposure {
    Exposure::new([
        (PUBLIC, Reach::Ip),
        (INSIDE, Reach::Loopback),
        (HIDDEN, Reach::None),
        (ABSENT, Reach::Ip),
    ])
}

/// Every call that names an aggregate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
    Handle,
    HandleSync,
    Record,
    RecordSync,
    GetEvents,
    ListStreams,
    SubscribeStream,
    SubscribeAggregate,
}

const CALLS: [Call; 8] = [
    Call::Handle,
    Call::HandleSync,
    Call::Record,
    Call::RecordSync,
    Call::GetEvents,
    Call::ListStreams,
    Call::SubscribeStream,
    Call::SubscribeAggregate,
];

impl Call {
    /// Whether it writes: an input, not a read.
    fn is_input(self) -> bool {
        matches!(
            self,
            Call::Handle | Call::HandleSync | Call::Record | Call::RecordSync
        )
    }

    /// Whether it names one stream, which its caller must own; the others
    /// answer the streams they find, less those the caller does not own.
    fn names_a_stream(self) -> bool {
        self.is_input() || matches!(self, Call::GetEvents | Call::SubscribeStream)
    }
}

/// How long a subscription goes without asking whether its caller is good.
const ASKED: Duration = Duration::from_millis(1);

/// The host's time, which counts the spans of [`ASKED`] a subscription begins:
/// it begins one each time it has asked whether its caller is good, and then
/// sends what it has been told of. So by the second that begins after a commit,
/// whatever it sends of it is sent.
struct Rounds(watch::Sender<usize>, TokioTime);

impl Time for Rounds {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        if after == ASKED {
            self.0.send_modify(|begun| *begun += 1);
        }
        self.1.sleep(after)
    }

    fn now(&self) -> Timestamp {
        self.1.now()
    }

    fn steady(&self) -> Duration {
        self.1.steady()
    }

    fn draw(&self) -> f64 {
        self.1.draw()
    }
}

/// A gate of one principal, allowed `allowlist`, owning the streams whose
/// root starts below 100; no longer good once `revoked`.
struct Scoped {
    allowlist: Allowlist,
    revoked: Arc<AtomicBool>,
}

impl Gate for Scoped {
    type Identity = ();

    fn identify<'a>(
        &'a self,
        _arrival: Arrival,
        _credential: Option<&'a Credential>,
    ) -> BoxFuture<'a, Result<Principal<()>, Unauthenticated>> {
        let allowlist = self.allowlist.clone();
        Box::pin(async move { Ok(Principal::new((), allowlist)) })
    }

    fn owns(&self, _identity: &(), cover: &Cover) -> bool {
        let first = cover.root.as_ref().and_then(|root| root.value.first());
        first.is_none_or(|first| *first < 100)
    }

    fn still_valid<'a>(&'a self, _identity: &'a ()) -> BoxFuture<'a, bool> {
        Box::pin(async move { !self.revoked.load(Ordering::SeqCst) })
    }
}

/// The application's edge, its caller's scope, and the application.
struct Subject {
    edge: Edge<ServedApp<Arc<MemoryStore>>, ServedReads<MemoryStore>, Scoped>,
    app: Arc<TableApp>,
    store: MemoryStore,
    revoked: Arc<AtomicBool>,
    /// How many spans subscriptions have begun ([`Rounds`]).
    rounds: watch::Receiver<usize>,
    /// How many events the host has committed for a subscription to be sent.
    by_host: AtomicUsize,
    /// The last input's number: each input is a new one, to a new stream.
    inputs: AtomicU8,
}

/// Everything the table's calls ask.
fn everything() -> Allowlist {
    Allowlist::none()
        .send(BodyKind::Command, "type.googleapis.com/test.table.v1.Seat")
        .send(BodyKind::Fact, "type.googleapis.com/test.table.v1.Arrive")
        .read(ReadOp::Events)
        .read(ReadOp::ListStreams)
        .read(ReadOp::Subscribe)
}

/// The application of [`exposure`], its edge behind a gate that allows
/// `allowlist`: each registered aggregate holds one event in stream 1.
async fn subject(allowlist: Allowlist) -> Subject {
    let store = MemoryStore::new();
    let app = App::builder(
        Arc::new(store.clone()),
        tables(&[PUBLIC, INSIDE, HIDDEN]),
        TokioTime::new(),
    );
    subject_of(app.exposed(exposure()), store, allowlist).await
}

/// The application that `app` starts on `store`, its edge behind a gate that
/// allows `allowlist`, as [`subject`]'s.
async fn subject_of(
    app: AppBuilder<Arc<MemoryStore>>,
    store: MemoryStore,
    allowlist: Allowlist,
) -> Subject {
    let app = app.spawn_on(Arc::new(TokioSpawn::current())).start().await;
    let app = Arc::new(app.expect("the app starts"));
    for aggregate in [PUBLIC, INSIDE, HIDDEN] {
        let mut book = command(1, "test.table.v1.Seat");
        name(&mut book.cover, aggregate);
        (app.handle(book).await).expect("the host's own call");
    }
    let revoked = Arc::new(AtomicBool::new(false));
    let gate = Scoped {
        allowlist,
        revoked: Arc::clone(&revoked),
    };
    let (begun, rounds) = watch::channel(0);
    let reads = crate::reads(store.clone(), app.exposure().clone(), &app);
    let edge = crate::edge(
        ServedApp::new(Arc::clone(&app)),
        reads,
        gate,
        Arc::new(TokioSpawn::current()),
        Arc::new(Rounds(begun, TokioTime::new())),
    )
    .with_follow(Follow {
        revalidate: TimeLimit::from(ASKED).into(),
        ..Follow::DEFAULT
    });
    Subject {
        edge,
        app,
        store,
        revoked,
        rounds,
        by_host: AtomicUsize::new(0),
        inputs: AtomicU8::new(1),
    }
}

fn name(cover: &mut Option<Cover>, aggregate: &str) {
    cover.as_mut().expect("a cover").aggregate = aggregate.to_string();
}

/// `message`, arrived from `arrival` as its listener declares it.
fn arrived<T>(message: T, arrival: Arrival) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(arrival);
    request
}

/// A call's answer as its caller sees it, whole, with the aggregate it
/// named left out.
#[derive(Clone, Debug, PartialEq)]
enum Seen {
    /// The books or streams it was answered.
    Books(Vec<String>),
    /// The status it failed under: its code, message and details.
    Failed(Code, String, String),
}

fn failed(status: &Status, aggregate: &str) -> Seen {
    let details = String::from_utf8_lossy(status.details()).into_owned();
    Seen::Failed(
        status.code(),
        status.message().replace(aggregate, "<it>"),
        details.replace(aggregate, "<it>"),
    )
}

fn books(books: Vec<EventBook>, aggregate: &str) -> Seen {
    let shown = |book: EventBook| format!("{book:?}").replace(aggregate, "<it>");
    Seen::Books(books.into_iter().map(shown).collect())
}

impl Subject {
    /// `call`, to `aggregate`, arrived from `arrival`: a read of its stream
    /// 1, an input to a stream of its own.
    async fn ask(&self, call: Call, aggregate: &str, arrival: Arrival) -> Seen {
        let n = self.inputs.fetch_add(1, Ordering::SeqCst) + 1;
        let n = if call.is_input() { n } else { 1 };
        self.ask_of(call, aggregate, arrival, n).await
    }

    /// `call`, to `aggregate`'s stream `n`, an input numbered `n`.
    async fn ask_of(&self, call: Call, aggregate: &str, arrival: Arrival, n: u8) -> Seen {
        match self.answer(call, aggregate, arrival, n).await {
            Ok(answered) => books(answered, aggregate),
            Err(status) => failed(&status, aggregate),
        }
    }

    async fn answer(
        &self,
        call: Call,
        aggregate: &str,
        arrival: Arrival,
        n: u8,
    ) -> Result<Vec<EventBook>, Status> {
        let mut seat = command(n, "test.table.v1.Seat");
        name(&mut seat.cover, aggregate);
        let mut arrive = fact(n);
        name(&mut arrive.cover, aggregate);
        let stream = Cover {
            aggregate: aggregate.to_string(),
            root: Some(Uuid::from_bytes([n; 16])),
            edition: None,
        };
        let edge = &self.edge;
        match call {
            Call::Handle => {
                edge.handle(arrived(seat, arrival)).await?;
                Ok(Vec::new())
            }
            Call::HandleSync => {
                let request = HandleSyncRequest {
                    command: Some(seat),
                    handlers: vec![SUMMARY.to_string()],
                };
                edge.handle_sync(arrived(request, arrival)).await?;
                Ok(Vec::new())
            }
            Call::Record => {
                edge.record(arrived(arrive, arrival)).await?;
                Ok(Vec::new())
            }
            Call::RecordSync => {
                let request = RecordSyncRequest {
                    fact: Some(arrive),
                    handlers: vec![SUMMARY.to_string()],
                };
                edge.record_sync(arrived(request, arrival)).await?;
                Ok(Vec::new())
            }
            Call::GetEvents => {
                let query = Query {
                    cover: Some(stream),
                    ..Query::default()
                };
                let answered = edge.get_events(arrived(query, arrival)).await?;
                answered.into_inner().collect().await
            }
            Call::ListStreams => {
                let request = ListStreamsRequest {
                    aggregate: Some(aggregate.to_string()),
                };
                let answered = edge.list_streams(arrived(request, arrival)).await?;
                let heads: Result<Vec<_>, Status> = answered.into_inner().collect().await;
                let book = |head: angzarr_proto_transport_distributed::v1::StreamHead| EventBook {
                    cover: head.cover,
                    next_sequence: head
                        .last_sequence
                        .map(|last| Sequence::at(last.sequence + 1)),
                    ..EventBook::default()
                };
                Ok(heads?.into_iter().map(book).collect())
            }
            Call::SubscribeStream => {
                let from = StreamFrom {
                    cover: Some(stream.clone()),
                };
                let target = subscribe_request::Target::Stream(from);
                self.followed(target, arrival, &stream).await
            }
            Call::SubscribeAggregate => {
                let from = AggregateFrom {
                    aggregate: aggregate.to_string(),
                };
                let target = subscribe_request::Target::Aggregate(from);
                self.followed(target, arrival, &stream).await
            }
        }
    }

    /// What a subscription to `target` is sent of one event the host commits
    /// to `stream` while it is open, if the application has its aggregate. Its
    /// caller is revoked once it has been sent whatever it is sent of it
    /// ([`Rounds`]), which ends it.
    async fn followed(
        &self,
        target: subscribe_request::Target,
        arrival: Arrival,
        stream: &Cover,
    ) -> Result<Vec<EventBook>, Status> {
        let request = SubscribeRequest {
            target: Some(target),
        };
        let subscribed = self.edge.subscribe(arrived(request, arrival)).await?;
        self.commits(stream).await;
        let mut rounds = self.rounds.clone();
        let after = *rounds.borrow() + 2;
        let asked = rounds.wait_for(|begun| *begun >= after).await;
        asked.expect("the edge lives");
        self.revoked.store(true, Ordering::SeqCst);
        let mut sent = Vec::new();
        let mut books = subscribed.into_inner();
        let ended = loop {
            match books.next().await {
                Some(Ok(answer)) => sent.extend(crate::tests::events(answer)),
                Some(Err(status)) => break status.code(),
                None => panic!("a subscription ends with why"),
            }
        };
        assert_eq!(ended, Code::Unauthenticated);
        self.revoked.store(false, Ordering::SeqCst);
        Ok(sent)
    }

    /// The host commits one event to `stream`, if the application has its
    /// aggregate.
    async fn commits(&self, stream: &Cover) {
        if ![PUBLIC, INSIDE, HIDDEN].contains(&stream.aggregate.as_str()) {
            return;
        }
        let stream = StreamRef::try_from(stream).expect("a stream");
        let head = EventStore::head(&self.store, stream).await.expect("read");
        let page = EventPage {
            sequence: Some(Sequence::at(head.next_sequence)),
            body: Some(event_page::Body::Event(Any::default())),
            meta: None,
            serialization: None,
        };
        let pages = [page];
        let append = Write::append("host", stream, head.next_sequence, &pages);
        self.store.write(append).await.expect("committed");
        self.by_host.fetch_add(1, Ordering::SeqCst);
    }

    /// The events that calls wrote to the three aggregates the application
    /// registers: what the host committed aside, those of each stream these
    /// tests write to.
    async fn written(&self) -> usize {
        let mut events = 0;
        for aggregate in [PUBLIC, INSIDE, HIDDEN] {
            for n in 1..=u8::MAX {
                let mut cover = command(n, "").cover;
                name(&mut cover, aggregate);
                let held = self.app.events(&cover.unwrap()).await;
                events += held.expect("read").len();
            }
        }
        events - self.by_host.load(Ordering::SeqCst)
    }
}

/// Why: who may reach an aggregate is one decision, the exposure's, and an
/// edge that decided for itself could let the network reach what is served
/// to this machine. Every call, on every row of the table, reaches the
/// aggregate or answers as for one that is not there; an input that is
/// answered so has written nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_edge_answers_the_table() {
    let subject = subject(everything()).await;
    for call in CALLS {
        let not_there = subject.ask(call, ABSENT, Arrival::Loopback).await;
        for (aggregate, arrival, admitted, answer) in TABLE {
            assert_eq!(
                exposure().admits(aggregate, arrival).is_ok(),
                admitted,
                "{aggregate} from {arrival:?}"
            );
            let before = subject.written().await;
            let seen = subject.ask(call, aggregate, arrival).await;
            let wrote = subject.written().await - before;
            let row = format!("{call:?} of {aggregate} from {arrival:?}");
            match answer {
                There => assert_ne!(seen, not_there, "{row}"),
                NotThere => assert_eq!(seen, not_there, "{row}"),
            }
            let writes = call.is_input() && answer == There;
            assert_eq!(wrote, usize::from(writes), "{row}");
            assert!(
                answer == NotThere || !matches!(seen, Seen::Failed(..)),
                "{row}: {seen:?}"
            );
        }
    }
}

/// Why: a host writes an entry for a component, and a caller names an aggregate.
/// Here each component is named like an aggregate that another owns, one that is
/// to be reached otherwise, so an entry taken for the aggregate it is named like
/// opens a hidden one to the network. Every call and every listing reaches what
/// the entries of the owners say, and no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_configured_component_opens_the_aggregate_it_owns() {
    let text = config::stamped(&format!(
        "component:\n\
         - {{name: {HIDDEN}, kind: aggregate, language: rust, expose: ip}}\n\
         - {{name: {PUBLIC}, kind: aggregate, language: rust, expose: loopback}}\n\
         - {{name: {INSIDE}, kind: aggregate, language: rust, expose: none}}\n\
         - {{name: {SUMMARY}, kind: projector, language: rust}}\n"
    ));
    let config = config::parse(&text, "angzarr.yaml").expect("a config");
    let owners = [(HIDDEN, PUBLIC), (PUBLIC, INSIDE), (INSIDE, HIDDEN)];
    let languages = config::Languages::builtin();
    let app = Configured::of(
        &config,
        &languages,
        Host::none(),
        |registry: &mut angzarr_embedded::Registry| register(registry, &owners),
    );
    let store = MemoryStore::new();
    let app = (app.await.expect("it is as its config says"))
        .stores(Arc::new(store.clone()), TokioTime::new());
    let subject = subject_of(app, store, everything()).await;
    for call in CALLS {
        let not_there = subject.ask(call, NOBODY, Arrival::Ip).await;
        for (aggregate, arrival, admitted, _) in TABLE {
            let seen = subject.ask(call, aggregate, arrival).await;
            let there = admitted && aggregate != ABSENT;
            let row = format!("{call:?} of {aggregate} from {arrival:?}: {seen:?}");
            assert_eq!(seen != not_there, there, "{row}");
        }
    }
}

/// Why: a caller that reaches an aggregate may still do there only what it
/// is allowed (uncouth-overbid's third point): a call outside its scope is
/// refused PERMISSION_DENIED naming the operation, whichever aggregate it
/// names, so the refusal says nothing of what is served, and writes
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_caller_allowed_nothing_is_refused_alike_on_every_row() {
    let subject = subject(Allowlist::none()).await;
    let before = subject.written().await;
    for call in CALLS {
        let refused = subject.ask(call, ABSENT, Arrival::Loopback).await;
        assert!(
            matches!(refused, Seen::Failed(Code::PermissionDenied, ..)),
            "{call:?}: {refused:?}"
        );
        for (aggregate, arrival, ..) in TABLE {
            let seen = subject.ask(call, aggregate, arrival).await;
            assert_eq!(seen, refused, "{call:?} of {aggregate} from {arrival:?}");
        }
    }
    assert_eq!(subject.written().await, before, "nothing written");
}

/// Why: a caller owns some streams and not others. A call naming one it
/// does not own is refused PERMISSION_DENIED where the exposure admits it.
/// Where it does not, the aggregate is not there whoever owns the stream:
/// one hidden and one nobody ever named are answered alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_its_caller_does_not_own_is_refused_where_it_is_served() {
    const NOT_OWNED: u8 = 150;
    let subject = subject(everything()).await;
    let before = subject.written().await;
    for call in CALLS.into_iter().filter(|call| call.names_a_stream()) {
        let never_named = (subject.ask_of(call, NOBODY, Arrival::Ip, NOT_OWNED)).await;
        for (aggregate, arrival, admitted, _) in TABLE {
            let seen = subject.ask_of(call, aggregate, arrival, NOT_OWNED).await;
            let row = format!("{call:?} of {aggregate} from {arrival:?}: {seen:?}");
            let refused = matches!(seen, Seen::Failed(Code::PermissionDenied, ..));
            assert_eq!(refused, admitted, "{row}");
            assert!(admitted || seen == never_named, "{row}");
        }
    }
    assert_eq!(subject.written().await, before, "nothing written");
}
