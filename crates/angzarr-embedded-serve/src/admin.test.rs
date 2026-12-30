//! An operator's calls over a real connection: what the wire has them say of
//! what the application did, and that a caller who leaves ends what he asked.

use angzarr_proto::time::WireTime;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;

use angzarr_coordinator_grpc::{BoundEndpoint, Listener, Running, Server};
use angzarr_embedded::angzarr_ports::{BoxFuture, RuntimeStore as _, Suspended, Suspension};
use angzarr_embedded::angzarr_router::cpb::{EventCall, ProjectResponse, ProjectorService};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{Cover, DeleteStreamRequest, EventRef, Uuid};
use angzarr_embedded::{Registry, Remote, Timestamp};
use angzarr_embedded_host::{TokioSpawn, TokioTime};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::{CodedError, Deadline};
use angzarr_proto_status::from_status;
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_grpc::Client;
use angzarr_proto_transport_distributed::v1::dead_letter_queue_service_client::DeadLetterQueueServiceClient;
use angzarr_proto_transport_distributed::v1::delete_stream_response::Outcome as DeleteOutcome;
use angzarr_proto_transport_distributed::v1::end_stream_response::Outcome as EndOutcome;
use angzarr_proto_transport_distributed::v1::readiness_admin_service_client::ReadinessAdminServiceClient;
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_proto_transport_distributed::v1::replayed_dead_letter::Outcome;
use angzarr_proto_transport_distributed::v1::stream_admin_service_client::StreamAdminServiceClient;
use angzarr_proto_transport_distributed::v1::suspension_admin_service_client::SuspensionAdminServiceClient;
use angzarr_proto_transport_distributed::v1::{
    CatchUpBehind, CatchUpOutcome, CatchUpRequest, DiscardDeadLetterRequest, EndStreamRequest,
    GetComponentReadinessRequest, GetRuntimeReadinessRequest, Handled,
    ListComponentReadinessRequest, ListDeadLettersRequest, ReplayDeadLettersRequest,
    ResumeSuspensionRequest, StreamCatchUp, SuspendAggregateRequest, SuspendStreamRequest,
};
use tonic::transport::{Channel, Endpoint};

use super::serve_admin;
use crate::served::tests::{
    app_on, command, cover, descriptor_of, summary_descriptor, table_app, Table, TableApp,
    AGGREGATE, SEAT, SUMMARY,
};

type Admin = ReadinessAdminServiceClient<Channel>;

/// `app`'s operator's calls, served on loopback, and a channel to them.
pub(crate) async fn administered(app: &Arc<TableApp>) -> (Running, Channel) {
    let listener = Listener::tcp("127.0.0.1:0".parse().expect("an address"));
    let (spawn, time) = (Arc::new(TokioSpawn::current()), Arc::new(TokioTime::new()));
    let server = serve_admin(Server::builder(spawn, time).listen(listener), app);
    let running = server.bind().await.expect("bound");
    let [BoundEndpoint::Tcp { addr, .. }] = running.bound().endpoints() else {
        panic!("one TCP endpoint");
    };
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).expect("a uri");
    let channel = endpoint.connect().await.expect("connects");
    (running, channel)
}

fn asks(component: &str, scope: impl Into<Option<Scope>>) -> CatchUpRequest {
    CatchUpRequest {
        component: component.to_string(),
        scope: scope.into(),
    }
}

fn behind(aggregate: Option<&str>) -> Scope {
    let aggregate = aggregate.map(str::to_string);
    Scope::Behind(CatchUpBehind { aggregate })
}

/// Table `n` seated, and all that led to.
async fn seated(app: &TableApp, n: u8) {
    let handled = app.handle(command(n, SEAT)).await;
    handled.expect("seated");
    app.quiet().await;
}

/// Why (C-1216, C-1217): an operator reads on the wire what became of each
/// stream; and a call that finds nothing to do ends, with no answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_backfill_is_answered_stream_by_stream() {
    let app = table_app(MemoryStore::new()).await;
    seated(&app, 1).await;
    seated(&app, 2).await;
    let (_running, channel) = administered(&app).await;
    let mut admin = Admin::new(channel);

    let level = admin.catch_up(asks(SUMMARY, Scope::Stream(cover(1)))).await;
    let mut level = level.expect("answered").into_inner();
    let one: StreamCatchUp = level.message().await.expect("one").expect("one");
    assert_eq!(one.outcome(), CatchUpOutcome::Level);
    assert_eq!((one.cover, one.done, one.total), (Some(cover(1)), 1, 1));
    assert_eq!(level.message().await.expect("its end"), None);

    let none = admin.catch_up(asks(SUMMARY, behind(None))).await;
    let none = none.expect("answered").into_inner().message().await;
    assert_eq!(none.expect("its end"), None, "behind on nothing");
}

/// Why (C-2274): each refusal is the operator's to mend in another way, and
/// only the reason says which. An empty answer would read as done.
#[tokio::test(flavor = "multi_thread")]
async fn a_backfill_that_cannot_be_done_is_refused_with_its_reason() {
    let app = table_app(MemoryStore::new()).await;
    let (_running, channel) = administered(&app).await;
    let mut admin = Admin::new(channel);
    let short = Cover {
        root: Some(Uuid {
            value: vec![1, 2].into(),
        }),
        ..cover(1)
    };
    let invalid = "ANGZARR_REASON_CATCH_UP_REQUEST_INVALID";
    let cases = [
        (
            asks("nobody", behind(None)),
            Code::NotFound,
            "ANGZARR_REASON_COMPONENT_NOT_FOUND",
        ),
        (
            asks(SUMMARY, behind(Some("payment"))),
            Code::FailedPrecondition,
            "ANGZARR_REASON_CATCH_UP_SCOPE_UNREAD",
        ),
        (
            asks("table", behind(None)),
            Code::FailedPrecondition,
            "ANGZARR_REASON_COMPONENT_NOT_EVENT_HANDLER",
        ),
        (
            asks(SUMMARY, Scope::Stream(short)),
            Code::InvalidArgument,
            invalid,
        ),
        (asks(SUMMARY, None), Code::InvalidArgument, invalid),
    ];
    for (request, code, reason) in cases {
        let refused = admin.catch_up(request).await.expect_err(reason);
        let refused = from_status(&refused);
        assert_eq!((refused.code, &*refused.key), (code, reason));
    }
}

/// Why (C-1722): an operator has one stream deleted by its request, on the
/// wire.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_is_deleted_by_a_call() {
    let store = MemoryStore::new();
    let app = table_app(store.clone()).await;
    seated(&app, 1).await;
    let (_running, channel) = administered(&app).await;
    let mut admin = StreamAdminServiceClient::new(channel);
    let request = DeleteStreamRequest {
        stream: Some(cover(1)),
        request_id: Some(Uuid::from_bytes([7; 16])),
        ..DeleteStreamRequest::default()
    };
    let answer = admin.delete_stream(request).await;
    let outcome = answer.expect("answered").into_inner().outcome;
    assert_eq!(outcome, Some(DeleteOutcome::Deleted(Default::default())));
    let events = app.events(&cover(1)).await.expect("read");
    let [mark] = &events[..] else {
        panic!("the mark alone: {events:?}");
    };
    assert!(angzarr_embedded::angzarr_ports::tombstone::is(mark));

    let unnamed = DeleteStreamRequest::default();
    let refused = admin.delete_stream(unnamed).await.expect_err("no stream");
    let refused = from_status(&refused);
    assert_eq!(refused.code, Code::InvalidArgument);
}

/// Why (C-2576): the operator of an application whose store still holds what an
/// aggregate recorded before it moved must not delete there what lives elsewhere.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_of_an_aggregate_that_moved_away_is_not_deleted_by_a_call() {
    let store = MemoryStore::new();
    let before = table_app(store.clone()).await;
    seated(&before, 1).await;
    // Nobody listens there: nothing is asked of it.
    let there = Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
    let there = CommandHandlerCoordinatorServiceClient::new(there);
    let there = Client::new(AGGREGATE, there, Arc::new(TokioTime::new()));
    let mut moved = Registry::new();
    moved.remote(AGGREGATE, Remote::new(there)).unwrap();
    let (_running, channel) = administered(&app_on(store, moved).await).await;
    let request = DeleteStreamRequest {
        stream: Some(cover(1)),
        request_id: Some(Uuid::from_bytes([7; 16])),
        ..DeleteStreamRequest::default()
    };
    let mut admin = StreamAdminServiceClient::new(channel);
    let refused = admin.delete_stream(request).await;
    let refused = from_status(&refused.expect_err("its owner is elsewhere"));
    let unknown = "angzarr-embedded-malformed-unknown-aggregate";
    assert_eq!(
        (refused.code, &*refused.key),
        (Code::InvalidArgument, unknown)
    );
    let kept = before.events(&cover(1)).await.expect("read");
    assert!(!kept
        .iter()
        .any(angzarr_embedded::angzarr_ports::tombstone::is));
}

/// Why (C-1064, C-1537): an operator has one stream ended by its request, on the
/// wire, and is told which event ended it and what the handler that he names made
/// of that; and he is told where there is no such stream, or his request is wrong.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_is_ended_by_a_call() {
    let app = table_app(MemoryStore::new()).await;
    seated(&app, 1).await;
    let (_running, channel) = administered(&app).await;
    let mut admin = StreamAdminServiceClient::new(channel);
    let request = |table| EndStreamRequest {
        stream: Some(cover(table)),
        request_id: Some(Uuid::from_bytes([7; 16])),
        handlers: vec![SUMMARY.to_string()],
        ..EndStreamRequest::default()
    };
    let answer = admin.end_stream(request(1)).await;
    let outcome = answer.expect("answered").into_inner().outcome;
    let Some(EndOutcome::Ended(ended)) = outcome else {
        panic!("ended: {outcome:?}");
    };
    let events = app.events(&cover(1)).await.expect("read");
    let last = events.last().expect("an event");
    let end = Some(EventRef {
        stream: Some(cover(1)),
        sequence: last.sequence,
    });
    assert_eq!(ended.end, end);
    let [result] = &ended.results[..] else {
        panic!("the summary's alone: {ended:?}");
    };
    assert_eq!(result.handler, SUMMARY);
    assert!(result.outcome.is_some());

    let never = admin.end_stream(request(9)).await;
    let never = never.expect("answered").into_inner().outcome;
    assert_eq!(never, Some(EndOutcome::NoSuchStream(Default::default())));
    let unnamed = EndStreamRequest::default();
    let refused = admin.end_stream(unnamed).await.expect_err("no stream");
    assert_eq!(from_status(&refused).code, Code::InvalidArgument);
}

/// Why: the server answers for the runtime too, so a host serves one
/// `ReadinessAdminService`, not two of the same name.
#[tokio::test(flavor = "multi_thread")]
async fn the_runtimes_readiness_is_answered_beside_it() {
    let app = table_app(MemoryStore::new()).await;
    let (_running, channel) = administered(&app).await;
    let mut admin = Admin::new(channel);
    let asked = admin.get_runtime_readiness(GetRuntimeReadinessRequest {});
    let readiness = asked.await.expect("answered").into_inner();
    assert_eq!(readiness, app.runtime_readiness());
}

/// The table's summary, which fails until it is mended.
pub(crate) struct Broken(pub(crate) Arc<AtomicBool>);

impl ProjectorService for Broken {
    fn project<'a>(
        &'a self,
        _: &'a EventCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<ProjectResponse, CodedError>> {
        let mended = match self.0.load(SeqCst) {
            true => Ok(ProjectResponse::default()),
            false => Err(CodedError::bug("summary-broken", [])),
        };
        Box::pin(std::future::ready(mended))
    }
}

/// Why (C-1903, C-1176): an operator lets go on, on the wire, a handler that
/// angzarr suspended, and is told where nothing was suspended; his own
/// suspension of a stream or an aggregate is not built, and says so.
#[tokio::test(flavor = "multi_thread")]
async fn a_suspended_handler_is_resumed_by_a_call() {
    let store = MemoryStore::new();
    let app = table_app(store.clone()).await;
    let suspended = Suspended {
        suspension: Suspension::of_handler(SUMMARY),
        since: Default::default(),
    };
    store.suspend(&suspended).await.expect("suspended");
    let (_running, channel) = administered(&app).await;
    let mut admin = SuspensionAdminServiceClient::new(channel);

    let whole = ResumeSuspensionRequest {
        component: SUMMARY.to_string(),
        ..ResumeSuspensionRequest::default()
    };
    let resumed = admin.resume_suspension(whole.clone()).await;
    resumed.expect("it goes on");
    assert_eq!(store.suspensions(SUMMARY).await.expect("read"), []);
    let refused = admin.resume_suspension(whole).await.expect_err("not there");
    let refused = from_status(&refused);
    let not_found = "ANGZARR_REASON_SUSPENSION_NOT_FOUND";
    assert_eq!((refused.code, &*refused.key), (Code::NotFound, not_found));

    let stream = admin.suspend_stream(SuspendStreamRequest::default()).await;
    let whole = admin.suspend_aggregate(SuspendAggregateRequest::default());
    for unbuilt in [stream, whole.await] {
        let unbuilt = unbuilt.expect_err("not built");
        let unbuilt = from_status(&unbuilt);
        let key = "angzarr-coordinator-unimplemented";
        assert_eq!((unbuilt.code, &*unbuilt.key), (Code::Unimplemented, key));
    }
}

/// Why (C-1150, C-1152, C-2290, ruling 529): over the wire an operator learns that
/// a handler is suspended and since when, and that a name is nobody's. The list of
/// all of them is not built, and says so: an empty one would read as "nothing
/// runs".
#[tokio::test(flavor = "multi_thread")]
async fn how_a_component_stands_is_answered_over_the_wire() {
    let store = MemoryStore::new();
    let app = table_app(store.clone()).await;
    let since = Timestamp::constant(36_000, 0);
    let suspended = Suspended {
        suspension: Suspension::of_handler(SUMMARY),
        since,
    };
    store.suspend(&suspended).await.expect("suspended");
    let (_running, channel) = administered(&app).await;
    let mut admin = Admin::new(channel);

    let of = |component: &str| GetComponentReadinessRequest {
        component: component.to_string(),
    };
    let stands = admin.get_component_readiness(of(SUMMARY)).await;
    let stands = stands.expect("answered").into_inner();
    let [suspension] = &stands.suspensions[..] else {
        panic!("one: {stands:?}");
    };
    assert_eq!(suspension.since, Some(WireTime::of(since)));
    let refused = admin.get_component_readiness(of("nobody")).await;
    let refused = from_status(&refused.expect_err("nobody"));
    let not_found = "ANGZARR_REASON_COMPONENT_NOT_FOUND";
    assert_eq!((refused.code, &*refused.key), (Code::NotFound, not_found));

    let listed = admin.list_component_readiness(ListComponentReadinessRequest::default());
    let unbuilt = listed.await.expect_err("not built");
    assert_eq!(unbuilt.code(), tonic::Code::Unimplemented);
}

/// Why (MANAGE-DISCARD-001): an operator throws a dead letter out by the id that the list
/// gave him, and hears that there is none where there is none.
#[tokio::test(flavor = "multi_thread")]
async fn a_dead_letter_is_thrown_out_over_the_wire() {
    let mut registry = Registry::new();
    let table = registry.command_handler("table", Table, descriptor_of("table"));
    table.expect("registers");
    let summary = Broken(Arc::default());
    let summary = registry.described_projector(summary_descriptor(&["table"]), summary);
    summary.expect("registers");
    let app = app_on(MemoryStore::new(), registry).await;
    seated(&app, 1).await;
    let (_running, channel) = administered(&app).await;
    let mut admin = DeadLetterQueueServiceClient::new(channel);
    let reading = admin.clone();
    let listed = async || {
        let mut admin = reading.clone();
        let listed = admin.list_dead_letters(ListDeadLettersRequest::default());
        listed.await.expect("listed").into_inner().dead_letters
    };
    let first = listed().await;
    assert_eq!(first.len(), 1);

    let id = first[0].id;
    let which = |id| DiscardDeadLetterRequest {
        id,
        ..Default::default()
    };
    let thrown_out = admin.discard_dead_letter(which(id));
    thrown_out.await.expect("thrown out");
    assert_eq!(listed().await, []);
    for id in [id, 0, -1] {
        let refused = admin.discard_dead_letter(which(id));
        let refused = from_status(&refused.await.expect_err("there is none"));
        let key = "ANGZARR_REASON_DEAD_LETTER_NOT_FOUND";
        assert_eq!((refused.code, &*refused.key), (Code::NotFound, key));
    }
}

/// Why (C-1900, C-1029, C-1030): what an operator reads on the wire is all he
/// has to decide by: the letter whole, what became of it, and why a call did
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn dead_letters_are_listed_and_put_back_over_the_wire() {
    let mended = Arc::new(AtomicBool::new(false));
    let mut registry = Registry::new();
    let table = registry.command_handler("table", Table, descriptor_of("table"));
    table.expect("registers");
    let summary = Broken(Arc::clone(&mended));
    let summary = registry.described_projector(summary_descriptor(&["table"]), summary);
    summary.expect("registers");
    let app = app_on(MemoryStore::new(), registry).await;
    seated(&app, 1).await;
    let (_running, channel) = administered(&app).await;
    let mut admin = DeadLetterQueueServiceClient::new(channel);

    let listed = admin.list_dead_letters(ListDeadLettersRequest::default());
    let listed = listed.await.expect("listed").into_inner();
    let [letter] = &listed.dead_letters[..] else {
        panic!("one: {listed:?}");
    };
    assert_eq!((&*letter.handler, letter.failures), (SUMMARY, 1));
    let event = letter.rejected_events.as_ref().expect("its event");
    assert_eq!(event.cover, Some(cover(1)));

    mended.store(true, SeqCst);
    let asks = |which| ReplayDeadLettersRequest { which };
    let told = admin.replay_dead_letters(asks(Some(Which::Id(letter.id))));
    let mut told = told.await.expect("answered").into_inner();
    let one = told.message().await.expect("one").expect("one");
    assert_eq!(one.id, letter.id);
    assert_eq!(one.outcome, Some(Outcome::Handled(Handled {})));
    assert_eq!(told.message().await.expect("its end"), None);

    for (which, code) in [
        (Some(Which::Id(letter.id)), Code::NotFound),
        (None, Code::InvalidArgument),
    ] {
        let refused = admin.replay_dead_letters(asks(which)).await;
        assert_eq!(from_status(&refused.expect_err("refused")).code, code);
    }
    let garbage = ListDeadLettersRequest {
        page_token: "garbage".to_string(),
        ..ListDeadLettersRequest::default()
    };
    let refused = admin.list_dead_letters(garbage).await.expect_err("refused");
    let refused = from_status(&refused);
    assert_eq!(refused.key, "ANGZARR_REASON_DEAD_LETTER_QUERY_INVALID");
}
