//! The kernel served: [`serve`] over a loopback listener, called as a
//! remote caller calls it, through each service's client.

use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::{
    Allowlist, Arrival, BodyKind, Credential, Gate, Principal, ReadOp, Unauthenticated,
};
use angzarr_coordinator_grpc::{BoundEndpoint, Listener, Running, Server};
use angzarr_embedded::angzarr_ports::{BoxFuture, EventStore as _, StreamRef, Uuid, Write};
use angzarr_embedded::angzarr_router::cpb::{self, CommandHandlerService};
use angzarr_embedded::testing::{MemoryStore, Ready as _};
use angzarr_embedded::v1::{event_page, Cover, EventBook, EventPage, Sequence};
use angzarr_embedded::{Registry, Spawn};
use angzarr_embedded_host::TokioSpawn;
use angzarr_proto::{payload, CodedError, Deadline};
use angzarr_proto_status::from_status;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
use angzarr_proto_transport_distributed::v1::event_stream_service_client::EventStreamServiceClient;
use angzarr_proto_transport_distributed::v1::{
    query, subscribe_request, HandleSyncRequest, ListStreamsRequest, Query, SequenceRange,
    StreamFrom, SubscribeRequest,
};
use tonic::transport::{Channel, Endpoint};

use super::{edge, reads, serve};
use crate::served::tests::{
    any, app_on, command, descriptor_of, served as served_app, summary_descriptor, table_app,
    table_registry, Summary, TableApp, OVERFILL, SUMMARY, TABLE_FULL, WAIT,
};

/// A gate giving every caller one allowlist, owning every stream.
struct Allowed(Allowlist);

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

fn cover(root: u8) -> Cover {
    crate::served::tests::cover(root)
}

/// The table app on `store` served on loopback (the listener declared
/// loopback, as the table is exposed), its caller given `allowlist`; a
/// channel to it.
async fn served(store: MemoryStore, allowlist: Allowlist) -> (Running, Channel) {
    served_app_of(table_app(store.clone()).await, store, allowlist).await
}

/// `app`, on `store`, served on loopback as [`served`] serves the table
/// app; a channel to it.
pub(crate) async fn served_app_of(
    app: Arc<TableApp>,
    store: MemoryStore,
    allowlist: Allowlist,
) -> (Running, Channel) {
    let read_half = reads(store, app.exposure().clone(), &app);
    let (commands, _) = served_app(app);
    let spawn: Arc<dyn Spawn> = Arc::new(TokioSpawn::current());
    let served = edge(
        commands,
        read_half,
        Allowed(allowlist),
        spawn.clone(),
        Arc::new(angzarr_embedded_host::TokioTime::new()),
    );
    let listener =
        Listener::tcp("127.0.0.1:0".parse().expect("an address")).declare(Arrival::Loopback);
    let running = serve(
        Server::builder(spawn, Arc::new(angzarr_embedded_host::TokioTime::new())).listen(listener),
        served,
    )
    .bind()
    .await
    .expect("bound");
    let addr = match running.bound().endpoints() {
        [BoundEndpoint::Tcp { addr, .. }] => *addr,
        other => panic!("one TCP endpoint: {other:?}"),
    };
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .expect("a uri")
        .connect()
        .await
        .expect("connects");
    (running, channel)
}

pub(crate) fn everything() -> Allowlist {
    Allowlist::none()
        .send(BodyKind::Command, "type.googleapis.com/test.table.v1.Seat")
        .read(ReadOp::Events)
        .read(ReadOp::ListStreams)
        .read(ReadOp::Subscribe)
}

/// Why: the crate is the serving path of an embedded application: one
/// server answers a command through its kernel (Handle), GetEvents and ListStreams from its store, and Subscribe as its
/// kernel commits, to a caller allowed them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_app_is_served_handle_reads_and_subscribe() {
    let (_running, channel) = served(MemoryStore::new(), everything()).await;

    let mut commands = CommandHandlerCoordinatorServiceClient::new(channel.clone());
    let seat = crate::served::tests::command(1, "test.table.v1.Seat");
    commands.handle(seat).await.expect("handled");

    let mut queries = EventQueryServiceClient::new(channel.clone());
    let query = Query {
        cover: Some(cover(1)),
        selection: Some(query::Selection::Range(SequenceRange {
            lower: Some(Sequence::at(0)),
            upper: None,
        })),
    };
    let mut books = queries.get_events(query).await.expect("read").into_inner();
    let book = books.message().await.expect("a book").expect("one");
    assert_eq!(book.pages.len(), 1, "the command's one event");

    let listing = ListStreamsRequest {
        aggregate: Some("table".to_string()),
    };
    let mut heads = queries
        .list_streams(listing)
        .await
        .expect("listed")
        .into_inner();
    let mut listed = Vec::new();
    while let Some(head) = heads.message().await.expect("a stream") {
        listed.push(head.cover.and_then(|cover| cover.root));
    }
    assert!(listed.contains(&cover(1).root), "{listed:?}");

    let mut streams = EventStreamServiceClient::new(channel);
    let subscription = SubscribeRequest {
        target: Some(subscribe_request::Target::Stream(StreamFrom {
            cover: Some(cover(3)),
        })),
    };
    let mut followed = streams
        .subscribe(subscription)
        .await
        .expect("subscribed")
        .into_inner();
    let connected = followed.message().await.expect("open").expect("an answer");
    assert_eq!(events(connected), None, "it is connected");
    let seat = crate::served::tests::command(3, "test.table.v1.Seat");
    commands.handle(seat).await.expect("handled");
    let committed = tokio::time::timeout(Duration::from_secs(60), followed.message())
        .await
        .expect("in time")
        .expect("open")
        .expect("a book");
    let committed = events(committed).expect("a book");
    assert_eq!(committed.pages.len(), 1, "the command's one event");
}

/// The book `answer`, a subscription's, holds: none where it says that it is
/// connected.
pub(crate) fn events(
    answer: angzarr_proto_transport_distributed::v1::SubscribeResponse,
) -> Option<EventBook> {
    use angzarr_proto_transport_distributed::v1::subscribe_response::What;
    match answer.what {
        Some(What::Events(book)) => Some(book),
        _ => None,
    }
}

/// `table` stream 1 in `store` gains a `Seated` in a retired shape,
/// `SeatedV1`, at `sequence`, its head.
fn append_retired_shape(store: &MemoryStore, sequence: u64) {
    let retired = EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(angzarr_embedded::Any {
            type_url: "type.googleapis.com/test.table.v1.SeatedV1".to_string(),
            value: vec![7].into(),
        })),
        meta: None,
    };
    store
        .write(Write::append(
            "table",
            StreamRef::main("table", Uuid::from_bytes([1; 16])),
            sequence,
            &[retired],
        ))
        .ready()
        .expect("written");
}

/// The table app on `store`, its `SeatedV1` brought to `Seated` in process.
async fn upcasting_app(store: MemoryStore) -> Arc<TableApp> {
    let upcaster = angzarr_embedded::Upcaster::new("table-upcaster", "table").on_event(
        "test.table.v1.SeatedV1",
        "test.table.v1.Seated",
        |old| {
            Ok(angzarr_embedded::Any {
                type_url: old.type_url.replace("SeatedV1", "Seated"),
                value: old.value.clone(),
            })
        },
    );
    let mut registry = table_registry();
    registry.upcast_with("table", upcaster).expect("registers");
    app_on(store, registry).await
}

/// The event types of `pages`, in order.
fn types(pages: &[EventPage]) -> Vec<String> {
    (pages.iter())
        .filter_map(|page| match &page.body {
            Some(event_page::Body::Event(event)) => Some(event.type_url.clone()),
            _ => None,
        })
        .collect()
}

/// Why: a remote reader is handed what the application reads, never a
/// shape the store holds from before (upcasting.md §2, C-0585): GetEvents
/// and Subscribe answer a stored `SeatedV1` as `Seated`, through
/// the application's own upcaster. Without it a projector written for the
/// current shape would skip the event and its read model lose it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_and_subscriptions_hand_current_shapes() {
    let store = MemoryStore::new();
    append_retired_shape(&store, 0);
    let app = upcasting_app(store.clone()).await;
    let (_running, channel) = served_app_of(app, store.clone(), everything()).await;
    let current = ["type.googleapis.com/test.table.v1.Seated".to_string()];

    let mut queries = EventQueryServiceClient::new(channel.clone());
    let query = Query {
        cover: Some(cover(1)),
        selection: None,
    };
    let mut books = queries.get_events(query).await.expect("read").into_inner();
    let book = books.message().await.expect("a book").expect("one");
    assert_eq!(types(&book.pages), current, "GetEvents");

    let mut streams = EventStreamServiceClient::new(channel);
    let subscription = SubscribeRequest {
        target: Some(subscribe_request::Target::Stream(StreamFrom {
            cover: Some(cover(1)),
        })),
    };
    let mut followed = streams
        .subscribe(subscription)
        .await
        .expect("subscribed")
        .into_inner();
    let connected = followed.message().await.expect("open").expect("an answer");
    assert_eq!(events(connected), None, "it is connected");
    append_retired_shape(&store, 1);
    let committed = tokio::time::timeout(Duration::from_secs(60), followed.message())
        .await
        .expect("in time")
        .expect("open")
        .expect("a book");
    let committed = events(committed).expect("a book");
    assert_eq!(types(&committed.pages), current, "Subscribe");
}

/// A table that holds each [`WAIT`] until it is let go, and refuses anything
/// else with a refusal that cannot be encoded.
#[derive(Default)]
struct Unwritable {
    begun: tokio::sync::Notify,
    ended: tokio::sync::Notify,
}

impl CommandHandlerService for Unwritable {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            let sent = req.command.as_ref().and_then(|book| book.page.as_ref());
            let sent = sent.and_then(|page| page.payload.as_ref());
            let answer = match sent == Some(&any(WAIT)) {
                true => {
                    self.begun.notify_one();
                    self.ended.notified().await;
                    cpb::handle_response::Answer::Accepted(cpb::Accepted::default())
                }
                false => cpb::handle_response::Answer::Refused(payload::made(
                    any(TABLE_FULL).type_url,
                    (),
                    None,
                    |()| panic!("it cannot be encoded"),
                )),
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
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        unreachable!("only commands are sent")
    }
}

/// Why: a refusal is encoded only where it leaves the program, and tonic would
/// do that in the connection's own task, where a panic ends every other call on
/// the connection. It is a crash of the one command that was refused, and a
/// command in flight beside it is answered.
#[tokio::test]
async fn a_refusal_that_cannot_be_encoded_is_a_crash_of_its_own_command_alone() {
    let table = Arc::new(Unwritable::default());
    let mut registry = Registry::new();
    (registry.command_handler("table", Arc::clone(&table), descriptor_of("table"))).unwrap();
    (registry.described_projector(summary_descriptor(&["table"]), Summary)).unwrap();
    let store = MemoryStore::new();
    let app = app_on(store.clone(), registry).await;
    let allowed = Allowlist::none()
        .send(BodyKind::Command, any(WAIT).type_url)
        .send(BodyKind::Command, any(OVERFILL).type_url);
    let (_running, channel) = served_app_of(app, store, allowed).await;

    let mut client = CommandHandlerCoordinatorServiceClient::new(channel);
    let mut other = client.clone();
    let waits = client.handle(command(1, WAIT));
    let others = async {
        table.begun.notified().await;
        let refused = other.handle(command(2, OVERFILL)).await.map(drop);
        let sync = HandleSyncRequest {
            command: Some(command(3, OVERFILL)),
            handlers: vec![SUMMARY.to_string()],
        };
        let refused_sync = other.handle_sync(sync).await.map(drop);
        table.ended.notify_one();
        [refused, refused_sync].map(|refused| from_status(&refused.expect_err("a crash")))
    };
    let both = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(waits, others)
    });
    let (waited, others) = both.await.expect("all are answered");
    assert_eq!(others, [CodedError::panicked(), CodedError::panicked()]);
    waited.expect("the command beside them is answered");
}
