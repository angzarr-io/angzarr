//! A message larger than gRPC's own limit of 4 MiB over every call that angzarr's
//! own programs make of a coordinator (ruling 255). Nobody here says anything of
//! a size, neither who serves nor who calls.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use angzarr_coordinator::{Allowlist, BodyKind, ReadOp};
use angzarr_embedded::angzarr_router::cpb::{
    handle_response, Accepted, CommandHandlerService, HandleCall, HandleResponse, RecordCall,
    RecordResponse,
};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::angzarr_dead_letter::What;
use angzarr_embedded::v1::{event_page, EventBook};
use angzarr_embedded::{Any, BoxFuture, Registry};
use angzarr_embedded_host::{RemoteCoordinator, TokioTime};
use angzarr_proto::{CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::command_result::Answer;
use angzarr_proto_transport_distributed::v1::dead_letter_queue_service_client::DeadLetterQueueServiceClient;
use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
use angzarr_proto_transport_distributed::v1::event_stream_service_client::EventStreamServiceClient;
use angzarr_proto_transport_distributed::v1::{
    subscribe_request, CommandHandlerCoordinatorService as _, ListDeadLettersRequest, Query,
    StreamFrom, SubscribeRequest,
};

use super::tests::{events, served_app_of};
use crate::admin::tests::{administered, Broken};
use crate::served::tests::{
    any, app_on, command, cover, descriptor_of, fact, summary_descriptor, ARRIVE, ARRIVED,
    OVERFILL, SEAT, SEATED, TABLE_FULL,
};

/// More than twice gRPC's own limit.
const LARGE: usize = 10 << 20;

/// A large message of the type `name`.
fn large(name: &str) -> Any {
    Any {
        value: vec![7; LARGE].into(),
        ..any(name)
    }
}

/// `sent`, as the type `name`.
fn renamed(sent: Option<&Any>, name: &str) -> Any {
    Any {
        value: sent.expect("a payload").value.clone(),
        ..any(name)
    }
}

/// A table that records and refuses with what it was sent, whatever its size.
struct Repeats;

impl CommandHandlerService for Repeats {
    fn handle<'a>(
        &'a self,
        req: &'a HandleCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        let sent = req.command.page.as_ref();
        let sent = sent.and_then(|page| page.payload.as_ref());
        let answer = match sent.is_some_and(|sent| sent.type_url == any(SEAT).type_url) {
            true => handle_response::Answer::Accepted(Accepted {
                events: vec![renamed(sent, SEATED)],
                state: None,
            }),
            false => handle_response::Answer::Refused(renamed(sent, TABLE_FULL)),
        };
        Box::pin(std::future::ready(Ok(HandleResponse {
            answer: Some(answer),
            program_version: "table-1".to_string(),
            serialization: None,
        })))
    }

    fn record<'a>(
        &'a self,
        req: &'a RecordCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        let sent = req.fact.page.as_ref();
        let sent = sent.and_then(|page| page.payload.as_ref());
        let accepted = Accepted {
            events: vec![renamed(sent, ARRIVED)],
            state: None,
        };
        Box::pin(std::future::ready(Ok(RecordResponse {
            accepted: Some(accepted),
            program_version: "table-1".to_string(),
            serialization: None,
        })))
    }
}

/// Whether `book` is of one event, `event`.
fn is_of(book: &EventBook, event: &Any) -> bool {
    let bodies = book.pages.iter().map(|page| page.body.as_ref());
    let bodies: Vec<_> = bodies.collect();
    bodies == [Some(&event_page::Body::Event(event.clone()))]
}

/// Why (ruling 255): what one coordinator's store takes, every other program of
/// the application must be able to send it, be refused with, read, follow and
/// repair. One link with gRPC's own limit left in place would stop at the first
/// large event, for good, with the event safely stored behind it.
#[tokio::test(flavor = "multi_thread")]
async fn ten_mebibytes_cross_every_call_of_a_coordinator() {
    let mut registry = Registry::new();
    (registry.command_handler("table", Repeats, descriptor_of("table"))).expect("registers");
    let broken = Broken(Arc::new(AtomicBool::new(false)));
    (registry.described_projector(summary_descriptor(&["table"]), broken)).expect("registers");
    let store = MemoryStore::new();
    let app = app_on(store.clone(), registry).await;
    let allowed = Allowlist::none()
        .send(BodyKind::Command, any(SEAT).type_url)
        .send(BodyKind::Command, any(OVERFILL).type_url)
        .send(BodyKind::Fact, any(ARRIVE).type_url)
        .read(ReadOp::Events)
        .read(ReadOp::Subscribe);
    let (_running, channel) = served_app_of(Arc::clone(&app), store, allowed).await;
    let client = CommandHandlerCoordinatorServiceClient::new(channel.clone());
    let coordinator = RemoteCoordinator::new("table", client, Arc::new(TokioTime::new()));

    let mut streams = EventStreamServiceClient::new(channel.clone());
    let follows = subscribe_request::Target::Stream(StreamFrom {
        cover: Some(cover(1)),
    });
    let followed = streams.subscribe(SubscribeRequest {
        target: Some(follows),
    });
    let mut followed = followed.await.expect("subscribed").into_inner();
    let connected = followed.message().await.expect("open").expect("an answer");
    assert_eq!(events(connected), None, "it is connected");

    let mut seat = command(1, SEAT);
    seat.page.as_mut().expect("a page").payload = Some(large(SEAT));
    let seated = coordinator.handle(&seat, Deadline::NONE).await;
    seated.expect("a large command, recorded");
    let live = followed.message().await.expect("open").expect("a book");
    let live = events(live).expect("a book");
    assert!(is_of(&live, &large(SEATED)), "followed");

    let mut overfill = command(2, OVERFILL);
    overfill.page.as_mut().expect("a page").payload = Some(large(OVERFILL));
    let refused = coordinator.handle(&overfill, Deadline::NONE).await;
    let refused = refused.expect("answered").answer;
    let Some(Answer::Refused(refused)) = refused else {
        panic!("refused");
    };
    assert!(refused == large(TABLE_FULL), "a large refusal");

    let mut arrive = fact(3);
    arrive.page.as_mut().expect("a page").payload = Some(large(ARRIVE));
    let arrived = coordinator.record(&arrive, Deadline::NONE).await;
    arrived.expect("a large fact, recorded");

    let mut queries = EventQueryServiceClient::new(channel);
    let query = Query {
        cover: Some(cover(3)),
        selection: None,
    };
    let read = queries.get_events(query).await.expect("read");
    let read = read.into_inner().message().await.expect("a book");
    assert!(is_of(&read.expect("one"), &large(ARRIVED)), "read");

    app.quiet().await;
    let (_admin, channel) = administered(&app).await;
    let mut admin = DeadLetterQueueServiceClient::new(channel);
    let listed = admin.list_dead_letters(ListDeadLettersRequest {
        stream: Some(cover(1)),
        ..Default::default()
    });
    let listed = listed.await.expect("listed").into_inner().dead_letters;
    let Some(What::Event(event)) = &listed[0].what else {
        panic!("its event");
    };
    assert!(is_of(event, &large(SEATED)), "a dead letter's event");
}
