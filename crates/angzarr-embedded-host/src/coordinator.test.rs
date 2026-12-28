//! [`RemoteCoordinator`] against a real coordinator: core's gRPC server in
//! front of an `App` ([`crate::served`]), over loopback TCP.

use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::ids;
use angzarr_embedded::v1::{
    command_page, fact_page, AngzarrReason, ClientProvenance, CommandBook, CommandPage,
    DeliveryOutcome, EventBook, EventRef, FactOrigin, FactPage, Produced, ReferenceBook, Sequence,
    Uuid,
};
use angzarr_proto::v1::reason_args as args;
use angzarr_proto_transport_distributed::v1::{
    command_result, Accepted, CommandHandlerCoordinatorService, CommandResult,
};
use angzarr_router::Deadline;

use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::BearerInterceptor;
use std::sync::Arc;
use tonic::service::Interceptor;
use tonic::transport::Channel;
use tonic::{Request, Status};

use super::RemoteCoordinator;
use crate::served::{
    any, cover, nowhere, serve, table_full, Coordinated, AGGREGATE, ARRIVE, ARRIVED, OVERFILL,
    SEAT, SEATED, TOKEN,
};

/// Command `type_url` for stream `n`, its command id `id`, as the kernel
/// hands a remote aggregate's book to its port (identified here).
fn command(n: u8, type_url: &str, id: u8) -> CommandBook {
    CommandBook {
        cover: Some(cover(n)),
        page: Some(CommandPage {
            payload: Some(any(type_url)),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            command_id: Some(Uuid::from_bytes([id; 16])),
            ..CommandPage::default()
        }),
    }
}

/// Fact `type_url` for stream `n`, recorded under `origin`: no fact id,
/// which the owner derives from the origin.
fn fact(n: u8, type_url: &str, origin: &str) -> ReferenceBook {
    ReferenceBook {
        cover: Some(cover(n)),
        page: Some(FactPage {
            payload: Some(any(type_url)),
            provenance: Some(fact_page::Provenance::External(FactOrigin {
                external_id: origin.to_string(),
                description: "a test".to_string(),
            })),
            ..FactPage::default()
        }),
    }
}

/// The port to `served`, presenting the gate's token as a bearer.
async fn port(served: &Coordinated) -> impl CommandHandlerCoordinatorService {
    intercepted(served.channel().await, bearer())
}

/// The coordinator of [`AGGREGATE`] on `channel`, every call through
/// `interceptor`.
fn intercepted(
    channel: Channel,
    interceptor: impl Interceptor + Clone + Send + Sync + 'static,
) -> impl CommandHandlerCoordinatorService {
    let client = CommandHandlerCoordinatorServiceClient::with_interceptor(channel, interceptor);
    RemoteCoordinator::new(AGGREGATE, client, Arc::new(crate::TokioTime::new()))
}

/// The gate's token, as a bearer interceptor.
fn bearer() -> BearerInterceptor {
    BearerInterceptor::new(TOKEN).expect("a visible-ASCII token")
}

/// An accepted answer's events and delivery. Panics on a refusal.
fn accepted(answered: CommandResult) -> (Option<EventBook>, DeliveryOutcome) {
    match answered.answer {
        Some(command_result::Answer::Accepted(accepted)) => recorded(accepted),
        answer => panic!("accepted, not {answer:?}"),
    }
}

/// A recorded fact's events and delivery.
fn recorded(accepted: Accepted) -> (Option<EventBook>, DeliveryOutcome) {
    let delivery = accepted.delivery();
    (accepted.events, delivery)
}

/// The payloads of `events`, in order.
fn payloads(events: &Option<EventBook>) -> Vec<String> {
    events
        .iter()
        .flat_map(|book| book.pages.iter())
        .filter_map(|page| angzarr_embedded::angzarr_router::page_event(page))
        .map(|event| event.type_url.clone())
        .collect()
}

/// WHY: the port is how a write-only process's command reaches the aggregate's
/// owner (`Handle`). Its answer must be what the owner persisted, APPLIED,
/// and the events must be in the OWNER's store: the client neither invents
/// an answer nor loses the server's.
#[tokio::test]
async fn a_command_handled_there_answers_the_events_it_persisted_applied() {
    let served = serve().await;
    let port = port(&served).await;

    let (events, delivery) = accepted(
        port.handle(&command(1, SEAT, 1), Deadline::NONE)
            .await
            .expect("applied"),
    );

    assert_eq!(delivery, DeliveryOutcome::Applied);
    assert_eq!(payloads(&events), [any(SEATED).type_url]);
    let stored = served.events(&cover(1)).await;
    assert_eq!(stored.len(), 1, "the owner's store holds the event");
    assert_eq!(
        events.as_ref().map(|book| book.pages.clone()),
        Some(stored),
        "the answer is what was persisted"
    );
}

/// WHY: a fact (a statement of the past, always accepted) goes by
/// `Record` (decision 14.121); it must be recorded on the owner's stream
/// like a command's events, so a runner's facts land where the daemon
/// keeps them.
#[tokio::test]
async fn a_fact_recorded_there_is_recorded_on_the_owners_stream() {
    let served = serve().await;
    let port = port(&served).await;

    let (events, delivery) = recorded(
        port.record(&fact(2, ARRIVE, "arrival-1"), Deadline::NONE)
            .await
            .expect("recorded"),
    );

    assert_eq!(delivery, DeliveryOutcome::Applied);
    assert_eq!(payloads(&events), [any(ARRIVED).type_url]);
    assert_eq!(served.events(&cover(2)).await.len(), 1);
}

/// WHY: the kernel fixes a remote book's command id before it leaves so a
/// retry after a lost answer is deduplicated THERE. The port must carry the
/// id and read DUPLICATE back, with the stream's events, and the owner's
/// stream must hold the events once.
#[tokio::test]
async fn a_retry_of_the_same_command_answers_duplicate_with_the_streams_events() {
    let served = serve().await;
    let port = port(&served).await;
    let (first, _) = accepted(
        port.handle(&command(3, SEAT, 3), Deadline::NONE)
            .await
            .expect("applied"),
    );

    let (retried, delivery) = accepted(
        port.handle(&command(3, SEAT, 3), Deadline::NONE)
            .await
            .expect("a duplicate"),
    );

    assert_eq!(delivery, DeliveryOutcome::Duplicate);
    assert_eq!(payloads(&retried), payloads(&first), "the stream's events");
    assert_eq!(served.events(&cover(3)).await.len(), 1, "written once");
}

/// WHY: the kernel treats a remote aggregate's refusal as it treats a local
/// handler's, and a refused policy's HandleRefusal needs the typed object. So
/// the answer that comes back must be the refused answer carrying the
/// typed object whole, as the handler answered it on the other side
/// (decision 14.124: OK, never a status); and nothing is written there.
#[tokio::test]
async fn a_typed_refusal_comes_back_as_the_refused_answer() {
    let served = serve().await;
    let port = port(&served).await;

    let refused = port
        .handle(&command(4, OVERFILL, 4), Deadline::NONE)
        .await
        .expect("refused is an answer");

    assert_eq!(
        refused.answer,
        Some(command_result::Answer::Refused(table_full()))
    );
    assert!(served.events(&cover(4)).await.is_empty(), "nothing written");
}

/// WHY: a coordinator that is down (restarting, not yet up) must read as a
/// RETRYABLE failure naming what the client was made for, so the kernel's retry and a
/// runner's outage handling take it; never a bug or a refusal.
#[tokio::test]
async fn an_unreachable_coordinator_is_a_retryable_error() {
    let port = intercepted(nowhere(), bearer());

    let failed = port
        .handle(&command(5, SEAT, 5), Deadline::NONE)
        .await
        .expect_err("unreachable");

    assert!(crate::is_retryable(&failed), "{failed:?}");
    assert_eq!(failed.key, AngzarrReason::HandlerUnavailable.as_str_name());
    assert_eq!(failed.code, Code::Unavailable);
    assert_eq!(
        failed.args.get(args::AGGREGATE).map(String::as_str),
        Some(AGGREGATE)
    );
}

/// WHY: the bearer is what the server's gate identifies. A port built
/// without it reaches the server unauthenticated, under the gate's own key,
/// and nothing is written: the credential must be presented, never assumed.
#[tokio::test]
async fn without_the_bearer_the_gate_refuses_and_nothing_is_written() {
    let served = serve().await;
    let port = intercepted(served.channel().await, Ok);

    let refused = port
        .handle(&command(6, SEAT, 6), Deadline::NONE)
        .await
        .expect_err("unauthenticated");

    assert_eq!(
        refused.key,
        angzarr_coordinator::Unauthenticated.coded().key
    );
    assert!(served.events(&cover(6)).await.is_empty());
}

/// WHY: the port knows nothing of credentials: what the server's gate
/// identifies is whatever the host's own interceptor adds to each call, so
/// a host may present its credential however it likes, and the gate
/// admits it.
#[tokio::test]
async fn the_gate_identifies_the_credential_the_hosts_interceptor_adds() {
    let served = serve().await;
    let present = |mut request: Request<()>| -> Result<Request<()>, Status> {
        let value = format!("Bearer {TOKEN}").parse().expect("visible ASCII");
        request.metadata_mut().insert("authorization", value);
        Ok(request)
    };
    let port = intercepted(served.channel().await, present);

    let (events, _) = accepted(
        port.handle(&command(20, SEAT, 20), Deadline::NONE)
            .await
            .expect("admitted"),
    );

    assert_eq!(payloads(&events), [any(SEATED).type_url]);
    assert_eq!(served.events(&cover(20)).await.len(), 1);
}

/// WHY: a policy step into a remote aggregate goes by `Handle` too, with its
/// produced provenance (decision 14.121: either provenance on the one
/// RPC): the command must reach the owner as the kernel stamped it (its
/// derived id, its cause, its component) and be decided there.
#[tokio::test]
async fn a_policys_produced_command_is_handled_by_handle() {
    let served = serve().await;
    let port = port(&served).await;
    let cause = EventRef {
        stream: Some(cover(9)),
        sequence: Some(Sequence::at(0)),
    };
    let component = "saga-hall-table";
    let id = ids::reaction_id(
        &cause,
        component,
        ids::Placed {
            aggregate: &cover(7).aggregate,
            root: cover(7).root.as_ref().expect("a root"),
            type_name: angzarr_embedded::type_name(SEAT),
            place: 0,
        },
    )
    .expect("a well-formed cause");
    let book = CommandBook {
        cover: Some(cover(7)),
        page: Some(CommandPage {
            payload: Some(any(SEAT)),
            provenance: Some(command_page::Provenance::Produced(Produced {
                causation: Some(cause),
                component: component.to_string(),
                depth: 1,
            })),
            command_id: Some(id),
            correlation_id: Some(Uuid::from_bytes([0x17; 16])),
            serialization: None,
        }),
    };

    let (events, delivery) = accepted(port.handle(&book, Deadline::NONE).await.expect("handled"));

    assert_eq!(delivery, DeliveryOutcome::Applied);
    assert_eq!(payloads(&events), [any(SEATED).type_url]);
    assert_eq!(served.events(&cover(7)).await.len(), 1);
}

/// WHY: a coordinator elsewhere serves every call of its service, and what
/// is forwarded by any of them has to arrive: one left out answered
/// UNIMPLEMENTED for a call the server has.
#[tokio::test]
async fn every_call_of_the_service_reaches_the_owner() {
    use angzarr_proto_transport_distributed::v1::{HandleSyncRequest, RecordSyncRequest};
    let served = serve().await;
    let port = port(&served).await;
    let seat = HandleSyncRequest {
        command: Some(command(21, SEAT, 21)),
        handlers: Vec::new(),
    };
    let arrive = RecordSyncRequest {
        fact: Some(fact(22, ARRIVE, "arrival-22")),
        handlers: Vec::new(),
    };
    let answers = [
        port.handle_sync(&seat, Deadline::NONE).await.map(drop),
        port.record_sync(&arrive, Deadline::NONE).await.map(drop),
    ];
    for answer in answers {
        let missing = answer.as_ref().err().and_then(CodedError::missing_call);
        assert_eq!(missing, None, "the server's own answer: {answer:?}");
    }
}

/// WHY (Q12): the caller's own deadline is no outage of the owner's. Read as
/// one it would be retried, and the caller could not tell the two apart.
#[tokio::test]
async fn a_deadline_passed_waiting_for_the_owner_is_the_deadline() {
    // It accepts the connection and never answers.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = silent.local_addr().unwrap();
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy();
    let port = intercepted(channel, bearer());
    let within = Deadline::within(std::time::Duration::from_millis(100));

    // Bounded, so a client that drops the deadline fails rather than hangs.
    let bound = std::time::Duration::from_secs(30);
    let passed = tokio::time::timeout(bound, port.handle(&command(24, SEAT, 24), within))
        .await
        .expect("answered by its deadline")
        .expect_err("never answered");

    assert_eq!(passed.key, AngzarrReason::DeadlinePassed.as_str_name());
    assert_eq!(passed.code, Code::DeadlineExceeded);
}

/// Why (C-2457): a machine that is gone does not refuse a connection, it is silent.
/// A host that gives its channel a time to connect in, as [`super`] says, has such a
/// target taken for away, so that no try is counted; one that gives none has a call
/// that ran out of its time, which is one.
#[tokio::test]
async fn a_silent_machine_is_not_reached_where_the_channel_has_a_time_to_connect_in() {
    use std::time::Duration;
    let short = Duration::from_millis(200);
    let listens = tokio::net::TcpSocket::new_v4().expect("a socket");
    listens
        .bind(([127, 0, 0, 1], 0).into())
        .expect("bound to loopback");
    let listener = listens.listen(1).expect("listening");
    let at = listener.local_addr().expect("its address");
    // Nobody takes these, and once it has no room for more it answers no connection.
    let mut open = Vec::new();
    while let Ok(connected) = tokio::time::timeout(short, tokio::net::TcpStream::connect(at)).await
    {
        open.push(connected.expect("connected"));
        assert!(open.len() < 10, "it goes on answering");
    }
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{at}")).expect("a URI");
    let timed = endpoint.clone().connect_timeout(short);
    for (endpoint, want) in [
        (timed, AngzarrReason::HandlerUnavailable),
        (endpoint, AngzarrReason::DeadlinePassed),
    ] {
        let coordinator = intercepted(endpoint.connect_lazy(), bearer());
        let deadline = Deadline::within(5 * short);
        let error = coordinator.handle(&command(1, SEAT, 1), deadline).await;
        let error = error.expect_err("nobody is there");
        assert_eq!(error.key, want.as_str_name(), "{error:?}");
        if want == AngzarrReason::HandlerUnavailable {
            assert_eq!(error.args[args::CAUSE], "transport");
        }
    }
}
