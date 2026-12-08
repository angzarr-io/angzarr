//! [`RemoteCoordinator`] against a real coordinator: core's gRPC server in
//! front of an `App` ([`crate::served`]), over loopback TCP.

use angzarr_embedded::angzarr_router::error::{BusinessStatus, CodedError, GrpcCode};
use angzarr_embedded::v1::{
    command_page, reaction_delivery, AngzarrReason, Command, CommandBook, CommandPage,
    DeliveryOutcome, EventRef, Fact, FactOrigin, ReactionDelivery, Uuid,
};
use angzarr_embedded::{Answered, CoordinatorPort};
use angzarr_proto::v1::reason_args as args;

use super::{BearerNotText, RemoteCoordinator};
use crate::served::{
    any, cover, nowhere, serve, table_full, Coordinated, ARRIVE, ARRIVED, DOMAIN, OVERFILL, SEAT,
    SEATED, TOKEN,
};

/// Command `type_url` for stream `n`, its command id `id`, as the kernel
/// hands a remote domain's book to its port (identified here).
fn command(n: u8, type_url: &str, id: u8) -> CommandBook {
    CommandBook {
        cover: Some(cover(n)),
        page: Some(CommandPage {
            body: Some(command_page::Body::Command(Command {
                payload: Some(any(type_url)),
                handling: None,
            })),
            command_id: Some(Uuid::from_bytes([id; 16])),
            ..CommandPage::default()
        }),
    }
}

/// Fact `type_url` for stream `n`, recorded under `origin`.
fn fact(n: u8, type_url: &str, origin: &str, id: u8) -> CommandBook {
    CommandBook {
        cover: Some(cover(n)),
        page: Some(CommandPage {
            body: Some(command_page::Body::Fact(Fact {
                payload: Some(any(type_url)),
                origin: Some(FactOrigin {
                    external_id: origin.to_string(),
                    description: "a test".to_string(),
                }),
            })),
            command_id: Some(Uuid::from_bytes([id; 16])),
            ..CommandPage::default()
        }),
    }
}

/// The port to `served`, presenting the gate's token.
async fn port(served: &Coordinated) -> RemoteCoordinator {
    RemoteCoordinator::new(served.channel().await)
        .presenting(TOKEN)
        .expect("a visible-ASCII token")
}

/// The payloads of an answer's events, in order.
fn payloads(answered: &Answered) -> Vec<String> {
    answered
        .events
        .iter()
        .flat_map(|book| book.pages.iter())
        .filter_map(|page| angzarr_embedded::angzarr_router::page_event(page))
        .map(|event| event.type_url.clone())
        .collect()
}

/// WHY: the port is how a write-only process's command reaches the domain's
/// owner (`Handle`). Its answer must be what the owner persisted, APPLIED,
/// and the events must be in the OWNER's store: the client neither invents
/// an answer nor loses the server's.
#[tokio::test]
async fn a_command_handled_there_answers_the_events_it_persisted_applied() {
    let served = serve().await;
    let port = port(&served).await;

    let answered = port.handle(command(1, SEAT, 1)).await.expect("applied");

    assert_eq!(answered.delivery, DeliveryOutcome::Applied);
    assert_eq!(payloads(&answered), [any(SEATED).type_url]);
    let stored = served.events(&cover(1)).await;
    assert_eq!(stored.len(), 1, "the owner's store holds the event");
    assert_eq!(
        answered.events.as_ref().map(|book| book.pages.clone()),
        Some(stored),
        "the answer is what was persisted"
    );
}

/// WHY: a fact (a statement of the past, always accepted) goes by the same
/// `Handle`; it must be recorded on the owner's stream like a command's
/// events, so a runner's facts land where the daemon keeps them.
#[tokio::test]
async fn a_fact_handled_there_is_recorded_on_the_owners_stream() {
    let served = serve().await;
    let port = port(&served).await;

    let answered = port
        .handle(fact(2, ARRIVE, "arrival-1", 2))
        .await
        .expect("recorded");

    assert_eq!(answered.delivery, DeliveryOutcome::Applied);
    assert_eq!(payloads(&answered), [any(ARRIVED).type_url]);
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
    let first = port.handle(command(3, SEAT, 3)).await.expect("applied");

    let retried = port.handle(command(3, SEAT, 3)).await.expect("a duplicate");

    assert_eq!(retried.delivery, DeliveryOutcome::Duplicate);
    assert_eq!(payloads(&retried), payloads(&first), "the stream's events");
    assert_eq!(served.events(&cover(3)).await.len(), 1, "written once");
}

/// WHY: the kernel treats a remote domain's refusal as it treats a local
/// handler's, and a refused policy's Translate needs the typed object. So
/// the error that comes back must be the router's own `CodedError` for the
/// refusal (key, args, business status, typed object), equal to what the
/// handler raised on the other side; and nothing is written there.
#[tokio::test]
async fn a_typed_refusal_comes_back_as_the_routers_coded_error() {
    let served = serve().await;
    let port = port(&served).await;

    let refused = port
        .handle(command(4, OVERFILL, 4))
        .await
        .expect_err("refused");

    assert_eq!(
        refused,
        CodedError::refused(BusinessStatus::FailedPrecondition, table_full())
    );
    assert!(served.events(&cover(4)).await.is_empty(), "nothing written");
}

/// WHY: a coordinator that is down (restarting, not yet up) must read as a
/// RETRYABLE failure naming the book's domain, so the kernel's retry and a
/// runner's outage handling take it; never a bug or a refusal.
#[tokio::test]
async fn an_unreachable_coordinator_is_a_retryable_error() {
    let port = RemoteCoordinator::new(nowhere())
        .presenting(TOKEN)
        .expect("a visible-ASCII token");

    let failed = port
        .handle(command(5, SEAT, 5))
        .await
        .expect_err("unreachable");

    assert!(crate::is_retryable(&failed), "{failed:?}");
    assert_eq!(failed.code, AngzarrReason::HandlerUnavailable.as_str_name());
    assert_eq!(failed.grpc, GrpcCode::Unavailable);
    assert_eq!(
        failed.extras.get(args::DOMAIN).map(String::as_str),
        Some(DOMAIN)
    );
}

/// WHY: the bearer is what the server's gate identifies. A port built
/// without it reaches the server unauthenticated, under the gate's own key,
/// and nothing is written: the credential must be presented, never assumed.
#[tokio::test]
async fn without_the_bearer_the_gate_refuses_and_nothing_is_written() {
    let served = serve().await;
    let port = RemoteCoordinator::new(served.channel().await);

    let refused = port
        .handle(command(6, SEAT, 6))
        .await
        .expect_err("unauthenticated");

    assert_eq!(
        refused.code,
        angzarr_coordinator::Unauthenticated.coded().key
    );
    assert!(served.events(&cover(6)).await.is_empty());
}

/// WHY: an `authorization` header carries visible ASCII only. A secret it
/// cannot carry is refused when the port is built, by a key, never sent
/// mangled or dropped silently.
#[tokio::test]
async fn a_secret_a_header_cannot_carry_is_refused_when_the_port_is_built() {
    let built = RemoteCoordinator::new(nowhere()).presenting("line\nbreak");

    assert_eq!(built.err(), Some(BearerNotText));
}

/// WHY: a policy step into a remote domain goes by `Deliver`, the
/// framework-only RPC, not `Handle`. The reaction must reach the server's
/// endpoint as the kernel stamped it (body, ids, causation, component) and
/// the endpoint's answer must come back.
#[tokio::test]
async fn a_reaction_is_delivered_by_deliver() {
    let served = serve().await;
    let port = port(&served).await;
    let delivery = ReactionDelivery {
        cover: Some(cover(7)),
        body: Some(reaction_delivery::Body::Command(any(SEAT))),
        command_id: Some(Uuid::from_bytes([7; 16])),
        correlation_id: Some(Uuid::from_bytes([0x17; 16])),
        causation: Some(EventRef {
            stream: Some(cover(9)),
            sequence: 0,
        }),
        component: "saga-hall-table".to_string(),
    };

    let answered = port.deliver(delivery.clone()).await.expect("delivered");

    assert_eq!(answered.delivery, DeliveryOutcome::Applied);
    assert_eq!(served.delivered(), [delivery]);
}
