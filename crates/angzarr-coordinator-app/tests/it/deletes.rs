//! Streams deleted in the shop, over Postgres: by an operator, on the management port,
//! and by the policy of another pod, on the port that its commands take. The ordinary
//! program removes nothing; the one that is built to delete removes for good
//! ([`deleting`], feature `delete`), and is what every other test of the shop runs, whose
//! policy declares deletes. `just test-coordinator` runs this with the ordinary build, and
//! [`deleting`] and the others with the other.

use angzarr_embedded::angzarr_proto_transport_distributed::v1::DeleteStreamResponse;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::stream_admin_service_client::StreamAdminServiceClient;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::v1::{Cover, DeleteStreamRequest, EventRef, Produced, Sequence, Uuid};
use angzarr_proto_status::from_status;

use crate::callers::order;
use crate::program::{Lines, channel, health, until};
use crate::world::{Broker, World};

const POLICY: &str = "policy-order-stock";
const PLACED: &str = "shop.v1.OrderPlaced";

/// The delete of `stream`, as an operator asks for it.
fn request(stream: Cover) -> DeleteStreamRequest {
    DeleteStreamRequest {
        stream: Some(stream),
        request_id: Some(Uuid::from_bytes([7; 16])),
        ..Default::default()
    }
}

/// `request`, as the policy sends it whose event is order 1's first.
fn sent_by_a_handler(request: DeleteStreamRequest) -> DeleteStreamRequest {
    let event = EventRef {
        stream: Some(order(1)),
        sequence: Some(Sequence::at(0)),
    };
    DeleteStreamRequest {
        produced: Some(Produced {
            causation: Some(event),
            component: POLICY.to_string(),
            depth: 1,
        }),
        ..request
    }
}

async fn asked(
    at: std::net::SocketAddr,
    request: DeleteStreamRequest,
) -> Result<DeleteStreamResponse, CodedError> {
    let mut admin = StreamAdminServiceClient::new(channel(at));
    let answered = admin.delete_stream(request).await;
    answered
        .map(tonic::Response::into_inner)
        .map_err(|status| from_status(&status))
}

/// Why: the ordinary program is to be safe wherever its ports are reached: it says that
/// it cannot, and all that was recorded is there. And the port of the calls takes no
/// operator's delete, in any build, or closing the management port would close nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_ordinary_program_deletes_nothing() {
    let world = World::open("kept", Broker::nats()).await;
    world.callers.receives("lamp", 5).await;
    world.callers.orders(1, "lamp", 9).await;
    let before = world.callers.events(1).await.expect("read");
    assert_eq!(before, [PLACED]);
    let (calls, management) = (world.calls("order"), world.management("order"));

    let operators = asked(calls, request(order(1)))
        .await
        .expect_err("an operator's");
    assert_eq!(operators.key, "angzarr-coordinator-app-operators-call");
    let handlers = sent_by_a_handler(request(order(1)));
    for (at, request) in [(management, request(order(1))), (calls, handlers)] {
        let refused = asked(at, request).await.expect_err("it removes nothing");
        assert_eq!(refused.key, "ANGZARR_REASON_DELETE_NOT_ENABLED");
    }
    assert_eq!(world.callers.events(1).await.expect("read"), before);
    world.close().await;
}

/// Why (HANDLER-DELETE-003, ruling 762): the ordinary program can make no delete that a
/// policy answers with, and its event would be counted as handled with a person's data
/// still there. So whoever deploys the two together is to see it at once: the pod is not
/// ready, its log says what to do, and nobody else is held up.
#[tokio::test(flavor = "multi_thread")]
async fn an_ordinary_program_starts_no_policy_that_deletes() {
    let mut world = World::open("not_started", Broker::nats()).await;
    let lines = Lines::default();
    world.replace_coordinator(POLICY, &lines).await;
    let said = async || {
        let mut lines = lines.all().into_iter();
        lines.find(|line| line.contains("ANGZARR_REASON_HANDLER_DELETES_NOT_ENABLED"))
    };
    let said = until("the log says so", said).await;
    assert!(said.starts_with("ERROR") && said.contains(POLICY), "{said}");
    world.callers.orders(1, "lamp", 3).await;
    let at = world.management(POLICY);
    assert_eq!(health(at, "angzarr-readiness").await, Some(false));
    assert_eq!(world.callers.events(1).await.expect("read"), [PLACED]);
    world.close().await;
}

#[cfg(feature = "delete")]
#[path = "deleting.rs"]
mod deleting;
