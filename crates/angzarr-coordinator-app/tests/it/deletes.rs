//! Streams deleted in the shop, over Postgres: by an operator, on the management port,
//! and by the policy of another pod, on the port that its commands take. The ordinary
//! program removes nothing; the one that is built to purge removes for good
//! ([`purging`], feature `purge`). `just test-coordinator` runs this with the ordinary
//! build, and [`purging`] with the other.

use angzarr_embedded::angzarr_proto_transport_distributed::v1::DeleteStreamResponse;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::stream_admin_service_client::StreamAdminServiceClient;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::v1::{Cover, DeleteStreamRequest, EventRef, Produced, Sequence, Uuid};
use angzarr_proto_status::from_status;

use crate::callers::order;
use crate::program::{Lines, channel, until};
use crate::world::{Broker, World};

const POLICY: &str = "policy-order-stock";
const PLACED: &str = "shop.v1.OrderPlaced";
const RECALLED: &str = "shop.v1.ItemRecalled";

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
    let short = async || (world.callers.events(1).await).filter(|events| events.len() == 2);
    let before = until("the order is told", short).await;
    let (calls, management) = (world.calls("order"), world.management("order"));

    let operators = asked(calls, request(order(1)))
        .await
        .expect_err("an operator's");
    assert_eq!(operators.key, "angzarr-coordinator-app-operators-call");
    let handlers = sent_by_a_handler(request(order(1)));
    for (at, request) in [(management, request(order(1))), (calls, handlers)] {
        let refused = asked(at, request).await.expect_err("it removes nothing");
        assert_eq!(refused.key, "ANGZARR_REASON_PURGE_NOT_ENABLED");
    }
    assert_eq!(world.callers.events(1).await.expect("read"), before);
    world.close().await;
}

/// Why: a handler that answers with a delete asks for what an ordinary program is not to
/// do. That is no failure of its event, which would stop the stream: it is handled, its
/// other answers go out, and the log says what was not sent.
#[tokio::test(flavor = "multi_thread")]
async fn an_ordinary_program_sends_no_delete_and_says_so() {
    let mut world = World::open("not_sent", Broker::nats()).await;
    let lines = Lines::default();
    world.restart_coordinator(POLICY, &lines).await;
    world.callers.receives("lamp", 5).await;
    world.callers.recalls(1, "lamp").await;
    let said = async || {
        let lines = lines.all();
        lines
            .into_iter()
            .find(|line| line.contains("a delete, in a build that deletes nothing"))
    };
    let said = until("the log says so", said).await;
    assert!(said.contains("stock"), "{said}");
    let received = world.callers.all_of("lamp").await.expect("read");
    assert_eq!(received, ["shop.v1.StockReceived"]);
    // The same order goes on.
    world.callers.orders(1, "lamp", 3).await;
    assert_eq!(world.reserved("lamp", 1).await, [3]);
    let both = [RECALLED, PLACED];
    assert_eq!(world.callers.events(1).await.expect("read"), both);
}

#[cfg(feature = "purge")]
#[path = "purging.rs"]
mod purging;
