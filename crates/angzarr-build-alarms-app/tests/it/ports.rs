//! The whole of what an author gets who wrote only the logic: a client in another program
//! reaches the application by a variable, what it starts sets an alarm, the alarm goes
//! off, and whoever runs the application asks it how it is.

use std::net::SocketAddr;
use std::sync::Arc;

use angzarr_app::{TokioTime, in_memory};
use angzarr_build_alarms_app::domain::{OfferClient, OfferEvent};
use angzarr_embedded::Time as _;
use angzarr_embedded::markup::Client;
use angzarr_embedded::testing::ManualTime;
use angzarr_proto_transport_distributed::v1::GetRuntimeReadinessRequest;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_grpc::Client as OverGrpc;
use angzarr_proto_transport_distributed::v1::readiness_admin_service_client::ReadinessAdminServiceClient;
use tonic::transport::{Channel, Endpoint};

use crate::alarm::{MINUTE, offer, until_it_lapsed};
use crate::with_alarms;

pub(crate) async fn channel(to: Option<SocketAddr>) -> Channel {
    let to = to.expect("a port is open");
    let endpoint = Endpoint::from_shared(format!("http://{to}")).expect("a uri");
    endpoint.connect().await.expect("it connects")
}

/// Why: each half is tested where it is made; that the two of them, and the main that is
/// generated, need no line of the author's is only seen with all of it together.
#[tokio::test]
async fn a_client_starts_over_the_port_what_an_alarm_ends() {
    const FREE: &str = "127.0.0.1:0";
    let time = Arc::new(ManualTime::default());
    let app = with_alarms(in_memory(), &time)
        .env([
            ("ANGZARR_LISTEN", FREE),
            ("ANGZARR_MANAGEMENT_LISTEN", FREE),
        ])
        .start()
        .await
        .expect("it starts");
    let service = CommandHandlerCoordinatorServiceClient::new(channel(app.listens_on()).await);
    let outside = OverGrpc::new("offer", service, Arc::new(TokioTime::new()));
    let make = OfferClient::new(Client::from(outside)).make_offer(offer());
    let made = make.open_until(time.now() + MINUTE).send([1; 16]).await;
    made.expect("taken");
    app.quiet().await;
    time.pass(MINUTE);
    until_it_lapsed(&app).await;
    let events = app.read_stream(&offer()).await.expect("it reads");
    assert!(matches!(events[0].event(), OfferEvent::OfferMade(_)));
    let operator = channel(app.management_listens_on()).await;
    let mut operator = ReadinessAdminServiceClient::new(operator);
    let asked = operator.get_runtime_readiness(GetRuntimeReadinessRequest {});
    asked.await.expect("answered");
    app.stop().await.expect("closed");
}
