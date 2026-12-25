//! A runtime's own health, served (decision 14.164): the named statuses
//! `angzarr-liveness` and `angzarr-readiness`, and the overall `""`, follow
//! the runtime's conditions from before the server serves to its shutdown;
//! ReadinessAdminService gets the same conditions.

use crate::support;

use angzarr_coordinator_grpc::{BoundEndpoint, Listener, Running, RuntimeReadiness, Server};
use angzarr_ports::runtime_readiness::{RuntimeConditions, LIVENESS_SERVICE, READINESS_SERVICE};
use angzarr_proto::v1::{Diagnostic, RuntimeCondition};
use angzarr_proto_transport_distributed::v1::readiness_admin_service_client::ReadinessAdminServiceClient;
use angzarr_proto_transport_distributed::v1::readiness_admin_service_server::ReadinessAdminServiceServer;
use angzarr_proto_transport_distributed::v1::{
    GetRuntimeReadinessRequest, WatchComponentReadinessRequest, WatchRuntimeReadinessRequest,
};
use tonic::transport::Channel;
use tonic::Code;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

const SERVING: i32 = ServingStatus::Serving as i32;
const NOT_SERVING: i32 = ServingStatus::NotServing as i32;

fn full() -> Diagnostic {
    Diagnostic {
        code: "angzarr-ports-store-unavailable".to_string(),
        typed_args: Vec::new(),
    }
}

/// A server of `conditions`' runtime, its readiness admin served, bound on
/// a loopback port; and a channel to it.
async fn served(conditions: &RuntimeConditions) -> (Running, Channel) {
    let running = Server::builder(support::spawner(), support::time())
        .runtime(conditions.clone())
        .add_service(ReadinessAdminServiceServer::new(RuntimeReadiness::new(
            conditions.clone(),
        )))
        .listen(Listener::tcp("127.0.0.1:0".parse().unwrap()))
        .bind()
        .await
        .unwrap();
    let addr = match &running.bound().endpoints()[0] {
        BoundEndpoint::Tcp { addr, .. } => *addr,
        other => panic!("{other:?}"),
    };
    (running, support::tcp(addr).await)
}

/// The status of each of liveness, readiness and the overall `""`, as a
/// Check answers it.
async fn statuses(channel: &Channel) -> [i32; 3] {
    let mut client = HealthClient::new(channel.clone());
    let mut out = [0; 3];
    for (at, service) in [LIVENESS_SERVICE, READINESS_SERVICE, ""].iter().enumerate() {
        let request = HealthCheckRequest {
            service: service.to_string(),
        };
        out[at] = client.check(request).await.unwrap().into_inner().status;
    }
    out
}

/// A Watch of `service`, its first message read.
async fn watched(
    channel: &Channel,
    service: &str,
) -> (tonic::Streaming<tonic_health::pb::HealthCheckResponse>, i32) {
    let request = HealthCheckRequest {
        service: service.to_string(),
    };
    let mut watch = HealthClient::new(channel.clone())
        .watch(request)
        .await
        .unwrap()
        .into_inner();
    let first = watch.message().await.unwrap().unwrap().status;
    (watch, first)
}

/// C-1185, C-1186: both names are registered before the server serves
/// (an unregistered name answers NOT_FOUND, which every probe counts a
/// failure), a starting runtime alive and not ready, `""` with readiness;
/// once started, all three serve, and an open Watch hears the change.
#[tokio::test]
async fn a_starting_runtime_is_alive_not_ready_and_serves_all_three_once_started() {
    let conditions = RuntimeConditions::starting();
    let (running, channel) = served(&conditions).await;
    assert_eq!(
        statuses(&channel).await,
        [SERVING, NOT_SERVING, NOT_SERVING]
    );
    let (mut watch, first) = watched(&channel, "").await;
    assert_eq!(first, NOT_SERVING);

    conditions.clear(RuntimeCondition::Starting);
    assert_eq!(watch.message().await.unwrap().unwrap().status, SERVING);
    assert_eq!(statuses(&channel).await, [SERVING, SERVING, SERVING]);
    drop(watch);
    running.shutdown().await.unwrap();
}

/// C-1187, C-1191: a store that cannot be written drains the runtime and
/// never restarts it (readiness and `""` down, liveness up); a store lost
/// for good takes liveness down too, and only it of the two.
#[tokio::test]
async fn unwritable_drains_and_a_lost_store_takes_liveness_down() {
    let conditions = RuntimeConditions::new();
    let (running, channel) = served(&conditions).await;
    let (mut readiness, first) = watched(&channel, READINESS_SERVICE).await;
    assert_eq!(first, SERVING);

    conditions.set(RuntimeCondition::Unwritable, Some(full()));
    assert_eq!(
        readiness.message().await.unwrap().unwrap().status,
        NOT_SERVING
    );
    assert_eq!(
        statuses(&channel).await,
        [SERVING, NOT_SERVING, NOT_SERVING]
    );

    let (mut liveness, first) = watched(&channel, LIVENESS_SERVICE).await;
    assert_eq!(first, SERVING);
    conditions.clear(RuntimeCondition::Unwritable);
    conditions.set(RuntimeCondition::StoreLost, Some(full()));
    assert_eq!(
        liveness.message().await.unwrap().unwrap().status,
        NOT_SERVING
    );
    assert_eq!(
        statuses(&channel).await,
        [NOT_SERVING, NOT_SERVING, NOT_SERVING]
    );
    drop((readiness, liveness));
    running.shutdown().await.unwrap();
}

/// C-1199 (`health.md` §2, Shutdown): readiness and `""` go NOT_SERVING
/// as shutdown begins, the runtime STOPPING, while liveness stays SERVING
/// through the drain: a supervisor never restarts a runtime it is
/// stopping, and a client watching health stops routing to it first.
#[tokio::test]
async fn shutdown_drains_first_and_keeps_liveness_serving_through_it() {
    let conditions = RuntimeConditions::new();
    let (running, channel) = served(&conditions).await;
    let (mut overall, _) = watched(&channel, "").await;
    let (mut liveness, first) = watched(&channel, LIVENESS_SERVICE).await;
    assert_eq!(first, SERVING);

    let (mut readiness, first) = watched(&channel, READINESS_SERVICE).await;
    assert_eq!(first, SERVING);

    let stopping = tokio::spawn(running.shutdown());
    assert_eq!(
        readiness.message().await.unwrap().unwrap().status,
        NOT_SERVING
    );
    assert_eq!(
        overall.message().await.unwrap().unwrap().status,
        NOT_SERVING
    );
    assert!(conditions.holds(RuntimeCondition::Stopping));
    // Liveness is set before readiness and `""`, and only where it
    // changes: once `""` is heard, a liveness change would be too. The
    // open watches keep the graceful shutdown waiting meanwhile.
    assert!(conditions.statuses().liveness);
    let said = tokio::time::timeout(std::time::Duration::ZERO, liveness.message()).await;
    assert!(said.is_err(), "liveness said something new: {said:?}");
    assert!(!stopping.is_finished());
    drop((overall, liveness, readiness));
    drop(channel);
    stopping.await.unwrap().unwrap();
}

/// C-1200 (`readiness-admin.md` §4): GetRuntimeReadiness answers the
/// runtime's readiness now, with the failure that set a condition. No feed
/// of it is served (ruling 403): the watches answer UNIMPLEMENTED.
#[tokio::test]
async fn the_runtime_readiness_is_got_and_never_watched_through_the_readiness_admin() {
    let conditions = RuntimeConditions::new();
    let (running, channel) = served(&conditions).await;
    let mut admin = ReadinessAdminServiceClient::new(channel.clone());
    let get = GetRuntimeReadinessRequest {};
    let first = admin.get_runtime_readiness(get).await.unwrap().into_inner();
    assert!(first.conditions.is_empty(), "{first:?}");

    conditions.set(RuntimeCondition::Unwritable, Some(full()));
    let next = admin.get_runtime_readiness(get).await.unwrap().into_inner();
    assert_eq!(next.conditions, vec![RuntimeCondition::Unwritable as i32]);
    assert_eq!(next.failures[0].cause, Some(full()));

    let runtime = admin
        .watch_runtime_readiness(WatchRuntimeReadinessRequest {})
        .await;
    assert_eq!(runtime.unwrap_err().code(), Code::Unimplemented);
    let component = admin
        .watch_component_readiness(WatchComponentReadinessRequest::default())
        .await;
    assert_eq!(component.unwrap_err().code(), Code::Unimplemented);
    running.shutdown().await.unwrap();
}
