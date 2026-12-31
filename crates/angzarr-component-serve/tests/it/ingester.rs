//! An ingester's program: described to its coordinator, and calling it.

use std::sync::Arc;
use std::time::Duration;

use angzarr_component_serve::{Component, ServeError, coordinator};
use angzarr_coordinator_grpc::{Listener, Server};
use angzarr_embedded::Deadline;
use angzarr_embedded::Registry;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::ingest_service_server::IngestServiceServer;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    IngestService as _, PositionRequest, ingest_service_grpc,
};
use angzarr_embedded::testing::Intake;
use angzarr_embedded::v1::{ComponentDescriptor, IngesterDescriptor, component_descriptor::Kind};
use angzarr_embedded_host::{Host, Place, TokioSpawn, TokioTime};
use coded_diagnostic::Diagnostic as _;
use test_dir::TestDir;

const SAFETY_NET: Duration = Duration::from_secs(30);

fn bank_feed() -> ComponentDescriptor {
    let sends = vec!["bank.v1.RecordPaid".to_string()];
    ComponentDescriptor {
        name: "bank-feed".to_string(),
        program_version: "1.4.2".to_string(),
        kind: Some(Kind::Ingester(IngesterDescriptor { sends })),
    }
}

/// Why: nothing but the program's own word tells its coordinator that it is an ingester,
/// and what it may send; a field lost on the way would have its facts refused.
// @spec C-0565
#[tokio::test(flavor = "multi_thread")]
async fn an_ingester_is_described_unchanged() {
    let dir = TestDir::new("component-serve-ingester");
    let socket = dir.path().join("own").join("c.sock");
    let served = Component::ingester(bank_feed()).expect("an ingester");
    let at = Some(socket.as_os_str().to_owned());
    tokio::spawn(served.serve(at, std::future::pending()));
    let attach = Host::attach_any(Place::socket(&*socket), TokioTime::new());
    let host = tokio::time::timeout(SAFETY_NET, attach.start()).await;
    let mut registry = Registry::new();
    let host = host.expect("in time").expect("attached");
    host.register(&mut registry).expect("registered");
    assert_eq!(registry.descriptors(), [bank_feed()]);
}

/// Why: a program often starts before its coordinator, and outlives a restart of it. A
/// connection that was made once and for all would have every such program started anew.
#[tokio::test(flavor = "multi_thread")]
async fn each_call_finds_the_coordinator_that_is_there() {
    let dir = TestDir::new("component-serve-coordinator");
    let socket = dir.path().join("own").join("c.sock");
    let calls = coordinator(Some(socket.clone().into())).expect("a path");
    let asked = PositionRequest {
        feed: "statement".to_string(),
    };
    let asks = async || {
        let told = calls.position(&asked, Deadline::NONE).await;
        told.map(|told| told.position.expect("it stands").cursor)
    };
    let nobody = format!("{:?}", asks().await.expect_err("nobody is there"));
    let named = format!("ANGZARR_COORDINATOR_SOCKET={}", socket.display());
    assert!(nobody.contains(&named), "it says who is away: {nobody}");
    for stands in [3_u64, 7] {
        let intake = Intake::new().standing_at("statement", stands);
        let service = ingest_service_grpc::Server(Arc::new(intake));
        let (spawn, time) = (Arc::new(TokioSpawn::current()), Arc::new(TokioTime::new()));
        let server = Server::builder(spawn, time).add_service(IngestServiceServer::new(service));
        let server = server
            .listen(Listener::uds(&*socket))
            .bind()
            .await
            .expect("bound");
        assert_eq!(asks().await.expect("told"), stands.to_string().as_bytes());
        server.shutdown().await.expect("closed");
        assert!(asks().await.is_err(), "it is gone");
    }
}

/// Why: a program that is told nothing, or a path that depends on where it runs, would call
/// into nothing for ever; its author reads what to set.
#[tokio::test]
async fn a_coordinator_that_can_be_nowhere_is_refused() {
    for place in [None, Some("run/c.sock"), Some("127.0.0.1:50051")] {
        let refused = coordinator(place.map(Into::into)).err();
        let place = place.unwrap_or_default().to_string();
        assert_eq!(refused, Some(ServeError::NoCoordinator { place }));
    }
    let said = format!("{:?}", coordinator(None).err().expect("refused"));
    assert!(
        said.contains("ANGZARR_COORDINATOR_SOCKET"),
        "in words: {said}"
    );
    let nowhere = ServeError::NoCoordinator {
        place: String::new(),
    };
    assert_eq!(nowhere.code(), "angzarr-component-serve-no-coordinator");
}
