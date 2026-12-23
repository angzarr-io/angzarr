//! One service's suite, run through its client in this process and through
//! its gRPC client over loopback, against the same implementation of the
//! service's generated trait. An embedded application moves a component out
//! of the process by swapping the one client for the other (owner ruling
//! 2026-12-10), so the two must answer alike: the same messages, the same
//! errors, key, args and listed errors, the same deadline.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::component::{
    start, Answered, Asked, Behind, Limits, Outcome, Running, Step,
};
use angzarr_embedded::angzarr_ports::{BoxFuture, CommitSignal};
use angzarr_embedded::local::{Called, Local, ProjectorAnswer, ProjectorCall};
use angzarr_embedded::v1::{AngzarrReason, Cover, EventBook, Projection, Sequence};
use angzarr_embedded_host::{TokioSpawn, TokioTime};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::{CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::projector_coordinator_service_client::ProjectorCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::projector_coordinator_service_grpc::{Client, Server};
use angzarr_proto_transport_distributed::v1::projector_coordinator_service_server::ProjectorCoordinatorServiceServer;
use angzarr_proto_transport_distributed::v1::ProjectorCoordinatorService;
use tonic::transport::Endpoint;

/// The component's registered name.
const PROJECTOR: &str = "projector-ledger-balances";

/// The aggregate whose books the service fails, and the one it never
/// answers.
const FAILS: &str = "fails";
const STALLS: &str = "stalls";

/// A projector's coordinator: projects a book to its next sequence; fails
/// the `fails` aggregate's under a key with args and the errors it lists;
/// never answers the `stalls` aggregate's. It implements no HandleAsync.
struct Toy;

impl ProjectorCoordinatorService for Toy {
    fn handle_sync<'a>(
        &'a self,
        book: &'a EventBook,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<Projection, CodedError>> {
        Box::pin(async move {
            let cover = book.cover.clone().unwrap_or_default();
            match cover.aggregate.as_str() {
                FAILS => Err(failure()),
                STALLS => std::future::pending().await,
                _ => Ok(Projection {
                    cover: Some(cover),
                    projector: PROJECTOR.to_string(),
                    next_sequence: Some(Sequence::at(book.pages.len() as u64)),
                    projection: None,
                }),
            }
        })
    }
}

/// A classified failure with everything a caller reads from one.
fn failure() -> CodedError {
    let arg = |name: &str, value: &str| (name.to_string(), value.to_string());
    let listed = CodedError::new(Code::Unavailable, "ledger-disk-full", [arg("path", "/x")]);
    CodedError::new(
        Code::Unavailable,
        "ledger-unwritable",
        [arg("projector", PROJECTOR)],
    )
    .with_errors([
        listed,
        CodedError::new(Code::Unavailable, "ledger-rollback", []),
    ])
}

/// The service on tasks, as a component of this process is: called only.
struct Lanes(Arc<dyn ProjectorCoordinatorService>);

impl Step for Lanes {
    type Request = ProjectorCall;
    type Response = ProjectorAnswer;

    fn wants(&self, _stream: &Cover) -> bool {
        false
    }

    fn hand(&self, _behind: Behind) -> BoxFuture<'_, Outcome> {
        Box::pin(std::future::ready(Outcome::Parked))
    }

    fn call(&self, asked: Asked<ProjectorCall>) -> BoxFuture<'_, Answered<ProjectorAnswer>> {
        Box::pin(async move {
            Answered {
                answer: self.0.ask(&asked.request, Deadline::NONE).await,
                outcome: None,
            }
        })
    }
}

/// `service` started as a component of this process.
fn in_process(
    service: Arc<dyn ProjectorCoordinatorService>,
) -> Running<ProjectorCall, ProjectorAnswer> {
    start(
        PROJECTOR,
        Arc::new(Lanes(service)),
        CommitSignal::new().follow(),
        Limits {
            instances: NonZeroUsize::MIN,
            waiting: 4,
        },
        &TokioSpawn::current(),
        Arc::new(TokioTime::new()),
    )
}

/// `service` served over loopback, and its gRPC client.
async fn over_grpc(
    service: Arc<dyn ProjectorCoordinatorService>,
) -> impl ProjectorCoordinatorService {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bound");
    let addr = listener.local_addr().expect("an address");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ProjectorCoordinatorServiceServer::new(Server(service)))
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
    );
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .expect("a uri")
        .connect()
        .await
        .expect("connects");
    Client::new(
        ProjectorCoordinatorServiceClient::new(channel),
        Arc::new(TokioTime::new()),
    )
}

/// A book of the aggregate `aggregate`, no pages.
fn book(aggregate: &str) -> EventBook {
    EventBook {
        cover: Some(Cover {
            aggregate: aggregate.to_string(),
            ..Cover::default()
        }),
        ..EventBook::default()
    }
}

/// The suite: every case, through `client`, each answer as its caller has
/// it.
async fn suite(client: &dyn ProjectorCoordinatorService) -> Vec<Result<Projection, CodedError>> {
    let within = Deadline::within(Duration::from_millis(100));
    let not_implemented = client.handle_async(&book("ledger"), Deadline::NONE).await;
    vec![
        client.handle_sync(&book("ledger"), Deadline::NONE).await,
        client.handle_sync(&book(FAILS), Deadline::NONE).await,
        client.handle_sync(&book(STALLS), within).await,
        not_implemented.map(|()| Projection::default()),
    ]
}

/// The passed deadline, answered third, without the instant it fell: the
/// two runs fell at two instants.
fn without_the_instant(
    mut answers: Vec<Result<Projection, CodedError>>,
) -> Vec<Result<Projection, CodedError>> {
    if let Some(Err(passed)) = answers.get_mut(2) {
        let fell = passed.args.remove("deadline");
        assert!(fell.is_some(), "the instant is named: {passed}");
    }
    answers
}

/// Why: the client in this process is the gRPC client with the network
/// taken out. If one service's answers, errors or deadline differ between
/// the two, an embedded application changes behaviour when it moves a
/// component out of process, which the swap promises it never does (owner
/// ruling 2026-12-10).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn projector_service_suite_passes_over_the_local_and_the_grpc_client() {
    let service: Arc<dyn ProjectorCoordinatorService> = Arc::new(Toy);
    let running = in_process(Arc::clone(&service));
    let local = Local::<dyn ProjectorCoordinatorService>::new(running.client());
    let grpc = over_grpc(service).await;

    let over_local = without_the_instant(suite(&local).await);
    let over_grpc = without_the_instant(suite(&grpc).await);

    assert_eq!(over_local, over_grpc);
    let [projected, failed, passed, not_implemented] = &over_local[..] else {
        panic!("four cases: {over_local:?}")
    };
    assert_eq!(projected.as_ref().expect("projected").projector, PROJECTOR);
    assert_eq!(failed.as_ref().expect_err("failed"), &failure());
    let passed = passed.as_ref().expect_err("never answered");
    assert_eq!(passed.key, AngzarrReason::DeadlinePassed.as_str_name());
    let not_implemented = not_implemented.as_ref().expect_err("has no HandleAsync");
    assert_eq!(not_implemented.code, Code::Unimplemented);
}
