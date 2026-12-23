//! One suite for each coordinator service, run through its client in this
//! process and through its gRPC client over loopback, against the same
//! implementation of the service's generated trait. An embedded application
//! moves a component out of the process by swapping the one client for the
//! other (owner ruling 2026-12-10), so the two must answer alike: the same
//! messages, the same errors, key, args and listed errors, the same
//! deadline, the same bug for a panic.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::component::{
    start, Answered, Asked, Behind, Limits, Outcome, Running, Step,
};
use angzarr_embedded::angzarr_ports::{BoxFuture, CommitSignal, Time as _};
use angzarr_embedded::local::{Called, Local};
use angzarr_embedded::v1::{
    AngzarrReason, CommandBook, Cover, EventBook, Projection, ReferenceBook,
};
use angzarr_embedded::Any;
use angzarr_embedded_host::{TokioSpawn, TokioTime};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::{CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_grpc as command_grpc;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_server::CommandHandlerCoordinatorServiceServer;
use angzarr_proto_transport_distributed::v1::projector_coordinator_service_client::ProjectorCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::projector_coordinator_service_grpc as projector_grpc;
use angzarr_proto_transport_distributed::v1::projector_coordinator_service_server::ProjectorCoordinatorServiceServer;
use angzarr_proto_transport_distributed::v1::{
    command_result, command_sync_result, Accepted, AcceptedSync, CommandHandlerCoordinatorService,
    CommandResult, CommandSyncResult, HandleSyncRequest, ProjectorCoordinatorService,
    RecordSyncRequest,
};
use tonic::transport::{Channel, Endpoint};

/// The component's registered name.
const COMPONENT: &str = "ledger-balances";

/// What the service does with a book, by the aggregate its cover names;
/// any other is answered.
const FAILS: &str = "fails";
const CANCELS: &str = "cancels";
const DENIES: &str = "denies";
const PANICS: &str = "panics";
const REFUSES: &str = "refuses";
const STALLS: &str = "stalls";

const CASES: [&str; 7] = ["ledger", FAILS, CANCELS, DENIES, PANICS, REFUSES, STALLS];

/// A coordinator of either kind. What it answers names the book's
/// aggregate and the time its caller left it, in whole minutes.
struct Toy;

async fn answered(cover: Option<&Cover>, deadline: Deadline) -> Result<String, CodedError> {
    let aggregate = cover.map_or("", |cover| cover.aggregate.as_str());
    match aggregate {
        FAILS => Err(failure()),
        CANCELS => Err(CodedError::new(Code::Cancelled, "ledger-closing", [])),
        DENIES => Err(CodedError::new(Code::Unauthenticated, "ledger-locked", [])),
        PANICS => panic!("the toy's own bug"),
        STALLS => std::future::pending().await,
        _ => {
            let minutes = deadline.span().map(|span| span.as_secs().div_ceil(60));
            Ok(format!("{aggregate} within {minutes:?}"))
        }
    }
}

/// `text` as the events an answer carries.
fn events(text: String) -> Option<EventBook> {
    let cover = Some(cover(&text));
    Some(EventBook {
        cover,
        ..EventBook::default()
    })
}

fn accepted(text: String) -> Accepted {
    Accepted {
        events: events(text),
        ..Accepted::default()
    }
}

fn accepted_sync(text: String) -> AcceptedSync {
    AcceptedSync {
        events: events(text),
        ..AcceptedSync::default()
    }
}

/// The typed refusal of the `refuses` aggregate: an OK answer.
fn refusal() -> Any {
    Any {
        type_url: "/examples.ledger.Overdrawn".to_string(),
        value: vec![8, 6].into(),
    }
}

impl ProjectorCoordinatorService for Toy {
    fn handle_sync<'a>(
        &'a self,
        book: &'a EventBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Projection, CodedError>> {
        Box::pin(async move {
            Ok(Projection {
                projector: answered(book.cover.as_ref(), deadline).await?,
                ..Projection::default()
            })
        })
    }

    fn handle_async<'a>(
        &'a self,
        book: &'a EventBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<(), CodedError>> {
        Box::pin(async move { answered(book.cover.as_ref(), deadline).await.map(drop) })
    }
}

impl CommandHandlerCoordinatorService for Toy {
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        Box::pin(async move {
            let text = answered(book.cover.as_ref(), deadline).await?;
            let answer = match text.starts_with(REFUSES) {
                true => command_result::Answer::Refused(refusal()),
                false => command_result::Answer::Accepted(accepted(text)),
            };
            Ok(CommandResult {
                answer: Some(answer),
            })
        })
    }

    fn handle_async<'a>(
        &'a self,
        book: &'a CommandBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<(), CodedError>> {
        Box::pin(async move { answered(book.cover.as_ref(), deadline).await.map(drop) })
    }

    fn handle_sync<'a>(
        &'a self,
        sync: &'a HandleSyncRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        Box::pin(async move {
            let cover = sync.command.as_ref().and_then(|book| book.cover.as_ref());
            let text = answered(cover, deadline).await?;
            let answer = match text.starts_with(REFUSES) {
                true => command_sync_result::Answer::Refused(refusal()),
                false => command_sync_result::Answer::Accepted(accepted_sync(text)),
            };
            Ok(CommandSyncResult {
                answer: Some(answer),
            })
        })
    }

    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        Box::pin(async move { Ok(accepted(answered(book.cover.as_ref(), deadline).await?)) })
    }

    fn record_sync<'a>(
        &'a self,
        sync: &'a RecordSyncRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        Box::pin(async move {
            let cover = sync.fact.as_ref().and_then(|book| book.cover.as_ref());
            Ok(accepted_sync(answered(cover, deadline).await?))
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
        [arg("projector", COMPONENT)],
    )
    .with_errors([
        listed,
        CodedError::new(Code::Unavailable, "ledger-rollback", []),
    ])
}

/// A service on tasks, as a component of this process is: called only.
struct Lanes<Svc: ?Sized>(Arc<Svc>);

impl<Svc: Called + Send + Sync + ?Sized + 'static> Step for Lanes<Svc> {
    type Request = Svc::Request;
    type Response = Svc::Response;

    fn wants(&self, _stream: &Cover) -> bool {
        false
    }

    fn hand(&self, _behind: Behind) -> BoxFuture<'_, Outcome> {
        Box::pin(std::future::ready(Outcome::Parked))
    }

    fn call(&self, asked: Asked<Svc::Request>) -> BoxFuture<'_, Answered<Svc::Response>> {
        Box::pin(async move {
            Answered {
                answer: self
                    .0
                    .ask(&asked.request, asked.left(TokioTime::new().now()))
                    .await,
                outcome: None,
            }
        })
    }
}

/// `service` started as a component of this process.
fn in_process<Svc>(service: Arc<Svc>) -> Running<Svc::Request, Svc::Response>
where
    Svc: Called + Send + Sync + ?Sized + 'static,
{
    start(
        COMPONENT,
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

/// The toy served over loopback, as both services, and a channel to it.
async fn served() -> Channel {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bound");
    let addr = listener.local_addr().expect("an address");
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ProjectorCoordinatorServiceServer::new(
                projector_grpc::Server(Arc::new(Toy)),
            ))
            .add_service(CommandHandlerCoordinatorServiceServer::new(
                command_grpc::Server(Arc::new(Toy)),
            ))
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
    );
    Endpoint::from_shared(format!("http://{addr}"))
        .expect("a uri")
        .connect()
        .await
        .expect("connects")
}

fn cover(aggregate: &str) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        ..Cover::default()
    }
}

/// What a caller has of one call: its answer as text, or its error, a
/// passed deadline without the instant it fell (two runs fall at two).
type Told = Result<String, CodedError>;

fn told<T: std::fmt::Debug>(answer: Result<T, CodedError>) -> Told {
    let answer = answer.map(|answer| format!("{answer:?}"));
    answer.map_err(|mut error| {
        if error.key == AngzarrReason::DeadlinePassed.as_str_name() {
            let fell = error.args.remove("deadline");
            assert!(fell.is_some(), "the instant is named: {error}");
        }
        error
    })
}

/// The time each case is given: one the service outlasts for the one that
/// never answers, an hour for every other.
fn given(case: &str) -> Deadline {
    Deadline::within(match case {
        STALLS => Duration::from_millis(100),
        _ => Duration::from_secs(3600),
    })
}

/// The projector coordinator's suite: every case of every call.
async fn projector_suite(client: &dyn ProjectorCoordinatorService) -> Vec<(String, Told)> {
    let mut answers = Vec::new();
    for case in CASES {
        let book = EventBook {
            cover: Some(cover(case)),
            ..EventBook::default()
        };
        let synced = told(client.handle_sync(&book, given(case)).await);
        answers.push((format!("HandleSync {case}"), synced));
        let handled = told(client.handle_async(&book, given(case)).await);
        answers.push((format!("HandleAsync {case}"), handled));
    }
    answers
}

/// The command handler coordinator's suite: every case of every call.
async fn command_suite(client: &dyn CommandHandlerCoordinatorService) -> Vec<(String, Told)> {
    let mut answers = Vec::new();
    for case in CASES {
        let command = CommandBook {
            cover: Some(cover(case)),
            ..CommandBook::default()
        };
        let fact = ReferenceBook {
            cover: Some(cover(case)),
            ..ReferenceBook::default()
        };
        let handle_sync = HandleSyncRequest {
            command: Some(command.clone()),
            projectors: Vec::new(),
        };
        let record_sync = RecordSyncRequest {
            fact: Some(fact.clone()),
            projectors: Vec::new(),
        };
        let within = given(case);
        let calls = [
            ("Handle", told(client.handle(&command, within).await)),
            (
                "HandleAsync",
                told(client.handle_async(&command, within).await),
            ),
            (
                "HandleSync",
                told(client.handle_sync(&handle_sync, within).await),
            ),
            ("Record", told(client.record(&fact, within).await)),
            (
                "RecordSync",
                told(client.record_sync(&record_sync, within).await),
            ),
        ];
        answers.extend(calls.map(|(call, answer)| (format!("{call} {case}"), answer)));
    }
    answers
}

/// What every case comes to, whichever client asked: held beside the
/// comparison, so that two clients wrong alike do not pass.
fn held(answers: &[(String, Told)]) {
    for (call, answer) in answers {
        let case = call.rsplit(' ').next().unwrap_or_default();
        let key = answer.as_ref().err().map(|error| error.key.as_str());
        match case {
            FAILS => assert_eq!(answer.as_ref().err(), Some(&failure()), "{call}"),
            CANCELS => assert_eq!(key, Some("ledger-closing"), "{call}"),
            DENIES => assert_eq!(key, Some("ledger-locked"), "{call}"),
            PANICS => assert_eq!(answer.as_ref().err(), Some(&CodedError::panicked())),
            STALLS => {
                let passed = AngzarrReason::DeadlinePassed.as_str_name();
                assert_eq!(key, Some(passed), "{call}");
            }
            _ => assert!(answer.is_ok(), "{call}: {answer:?}"),
        }
    }
}

/// Why: the client in this process is the gRPC client with the network
/// taken out. If one service's answers, errors, deadline or bugs differ
/// between the two, an embedded application changes behaviour when it moves
/// a component out of process, which the swap promises it never does (owner
/// ruling 2026-12-10).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn projector_service_suite_passes_over_the_local_and_the_grpc_client() {
    let running = in_process::<dyn ProjectorCoordinatorService>(Arc::new(Toy));
    let local = Local::<dyn ProjectorCoordinatorService>::new(running.client());
    let grpc = projector_grpc::Client::new(
        COMPONENT,
        ProjectorCoordinatorServiceClient::new(served().await),
        Arc::new(TokioTime::new()),
    );

    let over_local = projector_suite(&local).await;
    assert_eq!(over_local, projector_suite(&grpc).await);
    held(&over_local);
    let answer = over_local[0].1.as_deref().expect("projected");
    assert!(answer.contains("ledger within Some(60)"), "{answer}");
}

/// Why: as the projector's, for the service a command crosses to its
/// aggregate by, a typed refusal (an answer, never an error) among its
/// cases.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn command_service_suite_passes_over_the_local_and_the_grpc_client() {
    let running = in_process::<dyn CommandHandlerCoordinatorService>(Arc::new(Toy));
    let local = Local::<dyn CommandHandlerCoordinatorService>::new(running.client());
    let grpc = command_grpc::Client::new(
        COMPONENT,
        CommandHandlerCoordinatorServiceClient::new(served().await),
        Arc::new(TokioTime::new()),
    );

    let over_local = command_suite(&local).await;
    assert_eq!(over_local, command_suite(&grpc).await);
    held(&over_local);
    let answer = over_local[0].1.as_deref().expect("accepted");
    assert!(answer.contains("ledger within Some(60)"), "{answer}");
    let refused = (over_local.iter())
        .filter(|(call, answer)| {
            let overdrawn = |text: &String| text.contains("Overdrawn");
            call.ends_with(REFUSES) && answer.as_ref().is_ok_and(overdrawn)
        })
        .count();
    assert_eq!(refused, 2, "Handle and HandleSync: {over_local:?}");
}
