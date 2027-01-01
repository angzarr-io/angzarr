use std::collections::BTreeMap;
use std::future::Future;

use angzarr_embedded::{class, Class};
use angzarr_proto::google::rpc;
use angzarr_proto::v1::reason_args as args;
use angzarr_proto::Any;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::CommandHandlerCoordinatorService as _;
use prost::Message;
use tonic::Code;
use tonic_types::pb::{ErrorInfo, Status as RpcStatus};

use super::*;
use crate::RemoteCoordinator;

/// `status` as the generated client reads one from `component`'s child.
fn answered(component: &str, status: &tonic::Status) -> CodedError {
    let path = "io.angzarr.component.v1.PolicyService/React";
    let of = Logic::Component(component);
    angzarr_proto_status::call::failed(angzarr_proto_status::call::Call { of, path }, status)
}

/// What tonic gives where nothing listens: a status that no server sent, whose
/// source is the transport's error.
pub(crate) fn refused_connection() -> tonic::Status {
    let mut refused = tonic::Status::unavailable("tcp connect error");
    let text = "connection refused".into();
    refused.set_source(Arc::new(tonic::ConnectError(text)));
    refused
}

/// A status as a child answers it: code and message, and its details the
/// encoded `google.rpc.Status` carrying them again with the details.
pub(crate) fn status_with_details(code: Code, message: &str, details: Vec<Any>) -> tonic::Status {
    let details = RpcStatus {
        code: code as i32,
        message: message.to_string(),
        // tonic-types' `Status` holds prost-types' `Any`.
        details: details.into_iter().map(Into::into).collect(),
    };
    tonic::Status::with_details(code, message, details.encode_to_vec().into())
}

pub(crate) fn error_info(reason: &str, metadata: &[(&str, &str)]) -> Any {
    let info = ErrorInfo {
        reason: reason.to_string(),
        domain: "angzarr.io".to_string(),
        metadata: metadata
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
    };
    Any {
        type_url: "type.googleapis.com/google.rpc.ErrorInfo".to_string(),
        value: info.encode_to_vec().into(),
    }
}

fn refusal() -> Any {
    Any {
        type_url: "/examples.blackjack.TableFull".to_string(),
        value: vec![8, 6].into(),
    }
}

/// A FAILED_PRECONDITION keeps its reason and metadata; a typed detail
/// beside them is not carried, since a refusal is an OK answer, never a
/// status (decision 14.124).
#[test]
fn a_failed_precondition_keeps_its_reason_and_carries_no_object() {
    let status = status_with_details(
        Code::FailedPrecondition,
        "table is full",
        vec![error_info("TABLE_FULL", &[("seats", "6")]), refusal()],
    );
    let coded = answered("player", &status);
    assert_eq!(
        coded,
        CodedError {
            errors: Vec::new(),
            key: "TABLE_FULL".to_string(),
            args: BTreeMap::from([("seats".to_string(), "6".to_string())]),
            code: rpc::Code::FailedPrecondition,
        }
    );
    assert!(!is_retryable(&coded));
}

/// The detail order is not the contract: the ErrorInfo is found after
/// another detail too.
#[test]
fn the_error_info_is_found_after_another_detail_too() {
    let status = status_with_details(
        Code::FailedPrecondition,
        "table is full",
        vec![refusal(), error_info("TABLE_FULL", &[])],
    );
    let coded = answered("player", &status);
    assert_eq!(coded.key, "TABLE_FULL");
}

#[test]
fn an_unavailable_status_is_retryable() {
    let coded = answered("player", &refused_connection());
    assert_eq!(
        coded.key,
        angzarr_proto::v1::AngzarrReason::HandlerUnavailable.as_str_name()
    );
    assert_eq!(
        coded.args,
        BTreeMap::from([
            (args::NAME.to_string(), "player".to_string()),
            (args::COMPONENT.to_string(), "player".to_string()),
            (
                angzarr_proto::v1::reason_args::CAUSE.to_string(),
                causes::TRANSPORT.to_string()
            ),
            // The transport's own text, verbatim: a third party's.
            (
                angzarr_proto::v1::reason_args::EXT_ERR_TXT.to_string(),
                "connection refused".to_string()
            ),
        ])
    );
    assert!(is_retryable(&coded));
}

#[test]
fn a_child_not_running_is_retryable() {
    let coded = unavailable(Logic::Component("player"), causes::NOT_RUNNING);
    assert_eq!(
        coded,
        CodedError {
            errors: Vec::new(),
            key: angzarr_proto::v1::AngzarrReason::HandlerUnavailable
                .as_str_name()
                .to_string(),
            args: BTreeMap::from([
                (args::NAME.to_string(), "player".to_string()),
                (args::COMPONENT.to_string(), "player".to_string()),
                (
                    angzarr_proto::v1::reason_args::CAUSE.to_string(),
                    causes::NOT_RUNNING.to_string()
                ),
            ]),
            code: rpc::Code::Unavailable,
        }
    );
    assert!(is_retryable(&coded));
}

/// Why (reason-keys.md section 10.8): whoever reads the error knows an aggregate by the
/// name of its streams, which its component's name need not be, and an event handler by
/// its own. One argument for both would hold now the one and now the other.
#[tokio::test]
async fn logic_that_gave_no_answer_is_named_as_an_aggregate_or_as_a_handler() {
    let component = || "task".to_string();
    let owned = pb::AggregateDescriptor {
        aggregate: "tasks".to_string(),
        ..Default::default()
    };
    let descriptor = pb::ComponentDescriptor {
        name: component(),
        program_version: "1".to_string(),
        kind: Some(pb::component_descriptor::Kind::Aggregate(owned)),
    };
    let away = Arc::new(Link::default());
    away.withdraw(causes::NOT_RUNNING);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let nobody = Arc::new(Link::default());
    nobody.publish(lazily(addr));
    for (link, cause) in [(away, causes::NOT_RUNNING), (nobody, causes::TRANSPORT)] {
        let link = || Arc::clone(&link);
        let named = |error: Option<CodedError>| {
            let args = error.expect("nobody is there").args;
            assert_eq!(args[args::CAUSE], cause);
            [args::AGGREGATE, args::COMPONENT].map(|name| args.get(name).cloned())
        };
        let tasks = RemoteCommandHandler::new(component(), descriptor.clone(), link(), timed(LONG));
        let asked = tasks.handle(&Default::default(), Deadline::NONE).await;
        assert_eq!(named(asked.err()), [Some("tasks".to_string()), None]);
        let policy = RemotePolicyHandler::new(component(), Default::default(), link(), timed(LONG));
        let asked = policy.react(&event_of("tasks"), Deadline::NONE).await;
        assert_eq!(named(asked.err()), [None, Some(component())]);
        // A sidecar is named by whom it upcasts for: its own name is in no message.
        let served = component();
        let sidecar = RemoteUpcaster::new("old".to_string(), served, link(), timed(LONG));
        let mut owns = Registry::new();
        owns.command_handler("tasks", tasks, descriptor.clone())
            .unwrap();
        let call = cpb::UpcastCall {
            payloads: vec![Default::default()],
        };
        for (registry, want) in [
            (owns, [Some("tasks".to_string()), None]),
            (Registry::new(), [None, Some(component())]),
        ] {
            let asked = sidecar
                .within(&registry)
                .upcast(&call, Deadline::NONE)
                .await;
            assert_eq!(named(asked.err()), want);
        }
    }
}

/// An unreachable remote handler is answered under the spec's key
/// (decision 14.49): ANGZARR_REASON_HANDLER_UNAVAILABLE, UNAVAILABLE, a
/// retryable bug.
#[test]
fn unavailability_is_the_specs_key() {
    assert_eq!(
        unavailable(Logic::Component("player"), causes::TIMEOUT).key,
        "ANGZARR_REASON_HANDLER_UNAVAILABLE"
    );
    assert_eq!(
        unavailable(Logic::Component("player"), causes::TIMEOUT).code,
        rpc::Code::Unavailable
    );
}

/// Another coded failure keeps its code and its gRPC code, and is not
/// retried: it would fail the same way again. The router's own error on
/// malformed input arrives INTERNAL, a bug (the owner's
/// ruling).
#[test]
fn another_status_keeps_its_code() {
    let status = status_with_details(
        Code::Internal,
        "ANGZARR_REASON_UNKNOWN_COMMAND_TYPE",
        vec![error_info(
            AngzarrReason::UnknownCommandType.as_str_name(),
            &[("type_url", "/x.Y")],
        )],
    );
    let coded = answered("player", &status);
    assert_eq!(coded.key, AngzarrReason::UnknownCommandType.as_str_name());
    assert_eq!(
        coded.args,
        BTreeMap::from([("type_url".to_string(), "/x.Y".to_string())])
    );
    assert_eq!(coded.code, rpc::Code::Internal);
    assert!(!is_retryable(&coded));
}

/// A status with no ErrorInfo is a failure no one classified (review r4
/// F9): `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`, with the `cause` its key
/// requires, the status code's name, and the child's own text verbatim as
/// the cause's `ext_err_txt`: a Python child's uncaught exception reaches
/// the caller and the dead letter, not only the child's stderr. A status
/// with no message has no text to carry.
#[test]
fn a_status_without_error_info_is_unhandled_its_code_and_text_the_cause() {
    let raised = "Exception calling application: KeyError('x')";
    let coded = answered("player", &tonic::Status::internal(raised));
    assert_eq!(
        coded.key,
        AngzarrReason::UnhandledHandlerError.as_str_name()
    );
    let ext_err_txt = format!("{}.{}", args::CAUSE, args::EXT_ERR_TXT);
    assert_eq!(
        coded.args,
        BTreeMap::from([
            (args::CAUSE.to_string(), "INTERNAL".to_string()),
            (ext_err_txt, raised.to_string()),
        ])
    );
    assert_eq!(coded.code, rpc::Code::Internal);
    assert!(!is_retryable(&coded));
    let silent = answered("player", &tonic::Status::data_loss(""));
    assert_eq!(
        silent.args,
        BTreeMap::from([(args::CAUSE.to_string(), "DATA_LOSS".to_string())])
    );
}

/// Every gRPC code but two survives exactly, so the status decides the class
/// (decision 14.37). CANCELLED is a retryable bug; UNAUTHENTICATED is a fatal
/// one.
#[test]
fn each_status_code_keeps_its_own() {
    for (code, grpc) in [
        (Code::InvalidArgument, rpc::Code::InvalidArgument),
        (Code::NotFound, rpc::Code::NotFound),
        (Code::FailedPrecondition, rpc::Code::FailedPrecondition),
        (Code::AlreadyExists, rpc::Code::AlreadyExists),
        (Code::OutOfRange, rpc::Code::OutOfRange),
        (Code::PermissionDenied, rpc::Code::PermissionDenied),
        (Code::Aborted, rpc::Code::Aborted),
        (Code::Unimplemented, rpc::Code::Unimplemented),
        (Code::DataLoss, rpc::Code::DataLoss),
        (Code::Internal, rpc::Code::Internal),
        (Code::Unknown, rpc::Code::Unknown),
        (Code::Unavailable, rpc::Code::Unavailable),
        (Code::DeadlineExceeded, rpc::Code::DeadlineExceeded),
        (Code::ResourceExhausted, rpc::Code::ResourceExhausted),
    ] {
        let status = status_with_details(code, "m", vec![error_info("SOME_REASON", &[])]);
        assert_eq!(answered("player", &status).code, grpc, "{code:?}");
    }
    let status = status_with_details(Code::Cancelled, "m", vec![error_info("SOME_REASON", &[])]);
    assert_eq!(
        class(answered("player", &status).code as i32),
        Class::BugRetryable
    );
}

/// A remote that answers UNAUTHENTICATED holds a bad or revoked credential,
/// and no retry changes that: the failure is non-retryable (a fatal bug, so
/// the caller reports and stops), with or without error details, for a
/// remote component and for a RemoteCoordinator alike.
#[test]
fn an_unauthenticated_status_is_not_retried() {
    let detailed = status_with_details(
        Code::Unauthenticated,
        "m",
        vec![error_info("TOKEN_REVOKED", &[])],
    );
    let bare = tonic::Status::unauthenticated("m");
    for status in [detailed, bare] {
        let coded = answered("player", &status);
        assert_eq!(class(coded.code as i32), Class::BugFatal);
        assert!(!is_retryable(&coded));
    }
}

/// No text crosses the boundary with a key (decision 14.37): the message
/// of a child's status that carries an ErrorInfo is never forwarded, in a
/// field or an arg; the reason key and its metadata are what the router
/// gets.
#[test]
fn a_childs_status_message_is_not_forwarded() {
    for code in [Code::FailedPrecondition, Code::Internal, Code::Aborted] {
        let status = status_with_details(
            code,
            "the table is full, try another",
            vec![error_info("TABLE_FULL", &[("seats", "6")])],
        );
        let coded = answered("player", &status);
        assert!(
            !format!("{coded:?}").contains("the table is full"),
            "{coded:?}"
        );
        assert_eq!(coded.to_string(), "TABLE_FULL seats=6");
    }
}

/// A child's failure under `code`, a business status: its reason and
/// metadata kept, under `grpc`, and not retried.
fn refused_under(code: Code, grpc: rpc::Code) {
    let status = status_with_details(
        code,
        "The seat is taken",
        vec![error_info("SEAT_TAKEN", &[("seat", "3")]), refusal()],
    );
    let coded = answered("player", &status);
    assert_eq!(coded.key, "SEAT_TAKEN", "{code:?}");
    assert_eq!(
        coded.args,
        BTreeMap::from([("seat".to_string(), "3".to_string())]),
        "{code:?}"
    );
    assert_eq!(coded.code, grpc, "{code:?}");
    assert!(!is_retryable(&coded), "{code:?}");
}

#[test]
fn a_childs_invalid_argument_keeps_its_reason() {
    refused_under(Code::InvalidArgument, rpc::Code::InvalidArgument);
}

#[test]
fn a_childs_not_found_keeps_its_reason() {
    refused_under(Code::NotFound, rpc::Code::NotFound);
}

/// ALREADY_EXISTS is a business status: it arrives as itself.
#[test]
fn a_childs_already_exists_keeps_its_reason() {
    refused_under(Code::AlreadyExists, rpc::Code::AlreadyExists);
}

/// OUT_OF_RANGE is a business status: it arrives as itself.
#[test]
fn a_childs_out_of_range_keeps_its_reason() {
    refused_under(Code::OutOfRange, rpc::Code::OutOfRange);
}

/// PERMISSION_DENIED is a business status: it arrives as itself.
#[test]
fn a_childs_permission_denied_keeps_its_reason() {
    refused_under(Code::PermissionDenied, rpc::Code::PermissionDenied);
}

/// A child's bug (INTERNAL, UNKNOWN, DATA_LOSS) keeps its reason and its
/// status, and is not retried.
#[test]
fn a_childs_bug_status_keeps_its_reason() {
    for (code, grpc) in [
        (Code::Internal, rpc::Code::Internal),
        (Code::Unknown, rpc::Code::Unknown),
        (Code::DataLoss, rpc::Code::DataLoss),
    ] {
        let status = status_with_details(
            code,
            "broke",
            vec![error_info("PLAYER_BROKE", &[]), refusal()],
        );
        let coded = answered("player", &status);
        assert_eq!(coded.key, "PLAYER_BROKE", "{code:?}");
        assert_eq!(coded.code, grpc, "{code:?}");
        assert!(!is_retryable(&coded), "{code:?}");
    }
}

/// The retried statuses keep their class (decision 14.37): a child's
/// UNAVAILABLE with no details is a failure that no one classified, its own and
/// not the connection's; one it sent with its reason, and a DEADLINE_EXCEEDED or RESOURCE_EXHAUSTED,
/// keeps the reason, a retryable bug; an UNIMPLEMENTED keeps it, a bug that no wait mends; an ABORTED keeps the reason, a
/// business answer to return at once.
#[test]
fn a_childs_retryable_status_keeps_its_class() {
    let bare = answered("player", &tonic::Status::unavailable("gone"));
    assert_eq!(bare.key, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert!(!is_retryable(&bare), "it was reached");
    assert_eq!(class(bare.code as i32), Class::BugRetryable);
    for code in [
        Code::Unavailable,
        Code::DeadlineExceeded,
        Code::ResourceExhausted,
        Code::Aborted,
        Code::Unimplemented,
    ] {
        let status =
            status_with_details(code, "m", vec![error_info("PLAYER_BUSY", &[]), refusal()]);
        let coded = answered("player", &status);
        assert_eq!(coded.key, "PLAYER_BUSY", "{code:?}");
        let expected = match code {
            Code::Aborted => Class::BusinessImmediate,
            Code::Unimplemented => Class::BugFatal,
            _ => Class::BugRetryable,
        };
        assert_eq!(class(coded.code as i32), expected, "{code:?}");
    }
}

/// UNKNOWN is the transport's only when the transport is its source; a
/// child's own UNKNOWN is a failure no one classified.
#[test]
fn a_childs_own_unknown_is_unhandled() {
    let coded = answered("player", &tonic::Status::unknown("what"));
    assert_eq!(
        coded.key,
        AngzarrReason::UnhandledHandlerError.as_str_name()
    );
    assert!(!is_retryable(&coded));
}

#[test]
fn only_unavailability_is_retryable() {
    let coded = |grpc| CodedError {
        errors: Vec::new(),
        key: "SEAT_MOVED".to_string(),
        args: BTreeMap::new(),
        code: grpc,
    };
    assert!(!is_retryable(&coded(rpc::Code::InvalidArgument)));
    assert!(!is_retryable(&coded(rpc::Code::Aborted)));
}

/// Why: a remote store's failure whose rollback failed too (a cascade) is
/// every error; the coordinator's status carries them typed in its
/// `DiagnosticList` detail beside its one `ErrorInfo`, and the host reads
/// them all, in order, each with its own args: not the first `ErrorInfo`
/// alone, which held only the cascade's key.
#[test]
fn a_coordinators_cascade_arrives_with_each_of_its_errors() {
    use angzarr_proto::google::rpc::Code as Status;
    let cascade =
        CodedError::new(Status::Aborted, "angzarr-ports-store-cascade", []).with_errors([
            CodedError::new(
                Status::Aborted,
                "angzarr-ports-store-conflict",
                [("expected".to_string(), "1".to_string())],
            ),
            CodedError::new(Status::Unavailable, "ANGZARR_REASON_STORE_UNAVAILABLE", []),
        ]);
    let coded = answered("player", &angzarr_coordinator_grpc::status_of(&cascade));
    assert_eq!(coded.key, "angzarr-ports-store-cascade");
    assert_eq!(coded.code, rpc::Code::Aborted);
    assert!(coded.args.is_empty(), "{:?}", coded.args);
    let listed: Vec<(&str, &BTreeMap<String, String>)> = (coded.errors.iter())
        .map(|e| (e.key.as_str(), &e.args))
        .collect();
    assert_eq!(
        listed,
        [
            (
                "angzarr-ports-store-conflict",
                &BTreeMap::from([("expected".to_string(), "1".to_string())])
            ),
            ("ANGZARR_REASON_STORE_UNAVAILABLE", &BTreeMap::new()),
        ]
    );
}

/// Why: a lone error's list holds the error itself; read, it is that
/// error, listing nothing, its args typed as the child wrote them.
#[test]
fn a_lone_errors_list_of_itself_is_that_error_listing_nothing() {
    use angzarr_proto::v1::{Diagnostic, DiagnosticArg, DiagnosticList};
    let item = Diagnostic {
        code: "TABLE_FULL".to_string(),
        typed_args: vec![DiagnosticArg::text("seats", "6")],
    };
    let list = Any {
        type_url: "type.googleapis.com/io.angzarr.v1.DiagnosticList".to_string(),
        value: DiagnosticList { items: vec![item] }.encode_to_vec().into(),
    };
    let status = status_with_details(
        Code::FailedPrecondition,
        "TABLE_FULL",
        vec![error_info("TABLE_FULL", &[("seats", "6")]), list],
    );
    let coded = answered("player", &status);
    assert_eq!(
        coded,
        CodedError {
            errors: Vec::new(),
            key: "TABLE_FULL".to_string(),
            args: BTreeMap::from([("seats".to_string(), "6".to_string())]),
            code: rpc::Code::FailedPrecondition,
        }
    );
}

/// A policy served over loopback, as a child serves one. It answers the
/// books of the aggregate `stalls` never, panics on `panics`, fails
/// `fails` and answers any other; it has no refusal callback.
struct Toy {
    /// The time each call's caller left it.
    given: std::sync::Mutex<Vec<Deadline>>,
}

impl PolicyService for Toy {
    fn react<'a>(
        &'a self,
        req: &'a cpb::EventCall,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        self.given.lock().unwrap().push(deadline);
        Box::pin(async move {
            match req.cover.aggregate.as_str() {
                "stalls" => std::future::pending().await,
                "panics" => panic!("the toy's own bug"),
                "fails" => Err(CodedError::new(rpc::Code::Internal, "toy-broke", [])),
                _ => Ok(cpb::ReactResponse::default()),
            }
        })
    }
}

/// `routes` served over loopback, a remote component's connected link to it.
pub(crate) async fn child(routes: tonic::service::Routes) -> Arc<Link> {
    let link = Arc::new(Link::default());
    *link.channel.write().unwrap() = Ok(connected(routes).await);
    link
}

/// `routes` served over loopback, one connection to them.
pub(crate) async fn connected(routes: tonic::service::Routes) -> Channel {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_routes(routes)
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
    );
    tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap()
}

/// A call timeout of `timeout`, on the host's time.
pub(super) fn timed(timeout: Duration) -> Timed {
    (timeout, Arc::new(crate::TokioTime::new()))
}

/// The toy behind a remote handler whose own call timeout is `timeout`.
async fn remote_toy(timeout: Duration) -> (Arc<Toy>, RemotePolicyHandler) {
    use angzarr_proto_component::v1::policy_service_server::PolicyServiceServer;
    let toy = Arc::new(Toy {
        given: Default::default(),
    });
    let served = PolicyServiceServer::new(policy_service_grpc::Server(Arc::clone(&toy)));
    let link = child(tonic::service::Routes::new(served)).await;
    let descriptor = Default::default();
    let handler = RemotePolicyHandler::new("player".to_string(), descriptor, link, timed(timeout));
    (toy, handler)
}

fn event_of(aggregate: &str) -> cpb::EventCall {
    let cover = pb::Cover {
        aggregate: aggregate.to_string(),
        ..Default::default()
    };
    cpb::EventCall {
        cover,
        ..Default::default()
    }
}

pub(super) const LONG: Duration = Duration::from_secs(30);
const SHORT: Duration = Duration::from_millis(100);

/// Why (Q12): the caller's own deadline is no outage of the child's. Read
/// as HANDLER_UNAVAILABLE it would be retried as one, and the child, never
/// told the time, would go on working for nobody.
#[tokio::test]
async fn a_callers_deadline_reaches_the_child_and_is_answered_as_passed() {
    let (toy, handler) = remote_toy(LONG).await;
    let within = Deadline::within(SHORT);
    let error = (handler.react(&event_of("stalls"), within).await).expect_err("never answered");
    assert_eq!(error.key, AngzarrReason::DeadlinePassed.as_str_name());
    assert_eq!(error.code, rpc::Code::DeadlineExceeded);
    assert_eq!(*toy.given.lock().unwrap(), [within]);
}

/// Why: the call timeout is the host's bound on a child that hangs, not its
/// caller's: past it the child is unavailable, and tried again.
#[tokio::test]
async fn a_child_past_the_call_timeout_is_unavailable() {
    let (toy, handler) = remote_toy(SHORT).await;
    for deadline in [Deadline::NONE, Deadline::within(LONG)] {
        let error = (handler.react(&event_of("stalls"), deadline).await).expect_err("never");
        assert_eq!(
            error,
            unavailable(Logic::Component("player"), causes::TIMEOUT)
        );
    }
    let given = [Deadline::NONE, Deadline::within(LONG)];
    assert_eq!(*toy.given.lock().unwrap(), given);
}

/// Why: a library waits only on its host's time. The call timeout is an hour
/// of the host's, which the test lets pass; one kept on tokio's timer would
/// hold the call for a real one.
#[tokio::test(flavor = "multi_thread")]
async fn a_calls_timeout_passes_on_the_hosts_time() {
    const HOUR: Duration = Duration::from_secs(3_600);
    let clock = crate::clock::ManualClock::new();
    let (_, mut handler) = remote_toy(LONG).await;
    let remote = Arc::get_mut(&mut handler.inner).expect("no call is out");
    (remote.call_timeout, remote.time) = (HOUR, clock.clone());
    let passes = tokio::task::spawn_blocking(move || clock.advance(HOUR));
    let book = event_of("stalls");
    let call = tokio::time::timeout(LONG, handler.react(&book, Deadline::NONE));
    let error = call
        .await
        .expect("held on tokio's time")
        .expect_err("never");
    assert_eq!(
        error,
        unavailable(Logic::Component("player"), causes::TIMEOUT)
    );
    passes.await.unwrap();
}

/// Why: a component answers alike in this process and as a child: its
/// answer, its failure, its panic and a call it left out.
#[tokio::test]
async fn a_child_answers_as_the_service_it_serves() {
    let (toy, handler) = remote_toy(LONG).await;
    for aggregate in ["account", "fails"] {
        let book = event_of(aggregate);
        // Its gRPC side says which event it answers.
        let here = toy.react(&book, Deadline::NONE).await;
        let here = here.map(|answer| cpb::ReactResponse {
            sequence: Some(pb::Sequence::at(0)),
            ..answer
        });
        let there = handler.react(&book, Deadline::NONE).await;
        assert_eq!(there, here, "{aggregate}");
    }
    let panicked = handler.react(&event_of("panics"), Deadline::NONE).await;
    let panicked = panicked.expect_err("a crash");
    assert_eq!(panicked, CodedError::panicked());
    assert_eq!(panicked.code, rpc::Code::Unavailable, "it is tried again");
    let refused = pb::RefusedCommand::default();
    let here = toy.handle_refusal(&refused, Deadline::NONE).await;
    let there = handler.handle_refusal(&refused, Deadline::NONE).await;
    assert_eq!(there, here);
    assert!(there.is_err());
}

/// Every component's service at once, each call noting its name and the
/// time its caller left it.
#[derive(Default)]
struct Told(std::sync::Mutex<Vec<(&'static str, Deadline)>>);

macro_rules! tells {
    ($service:ident: $($call:ident($request:ty) -> $answer:ty),+ $(,)?) => {
        impl $service for Told {
            $(fn $call<'a>(
                &'a self,
                _: &'a $request,
                deadline: Deadline,
            ) -> BoxFuture<'a, Result<$answer, CodedError>> {
                self.0.lock().unwrap().push((stringify!($call), deadline));
                Box::pin(std::future::ready(Ok(Default::default())))
            })+
        }
    };
}

tells!(CommandHandlerService:
    handle(cpb::HandleCall) -> cpb::HandleResponse,
    record(cpb::RecordCall) -> cpb::RecordResponse,
);
tells!(PolicyService:
    react(cpb::EventCall) -> cpb::ReactResponse,
    handle_refusal(pb::RefusedCommand) -> cpb::HandleRefusalResponse,
);
tells!(ProjectorService:
    project(cpb::EventCall) -> cpb::ProjectResponse,
);
tells!(ReactorService:
    verdict(cpb::VerdictRequest) -> cpb::VerdictResponse,
    react(cpb::ReactorTrigger) -> cpb::ReactorResponse,
    handle_refusal(cpb::ReactorRefusal) -> cpb::HandleRefusalResponse,
);
tells!(UpcasterService: upcast(cpb::UpcastCall) -> Vec<cpb::UpcastResponse>);

/// `told`, every service of it served.
fn all_of<T>(told: &Arc<T>) -> tonic::service::Routes
where
    T: CommandHandlerService
        + PolicyService
        + ProjectorService
        + ReactorService
        + UpcasterService
        + 'static,
{
    use angzarr_proto_component::v1::{
        command_handler_service_server::CommandHandlerServiceServer,
        policy_service_server::PolicyServiceServer,
        projector_service_server::ProjectorServiceServer,
        reactor_service_server::ReactorServiceServer,
        upcaster_service_server::UpcasterServiceServer,
    };
    let told = || Arc::clone(told);
    let commands = command_handler_service_grpc::Server(told());
    let mut routes = tonic::service::RoutesBuilder::default();
    routes
        .add_service(CommandHandlerServiceServer::new(commands))
        .add_service(PolicyServiceServer::new(
            policy_service_grpc::Server(told()),
        ))
        .add_service(ProjectorServiceServer::new(projector_service_grpc::Server(
            told(),
        )))
        .add_service(ReactorServiceServer::new(reactor_service_grpc::Server(
            told(),
        )))
        .add_service(UpcasterServiceServer::new(upcaster_service_grpc::Server(
            told(),
        )));
    routes.routes()
}

/// Why: each remote component hands on each call it is asked by hand.
/// One that drops the deadline, or makes another call than it was asked,
/// shows only once a caller sets one.
#[tokio::test]
async fn every_call_asked_of_a_remote_component_hands_on_its_deadline() {
    let told = Arc::<Told>::default();
    let link = child(all_of(&told)).await;
    let link = || Arc::clone(&link);
    let name = || "toy".to_string();
    let within = Deadline::within(LONG);

    let aggregate = RemoteCommandHandler::new(name(), Default::default(), link(), timed(LONG));
    let _ = aggregate.handle(&Default::default(), within).await;
    let _ = aggregate.record(&Default::default(), within).await;
    let policy = RemotePolicyHandler::new(name(), Default::default(), link(), timed(LONG));
    let _ = policy.react(&Default::default(), within).await;
    let _ = policy.handle_refusal(&Default::default(), within).await;
    let projector = RemoteProjectorHandler::new(name(), Default::default(), link(), timed(LONG));
    let _ = projector.project(&Default::default(), within).await;
    let reactor = RemoteReactorHandler::new(name(), Default::default(), link(), timed(LONG));
    let _ = reactor.verdict(&Default::default(), within).await;
    let _ = reactor.react(&Default::default(), within).await;
    let _ = reactor.handle_refusal(&Default::default(), within).await;
    let upcaster = RemoteUpcaster::new(name(), name(), link(), timed(LONG));
    let _ = upcaster.upcast(&Default::default(), within).await;

    let made = [
        "handle",
        "record",
        "react",
        "handle_refusal",
        "project",
        "verdict",
        "react",
        "handle_refusal",
        "upcast",
    ];
    assert_eq!(*told.0.lock().unwrap(), made.map(|call| (call, within)));
}

/// A message whose encoding panics.
pub(crate) fn unwritable() -> Any {
    let type_url = "/test.table.v1.Unwritable".to_string();
    angzarr_proto::payload::made(type_url, (), |()| panic!("it cannot be encoded"))
}

/// A call that a service holds until the test lets it go, so that whatever
/// else the test asks is asked beside it.
#[derive(Default)]
pub(crate) struct Held {
    begun: tokio::sync::Notify,
    ended: tokio::sync::Notify,
    /// How often it was asked.
    asked: std::sync::atomic::AtomicUsize,
}

impl Held {
    /// The service's side: answers once [`Held::beside`] is done.
    pub(crate) async fn answer(&self) {
        self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.begun.notify_one();
        self.ended.notified().await;
    }

    /// What `held`, a call that is in [`Held::answer`], and `others`, made
    /// while it is there, come to. The held call was asked once: it was not
    /// lost and asked again.
    pub(crate) async fn beside<H, O>(
        &self,
        held: impl std::future::Future<Output = H>,
        others: impl std::future::Future<Output = O>,
    ) -> (H, O) {
        let others = async {
            self.begun.notified().await;
            let came_to = others.await;
            self.ended.notify_one();
            came_to
        };
        let both = tokio::time::timeout(LONG, async { tokio::join!(held, others) });
        let both = both.await.expect("both are answered");
        assert_eq!(self.asked.load(std::sync::atomic::Ordering::SeqCst), 1);
        both
    }
}

/// A child that holds each command, and whose other answers cannot be encoded.
#[derive(Default)]
struct Unwritable(Held);

impl CommandHandlerService for Unwritable {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            if req.recorded_at.is_some() {
                self.0.answer().await;
                return Ok(Default::default());
            }
            let answer = Some(cpb::handle_response::Answer::Refused(unwritable()));
            Ok(cpb::HandleResponse {
                answer,
                ..Default::default()
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        unreachable!("what it is sent cannot be encoded")
    }
}

/// Why: a message is encoded when its bytes are first read, and tonic reads
/// them in the connection's own task, where a panic would end every other call
/// on the connection. It is a crash of the one call whose message it is, a
/// request's and an answer's alike, and a call beside it is answered.
#[tokio::test]
async fn a_message_that_cannot_be_encoded_is_a_crash_of_its_own_call_alone() {
    use angzarr_proto_component::v1::command_handler_service_server::CommandHandlerServiceServer;
    let child_of = Arc::new(Unwritable::default());
    let served = command_handler_service_grpc::Server(Arc::clone(&child_of));
    let served = CommandHandlerServiceServer::new(served);
    let link = child(tonic::service::Routes::new(served)).await;
    let aggregate =
        RemoteCommandHandler::new("table".to_string(), Default::default(), link, timed(LONG));

    let held = cpb::HandleCall {
        recorded_at: Some(Default::default()),
        ..Default::default()
    };
    let refused = cpb::HandleCall::default();
    let page = pb::FactPage {
        payload: Some(unwritable()),
        ..Default::default()
    };
    let unsent = cpb::RecordCall {
        fact: pb::ReferenceBook {
            page: Some(page),
            ..Default::default()
        },
        ..Default::default()
    };
    let others = async {
        let unsent = aggregate.record(&unsent, Deadline::NONE).await;
        let refused = aggregate.handle(&refused, Deadline::NONE).await;
        (unsent.err(), refused.err())
    };
    let held = aggregate.handle(&held, Deadline::NONE);
    let (held, others) = child_of.0.beside(held, others).await;
    let crash = || Some(CodedError::panicked());
    assert_eq!(others, (crash(), crash()));
    assert_eq!(held, Ok(Default::default()));
}

/// How logic that is not angzarr's ends the stream that it answers on.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Ends {
    /// With this status.
    Closed(Code),
    /// Its side is over, and no status came.
    Unclosed,
    /// The stream is reset, as when its process ends, once what it sent has come
    /// ([`Cut`]).
    Cut,
}

/// What a stream that is to be [`Ends::Cut`] waits for: a server drops what it has
/// not yet written of a stream that it resets.
#[derive(Clone, Default)]
struct Cut {
    /// Everything was given to the server.
    given: Arc<tokio::sync::Notify>,
    /// It has come.
    came: Arc<tokio::sync::Notify>,
}

impl Cut {
    /// `call`, cut once what it was answered has come: whatever its connection was given
    /// before the answer to another call of `service`, made on it later, came before that.
    async fn after<T>(&self, call: impl Future<Output = T>, link: &Link, service: &str) -> T {
        let cuts = async {
            self.given.notified().await;
            beside(link, service).await;
            self.came.notify_one();
        };
        tokio::pin!(call);
        tokio::select! {
            answered = &mut call => answered,
            () = cuts => call.await,
        }
    }
}

/// A call of `service` over `link` that [`Raw`] answers and ends at once.
async fn beside(link: &Link, service: &str) {
    let channel = link.channel.read().unwrap().clone().expect("connected");
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.expect("connected");
    let path = format!("/{service}/Record").parse().expect("a path");
    let codec = tonic_prost::ProstCodec::<pb::Cover, pb::Cover>::default();
    let request = tonic::Request::new(pb::Cover::default());
    // What came of it is nothing to anybody.
    drop(client.unary(request, path, codec).await);
}

/// A service that answers any call with `messages` and then ends it so.
#[derive(Clone)]
struct Raw {
    messages: Vec<Vec<u8>>,
    ends: Ends,
    cut: Cut,
}

/// [`Raw`]'s answer on its way.
struct Answering {
    messages: std::vec::IntoIter<Vec<u8>>,
    ends: Option<Ends>,
    cut: Cut,
    waits: Option<BoxFuture<'static, ()>>,
}

impl tonic::codegen::Body for Answering {
    type Data = tonic::codegen::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        use hyper::body::Frame;
        if let Some(message) = self.messages.next() {
            let length = u32::try_from(message.len()).expect("a small message");
            let framed = [&[0][..], &length.to_be_bytes(), &message].concat();
            return std::task::Poll::Ready(Some(Ok(Frame::data(framed.into()))));
        }
        if self.ends == Some(Ends::Cut) {
            let cut = self.cut.clone();
            let waits = self.waits.get_or_insert_with(|| {
                cut.given.notify_one();
                Box::pin(async move { cut.came.notified().await })
            });
            std::task::ready!(waits.as_mut().poll(cx));
        }
        std::task::Poll::Ready(match self.ends.take() {
            Some(Ends::Closed(code)) => {
                let trailers = tonic::Status::new(code, "")
                    .into_http::<()>()
                    .headers()
                    .clone();
                Some(Ok(Frame::trailers(trailers)))
            }
            Some(Ends::Cut) => Some(Err(std::io::Error::other("the process ended"))),
            Some(Ends::Unclosed) | None => None,
        })
    }
}

impl tonic::server::NamedService for Raw {
    const NAME: &'static str = "io.angzarr.component.v1.UpcasterService";
}

impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::Body>> for Raw {
    type Response = tonic::codegen::http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: tonic::codegen::http::Request<tonic::body::Body>) -> Self::Future {
        let beside = request.uri().path().ends_with("/Record");
        let answer = Answering {
            messages: self.messages.clone().into_iter(),
            ends: Some(if beside { Ends::Unclosed } else { self.ends }),
            cut: self.cut.clone(),
            waits: None,
        };
        let mut response = Self::Response::new(tonic::body::Body::new(answer));
        let grpc = tonic::codegen::http::HeaderValue::from_static("application/grpc");
        response.headers_mut().insert("content-type", grpc);
        std::future::ready(Ok(response))
    }
}

/// [`Raw`] as an aggregate's logic.
#[derive(Clone)]
struct RawAggregate(Raw);

impl tonic::server::NamedService for RawAggregate {
    const NAME: &'static str = "io.angzarr.component.v1.CommandHandlerService";
}

impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::Body>> for RawAggregate {
    type Response = <Raw as tonic::codegen::Service<
        tonic::codegen::http::Request<tonic::body::Body>,
    >>::Response;
    type Error = std::convert::Infallible;
    type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, request: tonic::codegen::http::Request<tonic::body::Body>) -> Self::Future {
        self.0.call(request)
    }
}

/// An upcaster's answers, each for one payload.
fn answers(of: u64) -> Vec<cpb::UpcastResponse> {
    let answer = |sequence| cpb::UpcastResponse {
        key: Some(cpb::upcast_response::Key::Sequence(pb::Sequence::at(
            sequence,
        ))),
        payload: Some(refusal()),
        ..Default::default()
    };
    (0..of).map(answer).collect()
}

/// How `error` failed: its key and the cause it names.
fn cause(error: &CodedError) -> (String, String) {
    let cause = error.args.get(args::CAUSE).cloned();
    (error.key.clone(), cause.unwrap_or_default())
}

/// A call that broke off.
fn broken_off() -> (String, String) {
    let broken = "ANGZARR_REASON_HANDLER_UNAVAILABLE".to_string();
    (broken, causes::BROKEN_OFF.to_string())
}

/// Why (PLATFORM-CALL-002, ruling 780): an answer that came whole counts, however its
/// call then ends: what was asked is decided, and asked again it would be decided a
/// second time. A process that ends midway leaves less than was asked for, which counts
/// for nothing. There, whether the logic sent the status decides, never its code: its
/// own UNAVAILABLE is an answer.
// @spec PLATFORM-CALL-002
#[tokio::test]
async fn an_answer_that_came_whole_counts_however_its_call_ends() {
    for (sent, ends) in [
        (3, Ends::Closed(Code::Ok)),
        (3, Ends::Unclosed),
        (3, Ends::Cut),
        (3, Ends::Closed(Code::Internal)),
        (2, Ends::Unclosed),
        (2, Ends::Cut),
        (0, Ends::Unclosed),
        (0, Ends::Cut),
        (0, Ends::Closed(Code::Unavailable)),
        (2, Ends::Closed(Code::Internal)),
    ] {
        let raw = Raw {
            messages: answers(sent).iter().map(Message::encode_to_vec).collect(),
            ends,
            cut: Cut::default(),
        };
        let cut = raw.cut.clone();
        let link = child(tonic::service::Routes::new(raw)).await;
        let upcaster = RemoteUpcaster::new(
            "player".to_string(),
            "player".to_string(),
            Arc::clone(&link),
            timed(LONG),
        );
        let call = cpb::UpcastCall {
            payloads: vec![Default::default(); 3],
        };
        let answered = upcaster.upcast(&call, Deadline::NONE);
        let service = <Raw as tonic::server::NamedService>::NAME;
        let answered = cut.after(answered, &link, service).await;
        match (sent, ends) {
            (3, _) => assert_eq!(answered, Ok(answers(3)), "{ends:?}"),
            (_, Ends::Closed(code)) => {
                let error = answered.expect_err("a status is no answer");
                assert_eq!(error.key, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
                assert_eq!(error.code as i32, code as i32);
            }
            (_, Ends::Unclosed | Ends::Cut) => {
                let error = answered.expect_err("it was not whole");
                assert_eq!(cause(&error), broken_off(), "{sent} {ends:?}: {error}");
                assert_eq!(error.code, rpc::Code::Unavailable);
            }
        }
    }
}

/// Why (PLATFORM-CALL-002, ruling 780; C-2574): an aggregate's too. Its process ends
/// right after it answered: the command is decided, and a client told to send it again
/// would have it decided twice.
// @spec PLATFORM-CALL-002
#[tokio::test]
async fn an_aggregates_whole_answer_counts_though_its_call_breaks_off_after_it() {
    let answer = cpb::HandleResponse {
        program_version: "7".to_string(),
        ..Default::default()
    };
    for (messages, ends) in [
        (vec![answer.encode_to_vec()], Ends::Unclosed),
        (vec![answer.encode_to_vec()], Ends::Cut),
        (Vec::new(), Ends::Unclosed),
        (Vec::new(), Ends::Cut),
    ] {
        let whole = !messages.is_empty();
        let cut = Cut::default();
        let raw = Raw {
            messages,
            ends,
            cut: cut.clone(),
        };
        let raw = RawAggregate(raw);
        let link = child(tonic::service::Routes::new(raw)).await;
        let name = "player".to_string();
        let handler = Arc::clone(&link);
        let aggregate = RemoteCommandHandler::new(name, Default::default(), handler, timed(LONG));
        let call = cpb::HandleCall::default();
        let answered = aggregate.handle(&call, Deadline::NONE);
        let service = <RawAggregate as tonic::server::NamedService>::NAME;
        let answered = cut.after(answered, &link, service).await;
        match whole {
            true => assert_eq!(answered.as_ref(), Ok(&answer), "{ends:?}"),
            false => assert_eq!(cause(&answered.expect_err("none")), broken_off()),
        }
    }
}

/// Why (BUS-AWAY-001): where nothing listens, nothing was sent, and no try of
/// anything was made. Taken for a call that broke off, the time a process takes
/// to start would use up the tries of whatever came meanwhile.
// @spec BUS-AWAY-001
#[tokio::test]
async fn a_call_that_reached_nobody_says_that_nothing_was_sent() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let link = Arc::new(Link::default());
    *link.channel.write().unwrap() = Ok(lazily(addr));
    let descriptor = Default::default();
    let policy = RemotePolicyHandler::new("player".to_string(), descriptor, link, timed(LONG));
    let error = policy.react(&event_of("account"), Deadline::NONE).await;
    let error = error.expect_err("nobody is there");
    let cause = error.args.get(args::CAUSE).map(String::as_str);
    assert_eq!(cause, Some(causes::TRANSPORT), "{error}");
    assert!(causes::is_away(causes::TRANSPORT));
    assert_eq!(asked_elsewhere(lazily(addr)).await, causes::TRANSPORT);
}

/// The connection to `addr`, made at the first call.
fn lazily(addr: std::net::SocketAddr) -> Channel {
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{addr}"));
    endpoint.unwrap().connect_lazy()
}

/// Why a command to the coordinator of another process, over `channel`, had no
/// answer.
async fn asked_elsewhere(channel: Channel) -> String {
    let client = CommandHandlerCoordinatorServiceClient::new(channel);
    let elsewhere = RemoteCoordinator::new("player", client, Arc::new(crate::TokioTime::new()));
    let command = angzarr_proto::v1::CommandBook::default();
    let answered = elsewhere.handle(&command, Deadline::NONE).await;
    let error = answered.expect_err("it has no answer");
    assert_eq!(error.key, "ANGZARR_REASON_HANDLER_UNAVAILABLE");
    error.args[args::CAUSE].clone()
}

/// An HTTP/2 frame of a `kind` with no flag, on `stream`.
fn frame(kind: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let length = u32::try_from(payload.len())
        .expect("a small one")
        .to_be_bytes();
    let head = [&length[1..], &[kind, 0], &stream.to_be_bytes()].concat();
    [&head, payload].concat()
}

/// A server that has a call's first message and answers it with `frames`, and then
/// closes the connection. Its one connection, to be called.
async fn ends_with(frames: Vec<u8>) -> Channel {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    const PREFACE: usize = 24;
    const DATA: u8 = 0;
    const SETTINGS: u8 = 4;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        client.read_exact(&mut [0; PREFACE]).await.unwrap();
        client.write_all(&frame(SETTINGS, 0, &[])).await.unwrap();
        loop {
            let mut head = [0; 9];
            client.read_exact(&mut head).await.unwrap();
            let length = u32::from_be_bytes([0, head[0], head[1], head[2]]);
            let mut payload = vec![0; length as usize];
            client.read_exact(&mut payload).await.unwrap();
            if head[3] == DATA {
                break;
            }
        }
        client.write_all(&frames).await.unwrap();
        client.shutdown().await.unwrap();
        // It reads on, or its close would cut off what it wrote.
        while client.read(&mut [0; 1024]).await.is_ok_and(|read| read > 0) {}
    });
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{addr}")).unwrap();
    endpoint.connect().await.unwrap()
}

/// Why (BUS-AWAY-001): a server that closes in good order, as in a rolling restart
/// or at a connection's age, says which calls it never looked at, though they had
/// been sent. Taken for calls that broke off, each restart would cost their events a
/// try. A call that it did look at may have been handled, however it ends.
// @spec BUS-AWAY-001
#[tokio::test]
async fn a_call_that_the_server_says_it_never_processed_was_not_begun() {
    const RESET: u8 = 3;
    const GO_AWAY: u8 = 7;
    const REFUSED_STREAM: u32 = 7;
    const INTERNAL_ERROR: u32 = 2;
    // The connection's first call is its stream 1.
    let reset = |why: u32| frame(RESET, 1, &why.to_be_bytes());
    let goes_away = |last: u32, why: u32, text: &[u8]| {
        let payload = [&last.to_be_bytes()[..], &why.to_be_bytes(), text].concat();
        frame(GO_AWAY, 0, &payload)
    };
    for (frames, cause) in [
        (goes_away(0, 0, b""), causes::TRANSPORT),
        (goes_away(0, INTERNAL_ERROR, b"why"), causes::TRANSPORT),
        (reset(REFUSED_STREAM), causes::TRANSPORT),
        (goes_away(1, 0, b""), causes::BROKEN_OFF),
        (reset(INTERNAL_ERROR), causes::BROKEN_OFF),
        (Vec::new(), causes::BROKEN_OFF),
    ] {
        let link = Arc::new(Link::default());
        *link.channel.write().unwrap() = Ok(ends_with(frames.clone()).await);
        let descriptor = Default::default();
        let policy = RemotePolicyHandler::new("player".to_string(), descriptor, link, timed(LONG));
        let error = policy.react(&event_of("account"), Deadline::NONE).await;
        let error = error.expect_err("it was not answered");
        let said = error.args.get(args::CAUSE).map(String::as_str);
        assert_eq!(said, Some(cause), "{frames:?}: {error}");
        // The same of a message to a target in another process (C-2455): one that ends
        // its program each time would be sent it for ever, were it taken for away.
        let asked = asked_elsewhere(ends_with(frames.clone()).await).await;
        assert_eq!(asked, cause, "elsewhere, {frames:?}");
    }
}

/// Why: logic that passes on that another service was not reached, or is busy, was
/// reached itself. Taken at its word, it would count as away, and its event, or that of
/// the message sent to it, be given again without end with nobody told what fails.
#[tokio::test]
async fn logic_that_says_that_somebody_is_away_is_not_away_itself() {
    struct PassesOn(CodedError);
    impl ProjectorService for PassesOn {
        fn project<'a>(
            &'a self,
            _: &'a cpb::EventCall,
            _: Deadline,
        ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
            Box::pin(std::future::ready(Err(self.0.clone())))
        }
    }
    use angzarr_proto_component::v1::projector_service_server::ProjectorServiceServer;
    for reason in [
        AngzarrReason::HandlerUnavailable,
        AngzarrReason::ComponentBusy,
        AngzarrReason::ComponentStopped,
        AngzarrReason::StoreUnavailable,
        AngzarrReason::StoreLost,
        AngzarrReason::UpcasterUnavailable,
    ] {
        let need = [(args::COMPONENT.to_string(), "its-own-need".to_string())];
        let passes_on = Arc::new(PassesOn(CodedError::spec(reason, need.clone())));
        let served = ProjectorServiceServer::new(projector_service_grpc::Server(passes_on));
        let link = child(tonic::service::Routes::new(served)).await;
        let descriptor = Default::default();
        let remote = RemoteProjectorHandler::new("view".to_string(), descriptor, link, timed(LONG));
        let error = remote.project(&Default::default(), Deadline::NONE).await;
        let bug = CodedError::bug(reason.as_str_name(), need);
        let code = rpc::Code::Unavailable;
        let want = CodedError { code, ..bug };
        assert_eq!(error.expect_err("it fails"), want, "it may pass");
    }
}

/// More than twice gRPC's own limit.
const LARGE: usize = 10 << 20;

/// A payload of [`LARGE`] bytes.
fn large() -> Any {
    Any {
        type_url: "/test.table.v1.Large".to_string(),
        value: vec![7; LARGE].into(),
    }
}

/// A book of one large event.
fn large_book() -> pb::EventBook {
    let page = pb::EventPage {
        body: Some(pb::event_page::Body::Event(large())),
        ..Default::default()
    };
    pb::EventBook {
        pages: vec![page],
        ..Default::default()
    }
}

/// A history of one large event.
fn large_history() -> cpb::History {
    cpb::History {
        pages: large_book().pages,
        ..Default::default()
    }
}

/// Every component's service at once, which is handed something large and
/// answers something as large.
struct SaysMuch;

macro_rules! says_much {
    ($service:ident: $($call:ident($request:ty) -> $answer:ty, $much:expr);+ $(;)?) => {
        impl $service for SaysMuch {
            $(fn $call<'a>(
                &'a self,
                _: &'a $request,
                _: Deadline,
            ) -> BoxFuture<'a, Result<$answer, CodedError>> {
                Box::pin(std::future::ready(Ok($much)))
            })+
        }
    };
}

says_much!(CommandHandlerService:
    handle(cpb::HandleCall) -> cpb::HandleResponse, cpb::HandleResponse {
        answer: Some(cpb::handle_response::Answer::Refused(large())),
        ..Default::default()
    };
    record(cpb::RecordCall) -> cpb::RecordResponse, cpb::RecordResponse {
        accepted: Some(cpb::Accepted { events: vec![large()], state: None }),
        ..Default::default()
    };
);
says_much!(PolicyService:
    react(cpb::EventCall) -> cpb::ReactResponse, cpb::ReactResponse {
        outputs: vec![cpb::Output {
            body: Some(cpb::output::Body::Command(large())),
            ..Default::default()
        }],
        ..Default::default()
    };
    handle_refusal(pb::RefusedCommand) -> cpb::HandleRefusalResponse, cpb::HandleRefusalResponse {
        compensation: Some(large()),
        ..Default::default()
    };
);
says_much!(ProjectorService:
    project(cpb::EventCall) -> cpb::ProjectResponse, cpb::ProjectResponse {
        publish: vec![large()],
        ..Default::default()
    };
);
says_much!(ReactorService:
    verdict(cpb::VerdictRequest) -> cpb::VerdictResponse, cpb::VerdictResponse {
        outputs: vec![cpb::Output {
            body: Some(cpb::output::Body::Command(large())),
            ..Default::default()
        }],
        ..Default::default()
    };
    react(cpb::ReactorTrigger) -> cpb::ReactorResponse, cpb::ReactorResponse {
        outputs: vec![cpb::Output {
            body: Some(cpb::output::Body::Command(large())),
            ..Default::default()
        }],
    };
    handle_refusal(cpb::ReactorRefusal) -> cpb::HandleRefusalResponse, cpb::HandleRefusalResponse {
        compensation: Some(large()),
        ..Default::default()
    };
);
says_much!(UpcasterService:
    upcast(cpb::UpcastCall) -> Vec<cpb::UpcastResponse>, vec![cpb::UpcastResponse {
        payload: Some(large()),
        ..Default::default()
    }];
);

/// The calls of a reactor on `link`, each with an event of [`LARGE`] bytes.
async fn ten_mebibytes_to_a_reactor(link: Arc<Link>) {
    let name = "toy".to_string();
    let reactor = RemoteReactorHandler::new(name, Default::default(), link, timed(LONG));
    let none = Deadline::NONE;
    let command = Some(cpb::output::Body::Command(large()));
    let trigger = cpb::ReactorTrigger {
        trigger: Some(large_book()),
        ..Default::default()
    };
    let acted = reactor.react(&trigger, none).await.expect("acted");
    assert!(acted.outputs[0].body == command);
    let asked = cpb::VerdictRequest {
        cause: Some(cpb::verdict_request::Cause::Trigger(trigger)),
    };
    let verdict = reactor.verdict(&asked, none).await.expect("answered");
    assert!(verdict.outputs[0].body == command);
    let refused = cpb::ReactorRefusal {
        refusal: Some(pb::RefusedCommand {
            refusal: Some(large()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let undone = reactor.handle_refusal(&refused, none).await;
    assert!(undone.expect("answered").compensation == Some(large()));
}

/// Why (ruling 255; handler-contract.md section 9): what a store holds, its logic
/// can be given, and what the logic answers can be recorded. gRPC's own limit of
/// 4 MiB left in place at either end, one large event would end every command to
/// its stream for good. Whoever serves a component here says nothing of a size:
/// one who had to know would be told by the first large event.
#[tokio::test]
async fn ten_mebibytes_cross_to_every_kind_of_component_and_back() {
    let link = child(all_of(&Arc::new(SaysMuch))).await;
    let link = || Arc::clone(&link);
    let name = || "toy".to_string();
    let none = Deadline::NONE;

    let aggregate = RemoteCommandHandler::new(name(), Default::default(), link(), timed(LONG));
    let command = cpb::HandleCall {
        history: large_history(),
        ..Default::default()
    };
    let handled = aggregate.handle(&command, none).await.expect("handled");
    let refused = Some(cpb::handle_response::Answer::Refused(large()));
    assert!(handled.answer == refused, "whole");
    let fact = cpb::RecordCall {
        history: large_history(),
        ..Default::default()
    };
    let recorded = aggregate.record(&fact, none).await.expect("recorded");
    assert!(recorded.accepted.expect("accepted").events == [large()]);

    let policy = RemotePolicyHandler::new(name(), Default::default(), link(), timed(LONG));
    let handed = || {
        let mut one = event_of("account");
        one.event.body = Some(pb::event_page::Body::Event(large()));
        one
    };
    let sent = policy.react(&handed(), none).await.expect("answered");
    let command = Some(cpb::output::Body::Command(large()));
    assert!(sent.outputs[0].body == command);
    let refusal = pb::RefusedCommand {
        refusal: Some(large()),
        ..Default::default()
    };
    let undone = policy.handle_refusal(&refusal, none).await;
    assert!(undone.expect("answered").compensation == Some(large()));

    let projector = RemoteProjectorHandler::new(name(), Default::default(), link(), timed(LONG));
    let shown = projector.project(&handed(), none).await;
    assert!(shown.expect("projected").publish == [large()]);
    ten_mebibytes_to_a_reactor(link()).await;

    let upcaster = RemoteUpcaster::new(name(), name(), link(), timed(LONG));
    let old = cpb::UpcastRequest {
        input: Some(cpb::upcast_request::Input::LonePayload(large())),
        ..Default::default()
    };
    let old = cpb::UpcastCall {
        payloads: vec![old],
    };
    let new = upcaster.upcast(&old, none).await.expect("upcast");
    assert!(new[0].payload == Some(large()));
}
