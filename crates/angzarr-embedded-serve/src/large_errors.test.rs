//! An error of any size over a real connection. It travels in the response's
//! headers, which every client bounds, and one past its client's bound is
//! lost whole: its caller has the transport's failure in its place, under
//! another class. Each is asked by a client of hyper's default bound (16 KiB)
//! and by one of the least any gRPC client takes by default (8 KiB,
//! grpc-java's).

use std::sync::Arc;

use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::v1::{CommandBook, ReferenceBook};
use angzarr_embedded_host::TokioTime;
use angzarr_proto::google::rpc::Code;
use angzarr_proto::{CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_grpc::{
    Client, Server,
};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_server::CommandHandlerCoordinatorServiceServer;
use angzarr_proto_transport_distributed::v1::{
    Accepted, AcceptedSync, CommandHandlerCoordinatorService, CommandResult, CommandSyncResult,
    HandleSyncRequest, RecordSyncRequest,
};
use tonic::transport::Endpoint;

/// The least header limit a gRPC client has by default.
const LEAST: u32 = 8 * 1024;

/// What a cut value ends with.
const CUT: &str = "[...]";

/// A coordinator whose every fact fails with its error.
struct Fails(CodedError);

impl CommandHandlerCoordinatorService for Fails {
    fn record<'a>(
        &'a self,
        _: &'a ReferenceBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        Box::pin(std::future::ready(Err(self.0.clone())))
    }

    fn handle<'a>(
        &'a self,
        _: &'a CommandBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        unreachable!("only facts are recorded")
    }

    fn handle_sync<'a>(
        &'a self,
        _: &'a HandleSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        unreachable!("only facts are recorded")
    }

    fn record_sync<'a>(
        &'a self,
        _: &'a RecordSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        unreachable!("only facts are recorded")
    }
}

/// `error` as each client is answered it: hyper's, then the strictest.
async fn answered(error: &CodedError) -> [CodedError; 2] {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let service =
        CommandHandlerCoordinatorServiceServer::new(Server(Arc::new(Fails(error.clone()))));
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
    );
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    let strict = endpoint.clone().http2_max_header_list_size(LEAST);
    let [first, second] = [endpoint, strict].map(|endpoint| async move {
        let channel = endpoint.connect().await.unwrap();
        let client = CommandHandlerCoordinatorServiceClient::new(channel);
        let client = Client::new("ledger", client, Arc::new(TokioTime::new()));
        let book = ReferenceBook::default();
        (client.record(&book, Deadline::NONE).await).expect_err("it fails")
    });
    [first.await, second.await]
}

/// A fatal bug of two short args and `text`, another party's.
fn failure(text: &str) -> CodedError {
    let args = [
        ("path", "/srv/ledger"),
        ("errno", "28"),
        ("ext_err_txt", text),
    ];
    let args = args.map(|(name, value)| (name.to_string(), value.to_string()));
    CodedError::new(Code::Internal, "ledger-write-failed", args)
}

/// `cut` is `whole` to a point, and says that it goes on.
fn assert_cut(cut: &str, whole: &str) {
    assert_ne!(cut, whole);
    let kept = cut.strip_suffix(CUT).expect("marked as cut");
    assert!(whole.starts_with(kept), "its beginning");
    assert!(kept.len() > 1024, "as much as fits: {}", kept.len());
}

/// Why (ruling 93): a long third party's text took the whole error with it.
/// A fatal bug came back with no key, at 64 KiB as RESOURCE_EXHAUSTED, which
/// is retried. The text alone gives way.
#[tokio::test]
async fn a_long_text_is_cut_and_the_rest_of_its_error_arrives_as_sent() {
    for size in [4, 8, 64] {
        // One byte, three bytes: no character is cut in two.
        for text in ["x", "\u{20ac}"] {
            let text = text.repeat(size * 1024 / text.len());
            let sent = failure(&text);
            for mut got in answered(&sent).await {
                let mut sent = sent.clone();
                let cut = got.args.remove("ext_err_txt").expect("it arrives");
                assert_eq!(sent.args.remove("ext_err_txt").as_ref(), Some(&text));
                assert_cut(&cut, &text);
                assert_eq!(got, sent, "{size} KiB");
            }
        }
    }
}

/// Why: an error that fits is what it was, whoever asks.
#[tokio::test]
async fn an_error_that_fits_arrives_whole() {
    let sent = failure(&"x".repeat(1024));
    assert_eq!(answered(&sent).await, [sent.clone(), sent]);
}

/// Why: an error lists others (a rollback that failed too), and one of them
/// may be the one too long.
#[tokio::test]
async fn a_long_text_of_a_listed_error_is_cut_there() {
    let long = "x".repeat(64 * 1024);
    let first = failure("the disk is full");
    let sent = failure("rolled back").with_errors([first.clone(), failure(&long)]);
    for got in answered(&sent).await {
        assert_eq!(
            (&got.key, got.code, &got.args),
            (&sent.key, sent.code, &sent.args)
        );
        let [one, two] = got.errors.as_slice() else {
            panic!("both listed: {got}")
        };
        assert_eq!(*one, first);
        assert_eq!(two.args.get("errno").map(String::as_str), Some("28"));
        assert_cut(&two.args["ext_err_txt"], &long);
    }
}

/// Why: no one arg is long, and together they do not fit. Every arg still
/// arrives by name, the short ones whole, so nothing is dropped unsaid.
#[tokio::test]
async fn many_small_args_all_arrive_by_name() {
    let field = |n: u32| (format!("field-{n:02}"), "x".repeat(200));
    let mut args: Vec<_> = (0..60).map(field).collect();
    args.push(("errno".to_string(), "28".to_string()));
    let sent = CodedError::new(Code::Internal, "ledger-write-failed", args);
    for got in answered(&sent).await {
        assert_eq!((&got.key, got.code), (&sent.key, sent.code));
        assert!(got.args.keys().eq(sent.args.keys()), "{got}");
        assert_eq!(got.args["errno"], "28");
        for (name, value) in got.args.iter().filter(|(name, _)| *name != "errno") {
            let kept = value.strip_suffix(CUT).expect("marked as cut");
            assert!(sent.args[name].starts_with(kept) && !kept.is_empty());
        }
    }
}
