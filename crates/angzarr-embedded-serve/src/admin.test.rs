//! An operator's calls over a real connection: what the wire has them say of
//! what the application did, and that a caller who leaves ends what he asked.

use std::sync::Arc;

use angzarr_coordinator_grpc::{BoundEndpoint, Listener, Running, Server};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{Cover, Uuid};
use angzarr_embedded_host::{TokioSpawn, TokioTime};
use angzarr_proto::google::rpc::Code;
use angzarr_proto_status::from_status;
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::readiness_admin_service_client::ReadinessAdminServiceClient;
use angzarr_proto_transport_distributed::v1::{
    CatchUpBehind, CatchUpOutcome, CatchUpRequest, GetRuntimeReadinessRequest, StreamCatchUp,
};
use tonic::transport::{Channel, Endpoint};

use super::serve_admin;
use crate::served::tests::{command, cover, table_app, TableApp, SEAT, SUMMARY};

type Admin = ReadinessAdminServiceClient<Channel>;

/// `app`'s operator's calls, served on loopback, and a channel to them.
async fn administered(app: &Arc<TableApp>) -> (Running, Channel) {
    let listener = Listener::tcp("127.0.0.1:0".parse().expect("an address"));
    let (spawn, time) = (Arc::new(TokioSpawn::current()), Arc::new(TokioTime::new()));
    let server = serve_admin(Server::builder(spawn, time).listen(listener), app);
    let running = server.bind().await.expect("bound");
    let [BoundEndpoint::Tcp { addr, .. }] = running.bound().endpoints() else {
        panic!("one TCP endpoint");
    };
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).expect("a uri");
    let channel = endpoint.connect().await.expect("connects");
    (running, channel)
}

fn asks(component: &str, scope: impl Into<Option<Scope>>) -> CatchUpRequest {
    CatchUpRequest {
        component: component.to_string(),
        scope: scope.into(),
    }
}

fn behind(aggregate: Option<&str>) -> Scope {
    let aggregate = aggregate.map(str::to_string);
    Scope::Behind(CatchUpBehind { aggregate })
}

/// Why (C-1216, C-1217): an operator reads on the wire what became of each
/// stream; and a call that finds nothing to do ends, with no answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_backfill_is_answered_stream_by_stream() {
    let store = MemoryStore::new();
    let app = table_app(store.clone()).await;
    let writes = async |n| {
        let sampled = angzarr_embedded::testing::Samples::starting_at(1).next_sample();
        app.handle(command(n, SEAT), &sampled)
            .await
            .expect("seated");
    };
    writes(1).await;
    writes(2).await;
    app.quiet().await;
    let (_running, channel) = administered(&app).await;
    let mut admin = Admin::new(channel);

    let level = admin.catch_up(asks(SUMMARY, Scope::Stream(cover(1)))).await;
    let mut level = level.expect("answered").into_inner();
    let one: StreamCatchUp = level.message().await.expect("one").expect("one");
    assert_eq!(one.outcome(), CatchUpOutcome::Level);
    assert_eq!((one.cover, one.done, one.total), (Some(cover(1)), 1, 1));
    assert_eq!(level.message().await.expect("its end"), None);

    let none = admin.catch_up(asks(SUMMARY, behind(None))).await;
    let none = none.expect("answered").into_inner().message().await;
    assert_eq!(none.expect("its end"), None, "behind on nothing");
}

/// Why (C-2274): each refusal is the operator's to mend in another way, and
/// only the reason says which. An empty answer would read as done.
#[tokio::test(flavor = "multi_thread")]
async fn a_backfill_that_cannot_be_done_is_refused_with_its_reason() {
    let app = table_app(MemoryStore::new()).await;
    let (_running, channel) = administered(&app).await;
    let mut admin = Admin::new(channel);
    let short = Cover {
        root: Some(Uuid {
            value: vec![1, 2].into(),
        }),
        ..cover(1)
    };
    let invalid = "ANGZARR_REASON_CATCH_UP_REQUEST_INVALID";
    let cases = [
        (
            asks("nobody", behind(None)),
            Code::NotFound,
            "ANGZARR_REASON_COMPONENT_NOT_FOUND",
        ),
        (
            asks(SUMMARY, behind(Some("payment"))),
            Code::FailedPrecondition,
            "ANGZARR_REASON_CATCH_UP_SCOPE_UNREAD",
        ),
        (
            asks("table", behind(None)),
            Code::FailedPrecondition,
            "ANGZARR_REASON_COMPONENT_NOT_EVENT_HANDLER",
        ),
        (
            asks(SUMMARY, Scope::Stream(short)),
            Code::InvalidArgument,
            invalid,
        ),
        (asks(SUMMARY, None), Code::InvalidArgument, invalid),
    ];
    for (request, code, reason) in cases {
        let refused = admin.catch_up(request).await.expect_err(reason);
        let refused = from_status(&refused);
        assert_eq!((refused.code, &*refused.key), (code, reason));
    }
}

/// Why: the server answers for the runtime too, so a host serves one
/// `ReadinessAdminService`, not two of the same name.
#[tokio::test(flavor = "multi_thread")]
async fn the_runtimes_readiness_is_answered_beside_it() {
    let app = table_app(MemoryStore::new()).await;
    let (_running, channel) = administered(&app).await;
    let mut admin = Admin::new(channel);
    let asked = admin.get_runtime_readiness(GetRuntimeReadinessRequest {});
    let readiness = asked.await.expect("answered").into_inner();
    assert_eq!(readiness, app.runtime_readiness());
}
