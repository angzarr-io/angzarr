//! An application whose policy sends to an aggregate that another application
//! serves over loopback gRPC: who of the two tries again what failed.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_router::cpb::{
    CommandHandlerService, HandleRequest, HandleResponse, RecordRequest, RecordResponse,
};
use angzarr_embedded::angzarr_router::policy::{self, PolicyDispatch};
use angzarr_embedded::testing::{MemoryStore, Samples};
use angzarr_embedded::v1::{component_descriptor, ComponentDescriptor, PolicyDescriptor};
use angzarr_embedded::Registry;
use angzarr_embedded::{BoxFuture, DeadLetterStore as _};
use angzarr_embedded_host::{App, RemoteStreams, TokioSpawn, TokioTime};
use angzarr_proto::{CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_grpc::Client;
use angzarr_proto_transport_distributed::v1::stream_admin_service_client::StreamAdminServiceClient;

use super::tests::{everything, served_app_of};
use crate::served::tests::{any, app_on, descriptor_of, fact, Table, ARRIVED, SEAT};

/// The aggregate whose event has the policy send.
const DOOR: &str = "door";
/// The aggregate the other application serves.
const TABLE: &str = "table";

/// A table that crashes on everything, and counts its calls.
struct Crashes(Arc<AtomicUsize>);

impl CommandHandlerService for Crashes {
    fn handle<'a>(
        &'a self,
        _: &'a HandleRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { panic!("the test's own: a table that crashes") })
    }

    fn record<'a>(
        &'a self,
        _: &'a RecordRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        unreachable!("only commands are sent")
    }
}

/// Why (C-1485, C-1526): a handler is called three times for one event,
/// wherever the calls are counted. Were the coordinator that serves a target to
/// try again as well, a policy's one event would call it nine times, and the
/// letter would say three.
#[tokio::test]
async fn a_policys_command_is_tried_by_its_sender_alone() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut serving = Registry::new();
    (serving.command_handler(TABLE, Crashes(calls.clone()), descriptor_of(TABLE))).unwrap();
    let there = MemoryStore::new();
    let app = app_on(there.clone(), serving).await;
    let (_running, channel) = served_app_of(app, there, everything()).await;

    let client = CommandHandlerCoordinatorServiceClient::new(channel.clone());
    let mut door = descriptor_of(DOOR);
    if let Some(component_descriptor::Kind::Aggregate(door)) = &mut door.kind {
        // The table's own, each command being one aggregate's.
        door.commands.clear();
    }
    let mut sending = Registry::new();
    sending.command_handler(DOOR, Table, door).unwrap();
    let client = Client::new(TABLE, client, Arc::new(TokioTime::new()));
    let streams = StreamAdminServiceClient::new(channel);
    let streams = RemoteStreams::new(TABLE, streams, Arc::new(TokioTime::new()));
    sending.remote(TABLE, client, streams).unwrap();
    let ushers =
        PolicyDispatch::new("ushers")
            .sending([SEAT])
            .on_event(DOOR, ARRIVED, |_, source| {
                let root = source.cover.and_then(|cover| cover.root.clone());
                let mut seat = policy::command(root, any(SEAT));
                seat.cover.as_mut().unwrap().aggregate = TABLE.to_string();
                Ok(vec![seat])
            });
    let descriptor = ComponentDescriptor {
        name: "ushers".to_string(),
        rules_version: "v1".to_string(),
        kind: Some(component_descriptor::Kind::Policy(PolicyDescriptor {
            input_aggregates: vec![DOOR.to_string()],
            sends: vec![SEAT.to_string()],
            shared_facts: Vec::new(),
        })),
    };
    sending.described_policy(descriptor, ushers).unwrap();

    let here = MemoryStore::new();
    let app = App::builder(
        Arc::new(here.clone()),
        sending,
        angzarr_embedded_host::TokioTime::new(),
    )
    .spawn_on(Arc::new(TokioSpawn::current()))
    .start();
    let app = app.await.expect("the app starts");
    let mut arrival = fact(1);
    arrival.cover.as_mut().unwrap().aggregate = DOOR.to_string();
    let sampled = Samples::starting_at(0).next_sample();
    let handled = app.record(arrival, &sampled).await;
    handled.expect("recorded");

    let letter = async {
        loop {
            let letters = here.letters(None, None, None, usize::MAX).await.unwrap();
            if let Some(letter) = letters.into_iter().next() {
                break letter;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let letter = tokio::time::timeout(Duration::from_secs(60), letter).await;
    let failures = letter.expect("its sender gives it up").failures;
    assert_eq!((failures, calls.load(Ordering::SeqCst)), (3, 3));
}
