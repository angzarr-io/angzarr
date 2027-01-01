//! An application whose policy sends to an aggregate that another application
//! serves over loopback gRPC: who of the two tries again what failed.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::{Allowlist, BodyKind};
use angzarr_embedded::angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_embedded::angzarr_ports::{PositionKey, PositionStore as _, StreamRef};
use angzarr_embedded::angzarr_router::cpb::{
    handle_response, CommandHandlerService, HandleCall, HandleResponse, RecordCall, RecordResponse,
};
use angzarr_embedded::angzarr_router::policy::{self, PolicyDispatch};
use angzarr_embedded::angzarr_router::{cpb::Output, PageContext};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{
    component_descriptor, ComponentDescriptor, PolicyDescriptor, ReferenceBook,
};
use angzarr_embedded::Registry;
use angzarr_embedded::Remote;
use angzarr_embedded::{Backoff, BoxFuture, DeadLetterStore as _, SignedDuration};
use angzarr_embedded_host::{App, RemoteStreams, TokioSpawn, TokioTime};
use angzarr_proto::{CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_grpc::Client;
use angzarr_proto_transport_distributed::v1::stream_admin_service_client::StreamAdminServiceClient;
use tonic::transport::Channel;

use super::tests::{everything, served_app_of};
use crate::served::tests::{
    any, app_on, descriptor_of, fact, Table, ARRIVE, ARRIVED, OVERFILL, SEAT, TABLE_FULL,
};

/// The aggregate whose event has the policy send.
const DOOR: &str = "door";
/// The aggregate the other application serves.
const TABLE: &str = "table";

const SHORT: Backoff = Backoff {
    initial: SignedDuration::from_millis(10),
    multiplier: 1.0,
    max: SignedDuration::from_millis(10),
    jitter: 0.0,
};

/// A table that crashes on everything, and counts its calls.
struct Crashes(Arc<AtomicUsize>);

impl CommandHandlerService for Crashes {
    fn handle<'a>(
        &'a self,
        _: &'a HandleCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { panic!("the test's own: a table that crashes") })
    }

    fn record<'a>(
        &'a self,
        _: &'a RecordCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        unreachable!("only commands are sent")
    }
}

/// A table that is full, and counts its calls.
struct Full(Arc<AtomicUsize>);

impl CommandHandlerService for Full {
    fn handle<'a>(
        &'a self,
        _: &'a HandleCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(HandleResponse {
                answer: Some(handle_response::Answer::Refused(any(TABLE_FULL))),
                program_version: "table-1".to_string(),
                serialization: None,
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a RecordCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        unreachable!("only commands are sent")
    }
}

/// The app whose door has `ushers` answer an arrival with `sends` for the table
/// that `channel` serves.
fn sending(channel: Channel, sends: &[&str], ushers: PolicyDispatch) -> Registry {
    let mut door = descriptor_of(DOOR);
    if let Some(component_descriptor::Kind::Aggregate(door)) = &mut door.kind {
        // The table's own, each command being one aggregate's.
        door.commands.clear();
    }
    let mut sending = Registry::new();
    sending.command_handler(DOOR, Table, door).unwrap();
    let client = CommandHandlerCoordinatorServiceClient::new(channel.clone());
    let client = Client::new(TABLE, client, Arc::new(TokioTime::new()));
    let streams = StreamAdminServiceClient::new(channel);
    let streams = RemoteStreams::new(TABLE, streams, Arc::new(TokioTime::new()));
    let there = Remote::new(client).deletes(streams);
    sending.remote(TABLE, there).unwrap();
    let descriptor = ComponentDescriptor {
        name: "ushers".to_string(),
        program_version: "v1".to_string(),
        kind: Some(component_descriptor::Kind::Policy(PolicyDescriptor {
            input_aggregates: vec![DOOR.to_string()],
            sends: sends.iter().map(|name| name.to_string()).collect(),
            shared_facts: Vec::new(),
        })),
    };
    sending.described_policy(descriptor, ushers).unwrap();
    sending
}

/// A command of the type `name` for the table of `source`'s root.
fn to_the_table(source: &PageContext<'_>, name: &str) -> Output {
    let root = source.cover.and_then(|cover| cover.root.clone());
    let mut command = policy::command(root, any(name));
    command.cover.as_mut().unwrap().aggregate = TABLE.to_string();
    command
}

/// An arrival at the door.
fn arrival() -> ReferenceBook {
    let mut arrival = fact(1);
    arrival.cover.as_mut().unwrap().aggregate = DOOR.to_string();
    arrival
}

/// Why (C-1485, C-1526): a target is called once in each try of its sender. Were the
/// coordinator that serves it to try again as well, it would crash many times oftener than
/// the sender's platform allows.
#[tokio::test]
async fn a_policys_command_is_tried_by_its_sender_alone() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut serving = Registry::new();
    (serving.command_handler(TABLE, Crashes(calls.clone()), descriptor_of(TABLE))).unwrap();
    let there = MemoryStore::new();
    let app = app_on(there.clone(), serving).await;
    let (_running, channel) = served_app_of(app, there, everything()).await;

    let ushers =
        PolicyDispatch::new("ushers")
            .sending([SEAT])
            .on_event(DOOR, ARRIVED, |_, source| {
                Ok(vec![to_the_table(source, SEAT)])
            });
    let sending = sending(channel, &[SEAT], ushers);

    let here = MemoryStore::new();
    let app = App::builder(
        Arc::new(here.clone()),
        sending,
        angzarr_embedded_host::TokioTime::new(),
    )
    .spawn_on(Arc::new(TokioSpawn::current()))
    .retry_on(SHORT)
    .dead_letter_after_crashes(3)
    .start();
    let app = app.await.expect("the app starts");
    let handled = app.record(arrival()).await;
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
    letter.expect("its sender gives it up");
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

/// Why (C-2252, ruling 528): what a coordinator across the network refused is
/// known only by its answer, and it keeps nothing of it. Sent again it could be
/// taken, so the sender must look at home first, as for a target beside it. What
/// fails here is the position's write, each of its three tries, right after the
/// compensation's.
#[tokio::test]
async fn a_command_compensated_at_home_is_not_sent_again_to_another_app() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut serving = Registry::new();
    (serving.command_handler(TABLE, Full(calls.clone()), descriptor_of(TABLE))).unwrap();
    let there = MemoryStore::new();
    let app = app_on(there.clone(), serving).await;
    let overfills =
        Allowlist::none().send(BodyKind::Command, format!("type.googleapis.com/{OVERFILL}"));
    let (_running, channel) = served_app_of(app, there, overfills).await;

    let told = Arc::new(AtomicUsize::new(0));
    let heard = Arc::clone(&told);
    let ushers = PolicyDispatch::new("ushers")
        .sending([OVERFILL, ARRIVE])
        .on_event(DOOR, ARRIVED, |_, source| {
            // Not for the compensation's own.
            let first = source.sequence.sequence == 0;
            Ok(Vec::from_iter(
                first.then(|| to_the_table(source, OVERFILL)),
            ))
        })
        .on_refused(move |_, _, _| {
            heard.fetch_add(1, Ordering::SeqCst);
            Ok(Some(any(ARRIVE)))
        });
    let here = Arc::new(FaultyStore::new(MemoryStore::new()));
    let mut faults = vec![Fault::Sound; 2];
    faults.extend(std::iter::repeat_n(Fault::Unavailable, 3));
    here.fail(faults);
    let app = App::builder(
        Arc::clone(&here),
        sending(channel, &[OVERFILL, ARRIVE], ushers),
        TokioTime::new(),
    )
    .spawn_on(Arc::new(TokioSpawn::current()))
    .start();
    let app = app.await.expect("the app starts");
    app.record(arrival()).await.expect("recorded");

    let door = arrival().cover.expect("a cover");
    let handled = async {
        let key = PositionKey {
            handler: "ushers",
            stream: StreamRef::try_from(&door).expect("a stream"),
        };
        while here.position(key).await.expect("a position") < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let handled = tokio::time::timeout(Duration::from_secs(60), handled).await;
    handled.expect("both events are handled");
    assert_eq!(calls.load(Ordering::SeqCst), 1, "sent once");
    assert_eq!(told.load(Ordering::SeqCst), 1, "told once");
}
