//! [`Local`]'s own part: which lane a call waits in, and that every call of
//! a service is carried and answered as itself. What its answers are beside
//! a gRPC client's is the shared suite's (angzarr-embedded-serve's
//! `dual_client.test.rs`).

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use angzarr_bus::component::{start, Answered, Asked, Behind, Limits, Outcome, Running, Step};
use angzarr_ports::CommitSignal;
use angzarr_proto::v1::Uuid;

use super::*;
use crate::{Inert, Spawn};

/// A coordinator that answers each call by what was asked: its events
/// name the call.
struct Named;

fn events(call: &str) -> Option<EventBook> {
    let cover = Cover {
        aggregate: call.to_string(),
        ..Cover::default()
    };
    Some(EventBook {
        cover: Some(cover),
        ..EventBook::default()
    })
}

impl CommandHandlerCoordinatorService for Named {
    fn record<'a>(
        &'a self,
        _request: &'a ReferenceBook,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        let answer = Accepted {
            events: events("record"),
            ..Accepted::default()
        };
        Box::pin(std::future::ready(Ok(answer)))
    }

    fn record_sync<'a>(
        &'a self,
        _request: &'a RecordSyncRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        let answer = AcceptedSync {
            events: events("record_sync"),
            ..AcceptedSync::default()
        };
        Box::pin(std::future::ready(Ok(answer)))
    }

    crate::toys::never_called! {
        handle(CommandBook) -> angzarr_proto_transport_distributed::v1::CommandResult,
        handle_sync(angzarr_proto_transport_distributed::v1::HandleSyncRequest) -> angzarr_proto_transport_distributed::v1::CommandSyncResult,
        handle_async(CommandBook) -> (),
    }
}

impl ProjectorCoordinatorService for Named {
    fn handle_sync<'a>(
        &'a self,
        _book: &'a EventBook,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<Projection, CodedError>> {
        Box::pin(std::future::ready(Ok(Projection::default())))
    }

    fn handle_async<'a>(
        &'a self,
        _book: &'a EventBook,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<(), CodedError>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

/// The service on lanes, telling the stream each call waited on.
struct Lanes<Svc: ?Sized> {
    service: Arc<Svc>,
    streams: Arc<Mutex<Vec<Cover>>>,
}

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
        self.streams.lock().expect("told").push(asked.stream);
        Box::pin(async move {
            Answered {
                answer: self.service.ask(&asked.request, Deadline::NONE).await,
                outcome: None,
            }
        })
    }
}

struct OnTokio;

impl Spawn for OnTokio {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        drop(tokio::spawn(task));
    }
}

fn started<Svc: Called + Send + Sync + ?Sized + 'static>(
    service: Arc<Svc>,
    streams: &Arc<Mutex<Vec<Cover>>>,
) -> Running<Svc::Request, Svc::Response> {
    let lanes = Lanes {
        service,
        streams: Arc::clone(streams),
    };
    start(
        "player",
        Arc::new(lanes),
        CommitSignal::new().follow(),
        Limits {
            instances: NonZeroUsize::MIN,
            waiting: 4,
        },
        &OnTokio,
        Arc::new(Inert),
    )
}

fn stream(root: u8, edition: Option<&str>) -> Cover {
    Cover {
        aggregate: "player".to_string(),
        root: Some(Uuid::from_bytes([root; 16])),
        edition: edition.map(str::to_string),
    }
}

/// Why: a component does one thing at a time on a stream, by the stream a
/// call is made to. A call put in another's lane, or a wrapped book's in
/// the lane of no stream, would run beside the stream's own writes.
#[tokio::test]
async fn a_call_waits_in_the_lane_of_the_stream_its_book_names() {
    let streams = Arc::default();
    let running = started::<dyn CommandHandlerCoordinatorService>(Arc::new(Named), &streams);
    let local = Local::<dyn CommandHandlerCoordinatorService>::new(running.client());
    let fact = |cover| ReferenceBook {
        cover: Some(cover),
        ..ReferenceBook::default()
    };
    let recorded = local.record(&fact(stream(1, None)), Deadline::NONE).await;
    let sync = RecordSyncRequest {
        fact: Some(fact(stream(2, Some("what-if")))),
        projectors: Vec::new(),
    };
    let synced = local.record_sync(&sync, Deadline::NONE).await;
    // Neither is implemented, and each is still its stream's.
    let command = |cover| CommandBook {
        cover: Some(cover),
        ..CommandBook::default()
    };
    let _ = local
        .handle(&command(stream(3, None)), Deadline::NONE)
        .await;
    let sync = HandleSyncRequest {
        command: Some(command(stream(4, None))),
        projectors: Vec::new(),
    };
    let _ = local.handle_sync(&sync, Deadline::NONE).await;

    assert_eq!(recorded.expect("recorded").events, events("record"));
    assert_eq!(synced.expect("synced").events, events("record_sync"));
    let expected = [
        stream(1, None),
        stream(2, Some("what-if")),
        stream(3, None),
        stream(4, None),
    ];
    assert_eq!(*streams.lock().expect("told"), expected);
}

/// Why: as the command handler's, for a projector's two calls: one waited
/// for and one handed over must not project the same stream side by side.
#[tokio::test]
async fn a_projectors_call_waits_in_the_lane_of_the_stream_its_book_names() {
    let streams = Arc::default();
    let running = started::<dyn ProjectorCoordinatorService>(Arc::new(Named), &streams);
    let local = Local::<dyn ProjectorCoordinatorService>::new(running.client());
    let book = |cover| EventBook {
        cover: Some(cover),
        ..EventBook::default()
    };
    let _ = (local.handle_sync(&book(stream(1, None)), Deadline::NONE)).await;
    let _ = (local.handle_async(&book(stream(2, Some("what-if"))), Deadline::NONE)).await;
    let expected = [stream(1, None), stream(2, Some("what-if"))];
    assert_eq!(*streams.lock().expect("told"), expected);
}
