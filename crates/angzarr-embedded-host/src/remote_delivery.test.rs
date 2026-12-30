//! The events of one delivery on their way to a projector in another process: they go
//! out in one gRPC stream, each once the one before it was answered
//! (handler-contract.md section 9.1). The projector here is no angzarr component: it
//! answers as each test says.

use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll};

use angzarr_proto::unreachable;
use angzarr_proto::v1::reason_args as args;
use angzarr_proto_component::calls::{Delivery, EventPart as _};
use angzarr_proto_component::v1::projector_service_server::{
    ProjectorService as Served, ProjectorServiceServer,
};
use tokio_stream::Stream;
use tonic::body::Body;
use tonic::codegen::{http, Service};
use tonic::{Request, Response, Status, Streaming};

use super::tests::{child, timed, LONG};
use super::*;

/// What the projector does with one event.
#[derive(Clone, Copy, PartialEq)]
enum Does {
    Answers,
    /// It answers, and closes the stream though it was to stay open.
    AnswersAndCloses,
    /// It answers, and the stream breaks off before another event is sent.
    AnswersAndBreaks,
    /// It answers twice.
    AnswersTwice,
    /// The stream breaks off with no answer.
    Breaks,
    /// It closes the stream in order, with no answer.
    Closes,
    /// It answers for the event at this sequence.
    Names(u64),
    Fails,
}

/// The projector: what it does with the events, those not named answered; and what it
/// was given, each event's sequence with the number of its stream.
#[derive(Clone, Default)]
struct Scripted {
    does: Vec<(u64, Does)>,
    given: Arc<Mutex<Vec<(usize, u64)>>>,
    /// Whether each stream was opened with a time for all of it.
    timed: Arc<Mutex<Vec<bool>>>,
}

type Answers = Pin<Box<dyn Stream<Item = Result<cpb::ProjectResponse, Status>> + Send>>;

#[tonic::async_trait]
impl Served for Scripted {
    type ProjectStream = Answers;

    async fn project(
        &self,
        request: Request<Streaming<cpb::ProjectRequest>>,
    ) -> Result<Response<Answers>, Status> {
        let stream = {
            let mut timed = self.timed.lock().unwrap();
            timed.push(request.metadata().contains_key("grpc-timeout"));
            timed.len() - 1
        };
        let script = self.clone();
        let (mut cover, mut over) = (None, None);
        let mut sent = request.into_inner();
        let (answers, answered) = tokio::sync::mpsc::channel(1);
        tokio::spawn(async move {
            while let Ok(Some(part)) = sent.message().await {
                let Some(event) = part.taken(&mut cover).expect("in its place") else {
                    continue;
                };
                let at = event.event.plain_sequence();
                script.given.lock().unwrap().push((stream, at));
                let does = script.does.iter().find(|(of, _)| *of == at);
                let does = does.map_or(Does::Answers, |(_, does)| *does);
                let named = match does {
                    Does::Names(other) => other,
                    _ => at,
                };
                let answer = cpb::ProjectResponse {
                    sequence: Some(pb::Sequence::at(named)),
                    ..Default::default()
                };
                if does == Does::AnswersTwice {
                    answers.send(Ok(answer.clone())).await.expect("heard");
                }
                match does {
                    Does::Closes | Does::Breaks => return,
                    Does::Fails => over = Some(Status::failed_precondition("")),
                    _ => answers.send(Ok(answer)).await.expect("heard"),
                }
                match does {
                    Does::AnswersAndCloses => return,
                    Does::AnswersAndBreaks => over = Some(Status::unavailable("")),
                    _ => {}
                }
                if let Some(status) = over {
                    return answers.send(Err(status)).await.expect("heard");
                }
            }
        });
        let answered = tokio_stream::wrappers::ReceiverStream::new(answered);
        let mut answers: Response<Answers> = Response::new(Box::pin(answered));
        if self.does.iter().any(|(_, does)| *does == Does::Breaks) {
            answers.extensions_mut().insert(Unclosed);
        }
        Ok(answers)
    }
}

/// Marks an answer whose end comes without the status that closes it, as where the
/// process ended.
#[derive(Clone, Copy)]
struct Unclosed;

/// The projector's server, the closing status of what is [`Unclosed`] withheld.
#[derive(Clone)]
struct Withholds(ProjectorServiceServer<Scripted>);

impl tonic::server::NamedService for Withholds {
    const NAME: &'static str =
        <ProjectorServiceServer<Scripted> as tonic::server::NamedService>::NAME;
}

impl Service<http::Request<Body>> for Withholds {
    type Response = http::Response<Body>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Service::<http::Request<Body>>::poll_ready(&mut self.0, cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let answered = self.0.call(request);
        Box::pin(async move {
            let answer = answered.await?;
            Ok(match answer.extensions().get::<Unclosed>() {
                Some(Unclosed) => answer.map(|body| Body::new(Withheld(body))),
                None => answer,
            })
        })
    }
}

struct Withheld(Body);

impl tonic::codegen::Body for Withheld {
    type Data = tonic::codegen::Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Status>>> {
        let frame = std::task::ready!(Pin::new(&mut self.0).poll_frame(cx));
        let closes = matches!(&frame, Some(Ok(frame)) if frame.is_trailers());
        Poll::Ready(frame.filter(|_| !closes))
    }
}

/// `scripted` in another process, and the handler that calls it there.
async fn remote(scripted: &Scripted) -> RemoteProjectorHandler {
    let served = Withholds(ProjectorServiceServer::new(scripted.clone()));
    let link = child(tonic::service::Routes::new(served)).await;
    RemoteProjectorHandler::new("view".to_string(), Default::default(), link, timed(LONG))
}

/// Order 1's event at `sequence`, of `delivery`, another after it if it `goes_on`.
fn event(sequence: u64, delivery: &Delivery, goes_on: bool) -> cpb::EventCall {
    cpb::EventCall {
        cover: angzarr_proto::v1::Cover {
            aggregate: "order".to_string(),
            ..Default::default()
        },
        event: pb::EventPage {
            sequence: Some(pb::Sequence::at(sequence)),
            ..Default::default()
        },
        delivery: delivery.at(goes_on),
    }
}

/// `sequences` in one delivery, up to the first that fails.
async fn delivered(
    projector: &RemoteProjectorHandler,
    sequences: &[u64],
) -> Vec<Result<u64, CodedError>> {
    let delivery = Delivery::default();
    let mut came = Vec::new();
    for sequence in sequences {
        let goes_on = Some(sequence) != sequences.last();
        let event = event(*sequence, &delivery, goes_on);
        let answered = projector.project(&event, Deadline::within(LONG)).await;
        let failed = answered.is_err();
        came.push(answered.map(|answer| answer.sequence.expect("it names one").sequence));
        if failed {
            break;
        }
        // All that this connection was sent by now has come: the end of a stream too.
        let beside = self::event(99, &Delivery::default(), false);
        let answered = projector.project(&beside, Deadline::NONE).await;
        answered.expect("it answers beside");
    }
    came
}

/// The events of order 1 that `scripted` was given, by the stream they came in, counted
/// from 0 in the order in which they first brought one.
fn given(scripted: &Scripted) -> Vec<(usize, u64)> {
    let mut streams = Vec::new();
    let given = scripted.given.lock().unwrap();
    let given = given.iter().filter(|(_, at)| *at != 99);
    let named = given.map(|(stream, at)| {
        let nth = streams.iter().position(|one| one == stream);
        let nth = nth.unwrap_or_else(|| {
            streams.push(*stream);
            streams.len() - 1
        });
        (nth, *at)
    });
    named.collect()
}

/// Why (C-2571, ruling 779): a handler with several events to be given takes them in one
/// call, each when the one before it is answered; the next delivery is another call. The
/// time that is left for an event is no time for the stream, which has others.
#[tokio::test]
async fn the_events_of_one_delivery_go_out_in_one_stream() {
    let scripted = Scripted::default();
    let projector = remote(&scripted).await;
    let handled = delivered(&projector, &[5, 6, 7]).await;
    assert_eq!(handled, [Ok(5), Ok(6), Ok(7)]);
    assert_eq!(delivered(&projector, &[8]).await, [Ok(8)]);
    assert_eq!(given(&scripted), [(0, 5), (0, 6), (0, 7), (1, 8)]);
    let timed = scripted.timed.lock().unwrap();
    assert_eq!((timed[0], *timed.last().unwrap()), (false, false));
}

/// Why (C-2572): between two events nothing is open in the logic, so a process that
/// ends there has failed nothing: the next event goes out in a new stream, and nobody
/// hears of the old one. The event before it is handled and is not given again.
#[tokio::test]
async fn a_stream_that_ends_between_two_events_costs_no_try() {
    for ends in [Does::AnswersAndCloses, Does::AnswersAndBreaks] {
        let scripted = Scripted {
            does: vec![(5, ends)],
            ..Scripted::default()
        };
        let projector = remote(&scripted).await;
        let handled = delivered(&projector, &[5, 6, 7]).await;
        assert_eq!(handled, [Ok(5), Ok(6), Ok(7)]);
        assert_eq!(given(&scripted), [(0, 5), (1, 6), (1, 7)]);
    }
}

/// Why (handler-contract.md section 9.1): an answer too many is the logic's bug, and the
/// event before it is handled and cannot fail for it. Taken for the answer to the next
/// event, it would fail that one, or have it handled though the logic never saw it. So
/// the next goes in a new stream, and only the log says that something is wrong with the
/// logic: of the last event of a delivery too, which has no next.
#[tokio::test]
async fn an_answer_too_many_fails_no_event_and_is_logged_as_the_logics_bug() {
    let logged = angzarr_embedded::testing::Logged::new();
    let _installed = tracing::dispatcher::set_default(&logged.dispatch());
    let scripted = Scripted {
        does: vec![(5, Does::AnswersTwice), (7, Does::AnswersTwice)],
        ..Scripted::default()
    };
    let projector = remote(&scripted).await;
    let told = || {
        let lines = logged.of("angzarr_proto_status::call").into_iter();
        let said = lines.map(|line| {
            assert_eq!(
                line.field("call"),
                Some("io.angzarr.component.v1.ProjectorService/Project")
            );
            (
                line.level.to_string(),
                line.field("component").map(str::to_string),
            )
        });
        said.collect::<Vec<_>>()
    };
    let warned = ("WARN".to_string(), Some("view".to_string()));
    assert_eq!(delivered(&projector, &[5, 6]).await, [Ok(5), Ok(6)]);
    assert_eq!(given(&scripted), [(0, 5), (1, 6)]);
    assert_eq!(told(), std::slice::from_ref(&warned));
    assert_eq!(delivered(&projector, &[7]).await, [Ok(7)]);
    assert_eq!(told(), [warned.clone(), warned]);
}

/// Why (C-2572, C-2573): a stream that breaks off before it answers 6 is a try of 6 and
/// says nothing of 5. So does the logic's own failure on 6, which comes as it said it,
/// and one that closes its call in order without the answer: that is no crash.
#[tokio::test]
async fn an_event_that_is_not_answered_fails_alone() {
    let unavailable = "ANGZARR_REASON_HANDLER_UNAVAILABLE";
    let unhandled = "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR";
    let broken = Some(unreachable::BROKEN_OFF.to_string());
    for (does, key, cause) in [
        (Does::Breaks, unavailable, broken),
        (
            Does::Fails,
            unhandled,
            Some("FAILED_PRECONDITION".to_string()),
        ),
        (Does::Closes, unhandled, Some("INTERNAL".to_string())),
    ] {
        let scripted = Scripted {
            does: vec![(6, does)],
            ..Scripted::default()
        };
        let projector = remote(&scripted).await;
        let handled = delivered(&projector, &[5, 6, 7]).await;
        let [Ok(5), Err(error)] = &handled[..] else {
            panic!("5 handled, and 6 failed: {handled:?}");
        };
        assert_eq!(
            (error.key.as_str(), error.args.get(args::CAUSE)),
            (key, cause.as_ref())
        );
        assert_eq!(given(&scripted), [(0, 5), (0, 6)]);
    }
}

/// Why (ruling 779): an answer says which event it is of. One of another event is a
/// mistake of the logic, and would else have its outputs sent as those of this one.
#[tokio::test]
async fn an_answer_that_names_another_event_is_the_logics_error() {
    let scripted = Scripted {
        does: vec![(6, Does::Names(5))],
        ..Scripted::default()
    };
    let projector = remote(&scripted).await;
    let handled = delivered(&projector, &[5, 6]).await;
    let [Ok(5), Err(error)] = &handled[..] else {
        panic!("5 handled, and 6 failed: {handled:?}");
    };
    assert_eq!(error.key, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    assert!(!is_retryable(error), "{error}");
}
