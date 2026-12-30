//! A scripted writer the tests subscribe to and read from: the query and
//! stream services' tonic stubs served on loopback TCP. It records what it
//! is asked, answers `ListStreams` and `GetEvents` from what it holds, and
//! answers each `Subscribe` with the next scripted answer.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use angzarr_proto::v1::{Cover, EventBook, EventPage, Sequence};
use angzarr_proto::CodedError;
use angzarr_proto_status::to_status;
use angzarr_proto_transport_distributed::v1::event_query_service_server::{
    EventQueryService, EventQueryServiceServer,
};
use angzarr_proto_transport_distributed::v1::event_stream_service_server::{
    EventStreamService, EventStreamServiceServer,
};
use angzarr_proto_transport_distributed::v1::{
    query, subscribe_request, subscribe_response, AggregateFrom, Connected, ListStreamsRequest,
    Query, SequenceRange, StreamHead, SubscribeRequest, SubscribeResponse, TraceContext,
};
use tonic::codegen::tokio_stream::{self, Stream, StreamExt};
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Endpoint, Server};
use tonic::{Request, Response, Status};

use tonic::service::Interceptor;
use tonic::transport::Channel;

use crate::RemoteStore;

type Answers<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// How a scripted subscription goes on after its books.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Then {
    /// The call stays open, sending nothing more.
    Hold,
    /// The call ends, as a writer dropping a subscriber does.
    End,
    /// The call is refused, as a writer refuses a subscriber it will no
    /// longer have.
    Refuse,
    /// The call ends RESOURCE_EXHAUSTED
    /// `DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW` after its books, as a
    /// writer drops a subscriber that stopped reading (C-0956).
    TooSlow,
}

/// What the writer was asked.
#[derive(Clone, Debug, PartialEq)]
pub enum Asked {
    ListStreams(Option<String>),
    GetEvents(Option<Cover>, Option<SequenceRange>),
    Subscribe(AggregateFrom),
    /// The bearer presented on a call, if any.
    Bearer(Option<String>),
}

#[derive(Default)]
struct Held {
    streams: Vec<(Cover, Vec<EventPage>)>,
    script: VecDeque<(Vec<EventBook>, Then)>,
    withheld: Option<u64>,
    asked: Vec<Asked>,
    /// The streams that `ListStreams` leaves out.
    unlisted: Vec<Cover>,
    /// How many events `GetEvents` answered.
    sent: usize,
    /// The trace beside every book that a subscriber is sent.
    trace: Option<TraceContext>,
}

/// The writer: what it holds and what it was asked, shared with its server.
#[derive(Clone, Default)]
pub struct Writer {
    held: Arc<Mutex<Held>>,
}

impl Writer {
    /// `stream` holds `pages`.
    pub fn holds(&self, stream: Cover, pages: Vec<EventPage>) {
        self.held.lock().unwrap().streams.push((stream, pages));
    }

    /// The event at `sequence` of any stream cannot be given: a read that takes it in
    /// is refused as an upcaster's failure is.
    pub fn withholds(&self, sequence: u64) {
        self.held.lock().unwrap().withheld = Some(sequence);
    }

    /// `stream` is not listed, as a deleted one is not.
    pub fn lists_not(&self, stream: &Cover) {
        self.held.lock().unwrap().unlisted.push(stream.clone());
    }

    /// How many events were read of it so far.
    pub fn sent(&self) -> usize {
        self.held.lock().unwrap().sent
    }

    /// The next `Subscribe` is opened and answers `books`, then goes on as
    /// `then`.
    pub fn answers(&self, books: Vec<EventBook>, then: Then) {
        self.held.lock().unwrap().script.push_back((books, then));
    }

    /// Every book that a subscriber is sent from now on has `trace` beside it.
    pub fn traces(&self, trace: &angzarr_ports::trace::TraceContext) {
        self.held.lock().unwrap().trace = Some(TraceContext {
            traceparent: trace.traceparent.clone(),
            tracestate: trace.tracestate.clone(),
        });
    }

    /// Everything asked so far, bearers apart.
    pub fn asked(&self) -> Vec<Asked> {
        (self.held.lock().unwrap().asked.iter())
            .filter(|asked| !matches!(asked, Asked::Bearer(_)))
            .cloned()
            .collect()
    }

    /// The bearers presented so far, one per call.
    pub fn bearers(&self) -> Vec<Option<String>> {
        (self.held.lock().unwrap().asked.iter())
            .filter_map(|asked| match asked {
                Asked::Bearer(bearer) => Some(bearer.clone()),
                _ => None,
            })
            .collect()
    }

    fn record<T>(&self, request: &Request<T>, asked: Asked) {
        let bearer = (request.metadata().get("authorization"))
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let mut held = self.held.lock().unwrap();
        held.asked.push(Asked::Bearer(bearer));
        held.asked.push(asked);
    }

    /// Served on loopback; a store reaching it, its calls as they are. The
    /// server lives as long as the test's runtime.
    pub async fn serve(&self) -> RemoteStore {
        RemoteStore::new(self.channel())
    }

    /// Served on loopback; a store reaching it, every call through
    /// `interceptor`.
    pub async fn serve_intercepted<I: Interceptor + Clone>(
        &self,
        interceptor: I,
    ) -> RemoteStore<I> {
        RemoteStore::intercepted(self.channel(), interceptor)
    }

    /// Served on loopback; a channel to it.
    fn channel(&self) -> Channel {
        let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let address = incoming.local_addr().unwrap();
        let router = Server::builder()
            .add_service(EventQueryServiceServer::new(self.clone()))
            .add_service(EventStreamServiceServer::new(self.clone()));
        tokio::spawn(router.serve_with_incoming(incoming));
        Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_lazy()
    }
}

/// A stream sending `items`, then ending or holding open.
fn answering<T: Send + 'static>(items: Vec<T>, then: Then) -> Answers<T> {
    let sent = tokio_stream::iter(items.into_iter().map(Ok));
    match then {
        Then::Hold => Box::pin(sent.chain(tokio_stream::pending())),
        Then::TooSlow => Box::pin(
            sent.chain(tokio_stream::once(Err(Status::resource_exhausted(
                "DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW",
            )))),
        ),
        Then::End | Then::Refuse => Box::pin(sent),
    }
}

/// Whether `page` is in `range`.
fn within(page: &EventPage, range: Option<&SequenceRange>) -> bool {
    let at = page.plain_sequence();
    let bound = |bound: &Option<Sequence>| bound.as_ref().map(|b| b.sequence);
    let lower = range.and_then(|r| bound(&r.lower)).unwrap_or(0);
    let upper = range.and_then(|r| bound(&r.upper));
    at >= lower && upper.is_none_or(|upper| at < upper)
}

#[tonic::async_trait]
impl EventQueryService for Writer {
    async fn get_event_book(&self, _: Request<Query>) -> Result<Response<EventBook>, Status> {
        Err(Status::unimplemented("not a subscriber's call"))
    }

    type GetEventsStream = Answers<EventBook>;

    async fn get_events(
        &self,
        request: Request<Query>,
    ) -> Result<Response<Self::GetEventsStream>, Status> {
        let range = match &request.get_ref().selection {
            Some(query::Selection::Range(range)) => Some(*range),
            _ => None,
        };
        let cover = request.get_ref().cover.clone();
        self.record(&request, Asked::GetEvents(cover.clone(), range));
        let mut held = self.held.lock().unwrap();
        let Some((stream, pages)) = held.streams.iter().find(|(s, _)| Some(s) == cover.as_ref())
        else {
            return Ok(Response::new(answering(Vec::new(), Then::End)));
        };
        let selected = pages.iter().filter(|page| within(page, range.as_ref()));
        let selected: Vec<EventPage> = selected.cloned().collect();
        let withheld = selected.iter().map(EventPage::plain_sequence);
        if let Some(sequence) = withheld.into_iter().find(|at| Some(*at) == held.withheld) {
            let args = [("sequence".to_string(), sequence.to_string())];
            let failed = CodedError::new(
                angzarr_proto::google::rpc::Code::Internal,
                "test-old-form",
                args,
            );
            return Err(to_status(&failed));
        }
        let book = EventBook {
            cover: Some(stream.clone()),
            pages: selected,
        };
        held.sent += book.pages.len();
        Ok(Response::new(answering(vec![book], Then::End)))
    }

    type ListStreamsStream = Answers<StreamHead>;

    async fn list_streams(
        &self,
        request: Request<ListStreamsRequest>,
    ) -> Result<Response<Self::ListStreamsStream>, Status> {
        let aggregate = request.get_ref().aggregate.clone();
        self.record(&request, Asked::ListStreams(aggregate.clone()));
        let held = self.held.lock().unwrap();
        let heads = (held.streams.iter())
            .filter(|(cover, _)| !held.unlisted.contains(cover))
            .filter(|(cover, _)| aggregate.as_ref().is_none_or(|d| *d == cover.aggregate))
            .map(|(cover, pages)| StreamHead {
                cover: Some(cover.clone()),
                last_sequence: (pages.last()).map(|page| Sequence::at(page.plain_sequence())),
            })
            .collect();
        Ok(Response::new(answering(heads, Then::End)))
    }
}

#[tonic::async_trait]
impl EventStreamService for Writer {
    type SubscribeStream = Answers<SubscribeResponse>;

    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let Some(subscribe_request::Target::Aggregate(from)) = request.get_ref().target.clone()
        else {
            return Err(Status::invalid_argument("an aggregate target only, here"));
        };
        self.record(&request, Asked::Subscribe(from));
        let next = self.held.lock().unwrap().script.pop_front();
        match next.unwrap_or((Vec::new(), Then::Hold)) {
            (_, Then::Refuse) => Err(Status::permission_denied("no longer yours")),
            (books, then) => {
                let connected = subscribe_response::What::Connected(Connected {});
                let connected = SubscribeResponse {
                    what: Some(connected),
                    trace: None,
                };
                let books = books.into_iter().map(|book| SubscribeResponse {
                    trace: self.held.lock().unwrap().trace.clone(),
                    what: Some(subscribe_response::What::Events(book)),
                });
                let answers = std::iter::once(connected).chain(books);
                Ok(Response::new(answering(answers.collect(), then)))
            }
        }
    }
}
