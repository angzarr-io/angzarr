//! `EventStreamService`: `Subscribe` to one stream (`StreamFrom`) or to
//! every stream of one aggregate (`AggregateFrom`, decision 14.128) through the
//! gate as a subscribe read. A subscription is sent what the store's commits
//! write once it is open, and nothing older: the store tells of each commit's
//! streams, with the events it wrote there
//! (`angzarr_ports::CommitNotify::follow`), and those are sent, a window at a
//! time, into the subscriber's buffer, through the upcaster and the limits that
//! GetEvents answers by. Only the events that the store dropped on the way are
//! read. It keeps nothing of where its subscriber is. The crate's header has the
//! behaviour.

use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::pin::Pin;
use std::slice::from_ref;
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::{Gate, ReadOp, Session, Unauthenticated};
use angzarr_ports::trace::TraceContext;
use angzarr_ports::{
    BoxFuture, CommitNotify, Follower, MaybeSend, MaybeSync, SignedDuration, Time, TimeLimit,
    Touched,
};
use angzarr_proto::unreachable::Logic;
use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::{AngzarrReason, Cover, EventBook, EventPage, Sequence};
use angzarr_proto_transport_distributed::v1 as wire;
use angzarr_proto_transport_distributed::v1::event_stream_service_server::EventStreamService;
use angzarr_proto_transport_distributed::v1::{
    subscribe_request, subscribe_response, AggregateFrom, Connected, DistributedReason,
    SubscribeRequest, SubscribeResponse,
};
use angzarr_reads::{Invalid, Query, ReadError, ReadPorts, Select};
use tokio::sync::{mpsc, watch};
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status};

use angzarr_coordinator_base::{CodedError, Refusal};

use crate::edge::Presented;
use crate::{status_of, Edge, Queries, ServedReads};

/// A read half that can be followed: the reads, and the store's word of each
/// commit to it.
pub trait Follows: Queries {
    /// The streams the store's commits write, from this call on. Only the
    /// commits of this process are told of.
    fn follow(&self) -> Follower;

    /// The books of `pages`, events that a commit wrote to `stream`: as [`Queries::events`] answers them, with no read of the
    /// store.
    fn written<'a>(
        &'a self,
        stream: &'a Cover,
        pages: Vec<EventPage>,
    ) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>>;
}

impl<S> Follows for ServedReads<S>
where
    S: ReadPorts + CommitNotify + MaybeSend + MaybeSync,
{
    fn follow(&self) -> Follower {
        self.reads().store().follow()
    }

    fn written<'a>(
        &'a self,
        stream: &'a Cover,
        pages: Vec<EventPage>,
    ) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        Box::pin(self.reads().written(stream, pages))
    }
}

/// How a subscription follows its streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Follow {
    /// How long a subscription goes at most without asking the gate whether
    /// its caller is still good (`Gate::still_valid`), though nothing is
    /// committed and though its subscriber takes nothing. It is asked besides
    /// before each book is sent. Zero or less is refused at bind
    /// ([`ListenError::ZeroLimit`](crate::ListenError::ZeroLimit)).
    pub revalidate: SignedDuration,
    /// How many books the server holds for one subscriber; when they are
    /// all unsent, the subscription reads no further until one is taken.
    pub buffer: NonZeroUsize,
    /// How long a full buffer may stay full: a subscriber that takes no
    /// book for this long is dropped RESOURCE_EXHAUSTED
    /// `DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW`. Zero or less is refused at bind
    /// ([`ListenError::ZeroLimit`](crate::ListenError::ZeroLimit)).
    pub patience: SignedDuration,
}

impl Follow {
    /// The gate asked every two seconds, sixteen books held, half a minute's
    /// patience.
    pub const DEFAULT: Follow = Follow {
        revalidate: SignedDuration::from_secs(2),
        buffer: NonZeroUsize::new(16).expect("non-zero"),
        patience: SignedDuration::from_secs(30),
    };

    /// The first of its times that is zero, or negative, which counts as zero, by
    /// its name.
    pub(crate) fn zero(&self) -> Option<&'static str> {
        let times = [
            ("Follow::revalidate", self.revalidate),
            ("Follow::patience", self.patience),
        ];
        let zero = times
            .into_iter()
            .find(|(_, time)| *time <= SignedDuration::ZERO);
        zero.map(|(name, _)| name)
    }
}

impl Default for Follow {
    fn default() -> Follow {
        Follow::DEFAULT
    }
}

type Answers = Pin<Box<dyn tokio_stream::Stream<Item = Result<SubscribeResponse, Status>> + Send>>;

/// A book, and the trace that its events were recorded in.
type Sent = (EventBook, Option<Arc<TraceContext>>);

type Sender = mpsc::Sender<Result<Sent, Status>>;

/// Room for one book in a subscriber's buffer.
type Room<'a> = mpsc::Permit<'a, Result<Sent, Status>>;

/// A `StreamFrom`'s cover, validated as the reads engine validates a
/// stream's (before any store call): an aggregate, a root of 16 bytes, no
/// edition.
pub(crate) fn followed_cover(cover: Option<Cover>) -> Result<Cover, Invalid> {
    let cover = cover.unwrap_or_default();
    if cover.aggregate.is_empty() {
        return Err(Invalid::NoAggregate);
    }
    match &cover.root {
        Some(root) if Uuid::try_from(root).is_ok() => {}
        _ => return Err(Invalid::BadRoot),
    }
    Invalid::known_edition(&cover)?;
    Ok(cover)
}

/// How many sequences of one stream a subscription reads or sends at a time: one
/// book under the reads engine's default limits. A subscription holds for
/// its subscriber the books in its buffer and at most one such book not
/// yet handed on, however much a commit wrote (queries-and-subscriptions.md
/// §5: a bounded number of books unsent for each subscriber), beside the events
/// that the store told it of, which a limit of bytes bounds.
pub(crate) const WINDOW: u64 = angzarr_reads::Limits::DEFAULT.max_pages as u64;

/// What a subscription is sent the commits of: one stream, or every stream of
/// one aggregate.
#[derive(Clone, Debug, PartialEq)]
enum Target {
    Stream(Cover),
    Aggregate(String),
}

impl Target {
    /// Its aggregate's name.
    fn aggregate_name(&self) -> &str {
        match self {
            Target::Stream(named) => &named.aggregate,
            Target::Aggregate(aggregate) => aggregate,
        }
    }

    /// An `AggregateFrom`'s: its aggregate (required).
    fn aggregate(from: AggregateFrom) -> Result<Target, Invalid> {
        if from.aggregate.is_empty() {
            return Err(Invalid::NoAggregate);
        }
        Ok(Target::Aggregate(from.aggregate))
    }

    /// Whether a commit to `written` is one for this subscription.
    fn holds(&self, written: &Cover) -> bool {
        match self {
            Target::Stream(named) => named == written,
            Target::Aggregate(aggregate) => *aggregate == written.aggregate,
        }
    }

    /// The streams the subscription names.
    fn named(&self) -> &[Cover] {
        match self {
            Target::Stream(named) => from_ref(named),
            Target::Aggregate(_) => &[],
        }
    }
}

/// The events that `told` carries from the sequence `from` on, each following the
/// one before it, up to `limit`.
fn carried(told: &Touched, from: u64, limit: u64) -> Vec<EventPage> {
    let ahead = told
        .pages
        .partition_point(|page| page.plain_sequence() < from);
    let run = (from..limit).zip(&told.pages[ahead..]);
    let run = run.take_while(|(next, page)| page.plain_sequence() == *next);
    run.map(|(_, page)| EventPage::clone(page)).collect()
}

/// The read of `stream`'s events in `span`.
fn read_of(stream: &Cover, span: Range<u64>) -> Query {
    Query {
        cover: stream.clone(),
        select: Select::Range {
            from: span.start,
            to: Some(span.end),
        },
    }
}

/// What a subscriber is told of `stream`'s event at `sequence`, which cannot be
/// upcast: that it is there, with no body. Its own read of the stream
/// then fails, and holds that stream alone.
fn unreadable(stream: &Cover, sequence: u64) -> EventBook {
    EventBook {
        cover: Some(stream.clone()),
        pages: vec![EventPage {
            sequence: Some(Sequence::at(sequence)),
            ..EventPage::default()
        }],
    }
}

/// `book` as the subscriber is sent it.
fn sent((book, trace): Sent) -> SubscribeResponse {
    let trace = trace.map(|trace| wire::TraceContext {
        traceparent: trace.traceparent.clone(),
        tracestate: trace.tracestate.clone(),
    });
    SubscribeResponse {
        what: Some(subscribe_response::What::Events(book)),
        trace,
    }
}

/// How a subscription ends: its subscriber left, or it is told why.
#[derive(Debug)]
enum Ending {
    Gone,
    Told(Status),
}

impl Ending {
    fn told(refusal: &impl Refusal) -> Ending {
        Ending::Told(status_of(refusal))
    }
}

/// A subscriber that kept its buffer full for the follow's patience
/// (C-0956): dropped RESOURCE_EXHAUSTED under the distributed transport's
/// key. The system over one subscriber: a slow one is shed, never waited for.
#[derive(Debug)]
pub(crate) struct TooSlow;

impl Refusal for TooSlow {
    fn coded(&self) -> CodedError {
        let reason = DistributedReason::SubscriberTooSlow;
        CodedError::surfaced(reason.as_str_name(), reason.surface(), [])
    }
}

/// The server that serves the subscription stops: a subscription to `aggregate`
/// ends as a call to it is then refused.
async fn stopped(stop: Option<watch::Receiver<bool>>, aggregate: &str) -> Ending {
    let Some(mut stop) = stop else {
        return std::future::pending().await;
    };
    // A server that is gone, its sender with it, has stopped too.
    let _ = stop.wait_for(|stopped| *stopped).await;
    let (arg, name) = Logic::Aggregate(aggregate).arg();
    let whose = (arg.to_string(), name.to_string());
    let stopped = CodedError::spec(AngzarrReason::ComponentStopped, [whose]);
    Ending::told(&stopped)
}

/// The channel to one subscriber: its books, up to the follow's buffer,
/// and one slot held back for the stream's last item (a revocation, a
/// failed read, the drop), so that item never waits on the subscriber.
pub(crate) struct Subscriber {
    tx: Sender,
    last: mpsc::OwnedPermit<Result<Sent, Status>>,
    patience: Duration,
    /// The host's time, the patience's timer.
    time: Arc<dyn Time>,
}

impl Subscriber {
    /// A subscriber's channel under `follow`, its patience kept on `time`
    /// (the host's), and the receiving half the response streams.
    pub(crate) fn channel(
        follow: Follow,
        time: Arc<dyn Time>,
    ) -> (Subscriber, mpsc::Receiver<Result<Sent, Status>>) {
        let (tx, rx) = mpsc::channel(follow.buffer.get().saturating_add(1));
        let last = tx
            .clone()
            .try_reserve_owned()
            .unwrap_or_else(|_| unreachable!("a new channel has room"));
        let subscriber = Subscriber {
            tx,
            last,
            patience: TimeLimit::from(follow.patience).into(),
            time,
        };
        (subscriber, rx)
    }

    /// Room for one book, waited for at most the patience (on the host's
    /// time).
    async fn room(&self) -> Result<Room<'_>, Ending> {
        tokio::select! {
            biased;
            room = self.tx.reserve() => room.map_err(|_| Ending::Gone),
            () = self.time.sleep(self.patience) => Err(Ending::told(&TooSlow)),
        }
    }

    /// End the stream with `status`, its last item, in the slot held back.
    pub(crate) fn end(self, status: Status) {
        let _ = self.last.send(Err(status));
    }
}

/// One subscription, as it is served: its caller, the reads, and its
/// subscriber.
struct Serving<'a, C, R, G: Gate> {
    session: Session<'a, C, R, G>,
    reads: &'a R,
    subscriber: &'a Subscriber,
}

impl<C: Sync, R: Follows, G: Gate> Serving<'_, C, R, G> {
    /// What `commits` tells, of `target` alone, sent as it comes, until the
    /// subscription ends: a subscriber gone or too slow, a caller revoked or
    /// refused its stream, a read that failed.
    async fn follow(&self, target: &Target, mut commits: Follower) -> Ending {
        loop {
            for told in commits.next().await {
                if let Err(ending) = self.deliver(target, told).await {
                    return ending;
                }
            }
        }
    }

    /// The events `told` says were written to its stream, a [`WINDOW`] of them
    /// sent at a time, the next taken up only once the last is in the
    /// subscriber's buffer: one that takes nothing holds the subscription at one
    /// read.
    ///
    /// A read shows what was committed at any moment up to it, and a book can
    /// wait long for room. So the caller is judged again before each is
    /// sent, once there is room for it. Of a stream it may not have then, it is
    /// sent no more.
    async fn deliver(&self, target: &Target, told: Touched) -> Result<(), Ending> {
        let stream = &told.stream;
        let mut from = told.from;
        let mut most = WINDOW;
        while from < told.head && self.may_have(target, stream)? {
            let (to, books) = match self.next(&told, from, most).await {
                // One by one, to find which of them it is.
                Err(ReadError::Upcast(_)) if most > 1 => {
                    most = 1;
                    continue;
                }
                Err(ReadError::Upcast(_)) => (from + 1, vec![unreadable(stream, from)]),
                read => read.map_err(|failure| Ending::told(&failure))?,
            };
            for book in books.into_iter().filter(|book| !book.pages.is_empty()) {
                let book = (book, told.causes.of(from).cloned());
                if !self.send(target, stream, book).await? {
                    return Ok(());
                }
            }
            from = to;
        }
        Ok(())
    }

    /// The books of the events `told` of that come next, from `from` on, at most
    /// `most` and of one trace, and where they end: those it carries, or the ones missing
    /// before the next that it carries, read.
    async fn next(
        &self,
        told: &Touched,
        from: u64,
        most: u64,
    ) -> Result<(u64, Vec<EventBook>), ReadError> {
        let (stream, limit) = (&told.stream, from.saturating_add(most).min(told.head));
        let limit = told.causes.end_of(from).map_or(limit, |end| end.min(limit));
        let pages = carried(told, from, limit);
        if !pages.is_empty() {
            let to = from + pages.len() as u64;
            let books = self.reads.written(stream, pages).await?;
            return Ok((to, books));
        }
        let mut sequences = told.pages.iter().map(|page| page.plain_sequence());
        let next = sequences.find(|sequence| *sequence > from);
        let to = next.map_or(limit, |next| next.min(limit));
        let books = self.reads.events(&read_of(stream, from..to)).await?;
        Ok((to, books))
    }

    /// `book`, of `stream`, sent if the caller may have it now; whether it may.
    async fn send(&self, target: &Target, stream: &Cover, book: Sent) -> Result<bool, Ending> {
        let room = self.subscriber.room().await?;
        self.still_valid().await?;
        let may = self.may_have(target, stream)?;
        if may {
            room.send(Ok(book));
        }
        Ok(may)
    }

    /// Whether the caller may be sent `stream` now. An aggregate's streams
    /// are a filter; the one stream a caller named it is refused, once it may
    /// not have it.
    fn may_have(&self, target: &Target, stream: &Cover) -> Result<bool, Ending> {
        match target {
            Target::Aggregate(_) => Ok(self.session.may_see(ReadOp::Subscribe, stream)),
            Target::Stream(_) => {
                let may = self.session.may_read(ReadOp::Subscribe, from_ref(stream));
                may.map_err(|refused| Ending::told(&refused))
            }
        }
    }

    async fn still_valid(&self) -> Result<(), Ending> {
        if self.session.still_valid().await {
            return Ok(());
        }
        Err(Ending::Told(status_of(&Unauthenticated.coded())))
    }

    /// The gate asked every `span`, on the host's time, until it says no.
    async fn revoked(&self, span: Duration) -> Ending {
        let asked: Result<Infallible, Ending> = async {
            loop {
                self.subscriber.time.sleep(span).await;
                self.still_valid().await?;
            }
        }
        .await;
        match asked {
            Ok(never) => match never {},
            Err(ending) => ending,
        }
    }
}

/// The served half, until the subscription ends, whatever it waits for then:
/// each ending but the subscriber's leaving is told as the stream's last
/// item. A subscription beyond the arrival's reach (it has no commits) is
/// an absent stream that never grows. Once `stop` fires it is over, and what
/// waited to be sent is not.
async fn serve<C: Sync, R: Follows, G: Gate>(
    session: Session<'_, C, R, G>,
    reads: &R,
    (target, commits): (Target, Option<Follower>),
    revalidate: Duration,
    subscriber: Subscriber,
    stop: Option<watch::Receiver<bool>>,
) {
    let serving = Serving {
        session,
        reads,
        subscriber: &subscriber,
    };
    let sent = async {
        match commits {
            Some(commits) => serving.follow(&target, commits).await,
            None => std::future::pending().await,
        }
    };
    let ending = tokio::select! {
        biased;
        () = subscriber.tx.closed() => Ending::Gone,
        ending = serving.revoked(revalidate) => ending,
        ending = stopped(stop, target.aggregate_name()) => ending,
        ending = sent => ending,
    };
    if let Ending::Told(status) = ending {
        subscriber.end(status);
    }
}

/// The served half of a subscription, on a task of its own handed to the
/// spawner `edge` was given, the host's; it follows by `edge`'s policy, on
/// the time `edge` was given, the host's.
fn spawn_serve<C, R, G>(
    edge: &Edge<C, R, G>,
    arrival: angzarr_coordinator::Arrival,
    principal: angzarr_coordinator::Principal<G::Identity>,
    followed: (Target, Option<Follower>),
    subscriber: Subscriber,
) where
    C: Send + Sync + 'static,
    R: Follows + 'static,
    G: Gate + 'static,
    G::Identity: 'static,
{
    let coordinator = Arc::clone(&edge.coordinator);
    let revalidate = Duration::from(TimeLimit::from(edge.follow.revalidate));
    let stop = edge.stop.clone();
    edge.spawn.spawn(Box::pin(async move {
        let session = coordinator.open_as(arrival, principal);
        serve(
            session,
            coordinator.reads(),
            followed,
            revalidate,
            subscriber,
            stop,
        )
        .await;
    }));
}

#[tonic::async_trait]
impl<C, R, G> EventStreamService for Edge<C, R, G>
where
    C: Send + Sync + 'static,
    R: Follows + 'static,
    G: Gate + 'static,
    G::Identity: 'static,
{
    type SubscribeStream = Answers;

    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Answers>, Status> {
        let presented = Presented::of(&request)?;
        let session = self.session(&presented).await?;
        let valid = session.ensure_valid().await;
        valid.map_err(|refused| status_of(&refused))?;
        let target = match request.into_inner().target {
            Some(subscribe_request::Target::Stream(from)) => {
                followed_cover(from.cover).map(Target::Stream)
            }
            Some(subscribe_request::Target::Aggregate(from)) => Target::aggregate(from),
            None => Err(Invalid::NoTarget),
        }
        .map_err(|invalid| status_of(&ReadError::from(invalid)))?;
        // The operation, and the stream the subscription names, are asked of
        // the gate: one the caller may not have is PERMISSION_DENIED at the
        // call; one beyond the arrival's reach is an absent stream that never
        // grows. The streams of an aggregate subscription are then a filter:
        // it is sent only those the caller may follow, and those it is not are
        // no refusal (nothing is audited).
        let may = session.may_read(ReadOp::Subscribe, target.named());
        let commits = may.map_err(|refused| status_of(&refused))?.then(|| {
            let commits = self.coordinator.reads().follow();
            let named = target.clone();
            commits.only(move |written| named.holds(written))
        });
        let (subscriber, rx) = Subscriber::channel(self.follow, Arc::clone(&self.time));
        spawn_serve(
            self,
            presented.arrival,
            session.into_principal(),
            (target, commits),
            subscriber,
        );
        let connected = SubscribeResponse {
            what: Some(subscribe_response::What::Connected(Connected {})),
            trace: None,
        };
        let books = tokio_stream::wrappers::ReceiverStream::new(rx);
        let books = books.map(|book| book.map(sent));
        let answers = tokio_stream::once(Ok(connected)).chain(books);
        Ok(Response::new(Box::pin(answers)))
    }
}

#[cfg(test)]
#[path = "subscribe.test.rs"]
mod tests;
