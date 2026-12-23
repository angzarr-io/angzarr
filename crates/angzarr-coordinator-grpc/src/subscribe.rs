//! `EventStreamService`: `Subscribe` to one stream (`StreamFrom`) or to
//! every stream of one aggregate (`AggregateFrom`, decision 14.128) through the
//! gate as a subscribe read. A subscription is sent what the store's commits
//! write once it is open, and nothing older: the store tells of each commit's
//! streams and of the events it wrote there
//! (`angzarr_ports::CommitNotify::follow`), and those are read through the
//! GetEvents read path, a window at a time, into the subscriber's buffer. It
//! keeps nothing of where its subscriber is. `CorrelationFrom` is
//! UNIMPLEMENTED. The crate's header has the behaviour.

use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::pin::Pin;
use std::slice::from_ref;
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::{Gate, ReadOp, Session, Unauthenticated};
use angzarr_ports::{CommitNotify, Follower, MaybeSend, MaybeSync, Time, Touched};
use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::{Cover, EventBook, EventPage, Sequence};
use angzarr_proto_transport_distributed::v1::event_stream_service_server::EventStreamService;
use angzarr_proto_transport_distributed::v1::{
    subscribe_request, AggregateFrom, DistributedReason, SubscribeRequest,
};
use angzarr_reads::{Invalid, Query, ReadError, ReadPorts, Select};
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};

use angzarr_coordinator_base::{CodedError, Refusal};

use crate::edge::{unimplemented, Presented};
use crate::{status_of, Edge, Queries, ServedReads};

/// A read half that can be followed: the reads, and the store's word of each
/// commit to it.
pub trait Follows: Queries {
    /// The streams the store's commits write, from this call on. Only the
    /// commits of this process are told of.
    fn follow(&self) -> Follower;
}

impl<S> Follows for ServedReads<S>
where
    S: ReadPorts + CommitNotify + MaybeSend + MaybeSync,
{
    fn follow(&self) -> Follower {
        self.reads().store().follow()
    }
}

/// How a subscription follows its streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Follow {
    /// How long a subscription goes at most without asking the gate whether
    /// its caller is still good (`Gate::still_valid`), though nothing is
    /// committed and though its subscriber takes nothing. It is asked besides
    /// before each book is sent.
    pub revalidate: Duration,
    /// How many books the server holds for one subscriber; when they are
    /// all unsent, the subscription reads no further until one is taken.
    pub buffer: NonZeroUsize,
    /// How long a full buffer may stay full: a subscriber that takes no
    /// book for this long is dropped RESOURCE_EXHAUSTED
    /// `DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW`.
    pub patience: Duration,
}

impl Follow {
    /// The gate asked every two seconds, sixteen books held, half a minute's
    /// patience.
    pub const DEFAULT: Follow = Follow {
        revalidate: Duration::from_secs(2),
        buffer: NonZeroUsize::new(16).expect("non-zero"),
        patience: Duration::from_secs(30),
    };
}

impl Default for Follow {
    fn default() -> Follow {
        Follow::DEFAULT
    }
}

type Books =
    Pin<Box<dyn tonic::codegen::tokio_stream::Stream<Item = Result<EventBook, Status>> + Send>>;

type Sender = mpsc::Sender<Result<EventBook, Status>>;

/// Room for one book in a subscriber's buffer.
type Room<'a> = mpsc::Permit<'a, Result<EventBook, Status>>;

/// A `StreamFrom`'s cover, validated as the reads engine validates a
/// stream's (before any store call): an aggregate, a root of 16 bytes, an
/// edition that is unset or named.
pub(crate) fn followed_cover(cover: Option<Cover>) -> Result<Cover, Invalid> {
    let cover = cover.unwrap_or_default();
    if cover.aggregate.is_empty() {
        return Err(Invalid::NoAggregate);
    }
    match &cover.root {
        Some(root) if Uuid::try_from(root).is_ok() => {}
        _ => return Err(Invalid::BadRoot),
    }
    if cover.edition.as_deref() == Some("") {
        return Err(Invalid::EmptyEdition);
    }
    Ok(cover)
}

/// How many sequences of one stream a subscription reads at a time: one
/// book under the reads engine's default limits. A subscription holds for
/// its subscriber the books in its buffer and at most one such read not
/// yet handed on, however much a commit wrote (queries-and-subscriptions.md
/// §5: a bounded number of books unsent for each subscriber).
pub(crate) const WINDOW: u64 = angzarr_reads::Limits::DEFAULT.max_pages as u64;

/// What a subscription is sent the commits of: one stream, or every stream of
/// one aggregate on its timelines.
#[derive(Debug, PartialEq)]
enum Target {
    Stream(Cover),
    Aggregate {
        aggregate: String,
        timeline: Timeline,
    },
}

/// The timelines an aggregate subscription reads (decision 14.142).
#[derive(Debug, PartialEq)]
enum Timeline {
    /// Every edition, main and each named one, an edition forked after the
    /// subscription opened included: each stream under its own cover.
    Every,
    /// One edition's (`None`: main's).
    One(Option<String>),
}

impl Timeline {
    /// Whether `cover`'s stream is on these timelines.
    fn holds(&self, cover: &Cover) -> bool {
        match self {
            Timeline::Every => true,
            Timeline::One(edition) => cover.edition == *edition,
        }
    }
}

impl Target {
    /// An `AggregateFrom`'s: its aggregate (required) on its timelines: every
    /// edition with no `OneEdition`, else that one's (a name unset is main, a
    /// set name non-empty).
    fn aggregate(from: AggregateFrom) -> Result<Target, Invalid> {
        if from.aggregate.is_empty() {
            return Err(Invalid::NoAggregate);
        }
        let timeline = match from.edition {
            None => Timeline::Every,
            Some(one) => Timeline::One(one.name),
        };
        if timeline == Timeline::One(Some(String::new())) {
            return Err(Invalid::EmptyEdition);
        }
        Ok(Target::Aggregate {
            aggregate: from.aggregate,
            timeline,
        })
    }

    /// The stream a commit to `written` may be one to for this subscription:
    /// `written` itself, on its timelines; and the one stream named in an
    /// edition for a commit to its root in main, as which it reads until it is
    /// forked there.
    fn stream_of(&self, written: &Cover) -> Option<Cover> {
        match self {
            Target::Stream(named) => {
                let root = (&named.aggregate, &named.root) == (&written.aggregate, &written.root);
                let read = written.edition.is_none() || written.edition == named.edition;
                (root && read).then(|| named.clone())
            }
            Target::Aggregate {
                aggregate,
                timeline,
            } => {
                let on = *aggregate == written.aggregate && timeline.holds(written);
                on.then(|| written.clone())
            }
        }
    }

    /// The streams the subscription names.
    fn named(&self) -> &[Cover] {
        match self {
            Target::Stream(named) => from_ref(named),
            Target::Aggregate { .. } => &[],
        }
    }

    /// The edition the subscription names, by the cover a refusal of it names.
    fn edition(&self) -> Option<Cover> {
        match self {
            Target::Stream(named) => named.edition.is_some().then(|| named.clone()),
            Target::Aggregate {
                aggregate,
                timeline: Timeline::One(Some(edition)),
            } => Some(Cover {
                aggregate: aggregate.clone(),
                root: None,
                edition: Some(edition.clone()),
            }),
            Target::Aggregate { .. } => None,
        }
    }
}

/// The read of `stream`'s events in `span`.
fn read_of(stream: &Cover, span: &Range<u64>) -> Query {
    Query {
        cover: stream.clone(),
        select: Select::Range {
            from: span.start,
            to: Some(span.end),
        },
        correlation: None,
    }
}

/// What a subscriber is told of `stream`, up to `head`, when an event of it
/// cannot be upcast: that it is there, with no page. Its own read of the stream
/// then fails, and holds that stream alone.
fn unreadable(stream: &Cover, head: u64) -> EventBook {
    EventBook {
        cover: Some(stream.clone()),
        next_sequence: Some(Sequence::at(head)),
        ..EventBook::default()
    }
}

/// Every page of `books`, in order.
fn pages(books: &[EventBook]) -> impl Iterator<Item = &EventPage> {
    books.iter().flat_map(|book| &book.pages)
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

/// The channel to one subscriber: its books, up to the follow's buffer,
/// and one slot held back for the stream's last item (a revocation, a
/// failed read, the drop), so that item never waits on the subscriber.
pub(crate) struct Subscriber {
    tx: Sender,
    last: mpsc::OwnedPermit<Result<EventBook, Status>>,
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
    ) -> (Subscriber, mpsc::Receiver<Result<EventBook, Status>>) {
        let (tx, rx) = mpsc::channel(follow.buffer.get().saturating_add(1));
        let last = tx
            .clone()
            .try_reserve_owned()
            .unwrap_or_else(|_| unreachable!("a new channel has room"));
        let subscriber = Subscriber {
            tx,
            last,
            patience: follow.patience,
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
    /// What `commits` tells of `target`, sent as it comes, until the
    /// subscription ends: a subscriber gone or too slow, a caller revoked or
    /// refused its stream, a read that failed.
    async fn follow(&self, target: &Target, mut commits: Follower) -> Ending {
        loop {
            for told in commits.next().await {
                let Some(stream) = target.stream_of(&told.stream) else {
                    continue;
                };
                if let Err(ending) = self.deliver(target, &stream, told).await {
                    return ending;
                }
            }
        }
    }

    /// The events `told` says were written to `stream`, a [`WINDOW`] read and
    /// sent at a time, the next read made only once the last is in the
    /// subscriber's buffer: one that takes nothing holds the subscription at one
    /// read.
    ///
    /// A read shows what was committed at any moment up to it, and a book read
    /// can wait long for room. So the caller is judged again before each is
    /// sent, once there is room for it. Of a stream it may not have then, it is
    /// sent no more.
    async fn deliver(&self, target: &Target, stream: &Cover, told: Touched) -> Result<(), Ending> {
        let mut from = told.from;
        while from < told.head && self.may_have(target, stream)? {
            let to = from.saturating_add(WINDOW).min(told.head);
            let books = match self.written(stream, &told.stream, from..to).await {
                Err(ReadError::Upcast(_)) => {
                    let untold = unreadable(stream, told.head);
                    return self.send(target, stream, untold).await.map(drop);
                }
                read => read.map_err(|failure| Ending::told(&failure))?,
            };
            for book in books.into_iter().filter(|book| !book.pages.is_empty()) {
                if !self.send(target, stream, book).await? {
                    return Ok(());
                }
            }
            from = to;
        }
        Ok(())
    }

    /// The events of `stream` a commit to `told` wrote in `span`. Where the two
    /// differ, `stream` is an edition's and `told` is main's of the same root:
    /// they are one until `stream` is forked, and then have events of their own
    /// at the same sequences, of which this commit wrote main's alone.
    async fn written(
        &self,
        stream: &Cover,
        told: &Cover,
        span: Range<u64>,
    ) -> Result<Vec<EventBook>, ReadError> {
        let own = self.reads.events(&read_of(stream, &span)).await;
        if stream == told {
            return own;
        }
        let mains = self.reads.events(&read_of(told, &span)).await;
        let one = match (&own, &mains) {
            (Ok(own), Ok(mains)) => pages(own).eq(pages(mains)),
            (Ok(_), Err(ReadError::Upcast(_))) | (Err(ReadError::Upcast(_)), Ok(_)) => false,
            _ => return own.and(mains),
        };
        if one {
            own
        } else {
            Ok(Vec::new())
        }
    }

    /// `book`, of `stream`, sent if the caller may have it now; whether it may.
    async fn send(&self, target: &Target, stream: &Cover, book: EventBook) -> Result<bool, Ending> {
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
            Target::Aggregate { .. } => Ok(self.session.may_see(ReadOp::Subscribe, stream)),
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
/// item. A subscription beyond the arrival's reach (`followed` is none) is
/// an absent stream that never grows.
async fn serve<C: Sync, R: Follows, G: Gate>(
    session: Session<'_, C, R, G>,
    reads: &R,
    followed: Option<(Target, Follower)>,
    revalidate: Duration,
    subscriber: Subscriber,
) {
    let serving = Serving {
        session,
        reads,
        subscriber: &subscriber,
    };
    let sent = async {
        match followed {
            Some((target, commits)) => serving.follow(&target, commits).await,
            None => std::future::pending().await,
        }
    };
    let ending = tokio::select! {
        biased;
        () = subscriber.tx.closed() => Ending::Gone,
        ending = serving.revoked(revalidate) => ending,
        ending = sent => ending,
    };
    if let Ending::Told(status) = ending {
        subscriber.end(status);
    }
}

/// The edition `asked` names is one some stream is forked into, or the
/// call is NOT_FOUND (C-0831), as a read in it answers.
async fn known_edition<R: Follows>(reads: &R, asked: Cover) -> Result<(), ReadError> {
    let edition = asked.edition.as_deref().unwrap_or_default();
    if reads.edition_known(edition).await? {
        return Ok(());
    }
    Err(angzarr_ports::StoreError::unknown_edition(asked).into())
}

/// The served half of a subscription, on a task of its own handed to the
/// spawner `edge` was given, the host's; it follows by `edge`'s policy, on
/// the time `edge` was given, the host's.
fn spawn_serve<C, R, G>(
    edge: &Edge<C, R, G>,
    arrival: angzarr_coordinator::Arrival,
    principal: angzarr_coordinator::Principal<G::Identity>,
    followed: Option<(Target, Follower)>,
    subscriber: Subscriber,
) where
    C: Send + Sync + 'static,
    R: Follows + 'static,
    G: Gate + 'static,
    G::Identity: 'static,
{
    let coordinator = Arc::clone(&edge.coordinator);
    let revalidate = edge.follow.revalidate;
    edge.spawn.spawn(Box::pin(async move {
        let session = coordinator.open_as(arrival, principal);
        serve(
            session,
            coordinator.reads(),
            followed,
            revalidate,
            subscriber,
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
    type SubscribeStream = Books;

    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Books>, Status> {
        let presented = Presented::of(&request)?;
        let session = self.session(&presented).await?;
        let valid = session.ensure_valid().await;
        valid.map_err(|refused| status_of(&refused))?;
        let target = match request.into_inner().target {
            Some(subscribe_request::Target::Stream(from)) => {
                followed_cover(from.cover).map(Target::Stream)
            }
            Some(subscribe_request::Target::Aggregate(from)) => Target::aggregate(from),
            Some(subscribe_request::Target::Correlation(_)) => {
                return Err(unimplemented("subscribe_correlation"))
            }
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
        let followed = if may.map_err(|refused| status_of(&refused))? {
            let reads = self.coordinator.reads();
            if let Some(asked) = target.edition() {
                let known = known_edition(reads, asked).await;
                known.map_err(|failure| status_of(&failure))?;
            }
            Some((target, reads.follow()))
        } else {
            None
        };
        let (subscriber, rx) = Subscriber::channel(self.follow, Arc::clone(&self.time));
        spawn_serve(
            self,
            presented.arrival,
            session.into_principal(),
            followed,
            subscriber,
        );
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        )))
    }
}

#[cfg(test)]
#[path = "subscribe.test.rs"]
mod tests;
