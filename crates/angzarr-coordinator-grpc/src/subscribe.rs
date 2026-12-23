//! `EventStreamService`: `Subscribe` to one stream (`StreamFrom`) or to
//! every stream of one aggregate (`AggregateFrom`, decision 14.128) through the
//! gate as a subscribe read. A subscription holds the streams it owes its
//! subscriber something of ([`Owed`]): at the start those with an event past
//! their resume points, then those the store's commits write, as the store
//! tells it (`angzarr_ports::CommitNotify::follow`). It takes them one by one,
//! and reads each through the GetEvents read path from where the subscriber
//! is, a window at a time into the subscriber's buffer. The aggregate is
//! listed once, after the store has begun to tell, so a stream that starts
//! after the subscription opened, or is forked after into an edition it
//! reads, is told of and is read from its start. `CorrelationFrom` is
//! UNIMPLEMENTED. The crate's header has the behaviour.

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::slice::from_ref;
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::{Gate, ReadOp, Session, Unauthenticated};
use angzarr_ports::{CommitNotify, Follower, MaybeSend, MaybeSync, Time, Touched};
use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::{Cover, EventBook, Sequence};
use angzarr_proto_transport_distributed::v1::event_stream_service_server::EventStreamService;
use angzarr_proto_transport_distributed::v1::{
    subscribe_request, AggregateFrom, DistributedReason, StreamCursor, StreamFrom, SubscribeRequest,
};
use angzarr_reads::{Invalid, Query, ReadError, ReadPorts, Select};
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};

use angzarr_coordinator_base::{CodedError, Refusal};

use crate::cursor::BadCursor;
use crate::desk::Desk;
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
    /// committed and though its subscriber takes nothing. A commit told of
    /// is a question of its own.
    pub revalidate: Duration,
    /// How many books the server holds for one subscriber; when they are
    /// all unsent, the subscription reads no further until one is taken.
    pub buffer: NonZeroUsize,
    /// How long a full buffer may stay full: a subscriber that takes no
    /// book for this long is dropped RESOURCE_EXHAUSTED
    /// `DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW`, and resubscribes from its
    /// cursors.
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
/// yet handed on, whatever its streams hold (queries-and-subscriptions.md
/// §5: a bounded number of books unsent for each subscriber).
pub(crate) const WINDOW: u64 = angzarr_reads::Limits::DEFAULT.max_pages as u64;

/// The head of a stream nobody has told: it is read to where it ends.
const UNKNOWN: u64 = u64::MAX;

/// One subscription's position: the stream, and the next sequence it owes
/// the subscriber (the watermark: what is below it was delivered).
#[derive(Debug, PartialEq)]
pub(crate) struct Position {
    pub(crate) cover: Cover,
    pub(crate) next: u64,
    /// Whether its own fork has been looked for: an edition stream under a
    /// subscription to every edition is sent its own pages only, from its
    /// fork on, which its first read finds ([`own_fork`]).
    pub(crate) forked: bool,
    /// Whether the store has told of an event of its own: until then an
    /// edition's stream may be one not forked into it, which reads as main's.
    pub(crate) own: bool,
}

impl Position {
    /// A position on `cover`'s stream at `next`, its fork not yet looked for.
    pub(crate) fn at(cover: Cover, next: u64) -> Position {
        Position {
            cover,
            next,
            forked: false,
            own: false,
        }
    }

    /// The read of one [`WINDOW`] from `from`: the pages with sequences
    /// from `from`, inclusive, to a window past it (to the stream's end,
    /// when that is less than a window away from the last sequence).
    pub(crate) fn window(&self, from: u64) -> Query {
        Query {
            cover: self.cover.clone(),
            select: Select::Range {
                from,
                to: from.checked_add(WINDOW),
            },
            correlation: None,
        }
    }

    /// `book` as the subscriber is owed it: its pages below the watermark
    /// dropped (delivered already), none when nothing is left; the
    /// watermark moved past its last page.
    /// Positions are plain sequences: a split's parts travel in one book
    /// (upcasting.md §7), so the watermark passes a split whole.
    pub(crate) fn fresh(&mut self, mut book: EventBook) -> Option<EventBook> {
        let next = self.next;
        book.pages.retain(|page| page.plain_sequence() >= next);
        let last = book.pages.last()?.plain_sequence();
        self.next = last.saturating_add(1);
        Some(book)
    }
}

/// The stream's head as one read of it answers it: its next sequence, 0
/// for an absent stream.
pub(crate) fn head(books: &[EventBook]) -> u64 {
    books
        .last()
        .and_then(|book| book.next_sequence)
        .map_or(0, |at| at.sequence)
}

/// Whether the read of the window from `from` reached the head it found.
pub(crate) fn reached(from: u64, head: u64) -> bool {
    from.checked_add(WINDOW).is_none_or(|end| end >= head)
}

/// A resume point as the watermark it sets: the stored event's plain
/// sequence (unset is the stream's start).
fn plain(at: Option<Sequence>) -> u64 {
    at.map_or(0, |at| at.sequence)
}

/// Why a subscription request is refused before anything is read.
#[derive(Debug)]
pub(crate) enum Refused {
    Read(ReadError),
    Cursor(BadCursor),
}

impl From<Invalid> for Refused {
    fn from(invalid: Invalid) -> Refused {
        Refused::Read(invalid.into())
    }
}

impl Refusal for Refused {
    fn coded(&self) -> CodedError {
        match self {
            Refused::Read(failure) => failure.coded(),
            Refused::Cursor(bad) => bad.coded(),
        }
    }
}

/// What a subscription reads: one stream, or every stream of one aggregate
/// on its timelines.
#[derive(Debug, PartialEq)]
pub(crate) enum Target {
    Stream,
    Aggregate {
        aggregate: String,
        timeline: Timeline,
    },
}

/// The timelines an aggregate subscription reads (decision 14.142).
#[derive(Debug, PartialEq)]
pub(crate) enum Timeline {
    /// Every edition, main and each named one, an edition forked after the
    /// subscription opened included: each stream under its own cover, an
    /// edition stream its own pages only (its fork and after), since the
    /// pages below its fork are its ancestors', sent under theirs.
    Every,
    /// One edition's (`None`: main's): its streams, each as the edition
    /// reads it, its ancestors' history up to each fork point included.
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

/// The sequence of `position`'s stream's own fork, when it lies at or
/// above its watermark: the last fork page from the watermark to the head,
/// read a [`WINDOW`] at a time, nothing of it held (an ancestor's fork lies
/// below its descendant's, so only the last is the stream's own). A read
/// holding no fork starts past it, and is the edition's own.
pub(crate) async fn own_fork<R: Queries>(
    reads: &R,
    position: &Position,
) -> Result<Option<u64>, ReadError> {
    let mut from = position.next;
    let mut fork = None;
    loop {
        let books = reads.events(&position.window(from)).await?;
        let pages = books.iter().flat_map(|book| &book.pages);
        if let Some(found) = pages.rev().find(|page| angzarr_ports::is_fork(page)) {
            fork = Some(found.plain_sequence());
        }
        if reached(from, head(&books)) {
            return Ok(fork);
        }
        from = from.saturating_add(WINDOW);
    }
}

/// A subscription's streams: its target, and where its subscriber is on each
/// stream it has read or was given a cursor for.
#[derive(Debug, PartialEq)]
pub(crate) struct Watched {
    pub(crate) target: Target,
    pub(crate) positions: HashMap<Cover, Position>,
}

impl Watched {
    /// A `StreamFrom`: its one stream, from its resume point.
    pub(crate) fn stream(from: StreamFrom) -> Result<Watched, Refused> {
        let cover = followed_cover(from.cover)?;
        Ok(Watched {
            target: Target::Stream,
            positions: HashMap::from([(
                cover.clone(),
                Position::at(cover, plain(from.from_sequence)),
            )]),
        })
    }

    /// An `AggregateFrom`: its aggregate (required) on its timelines: every
    /// edition with no `OneEdition`, else that one's (a name unset is
    /// main, a set name non-empty); each listed stream from its cursor; a
    /// cursor of another aggregate or timeline, or two for one stream, is
    /// malformed.
    pub(crate) fn aggregate(from: AggregateFrom) -> Result<Watched, Refused> {
        if from.aggregate.is_empty() {
            return Err(Invalid::NoAggregate.into());
        }
        let timeline = match from.edition {
            None => Timeline::Every,
            Some(one) => Timeline::One(one.name),
        };
        if timeline == Timeline::One(Some(String::new())) {
            return Err(Invalid::EmptyEdition.into());
        }
        let mut positions = HashMap::with_capacity(from.seen.len());
        for StreamCursor {
            cover,
            next_sequence,
        } in from.seen
        {
            let cover = followed_cover(cover)?;
            if cover.aggregate != from.aggregate || !timeline.holds(&cover) {
                return Err(Refused::Cursor(BadCursor::Foreign));
            }
            let position = Position::at(cover.clone(), plain(next_sequence));
            if positions.insert(cover, position).is_some() {
                return Err(Refused::Cursor(BadCursor::Repeated));
            }
        }
        Ok(Watched {
            target: Target::Aggregate {
                aggregate: from.aggregate,
                timeline,
            },
            positions,
        })
    }

    /// The streams a commit to `touched` may have written for this
    /// subscription, each with the head to read it to: the stream itself,
    /// when it is on the subscription's timelines. A stream not forked into
    /// its edition reads as main's, so one the subscriber is on is written
    /// besides by a commit to its root in another edition, which does not
    /// tell its head.
    fn written(&self, touched: Touched) -> Option<Touched> {
        let Touched { stream, head } = touched;
        let edition = match &self.target {
            Target::Stream => {
                let mut named = self.positions.keys();
                let named = named.next()?;
                if (&named.aggregate, &named.root) != (&stream.aggregate, &stream.root) {
                    return None;
                }
                &named.edition
            }
            Target::Aggregate { aggregate, .. } if *aggregate != stream.aggregate => return None,
            Target::Aggregate {
                timeline: Timeline::Every,
                ..
            } => return Some(Touched { stream, head }),
            Target::Aggregate {
                timeline: Timeline::One(edition),
                ..
            } => edition,
        };
        if stream.edition == *edition {
            return Some(Touched { stream, head });
        }
        let stream = Cover {
            edition: edition.clone(),
            ..stream
        };
        let unforked = edition.is_some() && self.positions.get(&stream).is_some_and(|p| !p.own);
        unforked.then_some(Touched {
            stream,
            head: UNKNOWN,
        })
    }

    /// Whether `stream`, which has no event of its own, is one the
    /// subscription reads all the same: one edition's stream not forked into
    /// it, which reads as main's.
    fn unforked_is_read(&self, stream: &Cover) -> bool {
        stream.edition.is_some() && !self.own_only(stream)
    }

    /// Whether the subscriber is short of `head` on `stream`.
    fn short_of(&self, stream: &Cover, head: u64) -> bool {
        self.positions.get(stream).map_or(0, |at| at.next) < head
    }

    /// `stream` has events of its own at last: a commit to its root in
    /// another edition writes nothing of it.
    fn has_its_own(&mut self, stream: &Cover) {
        if let Some(position) = self.positions.get_mut(stream) {
            position.own = true;
        }
    }

    /// Whether `cover`'s stream is sent its own pages only, from its own
    /// fork on ([`own_fork`]): an edition stream under a subscription to
    /// every edition.
    pub(crate) fn own_only(&self, cover: &Cover) -> bool {
        let every = matches!(
            self.target,
            Target::Aggregate {
                timeline: Timeline::Every,
                ..
            }
        );
        every && cover.edition.is_some()
    }
}

/// A stream its subscriber is owed something of.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Due {
    /// The highest head told of.
    head: u64,
    /// Whether a commit told of it, and not only the opening of the
    /// subscription, at which the caller was just judged.
    live: bool,
}

/// The streams a subscription owes its subscriber something of, in the order
/// first told of: one entry for each, however many commits it is behind.
#[derive(Debug, Default, PartialEq)]
struct Owed {
    order: VecDeque<Cover>,
    due: HashMap<Cover, Due>,
}

impl Owed {
    /// `stream` is written to `head`.
    fn add(&mut self, stream: Cover, head: u64, live: bool) {
        if let Some(due) = self.due.get_mut(&stream) {
            due.head = due.head.max(head);
            due.live |= live;
            return;
        }
        self.order.push_back(stream.clone());
        self.due.insert(stream, Due { head, live });
    }

    /// The first, no longer owed.
    fn take(&mut self) -> Option<(Cover, Due)> {
        let stream = self.order.pop_front()?;
        let due = self.due.remove(&stream)?;
        Some((stream, due))
    }
}

/// A subscription that is followed: its streams, what it owes of them, and
/// the store's word of each commit.
struct Followed {
    watched: Watched,
    owed: Owed,
    commits: Follower,
    desk: Arc<Desk>,
}

impl Followed {
    /// `watched`, owed what is past its positions. The store is followed
    /// before the aggregate is listed: a commit after that is told of, and
    /// one before it is in the list, a new stream's first included.
    async fn open<R: Follows>(
        reads: &R,
        watched: Watched,
        desk: Arc<Desk>,
    ) -> Result<Followed, ReadError> {
        let commits = reads.follow();
        let mut followed = Followed {
            watched,
            owed: Owed::default(),
            commits,
            desk,
        };
        if let Target::Aggregate { aggregate, .. } = &followed.watched.target {
            let listed = reads.streams(Some(aggregate)).await?;
            followed.listed(listed);
        }
        // Not listed: the one stream named, or one of its edition that reads
        // as main's.
        for (stream, position) in &followed.watched.positions {
            let named = followed.watched.target == Target::Stream;
            if named || (!position.own && followed.watched.unforked_is_read(stream)) {
                followed.owed.add(stream.clone(), UNKNOWN, false);
            }
        }
        Ok(followed)
    }

    /// The aggregate's streams, each with its head: owed, those on the
    /// subscription's timelines with an event past the subscriber's position,
    /// or past none.
    fn listed(&mut self, listed: Vec<(Cover, u64)>) {
        for (stream, head) in listed {
            let on = matches!(&self.watched.target, Target::Aggregate { timeline, .. }
                if timeline.holds(&stream));
            self.watched.has_its_own(&stream);
            if on && self.watched.short_of(&stream, head) {
                self.owed.add(stream, head, false);
            }
        }
    }

    /// The streams of `told` the subscriber is short of, owed: whether there
    /// is any.
    fn told(&mut self, told: Vec<Touched>) -> bool {
        let mut any = false;
        for touched in told {
            self.watched.has_its_own(&touched.stream);
            let Some(Touched { stream, head }) = self.watched.written(touched) else {
                continue;
            };
            if self.watched.short_of(&stream, head) {
                self.owed.add(stream, head, true);
                any = true;
            }
        }
        any
    }

    /// The next stream owed something, waited for when there is none. What
    /// the store has told meanwhile is taken in first, so a commit is known
    /// for one before anything of it is read.
    async fn next(&mut self) -> (Cover, Due) {
        loop {
            let told = tokio::select! {
                biased;
                told = self.commits.next() => told,
                () = std::future::ready(()), if !self.owed.order.is_empty() => Vec::new(),
            };
            self.told(told);
            if let Some(owed) = self.owed.take() {
                return owed;
            }
        }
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
/// key, so it resubscribes from its cursors, losing nothing. The system
/// over one subscriber: a slow one is shed, never waited for.
#[derive(Debug)]
pub(crate) struct TooSlow;

impl Refusal for TooSlow {
    fn coded(&self) -> CodedError {
        let reason = DistributedReason::SubscriberTooSlow;
        CodedError::surfaced(reason.as_str_name(), reason.surface(), [])
    }
}

/// How a send to the subscriber went.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Sent {
    /// Every book is in its buffer.
    Taken,
    /// The subscriber left.
    Gone,
    /// Its buffer stayed full for the follow's patience.
    TooSlow,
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

    /// Send `books`, in order, each waiting at most the patience (on the
    /// host's time) for room.
    pub(crate) async fn send(&self, books: Vec<EventBook>) -> Sent {
        for book in books {
            let sent = tokio::select! {
                biased;
                sent = self.tx.send(Ok(book)) => sent,
                () = self.time.sleep(self.patience) => return Sent::TooSlow,
            };
            if sent.is_err() {
                return Sent::Gone;
            }
        }
        Sent::Taken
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
    /// Everything `followed` owes, sent as it comes, until the subscription
    /// ends: a subscriber gone or too slow, a caller revoked or refused its
    /// stream, a read that failed.
    async fn follow(&self, mut followed: Followed) -> Ending {
        loop {
            let (stream, due) = followed.next().await;
            if let Err(ending) = self.deliver(&mut followed, stream, due).await {
                return ending;
            }
        }
    }

    /// `stream` sent from the subscriber's position to its head, a [`WINDOW`]
    /// read and sent at a time, the next read made only once the last is in
    /// the subscriber's buffer: one that takes nothing holds the subscription
    /// at one read. An edition stream sent its own pages only
    /// ([`Watched::own_only`]) is read from its own fork, found first.
    ///
    /// What is live was committed at any moment up to its read, so the
    /// caller is judged after the read and before it is sent.
    async fn deliver(
        &self,
        followed: &mut Followed,
        stream: Cover,
        due: Due,
    ) -> Result<(), Ending> {
        if !self.may_have(&followed.watched.target, &stream, due)? {
            return Ok(());
        }
        let own_only = followed.watched.own_only(&stream);
        let positions = &mut followed.watched.positions;
        let position = (positions.entry(stream)).or_insert_with_key(|stream| Position {
            own: true,
            ..Position::at(stream.clone(), 0)
        });
        if own_only && !position.forked {
            let fork = own_fork(self.reads, position).await;
            if let Some(fork) = fork.map_err(|failure| Ending::told(&failure))? {
                position.next = fork;
            }
            position.forked = true;
        }
        let mut from = position.next;
        loop {
            let read = self.read(&followed.desk, position, from, due).await;
            let books = read.map_err(|failure| Ending::told(&failure))?;
            if due.live {
                self.still_valid().await?;
            }
            let head = head(&books);
            let fresh = books.into_iter().filter_map(|book| position.fresh(book));
            self.send(fresh.collect()).await?;
            if reached(from, head) {
                return Ok(());
            }
            from = from.saturating_add(WINDOW);
        }
    }

    /// One window of `position`'s stream from `from`: another subscription's
    /// read, for a commit both are told of.
    async fn read(
        &self,
        desk: &Desk,
        position: &Position,
        from: u64,
        due: Due,
    ) -> Result<Vec<EventBook>, ReadError> {
        if due.live && from == position.next && Desk::serves(from, due.head) {
            return desk.read(self.reads, position, due.head).await;
        }
        self.reads.events(&position.window(from)).await
    }

    /// Whether the caller may be sent `stream` now. An aggregate's streams
    /// are a filter, asked at each of them each time; the one stream a caller
    /// named, asked at the call, is refused it once it may not have it.
    fn may_have(&self, target: &Target, stream: &Cover, due: Due) -> Result<bool, Ending> {
        match target {
            Target::Aggregate { .. } => Ok(self.session.may_see(ReadOp::Subscribe, stream)),
            Target::Stream if due.live => {
                let may = self.session.may_read(ReadOp::Subscribe, from_ref(stream));
                may.map_err(|refused| Ending::told(&refused))
            }
            Target::Stream => Ok(true),
        }
    }

    async fn send(&self, books: Vec<EventBook>) -> Result<(), Ending> {
        match self.subscriber.send(books).await {
            Sent::Taken => Ok(()),
            Sent::Gone => Err(Ending::Gone),
            Sent::TooSlow => Err(Ending::told(&TooSlow)),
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
/// item, and the subscriber resumes from its cursors. A subscription beyond
/// the arrival's reach (`followed` is none) is an absent stream that never
/// grows.
async fn serve<C: Sync, R: Follows, G: Gate>(
    session: Session<'_, C, R, G>,
    reads: &R,
    followed: Option<Followed>,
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
            Some(followed) => serving.follow(followed).await,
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

/// The streams `watched` names, each asked of the gate: one the caller
/// may not subscribe to refuses the call PERMISSION_DENIED; one beyond the
/// arrival's reach is dropped, an absent stream that never grows.
fn admit_named<C, R: angzarr_coordinator::Served, G: Gate>(
    session: &Session<'_, C, R, G>,
    watched: &mut Watched,
) -> Result<(), Status> {
    let mut kept = HashMap::with_capacity(watched.positions.len());
    for (stream, position) in std::mem::take(&mut watched.positions) {
        let may = session.may_read(ReadOp::Subscribe, from_ref(&stream));
        if may.map_err(|refused| status_of(&refused))? {
            kept.insert(stream, position);
        }
    }
    watched.positions = kept;
    Ok(())
}

/// The edition `asked` names is one some stream is forked into, or the
/// call is NOT_FOUND (C-0831), as a read in it answers: an aggregate
/// subscription's `edition`, or a stream subscription's cover's (asked at
/// the call, since its catch-up is read after the call is answered).
async fn known_edition<R: Follows>(reads: &R, asked: Cover) -> Result<(), Status> {
    let Some(edition) = asked.edition.as_deref() else {
        return Ok(());
    };
    let known = reads
        .edition_known(edition)
        .await
        .map_err(|failure| status_of(&failure))?;
    if known {
        return Ok(());
    }
    Err(status_of(&ReadError::from(
        angzarr_ports::StoreError::unknown_edition(asked),
    )))
}

/// The cover whose edition the call asks after ([`known_edition`]): a
/// stream subscription's stream (when it is within reach), or an
/// aggregate subscription's one edition, under its aggregate.
fn edition_asked(watched: &Watched) -> Option<Cover> {
    match &watched.target {
        Target::Stream => watched.positions.keys().next().cloned(),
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

/// The served half of a subscription, on a task of its own handed to the
/// spawner `edge` was given, the host's; it follows by `edge`'s policy, on
/// the time `edge` was given, the host's.
fn spawn_serve<C, R, G>(
    edge: &Edge<C, R, G>,
    arrival: angzarr_coordinator::Arrival,
    principal: angzarr_coordinator::Principal<G::Identity>,
    followed: Option<Followed>,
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
        let watched = match request.into_inner().target {
            Some(subscribe_request::Target::Stream(from)) => Watched::stream(from),
            Some(subscribe_request::Target::Aggregate(from)) => Watched::aggregate(from),
            Some(subscribe_request::Target::Correlation(_)) => {
                return Err(unimplemented("subscribe_correlation"))
            }
            None => Err(Invalid::NoTarget.into()),
        }
        .map_err(|refused| status_of(&refused))?;
        let reads = self.coordinator.reads();
        if matches!(watched.target, Target::Aggregate { .. }) {
            if let Some(asked) = edition_asked(&watched) {
                known_edition(reads, asked).await?;
            }
        }
        // The operation, then each stream the subscription names, is asked
        // of the gate: one the caller may not have is PERMISSION_DENIED at
        // the call; one beyond the arrival's reach is an absent stream that
        // never grows. The streams an aggregate subscription finds are then
        // a filter: it is sent only those the caller may follow, and those
        // it is not are no refusal (nothing is audited). The aggregate is
        // listed here, so what refuses it (an unknown edition, a store that
        // fails) is the call's status; its catch-up is read on the served
        // half, after the response's headers, a window at a time into the
        // subscriber's buffer.
        let may = session.may_read(ReadOp::Subscribe, &[]);
        let may = may.map_err(|refused| status_of(&refused))?;
        let followed = may.then_some(watched);
        let followed = match followed {
            Some(mut watched) => {
                admit_named(&session, &mut watched)?;
                if watched.target == Target::Stream {
                    if let Some(asked) = edition_asked(&watched) {
                        known_edition(reads, asked).await?;
                    }
                }
                let opened = Followed::open(reads, watched, self.desk.desk()).await;
                Some(opened.map_err(|failure| status_of(&failure))?)
            }
            None => None,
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
pub(crate) mod tests;
