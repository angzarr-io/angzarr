//! `EventStreamService`: `Subscribe` to one stream (`StreamFrom`) or to
//! every stream of one aggregate (`AggregateFrom`, decision 14.128) through the
//! gate as a subscribe read: catch-up through the GetEvents read path from
//! each stream's resume point, a window at a time into the subscriber's
//! buffer, then live, woken by the store's commit push
//! and, as the fallback for commits the push cannot see, its change token
//! polled. An aggregate subscription lists the aggregate's streams on its
//! timelines (every edition, or one; decision 14.142) at every read, so a
//! stream that starts after it opened, or is forked after into an edition it
//! reads, is read from its start. `CorrelationFrom` is UNIMPLEMENTED. The crate's header
//! has the behaviour.

use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::Pin;
use std::slice::from_ref;
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::{Gate, ReadOp, Session, Unauthenticated};
use angzarr_ports::{
    BoxFuture, ChangeToken, CommitNotify, CommitWait, Follower as Commits, MaybeSend, MaybeSync,
    Time, Watch,
};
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
use crate::edge::{unimplemented, Presented};
use crate::{status_of, Edge, Queries, ServedReads};

/// A read half that can be followed: the reads, the store's commit push
/// (when it has one) and its change token.
pub trait Follows: Queries {
    /// A wait armed now, resolved by the store's next commit in this
    /// process; `None` for a store that does not push (its followers poll
    /// the change token alone).
    fn next_commit(&self) -> Option<CommitWait>;

    /// The streams the store's commits write, from this call on.
    fn follow(&self) -> Commits;

    /// The store's change token: what a follower polls to see a commit the
    /// push cannot (another process's).
    fn change_token(&self) -> BoxFuture<'_, Result<ChangeToken, ReadError>>;
}

impl<S> Follows for ServedReads<S>
where
    S: ReadPorts + Watch + CommitNotify + MaybeSend + MaybeSync,
{
    fn next_commit(&self) -> Option<CommitWait> {
        Some(self.reads().store().next_commit())
    }

    fn follow(&self) -> Commits {
        self.reads().store().follow()
    }

    fn change_token(&self) -> BoxFuture<'_, Result<ChangeToken, ReadError>> {
        Box::pin(async move { Ok(Watch::change_token(self.reads().store()).await?) })
    }
}

/// How a subscription follows its stream once caught up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Follow {
    /// How often the store's change token is polled: the latency of a
    /// commit the push cannot see.
    pub poll: Duration,
    /// How many wakes (a push or a poll) between two of the gate's
    /// `still_valid` checks.
    pub revalidate_every: NonZeroU32,
    /// How long a subscription goes at most without asking the gate whether
    /// its caller is still good, whatever is committed meanwhile.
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
    /// A poll every half second, the gate asked every fourth wake (at
    /// least every two seconds), sixteen books held.
    pub const DEFAULT: Follow = Follow {
        poll: Duration::from_millis(500),
        revalidate_every: NonZeroU32::new(4).expect("non-zero"),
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
}

impl Position {
    /// A position on `cover`'s stream at `next`, its fork not yet looked for.
    pub(crate) fn at(cover: Cover, next: u64) -> Position {
        Position {
            cover,
            next,
            forked: false,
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
fn reached(from: u64, head: u64) -> bool {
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

/// A subscription's streams: its target, and one position per stream it
/// has read or was given a cursor for, in the order first met.
#[derive(Debug, PartialEq)]
pub(crate) struct Watched {
    pub(crate) target: Target,
    pub(crate) positions: Vec<Position>,
}

impl Watched {
    /// A `StreamFrom`: its one stream, from its resume point.
    pub(crate) fn stream(from: StreamFrom) -> Result<Watched, Refused> {
        let cover = followed_cover(from.cover)?;
        Ok(Watched {
            target: Target::Stream,
            positions: vec![Position::at(cover, plain(from.from_sequence))],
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
        let mut positions: Vec<Position> = Vec::with_capacity(from.seen.len());
        for StreamCursor {
            cover,
            next_sequence,
        } in from.seen
        {
            let cover = followed_cover(cover)?;
            if cover.aggregate != from.aggregate || !timeline.holds(&cover) {
                return Err(Refused::Cursor(BadCursor::Foreign));
            }
            if positions.iter().any(|position| position.cover == cover) {
                return Err(Refused::Cursor(BadCursor::Repeated));
            }
            positions.push(Position::at(cover, plain(next_sequence)));
        }
        Ok(Watched {
            target: Target::Aggregate {
                aggregate: from.aggregate,
                timeline,
            },
            positions,
        })
    }

    /// `listed`, an aggregate's streams of every timeline, taken in: each one
    /// on the subscription's timelines that it has no position for, and
    /// that `may` admits, from its start. A stream subscription lists
    /// nothing.
    pub(crate) fn admit(&mut self, listed: Vec<Cover>, may: &dyn Fn(&Cover) -> bool) {
        let Target::Aggregate { timeline, .. } = &self.target else {
            return;
        };
        for cover in listed {
            let tracked = self.positions.iter().any(|known| known.cover == cover);
            if timeline.holds(&cover) && !tracked && may(&cover) {
                self.positions.push(Position::at(cover, 0));
            }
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

/// What woke a waiting subscription.
#[derive(Debug, PartialEq)]
enum Woke {
    /// The store pushed a commit.
    Pushed,
    /// The poll came round.
    Polled,
    /// The subscriber is gone.
    Gone,
}

/// The first of: the subscriber leaving, the push, the poll (on `time`,
/// the host's).
async fn woken(
    push: Option<&mut CommitWait>,
    tx: &Sender,
    poll: Duration,
    time: &dyn Time,
) -> Woke {
    let pushed = async {
        match push {
            Some(wait) => wait.await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        () = tx.closed() => Woke::Gone,
        () = pushed => Woke::Pushed,
        () = time.sleep(poll) => Woke::Polled,
    }
}

/// A subscription that is followed: its streams, and what it read last
/// (the push armed and the change token taken before that read).
struct Follower {
    watched: Watched,
    push: Option<CommitWait>,
    token: ChangeToken,
}

impl Follower {
    /// Arm the push and take the token, then (for an aggregate) list its
    /// streams: a commit after the arming is either in the read that
    /// follows ([`Follower::deliver`]) or resolves the push (and changes
    /// the token), so none is missed, a new stream's first commit included.
    async fn arm<R: Follows>(
        reads: &R,
        mut watched: Watched,
        may: &(dyn Fn(&Cover) -> bool + Sync),
    ) -> Result<Follower, ReadError> {
        let push = reads.next_commit();
        let token = reads.change_token().await?;
        if let Target::Aggregate { aggregate, .. } = &watched.target {
            let listed = reads.streams(Some(aggregate)).await?;
            watched.admit(listed.into_iter().map(|(cover, _)| cover).collect(), may);
        }
        Ok(Follower {
            watched,
            push,
            token,
        })
    }

    /// Every stream read from its watermark to its head and sent to
    /// `subscriber` ([`deliver_stream`]), one stream after another: how the
    /// sends went, or why a read failed.
    async fn deliver<R: Follows>(
        &mut self,
        reads: &R,
        subscriber: &Subscriber,
    ) -> Result<Sent, ReadError> {
        for at in 0..self.watched.positions.len() {
            let own_only = self.watched.own_only(&self.watched.positions[at].cover);
            let position = &mut self.watched.positions[at];
            let sent = deliver_stream(reads, position, own_only, subscriber).await?;
            if sent != Sent::Taken {
                return Ok(sent);
            }
        }
        Ok(Sent::Taken)
    }
}

/// `position`'s stream from its watermark to its head, a [`WINDOW`] read
/// and sent to `subscriber` at a time, the next read made only once the
/// last is in its buffer: a subscriber that takes nothing holds the
/// subscription at one read. An edition stream sent its own pages only
/// (`own_only`) is read from its own fork, found at its first read.
async fn deliver_stream<R: Queries>(
    reads: &R,
    position: &mut Position,
    own_only: bool,
    subscriber: &Subscriber,
) -> Result<Sent, ReadError> {
    if own_only && !position.forked {
        if let Some(fork) = own_fork(reads, position).await? {
            position.next = fork;
        }
        position.forked = true;
    }
    let mut from = position.next;
    loop {
        let books = reads.events(&position.window(from)).await?;
        let head = head(&books);
        let fresh = books.into_iter().filter_map(|book| position.fresh(book));
        let sent = subscriber.send(fresh.collect()).await;
        if sent != Sent::Taken || reached(from, head) {
            return Ok(sent);
        }
        from = from.saturating_add(WINDOW);
    }
}

/// What a subscription serves: its follower, or nothing for one beyond
/// the arrival's reach (an absent stream that never grows).
type Followed = Option<Follower>;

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

/// How a subscription ends: its subscriber left, or it is told why.
enum Ending {
    Gone,
    Told(Status),
}

/// Wait until there is something new to read, or the subscription ends
/// (the subscriber left, was revoked, or a read failed). Every
/// `follow.revalidate_every`th wake asks the gate again.
async fn wait_for_news<C, R: Follows, G: Gate>(
    session: &Session<'_, C, R, G>,
    reads: &R,
    followed: &mut Followed,
    wakes: &mut u32,
    follow: Follow,
    (tx, time): (&Sender, &dyn Time),
) -> Result<(), Ending> {
    loop {
        let push = followed.as_mut().and_then(|f| f.push.as_mut());
        let woke = woken(push, tx, follow.poll, time).await;
        if woke == Woke::Gone {
            return Err(Ending::Gone);
        }
        *wakes = wakes.wrapping_add(1);
        if wakes.is_multiple_of(follow.revalidate_every.get()) && !session.still_valid().await {
            return Err(Ending::Told(status_of(&Unauthenticated.coded())));
        }
        let Some(follower) = followed.as_ref() else {
            continue;
        };
        let token = reads.change_token().await;
        let token = token.map_err(|failure| Ending::Told(status_of(&failure)))?;
        if woke == Woke::Pushed || token != follower.token {
            return Ok(());
        }
    }
}

/// The served half: the catch-up, then wait, read again and send, until
/// the subscription ends: the subscriber leaves, is too slow, is revoked,
/// or a read fails (each but the first told as the stream's last item; the
/// subscriber resumes from its cursors).
async fn serve<C: Sync, R: Follows, G: Gate>(
    session: Session<'_, C, R, G>,
    reads: &R,
    followed: Followed,
    follow: Follow,
    subscriber: Subscriber,
) {
    match follow_live(&session, reads, followed, follow, &subscriber).await {
        Ending::Gone => {}
        Ending::Told(status) => subscriber.end(status),
    }
}

/// [`serve`]'s loop, to the subscription's ending: each turn delivers what
/// the follower's streams hold past their watermarks, then waits for news
/// and arms the follower again.
async fn follow_live<C: Sync, R: Follows, G: Gate>(
    session: &Session<'_, C, R, G>,
    reads: &R,
    mut followed: Followed,
    follow: Follow,
    subscriber: &Subscriber,
) -> Ending {
    let mut wakes = 0;
    loop {
        if let Some(follower) = followed.as_mut() {
            match follower.deliver(reads, subscriber).await {
                Ok(Sent::Taken) => {}
                Ok(Sent::Gone) => return Ending::Gone,
                Ok(Sent::TooSlow) => return Ending::Told(status_of(&TooSlow)),
                Err(failure) => return Ending::Told(status_of(&failure)),
            }
        }
        let waited = wait_for_news(
            session,
            reads,
            &mut followed,
            &mut wakes,
            follow,
            (&subscriber.tx, subscriber.time.as_ref()),
        )
        .await;
        if let Err(ending) = waited {
            return ending;
        }
        let Some(follower) = followed.take() else {
            return Ending::Gone;
        };
        let may = |cover: &Cover| session.may_see(ReadOp::Subscribe, cover);
        match Follower::arm(reads, follower.watched, &may).await {
            Ok(next) => followed = Some(next),
            Err(failure) => return Ending::Told(status_of(&failure)),
        }
    }
}

/// The streams `watched` names, each asked of the gate: one the caller
/// may not subscribe to refuses the call PERMISSION_DENIED; one beyond the
/// arrival's reach is dropped, an absent stream that never grows.
fn admit_named<C, R: angzarr_coordinator::Served, G: Gate>(
    session: &Session<'_, C, R, G>,
    watched: &mut Watched,
) -> Result<(), Status> {
    let mut kept = Vec::with_capacity(watched.positions.len());
    for position in std::mem::take(&mut watched.positions) {
        let may = session.may_read(ReadOp::Subscribe, from_ref(&position.cover));
        if may.map_err(|refused| status_of(&refused))? {
            kept.push(position);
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
        Target::Stream => watched
            .positions
            .first()
            .map(|position| position.cover.clone()),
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
/// spawner `edge` was given, the host's; it follows by `edge`'s policy,
/// its poll and patience on the time `edge` was given, the host's.
fn spawn_serve<C, R, G>(
    edge: &Edge<C, R, G>,
    arrival: angzarr_coordinator::Arrival,
    principal: angzarr_coordinator::Principal<G::Identity>,
    followed: Followed,
    subscriber: Subscriber,
) where
    C: Send + Sync + 'static,
    R: Follows + 'static,
    G: Gate + 'static,
    G::Identity: 'static,
{
    let coordinator = Arc::clone(&edge.coordinator);
    let follow = edge.follow;
    edge.spawn.spawn(Box::pin(async move {
        let session = coordinator.open_as(arrival, principal);
        serve(session, coordinator.reads(), followed, follow, subscriber).await;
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
        // it is not are no refusal (nothing is audited). The follower is
        // armed here, so what refuses it (an unknown edition, a store that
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
                let may = |cover: &Cover| session.may_see(ReadOp::Subscribe, cover);
                let armed = Follower::arm(reads, watched, &may).await;
                Some(armed.map_err(|failure| status_of(&failure))?)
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
mod tests;
