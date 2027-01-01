//! The hub: the one place that decides what an event handler gets, in what
//! order, and what waits. A failed event holds its own stream and no other, a
//! [sequential convoy].
//!
//! [`start`] puts one handler on tasks of its own ([`component`]). What tells
//! the hub of a stream is one of three things, all into the handler's one
//! list, where a stream has one entry however often it was told of:
//!
//! - **who saved events there** ([`Hub::told`]), with those events: what the save
//!   answered waits for the handler;
//! - **a [`Feed`]** the host attached ([`Hub::attach`]): a broker, or another
//!   process's events, with the event if the message carried it;
//! - **the host itself** ([`Hub::call`]), with none.
//!
//! A start has the first of these before it: what the store kept for the handler since an
//! event was saved ([`Positions::open`]), 256 streams at a time ([`opening`]). It looks
//! at no other stream, so a handler that is new is handed none of the old ones.
//!
//! A stream is taken up when it is told of, from the handler's position on it, and is
//! owed to the highest head that anybody told of or a read found. A head says two things only: that the store
//! must have as much, and when who told of it is answered. The one exception is
//! an operator's backfill ([`Hub::backfill`]); behind a dead letter that he put back
//! the stream is owed again ([`Hub::put_back`]).
//!
//! A free instance takes the stream waiting longest, one that a caller waits
//! for before all others, and gives it one turn: the handler's position is
//! read, and the [`Handler`] is given the book that follows it. The hub keeps no position: it is asked for at each turn, and
//! whether the handler is paused with it, so one moved, reset or suspended by
//! anybody is found as it is.
//!
//! # Where the events come from
//!
//! A handler is given the event that its message brought. The store is read
//! only for those missing before it ([`Events`]): dropped where there was no
//! room, told of to nobody because the hub was not there, or let go. Asked for
//! every event by every handler it would be swamped as either grows. So the
//! hub holds the events that wait for a handler, up to a limit of bytes for all
//! its streams, and any of them may be dropped with nothing lost:
//!
//! - **order, and each once**: what is given begins at the position, and each
//!   event follows the one before it; what is behind the position is dropped;
//! - **none lost**: the stream is owed up to the highest head it was told of,
//!   or found to have, whatever became of the events, until its handler is
//!   there or it is let go;
//! - **none saved twice**: a step's write lands only over the position as it was
//!   read, so one that another copy or a person overtook changes nothing.
//!
//! The limit, 1 MiB for each handler, counts bytes as they are written. An event
//! made in this process, or decoded by one of its handlers, has its object in
//! memory besides, one for all the handlers, and it is not counted. It can be
//! many times its bytes: a nested message with nothing set is written as two
//! bytes, and is its whole struct in memory, 24 bytes for each string or list in
//! it. Events that are lists of empty messages with ten strings each reach the
//! limit with about 120 MiB of objects.
//!
//! A tombstone takes the events that wait before it. A stream deleted while a
//! turn of it begins, before the hub was told, may have such an event given once
//! more, as it may where the delete lands a moment after a read. No dead letter of it
//! is kept, nor its position where the hub is told before the step's write begins
//! ([`Book::mark`]), and the tombstone follows it.
//!
//! # What waits
//!
//! - **A try that failed for what can pass** ([`Handled::Away`], [`Handled::NeedAway`], and
//!   the hub's own reads): its stream is held, the others going on, and is tried again on
//!   the host's curve with no further call, or at once for a new event, unless it crashed
//!   ([`Handled::Crashed`]). Nothing is written.
//! - **An event its handler gave up** ([`Handled::Stopped`]) has its dead letter in
//!   the handler's own write. The stream is let go, with what waited behind the
//!   event, the position at the event, and the stream's next event, or an
//!   operator who puts it back ([`Hub::put_back`]), has it handed
//!   again, before anything after it. The next event is the first told of once
//!   the dead letter's write has begun ([`Book::mark`]).
//! - **A handler that is paused on a stream** ([`Handler::paused`]) is not
//!   handed it. The stream is let go as well.
//! - **An event that is missing** holds its stream like a store that cannot be
//!   read: what follows it is never handed in its place. It is damage to the store
//!   ([`StoreError::Damaged`]) where the store has a later one. Where only who told
//!   of it says that it is there, the store cannot answer for now
//!   ([`StoreError::Unavailable`]).
//!
//! # When a message is answered
//!
//! [`Answer::Done`] is given once the position past the event is saved, and never
//! sooner; one that comes again after that is done at once. While an instance has a
//! stream its messages wait. A turn that ends with nothing handled asks for all of
//! them again ([`Answer::Again`]). This copy tries by itself a stream that it holds, so the
//! broker is asked for those only after the next try, by the delay that would follow it: the
//! stream goes on soon with another copy if this one is gone. Any others are to come after
//! the longest delay of the curve.
//!
//! A stream that is held is tried once a delay, however many of its messages come: the hub
//! remembers, in memory alone, when the next try is due, and a message that comes sooner and
//! is nothing new is asked for again, and no turn is made for it. An event
//! that is new causes a try at once, unless the last one crashed ([`Handled::Crashed`]) or
//! another copy is at the stream ([`Handled::Elsewhere`]); a backfill, a put back and a
//! caller always do. New is one past
//! all that was told of by the last try, in a message that the broker brought to no copy
//! before ([`Notice::redelivered`]). So a message keeps a place in the [`Prefetch`] only for
//! as long as its stream has a turn or is due for one, and a stream that waits takes none
//! from another.
//!
//! Behind an event that was given up the hub remembers no try: each message has the handler
//! asked, and that says whether the event is given again. It is told of what is brought again
//! too, and leaves that alone.
//!
//! So a crash loses no event that somebody keeps for the handler: the store, which has it
//! with what it saved, or a broker. One that nobody kept, saved before the handler was
//! there, waits for its stream's next one, or for a person.
//!
//! # Several copies
//!
//! Hubs of one handler in several processes share its events, each fed by the same
//! consumer of a broker, over one position store ([competing consumers]). None
//! knows of another. What decides is that a step's write lands only over the
//! position as it was read ([`Book::mark`]): the copy that comes second drops its
//! work ([`Handled::Moved`]), reads the position and goes on from there, and its
//! message is done if the other handled the event. A copy that is brought a later
//! event finds those before it missing, and hands them first, though another copy
//! may be at one of them. So an event can be handed to two copies at once; what is
//! saved of it is saved once, and in order.
//!
//! A copy holds no more messages than its [`Prefetch`], and what is beyond it is there
//! for the others. Copies of two releases may read different aggregates, and the
//! consumer brings either copy what both read together: a message that a copy does not
//! read it asks for again, until one that does is brought it. What the consumer has is
//! what the copy that opened its feed last reads. **So an old copy that opens its feed
//! again in the middle of a rollout**, being restarted or its feed having failed, takes
//! the newer copies' aggregate away from the consumer until one of them opens its own
//! again. What is published for that aggregate meanwhile no copy is brought: each such
//! event waits for its stream's next one, or for a backfill.
//!
//! Each copy remembers for itself when the next try of a stream that is held is due, so what
//! keeps failing is tried once a delay by each copy that is brought a message of its stream.
//! What only another copy was brought causes none sooner: the broker says that it was brought
//! before. A copy that has yet to hold the stream tries once itself.
//!
//! What no broker brings, but a copy's own save told it, no other copy is told of. Where
//! several use the store each looks for that every ten seconds
//! ([`Handler::is_looked_after`]), so it is handled though that copy is gone for good.
//!
//! # A synchronous call
//!
//! A caller that waits for the handler's answer is a call of the component
//! ([`Step::call`]), and shares the stream's one entry with everything above:
//! it runs in the stream's turn, never beside a book, and is tried at once on a
//! held stream. It takes the next free instance, before every stream nobody
//! waits for, and hands its stream from the handler's position on: what waited
//! there is handled with it. It begins and ends the stream's turn here as a book does, so
//! the messages that come meanwhile wait for its end; and one that left the
//! stream as it was, being cancelled before its write, leaves the hold running.
//!
//! [`Step::call`]: crate::component::Step::call
//!
//! # Publishing
//!
//! What puts a store's events on a broker for the hubs of other programs is no handler, and
//! has a component of its own ([`Publisher`]): the order of a stream does not hold it up.
//!
//! # A stop
//!
//! [`Hub::stop`] ends the handler: the steps that run finish, and no other
//! begins. Nothing is written for what is left. The store still has what it kept, for
//! the next start, or for another copy that looks for it ([`Handler::is_looked_after`]). A broker's messages go back to it first
//! ([`Hub::leave`]), those that no step has begun: they are another copy's at once, if
//! there is one, and a host that gives the handler time to finish is not brought more.
//!
//! [competing consumers]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#competing-consumers
//! [`component`]: crate::component
//!
//! [sequential convoy]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#sequential-convoy

mod any_feed;
mod events;
mod feed;
mod key;
mod opening;
mod positions;
mod publisher;
mod reader;
mod roots;
mod second_look;
mod traces;

use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use angzarr_ports::trace::{taken, TraceContext};
use angzarr_ports::{
    Backoff, BoxFuture, EventRead, Mark, MaybeSend, MaybeSync, SignedDuration, Spawn, StoreError,
    Time, Timestamp, Touched,
};
use angzarr_proto::v1::{Cover, EventPage};
use angzarr_proto::CodedError;
use tracing::Span;

use crate::component::{self, Cancellation, Deadline, Limits, Running};
use crate::{RetryPolicy, StopHandle};

/// Why a store fails the hub that does not hold the event to be handed next.
const MISSING: &str = coded_diagnostic::code!("predecessor-missing");

pub use any_feed::{AnyFeed, AnyTicket, Feeds};
pub use events::Events;
pub use feed::{Answer, Brought, Feed, Notice, Prefetch, Unreadable};
pub use key::StreamKey;
pub use positions::{positions_of, Positions};
pub use publisher::{Publisher, Publishing};
pub use traces::Missed;

use feed::{attached, Taker};
use futures_channel::oneshot;
use opening::{OfHandler, Opener};
use reader::{locked, Mail, Reader, Through};
use roots::Roots;
use second_look::SecondLook;
use traces::Traces;

/// An event handler as the hub runs it. Its instances share it.
pub trait Handler: MaybeSend + MaybeSync + 'static {
    /// What its business code answers a book, for a caller that waits for it
    /// ([`Hub::call`]); `()` where nobody asks.
    type Answer: MaybeSend + 'static;

    /// Whether it reads `stream`, asked of every stream told of. It looks at
    /// nothing but the stream's name.
    fn wants(&self, stream: &Cover) -> bool;

    /// Whether one call may be handed more than one event (its declaration's
    /// `per_call`). If not, each book holds one.
    fn takes_books(&self) -> bool;

    /// Whether something keeps it from `stream` now: a suspension. Read where
    /// that is kept, at every turn. Nothing tells of its end: the stream is
    /// read again with its next event, at the next start, when somebody asks
    /// for it, or where it is looked for ([`Handler::is_looked_after`]).
    fn paused<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>>;

    /// The hub was told that `stream` is deleted, by its event at `at`, and the handler,
    /// paused on it at `position`, is not handed that. What it keeps of the events
    /// before is to go all the same, where no store does that for it: a pause may last.
    /// By default nothing.
    fn deleted<'a>(
        &'a self,
        stream: &'a StreamKey,
        (position, at): (u64, u64),
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        let _ = (stream, position, at);
        Box::pin(std::future::ready(Ok(())))
    }

    /// The handler's whole step for `book`: its business code, asked once, its outputs, and
    /// its one write, which holds
    /// [`Book::mark`], or the dead letter of the event it gave up. It never awaits a call that can come back to this
    /// handler ([`Step`](crate::component::Step)).
    fn handle(&self, book: Book) -> BoxFuture<'_, Handled<Self::Answer>>;

    /// Whether it takes up the trace that a message brings; if not, none is kept.
    fn traces(&self) -> bool {
        true
    }

    /// The event of `stream` at `sequence` was missed, and is read now: the steps
    /// begun for that, in `trace`, the one it is handled in if any is known. They
    /// come back with the event ([`Book::take_step`]). None, unless the handler traces.
    fn missed(&self, stream: &StreamKey, sequence: u64, trace: Option<&TraceContext>) -> Missed {
        let _ = (stream, sequence, trace);
        Missed::default()
    }

    /// Whether the handler went on past the event of `stream` at `sequence` though that
    /// failed, and is to be given it now that an operator puts it back
    /// ([`Hub::put_back`]). Asked where its position is past the event.
    fn left_behind<'a>(
        &'a self,
        stream: &'a StreamKey,
        sequence: u64,
    ) -> BoxFuture<'a, Result<bool, StoreError>> {
        let _ = (stream, sequence);
        Box::pin(std::future::ready(Ok(false)))
    }

    /// `stream` is held for `error`: what the handler needs is away
    /// ([`Handled::Away`]), a read of the hub's own failed, or an event is
    /// missing. `next` is the event it is held at, none where the handler's position is
    /// what could not be read; `failures` how many attempts failed in a row,
    /// this one among them. Told once an attempt, an operator's
    /// ([`Hub::backfill`]) among them, for the handler's host; nothing is done
    /// here. Told too of a stream that is looked after and cannot be read
    /// ([`Handler::waits_at`]), as many attempts as can be having failed.
    fn held(&self, stream: &StreamKey, next: Option<u64>, error: &CodedError, failures: u32) {
        let _ = (stream, next, error, failures);
    }

    /// A turn of `stream` found no event there to be handled: another copy may have
    /// handled the rest, or a delete took it. Nothing is done here.
    fn nothing_waits(&self, stream: &StreamKey) {
        let _ = stream;
    }

    /// A message of a broker's came for each of the events at `sequences` of `stream`
    /// that needed none: the event was handled before, by this copy, another one or a
    /// read of the store, or another message of it waited already. Nothing was done for
    /// it. Not told of a message that the hub had asked for again, nor of one whose event
    /// this copy was at when it came to be handled elsewhere ([`Handled::Moved`]). For the
    /// handler's host; nothing is done here.
    fn skipped(&self, stream: &StreamKey, sequences: &[u64]) {
        let _ = (stream, sequences);
    }

    /// Whether what waits for it is looked for every ten seconds, for as long as it runs:
    /// where another copy may have saved an event for it, and be gone before it handled that.
    fn is_looked_after(&self) -> bool {
        false
    }

    /// Of one that is looked after, the event of `stream` that waits for a turn; none,
    /// where only a person's act or a later event has the stream looked at again.
    fn waits_at<'a>(
        &'a self,
        stream: &'a StreamKey,
    ) -> BoxFuture<'a, Result<Option<u64>, StoreError>> {
        let _ = stream;
        Box::pin(std::future::ready(Ok(None)))
    }

    /// What waits for it since before the hub started cannot be read
    /// ([`Positions::open`]), for `error`, `failures` reads in a row having failed
    /// before this one. It is read again after a delay. For the handler's host;
    /// nothing is done here.
    fn unlisted(&self, error: &StoreError, failures: u32) {
        let _ = (error, failures);
    }

    /// `error`, the hub's own on a store, as this runtime codes a store's
    /// failures: what the stream is then held with. Asked once for each time one
    /// is met. An event that is missing is met here alone, no call of the store's
    /// having failed. Its cause is `angzarr-bus-predecessor-missing`, of a
    /// [`StoreError::Damaged`] if the store has a later event, else of a
    /// [`StoreError::Unavailable`]: it may never have been written.
    fn coded(&self, error: &StoreError) -> CodedError;
}

/// What a step came to.
#[derive(Clone, Debug, PartialEq)]
pub enum Handled<A = ()> {
    /// The events below `next` are handled, and the write that says so,
    /// [`Book::mark`] at `next` in it, has landed. `next` is
    /// [`Book::next`], or less where the step had to end inside the book
    /// (another instance's event, one that does not decode); the rest is
    /// handed again. `answer` is the business code's.
    To { next: u64, answer: A },
    /// Nothing landed: another copy of the handler moved the position, or the
    /// stream was deleted meanwhile. The stream is read again from where it is
    /// now.
    Moved,
    /// What the handler needs is away, or it failed for something else that can pass, for
    /// this. Nothing landed. The hub holds the stream and tries again by itself.
    Away(CodedError),
    /// Another copy of the handler is at work on the event, for no longer than this,
    /// if that is known (more than none). Nothing landed, and nothing failed: only
    /// whoever asked is told, with this error. The hub holds the stream as for
    /// [`Handled::NeedAway`], and tries again when that time is up at the latest.
    Elsewhere(CodedError, SignedDuration),
    /// [`Handled::Away`], but only what this one event needs, such as the target of a
    /// message it leads to: the handler can go on with other streams. Whoever asked is
    /// told so ([`Turned::NeedAway`]); the hub makes no other difference.
    NeedAway(CodedError),
    /// [`Handled::NeedAway`], but the event crashed the handler, or what it led to: the next
    /// try waits for its time, whatever is recorded meanwhile.
    // @spec BUS-FEED-006
    Crashed(CodedError),
    /// The event at the handler's position is given up for now, for this: its
    /// dead letter has landed, and the position stays. It is handed again once the
    /// stream is told of again.
    Stopped(CodedError),
}

/// How the turns ended of a stream the host asked for ([`Hub::call`],
/// [`Hub::backfill`]).
#[derive(Clone, Debug, PartialEq)]
pub enum Turned {
    /// The events below the head it was told of are handled: the handler's
    /// position was `next` when the turn ended.
    To { next: u64 },
    /// What the handler needs is away, for this. The stream is held, and tried
    /// again whoever asks.
    Away(CodedError),
    /// [`Turned::Away`], but only what an event of this stream needs
    /// ([`Handled::NeedAway`]), or another copy of the handler is at work on that
    /// ([`Handled::Elsewhere`]): the handler can go on with others.
    NeedAway(CodedError),
    /// The handler gave the event at its position up, for this, and its dead letter
    /// is kept.
    Stopped(CodedError),
    /// A suspension keeps the handler from the stream until its release.
    Paused,
    /// The handler does not read the stream.
    Unread,
}

/// What a call came to ([`Hub::call`]).
#[derive(Clone, Debug, PartialEq)]
pub struct Called<A> {
    /// How its last turn ended. A failure that turned out here is the call's:
    /// the stream is held by it as by any other.
    pub turned: Turned,
    /// What the business code answered the last book the call handed; none
    /// where it handed none, the handler being past the events already.
    pub answer: Option<A>,
}

/// What a handler is handed: consecutive events of one stream.
#[derive(Clone, Debug)]
pub struct Book {
    /// The stream.
    pub stream: StreamKey,
    /// Its events, at least one, in order, from the handler's position on.
    pub pages: Vec<EventPage>,
    /// The position as it was read, which the step's write expects.
    position: u64,
    /// The position once every page is handled.
    next: u64,
    /// As of [`Book::end`].
    end: u64,
    /// As of [`Book::newest`].
    newest: Option<Arc<EventPage>>,
    /// What a caller that leaves may still cut short.
    cancellation: Cancellation,
    /// Closed as the step's write begins: what is told of from then on is after
    /// it.
    writing: Cancellation,
    /// How far the hub was told that the stream is deleted, by now.
    deleted: Arc<AtomicU64>,
    /// As of [`Book::may_be_again`].
    again: bool,
    /// As of [`Book::was_read`].
    read: bool,
    /// As of [`Book::is_brokered`].
    brokered: bool,
    /// As of [`Book::is_behind`].
    behind: bool,
    /// As of [`Book::trace`].
    traces: Traces,
    /// As of [`Book::take_step`].
    step: Span,
    /// As of [`Book::is_caught_up`].
    caught_up: bool,
}

impl Book {
    /// Whether its first event may have been handed to the handler before: it
    /// was read from the store, as what a crash cut off is, this hub has
    /// handed it already, or a broker brings this hub its events ([`Notice::ticket`]):
    /// then another copy of the handler may have had it, whatever this one knows. An
    /// event that came otherwise, with its message, and was never handed here says
    /// no, and so has nothing to be looked up for.
    ///
    /// It is what the hub remembers, and nothing is written for it. So an event
    /// that nobody has seen may say yes, a stream's old one that is new to its
    /// handler among them.
    ///
    /// And it may wrongly say no where two hubs of one handler are told of the saves
    /// in one store: one was cut off in the event, and the other had it from
    /// memory. Who relies on it to send nothing twice then sends twice. Copies of a
    /// handler share a broker's feed, and not who saves.
    pub fn may_be_again(&self) -> bool {
        self.again
    }

    /// Whether its first event was read from where the events are, and did not come with
    /// its message: it was missed, or an operator had it given again. What reads it was
    /// answered there a moment ago.
    pub fn was_read(&self) -> bool {
        self.read
    }

    /// Whether a broker brings this hub its events: what is not handled now, a copy
    /// elsewhere may take.
    pub fn is_brokered(&self) -> bool {
        self.brokered
    }

    /// Whether its one event is one that the handler went on past
    /// ([`Handler::left_behind`]): the position stays where it is, and no
    /// [`Book::mark`] of it is written.
    pub fn is_behind(&self) -> bool {
        self.behind
    }

    /// The trace that its event at `sequence` is handled in, if any is known: that of
    /// the message which brought it; of one read from the store, that of what caused it to be
    /// read, the first event after it or whoever asked for it.
    pub fn trace(&self, sequence: u64) -> Option<&TraceContext> {
        self.traces.of(sequence)
    }

    /// The step begun for its first event before that was read
    /// ([`Handler::missed`]), once: it ends when whoever took it lets it go. A disabled
    /// one where none was.
    pub fn take_step(&mut self) -> Span {
        std::mem::replace(&mut self.step, Span::none())
    }

    /// Whether an operator who catches the handler up asked for it ([`Hub::backfill`]).
    pub fn is_caught_up(&self) -> bool {
        self.caught_up
    }

    /// The step is begun: a caller that leaves from here on ([`Hub::call`]) does
    /// not cut it short. His time is his own and says nothing of how long the
    /// handler may take.
    pub fn begun(&self) {
        self.cancellation.close();
    }

    /// The handler's position as it was read, at the first of its events.
    pub fn position(&self) -> u64 {
        self.position
    }

    /// The position once every page is handled.
    pub fn next(&self) -> u64 {
        self.next
    }

    /// How far this handler goes on in the stream, as far as is known: one past the
    /// last event that is to come after these, or past these if none is.
    pub fn end(&self) -> u64 {
        self.end
    }

    /// The event before [`Book::end`], where it came with its message and the hub has it
    /// still.
    pub fn newest(&self) -> Option<&EventPage> {
        self.newest.as_deref()
    }

    /// Whether the hub was told that its events are deleted. A delete leaves the
    /// tombstone of an earlier one.
    pub fn is_deleted(&self) -> bool {
        let event = self
            .pages
            .last()
            .is_some_and(|page| !angzarr_ports::tombstone::is(page));
        event && self.deleted.load(Ordering::Relaxed) > self.next
    }

    /// What the step's write says of the handler's position once the events
    /// below `next` are handled.
    ///
    /// Taking it begins the write, a dead letter's as well as any other. An event told
    /// of from here on is the stream's next one after an event that the write
    /// gives up, and a caller that leaves from here on ([`Hub::call`]) does not
    /// cut the step short. A handler whose business code saves the position
    /// itself takes it before that runs.
    ///
    /// None, where the hub was told by now that the book's events are deleted:
    /// nothing of the step is to be saved, and the handler answers
    /// [`Handled::Moved`]. It is given the delete next. A delete that is told of
    /// later is not known of: the events count as handled, and it follows them.
    pub fn mark(&self, next: u64) -> Option<Mark<'_>> {
        self.cancellation.close();
        self.writing.close();
        (!self.is_deleted()).then(|| Mark {
            stream: self.stream.at(),
            expected: self.position,
            next,
        })
    }
}

/// What a hub is made of.
pub struct Parts<H, S> {
    /// The handler.
    pub handler: Arc<H>,
    /// Where it stands.
    pub positions: Arc<dyn Positions>,
    /// Where the events nobody brought are read.
    pub events: Arc<Events<S>>,
    /// How many streams it handles at once.
    pub instances: NonZeroUsize,
    /// The delays between a held stream's attempts. They never end.
    pub retry: Backoff,
}

/// Start the handler registered as `name`: its tasks go to `spawn` now, and
/// none after; its delays pass on `time`. It hands what waits for the handler, and
/// what it is told of from here on.
pub fn start<H, S>(name: &str, parts: Parts<H, S>, spawn: &dyn Spawn, time: Arc<dyn Time>) -> Hub<H>
where
    H: Handler,
    S: EventRead + 'static,
{
    let mail: Arc<Mail> = Arc::new(Mutex::new(Roots::new()));
    let retry = RetryPolicy {
        backoff: parts.retry,
    };
    let reader = Reader {
        handler: Arc::clone(&parts.handler),
        positions: Arc::clone(&parts.positions),
        events: parts.events,
        mail: Arc::clone(&mail),
        retry,
        time: Arc::clone(&time),
    };
    let limits = Limits {
        instances: parts.instances,
        // Each is of a caller another component accepted, and that one
        // refuses for want of room.
        waiting: usize::MAX,
    };
    let step = Arc::new(reader);
    let (stop, stopped) = crate::stop();
    let (leave, left) = crate::stop();
    let running = component::start(name, step, limits, spawn, Arc::clone(&time));
    let waits = Arc::new(OfHandler {
        handler: Arc::clone(&parts.handler),
        positions: Arc::clone(&parts.positions),
    });
    let opener = Opener {
        waits: Arc::clone(&waits),
        retry: RetryPolicy::default(),
        time: Arc::clone(&time),
        opening: running.opening(),
    };
    let (opens, opened) = opener.run(stopped.clone());
    spawn.spawn(Box::pin(opens));
    let mut ended = vec![opened];
    if parts.handler.is_looked_after() {
        let second_look = SecondLook {
            looked: waits,
            time: Arc::clone(&time),
            notices: running.notices(),
        };
        let (looks, looked) = second_look.run(stopped.clone());
        spawn.spawn(Box::pin(looks));
        ended.push(looked);
    }
    Hub {
        running,
        ended,
        handler: parts.handler,
        positions: parts.positions,
        mail,
        retry,
        time,
        feeds: LetGo(stop),
        stopped,
        brokers: LetGo(leave),
        left,
    }
}

/// A started handler. Dropped, it stops: the steps running finish.
pub struct Hub<H: Handler> {
    running: Running<Through, Called<H::Answer>>,
    /// Each ends with a task: the start, and the second look, where there is one.
    ended: Vec<oneshot::Receiver<()>>,
    handler: Arc<H>,
    positions: Arc<dyn Positions>,
    mail: Arc<Mail>,
    retry: RetryPolicy,
    time: Arc<dyn Time>,
    /// Ends the start and the attachments' taking, at a stop and when the hub is dropped.
    feeds: LetGo,
    /// What the start runs and each attachment takes messages until.
    stopped: crate::Stop,
    /// The same of a broker's attachments, which end sooner ([`Hub::leave`]).
    brokers: LetGo,
    left: crate::Stop,
}

/// Fires its stop when it is dropped.
struct LetGo(StopHandle);

impl Drop for LetGo {
    fn drop(&mut self) {
        self.0.fire();
    }
}

impl<H: Handler> Hub<H> {
    /// A save on a stream left something for the handler there ([`Waiting::told`]): it is
    /// handed what follows its position, those of the events that came along from
    /// memory. However often one is told of, and in whatever order the saves are, it is
    /// handed once and in its place. Nothing, once the hub stops: the store keeps it
    /// for the next start.
    ///
    /// [`Waiting::told`]: angzarr_ports::Waiting::told
    pub fn told(&self, saved: Touched) {
        let _ = self.running.notices().tell(saved);
    }

    /// Hand the handler the events of `stream` below `head`, from its position
    /// on, and wait for its answer: the synchronous call. It shares the
    /// stream's one entry with whatever else tells of it, so an event is
    /// handed once, by the call or by its save's notice, whichever is first.
    /// It goes before the streams nobody waits for, so a host that never stops
    /// calling can keep those waiting.
    ///
    /// A stream that is held is tried at once, as is one whose event was given
    /// up, and that attempt's failure is the call's answer. A call that waits
    /// while a turn gives up an event is answered by that turn, if the events it
    /// asks for were there by then: the event has one round of tries. So a caller
    /// who asks again in the moment in which that turn is being closed hears its
    /// failure once more. One a suspension keeps the handler from is answered
    /// [`Turned::Paused`] at once. A caller that leaves, or whose `deadline`
    /// passes, cuts the step short unless the handler says that it has begun
    /// ([`Book::begun`]), or its write has; the events stay owed, and so does what
    /// the store has past them.
    ///
    /// # Errors
    ///
    /// The component's own ([`LocalClient::call`]): the deadline passed, or
    /// the hub stopped.
    ///
    /// Made [`within`] a trace, as [`Hub::backfill`] and [`Hub::put_back`] too, it has
    /// the events handled in that which nobody told of in one of their own; an
    /// operator's, all that it hands.
    ///
    /// [`within`]: angzarr_ports::trace::within
    ///
    /// [`LocalClient::call`]: crate::component::LocalClient::call
    pub fn call(
        &self,
        stream: &StreamKey,
        head: u64,
        deadline: Deadline,
    ) -> BoxFuture<'static, Result<Called<H::Answer>, CodedError>> {
        let request = Through {
            head,
            only: false,
            goes_on: false,
            trace: None,
        };
        self.ask(stream, request, deadline)
    }

    /// [`Hub::call`] for an operator who catches a handler up: it is handed one
    /// event of `stream`, the one at its position, unless it is past the one at
    /// `sequence`, and nothing is owed for it. [`Turned::To`] says where it is
    /// then, and he asks again until that is far enough. So an operator who
    /// leaves ends his backfill with the event in hand, which is finished. One whose
    /// event fails for what can pass hears so, and the stream is held for it, and tried
    /// again by itself to its end. Whatever
    /// else told of the stream has it handled to its end all the same: at once
    /// where the stream was held, whose hold ends with the event handled.
    ///
    /// # Errors
    ///
    /// As of [`Hub::call`].
    pub fn backfill(
        &self,
        stream: &StreamKey,
        sequence: u64,
    ) -> BoxFuture<'static, Result<Called<H::Answer>, CodedError>> {
        self.ask(stream, Through::one(sequence, false), Deadline::NONE)
    }

    /// [`Hub::backfill`] of a dead letter's event, the one at `sequence`: once that is
    /// handled the stream is owed to its end, as if somebody had told of it. The call
    /// is answered before that and has no part in it: what follows is handed in turns
    /// of its own, whether or not the operator stays, and one that fails is a failure
    /// like any other. A handler that was past the event already has nothing put back,
    /// and nothing is owed; but one that left it behind ([`Handler::left_behind`]) is
    /// given that event alone, in the stream's turn, and a failure of it holds nothing.
    /// Its answer is then the event's, and none where the event is gone.
    ///
    /// The answer is always of a turn that began after the call: one that waits while a
    /// turn gives the event up has one of its own after it.
    ///
    /// # Errors
    ///
    /// As of [`Hub::call`].
    pub fn put_back(
        &self,
        stream: &StreamKey,
        sequence: u64,
    ) -> BoxFuture<'static, Result<Called<H::Answer>, CodedError>> {
        self.ask(stream, Through::one(sequence, true), Deadline::NONE)
    }

    fn ask(
        &self,
        stream: &StreamKey,
        request: Through,
        deadline: Deadline,
    ) -> BoxFuture<'static, Result<Called<H::Answer>, CodedError>> {
        if !self.handler.wants(stream.cover()) {
            let turned = Turned::Unread;
            let answer = None;
            return Box::pin(std::future::ready(Ok(Called { turned, answer })));
        }
        let request = Through {
            trace: taken(),
            ..request
        };
        let client = self.running.client();
        client.call(stream.cover().clone(), request, deadline)
    }

    /// Wait until each stream that waited at the start had its turn, and the handler
    /// owes nothing on any stream it was told of: none
    /// waits, none runs and none is held. A held one is waited for as long as
    /// its attempts fail, so how long to wait is the caller's; it never comes
    /// where every instance is lost ([`Hub::lost`]), and comes at once where
    /// the hub has stopped.
    ///
    /// It answers how much the hub has done since it was started, a number
    /// that grows with every turn. What a handler causes another to do is the
    /// caller's to see: of several hubs, all are quiet once two rounds of
    /// asking each find the same numbers.
    pub fn quiet(&self) -> impl Future<Output = u64> + MaybeSend + 'static {
        self.running.quiet()
    }

    /// How many of the handler's tasks the host's executor has dropped before
    /// their end.
    pub fn lost(&self) -> usize {
        self.running.lost()
    }

    /// When the oldest event was recorded that a broker brought and that this copy still
    /// has: one that waits for its turn, that the handler is at, or whose stream is held.
    /// What the broker has yet to bring, or was given back, nobody here knows; and where no
    /// broker brings the events, the store says what waits.
    pub fn oldest(&self) -> Option<Timestamp> {
        locked(&self.mail).oldest()
    }

    /// A broker brings the events from here on ([`Book::is_brokered`]), though no feed of
    /// it is attached yet: for a host that serves its operators before one is.
    pub fn is_a_brokers(&self) {
        locked(&self.mail).is_a_brokers();
    }

    /// Take what `feed` brings, and answer it, until the hub has stopped; a broker's
    /// makes the hub one ([`Hub::is_a_brokers`]). The host runs the future; it borrows
    /// nothing of the hub.
    /// Dropped, it is a connection lost: what it left unanswered the feed
    /// brings again.
    ///
    /// # Errors
    ///
    /// The feed's own failure, which ends this attachment and nothing else.
    pub fn attach<F: Feed + 'static>(
        &self,
        feed: F,
    ) -> impl Future<Output = Result<(), F::Error>> + MaybeSend + 'static {
        let stop = match feed.is_a_brokers() {
            true => {
                self.is_a_brokers();
                self.left.clone()
            }
            false => self.stopped.clone(),
        };
        let taker = Taker {
            handler: Arc::clone(&self.handler),
            positions: Arc::clone(&self.positions),
            mail: Arc::clone(&self.mail),
            notices: self.running.notices(),
            retry: self.retry,
            time: Arc::clone(&self.time),
        };
        attached(feed, taker, stop)
    }

    /// Take nothing of a broker any more, the feeds attached later included, and leave to
    /// the handler's other copies what no step has begun: its messages go back at once
    /// ([`Answer::Left`]), and it is not handed here. What a step has begun is answered as
    /// ever, and each attachment ends once all of it is. The hub goes on with everything
    /// else: what the store's commits and callers bring, and a stream that is held. But one
    /// that is held for another copy at work on it ([`Handled::Elsewhere`]) is that one's, and
    /// one that is held for what is away is whoever's the broker brings it to again, if a
    /// message told of all that it is owed: a host would wait for as long as the other may
    /// take at most, or for what may not come back.
    ///
    /// For a host that is to stop, before it waits for what is under way: a broker that
    /// always has more would never let it be done.
    pub fn leave(&self) {
        self.brokers.0.fire();
        let (left, held) = locked(&self.mail).leave();
        (left.into_iter()).for_each(|ticket| ticket.give(Answer::Left));
        for stream in held {
            // It ends the hold; refused once the hub has stopped, which holds nothing.
            let _ = (self.running.notices()).tell(Touched::at(stream.cover().clone(), 0));
        }
    }

    /// What cuts off the steps that run, for a host whose time for the stop is
    /// up ([`Running::cut`]): their events are owed as before.
    pub fn cut(&self) -> StopHandle {
        self.running.cut()
    }

    /// Stop the handler: from this call on no message is taken; a step that
    /// runs finishes, and no other begins. The future ends with the tasks, and answers on
    /// how many streams the handler was owed something still, as far as it had been told.
    pub fn stop(self) -> impl Future<Output = usize> + MaybeSend + 'static {
        self.leave();
        let Hub {
            running,
            ended,
            feeds,
            ..
        } = self;
        drop(feeds);
        let stopped = running.stop();
        async move {
            let left = stopped.await.unhandled.len();
            for ended in ended {
                // However it ended: dropped, it has let go as well.
                let _ = ended.await;
            }
            left
        }
    }
}

#[cfg(test)]
#[path = "event_hub_fixture.test.rs"]
mod fixture;

#[cfg(test)]
#[path = "event_hub.test.rs"]
mod tests;

#[cfg(test)]
#[path = "event_hub_events.test.rs"]
mod events_tests;

#[cfg(test)]
#[path = "event_hub_feed.test.rs"]
mod feed_tests;

#[cfg(test)]
#[path = "event_hub_twice.test.rs"]
mod twice_tests;

#[cfg(test)]
#[path = "event_hub_copies.test.rs"]
mod copies_tests;

#[cfg(test)]
#[path = "event_hub_call.test.rs"]
mod call_tests;

#[cfg(test)]
#[path = "event_hub_traces.test.rs"]
mod traces_tests;

#[cfg(test)]
#[path = "event_hub_threads.test.rs"]
mod threads;

#[cfg(test)]
#[path = "event_hub_crash.test.rs"]
mod crash_tests;

#[cfg(test)]
#[path = "event_hub_opening.test.rs"]
mod opening_tests;
