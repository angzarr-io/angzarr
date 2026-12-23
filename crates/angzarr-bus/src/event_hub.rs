//! The hub: the one place that decides what an event handler gets, in what
//! order, and what waits.
//!
//! [`start`] puts one handler on tasks of its own ([`component`]). What tells
//! the hub of a stream is one of three things, all into the handler's one
//! list, where a stream has one entry however often it was told of:
//!
//! - **the store's commits**, through their [`Follower`];
//! - **a [`Feed`]** the host attached ([`Hub::attach`]): a broker, or another
//!   process's events;
//! - **the handler's own marks** ([`Hub::take_up`]), which the host asks for
//!   at a start and after whatever releases a stream.
//!
//! A free instance takes the stream waiting longest, one that a caller waits
//! for before all others, and gives it one turn:
//! the handler's position is read, one book is read from it
//! ([`Events`]), and the [`Handler`] is given it. The hub keeps no position
//! and no event: the store is asked at each turn, so a position moved, reset
//! or marked by anybody is found as it is.
//!
//! # What waits
//!
//! - **A failure holds its stream**, the others going on, and is tried again
//!   on the host's curve with no further call. At the first failure the
//!   stream's waiting mark is saved, the failure's code alone. A later one
//!   writes nothing.
//! - **A handler that is paused on a stream** (parked, halted, suspended:
//!   [`Handler::paused`]) is not handed it. The mark is saved, THEN the pause
//!   is looked at again, and only then is the stream let go. What ends the
//!   pause does the reverse: it ends it, then asks for the marks
//!   ([`Hub::take_up`]). So whichever comes second sees the other.
//! - **A mark goes only with a step that read to the end of its stream**, in
//!   the write that moves the position. A step that moved without reaching the
//!   end leaves it [`Waiting::Unfinished`]: a crash then would otherwise leave
//!   nothing that says the rest is owed.
//!
//! # When a message is answered
//!
//! [`Answer::Done`] is given once the position past the event is saved, or
//! the stream's mark is; never sooner. So:
//!
//! - a message of a held and marked stream is answered as it comes, however
//!   long the hold;
//! - one that comes while an instance has its stream waits for that turn's
//!   end, for the turn may be about to remove the mark having read before the
//!   event was there. If it did, the stream has another turn;
//! - where the mark cannot be saved, the messages are answered
//!   [`Answer::Again`], and saving is tried again at each attempt.
//!
//! That rests on two conditions:
//!
//! - **One process at a time handles a handler's stream.** A hub remembers that
//!   a held stream's mark stands, and answers by it. Another process that
//!   handles the stream meanwhile removes the mark, and a message answered
//!   after that is under none. Two processes that share a handler's store are
//!   safe against handling an event twice, not against this.
//! - **The store read is the authoritative one** ([`Events`]).
//!
//! What a crash loses follows: an event whose handler had neither handled nor
//! failed at it, and whose teller keeps nothing. A commit's teller keeps
//! nothing, so that event waits for its stream's next one, or for a person.
//!
//! # A synchronous call
//!
//! A caller that waits for the handler's answer is a call of the component
//! ([`Step::call`]), and shares the stream's one entry with everything above:
//! it runs in the stream's turn, never beside a book, and is tried at once on a
//! held stream. It takes the next free instance, before every stream nobody
//! waits for, and reads its stream from the handler's position: what waited
//! there is handled with it. It begins and ends the stream's turn here as a book does, so
//! the messages that come meanwhile wait for its end; and one that left the
//! stream as it was, being cancelled before its write, leaves the mark
//! standing and the hold running.
//!
//! [`Step::call`]: crate::component::Step::call
//!
//! # Publishing
//!
//! A store's events go to a broker through a handler like any other
//! ([`Publisher`]), so a broker that is away is a failure like any other: the
//! stream is held, marked, and gone on with in its place.
//!
//! # A stop
//!
//! In two steps, because the aggregates stop between them and may still
//! commit: [`Hub::stop`] ends the handler, and [`Stopping::mark`] takes in
//! what was committed since, marks every stream still owed, and says which.
//!
//! [`component`]: crate::component

mod events;
mod feed;
mod key;
mod positions;
mod publisher;
mod reader;
mod roots;
mod stopping;

use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use angzarr_ports::{
    Backoff, BoxFuture, EventRead, Follower, Mark, MaybeSend, MaybeSync, Page, Spawn, StoreError,
    Time, Touched, UnixTime, Waiting,
};
use angzarr_proto::v1::Cover;
use angzarr_proto::CodedError;

use futures_channel::oneshot;

use crate::component::{self, Cancellation, Deadline, Hold, Limits, Running};
use crate::{RetryPolicy, StopHandle};

/// What a stream waits for where the store misses an event it was told of:
/// its mark's failure.
const MISSING: &str = coded_diagnostic::code!("predecessor-missing");

pub use events::Events;
pub use feed::{Answer, Feed, Notice};
pub use key::StreamKey;
pub use positions::{positions_of, Positions, WaitingStream};
pub use publisher::Publisher;
pub use stopping::{Saved, Stopping, Unhandled};

use feed::{attached, Taker};
use reader::{Mail, Reader, Through};
use roots::Roots;

/// An event handler as the hub runs it. Its instances share it.
pub trait Handler: MaybeSend + MaybeSync + 'static {
    /// What its business code answers a book, for a caller that waits for it
    /// ([`Hub::call`]); `()` where nobody asks.
    type Answer: MaybeSend + 'static;

    /// Whether it reads `stream`, asked of every stream told of. It looks at
    /// nothing but the stream's name.
    fn wants(&self, stream: &Cover) -> bool;

    /// Whether one call may be handed more than one event (its declaration's
    /// `per_call`). If not, each book holds one stored event: more than one
    /// page only where that is split, as a daemon that upcasts serves it. All
    /// its parts are at one sequence and the position passes them together, so
    /// a handler that hands its business code one at a time hands it each of
    /// them before it saves.
    fn takes_books(&self) -> bool;

    /// Whether something keeps it from `stream` now, which a release ends: a
    /// letter that parks the stream, a halt of the handler, a suspension.
    /// Read where each is kept, never remembered: the hub asks again after it
    /// saved the stream's mark, and a release in between has to show.
    fn paused<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>>;

    /// The handler's whole step for `book`: its business code, with its short
    /// burst of retries, its outputs, and its one write, which holds
    /// [`Book::mark`]. It never awaits a call that can come back to this
    /// handler ([`Step`](crate::component::Step)).
    fn handle(&self, book: Book) -> BoxFuture<'_, Handled<Self::Answer>>;

    /// `stream` is held for `error`, whoever's it is: the handler's own
    /// ([`Handled::Failed`]), or the hub's, whose read or write of a store
    /// failed. `next` is where the handler stands on it, none where that is
    /// what could not be read. Told once an attempt, for the handler's host;
    /// nothing is done here.
    fn held(&self, stream: &StreamKey, next: Option<u64>, error: &CodedError) {
        let _ = (stream, next, error);
    }

    /// `error`, the hub's own on a store, as this runtime codes a store's
    /// failures: what the stream is then held and marked with.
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
    /// Nothing landed: another copy of the handler moved the position. The
    /// stream is read again from where it is now.
    Moved,
    /// A failure that may pass. Nothing landed. The hub marks the stream,
    /// holds it and tries again.
    Failed(CodedError),
    /// [`Handled::Failed`], for a failure of the aggregate `target`, which
    /// the step needs: the mark names it.
    TargetFailed { target: String, error: CodedError },
    /// A failure that was given up on: its letter, what the letter parks and
    /// [`Book::parked`] have landed in one write. The stream waits for its
    /// release.
    Parked,
}

/// How the turns ended of a stream the host told of ([`Hub::tell`]).
#[derive(Clone, Debug, PartialEq)]
pub enum Turned {
    /// The events below the head it was told of are handled: the handler's
    /// position was `next` when the turn ended.
    To { next: u64 },
    /// An attempt failed for this. The stream is held, and tried again
    /// whoever asks.
    Held(CodedError),
    /// A letter, a halt or a suspension keeps the handler from the stream
    /// until its release.
    Paused,
    /// The handler does not read the stream.
    Unread,
    /// The hub stopped first.
    Stopped,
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
    /// Its events, at least one, in order, from the handler's position on; of
    /// a split one, every part. An edition's fork is never among them.
    pub pages: Vec<Page>,
    /// The failure this attempt follows, and how many failed in a row; none
    /// on a first attempt, and on the first one after a start.
    pub hold: Option<Hold>,
    /// The position as it was read, which the step's write expects.
    expected: u64,
    /// The position once every page is handled.
    next: u64,
    /// The stream's end, as far as was read or told.
    end: u64,
    /// The stream's waiting mark stands.
    marked: bool,
    /// The instant the caller that waits for it stops waiting; none, nobody
    /// does.
    deadline: Option<UnixTime>,
    /// What a caller that leaves may still cut short.
    cancellation: Cancellation,
}

impl Book {
    /// The time left at `now`, on the hub's own clock, until the caller that
    /// waits for it stops waiting ([`Hub::call`]): what the step gives a
    /// service it asks. No bound where nobody waits.
    pub fn left(&self, now: UnixTime) -> Deadline {
        component::left(self.deadline, now)
    }

    /// The position once every page is handled. It can be past the last
    /// page's: a fork is handed to nobody, and counts as handled.
    pub fn next(&self) -> u64 {
        self.next
    }

    /// What the step's write says of the handler's position once the events
    /// below `next` are handled. The waiting mark goes only where that is the
    /// end of the stream.
    ///
    /// Taking it begins the write: a caller that leaves from here on
    /// ([`Hub::call`]) does not cut the step short. A handler whose business
    /// code saves the position itself takes it before that runs.
    pub fn mark(&self, next: u64) -> Mark<'_> {
        let unfinished = self.marked && next < self.end;
        self.at(next, unfinished.then_some(Waiting::Unfinished))
    }

    /// What the write that parks the stream says of it, `code` the failure's:
    /// the position stays, and the mark says why. It begins the write, as
    /// [`Book::mark`] does.
    pub fn parked(&self, code: &str) -> Mark<'_> {
        self.at(self.expected, Some(Waiting::Failed(code.to_string())))
    }

    fn at(&self, next: u64, waiting: Option<Waiting>) -> Mark<'_> {
        self.cancellation.close();
        Mark {
            stream: self.stream.at(),
            expected: self.expected,
            next,
            waiting,
        }
    }
}

/// What a hub is made of.
pub struct Parts<H, S> {
    /// The handler.
    pub handler: Arc<H>,
    /// Where it stands.
    pub positions: Arc<dyn Positions>,
    /// Where events are read.
    pub events: Arc<Events<S>>,
    /// The store's commits. A handler of another process's events, which come
    /// through a [`Feed`], has the follower of a signal nobody rings.
    pub commits: Follower,
    /// How many streams it handles at once.
    pub instances: NonZeroUsize,
    /// The delays between a held stream's attempts. They never end.
    pub retry: Backoff,
}

/// Start the handler registered as `name`: its tasks go to `spawn` now, and
/// none after; its delays pass on `time`. It hands what the commits tell of
/// from here on. The streams it waits on from an earlier run are taken up by
/// [`Hub::take_up`], which the host calls next.
pub fn start<H, S>(name: &str, parts: Parts<H, S>, spawn: &dyn Spawn, time: Arc<dyn Time>) -> Hub<H>
where
    H: Handler,
    S: EventRead + 'static,
{
    let mail: Arc<Mail> = Arc::new(Mutex::new(Roots::new()));
    let reader = Reader {
        handler: Arc::clone(&parts.handler),
        positions: Arc::clone(&parts.positions),
        events: parts.events,
        mail: Arc::clone(&mail),
        retry: RetryPolicy {
            backoff: parts.retry,
        },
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
    Hub {
        running: component::start(name, step, parts.commits, limits, spawn, time),
        handler: parts.handler,
        positions: parts.positions,
        mail,
        feeds: LetGo(stop),
        stopped,
    }
}

/// A started handler. Dropped, it stops with nothing marked, as a crash
/// leaves it but for the steps running, which finish.
pub struct Hub<H: Handler> {
    running: Running<Through, Called<H::Answer>>,
    handler: Arc<H>,
    positions: Arc<dyn Positions>,
    mail: Arc<Mail>,
    /// Ends the attachments' taking, at a stop and when the hub is dropped.
    feeds: LetGo,
    /// What each attachment takes messages until.
    stopped: crate::Stop,
}

/// Fires its stop when it is dropped.
struct LetGo(StopHandle);

impl Drop for LetGo {
    fn drop(&mut self) {
        self.0.fire();
    }
}

impl<H: Handler> Hub<H> {
    /// Go on with every stream the handler waits on: each has a turn from its
    /// position, whether or not an event of it is ever told of again. One a
    /// letter parks is left for its release, and one that is held keeps its
    /// delay.
    ///
    /// Asked at a start, and by whatever released a stream, after the release
    /// is saved: a commit names only a stream with an event in its own store,
    /// and the end of a halt or of a whole aggregate's suspension names none.
    /// A position reset is the same: a reset leaves the mark
    /// [`Waiting::Unfinished`], and this finds it.
    ///
    /// So a release or a reset of a stream that is held shows only once the
    /// hold is over, which is at most [`Parts::retry`]'s longest delay.
    ///
    /// # Errors
    ///
    /// The marks cannot be read. Nothing was taken up; it is asked again.
    pub fn take_up(&self) -> BoxFuture<'static, Result<(), StoreError>> {
        let notices = self.running.notices();
        let positions = Arc::clone(&self.positions);
        Box::pin(async move {
            for waiting in positions.waiting().await? {
                if waiting.parked {
                    continue;
                }
                // The head is not known, and need not be: a turn reads to the
                // end. Given back once the hub stops: the mark stands as it is.
                let _ = notices.tell(Touched::at(
                    waiting.stream.cover().clone(),
                    waiting.position.next,
                ));
            }
            Ok(())
        })
    }

    /// Tell the handler of `stream`, whose head is `head`, whoever else did,
    /// and answer how its turns ended: once every event below `head` is
    /// handled, or at the first turn after this that fails or finds the
    /// handler paused.
    ///
    /// The stream is told of now, and is handled whether or not the future is
    /// kept. One that is held keeps its delay, and is answered at the end of
    /// its next attempt. The future waits for as long as the turns take, and
    /// for ever where every instance is lost ([`Hub::lost`]): how long to wait
    /// is the caller's.
    pub fn tell(
        &self,
        stream: &StreamKey,
        head: u64,
    ) -> impl Future<Output = Turned> + MaybeSend + 'static {
        let (caller, turned) = oneshot::channel();
        if self.handler.wants(stream.cover()) {
            reader::locked(&self.mail).called(stream, head, caller);
            let stream = stream.cover().clone();
            // Given back once the component has ended: the caller hears of it
            // when the hub stops.
            let _ = self.running.notices().tell(Touched::at(stream, head));
        } else {
            let _ = caller.send(Turned::Unread);
        }
        async move { turned.await.unwrap_or(Turned::Stopped) }
    }

    /// Hand the handler the events of `stream` below `head`, from its position
    /// on, and wait for its answer: the synchronous call. It shares the
    /// stream's one entry with whatever else tells of it, so an event is
    /// handed once, by the call or by its commit's notice, whichever is first.
    /// It goes before the streams nobody waits for, so a host that never stops
    /// calling can keep those waiting.
    ///
    /// A stream that is held is tried at once, and that attempt's failure is
    /// the call's answer. One a letter, a halt or a suspension keeps the
    /// handler from is answered [`Turned::Paused`] at once. A caller that
    /// leaves, or whose `deadline` passes, cuts the step short unless its
    /// write has begun; the events stay owed.
    ///
    /// # Errors
    ///
    /// The component's own ([`LocalClient::call`]): the deadline passed, or
    /// the hub stopped.
    ///
    /// [`LocalClient::call`]: crate::component::LocalClient::call
    pub fn call(
        &self,
        stream: &StreamKey,
        head: u64,
        deadline: Deadline,
    ) -> BoxFuture<'static, Result<Called<H::Answer>, CodedError>> {
        if !self.handler.wants(stream.cover()) {
            let turned = Turned::Unread;
            let answer = None;
            return Box::pin(std::future::ready(Ok(Called { turned, answer })));
        }
        let client = self.running.client();
        client.call(stream.cover().clone(), Through(head), deadline)
    }

    /// Wait until the handler owes nothing on any stream it was told of: none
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

    /// Take what `feed` brings, and answer it, until the hub has stopped and
    /// marked. The host runs the future; it borrows nothing of the hub.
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
        let taker = Taker {
            handler: Arc::clone(&self.handler),
            mail: Arc::clone(&self.mail),
            notices: self.running.notices(),
        };
        attached(feed, taker, self.stopped.clone())
    }

    /// Stop the handler: from this call on no message is taken; a step that
    /// runs finishes, and no other begins. The future ends with the tasks.
    /// Nothing is marked yet.
    pub fn stop(self) -> BoxFuture<'static, Stopping<H>> {
        let Hub {
            running,
            handler,
            positions,
            mail,
            feeds,
            ..
        } = self;
        drop(feeds);
        let stopped = running.stop();
        Box::pin(async move {
            Stopping {
                handler,
                positions,
                mail,
                stopped: stopped.await,
            }
        })
    }
}

#[cfg(test)]
#[path = "event_hub_fixture.test.rs"]
mod fixture;

#[cfg(test)]
#[path = "event_hub.test.rs"]
mod tests;

#[cfg(test)]
#[path = "event_hub_feed.test.rs"]
mod feed_tests;

#[cfg(test)]
#[path = "event_hub_call.test.rs"]
mod call_tests;

#[cfg(test)]
#[path = "event_hub_threads.test.rs"]
mod threads;

#[cfg(test)]
#[path = "event_hub_crash.test.rs"]
mod crash_tests;
