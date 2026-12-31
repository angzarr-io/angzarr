//! [`Reader`]: one turn of one stream, from the read of the handler's
//! position to the answers of the messages that waited for it.
//!
//! What a turn gives is what follows the position: the events that wait in
//! memory from there on ([`Roots`]) and, where the first of them is further on,
//! the ones missing before it, which alone are read from the store. The store is
//! read besides where only it can say whether there is an event at all: for one
//! who told of the stream and knew of none ([`Behind::look`]).

use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use angzarr_ports::trace::Causes;
use angzarr_ports::{BoxFuture, EventRead, MaybeSend, SignedDuration, StoreError, Time, Touched};
use angzarr_proto::time::TimeLimit;
use angzarr_proto::v1::{Cover, EventPage};
use angzarr_proto::CodedError;

use super::events::{Pages, Read, PAGE};
use super::roots::Roots;
use super::traces::{Trace, Traces};
use super::{Answer, Book, Called, Events, Handled, Handler, Positions, StreamKey, Turned};
use crate::component::{
    unless_panicked, Answered, Asked, Behind, Cancellation, Hold, Outcome, Step,
};
use crate::RetryPolicy;

/// What a message is answered through, whichever feed it came by.
pub(super) trait Reply: MaybeSend {
    /// Send `answer` to the feed. Nothing, if its attachment has ended.
    fn give(self: Box<Self>, answer: Answer);
}

/// The events and messages that wait, as the dispatcher, the instances and the
/// attachments share them.
pub(super) type Mail = Mutex<Roots<Box<dyn Reply>>>;

/// `mail`, locked. Nothing panics under the lock with it half-changed.
pub(super) fn locked(mail: &Mail) -> MutexGuard<'_, Roots<Box<dyn Reply>>> {
    mail.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A handler as a component's step. See the module.
pub(super) struct Reader<H, S> {
    pub(super) handler: Arc<H>,
    pub(super) positions: Arc<dyn Positions>,
    pub(super) events: Arc<Events<S>>,
    pub(super) mail: Arc<Mail>,
    pub(super) retry: RetryPolicy,
    pub(super) time: Arc<dyn Time>,
}

/// What a call asks: the events of its stream below `head`.
#[derive(Clone, Debug)]
pub(super) struct Through {
    pub(super) head: u64,
    /// The next of these and no more ([`Hub::backfill`](super::Hub::backfill)):
    /// the call tells nobody of its stream, so nothing is owed for it.
    pub(super) only: bool,
    /// Once they are handled the stream is owed to its end, as the store has it
    /// ([`Hub::put_back`](super::Hub::put_back)).
    pub(super) goes_on: bool,
    /// Where the caller stands in a trace.
    pub(super) trace: Trace,
}

impl Through {
    /// The event at the handler's position, up to the one at `sequence`.
    pub(super) fn one(sequence: u64, goes_on: bool) -> Through {
        Through {
            head: sequence.saturating_add(1),
            only: true,
            goes_on,
            trace: None,
        }
    }

    /// Whether a turn that ended with the handler at `next`, having handled
    /// something, says nothing of what the stream is owed: an operator asked for
    /// that event and no more, or is to ask for the next one.
    fn owes_nothing(&self, next: u64) -> bool {
        self.only && !(self.goes_on && next >= self.head)
    }
}

/// An instance has the stream until this is ended. Dropped before, by a caller
/// that left or an executor that drops the task, the messages wait for the
/// stream's next turn.
struct Turn<'a, H: Handler> {
    handler: &'a H,
    mail: &'a Mail,
    time: &'a dyn Time,
    stream: &'a StreamKey,
    /// How long the messages wait that it leaves unhandled, though nothing they
    /// need is away.
    later: SignedDuration,
    /// How it ended; none until it has.
    ended: Option<Ended>,
}

impl<H: Handler> Drop for Turn<'_, H> {
    fn drop(&mut self) {
        let (settled, left) = {
            let mut mail = locked(self.mail);
            let settled = match &self.ended {
                Some(ended) => {
                    let later = TimeLimit::from(self.later).into();
                    let settled = mail.end(self.stream, ended, self.time.steady(), later);
                    Some((settled, ended.answer(self.later)))
                }
                None => {
                    mail.dropped(self.stream);
                    None
                }
            };
            (settled, mail.unbegun(self.stream))
        };
        // Outside the lock: a task is woken by each.
        if let Some((settled, answer)) = settled {
            (settled.answered.into_iter()).for_each(|ticket| ticket.give(answer));
            if !settled.skipped.is_empty() {
                self.handler.skipped(self.stream, &settled.skipped);
            }
        }
        left.into_iter()
            .for_each(|ticket| ticket.give(Answer::Left));
    }
}

/// What a turn is given to do.
#[derive(Clone)]
struct Task {
    /// What a call asks: a handler past it is handed nothing for it.
    asked: Option<Through>,
    /// The highest head the stream was told of: the store has events up to
    /// there, or is behind who told of it.
    told: u64,
    /// As of [`Behind::look`].
    look: bool,
    /// How many attempts in a row have failed before this one.
    failures: u32,
    /// Closed before the step writes anything.
    cancellation: Cancellation,
}

impl Task {
    /// Whether it is an operator's, who asks for no more than he waits for.
    fn only(&self) -> bool {
        self.asked.as_ref().is_some_and(|asked| asked.only)
    }

    /// Whether a handler at `position` has handled what the call asks.
    fn answered(&self, position: u64) -> bool {
        (self.asked.as_ref()).is_some_and(|asked| position >= asked.head)
    }

    /// The traces that the events of its stream are handled in, `told` being those that
    /// the stream was told of in: an operator's own alone, whose act has them handled.
    fn traces(&self, told: Causes) -> Traces {
        Traces {
            asked: self.asked.as_ref().and_then(|asked| asked.trace.clone()),
            told: match self.only() {
                true => Causes::default(),
                false => told,
            },
        }
    }
}

/// How a turn ended, in the store and for what runs next.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Ended {
    /// The position is `next`, and nothing holds the stream, which goes on to
    /// `end` as far as was told or read, or as this turn knows.
    At { next: u64, end: u64 },
    /// The handler gave the first of the events `let_go` up, its dead letter kept, for
    /// this. They are all the stream had from its position on, as far as was read
    /// or was told of before the dead letter's write began: nobody keeps the others.
    Stopped {
        let_go: Range<u64>,
        error: CodedError,
    },
    /// The handler is paused, its position `at`.
    Paused { at: u64 },
    /// Nothing of it is in the store. It is tried again after this. The
    /// position is `at`, where it could be read.
    Away {
        at: Option<u64>,
        after: SignedDuration,
        /// Whether it is what an event of this stream alone needs
        /// ([`Handled::NeedAway`]).
        alone: bool,
        /// Whether that is another copy of the handler, at work on it
        /// ([`Handled::Elsewhere`]).
        elsewhere: bool,
        error: CodedError,
    },
}

impl Ended {
    fn outcome(&self) -> Outcome {
        match self.clone() {
            Ended::At { next, end } => Outcome::At { next, end },
            Ended::Stopped { let_go, error } => Outcome::Stopped { let_go, error },
            Ended::Paused { .. } => Outcome::Parked,
            Ended::Away { after, error, .. } => Outcome::Held { after, error },
        }
    }

    /// How it is told to whoever asked for the events below `head`: where the
    /// handler is past them they are handled, and what met it at a later one is
    /// not theirs.
    pub(super) fn turned(&self, head: u64) -> Turned {
        let (at, met) = match self.clone() {
            Ended::At { next, .. } => return Turned::To { next },
            Ended::Stopped { let_go, error } => (Some(let_go.start), Turned::Stopped(error)),
            Ended::Paused { at } => (Some(at), Turned::Paused),
            Ended::Away {
                at,
                alone: true,
                error,
                ..
            } => (at, Turned::NeedAway(error)),
            Ended::Away { at, error, .. } => (at, Turned::Away(error)),
        };
        match at {
            Some(next) if head <= next => Turned::To { next },
            _ => met,
        }
    }

    /// How long the messages that it settles are given back for, where they are: `later`,
    /// unless it knows better.
    pub(super) fn again_after(&self, later: Duration) -> Duration {
        match self {
            Ended::Away { after, .. } => TimeLimit::from(*after).into(),
            Ended::At { .. } | Ended::Stopped { .. } | Ended::Paused { .. } => later,
        }
    }

    /// What the messages it settles are answered: done for a handled event alone.
    /// Of one that failed or is suspended nobody knows when it can be handled, so
    /// its broker is asked for it again `later`.
    fn answer(&self, later: SignedDuration) -> Answer {
        match self {
            Ended::At { .. } => Answer::Done,
            Ended::Away { after, .. } => Answer::Again(*after),
            Ended::Stopped { .. } | Ended::Paused { .. } => Answer::Again(later),
        }
    }
}

/// [`Ended`], and what the business code answered, if it was asked.
type Stepped<A> = (Ended, Option<A>);

impl<H: Handler, S: EventRead> Reader<H, S> {
    /// One turn.
    async fn turn(&self, stream: &StreamKey, task: &Task) -> Stepped<H::Answer> {
        let position = match self.positions.position(stream).await {
            Ok(position) => position,
            Err(error) => {
                let error = self.handler.coded(&error);
                return (self.away(stream, None, task, (error, 1)), None);
            }
        };
        let step = Box::pin(self.step(stream, position, task));
        let stepped = unless_panicked(step).await;
        match stepped.unwrap_or_else(|| Err(CodedError::panicked())) {
            Ok(stepped) => stepped,
            Err(error) => (self.away(stream, Some(position), task, (error, 1)), None),
        }
    }

    /// The turn from the handler's `position`. An error is one of nobody's
    /// event: the stream waits for it to pass.
    async fn step(
        &self,
        stream: &StreamKey,
        position: u64,
        task: &Task,
    ) -> Result<Stepped<H::Answer>, CodedError> {
        let coded = |error| self.handler.coded(&error);
        if self.handler.paused(stream).await.map_err(coded)? {
            let deleted = locked(&self.mail).deleted(stream);
            // One that was handled is behind it.
            if let Some(at) = deleted.filter(|at| *at >= position) {
                let forgotten = self.handler.deleted(stream, (position, at)).await;
                forgotten.map_err(coded)?;
            }
            locked(&self.mail).let_go(stream);
            return Ok((Ended::Paused { at: position }, None));
        }
        let (next, end) = (position, position);
        if task.answered(position) {
            return Ok((Ended::At { next, end }, None));
        }
        match self.next(stream, position, task).await.map_err(coded)? {
            Read::End => {
                self.handler.nothing_waits(stream);
                Ok((Ended::At { next, end }, None))
            }
            Read::Book(book, seen) => self.hand(stream, position, task, (book, seen)).await,
        }
    }

    /// What follows the handler's `position`: the events missing before the
    /// first that waits, read, then those that wait, as many as it takes at
    /// once.
    async fn next(
        &self,
        stream: &StreamKey,
        position: u64,
        task: &Task,
    ) -> Result<Read, StoreError> {
        let most = match self.handler.takes_books() && !task.only() {
            true => PAGE,
            false => 1,
        };
        let first = locked(&self.mail).waiting(stream, position);
        let missing = match first {
            Some(first) => first > position,
            None => task.told > position,
        };
        let (mut book, mut seen) = (Pages::from(position), 0);
        if missing {
            let traces = task.traces(locked(&self.mail).causes(stream));
            book.missed = self.handler.missed(stream, position, traces.of(position));
        }
        if missing || task.look {
            let span = match first {
                Some(first) if missing => most.min(first - position),
                _ => most,
            };
            let read = self.events.book(stream, position, span, task.told);
            let mut missed = std::mem::take(&mut book.missed);
            match missed.reading(read).await? {
                Read::Book(read, end) => (book, seen) = (Pages { missed, ..read }, end),
                Read::End => {}
            }
        }
        let room = (most as usize).saturating_sub(book.pages.len());
        let came = locked(&self.mail).run(stream, book.next, room);
        book.add(came);
        if book.pages.is_empty() {
            return Ok(Read::End);
        }
        let seen = seen.max(book.next);
        Ok(Read::Book(book, seen))
    }

    /// Give the handler `pages`, from its position on, of a stream `seen` to go
    /// on to there. What it was told of goes no further into what a failure is
    /// said to be of: a teller may name a head past the stream's.
    async fn hand(
        &self,
        stream: &StreamKey,
        position: u64,
        task: &Task,
        (book, seen): (Pages, u64),
    ) -> Result<Stepped<H::Answer>, CodedError> {
        let Pages {
            pages,
            next: whole,
            read,
            missed,
        } = book;
        let first = pages.first().map_or(position, EventPage::plain_sequence);
        let handed = locked(&self.mail).handing(stream, position, first..whole);
        let brokered = locked(&self.mail).is_brokered();
        let (came, writing, deleted) = locked(&self.mail).steps(stream);
        let seen = seen.max(came);
        let end = task.told.max(seen);
        let book = Book {
            traces: task.traces(locked(&self.mail).causes(stream)),
            step: missed.step,
            stream: stream.clone(),
            pages,
            position,
            next: whole,
            end: if task.only() { whole } else { end },
            cancellation: task.cancellation.clone(),
            writing,
            deleted,
            again: read || handed,
            read,
            brokered,
            behind: false,
            waited: task.failures > 0,
            caught_up: (task.asked.as_ref()).is_some_and(|asked| asked.only && !asked.goes_on),
        };
        match self.handler.handle(book).await {
            Handled::To { next, answer } if next > position && next <= whole => {
                Ok((Ended::At { next, end }, Some(answer)))
            }
            // It names no event of its book, or one past it.
            Handled::To { .. } => Err(CodedError::unhandled()),
            // Again, at once, and the event from the store: it may be gone from
            // there, and given again from memory it would be refused again.
            Handled::Moved => {
                locked(&self.mail).passed(stream, position + 1);
                let next = position;
                Ok((Ended::At { next, end }, None))
            }
            Handled::Away(error, tries) => {
                let at = (Some(position), Some(first));
                Ok((self.held(stream, at, task, (error, tries, false)), None))
            }
            Handled::NeedAway(error, tries) => {
                let at = (Some(position), Some(first));
                Ok((self.held(stream, at, task, (error, tries, true)), None))
            }
            Handled::Elsewhere(error, left) => {
                let usual = self.retry.after(task.failures, self.time.draw());
                let after = match left > SignedDuration::ZERO {
                    true => usual.min(left),
                    false => usual,
                };
                let at = Some(position);
                // The other copy is at this stream alone.
                let alone = true;
                let away = Ended::Away {
                    at,
                    after,
                    alone,
                    elsewhere: true,
                    error,
                };
                Ok((away, None))
            }
            Handled::Stopped(error) => {
                let let_go = position..seen.max(locked(&self.mail).let_go(stream));
                Ok((Ended::Stopped { let_go, error }, None))
            }
        }
    }

    /// The attempt failed for `error`, met at each of its `tries`, the handler
    /// at `position` on the stream as far as is known. The stream is held, for
    /// whatever it is owed, and the host hears of it.
    fn away(
        &self,
        stream: &StreamKey,
        position: Option<u64>,
        task: &Task,
        (error, tries): (CodedError, u32),
    ) -> Ended {
        self.held(stream, (position, position), task, (error, tries, false))
    }

    /// [`Reader::away`], the handler's position `at`, met at the event `next`: past it
    /// where a delete took those between. `alone`, it is what that event alone needs.
    fn held(
        &self,
        stream: &StreamKey,
        (at, next): (Option<u64>, Option<u64>),
        task: &Task,
        (error, tries, alone): (CodedError, u32, bool),
    ) -> Ended {
        let failed = task.failures.saturating_add(tries);
        self.handler.held(stream, next, &error, failed);
        let after = self.retry.after(task.failures, self.time.draw());
        Ended::Away {
            at,
            after,
            alone,
            elsewhere: false,
            error,
        }
    }

    /// What runs next on `stream`, owed up to `head`, whose turn `ended` so: nothing, where
    /// another copy is at it, or is to be brought it, and this one leaves.
    fn outcome(&self, stream: &StreamKey, head: u64, ended: &Ended) -> Outcome {
        let mut mail = locked(&self.mail);
        let is_anothers = match ended {
            Ended::Away { elsewhere, .. } => *elsewhere || mail.is_brought(stream, head),
            _ => false,
        };
        match is_anothers && mail.leaves_to_another(stream) {
            true => Outcome::Parked,
            false => ended.outcome(),
        }
    }

    /// The event that an operator `asked` for, given alone to a handler that went on past
    /// it: how that ended. None, the handler left none behind there.
    async fn behind(&self, stream: &StreamKey, asked: &Through) -> Option<Called<H::Answer>> {
        let sequence = asked.head.saturating_sub(1);
        let away = |error| Turned::Away(self.handler.coded(&error));
        let ended = |turned| {
            let answer = None;
            Some(Called { turned, answer })
        };
        loop {
            match self.handler.left_behind(stream, sequence).await {
                Ok(true) => {}
                Ok(false) => return None,
                Err(error) => return ended(away(error)),
            }
            match self.handler.paused(stream).await {
                Ok(false) => {}
                Ok(true) => return ended(Turned::Paused),
                Err(error) => return ended(away(error)),
            }
            let book = match self.left(stream, sequence, asked).await {
                Ok(Some(book)) => book,
                Ok(None) => return None,
                Err(error) => return ended(away(error)),
            };
            return match self.handler.handle(book).await {
                Handled::To { answer, .. } => Some(Called {
                    turned: Turned::To { next: asked.head },
                    answer: Some(answer),
                }),
                Handled::Moved => continue,
                Handled::Away(error, _) => ended(Turned::Away(error)),
                Handled::NeedAway(error, _) | Handled::Elsewhere(error, _) => {
                    ended(Turned::NeedAway(error))
                }
                Handled::Stopped(error) => ended(Turned::Stopped(error)),
            };
        }
    }

    /// The book of the one event of `stream` at `sequence`, which the handler left
    /// behind; none, it was deleted.
    async fn left(
        &self,
        stream: &StreamKey,
        sequence: u64,
        asked: &Through,
    ) -> Result<Option<Book>, StoreError> {
        let traces = Traces {
            asked: asked.trace.clone(),
            told: Causes::default(),
        };
        let mut missed = (self.handler).missed(stream, sequence, traces.of(sequence));
        let read = self.events.book(stream, sequence, 1, asked.head);
        let pages = match missed.reading(read).await? {
            Read::Book(read, _) => read.pages,
            Read::End => return Ok(None),
        };
        if pages.first().map(EventPage::plain_sequence) != Some(sequence) {
            return Ok(None);
        }
        let brokered = locked(&self.mail).is_brokered();
        let (_, writing, deleted) = locked(&self.mail).steps(stream);
        Ok(Some(Book {
            traces,
            step: missed.step,
            stream: stream.clone(),
            pages,
            position: sequence,
            next: asked.head,
            end: asked.head,
            cancellation: Cancellation::default(),
            writing,
            deleted,
            again: true,
            read: true,
            brokered,
            behind: true,
            waited: true,
            caught_up: false,
        }))
    }

    /// The turn of `stream`, owed up to `head`, begun: what ends it.
    fn begin<'a>(&'a self, stream: &'a StreamKey, head: u64) -> Turn<'a, H> {
        locked(&self.mail).begin(stream, head);
        Turn {
            handler: &*self.handler,
            mail: &self.mail,
            time: &*self.time,
            stream,
            later: self.retry.longest(self.time.draw()),
            ended: None,
        }
    }

    /// [`begin`](Self::begin) for what `stream` is `behind`; none, where that is
    /// another copy's by now.
    fn begin_owed<'a>(&'a self, stream: &'a StreamKey, behind: &Behind) -> Option<Turn<'a, H>> {
        let turn = self.begin(stream, behind.head);
        // Asked once it is begun: from then on it is not left.
        let is_left = locked(&self.mail).is_left(stream, behind.head);
        (!is_left).then_some(turn)
    }

    /// Turns of `stream` until what its `task` asks is handled, or one ends
    /// otherwise; an operator's is one turn.
    async fn through(&self, stream: &StreamKey, task: &Task) -> Stepped<H::Answer> {
        let mut answered = None;
        let mut known = 0;
        loop {
            let (mut ended, answer) = self.turn(stream, task).await;
            answered = answer.or(answered);
            if let Ended::At { next, end } = &mut ended {
                // A later turn may have looked at less, or not at all.
                known = known.max(*end);
                *end = known;
                if !task.only() && !task.answered(*next) {
                    continue;
                }
            }
            return (ended, answered);
        }
    }
}

/// How many attempts in a row had failed when `hold` was made.
fn failures(hold: Option<Hold>) -> u32 {
    hold.map_or(0, |hold| hold.failures)
}

impl<H: Handler, S: EventRead + 'static> Step for Reader<H, S> {
    type Request = Through;
    type Response = Called<H::Answer>;

    /// A malformed stream has no entry: no store tells of one.
    fn wants(&self, stream: &Cover) -> bool {
        StreamKey::try_from(stream).is_ok() && self.handler.wants(stream)
    }

    fn told(&self, touched: &Touched) {
        if let Ok(stream) = StreamKey::try_from(&touched.stream) {
            locked(&self.mail).told(&stream, touched);
        }
    }

    /// An event that is new has the stream tried at once ([`Roots::wakes`]). What another
    /// copy has, or the broker, is waited for no longer ([`Hub::leave`](super::Hub::leave)).
    // @spec BUS-FEED-006
    fn ends_hold(&self, touched: &Touched) -> bool {
        let Ok(stream) = StreamKey::try_from(&touched.stream) else {
            return false;
        };
        let mail = locked(&self.mail);
        mail.has_left(&stream) || mail.wakes(&stream, touched.head)
    }

    fn hand(&self, behind: Behind) -> BoxFuture<'_, Outcome> {
        Box::pin(async move {
            let Ok(stream) = StreamKey::try_from(&behind.stream) else {
                return Outcome::Parked;
            };
            let Some(mut turn) = self.begin_owed(&stream, &behind) else {
                return Outcome::Parked;
            };
            let task = Task {
                asked: None,
                told: behind.head,
                look: behind.look,
                failures: failures(behind.hold),
                // Nobody waits for it, so nobody leaves.
                cancellation: Cancellation::default(),
            };
            let (ended, _) = self.turn(&stream, &task).await;
            self.outcome(&stream, task.told, turn.ended.insert(ended))
        })
    }

    fn call(&self, asked: Asked<Through>) -> BoxFuture<'_, Answered<Called<H::Answer>>> {
        Box::pin(async move {
            let Asked {
                stream,
                request,
                head,
                look,
                hold,
                cancellation,
                ..
            } = asked;
            let stream = match StreamKey::try_from(&stream) {
                Ok(stream) => stream,
                Err(malformed) => {
                    return Answered {
                        answer: Err(self.handler.coded(&malformed)),
                        outcome: None,
                    }
                }
            };
            let told = head.max(request.head);
            let mut turn = self.begin(&stream, told);
            let held = hold.is_some();
            if request.only {
                // An operator who leaves has the event in hand finished.
                cancellation.close();
            }
            let task = Task {
                asked: Some(request.clone()),
                told,
                // How far the stream goes, only the store says.
                look: look || request.goes_on,
                failures: failures(hold),
                cancellation,
            };
            let (ended, answer) = self.through(&stream, &task).await;
            if let (true, Ended::At { end, .. }) = (request.goes_on, &ended) {
                // The end is that of the operator's trace and of nothing else. Where the
                // store cannot say it, the events that follow are handled all the same,
                // in traces of their own; and a store that is away fails the read of
                // them, which is told of.
                let end = match request.trace {
                    Some(_) => self.events.goes_to(&stream).await.unwrap_or(*end),
                    None => *end,
                };
                locked(&self.mail).goes_on(&stream, end, request.trace.clone());
            }
            let ended = turn.ended.insert(ended);
            let turned = ended.turned(request.head);
            // One that found its events handled learned nothing of the rest,
            // nor of what holds it; and for an operator's nothing is owed, but
            // behind an event that he put back. But a held stream is owed already, and
            // nothing holds it once an event of it is handled.
            let as_it_was = match ended {
                Ended::At { next, .. } => {
                    answer.is_none() || (!held && request.owes_nothing(*next))
                }
                _ => false,
            };
            let outcome = (!as_it_was).then(|| self.outcome(&stream, task.told, ended));
            let is_past = answer.is_none() && matches!(turned, Turned::To { .. });
            let behind = match request.goes_on && is_past {
                true => {
                    let behind = Box::pin(self.behind(&stream, &request));
                    unless_panicked(behind).await.unwrap_or_else(|| {
                        let turned = Turned::Away(CodedError::panicked());
                        let answer = None;
                        Some(Called { turned, answer })
                    })
                }
                false => None,
            };
            Answered {
                answer: Ok(behind.unwrap_or(Called { turned, answer })),
                outcome,
            }
        })
    }

    /// Whoever waits for events tells of them, but an operator.
    fn owes(&self, asked: &Through) -> Option<u64> {
        (!asked.only).then_some(asked.head)
    }

    /// The one round of tries is the answer of everybody who asked for an event
    /// that was let go with it, and whoever asked for less has it handled ([`Ended::turned`]).
    /// But an operator puts a dead letter back to have its event tried after he asked
    /// ([`Hub::put_back`](super::Hub::put_back)).
    fn stopped(
        &self,
        &Through { head, goes_on, .. }: &Through,
        let_go: &Range<u64>,
        error: &CodedError,
    ) -> Option<Called<H::Answer>> {
        if goes_on {
            return None;
        }
        let turned = match head <= let_go.start {
            true => Turned::To { next: let_go.start },
            false => Turned::Stopped(error.clone()),
        };
        (head <= let_go.end).then_some(Called {
            turned,
            answer: None,
        })
    }

    /// A message is kept before the stream is told of for it, so one that this
    /// does not find is told of after.
    fn awaited(&self, stream: &Cover, let_go: &Range<u64>) -> bool {
        let stream = StreamKey::try_from(stream);
        stream.is_ok_and(|stream| locked(&self.mail).stopped(&stream, let_go))
    }
}
