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

use angzarr_ports::{BoxFuture, EventRead, MaybeSend, StoreError, Time, Touched, UnixTime};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{reason_args, Cover};
use angzarr_proto::CodedError;

use super::events::{Pages, Read, PAGE};
use super::roots::Roots;
use super::MISSING;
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
#[derive(Clone, Copy, Debug)]
pub(super) struct Through {
    pub(super) head: u64,
    /// The next of these and no more ([`Hub::backfill`](super::Hub::backfill)):
    /// the call tells nobody of its stream, so nothing is owed for it.
    pub(super) only: bool,
}

/// An instance has the stream until this is ended. Dropped before, by a caller
/// that left or an executor that drops the task, the messages wait for the
/// stream's next turn.
struct Turn<'a> {
    mail: &'a Mail,
    stream: &'a StreamKey,
    /// How it ended; none until it has.
    ended: Option<Ended>,
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let (heard, answered) = {
            let mut mail = locked(self.mail);
            let Some(ended) = &self.ended else {
                mail.dropped(self.stream);
                return;
            };
            (mail.heard(self.stream, ended), mail.end(self.stream, ended))
        };
        let answer = self.ended.as_ref().map_or(Answer::Done, Ended::answer);
        // Outside the lock: a task is woken by each.
        (answered.into_iter()).for_each(|ticket| ticket.give(answer));
        for (caller, turned) in heard {
            // Refused only when the caller has left.
            let _ = caller.send(turned);
        }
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
    /// The instant its caller stops waiting; none, nobody waits.
    deadline: Option<UnixTime>,
    /// Closed before the step writes anything.
    cancellation: Cancellation,
}

impl Task {
    /// Whether it is an operator's, who asks for no more than he waits for.
    fn only(&self) -> bool {
        self.asked.is_some_and(|asked| asked.only)
    }

    /// Whether a handler at `position` has handled what the call asks.
    fn answered(&self, position: u64) -> bool {
        self.asked.is_some_and(|asked| position >= asked.head)
    }
}

/// How a turn ended, in the store and for what runs next.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Ended {
    /// The position is `next`, and nothing holds the stream, which goes on to
    /// `end` as far as was told or read. No `end`: nothing asked or told of was
    /// beyond it, and nobody looked whether there is more.
    At { next: u64, end: Option<u64> },
    /// The handler gave the first of the events `saw` up, its letter kept, for
    /// this. They are all the stream had from its position on, as far as was
    /// read or had come. Every event told of before the letter's write began, below
    /// `let_go`, was let go with them.
    Stopped {
        saw: Range<u64>,
        let_go: u64,
        error: CodedError,
    },
    /// The handler is paused, its position `at`.
    Paused { at: u64 },
    /// Nothing of it is in the store. It is tried again after this. The
    /// position is `at`, where it could be read.
    Away {
        at: Option<u64>,
        after: Duration,
        error: CodedError,
    },
}

impl Ended {
    fn outcome(&self) -> Outcome {
        match self.clone() {
            Ended::At { next, end } => Outcome::At {
                next,
                end: end.unwrap_or(next),
            },
            Ended::Stopped { saw, let_go, error } => Outcome::Stopped { saw, let_go, error },
            Ended::Paused { .. } => Outcome::Parked,
            Ended::Away { after, error, .. } => Outcome::Held { after, error },
        }
    }

    /// How it is told to whoever asked for the events below `head`, by a call
    /// or not: where the handler is past them they are handled, and what met it
    /// at a later one is not theirs.
    pub(super) fn turned(&self, head: u64) -> Turned {
        let (at, met) = match self.clone() {
            Ended::At { next, .. } => return Turned::To { next },
            Ended::Stopped { saw, error, .. } => (Some(saw.start), Turned::Stopped(error)),
            Ended::Paused { at } => (Some(at), Turned::Paused),
            Ended::Away { at, error, .. } => (at, Turned::Away(error)),
        };
        match at {
            Some(next) if head <= next => Turned::To { next },
            _ => met,
        }
    }

    /// What the messages it settles are answered.
    pub(super) fn answer(&self) -> Answer {
        match self {
            Ended::Away { after, .. } => Answer::Again(*after),
            Ended::At { .. } | Ended::Stopped { .. } | Ended::Paused { .. } => Answer::Done,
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
            locked(&self.mail).let_go(stream);
            return Ok((Ended::Paused { at: position }, None));
        }
        let at = |end| {
            let next = position;
            Ok((Ended::At { next, end }, None))
        };
        if task.answered(position) {
            return at(None);
        }
        match self.next(stream, position, task).await.map_err(coded)? {
            Read::Missing(sequence) => Err(missing(sequence)),
            Read::End => at(Some(position)),
            Read::Unasked => at(None),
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
        let (first, whole) = locked(&self.mail).waiting(stream, position);
        let missing = match first {
            Some(first) => first > position,
            None => task.told > position,
        };
        let (mut book, mut seen) = (Pages::from(position), 0);
        let asks = missing || task.look || whole;
        if asks {
            let span = match first {
                Some(first) if missing => most.min(first - position),
                _ => most,
            };
            match self.events.book(stream, position, span, task.told).await? {
                Read::Book(read, end) => (book, seen) = (read, end),
                Read::End | Read::Unasked => {}
                Read::Missing(sequence) => return Ok(Read::Missing(sequence)),
            }
        }
        let room = (most as usize).saturating_sub(book.pages.len());
        let came = locked(&self.mail).run(stream, book.next, room);
        self.events.add(stream, &mut book, came);
        if book.pages.is_empty() {
            return Ok(match asks {
                true => Read::End,
                false => Read::Unasked,
            });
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
        (Pages { pages, next: whole }, seen): (Pages, u64),
    ) -> Result<Stepped<H::Answer>, CodedError> {
        let (came, writing) = locked(&self.mail).steps(stream);
        let seen = seen.max(came);
        let end = Some(task.told.max(seen));
        let book = Book {
            stream: stream.clone(),
            pages,
            position,
            next: whole,
            deadline: task.deadline,
            cancellation: task.cancellation.clone(),
            writing,
        };
        match self.handler.handle(book).await {
            Handled::To { next, answer } if next > position && next <= whole => {
                Ok((Ended::At { next, end }, Some(answer)))
            }
            // It names no event of its book, or one past it.
            Handled::To { .. } => Err(CodedError::unhandled()),
            // Again, at once, and from the store: what it was given may be gone
            // from there, and given again it would be refused again.
            Handled::Moved => {
                locked(&self.mail).let_go(stream);
                let next = position;
                Ok((Ended::At { next, end }, None))
            }
            Handled::Away(error, tries) => {
                let ended = self.away(stream, Some(position), task, (error, tries));
                Ok((ended, None))
            }
            Handled::Stopped(error) => {
                let let_go = seen.max(locked(&self.mail).let_go(stream));
                let saw = position..seen;
                Ok((Ended::Stopped { saw, let_go, error }, None))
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
        let failed = task.failures.saturating_add(tries);
        self.handler.held(stream, position, &error, failed);
        let after = self.retry.after(task.failures, self.time.draw());
        Ended::Away {
            at: position,
            after,
            error,
        }
    }

    /// `stream`'s turn, begun: what ends it.
    fn begin<'a>(&'a self, stream: &'a StreamKey) -> Turn<'a> {
        locked(&self.mail).begin(stream);
        Turn {
            mail: &self.mail,
            stream,
            ended: None,
        }
    }

    /// Turns of `stream` until what its `task` asks is handled, or one ends
    /// otherwise; an operator's is one turn.
    async fn through(&self, stream: &StreamKey, task: &Task) -> Stepped<H::Answer> {
        let mut answered = None;
        let mut known = None;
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

/// The event at `sequence` is lost, or not there yet.
fn missing(sequence: u64) -> CodedError {
    let sequence = (reason_args::SEQUENCE.to_string(), sequence.to_string());
    CodedError::new(Code::DataLoss, MISSING, [sequence])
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

    fn hand(&self, behind: Behind) -> BoxFuture<'_, Outcome> {
        Box::pin(async move {
            let Ok(stream) = StreamKey::try_from(&behind.stream) else {
                return Outcome::Parked;
            };
            let mut turn = self.begin(&stream);
            let task = Task {
                asked: None,
                told: behind.head,
                look: behind.look,
                failures: failures(behind.hold),
                deadline: None,
                // Nobody waits for it, so nobody leaves.
                cancellation: Cancellation::default(),
            };
            let (ended, _) = self.turn(&stream, &task).await;
            turn.ended.insert(ended).outcome()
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
                deadline,
                cancellation,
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
            let mut turn = self.begin(&stream);
            if request.only {
                // An operator who leaves has the event in hand finished.
                cancellation.close();
            }
            let task = Task {
                asked: Some(request),
                told: head.max(request.head),
                look,
                failures: failures(hold),
                deadline,
                cancellation,
            };
            let (ended, answer) = self.through(&stream, &task).await;
            let ended = turn.ended.insert(ended);
            let turned = ended.turned(request.head);
            // One that found its events handled learned nothing of the rest,
            // nor of what holds it; and for an operator's nothing is owed.
            let as_it_was = matches!(ended, Ended::At { .. }) && (request.only || answer.is_none());
            let outcome = (!as_it_was).then(|| ended.outcome());
            Answered {
                answer: Ok(Called { turned, answer }),
                outcome,
            }
        })
    }

    /// Whoever waits for events tells of them, but an operator.
    fn owes(&self, asked: &Through) -> Option<u64> {
        (!asked.only).then_some(asked.head)
    }

    /// The one round of tries is the answer of everybody who asked for an event
    /// it saw, and whoever asked for less has it handled ([`Ended::turned`]).
    fn stopped(
        &self,
        &Through { head, .. }: &Through,
        saw: &Range<u64>,
        error: &CodedError,
    ) -> Option<Called<H::Answer>> {
        let turned = match head <= saw.start {
            true => Turned::To { next: saw.start },
            false => Turned::Stopped(error.clone()),
        };
        (head <= saw.end).then_some(Called {
            turned,
            answer: None,
        })
    }

    /// A message is kept before the stream is told of for it, so one that this
    /// does not find is told of after.
    fn awaited(&self, stream: &Cover) -> bool {
        let stream = StreamKey::try_from(stream);
        stream.is_ok_and(|stream| locked(&self.mail).awaited(&stream))
    }
}
