//! [`Reader`]: one turn of one stream, from the read of the handler's
//! position to the answers of the messages that waited for it.

use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use angzarr_ports::{BoxFuture, EventRead, MaybeSend, Time, UnixTime};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{reason_args, Cover, EventPage};
use angzarr_proto::CodedError;

use super::events::{Pages, Read};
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

/// The messages that wait, as the instances and the attachments share them.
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
    /// The position is `next`, and nothing holds the stream. `more`: there is
    /// something past it, or may be.
    At { next: u64, more: bool },
    /// The handler gave the first of the events `saw` up, its letter kept, for
    /// this. They are all the stream had from its position on.
    Stopped { saw: Range<u64>, error: CodedError },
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
            Ended::At { next, more } => Outcome::At { next, more },
            Ended::Stopped { saw, error } => Outcome::Stopped { saw, error },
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
            Ended::Stopped { saw, error } => (Some(saw.start), Turned::Stopped(error)),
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
    /// One turn. `page` is the event a message carried, if one is kept.
    async fn turn(
        &self,
        stream: &StreamKey,
        task: &Task,
        page: Option<EventPage>,
    ) -> Stepped<H::Answer> {
        let position = match self.positions.position(stream).await {
            Ok(position) => position,
            Err(error) => {
                let error = self.handler.coded(&error);
                return (self.away(stream, None, task, (error, 1)), None);
            }
        };
        let step = Box::pin(self.step(stream, position, task, page));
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
        page: Option<EventPage>,
    ) -> Result<Stepped<H::Answer>, CodedError> {
        let coded = |error| self.handler.coded(&error);
        if self.handler.paused(stream).await.map_err(coded)? {
            return Ok((Ended::Paused { at: position }, None));
        }
        if task.answered(position) {
            // Whether there is more was not looked at.
            let (next, more) = (position, true);
            return Ok((Ended::At { next, more }, None));
        }
        // A purge may have deleted the event since the message was sent.
        let carried =
            page.filter(|page| !cfg!(feature = "purge") && page.plain_sequence() == position);
        let many = self.handler.takes_books() && !task.only();
        let read = match carried {
            Some(page) => self.events.carried(stream, page, task.told),
            None => {
                let read = self.events.book(stream, position, many, task.told).await;
                read.map_err(coded)?
            }
        };
        match read {
            Read::Missing(sequence) => Err(missing(sequence)),
            Read::End => {
                let (next, more) = (position, false);
                Ok((Ended::At { next, more }, None))
            }
            Read::Book(pages) => self.hand(stream, position, task, pages).await,
        }
    }

    /// Give the handler `pages`, from its position on.
    async fn hand(
        &self,
        stream: &StreamKey,
        position: u64,
        task: &Task,
        pages: Pages,
    ) -> Result<Stepped<H::Answer>, CodedError> {
        let Pages {
            pages,
            next,
            end,
            seen,
        } = pages;
        let whole = next;
        let book = Book {
            stream: stream.clone(),
            pages,
            position,
            next,
            deadline: task.deadline,
            cancellation: task.cancellation.clone(),
        };
        match self.handler.handle(book).await {
            Handled::To { next, answer } if next > position && next <= whole => {
                let more = next < end;
                Ok((Ended::At { next, more }, Some(answer)))
            }
            // It names no event of its book, or one past it.
            Handled::To { .. } => Err(CodedError::unhandled()),
            // Read again, at once.
            Handled::Moved => {
                let (next, more) = (position, true);
                Ok((Ended::At { next, more }, None))
            }
            Handled::Away(error, tries) => {
                let ended = self.away(stream, Some(position), task, (error, tries));
                Ok((ended, None))
            }
            Handled::Stopped(error) => {
                let saw = position..seen;
                Ok((Ended::Stopped { saw, error }, None))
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

    /// `stream`'s turn, begun: the event a message carried, if one is kept,
    /// and what ends it.
    fn begin<'a>(&'a self, stream: &'a StreamKey) -> (Option<EventPage>, Turn<'a>) {
        let page = locked(&self.mail).begin(stream);
        let turn = Turn {
            mail: &self.mail,
            stream,
            ended: None,
        };
        (page, turn)
    }

    /// Turns of `stream` until what its `task` asks is handled, or one ends
    /// otherwise; an operator's is one turn. Each reads the store, for whoever
    /// asks is owed the rest too.
    async fn through(&self, stream: &StreamKey, task: &Task) -> Stepped<H::Answer> {
        let mut answered = None;
        loop {
            let (ended, answer) = self.turn(stream, task, None).await;
            answered = answer.or(answered);
            match ended {
                Ended::At { next, .. } if !task.only() && !task.answered(next) => {}
                _ => return (ended, answered),
            }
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

    fn hand(&self, behind: Behind) -> BoxFuture<'_, Outcome> {
        Box::pin(async move {
            let Ok(stream) = StreamKey::try_from(&behind.stream) else {
                return Outcome::Parked;
            };
            let (page, mut turn) = self.begin(&stream);
            // One that was held may be owed more than its messages told of.
            let page = page.filter(|_| behind.hold.is_none());
            let task = Task {
                asked: None,
                told: behind.head,
                failures: failures(behind.hold),
                deadline: None,
                // Nobody waits for it, so nobody leaves.
                cancellation: Cancellation::default(),
            };
            let (ended, _) = self.turn(&stream, &task, page).await;
            turn.ended.insert(ended).outcome()
        })
    }

    fn call(&self, asked: Asked<Through>) -> BoxFuture<'_, Answered<Called<H::Answer>>> {
        Box::pin(async move {
            let Asked {
                stream,
                request,
                head,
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
            let (_, mut turn) = self.begin(&stream);
            if request.only {
                // An operator who leaves has the event in hand finished.
                cancellation.close();
            }
            let task = Task {
                asked: Some(request),
                told: head.max(request.head),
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
        let (saw, error) = (saw.clone(), error.clone());
        (head <= saw.end).then(|| Called {
            turned: Ended::Stopped { saw, error }.turned(head),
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
