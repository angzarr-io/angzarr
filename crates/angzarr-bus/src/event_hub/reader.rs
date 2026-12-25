//! [`Reader`]: one turn of one stream, from the read of the handler's
//! position to the answers of the messages that waited for it.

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

/// What a call asks: the events of its stream below this sequence.
#[derive(Clone, Copy, Debug)]
pub(super) struct Through(pub(super) u64);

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
    /// It ends once the events below this are handled, and begins nothing past
    /// it: whoever commits more tells of it.
    through: u64,
    /// The highest head the stream was told of, by whomever: what is past the
    /// turn's end is owed still.
    told: u64,
    /// How many attempts in a row have failed before this one.
    failures: u32,
    /// The instant its caller stops waiting; none, nobody waits.
    deadline: Option<UnixTime>,
    /// Closed before the step writes anything.
    cancellation: Cancellation,
}

impl Task {
    /// The handler is at `next`, and nothing holds it there.
    fn at(&self, next: u64) -> Ended {
        let more = next < self.told;
        Ended::At { next, more }
    }
}

/// How a turn ended, in the store and for what runs next.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Ended {
    /// The position is `next`, and nothing holds the stream. `more`: it was
    /// told of something past it.
    At { next: u64, more: bool },
    /// The handler gave the event up, its letter kept, for this. The stream had
    /// events up to `seen`.
    Stopped { seen: u64, error: CodedError },
    /// The handler is paused there.
    Paused,
    /// Nothing of it is in the store. It is tried again after this.
    Away { after: Duration, error: CodedError },
}

impl Ended {
    /// What it leaves of a stream `told` to have events up to there.
    fn outcome(&self, told: u64) -> Outcome {
        match self.clone() {
            Ended::At { next, more } => Outcome::At { next, more },
            Ended::Stopped { seen, error } => Outcome::Stopped { seen, error },
            Ended::Paused => Outcome::Parked,
            Ended::Away { after, error } => Outcome::Held {
                after,
                error,
                head: told,
            },
        }
    }

    /// How it is told to who asked.
    pub(super) fn turned(&self) -> Turned {
        match self.clone() {
            Ended::At { next, .. } => Turned::To { next },
            Ended::Stopped { error, .. } => Turned::Stopped(error),
            Ended::Paused => Turned::Paused,
            Ended::Away { error, .. } => Turned::Away(error),
        }
    }

    /// What the messages it settles are answered.
    pub(super) fn answer(&self) -> Answer {
        match self {
            Ended::Away { after, .. } => Answer::Again(*after),
            Ended::At { .. } | Ended::Stopped { .. } | Ended::Paused => Answer::Done,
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
            return Ok((Ended::Paused, None));
        }
        if position >= task.through {
            return Ok((task.at(position), None));
        }
        // A purge may have deleted the event since the message was sent.
        let carried =
            page.filter(|page| !cfg!(feature = "purge") && page.plain_sequence() == position);
        let many = self.handler.takes_books();
        let read = match carried {
            Some(page) => self.events.carried(stream, page),
            None => {
                let read = self.events.book(stream, position, many).await;
                read.map_err(coded)?
            }
        };
        match read {
            Read::Missing(sequence) => Err(missing(sequence)),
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
        let Pages { pages, next, seen } = pages;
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
                Ok((task.at(next), Some(answer)))
            }
            // It names no event of its book, or one past it.
            Handled::To { .. } => Err(CodedError::unhandled()),
            // Read again, at once.
            Handled::Moved => Ok((task.at(position), None)),
            Handled::Away(error, tries) => {
                let ended = self.away(stream, Some(position), task, (error, tries));
                Ok((ended, None))
            }
            Handled::Stopped(error) => Ok((Ended::Stopped { seen, error }, None)),
        }
    }

    /// The stream is held for `error`, met at each of this attempt's `tries`,
    /// the handler at `position` on it as far as is known.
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
        Ended::Away { after, error }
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

    /// All that `stream` has, which was told of at no known head: its turns
    /// until the end that the store says now. One that fails is looked at
    /// again.
    async fn look(&self, stream: &StreamKey, task: &Task) -> Ended {
        match self.events.end(stream).await {
            Ok(end) => {
                let task = Task {
                    through: end,
                    told: end,
                    ..task.clone()
                };
                self.through(stream, &task, None).await.0
            }
            Err(error) => {
                let error = self.handler.coded(&error);
                self.away(stream, None, task, (error, 1))
            }
        }
    }

    /// Turns of `stream` until its `task` is done, or one ends otherwise.
    async fn through(
        &self,
        stream: &StreamKey,
        task: &Task,
        mut page: Option<EventPage>,
    ) -> Stepped<H::Answer> {
        let mut answered = None;
        loop {
            let (ended, answer) = self.turn(stream, task, page.take()).await;
            answered = answer.or(answered);
            match ended {
                Ended::At { next, more: true } if next < task.through => {}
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
            let task = Task {
                through: behind.head,
                told: behind.head,
                failures: failures(behind.hold),
                deadline: None,
                // Nobody waits for it, so nobody leaves.
                cancellation: Cancellation::default(),
            };
            let ended = match task.told {
                0 => self.look(&stream, &task).await,
                _ => self.turn(&stream, &task, page).await.0,
            };
            turn.ended.insert(ended).outcome(task.told)
        })
    }

    fn call(&self, asked: Asked<Through>) -> BoxFuture<'_, Answered<Called<H::Answer>>> {
        Box::pin(async move {
            let Asked {
                stream,
                request: Through(through),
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
            let (page, mut turn) = self.begin(&stream);
            let task = Task {
                through,
                told: head.max(through),
                failures: failures(hold),
                deadline,
                cancellation,
            };
            let (ended, answer) = self.through(&stream, &task, page).await;
            let ended = turn.ended.insert(ended);
            let turned = ended.turned();
            // One that found its events handled learned nothing of the rest,
            // nor of what holds it.
            let untouched = answer.is_none() && matches!(ended, Ended::At { more: true, .. });
            let outcome = (!untouched).then(|| ended.outcome(task.told));
            Answered {
                answer: Ok(Called { turned, answer }),
                outcome,
            }
        })
    }

    /// The one round of tries is the answer of everybody who asked for an event
    /// it saw.
    fn stopped(
        &self,
        &Through(head): &Through,
        seen: u64,
        error: &CodedError,
    ) -> Option<Called<H::Answer>> {
        (head <= seen).then(|| Called {
            turned: Turned::Stopped(error.clone()),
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
