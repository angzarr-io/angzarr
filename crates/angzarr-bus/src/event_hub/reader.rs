//! [`Reader`]: one turn of one stream, from the read of the handler's
//! position to the answers of the messages that waited for it.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_ports::{
    BoxFuture, EventRead, Mark, MaybeSend, Position, StoreError, Time, UnixTime, Waiting,
};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{reason_args, Cover, EventPage};
use angzarr_proto::CodedError;

use super::events::{Pages, Read};
use super::roots::{Left, Roots};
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

/// The messages that wait, as the instances, the attachments and the stop
/// share them.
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
    /// Open until the turn writes something.
    cancellation: Cancellation,
    /// How it ended; none until it has.
    ended: Option<Ended>,
}

impl Turn<'_> {
    /// How the stream was left. Of a turn that did not end nobody knows,
    /// unless it had written nothing.
    fn left(&self) -> Left {
        match &self.ended {
            Some((left, _)) => *left,
            None if self.cancellation.is_closed() => Left::Moved,
            None => Left::AsItWas,
        }
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let left = self.left();
        let (heard, answered) = {
            let mut mail = locked(self.mail);
            let outcome = self.ended.as_ref().map(|(_, outcome)| outcome);
            let heard = outcome.map(|outcome| mail.heard(self.stream, outcome));
            (heard, mail.end(self.stream, left))
        };
        let answer = left.answer();
        // Outside the lock: a task is woken by each.
        (answered.into_iter()).for_each(|ticket| ticket.give(answer));
        for (caller, turned) in heard.into_iter().flatten() {
            // Refused only when the caller has left.
            let _ = caller.send(turned);
        }
    }
}

/// What a turn is given to do.
#[derive(Clone)]
struct Task {
    /// The highest head told of.
    head: u64,
    hold: Option<Hold>,
    /// The instant its caller stops waiting; none, nobody waits.
    deadline: Option<UnixTime>,
    /// Closed before the turn writes anything.
    cancellation: Cancellation,
}

/// Why a turn did not come to its end.
enum Stuck {
    /// Another copy of the handler moved the position.
    Moved,
    /// The failure, and the aggregate whose it is if not the handler's own.
    Failed(CodedError, Option<String>),
}

/// How a turn ended: in the store, and for what runs next.
type Ended = (Left, Outcome);

/// [`Ended`], and what the business code answered, if it was asked.
type Stepped<A> = (Ended, Option<A>);

/// The stream is let go until it is released: its mark stands.
const PAUSED: Ended = (Left::Marked { more: false }, Outcome::Parked);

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
            Err(error) => return (self.unread(stream, task, &error).await, None),
        };
        let step = Box::pin(self.step(stream, &position, task.clone(), page));
        let ended = unless_panicked(step).await;
        let ended = ended.unwrap_or_else(|| Err(Stuck::Failed(CodedError::panicked(), None)));
        match ended {
            Ok(ended) => ended,
            Err(Stuck::Moved) => (moved(&position), None),
            Err(Stuck::Failed(error, target)) => {
                let why = (error, target);
                (self.failed(stream, &position, task, why).await, None)
            }
        }
    }

    async fn step(
        &self,
        stream: &StreamKey,
        position: &Position,
        task: Task,
        page: Option<EventPage>,
    ) -> Result<Stepped<H::Answer>, Stuck> {
        let mut marked = position.waiting.is_some();
        if self.is_paused(stream).await? {
            // Marked before the look, the release's list has it.
            if marked {
                return Ok((PAUSED, None));
            }
            let unfinished = Some(Waiting::Unfinished);
            self.save(&task, stream, (position.next, position.next), unfinished)
                .await?;
            // The release may have listed the marks before this one was there.
            if self.is_paused(stream).await? {
                return Ok((PAUSED, None));
            }
            marked = true;
        }
        let next = position.next;
        // A purge may have deleted the event since the message was sent; and
        // of a marked stream the end has to be known.
        let carried =
            page.filter(|page| !cfg!(feature = "purge") && !marked && is_next(stream, page, next));
        let many = self.handler.takes_books();
        // A mark can say that the next event is missing. Finding nothing there
        // is then what it says, and not the stream's end.
        let missed = matches!(&position.waiting, Some(Waiting::Failed(code)) if code == MISSING);
        let told = task.head.max(next + u64::from(missed));
        let read = match carried {
            Some(page) => self.events.carried(stream, page, told),
            None => {
                let read = self.events.book(stream, next, many, told).await;
                read.map_err(|error| self.stuck(&error))?
            }
        };
        match read {
            Read::Missing(sequence) => Err(Stuck::Failed(missing(sequence), None)),
            Read::End => {
                if marked {
                    self.save(&task, stream, (next, next), None).await?;
                }
                let ended = (Left::At(next), Outcome::At { next, more: false });
                Ok((ended, None))
            }
            Read::Book(pages) => self.hand(stream, (next, marked), task, pages).await,
        }
    }

    /// Give the handler `pages`, from its position and its mark there.
    async fn hand(
        &self,
        stream: &StreamKey,
        (expected, marked): (u64, bool),
        task: Task,
        pages: Pages,
    ) -> Result<Stepped<H::Answer>, Stuck> {
        let Pages { pages, next, end } = pages;
        let handed = !pages.is_empty();
        let whole = next;
        let book = Book {
            stream: stream.clone(),
            pages,
            hold: task.hold.clone(),
            expected,
            next,
            end,
            marked,
            deadline: task.deadline,
            cancellation: task.cancellation.clone(),
        };
        let (next, answer) = if handed {
            match self.handler.handle(book).await {
                Handled::To { next, answer } if next > expected && next <= whole => {
                    (next, Some(answer))
                }
                // It names no event of its book, or one past it.
                Handled::To { .. } => return Err(Stuck::Failed(CodedError::unhandled(), None)),
                Handled::Moved => return Err(Stuck::Moved),
                Handled::Failed(error) => return Err(Stuck::Failed(error, None)),
                Handled::TargetFailed { target, error } => {
                    return Err(Stuck::Failed(error, Some(target)))
                }
                Handled::Parked => return Ok((PAUSED, None)),
            }
        } else {
            let waiting = book.mark(next).waiting;
            self.save(&task, stream, (expected, next), waiting).await?;
            (next, None)
        };
        let more = next < end;
        let left = match marked && more {
            true => Left::Marked { more },
            false => Left::At(next),
        };
        Ok(((left, Outcome::At { next, more }), answer))
    }

    /// The stream is held for `error`: nobody could say where the handler is on
    /// it. It is marked where the mark can be kept, which may be elsewhere
    /// than the position, so that the next start knows of it.
    async fn unread(&self, stream: &StreamKey, task: &Task, error: &StoreError) -> Ended {
        let error = self.handler.coded(error);
        self.handler.held(stream, None, &error);
        let failed = Some(Waiting::of(&error.key, None));
        let marked = self.save(task, stream, (0, 0), failed).await.is_ok();
        let (left, held) = self.held(task, (error, None), marked);
        // Refused, a mark that stood stands.
        (if marked { left } else { Left::AsItWas }, held)
    }

    /// The stream is held for `why`, and marked if it is not yet. A mark
    /// that stands is left: it says why, unless it said only that work is
    /// owed.
    async fn failed(
        &self,
        stream: &StreamKey,
        position: &Position,
        task: &Task,
        why: (CodedError, Option<String>),
    ) -> Ended {
        self.handler.held(stream, Some(position.next), &why.0);
        if matches!(&position.waiting, Some(waiting) if *waiting != Waiting::Unfinished) {
            return self.held(task, why, true);
        }
        let failed = Some(Waiting::of(&why.0.key, why.1.as_deref()));
        let saved = self.save(task, stream, (position.next, position.next), failed);
        match saved.await {
            Ok(()) => self.held(task, why, true),
            Err(Stuck::Moved) => moved(position),
            Err(Stuck::Failed(..)) => self.held(task, why, position.waiting.is_some()),
        }
    }

    fn held(
        &self,
        task: &Task,
        (error, target): (CodedError, Option<String>),
        marked: bool,
    ) -> Ended {
        let failures = task.hold.as_ref().map_or(0, |hold| hold.failures);
        let after = self.retry.after(failures, self.time.draw());
        let left = match marked {
            true => Left::Marked { more: true },
            false => Left::Unsaved(after),
        };
        (
            left,
            Outcome::Held {
                after,
                error,
                target,
            },
        )
    }

    async fn is_paused(&self, stream: &StreamKey) -> Result<bool, Stuck> {
        let paused = self.handler.paused(stream).await;
        paused.map_err(|error| self.stuck(&error))
    }

    /// The hub's own write in `task`'s turn: the position on `stream` from
    /// `expected` to `next`, saying `waiting`.
    async fn save(
        &self,
        task: &Task,
        stream: &StreamKey,
        (expected, next): (u64, u64),
        waiting: Option<Waiting>,
    ) -> Result<(), Stuck> {
        task.cancellation.close();
        let marks = [Mark {
            stream: stream.at(),
            expected,
            next,
            waiting,
        }];
        let saved = self.positions.save(&marks).await;
        saved.map_err(|error| self.stuck(&error))
    }

    fn stuck(&self, error: &StoreError) -> Stuck {
        match error.first() {
            StoreError::PositionMoved { .. } => Stuck::Moved,
            _ => Stuck::Failed(self.handler.coded(error), None),
        }
    }

    /// `stream`'s turn, begun: the event a message carried, if one is kept,
    /// and what ends it.
    fn begin<'a>(
        &'a self,
        stream: &'a StreamKey,
        cancellation: &Cancellation,
    ) -> (Option<EventPage>, Turn<'a>) {
        let page = locked(&self.mail).begin(stream);
        let turn = Turn {
            mail: &self.mail,
            stream,
            cancellation: cancellation.clone(),
            ended: None,
        };
        (page, turn)
    }

    /// Turns of `stream` until the events below `head` are handled, or one
    /// ends otherwise.
    async fn through(
        &self,
        stream: &StreamKey,
        head: u64,
        task: Task,
        mut page: Option<EventPage>,
    ) -> Stepped<H::Answer> {
        let mut answered = None;
        loop {
            let (ended, answer) = self.turn(stream, &task, page.take()).await;
            answered = answer.or(answered);
            match ended.1 {
                Outcome::At { next, more: true } if next < head => {}
                _ => return (ended, answered),
            }
        }
    }
}

/// Another copy of the handler moved it from `position`: read again, at once.
fn moved(position: &Position) -> Ended {
    let next = position.next;
    (Left::Moved, Outcome::At { next, more: true })
}

/// Whether `page` is what a handler at `next` on `stream` is handed next. On
/// an edition's stream with no position that is not known: where its own
/// events begin has to be read.
fn is_next(stream: &StreamKey, page: &EventPage, next: u64) -> bool {
    let known = next > 0 || stream.at().edition.is_none();
    known && page.plain_sequence() == next
}

/// The event at `sequence` is lost, or not there yet.
fn missing(sequence: u64) -> CodedError {
    let sequence = (reason_args::SEQUENCE.to_string(), sequence.to_string());
    CodedError::new(Code::DataLoss, MISSING, [sequence])
}

/// How `outcome` is told to who asked.
pub(super) fn turned(outcome: &Outcome) -> Turned {
    match outcome {
        Outcome::At { next, .. } => Turned::To { next: *next },
        Outcome::Held { error, .. } => Turned::Held(error.clone()),
        Outcome::Parked => Turned::Paused,
    }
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
            // Nobody waits for it, so nobody leaves.
            let cancellation = Cancellation::default();
            let (page, mut turn) = self.begin(&stream, &cancellation);
            let task = Task {
                head: behind.head,
                hold: behind.hold,
                deadline: None,
                cancellation,
            };
            let (ended, _) = self.turn(&stream, &task, page).await;
            turn.ended.insert(ended).1.clone()
        })
    }

    fn call(&self, asked: Asked<Through>) -> BoxFuture<'_, Answered<Called<H::Answer>>> {
        Box::pin(async move {
            let Asked {
                stream,
                request: Through(head),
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
            let (page, mut turn) = self.begin(&stream, &cancellation);
            let task = Task {
                head,
                hold,
                deadline,
                cancellation,
            };
            let (ended, answer) = self.through(&stream, head, task, page).await;
            let outcome = turn.ended.insert(ended).1.clone();
            let turned = turned(&outcome);
            Answered {
                answer: Ok(Called { turned, answer }),
                outcome: Some(outcome),
            }
        })
    }
}
