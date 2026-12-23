//! [`Reader`]: one turn of one stream, from the read of the handler's
//! position to the answers of the messages that waited for it.

use std::convert::Infallible;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_ports::{BoxFuture, EventRead, Mark, MaybeSend, Position, StoreError, Time, Waiting};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{reason_args, Cover, EventPage};
use angzarr_proto::CodedError;

use super::events::{Pages, Read};
use super::roots::{Left, Roots};
use super::{Answer, Book, Events, Handled, Handler, Positions, StreamKey};
use crate::component::{unless_panicked, Answered, Asked, Behind, Outcome, Step};
use crate::{RetryPolicy, MISSING};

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

/// An instance has the stream until this is ended. Dropped before, by an
/// executor that drops the task, the messages wait for the stream's next turn.
struct Turn<'a> {
    mail: &'a Mail,
    stream: &'a StreamKey,
    /// How it ended; none until it has, and then nobody knows how the stream
    /// was left.
    ended: Option<Ended>,
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let left = self.ended.as_ref().map_or(Left::Moved, |(left, _)| *left);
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

/// Why a turn did not come to its end.
enum Stuck {
    /// Another copy of the handler moved the position.
    Moved,
    Failed(CodedError),
}

/// How a turn ended: in the store, and for what runs next.
type Ended = (Left, Outcome);

/// The stream is let go until it is released: its mark stands.
const PAUSED: Ended = (Left::Marked { more: false }, Outcome::Parked);

impl<H: Handler, S: EventRead> Reader<H, S> {
    /// One turn. `page` is the event a message carried, if one is kept.
    async fn turn(&self, stream: &StreamKey, behind: &Behind, page: Option<EventPage>) -> Ended {
        let position = match self.positions.position(stream).await {
            Ok(position) => position,
            Err(error) => {
                let (_, held) = self.held(behind, self.handler.coded(&error), false);
                return (Left::AsItWas, held);
            }
        };
        let step = Box::pin(self.step(stream, &position, behind.clone(), page));
        let ended = unless_panicked(step).await;
        let ended = ended.unwrap_or_else(|| Err(Stuck::Failed(CodedError::panicked())));
        match ended {
            Ok(ended) => ended,
            Err(Stuck::Moved) => moved(&position),
            Err(Stuck::Failed(error)) => self.failed(stream, &position, behind, error).await,
        }
    }

    async fn step(
        &self,
        stream: &StreamKey,
        position: &Position,
        behind: Behind,
        page: Option<EventPage>,
    ) -> Result<Ended, Stuck> {
        let mut marked = position.waiting.is_some();
        if self.is_paused(stream).await? {
            // Marked before the look, the release's list has it.
            if marked {
                return Ok(PAUSED);
            }
            let unfinished = Some(Waiting::Unfinished);
            self.save(stream, position.next, position.next, unfinished)
                .await?;
            // The release may have listed the marks before this one was there.
            if self.is_paused(stream).await? {
                return Ok(PAUSED);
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
        let told = behind.head.max(next + u64::from(missed));
        let read = match carried {
            Some(page) => self.events.carried(stream, page, told),
            None => {
                let read = self.events.book(stream, next, many, told).await;
                read.map_err(|error| self.stuck(&error))?
            }
        };
        match read {
            Read::Missing(sequence) => Err(Stuck::Failed(missing(sequence))),
            Read::End => {
                if marked {
                    self.save(stream, next, next, None).await?;
                }
                Ok((Left::At(next), Outcome::At { next, more: false }))
            }
            Read::Book(pages) => self.hand(stream, (next, marked), behind, pages).await,
        }
    }

    /// Give the handler `pages`, from its position and its mark there.
    async fn hand(
        &self,
        stream: &StreamKey,
        (expected, marked): (u64, bool),
        behind: Behind,
        pages: Pages,
    ) -> Result<Ended, Stuck> {
        let Pages { pages, next, end } = pages;
        let handed = !pages.is_empty();
        let whole = next;
        let book = Book {
            stream: stream.clone(),
            pages,
            hold: behind.hold,
            expected,
            next,
            end,
            marked,
        };
        let next = if handed {
            match self.handler.handle(book).await {
                Handled::To { next } if next > expected && next <= whole => next,
                // It names no event of its book, or one past it.
                Handled::To { .. } => return Err(Stuck::Failed(CodedError::unhandled())),
                Handled::Moved => return Err(Stuck::Moved),
                Handled::Failed(error) => return Err(Stuck::Failed(error)),
                Handled::Parked => return Ok(PAUSED),
            }
        } else {
            let waiting = book.mark(next).waiting;
            self.save(stream, expected, next, waiting).await?;
            next
        };
        let more = next < end;
        let left = match marked && more {
            true => Left::Marked { more },
            false => Left::At(next),
        };
        Ok((left, Outcome::At { next, more }))
    }

    /// The stream is held for `error`, and marked if it is not yet. A mark
    /// that stands is left: it says why, unless it said only that work is
    /// owed.
    async fn failed(
        &self,
        stream: &StreamKey,
        position: &Position,
        behind: &Behind,
        error: CodedError,
    ) -> Ended {
        if matches!(position.waiting, Some(Waiting::Failed(_))) {
            return self.held(behind, error, true);
        }
        let failed = Some(Waiting::Failed(error.key.clone()));
        let saved = self.save(stream, position.next, position.next, failed);
        match saved.await {
            Ok(()) => self.held(behind, error, true),
            Err(Stuck::Moved) => moved(position),
            Err(Stuck::Failed(_)) => self.held(behind, error, position.waiting.is_some()),
        }
    }

    fn held(&self, behind: &Behind, error: CodedError, marked: bool) -> Ended {
        let failures = behind.hold.as_ref().map_or(0, |hold| hold.failures);
        let after = self.retry.after(failures, self.time.draw());
        let left = match marked {
            true => Left::Marked { more: true },
            false => Left::Unsaved(after),
        };
        (left, Outcome::Held { after, error })
    }

    async fn is_paused(&self, stream: &StreamKey) -> Result<bool, Stuck> {
        let paused = self.handler.paused(stream).await;
        paused.map_err(|error| self.stuck(&error))
    }

    /// The hub's own write: the position on `stream` from `expected` to
    /// `next`, saying `waiting`.
    async fn save(
        &self,
        stream: &StreamKey,
        expected: u64,
        next: u64,
        waiting: Option<Waiting>,
    ) -> Result<(), Stuck> {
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
            _ => Stuck::Failed(self.handler.coded(error)),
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

impl<H: Handler, S: EventRead + 'static> Step for Reader<H, S> {
    type Request = Infallible;
    type Response = Infallible;

    /// A malformed stream has no entry: no store tells of one.
    fn wants(&self, stream: &Cover) -> bool {
        StreamKey::try_from(stream).is_ok() && self.handler.wants(stream)
    }

    fn hand(&self, behind: Behind) -> BoxFuture<'_, Outcome> {
        Box::pin(async move {
            let Ok(stream) = StreamKey::try_from(&behind.stream) else {
                return Outcome::Parked;
            };
            let page = locked(&self.mail).begin(&stream);
            let mut turn = Turn {
                mail: &self.mail,
                stream: &stream,
                ended: None,
            };
            let (left, outcome) = self.turn(&stream, &behind, page).await;
            turn.ended = Some((left, outcome.clone()));
            outcome
        })
    }

    fn call(&self, asked: Asked<Infallible>) -> BoxFuture<'_, Answered<Infallible>> {
        match asked.request {}
    }
}
