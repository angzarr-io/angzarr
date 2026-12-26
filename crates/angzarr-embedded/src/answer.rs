//! What a call answers: a command accepted or refused ([`Answer`]), what an
//! accepted input came to ([`Handled`]), and everything it recorded
//! ([`Recorded`]).

use std::convert::Infallible;

use angzarr_proto::v1::{Cover, DeliveryOutcome, EventBook};
use angzarr_proto::Any;

use super::aggregate::Aggregate;
use super::coordinator::History;
use super::error::{Failure, KernelError};
use super::registry::Registry;
use super::route::{self, Rejected};
use super::stream::{Envelope, Stream};

/// What a command's handling answers (decision 14.124): accepted, with
/// what its acceptance came to (`A`: a [`Handled`], or a SIMPLE call's
/// [`HandledSync`](super::HandledSync)), or refused with one of its typed
/// refusals, packed, or as the type `R` that a generated client reads it as.
/// A status is no answer: it is the call's [`Failure`].
pub enum Answer<A = Handled, R = Rejected> {
    Accepted(A),
    Refused(R),
}

impl<A, R: std::fmt::Debug> std::fmt::Debug for Answer<A, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Answer::Accepted(_) => f.write_str("Accepted(..)"),
            Answer::Refused(rejected) => f.debug_tuple("Refused").field(rejected).finish(),
        }
    }
}

impl<A, R> Answer<A, R> {
    /// The acceptance, if the command was accepted.
    pub fn accepted(self) -> Option<A> {
        match self {
            Answer::Accepted(accepted) => Some(accepted),
            Answer::Refused(_) => None,
        }
    }

    /// The refusal, if the command was refused.
    pub fn refused(&self) -> Option<&R> {
        match self {
            Answer::Accepted(_) => None,
            Answer::Refused(rejected) => Some(rejected),
        }
    }
}

/// The kernel's internal outcome `outcome` of a command, as its caller is
/// answered: its refusal the answer's refused arm, every other failure the
/// call's.
pub(crate) fn answer<A>(
    outcome: Result<A, Failure<Rejected>>,
) -> Result<Answer<A>, Failure<Infallible>> {
    match outcome {
        Ok(accepted) => Ok(Answer::Accepted(accepted)),
        Err(Failure::Rejected(rejected)) => Ok(Answer::Refused(rejected)),
        Err(failure) => Err(unrefused(failure)),
    }
}

/// The kernel's internal outcome `outcome` of a fact, as its sender is
/// answered: accepted, or the call's failure. A fact cannot be refused
/// (decision 14.121): a refusal reaching one (a remote coordinator's
/// answer) is a bug, `ANGZARR_REASON_UNDECLARED_REFUSAL`.
pub(crate) fn recorded<A>(outcome: Result<A, Failure<Rejected>>) -> Result<A, Failure<Infallible>> {
    match outcome {
        Ok(accepted) => Ok(accepted),
        Err(Failure::Rejected(rejected)) => {
            Err(Failure::Kernel(undeclared(rejected.refusal_object())))
        }
        Err(failure) => Err(unrefused(failure)),
    }
}

/// `refusal`, of a type that was not declared for what it answers: a bug. A fact
/// declares none, for it cannot be refused.
pub(crate) fn undeclared(refusal: &Any) -> KernelError {
    let refusal = super::payload::type_name(&refusal.type_url);
    KernelError::Router(route::spec_coded(
        angzarr_proto::v1::AngzarrReason::UndeclaredRefusal,
        [(
            angzarr_proto::v1::reason_args::REFUSAL_TYPE.to_string(),
            refusal.to_string(),
        )],
    ))
}

/// `failure`, any but a refusal, as the call's.
pub(crate) fn unrefused<R, Q>(failure: Failure<R>) -> Failure<Q> {
    match failure {
        Failure::Rejected(_) => unreachable!("a refusal is an answer, never the call's failure"),
        Failure::Kernel(error) => Failure::Kernel(error),
    }
}

/// What an accepted input came to (angzarr's `DeliveryOutcome`).
pub enum Handled {
    /// Business code ran, and the chain committed: everything it recorded
    /// (possibly nothing: a decision with no events).
    Applied(Recorded),
    /// Step 3 found the command's events already on its stream: these, in
    /// sequence order. No business code of it ran and nothing was written. A
    /// book of no stream where they are missing ([`Handled::events_left_out`]).
    Duplicate(EventBook),
}

impl Handled {
    /// As angzarr's `DeliveryOutcome`: APPLIED or DUPLICATE.
    pub fn delivery(&self) -> DeliveryOutcome {
        match self {
            Handled::Applied(_) => DeliveryOutcome::Applied,
            Handled::Duplicate(_) => DeliveryOutcome::Duplicate,
        }
    }

    /// The events to answer with: every stream the chain appended to, or
    /// the duplicate's.
    pub fn books(&self) -> Vec<EventBook> {
        match self {
            Handled::Applied(recorded) => recorded.books.clone(),
            Handled::Duplicate(book) => vec![book.clone()],
        }
    }

    /// Whether the events that the call recorded are missing here: its aggregate is
    /// remote, and its coordinator's answer came without them. What was recorded
    /// stands. False where nothing was recorded.
    pub fn events_left_out(&self) -> bool {
        match self {
            Handled::Applied(recorded) => recorded.left_out.is_some(),
            Handled::Duplicate(book) => book.cover.is_none(),
        }
    }

    /// The state of the `D` stream `stream` as the call left it
    /// ([`Recorded::state`]): from the commit itself, never read after it.
    /// `None` for a duplicate, which recorded nothing (a duplicate's stream
    /// is the caller's to [`Kernel::load`](crate::Kernel::load)).
    pub fn state<D: Aggregate>(
        &self,
        stream: &Cover,
        registry: &Registry,
    ) -> Result<Option<D::State>, KernelError> {
        match self {
            Handled::Applied(recorded) => recorded.state::<D>(stream, registry),
            Handled::Duplicate(_) => Ok(None),
        }
    }
}

/// Everything a call or a step recorded, every stream, after commit:
/// angzarr's `CommandResponse.events`, one `EventBook` per stream here,
/// since a step's outputs touch several. It holds the pages as written, and each stream's
/// history as its last step loaded it; their typed events and states are
/// decoded only when asked for ([`Recorded::events`], [`Recorded::state`]).
#[derive(Default)]
pub struct Recorded {
    /// Each stream a step decided on, as that stream's last step left it:
    /// the history it loaded, then what it wrote.
    pub(crate) histories: Vec<(Cover, History)>,
    /// One book per stream touched, in the order first touched: the pages
    /// appended, `next_sequence` the new length.
    pub(crate) books: Vec<EventBook>,
    /// Each step's events, one book per step that wrote any, in the order
    /// written.
    pub(crate) steps: Vec<EventBook>,
    /// The call's stream, where its events are missing
    /// ([`Handled::events_left_out`]).
    pub(crate) left_out: Option<Cover>,
}

impl Recorded {
    /// Each committed step's events, one book per step (a step that wrote
    /// no event is not listed), in the order written: a call's, its
    /// command's alone (its receivers run apart, decision 14.171); a
    /// handler's step, each output's and refusal fact's it sent. Events that
    /// are missing are not told of here, but by
    /// [`Handled::events_left_out`].
    pub fn steps(&self) -> &[EventBook] {
        &self.steps
    }

    /// What the chain appended, as `EventBook`s: every page with its
    /// `EventMeta`. Events that are missing are not told of here, but by
    /// [`Handled::events_left_out`].
    pub fn books(&self) -> &[EventBook] {
        &self.books
    }

    /// The events the chain recorded in `stream`, decoded as `D`'s
    /// ([`Stream::decode_book`]), when asked: none for a stream the chain
    /// did not touch; [`KernelError::EventsNotSentBack`] for one whose events
    /// are missing; [`KernelError::Replay`] for one that is not a `D`
    /// stream.
    pub fn events<D: Aggregate>(
        &self,
        stream: &Cover,
        registry: &Registry,
    ) -> Result<Vec<Envelope<D::Event>>, KernelError> {
        if self.left_out.as_ref() == Some(stream) {
            let stream = Box::new(stream.clone());
            return Err(KernelError::EventsNotSentBack { stream });
        }
        match self.books.iter().find(|b| b.cover.as_ref() == Some(stream)) {
            Some(book) => Stream::<D>::decode_book(book, registry),
            None => Ok(Vec::new()),
        }
    }

    /// The state of the `D` stream `stream` as the chain left it: the
    /// history its last step in the chain was decided on, then what that
    /// step wrote, folded as replay folds it ([`Stream::resume`],
    /// [`Stream::replay`]), the history as its aggregate's upcast port
    /// answered it for that step (a sidecar's answer included). From the commit itself: never read after it, so
    /// a write landing after the commit is not in it. `None` for a stream
    /// no step of the chain decided on (one of an aggregate in another
    /// process included); [`KernelError::Replay`] for a stream that is not
    /// a `D` stream. The originating command's stream has a state even
    /// when its decision recorded no event.
    pub fn state<D: Aggregate>(
        &self,
        stream: &Cover,
        registry: &Registry,
    ) -> Result<Option<D::State>, KernelError> {
        let Some((cover, history)) = self.histories.iter().find(|(cover, _)| cover == stream)
        else {
            return Ok(None);
        };
        let (_, _, state) = history.stream::<D>(cover.clone(), registry)?.into_parts();
        Ok(Some(state))
    }

    /// `history`, the stream `cover` as a step left it, in place of any
    /// earlier step's.
    pub(crate) fn keep(&mut self, cover: &Cover, history: History) {
        match self.histories.iter_mut().find(|(kept, _)| kept == cover) {
            Some((_, kept)) => *kept = history,
            None => self.histories.push((cover.clone(), history)),
        }
    }
}
