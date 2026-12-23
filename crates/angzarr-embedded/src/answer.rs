//! What a call answers: a command accepted or refused ([`Answer`]), what an
//! accepted input came to ([`Handled`]), and everything it recorded
//! ([`Recorded`]).

use std::convert::Infallible;

use angzarr_proto::v1::{Cover, DeliveryOutcome, EventBook};

use super::aggregate::Aggregate;
use super::coordinator::History;
use super::error::{Failure, KernelError};
use super::registry::Registry;
use super::route::{self, Rejected};
use super::store::DeadLetter;
use super::stream::{Envelope, Stream};

/// What a command's handling answers (decision 14.124): accepted, with
/// what its acceptance came to (`A`: a [`Handled`], or a SIMPLE call's
/// [`HandledSync`](super::HandledSync)), or refused with one of its typed
/// refusals. A status is no answer: it is the call's [`Failure`].
pub enum Answer<A = Handled> {
    Accepted(A),
    Refused(Rejected),
}

impl<A> std::fmt::Debug for Answer<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Answer::Accepted(_) => f.write_str("Accepted(..)"),
            Answer::Refused(rejected) => f.debug_tuple("Refused").field(rejected).finish(),
        }
    }
}

impl<A> Answer<A> {
    /// The acceptance, if the command was accepted.
    pub fn accepted(self) -> Option<A> {
        match self {
            Answer::Accepted(accepted) => Some(accepted),
            Answer::Refused(_) => None,
        }
    }

    /// The refusal, if the command was refused.
    pub fn refused(&self) -> Option<&Rejected> {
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
            Err(Failure::Kernel(KernelError::Router(route::spec_coded(
                angzarr_proto::v1::AngzarrReason::UndeclaredRefusal,
                [(
                    angzarr_proto::v1::reason_args::REFUSAL_TYPE.to_string(),
                    super::payload::type_name(&rejected.refusal_object().type_url).to_string(),
                )],
            ))))
        }
        Err(failure) => Err(unrefused(failure)),
    }
}

/// `failure`, any but a refusal, as the call's.
pub(crate) fn unrefused<R, Q>(failure: Failure<R>) -> Failure<Q> {
    match failure {
        Failure::Rejected(_) => unreachable!("a refusal is an answer, never the call's failure"),
        Failure::Kernel(error) => Failure::Kernel(error),
        Failure::Downstream(downstream) => Failure::Downstream(downstream),
        Failure::Projection {
            committed,
            failures,
            dead_letters,
        } => Failure::Projection {
            committed,
            failures,
            dead_letters,
        },
    }
}

/// What an accepted input came to (angzarr's `DeliveryOutcome`).
pub enum Handled {
    /// Business code ran, and the chain committed: everything it recorded
    /// (possibly nothing: a decision with no events).
    Applied(Recorded),
    /// Step 3 found the command's events already on its stream: these, in
    /// sequence order. No business code of it ran and none of its events
    /// was written; the policy steps its stream still owed ran, and these
    /// are the dead letters they wrote.
    Duplicate(EventBook, Vec<DeadLetter>),
}

impl Handled {
    /// As angzarr's `DeliveryOutcome`: APPLIED or DUPLICATE. A projector's
    /// failure is the call's [`Failure::Projection`], never an applied
    /// outcome's.
    pub fn delivery(&self) -> DeliveryOutcome {
        match self {
            Handled::Applied(_) => DeliveryOutcome::Applied,
            Handled::Duplicate(..) => DeliveryOutcome::Duplicate,
        }
    }

    /// The events to answer with: every stream the chain appended to, or
    /// the duplicate's.
    pub fn books(&self) -> Vec<EventBook> {
        match self {
            Handled::Applied(recorded) => recorded.books.clone(),
            Handled::Duplicate(book, _) => vec![book.clone()],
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
            Handled::Duplicate(..) => Ok(None),
        }
    }

    /// The dead letters the call wrote, whole and keyed as the store keeps
    /// them (owner ruling Q5): what its steps with no caller left gave up
    /// on.
    pub fn dead_letters(&self) -> &[DeadLetter] {
        match self {
            Handled::Applied(recorded) => recorded.dead_letters(),
            Handled::Duplicate(_, letters) => letters,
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
    /// The dead letters the chain's steps and its projectors wrote.
    pub(crate) dead_letters: Vec<DeadLetter>,
}

impl Recorded {
    /// Each committed step's events, one book per step (a step that wrote
    /// no event is not listed), in the order written: a call's, its
    /// command's alone (its receivers are the bus's, decision 14.171); a
    /// step the bus ran, each output's and refusal fact's it sent.
    pub fn steps(&self) -> &[EventBook] {
        &self.steps
    }

    /// What the chain appended, as `EventBook`s: every page with its
    /// `EventMeta`.
    pub fn books(&self) -> &[EventBook] {
        &self.books
    }

    /// The events the chain recorded in `stream`, decoded as `D`'s
    /// ([`Stream::decode_book`]), when asked: none for a stream the chain
    /// did not touch; [`KernelError::Replay`] for one that is not a `D`
    /// stream.
    pub fn events<D: Aggregate>(
        &self,
        stream: &Cover,
        registry: &Registry,
    ) -> Result<Vec<Envelope<D::Event>>, KernelError> {
        match self.books.iter().find(|b| b.cover.as_ref() == Some(stream)) {
            Some(book) => Stream::<D>::decode_book(book, registry),
            None => Ok(Vec::new()),
        }
    }

    /// The dead letters the chain's steps and its projectors wrote, whole
    /// and keyed as the store keeps them (owner ruling Q5).
    pub fn dead_letters(&self) -> &[DeadLetter] {
        &self.dead_letters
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

/// `handled`, answering `letters`, the dead letters the call wrote: in
/// what it recorded or its duplicate, or its failure further down the chain
/// or at a projector. A command that failed itself ([`Failure::Rejected`],
/// [`Failure::Kernel`]) answers none: its own are its caller's, never kept,
/// but for a dead-lettered fact's, which the store keeps.
pub(crate) fn lettered<R>(
    handled: Result<Handled, Failure<R>>,
    letters: Vec<DeadLetter>,
) -> Result<Handled, Failure<R>> {
    match handled {
        Ok(Handled::Applied(mut recorded)) => {
            recorded.dead_letters = letters;
            Ok(Handled::Applied(recorded))
        }
        Ok(Handled::Duplicate(events, _)) => Ok(Handled::Duplicate(events, letters)),
        Err(Failure::Downstream(mut downstream)) => {
            downstream.dead_letters = letters;
            Err(Failure::Downstream(downstream))
        }
        Err(Failure::Projection {
            committed,
            failures,
            ..
        }) => Err(Failure::Projection {
            committed,
            failures,
            dead_letters: letters,
        }),
        failed @ Err(Failure::Rejected(_) | Failure::Kernel(_)) => failed,
    }
}
