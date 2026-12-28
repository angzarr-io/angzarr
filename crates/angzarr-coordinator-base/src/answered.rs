//! [`Answer`]: the business's answer to one command, accepted or refused;
//! [`Answered`]: what a coordinator did with an accepted input.

use angzarr_proto::v1::{DeliveryOutcome, EventBook};

use crate::upcast::Written;

/// The business's answer to one command (decision 14.124): accepted, `A`
/// (an [`Answered`], or a sync form's answer around one), or refused, the
/// typed refusal packed (one of the command's `refuses` types). Both are OK
/// answers: a refusal is never a status, and a status is no business answer
/// at all. A fact is never refused, so `Record` answers `A` alone.
#[derive(Clone, Debug, PartialEq)]
pub enum Answer<A = Answered> {
    Accepted(A),
    Refused(Written),
}

impl<A> Answer<A> {
    /// The accepted arm, if accepted.
    pub fn accepted(&self) -> Option<&A> {
        match self {
            Answer::Accepted(accepted) => Some(accepted),
            Answer::Refused(_) => None,
        }
    }

    /// The typed refusal, if refused.
    pub fn refused(&self) -> Option<&Written> {
        match self {
            Answer::Accepted(_) => None,
            Answer::Refused(refusal) => Some(refusal),
        }
    }

    /// The accepted arm through `f`; a refusal as it is.
    pub fn map<B>(self, f: impl FnOnce(A) -> B) -> Answer<B> {
        match self {
            Answer::Accepted(accepted) => Answer::Accepted(f(accepted)),
            Answer::Refused(refusal) => Answer::Refused(refusal),
        }
    }
}

/// What a coordinator did with one accepted command or fact, in core's
/// messages: the addressed stream's events and what it did with the
/// delivery, as the distributed transport's `Accepted` carries them
/// (`events` and `delivery`; decision 14.105), without the transport. Never
/// persisted.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Answered {
    /// The addressed stream's events: those persisted, or, for a duplicate,
    /// those the stream already held; its cover unset means the command's.
    pub events: Option<EventBook>,
    /// What the coordinator did with the delivery: APPLIED or DUPLICATE
    /// (UNSPECIFIED: not reported).
    pub delivery: DeliveryOutcome,
}

impl Answered {
    /// Business code ran for this delivery: `events` are new.
    pub fn applied(events: EventBook) -> Answered {
        Answered {
            events: Some(events),
            delivery: DeliveryOutcome::Applied,
        }
    }

    /// The stream already held this command's events: `events` are re-read.
    pub fn duplicate(events: EventBook) -> Answered {
        Answered {
            events: Some(events),
            delivery: DeliveryOutcome::Duplicate,
        }
    }

    /// Whether the delivery was a duplicate.
    pub fn is_duplicate(&self) -> bool {
        self.delivery == DeliveryOutcome::Duplicate
    }
}

#[cfg(test)]
#[path = "answered.test.rs"]
mod tests;
