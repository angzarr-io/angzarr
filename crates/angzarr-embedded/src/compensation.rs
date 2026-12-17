//! A process manager's compensation (angzarr decision 14.74): each step
//! it completes paired, in code, with the undo that reverses it, and the
//! rollback built from them, so an author never writes it twice.
//!
//! A process manager handles events only (decision 14.118): a step
//! completes when its destination records the event that says so, which
//! the PM records as an event of its own. The journal is the PM's own
//! events, folded into its state: a step is completed once its recording
//! event is folded, and the state says so ([`Compensation::step`]'s
//! `recorded`). A rollback starts from either of the PM's calls, React
//! handed an event meaning the work cannot finish or ReactToRefusal handed the
//! refusal of a command it sent (the owner's ruling Q6), and both answer
//! the same [`Compensated`]: the failed event, and each completed step's
//! undo, newest first, which the PM sends itself in the same outbox write.
//! An undo is a fact of the step's destination (decision 14.83), so it is
//! never refused and compensation never loops.
//!
//! ```ignore
//! let compensation = Compensation::new(
//!     |_: &ShipmentState, reason: String| ShipmentEvent::from(ShipmentFailed { reason }),
//!     |state: &ShipmentState| state.failed,
//! )
//! .step::<Inventory, ReleaseStock, _>(
//!     "reserve stock",
//!     |state| (!state.reservation_id.is_empty())
//!         .then(|| ReservationRecorded { reservation_id: state.reservation_id.clone() }),
//!     |recorded| release_stock_output(recorded),
//! )?;
//! // the work cannot finish: the failed event, and the completed steps'
//! // undos to send, newest first
//! let Compensated { events, outputs } =
//!     compensation.rollback(state, "payment declined".into());
//! ```
//!
//! Which event undoes which step is known only here, so registering a step
//! checks it against what its destination declares (the owner's ruling
//! Q10): an undo whose target is one of the destination's commands, which
//! may be refused, is refused at registration ([`UndoTargetsCommand`];
//! decision 14.83), so no undo is ever refused and there is no
//! CompensationFailed.

use std::any::{Any, TypeId};
use std::fmt;
use std::sync::Arc;

use angzarr_proto::v1::{reason_args, AngzarrReason};
use coded_diagnostic::{Arg, Diagnostic};

use super::markup::{DomainMessage, TypeName};
use super::policy::CommandTarget;

/// The failed event of a rollback, from the state and the reason.
type Failed<S, E, R> = Box<dyn Fn(&S, R) -> E + Send + Sync>;
/// Whether the state has rolled back.
type RolledBack<S> = Box<dyn Fn(&S) -> bool + Send + Sync>;
/// A step's undo, when the state records it done.
type Recorded<S, O> = Box<dyn Fn(&S) -> Option<O> + Send + Sync>;
/// A step's undo of the event recording it done, that event's type erased.
type Replied<O> = Box<dyn Fn(&dyn Any) -> Option<O> + Send + Sync>;

/// What a process manager's call answers when the tooling builds it: its
/// own `events`, and the `outputs` it sends with them, in one outbox write
/// (decision 14.118; `Accepted`'s `events` and `outputs`, decision 14.168).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Compensated<E, O> {
    /// Its own events, in order.
    pub events: Vec<E>,
    /// What it sends: here, steps' undos, each a fact.
    pub outputs: Vec<O>,
}

/// A process manager's steps, each with its undo, and the answer that
/// rolls it back: `S` its state, `E` its events, `O` what it sends (an
/// undo), `R` a rollback's reason.
pub struct Compensation<S, E, O, R = String> {
    failed: Failed<S, E, R>,
    rolled_back: RolledBack<S>,
    steps: Vec<Step<S, O>>,
}

/// One registered step.
struct Step<S, O> {
    name: &'static str,
    /// The type of the PM's event recording it done.
    forward: TypeId,
    /// Its undo, when the state records it done.
    recorded: Recorded<S, O>,
    /// Its undo of the event recording it done.
    replied: Replied<O>,
}

impl<S, E, O, R> Compensation<S, E, O, R> {
    /// No steps yet: `failed` builds a rollback's failed event from the
    /// state and the reason, whose fold marks the state rolled back,
    /// which `rolled_back` reads.
    pub fn new(
        failed: impl Fn(&S, R) -> E + Send + Sync + 'static,
        rolled_back: impl Fn(&S) -> bool + Send + Sync + 'static,
    ) -> Self {
        Compensation {
            failed: Box::new(failed),
            rolled_back: Box::new(rolled_back),
            steps: Vec::new(),
        }
    }

    /// These steps and the step `name`, registered after them (a rollback
    /// undoes it before them): `recorded` reads from the state the PM's
    /// event `F` that recorded it done, or `None` while it is not; `undo`
    /// builds from that event the output sending its undo, a `U` to `D`,
    /// the step's destination. Checked here, at registration, against what
    /// `D` declares: a `U` that is one of `D`'s commands, which may be
    /// refused, is refused ([`UndoTargetsCommand`]; decision 14.83).
    pub fn step<D, U, F>(
        mut self,
        name: &'static str,
        recorded: impl Fn(&S) -> Option<F> + Send + Sync + 'static,
        undo: impl Fn(&F) -> O + Send + Sync + 'static,
    ) -> Result<Self, UndoTargetsCommand>
    where
        D: CommandTarget,
        U: DomainMessage,
        F: 'static,
    {
        let target = TypeName::of::<U::Wire>().full_name();
        if D::command_types().contains(&target) {
            return Err(UndoTargetsCommand {
                step: name,
                command: target,
            });
        }
        let undo = Arc::new(undo);
        let replied = Arc::clone(&undo);
        self.steps.push(Step {
            name,
            forward: TypeId::of::<F>(),
            recorded: Box::new(move |state| recorded(state).map(|done| undo(&done))),
            replied: Box::new(move |reply| reply.downcast_ref::<F>().map(|done| replied(done))),
        });
        Ok(self)
    }

    /// The rollback of `state` for `reason`: the failed event alone, and
    /// the undo of each step the state records done, newest first (the
    /// reverse of their registration). One call's answer, from React or
    /// ReactToRefusal alike.
    pub fn rollback(&self, state: &S, reason: R) -> Compensated<E, O> {
        Compensated {
            events: vec![(self.failed)(state, reason)],
            outputs: self
                .steps
                .iter()
                .rev()
                .filter_map(|s| (s.recorded)(state))
                .collect(),
        }
    }

    /// The answer recording `reply`, the PM's event that records a step
    /// done: that event, sending nothing, or, once `state` has rolled back
    /// (a step that completed after the rollback), that event and at once
    /// its step's undo.
    pub fn reply<F>(&self, state: &S, reply: F) -> Compensated<E, O>
    where
        F: Into<E> + 'static,
    {
        let undo = if (self.rolled_back)(state) {
            let forward = TypeId::of::<F>();
            self.steps
                .iter()
                .filter(|s| s.forward == forward)
                .find_map(|s| (s.replied)(&reply))
        } else {
            None
        };
        Compensated {
            events: vec![reply.into()],
            outputs: undo.into_iter().collect(),
        }
    }
}

impl<S, E, O, R> fmt::Debug for Compensation<S, E, O, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let steps: Vec<&str> = self.steps.iter().map(|s| s.name).collect();
        f.debug_struct("Compensation")
            .field("steps", &steps)
            .finish()
    }
}

/// A step whose undo becomes one of its destination's commands, which the
/// destination may refuse: refused when the step is registered (decision
/// 14.83), so no undo is ever refused.
/// `ANGZARR_REASON_UNDO_TARGETS_COMMAND`, naming the step and the command's
/// type (decision 14.157).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct UndoTargetsCommand {
    /// The step, by the name it was registered under.
    pub step: &'static str,
    /// The command's full name.
    pub command: String,
}

impl fmt::Display for UndoTargetsCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for UndoTargetsCommand {
    fn code(&self) -> &str {
        AngzarrReason::UndoTargetsCommand.as_str_name()
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![
            (reason_args::STEP, self.step.into()),
            (reason_args::COMMAND_TYPE, self.command.as_str().into()),
        ]
    }
}

#[cfg(test)]
#[path = "compensation.test.rs"]
mod tests;
