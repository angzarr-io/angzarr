//! One try of one event at its handler ([`Attempt`]), whatever the handler is, and what a
//! failure in it comes to, whatever it was that failed: its own call, or a message it sent.
//! Each call is made once.
//!
//! - **What can pass** says nothing of the event ([`Ended::Away`]): the handler, an upcaster
//!   or the target of a message answers that it cannot, or gives no answer in time, or cannot
//!   be reached, a race was lost to its cap, or the store fails, damaged and lost included. The
//!   hub holds the stream, and tries again after a pause for as long as it takes.
//!   Of a target's store only what is so for every stream can pass: damage is the
//!   target's failure.
//! - **A crash** can pass too, and is counted ([`Tried::crashed`]), so that an event that
//!   crashes its handler each time, or a message its target, is given up in the end. Where
//!   the program ended with several events open, it counts for none of them
//!   ([`super::open_calls`]).
//! - **Any other failure** is the event's for good ([`Ended::Failed`]): its dead letter says
//!   why. It is told over a target that is away for another message of the event
//!   ([`Ended::and`]).
//!
//! Each call that fails is told to the host (`angzarr_bus::Outcome::Tried`).

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;

use angzarr_bus::{Failed, Lost as _, Outcome, Report};
use angzarr_ports::trace::{brought, Traces};
use angzarr_ports::{LetterFailure, MaybeSend};
use angzarr_proto::v1::{AngzarrReason, Cover, Diagnostic, DiagnosticList};
use angzarr_proto_transport_distributed::v1::DistributedReason;
use angzarr_router::cpb::Delivery;
use angzarr_router::error::CodedError;
use tracing::Instrument as _;

use super::error::{
    broke_off, crashed, ended, fault_of_kernel, logic_away, upcaster_away, KernelError, Recovery,
};
use super::event_handler::Telling;
use super::failures::EventAt;
use super::handle::Kernel;
use super::open_calls::Step;
use super::starts::{is_at_work, Acting};
use super::store::StoreError;
use super::trace_steps::{self, AtHandler};
use super::watched::watched;
use crate::DiagnosticToWire as _;

/// How the try of an event ended, when it is not handled.
#[derive(Debug)]
pub(crate) enum Ended {
    /// For what can pass: it is tried again.
    Away(Box<Tried>),
    /// For what cannot.
    Failed(Box<Tried>),
    /// Of its messages, those to streams that are over failed, and no other: nothing of
    /// it is left to be done in order, so its handler goes on (BUS-STUCK-008).
    Over(Box<Tried>),
    /// Another copy of the handler has handled the event, as the store says so by this:
    /// what is left of the step is dropped.
    Moved(StoreError),
}

impl Ended {
    /// `failed`, if any, and `met`, together.
    pub(crate) fn with(failed: Option<Ended>, met: Ended) -> Ended {
        match failed {
            None => met,
            Some(before) => before.and(met),
        }
    }

    /// This and `other`, of two messages the one event led to: a failure, which no
    /// wait mends any more, is told over a target that is away. The store being away is told
    /// over all, a dead letter being kept there too, and
    /// so is another copy at work on the event, whose failure is then that copy's to find.
    /// Of two that can pass, a crash, which counts, is told first, then the handler's own
    /// logic, for a target says nothing of it. That a stream is over is told last: whatever
    /// else failed holds the event, and says that it was over too. Where another copy has
    /// handled the event, nothing of it failed.
    pub(crate) fn and(self, other: Ended) -> Ended {
        match (self, other) {
            (moved @ Ended::Moved(_), _) | (_, moved @ Ended::Moved(_)) => moved,
            (Ended::Over(one), Ended::Over(other)) => Ended::Over(one.beside(&other)),
            (Ended::Away(one), _) | (_, Ended::Away(one)) if one.is_told_first() => {
                Ended::Away(one)
            }
            (Ended::Failed(failed), Ended::Over(over))
            | (Ended::Over(over), Ended::Failed(failed)) => Ended::Failed(failed.beside(&over)),
            (Ended::Away(away), Ended::Over(over)) | (Ended::Over(over), Ended::Away(away)) => {
                Ended::Away(away.beside(&over))
            }
            (failed @ Ended::Failed(_), _) | (_, failed @ Ended::Failed(_)) => failed,
            (Ended::Away(one), Ended::Away(other)) => {
                let rank = |away: &Tried| (away.crashed, !away.at_target);
                Ended::Away(if rank(&one) >= rank(&other) {
                    one
                } else {
                    other
                })
            }
        }
    }

    /// `failed`, unless it says no more than that streams were over: that, if so.
    pub(crate) fn but_over(failed: Option<Ended>) -> Result<Option<Ended>, Ended> {
        match failed {
            None | Some(Ended::Over(_)) => Ok(failed),
            Some(ended) => Err(ended),
        }
    }
}

/// The failure of a try.
#[derive(Debug)]
pub(crate) struct Tried {
    /// As a dead letter says it.
    pub(crate) failure: LetterFailure,
    /// And as it was met.
    pub(crate) error: KernelError,
    /// Whether the handler, or the target, crashed over it, and nothing else was open there.
    pub(crate) crashed: bool,
    /// Whether what was needed was not there, so that nobody was asked.
    pub(crate) away: bool,
    /// Whether it was met at the target of a message, the handler having answered.
    pub(crate) at_target: bool,
}

impl Tried {
    /// This, whose dead letter gives the reasons of `over` too: each stream that was
    /// over once, however many messages it had.
    fn beside(mut self: Box<Self>, over: &Tried) -> Box<Tried> {
        let all = &mut self.failure.reasons.items;
        for reason in &over.failure.reasons.items {
            if !all.contains(reason) {
                all.push(reason.clone());
            }
        }
        self
    }

    /// Whether it is about this event alone: the target of its message, the upcaster of an
    /// event in an old form, or what the handler answered to it. The handler's other streams
    /// can go on; without the store or the handler's own logic none can.
    // @spec MANAGE-BACKFILL-001
    pub(crate) fn is_its_own_need(&self) -> bool {
        match self.error {
            KernelError::Store(_) => false,
            KernelError::Upcast { .. } => true,
            _ => self.at_target || !self.away,
        }
    }

    /// Whether it is told over a failure: the store of this process failed, or another
    /// copy is at work on the event.
    fn is_told_first(&self) -> bool {
        match &self.error {
            KernelError::Store(_) => true,
            KernelError::Router(coded) => is_at_work(coded),
            _ => false,
        }
    }
}

/// The try of the event `sequence` of `stream` at the handler registered as `handler`:
/// what it runs on, and who is told of what fails.
pub(crate) struct Attempt<'a> {
    pub(crate) kernel: &'a Kernel,
    pub(crate) handler: &'a str,
    pub(crate) stream: &'a Cover,
    pub(crate) sequence: u64,
    /// Whether the handler went on past it before.
    pub(crate) behind: bool,
    pub(crate) told: Option<&'a Telling>,
    /// The step it is, as the calls that are open know it.
    pub(crate) step: &'a Step,
    /// The effect that a reactor's start is for, where the step is under one
    /// ([`super::starts`]).
    pub(crate) acting: Option<&'a Arc<Acting>>,
    /// Its step in a trace.
    pub(crate) at: &'a AtHandler<'a>,
    /// What its logic is given it in.
    pub(crate) delivery: Delivery,
}

impl Attempt<'_> {
    /// Its event, for what is counted of that.
    pub(crate) fn event(&self) -> EventAt<'_> {
        EventAt {
            handler: self.handler,
            stream: self.stream,
            sequence: self.sequence,
            behind: self.behind,
        }
    }

    /// The host told that the handler failed on the event for `error`, and what
    /// became of it.
    pub(crate) fn tell(&self, error: &KernelError, outcome: Outcome) {
        let Some(told) = self.told else {
            return;
        };
        let why = fault_of_kernel(error);
        told(&Report::Failed(&Failed {
            subscription: self.handler.to_string(),
            stream: self.stream.clone(),
            sequence: Some(self.sequence),
            cause: why.cause,
            status: why.status,
            outcome,
        }));
    }

    /// What the handler's logic answers `call`, held to its limit.
    pub(crate) async fn asked<T, F>(
        &self,
        call: impl FnOnce() -> F + MaybeSend + 'static,
    ) -> Result<T, CodedError>
    where
        T: MaybeSend + 'static,
        F: Future<Output = Result<T, CodedError>> + MaybeSend + 'static,
    {
        self.at.asks();
        let place = trace_steps::present(&*self.traces());
        let call = move || async move { brought(place, pin!(call())).await };
        let call = async { watched(self.kernel.watch(self.handler), self.stream, call).await };
        let (step, calls) = (self.step, self.step.calls());
        calls
            .called(step.program(), Some(step), (call, ended))
            .await
    }

    /// What says where the present step stands.
    pub(crate) fn traces(&self) -> Arc<dyn Traces> {
        Arc::clone(self.kernel.settings().traced_by())
    }

    /// What `call` answers, the handler's own or one for what it needs, made in the event's
    /// step.
    pub(crate) async fn made<T>(
        &self,
        call: impl Future<Output = Result<T, KernelError>>,
    ) -> Result<T, Ended> {
        let answered = call.instrument(self.at.step()).await;
        answered.map_err(|error| self.failed(error))
    }

    /// The handler's own call, or one for what it needs, failed with `error`.
    pub(crate) fn failed(&self, error: KernelError) -> Ended {
        if let Some(acting) = self.acting {
            acting.failed(&error);
        }
        let away = away(&error);
        self.ended(error, away, false)
    }

    /// A message of the event failed at its target with `error`, or what is asked of a store
    /// before it goes.
    pub(crate) fn failed_at_target(&self, error: KernelError) -> Ended {
        let away = away_at_target(&error);
        self.ended(error, away, true)
    }

    /// A store refused with `error` what this handler noted of its event, or did not answer:
    /// where the position moved, no failure ([`Ended::Moved`]).
    pub(crate) fn not_noted(&self, error: StoreError) -> Ended {
        match error.first() {
            StoreError::PositionMoved { .. } => Ended::Moved(error),
            _ => self.failed(KernelError::Store(error)),
        }
    }

    /// A message of the event was sent to a stream that is over, which says `error`: no
    /// try of it is another, and it says nothing of its handler.
    pub(crate) fn over(&self, error: KernelError) -> Ended {
        self.tell(&error, Outcome::Tried);
        Ended::Over(Box::new(self.tried(error, false, true)))
    }

    fn ended(&self, error: KernelError, away: bool, at_target: bool) -> Ended {
        let tried = self.tried(error, away, at_target);
        // No try was made where another copy is at it, and with others beside it nobody
        // knows whose failure it is.
        let is_beside = self.step.was_beside() && broke_off(&tried.error);
        if !is_unmade(&tried.error) && !is_beside {
            self.tell(&tried.error, Outcome::Tried);
        }
        let tried = Box::new(tried);
        match away || tried.crashed || may_pass(&tried.error) {
            true => Ended::Away(tried),
            false => Ended::Failed(tried),
        }
    }

    fn tried(&self, error: KernelError, away: bool, at_target: bool) -> Tried {
        let failure = LetterFailure {
            at: self.kernel.time().now(),
            reasons: DiagnosticList {
                items: vec![reason(&error)],
            },
        };
        Tried {
            failure,
            crashed: crashed(&error) && !(self.step.was_beside() && broke_off(&error)),
            away,
            at_target,
            error,
        }
    }
}

/// Whether `error` says that another copy is at the event: no try of it was made.
pub(crate) fn is_unmade(error: &KernelError) -> bool {
    matches!(error, KernelError::Router(coded) if is_at_work(coded))
}

/// Whether what failed with `error` may pass when it is made again: a status
/// that says so, and what could not be reached or lost its race; never a store
/// lost for good (decision 14.164).
pub(crate) fn may_pass(error: &KernelError) -> bool {
    error.recovery() == Recovery::Retry && !error.is_lost()
}

/// Whether `error` says that what a handler needs is away, which is no failure
/// of the event it was at.
// @spec BUS-AWAY-001
fn away(error: &KernelError) -> bool {
    matches!(error, KernelError::Store(_)) || logic_away(error)
}

/// Whether `error`, met at a message's target, says that the target is away: its
/// logic was not given the message. Of the store's, only that it does not answer or
/// is lost, for whoever asks: damage is what the target met in a stream of its own,
/// and no wait mends it.
// @spec BUS-AWAY-001
fn away_at_target(error: &KernelError) -> bool {
    match error {
        KernelError::Store(error) => {
            error.is_lost() || matches!(error.first(), StoreError::Unavailable { .. })
        }
        error => logic_away(error) || turned_away(error),
    }
}

/// Whether `error` is the word of a target's coordinator, elsewhere or at the door of
/// a host, that it did not take the message.
fn turned_away(error: &KernelError) -> bool {
    let KernelError::Router(coded) = error else {
        return false;
    };
    let away = [
        AngzarrReason::ComponentBusy,
        AngzarrReason::ComponentStopped,
        AngzarrReason::StoreUnavailable,
        AngzarrReason::StoreLost,
    ];
    // Its program is not there yet, as after a start.
    let early = DistributedReason::ComponentNotRegistered.as_str_name();
    coded.key == early
        || away.iter().any(|reason| coded.key == reason.as_str_name())
        || upcaster_away(coded)
}

/// `error` as a dead letter says why: the key the spec spells and its args, as a
/// caller would be answered (decision 14.48), else its own code; never text.
pub(crate) fn reason(error: &KernelError) -> Diagnostic {
    match error {
        KernelError::Router(error) => error.diagnostic(),
        error => (error.as_coded())
            .filter(|coded| AngzarrReason::from_str_name(&coded.key).is_some())
            .map_or_else(|| error.to_wire(), |coded| coded.diagnostic()),
    }
}

#[cfg(test)]
#[path = "attempt.test.rs"]
mod tests;
