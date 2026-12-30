//! The few tries of one event at its handler ([`Attempts`]), whatever the
//! handler is and whatever it was that failed: its own call, or a message it
//! sent.
//!
//! - **A failure that may pass** is tried again after a backoff, as often as
//!   the settings say ([`OnRetryable`](crate::OnRetryable)), a crash and a race
//!   lost to its cap among them. Any other ends the tries at once, and so does
//!   logic in this process that hangs, the handler's or a target's
//!   ([`super::watched`]).
//! - **What the event needs being away** is no failure of it
//!   ([`Ended::Away`]): the store, damaged and lost included, the handler's own
//!   logic or an upcaster that cannot be reached, or the target of a message, if
//!   its logic was not given the message ([`Attempts::sending`]). The hub holds the
//!   stream and goes on by itself. After the first time it is tried once each time that
//!   it is handed, never again after a backoff: that would keep one of the handler's few
//!   places, which the streams that need nothing away are waiting for. No try is counted, and those counted before stay
//!   so, each message's its own ([`RuntimeMemory`](crate::RuntimeMemory)), so that
//!   an event that ends its logic's process each time, or a message its target's, is
//!   given up after its few tries.
//!   Of a target's store only what is so for every stream is away: damage is the
//!   target's failure.
//! - **Any other failure** is the event's ([`Tried`]): its dead letter says how
//!   often, and why the first time and the last. One for good, and a crash,
//!   counts towards suspending the handler ([`super::suspension`]). It is told over
//!   a target that is away for another message of the event ([`Ended::and`]).
//!
//! - **A program that ended with several events open** has cost none of them a try
//!   ([`super::open_calls`]): each is given again alone, by its step.
//!
//! - **A reactor under a start** ([`super::starts`]) is asked once in a step: a
//!   failure that may pass ends it as what is away does, the try counted, and the
//!   event's next try is made by the copy that is given it next.
//!
//! Each try that fails is told to the host (`angzarr_bus::Outcome::Tried`).

use std::future::Future;
use std::num::NonZeroU32;
use std::pin::pin;
use std::sync::Arc;

use angzarr_bus::{Failed, Lost as _, Outcome, Report};
use angzarr_ports::trace::{brought, Traces};
use angzarr_ports::{LetterFailure, MaybeSend, Why};
use angzarr_proto::v1::{AngzarrReason, Cover, Diagnostic, Uuid};
use angzarr_proto_transport_distributed::v1::DistributedReason;
use angzarr_router::cpb::Delivery;
use angzarr_router::error::CodedError;
use tracing::Instrument as _;

use super::error::{
    broke_off, crashed, ended, fault_of_kernel, logic_away, upcaster_away, KernelError, Recovery,
};
use super::event_handler::Telling;
use super::handle::Kernel;
use super::open_calls::Step;
use super::starts::{is_at_work, Acting};
use super::store::StoreError;
use super::trace_steps::{self, AtHandler};
use super::watched::watched;
use crate::DiagnosticToWire as _;

/// How the tries of an event ended, when it is not handled.
#[derive(Debug)]
pub(crate) enum Ended {
    /// What the handler needs is away, for this.
    Away(Box<Tried>),
    /// The event failed.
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
    /// wait mends any more, is told over a target that is away, and failures are added
    /// up. The store being away is told over all, a dead letter being kept there too, and
    /// so is another copy at work on the event, whose failure is then that copy's to find.
    /// Of two that are away, the handler's own logic is told over a target, which says
    /// nothing of it. That a stream is over is told last: whatever else failed holds the
    /// event, and says that it was over too. Where another copy has handled the event,
    /// nothing of it failed.
    pub(crate) fn and(self, other: Ended) -> Ended {
        match (self, other) {
            (moved @ Ended::Moved(_), _) | (_, moved @ Ended::Moved(_)) => moved,
            (Ended::Over(one), Ended::Over(other)) => Ended::Over(one.beside(&other)),
            (Ended::Failed(one), Ended::Failed(other)) => Ended::Failed(Box::new(Tried {
                tries: one.tries.saturating_add(other.tries.get()),
                first: one.first,
                counts: one.counts || other.counts,
                passes: one.passes && other.passes,
                ..*other
            })),
            (Ended::Away(one), _) | (_, Ended::Away(one)) if one.is_told_first() => {
                Ended::Away(one)
            }
            (Ended::Failed(failed), Ended::Over(over))
            | (Ended::Over(over), Ended::Failed(failed)) => Ended::Failed(failed.beside(&over)),
            (Ended::Over(_), away) | (away, Ended::Over(_)) => away,
            (failed @ Ended::Failed(_), _) | (_, failed @ Ended::Failed(_)) => failed,
            (Ended::Away(one), _) | (_, Ended::Away(one)) if !one.at_target => Ended::Away(one),
            (away, _) => away,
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

/// The failed tries of an event that were counted before.
#[derive(Clone, Debug)]
pub(crate) struct Before {
    tries: NonZeroU32,
    first: LetterFailure,
}

/// The failed tries of an event, or of what it needed.
#[derive(Debug)]
pub(crate) struct Tried {
    pub(crate) tries: NonZeroU32,
    pub(crate) first: LetterFailure,
    pub(crate) latest: LetterFailure,
    /// The latest failure.
    pub(crate) error: KernelError,
    /// Whether it is one that a wait does not mend, the handler's or a
    /// target's: for good, or a crash. It counts towards suspending the handler.
    pub(crate) counts: bool,
    /// Whether it can pass by itself ([`may_pass`]), so that its dead letter is put
    /// back by its age; of several messages' failures, whether every one can.
    pub(crate) passes: bool,
    /// Whether it was met at the target of a message, the handler having answered.
    pub(crate) at_target: bool,
}

impl Tried {
    /// This, whose dead letter gives the reasons of `over` too: each stream that was
    /// over once, however many messages it had.
    fn beside(mut self: Box<Self>, over: &Tried) -> Box<Tried> {
        for failure in [&mut self.first, &mut self.latest] {
            let (Why::Reasons(all), Why::Reasons(more)) = (&mut failure.why, &over.latest.why)
            else {
                continue;
            };
            for reason in &more.items {
                if !all.items.contains(reason) {
                    all.items.push(reason.clone());
                }
            }
        }
        self
    }

    /// Whether what is away is what this event alone needs: the target of its message,
    /// or the upcaster of an event in an old form. The handler's other streams can go
    /// on; without the store or the handler's own logic none can.
    // @spec MANAGE-BACKFILL-001
    pub(crate) fn is_its_own_need(&self) -> bool {
        let upcasters = matches!(self.error, KernelError::Upcast { .. });
        (self.at_target || upcasters) && !matches!(self.error, KernelError::Store(_))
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

/// The event `sequence` of `stream` at the handler registered as `handler`:
/// what its tries run on, and who is told of those that fail.
pub(crate) struct Attempts<'a> {
    pub(crate) kernel: &'a Kernel,
    pub(crate) handler: &'a str,
    pub(crate) stream: &'a Cover,
    pub(crate) sequence: u64,
    pub(crate) told: Option<&'a Telling>,
    /// The step they are of, as the calls that are open know it.
    pub(crate) step: &'a Step,
    /// The effect that a reactor's start is for, where the step is under one
    /// ([`super::starts`]).
    pub(crate) acting: Option<&'a Arc<Acting>>,
    /// Its steps in a trace, one for each try.
    pub(crate) at: &'a AtHandler<'a>,
    /// Whether the event waited before for something that was away.
    pub(crate) has_waited: bool,
    /// What its logic is given it in.
    pub(crate) delivery: Delivery,
}

impl Attempts<'_> {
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

    /// A message of the event was sent to a stream that is over, which says `error`: no
    /// try of it is another, and it says nothing of its handler.
    pub(crate) fn over(&self, error: KernelError) -> Ended {
        self.tell(&error, Outcome::Tried);
        Ended::Over(Box::new(Tried {
            counts: false,
            ..self.sending(None).tried(error, None)
        }))
    }

    /// What the handler's logic answers `call`, held to its limit, once it is the
    /// event's turn there ([`super::open_calls`]).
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

    /// What it is that a store refused with `error` what this handler noted of its event:
    /// where it moved, no failure ([`Ended::Moved`]), else one of the tries'.
    pub(crate) fn moved(&self, error: StoreError) -> Result<KernelError, Ended> {
        match error.first() {
            StoreError::PositionMoved { .. } => Err(Ended::Moved(error)),
            _ => Ok(KernelError::Store(error)),
        }
    }

    /// The tries of one call, none made yet.
    pub(crate) fn tries(&self) -> Tries<'_> {
        self.tries_of(None, away, false)
    }

    /// [`Attempts::tries`], of `message` to its target; of none, of what is asked of
    /// the store before a message goes.
    pub(crate) fn sending(&self, message: Option<&Uuid>) -> Tries<'_> {
        self.tries_of(message.cloned(), away_at_target, true)
    }

    fn tries_of(
        &self,
        message: Option<Uuid>,
        away: fn(&KernelError) -> bool,
        of_a_message: bool,
    ) -> Tries<'_> {
        let at = (self.handler, self.stream, self.sequence);
        Tries {
            of: self,
            of_a_message,
            away,
            acting: None,
            waited: 0,
            failed: self.kernel.memory().tried(at, message.as_ref()),
            message,
        }
    }

    /// What `call` answers, tried a few times.
    pub(crate) async fn trying<T, Call>(&self, call: impl FnMut() -> Call) -> Result<T, Ended>
    where
        Call: Future<Output = Result<T, KernelError>>,
    {
        self.tried(self.tries(), call).await
    }

    /// [`Attempts::trying`], `call` the handler's own: under a reactor's start, once,
    /// the event's next try being its next step's.
    pub(crate) async fn asking<T, Call>(&self, call: impl FnMut() -> Call) -> Result<T, Ended>
    where
        Call: Future<Output = Result<T, KernelError>>,
    {
        self.tried(self.asks(), call).await
    }

    /// The tries of [`Attempts::asking`], for a call that is made again by hand.
    pub(crate) fn asks(&self) -> Tries<'_> {
        let acting = self.acting.map(|acting| &**acting);
        Tries {
            acting,
            ..self.tries()
        }
    }

    async fn tried<T, Call>(
        &self,
        mut tries: Tries<'_>,
        mut call: impl FnMut() -> Call,
    ) -> Result<T, Ended>
    where
        Call: Future<Output = Result<T, KernelError>>,
    {
        loop {
            match call().instrument(self.at.step()).await {
                Ok(answer) => return Ok(answer),
                Err(error) => tries.again(error).await?,
            }
        }
    }
}

/// Whether `error` says that another copy is at the event: no try of it was made.
pub(crate) fn is_unmade(error: &KernelError) -> bool {
    matches!(error, KernelError::Router(coded) if is_at_work(coded))
}

/// The tries of one call.
pub(crate) struct Tries<'a> {
    of: &'a Attempts<'a>,
    /// They are not tries of the event itself.
    of_a_message: bool,
    /// Whether an error says that what is needed is away.
    away: fn(&KernelError) -> bool,
    /// Where they are a reactor's under a start, which each failure ends: one is made.
    acting: Option<&'a Acting>,
    /// How often in a row it was.
    waited: u32,
    failed: Option<Before>,
    /// The message that is sent; none, it is the handler's own call.
    message: Option<Uuid>,
}

impl Tries<'_> {
    /// A try failed with `error`: once its backoff is waited out, the call is
    /// to be made again.
    ///
    /// # Errors
    ///
    /// The tries are over: the failure will not pass, or it was the last; or what
    /// is needed is still away after as many, or after one where the event waited
    /// for it before.
    pub(crate) async fn again(&mut self, error: KernelError) -> Result<(), Ended> {
        let kernel = self.of.kernel;
        if let Some(acting) = self.acting {
            acting.failed(&error);
        }
        let unmade = is_unmade(&error);
        let away = (self.away)(&error);
        if !self.of_a_message && !unmade {
            self.of.at.failed(&error, away);
        }
        if unmade || self.of.step.was_beside() && broke_off(&error) {
            // No try of its event, which another copy may have by now, or which is
            // given again alone.
            let tried = self.tried(error, None);
            return Err(self.ended(true, tried));
        }
        self.of.tell(&error, Outcome::Tried);
        let before = match away {
            true => None,
            false => self.failed.take(),
        };
        let tried = self.tried(error, before);
        let retry = kernel.retryable();
        let made = match away {
            true => self.waited.saturating_add(1),
            false => tried.tries.get(),
        };
        let waits_on = away && self.of.has_waited;
        let made = match waits_on {
            // It had its quick ones, so a person is told of each from now on.
            true => made.saturating_add(retry.max_retries),
            false => made,
        };
        let over = waits_on || !tried.passes || kernel.hangs(&tried.error);
        if over || made > retry.max_retries {
            return Err(self.ended(
                away,
                Tried {
                    tries: NonZeroU32::new(made).unwrap_or(NonZeroU32::MIN),
                    ..tried
                },
            ));
        }
        self.waited = 0;
        match away {
            true => self.waited = made,
            false => {
                self.failed = Some(Before {
                    tries: tried.tries,
                    first: tried.first.clone(),
                })
            }
        }
        if self.acting.is_some() {
            let tried = Tried {
                tries: NonZeroU32::MIN,
                ..tried
            };
            return Err(self.ended(true, tried));
        }
        kernel.time().backoff(&retry.backoff, made - 1).await;
        Ok(())
    }

    /// The try that failed with `error`, after those that did `before`.
    fn tried(&self, error: KernelError, before: Option<Before>) -> Tried {
        let latest = LetterFailure {
            at: self.of.kernel.time().now(),
            why: reason(&error).into(),
        };
        let (tries, first) = match before {
            None => (NonZeroU32::MIN, latest.clone()),
            Some(before) => (before.tries.saturating_add(1), before.first),
        };
        let passes = may_pass(&error);
        Tried {
            tries,
            first,
            latest,
            counts: !passes || crashed(&error),
            passes,
            error,
            at_target: self.message.is_some(),
        }
    }

    /// The tries over, with `tried`. Where what is needed is `away`, those that
    /// were counted are kept for when the event is handed again.
    fn ended(&mut self, away: bool, tried: Tried) -> Ended {
        let Attempts {
            kernel,
            handler,
            stream,
            sequence,
            ..
        } = self.of;
        if !away {
            return Ended::Failed(Box::new(tried));
        }
        if let Some(before) = self.failed.take() {
            kernel
                .memory()
                .keep_tried((handler, stream, *sequence), self.message.clone(), before);
        }
        Ended::Away(Box::new(tried))
    }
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
#[path = "attempts.test.rs"]
mod tests;
