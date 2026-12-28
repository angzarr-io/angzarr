//! The few tries of one event at its handler ([`Attempts`]), whatever the
//! handler is and whatever it was that failed: its own call, or a message it
//! sent.
//!
//! - **A failure that may pass** is tried again after a backoff, as often as
//!   the settings say ([`OnRetryable`](crate::OnRetryable)), a crash and a race
//!   lost to its cap among them. Any other ends the tries at once, and so does
//!   logic in this process that hangs, the handler's or a target's
//!   ([`super::watched`]).
//! - **What the handler needs being away** is no failure of the event
//!   ([`Ended::Away`]): the store, damaged and lost included, or the handler's own
//!   logic or an upcaster that cannot be reached. The hub holds the stream and
//!   goes on by itself. No try is counted, and those counted before stay so
//!   ([`RuntimeMemory`](crate::RuntimeMemory)), so that an event that ends its
//!   logic's process each time is given up after its few tries.
//!   What a message's target meets is so only where it is the store's for every
//!   stream: damage, and a target's logic that is away, are the target's failure
//!   ([`Attempts::sending`]).
//! - **Any other failure** is the event's ([`Tried`]): its dead letter says how
//!   often, and why the first time and the last. One for good, and a crash,
//!   counts towards suspending the handler ([`super::suspension`]).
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
use std::sync::Arc;

use angzarr_bus::{Failed, Lost as _, Outcome, Report};
use angzarr_ports::{LetterFailure, MaybeSend, Why};
use angzarr_proto::v1::{AngzarrReason, Cover, Diagnostic};
use angzarr_router::error::CodedError;

use super::error::{broke_off, crashed, ended, fault_of_kernel, logic_away, KernelError, Recovery};
use super::event_handler::Telling;
use super::handle::Kernel;
use super::open_calls::Step;
use super::starts::{is_at_work, Acting};
use super::store::StoreError;
use super::watched::watched;
use crate::DiagnosticToWire as _;

/// How the tries of an event ended, when it is not handled.
#[derive(Debug)]
pub(crate) enum Ended {
    /// What the handler needs is away, for this.
    Away(Box<Tried>),
    /// The event failed.
    Failed(Box<Tried>),
}

impl Ended {
    /// `failed`, if any, and `met`, together.
    pub(crate) fn with(failed: Option<Ended>, met: Ended) -> Ended {
        match failed {
            None => met,
            Some(before) => before.and(met),
        }
    }

    /// This and `other`, of two messages the one event led to: what is away is
    /// told over any failure, and failures are added up.
    pub(crate) fn and(self, other: Ended) -> Ended {
        match (self, other) {
            (Ended::Failed(one), Ended::Failed(other)) => Ended::Failed(Box::new(Tried {
                tries: one.tries.saturating_add(other.tries.get()),
                first: one.first,
                counts: one.counts || other.counts,
                passes: one.passes && other.passes,
                ..*other
            })),
            (away @ Ended::Away(_), _) | (_, away) => away,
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
        let call = async { watched(self.kernel.watch(self.handler), self.stream, call).await };
        let (step, calls) = (self.step, self.step.calls());
        calls
            .called(step.program(), Some(step), (call, ended))
            .await
    }

    /// The tries of one call, none made yet.
    pub(crate) fn tries(&self) -> Tries<'_> {
        let memory = self.kernel.memory();
        Tries {
            of: self,
            away,
            acting: None,
            waited: 0,
            failed: memory.tried(self.handler, self.stream, self.sequence),
        }
    }

    /// [`Attempts::tries`], of a message to its target.
    pub(crate) fn sending(&self) -> Tries<'_> {
        Tries {
            of: self,
            away: away_at_target,
            acting: None,
            waited: 0,
            failed: None,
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
        let acting = self.acting.map(|acting| &**acting);
        self.tried(
            Tries {
                acting,
                ..self.tries()
            },
            call,
        )
        .await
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
            match call().await {
                Ok(answer) => return Ok(answer),
                Err(error) => tries.again(error).await?,
            }
        }
    }
}

/// The tries of one call.
pub(crate) struct Tries<'a> {
    of: &'a Attempts<'a>,
    /// Whether an error says that what is needed is away.
    away: fn(&KernelError) -> bool,
    /// Where they are a reactor's under a start, which each failure ends: one is made.
    acting: Option<&'a Acting>,
    /// How often in a row it was.
    waited: u32,
    failed: Option<Before>,
}

impl Tries<'_> {
    /// A try failed with `error`: once its backoff is waited out, the call is
    /// to be made again.
    ///
    /// # Errors
    ///
    /// The tries are over: the failure will not pass, or it was the last; or what
    /// is needed is still away after as many.
    pub(crate) async fn again(&mut self, error: KernelError) -> Result<(), Ended> {
        let kernel = self.of.kernel;
        if let Some(acting) = self.acting {
            acting.failed(&error);
        }
        let unmade = matches!(&error, KernelError::Router(coded) if is_at_work(coded));
        if unmade || self.of.step.was_beside() && broke_off(&error) {
            // No try of its event, which another copy may have by now, or which is
            // given again alone.
            let tried = self.tried(error, None);
            return Err(self.ended(true, tried));
        }
        self.of.tell(&error, Outcome::Tried);
        let away = (self.away)(&error);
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
        let over = !tried.passes || kernel.hangs(&tried.error);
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
            why: Why::Reason(reason(&error)),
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
                .keep_tried((handler, stream, *sequence), before);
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

/// [`away`], of an error that a message's target met: of the store's, only that
/// it does not answer or is lost, for whoever asks. Damage is what the target
/// met in a stream of its own, and no wait mends it (BUS-AWAY-001: the target of
/// a message is not something that every event needs).
fn away_at_target(error: &KernelError) -> bool {
    match error {
        KernelError::Store(error) => {
            error.is_lost() || matches!(error.first(), StoreError::Unavailable { .. })
        }
        // Its upcaster, which the stream needs whoever sends to it.
        error => matches!(error, KernelError::Upcast { .. }) && away(error),
    }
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
