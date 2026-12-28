//! A reactor's start at an event ([write-ahead intent]; HANDLER-ACT-002;
//! angzarr-project's `docs/design/reactors.md` §6): of the copies that a broker feeds,
//! one is at work on the event, asks for its verdict and acts.
//!
//! - **It is begun** ([`Starts::begin`]) before the verdict is asked, in the store of
//!   the reactor's positions, and holds for as long as the verdict and the effect may
//!   take, and [`TO_STOP`] more. While it holds, no other copy is at work there.
//! - **It goes on** ([`Held::kept`]) for as long as this copy is at work.
//! - **It ends** with the write that moves the position, at no cost of its own, or by
//!   [`Held::end`] where the step ends otherwise: another copy may begin at once.
//! - **It stays** where the effect gave no answer ([`Acting::is_open`]): the effect may
//!   still go on, so nobody acts there before the start is over.
//!
//! A try of the reactor's own call that fails ends its step
//! ([`Tries::again`](super::attempts::Tries::again)), so that the start is no longer
//! held while the event waits for its next try, which any copy may make.
//!
//! A reactor declared idempotent has none, nor one that no broker feeds.
//!
//! [write-ahead intent]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#write-ahead-intent

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use angzarr_ports::{
    PositionKey, PositionStore, SignedDuration, Start, StoreError, StreamRef, Time,
};
use angzarr_proto::time::TimeLimit;
use angzarr_router::error::{Code, CodedError};
use coded_diagnostic::{code, Diagnostic};

use super::error::{unanswered, KernelError};
use super::settings::Settings;
use super::watched::is_past_limit;
use crate::DiagnosticToWire;

/// How long logic has to stop, once its call was given up.
const TO_STOP: Duration = Duration::from_secs(10);

/// How long a start holds where its reactor's calls have no limit: what two calls may
/// take that have the default one.
const UNLIMITED: Duration = Duration::from_secs(60);

/// How one reactor's copy begins at its events.
pub(crate) struct Starts<'a, S> {
    pub(crate) store: &'a S,
    pub(crate) settings: &'a Settings,
    pub(crate) handler: &'a str,
}

impl<'a, S: PositionStore> Starts<'a, S> {
    /// Begin at the event that the reactor stands at on `stream`, its position
    /// `position` as the store has it. None, where another copy is at work there, or
    /// the position has moved.
    pub(crate) async fn begin(
        &self,
        stream: StreamRef<'a>,
        position: u64,
    ) -> Result<Option<Held<'a, S>>, StoreError> {
        let limit = self.settings.limit_of(self.handler);
        let works = limit.map_or(UNLIMITED, |limit| limit.saturating_mul(2));
        let time = Arc::clone(self.settings.time());
        // Counted from before the write, however long that takes.
        let over = time.steady().saturating_add(works + TO_STOP);
        let start = Start {
            key: PositionKey {
                handler: self.handler,
                stream,
            },
            position,
            started: None,
            now: time.now(),
            holds: TimeLimit::from(works + TO_STOP).into(),
        };
        let started = self.store.start(start).await?;
        Ok(started.map(|started| Held {
            store: self.store,
            settings: self.settings,
            start: Start {
                started: Some(started),
                ..start
            },
            works,
            acting: Arc::new(Acting {
                time,
                state: Mutex::new(State { over, open: false }),
            }),
        }))
    }
}

/// A start that this copy holds, for as long as it is at work on the event.
pub(crate) struct Held<'a, S> {
    store: &'a S,
    settings: &'a Settings,
    /// As it goes on.
    start: Start<'a>,
    /// How long the verdict and the effect may take.
    works: Duration,
    acting: Arc<Acting>,
}

impl<S: PositionStore> Held<'_, S> {
    /// What the effect is run by.
    pub(crate) fn acting(&self) -> &Arc<Acting> {
        &self.acting
    }

    /// Goes on with the start, each time that the verdict and the effect have had
    /// their time. Resolves once another copy has replaced it: this one's work is to
    /// be dropped. A store that does not answer is asked again: who is at work loses
    /// nothing by it but, in the end, the start.
    pub(crate) async fn kept(&self) {
        let time = &self.acting.time;
        if !self.settings.is_timed() {
            // No time passes that it could be over after.
            return std::future::pending().await;
        }
        let mut failed = 0;
        time.sleep(self.works).await;
        loop {
            let over = time.steady().saturating_add(self.works + TO_STOP);
            let now = time.now();
            match self.store.start(Start { now, ..self.start }).await {
                Ok(Some(_)) => {
                    self.acting.state().over = over;
                    failed = 0;
                    time.sleep(self.works).await;
                }
                Ok(None) => {
                    self.acting.state().over = Duration::ZERO;
                    return;
                }
                Err(_) => {
                    let backoff = &self.settings.retryable().backoff;
                    time.backoff(backoff, failed).await;
                    failed = failed.saturating_add(1);
                }
            }
        }
    }

    /// The step is over, its position not moved: the start ends with it, unless an
    /// effect that gave no answer is still open. Whatever becomes of the write, the
    /// start is over in its time.
    pub(crate) async fn end(&self) {
        // A call that was given up may still run here: it begins no effect now.
        self.acting.state().over = Duration::ZERO;
        if self.acting.is_open() {
            return;
        }
        let over = Start {
            now: self.acting.time.now(),
            holds: SignedDuration::ZERO,
            ..self.start
        };
        // Its failure is the store's, which reports it.
        let _ = self.store.start(over).await;
    }
}

/// Whether this copy's effect may run, and whether it is running.
pub(crate) struct Acting {
    time: Arc<dyn Time>,
    state: Mutex<State>,
}

struct State {
    /// When the start is over, by this copy's steady clock.
    over: Duration,
    /// An effect was begun that has given no answer.
    open: bool,
}

impl Acting {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The effect is about to be run.
    ///
    /// # Errors
    ///
    /// The start is over by this copy's own clock, so that another may be at work:
    /// the effect is not to be begun.
    pub(crate) fn begins(&self) -> Result<(), CodedError> {
        let now = self.time.steady();
        let mut state = self.state();
        if state.over <= now {
            return Err(at_work());
        }
        state.open = true;
        Ok(())
    }

    /// The effect has answered.
    pub(crate) fn answered(&self) {
        self.state().open = false;
    }

    /// The reactor's call failed with `error`: an answer of the effect's, unless it says
    /// that there was none, the call being given up or broken off.
    pub(crate) fn failed(&self, error: &KernelError) {
        let none = unanswered(error).is_some_and(|why| {
            why == angzarr_proto::unreachable::BROKEN_OFF || is_past_limit(&why)
        });
        if !none {
            self.answered();
        }
    }

    /// Whether an effect was begun that has given no answer: it may still go on.
    pub(crate) fn is_open(&self) -> bool {
        self.state().open
    }
}

/// The answer for an event that another copy is at work on ([`AnotherAtWork`]).
pub(crate) fn at_work() -> CodedError {
    CodedError::from_diagnostic(Code::Unavailable, &AnotherAtWork.to_wire())
}

/// Whether `error` is [`at_work`]'s: no failure, told to nobody but who asked.
pub(crate) fn is_at_work(error: &CodedError) -> bool {
    error.key == AnotherAtWork.code()
}

/// Why a reactor is not given an event now: another copy of it is at work there, or
/// was, and may still be.
#[derive(Debug)]
pub(crate) struct AnotherAtWork;

impl std::fmt::Display for AnotherAtWork {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for AnotherAtWork {
    fn code(&self) -> &str {
        code!("another-copy-at-work")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        Vec::new()
    }
}

#[cfg(test)]
#[path = "starts.test.rs"]
mod tests;
