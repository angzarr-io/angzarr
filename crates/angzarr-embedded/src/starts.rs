//! A reactor's start at an event ([write-ahead intent]; HANDLER-ACT-002;
//! angzarr-project's `docs/design/reactors.md` §6): of the copies that a broker feeds,
//! or that share a store server, one is at work on the event, asks for its verdict and acts.
//!
//! - **It is begun** ([`Starts::begin`]) before the verdict is asked, in the store of
//!   the reactor's positions, and holds for as long as the verdict and the effect may
//!   take, and [`TO_STOP`] more. While it holds, no other copy is at work there.
//! - **It goes on** ([`Held::kept`]) for as long as this copy is at work. A copy that
//!   finds it there is told how long it holds yet, and tries again then at the latest.
//! - **It ends** with the write that moves the position, at no cost of its own, or by
//!   [`Held::end`] where the step ends otherwise: another copy may begin at once.
//! - **It stays** where the effect gave no answer ([`Acting::is_open`]): the effect may
//!   still go on, so nobody acts there before the start is over.
//!
//! A try of the reactor's own call that fails ends its step
//! ([`Tries::again`](super::attempts::Tries::again)), so that the start is no longer
//! held while the event waits for its next try, which any copy may make.
//!
//! A reactor declared idempotent has none, nor one that no broker feeds and
//! whose store no other copy uses ([`Store::is_shared`](angzarr_ports::Store::is_shared)):
//! its event waits for nothing after a crash.
//!
//! [write-ahead intent]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#write-ahead-intent

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use angzarr_ports::{
    Begun, PositionKey, PositionStore, SignedDuration, Start, StoreError, StreamRef, Time,
    Timestamp,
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

/// How soon a copy at work asks its store again that did not answer: soon enough for
/// its start to outlast a database that was away for less than two thirds of its time.
const AGAIN: Duration = Duration::from_secs(1);

/// How one reactor's copy begins at its events.
pub(crate) struct Starts<'a, S> {
    pub(crate) store: &'a S,
    pub(crate) settings: &'a Settings,
    pub(crate) handler: &'a str,
}

impl<'a, S: PositionStore> Starts<'a, S> {
    /// Begin at the event that the reactor stands at on `stream`, its position
    /// `position` as the store has it. If another copy is at work there, how long it may
    /// be yet; none, if the position has moved.
    pub(crate) async fn begin(
        &self,
        stream: StreamRef<'a>,
        position: u64,
    ) -> Result<Result<Held<'a, S>, SignedDuration>, StoreError> {
        let limit = self.settings.reactor_limit(self.handler);
        let works = limit.map_or(UNLIMITED, |limit| limit.saturating_mul(2));
        let time = Arc::clone(self.settings.time());
        // Counted from before the write, however long that takes.
        let over = Over::after(&*time, works + TO_STOP);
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
        let started = match self.store.start(start).await? {
            Begun::Here(started) => started,
            Begun::Elsewhere(left) => return Ok(Err(left)),
        };
        Ok(Ok(Held {
            store: self.store,
            settings: self.settings,
            start: Start {
                started: Some(started),
                ..start
            },
            holds: works + TO_STOP,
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
    /// For how long it holds each time.
    holds: Duration,
    acting: Arc<Acting>,
}

impl<S: PositionStore> Held<'_, S> {
    /// What the effect is run by.
    pub(crate) fn acting(&self) -> &Arc<Acting> {
        &self.acting
    }

    /// Goes on with the start, each time that a third of it is gone. Resolves, with how
    /// long the other may be at work, once another copy has replaced it: this one's work
    /// is to be dropped. A store that does not answer is asked again every [`AGAIN`]: who
    /// is at work loses nothing by it but, in the end, the start.
    pub(crate) async fn kept(&self) -> SignedDuration {
        let time = &self.acting.time;
        if !self.settings.is_timed() {
            // No time passes that it could be over after.
            return std::future::pending().await;
        }
        let mut next = self.holds / 3;
        loop {
            time.sleep(next).await;
            let over = Over::after(&**time, self.holds);
            let now = time.now();
            next = match self.store.start(Start { now, ..self.start }).await {
                Ok(Begun::Here(_)) => {
                    self.acting.state().over = over;
                    self.holds / 3
                }
                Ok(Begun::Elsewhere(left)) => {
                    self.acting.state().over = Over::NOW;
                    return left;
                }
                Err(_) => AGAIN,
            };
        }
    }

    /// The step is over, its position not moved: the start ends with it, unless an
    /// effect that gave no answer is still open. Whatever becomes of the write, the
    /// start is over in its time.
    pub(crate) async fn end(&self) {
        // A call that was given up may still run here: it begins no effect now.
        self.acting.state().over = Over::NOW;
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
    over: Over,
    /// An effect was begun that has given no answer.
    open: bool,
}

/// When a start is over, by this copy's clocks: by either, for the steady one may stand
/// still while the machine is suspended, and the other may be set back.
#[derive(Clone, Copy)]
struct Over {
    steady: Duration,
    wall: Timestamp,
}

impl Over {
    /// It is over.
    const NOW: Over = Over {
        steady: Duration::ZERO,
        wall: Timestamp::MIN,
    };

    fn after(time: &dyn Time, holds: Duration) -> Over {
        let wall = time.now().saturating_add(holds);
        Over {
            steady: time.steady().saturating_add(holds),
            wall: wall.unwrap_or(Timestamp::MAX),
        }
    }

    fn is_past(&self, time: &dyn Time) -> bool {
        self.steady <= time.steady() || self.wall <= time.now()
    }
}

impl Acting {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The effect is about to be run.
    ///
    /// # Errors
    ///
    /// The start is over by one of this copy's own clocks, so that another may be at work:
    /// the effect is not to be begun.
    pub(crate) fn begins(&self) -> Result<(), CodedError> {
        let mut state = self.state();
        if state.over.is_past(&*self.time) {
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
