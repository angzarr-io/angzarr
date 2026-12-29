//! Which calls of business logic are open, and which event ended its program
//! (BUS-STUCK-007).
//!
//! When a program ends with several events open, nobody can see which of them
//! ended it. So none of them loses a try: each is given again while nothing else
//! is open there, and only a crash of an event that was open alone counts as one
//! of its tries.
//!
//! - **What is open** is every call that this coordinator has begun to a
//!   [`Program`] and that has not ended: a handler's logic, or an
//!   upcaster, whose calls for commands and readers are open there too.
//! - **The first call found broken off** says for all that were open beside it
//!   that they were ([`OpenCalls::called`]), so each knows it whenever it hears of
//!   its own end, and an operator is told of them all at once.
//! - **An event so found is a suspect** ([`Step`]) until its step ends, whatever
//!   ends it. Its handler's suspects go one after another ([`OpenCalls::turn`]),
//!   and every other event of the handler waits for the last of them
//!   ([`OpenCalls::cleared`]).
//! - **One that ended the program alone, and has its dead letter for it**, is a
//!   suspect from the start when it is given again ([`OpenCalls::step`]).
//!
//! It is all in memory: a coordinator that ends forgets it, which costs no event a
//! try, but another round.

use std::future::{poll_fn, Future};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use angzarr_proto::v1::Cover;

use crate::log;

/// What ends as a whole, with every call that is open there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Program {
    /// The event handler's of this name.
    Handler(String),
    /// The upcaster of this aggregate, or of the event handler of this name.
    Upcaster(String),
}

impl std::fmt::Display for Program {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Program::Handler(name) => f.write_str(name),
            Program::Upcaster(of) => write!(f, "{of}/upcaster"),
        }
    }
}

/// The open calls of one runtime's programs. A clone is the same.
#[derive(Clone, Default)]
pub(crate) struct OpenCalls(Arc<Mutex<State>>);

#[derive(Default)]
struct State {
    /// Counts the calls and the steps, for a name of each.
    named: u64,
    open: Vec<Open>,
    /// The steps that are suspects, by what each must have to itself: the program
    /// that ended, and its handler's.
    suspects: Vec<(Program, u64)>,
    /// The suspect of each handler whose turn it is.
    turns: Vec<(Program, u64)>,
    waiting: Vec<Waker>,
}

/// A call that has not ended.
struct Open {
    call: u64,
    program: Program,
    /// Whose it is; none, a caller's that is not told of here.
    step: Option<OfStep>,
    /// Its program ended while others were open there too.
    beside: bool,
}

#[derive(Clone)]
struct OfStep {
    step: u64,
    handler: Program,
    stream: Cover,
}

impl State {
    fn name(&mut self) -> u64 {
        self.named += 1;
        self.named
    }

    fn is_suspect(&self, step: u64) -> bool {
        self.suspects.iter().any(|(_, suspect)| *suspect == step)
    }

    fn suspects(&mut self, program: &Program, of: &OfStep) {
        for program in [program, &of.handler] {
            let suspect = (program.clone(), of.step);
            if !self.suspects.contains(&suspect) {
                self.suspects.push(suspect);
            }
        }
    }

    /// Whether a call to `program` waits: a suspect's while any other is open
    /// there, and any other event's while there is a suspect.
    fn waits(&self, program: &Program, step: u64) -> bool {
        match self.is_suspect(step) {
            true => self.open.iter().any(|open| open.program == *program),
            false => self.is_narrowing(program),
        }
    }

    fn is_narrowing(&self, program: &Program) -> bool {
        self.suspects.iter().any(|(of, _)| of == program)
    }

    /// The program of `call` ended: whether any other was open there, each of
    /// which is told; and, where this call is the first to find it, their streams
    /// and its own.
    fn broke_off(&mut self, call: u64) -> (bool, Vec<Cover>) {
        let Some(at) = self.open.iter().position(|open| open.call == call) else {
            return (false, Vec::new());
        };
        let ended = self.open.swap_remove(at);
        let program = &ended.program;
        let mut found: Vec<_> = Vec::new();
        if !ended.beside {
            for open in &mut self.open {
                if open.program == *program {
                    open.beside = true;
                    found.push(open.step.clone());
                }
            }
        }
        let beside = ended.beside || !found.is_empty();
        if !beside {
            return (false, Vec::new());
        }
        let first = !ended.beside;
        found.push(ended.step.clone());
        let found: Vec<OfStep> = found.into_iter().flatten().collect();
        for of in &found {
            self.suspects(program, of);
        }
        let streams = found.into_iter().map(|of| of.stream);
        (true, if first { streams.collect() } else { Vec::new() })
    }
}

impl OpenCalls {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What `change` makes of the state, and whoever waits looks again.
    fn changed<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
        let mut state = self.state();
        let made = change(&mut state);
        let waiting = std::mem::take(&mut state.waiting);
        drop(state);
        waiting.into_iter().for_each(Waker::wake);
        made
    }

    /// `look`'s answer, once it has one.
    async fn once<T>(&self, mut look: impl FnMut(&mut State) -> Option<T>) -> T {
        poll_fn(|cx: &mut Context<'_>| {
            let mut state = self.state();
            if let Some(found) = look(&mut state) {
                return Poll::Ready(found);
            }
            let waker = cx.waker();
            if !state.waiting.iter().any(|known| known.will_wake(waker)) {
                state.waiting.push(waker.clone());
            }
            Poll::Pending
        })
        .await
    }

    /// The step of the handler `handler` on an event of `stream`, begun: a suspect's
    /// from the start, if its dead letter says that it `ended_it`.
    pub(crate) fn step(&self, (handler, stream): (&str, &Cover), ended_it: bool) -> Step {
        let handler = Program::Handler(handler.to_string());
        let mut state = self.state();
        let of = OfStep {
            step: state.name(),
            handler: handler.clone(),
            stream: stream.clone(),
        };
        if ended_it {
            state.suspects(&handler, &of);
        }
        drop(state);
        Step {
            calls: self.clone(),
            of,
            ended_it,
            beside: AtomicBool::new(false),
        }
    }

    /// What `call` to `program` answers, for `step`'s event, or for whoever else;
    /// `broke_off` says of an error that the program ended. Begun once `step` may:
    /// alone, if it is a suspect, and else after every suspect.
    pub(crate) async fn called<T, E>(
        &self,
        program: Program,
        step: Option<&Step>,
        (call, broke_off): (impl Future<Output = Result<T, E>>, impl FnOnce(&E) -> bool),
    ) -> Result<T, E> {
        let of = step.map(|step| step.of.clone());
        let begun = self.once(|state| {
            let waits = of.as_ref().is_some_and(|of| state.waits(&program, of.step));
            (!waits).then(|| {
                let call = state.name();
                state.open.push(Open {
                    call,
                    program: program.clone(),
                    step: of.clone(),
                    beside: false,
                });
                call
            })
        });
        let begun = Begun {
            calls: self,
            call: begun.await,
        };
        let answered = call.await;
        if answered.as_ref().is_err_and(broke_off) {
            let (beside, found) = self.changed(|state| state.broke_off(begun.call));
            if let (true, Some(step)) = (beside, step) {
                step.beside.store(true, Ordering::Relaxed);
            }
            if !found.is_empty() {
                log::ended_with_several(&program.to_string(), &found);
            }
        }
        answered
    }

    /// Whether an event of `step`'s handler that is no suspect waits.
    pub(crate) fn is_behind(&self, step: &Step) -> bool {
        let state = self.state();
        !state.is_suspect(step.of.step) && state.is_narrowing(&step.of.handler)
    }

    /// Resolves once `step`'s handler has no suspect.
    pub(crate) async fn cleared(&self, step: &Step) {
        self.once(|state| (!state.is_narrowing(&step.of.handler)).then_some(()))
            .await;
    }

    /// Resolves once it is the turn of `step`, a suspect: until it ends, every
    /// other suspect of its handler waits.
    pub(crate) async fn turn(&self, step: &Step) {
        let OfStep { step, handler, .. } = &step.of;
        self.once(|state| {
            let turn = state.turns.iter().find(|(of, _)| of == handler);
            match turn {
                Some((_, whose)) => (whose == step).then_some(()),
                None => {
                    state.turns.push((handler.clone(), *step));
                    Some(())
                }
            }
        })
        .await;
    }
}

/// A call that is open until this is dropped.
struct Begun<'a> {
    calls: &'a OpenCalls,
    call: u64,
}

impl Drop for Begun<'_> {
    fn drop(&mut self) {
        let call = self.call;
        (self.calls).changed(|state| state.open.retain(|open| open.call != call));
    }
}

/// A handler's step on one event, as its calls know it. Dropped, it is over, and
/// it is no suspect any more.
pub(crate) struct Step {
    calls: OpenCalls,
    of: OfStep,
    /// Its event has its dead letter for ending the program.
    ended_it: bool,
    /// Its last crash was one of several events.
    beside: AtomicBool,
}

impl Step {
    /// Whose it is.
    pub(crate) fn handler(&self) -> &str {
        match &self.of.handler {
            Program::Handler(name) | Program::Upcaster(name) => name,
        }
    }

    /// Whether it is given alone.
    pub(crate) fn is_suspect(&self) -> bool {
        self.calls.state().is_suspect(self.of.step)
    }

    /// Whether another step of its event would be a suspect's from the start.
    pub(crate) fn is_known(&self) -> bool {
        self.ended_it
    }

    /// Whether its program ended with others open beside it, so that this is no try
    /// of its event.
    pub(crate) fn was_beside(&self) -> bool {
        self.beside.load(Ordering::Relaxed)
    }

    /// It is given again.
    pub(crate) fn begins_again(&self) {
        self.beside.store(false, Ordering::Relaxed);
    }

    /// Its logic answered with it: it is no suspect any more.
    pub(crate) fn outlived(&self) {
        let step = self.of.step;
        self.calls.changed(|state| {
            state.suspects.retain(|(_, suspect)| *suspect != step);
            state.turns.retain(|(_, whose)| *whose != step);
        });
    }

    pub(crate) fn calls(&self) -> &OpenCalls {
        &self.calls
    }

    /// The program of its handler.
    pub(crate) fn program(&self) -> Program {
        self.of.handler.clone()
    }
}

impl Drop for Step {
    fn drop(&mut self) {
        self.outlived();
    }
}

#[cfg(test)]
#[path = "open_calls.test.rs"]
mod tests;
