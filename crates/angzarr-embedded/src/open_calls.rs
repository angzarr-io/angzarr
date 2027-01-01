//! Which calls of business logic are open, and which of them were open together when their
//! program ended (BUS-STUCK-007).
//!
//! When a program ends with several events open, nobody can see which of them ended it. So
//! none of them counts as failed: only a crash of an event that was open alone does.
//!
//! - **What is open** is every call that this coordinator has begun to a
//!   [`Program`] and that has not ended: a handler's logic, or an
//!   upcaster, whose calls for commands and readers are open there too.
//! - **The first call found broken off** says for all that were open beside it
//!   that they were ([`OpenCalls::called`]), so each knows it whenever it hears of
//!   its own end ([`Step::was_beside`]), and an operator is told of them all at once.
//!
//! It holds up nothing: each event is given again after the pause of its own stream. So one
//! that ends its program each time and is never open alone is never counted.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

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
    /// Counts the calls, for a name of each.
    named: u64,
    open: Vec<Open>,
}

/// A call that has not ended.
struct Open {
    call: u64,
    program: Program,
    /// The stream whose event it is about; none, a caller's that is not told of here.
    stream: Option<Cover>,
    /// Its program ended while others were open there too.
    beside: bool,
}

impl State {
    /// The program of `call` ended: whether any other was open there, each of
    /// which is told; and, where this call is the first to find it, their streams
    /// and its own.
    fn broke_off(&mut self, call: u64) -> (bool, Vec<Cover>) {
        let Some(at) = self.open.iter().position(|open| open.call == call) else {
            return (false, Vec::new());
        };
        let ended = self.open.swap_remove(at);
        if ended.beside {
            return (true, Vec::new());
        }
        let mut found = Vec::new();
        for open in &mut self.open {
            if open.program == ended.program {
                open.beside = true;
                found.push(open.stream.clone());
            }
        }
        if found.is_empty() {
            return (false, Vec::new());
        }
        found.push(ended.stream);
        (true, found.into_iter().flatten().collect())
    }
}

impl OpenCalls {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The step of the handler `handler` on an event of `stream`, begun.
    pub(crate) fn step(&self, (handler, stream): (&str, &Cover)) -> Step {
        Step {
            calls: self.clone(),
            handler: handler.to_string(),
            stream: stream.clone(),
            beside: AtomicBool::new(false),
        }
    }

    /// What `call` to `program` answers, for `step`'s event, or for whoever else;
    /// `broke_off` says of an error that the program ended.
    pub(crate) async fn called<T, E>(
        &self,
        program: Program,
        step: Option<&Step>,
        (call, broke_off): (impl Future<Output = Result<T, E>>, impl FnOnce(&E) -> bool),
    ) -> Result<T, E> {
        let begun = Begun {
            calls: self,
            call: {
                let mut state = self.state();
                state.named += 1;
                let call = state.named;
                state.open.push(Open {
                    call,
                    program: program.clone(),
                    stream: step.map(|step| step.stream.clone()),
                    beside: false,
                });
                call
            },
        };
        let answered = call.await;
        if answered.as_ref().is_err_and(broke_off) {
            let (beside, found) = self.state().broke_off(begun.call);
            if let (true, Some(step)) = (beside, step) {
                step.beside.store(true, Ordering::Relaxed);
            }
            if !found.is_empty() {
                log::ended_with_several(&program.to_string(), &found);
            }
        }
        answered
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
        self.calls.state().open.retain(|open| open.call != call);
    }
}

/// A handler's step on one event, as its calls know it.
pub(crate) struct Step {
    calls: OpenCalls,
    handler: String,
    stream: Cover,
    /// A program ended with a call of it open, and others beside that.
    beside: AtomicBool,
}

impl Step {
    /// Whose it is.
    pub(crate) fn handler(&self) -> &str {
        &self.handler
    }

    /// Whether a program ended with others open beside it, so that this does not count as
    /// a crash of its event.
    pub(crate) fn was_beside(&self) -> bool {
        self.beside.load(Ordering::Relaxed)
    }

    pub(crate) fn calls(&self) -> &OpenCalls {
        &self.calls
    }

    /// The program of its handler.
    pub(crate) fn program(&self) -> Program {
        Program::Handler(self.handler.clone())
    }
}

#[cfg(test)]
#[path = "open_calls.test.rs"]
mod tests;
