//! The steps of one event handler that wait for the store to take writes again
//! ([`DiskWaits`]), as those who wait for their answer are told of them
//! ([`crate::EventHandlers`]).
//!
//! A step waits for as long as it takes, so that its event goes on with the
//! first write that lands (C-2269). A caller does not: his call is attempted,
//! and its own failure is his answer (angzarr-project's `health.md` section 3).

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::{Poll, Waker};

use angzarr_bus::event_hub::StreamKey;
use angzarr_router::error::CodedError;

/// See the module.
#[derive(Default)]
pub(crate) struct DiskWaits {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The step that waits on each stream: one at a time works on one.
    steps: HashMap<StreamKey, Waiting>,
    /// How many waits have begun.
    begun: u64,
    /// Who waits for one to begin or to be let go.
    wakers: Vec<Waker>,
}

impl State {
    /// `waker` is woken at the next change.
    fn told(&mut self, waker: &Waker) {
        if !self.wakers.iter().any(|one| one.will_wake(waker)) {
            self.wakers.push(waker.clone());
        }
    }

    fn changed(&mut self) {
        self.wakers.drain(..).for_each(Waker::wake);
    }
}

struct Waiting {
    /// Its number, in the order in which the waits began.
    number: u64,
    /// What the disk kept from being saved failed so; none, the step has not
    /// begun its work.
    met: Option<CodedError>,
}

/// What a caller finds that waits for the disk in his place.
#[derive(Debug, PartialEq)]
pub(crate) enum Found {
    /// The step on his events could not be saved, for this.
    Failed(CodedError),
    /// A step that has not been tried since he called.
    Untried,
}

impl DiskWaits {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The step on `stream` waits, from now until this is dropped, having `met`
    /// that failure if it was tried.
    pub(crate) fn begin(&self, stream: &StreamKey, met: Option<&CodedError>) -> DiskWait<'_> {
        let mut state = self.state();
        state.begun += 1;
        let number = state.begun;
        let met = met.cloned();
        (state.steps).insert(stream.clone(), Waiting { number, met });
        state.changed();
        DiskWait {
            waits: self,
            stream: stream.clone(),
            number,
        }
    }

    /// How many waits have begun: what a caller names the moment of his call by.
    pub(crate) fn begun(&self) -> u64 {
        self.state().begun
    }

    /// Resolves once a step on `stream` waits, or `places` steps do, which are
    /// all that work at once; `since` is when he called ([`Self::begun`]).
    pub(crate) fn found<'a>(
        &'a self,
        stream: &'a StreamKey,
        places: usize,
        since: u64,
    ) -> impl Future<Output = Found> + 'a {
        std::future::poll_fn(move |cx| {
            let mut state = self.state();
            match state.steps.get(stream) {
                Some(Waiting {
                    number,
                    met: Some(met),
                }) if *number > since => return Poll::Ready(Found::Failed(met.clone())),
                Some(_) => return Poll::Ready(Found::Untried),
                None if state.steps.len() >= places => return Poll::Ready(Found::Untried),
                None => {}
            }
            state.told(cx.waker());
            Poll::Pending
        })
    }

    /// The store takes writes: every step that waits goes on.
    pub(crate) fn let_go(&self) {
        let mut state = self.state();
        state.steps.clear();
        state.changed();
    }
}

/// One step's wait ([`DiskWaits::begin`]).
pub(crate) struct DiskWait<'a> {
    waits: &'a DiskWaits,
    stream: StreamKey,
    number: u64,
}

impl DiskWait<'_> {
    fn waits_in(&self, state: &State) -> bool {
        (state.steps.get(&self.stream)).is_some_and(|one| one.number == self.number)
    }

    /// Resolves once the step may go on ([`DiskWaits::let_go`]).
    pub(crate) fn let_go(&self) -> impl Future<Output = ()> + '_ {
        std::future::poll_fn(move |cx| {
            let mut state = self.waits.state();
            if !self.waits_in(&state) {
                return Poll::Ready(());
            }
            state.told(cx.waker());
            Poll::Pending
        })
    }
}

impl Drop for DiskWait<'_> {
    fn drop(&mut self) {
        let mut state = self.waits.state();
        if self.waits_in(&state) {
            state.steps.remove(&self.stream);
        }
    }
}
