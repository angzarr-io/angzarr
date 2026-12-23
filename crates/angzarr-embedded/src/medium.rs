//! Whether one store's medium takes writes, as its runtime knows it
//! (decision 14.200; angzarr-project's `health.md` section 4): refusing from
//! a write it refused until one lands, of the runtime's work or a test
//! write ([`angzarr_ports::EventStore::probe`]). Part of the store's
//! [`WriteWatch`](crate::WriteWatch), so every handle on the store tells and
//! asks the same one, and [`Observed::recover`](crate::Observed::recover)
//! waits on it.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

/// What a write that was answered well says of the medium.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Landed {
    /// The runtime's work reached it: it takes writes, and the test writes
    /// start again from their first wait.
    Work,
    /// A test write reached it: it takes a small write. The waits go on
    /// growing, since the work may still not fit.
    Test,
    /// Nothing: the write may have changed nothing, and a store lands such
    /// a write on a full disk as well.
    Nothing,
}

/// One store's medium.
#[derive(Default)]
pub(crate) struct Medium {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    refuses: bool,
    /// Whether the store was found lost or damaged: only a restart mends
    /// it, so it is tested no more.
    gone: bool,
    /// The test writes made since work last landed.
    tests: u32,
    /// How many times it was found to take writes: a wait that began at
    /// one count is over at the next.
    landings: u64,
    /// The recovery waiting on any of these, woken as one changes.
    waiting: Option<Waker>,
}

impl State {
    fn woken(&mut self) {
        if let Some(waiting) = self.waiting.take() {
            waiting.wake();
        }
    }
}

impl Medium {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// It refused a write; `told` is run before anyone can find it takes
    /// writes again, so what is told last is what is so.
    pub(crate) fn refused(&self, told: impl FnOnce()) {
        let mut state = self.state();
        state.refuses = true;
        told();
        state.woken();
    }

    /// Its store was found lost or damaged.
    pub(crate) fn gone(&self) {
        let mut state = self.state();
        state.gone = true;
        state.woken();
    }

    /// A write was answered well: `told` is run, as
    /// [`Medium::refused`]'s is, if it says the medium takes writes.
    pub(crate) fn landed(&self, landed: Landed, told: impl FnOnce()) {
        if landed == Landed::Nothing {
            return;
        }
        let mut state = self.state();
        state.refuses = false;
        state.landings += 1;
        if landed == Landed::Work {
            state.tests = 0;
        }
        told();
        state.woken();
    }

    /// The test writes made since work last landed, which the next one's
    /// wait grows by; and the count of landings that wait begins at.
    pub(crate) fn waiting_since(&self) -> (u32, u64) {
        let state = self.state();
        (state.tests, state.landings)
    }

    /// A test write is about to be made.
    pub(crate) fn tested(&self) {
        let mut state = self.state();
        state.tests = state.tests.saturating_add(1);
    }

    /// Ready once it refuses writes (`true`), or its store is gone
    /// (`false`).
    pub(crate) fn poll_refuses(&self, cx: &mut Context<'_>) -> Poll<bool> {
        let mut state = self.state();
        match (state.gone, state.refuses) {
            (true, _) => Poll::Ready(false),
            (false, true) => Poll::Ready(true),
            (false, false) => {
                state.waiting = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }

    /// Ready once a wait begun at `landings` is over before its time: a
    /// write landed since, or the store is gone.
    pub(crate) fn poll_changed(&self, cx: &mut Context<'_>, landings: u64) -> Poll<()> {
        let mut state = self.state();
        if state.gone || state.landings != landings {
            return Poll::Ready(());
        }
        state.waiting = Some(cx.waker().clone());
        Poll::Pending
    }
}
