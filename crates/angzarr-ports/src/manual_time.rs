//! The clock of a test: [`ManualTime`].

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::{Poll, Waker};
use std::time::Duration;

use crate::{BoxFuture, Time, Timestamp};

/// The host's time in a test: it stands still until the test moves it, and
/// a sleep ends when it has moved that far since the sleep was made.
#[derive(Debug, Default)]
pub struct ManualTime {
    state: Mutex<Moved>,
}

#[derive(Debug, Default)]
struct Moved {
    /// How far it has moved: what a sleep is measured on.
    passed: Duration,
    /// What the wall clock was set back by.
    set_back: Duration,
    asked: Vec<Duration>,
    waiting: Vec<Waker>,
}

/// Where the clock stands when a test starts, so that it can be set back.
const START: Duration = Duration::from_secs(1_000_000);

impl ManualTime {
    fn state(&self) -> MutexGuard<'_, Moved> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The spans slept for, in order.
    pub fn asked(&self) -> Vec<Duration> {
        self.state().asked.clone()
    }

    /// Time passes.
    pub fn pass(&self, span: Duration) {
        let waiting = {
            let mut state = self.state();
            state.passed += span;
            std::mem::take(&mut state.waiting)
        };
        waiting.into_iter().for_each(Waker::wake);
    }

    /// The wall clock is set back, as an operator or NTP sets it; what sleeps
    /// sleeps on.
    pub fn set_back(&self, span: Duration) {
        self.state().set_back += span;
    }
}

impl Time for ManualTime {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        let ends = {
            let mut state = self.state();
            state.asked.push(after);
            state.passed.saturating_add(after)
        };
        Box::pin(std::future::poll_fn(move |cx| {
            let mut state = self.state();
            if state.passed >= ends {
                return Poll::Ready(());
            }
            state.waiting.push(cx.waker().clone());
            Poll::Pending
        }))
    }

    fn now(&self) -> Timestamp {
        let state = self.state();
        Timestamp::UNIX_EPOCH + START + state.passed - state.set_back
    }

    fn steady(&self) -> Duration {
        self.state().passed
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

#[cfg(test)]
#[path = "manual_time.test.rs"]
mod tests;
