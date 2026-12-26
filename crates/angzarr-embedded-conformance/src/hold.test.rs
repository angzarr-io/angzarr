//! Business logic that hangs: calls that block their thread, as a loop without
//! end or a lock that never comes does, until a step lets them go.

use std::sync::{Condvar, Mutex, PoisonError};

use crate::tests::hosted::{until, SAFETY_NET};
use crate::tests::policy::locked;

/// Where calls block. Once let go it holds no call any more.
#[derive(Default)]
pub(crate) struct Hold {
    calls: Mutex<Calls>,
    changed: Condvar,
}

#[derive(Default)]
struct Calls {
    blocked: usize,
    gone: bool,
}

impl Hold {
    /// Blocks this thread until the step lets it go, or is itself gone.
    pub(crate) fn block(&self) {
        let mut calls = locked(&self.calls);
        calls.blocked += 1;
        let held = |calls: &mut Calls| !calls.gone;
        let waited = (self.changed).wait_timeout_while(calls, SAFETY_NET, held);
        let (mut calls, _) = waited.unwrap_or_else(PoisonError::into_inner);
        calls.blocked -= 1;
    }

    /// Every call goes on, now and from here on.
    pub(crate) fn let_go(&self) {
        locked(&self.calls).gone = true;
        self.changed.notify_all();
    }

    /// How many calls it blocks, a thread each.
    pub(crate) fn blocked(&self) -> usize {
        locked(&self.calls).blocked
    }

    /// Waits until it blocks `many`.
    pub(crate) fn blocks(&self, many: usize) {
        until("the calls hang", || self.blocked() == many);
    }
}
