//! DefaultBalances: a projector of the wallet's deposits alone, writing each
//! to its port, numbered by how many this instance has written. The
//! generated `register()` builds it by `Default`, so its port is the one
//! of the thread that registers it ([`BalancePort::of_this_thread`]): a
//! test reads what the projector the generated registration built wrote.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::domain::*;

/// The projector's port: the balances it wrote, and whether to fail.
#[derive(Clone, Debug, Default)]
pub struct BalancePort {
    pub lines: Arc<Mutex<Vec<(u32, i64)>>>,
    pub fail: Arc<AtomicBool>,
}

impl BalancePort {
    /// This thread's port: every projector built on it writes here.
    pub fn of_this_thread() -> BalancePort {
        thread_local! {
            static PORT: BalancePort = BalancePort::default();
        }
        PORT.with(BalancePort::clone)
    }
}

#[derive(Clone, Debug)]
pub struct DefaultBalances {
    pub port: BalancePort,
    pub written: u32,
}

/// A projector writing to this thread's port, none written yet.
impl Default for DefaultBalances {
    fn default() -> Self {
        DefaultBalances {
            port: BalancePort::of_this_thread(),
            written: 0,
        }
    }
}

impl Balances for DefaultBalances {
    async fn deposited(&mut self, event: &Deposited, _ctx: &ProjectionContext) -> Result<(), Bug> {
        if self.port.fail.load(Ordering::SeqCst) {
            return Err(Bug::new("surface-balances-down").arg("cents", event.cents));
        }
        self.written += 1;
        let mut lines = self.port.lines.lock().expect("the port's lock");
        lines.push((self.written, event.cents));
        Ok(())
    }
}

#[cfg(test)]
#[path = "default_balances.test.rs"]
mod tests;
