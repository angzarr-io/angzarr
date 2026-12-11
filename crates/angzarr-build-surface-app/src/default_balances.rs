//! DefaultBalances: a projector of the wallet's deposits alone, writing each
//! to its port, numbered by how many this instance has written. The port
//! is its dependency: the host builds it and hands the projector to the
//! generated `register_balances` (IoC audit F23); built by `Default`, as
//! the generated `register()` builds it, it writes to a port of its own.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::domain::*;

/// The projector's port: the balances it wrote, and whether to fail.
#[derive(Clone, Debug, Default)]
pub struct BalancePort {
    pub lines: Arc<Mutex<Vec<(u32, i64)>>>,
    pub fail: Arc<AtomicBool>,
}

#[derive(Clone, Debug, Default)]
pub struct DefaultBalances {
    pub port: BalancePort,
    pub written: u32,
}

impl DefaultBalances {
    /// A projector writing to `port`, none written yet.
    pub fn writing_to(port: &BalancePort) -> DefaultBalances {
        DefaultBalances {
            port: port.clone(),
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
