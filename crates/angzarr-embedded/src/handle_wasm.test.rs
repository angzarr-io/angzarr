//! The wasm32 [`Time`] contract, checked by building: compiled into the
//! wasm32 library (`just wasm`), not under `cfg(test)`, so a [`Time`] bound
//! a browser's timer cannot meet breaks that build.
//!
//! Why: a browser host's timer (a promise, a `setTimeout` callback) and
//! its randomness are neither `Send` nor `Sync`; were [`Time`] to ask for
//! them there, such a host could not hand the kernel its timer, and its
//! retries would run with no backoff and its SIMPLE calls with no deadline
//! (finding F27), its jitter drawn from std's address-keyed hasher (F28).

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use angzarr_ports::BoxFuture;

use super::{Kernel, Time};
use crate::Registry;

/// A timer and randomness holding what a browser's do: shared, single
/// threaded state (`Rc`), neither `Send` nor `Sync`.
struct BrowserTimer {
    next_draw: Rc<Cell<f64>>,
}

impl Time for BrowserTimer {
    fn sleep(&self, _backoff: Duration) -> BoxFuture<'_, ()> {
        let held = Rc::clone(&self.next_draw);
        Box::pin(async move { drop(held) })
    }

    fn draw(&self) -> f64 {
        self.next_draw.get()
    }

    fn now(&self) -> std::time::SystemTime {
        std::time::SystemTime::UNIX_EPOCH
    }
}

/// The kernel takes the browser's timer.
const _: fn(&Registry) = |registry| {
    let timer = BrowserTimer {
        next_draw: Rc::new(Cell::new(0.5)),
    };
    drop(Kernel::new(registry).time_with(&timer));
};
