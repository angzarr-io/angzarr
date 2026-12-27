//! The wasm32 [`Time`] contract, checked by building: compiled into the
//! wasm32 library (`just wasm`), not under `cfg(test)`, so a [`Time`] bound
//! a browser's timer cannot meet breaks that build.
//!
//! Why: a browser host's timer (a promise, a `setTimeout` callback) and
//! its randomness are neither `Send` nor `Sync`; were [`Time`] to ask for
//! them there, such a host could not hand the kernel its timer, and its
//! retries would run with no backoff and its SIMPLE calls with no deadline
//! (finding F27), its jitter drawn from std's address-keyed hasher (F28).
//!
//! And why the kernel moves into a task there: a kernel owns what it uses,
//! so a host spawns what runs on it. In a browser that task is not `Send`,
//! since the timer is not and neither is a handler's future; were
//! [`Settings`] or [`Kernel`] to ask for `Send` there, no browser could.

use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::BoxFuture;

use super::{Kernel, Time};
use crate::{Registry, Settings, Spawn};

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

    fn now(&self) -> crate::Timestamp {
        crate::Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }
}

/// The settings take the browser's timer, and the kernel over them, with a
/// handler's own state that is not `Send` beside it, is moved whole into a
/// task the browser's spawner runs.
const _: fn(Registry, &dyn Spawn) = |registry, spawner| {
    let timer = BrowserTimer {
        next_draw: Rc::new(Cell::new(0.5)),
    };
    let handler = Rc::clone(&timer.next_draw);
    let kernel = Kernel::new(Settings::new(registry).time_with(Arc::new(timer)));
    spawner.spawn(Box::pin(async move {
        kernel.time().sleep(Duration::ZERO).await;
        drop((handler, kernel));
    }));
};
