//! The wasm32 [`Spawn`] contract, checked by building: compiled into the
//! wasm32 library (`just wasm`), not under `cfg(test)`, so a [`Spawn`]
//! bound a browser's executor cannot meet breaks that build.
//!
//! Why: a browser host spawns with `wasm_bindgen_futures::spawn_local`,
//! whose queue is single-threaded, and its tasks hold the page's handles
//! (`Rc`s, `JsValue`s), neither `Send` nor `Sync`. Were [`Spawn`], or the
//! task it takes, to ask for `Send` there, such a host could not run
//! angzarr's tasks at all.

use std::cell::RefCell;
use std::rc::Rc;

use angzarr_ports::BoxFuture;

use super::Spawn;

/// An executor as a browser's is: a single-threaded queue (`Rc`), neither
/// `Send` nor `Sync`.
struct BrowserSpawn {
    queued: Rc<RefCell<Vec<BoxFuture<'static, ()>>>>,
}

impl Spawn for BrowserSpawn {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.queued.borrow_mut().push(task);
    }
}

/// The browser's executor is a host's spawner, and takes a task that holds
/// a page's handle.
const _: fn() = || {
    let spawner: Rc<dyn Spawn> = Rc::new(BrowserSpawn {
        queued: Rc::new(RefCell::new(Vec::new())),
    });
    let page = Rc::new(RefCell::new(0_u32));
    spawner.spawn(Box::pin(async move {
        *page.borrow_mut() += 1;
    }));
};
