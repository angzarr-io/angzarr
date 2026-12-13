//! The bounds and [`Spawn`] on `wasm32`, checked by building: compiled into
//! the wasm32 library (`just wasm` builds angzarr-proto beneath
//! angzarr-embedded), not under `cfg(test)`, so a bound a browser's handles
//! cannot meet breaks that build.
//!
//! Why: a browser's handles (IndexedDB's, a promise, a timer's callback) are
//! shared, single-threaded state, neither `Send` nor `Sync`. Were
//! [`MaybeSend`], [`MaybeSync`] or [`BoxFuture`] to ask for either on
//! `wasm32`, a browser backend could implement no store port and a browser
//! component no dispatch trait. And a browser host spawns with
//! `wasm_bindgen_futures::spawn_local`, whose queue is single-threaded and
//! whose tasks hold the page's handles: were [`Spawn`], or the task it
//! takes, to ask for `Send` there, such a host could not run angzarr's
//! tasks at all.

use std::cell::RefCell;
use std::rc::Rc;

use super::{BoxFuture, MaybeSend, MaybeSync, Spawn};

/// Bounded as the store ports and the dispatch traits bound what they hold.
fn held<T: MaybeSend + MaybeSync + ?Sized>(_: &T) {}

/// A browser's handle, neither `Send` nor `Sync`, meets both bounds, and a
/// future holding it is a [`BoxFuture`].
const _: fn() = || {
    let handle = Rc::new(7_u8);
    held(&handle);
    let _future: BoxFuture<'static, u8> = Box::pin(async move { *handle });
};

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
