//! The bounds on `wasm32`, checked by building: compiled into the wasm32
//! library (`just wasm` builds angzarr-proto beneath angzarr-embedded), not
//! under `cfg(test)`, so a bound a browser's handles cannot meet breaks that
//! build.
//!
//! Why: a browser's handles (IndexedDB's, a promise, a timer's callback) are
//! shared, single-threaded state, neither `Send` nor `Sync`. Were
//! [`MaybeSend`], [`MaybeSync`] or [`BoxFuture`] to ask for either on
//! `wasm32`, a browser backend could implement no store port and a browser
//! component no dispatch trait.

use std::rc::Rc;

use super::{BoxFuture, MaybeSend, MaybeSync};

/// Bounded as the store ports and the dispatch traits bound what they hold.
fn held<T: MaybeSend + MaybeSync + ?Sized>(_: &T) {}

/// A browser's handle, neither `Send` nor `Sync`, meets both bounds, and a
/// future holding it is a [`BoxFuture`].
const _: fn() = || {
    let handle = Rc::new(7_u8);
    held(&handle);
    let _future: BoxFuture<'static, u8> = Box::pin(async move { *handle });
};
