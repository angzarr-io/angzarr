//! `Send` where there are threads: the one bound that differs by target,
//! for the store ports (ruling 12) and the kernel-facing dispatch traits
//! (owner ruling 2026-10-30) alike.
//!
//! On every target but `wasm32`, [`MaybeSend`] is `Send`, [`MaybeSync`] is
//! `Sync` and a [`BoxFuture`] is `Send`: what they bound (a store's futures,
//! a component's dispatch) is spawned on a multi-threaded runtime. On
//! `wasm32` they bound nothing, so a browser backend (IndexedDB, whose
//! handles are not `Send`) and a browser component implement the same
//! traits. There is one trait set; only these bounds change.
//!
//! They are defined here, in the dependency leaf, so that every crate that
//! bounds by them reaches the one definition: the sibling proto crates as
//! well as angzarr-ports and angzarr-router, which re-export them. A type
//! that is `MaybeSend` for one is for every other.
//!
//! [`Spawn`], the host's executor as angzarr sees it, is bounded by them
//! and so is here beside them: angzarr is a library and the host is in
//! control (IoC), so no crate starts a runtime or a thread of its own.
//! Every task angzarr runs is handed to the [`Spawn`] the host gives it:
//! tokio's `Handle::spawn` on a server (angzarr-embedded-host's
//! `TokioSpawn`), `wasm_bindgen_futures::spawn_local` in a browser, or a
//! deterministic executor in a test. Defined in the leaf, it reaches every
//! crate that starts a task (angzarr-embedded, which re-exports it, and the
//! gRPC coordinator alike), and this crate links no executor.
//!
//! **Not supported:** a native backend or component whose futures are not
//! `Send`. On a native target the bounds require `Send`, and there is no
//! second set.

use std::future::Future;
use std::pin::Pin;

/// `Send`, except on `wasm32`.
#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSend: Send {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Send + ?Sized> MaybeSend for T {}

/// `Send`, except on `wasm32`.
#[cfg(target_arch = "wasm32")]
pub trait MaybeSend {}
#[cfg(target_arch = "wasm32")]
impl<T: ?Sized> MaybeSend for T {}

/// `Sync`, except on `wasm32`.
#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSync: Sync {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Sync + ?Sized> MaybeSync for T {}

/// `Sync`, except on `wasm32`.
#[cfg(target_arch = "wasm32")]
pub trait MaybeSync {}
#[cfg(target_arch = "wasm32")]
impl<T: ?Sized> MaybeSync for T {}

/// A boxed future: `Send` on every target but `wasm32`.
#[cfg(not(target_arch = "wasm32"))]
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
/// A boxed future: `Send` on every target but `wasm32`.
#[cfg(target_arch = "wasm32")]
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// The host's executor: runs `task` to its end, on the host's terms.
///
/// The task is `Send` everywhere but `wasm32` ([`BoxFuture`]), and so is
/// the spawner ([`MaybeSend`], [`MaybeSync`]): a browser host spawns a task
/// whose futures hold non-`Send` handles, on a spawner that is itself
/// single-threaded.
pub trait Spawn: MaybeSend + MaybeSync {
    /// Run `task` until it ends. It never blocks the caller.
    fn spawn(&self, task: BoxFuture<'static, ()>);
}

#[cfg(test)]
#[path = "send.test.rs"]
mod tests;

#[cfg(target_arch = "wasm32")]
#[path = "send_wasm.test.rs"]
mod wasm_contract;
