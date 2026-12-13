//! The host's executor, as angzarr sees it: [`Spawn`].
//!
//! angzarr is a library and the host is in control (IoC): no crate starts a
//! runtime or a thread of its own. Every task angzarr runs is handed to the
//! [`Spawn`] the host gives it: tokio's `Handle::spawn` on a server
//! (angzarr-embedded-host's `TokioSpawn`), `wasm_bindgen_futures::spawn_local`
//! in a browser, or a deterministic executor in a test. This crate links no
//! executor.

use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync};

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

#[cfg(target_arch = "wasm32")]
#[path = "spawn_wasm.test.rs"]
mod wasm_contract;

#[cfg(test)]
#[path = "spawn.test.rs"]
mod tests;
