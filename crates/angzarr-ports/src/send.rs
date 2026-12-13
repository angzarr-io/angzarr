//! `Send` where there are threads: the ports' one bound that differs by
//! target (ruling 12).
//!
//! On every target but `wasm32`, [`MaybeSend`] is `Send` and [`MaybeSync`]
//! is `Sync`: a store's futures are `Send`, so a server spawns them on a
//! multi-threaded runtime. On `wasm32` they bound nothing, so a browser
//! backend (IndexedDB, whose handles are not `Send`) implements the same
//! ports. There is one trait set; only these two bounds change.
//!
//! The bounds are angzarr-proto's, re-exported at this crate's root: one
//! definition for the store ports, the dispatch traits and the proto crates'
//! code, so a type that is `MaybeSend` for one is for every other. So is
//! [`Spawn`], the host's executor, which they bound.
//!
//! **Not supported:** a native backend whose futures are not `Send`. On a
//! native target the ports require `Send`, and there is no second set.

pub use angzarr_proto::{MaybeSend, MaybeSync, Spawn};
