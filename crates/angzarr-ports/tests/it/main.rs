//! angzarr-ports's integration tests, one binary (CLAUDE.md, Tests): a module
//! per subject. `just wasm-test` runs this binary for wasm32 under
//! wasm-bindgen-test-runner, which runs [`wasm`]'s tests alone.

mod capabilities;
mod contract;
mod delete_feature;
mod dyn_adapter;
mod error;
mod faulty;
mod meta;
mod migrate;
mod runtime_store;
mod send;
mod shared_handles;
mod stream_ref;
mod wasm;
