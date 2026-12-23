//! angzarr-store-remote's integration tests, one binary (CLAUDE.md, Tests): a module
//! per subject, and the helpers they share.

mod contract;
mod daemon;
mod feed;
#[path = "../../src/on_tokio.test.rs"]
mod on_tokio;
