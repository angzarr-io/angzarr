//! Test-only: checks angzarr-embedded's Fluent catalogs against its errors. The check
//! is `lib.test.rs`; there is nothing to use here.
//!
//! It takes rust-support's `test-dir` (a dev-dependency): the source tree
//! the code scan is tried on is written in a `TestDir`, removed when the
//! guard drops, on a pass and on a panic alike.

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
