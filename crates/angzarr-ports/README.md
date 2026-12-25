# angzarr-ports

The ports a store implements for angzarr, the in-memory store that passes
them all (`memory`), a wrapper that fails them on demand (`faulty`), and
the conformance suite every backend runs (`contract`). The crate's
documentation (`src/lib.rs`) is the reference; this file points at what
moved lately.

## The `purge` feature

Purging is a compile-time capability, the cargo feature `purge`, **off by
default**. The `Purge` port and each backend's implementation of it
(`MemoryStore`, `FaultyStore`, `angzarr-store-sqlite`) are in every build: a
history-destroying operation is visible, and says when it is not enabled (the
owner's ruling, 2026-12-12). A default build keeps all history: every purge
answers `StoreError::PurgeNotEnabled` (code
`angzarr-ports-store-purge-not-enabled`, whose message says to build with
`purge`) and removes nothing, and the code that removes history is compiled
only with the feature. The suite holds a default build to that (the
`purge_not_enabled` section) and a purge build to the purge (the `purge`
sections, which exist only with the feature). Reading a tombstone
(`tombstone`, `StreamDeleted`) is in every build, so a default build folds a
store that a purge build wrote. The feature propagates: `angzarr-store-sqlite/purge`,
`angzarr-embedded/purge`, `angzarr-bus/purge` and the test crates' `purge` all
enable `angzarr-ports/purge`. A product that purges (angzarr, Cherenkov,
taskloom, ctxloom) enables `purge` on the crate it depends on and ships both
flavours; `just check` runs lint and tests in both (`lint-purge`,
`test-purge`).
