# angzarr-ports

The ports a store implements for angzarr, the in-memory store that passes
them all (`memory`), a wrapper that fails them on demand (`faulty`), and
the conformance suite every backend runs (`contract`). The crate's
documentation (`src/lib.rs`) is the reference.

## The `delete` feature

Deleting removes a stream's events for good. It is a compile-time capability, the cargo feature `delete`, **off by
default**. The `Delete` port and each backend's implementation of it
(`MemoryStore`, `FaultyStore`, `angzarr-store-sqlite`) are in every build: a
history-destroying operation is visible, and says when it is not enabled (the
owner's ruling). A default build keeps all history: every delete
answers `StoreError::DeleteNotEnabled` (code
`angzarr-ports-store-delete-not-enabled`, whose message says to build with
`delete`) and removes nothing, and the code that removes history is compiled
only with the feature. The suite holds a default build to that (the
`delete_not_enabled` section) and a delete build to the delete (the `delete`
sections, which exist only with the feature). Reading a tombstone
(`tombstone`, `StreamDeleted`) is in every build, so a default build folds a
store that a delete build wrote. The feature propagates: `angzarr-store-sqlite/delete`,
`angzarr-embedded/delete`, `angzarr-bus/delete` and the test crates' `delete` all
enable `angzarr-ports/delete`. A product that deletes enables `delete` on the crate it depends on and ships both
flavours; `just check` runs lint and tests in both (`lint-delete`,
`test-delete`).
