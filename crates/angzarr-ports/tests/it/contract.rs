//! The conformance suite, every section, run against the shipped
//! `MemoryStore` (ruling 13: it must pass all of it).
//!
//! tests/it/meta.rs proves each check can fail.
//!
//!
//! # Rulings (the owner)
//!
//! - **RULED(1) The stream key** is `StreamRef { aggregate, edition, root }`.
//! - **RULED(2) Append** takes an explicit `expected`; core passes
//!   `pages[0].sequence` (`append_refuses_a_stale_first_sequence`).
//! - **RULED(3) A missing stream** reads as an empty slice at 0; `head` is
//!   provided.
//! - **RULED(4), then withdrawn: no `find_triggered`.** A fact's events carry its derived command id as their
//!   cause, so `find_command` is the fact lookup too
//!   (`find_command_finds_a_retried_facts_events_by_its_id`). A refusal
//!   fact (14.31) takes the REFUSED command's `command_id` as its id and
//!   lands on the exact stream of the policy's trigger
//!   (`find_command_finds_a_refusal_fact_on_the_trigger_stream_by_the_refused_id`).
//! - **RULED(5) Snapshots** are a separate `SnapshotStore`, last written
//!   kept, the caller judging; a snapshot is written in the write of the
//!   events it is taken after, landing with them or not at all.
//! - **RULED(6) Positions** are the next sequence, `u64`, 0 when never
//!   written.
//! - **RULED(7, 8, 18, A, U1) NO UNIT OF WORK** (the owner's ruling:
//!   there is no cross-stream unit, and a step-scoped unit is "just
//!   write"). There is no unit type. A step makes ONE atomic
//!   `EventStore::write`: optionally one stream's pages at an expected
//!   length, with its positions, all landing or none;
//!   no transaction is held open, and a race is caught by the expected
//!   length (`a_write_lands_its_events_and_positions_together`,
//!   `a_refused_write_lands_nothing`,
//!   `a_position_only_write_is_a_step_with_no_stream`,
//!   `two_writers_racing_on_one_stream_land_one`). Dedup reads
//!   come before the write.
//! - **RULED(9) No commit position.** angzarr has no global or
//!   store-wide position: ordering is per stream (decision 14.35).
//! - **RULED(10) Delete** is opt-in, its own call, and deletes a stream's
//!   events, snapshot, command ids and dead letters but KEEPS the stream: it
//!   appends ONE tombstone (`angzarr_ports::tombstone::StreamDeleted`) at the
//!   next sequence, so sequences never restart, the stream stays listed, a
//!   later write continues after the tombstone, and readers fold it as an
//!   ordinary event. A repeat delete removes the events after the last
//!   tombstone and adds a tombstone only if it removed any; old tombstones
//!   stay. The positions on the stream stay and stay true. This supersedes
//!   14.68 (a delete removed the stream whole; a driver found it gone by its
//!   listing and forgot it).
//! - **A handler's records only refer to streams** (its positions and
//!   marks), so they are kept on one the store holds nothing
//!   of (`a_position_needs_no_edition_the_store_holds`).
//! - **RULED(12) One trait set,** `Send` except on `wasm32`
//!   (`MaybeSend`/`MaybeSync`); native non-`Send` backends unsupported
//!   (tests/it/send.rs, tests/it/wasm.rs).
//! - **RULED(13) `MemoryStore` ships** behind `memory`, a real backend held
//!   to the whole suite.
//! - **RULED(14) Errors** are this crate's, `angzarr-ports-*`
//!   (tests/it/error.rs), every stream boxed behind constructors and
//!   `StoreError::stream()`; at most 64 bytes (`the_error_stays_small`).
//!   An error is a code and args, never English (14.37): a `Cause` is an
//!   adapter's code and args, and the display is the code then its args
//!   (`no_store_error_carries_rendered_text`).
//! - **RULED(15) dyn** (the owner's ruling): a dyn twin only where a
//!   caller needs one: `DynReadUntilTime`
//!   (tests/it/dyn_adapter.rs).
//! - **RULED(16) All now:** read units, watch and core's three reads,
//!   each an opt-in trait with its own section.
//! - **RULED(17)** `find_command`, `Uuid` by value.
//! - **RULED(D) Read units** carry `covers`, `read`, `head` and
//!   `read_snapshot`, at the unit's moment.
//! - **RULED(E) `read_until_time`** answers a `Slice`.
//! - **RULED(G) `ListStreams`** is opt-in, required of any backend serving
//!   angzarr's `QueryService`.
//! - **RULED `Processed`** is opt-in: one handler's record, its positions
//!   above 0, per stream, in `ListStreams`' order, which a delete never
//!   touches (14.68). Nothing orders positions across streams beyond that
//!   listing order.
//! - **RULED(H) The wasm suite runs** (`just wasm-test`, in `just check`).
//!
//! - **RULED(W1) The write's shape:** `write(Write { owner, events:
//!   Option<Append { stream, expected, pages, snapshot }>, marks: &[Mark {
//!   stream, expected, next }], failure: Option<FailedEvent> })
//!   -> Result<Written { next_sequence: Option<u64> }>`.
//! - **RULED(423, 436) Dead letters are failed events, opt-in
//!   (`DeadLetterStore`):** one of a handler and a stream, on the event its
//!   position stays at, written by the write that says the handler failed
//!   (`a_failed_event_is_kept_where_its_handler_stays`); the event failing
//!   again counts on the letter; it goes in the write that moves the
//!   position (`a_position_moved_takes_its_letter_and_no_other`) and with
//!   its stream by a delete.
//! - **RULED(W2) Positions are written only in a write;** `PositionStore`
//!   is reads alone.

//! # Still flagged for the owner
//!
//! - **FLAG(X1) `Export`** (the store export/import plan, D2 (a), not yet
//!   ruled): every row a store keeps, as stored, at one moment, one stream
//!   at a time in `StreamRef`'s order; the
//!   `export*` sections. It answers a `Vec` at once, as the ports take no
//!   stream type (no dependency beyond prost): a store too large for that
//!   needs a paged form.
//!
//! # Migrations and backups (the owner's review)
//!
//! Opt-in [`Migrations`](angzarr_ports::Migrations) and
//! [`Backup`](angzarr_ports::Backup) (`src/migrate.rs`), store-agnostic and
//! after the common shape of SQL migrators (the owner: "largely mimic the
//! ideas and flows of sqlx migrate and other SQL migrators"): a build's
//! versioned set, a store's ledger, `info`, `validate`, `run`, `run_to`
//! and `undo_to`, under the store's lock (`tests/it/migrate.rs` holds the
//! judging and planning). The shape is APPROVED, and M2, M3, M4', M5, M6,
//! M8 and M9 with it. RULED (M4): every open, reading or writing, runs
//! what is pending, and refuses a store newer than the build, dirty or
//! changed, untouched.
//!
//! - **RULED(M1) Undo and run to a target are in** (the
//!   owner): a migration may have a down; `run_to` and `undo_to` run
//!   under the same lock and validation, an undo in reverse order and
//!   refused, nothing changed, past a migration with no down
//!   (`MigrationIrreversible`); a target neither 0 nor in the build is
//!   refused (`MigrationUnknown`); an open still runs only forward.
//! - **RULED(M2) A version is a `u64`** (sqlx's `i64`, never negative in
//!   practice); a checksum is bytes, compared whole.
//! - **RULED(M3) Missing and newer are told apart:** an applied version
//!   unknown to the build is `Newer` above the build's highest (Flyway's
//!   "future"), `Missing` below it. sqlx reports both as one
//!   `VersionMissing`; the adapter tells them apart by the build's highest.
//! - **RULED(M4') The refusals are the ports' own codes:** `NewerThanBuild {
//!   applied, build }`, `MigrationFailed { version }` (sqlx's `Dirty`),
//!   `MigrationChanged { version, name }` (`VersionMismatch`), `MigrationMissing
//!   { version }` and `BackupExists { target }`. `validate`'s precedence:
//!   failed, newer, changed, missing (sqlx checks dirty first, then
//!   missing, then each checksum in version order).
//! - **RULED(M5) The lock is the store's,** promised only as an effect:
//!   two migrators at once apply each migration once
//!   (`opening_an_older_store_twice_at_once_applies_each_migration_once`).
//!   No `lock`/`unlock` in the port: sqlx's are a backend's (on SQLite a
//!   no-op, so the adapter's `BEGIN IMMEDIATE` is the lock).
//! - **RULED(M6) `info` and `validate` are judged in the port**
//!   (`migrate::info`, `migrate::validate`, the traits' defaults), from the
//!   two lists an adapter gives; an adapter gives `migrations`, `applied`
//!   and `run`. The ledger's `installed_on` and `execution_time` are data,
//!   never compared.
//! - **RULED(M7) An open with migrations pending backs the store up
//!   first** (the owner's ruling), through `Backup`, beside it: for a
//!   file `state.db`, `state.db.pre-<applied level>-<UTC time>`; so does an
//!   undo that reverts anything. An open with nothing pending, or refused,
//!   takes none.
//! - **RULED(M8) Backup has no analogue in these migrators:** Flyway,
//!   golang-migrate, refinery, diesel and sqlx take none, leaving it to the
//!   operator, so it is its own trait, not part of `Migrations`.
//! - **RULED(M9) No dyn twins yet** (`DynMigrations`, `DynBackup`).

#![cfg(not(target_arch = "wasm32"))]

#[cfg(not(all(feature = "contract", feature = "memory")))]
compile_error!("the suite runs on MemoryStore: run `just test` (every feature)");

use angzarr_ports::memory::{BackupSlot, MemoryStore};
use angzarr_ports::{EventStore, StoreError};

fn pair() -> (MemoryStore, MemoryStore) {
    let a = MemoryStore::new();
    (a.clone(), a)
}

mod base {
    use super::*;
    angzarr_ports::store_contract!(base, #[tokio::test], MemoryStore::new());
}

/// A reactor's start is over by the time its caller gives.
mod callers_time {
    use super::*;
    angzarr_ports::store_contract!(callers_time, #[tokio::test], MemoryStore::new());
}

mod shared_handles {
    use super::*;
    angzarr_ports::store_contract!(shared_handles, #[tokio::test], pair());
}

mod shared_handles_read {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_read, #[tokio::test], pair());
}

#[cfg(feature = "delete")]
mod shared_handles_read_delete {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_read_delete, #[tokio::test], pair());
}

mod shared_handles_watch {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_watch, #[tokio::test], pair());
}

mod read_one_handle {
    use super::*;
    angzarr_ports::store_contract!(read_one_handle, #[tokio::test], MemoryStore::new());
}

#[cfg(feature = "delete")]
mod read_one_handle_delete {
    use super::*;
    angzarr_ports::store_contract!(read_one_handle_delete, #[tokio::test], MemoryStore::new());
}

#[cfg(feature = "delete")]
mod delete {
    use super::*;
    angzarr_ports::store_contract!(delete, #[tokio::test], MemoryStore::new());
}

#[cfg(not(feature = "delete"))]
mod delete_not_enabled {
    use super::*;
    angzarr_ports::store_contract!(delete_not_enabled, #[tokio::test], MemoryStore::new());
}

/// A delete and a write, one after the other: nothing in memory is under way while
/// another is.
#[cfg(feature = "delete")]
mod races_delete {
    use super::*;
    use angzarr_ports::MaybeSend;
    use std::future::Future;

    struct InTurn(MemoryStore);

    impl angzarr_ports::contract::RaceFixture for InTurn {
        type Store = MemoryStore;

        async fn store(&self) -> MemoryStore {
            self.0.clone()
        }

        async fn race<A, B, FA, FB>(
            &self,
            first: impl FnOnce(MemoryStore) -> FA,
            second: impl FnOnce(MemoryStore) -> FB,
        ) -> (A, B)
        where
            A: MaybeSend + 'static,
            B: MaybeSend + 'static,
            FA: Future<Output = A> + MaybeSend + 'static,
            FB: Future<Output = B> + MaybeSend + 'static,
        {
            (first(self.0.clone()).await, second(self.0.clone()).await)
        }
    }

    angzarr_ports::store_contract!(races_delete, #[tokio::test], InTurn(MemoryStore::new()));
}

mod watch {
    use super::*;
    angzarr_ports::store_contract!(watch, #[tokio::test], MemoryStore::new());
}

mod notify {
    use super::*;
    angzarr_ports::store_contract!(notify, #[tokio::test], MemoryStore::new());
}

mod shared_handles_notify {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_notify, #[tokio::test], pair());
}

mod follow {
    use super::*;
    angzarr_ports::store_contract!(follow, #[tokio::test], MemoryStore::new());
}

#[cfg(feature = "delete")]
mod follow_delete {
    use super::*;
    angzarr_ports::store_contract!(follow_delete, #[tokio::test], MemoryStore::new());
}

mod follow_letters {
    use super::*;
    angzarr_ports::store_contract!(follow_letters, #[tokio::test], MemoryStore::new());
}

mod follow_import {
    use super::*;
    angzarr_ports::store_contract!(follow_import, #[tokio::test], MemoryStore::new());
}

mod until_time {
    use super::*;
    angzarr_ports::store_contract!(until_time, #[tokio::test], MemoryStore::new());
}

mod list_streams {
    use super::*;
    angzarr_ports::store_contract!(list_streams, #[tokio::test], MemoryStore::new());
}

#[cfg(feature = "delete")]
mod list_streams_delete {
    use super::*;
    angzarr_ports::store_contract!(list_streams_delete, #[tokio::test], MemoryStore::new());
}

mod processed {
    use super::*;
    angzarr_ports::store_contract!(processed, #[tokio::test], MemoryStore::new());
}

#[cfg(feature = "delete")]
mod processed_delete {
    use super::*;
    angzarr_ports::store_contract!(processed_delete, #[tokio::test], MemoryStore::new());
}

mod dead_letters {
    use super::*;
    angzarr_ports::store_contract!(dead_letters, #[tokio::test], MemoryStore::new());
}

mod dead_letters_watch {
    use super::*;
    angzarr_ports::store_contract!(dead_letters_watch, #[tokio::test], MemoryStore::new());
}

#[cfg(feature = "delete")]
mod dead_letters_delete {
    use super::*;
    angzarr_ports::store_contract!(dead_letters_delete, #[tokio::test], MemoryStore::new());
}

mod export {
    use super::*;
    angzarr_ports::store_contract!(export, #[tokio::test], MemoryStore::new());
}

mod shared_handles_export {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_export, #[tokio::test], pair());
}

#[cfg(feature = "delete")]
mod export_delete {
    use super::*;
    angzarr_ports::store_contract!(export_delete, #[tokio::test], MemoryStore::new());
}

mod export_dead_letters {
    use super::*;
    angzarr_ports::store_contract!(export_dead_letters, #[tokio::test], MemoryStore::new());
}

mod export_every_kind {
    use super::*;
    angzarr_ports::store_contract!(export_every_kind, #[tokio::test], MemoryStore::new());
}

mod buffer {
    use super::*;
    angzarr_ports::store_contract!(buffer, #[tokio::test], MemoryStore::new());
}

mod shared_handles_buffer {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_buffer, #[tokio::test], pair());
}

mod buffer_export_import {
    use super::*;
    angzarr_ports::store_contract!(buffer_export_import, #[tokio::test], MemoryStore::new());
}

mod import {
    use super::*;
    angzarr_ports::store_contract!(import, #[tokio::test], MemoryStore::new());
}

mod import_watch {
    use super::*;
    angzarr_ports::store_contract!(import_watch, #[tokio::test], MemoryStore::new());
}

/// The runtime's operational state, in memory.
mod runtime_state {
    use super::*;
    angzarr_ports::runtime_store_contract!(#[tokio::test], MemoryStore::new());
    mod shared {
        use super::*;
        angzarr_ports::runtime_store_contract!(shared_handles, #[tokio::test], pair());
    }
    mod export {
        use super::*;
        angzarr_ports::runtime_store_contract!(export, #[tokio::test], MemoryStore::new());
    }
    mod import {
        use super::*;
        angzarr_ports::runtime_store_contract!(import, #[tokio::test], MemoryStore::new());
    }
    mod follow {
        use super::*;
        angzarr_ports::runtime_store_contract!(follow, #[tokio::test], MemoryStore::new());
    }
    mod counted {
        use super::*;
        angzarr_ports::runtime_store_contract!(counted, #[tokio::test], MemoryStore::new());
    }
    mod counted_import {
        use super::*;
        angzarr_ports::runtime_store_contract!(counted_import, #[tokio::test], MemoryStore::new());
    }
    #[cfg(feature = "delete")]
    mod counted_delete {
        use super::*;
        angzarr_ports::runtime_store_contract!(counted_delete, #[tokio::test], MemoryStore::new());
    }
}

mod export_import {
    use super::*;
    angzarr_ports::store_contract!(export_import, #[tokio::test], MemoryStore::new());
}

/// An export says what it was taken from: `MemoryStore`'s package.
#[test]
fn a_memory_store_names_its_backend_by_its_package() {
    use angzarr_ports::Export;
    assert_eq!(MemoryStore::new().backend(), "angzarr-ports");
}

/// The backup section's fixture on `MemoryStore`: a target is a
/// [`BackupSlot`].
struct MemoryBackups;

impl angzarr_ports::contract::BackupFixture for MemoryBackups {
    type Store = MemoryStore;
    type Target = BackupSlot;

    async fn store(&self) -> MemoryStore {
        let store = MemoryStore::new();
        let (stream, pages) = angzarr_ports::contract::migration_content();
        angzarr_ports::contract::append(&store, stream, 0, &pages)
            .await
            .unwrap();
        store
    }

    fn vacant(&self) -> BackupSlot {
        BackupSlot::new()
    }

    async fn occupied(&self) -> BackupSlot {
        let occupant = MemoryStore::new();
        let (stream, pages) = occupant_content();
        angzarr_ports::contract::append(&occupant, stream, 0, &pages)
            .await
            .unwrap();
        BackupSlot::holding(occupant)
    }

    async fn occupied_intact(&self, target: &BackupSlot) -> bool {
        let Some(store) = target.store() else {
            return false;
        };
        let (stream, pages) = occupant_content();
        let (other, _) = angzarr_ports::contract::migration_content();
        let theirs = store.read(stream, 0, None).await.map(|s| s.pages);
        let ours = store.read(other, 0, None).await.map(|s| s.pages);
        theirs == Ok(pages) && ours == Ok(vec![])
    }

    async fn open_backup(&self, target: &BackupSlot) -> Result<MemoryStore, StoreError> {
        Ok(target.store().expect("a backup is in the slot"))
    }
}

/// What an occupied slot holds: no backup of the fixture's stores.
fn occupant_content() -> (
    angzarr_ports::StreamRef<'static>,
    Vec<angzarr_ports::angzarr_proto::v1::EventPage>,
) {
    (
        angzarr_ports::contract::main_stream("occupant", 9),
        vec![angzarr_ports::contract::page(0, 9)],
    )
}

mod migrations {
    use super::*;
    angzarr_ports::store_contract!(
        migrations,
        #[tokio::test],
        MemoryStore::new()
    );
}

mod backup {
    use super::*;
    angzarr_ports::store_contract!(
        backup,
        #[tokio::test],
        MemoryBackups
    );
}
