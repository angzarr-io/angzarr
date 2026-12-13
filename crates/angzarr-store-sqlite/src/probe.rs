//! What a host reads of a store before it opens one, on a connection the
//! host made (one [`crate::connect::reading`] made, say): the ledger, the
//! wire stamp, what an open would stamp or refuse, whether the file is
//! sound. Each reads and writes nothing else, and migrates nothing; none
//! opens a connection.

use angzarr_ports::{AppliedMigration, StoreError, WireStamp};
use sqlx::sqlite::SqliteConnection;

use crate::{Integrity, WireDetected};

/// The ledger of the store `conn` reaches, sqlx's record of the migrations
/// applied to it, whole and in version order (empty if it has none). For a
/// host that judges a store before an open migrates it, against
/// [`SqliteStore::build_migrations`](crate::SqliteStore::build_migrations).
pub async fn ledger(conn: &mut SqliteConnection) -> Result<Vec<AppliedMigration>, StoreError> {
    crate::migrations::ledger(conn).await
}

/// The wire stamp of the store `conn` reaches (decision 14.113): the
/// oldest and newest wire version its rows hold. `None` if the store
/// predates the stamp (its first open by a build that has it stamps it).
pub async fn wire_stamp(conn: &mut SqliteConnection) -> Result<Option<WireStamp>, StoreError> {
    crate::stamp::read(conn).await
}

/// Whether the database `conn` reaches is sound, checked whole, as
/// [`SqliteStore::integrity_check`](crate::SqliteStore::integrity_check)
/// checks an open store's: at any level, the store's own schema or not.
pub async fn integrity(conn: &mut SqliteConnection) -> Result<Integrity, StoreError> {
    crate::sqlite::integrity(conn).await
}

/// What opening the store `conn` reaches would stamp or refuse, counted by
/// the shape of its rows: nothing is written, so it can be run over many
/// stores first.
pub async fn detect_wire(conn: &mut SqliteConnection) -> Result<WireDetected, StoreError> {
    crate::stamp::survey(conn).await.map(|s| s.detected)
}
