//! angzarr-ports' [`Migrations`] and [`Backup`] on SQLite, through sqlx's
//! migrator: the build's set is the [`Migrator`]'s, a migration is applied
//! with `Migrate::apply` and undone with `Migrate::revert` (each recording
//! itself in sqlx's ledger, `_sqlx_migrations`), and the port's own
//! `validate`, `plan_run` and `plan_undo` judge what to do, so a newer
//! store is told from a missing migration (sqlx's one `VersionMissing`).
//! Two things are this adapter's own statements: reading the ledger whole
//! (sqlx's `list_applied_migrations` gives a version and a checksum alone),
//! and the backup, `VACUUM INTO`.
//!
//! Every open migrates (the owner, 2026-10-31): to write or to read, a
//! store with migrations pending is backed up as its connections say
//! (`Backups`; beside it, as `connect` makes them), then migrated,
//! under `BEGIN IMMEDIATE`, so migrators take turns and each after the
//! first finds nothing to do. A store refused (newer than the build, a
//! migration failed or changed) is refused before anything is changed.

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use angzarr_ports::migrate::{latest, plan_run, plan_undo};
use angzarr_ports::{AppliedMigration, Backup, Migration, Migrations, StoreError};
use file_system::{Fs, Open};
use os::Mode;
use prost_types::Timestamp;
use sea_query::Iden;
use sqlx::migrate::{Migrate, Migrator};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection, SqlitePool};
use sqlx::Connection;

use crate::connect::{Backer, Journal, Migrate as Migrating, Settings};
use crate::connections::{Backups, SqliteConnections};
use crate::error::{
    backup_unbacked, backup_uncreatable, migrations_pending, unavailable, SqlError,
};
use crate::returns::Returns;
use crate::schema::SqlxMigrations;
use crate::sqlite::{backfill, empty, into_wal, opening, SqliteStore};
use crate::statements;

/// The migration that adds what the backfill fills: once it is applied,
/// a migration runs the backfill (which runs once).
const BACKFILLED_FROM: u64 = 3;

/// `migrator`'s set, as the port has it: its up migrations, each
/// reversible when the migrator has its down.
pub(crate) fn build(migrator: &Migrator) -> Vec<Migration> {
    migrator
        .iter()
        .filter(|m| m.migration_type.is_up_migration())
        .map(|m| Migration {
            version: m.version as u64,
            description: m.description.to_string(),
            checksum: m.checksum.to_vec(),
            reversible: down(migrator, m.version as u64).is_some(),
        })
        .collect()
}

/// `migrator`'s up migration of `version`.
fn up(migrator: &Migrator, version: u64) -> Option<&sqlx::migrate::Migration> {
    migrator
        .iter()
        .find(|m| m.version as u64 == version && m.migration_type.is_up_migration())
}

/// `migrator`'s down migration of `version`.
fn down(migrator: &Migrator, version: u64) -> Option<&sqlx::migrate::Migration> {
    migrator
        .iter()
        .find(|m| m.version as u64 == version && m.migration_type.is_down_migration())
}

/// The ledger's table, as sqlx's `Migrate` is told to write it: the one
/// [`ledger`] reads, `_sqlx_migrations` (sqlx's own default name).
fn ledger_table() -> String {
    SqlxMigrations::Table.to_string()
}

/// One row of sqlx's ledger as stored: version, description, installed
/// on (SQLite's `CURRENT_TIMESTAMP`, UTC), success, checksum, execution
/// time in nanoseconds.
type LedgerRow = (i64, String, String, bool, Vec<u8>, i64);

/// The ledger, `_sqlx_migrations`, whole and in version order: empty when
/// sqlx has made none. A read.
pub(crate) async fn ledger(
    conn: &mut SqliteConnection,
) -> Result<Vec<AppliedMigration>, StoreError> {
    let (sql, values) = statements::sqlite(&statements::ledger_made());
    let made: Option<String> = sqlx::query_scalar_with(sql, values)
        .fetch_optional(&mut *conn)
        .await
        .map_err(opening)?;
    if made.is_none() {
        return Ok(Vec::new());
    }
    let (sql, values) = statements::sqlite(&statements::ledger());
    let rows: Vec<LedgerRow> = sqlx::query_as_with(sql, values)
        .fetch_all(&mut *conn)
        .await
        .map_err(opening)?;
    rows.into_iter()
        .map(
            |(version, description, installed, success, checksum, nanos)| {
                Ok(AppliedMigration {
                    version: version as u64,
                    description,
                    checksum,
                    success,
                    installed_on: installed_on(version, &installed)?,
                    execution_time: Duration::from_nanos(nanos.max(0) as u64),
                })
            },
        )
        .collect()
}

/// The ledger's `installed_on` of migration `version`, SQLite's
/// `CURRENT_TIMESTAMP` (`YYYY-MM-DD HH:MM:SS`, UTC), as a timestamp, read
/// by prost-types' RFC 3339 reading (which takes a space for the `T` and
/// no offset as UTC); anything else is a ledger the store cannot read,
/// refused as damage naming it.
fn installed_on(version: i64, text: &str) -> Result<Timestamp, StoreError> {
    text.parse::<Timestamp>().map_err(|_| StoreError::Damaged {
        cause: SqlError::BadInstalledOn {
            version: version as u64,
            installed_on: text.to_string(),
        }
        .cause(),
    })
}

/// `at` as a backup's name gives it: `YYYYMMDDTHHMMSS.mmmZ`, UTC, which
/// sorts as it happened: prost-types' RFC 3339 text of its second, its
/// separators dropped, then its milliseconds. Before the epoch is the
/// epoch.
pub(crate) fn utc_stamp(at: SystemTime) -> String {
    let since = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    let second = Timestamp {
        seconds: i64::try_from(since.as_secs()).unwrap_or(i64::MAX),
        nanos: 0,
    };
    let text = second.to_string();
    let compact: String = (text.trim_end_matches('Z').chars())
        .filter(|c| !matches!(c, '-' | ':'))
        .collect();
    format!("{compact}.{:03}Z", since.subsec_millis())
}

/// Where a backup named for `path`, at level `applied`, taken at `at`, is
/// written: `<path>.pre-<applied>-<UTC time>`, beside the store when
/// `path` is the store's own file.
pub(crate) fn backup_path(path: &Path, applied: u64, at: SystemTime) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_owned();
    name.push(format!(".pre-{applied}-{}", utc_stamp(at)));
    path.with_file_name(name)
}

/// Copy the database `conn` reads to `dest`, as one moment of it, by
/// `VACUUM INTO`, which runs on a read-only connection, the file made on
/// `fs`, the host's filesystem ([`Backer::fs`]): made first, empty, only
/// if missing, so something already there, empty or not, refuses the
/// backup at once and nothing is overwritten (`VACUUM INTO` writes into an
/// empty file as into a new one); its owner's alone (0600, where the
/// filesystem sets modes), since it holds every event of the store; then
/// written where `fs` says it is on disk. A copy that fails removes the
/// file it made.
pub(crate) async fn vacuum_into_on(
    conn: &mut SqliteConnection,
    fs: &dyn Fs,
    dest: &Path,
) -> Result<(), StoreError> {
    match fs.open(dest, Open::CreateNew(Mode::from_bits(0o600))) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(StoreError::BackupExists {
                target: dest.display().to_string(),
            })
        }
        Err(error) => return Err(backup_uncreatable(dest, &error)),
    }
    let real = fs.real_path(dest);
    let into = match real.as_ref().map(|real| real.to_str()) {
        Ok(Some(into)) => into,
        Ok(None) => {
            let _ = fs.remove_file(dest);
            let error = std::io::Error::from(std::io::ErrorKind::InvalidFilename);
            return Err(backup_uncreatable(dest, &error));
        }
        Err(error) => {
            let _ = fs.remove_file(dest);
            return Err(backup_uncreatable(dest, error));
        }
    };
    if let Err(error) = sqlx::query("VACUUM INTO ?").bind(into).execute(conn).await {
        // The file is this call's own, made above: nothing else is removed.
        let _ = fs.remove_file(dest);
        return Err(opening(error));
    }
    Ok(())
}

/// [`vacuum_into_on`] the operating system's filesystem: a backup to a
/// target the caller names ([`Backup::backup`]).
pub(crate) async fn vacuum_into(
    conn: &mut SqliteConnection,
    dest: &Path,
) -> Result<(), StoreError> {
    let Some(into) = dest.to_str() else {
        let error = std::io::Error::from(std::io::ErrorKind::InvalidFilename);
        return Err(backup_uncreatable(dest, &error));
    };
    let mut made = std::fs::OpenOptions::new();
    made.write(true).create_new(true);
    // The owner's alone: a umask can only take bits away from it.
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut made, 0o600);
    match made.open(dest) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(StoreError::BackupExists {
                target: dest.display().to_string(),
            })
        }
        Err(error) => return Err(backup_uncreatable(dest, &error)),
    }
    if let Err(error) = sqlx::query("VACUUM INTO ?").bind(into).execute(conn).await {
        // The file is this call's own, made above: nothing else is removed.
        let _ = std::fs::remove_file(dest);
        return Err(opening(error));
    }
    Ok(())
}

/// How a read-only connection to the database at `path` is made, from
/// `settings`.
pub(crate) fn reading_options(path: &Path, settings: &Settings) -> SqliteConnectOptions {
    settings
        .options
        .clone()
        .filename(path)
        .busy_timeout(settings.busy_timeout)
        .read_only(true)
}

/// How a connection to write the database at `path` is made, from
/// `settings`, the file made if `create` and absent.
fn writing_options(path: &Path, create: bool, settings: &Settings) -> SqliteConnectOptions {
    settings
        .options
        .clone()
        .filename(path)
        .busy_timeout(settings.busy_timeout)
        .create_if_missing(create)
}

/// Where and how a migration backs a store up: on a connection of the
/// store's read units, named for `at`, taken by `backer` (none: refused).
#[derive(Clone, Copy)]
pub(crate) struct Backing<'a> {
    reads: &'a SqlitePool,
    returns: &'a Arc<Returns>,
    at: &'a Path,
    backer: Option<&'a Backer>,
}

/// How `connections` back their store up: none in memory, or when they
/// say to skip it.
pub(crate) fn backing(connections: &SqliteConnections) -> Option<Backing<'_>> {
    let held = connections.held();
    match &held.backups {
        Backups::At(at, backer) if !held.in_memory => Some(Backing {
            reads: &held.reads,
            returns: &held.returns,
            at,
            backer: backer.as_ref(),
        }),
        _ => None,
    }
}

/// Back the store up as `backing` says, as it stands, through a read
/// unit's connection: the caller holds the write lock on another, with
/// nothing written yet, so this reads the store as it was. Named by the
/// backer's time, made on its filesystem; with no backer, refused
/// (`angzarr-store-sqlite-backup-unbacked`), nothing made.
async fn back_up(backing: Backing<'_>, applied: &[AppliedMigration]) -> Result<(), StoreError> {
    let level = applied.iter().map(|r| r.version).max().unwrap_or(0);
    let Some(backer) = backing.backer else {
        return Err(backup_unbacked(backing.at));
    };
    let dest = backup_path(backing.at, level, backer.time.now());
    let mut conn = backing
        .returns
        .acquire(backing.reads)
        .await
        .map_err(unavailable)?;
    vacuum_into_on(&mut conn, &*backer.fs, &dest).await
}

/// Run `migrator`'s pending migrations at or below `target` on `conn`,
/// under `BEGIN IMMEDIATE`: the ledger is read again under the lock and
/// planned by the port's `plan_run` (a refusal changes nothing), the store
/// at `path` (none for one in memory) backed up first if anything is to be
/// applied to what it holds (as `backing` says), each migration applied by sqlx's
/// `Migrate::apply`, the backfill run once its columns exist. Answers the
/// rows added.
pub(crate) async fn run_to(
    conn: &mut SqliteConnection,
    backing: Option<Backing<'_>>,
    migrator: &Migrator,
    target: u64,
) -> Result<Vec<AppliedMigration>, StoreError> {
    let build = build(migrator);
    let mut tx = conn
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(unavailable)?;
    let before = ledger(&mut tx).await?;
    let planned = plan_run(&build, &before, target)?;
    if planned.is_empty() {
        tx.commit().await.map_err(unavailable)?;
        return Ok(Vec::new());
    }
    if let Some(backing) = backing {
        // A new store has nothing to back up.
        if !empty(&mut tx).await? {
            back_up(backing, &before).await?;
        }
    }
    tx.ensure_migrations_table(&ledger_table())
        .await
        .map_err(unavailable)?;
    for version in &planned {
        let migration = up(migrator, *version).expect("a planned version is the build's");
        tx.apply(&ledger_table(), migration)
            .await
            .map_err(unavailable)?;
    }
    let after = ledger(&mut tx).await?;
    if after
        .iter()
        .any(|r| r.version == crate::stamp::STAMPED_FROM)
    {
        crate::stamp::backfill(&mut tx).await?;
    }
    if after.iter().any(|r| r.version == BACKFILLED_FROM) {
        backfill(&mut tx).await?;
    }
    tx.commit().await.map_err(unavailable)?;
    Ok(after
        .into_iter()
        .filter(|r| planned.contains(&r.version))
        .collect())
}

/// Undo `migrator`'s applied migrations above `target` on `conn`, highest
/// first, under `BEGIN IMMEDIATE`, as the port's `plan_undo` plans them (a
/// refusal changes nothing), the store at `path` backed up first; each
/// reverted by sqlx's `Migrate::revert`, which drops its row. Answers the
/// rows dropped, highest first.
pub(crate) async fn undo_to(
    conn: &mut SqliteConnection,
    backing: Option<Backing<'_>>,
    migrator: &Migrator,
    target: u64,
) -> Result<Vec<AppliedMigration>, StoreError> {
    let build = build(migrator);
    let mut tx = conn
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(unavailable)?;
    let before = ledger(&mut tx).await?;
    let planned = plan_undo(&build, &before, target)?;
    if planned.is_empty() {
        tx.commit().await.map_err(unavailable)?;
        return Ok(Vec::new());
    }
    if let Some(backing) = backing {
        back_up(backing, &before).await?;
    }
    for version in &planned {
        let migration = down(migrator, *version).expect("a planned version has its down");
        tx.revert(&ledger_table(), migration)
            .await
            .map_err(unavailable)?;
    }
    tx.commit().await.map_err(unavailable)?;
    Ok(planned
        .iter()
        .filter_map(|v| before.iter().find(|r| r.version == *v).cloned())
        .collect())
}

/// Whether the ledger has anything `migrator` would apply, after the
/// port's `validate`: read without a lock, so an open of a current store
/// takes none. Settings that refuse migrations refuse a store with any
/// pending (`migrations-pending`), its level and the build's.
fn pending(
    migrator: &Migrator,
    ledger: &[AppliedMigration],
    settings: &Settings,
) -> Result<bool, StoreError> {
    let build = build(migrator);
    let latest = latest(&build);
    let pending = !plan_run(&build, ledger, latest)?.is_empty();
    if pending && settings.migrate == Migrating::Refuse {
        let applied = ledger.iter().map(|r| r.version).max().unwrap_or(0);
        return Err(migrations_pending(applied, latest));
    }
    Ok(pending)
}

/// The database at `path`, made if `create` and absent, in WAL, and
/// migrated to `migrator`'s latest, and its connections: refused,
/// untouched, if the port's `validate` refuses its ledger.
pub(crate) async fn open_writing(
    path: &Path,
    migrator: &'static Migrator,
    create: bool,
    settings: &Settings,
) -> Result<SqliteConnections, StoreError> {
    let connections = crate::connect::file(
        writing_options(path, create, settings),
        settings.backups.of(path, settings.backer.as_ref()),
        settings,
    )
    .await?;
    let mut conn = connections.taken().await.map_err(opening)?;
    // A read first, so the connection knows a file already in WAL is,
    // and moving it there is a no-op that waits on no writer; and so a
    // store refused is refused before anything is changed.
    let found = ledger(&mut conn).await?;
    let migrating = pending(migrator, &found, settings)?;
    if settings.journal == Journal::Wal {
        into_wal(&mut conn, settings.wal_attempts).await?;
    }
    if migrating {
        let backing = backing(&connections);
        run_to(&mut conn, backing, migrator, latest(&build(migrator))).await?;
    }
    crate::stamp::check(&mut conn).await?;
    drop(conn);
    connections.settled().await;
    Ok(connections)
}

/// The database at `path`, its connections read-only, or `None` if there
/// is no file there; migrated first, on connections of its own, if it has
/// migrations pending: refused, untouched, if the port's `validate`
/// refuses its ledger.
pub(crate) async fn open_reading(
    path: &Path,
    migrator: &'static Migrator,
    settings: &Settings,
) -> Result<Option<SqliteConnections>, StoreError> {
    if matches!(path.try_exists(), Ok(false)) {
        return Ok(None);
    }
    let connections = crate::connect::file(
        reading_options(path, settings),
        settings.backups.of(path, settings.backer.as_ref()),
        settings,
    )
    .await?;
    let mut conn = connections.taken().await.map_err(opening)?;
    let found = ledger(&mut conn).await?;
    if pending(migrator, &found, settings)? {
        open_writing(path, migrator, false, settings)
            .await?
            .close()
            .await;
    }
    crate::stamp::check(&mut conn).await?;
    drop(conn);
    connections.settled().await;
    Ok(Some(connections))
}

impl Migrations for SqliteStore {
    fn migrations(&self) -> Vec<Migration> {
        build(self.migrator())
    }

    async fn applied(&self) -> Result<Vec<AppliedMigration>, StoreError> {
        ledger(&mut *self.connection().await?).await
    }

    /// Forward, as [`migrate_to`](SqliteStore::migrate_to) moves it.
    async fn run_to(&self, target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
        self.migrate_to(Direction::Run, target).await
    }

    /// As [`run_to`](Migrations::run_to), through [`undo_to`].
    async fn undo_to(&self, target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
        self.migrate_to(Direction::Undo, target).await
    }
}

/// Which way a migration moves the store: forward ([`run_to`]) or back
/// ([`undo_to`]).
#[derive(Clone, Copy)]
enum Direction {
    Run,
    Undo,
}

impl Direction {
    fn plan(
        self,
        build: &[Migration],
        ledger: &[AppliedMigration],
        target: u64,
    ) -> Result<Vec<u64>, StoreError> {
        match self {
            Direction::Run => plan_run(build, ledger, target),
            Direction::Undo => plan_undo(build, ledger, target),
        }
    }

    async fn apply(
        self,
        conn: &mut SqliteConnection,
        backing: Option<Backing<'_>>,
        migrator: &Migrator,
        target: u64,
    ) -> Result<Vec<AppliedMigration>, StoreError> {
        match self {
            Direction::Run => run_to(conn, backing, migrator, target).await,
            Direction::Undo => undo_to(conn, backing, migrator, target).await,
        }
    }
}

impl SqliteStore {
    /// Planned first without a lock, so a run with nothing to do takes
    /// none (and runs on a store over read-only connections); then on a
    /// connection of the store's calls, backed up first as its connections
    /// say. A store over read-only connections cannot apply one: its
    /// `BEGIN IMMEDIATE` is refused (`angzarr-store-sqlite-unavailable`),
    /// as every write of it is.
    async fn migrate_to(
        &self,
        direction: Direction,
        target: u64,
    ) -> Result<Vec<AppliedMigration>, StoreError> {
        let found = self.applied().await?;
        if direction
            .plan(&self.migrations(), &found, target)?
            .is_empty()
        {
            return Ok(Vec::new());
        }
        let mut conn = self.connection().await?;
        let backing = backing(self.conn().connections());
        direction
            .apply(&mut conn, backing, self.migrator(), target)
            .await
    }
}

/// A backup is `VACUUM INTO` a new file at the target, on the store's own
/// connection (one opened read-only included), which never overwrites.
impl Backup for SqliteStore {
    type Target = PathBuf;

    async fn backup(&self, target: &PathBuf) -> Result<(), StoreError> {
        vacuum_into(&mut *self.connection().await?, target).await
    }
}

/// The in-memory database, migrated: its one connection.
pub(crate) async fn open_in_memory(
    migrator: &'static Migrator,
    settings: &Settings,
) -> Result<SqliteConnections, StoreError> {
    let options = SqliteConnectOptions::from_str("sqlite::memory:")
        .map_err(unavailable)?
        .busy_timeout(settings.busy_timeout);
    let connections = crate::connect::memory(options, settings).await?;
    let mut conn = connections.taken().await.map_err(opening)?;
    run_to(&mut conn, None, migrator, latest(&build(migrator))).await?;
    drop(conn);
    connections.settled().await;
    Ok(connections)
}

#[cfg(test)]
#[path = "migrations.test.rs"]
mod tests;
