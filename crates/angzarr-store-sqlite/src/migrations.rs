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
//! Every open migrates (the owner's ruling): to write or to read, a
//! store with migrations pending is backed up as its connections say
//! (`Backups`; beside it, as `connect` makes them), then migrated,
//! under `BEGIN IMMEDIATE`, so migrators take turns and each after the
//! first finds nothing to do. A store refused (newer than the build, a
//! migration changed, not in a form that the build knows) is refused before
//! anything is changed, and before it is backed up: the migrations are tried
//! first, in a transaction that is rolled back.

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use angzarr_ports::migrate::{latest, plan_run, plan_undo};
use angzarr_ports::{
    AppliedMigration, Backup, Migration, Migrations, SignedDuration, StoreError,
    StoredInstant as _, Timestamp, WireTime as _,
};
use file_system::{Fs, Open};
use os::Mode;
use sea_query::Iden;
use sqlx::migrate::{Migrate, MigrateError, Migrator};
use sqlx::sqlite::{Sqlite, SqliteConnectOptions, SqliteConnection, SqlitePool};
use sqlx::{Connection, Transaction};

use crate::connect::{Backer, BackupTarget, Journal, Migrate as Migrating, Settings};
use crate::connections::{Backups, SqliteConnections};
use crate::error::{
    backup_uncreatable, migrations_pending, unasked, unavailable, Driven as _, SqlError,
    SQLITE_ERROR,
};
use crate::returns::Returns;
use crate::schema::SqlxMigrations;
use crate::sqlite::{empty, into_wal, opening, SqliteStore, MIGRATOR};
use crate::statements;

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
        .map_err(|error| unasked(error, opening))?;
    rows.into_iter()
        .map(
            |(version, description, installed, success, checksum, nanos)| {
                Ok(AppliedMigration {
                    version: version as u64,
                    description,
                    checksum,
                    success,
                    installed_on: installed_on(version, &installed)?,
                    execution_time: SignedDuration::from_nanos(nanos.max(0)),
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
    let installed = text.parse::<prost_types::Timestamp>();
    installed
        .map(|at| at.nearest())
        .map_err(|_| StoreError::Damaged {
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
pub(crate) fn utc_stamp(at: Timestamp) -> String {
    let at = at.max(Timestamp::UNIX_EPOCH);
    let second = prost_types::Timestamp {
        nanos: 0,
        ..prost_types::Timestamp::of(at)
    };
    let text = second.to_string();
    let compact: String = (text.trim_end_matches('Z').chars())
        .filter(|c| !matches!(c, '-' | ':'))
        .collect();
    format!("{compact}.{:03}Z", at.subsec_millisecond())
}

/// Where a backup named for `path`, at level `applied`, taken at `at`, is
/// written: `<path>.pre-<applied>-<UTC time>`, beside the store when
/// `path` is the store's own file.
pub(crate) fn backup_path(path: &Path, applied: u64, at: Timestamp) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_owned();
    name.push(format!(".pre-{applied}-{}", utc_stamp(at)));
    path.with_file_name(name)
}

/// A backup's file, made by this process: removed as it is let go of, unless it
/// is kept. So a call that is dropped on the way leaves none.
pub(crate) struct Made {
    fs: Arc<dyn Fs>,
    dest: PathBuf,
    kept: AtomicBool,
}

impl Made {
    /// Whether it stays.
    pub(crate) fn keep(&self, keep: bool) {
        self.kept.store(keep, Ordering::SeqCst);
    }
}

impl Drop for Made {
    fn drop(&mut self) {
        if !*self.kept.get_mut() {
            // One that cannot be removed is left: what failed is told already.
            let _ = self.fs.remove_file(&self.dest);
        }
    }
}

/// Copy the database `conn` reads to `dest`, as one moment of it, by
/// `VACUUM INTO`, which runs on a read-only connection, the file made on
/// `fs`, the host's filesystem ([`Backer::fs`] before a migration,
/// [`BackupTarget::fs`] for a backup it asks for): made first, empty, only
/// if missing, so something already there, empty or not, refuses the
/// backup at once and nothing is overwritten (`VACUUM INTO` writes into an
/// empty file as into a new one); its owner's alone (0600, where the
/// filesystem sets modes), since it holds every event of the store; then
/// written where `fs` says it is on disk. A copy that fails, or whose caller
/// does not keep it, removes the file it made ([`Made`]).
///
/// SQLite's thread ends a copy whose caller has left. The connection holds the
/// file until then, in a hook that does nothing, so that it is removed only once
/// nobody writes it: as the connection closes.
pub(crate) async fn vacuum_into(
    conn: &mut SqliteConnection,
    fs: &Arc<dyn Fs>,
    dest: &Path,
) -> Result<Arc<Made>, StoreError> {
    match fs.open(dest, Open::CreateNew(Mode::from_bits(0o600))) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(StoreError::BackupExists {
                target: dest.display().to_string(),
            })
        }
        Err(error) => return Err(backup_uncreatable(dest, &error)),
    }
    let made = Arc::new(Made {
        fs: Arc::clone(fs),
        dest: dest.to_path_buf(),
        kept: AtomicBool::new(false),
    });
    let real = fs.real_path(dest);
    let into = match real.as_ref().map(|real| real.to_str()) {
        Ok(Some(into)) => into,
        Ok(None) => {
            let error = std::io::Error::from(std::io::ErrorKind::InvalidFilename);
            return Err(backup_uncreatable(dest, &error));
        }
        Err(error) => return Err(backup_uncreatable(dest, error)),
    };
    let held = Arc::clone(&made);
    let mut handle = conn.lock_handle().await.map_err(opening)?;
    handle.set_rollback_hook(move || {
        let _held = &held;
    });
    drop(handle);
    let copied = sqlx::query("VACUUM INTO ?")
        .bind(into)
        .execute(&mut *conn)
        .await;
    let mut handle = conn.lock_handle().await.map_err(opening)?;
    handle.remove_rollback_hook();
    drop(handle);
    copied.map_err(opening)?;
    Ok(made)
}

/// How a read-only connection to the database at `path` is made, from
/// `settings`.
pub(crate) fn reading_options(path: &Path, settings: &Settings) -> SqliteConnectOptions {
    settings
        .options
        .clone()
        .filename(path)
        .busy_timeout(settings.waits())
        .read_only(true)
}

/// How a connection to write the database at `path` is made, from
/// `settings`, the file made if `create` and absent. `secure_delete` is on
/// over the host's own options: what a write deletes, replaces or moves is
/// overwritten where it was. Not `FAST`, which leaves it in the pages
/// SQLite frees.
fn writing_options(path: &Path, create: bool, settings: &Settings) -> SqliteConnectOptions {
    settings
        .options
        .clone()
        .filename(path)
        .busy_timeout(settings.waits())
        .pragma("secure_delete", "ON")
        .create_if_missing(create)
}

/// Where and how a migration backs a store up: on a connection of the
/// store's read units, named for `at`, taken by `backer` (none: no
/// backup is taken).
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
/// backer's time, made on its filesystem; with no backer, none is
/// taken and the migration goes on (the owner's ruling). Answers it, to be kept
/// once the migration is to be committed.
async fn back_up(
    backing: Backing<'_>,
    applied: &[AppliedMigration],
) -> Result<Option<Arc<Made>>, StoreError> {
    let level = applied.iter().map(|r| r.version).max().unwrap_or(0);
    let Some(backer) = backing.backer else {
        return Ok(None);
    };
    let dest = backup_path(backing.at, level, backer.time.now());
    let mut conn = backing
        .returns
        .acquire(backing.reads)
        .await
        .map_err(unavailable)?;
    let made = vacuum_into(&mut conn, &backer.fs, &dest).await?;
    Ok(Some(made))
}

/// `backup` not kept, if the store that `conn` reads is still at the
/// level that its ledger said `before`: the migrations it was made for were not
/// committed, and it holds nothing that the store does not. It stays where the
/// store has moved on, or cannot say.
async fn unneeded(conn: &mut SqliteConnection, backup: &Made, before: &[AppliedMigration]) {
    let as_it_was = ledger(conn).await.is_ok_and(|now| now == before);
    backup.keep(!as_it_was);
}

/// `tx` committed, and the `backup` before it kept from here: SQLite's thread
/// ends a commit that was sent, whoever has left.
async fn committed(
    tx: Transaction<'_, Sqlite>,
    backup: Option<&Arc<Made>>,
) -> Result<(), StoreError> {
    if let Some(backup) = backup {
        backup.keep(true);
    }
    tx.commit().await.map_err(unavailable)
}

/// `migrated`, on `conn`; where it failed, without the needless `backup`
/// ([`unneeded`]).
async fn backed_up<T>(
    conn: &mut SqliteConnection,
    backup: Option<Arc<Made>>,
    before: &[AppliedMigration],
    migrated: Result<T, StoreError>,
) -> Result<T, StoreError> {
    if let (Err(_), Some(backup)) = (&migrated, &backup) {
        unneeded(conn, backup, before).await;
    }
    migrated
}

/// Refuse a store that [`run_to`] would refuse once its migrations have run,
/// and leave it as it was: they are run in a transaction that is rolled back,
/// before anything is made for them (a backup). A new
/// store holds nothing to refuse.
// @spec STORE-OPEN-002
async fn tried(
    conn: &mut SqliteConnection,
    migrator: &Migrator,
    target: u64,
) -> Result<(), StoreError> {
    let mut tx = conn
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(unavailable)?;
    let planned = plan_run(&build(migrator), &ledger(&mut tx).await?, target)?;
    if !planned.is_empty() && !empty(&mut tx).await? {
        brought_up(&mut tx, migrator, &planned, target).await?;
    }
    tx.rollback().await.map_err(unavailable)
}

/// Run `migrator`'s pending migrations at or below `target` on `conn`,
/// under `BEGIN IMMEDIATE`: the ledger is read again under the lock and
/// planned by the port's `plan_run` (a refusal changes nothing), the store
/// at `path` (none for one in memory) backed up first if anything is to be
/// applied to what it holds (as `backing` says), and brought up
/// ([`brought_up`]). A run that fails, or is dropped before its commit, leaves no
/// backup of a store that is as it was ([`unneeded`], [`Made`]). Answers the rows added.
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
    let mut backup = None;
    if let Some(backing) = backing {
        // A new store has nothing to back up.
        if !empty(&mut tx).await? {
            backup = back_up(backing, &before).await?;
        }
    }
    let migrated = async {
        let after = brought_up(&mut tx, migrator, &planned, target).await?;
        committed(tx, backup.as_ref()).await?;
        Ok(after)
    };
    let migrated = migrated.await;
    let after = backed_up(conn, backup, &before, migrated).await?;
    Ok(after
        .into_iter()
        .filter(|r| planned.contains(&r.version))
        .collect())
}

/// The store brought up to `target` in `conn`'s transaction: each of the
/// `planned` migrations applied by sqlx's `Migrate::apply`, a new store stamped
/// ([`crate::stamp::backfill`]), and what came of it judged ([`known`]).
/// Answers its ledger.
pub(crate) async fn brought_up(
    conn: &mut SqliteConnection,
    migrator: &Migrator,
    planned: &[u64],
    target: u64,
) -> Result<Vec<AppliedMigration>, StoreError> {
    conn.ensure_migrations_table(&ledger_table())
        .await
        .map_err(unavailable)?;
    for version in planned {
        let migration = up(migrator, *version).expect("a planned version is the build's");
        conn.apply(&ledger_table(), migration)
            .await
            .map_err(unapplied)?;
    }
    let after = ledger(&mut *conn).await?;
    if after
        .iter()
        .any(|r| r.version == crate::stamp::STAMPED_FROM)
    {
        crate::stamp::backfill(&mut *conn).await?;
    }
    if target >= latest(&build(&MIGRATOR)) {
        known(conn).await?;
    }
    Ok(after)
}

/// Why a migration of the build's did not run: SQLite finding no such table or
/// column, or one too many, says that the store's tables are not angzarr's.
fn unapplied(error: MigrateError) -> StoreError {
    match error.errno() {
        Some(SQLITE_ERROR) => StoreError::WireUnrecognised,
        _ => unavailable(error),
    }
}

/// Undo `migrator`'s applied migrations above `target` on `conn`, highest
/// first, under `BEGIN IMMEDIATE`, as the port's `plan_undo` plans them (a
/// refusal changes nothing), the store at `path` backed up first, as
/// [`run_to`] does; each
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
    let backup = match backing {
        Some(backing) => back_up(backing, &before).await?,
        None => None,
    };
    let undone = async {
        for version in &planned {
            let migration = down(migrator, *version).expect("a planned version has its down");
            tx.revert(&ledger_table(), migration)
                .await
                .map_err(unavailable)?;
        }
        committed(tx, backup.as_ref()).await
    };
    let undone = undone.await;
    backed_up(conn, backup, &before, undone).await?;
    Ok(planned
        .iter()
        .filter_map(|v| before.iter().find(|r| r.version == *v).cloned())
        .collect())
}

/// Whether the ledger has anything `migrator` would apply, after the
/// port's `validate`: read without a lock, so an open of a current store
/// takes none. Settings that refuse migrations refuse a store with any
/// pending ([`StoreError::MigrationsPending`]).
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
/// it and its directory as they were, if it is unfit ([`fit`]).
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
    opened_over(connections, migrator, settings).await
}

/// `connections`, just made, their store brought up to date
/// ([`brought_up_to_date`]).
async fn opened_over(
    connections: SqliteConnections,
    migrator: &Migrator,
    settings: &Settings,
) -> Result<SqliteConnections, StoreError> {
    let ready = brought_up_to_date(&connections, migrator, settings).await;
    settled(connections, ready).await
}

/// The store over `connections` in WAL and at `migrator`'s latest. Judged
/// first ([`fit`]), and what its migrations make of it tried ([`tried`]), so a
/// store refused is refused before anything is changed; and so the connection
/// knows a file already in WAL is, and moving it there is a no-op that waits
/// on no writer. A backup that cannot be made refuses the store too
/// ([`run_to`]), so a file is moved last; a new one, which has nothing to back
/// up, first, so that its migrations leave its log beside it.
async fn brought_up_to_date(
    connections: &SqliteConnections,
    migrator: &Migrator,
    settings: &Settings,
) -> Result<(), StoreError> {
    let mut conn = connections.taken().await.map_err(opening)?;
    let latest = latest(&build(migrator));
    let migrating = !fit(&mut conn, migrator, settings).await?;
    if empty(&mut conn).await? {
        journaled(&mut conn, settings).await?;
    }
    if migrating {
        tried(&mut conn, migrator, latest).await?;
        run_to(&mut conn, backing(connections), migrator, latest).await?;
    }
    journaled(&mut conn, settings).await
}

/// `conn`'s file in the journal that `settings` say.
async fn journaled(conn: &mut SqliteConnection, settings: &Settings) -> Result<(), StoreError> {
    if settings.journal == Journal::Wal {
        into_wal(conn, settings.wal_attempts).await?;
    }
    Ok(())
}

/// Whether the store that `conn` reads is one that this build reads and writes
/// as it is, `false` with migrations to run first. Refused if the port's
/// `validate` refuses its ledger, or, with nothing to run, its form is not
/// [`known`].
///
/// All of it is read in one transaction, as of one moment: another process may
/// migrate the file meanwhile, and its new tables beside the ledger from before
/// would be nobody's form.
async fn fit(
    conn: &mut SqliteConnection,
    migrator: &Migrator,
    settings: &Settings,
) -> Result<bool, StoreError> {
    let mut tx = conn.begin().await.map_err(opening)?;
    let found = ledger(&mut tx).await?;
    let pending = pending(migrator, &found, settings)?;
    if !pending {
        known(&mut tx).await?;
    }
    tx.rollback().await.map_err(opening)?;
    Ok(!pending)
}

/// Refuse a store at the build's latest that a newer wire package wrote, or whose
/// tables are not angzarr's.
async fn known(conn: &mut SqliteConnection) -> Result<(), StoreError> {
    crate::stamp::check(conn).await?;
    crate::stamp::shape(conn).await
}

/// `connections`, `ready` to be read and written with; or, their store refused,
/// closed, so that nothing of theirs is left beside it.
async fn settled(
    connections: SqliteConnections,
    ready: Result<(), StoreError>,
) -> Result<SqliteConnections, StoreError> {
    let ready = match ready {
        Ok(()) => connections.reached().await.map_err(opening),
        refused => refused,
    };
    match ready {
        Ok(()) => {
            connections.settled().await;
            Ok(connections)
        }
        Err(refused) => {
            connections.close().await;
            Err(refused)
        }
    }
}

/// The database at `path`, a file there, its connections read-only;
/// migrated first, on connections of its own, if it has migrations
/// pending: refused as [`open_writing`] refuses it.
pub(crate) async fn open_reading(
    path: &Path,
    migrator: &'static Migrator,
    settings: &Settings,
) -> Result<SqliteConnections, StoreError> {
    let connections = crate::connect::file(
        reading_options(path, settings),
        settings.backups.of(path, settings.backer.as_ref()),
        settings,
    )
    .await?;
    let ready = async {
        let mut conn = connections.taken().await.map_err(opening)?;
        if !fit(&mut conn, migrator, settings).await? {
            let brought_up = open_writing(path, migrator, false, settings).await?;
            brought_up.close().await;
        }
        Ok(())
    };
    let ready = ready.await;
    settled(connections, ready).await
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
            Direction::Run => {
                tried(conn, migrator, target).await?;
                run_to(conn, backing, migrator, target).await
            }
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

/// A backup is `VACUUM INTO` a new file at the target, made on the
/// filesystem the target names, on the store's own
/// connection (one opened read-only included), which never overwrites.
impl Backup for SqliteStore {
    type Target = BackupTarget;

    async fn backup(&self, target: &BackupTarget) -> Result<(), StoreError> {
        let made = vacuum_into(&mut *self.connection().await?, &target.fs, &target.path).await?;
        made.keep(true);
        Ok(())
    }
}

/// The in-memory database, migrated: its one connection.
pub(crate) async fn open_in_memory(
    migrator: &'static Migrator,
    settings: &Settings,
) -> Result<SqliteConnections, StoreError> {
    let options = SqliteConnectOptions::from_str("sqlite::memory:")
        .map_err(unavailable)?
        .busy_timeout(settings.waits());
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
