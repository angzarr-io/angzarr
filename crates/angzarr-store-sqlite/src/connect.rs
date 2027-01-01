//! The host's way to make a store's connections ([`SqliteConnections`])
//! as the store's guarantees want them: every connection made now and held
//! until the host closes them, none ever made again, and with them the
//! way to open one more for as long as a test write of the file takes
//! (`EventStore::probe`). A store never calls
//! anything here; a host calls it (or sqlite-store-opener does for it),
//! holds what it gives, and hands it to [`SqliteStore::over`].
//!
//! A host that makes its own pools hands them to
//! [`SqliteConnections::on_file`] instead, and keeps to what that type
//! says a store needs of them.
//!
//! [`SqliteStore::over`]: crate::SqliteStore::over

use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{AppliedMigration, SignedDuration, StoreError, Time, TimeLimit, WireStamp};
use file_system::Fs;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection, SqlitePool, SqlitePoolOptions};
use sqlx::{ConnectOptions, Connection, Database, Sqlite};
use sqlx_core::transaction::TransactionManager;

use crate::connections::{Backups, Probing, SqliteConnections};
use crate::error::unavailable;
use crate::sqlite::{opening, BUSY_TIMEOUT, MIGRATOR};
use crate::Integrity;

/// How many connections a store on a file holds for its calls, unless the
/// host says ([`Settings::connections`]): they run side by side on them
/// (readers in parallel under WAL, writers taking turns at SQLite's write
/// lock), and a call finding all of them busy waits its turn for one.
pub const CONNECTIONS: u32 = 8;

/// How many read-only connections a store on a file holds for its read
/// units, unless the host says ([`Settings::readers`]); decided as
/// [`CONNECTIONS`] is: units read in parallel under WAL, so as many units
/// are open at once as calls run side by side, each on a connection of its
/// own for as long as it is open; a unit finding all of them busy waits its
/// turn for one.
pub const READERS: u32 = CONNECTIONS;

/// How many times an open tries to move a file into WAL before failing,
/// unless the host says ([`Settings::wal_attempts`]). Each try after the
/// first waits (up to the busy timeout) until no other connection holds a
/// lock, so only stores making the same move at the same instant take more
/// than two.
pub const WAL_ATTEMPTS: usize = 20;

/// How [`to_write`], [`to_read`] and [`in_memory`] make a store's
/// connections: the host's choices. [`Settings::default`] is what the
/// store's guarantees were written for.
#[derive(Clone, Debug)]
pub struct Settings {
    /// Connections for the store's calls ([`CONNECTIONS`]). Zero is refused
    /// at open ([`StoreError::ZeroSetting`]).
    pub connections: u32,
    /// Read-only connections for its read units ([`READERS`]). Zero is refused
    /// as zero connections are.
    pub readers: u32,
    /// SQLite's busy timeout on every connection, and how long a call
    /// waits for one of a pool's connections ([`BUSY_TIMEOUT`]). Zero, as a
    /// negative one is, is refused as zero connections are.
    pub busy_timeout: SignedDuration,
    /// Tries at moving a file into WAL ([`WAL_ATTEMPTS`]).
    pub wal_attempts: usize,
    /// The journal mode a file is kept in ([`Journal::Wal`]).
    pub journal: Journal,
    /// Whether an open applies the migrations a store has pending
    /// ([`Migrate::Apply`]).
    pub migrate: Migrate,
    /// Where the backup before a migration or an undo is written
    /// ([`Backup::Beside`]).
    pub backups: Backup,
    /// What that backup is taken with: the host's time, which names it,
    /// and its filesystem, which makes it. None until given: a store with
    /// a migration to apply is then migrated with no backup taken.
    pub backer: Option<Backer>,
    /// What every connection to a file is made from: the host's pragmas
    /// on it (`synchronous`, `cache_size`, `mmap_size`, ...). The file, the
    /// busy timeout, read-only, creating the file and, on a connection that
    /// writes, `secure_delete` (always on) are set over it.
    pub options: SqliteConnectOptions,
}

impl Settings {
    /// The busy timeout, as sqlx takes it.
    pub(crate) fn waits(&self) -> Duration {
        TimeLimit::from(self.busy_timeout).into()
    }

    /// The busy timeout ([`Settings::waits`]) that a store's connections are made
    /// with. Refused at zero: no connection would be waited for as long as it
    /// takes to make it.
    fn waiting(&self) -> Result<Duration, StoreError> {
        let wait = self.waits();
        nonzero("busy_timeout", wait.is_zero())?;
        Ok(wait)
    }
}

/// `setting`, refused where it is `zero`.
fn nonzero(setting: &str, zero: bool) -> Result<(), StoreError> {
    match zero {
        true => Err(StoreError::ZeroSetting {
            setting: setting.to_string(),
        }),
        false => Ok(()),
    }
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            connections: CONNECTIONS,
            readers: READERS,
            busy_timeout: BUSY_TIMEOUT,
            wal_attempts: WAL_ATTEMPTS,
            journal: Journal::Wal,
            migrate: Migrate::Apply,
            backups: Backup::Beside,
            backer: None,
            options: SqliteConnectOptions::new(),
        }
    }
}

/// The journal mode an open keeps a file in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Journal {
    /// WAL: a reader waits on no writer, a read unit holds its moment
    /// while the store writes, and the last close checkpoints the log.
    /// A file system that cannot hold WAL's shared memory leaves the file
    /// in its rollback journal.
    Wal,
    /// As the file is: a new file is SQLite's default (a rollback journal),
    /// where a reader waits on a writer's commit and a read unit holds off
    /// writers while it is open.
    AsFound,
}

/// Whether an open applies the migrations a store has pending.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Migrate {
    /// Applied, backed up first as [`Settings::backups`] says (the
    /// default).
    Apply,
    /// Refused: a store with any pending is not opened
    /// ([`StoreError::MigrationsPending`]), and is left as it was; the host migrates it when it
    /// chooses, opening it with [`Migrate::Apply`].
    Refuse,
}

/// Where the backup a store takes before a migration or an undo that
/// changes what it holds is written, as `<file name>.pre-<applied
/// level>-<UTC time>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Backup {
    /// Beside the store's file (the owner's ruling).
    Beside,
    /// In this directory: the host's own place for backups.
    Into(PathBuf),
    /// None taken.
    Skip,
}

impl Backup {
    /// Where a store's connections write the backups of the store at
    /// `path`, taken by `backer`.
    pub(crate) fn of(&self, path: &Path, backer: Option<&Backer>) -> Backups {
        let backer = backer.cloned();
        match self {
            Backup::Beside => Backups::At(path.to_path_buf(), backer),
            Backup::Into(dir) => {
                Backups::At(dir.join(path.file_name().unwrap_or_default()), backer)
            }
            Backup::Skip => Backups::Skip,
        }
    }
}

/// What a store takes the backup before a migration with, the host's:
/// its time, whose now names the backup, and its filesystem, on which the
/// backup's file is made (SQLite then writes it where the filesystem says
/// it is, [`Fs::real_path`]).
#[derive(Clone)]
pub struct Backer {
    /// The host's time.
    pub time: Arc<dyn Time>,
    /// The host's filesystem.
    pub fs: Arc<dyn Fs>,
}

impl std::fmt::Debug for Backer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Backer").finish_non_exhaustive()
    }
}

/// Where a backup the host asks for goes ([`Backup::backup`]): `path`, on
/// `fs`, the host's filesystem, which makes the file (SQLite then writes it
/// where that filesystem says it is, [`Fs::real_path`]).
///
/// [`Backup::backup`]: angzarr_ports::Backup::backup
#[derive(Clone, Debug)]
pub struct BackupTarget {
    /// The host's filesystem.
    pub fs: Arc<dyn Fs>,
    /// The backup's file, as `fs` names it.
    pub path: PathBuf,
}

/// The database at `path`, created if absent, in WAL mode (unless
/// `settings` keep its journal as found), and migrated to the build's
/// latest, and every connection a store over it reads and writes with,
/// made now as `settings` say and held.
///
/// A database whose migrations are all applied is opened without the
/// write lock, so an open waits on no writer. Otherwise the migrations
/// run inside `BEGIN IMMEDIATE`: sqlx's migrator takes no lock on
/// SQLite, so hosts opening a new file at once (one per process) would
/// each apply the first migration. Under the lock they take turns, and
/// each after the first finds nothing to apply. A migration that opts
/// out of a transaction (`-- no-transaction`) or changes `PRAGMA
/// journal_mode` therefore cannot be added.
///
/// A store holding anything, with migrations pending, is first backed
/// up as `settings` say (beside it by default), under the lock and
/// before anything is applied: for `state.db`, to `state.db.pre-<applied
/// level>-<UTC time>` (the owner's ruling). A store with
/// nothing pending, and a new one, take no backup. Settings that refuse
/// migrations ([`Migrate::Refuse`]) refuse a store with any pending
/// ([`StoreError::MigrationsPending`]), untouched.
///
/// Refused, no file made: a setting of zero with which a store would never
/// answer ([`StoreError::ZeroSetting`]).
///
/// Refused, and left as it was: a store a newer build migrated
/// (`angzarr-ports-store-newer-than-build`), one a migration failed in
/// (`-migration-failed`), changed in ([`StoreError::MigrationChanged`]) or that has
/// a migration this build no longer has (`-migration-missing`); and a
/// file too damaged to open, one SQLite finds malformed or no database
/// at all (`angzarr-store-sqlite-damaged-file`), its one problem
/// SQLite's message.
pub async fn to_write(path: &Path, settings: &Settings) -> Result<SqliteConnections, StoreError> {
    crate::migrations::open_writing(path, &MIGRATOR, true, settings).await
}

/// The database at `path` on `fs`, the host's filesystem, every connection
/// to it read-only and made as `settings` say, or `None` if there is no
/// file there. Every write of a store over them fails
/// (`angzarr-store-sqlite-unavailable`). SQLite opens the file where `fs`
/// places it ([`placed`]), and a backup is named beside it there, on the
/// backer's own filesystem ([`Settings::backer`]).
///
/// Reading migrates too (the owner's ruling): a store with
/// migrations pending is backed up and migrated first, as
/// [`to_write`] does, on connections of its own, and refused,
/// untouched, as `to_write` refuses. A store a writer is still making is
/// one with every migration pending: the read waits on the writer's lock
/// ([`BUSY_TIMEOUT`]), and then finds nothing to apply. A store with
/// nothing pending is opened without writing anything, so a read-only
/// file opens; one with something pending needs a file this process can
/// write.
///
/// A store's file is in WAL, so reading it needs a directory this
/// process can write, even though nothing is written: SQLite reads a
/// WAL file through its `-wal` and `-shm` files beside it, and makes
/// them if they are not there. In a directory it cannot write, the file
/// opens only while a writer holds it open, and so keeps those files
/// there; once the last writer closes it, the open fails
/// (`angzarr-store-sqlite-unavailable`). WAL is kept because without it a
/// read of one moment, or a read-only unit of work, would wait on a
/// writer and hold one up. A store on a read-only mount is the host's
/// to arrange with its own tooling (copying the file somewhere
/// writable, say): this store does not read one.
///
/// A file too damaged to open, one SQLite finds malformed
/// (`SQLITE_CORRUPT`) or no database at all (`SQLITE_NOTADB`), is
/// refused as damage (`angzarr-store-sqlite-damaged-file`), its one
/// problem SQLite's message, told from every other failure to open.
pub async fn to_read(
    fs: &dyn Fs,
    path: &Path,
    settings: &Settings,
) -> Result<Option<SqliteConnections>, StoreError> {
    let Some(real) = found(fs, path)? else {
        return Ok(None);
    };
    crate::migrations::open_reading(&real, &MIGRATOR, settings)
        .await
        .map(Some)
}

/// A database held only in memory, migrated: its one connection, waited
/// for as `settings` say. Its options are sqlx's for `sqlite::memory:`,
/// not `settings.options`, which are a file's.
pub async fn in_memory(settings: &Settings) -> Result<SqliteConnections, StoreError> {
    crate::migrations::open_in_memory(&MIGRATOR, settings).await
}

/// One read-only connection to the database at `path`, made as `settings`
/// say, for the host to read with ([`crate::probe`]) and close: never a
/// store's, and not held.
pub async fn reading(path: &Path, settings: &Settings) -> Result<SqliteConnection, StoreError> {
    crate::migrations::reading_options(path, settings)
        .connect()
        .await
        .map_err(opening)
}

/// Where the database at `path` is on disk, for SQLite to open: where `fs`,
/// the host's filesystem, places it ([`Fs::real_path`]). A path it cannot
/// place is refused as unavailable (`angzarr-store-sqlite-driver-failed`).
pub fn placed(fs: &dyn Fs, path: &Path) -> Result<PathBuf, StoreError> {
    fs.real_path(path)
        .map_err(|error| unavailable(sqlx::Error::Io(error)))
}

/// [`placed`], or `None` when `fs` has nothing at `path`; when that cannot
/// be told, SQLite's open finds out.
fn found(fs: &dyn Fs, path: &Path) -> Result<Option<PathBuf>, StoreError> {
    match fs.exists(path) {
        Ok(false) => Ok(None),
        _ => placed(fs, path).map(Some),
    }
}

/// The ledger of the store at `path` on `fs`, the host's filesystem
/// ([`crate::probe::ledger`]), or `None` if there is no file there: read on a connection [`reading`] makes and
/// closes, so nothing is migrated. For a host that judges a store before
/// an open migrates it.
pub async fn ledger_at(
    fs: &dyn Fs,
    path: &Path,
    settings: &Settings,
) -> Result<Option<Vec<AppliedMigration>>, StoreError> {
    let Some(real) = found(fs, path)? else {
        return Ok(None);
    };
    let mut conn = reading(&real, settings).await?;
    let ledger = crate::probe::ledger(&mut conn).await;
    conn.close().await.map_err(unavailable)?;
    ledger.map(Some)
}

/// Whether the database at `path` on `fs` is sound ([`crate::probe::integrity`]),
/// or `None` if there is no file there: read as [`ledger_at`] reads, so
/// nothing is migrated or backed up, whatever its level. A file too
/// damaged to open fails as an open does (`angzarr-store-sqlite-damaged-file`),
/// not as a check that could not run.
pub async fn integrity_at(
    fs: &dyn Fs,
    path: &Path,
    settings: &Settings,
) -> Result<Option<Integrity>, StoreError> {
    let Some(real) = found(fs, path)? else {
        return Ok(None);
    };
    let mut conn = reading(&real, settings).await?;
    let integrity = match opened(&mut conn).await {
        Ok(()) => crate::probe::integrity(&mut conn).await,
        Err(error) => Err(error),
    };
    conn.close().await.map_err(unavailable)?;
    integrity.map(Some)
}

/// The file `conn` reaches, read for its header: SQLite reads it at a
/// connection's first statement, not at the connect, so a file that is no
/// database, or one too damaged to open, is found here, as an open finds
/// it ([`opening`]).
///
/// The pragma as written, not a `SELECT` over `pragma_schema_version`:
/// preparing a `SELECT` reads the schema as well as the header, so a file
/// whose schema alone is damaged would be refused here as too damaged to
/// open, where the check that follows reports it as damage found.
async fn opened(conn: &mut SqliteConnection) -> Result<(), StoreError> {
    sqlx::query_scalar::<_, i64>("PRAGMA schema_version")
        .fetch_one(conn)
        .await
        .map(drop)
        .map_err(opening)
}

/// The wire stamp of the store at `path` on `fs` ([`crate::probe::wire_stamp`]),
/// read as [`ledger_at`] reads: `None` if there is no file there, or the
/// store predates the stamp.
pub async fn wire_stamp_at(
    fs: &dyn Fs,
    path: &Path,
    settings: &Settings,
) -> Result<Option<WireStamp>, StoreError> {
    let Some(real) = found(fs, path)? else {
        return Ok(None);
    };
    let mut conn = reading(&real, settings).await?;
    let stamp = crate::probe::wire_stamp(&mut conn).await;
    conn.close().await.map_err(unavailable)?;
    stamp
}

/// Every connection to the file `options` opens, made now: the calls'
/// pool, the read units' read-only pool, and the watch's one, sized and
/// waited for as `settings` say; backups written as `backups` says. Refused
/// before any is made: settings that are zero where a store needs one.
pub(crate) async fn file(
    options: SqliteConnectOptions,
    backups: Backups,
    settings: &Settings,
) -> Result<SqliteConnections, StoreError> {
    let wait = settings.waiting()?;
    nonzero("connections", settings.connections == 0)?;
    nonzero("readers", settings.readers == 0)?;
    #[cfg(test)]
    let opened = Arc::new(AtomicU64::new(0));
    let make = |max, options| {
        held(
            max,
            wait,
            options,
            #[cfg(test)]
            Arc::clone(&opened),
        )
    };
    let calls = make(settings.connections, options.clone()).await?;
    let reads = make(settings.readers, options.clone().read_only(true)).await?;
    let watch = make(1, options.clone()).await?;
    let probing = Some(Probing::by(options));
    let connections = SqliteConnections::of(calls, reads, watch, false, backups, probing);
    #[cfg(test)]
    let connections = connections.counted(opened);
    Ok(connections)
}

/// The one connection to the database in memory `options` opens, made
/// now; a call waits for it as `settings` say.
pub(crate) async fn memory(
    options: SqliteConnectOptions,
    settings: &Settings,
) -> Result<SqliteConnections, StoreError> {
    #[cfg(test)]
    let opened = Arc::new(AtomicU64::new(0));
    let only = held(
        1,
        settings.waiting()?,
        options,
        #[cfg(test)]
        Arc::clone(&opened),
    )
    .await?;
    let connections = SqliteConnections::in_memory(only);
    #[cfg(test)]
    let connections = connections.counted(opened);
    Ok(connections)
}

/// The SQLite VFS a pool connects through once its connections are made:
/// none is registered by this name, so any later connect fails at once
/// (`no such vfs`) instead of opening a connection a call would pay for,
/// or reaching another database (in memory, a new empty one; for a watch,
/// a new `data_version` that could equal a token already given out across
/// a commit). A call needing a connection the pool lost is refused
/// (`angzarr-store-sqlite-connection-lost`).
const NO_VFS: &str = "angzarr-store-sqlite-connects-once";

/// A pool of `max` connections that `options` makes, every one made now:
/// each is taken and held until all `max` are, so none is left to a later
/// call (or to sqlx's task keeping `min_connections`, which may make some
/// of them at the same time), then given back, each in this call
/// (sqlx-core 0.9.1's `PoolConnection::return_to_pool`, the drop's work
/// run here instead of on a task of the caller's runtime, which a caller
/// whose runtime ends with the open would drop). Its connections made,
/// the pool is set to connect through [`NO_VFS`] from then on.
async fn held(
    max: u32,
    wait: Duration,
    options: SqliteConnectOptions,
    #[cfg(test)] opened: Arc<AtomicU64>,
) -> Result<SqlitePool, StoreError> {
    let made = pool(max, wait);
    #[cfg(test)]
    let made = counting(made, opened);
    let pool = made.connect_lazy_with(options);
    let mut taken = Vec::with_capacity(max as usize);
    for _ in 0..max {
        taken.push(pool.acquire().await.map_err(opening)?);
    }
    let never = (*pool.connect_options()).clone().vfs(NO_VFS);
    pool.set_connect_options(never);
    for mut conn in taken {
        conn.return_to_pool().await;
    }
    Ok(pool)
}

/// A pool of `max` connections, each made by the options it is given,
/// keeping each until the host closes it: `min_connections` is `max`, and
/// there is no idle or lifetime expiry, so no connection is closed and
/// opened again. Waiting for a connection, a call gives up after `wait`
/// (the busy timeout), as it would waiting on SQLite's lock.
///
/// The load-bearing invariant: a connection goes back to the pool outside
/// any transaction, so a transaction ends with the call that began it,
/// whatever ends the call. A `Transaction` dropped uncommitted (an error
/// returned with `?`, a panic unwinding, the call's future dropped between
/// `BEGIN` and `COMMIT`) queues its `ROLLBACK` on the connection's driver
/// thread as it drops (sqlx-core 0.9.1, `src/transaction.rs`, `impl Drop
/// for Transaction`: `start_rollback` while it is open), and the
/// connection goes back to the pool only once its return has run, in
/// order, behind that: sqlx-core 0.9.1, `src/pool/connection.rs`,
/// `Floating::return_to_pool` runs `after_release` and then a ping (to
/// "flush anything time-sensitive like transaction rollbacks") before it
/// releases the connection to the next caller. A future dropped inside
/// `begin_with` itself is covered by sqlx: the `Transaction` exists, open,
/// before its `BEGIN` is sent (sqlx-core 0.9.1, `Transaction::begin`), and
/// a `BEGIN` whose answer is never read is rolled back by the connection's
/// thread (sqlx-sqlite 0.9.1, `Command::Begin`). `after_release` here
/// rolls back, and waits for, whatever is open as the connection comes
/// back (a transaction a host's code began by hand), so a rollback that
/// fails has the pool close the connection (`close_hard`), and closing a
/// connection ends its transaction; the pool does not replace it (see
/// [`held`]). A connection that comes back outside any transaction, every
/// call that ran to its end, goes back on the ping alone: the rollback
/// would be a round trip to its thread that ends nothing. The store also
/// rolls back what a connection still holds as it takes it, for a host's
/// pool without this.
fn pool(max: u32, wait: Duration) -> SqlitePoolOptions {
    SqlitePoolOptions::new()
        .max_connections(max)
        .min_connections(max)
        .idle_timeout(None)
        .max_lifetime(None)
        .acquire_timeout(wait)
        .test_before_acquire(false)
        .after_release(|conn, _| {
            Box::pin(async move {
                if <Sqlite as Database>::TransactionManager::get_transaction_depth(conn) > 0 {
                    <Sqlite as Database>::TransactionManager::rollback(conn).await?;
                }
                Ok(true)
            })
        })
}

/// `options`, counting each connection the pool opens on `opened`.
#[cfg(test)]
fn counting(options: SqlitePoolOptions, opened: Arc<AtomicU64>) -> SqlitePoolOptions {
    options.after_connect(move |_, _| {
        opened.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    })
}

#[cfg(test)]
#[path = "connect.test.rs"]
mod tests;
