//! SQLite: the shared statements rendered by sea-query's SQLite builder and
//! run on sqlx, over a pool of connections per handle (one connection for a
//! store in memory; see `Conn`), and one more for each open read unit on
//! a file; the schema created by `migrations/sqlite/`.
//!
//! Write ordering is the database's: a write is one `BEGIN IMMEDIATE`
//! transaction, begun and committed inside the call, so writers, through
//! one handle or many, take turns at SQLite's write lock; the sequence the
//! write expected is checked under it; and migration 0010's trigger
//! refuses any event row that does not continue its stream by one. The
//! handle has no lock of its own: its calls run side by side on the pool's
//! connections. A transaction ends with its call: committed, or rolled
//! back however the call ends (an error, a panic, its future dropped), as
//! `pool` states. There is no unit of work: nothing is held open between
//! a step's reads and its write. A read of more than one statement runs in
//! a deferred `BEGIN` of its own, so it reads one moment, and a read-only
//! unit is a deferred `BEGIN` held open over many reads. A file is kept in
//! WAL mode, so once it is made a reader waits on no writer. A change token
//! is one connection's `PRAGMA data_version` with its `total_changes()`.
//! There is no store-wide position (decision 14.35): ordering is per
//! stream, by sequence.

use std::collections::BTreeMap;
use std::ops::DerefMut;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::angzarr_proto::v1::{
    Cover, EditionSummary, EventBook, EventMeta, EventPage, EventRef, Sequence, Snapshot,
};
use angzarr_ports::angzarr_proto::wire::{self, WireVersion};
#[cfg(feature = "purge")]
use angzarr_ports::tombstone;
use angzarr_ports::{
    edition_ended, is_ended, is_fork, Append, AppliedMigration, ChangeCursor, ChangeToken, Changed,
    Changes, CommitNotify, CommitSignal, CommitWait, DeadLetter, DeadLetterKey, DeadLetterStore,
    Editions, EventStore, Export, ExportRow, Head, ListStreams, Mark, Outbox, OutboxEntry,
    PositionKey, PositionStore, Processed, ReadByCorrelation, ReadStore, ReadUnit, ReadUntilTime,
    Slice, SnapshotStore, StoreError, StreamChange, StreamRef, Uuid, Watch, WeakCommitSignal,
    WireStamp, Write, Written,
};
use prost::Message;
#[cfg(feature = "purge")]
use prost::Name;
use prost_types::Timestamp;
use sea_query::SqliteQueryBuilder;
use sea_query_binder::SqlxBinder;
use sqlx::migrate::Migrator;
use sqlx::pool::PoolConnection;
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteConnection, SqlitePool, SqlitePoolOptions, SqliteRow,
};
use sqlx::{Connection, Database, Row, Sqlite, TransactionManager};

use crate::error::{damaged, no_data_version, unavailable, undecodable, Damage, SqlError};
use crate::{rows, statements, Dialect, Integrity};

/// SQLite keeps NULLs distinct in a key, so the main timeline is `''`.
pub struct SqliteDialect;

impl Dialect for SqliteDialect {
    fn edition(cover: &Cover) -> String {
        cover.edition.clone().unwrap_or_default()
    }

    fn cover_edition(stored: String) -> Option<String> {
        (!stored.is_empty()).then_some(stored)
    }
}

/// The schema, `migrations/sqlite/`. Every open runs them inside `BEGIN
/// IMMEDIATE`, so none may opt out of a transaction (`-- no-transaction`)
/// or change `PRAGMA journal_mode`: neither can run inside one.
pub(crate) static MIGRATOR: Migrator = sqlx::migrate!("./migrations/sqlite");

/// How long a connection waits on another's lock before failing: SQLite's
/// busy timeout. Readers wait on no one (WAL), so only writers queue, and a
/// unit of work holds the lock for milliseconds; five seconds outlasts a
/// queue of many processes' units, and is short enough that a lock held by
/// something stuck surfaces as an error rather than a hang.
pub const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// How many times `open` tries to move a file into WAL before failing.
/// Each try after the first waits (up to [`BUSY_TIMEOUT`]) until no other
/// connection holds a lock, so only stores making the same move at the same
/// instant take more than two.
const WAL_ATTEMPTS: usize = 20;

/// A store in one SQLite database: one handle, its connections; the file
/// it is on (none for one in memory), where a backup before a migration
/// is written beside it; and the build's migrations.
pub struct SqliteStore {
    conn: Conn,
    path: Option<PathBuf>,
    migrator: &'static Migrator,
    /// Notified after each commit through this handle: shared by every
    /// handle on the same file in this process ([`CommitNotify`]).
    signal: CommitSignal,
    /// Where a test holds a transaction open, between its `BEGIN` and its
    /// `COMMIT`.
    #[cfg(test)]
    pub(crate) stall: stall::Stall,
}

/// The commit signal of each file a handle is open on in this process, by
/// the file's canonical path: every handle on one file shares one, so a
/// commit through any of them wakes a follower of any other. Held weakly:
/// a file no handle holds any more is forgotten.
static SIGNALS: std::sync::Mutex<BTreeMap<PathBuf, WeakCommitSignal>> =
    std::sync::Mutex::new(BTreeMap::new());

/// The signal the handles on `path` share: the one a live handle holds, or
/// a new one (in memory: always a new one, a database of its own).
fn signal_for(path: Option<&Path>) -> CommitSignal {
    let Some(path) = path else {
        return CommitSignal::new();
    };
    let key = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let mut signals = SIGNALS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    signals.retain(|_, signal| signal.upgrade().is_some());
    if let Some(signal) = signals.get(&key).and_then(WeakCommitSignal::upgrade) {
        return signal;
    }
    let signal = CommitSignal::new();
    signals.insert(key, signal.downgrade());
    signal
}

/// Whether a live handle on `path` holds its file's signal: for the tests
/// that hold the registry to forgetting.
#[cfg(test)]
pub(crate) fn signalled(path: &Path) -> bool {
    let key = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    SIGNALS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&key)
        .and_then(WeakCommitSignal::upgrade)
        .is_some()
}

/// How many connections a store on a file holds at most: its calls run
/// side by side on them (readers in parallel under WAL, writers taking
/// turns at SQLite's write lock), and a call finding all of them busy waits
/// its turn for one.
const CONNECTIONS: u32 = 8;

/// A handle's connections, an sqlx pool, so the ports take `&self` and
/// calls run side by side; with the count of statements sent through them.
///
/// Nothing of the handle's own orders writes: SQLite's write lock does (a
/// write is `BEGIN IMMEDIATE`, waiting [`BUSY_TIMEOUT`] for its turn), the
/// expected sequence is checked under it, and migration 0010's trigger
/// refuses any row that does not continue its stream.
///
/// A store on a file has a pool of up to [`CONNECTIONS`], and a second
/// pool of one connection that change tokens are read on (see [`Watch`]).
/// A store in memory has exactly one connection, its pool and its watch
/// the same pool of one: every connection to `:memory:` is a database of
/// its own, so a second would be an empty one. SQLite's shared cache
/// (`file::memory:?cache=shared`) would let several connections share
/// one, but it locks by table and answers `SQLITE_LOCKED`, which the busy
/// timeout does not wait out, and its connections share one pager, so
/// `PRAGMA data_version` does not move for each other's commits and a
/// change token would miss them.
///
/// A pool of one connection never connects again: were it to lose its
/// connection, a second would be a new database in memory (empty, every
/// write lost) or, for a watch, a new `data_version` that could equal a
/// token already given out across a commit. Its next call is refused
/// instead (`angzarr-store-sqlite-connection-lost`).
pub(crate) struct Conn {
    pool: Pooled,
    watch: Pooled,
    sent: AtomicU64,
    /// Whether the one connection is the database itself (see
    /// [`settling`](Conn::settling)).
    in_memory: bool,
    /// How many connections a read unit opened for itself.
    #[cfg(test)]
    unit_opens: AtomicU64,
}

impl Conn {
    /// Connections to the file `options` opens: a pool, and the watch's one.
    pub(crate) fn on_file(options: SqliteConnectOptions) -> Conn {
        Conn {
            pool: Pooled::many(CONNECTIONS, options.clone()),
            watch: Pooled::one(options),
            sent: AtomicU64::new(0),
            in_memory: false,
            #[cfg(test)]
            unit_opens: AtomicU64::new(0),
        }
    }

    /// The one connection to the database in memory `options` opens.
    pub(crate) fn in_memory(options: SqliteConnectOptions) -> Conn {
        let only = Pooled::one(options);
        Conn {
            pool: only.clone(),
            watch: only,
            sent: AtomicU64::new(0),
            in_memory: true,
            #[cfg(test)]
            unit_opens: AtomicU64::new(0),
        }
    }

    /// A connection of the pool, outside any transaction (see [`pool`]),
    /// with the count its statements are added to.
    async fn exec(&self) -> Result<Exec<'_, PoolConnection<Sqlite>>, StoreError> {
        Ok(Exec {
            conn: self.acquire().await?,
            sent: &self.sent,
        })
    }

    /// A connection of the pool, outside any transaction (see [`pool`]).
    pub(crate) async fn acquire(&self) -> Result<PoolConnection<Sqlite>, StoreError> {
        self.pool.acquire(unavailable).await
    }

    /// A connection of the pool for an open of the file: a file too damaged
    /// to connect to is told as damage ([`opening`]).
    pub(crate) async fn acquire_opening(&self) -> Result<PoolConnection<Sqlite>, StoreError> {
        self.pool.acquire(opening).await
    }

    /// The watch's connection, which change tokens are read on.
    pub(crate) async fn watching(&self) -> Result<PoolConnection<Sqlite>, StoreError> {
        self.watch.acquire(unavailable).await
    }

    /// Wait until every connection a call has let go of is back in its
    /// pool. An open ends with it, so the connection it opened with is the
    /// store's when the open returns: it goes back on a task of the
    /// caller's runtime (see [`settle`]), and a caller whose runtime ends
    /// with the open would otherwise drop that task, and the connection
    /// with it: a file's log closed with its last connection, a database
    /// in memory lost. Only an open, which no other call shares, waits so.
    pub(crate) async fn settled(&self) {
        settle(&self.watch.pool).await;
        settle(&self.pool.pool).await;
    }

    /// `call`, and for a store in memory its connection back in the pool
    /// before this returns. A connection a call lets go of goes back on a
    /// task of the caller's runtime (see [`settle`]), and a caller whose
    /// runtime ends with its call would drop that task, and with it the
    /// store's one connection, which is the database: every later call
    /// would be refused (`connection-lost`). `call` is a future that owns
    /// its connection, so it has let go of it when it completes. A store on
    /// a file loses nothing by it (its next call connects again, and its
    /// data is in the file), so it does not wait.
    pub(crate) async fn settling<T>(&self, call: impl std::future::Future<Output = T>) -> T {
        let done = call.await;
        if self.in_memory {
            settle(&self.pool.pool).await;
        }
        done
    }

    /// How many connections the store has opened since it was made: every
    /// pool's, and any a read unit opened for itself.
    #[cfg(test)]
    pub(crate) fn opened(&self) -> u64 {
        let watch = if self.in_memory {
            0
        } else {
            self.watch.opened.load(Ordering::Relaxed)
        };
        self.pool.opened.load(Ordering::Relaxed) + watch + self.unit_opens.load(Ordering::Relaxed)
    }

    /// Close every connection, the watch's first, waiting until each is
    /// closed.
    async fn close(self) {
        close_all(&self.watch.pool).await;
        close_all(&self.pool.pool).await;
    }
}

/// Wait until every connection of `pool` is back in it: one let go of
/// goes back on a task of its own (its rollback, see [`pool`]), which
/// this yields to.
async fn settle(pool: &SqlitePool) {
    while pool.num_idle() < pool.size() as usize {
        YieldNow(false).await;
    }
}

/// Close `pool` once every connection of it is back in it, and wait until
/// each is closed. A connection a call has let go of goes back on a task
/// of its own (its rollback, see [`pool`]); sqlx-core 0.8.6's `Pool::close`
/// (`src/pool/inner.rs`, `PoolInner::close`) closes the idle connections
/// one after another, but one still on its way back is closed by that task
/// instead, at the same time as the others. SQLite removes a WAL at the
/// last close of the file only, and two connections closing at once can
/// each find the other still open, so neither removes it. Waiting for
/// every connection to be idle first makes the closes one after another,
/// and the last of them the last close of the file.
async fn close_all(pool: &SqlitePool) {
    settle(pool).await;
    pool.close().await;
}

/// A future that is pending once, so the tasks giving connections back run
/// before it is polled again; any executor, no timer.
struct YieldNow(bool);

impl std::future::Future for YieldNow {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.0 {
            return std::task::Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    }
}

/// A pool; for a pool of one, whether its one connection has been made.
#[derive(Clone)]
struct Pooled {
    pool: SqlitePool,
    made: Option<Arc<AtomicBool>>,
    /// How many connections the pool has opened.
    #[cfg(test)]
    opened: Arc<AtomicU64>,
}

/// The SQLite VFS a pool of one connects through once its connection is
/// made: none is registered by this name, so any later connect fails at
/// once (`no such vfs`) instead of reaching another database.
const NO_VFS: &str = "angzarr-store-sqlite-connects-once";

impl Pooled {
    /// A pool of up to `max` connections that `options` makes.
    fn many(max: u32, options: SqliteConnectOptions) -> Pooled {
        Pooled::lazy(max, options, None)
    }

    /// A pool of the one connection `options` makes.
    fn one(options: SqliteConnectOptions) -> Pooled {
        Pooled::lazy(1, options, Some(Arc::new(AtomicBool::new(false))))
    }

    /// A pool of up to `max` connections `options` makes, none made yet.
    fn lazy(max: u32, options: SqliteConnectOptions, made: Option<Arc<AtomicBool>>) -> Pooled {
        #[cfg(test)]
        let (opened, counted) = counting(pool(max));
        #[cfg(not(test))]
        let counted = pool(max);
        Pooled {
            pool: counted.connect_lazy_with(options),
            made,
            #[cfg(test)]
            opened,
        }
    }

    /// A connection, `failed` telling the pool's failure to give one; for a
    /// pool of one whose connection is made, a failure to connect again is
    /// `connection-lost`. Its connection made, a pool of one is set to
    /// connect through [`NO_VFS`] from then on.
    async fn acquire(
        &self,
        failed: fn(sqlx::Error) -> StoreError,
    ) -> Result<PoolConnection<Sqlite>, StoreError> {
        let made = self
            .made
            .as_deref()
            .is_some_and(|made| made.load(Ordering::SeqCst));
        let conn = self.pool.acquire().await.map_err(|error| match error {
            // Taking an idle connection runs nothing on it (no test before
            // acquire): a database error is a connect's.
            sqlx::Error::Database(_) if made => connection_lost(),
            error => failed(error),
        })?;
        if let Some(made) = &self.made {
            if !made.swap(true, Ordering::SeqCst) {
                let never = (*self.pool.connect_options()).clone().vfs(NO_VFS);
                self.pool.set_connect_options(never);
            }
        }
        Ok(conn)
    }
}

/// A pool of up to `max` connections, each made by the options it is
/// given, connecting only as a call needs one, and keeping each until the
/// store closes (no idle or lifetime expiry, so nothing runs in the
/// background). Waiting for a connection, a call gives up after
/// [`BUSY_TIMEOUT`], as it would waiting on SQLite's lock.
///
/// The load-bearing invariant: a connection goes back to the pool outside
/// any transaction, so a transaction ends with the call that began it,
/// whatever ends the call. A `Transaction` dropped uncommitted (an error
/// returned with `?`, a panic unwinding, the call's future dropped between
/// `BEGIN` and `COMMIT`) queues its `ROLLBACK` on the connection's driver
/// thread as it drops (sqlx-core 0.8.6, `src/transaction.rs`, `impl Drop
/// for Transaction`: `start_rollback` while it is open), and the
/// connection goes back to the pool only once its return has run, in
/// order, behind that: sqlx-core 0.8.6, `src/pool/connection.rs`,
/// `Floating::return_to_pool` runs `after_release` and then a ping (to
/// "flush anything time-sensitive like transaction rollbacks") before it
/// releases the connection to the next caller. A future dropped inside
/// `begin_with` itself, after its `BEGIN` ran and before the `Transaction`
/// exists (it awaits a check that the `BEGIN` took), leaves a transaction
/// nobody owns; `after_release` here rolls back whatever is open, so that
/// one ends too before anyone takes the connection again. At depth 0 the
/// driver answers the rollback without touching SQLite. A rollback that
/// fails has the pool close the connection (`close_hard`), and closing a
/// connection ends its transaction.
fn pool(max: u32) -> SqlitePoolOptions {
    SqlitePoolOptions::new()
        .max_connections(max)
        .min_connections(0)
        .idle_timeout(None)
        .max_lifetime(None)
        .acquire_timeout(BUSY_TIMEOUT)
        .test_before_acquire(false)
        .after_release(|conn, _| {
            Box::pin(async move {
                <Sqlite as Database>::TransactionManager::rollback(conn).await?;
                Ok(true)
            })
        })
}

/// `options`, counting each connection the pool opens.
#[cfg(test)]
fn counting(options: SqlitePoolOptions) -> (Arc<AtomicU64>, SqlitePoolOptions) {
    let opened = Arc::new(AtomicU64::new(0));
    let counter = Arc::clone(&opened);
    let options = options.after_connect(move |_, _| {
        counter.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    });
    (opened, options)
}

/// The one connection of a pool of one, lost.
fn connection_lost() -> StoreError {
    StoreError::Unavailable(SqlError::ConnectionLost.cause())
}

impl SqliteStore {
    /// How many statements this handle has sent SQLite (`BEGIN` and
    /// `COMMIT` included): what a command costs in round trips, for its
    /// budget and benchmarks.
    pub fn round_trips(&self) -> u64 {
        self.conn.sent.load(Ordering::Relaxed)
    }

    /// The store on `conn`, at `path` (none in memory), under `migrator`.
    pub(crate) fn on(
        conn: Conn,
        path: Option<PathBuf>,
        migrator: &'static Migrator,
    ) -> SqliteStore {
        SqliteStore {
            signal: signal_for(path.as_deref()),
            conn,
            path,
            migrator,
            #[cfg(test)]
            stall: stall::Stall::default(),
        }
    }

    /// The file the store is on, none for one in memory.
    pub(crate) fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// The build's migrations.
    pub(crate) fn migrator(&self) -> &'static Migrator {
        self.migrator
    }

    /// The store's connections.
    pub(crate) fn conn(&self) -> &Conn {
        &self.conn
    }

    /// A connection of the store's, outside any transaction.
    pub(crate) async fn connection(&self) -> Result<PoolConnection<Sqlite>, StoreError> {
        self.conn.acquire().await
    }

    /// `done`, and a commit pushed to the file's followers if it succeeded.
    fn pushed<T>(&self, done: Result<T, StoreError>) -> Result<T, StoreError> {
        if done.is_ok() {
            self.signal.notify();
        }
        done
    }

    /// Close the handle and wait until every connection of it is closed:
    /// SQLite's last close of a file in WAL checkpoints the WAL into the
    /// file and removes it, so once this returns the file is whole on its
    /// own (no `-wal` beside it, unless another connection still holds the
    /// file). The watch's connection closes first and the pool's after it,
    /// waiting for any still going back to it (sqlx's `Pool::close` returns
    /// once none is left open), so a connection opened to write is the last
    /// close. Dropping a handle instead leaves the closes, and that
    /// checkpoint, to the drivers' threads after the drop returns. A read
    /// unit borrows the handle, so none is open.
    pub async fn close(self) -> Result<(), StoreError> {
        self.conn.close().await;
        Ok(())
    }

    /// The database at `path`, created if absent, in WAL mode, and migrated
    /// to the build's latest ([`Migrations`](angzarr_ports::Migrations),
    /// `crate::migrations`).
    ///
    /// A database whose migrations are all applied is opened without the
    /// write lock, so an open waits on no writer. Otherwise the migrations
    /// run inside `BEGIN IMMEDIATE`: sqlx's migrator takes no lock on
    /// SQLite, so stores opening a new file at once (one per process) would
    /// each apply the first migration. Under the lock they take turns, and
    /// each after the first finds nothing to apply. A migration that opts
    /// out of a transaction (`-- no-transaction`) or changes `PRAGMA
    /// journal_mode` therefore cannot be added.
    ///
    /// A store holding anything, with migrations pending, is first backed
    /// up beside it, under the lock and before anything is applied: for
    /// `state.db`, to `state.db.pre-<applied level>-<UTC time>` (the
    /// owner's ruling, 2026-10-31). A store with nothing pending, and a new
    /// one, take no backup.
    ///
    /// Refused, and left as it was: a store a newer build migrated
    /// (`angzarr-ports-store-newer-than-build`), one a migration failed in
    /// (`-migration-failed`), changed in (`-migration-changed`) or that has
    /// a migration this build no longer has (`-migration-missing`); and a
    /// file too damaged to open, one SQLite finds malformed or no database
    /// at all (`angzarr-store-sqlite-damaged-file`), its one problem
    /// SQLite's message.
    pub async fn open(path: &Path) -> Result<SqliteStore, StoreError> {
        crate::migrations::open_writing(path, &MIGRATOR, true).await
    }

    /// The database at `path` opened read-only, or `None` if there is no
    /// file there. Every write to the store fails
    /// (`angzarr-store-sqlite-unavailable`).
    ///
    /// Reading migrates too (the owner, 2026-10-31): a store with
    /// migrations pending is backed up and migrated first, as
    /// [`open`](SqliteStore::open) does, on a connection of its own, and
    /// refused, untouched, as `open` refuses. A store a writer is still
    /// making is one with every migration pending: the read waits on the
    /// writer's lock ([`BUSY_TIMEOUT`]), and then finds nothing to apply. A
    /// store with nothing pending is opened without writing anything, so a
    /// read-only file opens; one with something pending needs a file this
    /// process can write.
    ///
    /// A store's file is in WAL, so reading it needs a directory this
    /// process can write, even though nothing is written: SQLite reads a
    /// WAL file through its `-wal` and `-shm` files beside it, and makes
    /// them if they are not there. In a directory it cannot write, the file
    /// opens only while a writer holds it open, and so keeps those files
    /// there; once the last writer closes it, the open fails
    /// (`angzarr-store-sqlite-unavailable`). WAL is kept because without it a
    /// read of one moment, or a read-only unit of work, would wait on a
    /// writer and hold one up. A store on a read-only mount is the caller's
    /// to arrange with its own tooling (copying the file somewhere
    /// writable, say): this store does not read one.
    ///
    /// A file too damaged to open, one SQLite finds malformed
    /// (`SQLITE_CORRUPT`) or no database at all (`SQLITE_NOTADB`), is
    /// refused as damage (`angzarr-store-sqlite-damaged-file`), its one
    /// problem SQLite's message, told from every other failure to open.
    pub async fn open_existing(path: &Path) -> Result<Option<SqliteStore>, StoreError> {
        crate::migrations::open_reading(path, &MIGRATOR).await
    }

    /// The ledger of the store at `path`, sqlx's record of the migrations
    /// applied to it, whole and in version order (empty if it has none),
    /// or `None` if there is no file there: read on a read-only connection
    /// of its own, without opening the store, so nothing is migrated. For a
    /// caller that judges a store before an open migrates it.
    pub async fn ledger_at(path: &Path) -> Result<Option<Vec<AppliedMigration>>, StoreError> {
        if matches!(path.try_exists(), Ok(false)) {
            return Ok(None);
        }
        let mut conn = crate::migrations::reading(path).await?;
        let ledger = crate::migrations::ledger(&mut conn).await?;
        conn.close().await.map_err(unavailable)?;
        Ok(Some(ledger))
    }

    /// The wire stamp of the store at `path` (decision 14.113): the oldest
    /// and newest wire version its rows hold, read on a read-only
    /// connection of its own and migrating nothing. `None` if there is no
    /// file there, or the store predates the stamp (it is stamped by its
    /// first open by a build that has it).
    pub async fn wire_stamp_at(path: &Path) -> Result<Option<WireStamp>, StoreError> {
        crate::stamp::read_at(path).await
    }

    /// What opening the store at `path` would stamp or refuse, counted by
    /// the shape of its rows on a read-only connection of its own: nothing
    /// is written, so it can be run over many stores first.
    pub async fn detect_wire_at(path: &Path) -> Result<crate::WireDetected, StoreError> {
        crate::stamp::detect_at(path).await
    }

    /// This store's wire stamp.
    pub async fn wire_stamp(&self) -> Result<WireStamp, StoreError> {
        self.conn
            .settling(async {
                crate::stamp::read(&mut *self.connection().await?)
                    .await?
                    .ok_or_else(|| StoreError::WireUnknownVersion {
                        wire: WireVersion::UNSTAMPED,
                    })
            })
            .await
    }

    /// Every snapshot removed: snapshots are a cache, so the next load of each
    /// stream replays it whole and its next write stores a fresh one. How many
    /// were removed.
    pub async fn purge_snapshots(&self) -> Result<u64, StoreError> {
        self.conn
            .settling(async {
                let removed = self
                    .conn
                    .exec()
                    .await?
                    .built_execute(statements::delete_snapshots())
                    .await;
                self.pushed(removed)
            })
            .await
    }

    /// Re-encode every page and snapshot an older wire package wrote as the
    /// current one, in one transaction, and raise the stamp's `oldest` to
    /// the current version. Reading never needs it: an old row is decoded as
    /// its own version; it is for the day a decoder is retired.
    pub async fn rewrite_to_current(&self) -> Result<crate::WireRewritten, StoreError> {
        self.conn
            .settling(async { crate::stamp::rewrite(&mut *self.connection().await?).await })
            .await
    }

    /// Whether the database file is sound: SQLite's `PRAGMA
    /// integrity_check`, its problems returned as it reports them (up to
    /// its limit of 100). A read: it takes no write lock, so it runs on a
    /// store opened by [`open_existing`](SqliteStore::open_existing) and
    /// waits on no writer, and it checks the last committed state.
    ///
    /// `integrity_check`, not `quick_check`: only it checks that every
    /// index holds exactly its table's rows, and the store answers a
    /// command's deduplication from an index, so a damaged index would
    /// pass `quick_check` and repeat a command. A store's file is small
    /// enough that the full check's cost does not matter.
    ///
    /// A page too damaged to check stops the check with `SQLITE_CORRUPT`:
    /// that is damage too, its one problem SQLite's message. Any other
    /// failure to run the check is the store's error
    /// (`angzarr-store-sqlite-unavailable`), not damage found.
    pub async fn integrity_check(&mut self) -> Result<Integrity, StoreError> {
        self.conn
            .settling(async {
                let mut conn = self.conn.acquire().await?;
                let reported: Vec<String> = match sqlx::query_scalar("PRAGMA integrity_check")
                    .fetch_all(&mut *conn)
                    .await
                {
                    Ok(reported) => reported,
                    Err(error) if primary_code(&error) == Some(SQLITE_CORRUPT) => {
                        let message = error.as_database_error().map(|e| e.message().to_string());
                        message.into_iter().collect()
                    }
                    Err(error) => return Err(unavailable(error)),
                };
                Ok(match reported.as_slice() {
                    [only] if only == "ok" => Integrity::Intact,
                    _ => Integrity::Damaged(Damage { problems: reported }),
                })
            })
            .await
    }

    /// The build's migration set, in version order: what an open applies,
    /// and what [`ledger_at`](SqliteStore::ledger_at)'s ledger is judged
    /// against by a caller that judges a store before an open migrates it
    /// (an export refuses a store whose ledger is not exactly this).
    pub fn build_migrations() -> Vec<angzarr_ports::Migration> {
        crate::migrations::build(&MIGRATOR)
    }

    /// A database held only in memory, migrated.
    pub async fn open_in_memory() -> Result<SqliteStore, StoreError> {
        crate::migrations::open_in_memory(&MIGRATOR).await
    }
}

#[cfg(test)]
pub(crate) use pausing::pause;

/// A pause, for the tests' racing writers.
#[cfg(test)]
mod pausing {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex, PoisonError};
    use std::task::{Context, Poll, Waker};
    use std::time::{Duration, Instant};

    /// A future ready once `duration` has passed. The crate drives no
    /// runtime and so has no timer to ask for: a thread sleeps the time out
    /// and wakes the task.
    pub(crate) fn pause(duration: Duration) -> Pause {
        Pause {
            until: Instant::now() + duration,
            waker: None,
        }
    }

    /// See [`pause`].
    pub(crate) struct Pause {
        until: Instant,
        /// The task to wake, shared with the sleeping thread once it is
        /// started.
        waker: Option<Arc<Mutex<Option<Waker>>>>,
    }

    impl Future for Pause {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            if Instant::now() >= self.until {
                return Poll::Ready(());
            }
            let waker = Some(cx.waker().clone());
            match &self.waker {
                Some(shared) => *shared.lock().unwrap_or_else(PoisonError::into_inner) = waker,
                None => {
                    let shared = Arc::new(Mutex::new(waker));
                    let woken = Arc::clone(&shared);
                    let until = self.until;
                    std::thread::spawn(move || {
                        std::thread::sleep(until.saturating_duration_since(Instant::now()));
                        let waker = woken.lock().unwrap_or_else(PoisonError::into_inner).take();
                        if let Some(waker) = waker {
                            waker.wake();
                        }
                    });
                    self.waker = Some(shared);
                }
            }
            Poll::Pending
        }
    }
}

/// A hold inside a transaction, for the tests that cancel, panic or race
/// a call while it is between its `BEGIN` and its `COMMIT`: no timing.
#[cfg(test)]
pub(crate) mod stall {
    use std::sync::{Arc, Mutex, PoisonError};

    use tokio::sync::Notify;

    /// The transactions a test can hold.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub(crate) enum Point {
        /// A write's (`EventStore::write`), its rows inserted, not committed.
        Write,
        /// A read of more than one statement (`EventStore::read` of a
        /// range), its pages read, the transaction still open.
        Read,
        /// A purge's, its rows deleted and its tombstone inserted.
        #[cfg(feature = "purge")]
        Purge,
    }

    /// What a held transaction does once it is let go.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub(crate) enum Then {
        /// Runs on to its end.
        Continue,
        /// Panics, still inside the transaction.
        Panic,
    }

    /// The one hold armed, if any: the first transaction to reach its
    /// point takes it, and every other passes.
    #[derive(Default)]
    pub(crate) struct Stall(Mutex<Option<(Point, Arc<Held>)>>);

    /// A hold: `reached` once a transaction is held, `release` to let it go.
    pub(crate) struct Held {
        pub(crate) reached: Notify,
        pub(crate) release: Notify,
        then: Then,
    }

    impl Stall {
        /// Hold the next transaction to reach `point`.
        pub(crate) fn arm(&self, point: Point, then: Then) -> Arc<Held> {
            let held = Arc::new(Held {
                reached: Notify::new(),
                release: Notify::new(),
                then,
            });
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) =
                Some((point, Arc::clone(&held)));
            held
        }

        /// Hold here if a hold is armed at `point`.
        pub(crate) async fn at(&self, point: Point) {
            let taken = {
                let mut armed = self.0.lock().unwrap_or_else(PoisonError::into_inner);
                match armed.take() {
                    Some((at, held)) if at == point => Some(held),
                    other => {
                        *armed = other;
                        None
                    }
                }
            };
            let Some(held) = taken else {
                return;
            };
            held.reached.notify_one();
            held.release.notified().await;
            assert!(held.then == Then::Continue, "held at {point:?} to panic");
        }
    }
}

/// Whether the database holds nothing committed: no table, index or
/// anything else in its schema.
pub(crate) async fn empty(conn: &mut SqliteConnection) -> Result<bool, StoreError> {
    let entries: i64 = sqlx::query_scalar("SELECT count(*) FROM sqlite_master")
        .fetch_one(&mut *conn)
        .await
        .map_err(opening)?;
    Ok(entries == 0)
}

/// An event row as stored: aggregate, edition, root, sequence, page.
type StoredRow = (String, String, Vec<u8>, i64, Vec<u8>);

/// Fill the events' correlation and time columns from their pages, once:
/// what migration 0003 added, which SQL cannot fill (it decodes a page).
/// Run under the migration's lock, the first time a store migrates the
/// file past 0003, and marked done, so a reopen scans nothing again.
pub(crate) async fn backfill(conn: &mut SqliteConnection) -> Result<(), StoreError> {
    let done: i64 = sqlx::query_scalar(statements::BACKFILL_DONE)
        .bind(statements::EVENTS_META_BACKFILL)
        .fetch_one(&mut *conn)
        .await
        .map_err(unavailable)?;
    if done != 0 {
        return Ok(());
    }
    let unfilled: Vec<StoredRow> = sqlx::query_as(statements::UNFILLED)
        .fetch_all(&mut *conn)
        .await
        .map_err(unavailable)?;
    for (aggregate, edition, root, sequence, bytes) in unfilled {
        let cover = rows::cover::<SqliteDialect>(&aggregate, edition.clone(), &root)?;
        // The wire column may not be stamped yet: the page's own shape says
        // how to read it.
        let wire = i64::from(
            wire::shape_of_page(&bytes)
                .version()
                .unwrap_or(WireVersion::CURRENT)
                .0,
        );
        let page = rows::page(&cover, sequence, wire, &bytes)?;
        let (correlation_id, recorded_at) = statements::meta_columns(&page);
        sqlx::query(statements::FILL)
            .bind(aggregate)
            .bind(edition)
            .bind(root)
            .bind(sequence)
            .bind(correlation_id)
            .bind(recorded_at)
            .execute(&mut *conn)
            .await
            .map_err(unavailable)?;
    }
    sqlx::query(statements::BACKFILL_RAN)
        .bind(statements::EVENTS_META_BACKFILL)
        .execute(&mut *conn)
        .await
        .map_err(unavailable)?;
    Ok(())
}

/// Move a file into WAL mode. WAL is the file's own, kept across
/// connections, so this changes a file once and is a no-op after. The move
/// takes the exclusive lock without waiting the busy timeout, failing at
/// once if any connection holds a lock, so after such a failure `BEGIN
/// EXCLUSIVE` waits (the busy timeout) until none does, lets go, and the
/// move is tried again. It cannot run inside a transaction, so it runs
/// before migrating. A file system that cannot hold WAL's shared memory
/// leaves the file in its rollback journal, where the store still works
/// and a reader waits only on a writer's commit.
pub(crate) async fn into_wal(conn: &mut SqliteConnection) -> Result<(), StoreError> {
    for _ in 1..WAL_ATTEMPTS {
        match sqlx::query("PRAGMA journal_mode = WAL")
            .execute(&mut *conn)
            .await
        {
            Err(error) if busy(&error) => {
                conn.begin_with("BEGIN EXCLUSIVE")
                    .await
                    .map_err(unavailable)?
                    .commit()
                    .await
                    .map_err(unavailable)?;
            }
            outcome => return outcome.map(drop).map_err(unavailable),
        }
    }
    sqlx::query("PRAGMA journal_mode = WAL")
        .execute(&mut *conn)
        .await
        .map(drop)
        .map_err(unavailable)
}

/// Whether `error` is SQLite's `SQLITE_BUSY`, extended codes included.
fn busy(error: &sqlx::Error) -> bool {
    primary_code(error) == Some(SQLITE_BUSY)
}

/// SQLite's primary result code for `error`, its extended code's low byte:
/// `None` for an error not SQLite's own.
fn primary_code(error: &sqlx::Error) -> Option<i32> {
    error
        .as_database_error()
        .and_then(|e| e.code())
        .and_then(|code| code.parse::<i32>().ok())
        .map(|code| code & 0xff)
}

/// An open's failure, as the port's: a file SQLite finds malformed
/// (`SQLITE_CORRUPT`) or no database at all (`SQLITE_NOTADB`) is damage
/// (`angzarr-store-sqlite-damaged-file`), its one problem SQLite's message, so a
/// caller can tell a file to repair or replace from a store that could not
/// say. Any other failure is `angzarr-store-sqlite-unavailable`.
pub(crate) fn opening(error: sqlx::Error) -> StoreError {
    match primary_code(&error) {
        Some(code @ (SQLITE_CORRUPT | SQLITE_NOTADB)) => damaged(
            code as u64,
            error
                .as_database_error()
                .map_or_else(String::new, |e| e.message().to_string()),
        ),
        _ => unavailable(error),
    }
}

/// SQLite's primary result code for a lock another connection holds.
const SQLITE_BUSY: i32 = 5;

/// SQLite's primary result code for a database file found malformed.
const SQLITE_CORRUPT: i32 = 11;

/// SQLite's primary result code for a file that is not a database.
const SQLITE_NOTADB: i32 = 26;

// ------------------------------------------------------------ the ports
//
// Every port and capability. Editions are per-stream forks: an edition
// stream's first own event is its fork (an `EditionCreated` meta-event,
// `is_fork`), it reads its parent's timeline below its fork (main, or an
// edition read the same way; decision 14.142), then its own; a write of
// anything else to an unforked one is refused. An edition exists while a
// fork of it remains (no table names one): `Editions` lists them from the
// fork rows and removes an edition stream's rows, and the opt-in
// `EditionKnown` is derived from the listing.

/// A value bound to a statement's parameter.
enum Value {
    Text(String),
    Blob(Vec<u8>),
    Int(i64),
    MaybeText(Option<String>),
}

/// The view's three parameters for `stream`: aggregate, root, edition column.
/// Whether `page` is a purge's tombstone.
#[cfg(feature = "purge")]
fn closes(page: &EventPage) -> bool {
    tombstone::is(page)
}

/// Whether `page` is a purge's tombstone: never, with no purge.
#[cfg(not(feature = "purge"))]
fn closes(_page: &EventPage) -> bool {
    false
}

fn view_of(stream: StreamRef<'_>) -> [Value; 3] {
    [
        Value::Text(stream.aggregate.to_string()),
        Value::Blob(stream.root.as_bytes().to_vec()),
        Value::Text(stream.edition.unwrap_or_default().to_string()),
    ]
}

/// A dead letter's key as its statements' parameters: aggregate, edition
/// column, root, place kind, place, component.
fn letter_key(key: DeadLetterKey<'_>) -> [Value; 6] {
    let [aggregate, root, edition] = view_of(key.stream);
    let (kind, at) = rows::place(key.at);
    [
        aggregate,
        edition,
        root,
        Value::Int(kind),
        Value::Blob(at),
        Value::Text(key.component.to_string()),
    ]
}

/// Statements run on one connection, each counted.
struct Exec<'a, C> {
    conn: C,
    sent: &'a AtomicU64,
}

impl<C: DerefMut<Target = SqliteConnection>> Exec<'_, C> {
    fn count(&self) {
        self.sent.fetch_add(1, Ordering::Relaxed);
    }

    async fn rows(
        &mut self,
        sql: &str,
        values: impl IntoIterator<Item = Value>,
    ) -> Result<Vec<SqliteRow>, StoreError> {
        let mut query = sqlx::query(sql);
        for value in values {
            query = match value {
                Value::Text(text) => query.bind(text),
                Value::Blob(blob) => query.bind(blob),
                Value::Int(int) => query.bind(int),
                Value::MaybeText(text) => query.bind(text),
            };
        }
        self.count();
        query.fetch_all(&mut *self.conn).await.map_err(unavailable)
    }

    async fn execute(
        &mut self,
        sql: &str,
        values: impl IntoIterator<Item = Value>,
    ) -> Result<u64, StoreError> {
        let mut query = sqlx::query(sql);
        for value in values {
            query = match value {
                Value::Text(text) => query.bind(text),
                Value::Blob(blob) => query.bind(blob),
                Value::Int(int) => query.bind(int),
                Value::MaybeText(text) => query.bind(text),
            };
        }
        self.count();
        let done = query.execute(&mut *self.conn).await.map_err(unavailable)?;
        Ok(done.rows_affected())
    }

    async fn built(&mut self, statement: impl SqlxBinder) -> Result<Vec<SqliteRow>, StoreError> {
        let (sql, values) = statement.build_sqlx(SqliteQueryBuilder);
        self.count();
        sqlx::query_with(&sql, values)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(unavailable)
    }

    async fn built_execute(&mut self, statement: impl SqlxBinder) -> Result<u64, StoreError> {
        let (sql, values) = statement.build_sqlx(SqliteQueryBuilder);
        self.count();
        let done = sqlx::query_with(&sql, values)
            .execute(&mut *self.conn)
            .await
            .map_err(unavailable)?;
        Ok(done.rows_affected())
    }

    /// `(sequence, page)` rows as `stream`'s pages.
    async fn pages(
        &mut self,
        stream: StreamRef<'_>,
        sql: &str,
        values: impl IntoIterator<Item = Value>,
    ) -> Result<Vec<EventPage>, StoreError> {
        let cover = stream.to_cover();
        let mut pages = Vec::new();
        for row in self.rows(sql, values).await? {
            let sequence: i64 = row.try_get(0).map_err(unavailable)?;
            let bytes: Vec<u8> = row.try_get(1).map_err(unavailable)?;
            let wire: i64 = row.try_get(2).map_err(unavailable)?;
            pages.push(rows::page(&cover, sequence, wire, &bytes)?);
        }
        Ok(pages)
    }

    /// The stream's head as read in its edition: one past its last page,
    /// and that page's instant.
    async fn head(&mut self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        Ok(head_after(self.last(stream).await?.as_ref()))
    }

    /// The stream's last page as read in its edition, if any.
    async fn last(&mut self, stream: StreamRef<'_>) -> Result<Option<EventPage>, StoreError> {
        let mut last = self
            .pages(stream, statements::LAST, view_of(stream))
            .await?;
        Ok(last.pop())
    }

    /// Whether `stream`, an edition's, has ended (decision 14.129): its
    /// own last page is its `EditionEnded`, or a purge's tombstone right
    /// after it (a purge keeps the end; decision 14.144). Main never ends.
    async fn ended(&mut self, stream: StreamRef<'_>) -> Result<bool, StoreError> {
        if stream.edition.is_none() {
            return Ok(false);
        }
        let last = self
            .pages(stream, statements::OWN_LAST_TWO, view_of(stream))
            .await?;
        Ok(match last.as_slice() {
            [end, ..] if is_ended(end) => true,
            [closed, end] => closes(closed) && is_ended(end),
            _ => false,
        })
    }

    /// The pages `from <= sequence < to`, with the stream's head. A read to
    /// the end is one statement ([`Exec::read_to_end`]); a bounded one the
    /// range and then the head, the caller's transaction making them one
    /// moment.
    async fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        let Some(to) = to else {
            return self.read_to_end(stream, from).await;
        };
        let [aggregate, root, edition] = view_of(stream);
        let range = [
            aggregate,
            root,
            edition,
            Value::Int(statements::sequence_column(from)),
            Value::Int(statements::sequence_column(to)),
        ];
        let pages = self.pages(stream, statements::PAGES, range).await?;
        let head = self.head(stream).await?;
        Ok(Slice {
            next_sequence: head.next_sequence,
            last_recorded_at: head.last_recorded_at,
            pages,
        })
    }

    /// The pages `from <= sequence` with the stream's head, in ONE
    /// statement, so they are one moment wherever it runs: the rows from
    /// `from` and the stream's last row, which is the head's. The last row
    /// is a page of the slice only when it is at or after `from`.
    async fn read_to_end(&mut self, stream: StreamRef<'_>, from: u64) -> Result<Slice, StoreError> {
        let [aggregate, root, edition] = view_of(stream);
        let range = [
            aggregate,
            root,
            edition,
            Value::Int(statements::sequence_column(from)),
        ];
        let mut rows = self
            .pages(stream, statements::PAGES_AND_LAST, range)
            .await?;
        rows.sort_by_key(EventPage::plain_sequence);
        rows.dedup_by_key(|page| page.plain_sequence());
        let head = head_after(rows.last());
        rows.retain(|page| page.plain_sequence() >= from);
        Ok(Slice {
            next_sequence: head.next_sequence,
            last_recorded_at: head.last_recorded_at,
            pages: rows,
        })
    }

    async fn find_command(
        &mut self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        let [aggregate, root, edition] = view_of(stream);
        let id = Value::Blob(command_id.as_bytes().to_vec());
        self.pages(
            stream,
            statements::OF_COMMAND,
            [aggregate, root, edition, id],
        )
        .await
    }

    async fn covers(&mut self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.covers_by(statements::COVERS, aggregate).await
    }

    /// The covers `sql` selects in `aggregate`, as (edition, root) rows.
    async fn covers_by(&mut self, sql: &str, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        let mut covers = Vec::new();
        for row in self.rows(sql, [Value::Text(aggregate.to_string())]).await? {
            let edition: String = row.try_get(0).map_err(unavailable)?;
            let root: Vec<u8> = row.try_get(1).map_err(unavailable)?;
            covers.push(rows::cover::<SqliteDialect>(aggregate, edition, &root)?);
        }
        Ok(covers)
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        let cover = stream.to_cover();
        let rows = self
            .built(statements::snapshot_of::<SqliteDialect>(&cover))
            .await?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let bytes: Vec<u8> = row.try_get(0).map_err(unavailable)?;
        let wire: i64 = row.try_get(1).map_err(unavailable)?;
        rows::snapshot(&cover, wire, &bytes).map(Some)
    }

    /// The first sequence of `stream`'s own rows in its edition: none while
    /// it has no row of its own there.
    async fn own_first(&mut self, stream: StreamRef<'_>) -> Result<Option<i64>, StoreError> {
        let own = [
            Value::Text(stream.aggregate.to_string()),
            Value::Text(stream.edition.unwrap_or_default().to_string()),
            Value::Blob(stream.root.as_bytes().to_vec()),
        ];
        let rows = self.rows(statements::OWN_FIRST, own).await?;
        Ok(rows
            .first()
            .map(|row| row.try_get(0))
            .transpose()
            .map_err(unavailable)?
            .flatten())
    }

    /// Whether a fork of edition `name` remains: some stream holds a row
    /// of it.
    async fn edition_exists(&mut self, name: &str) -> Result<bool, StoreError> {
        let found = self
            .rows(statements::EDITION_EXISTS, [Value::Text(name.to_string())])
            .await?;
        Ok(!found.is_empty())
    }

    /// The events of a write, checked against the stream as read in its
    /// edition, nothing yet inserted: whether the stream holds rows of its
    /// own once they land.
    async fn admit(&mut self, append: Append<'_>) -> Result<bool, StoreError> {
        let Append {
            stream,
            expected,
            pages,
        } = append;
        let actual = self.head(stream).await?.next_sequence;
        let creates = pages.first().is_some_and(is_fork);
        let holds = match stream.edition {
            None if pages.iter().any(is_fork) => return Err(StoreError::EditionNameRequired),
            None => true,
            Some(_) if pages.iter().skip(1).any(is_fork) => {
                return Err(StoreError::edition_already_forked(stream))
            }
            Some(_) => {
                let forked = self.own_first(stream).await?.is_some();
                match (forked, creates) {
                    (true, true) => return Err(StoreError::edition_already_forked(stream)),
                    (true, false) if !pages.is_empty() && self.ended(stream).await? => {
                        return Err(StoreError::edition_ended(stream))
                    }
                    (false, false) if !pages.is_empty() => {
                        return Err(StoreError::edition_not_forked(stream))
                    }
                    // A fork lands at its fork sequence, its own page's
                    // sequence: its parent's head or any sequence below it
                    // (14.36, decision 14.107); a parent edition holds the
                    // stream (decision 14.142).
                    (false, true) => {
                        let parent = statements::parent(&pages[0]);
                        let parent = StreamRef {
                            edition: parent.as_deref(),
                            ..stream
                        };
                        if parent.edition.is_some() && self.own_first(parent).await?.is_none() {
                            return Err(StoreError::edition_not_forked(parent));
                        }
                        let actual = self.head(parent).await?.next_sequence;
                        if expected > actual {
                            return Err(StoreError::conflict(stream, expected, actual));
                        }
                        check_run(stream, expected, pages)?;
                        return Ok(true);
                    }
                    _ => forked,
                }
            }
        };
        if expected != actual {
            return Err(StoreError::conflict(stream, expected, actual));
        }
        check_run(stream, expected, pages)?;
        Ok(holds)
    }

    /// A step's positions on edition streams, checked: one on a stream with
    /// no row of its own (and none landing in this write) of an edition
    /// that does not exist would leave a row of it behind, so it is refused
    /// `EditionNotFound`; once the edition exists, a position lands on any
    /// stream of it, forked or not.
    async fn check_positions(
        &mut self,
        marks: &[Mark<'_>],
        landing: Option<StreamRef<'_>>,
    ) -> Result<(), StoreError> {
        for mark in marks {
            let Some(name) = mark.stream.edition else {
                continue;
            };
            if landing == Some(mark.stream) || self.own_first(mark.stream).await?.is_some() {
                continue;
            }
            if !self.edition_exists(name).await? {
                return Err(StoreError::EditionNotFound {
                    name: name.to_string(),
                });
            }
        }
        Ok(())
    }

    /// `pages`, continuing the stream from `expected`, inserted: the
    /// stream's new length. The caller has admitted them.
    async fn insert(
        &mut self,
        stream: StreamRef<'_>,
        expected: u64,
        pages: &[EventPage],
    ) -> Result<u64, StoreError> {
        if pages.is_empty() {
            return Ok(expected);
        }
        let cover = stream.to_cover();
        self.built_execute(statements::insert_pages::<SqliteDialect>(&cover, pages)?)
            .await?;
        Ok(expected + pages.len() as u64)
    }

    /// The stream part of a write: admitted, the step's positions checked
    /// against the edition they name, the pages inserted, the stream
    /// touched. The appended stream's new length.
    async fn land(&mut self, write: &Write<'_>) -> Result<Option<u64>, StoreError> {
        let admitted = match write.events {
            Some(append) => Some((append, self.admit(append).await?)),
            None => None,
        };
        let landing = admitted
            .filter(|(_, holds)| *holds)
            .map(|(append, _)| append.stream);
        self.check_positions(write.marks, landing).await?;
        let Some((append, _)) = admitted else {
            return Ok(None);
        };
        let next = (self.insert(append.stream, append.expected, append.pages)).await?;
        if !append.pages.is_empty() {
            self.touch(append.stream, false).await?;
        }
        Ok(Some(next))
    }

    /// The change feed learns `stream` was written to, or purged, in this
    /// transaction; it keeps the last [`statements::CHANGES_KEPT`].
    async fn touch(&mut self, stream: StreamRef<'_>, purged: bool) -> Result<(), StoreError> {
        let [aggregate, root, edition] = view_of(stream);
        let values = [aggregate, edition, root, Value::Int(i64::from(purged))];
        self.execute(statements::TOUCH, values).await?;
        self.execute(statements::TRIM, []).await.map(drop)
    }

    /// The feed's identity and the sequence of its last change.
    async fn feed(&mut self) -> Result<(u64, u64), StoreError> {
        let rows = self.rows(statements::FEED, []).await?;
        let row = rows.first().ok_or_else(no_data_version)?;
        let identity: i64 = row.try_get(0).map_err(unavailable)?;
        let head: i64 = row.try_get(1).map_err(unavailable)?;
        Ok((identity as u64, head as u64))
    }

    /// `owner`'s `mark`, landed only over the position it expects:
    /// refused [`StoreError::PositionMoved`] otherwise, with the position
    /// found.
    async fn put_position(&mut self, owner: &str, mark: Mark<'_>) -> Result<(), StoreError> {
        let [aggregate, root, edition] = view_of(mark.stream);
        let values = [
            aggregate,
            edition,
            root,
            Value::Text(owner.to_string()),
            Value::Int(statements::sequence_column(mark.next)),
            Value::Int(statements::sequence_column(mark.expected)),
        ];
        if self.execute(statements::PUT_POSITION, values).await? == 1 {
            return Ok(());
        }
        let key = PositionKey {
            handler: owner,
            stream: mark.stream,
        };
        let actual = self.position(key).await?;
        Err(StoreError::position_moved(
            owner,
            mark.stream,
            mark.expected,
            actual,
        ))
    }

    /// Clear `owner`'s pending entries of `ids`: how many were.
    async fn remove_letters(&mut self, keys: &[DeadLetterKey<'_>]) -> Result<u64, StoreError> {
        let mut removed = 0;
        for key in keys {
            removed += (self.execute(statements::REMOVE_DEAD_LETTER, letter_key(*key))).await?;
        }
        Ok(removed)
    }

    async fn clear_owned(&mut self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        let mut cleared = 0;
        for id in ids {
            let values = [
                Value::Blob(id.as_bytes().to_vec()),
                Value::Text(owner.to_string()),
            ];
            cleared += self.execute(statements::CLEAR, values).await?;
        }
        Ok(cleared)
    }

    async fn position(&mut self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        let [aggregate, root, edition] = view_of(key.stream);
        let values = [
            aggregate,
            edition,
            root,
            Value::Text(key.handler.to_string()),
        ];
        let rows = self.rows(statements::POSITION, values).await?;
        let next: i64 = match rows.first() {
            Some(row) => row.try_get(0).map_err(unavailable)?,
            None => 0,
        };
        Ok(next.unsigned_abs())
    }

    /// Keep `entry`, the `place`th of its write, under `at`: the stream it
    /// orders on and the sequence there ([`EventStore::write`] says which),
    /// or no stream at 0 for a write with neither events nor positions
    /// (owner ruling 2026-10-31, Q7: the outbox orders per stream, with no
    /// sequence of its own).
    async fn put_outbox(
        &mut self,
        entry: &OutboxEntry,
        at: Option<(StreamRef<'_>, u64)>,
        place: usize,
    ) -> Result<(), StoreError> {
        let ([aggregate, root, edition], sequence) = match at {
            Some((stream, sequence)) => (view_of(stream), sequence),
            None => (
                [
                    Value::Text(String::new()),
                    Value::Blob(Vec::new()),
                    Value::Text(String::new()),
                ],
                0,
            ),
        };
        let values = [
            Value::Blob(entry.id.as_bytes().to_vec()),
            Value::Text(entry.origin.clone()),
            Value::Blob(entry.message.encode_to_vec()),
            Value::MaybeText(entry.edition.clone()),
            aggregate,
            edition,
            root,
            Value::Int(i64::try_from(sequence).unwrap_or(i64::MAX)),
            Value::Int(i64::try_from(place).unwrap_or(i64::MAX)),
        ];
        self.execute(statements::PUT_OUTBOX, values).await.map(drop)
    }

    /// Keep `letter`, replacing the one kept under its key.
    async fn put_dead_letter(&mut self, letter: &DeadLetter) -> Result<(), StoreError> {
        let [aggregate, edition, root, kind, at, component] = letter_key(letter.key()?);
        let values = [
            aggregate,
            edition,
            root,
            kind,
            at,
            component,
            Value::Blob(letter.letter.encode_to_vec()),
        ];
        self.execute(statements::PUT_DEAD_LETTER, values)
            .await
            .map(drop)
    }

    /// `(at_kind, at, letter)` rows about `stream`, decoded.
    async fn dead_letters(
        &mut self,
        stream: StreamRef<'_>,
        sql: &str,
        values: impl IntoIterator<Item = Value>,
    ) -> Result<Vec<DeadLetter>, StoreError> {
        let cover = stream.to_cover();
        let mut letters = Vec::new();
        for row in self.rows(sql, values).await? {
            let kind: i64 = row.try_get(0).map_err(unavailable)?;
            let at: Vec<u8> = row.try_get(1).map_err(unavailable)?;
            let letter: Vec<u8> = row.try_get(2).map_err(unavailable)?;
            letters.push(rows::dead_letter(&cover, kind, &at, &letter)?);
        }
        Ok(letters)
    }

    /// Every letter about `stream`, in key order.
    async fn letters_of(&mut self, stream: StreamRef<'_>) -> Result<Vec<DeadLetter>, StoreError> {
        let [aggregate, root, edition] = view_of(stream);
        self.dead_letters(stream, statements::DEAD_LETTERS, [aggregate, edition, root])
            .await
    }

    /// Delete every letter about `stream`: how many.
    async fn delete_letters(&mut self, stream: StreamRef<'_>) -> Result<u64, StoreError> {
        let [aggregate, root, edition] = view_of(stream);
        self.execute(statements::DELETE_DEAD_LETTERS, [aggregate, edition, root])
            .await
    }

    /// `EndEdition` in the caller's transaction: an `EditionEnded` stamped
    /// `meta` at the head of each stream forked in edition `name` not yet
    /// ended, each touched. How many it ended.
    async fn end_edition(&mut self, name: &str, meta: &EventMeta) -> Result<u64, StoreError> {
        let streams = self
            .rows(statements::EDITION_STREAMS, [Value::Text(name.to_string())])
            .await?;
        if streams.is_empty() {
            return Err(StoreError::EditionNotFound {
                name: name.to_string(),
            });
        }
        let mut ended = 0;
        for row in streams {
            let aggregate: String = row.try_get(0).map_err(unavailable)?;
            let root: Vec<u8> = row.try_get(1).map_err(unavailable)?;
            let stream = StreamRef::in_edition(&aggregate, name, rows::stream_root(&root)?);
            let last = self.last(stream).await?;
            if last.as_ref().is_some_and(is_ended) {
                continue;
            }
            let head = head_after(last.as_ref()).next_sequence;
            self.insert(stream, head, &[edition_ended(head, meta)])
                .await?;
            self.touch(stream, false).await?;
            ended += 1;
        }
        Ok(ended)
    }
}

/// Refuse pages whose sequences do not run on from `expected`.
fn check_run(stream: StreamRef<'_>, expected: u64, pages: &[EventPage]) -> Result<(), StoreError> {
    for (due, page) in (expected..).zip(pages) {
        if page.sequence != Some(Sequence::at(due)) {
            return Err(StoreError::discontinuous(
                stream,
                due,
                page.plain_sequence(),
            ));
        }
    }
    Ok(())
}

/// The head after `last`, a stream's last page: 0 and no instant for none.
fn head_after(last: Option<&EventPage>) -> Head {
    Head {
        next_sequence: last.map_or(0, |page| page.plain_sequence() + 1),
        last_recorded_at: last
            .and_then(|page| page.meta.as_ref())
            .and_then(|meta| meta.recorded_at),
    }
}

impl EventStore for SqliteStore {
    /// One `BEGIN IMMEDIATE` transaction, begun and committed inside the
    /// call: the stream's length checked against `expected` under the write
    /// lock, its pages inserted, the
    /// positions upserted, the outbox entries it clears cleared and then its
    /// own and its dead letters kept. Nothing is held open
    /// after it returns; a failure lands nothing.
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.conn
            .settling(async {
                let Exec { mut conn, sent } = self.conn.exec().await?;
                sent.fetch_add(1, Ordering::Relaxed);
                // Committed below or rolled back: an error returned with `?`, a
                // panic, or this future dropped anywhere before the commit drops
                // `tx` uncommitted, which rolls it back before its connection goes
                // back to the pool (sqlx-core 0.8.6's `Transaction` drop and pool
                // return; the invariant is [`pool`]'s).
                let tx = conn
                    .begin_with("BEGIN IMMEDIATE")
                    .await
                    .map_err(unavailable)?;
                let mut ex = Exec { conn: tx, sent };
                write.foreign_row()?;
                let next_sequence = ex.land(&write).await?;
                for mark in write.marks {
                    ex.put_position(write.owner, *mark).await?;
                }
                // The stream the entries order on: the one the write appends to, at
                // its first sequence; for a write appending none (a policy's step),
                // its trigger's, at the triggering event's sequence, the position it
                // moves to less one (owner ruling 2026-10-31, angzarr-ports' O7).
                let at = match write.events {
                    Some(append) => Some((append.stream, append.expected)),
                    None => write
                        .marks
                        .first()
                        .map(|mark| (mark.stream, mark.next.saturating_sub(1))),
                };
                ex.clear_owned(write.owner, write.cleared).await?;
                for (place, entry) in write.outbox.iter().enumerate() {
                    ex.put_outbox(entry, at, place).await?;
                }
                for letter in write.dead_letters {
                    ex.put_dead_letter(letter).await?;
                }
                #[cfg(test)]
                self.stall.at(stall::Point::Write).await;
                ex.count();
                ex.conn.commit().await.map_err(unavailable)?;
                self.signal.notify();
                Ok(Written { next_sequence })
            })
            .await
    }

    /// One statement when the read runs to the end ([`Exec::read_to_end`]),
    /// whatever `from`; otherwise the range and the head in one read
    /// transaction, so they are one moment.
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.conn
            .settling(async {
                let mut ex = self.conn.exec().await?;
                if to.is_none() {
                    return ex.read_to_end(stream, from).await;
                }
                ex.count();
                let tx = ex.conn.begin().await.map_err(unavailable)?;
                let mut moment = Exec {
                    conn: tx,
                    sent: ex.sent,
                };
                let slice = moment.read(stream, from, to).await?;
                #[cfg(test)]
                self.stall.at(stall::Point::Read).await;
                moment.count();
                moment.conn.commit().await.map_err(unavailable)?;
                Ok(slice)
            })
            .await
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        self.conn
            .settling(async { self.conn.exec().await?.head(stream).await })
            .await
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.conn
            .settling(async {
                self.conn
                    .exec()
                    .await?
                    .find_command(stream, command_id)
                    .await
            })
            .await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.conn
            .settling(async { self.conn.exec().await?.covers(aggregate).await })
            .await
    }
}

impl SnapshotStore for SqliteStore {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.conn
            .settling(async { self.conn.exec().await?.read_snapshot(stream).await })
            .await
    }

    async fn write_snapshot(
        &self,
        stream: StreamRef<'_>,
        snapshot: &Snapshot,
    ) -> Result<(), StoreError> {
        self.conn
            .settling(async {
                let cover = stream.to_cover();
                let written = self
                    .conn
                    .exec()
                    .await?
                    .built_execute(statements::upsert_snapshot::<SqliteDialect>(
                        &cover, snapshot,
                    )?)
                    .await
                    .map(drop);
                self.pushed(written)
            })
            .await
    }
}

impl PositionStore for SqliteStore {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        self.conn
            .settling(async { self.conn.exec().await?.position(key).await })
            .await
    }
}

#[cfg(feature = "purge")]
impl angzarr_ports::Purge for SqliteStore {
    /// One `BEGIN IMMEDIATE` transaction, as a write's: a purge lands wholly
    /// before or wholly after any write, or not at all. The stream's head
    /// is checked against `expected` inside it, under the write lock
    /// (14.43), so a write landing between the caller's read and the purge
    /// is caught; a refusal rolls back, deleting nothing.
    async fn purge(&self, stream: StreamRef<'_>, expected: u64) -> Result<u64, StoreError> {
        self.conn
            .settling(async {
                let Exec { mut conn, sent } = self.conn.exec().await?;
                sent.fetch_add(1, Ordering::Relaxed);
                let tx = conn
                    .begin_with("BEGIN IMMEDIATE")
                    .await
                    .map_err(unavailable)?;
                let mut ex = Exec { conn: tx, sent };
                let last = ex.last(stream).await?;
                let actual = head_after(last.as_ref()).next_sequence;
                if actual != expected {
                    return Err(StoreError::conflict(stream, expected, actual));
                }
                let cover = stream.to_cover();
                // The stream is kept, main's or an edition's: the events after its
                // last tombstone are deleted (an edition's fork stays, it is what
                // makes the edition, and so does an ended stream's end, its last
                // page, which keeps it ended: decision 14.144) and a tombstone
                // follows them, if there were any, at the head as the stream reads. The tombstone is inserted
                // first, where the stream runs on (migration 0010's trigger takes a
                // row nowhere else), then the events below it are deleted: a stream
                // is dense from 0 or from its latest tombstone, so it holds events
                // after `from` exactly when its head is past `from`.
                let own = match stream.edition {
                    None => Some(-1),
                    Some(_) => ex.own_first(stream).await?,
                };
                let deleted = match own {
                    None => 0,
                    Some(fork) => {
                        let mut from = u64::try_from(fork + 1).unwrap_or(0);
                        let [aggregate, root, edition] = view_of(stream);
                        let candidates = ex
                            .pages(
                                stream,
                                statements::TOMBSTONE_CANDIDATES,
                                [
                                    aggregate,
                                    root,
                                    edition,
                                    Value::Blob(tombstone::StreamClosed::type_url().into_bytes()),
                                ],
                            )
                            .await?;
                        if let Some(last) = candidates.iter().find(|page| tombstone::is(page)) {
                            from = from.max(last.plain_sequence() + 1);
                        }
                        let end = match &last {
                            Some(page) if is_ended(page) => actual - 1,
                            _ => actual,
                        };
                        if end <= from {
                            0
                        } else {
                            let closed = [tombstone::page(actual)];
                            ex.built_execute(statements::insert_pages::<SqliteDialect>(
                                &cover, &closed,
                            )?)
                            .await?;
                            ex.built_execute(statements::delete_events_between::<SqliteDialect>(
                                &cover, from, end,
                            ))
                            .await?
                        }
                    }
                };
                ex.built_execute(statements::delete_snapshot::<SqliteDialect>(&cover))
                    .await?;
                // The positions on it stay: they are its drivers' record of what
                // their handlers processed, which a purge never touches (14.68).
                ex.delete_letters(stream).await?;
                if deleted > 0 {
                    ex.touch(stream, true).await?;
                }
                #[cfg(test)]
                self.stall.at(stall::Point::Purge).await;
                ex.count();
                ex.conn.commit().await.map_err(unavailable)?;
                self.signal.notify();
                Ok(deleted)
            })
            .await
    }
}

/// Reads are one statement each; a drain is one `BEGIN IMMEDIATE`
/// transaction, as a write's, so what it answers is what it removed.
impl DeadLetterStore for SqliteStore {
    async fn dead_letters(&self, stream: StreamRef<'_>) -> Result<Vec<DeadLetter>, StoreError> {
        self.conn
            .settling(async { self.conn.exec().await?.letters_of(stream).await })
            .await
    }

    async fn dead_letter(&self, key: DeadLetterKey<'_>) -> Result<Option<DeadLetter>, StoreError> {
        self.conn
            .settling(async {
                let mut ex = self.conn.exec().await?;
                let found = ex
                    .dead_letters(key.stream, statements::DEAD_LETTER, letter_key(key))
                    .await?;
                Ok(found.into_iter().next())
            })
            .await
    }

    async fn dead_lettered(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.conn
            .settling(async {
                self.conn
                    .exec()
                    .await?
                    .covers_by(statements::DEAD_LETTERED, aggregate)
                    .await
            })
            .await
    }

    async fn drain_dead_letters(
        &self,
        stream: StreamRef<'_>,
    ) -> Result<Vec<DeadLetter>, StoreError> {
        self.conn
            .settling(async {
                let Exec { mut conn, sent } = self.conn.exec().await?;
                sent.fetch_add(1, Ordering::Relaxed);
                let tx = conn
                    .begin_with("BEGIN IMMEDIATE")
                    .await
                    .map_err(unavailable)?;
                let mut ex = Exec { conn: tx, sent };
                let drained = ex.letters_of(stream).await?;
                ex.delete_letters(stream).await?;
                ex.count();
                ex.conn.commit().await.map_err(unavailable)?;
                self.signal.notify();
                Ok(drained)
            })
            .await
    }

    async fn remove_dead_letters(&self, keys: &[DeadLetterKey<'_>]) -> Result<u64, StoreError> {
        self.conn
            .settling(async {
                let mut ex = self.conn.exec().await?;
                let removed = ex.remove_letters(keys).await?;
                drop(ex);
                self.pushed(Ok(removed))
            })
            .await
    }
}

impl Editions for SqliteStore {
    /// One read: every edition stream's first row, its fork, grouped by
    /// edition (`events_of_editions` holds just those rows).
    async fn list_editions(&self) -> Result<Vec<EditionSummary>, StoreError> {
        self.conn
            .settling(async {
                let rows = self
                    .conn
                    .exec()
                    .await?
                    .rows(statements::LIST_EDITIONS, [])
                    .await?;
                let mut editions: Vec<EditionSummary> = Vec::new();
                for row in rows {
                    let name: String = row.try_get(0).map_err(unavailable)?;
                    let aggregate: String = row.try_get(1).map_err(unavailable)?;
                    let root: Vec<u8> = row.try_get(2).map_err(unavailable)?;
                    let fork: i64 = row.try_get(3).map_err(unavailable)?;
                    let fork = EventRef {
                        stream: Some(rows::cover::<SqliteDialect>(
                            &aggregate,
                            name.clone(),
                            &root,
                        )?),
                        sequence: Some(Sequence::at(fork.unsigned_abs())),
                    };
                    match editions.last_mut() {
                        Some(last) if last.name == name => last.forks.push(fork),
                        _ => editions.push(EditionSummary {
                            name,
                            forks: vec![fork],
                        }),
                    }
                }
                Ok(editions)
            })
            .await
    }

    /// One `BEGIN IMMEDIATE` transaction, as a write's: every stream of the
    /// edition ends together, or none does. Main is never touched.
    async fn end_edition(&self, name: &str, meta: &EventMeta) -> Result<u64, StoreError> {
        self.conn
            .settling(async {
                if name.is_empty() {
                    return Err(StoreError::EditionNameRequired);
                }
                let Exec { mut conn, sent } = self.conn.exec().await?;
                sent.fetch_add(1, Ordering::Relaxed);
                let tx = conn
                    .begin_with("BEGIN IMMEDIATE")
                    .await
                    .map_err(unavailable)?;
                let mut ex = Exec { conn: tx, sent };
                let ended = ex.end_edition(name, meta).await?;
                ex.count();
                ex.conn.commit().await.map_err(unavailable)?;
                self.signal.notify();
                Ok(ended)
            })
            .await
    }
}

/// `(id, origin, message, edition)` rows as outbox entries.
fn outbox_entries(rows: Vec<SqliteRow>) -> Result<Vec<OutboxEntry>, StoreError> {
    let mut entries = Vec::new();
    for row in rows {
        let id: Vec<u8> = row.try_get(0).map_err(unavailable)?;
        let message: Vec<u8> = row.try_get(2).map_err(unavailable)?;
        entries.push(OutboxEntry {
            id: rows::stream_root(&id)?,
            origin: row.try_get(1).map_err(unavailable)?,
            message: prost_types::Any::decode(message.as_slice())
                .map_err(|e| StoreError::Unavailable(undecodable(e)))?,
            edition: row.try_get(3).map_err(unavailable)?,
        });
    }
    Ok(entries)
}

impl Outbox for SqliteStore {
    async fn pending(&self, limit: usize) -> Result<Vec<OutboxEntry>, StoreError> {
        self.conn
            .settling(async {
                let limit = i64::try_from(limit).unwrap_or(i64::MAX);
                let rows = self
                    .conn
                    .exec()
                    .await?
                    .rows(statements::PENDING, [Value::Int(limit)])
                    .await?;
                outbox_entries(rows)
            })
            .await
    }

    async fn clear(&self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        self.conn
            .settling(async {
                let mut ex = self.conn.exec().await?;
                let cleared = ex.clear_owned(owner, ids).await?;
                drop(ex);
                self.pushed(Ok(cleared))
            })
            .await
    }
}

impl ReadStore for SqliteStore {
    type Reads<'s> = SqliteRead<'s>;

    /// A deferred `BEGIN`, which takes no lock, and a first read at once:
    /// under WAL a read transaction's moment is its first read's. It runs
    /// on a store opened by [`open_existing`](SqliteStore::open_existing),
    /// and waits on no writer.
    ///
    /// A store on a file reads on a read-only connection of the unit's own,
    /// so the handle goes on serving writes and reads while the unit is
    /// open, and the unit keeps the moment it began. A store in memory has
    /// one connection, since a second would be another database, and no
    /// snapshot a writer could not disturb: its unit holds that connection,
    /// and the handle serves nothing else until the unit is dropped (a call
    /// waiting for it gives up after [`BUSY_TIMEOUT`]).
    async fn begin_read(&self) -> Result<SqliteRead<'_>, StoreError> {
        let conn = match &self.path {
            Some(path) => {
                #[cfg(test)]
                self.conn.unit_opens.fetch_add(1, Ordering::Relaxed);
                ReadConn::Own(Box::new(crate::migrations::reading(path).await?))
            }
            None => ReadConn::Pooled(self.conn.acquire().await?),
        };
        let mut ex = Exec {
            conn,
            sent: &self.conn.sent,
        };
        ex.count();
        <Sqlite as Database>::TransactionManager::begin(&mut ex.conn, None)
            .await
            .map_err(unavailable)?;
        let mut unit = SqliteRead { ex };
        // Any read fixes the moment; this one reads only the schema.
        unit.ex.count();
        empty(&mut unit.ex.conn).await?;
        Ok(unit)
    }
}

/// The connection a read unit reads on.
enum ReadConn {
    /// One of its own, closed when the unit ends.
    Own(Box<SqliteConnection>),
    /// The store's one connection in memory, held until the unit is
    /// dropped, then given back to the pool (rolled back, see [`pool`]).
    Pooled(PoolConnection<Sqlite>),
    /// The unit's own connection, already closed: only its end is left.
    Closed,
}

impl std::ops::Deref for ReadConn {
    type Target = SqliteConnection;

    fn deref(&self) -> &SqliteConnection {
        match self {
            ReadConn::Own(conn) => conn,
            ReadConn::Pooled(conn) => conn,
            ReadConn::Closed => unreachable!("a unit's connection is closed only as it ends"),
        }
    }
}

impl DerefMut for ReadConn {
    fn deref_mut(&mut self) -> &mut SqliteConnection {
        match self {
            ReadConn::Own(conn) => conn,
            ReadConn::Pooled(conn) => conn,
            ReadConn::Closed => unreachable!("a unit's connection is closed only as it ends"),
        }
    }
}

/// A read-only unit: one SQLite read transaction, seeing the database as
/// it began. Dropped, it ends, having written nothing, and its own
/// connection (if it has one) is closed by then.
pub struct SqliteRead<'s> {
    ex: Exec<'s, ReadConn>,
}

impl Drop for SqliteRead<'_> {
    /// The unit's own connection is closed here and waited for, not left to
    /// its driver's thread. SQLite removes a WAL only at the last close of
    /// the file, and only a writing connection's close does: a read-only
    /// connection that closes after the store's writer closes last, leaves
    /// the log behind with no connection holding the file, and the store's
    /// `close` returned already. Ending the unit is therefore ordered before
    /// anything that follows it, the store's close among them. The wait is
    /// the driver thread's answer to its shutdown, which the rollback queued
    /// before it has run, so it holds no lock and needs no runtime.
    fn drop(&mut self) {
        <Sqlite as Database>::TransactionManager::start_rollback(&mut self.ex.conn);
        if let ReadConn::Own(conn) = std::mem::replace(&mut self.ex.conn, ReadConn::Closed) {
            // The unit wrote nothing and its end has no one to tell: a
            // connection that fails to close is gone all the same.
            let _ = futures_executor::block_on(conn.close());
        }
    }
}

impl SqliteRead<'_> {
    /// `stream`, refused if its edition does not exist (no fork of it
    /// anywhere, as of the unit's moment): `UnknownEdition`.
    async fn known(&mut self, stream: StreamRef<'_>) -> Result<(), StoreError> {
        match stream.edition {
            Some(name) if !self.ex.edition_exists(name).await? => {
                Err(StoreError::unknown_edition(stream))
            }
            _ => Ok(()),
        }
    }
}

impl ReadUnit for SqliteRead<'_> {
    async fn covers(&mut self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.ex.covers(aggregate).await
    }

    async fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.known(stream).await?;
        self.ex.read(stream, from, to).await
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        self.known(stream).await?;
        self.ex.read_snapshot(stream).await
    }
}

impl CommitNotify for SqliteStore {
    /// Every commit through any handle on this file in this process (or,
    /// in memory, through this handle): a write, a snapshot, a purge, a
    /// dead letter drained or removed, an outbox entry cleared. A commit
    /// from another process does not reach it: the change token
    /// ([`Watch`]) sees those.
    fn next_commit(&self) -> CommitWait {
        self.signal.wait()
    }
}

impl Changes for SqliteStore {
    /// The feed kept in the database, in the transactions of the commits it
    /// tells of: it survives a reopen and is the same to every process.
    async fn changes_cursor(&self) -> Result<ChangeCursor, StoreError> {
        self.conn
            .settling(async {
                let (identity, head) = self.conn.exec().await?.feed().await?;
                Ok(ChangeCursor::at(identity, head))
            })
            .await
    }

    async fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> Result<Changed, StoreError> {
        self.conn
            .settling(async {
                let mut ex = self.conn.exec().await?;
                let (identity, head) = ex.feed().await?;
                let floor = head.saturating_sub(statements::CHANGES_KEPT as u64);
                let at = match since.parts() {
                    Some((same, position))
                        if same == identity && (floor..=head).contains(&position) =>
                    {
                        position
                    }
                    _ => {
                        return Ok(Changed::Overflow {
                            next: ChangeCursor::at(identity, head),
                        })
                    }
                };
                let taken = ex
                    .rows(
                        statements::CHANGES_AFTER,
                        [
                            Value::Int(at as i64),
                            Value::Int(i64::try_from(limit.max(1)).unwrap_or(i64::MAX)),
                        ],
                    )
                    .await?;
                let mut next = at;
                let mut changes: Vec<StreamChange> = Vec::new();
                for row in taken {
                    let seq: i64 = row.try_get(0).map_err(unavailable)?;
                    let aggregate: String = row.try_get(1).map_err(unavailable)?;
                    let edition: String = row.try_get(2).map_err(unavailable)?;
                    let root: Vec<u8> = row.try_get(3).map_err(unavailable)?;
                    let purged: i64 = row.try_get(4).map_err(unavailable)?;
                    next = seq as u64;
                    let stream = rows::cover::<SqliteDialect>(&aggregate, edition, &root)?;
                    match changes.iter_mut().find(|change| change.stream == stream) {
                        Some(seen) => seen.purged |= purged != 0,
                        None => changes.push(StreamChange {
                            stream,
                            head: 0,
                            purged: purged != 0,
                        }),
                    }
                }
                for change in &mut changes {
                    change.head = ex
                        .head(StreamRef::try_from(&change.stream)?)
                        .await?
                        .next_sequence;
                }
                Ok(Changed::Streams {
                    changes,
                    next: ChangeCursor::at(identity, next),
                })
            })
            .await
    }
}

impl Watch for SqliteStore {
    /// The watch connection's `PRAGMA data_version` and its
    /// `total_changes()`, read in one statement: `data_version` changes
    /// when another connection commits, `total_changes()` with this one's
    /// own. Neither alone sees every commit; together they do. Both are the
    /// connection's own counts, so every token is read on the one
    /// connection: a store on a file reads them on a connection kept for
    /// nothing else (it never writes, so every commit, through the pool's
    /// connections, another handle's or another process's, is another
    /// connection's and moves `data_version`); a store in memory on its one
    /// connection, where its own commits move `total_changes()`. That
    /// connection is never replaced. It reads no table, takes no
    /// write lock, and runs on a store opened by
    /// [`open_existing`](SqliteStore::open_existing).
    async fn change_token(&self) -> Result<ChangeToken, StoreError> {
        self.conn
            .settling(async {
                let mut watch = Exec {
                    conn: self.conn.watching().await?,
                    sent: &self.conn.sent,
                };
                let rows = watch.rows(statements::CHANGE_TOKEN, []).await?;
                let row = rows.first().ok_or_else(no_data_version)?;
                let version: i64 = row.try_get(0).map_err(unavailable)?;
                let changes: i64 = row.try_get(1).map_err(unavailable)?;
                // Their bits as they are: a token is only compared for equality.
                Ok(ChangeToken::new([version as u64, changes as u64]))
            })
            .await
    }
}

impl ReadUntilTime for SqliteStore {
    /// The prefix recorded at or before `until`, and the stream's head, in
    /// one read transaction.
    async fn read_until_time(
        &self,
        stream: StreamRef<'_>,
        until: &Timestamp,
    ) -> Result<Slice, StoreError> {
        self.conn
            .settling(async {
                let mut ex = self.conn.exec().await?;
                ex.count();
                let tx = ex.conn.begin().await.map_err(unavailable)?;
                let mut moment = Exec {
                    conn: tx,
                    sent: ex.sent,
                };
                let [aggregate, root, edition] = view_of(stream);
                let by = Value::Int(statements::instant_column(until));
                let pages = moment
                    .pages(stream, statements::UNTIL, [aggregate, root, edition, by])
                    .await?;
                let head = moment.head(stream).await?;
                moment.count();
                moment.conn.commit().await.map_err(unavailable)?;
                Ok(Slice {
                    next_sequence: head.next_sequence,
                    last_recorded_at: head.last_recorded_at,
                    pages,
                })
            })
            .await
    }
}

impl ReadByCorrelation for SqliteStore {
    /// Every stream holding an event of the correlation in main or in the
    /// edition, each read as `read` reads it in the edition, in one read
    /// transaction: those with pages of it, one book each.
    async fn read_by_correlation(
        &self,
        aggregate: Option<&str>,
        edition: Option<&str>,
        correlation_id: Uuid,
    ) -> Result<Vec<EventBook>, StoreError> {
        self.conn
            .settling(async {
                let mut ex = self.conn.exec().await?;
                ex.count();
                let tx = ex.conn.begin().await.map_err(unavailable)?;
                let mut moment = Exec {
                    conn: tx,
                    sent: ex.sent,
                };
                let correlation = || Value::Blob(correlation_id.as_bytes().to_vec());
                let candidates = moment
                    .rows(
                        statements::CORRELATED_STREAMS,
                        [
                            correlation(),
                            Value::MaybeText(aggregate.map(str::to_string)),
                        ],
                    )
                    .await?;
                let mut books = Vec::new();
                for row in candidates {
                    let stream_aggregate: String = row.try_get(0).map_err(unavailable)?;
                    let root: Vec<u8> = row.try_get(1).map_err(unavailable)?;
                    let stream = StreamRef {
                        aggregate: &stream_aggregate,
                        edition,
                        root: rows::stream_root(&root)?,
                    };
                    let [d, r, e] = view_of(stream);
                    let pages = moment
                        .pages(stream, statements::OF_CORRELATION, [d, r, e, correlation()])
                        .await?;
                    if pages.is_empty() {
                        continue;
                    }
                    let head = moment.head(stream).await?;
                    books.push(EventBook {
                        cover: Some(stream.to_cover()),
                        pages,
                        snapshot: None,
                        next_sequence: Some(Sequence::at(head.next_sequence)),
                    });
                }
                moment.count();
                moment.conn.commit().await.map_err(unavailable)?;
                Ok(books)
            })
            .await
    }
}

impl ListStreams for SqliteStore {
    /// One aggregate's: its covers. Every aggregate's: one statement over every
    /// stream.
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<Cover>, StoreError> {
        self.conn
            .settling(async {
                let mut exec = self.conn.exec().await?;
                if let Some(aggregate) = aggregate {
                    return exec.covers(aggregate).await;
                }
                let rows = exec.rows(statements::ALL_STREAMS, []).await?;
                let mut covers = Vec::new();
                for row in rows {
                    let aggregate: String = row.try_get(0).map_err(unavailable)?;
                    let edition: String = row.try_get(1).map_err(unavailable)?;
                    let root: Vec<u8> = row.try_get(2).map_err(unavailable)?;
                    covers.push(rows::cover::<SqliteDialect>(&aggregate, edition, &root)?);
                }
                Ok(covers)
            })
            .await
    }
}

impl Processed for SqliteStore {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.conn
            .settling(async {
                let rows = self
                    .conn
                    .exec()
                    .await?
                    .rows(
                        statements::HANDLER_POSITIONS,
                        [Value::Text(handler.to_string())],
                    )
                    .await?;
                let mut positions = Vec::new();
                for row in rows {
                    let aggregate: String = row.try_get(0).map_err(unavailable)?;
                    let edition: String = row.try_get(1).map_err(unavailable)?;
                    let root: Vec<u8> = row.try_get(2).map_err(unavailable)?;
                    let next: i64 = row.try_get(3).map_err(unavailable)?;
                    let cover = rows::cover::<SqliteDialect>(&aggregate, edition, &root)?;
                    positions.push((cover, next.unsigned_abs()));
                }
                Ok(positions)
            })
            .await
    }
}

/// A stream as its rows key it: aggregate, the edition column (`''` for
/// main) and the root's bytes. Its order is `StreamRef`'s: by aggregate, then
/// main first, then each edition by name, then root.
type StoredKey = (String, String, Vec<u8>);

/// A row's stream: its key, from its first three columns, and its cover.
fn stored_stream(row: &SqliteRow) -> Result<(StoredKey, Cover), StoreError> {
    let aggregate: String = row.try_get(0).map_err(unavailable)?;
    let edition: String = row.try_get(1).map_err(unavailable)?;
    let root: Vec<u8> = row.try_get(2).map_err(unavailable)?;
    let cover = rows::cover::<SqliteDialect>(&aggregate, edition.clone(), &root)?;
    Ok(((aggregate, edition, root), cover))
}

/// Each stream's export rows, gathered table by table: a stream's pages
/// first, then its snapshot, its positions and its letters, as the tables
/// are read in that order.
#[derive(Default)]
struct Gathered(BTreeMap<StoredKey, Vec<ExportRow>>);

impl Gathered {
    /// Add one row of each of `rows`, its stream from its first columns
    /// and the rest made by `make`.
    fn add(
        &mut self,
        rows: Vec<SqliteRow>,
        make: impl Fn(Cover, &SqliteRow) -> Result<ExportRow, StoreError>,
    ) -> Result<(), StoreError> {
        for row in rows {
            let (key, cover) = stored_stream(&row)?;
            let exported = make(cover, &row)?;
            self.0.entry(key).or_default().push(exported);
        }
        Ok(())
    }
}

impl Export for SqliteStore {
    fn backend(&self) -> &str {
        env!("CARGO_PKG_NAME")
    }

    /// Every table's rows in one read transaction, a deferred `BEGIN`
    /// (under WAL its moment is its first read's, and it waits on no
    /// writer), so on a store opened by
    /// [`open_existing`](SqliteStore::open_existing) too; gathered by
    /// stream in the key's order, then the pending outbox. Pages,
    /// snapshots and letters are given as their columns hold them.
    async fn export(&self) -> Result<Vec<ExportRow>, StoreError> {
        self.conn
            .settling(async {
                let mut ex = self.conn.exec().await?;
                ex.count();
                let tx = ex.conn.begin().await.map_err(unavailable)?;
                let mut moment = Exec {
                    conn: tx,
                    sent: ex.sent,
                };
                let mut gathered = Gathered::default();
                let pages = moment.rows(statements::EXPORT_PAGES, []).await?;
                gathered.add(pages, |stream, row| {
                    let sequence: i64 = row.try_get(3).map_err(unavailable)?;
                    let wire: i64 = row.try_get(5).map_err(unavailable)?;
                    let stored: Vec<u8> = row.try_get(4).map_err(unavailable)?;
                    Ok(ExportRow::Page {
                        stored: rows::current_page(&stream, sequence, wire, stored)?,
                        stream,
                        sequence: sequence.unsigned_abs(),
                    })
                })?;
                let snapshots = moment.rows(statements::EXPORT_SNAPSHOTS, []).await?;
                gathered.add(snapshots, |stream, row| {
                    let wire: i64 = row.try_get(4).map_err(unavailable)?;
                    let stored: Vec<u8> = row.try_get(3).map_err(unavailable)?;
                    Ok(ExportRow::Snapshot {
                        stored: rows::current_snapshot(&stream, wire, stored)?,
                        stream,
                    })
                })?;
                let positions = moment.rows(statements::EXPORT_POSITIONS, []).await?;
                gathered.add(positions, |stream, row| {
                    let next: i64 = row.try_get(4).map_err(unavailable)?;
                    Ok(ExportRow::Position {
                        stream,
                        handler: row.try_get(3).map_err(unavailable)?,
                        next: next.unsigned_abs(),
                    })
                })?;
                let letters = moment.rows(statements::EXPORT_DEAD_LETTERS, []).await?;
                gathered.add(letters, |stream, row| {
                    let kind: i64 = row.try_get(3).map_err(unavailable)?;
                    let at: Vec<u8> = row.try_get(4).map_err(unavailable)?;
                    Ok(ExportRow::DeadLetter {
                        at: rows::letter_place(&stream, kind, &at)?,
                        stream,
                        component: row.try_get(5).map_err(unavailable)?,
                        stored: row.try_get(6).map_err(unavailable)?,
                    })
                })?;
                let pending = moment
                    .rows(statements::PENDING, [Value::Int(i64::MAX)])
                    .await?;
                let outbox = outbox_entries(pending)?;
                moment.count();
                moment.conn.commit().await.map_err(unavailable)?;
                let mut rows: Vec<ExportRow> = gathered.0.into_values().flatten().collect();
                rows.extend(outbox.into_iter().map(ExportRow::Outbox));
                Ok(rows)
            })
            .await
    }
}

#[cfg(test)]
#[path = "sqlite.test.rs"]
mod tests;

#[cfg(test)]
#[path = "editions.test.rs"]
mod editions_tests;

#[cfg(test)]
#[path = "reads_engine.test.rs"]
mod reads_engine_tests;

#[cfg(test)]
#[path = "contiguity.test.rs"]
mod contiguity_tests;

#[cfg(test)]
#[path = "concurrency.test.rs"]
mod concurrency_tests;

#[cfg(test)]
#[path = "held.test.rs"]
mod held_tests;
