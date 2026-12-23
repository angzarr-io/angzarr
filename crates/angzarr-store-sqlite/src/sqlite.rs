//! SQLite: the shared statements rendered by sea-query's SQLite builder and
//! run on sqlx, over the connections the host handed it
//! ([`SqliteStore::over`]) until its close (one connection for a store in memory; see `Conn`), read units on
//! a file reading on read-only ones of their own; the schema created by
//! `migrations/sqlite/`.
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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::angzarr_proto::v1::{
    Cover, EditionSummary, EventBook, EventMeta, EventPage, EventRef, Sequence, Snapshot,
};
use angzarr_ports::angzarr_proto::wire::{self, WireVersion};
use angzarr_ports::import::ImportPlan;
#[cfg(feature = "purge")]
use angzarr_ports::tombstone;
use angzarr_ports::{
    edition_ended, is_ended, is_fork, Append, ChangeCursor, ChangeToken, Changed, Changes,
    CommitNotify, CommitSignal, CommitWait, DeadLetter, DeadLetterKey, DeadLetterStore, Editions,
    EventStore, Export, ExportRow, FeedCursors, FeedParkMark, Follower, Head, Import, ImportRow,
    Imported, KeptLetter, LetterCounts, LetterId, ListStreams, Mark, Outbox, OutboxEntry, ParkMark,
    Position, PositionKey, PositionStore, Processed, ReactorState, ReadByCorrelation, ReadStore,
    ReadUnit, ReadUntilTime, Replay, ReplayOutcome, RuntimeStore, Slice, SnapshotStore, StateWrite,
    StoreError, StreamChange, StreamRef, Suspension, Touched, Unlanded, Uuid, Waiting, Watch,
    WireStamp, Write, Written,
};
use angzarr_ports::{BoxFuture, LockHeld, WriteLockHook};
use prost::Message;
use prost_types::Timestamp;
use sea_query::{Condition, SelectStatement};
use sea_query_sqlx::SqlxBinder;
use sqlx::migrate::Migrator;
use sqlx::sqlite::{SqliteConnection, SqlitePool, SqliteRow};
use sqlx::{Connection, Database, Row, Sqlite, Transaction};
use sqlx_core::transaction::TransactionManager;

use crate::connections::{Held, SqliteConnections};
use crate::error::{
    another_store, bad_identity, damaged, no_data_version, unavailable, undecodable, Damage,
    SqlError,
};
use crate::returns::{HandOver, Taken};
use crate::schema::{ReactorStates, Snapshots};
use crate::statements::StoredKey;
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

/// How long a connection waits on another's lock before failing, unless
/// the host says ([`Settings::busy_timeout`](crate::connect::Settings)):
/// SQLite's busy timeout. Readers wait on no one (WAL), so only writers queue, and a
/// unit of work holds the lock for milliseconds; five seconds outlasts a
/// queue of many processes' units, and is short enough that a lock held by
/// something stuck surfaces as an error rather than a hang.
pub const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// A store in one SQLite database: a handle over the connections the host
/// gave it ([`SqliteConnections`]), and the build's migrations.
pub struct SqliteStore {
    conn: Conn,
    migrator: &'static Migrator,
    /// Its name in the runtime's readiness ([`EventStore::name`]).
    name: String,
    /// What a call's transaction tells as it reaches its [`Point`], between
    /// its `BEGIN` and its `COMMIT`, and waits on: none of the store's own.
    pub(crate) midway: Option<Arc<dyn Midway>>,
}

/// A handle's connections, the host's ([`SqliteConnections`]), so no call
/// and no read unit opens one; with the count of statements this handle
/// sent through them.
///
/// Nothing of the handle's own orders writes: SQLite's write lock does (a
/// write is `BEGIN IMMEDIATE`, waiting [`BUSY_TIMEOUT`] for its turn), the
/// expected sequence is checked under it, and migration 0010's trigger
/// refuses any row that does not continue its stream.
pub(crate) struct Conn {
    held: SqliteConnections,
    sent: AtomicU64,
    /// How a failed transaction's connection is taken out of it: the
    /// store's own [`Statement`], unless a test fails it.
    pub(crate) rollback: Arc<dyn Rollback>,
}

impl Conn {
    /// A connection of the calls' pool, outside any transaction, with the
    /// count its statements are added to.
    async fn exec(&self) -> Result<Exec<'_, Taken>, StoreError> {
        Ok(Exec {
            conn: self.acquire().await?,
            sent: &self.sent,
            touched: Vec::new(),
        })
    }

    /// `body` in one `BEGIN IMMEDIATE` transaction on a connection of the
    /// calls' pool, committed once it succeeds and the commit then handed,
    /// with the streams it touched ([`Exec::touched`]), to the followers of
    /// every store over these connections: every commit a follower hears of
    /// is made here. This future dropped while its `COMMIT` runs, the
    /// connection tells them ([`HandOver`]). Rolled back however else it
    /// ends: an error returned, by an explicit `ROLLBACK` before the call
    /// answers ([`Conn::rolled_back`]); a panic, or this future dropped
    /// anywhere before the commit, by dropping the
    /// transaction uncommitted, which rolls it back before its connection
    /// goes back to the pool (sqlx-core 0.9.1's `Transaction` drop and pool
    /// return; the invariant is [`pool`]'s).
    async fn written<T>(
        &self,
        body: impl AsyncFnOnce(&mut Exec<'_, Transaction<'_, Sqlite>>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        self.written_hooked(None, body).await
    }

    /// [`Conn::written`], `hook` told while the transaction holds the
    /// write lock: from its `BEGIN IMMEDIATE` answered until its `COMMIT`
    /// answered, or until it ends however else it ends ([`LockHeld`]).
    async fn written_hooked<T>(
        &self,
        hook: Option<&dyn WriteLockHook>,
        body: impl AsyncFnOnce(&mut Exec<'_, Transaction<'_, Sqlite>>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        self.written_on(&mut self.acquire().await?, hook, body)
            .await
    }

    /// [`Conn::written_hooked`] on `conn`, one of the calls' pool.
    async fn written_on<T>(
        &self,
        conn: &mut Taken,
        hook: Option<&dyn WriteLockHook>,
        body: impl AsyncFnOnce(&mut Exec<'_, Transaction<'_, Sqlite>>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        self.sent.fetch_add(1, Ordering::Relaxed);
        let (running, hand_over) = conn.committing();
        let tx = running
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(unavailable)?;
        let held = LockHeld::taken(hook);
        let signal = &self.held.held().signal;
        let ending = |touched| {
            *hand_over = Some(HandOver {
                signal: signal.clone(),
                touched,
            });
        };
        let done = self.committed(tx, body, ending).await;
        let hand_over = conn.committing().1.take();
        let done = self.ended(conn, done).await;
        drop(held);
        let done = done?;
        if let Some(hand_over) = hand_over {
            hand_over.tell();
        }
        Ok(done)
    }

    /// [`Conn::written`], and no byte of what it deleted left in the
    /// database's files: deleted with `secure_delete` on, whoever made the
    /// connection, then the write-ahead log, which holds the frames that
    /// first wrote it, moved into the file and cut to nothing.
    ///
    /// The log is emptied without waiting. A reader, a writer or another
    /// checkpoint stops it, and SQLite would hold every writer off for the
    /// busy timeout meanwhile, so it is tried once, on a connection waiting
    /// on no lock. Stopped, or failed, it is left to the next such write,
    /// one that deletes nothing included, or to the close: the write has
    /// landed and no read sees what it deleted, so that is its answer.
    #[cfg(feature = "purge")]
    async fn erased<T>(
        &self,
        body: impl AsyncFnOnce(&mut Exec<'_, Transaction<'_, Sqlite>>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let mut conn = self.acquire().await?;
        self.sent.fetch_add(1, Ordering::Relaxed);
        sqlx::query("PRAGMA secure_delete = ON")
            .execute(&mut *conn)
            .await
            .map_err(unavailable)?;
        let done = self.written_on(&mut conn, None, body).await?;
        let _ = self.log_emptied(&mut conn).await;
        Ok(done)
    }

    /// The write-ahead log emptied on `conn`, once and waiting on nothing
    /// ([`Conn::erased`]); without a log (a rollback journal, a database in
    /// memory) SQLite does nothing.
    #[cfg(feature = "purge")]
    async fn log_emptied(&self, conn: &mut Taken) -> Result<(), sqlx::Error> {
        // Three here, and the timeout given back on the way back.
        self.sent.fetch_add(4, Ordering::Relaxed);
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(conn.waiting_on_no_lock().await?)
            .await
            .map(drop)
    }

    /// `done`, a transaction's outcome on `conn`; when it failed, the
    /// connection first rolled back ([`Conn::rolled_back`]), and a failure
    /// to roll back answered after the transaction's, never in its place
    /// ([`StoreError::then`]: the transaction's failure is the cause).
    async fn ended<T>(
        &self,
        conn: &mut SqliteConnection,
        done: Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let Err(failed) = done else {
            return done;
        };
        match self.rolled_back(conn).await {
            Ok(()) => Err(failed),
            Err(rollback) => Err(failed.then(rollback)),
        }
    }

    /// `conn` out of the transaction a failure left, by an explicit
    /// `ROLLBACK`: after SQLITE_FULL or SQLITE_IOERR SQLite "may or may
    /// not" have rolled the transaction back by itself, and the answer is
    /// to issue a `ROLLBACK`, which fails, harmlessly, where it already
    /// has ([lang_transaction](https://www.sqlite.org/lang_transaction.html);
    /// decision 14.164, `health.md` section 4). A retried write then redoes
    /// its whole transaction on a connection outside any.
    ///
    /// The dropped transaction's own `ROLLBACK`, queued on the connection's
    /// thread, runs before this one; where SQLite ended the transaction
    /// first, sqlx's count of it ends there too (sqlx-sqlite 0.9.1,
    /// `Command::Rollback`, outside any transaction), so the connection
    /// comes out of the failure outside any. Where it does not (sqlx's
    /// rollback failed with the transaction still open) and this one fails
    /// too, that failure is answered, after the transaction's own.
    async fn rolled_back(&self, conn: &mut SqliteConnection) -> Result<(), StoreError> {
        self.sent.fetch_add(1, Ordering::Relaxed);
        self.rollback.rolled_back(conn).await.map_err(unavailable)
    }

    /// `body` in one deferred `BEGIN` on a connection of the calls' pool,
    /// so its reads are one moment; ended as [`Conn::written`] ends, with
    /// nothing to push.
    async fn moment<T>(
        &self,
        body: impl AsyncFnOnce(&mut Exec<'_, Transaction<'_, Sqlite>>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let mut conn = self.acquire().await?;
        self.sent.fetch_add(1, Ordering::Relaxed);
        let tx = conn.begin().await.map_err(unavailable)?;
        let done = self.committed(tx, body, |_| {}).await;
        self.ended(&mut conn, done).await
    }

    /// A test write on `conn`: the store's identity changed and changed
    /// back, committed, telling no follower and marking no change, for
    /// nothing changed; rolled back as [`Conn::written`] is where it fails.
    /// `opened` for it, `conn` may have reached another file than the
    /// store's: one whose identity is not the store's own is not written.
    async fn tested(&self, conn: &mut SqliteConnection, opened: bool) -> Result<(), StoreError> {
        self.sent.fetch_add(1, Ordering::Relaxed);
        let tx = conn
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(unavailable)?;
        let body = async |ex: &mut Exec<'_, Transaction<'_, Sqlite>>| {
            let identity = ex.identity().await?;
            if opened && identity != self.own_identity().await? {
                return Err(another_store());
            }
            let identity = identity.into_bytes();
            ex.execute(statements::set_identity(identity.map(|byte| !byte)))
                .await?;
            ex.execute(statements::set_identity(identity)).await
        };
        let done = self.committed(tx, body, |_| {}).await;
        self.ended(conn, done).await.map(drop)
    }

    /// The identity of the file the store's own connections reach, read on
    /// the watch's: never one of the calls', which a store with a single
    /// one could be waiting for.
    async fn own_identity(&self) -> Result<Uuid, StoreError> {
        let mut own = Exec {
            conn: self.watching().await?,
            sent: &self.sent,
            touched: Vec::new(),
        };
        own.identity().await
    }

    /// `body` on `tx`, then its `COMMIT`, `ending` given the streams it
    /// touched before that is sent.
    async fn committed<T>(
        &self,
        tx: Transaction<'_, Sqlite>,
        body: impl AsyncFnOnce(&mut Exec<'_, Transaction<'_, Sqlite>>) -> Result<T, StoreError>,
        ending: impl FnOnce(Vec<Touched>),
    ) -> Result<T, StoreError> {
        let mut ex = Exec {
            conn: tx,
            sent: &self.sent,
            touched: Vec::new(),
        };
        let done = body(&mut ex).await?;
        ending(std::mem::take(&mut ex.touched));
        ex.count();
        ex.conn.commit().await.map_err(unavailable)?;
        Ok(done)
    }

    /// A connection of the calls' pool, outside any transaction.
    pub(crate) async fn acquire(&self) -> Result<Taken, StoreError> {
        let held = self.held.held();
        take(held, &held.calls).await
    }

    /// A read unit's connection, outside any transaction: read-only on a
    /// file, the one connection in memory.
    async fn reading(&self) -> Result<Taken, StoreError> {
        let held = self.held.held();
        take(held, &held.reads).await
    }

    /// The watch's connection, which change tokens are read on.
    pub(crate) async fn watching(&self) -> Result<Taken, StoreError> {
        let held = self.held.held();
        take(held, &held.watch).await
    }

    /// The connections, as the host gave them.
    pub(crate) fn connections(&self) -> &SqliteConnections {
        &self.held
    }

    /// How many connections [`crate::connect`] opened for these
    /// connections since it made them.
    #[cfg(test)]
    pub(crate) fn opened(&self) -> u64 {
        self.held.held().opened.load(Ordering::Relaxed)
    }
}

/// A connection of `pool`, one of `held`'s, outside any transaction:
/// whatever one still holds open (a host's pool that does not roll back as
/// a connection comes back) is rolled back first. A failure to connect is
/// the loss of a connection the pool held (`connection-lost`): a store's
/// pools are made whole and never connect again (see [`crate::connect`]).
async fn take(held: &Held, pool: &SqlitePool) -> Result<Taken, StoreError> {
    let mut conn = held
        .returns
        .acquire(pool)
        .await
        .map_err(|error| match error {
            // Taking an idle connection runs nothing on it (no test before
            // acquire): a database error is a connect's.
            sqlx::Error::Database(_) => connection_lost(),
            error => unavailable(error),
        })?;
    if <Sqlite as Database>::TransactionManager::get_transaction_depth(&conn) > 0 {
        <Sqlite as Database>::TransactionManager::rollback(&mut conn)
            .await
            .map_err(unavailable)?;
    }
    Ok(conn)
}

/// A connection a pool held, lost.
fn connection_lost() -> StoreError {
    StoreError::Lost {
        cause: SqlError::ConnectionLost.cause(),
    }
}

impl SqliteStore {
    /// How many statements this handle has sent SQLite (`BEGIN` and
    /// `COMMIT` included): what a command costs in round trips, for its
    /// budget and benchmarks.
    pub fn round_trips(&self) -> u64 {
        self.conn.sent.load(Ordering::Relaxed)
    }

    /// The store over `connections`, the host's: it reads and writes with
    /// them and opens none of its own, but for a test write where they were
    /// given the way to ([`EventStore::probe`]). Several stores over the same
    /// connections (or clones of them) share them, and their commit signal.
    pub fn over(connections: SqliteConnections) -> SqliteStore {
        SqliteStore::on(connections, &MIGRATOR)
    }

    /// The store over `connections`, under `migrator`.
    pub(crate) fn on(connections: SqliteConnections, migrator: &'static Migrator) -> SqliteStore {
        let name = connections.name();
        SqliteStore {
            conn: Conn {
                held: connections,
                sent: AtomicU64::new(0),
                rollback: Arc::new(Statement),
            },
            migrator,
            name,
            midway: None,
        }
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
    pub(crate) async fn connection(&self) -> Result<Taken, StoreError> {
        self.conn.acquire().await
    }

    /// The signal every store over these connections shares.
    fn signal(&self) -> &CommitSignal {
        &self.conn.held.held().signal
    }

    /// Close the store's connections and wait until each is closed
    /// ([`SqliteConnections::close`]): SQLite's last close of a file in WAL
    /// checkpoints the WAL into the file and removes it, so once this
    /// returns the file is whole on its own (no `-wal` beside it, unless
    /// another connection still holds the file). Every other store over the
    /// same connections is closed with them, so a host closes a store it
    /// shares (an `Arc` it handed an application) through any handle, once
    /// nothing it shares it with still uses it. Dropping a handle instead
    /// leaves the connections to the host, who holds them. The close waits
    /// for every connection to come back, a read unit's included, so a
    /// caller holding one open never closes the store under it.
    pub async fn close(&self) -> Result<(), StoreError> {
        self.conn.held.close().await;
        Ok(())
    }

    /// This store's wire stamp.
    pub async fn wire_stamp(&self) -> Result<WireStamp, StoreError> {
        crate::stamp::read(&mut *self.connection().await?)
            .await?
            .ok_or_else(|| StoreError::WireUnknownVersion {
                wire: WireVersion::UNSTAMPED,
            })
    }

    /// Every snapshot removed: snapshots are a cache, so the next load of each
    /// stream replays it whole and a later write stores a fresh one. No
    /// reactor's state is: it is a record, not a cache. How many were
    /// removed.
    pub async fn purge_snapshots(&self) -> Result<u64, StoreError> {
        self.conn
            .written(async |ex| ex.execute(statements::delete_snapshots()).await)
            .await
    }

    /// Re-encode every page, snapshot and reactor's state an older wire
    /// package wrote as the current one, in one transaction, and raise the stamp's `oldest` to
    /// the current version. Reading never needs it: an old row is decoded as
    /// its own version; it is for the day a decoder is retired.
    pub async fn rewrite_to_current(&self) -> Result<crate::WireRewritten, StoreError> {
        crate::stamp::rewrite(&mut *self.connection().await?).await
    }

    /// Whether the database file is sound: SQLite's `PRAGMA
    /// integrity_check`, its problems returned as it reports them (up to
    /// its limit of 100). A read: it takes no write lock, so it runs on a
    /// store opened by [`to_read`](crate::connect::to_read) and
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
        integrity(&mut *self.conn.acquire().await?).await
    }

    /// The build's migration set, in version order: what an open applies,
    /// and what [`ledger_at`](crate::connect::ledger_at)'s ledger is judged
    /// against by a caller that judges a store before an open migrates it
    /// (an export refuses a store whose ledger is not exactly this).
    pub fn build_migrations() -> Vec<angzarr_ports::Migration> {
        crate::migrations::build(&MIGRATOR)
    }
}

/// [`SqliteStore::integrity_check`] on `conn`, any connection to the
/// database: what it says of its result and its failures holds here.
pub(crate) async fn integrity(conn: &mut SqliteConnection) -> Result<Integrity, StoreError> {
    let (sql, values) = statements::sqlite(&statements::integrity_check());
    let reported: Vec<String> = match sqlx::query_scalar_with(sql, values)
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
}

/// Where a call's transaction stands as it tells its [`Midway`]: its work
/// done, between its `BEGIN` and its `COMMIT`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Point {
    /// A write's (`EventStore::write`), its rows inserted, not committed.
    Write,
    /// A read of more than one statement (`EventStore::read` of a range),
    /// its pages read, the transaction still open.
    Read,
    /// A purge's, its rows deleted and its tombstone inserted.
    #[cfg(feature = "purge")]
    Purge,
}

/// Told by a call's transaction as it reaches a [`Point`], and waited on
/// there, before the transaction commits. A store has none of its own; a
/// test's holds the transaction open to cancel, panic or race the call
/// inside it (`stall.test.rs`), with no timing.
pub(crate) trait Midway: Send + Sync {
    /// The transaction is at `point`: it goes on once this ends.
    fn reached(&self, point: Point) -> BoxFuture<'_, ()>;
}

#[cfg(test)]
#[path = "stall.test.rs"]
pub(crate) mod stall;

/// How a failed transaction's connection is taken out of it
/// ([`Conn::rolled_back`]): the store's own is [`Statement`]. A test's
/// fails it, which SQLite gives no way to force, to prove what a failed
/// rollback answers.
pub(crate) trait Rollback: Send + Sync {
    /// `conn` out of its failed transaction; a failure only where the
    /// transaction is still open.
    fn rolled_back<'c>(
        &'c self,
        conn: &'c mut SqliteConnection,
    ) -> BoxFuture<'c, Result<(), sqlx::Error>>;
}

/// An explicit `ROLLBACK`, which fails, harmlessly, where the transaction
/// has ended already: that failure is no failure.
pub(crate) struct Statement;

impl Rollback for Statement {
    fn rolled_back<'c>(
        &'c self,
        conn: &'c mut SqliteConnection,
    ) -> BoxFuture<'c, Result<(), sqlx::Error>> {
        Box::pin(async move {
            match sqlx::query("ROLLBACK").execute(&mut *conn).await {
                Err(error) if conn.is_in_transaction() => Err(error),
                _ => Ok(()),
            }
        })
    }
}

/// Whether the database holds nothing committed: no table, index or
/// anything else in its schema.
pub(crate) async fn empty(conn: &mut SqliteConnection) -> Result<bool, StoreError> {
    let (sql, values) = statements::sqlite(&statements::schema_entries());
    let entries: i64 = sqlx::query_scalar_with(sql, values)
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
    let (sql, values) =
        statements::sqlite(&statements::backfill_done(statements::EVENTS_META_BACKFILL));
    let done: i64 = sqlx::query_scalar_with(sql, values)
        .fetch_one(&mut *conn)
        .await
        .map_err(unavailable)?;
    if done != 0 {
        return Ok(());
    }
    let (sql, values) = statements::sqlite(&statements::unfilled());
    let unfilled: Vec<StoredRow> = sqlx::query_as_with(sql, values)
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
        let fill = statements::fill((aggregate, edition, root), sequence, &page);
        let (sql, values) = statements::sqlite(&fill);
        sqlx::query_with(sql, values)
            .execute(&mut *conn)
            .await
            .map_err(unavailable)?;
    }
    let ran = statements::backfill_ran(statements::EVENTS_META_BACKFILL);
    let (sql, values) = statements::sqlite(&ran);
    sqlx::query_with(sql, values)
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
/// before migrating, tried `attempts` times. A file system that cannot
/// hold WAL's shared memory leaves the file in its rollback journal, where
/// the store still works and a reader waits only on a writer's commit.
pub(crate) async fn into_wal(
    conn: &mut SqliteConnection,
    attempts: usize,
) -> Result<(), StoreError> {
    for _ in 1..attempts {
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
/// (`angzarr-store-sqlite-damaged-file`, SQLite's whole extended code its
/// `errno`), its one problem SQLite's message, so a
/// caller can tell a file to repair or replace from a store that could not
/// say. Any other failure is `angzarr-store-sqlite-unavailable`.
pub(crate) fn opening(error: sqlx::Error) -> StoreError {
    match primary_code(&error) {
        Some(code @ (SQLITE_CORRUPT | SQLITE_NOTADB)) => damaged(
            crate::error::Driven::errno(&error).unwrap_or(code as u64),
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

/// Statements run on one connection, each counted.
struct Exec<'a, C> {
    conn: C,
    sent: &'a AtomicU64,
    /// The streams its commit hands to the store's followers.
    touched: Vec<Touched>,
}

impl<C: DerefMut<Target = SqliteConnection>> Exec<'_, C> {
    fn count(&self) {
        self.sent.fetch_add(1, Ordering::Relaxed);
    }

    /// The store's identity. One not sixteen bytes long is damage.
    async fn identity(&mut self) -> Result<Uuid, StoreError> {
        let rows = self.rows(statements::store_identity()).await?;
        let row = rows.first().ok_or_else(no_data_version)?;
        let bytes: Vec<u8> = row.try_get(0).map_err(unavailable)?;
        Uuid::from_slice(&bytes).map_err(|_| bad_identity(bytes.len()))
    }

    /// The rows `statement` answers.
    async fn rows(&mut self, statement: impl SqlxBinder) -> Result<Vec<SqliteRow>, StoreError> {
        let (sql, values) = statements::sqlite(&statement);
        self.count();
        sqlx::query_with(sql, values)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(unavailable)
    }

    /// `statement` run: how many rows it changed.
    async fn execute(&mut self, statement: impl SqlxBinder) -> Result<u64, StoreError> {
        let (sql, values) = statements::sqlite(&statement);
        self.count();
        let done = sqlx::query_with(sql, values)
            .execute(&mut *self.conn)
            .await
            .map_err(unavailable)?;
        Ok(done.rows_affected())
    }

    /// `(sequence, page, wire)` rows as `stream`'s pages.
    async fn pages(
        &mut self,
        stream: StreamRef<'_>,
        statement: impl SqlxBinder,
    ) -> Result<Vec<EventPage>, StoreError> {
        let cover = stream.to_cover();
        let mut pages = Vec::new();
        for row in self.rows(statement).await? {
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
        let mut last = self.pages(stream, statements::last(stream)).await?;
        Ok(last.pop())
    }

    /// Whether `stream`, an edition's, has ended (decision 14.129): its
    /// own last page is its `EditionEnded`, or a purge's tombstone right
    /// after it (a purge keeps the end; decision 14.144). Main never ends.
    async fn ended(&mut self, stream: StreamRef<'_>) -> Result<bool, StoreError> {
        if stream.edition.is_none() {
            return Ok(false);
        }
        let last = self.pages(stream, statements::own_last_two(stream)).await?;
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
        let pages = self
            .pages(stream, statements::pages(stream, from, to))
            .await?;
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
        let mut rows = self
            .pages(stream, statements::pages_and_last(stream, from))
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
        self.pages(stream, statements::of_command(stream, command_id))
            .await
    }

    async fn covers(&mut self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.covers_by(statements::covers(aggregate), aggregate)
            .await
    }

    /// The covers `statement` selects in `aggregate`, as (edition, root) rows.
    async fn covers_by(
        &mut self,
        statement: impl SqlxBinder,
        aggregate: &str,
    ) -> Result<Vec<Cover>, StoreError> {
        let mut covers = Vec::new();
        for row in self.rows(statement).await? {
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
        let key = statements::snapshot_key(stream);
        let rows = self.rows(statements::snapshot_of::<Snapshots>(key)).await?;
        let kept = rows.first().map(|row| stored_snapshot(stream, row));
        kept.transpose()
    }

    async fn read_reactor_state(
        &mut self,
        key: PositionKey<'_>,
    ) -> Result<ReactorState, StoreError> {
        let of = statements::reactor_key(key);
        let rows = self.rows(statements::reactor_state(of)).await?;
        let Some(row) = rows.first() else {
            return Ok(ReactorState::default());
        };
        Ok(ReactorState {
            version: state_version(row)?,
            state: Some(stored_snapshot(key.stream, row)?),
        })
    }

    /// `owner`'s state on `kept`'s stream, checked: refused
    /// [`StoreError::ReactorStateMoved`] unless it is at the version `kept`
    /// expects, 0 while none is kept.
    async fn check_reactor_state(
        &mut self,
        owner: &str,
        kept: StateWrite<'_>,
    ) -> Result<(), StoreError> {
        let of = statements::reactor_key(PositionKey {
            handler: owner,
            stream: kept.stream,
        });
        let rows = self.rows(statements::reactor_state(of)).await?;
        let actual = rows.first().map_or(Ok(0), state_version)?;
        if actual == kept.expected {
            return Ok(());
        }
        Err(StoreError::reactor_state_moved(
            owner,
            kept.stream,
            kept.expected,
            actual,
        ))
    }

    /// The first sequence of `stream`'s own rows in its edition: none while
    /// it has no row of its own there.
    async fn own_first(&mut self, stream: StreamRef<'_>) -> Result<Option<i64>, StoreError> {
        let rows = self.rows(statements::own_first(stream)).await?;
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
        let found = self.rows(statements::edition_exists(name)).await?;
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
            snapshot: _,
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

    /// A step's positions and its reactor's state on edition streams,
    /// checked: one on a stream with
    /// no row of its own (and none landing in this write) of an edition
    /// that does not exist would leave a row of it behind, so it is refused
    /// `EditionNotFound`; once the edition exists, either lands on any
    /// stream of it, forked or not.
    async fn check_positions(
        &mut self,
        write: &Write<'_>,
        landing: Option<StreamRef<'_>>,
    ) -> Result<(), StoreError> {
        let marked = write.marks.iter().map(|mark| mark.stream);
        for stream in marked.chain(write.reactor_state.map(|kept| kept.stream)) {
            let Some(name) = stream.edition else {
                continue;
            };
            if landing == Some(stream) || self.own_first(stream).await?.is_some() {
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
        self.execute(statements::insert_pages::<SqliteDialect>(&cover, pages)?)
            .await?;
        Ok(expected + pages.len() as u64)
    }

    /// The stream part of a write: admitted, the step's positions checked
    /// against the edition they name, the pages inserted, the stream's
    /// snapshot replaced by the one it carries, the stream touched. The
    /// appended stream's new length.
    async fn land(&mut self, write: &Write<'_>) -> Result<Option<u64>, StoreError> {
        let admitted = match write.events {
            Some(append) => Some((append, self.admit(append).await?)),
            None => None,
        };
        let landing = admitted
            .filter(|(_, holds)| *holds)
            .map(|(append, _)| append.stream);
        self.check_positions(write, landing).await?;
        let Some((append, _)) = admitted else {
            return Ok(None);
        };
        let next = (self.insert(append.stream, append.expected, append.pages)).await?;
        if let Some(snapshot) = append.snapshot {
            let key = statements::snapshot_key(append.stream);
            self.execute(statements::upsert_snapshot::<Snapshots>(key, snapshot)?)
                .await?;
        }
        if !append.pages.is_empty() {
            self.touch(append.stream, false, next).await?;
        }
        Ok(Some(next))
    }

    /// The write's positions moved, and its reactor's state on a stream,
    /// each over the one it expects: a position forgotten takes the owner's
    /// state there with it, and the state the write carries lands after.
    async fn put_marks(&mut self, write: &Write<'_>) -> Result<(), StoreError> {
        for mark in write.marks {
            self.put_position(write.owner, mark).await?;
        }
        if let Some(kept) = write.reactor_state {
            self.check_reactor_state(write.owner, kept).await?;
        }
        for mark in write.marks.iter().filter(|mark| mark.forgets()) {
            let forgotten = PositionKey {
                handler: write.owner,
                stream: mark.stream,
            };
            self.execute(statements::delete_reactor_state(forgotten))
                .await?;
        }
        if let Some(StateWrite { stream, state, .. }) = write.reactor_state {
            let key = statements::reactor_key(PositionKey {
                handler: write.owner,
                stream,
            });
            self.execute(statements::upsert_snapshot::<ReactorStates>(key, state)?)
                .await?;
        }
        Ok(())
    }

    /// The change feed and the store's followers learn `stream` was written
    /// to, or purged, in this transaction, which leaves it at `head`; the
    /// feed keeps the last [`statements::CHANGES_KEPT`].
    async fn touch(
        &mut self,
        stream: StreamRef<'_>,
        purged: bool,
        head: u64,
    ) -> Result<(), StoreError> {
        self.touched.push(Touched {
            stream: stream.to_cover(),
            head,
        });
        self.execute(statements::touch(stream, purged)?).await?;
        self.execute(statements::trim()).await.map(drop)
    }

    /// The store's followers learn that the events of the streams `held`
    /// selects, `(domain, edition, root)` each, may be handled again, each
    /// at the head it has; one with no event has nothing to handle.
    async fn released(&mut self, held: SelectStatement) -> Result<(), StoreError> {
        for row in self.rows(held).await? {
            let (_, cover) = stored_stream(&row)?;
            let head = self.head(StreamRef::try_from(&cover)?).await?;
            if head.next_sequence > 0 {
                self.touched.push(Touched {
                    stream: cover,
                    head: head.next_sequence,
                });
            }
        }
        Ok(())
    }

    /// Remove the dead letters `letters` is true of, each out of its park
    /// mark, the streams they parked [`released`](Self::released): how many.
    async fn remove_letters(&mut self, letters: Condition) -> Result<u64, StoreError> {
        self.released(statements::parked_by(letters.clone()))
            .await?;
        self.execute(statements::delete_letters(letters)).await
    }

    /// The feed's identity and the sequence of its last change.
    async fn feed(&mut self) -> Result<(u64, u64), StoreError> {
        let rows = self.rows(statements::feed()).await?;
        let row = rows.first().ok_or_else(no_data_version)?;
        let identity: i64 = row.try_get(0).map_err(unavailable)?;
        let head: i64 = row.try_get(1).map_err(unavailable)?;
        Ok((identity as u64, head as u64))
    }

    /// `owner`'s `mark`, landed only over the position it expects:
    /// refused [`StoreError::PositionMoved`] otherwise, with the position
    /// found.
    async fn put_position(&mut self, owner: &str, mark: &Mark<'_>) -> Result<(), StoreError> {
        if self.execute(statements::put_position(owner, mark)?).await? == 1 {
            return Ok(());
        }
        let key = PositionKey {
            handler: owner,
            stream: mark.stream,
        };
        let actual = self.position(key).await?.next;
        Err(StoreError::position_moved(
            owner,
            mark.stream,
            mark.expected,
            actual,
        ))
    }

    /// Clear `owner`'s entries `ids`, each still pending as its own, or
    /// refuse [`StoreError::NotPending`] at the first that is not, the
    /// transaction then landing nothing ([`Write::claimed`]).
    async fn claim(&mut self, owner: &str, ids: &[Uuid]) -> Result<(), StoreError> {
        for id in ids {
            if self.execute(statements::clear(*id, owner)).await? == 0 {
                return Err(StoreError::NotPending {
                    owner: owner.into(),
                    id: *id,
                });
            }
        }
        Ok(())
    }

    /// Clear `owner`'s pending entries of `ids`: how many were.
    async fn clear_owned(&mut self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        let mut cleared = 0;
        for id in ids {
            cleared += self.execute(statements::clear(*id, owner)).await?;
        }
        Ok(cleared)
    }

    async fn position(&mut self, key: PositionKey<'_>) -> Result<Position, StoreError> {
        let rows = self.rows(statements::position(key)).await?;
        (rows.first()).map_or_else(|| Ok(Position::default()), |row| stored_position(row, 0))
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
        self.execute(statements::put_outbox(entry, at, place)?)
            .await
            .map(drop)
    }

    /// `replay` recorded as the letter of id `id`'s latest replay (its
    /// place [`Self::replay_place`]), a landed one's letter taken out of
    /// its park mark, a stream's ([`released`](Self::released)) or a
    /// feed's: unless `unlanded` and a replay of it has landed.
    async fn replay_recorded(
        &mut self,
        id: LetterId,
        replay: &Replay,
        unlanded: bool,
    ) -> Result<Unlanded, StoreError> {
        if self.rows(statements::kept_letter(id)).await?.is_empty() {
            return Ok(Unlanded::NoLetter);
        }
        if unlanded && !self.rows(statements::landed_replay(id)).await?.is_empty() {
            return Ok(Unlanded::Landed);
        }
        let n = self.replay_place(id).await?;
        self.execute(statements::put_replay(id, n, replay)?).await?;
        if replay.outcome.landed() {
            self.released(statements::parked_by(statements::letter(id)))
                .await?;
            self.execute(statements::remove_park(id)).await?;
            self.execute(statements::remove_feed_park(id)).await?;
        }
        Ok(Unlanded::Recorded)
    }

    /// The place the letter of id `id`'s next replay takes: its latest's,
    /// removed, while that is pending (a held replay decided), else after
    /// it.
    async fn replay_place(&mut self, id: LetterId) -> Result<u64, StoreError> {
        let latest = self.rows(statements::latest_replay(id)).await?;
        let Some(row) = latest.first() else {
            return Ok(0);
        };
        let n: i64 = row.try_get(0).map_err(unavailable)?;
        let outcome: String = row.try_get(1).map_err(unavailable)?;
        let n = n.unsigned_abs();
        if outcome != ReplayOutcome::Pending.name() {
            return Ok(n + 1);
        }
        self.execute(statements::remove_replay(id, n)).await?;
        Ok(n)
    }

    /// Keep `letter`, unless a letter is kept under its key (keep-first).
    async fn put_dead_letter(&mut self, letter: &DeadLetter) -> Result<(), StoreError> {
        self.execute(statements::put_dead_letter(letter)?)
            .await
            .map(drop)
    }

    /// `(at_kind, at, letter)` rows about `stream`, decoded.
    async fn dead_letters(
        &mut self,
        stream: StreamRef<'_>,
        statement: impl SqlxBinder,
    ) -> Result<Vec<DeadLetter>, StoreError> {
        let cover = stream.to_cover();
        let mut letters = Vec::new();
        for row in self.rows(statement).await? {
            let kind: i64 = row.try_get(0).map_err(unavailable)?;
            let at: Vec<u8> = row.try_get(1).map_err(unavailable)?;
            let letter: Vec<u8> = row.try_get(2).map_err(unavailable)?;
            letters.push(rows::dead_letter(&cover, kind, &at, &letter)?);
        }
        Ok(letters)
    }

    /// Whole letter rows, `(domain, edition, root, at_kind, at, component,
    /// letter, id)` each, decoded with their replays.
    async fn kept(&mut self, statement: impl SqlxBinder) -> Result<Vec<KeptLetter>, StoreError> {
        let mut kept = Vec::new();
        for row in self.rows(statement).await? {
            let (_, cover) = stored_stream(&row)?;
            let kind: i64 = row.try_get(3).map_err(unavailable)?;
            let at: Vec<u8> = row.try_get(4).map_err(unavailable)?;
            let letter: Vec<u8> = row.try_get(6).map_err(unavailable)?;
            let id: i64 = row.try_get(7).map_err(unavailable)?;
            kept.push(KeptLetter {
                id: LetterId(id.unsigned_abs()),
                letter: rows::dead_letter(&cover, kind, &at, &letter)?,
                replays: Vec::new(),
                parks: None,
            });
        }
        let ids: Vec<LetterId> = kept.iter().map(|kept| kept.id).collect();
        let mut replays = self.replays(statements::replays_of(&ids), &kept).await?;
        let mut parks = self.parks(statements::parks_of(&ids)).await?;
        for kept in &mut kept {
            kept.replays = replays.remove(&kept.id).unwrap_or_default();
            kept.parks = parks.remove(&kept.id);
        }
        Ok(kept)
    }

    /// Park rows, `(domain, edition, root, letter)` each: the stream each
    /// letter parks, by its id.
    async fn parks(
        &mut self,
        statement: impl SqlxBinder,
    ) -> Result<BTreeMap<LetterId, Cover>, StoreError> {
        let mut parks = BTreeMap::new();
        for row in self.rows(statement).await? {
            let (_, cover) = stored_stream(&row)?;
            let id: i64 = row.try_get(3).map_err(unavailable)?;
            parks.insert(LetterId(id.unsigned_abs()), cover);
        }
        Ok(parks)
    }

    /// Put `write`'s parks, on streams and on feeds, each by its letter as
    /// kept (keep-first).
    async fn put_parks(&mut self, write: &Write<'_>) -> Result<(), StoreError> {
        for park in write.parks {
            let Some(id) = self.kept_id(write.dead_letters.get(park.letter)).await? else {
                continue;
            };
            let put = statements::put_park(id, write.owner, park.stream);
            self.execute(put).await?;
        }
        for park in write.feed_parks {
            let Some(id) = self.kept_id(write.dead_letters.get(park.letter)).await? else {
                continue;
            };
            self.execute(statements::put_feed_park(id, write.owner, park))
                .await?;
        }
        Ok(())
    }

    /// The id `letter` is kept under, if it is.
    async fn kept_id(
        &mut self,
        letter: Option<&DeadLetter>,
    ) -> Result<Option<LetterId>, StoreError> {
        let Some(letter) = letter else {
            return Ok(None);
        };
        let found = self.rows(statements::letter_id(letter.key()?)).await?;
        let Some(row) = found.first() else {
            return Ok(None);
        };
        let id: i64 = row.try_get(0).map_err(unavailable)?;
        Ok(Some(LetterId(id.unsigned_abs())))
    }

    /// Replay rows, `(letter, n, replayed_at, outcome, outcome_at,
    /// why_kind, why)` each, decoded by letter id; a letter's stream, for
    /// one that does not decode, is found among `kept`.
    async fn replays(
        &mut self,
        statement: impl SqlxBinder,
        kept: &[KeptLetter],
    ) -> Result<BTreeMap<LetterId, Vec<Replay>>, StoreError> {
        let mut replays: BTreeMap<LetterId, Vec<Replay>> = BTreeMap::new();
        for row in self.rows(statement).await? {
            let id: i64 = row.try_get(0).map_err(unavailable)?;
            let id = LetterId(id.unsigned_abs());
            let cover = (kept.iter().find(|kept| kept.id == id))
                .map(|kept| kept.letter.stream.clone())
                .unwrap_or_default();
            let replayed_at: Vec<u8> = row.try_get(2).map_err(unavailable)?;
            let outcome: String = row.try_get(3).map_err(unavailable)?;
            let outcome_at: Option<Vec<u8>> = row.try_get(4).map_err(unavailable)?;
            let why_kind: Option<String> = row.try_get(5).map_err(unavailable)?;
            let why: Option<Vec<u8>> = row.try_get(6).map_err(unavailable)?;
            let extras = rows::StoredReplayExtras {
                warnings: row.try_get(7).map_err(unavailable)?,
                preview: row.try_get(8).map_err(unavailable)?,
                held_by: row.try_get(9).map_err(unavailable)?,
            };
            let replay = rows::replay(
                &cover,
                &replayed_at,
                &outcome,
                outcome_at,
                (why_kind, why),
                extras,
            )?;
            replays.entry(id).or_default().push(replay);
        }
        Ok(replays)
    }

    /// Every letter about `stream`, in key order.
    async fn letters_of(&mut self, stream: StreamRef<'_>) -> Result<Vec<DeadLetter>, StoreError> {
        self.dead_letters(stream, statements::dead_letters_of(stream))
            .await
    }

    /// `EndEdition` in the caller's transaction: an `EditionEnded` stamped
    /// `meta` at the head of each stream forked in edition `name` not yet
    /// ended, each touched. How many it ended.
    async fn end_edition(&mut self, name: &str, meta: &EventMeta) -> Result<u64, StoreError> {
        let streams = self.rows(statements::edition_streams(name)).await?;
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
            self.touch(stream, false, head + 1).await?;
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

impl SqliteStore {
    /// Tell the store's [`Midway`], if it has one, that a transaction is at
    /// `point`, and wait on it.
    async fn midway(&self, point: Point) {
        if let Some(midway) = &self.midway {
            midway.reached(point).await;
        }
    }

    /// One `BEGIN IMMEDIATE` transaction for `write`, `hook` told while
    /// it holds the write lock ([`EventStore::write`]).
    async fn write_with(
        &self,
        write: Write<'_>,
        hook: Option<&dyn WriteLockHook>,
    ) -> Result<Written, StoreError> {
        self.conn
            .written_hooked(hook, async |ex| {
                write.foreign_row()?;
                ex.claim(write.owner, write.claimed).await?;
                let next_sequence = ex.land(&write).await?;
                // Before the marks: a write's own mark is the last word on
                // its stream, whatever a removed letter's release left.
                for id in write.removed_letters {
                    ex.remove_letters(statements::owned_letter(*id, write.owner))
                        .await?;
                }
                ex.put_marks(&write).await?;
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
                ex.put_parks(&write).await?;
                self.midway(Point::Write).await;
                Ok(Written { next_sequence })
            })
            .await
    }
}

impl EventStore for SqliteStore {
    /// It keeps an outbox ([`Outbox`]), and offers it.
    fn outbox(&self) -> Option<&dyn angzarr_ports::DynOutbox> {
        Some(self)
    }

    /// It keeps dead letters ([`DeadLetterStore`]), and offers their reads.
    fn letter_reads(&self) -> Option<&dyn angzarr_ports::DynLetterReads> {
        Some(self)
    }

    /// It keeps the runtime's operational state ([`RuntimeStore`]), and
    /// offers it.
    fn runtime_store(&self) -> Option<&dyn angzarr_ports::DynRuntimeStore> {
        Some(self)
    }

    /// Its file's path, as the host's connections name it, or `:memory:`
    /// for a database in memory: what an operator finds it by.
    fn name(&self) -> &str {
        &self.name
    }

    /// The identity migration 0017 made, or the last import made again:
    /// one read. One not sixteen bytes long is damage.
    async fn identity(&self) -> Result<Option<Uuid>, StoreError> {
        self.conn
            .moment(async |moment| moment.identity().await)
            .await
            .map(Some)
    }

    /// One `BEGIN IMMEDIATE` transaction, begun and committed inside the
    /// call: the stream's length checked against `expected` under the write
    /// lock, its pages inserted and its snapshot replaced, the
    /// positions and the reactor's state upserted, the outbox entries it claims cleared (each still
    /// pending, or the write is refused), the outbox entries it clears
    /// cleared and then its own, its owner's letters it removes removed, and its dead letters
    /// kept. Nothing is held open
    /// after it returns; a failure lands nothing.
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.write_with(write, None).await
    }

    /// [`SqliteStore::write`], `hook` told while it holds the write lock.
    async fn write_hooked(
        &self,
        write: Write<'_>,
        hook: &dyn WriteLockHook,
    ) -> Result<Written, StoreError> {
        self.write_with(write, Some(hook)).await
    }

    /// The calls' pool's wait for a connection, which [`crate::connect`]
    /// sets to the busy timeout, SQLite's wait for its write lock.
    fn lock_wait(&self) -> Option<Duration> {
        Some(self.conn.held.held().calls.options().get_acquire_timeout())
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
        if to.is_none() {
            return self.conn.exec().await?.read_to_end(stream, from).await;
        }
        self.conn
            .moment(async |moment| {
                let slice = moment.read(stream, from, to).await?;
                self.midway(Point::Read).await;
                Ok(slice)
            })
            .await
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        self.conn.exec().await?.head(stream).await
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.conn
            .exec()
            .await?
            .find_command(stream, command_id)
            .await
    }

    /// The store's identity (migration 0017) changed and changed back, in
    /// one `BEGIN IMMEDIATE` transaction ([`Conn::tested`]). Not set to what
    /// it is: SQLite writes nothing for that, and says ok on a full disk.
    ///
    /// Over connections [`crate::connect`] made to a file, on a connection
    /// opened for it and closed after it (ruling 72), one at a time, never
    /// creating the file: so a file deleted, or that this process may no
    /// longer write, fails it, and another store's in its place is this one
    /// lost (`angzarr-store-sqlite-another-store`). In memory, and over a
    /// host's own pools, on a connection of the calls' pool: a full disk
    /// fails it, but a file deleted, replaced or made read-only since that
    /// connection was opened does not.
    async fn probe(&self) -> Result<(), StoreError> {
        let held = self.conn.held.held();
        let Some(probing) = &held.probing else {
            return self
                .conn
                .tested(&mut *self.conn.acquire().await?, false)
                .await;
        };
        let _turn = probing.turn.acquire(1).await;
        #[cfg(test)]
        held.opened.fetch_add(1, Ordering::Relaxed);
        let mut conn = probing.connect().await.map_err(unavailable)?;
        let tested = self.conn.tested(&mut conn, true).await;
        // Its answer is the test's: a close that fails leaves nothing open.
        let _ = conn.close().await;
        tested
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.conn.exec().await?.covers(aggregate).await
    }
}

impl SnapshotStore for SqliteStore {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.conn.exec().await?.read_snapshot(stream).await
    }

    async fn read_reactor_state(&self, key: PositionKey<'_>) -> Result<ReactorState, StoreError> {
        self.conn.exec().await?.read_reactor_state(key).await
    }
}

impl PositionStore for SqliteStore {
    async fn position(&self, key: PositionKey<'_>) -> Result<Position, StoreError> {
        self.conn.exec().await?.position(key).await
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, Position, Vec<LetterId>)>, StoreError> {
        let (streams, parks) = self
            .conn
            .moment(async |moment| {
                let streams = moment.rows(statements::waiting(handler)).await?;
                let parks = moment.rows(statements::park_marks(handler)).await?;
                Ok((streams, parks))
            })
            .await?;
        let mut letters: BTreeMap<StoredKey, Vec<LetterId>> = BTreeMap::new();
        for row in &parks {
            let (key, _) = stored_stream(row)?;
            let id: i64 = row.try_get(3).map_err(unavailable)?;
            (letters.entry(key).or_default()).push(LetterId(id.unsigned_abs()));
        }
        (streams.iter())
            .map(|row| {
                let (key, stream) = stored_stream(row)?;
                let parking = letters.remove(&key).unwrap_or_default();
                Ok((stream, stored_position(row, 3)?, parking))
            })
            .collect()
    }
}

#[cfg(feature = "purge")]
impl angzarr_ports::Purge for SqliteStore {
    /// One `BEGIN IMMEDIATE` transaction, as a write's: a purge lands wholly
    /// before or wholly after any write, or not at all. The stream's head
    /// is checked against `expected` inside it, under the write lock
    /// (14.43), so a write landing between the caller's read and the purge
    /// is caught; a refusal rolls back, deleting nothing.
    ///
    /// Then no byte of what it removed is in the database file or its log
    /// ([`Conn::erased`]), unless something else reading or writing the
    /// file at that instant keeps the log from being emptied: the purge
    /// answers all the same, and the next one of any stream, one with
    /// nothing to remove included, or the store's close, finishes it.
    async fn purge(&self, stream: StreamRef<'_>, expected: u64) -> Result<u64, StoreError> {
        self.conn
            .erased(async |ex| {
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
                        let candidates = ex
                            .pages(stream, statements::tombstone_candidates(stream))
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
                            ex.execute(statements::insert_pages::<SqliteDialect>(&cover, &closed)?)
                                .await?;
                            ex.execute(statements::delete_events_between::<SqliteDialect>(
                                &cover, from, end,
                            ))
                            .await?
                        }
                    }
                };
                ex.execute(statements::delete_snapshots_of::<Snapshots>(stream))
                    .await?;
                // Every reactor's state on it goes: it is made of its events
                // (spec 14.181).
                ex.execute(statements::delete_snapshots_of::<ReactorStates>(stream))
                    .await?;
                // The positions on it stay: they are its drivers' record of what
                // their handlers processed, which a purge never touches (14.68).
                ex.remove_letters(statements::letters_about(stream)).await?;
                if deleted > 0 {
                    ex.touch(stream, true, actual + 1).await?;
                }
                self.midway(Point::Purge).await;
                Ok(deleted)
            })
            .await
    }
}

/// Without the `purge` feature purge is not enabled: the port refuses
/// ([`StoreError::PurgeNotEnabled`]) with no statement sent, and the
/// statements that remove history are not compiled in.
#[cfg(not(feature = "purge"))]
impl angzarr_ports::Purge for SqliteStore {
    async fn purge(&self, _stream: StreamRef<'_>, _expected: u64) -> Result<u64, StoreError> {
        Err(StoreError::PurgeNotEnabled)
    }
}

/// Reads are one statement each; a drain is one `BEGIN IMMEDIATE`
/// transaction, as a write's, so what it answers is what it removed.
impl DeadLetterStore for SqliteStore {
    async fn dead_letters(&self, stream: StreamRef<'_>) -> Result<Vec<DeadLetter>, StoreError> {
        self.conn.exec().await?.letters_of(stream).await
    }

    async fn dead_letter(&self, key: DeadLetterKey<'_>) -> Result<Option<DeadLetter>, StoreError> {
        let mut ex = self.conn.exec().await?;
        let found = ex
            .dead_letters(key.stream, statements::dead_letter(key))
            .await?;
        Ok(found.into_iter().next())
    }

    async fn dead_lettered(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.conn
            .exec()
            .await?
            .covers_by(statements::dead_lettered(aggregate), aggregate)
            .await
    }

    async fn drain_dead_letters(
        &self,
        stream: StreamRef<'_>,
    ) -> Result<Vec<DeadLetter>, StoreError> {
        self.conn
            .written(async |ex| {
                let drained = ex.letters_of(stream).await?;
                ex.remove_letters(statements::letters_about(stream)).await?;
                Ok(drained)
            })
            .await
    }

    async fn remove_dead_letters(&self, keys: &[DeadLetterKey<'_>]) -> Result<u64, StoreError> {
        self.conn
            .written(async |ex| {
                let mut removed = 0;
                for key in keys {
                    removed += ex.remove_letters(statements::letter_of(*key)).await?;
                }
                Ok(removed)
            })
            .await
    }

    /// One statement: every letter no replay of has landed read, decoded
    /// and counted. A letter that does not decode is counted against the
    /// component it is kept under ([`LetterCounts::count_unreadable`]),
    /// never failing the count.
    async fn letter_counts(&self) -> Result<LetterCounts, StoreError> {
        let mut ex = self.conn.exec().await?;
        let mut counts = LetterCounts::default();
        for row in ex.rows(statements::unreplayed_letters()).await? {
            let component: String = row.try_get(5).map_err(unavailable)?;
            let letter: Vec<u8> = row.try_get(6).map_err(unavailable)?;
            match angzarr_ports::angzarr_proto::v1::AngzarrDeadLetter::decode(letter.as_slice()) {
                Ok(letter) => counts.count(&letter),
                Err(_) => counts.count_unreadable(&component),
            }
        }
        Ok(counts)
    }

    async fn kept_letters(
        &self,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<KeptLetter>, StoreError> {
        self.conn
            .moment(async |moment| moment.kept(statements::kept_letters(after, limit)).await)
            .await
    }

    async fn kept_letter(&self, id: LetterId) -> Result<Option<KeptLetter>, StoreError> {
        let kept = self
            .conn
            .moment(async |moment| moment.kept(statements::kept_letter(id)).await)
            .await?;
        Ok(kept.into_iter().next())
    }

    /// One `BEGIN IMMEDIATE` transaction: the letter found, its latest
    /// replay read, the replay kept in its place if it is pending, else
    /// after it, and a landed one's letter taken out of its park mark, a
    /// stream's or a feed's.
    async fn record_replay(&self, id: LetterId, replay: &Replay) -> Result<bool, StoreError> {
        let recorded = self
            .conn
            .written(async |ex| ex.replay_recorded(id, replay, false).await)
            .await?;
        Ok(recorded != Unlanded::NoLetter)
    }

    /// [`DeadLetterStore::record_replay`]'s transaction, a landed replay
    /// of the letter read in it first: the write lock taken at its
    /// `BEGIN IMMEDIATE` holds every other writer off between the read
    /// and the record.
    async fn record_unlanded_replay(
        &self,
        id: LetterId,
        replay: &Replay,
    ) -> Result<Unlanded, StoreError> {
        self.conn
            .written(async |ex| ex.replay_recorded(id, replay, true).await)
            .await
    }

    async fn park_mark(
        &self,
        owner: &str,
        stream: StreamRef<'_>,
    ) -> Result<Vec<LetterId>, StoreError> {
        let found = self
            .conn
            .moment(async |moment| moment.rows(statements::park_mark(owner, stream)).await)
            .await?;
        (found.iter())
            .map(|row| {
                let id: i64 = row.try_get(0).map_err(unavailable)?;
                Ok(LetterId(id.unsigned_abs()))
            })
            .collect()
    }

    async fn park_marks(&self, owner: &str) -> Result<Vec<ParkMark>, StoreError> {
        let found = self
            .conn
            .moment(async |moment| moment.rows(statements::park_marks(owner)).await)
            .await?;
        let mut marks: Vec<ParkMark> = Vec::new();
        for row in &found {
            let (_, stream) = stored_stream(row)?;
            let id: i64 = row.try_get(3).map_err(unavailable)?;
            let id = LetterId(id.unsigned_abs());
            match marks.last_mut() {
                Some(mark) if mark.stream == stream => mark.letters.push(id),
                _ => marks.push(ParkMark {
                    stream,
                    letters: vec![id],
                }),
            }
        }
        Ok(marks)
    }

    async fn feed_park_marks(&self, owner: &str) -> Result<Vec<FeedParkMark>, StoreError> {
        let found = self
            .conn
            .moment(async |moment| moment.rows(statements::feed_park_marks(owner)).await)
            .await?;
        let mut marks: Vec<FeedParkMark> = Vec::new();
        for row in &found {
            let feed: String = row.try_get(0).map_err(unavailable)?;
            let id: i64 = row.try_get(3).map_err(unavailable)?;
            let id = LetterId(id.unsigned_abs());
            match marks.last_mut() {
                Some(mark) if mark.feed == feed => mark.letters.push(id),
                // By id, ascending: a mark's positions are its first letter's.
                _ => marks.push(FeedParkMark {
                    feed,
                    held: row.try_get(1).map_err(unavailable)?,
                    past: row.try_get(2).map_err(unavailable)?,
                    letters: vec![id],
                }),
            }
        }
        Ok(marks)
    }
}

/// `rows` of `runtime_state`, `(domain, root, component)` each, as
/// suspensions.
fn suspensions(rows: Vec<SqliteRow>) -> Result<Vec<Suspension>, StoreError> {
    (rows.into_iter())
        .map(|row| {
            let root: Vec<u8> = row.try_get(1).map_err(unavailable)?;
            rows::suspension(
                row.try_get(0).map_err(unavailable)?,
                &root,
                row.try_get(2).map_err(unavailable)?,
            )
        })
        .collect()
}

/// The runtime's operational state in table `runtime_state` (migration
/// 0013): a suspension put or lifted is a write as any other, and one of a
/// root lifted hands that root's streams to the store's followers.
impl RuntimeStore for SqliteStore {
    async fn suspend(&self, suspension: &Suspension) -> Result<(), StoreError> {
        let put = statements::put_suspension(suspension)?;
        self.conn
            .written(async |ex| ex.execute(put).await.map(drop))
            .await
    }

    /// One delete of exactly its row: none deleted is
    /// [`StoreError::SuspensionNotFound`].
    async fn resume_suspension(&self, suspension: &Suspension) -> Result<(), StoreError> {
        self.conn
            .written(async |ex| {
                if ex.execute(statements::lift_suspension(suspension)).await? == 0 {
                    return Err(suspension.not_found());
                }
                match suspension.root {
                    Some(root) => {
                        let streams = statements::streams_of(&suspension.aggregate, root);
                        ex.released(streams).await
                    }
                    None => Ok(()),
                }
            })
            .await
    }

    async fn suspensions(&self, component: &str) -> Result<Vec<Suspension>, StoreError> {
        let mut ex = self.conn.exec().await?;
        suspensions(ex.rows(statements::suspensions_of(component)).await?)
    }

    async fn is_suspended(
        &self,
        component: &str,
        stream: StreamRef<'_>,
    ) -> Result<bool, StoreError> {
        let mut ex = self.conn.exec().await?;
        let found = ex.rows(statements::suspended(component, stream)).await?;
        Ok(!found.is_empty())
    }
}

impl Editions for SqliteStore {
    /// One read: every edition stream's first row, its fork, grouped by
    /// edition (`events_of_editions` holds just those rows).
    async fn list_editions(&self) -> Result<Vec<EditionSummary>, StoreError> {
        let rows = self
            .conn
            .exec()
            .await?
            .rows(statements::list_editions())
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
    }

    /// One `BEGIN IMMEDIATE` transaction, as a write's: every stream of the
    /// edition ends together, or none does. Main is never touched.
    async fn end_edition(&self, name: &str, meta: &EventMeta) -> Result<u64, StoreError> {
        if name.is_empty() {
            return Err(StoreError::EditionNameRequired);
        }
        self.conn
            .written(async |ex| ex.end_edition(name, meta).await)
            .await
    }
}

/// `(id, origin, message, edition, trigger)` rows as outbox entries.
fn outbox_entries(rows: Vec<SqliteRow>) -> Result<Vec<OutboxEntry>, StoreError> {
    let mut entries = Vec::new();
    for row in rows {
        let id: Vec<u8> = row.try_get(0).map_err(unavailable)?;
        let message: Vec<u8> = row.try_get(2).map_err(unavailable)?;
        let trigger: Vec<u8> = row.try_get(4).map_err(unavailable)?;
        entries.push(OutboxEntry {
            id: rows::stream_root(&id)?,
            origin: row.try_get(1).map_err(unavailable)?,
            message: angzarr_ports::angzarr_proto::Any::decode(prost::bytes::Bytes::from(message))
                .map_err(|e| StoreError::transient(undecodable(e)))?,
            edition: row.try_get(3).map_err(unavailable)?,
            trigger: angzarr_ports::angzarr_proto::v1::EventRef::decode(prost::bytes::Bytes::from(
                trigger,
            ))
            .map_err(|e| StoreError::transient(undecodable(e)))?,
        });
    }
    Ok(entries)
}

impl Outbox for SqliteStore {
    async fn pending(&self, limit: usize) -> Result<Vec<OutboxEntry>, StoreError> {
        let rows = self
            .conn
            .exec()
            .await?
            .rows(statements::pending(limit))
            .await?;
        outbox_entries(rows)
    }

    async fn clear(&self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        self.conn
            .written(async |ex| ex.clear_owned(owner, ids).await)
            .await
    }
}

impl ReadStore for SqliteStore {
    type Reads<'s> = SqliteRead<'s>;

    /// A deferred `BEGIN`, which takes no lock, and a first read at once:
    /// under WAL a read transaction's moment is its first read's. It runs
    /// on a store opened by [`to_read`](crate::connect::to_read),
    /// and waits on no writer.
    ///
    /// A store on a file reads on one of the read-only connections it holds
    /// for its units (see [`Conn`]), not on its calls', so the handle goes
    /// on serving writes and reads while the unit is open, and the unit
    /// keeps the moment it began. A connection a unit read on serves the
    /// next: the unit's end rolls its transaction back before the
    /// connection is taken again (see [`pool`]), so the next unit begins a
    /// moment of its own. A store in memory has one connection, since a
    /// second would be another database, and no snapshot a writer could not
    /// disturb: its unit holds that connection, and the handle serves
    /// nothing else until the unit is dropped (a call waiting for it gives
    /// up after [`BUSY_TIMEOUT`]).
    async fn begin_read(&self) -> Result<SqliteRead<'_>, StoreError> {
        let mut ex = Exec {
            conn: self.conn.reading().await?,
            sent: &self.conn.sent,
            touched: Vec::new(),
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

/// A read-only unit: one SQLite read transaction, seeing the database as
/// it began. Dropped, it ends, having written nothing, and its connection
/// goes back to the store's.
pub struct SqliteRead<'s> {
    ex: Exec<'s, Taken>,
}

impl Drop for SqliteRead<'_> {
    /// The unit's transaction is rolled back on the connection's driver
    /// thread, queued ahead of the connection's return to its pool (see
    /// [`pool`]): nothing here waits, and the next unit to take the
    /// connection finds it outside any transaction.
    fn drop(&mut self) {
        <Sqlite as Database>::TransactionManager::start_rollback(&mut self.ex.conn);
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
    /// Every commit through any store over these connections (the host
    /// shares them, or clones of them, between the stores it wants woken
    /// together): a write, a snapshot, a purge, a dead letter drained or
    /// removed, an outbox entry cleared. A commit over other connections,
    /// this process's or another's, does not reach it: the change token
    /// ([`Watch`]) sees those.
    fn next_commit(&self) -> CommitWait {
        self.signal().wait()
    }

    fn follow(&self) -> Follower {
        self.signal().follow()
    }
}

/// Each follower's place in the feed, in table `feed_cursors` (migration
/// 0015): one statement each, pushed to no follower (a cursor kept touches
/// no stream, so a commit's doorbell has nothing to ring for).
impl FeedCursors for SqliteStore {
    async fn feed_cursor(&self, key: &str) -> Result<Option<ChangeCursor>, StoreError> {
        let mut ex = self.conn.exec().await?;
        let found = ex.rows(statements::feed_cursor(key)).await?;
        let Some(row) = found.into_iter().next() else {
            return Ok(None);
        };
        let cursor: Vec<u8> = row.try_get(0).map_err(unavailable)?;
        Ok(Some(ChangeCursor::from_bytes(cursor)))
    }

    async fn keep_feed_cursor(&self, key: &str, cursor: &ChangeCursor) -> Result<(), StoreError> {
        let mut ex = self.conn.exec().await?;
        ex.execute(statements::keep_feed_cursor(key, cursor.as_bytes())?)
            .await?;
        Ok(())
    }
}

impl Changes for SqliteStore {
    /// The feed kept in the database, in the transactions of the commits it
    /// tells of: it survives a reopen and is the same to every process.
    async fn changes_cursor(&self) -> Result<ChangeCursor, StoreError> {
        let (identity, head) = self.conn.exec().await?.feed().await?;
        Ok(ChangeCursor::at(identity, head))
    }

    async fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> Result<Changed, StoreError> {
        let mut ex = self.conn.exec().await?;
        let (identity, head) = ex.feed().await?;
        let floor = head.saturating_sub(statements::CHANGES_KEPT as u64);
        let at = match since.parts() {
            Some((same, position)) if same == identity && (floor..=head).contains(&position) => {
                position
            }
            _ => {
                return Ok(Changed::Overflow {
                    next: ChangeCursor::at(identity, head),
                })
            }
        };
        let taken = ex.rows(statements::changes_after(at, limit.max(1))).await?;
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
    /// [`to_read`](crate::connect::to_read).
    async fn change_token(&self) -> Result<ChangeToken, StoreError> {
        let mut watch = Exec {
            conn: self.conn.watching().await?,
            sent: &self.conn.sent,
            touched: Vec::new(),
        };
        let rows = watch.rows(statements::change_token()).await?;
        let row = rows.first().ok_or_else(no_data_version)?;
        let version: i64 = row.try_get(0).map_err(unavailable)?;
        let changes: i64 = row.try_get(1).map_err(unavailable)?;
        // Their bits as they are: a token is only compared for equality.
        Ok(ChangeToken::new([version as u64, changes as u64]))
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
            .moment(async |moment| {
                let pages = moment
                    .pages(stream, statements::until(stream, until))
                    .await?;
                let head = moment.head(stream).await?;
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
            .moment(async |moment| {
                let candidates = moment
                    .rows(statements::correlated_streams(correlation_id, aggregate))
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
                    let pages = moment
                        .pages(stream, statements::of_correlation(stream, correlation_id))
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
                Ok(books)
            })
            .await
    }
}

impl ListStreams for SqliteStore {
    /// Every stream, or one aggregate's, each with its head, a stream at a
    /// time ([`statements::stream_after`]): two seeks of the key per
    /// stream, no event read, so the cost is per stream (decision 14.166).
    /// Not one snapshot: a stream written while it lists is listed with
    /// the head it had when reached.
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        let mut exec = self.conn.exec().await?;
        let mut heads = Vec::new();
        let mut after = None;
        loop {
            let rows = exec
                .rows(statements::stream_after(aggregate, after.as_ref()))
                .await?;
            let Some(row) = rows.first() else {
                return Ok(heads);
            };
            let domain: String = row.try_get(0).map_err(unavailable)?;
            let edition: String = row.try_get(1).map_err(unavailable)?;
            let root: Vec<u8> = row.try_get(2).map_err(unavailable)?;
            let head: i64 = row.try_get(3).map_err(unavailable)?;
            let cover = rows::cover::<SqliteDialect>(&domain, edition.clone(), &root)?;
            heads.push((cover, u64::try_from(head).unwrap_or_default()));
            after = Some((domain, edition, root));
        }
    }
}

impl Processed for SqliteStore {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        let rows = self
            .conn
            .exec()
            .await?
            .rows(statements::handler_positions(handler))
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
    }
}

/// A row's stream: its key, from its first three columns, and its cover.
fn stored_stream(row: &SqliteRow) -> Result<(StoredKey, Cover), StoreError> {
    let aggregate: String = row.try_get(0).map_err(unavailable)?;
    let edition: String = row.try_get(1).map_err(unavailable)?;
    let root: Vec<u8> = row.try_get(2).map_err(unavailable)?;
    let cover = rows::cover::<SqliteDialect>(&aggregate, edition.clone(), &root)?;
    Ok(((aggregate, edition, root), cover))
}

/// The position in `row`'s columns `(next, waiting)` from `first` on.
fn stored_position(row: &SqliteRow, first: usize) -> Result<Position, StoreError> {
    let next: i64 = row.try_get(first).map_err(unavailable)?;
    let waiting: Option<String> = row.try_get(first + 1).map_err(unavailable)?;
    Ok(Position {
        next: next.unsigned_abs(),
        waiting: waiting.as_deref().map(Waiting::of_code),
    })
}

/// The snapshot in a `(snapshot, wire, ..)` row on `stream`, decoded as the
/// wire version that wrote it.
fn stored_snapshot(stream: StreamRef<'_>, row: &SqliteRow) -> Result<Snapshot, StoreError> {
    let bytes: Vec<u8> = row.try_get(0).map_err(unavailable)?;
    let wire: i64 = row.try_get(1).map_err(unavailable)?;
    rows::snapshot(&stream.to_cover(), wire, &bytes)
}

/// The version in a `(state, wire, version)` row.
fn state_version(row: &SqliteRow) -> Result<u64, StoreError> {
    let version: i64 = row.try_get(2).map_err(unavailable)?;
    Ok(version.unsigned_abs())
}

/// The snapshot bytes of a row of `statements::export_snapshots`, on
/// `stream`, as the current version writes them.
fn exported_snapshot(stream: &Cover, row: &SqliteRow) -> Result<Vec<u8>, StoreError> {
    let stored: Vec<u8> = row.try_get(4).map_err(unavailable)?;
    let wire: i64 = row.try_get(5).map_err(unavailable)?;
    rows::current_snapshot(stream, wire, stored)
}

/// Each stream's export rows, gathered table by table: a stream's pages
/// first, then its snapshot, its positions, its reactors' states and its
/// letters, as the tables are read in that order.
#[derive(Default)]
struct Gathered(BTreeMap<StoredKey, Vec<ExportRow>>);

impl Gathered {
    /// Add one row of each of `rows`, its stream from its first columns
    /// and the rest made by `make`.
    fn add(
        &mut self,
        rows: Vec<SqliteRow>,
        mut make: impl FnMut(Cover, &SqliteRow) -> Result<ExportRow, StoreError>,
    ) -> Result<(), StoreError> {
        for row in rows {
            let (key, cover) = stored_stream(&row)?;
            let exported = make(cover, &row)?;
            self.0.entry(key).or_default().push(exported);
        }
        Ok(())
    }
}

/// How many pages one insert statement takes: each binds ten values, well
/// under SQLite's limit on a statement's variables.
const IMPORT_CHUNK: usize = 256;

impl<C: DerefMut<Target = SqliteConnection>> Exec<'_, C> {
    /// Land a checked import plan into this transaction: refused
    /// [`StoreError::ImportTargetNotEmpty`] if the store holds a row; its
    /// streams' pages under migration 0011's bulk-load mark, each stream
    /// touched once; then its snapshots, positions, reactors' states, dead
    /// letters and suspensions.
    async fn land_import(&mut self, plan: &ImportPlan) -> Result<(), StoreError> {
        if !self.rows(statements::holds_any_row()).await?.is_empty() {
            return Err(StoreError::ImportTargetNotEmpty);
        }
        self.execute(statements::remint_identity()).await?;
        self.execute(statements::bulk_load_begin()?).await?;
        for planned in &plan.streams {
            for chunk in planned.pages.chunks(IMPORT_CHUNK) {
                let insert = statements::insert_pages::<SqliteDialect>(&planned.stream, chunk)?;
                self.execute(insert).await?;
            }
            let stream = StreamRef::try_from(&planned.stream)?;
            let head = head_after(planned.pages.last()).next_sequence;
            self.touch(stream, false, head).await?;
        }
        self.execute(statements::bulk_load_end()).await?;
        for (stream, snapshot) in &plan.snapshots {
            let key = statements::snapshot_key(StreamRef::try_from(stream)?);
            self.execute(statements::upsert_snapshot::<Snapshots>(key, snapshot)?)
                .await?;
        }
        for (stream, reactor, state) in &plan.reactor_states {
            let key = statements::reactor_key(PositionKey {
                handler: reactor,
                stream: StreamRef::try_from(stream)?,
            });
            self.execute(statements::upsert_snapshot::<ReactorStates>(key, state)?)
                .await?;
        }
        for (stream, handler, position) in &plan.positions {
            let row = statements::import_position(StreamRef::try_from(stream)?, handler, position)?;
            self.execute(row).await?;
        }
        for kept in &plan.dead_letters {
            self.execute(statements::import_dead_letter(kept)?).await?;
            for (n, replay) in kept.replays.iter().enumerate() {
                self.execute(statements::put_replay(kept.id, n as u64, replay)?)
                    .await?;
            }
            if let Some(stream) = &kept.parks {
                let owner = &kept.letter.letter.source_component;
                let put = statements::put_park(kept.id, owner, StreamRef::try_from(stream)?);
                self.execute(put).await?;
            }
        }
        for suspension in &plan.suspensions {
            self.execute(statements::put_suspension(suspension)?)
                .await?;
        }
        Ok(())
    }
}

impl Import for SqliteStore {
    /// The rows judged whole ([`angzarr_ports::import::plan`]), then one
    /// `BEGIN IMMEDIATE` transaction, as a write's: the store found empty
    /// and every row landed, or nothing is.
    async fn import(&self, rows: &[ImportRow]) -> Result<Imported, StoreError> {
        let plan = angzarr_ports::import::plan(rows)?;
        self.conn
            .written(async |ex| {
                ex.land_import(&plan).await?;
                Ok(plan.imported)
            })
            .await
    }
}

impl Export for SqliteStore {
    fn backend(&self) -> &str {
        env!("CARGO_PKG_NAME")
    }

    /// Every table's rows in one read transaction, a deferred `BEGIN`
    /// (under WAL its moment is its first read's, and it waits on no
    /// writer), so on a store opened by
    /// [`to_read`](crate::connect::to_read) too; gathered by
    /// stream in the key's order, then the suspensions in their order,
    /// then the pending outbox. Pages,
    /// snapshots, reactors' states and letters are given as their columns hold them.
    async fn export(&self) -> Result<Vec<ExportRow>, StoreError> {
        self.conn
            .moment(async |moment| {
                let mut gathered = Gathered::default();
                let pages = moment.rows(statements::export_pages()).await?;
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
                let snapshots = moment
                    .rows(statements::export_snapshots::<Snapshots>())
                    .await?;
                gathered.add(snapshots, |stream, row| {
                    let stored = exported_snapshot(&stream, row)?;
                    Ok(ExportRow::Snapshot { stream, stored })
                })?;
                let positions = moment.rows(statements::export_positions()).await?;
                gathered.add(positions, |stream, row| {
                    Ok(ExportRow::Position {
                        stream,
                        handler: row.try_get(3).map_err(unavailable)?,
                        position: stored_position(row, 4)?,
                    })
                })?;
                let states = moment
                    .rows(statements::export_snapshots::<ReactorStates>())
                    .await?;
                gathered.add(states, |stream, row| {
                    Ok(ExportRow::ReactorState {
                        reactor: row.try_get(3).map_err(unavailable)?,
                        stored: exported_snapshot(&stream, row)?,
                        stream,
                    })
                })?;
                let mut replays = moment.replays(statements::export_replays(), &[]).await?;
                let mut parks = moment.parks(statements::export_parks()).await?;
                let letters = moment.rows(statements::export_dead_letters()).await?;
                gathered.add(letters, |stream, row| {
                    let kind: i64 = row.try_get(3).map_err(unavailable)?;
                    let at: Vec<u8> = row.try_get(4).map_err(unavailable)?;
                    let id: i64 = row.try_get(7).map_err(unavailable)?;
                    let id = LetterId(id.unsigned_abs());
                    Ok(ExportRow::DeadLetter {
                        at: rows::letter_place(&stream, kind, &at)?,
                        stream,
                        component: row.try_get(5).map_err(unavailable)?,
                        stored: row.try_get(6).map_err(unavailable)?,
                        id,
                        replays: replays.remove(&id).unwrap_or_default(),
                        parks: parks.remove(&id),
                    })
                })?;
                let held = moment.rows(statements::export_suspensions()).await?;
                let pending = moment.rows(statements::pending(usize::MAX)).await?;
                let outbox = outbox_entries(pending)?;
                let mut rows: Vec<ExportRow> = gathered.0.into_values().flatten().collect();
                rows.extend(suspensions(held)?.into_iter().map(ExportRow::Suspension));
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
#[path = "handover.test.rs"]
mod handover_tests;

#[cfg(test)]
#[path = "held.test.rs"]
mod held_tests;

#[cfg(test)]
#[path = "probe_write.test.rs"]
mod probe_write_tests;

#[cfg(test)]
#[path = "runtime_state.test.rs"]
mod runtime_state_tests;

#[cfg(test)]
#[path = "feed_cursors.test.rs"]
mod feed_cursors_tests;

#[cfg(all(test, feature = "purge"))]
#[path = "purged_bytes.test.rs"]
mod purged_bytes_tests;
