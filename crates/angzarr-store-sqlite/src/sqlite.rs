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

use std::ops::DerefMut;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use angzarr_ports::angzarr_proto::v1::{Cover, EventMeta, EventPage, Snapshot};
use angzarr_ports::angzarr_proto::wire::WireVersion;
use angzarr_ports::buffer::{Buffer, Ids, LineFacts, TakeIn, TakenIn};
use angzarr_ports::migrate::latest;
use angzarr_ports::{
    Begun, ChangeToken, CommitNotify, CommitSignal, CommitWait, DeadLetterStore, EventStore,
    Export, ExportRow, Follower, Head, Import, ImportRow, Imported, Letter, LetterId, ListStreams,
    PositionKey, PositionStore, Processed, ReadStore, ReadUnit, ReadUntilTime, RuntimeStore,
    SignedDuration, Slice, SnapshotStore, Standing, Start, StoreError, StreamRef, Suspended,
    Suspension, TimeLimit, Timestamp, Touched, Uuid, Watch, WireStamp, Write, Written,
};
use angzarr_ports::{BoxFuture, LockHeld, WriteLockHook};
use angzarr_store_sql::schema::{BufferedFacts, Outbox};
use angzarr_store_sql::{buffer, Dialect, Listed, Session, SqlRunner, SqlStatement};
use sea_query::{Alias, Cond, Condition, Expr, ExprTrait as _, Func, SimpleExpr};
use sqlx::migrate::Migrator;
use sqlx::sqlite::{SqliteConnection, SqlitePool, SqliteRow};
use sqlx::{Connection, Database, Row, Sqlite, Transaction};
use sqlx_core::transaction::TransactionManager;

use crate::connections::{Held, SqliteConnections};
use crate::error::{
    another_store, damaged, no_data_version, unasked, unavailable, Damage, Driven, SqlError,
};
use crate::returns::{HandOver, Taken};
use crate::schema::Events;
use crate::{statements, Integrity};

/// SQLite's words in the SQL stores' statements, and this crate's errors in
/// their answers.
pub struct SqliteDialect;

impl Dialect for SqliteDialect {
    const RANDOM_IDENTITY: &'static str = "randomblob(16)";
    const PAYLOAD_FORMAT: Option<&'static str> = None;

    fn next_id() -> SimpleExpr {
        None::<i64>.into()
    }

    fn clock(caller: Timestamp) -> SimpleExpr {
        statements::instant_column(caller).into()
    }

    fn page_holds(marker: Vec<u8>) -> Condition {
        let found = Func::cust(Alias::new("instr"))
            .arg(Expr::col(Events::Page))
            .arg(marker);
        Cond::all().add(Expr::expr(found).gt(statements::literal(0)))
    }

    fn unavailable(error: sqlx::Error) -> StoreError {
        unavailable(error)
    }

    fn unbuildable(error: sea_query::error::Error) -> StoreError {
        unavailable(error)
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
pub const BUSY_TIMEOUT: SignedDuration = SignedDuration::from_secs(5);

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
    /// The highest migration of the build's.
    latest: u64,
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
    /// with the streams it touched and their events ([`Exec::touched`]), to the followers of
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
        let body = async |ex: &mut Exec<'_, Transaction<'_, Sqlite>>| {
            self.known(ex).await?;
            body(ex).await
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
    #[cfg(feature = "delete")]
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

    /// The write-ahead log emptied on `conn` ([`Conn::erased`]).
    #[cfg(feature = "delete")]
    async fn log_emptied(&self, conn: &mut Taken) -> Result<(), sqlx::Error> {
        // Three here, and the timeout given back on the way back.
        self.sent.fetch_add(4, Ordering::Relaxed);
        crate::connections::log_emptied(conn).await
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
            self.known(ex).await?;
            let identity = ex.identity().await?;
            if opened && identity != self.own_identity().await? {
                return Err(another_store());
            }
            ex.tested(identity).await
        };
        let done = self.committed(tx, body, |_| {}).await;
        self.ended(conn, done).await
    }

    /// Refused where a newer release has brought the store to its own format, one
    /// with no ledger or stamp that this build can ask among them:
    /// asked under the write lock, so none does between this and the commit.
    /// One statement, of the newest row of the ledger and the one row of the
    /// stamp; none in memory, where nothing else reaches the store.
    // @spec STORE-FORMAT-001
    async fn known(&self, ex: &mut Exec<'_, Transaction<'_, Sqlite>>) -> Result<(), StoreError> {
        if self.held.held().in_memory {
            return Ok(());
        }
        let asked = ex.asked(statements::format()).await;
        let rows = asked.map_err(|error| unasked(error, unavailable))?;
        let row = rows.first().ok_or_else(no_data_version)?;
        let applied: Option<i64> = row.try_get(0).map_err(unavailable)?;
        let wire: Option<i64> = row.try_get(1).map_err(unavailable)?;
        angzarr_store_sql::format::unchanged(applied, wire, self.latest)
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
                latest: latest(&crate::migrations::build(migrator)),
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
    /// another connection still holds the file; what a delete removed is then in
    /// it only while such a one reads). Every other store over the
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
    /// stream replays it whole and a later write stores a fresh one. How many were
    /// removed.
    pub async fn delete_snapshots(&self) -> Result<u64, StoreError> {
        self.conn
            .written(async |ex| ex.execute(statements::delete_snapshots()).await)
            .await
    }

    /// Re-encode every page and snapshot an older wire
    /// package wrote as the current one, in one transaction, and raise the stamp's `oldest` to
    /// the current version. Reading never needs it: an old row is decoded as
    /// its own version; it is for the day a decoder is retired.
    pub async fn rewrite_to_current(&self) -> Result<crate::WireRewritten, StoreError> {
        self.conn
            .written(async |ex| crate::stamp::rewrite(&mut ex.conn).await)
            .await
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
    /// A delete's, its rows deleted and its tombstone inserted.
    #[cfg(feature = "delete")]
    Delete,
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

/// Move a file into WAL mode. WAL is the file's own, kept across
/// connections, so this changes a file once and is a no-op after. The move
/// takes the exclusive lock without waiting the busy timeout, failing at
/// once if any connection holds a lock, so after such a failure `BEGIN
/// EXCLUSIVE` waits (the busy timeout) until none does, lets go, and the
/// move is tried again. It cannot run inside a transaction, so it runs
/// before or after migrating, tried `attempts` times. A file system that cannot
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
            Driven::errno(&error).unwrap_or(code as u64),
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
// Every port and capability.

/// Statements run on one connection, each counted.
struct Exec<'a, C> {
    conn: C,
    sent: &'a AtomicU64,
    /// The streams its commit hands to the store's followers.
    touched: Vec<Touched>,
}

impl<C> Exec<'_, C>
where
    C: DerefMut<Target = SqliteConnection> + Send,
{
    fn count(&self) {
        self.sent.fetch_add(1, Ordering::Relaxed);
    }

    /// The rows `statement` answers, or why SQLite answers none.
    async fn asked(&mut self, statement: impl SqlStatement) -> Result<Vec<SqliteRow>, sqlx::Error> {
        let (sql, values) = statements::sqlite(&statement);
        self.count();
        sqlx::query_with(sql, values)
            .fetch_all(&mut *self.conn)
            .await
    }
}

impl<C> SqlRunner for Exec<'_, C>
where
    C: DerefMut<Target = SqliteConnection> + Send,
{
    type Dialect = SqliteDialect;
    type Row = SqliteRow;

    async fn rows(&mut self, statement: impl SqlStatement) -> Result<Vec<SqliteRow>, StoreError> {
        self.asked(statement).await.map_err(unavailable)
    }

    async fn execute(&mut self, statement: impl SqlStatement) -> Result<u64, StoreError> {
        let (sql, values) = statements::sqlite(&statement);
        self.count();
        let done = sqlx::query_with(sql, values)
            .execute(&mut *self.conn)
            .await
            .map_err(unavailable)?;
        Ok(done.rows_affected())
    }
}

/// What the SQL stores do on a connection, SQLite's part. A write holds
/// SQLite's one write lock, so what it reads stays as it is until it ends.
impl<C> Session for Exec<'_, C>
where
    C: DerefMut<Target = SqliteConnection> + Send,
{
    fn touch(&mut self, stream: StreamRef<'_>, written: &[EventPage]) {
        self.touched
            .push(Touched::wrote(stream.to_cover(), written));
    }

    /// One row at a time ([`statements::stream_after`]), a few seeks of the key
    /// per stream.
    async fn streams(&mut self, aggregate: Option<&str>) -> Result<Vec<Listed>, StoreError> {
        let mut streams = Vec::new();
        let mut after = None;
        loop {
            let next = statements::stream_after(aggregate, after.as_ref());
            let rows = self.rows(next).await?;
            let Some(row) = rows.first() else {
                return Ok(streams);
            };
            let (key, listed) = Listed::of::<SqliteDialect>(row)?;
            streams.push(listed);
            after = Some(key);
        }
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
                let written = ex.write(&write).await?;
                Touched::within(&mut ex.touched, write.trace);
                self.midway(Point::Write).await;
                Ok(written)
            })
            .await
    }
}

impl angzarr_ports::Store for SqliteStore {
    fn runtime_store(&self) -> &impl angzarr_ports::RuntimeStore {
        self
    }
}

impl EventStore for SqliteStore {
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
    /// positions upserted, and the event its owner
    /// failed on kept as its dead letter, the owner suspended if it is one too
    /// many. Nothing is held open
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
    fn lock_wait(&self) -> Option<SignedDuration> {
        let wait = self.conn.held.held().calls.options().get_acquire_timeout();
        Some(TimeLimit::from(wait).into())
    }

    /// One statement when the read runs to the end ([`Session::read_to_end`]),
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

    async fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        let mut ex = self.conn.exec().await?;
        ex.open_streams::<Outbox>(hearer, after, limit).await
    }

    async fn waiting(
        &self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<u64>, StoreError> {
        let mut ex = self.conn.exec().await?;
        ex.waiting(stream, hearer, from, limit).await
    }

    async fn backlog(&self, hearers: &[&str]) -> Result<Vec<angzarr_ports::Backlog>, StoreError> {
        let mut ex = self.conn.exec().await?;
        ex.backlog::<Outbox>(hearers).await
    }
}

impl Buffer for SqliteStore {
    /// One transaction, begun and committed inside the call.
    async fn take_in(&self, taking: TakeIn<'_>, ids: Ids) -> Result<TakenIn, StoreError> {
        self.conn
            .written(async |ex| buffer::take_in(ex, taking, ids).await)
            .await
    }

    async fn feed_place(&self, line: StreamRef<'_>) -> Result<Option<Vec<u8>>, StoreError> {
        let mut ex = self.conn.exec().await?;
        buffer::feed_place(&mut ex, line).await
    }

    async fn buffered_facts(
        &self,
        line: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<LineFacts, StoreError> {
        self.conn
            .moment(async |moment| buffer::buffered_facts(moment, line, (from, to)).await)
            .await
    }

    async fn open_lines(
        &self,
        ingester: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        let mut ex = self.conn.exec().await?;
        ex.open_streams::<BufferedFacts>(ingester, after, limit)
            .await
    }

    async fn buffer_backlog(
        &self,
        ingesters: &[&str],
    ) -> Result<Vec<angzarr_ports::Backlog>, StoreError> {
        let mut ex = self.conn.exec().await?;
        ex.backlog::<BufferedFacts>(ingesters).await
    }
}

impl SnapshotStore for SqliteStore {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.conn.exec().await?.read_snapshot(stream).await
    }
}

impl PositionStore for SqliteStore {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        self.conn.exec().await?.position(key).await
    }

    /// One statement in a write transaction, by [`Start::now`]: this database has no
    /// clock but its caller's.
    async fn start(&self, start: Start<'_>) -> Result<Begun, StoreError> {
        self.conn.written(async |ex| ex.start(&start).await).await
    }

    /// One statement in a write transaction.
    async fn note_compensation(
        &self,
        key: PositionKey<'_>,
        position: u64,
    ) -> Result<(), StoreError> {
        self.conn
            .written(async |ex| ex.note_compensation(key, position).await)
            .await
    }

    async fn standing(&self, key: PositionKey<'_>) -> Result<Standing, StoreError> {
        self.conn.exec().await?.standing(key).await
    }
}

#[cfg(feature = "delete")]
impl angzarr_ports::Delete for SqliteStore {
    /// One `BEGIN IMMEDIATE` transaction, as a write's: a delete lands wholly
    /// before or wholly after any write, or not at all. The stream's head
    /// is checked against `expected` inside it, under the write lock
    /// (14.43), so a write landing between the caller's read and the delete
    /// is caught; a refusal rolls back, deleting nothing.
    ///
    /// Then no byte of what it removed is in the database file or its log
    /// ([`Conn::erased`]), unless something else reading or writing the
    /// file at that instant keeps the log from being emptied: the delete
    /// answers all the same, and the next one of any stream, one with
    /// nothing to remove included, or the store's close, finishes it.
    async fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[angzarr_ports::Hearer<'_>],
    ) -> Result<u64, StoreError> {
        let trace = angzarr_ports::trace::taken();
        self.conn
            .erased(async |ex| {
                let deleted = ex.delete(stream, expected, meta, hearers).await?;
                Touched::within(&mut ex.touched, trace.as_ref());
                self.midway(Point::Delete).await;
                Ok(deleted)
            })
            .await
    }
}

/// Without the `delete` feature delete is not enabled: the port refuses
/// ([`StoreError::DeleteNotEnabled`]) with no statement sent, and the
/// statements that remove history are not compiled in.
#[cfg(not(feature = "delete"))]
impl angzarr_ports::Delete for SqliteStore {
    async fn delete(
        &self,
        _stream: StreamRef<'_>,
        _expected: u64,
        _meta: &EventMeta,
        _hearers: &[angzarr_ports::Hearer<'_>],
    ) -> Result<u64, StoreError> {
        Err(StoreError::DeleteNotEnabled)
    }
}

impl DeadLetterStore for SqliteStore {
    /// One statement.
    async fn letters(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        let mut ex = self.conn.exec().await?;
        ex.letters(Some(false), (handler, stream), (after, limit))
            .await
    }

    /// One statement, by the index of migration 0025.
    async fn letters_given_again(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        let mut ex = self.conn.exec().await?;
        ex.letters(Some(true), (handler, stream), (after, limit))
            .await
    }

    /// One update, by the key.
    async fn give_again(&self, id: LetterId, at: Timestamp) -> Result<bool, StoreError> {
        self.conn
            .written(async |ex| ex.give_again(id, at).await)
            .await
    }

    /// One delete, by the key.
    async fn discard(&self, id: LetterId, forgets: bool) -> Result<bool, StoreError> {
        self.conn
            .written(async |ex| ex.discard(id, forgets).await)
            .await
    }
}

/// The runtime's operational state in table `runtime_state` (migrations 0013,
/// 0020 and 0024): a suspension put or lifted is a write as any other, and
/// neither is handed to the store's followers.
impl RuntimeStore for SqliteStore {
    async fn suspend(&self, suspended: &Suspended) -> Result<(), StoreError> {
        self.conn
            .written(async |ex| ex.suspend(suspended).await)
            .await
    }

    /// One delete of exactly its row, none deleted being
    /// [`StoreError::SuspensionNotFound`], and for a whole handler's its
    /// dead letters counting no more, in one transaction.
    async fn resume_suspension(&self, suspension: &Suspension) -> Result<(), StoreError> {
        self.conn
            .written(async |ex| ex.resume(suspension).await)
            .await
    }

    async fn suspensions(&self, component: &str) -> Result<Vec<Suspended>, StoreError> {
        let mut ex = self.conn.exec().await?;
        ex.suspensions(statements::suspensions_of(component)).await
    }

    async fn is_suspended(
        &self,
        component: &str,
        stream: StreamRef<'_>,
    ) -> Result<bool, StoreError> {
        self.conn
            .exec()
            .await?
            .is_suspended(component, stream)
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
    /// connection is taken again (see [`crate::connect`]), so the next unit begins a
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
    /// [`crate::connect`]): nothing here waits, and the next unit to take the
    /// connection finds it outside any transaction.
    fn drop(&mut self) {
        <Sqlite as Database>::TransactionManager::start_rollback(&mut self.ex.conn);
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
        self.ex.read(stream, from, to).await
    }

    async fn head(&mut self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        self.ex.head(stream).await
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        self.ex.read_snapshot(stream).await
    }
}

impl CommitNotify for SqliteStore {
    /// Every commit through any store over these connections (the host
    /// shares them, or clones of them, between the stores it wants woken
    /// together): a write, a snapshot, a delete. A commit over other connections,
    /// this process's or another's, does not reach it: the change token
    /// ([`Watch`]) sees those.
    fn next_commit(&self) -> CommitWait {
        self.signal().wait()
    }

    fn follow(&self) -> Follower {
        self.signal().follow()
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
    /// The prefix recorded at or before `until`, in one read transaction.
    async fn read_until_time(
        &self,
        stream: StreamRef<'_>,
        until: Timestamp,
    ) -> Result<Slice, StoreError> {
        self.conn
            .moment(async |moment| moment.read_until(stream, until).await)
            .await
    }
}

impl ListStreams for SqliteStore {
    /// Not one snapshot: a stream written while it lists is listed with
    /// the head it had when reached.
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.conn.exec().await?.list_streams(aggregate).await
    }
}

impl Processed for SqliteStore {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.conn.exec().await?.processed(handler).await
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
    /// stream in the key's order, then the suspensions in their order. Pages,
    /// snapshots and dead letters are given as their columns hold them.
    async fn export(&self) -> Result<Vec<ExportRow>, StoreError> {
        self.conn.moment(async |moment| moment.export().await).await
    }
}

#[cfg(test)]
#[path = "sqlite.test.rs"]
mod tests;

#[cfg(test)]
#[path = "reads_engine.test.rs"]
mod reads_engine_tests;

#[cfg(test)]
#[path = "rows.test.rs"]
mod rows_tests;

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
#[path = "outbox.test.rs"]
mod outbox_tests;

#[cfg(test)]
#[path = "buffer.test.rs"]
mod buffer_tests;

#[cfg(test)]
#[path = "runtime_state.test.rs"]
mod runtime_state_tests;

#[cfg(all(test, feature = "delete"))]
#[path = "deleted_bytes.test.rs"]
mod deleted_bytes_tests;
