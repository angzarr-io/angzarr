//! Postgres: the SQL stores' statements and what they do on a connection
//! (angzarr-store-sql), run by sqlx over the host's pool
//! ([`PostgresConnections`]); the schema created by `migrations/postgres/`, run
//! only when the host or a deploy step asks
//! ([`PostgresSchema`](crate::PostgresSchema)).
//!
//! More than one process may write to the database, so who comes first is the
//! database's to say. A write is one READ COMMITTED transaction, begun and
//! committed inside the call. Before it reads anything it waits for the
//! database's locks on what it decides on ([`Locks`]), for each at most
//! [`Settings::lock_timeout`]; every statement after that reads what the writer
//! before it left. So a stream is as long as the write expects, or the write is
//! refused, whichever process the other writer is in; writes on other streams do
//! not wait. A process that stops in the middle of a write holds the others up for
//! at most [`Settings::idle_timeout`]. The events' primary key and a trigger hold a
//! stream dense under whatever else inserts. A deadlock, or a wait for a lock too
//! long, is transient: the call is retried.
//!
//! A server that says nothing is waited for at most [`Settings::answer_timeout`], in
//! every call, and its connection is then closed: the call fails, and the next one
//! has another.
//!
//! A read of more than one statement, and a read unit, run in one
//! `REPEATABLE READ READ ONLY` transaction, one moment; a read of one statement
//! runs by itself, or where the schema is named
//! ([`PostgresConnections::in_schema`]) in a transaction that says it.
//!
//! A commit is handed to the followers of every store over the same connections,
//! in this process only ([`CommitNotify`]).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use angzarr_ports::admission;
use angzarr_ports::angzarr_proto::v1::{Cover, EventMeta, EventPage, Snapshot};
use angzarr_ports::buffer::{Buffer, Ids, LineFacts, TakeIn, TakenIn};
use angzarr_ports::outbox::Step;
use angzarr_ports::{
    Begun, CommitNotify, CommitSignal, CommitWait, DeadLetterStore, EventStore, Export, ExportRow,
    Follower, Head, Import, ImportRow, Imported, Letter, LetterId, ListStreams, PositionKey,
    PositionStore, Processed, ReadStore, ReadUnit, ReadUntilTime, RuntimeStore, SignedDuration,
    Slice, SnapshotStore, Standing, Start, StoreError, StreamRef, Suspended, Suspension, Time,
    Timestamp, Touched, Uuid, Write, Written,
};
use angzarr_store_sql::schema::{BufferedFacts, Outbox};
use angzarr_store_sql::{buffer, Dialect, Listed, Session, SqlRunner, SqlStatement};
use sea_query::{Cond, Condition, Expr, SimpleExpr};
use sqlx::postgres::{PgPool, PgRow};
use sqlx::Row;

use crate::error::{refused, unavailable, unconnected};
use crate::lent::Lent;
use crate::statements;

/// Postgres's words in the SQL stores' statements, and this crate's errors in
/// their answers.
pub struct PostgresDialect;

impl Dialect for PostgresDialect {
    const RANDOM_IDENTITY: &'static str = "uuid_send(gen_random_uuid())";
    const PAYLOAD_FORMAT: Option<&'static str> = Some("protobuf");

    fn next_id() -> SimpleExpr {
        Expr::cust("DEFAULT")
    }

    /// Of the statement as it runs, not of its transaction as it began: one that
    /// waited for a lock meanwhile is not early.
    fn clock(_: Timestamp) -> SimpleExpr {
        Expr::cust("(extract(epoch FROM clock_timestamp()) * 1000000000)::bigint")
    }

    fn page_holds(marker: Vec<u8>) -> Condition {
        Cond::all().add(Expr::cust_with_values("position($1 IN page) > 0", [marker]))
    }

    fn unavailable(error: sqlx::Error) -> StoreError {
        unavailable(error)
    }

    fn unbuildable(error: sea_query::error::Error) -> StoreError {
        unavailable(error)
    }
}

/// How long a write waits for another's locks, unless the host says
/// ([`Settings::lock_timeout`]). A write holds its locks for milliseconds; five
/// seconds outlasts a queue of many writers', and is short enough that a lock held
/// by something stuck surfaces as an error (transient: the call is retried)
/// rather than a hang.
pub const LOCK_TIMEOUT: SignedDuration = SignedDuration::from_secs(5);

/// How long a write may leave the server waiting for its next statement, unless
/// the host says ([`Settings::idle_timeout`]). A write does nothing between two
/// statements but encode and decode, which takes milliseconds; ten seconds is
/// reached only by a process that is paused or gone.
pub const IDLE_TIMEOUT: SignedDuration = SignedDuration::from_secs(10);

/// How long the server may be silent while a call waits for it, unless the host
/// says ([`Settings::answer_timeout`]). Nearly every statement of a store's is
/// answered in milliseconds, and a delete of a million events in seconds.
pub const ANSWER_TIMEOUT: SignedDuration = SignedDuration::from_secs(60);

/// What the host sets of a store's behaviour.
#[derive(Clone, Debug)]
pub struct Settings {
    /// How long a write waits for each of its locks that another holds
    /// ([`LOCK_TIMEOUT`]): one that takes several can wait for longer in all.
    pub lock_timeout: SignedDuration,
    /// How long a write's transaction may be idle between two of its statements
    /// ([`IDLE_TIMEOUT`]). The server then ends it and lets its locks go, so a
    /// process that is stuck or gone holds up no other. The write, if it goes on,
    /// has landed nothing and is told so: as contention, whose call is retried, or
    /// as a server that is away, where all it finds is its connection closed.
    pub idle_timeout: SignedDuration,
    /// How long the server may say nothing while a call waits for it
    /// ([`ANSWER_TIMEOUT`]), on the host's time. A machine or a network that is gone
    /// without a word ends nothing by itself: past this the call fails as with a
    /// server that is away, and its connection is dropped. Counted anew for each
    /// statement and each row, so a call of many (an import, an export) runs for as
    /// long as it goes on. A run of migrations has no limit.
    ///
    /// Longer than [`Settings::lock_timeout`], and than the longest statement takes to
    /// begin its answer: a healthy one that is cut off is rolled back, and cut off
    /// again at every try. That is a delete, one statement for all of a stream's
    /// events. For a stream of very many, delete through a store of its own, opened
    /// over the same [`PostgresConnections`] with a limit long enough.
    pub answer_timeout: SignedDuration,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            lock_timeout: LOCK_TIMEOUT,
            idle_timeout: IDLE_TIMEOUT,
            answer_timeout: ANSWER_TIMEOUT,
        }
    }
}

/// The host's pool, as the stores over it share it: the pool, and the
/// commit signal every store over these connections (or clones of them)
/// pushes its commits to. A store opens no connection of its own: it takes
/// the pool's, and a read unit holds one of them until it ends.
#[derive(Clone)]
pub struct PostgresConnections {
    pool: PgPool,
    time: Arc<dyn Time>,
    signal: CommitSignal,
    /// The schema of the tables; `None` leaves it to the database.
    schema: Option<Arc<str>>,
}

impl PostgresConnections {
    /// The connections of `pool`, the host's, with a commit signal of their own.
    /// `time`, the host's, says when a server has been silent for too long
    /// ([`Settings::answer_timeout`]): one that lets no time pass
    /// ([`Inert`](angzarr_ports::time::Inert)) finds it so at once.
    pub fn new(pool: PgPool, time: Arc<dyn Time>) -> PostgresConnections {
        PostgresConnections {
            pool,
            time,
            signal: CommitSignal::new(),
            schema: None,
        }
    }

    /// The same, for the tables in the database's schema `name` and no others. Each
    /// transaction is told the name as it begins, in the message that begins it, and a
    /// read is a transaction too. So it holds whichever server connection a pooler
    /// between, such as PgBouncer, gives the transaction, and nothing of it stays there
    /// for the pooler's next client. Not said once as a connection begins: a pooler
    /// forgets that, or leaves it to another component.
    #[must_use]
    pub fn in_schema(self, name: &str) -> PostgresConnections {
        PostgresConnections {
            schema: Some(name.into()),
            ..self
        }
    }

    /// The pool, as the host gave it.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// The host's.
    pub(crate) fn time(&self) -> &Arc<dyn Time> {
        &self.time
    }

    /// The schema that they are for, if one is named.
    pub(crate) fn schema(&self) -> Option<&str> {
        self.schema.as_deref()
    }

    /// A connection of the pool, which knows nothing of the schema.
    pub(crate) async fn acquire(&self, settings: &Settings) -> Result<Lent, StoreError> {
        let taken = self.pool.acquire().await;
        let taken = taken.map_err(|error| self.unconnected(error))?;
        Ok(Lent::new(taken, Arc::clone(&self.time), settings))
    }

    /// A transaction on a connection of the pool, begun by `begin`.
    pub(crate) async fn begin(
        &self,
        begin: String,
        settings: &Settings,
    ) -> Result<Lent, StoreError> {
        let mut conn = self.acquire(settings).await?;
        let begin = match self.schema() {
            Some(name) => format!("{begin}; SET LOCAL search_path = {}", quoted(name)),
            None => begin,
        };
        conn.begin(begin).await.map_err(unavailable)?;
        Ok(conn)
    }

    /// A connection for one statement that only reads: in a transaction, where it has to
    /// be told its schema.
    pub(crate) async fn one_read(&self, settings: &Settings) -> Result<Lent, StoreError> {
        match self.schema {
            Some(_) => self.begin("BEGIN READ ONLY".to_string(), settings).await,
            None => self.acquire(settings).await,
        }
    }

    fn unconnected(&self, error: sqlx::Error) -> StoreError {
        let more = self.pool.size() < self.pool.options().get_max_connections();
        unconnected(error, more)
    }

    /// What an operator finds the database by: its server and its name, and no
    /// user or password.
    fn name(&self) -> String {
        let options = self.pool.connect_options();
        let database = (options.get_database()).unwrap_or_else(|| options.get_username());
        format!(
            "postgres://{}:{}/{database}",
            options.get_host(),
            options.get_port()
        )
    }
}

/// The `BEGIN` of a read of one moment: its first read fixes the moment that
/// every later one reads.
const READ_MOMENT: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";

/// The `BEGIN` of whatever writes: each statement reads what was committed before
/// it, whatever isolation the database gives a transaction that names none. A
/// longer moment would be the one from before the wait for the locks.
const WRITE: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";

/// `name` as an identifier of Postgres's, whatever is in it.
pub(crate) fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The `BEGIN` of a migrator: it waits as long as the writes before it take.
pub(crate) fn begin_migrating() -> String {
    format!("{WRITE}; {}", idle_for(IDLE_TIMEOUT))
}

/// The `BEGIN` of a write, each of its waits for a lock bounded, and how long it may
/// leave the server waiting.
pub(crate) fn begin_write(settings: &Settings) -> String {
    format!(
        "{WRITE}; SET LOCAL lock_timeout = {}; {}",
        millis(settings.lock_timeout),
        idle_for(settings.idle_timeout),
    )
}

fn idle_for(limit: SignedDuration) -> String {
    let limit = millis(limit);
    format!("SET LOCAL idle_in_transaction_session_timeout = {limit}")
}

/// `limit` as a setting of Postgres's: whole milliseconds, never 0, which is no
/// limit.
fn millis(limit: SignedDuration) -> i128 {
    limit.as_millis().clamp(1, i128::from(i32::MAX))
}

/// What a write waits for before it reads: a lock of the database's by name for
/// each thing it decides on, shared or its own, held until its transaction ends.
/// Always waited for in this order, so that no two writes wait for each other:
/// - the format, shared by every write, a migrator's and an import's alone;
/// - each position, then each stream, by name: a position that a write moves or
///   fails at is its alone, and so is the stream it appends to or deletes. The
///   stream of a failure is shared, so that no delete of it comes between;
/// - the dead letters, alone, where one is kept or its handler resumed: they are
///   counted towards suspending the handler, and their ids grow in the order that
///   they are committed in. Every handler's failures share it, so a write that only
///   keeps one waits for it when all else is read
///   ([`Session::alone_with_dead_letters`]). One that moves a position too waits
///   for it here: the move takes a dead letter, whose row a resume that has this
///   lock may want.
pub(crate) struct Locks {
    names: Vec<String>,
    alone: Vec<bool>,
}

impl Locks {
    const FORMAT: &'static str = "angzarr format";
    const DEAD_LETTERS: &'static str = "angzarr dead letters";

    fn on(name: &str, alone: bool) -> Locks {
        Locks {
            names: vec![name.to_string()],
            alone: vec![alone],
        }
    }

    /// Of a write that decides on nothing it reads but the format.
    fn shared() -> Locks {
        Locks::on(Locks::FORMAT, false)
    }

    /// The whole store's.
    pub(crate) fn whole() -> Locks {
        Locks::on(Locks::FORMAT, true)
    }

    /// Of whoever makes a table that is no store's ([`PostgresTables`](crate::PostgresTables)).
    pub(crate) fn tables() -> Locks {
        Locks::on("angzarr tables", true)
    }

    fn and(mut self, name: &str, alone: bool) -> Locks {
        self.names.push(name.to_string());
        self.alone.push(alone);
        self
    }

    fn of(write: &Write<'_>) -> Locks {
        let failed = write.failure.as_ref().map(|failed| failed.stream);
        let positions = (write.marks.iter().map(|mark| mark.stream)).chain(failed);
        let mut own: BTreeMap<String, bool> = positions
            .map(|stream| (named("angzarr position", write.owner, stream), true))
            .collect();
        own.extend(failed.map(|stream| (stream_name(stream), false)));
        own.extend((write.events.as_ref()).map(|append| (stream_name(append.stream), true)));
        let all = (own.iter()).fold(Locks::shared(), |all, (name, alone)| all.and(name, *alone));
        match failed.is_some() && !write.marks.is_empty() {
            true => all.and(Locks::DEAD_LETTERS, true),
            false => all,
        }
    }
}

/// The name of the lock on `stream`.
fn stream_name(stream: StreamRef<'_>) -> String {
    named("angzarr stream", "", stream)
}

/// The name of the lock on `handler`'s `what` on `stream`: each part that can hold
/// anything follows its length, so that no two are one name.
fn named(what: &str, handler: &str, stream: StreamRef<'_>) -> String {
    let edition = stream.edition.unwrap_or("");
    format!(
        "{what} {}:{handler} {}:{} {}:{edition} {}",
        handler.len(),
        stream.aggregate.len(),
        stream.aggregate,
        edition.len(),
        stream.root,
    )
}

/// `locks` waited for on `conn` and held until its transaction ends.
pub(crate) async fn locked(conn: &mut Lent, locks: Locks) -> Result<(), StoreError> {
    let wanted = sqlx::query(statements::LOCKS)
        .bind(locks.names)
        .bind(locks.alone);
    let (conn, patience) = conn.asks();
    (patience.until(wanted.execute(conn)))
        .await
        .map(drop)
        .map_err(unavailable)
}

/// A store in one Postgres database: a handle over the host's connections
/// ([`PostgresConnections`]), opened only on a schema the build knows and
/// with nothing pending ([`PostgresStore::open`]).
pub struct PostgresStore {
    conn: Conn,
    name: String,
}

/// A handle's connections and settings, with the count of statements this
/// handle sent through them.
struct Conn {
    held: PostgresConnections,
    settings: Settings,
    /// The build's highest migration.
    latest: u64,
    sent: AtomicU64,
}

impl PostgresStore {
    /// The store over `connections`, the host's, refused unless the
    /// database's schema is exactly the build's: a migration pending is
    /// [`StoreError::MigrationsPending`] (Postgres never migrates on open:
    /// [`PostgresSchema`](crate::PostgresSchema) runs them), and whatever the
    /// ports' `validate` refuses (a newer store, a migration failed, changed or
    /// missing) is refused as it says; so are rows of a newer wire package and
    /// tables that are not the migrations'. Nothing is changed.
    pub async fn open(
        connections: PostgresConnections,
        settings: Settings,
    ) -> Result<PostgresStore, StoreError> {
        let latest = crate::migrations::current(&connections, &settings).await?;
        Ok(PostgresStore {
            name: connections.name(),
            conn: Conn {
                held: connections,
                settings,
                latest,
                sent: AtomicU64::new(0),
            },
        })
    }

    /// How many statements this handle has sent the server (`BEGIN` and
    /// `COMMIT` included): what a command costs in round trips.
    pub fn round_trips(&self) -> u64 {
        self.conn.sent.load(Ordering::Relaxed)
    }

    /// The store's connections.
    pub(crate) fn connections(&self) -> &PostgresConnections {
        &self.conn.held
    }
}

/// Statements run in a transaction.
type Within<'a> = Exec<'a>;

impl Conn {
    /// `conn`'s statements, added to this handle's count.
    fn on(&self, conn: Lent) -> Exec<'_> {
        Exec {
            conn,
            sent: &self.sent,
            touched: Vec::new(),
        }
    }

    /// A connection of the pool, outside any transaction.
    async fn exec(&self) -> Result<Exec<'_>, StoreError> {
        Ok(self.on(self.held.one_read(&self.settings).await?))
    }

    async fn begin(&self, begin: String) -> Result<Within<'_>, StoreError> {
        self.sent.fetch_add(1, Ordering::Relaxed);
        Ok(self.on(self.held.begin(begin, &self.settings).await?))
    }

    /// `body` in one write transaction under `locks`, refused where the store is
    /// no longer in the build's format, committed once it succeeds, and the commit
    /// then handed with the streams it touched to the followers of every store
    /// over these connections. Rolled back however else it ends: an error
    /// returned, by a `ROLLBACK` before the call answers, so its locks are let go
    /// at once; a panic, or this future dropped before the commit, by dropping the
    /// connection, whose `ROLLBACK` is sent before it serves again ([`Lent`]).
    async fn written<T>(
        &self,
        locks: Locks,
        body: impl AsyncFnOnce(&mut Within<'_>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let signal = self.held.signal.clone();
        self.committed(locks, body, move |touched| signal.wrote(&touched))
            .await
    }

    /// [`Conn::written`], `tell` given the streams touched once it is committed.
    ///
    /// The `COMMIT` runs in a task of the host's runtime, as sqlx's own return of a
    /// connection to its pool does, and that task tells: a caller that leaves
    /// meanwhile stops neither. Where the server did not say whether it landed
    /// ([`refused`]), or said nothing for too long, the streams are told without
    /// their events, so that a follower reads what is there.
    async fn committed<T>(
        &self,
        locks: Locks,
        body: impl AsyncFnOnce(&mut Within<'_>) -> Result<T, StoreError>,
        tell: impl FnOnce(Vec<Touched>) + Send + 'static,
    ) -> Result<T, StoreError> {
        let mut ex = self.begin(begin_write(&self.settings)).await?;
        let done = async {
            ex.count();
            locked(&mut ex.conn, locks).await?;
            self.known(&mut ex).await?;
            body(&mut ex).await
        };
        let done = done.await;
        ex.count();
        let (tx, mut touched) = (ex.conn, ex.touched);
        let done = match done {
            Ok(done) => done,
            Err(failed) => {
                tx.rollback().await;
                return Err(failed);
            }
        };
        let committing = async move {
            let ended = tx.commit().await;
            if !ended.as_ref().is_err_and(refused) {
                if ended.is_err() {
                    touched.iter_mut().for_each(|one| one.pages.clear());
                }
                tell(touched);
            }
            ended
        };
        let ended = sqlx_core::rt::spawn(committing).await;
        ended.map(|()| done).map_err(unavailable)
    }

    /// Refused where a newer release has brought the store to its own format:
    /// asked under the format's lock, so none does between this and the commit.
    async fn known(&self, ex: &mut Within<'_>) -> Result<(), StoreError> {
        let rows = ex.asked(statements::format()).await.map_err(unavailable)?;
        let row = rows.first().ok_or(StoreError::FormatChanged)?;
        let applied: Option<i64> = row.try_get(0).map_err(unavailable)?;
        let wire: Option<i64> = row.try_get(1).map_err(unavailable)?;
        angzarr_store_sql::format::unchanged(applied, wire, self.latest)
    }

    /// `body` in one read transaction, so its reads are one moment.
    async fn moment<T>(
        &self,
        body: impl AsyncFnOnce(&mut Within<'_>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let mut ex = self.begin(READ_MOMENT.to_string()).await?;
        body(&mut ex).await
    }
}

/// Statements run on one connection, each counted.
struct Exec<'a> {
    conn: Lent,
    sent: &'a AtomicU64,
    /// The streams its commit hands to the store's followers.
    touched: Vec<Touched>,
}

impl Exec<'_> {
    fn count(&self) {
        self.sent.fetch_add(1, Ordering::Relaxed);
    }

    /// The rows `statement` answers, or why the server answers none.
    async fn asked(&mut self, statement: impl SqlStatement) -> Result<Vec<PgRow>, sqlx::Error> {
        let statement = statements::postgres(&statement);
        self.count();
        self.conn.rows(statement).await
    }
}

impl SqlRunner for Exec<'_> {
    type Dialect = PostgresDialect;
    type Row = PgRow;

    async fn rows(&mut self, statement: impl SqlStatement) -> Result<Vec<PgRow>, StoreError> {
        self.asked(statement).await.map_err(unavailable)
    }

    async fn execute(&mut self, statement: impl SqlStatement) -> Result<u64, StoreError> {
        let statement = statements::postgres(&statement);
        self.count();
        self.conn.execute(statement).await.map_err(unavailable)
    }
}

/// What the SQL stores do on a connection, Postgres's part.
impl Session for Exec<'_> {
    fn touch(&mut self, stream: StreamRef<'_>, written: &[EventPage]) {
        self.touched
            .push(Touched::wrote(stream.to_cover(), written));
    }

    async fn alone_with_dead_letters(&mut self) -> Result<(), StoreError> {
        self.count();
        locked(&mut self.conn, Locks::on(Locks::DEAD_LETTERS, true)).await
    }

    /// One statement, and so one round trip ([`statements::made_and_waiting`]).
    async fn made_and_waiting(
        &mut self,
        stream: StreamRef<'_>,
        step: &Step<'_>,
    ) -> Result<Vec<(String, u64)>, StoreError> {
        let joined = statements::made_and_waiting(stream, &step.made, &step.asked);
        if let Some(joined) = joined.map_err(PostgresDialect::unbuildable)? {
            return self.entries(joined).await;
        }
        match statements::waiting_for_each(stream, &step.asked) {
            Some(waiting) => self.entries(waiting).await,
            None => Ok(Vec::new()),
        }
    }

    /// One statement ([`statements::streams`]), one moment.
    async fn streams(&mut self, aggregate: Option<&str>) -> Result<Vec<Listed>, StoreError> {
        let rows = self.rows(statements::streams(aggregate)).await?;
        let listed = rows.iter().map(Listed::of::<PostgresDialect>);
        let mut listed = listed.collect::<Result<Vec<_>, _>>()?;
        listed.sort_by(|(one, _), (other, _)| one.cmp(other));
        Ok(listed.into_iter().map(|(_, listed)| listed).collect())
    }
}

// ------------------------------------------------------------ the ports

impl angzarr_ports::Store for PostgresStore {
    fn runtime_store(&self) -> &impl angzarr_ports::RuntimeStore {
        self
    }

    /// The server is there for every copy of the program.
    fn is_shared(&self) -> bool {
        true
    }
}

impl EventStore for PostgresStore {
    /// Its server and database (`postgres://host:port/database`), with no user
    /// or password: what an operator finds it by.
    fn name(&self) -> &str {
        &self.name
    }

    async fn identity(&self) -> Result<Option<Uuid>, StoreError> {
        self.conn.exec().await?.identity().await.map(Some)
    }

    /// One transaction, begun and committed inside the call, that has its
    /// stream, its positions and its dead letters to itself ([`Locks`]): the
    /// stream's length checked against `expected`, its pages inserted and its
    /// snapshot replaced, the positions moved, and the event its owner failed on
    /// kept as its dead letter, the owner suspended if it is one too many.
    /// Nothing is held open after it returns; a failure lands nothing.
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        admission::named(&write)?;
        self.conn
            .written(Locks::of(&write), async |ex| {
                let written = ex.write(&write).await?;
                Touched::within(&mut ex.touched, write.trace);
                Ok(written)
            })
            .await
    }

    /// One statement when the read runs to the end, whatever `from`; otherwise
    /// the range and the head in one read transaction, so they are one moment.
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
            .moment(async |moment| moment.read(stream, from, to).await)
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

    /// The store's identity changed and changed back, committed: a full disk, a
    /// server gone or one that only reads fails it. No follower is told, for
    /// nothing changed.
    async fn probe(&self) -> Result<(), StoreError> {
        let tested = async |ex: &mut Within<'_>| {
            let identity = ex.identity().await?;
            ex.tested(identity).await
        };
        self.conn.committed(Locks::shared(), tested, drop).await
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

impl Buffer for PostgresStore {
    /// One transaction, begun and committed inside the call.
    async fn take_in(&self, taking: TakeIn<'_>, ids: Ids) -> Result<TakenIn, StoreError> {
        let taken = async |ex: &mut Within<'_>| buffer::take_in(ex, taking, ids).await;
        self.conn.written(Locks::shared(), taken).await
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

impl SnapshotStore for PostgresStore {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.conn.exec().await?.read_snapshot(stream).await
    }
}

/// The locks of a write that has the position `key` to itself.
fn alone_at(key: PositionKey<'_>) -> Locks {
    let name = named("angzarr position", key.handler, key.stream);
    Locks::shared().and(&name, true)
}

impl PositionStore for PostgresStore {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        self.conn.exec().await?.position(key).await
    }

    /// One statement in a write transaction that has the position to itself, as a
    /// step's: by the server's clock as it runs, whatever [`Start::now`] says.
    async fn start(&self, start: Start<'_>) -> Result<Begun, StoreError> {
        self.conn
            .written(alone_at(start.key), async |ex| ex.start(&start).await)
            .await
    }

    /// One statement in a write transaction that has the position to itself, as a
    /// step's.
    async fn note_compensation(
        &self,
        key: PositionKey<'_>,
        position: u64,
    ) -> Result<(), StoreError> {
        let noted = async |ex: &mut Within<'_>| ex.note_compensation(key, position).await;
        self.conn.written(alone_at(key), noted).await
    }

    async fn standing(&self, key: PositionKey<'_>) -> Result<Standing, StoreError> {
        self.conn.exec().await?.standing(key).await
    }
}

#[cfg(feature = "delete")]
impl angzarr_ports::Delete for PostgresStore {
    /// One transaction that has the stream to itself, as an append's: it lands
    /// wholly before or wholly after any write to the stream, or not at all.
    ///
    /// No read answers what it removed, but the bytes are the server's to
    /// overwrite. They stay in its files, some of them after a plain `VACUUM` too,
    /// until `VACUUM FULL` has written the tables anew; and in its write-ahead log,
    /// its archive and every backup until those are replaced.
    async fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[angzarr_ports::Hearer<'_>],
    ) -> Result<u64, StoreError> {
        let trace = angzarr_ports::trace::taken();
        self.conn
            .written(
                Locks::shared().and(&stream_name(stream), true),
                async |ex| {
                    let deleted = ex.delete(stream, expected, meta, hearers).await?;
                    Touched::within(&mut ex.touched, trace.as_ref());
                    Ok(deleted)
                },
            )
            .await
    }
}

/// Without the `delete` feature delete is not enabled: the port refuses
/// ([`StoreError::DeleteNotEnabled`]) with no statement sent, and the
/// statements that remove history are not compiled.
#[cfg(not(feature = "delete"))]
impl angzarr_ports::Delete for PostgresStore {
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

impl DeadLetterStore for PostgresStore {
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

    /// Alone with the dead letters, as whatever else changes one.
    async fn give_again(&self, id: LetterId, at: Timestamp) -> Result<bool, StoreError> {
        let locks = Locks::shared().and(Locks::DEAD_LETTERS, true);
        self.conn
            .written(locks, async |ex| ex.give_again(id, at).await)
            .await
    }

    /// Alone with the dead letters, as whatever else takes one.
    async fn discard(&self, id: LetterId, forgets: bool) -> Result<bool, StoreError> {
        let locks = Locks::shared().and(Locks::DEAD_LETTERS, true);
        self.conn
            .written(locks, async |ex| ex.discard(id, forgets).await)
            .await
    }
}

impl RuntimeStore for PostgresStore {
    async fn suspend(&self, suspended: &Suspended) -> Result<(), StoreError> {
        self.conn
            .written(Locks::shared(), async |ex| ex.suspend(suspended).await)
            .await
    }

    /// Alone with the dead letters: a failure that counts lands before it and is
    /// counted no more, or after it.
    async fn resume_suspension(&self, suspension: &Suspension) -> Result<(), StoreError> {
        self.conn
            .written(Locks::shared().and(Locks::DEAD_LETTERS, true), async |ex| {
                ex.resume(suspension).await
            })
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

impl ReadStore for PostgresStore {
    type Reads<'s> = PostgresRead<'s>;

    /// A read transaction on one connection of the pool, its first read at
    /// once: the unit's moment is that read's. The unit holds the connection until
    /// it is dropped; the handle goes on serving writes and reads on the pool's
    /// others.
    async fn begin_read(&self) -> Result<PostgresRead<'_>, StoreError> {
        let mut ex = self.conn.begin(READ_MOMENT.to_string()).await?;
        ex.rows(statements::store_identity()).await?;
        Ok(PostgresRead { ex })
    }
}

/// A read-only unit: one `REPEATABLE READ` transaction, seeing the
/// database as it began. Dropped, it ends, having written nothing, and its
/// connection goes back to the pool, sqlx sending its `ROLLBACK` first.
pub struct PostgresRead<'s> {
    ex: Within<'s>,
}

impl ReadUnit for PostgresRead<'_> {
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

impl CommitNotify for PostgresStore {
    /// Every commit through any store over these connections (the host
    /// shares them, or clones of them, between the stores it wants woken
    /// together). A commit over other connections, this process's or another's,
    /// does not reach it: the process that commits also publishes, and the bus
    /// takes that to the others.
    fn next_commit(&self) -> CommitWait {
        self.connections().signal.wait()
    }

    fn follow(&self) -> Follower {
        self.connections().signal.follow()
    }
}

impl ReadUntilTime for PostgresStore {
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

impl ListStreams for PostgresStore {
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.conn.exec().await?.list_streams(aggregate).await
    }
}

impl Processed for PostgresStore {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.conn.exec().await?.processed(handler).await
    }
}

impl Import for PostgresStore {
    /// The rows judged whole ([`angzarr_ports::import::plan`]), then one
    /// transaction that has the whole store to itself: found empty and every row
    /// landed, or nothing is.
    async fn import(&self, rows: &[ImportRow]) -> Result<Imported, StoreError> {
        let plan = angzarr_ports::import::plan(rows)?;
        self.conn
            .written(Locks::whole(), async |ex| {
                ex.land_import(&plan).await?;
                ex.rows(statements::dead_letter_ids_past_held()).await?;
                Ok(plan.imported)
            })
            .await
    }
}

impl Export for PostgresStore {
    fn backend(&self) -> &str {
        env!("CARGO_PKG_NAME")
    }

    /// Every table's rows in one read transaction, gathered by stream in the
    /// key's order, then the suspensions in their order. Pages, snapshots and dead
    /// letters are given as their columns hold them.
    async fn export(&self) -> Result<Vec<ExportRow>, StoreError> {
        self.conn.moment(async |moment| moment.export().await).await
    }
}

#[cfg(test)]
#[path = "store.test.rs"]
mod tests;
