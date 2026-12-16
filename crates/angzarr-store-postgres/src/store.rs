//! Postgres: the shared statements rendered by sea-query's Postgres builder
//! and run on sqlx, over the host's pool ([`PostgresConnections`]); the
//! schema created by `migrations/postgres/`, run only when the host or a
//! deploy step asks ([`PostgresSchema`](crate::PostgresSchema)).
//!
//! Write ordering is the database's, under READ COMMITTED: a write is one
//! transaction, begun and committed inside the call, its waits on a lock
//! bounded by `lock_timeout` ([`Settings::lock_timeout`]). Before it reads
//! the head it expects, a write that appends locks its stream's row of
//! `stream_heads` (making it, at 0, if the stream has none), so a second
//! writer to the stream waits for the first to end and then reads what it
//! left; the table's trigger refuses any event row that does not continue
//! its stream, whoever inserts it. A handler's position moves only over
//! the row at the position it expects, decided on the row's latest version
//! (`statements::put_position`). A deadlock or a
//! lock wait timed out is transient: the call is retried. Every
//! transaction that changes anything logs one commit (the commit log the
//! change token is read from). A transaction rolls back however its call
//! ends short of its commit.
//!
//! A read of more than one statement, and a read unit, run in a
//! `REPEATABLE READ READ ONLY` transaction whose first read fixes its
//! moment. A single read runs on its own.
//!
//! Commits are pushed to the followers of every store over the same
//! connections, in this process only ([`CommitNotify`]); another process's
//! commits are seen by [`Watch`] and the change feed ([`Changes`]).

use std::collections::BTreeMap;
use std::ops::DerefMut;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use angzarr_ports::angzarr_proto::v1::{
    AngzarrDeadLetter, Cover, EditionSummary, EventBook, EventMeta, EventPage, EventRef, Sequence,
    Snapshot,
};
use angzarr_ports::import::ImportPlan;
#[cfg(feature = "purge")]
use angzarr_ports::tombstone;
use angzarr_ports::{
    edition_ended, is_ended, is_fork, Append, Cause, ChangeCursor, ChangeToken, Changed, Changes,
    CommitNotify, CommitSignal, CommitWait, DeadLetter, DeadLetterKey, DeadLetterStore, Editions,
    EventStore, Export, ExportRow, Head, Import, ImportRow, Imported, KeptLetter, LetterCounts,
    LetterId, ListStreams, Mark, Outbox, OutboxEntry, PositionKey, PositionStore, Processed,
    ReadByCorrelation, ReadStore, ReadUnit, ReadUntilTime, Replay, RuntimeStore, Slice,
    SnapshotStore, StoreError, StreamChange, StreamRef, Suspension, Uuid, Watch, Write, Written,
};
use angzarr_store_sql::{rows, Dialect};
use prost::Message;
use prost_types::Timestamp;
use sea_query::{InsertStatement, PostgresQueryBuilder, SelectStatement};
use sea_query_binder::SqlxBinder;
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnection, PgPool, PgRow};
use sqlx::{Connection, Database, Postgres, Row, Transaction, TransactionManager};

use crate::error::{bad_root, unavailable, undecodable, PgError};
use crate::statements::{self, StoredKey};

/// Postgres's dialect of the SQL stores' statements: rendered by
/// sea-query's Postgres builder, main's edition stored as `''` as on every
/// SQL backend, its decoding faults this crate's errors, and its own forms
/// of the dialect's hooks (its `statements`).
pub struct PostgresDialect;

impl Dialect for PostgresDialect {
    type Builder = PostgresQueryBuilder;

    fn unbuildable(error: sea_query::error::Error) -> StoreError {
        unavailable(error)
    }

    fn bad_root(length: usize) -> StoreError {
        bad_root(length)
    }

    fn undecodable(detail: String) -> Cause {
        undecodable(detail)
    }

    fn bad_dead_letter_place(kind: u64, length: usize) -> Cause {
        PgError::BadDeadLetterPlace { kind, length }.cause()
    }

    fn bad_replay_outcome(outcome: String) -> Cause {
        PgError::BadReplayOutcome { outcome }.cause()
    }

    fn put_position(owner: &str, mark: Mark<'_>) -> Result<InsertStatement, StoreError> {
        statements::put_position(owner, mark)
    }

    fn streams_after(
        aggregate: Option<&str>,
        after: Option<&StoredKey>,
        count: u64,
    ) -> SelectStatement {
        statements::streams_after(aggregate, after, count)
    }
}

/// How long a write waits on another's lock before it gives up, unless the
/// host says ([`Settings::lock_timeout`]): Postgres's `lock_timeout`, set
/// for each write's transaction. A write holds its stream's lock for
/// milliseconds; five seconds outlasts a queue of many writers', and is
/// short enough that a lock held by something stuck surfaces as an error
/// (transient: the call is retried) rather than a hang.
pub const LOCK_TIMEOUT: Duration = Duration::from_secs(5);

/// How many changes the feed keeps, unless the host says
/// ([`Settings::changes_kept`]): a cursor older than they reach is an
/// overflow.
pub const CHANGES_KEPT: u64 = 65_536;

/// How many logged commits the commit log keeps, unless the host says
/// ([`Settings::commits_kept`]): what a change token counts.
pub const COMMITS_KEPT: u64 = 4_096;

/// What the host sets of a store's behaviour; every default overridable.
#[derive(Clone, Debug)]
pub struct Settings {
    /// How long a write waits on another's lock ([`LOCK_TIMEOUT`]).
    pub lock_timeout: Duration,
    /// How many changes the feed keeps ([`CHANGES_KEPT`]).
    pub changes_kept: u64,
    /// How many logged commits the commit log keeps ([`COMMITS_KEPT`]).
    pub commits_kept: u64,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            lock_timeout: LOCK_TIMEOUT,
            changes_kept: CHANGES_KEPT,
            commits_kept: COMMITS_KEPT,
        }
    }
}

impl Settings {
    /// Every how many rows a log is trimmed back to `kept`: a sixteenth of
    /// it, so a trim forgets a little at a time and most writes trim
    /// nothing.
    fn trims_every(kept: u64) -> i64 {
        i64::try_from((kept / 16).max(1)).unwrap_or(i64::MAX)
    }
}

/// The host's pool, as the stores over it share it: the pool, and the
/// commit signal every store over these connections (or clones of them)
/// pushes its commits to. A store opens no connection of its own: it takes
/// the pool's, and a read unit holds one of them until it ends.
#[derive(Clone)]
pub struct PostgresConnections {
    pool: PgPool,
    signal: CommitSignal,
}

impl PostgresConnections {
    /// The connections of `pool`, the host's, with a commit signal of
    /// their own.
    pub fn new(pool: PgPool) -> PostgresConnections {
        PostgresConnections {
            pool,
            signal: CommitSignal::new(),
        }
    }

    /// The pool, as the host gave it.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// A store in one Postgres database: a handle over the host's connections
/// ([`PostgresConnections`]), opened only on a schema the build knows and
/// with nothing pending ([`PostgresStore::open`]).
pub struct PostgresStore {
    conn: Conn,
}

/// A handle's connections and settings, with the count of statements this
/// handle sent through them.
pub(crate) struct Conn {
    held: PostgresConnections,
    settings: Settings,
    sent: AtomicU64,
}

impl PostgresStore {
    /// The store over `connections`, the host's, refused unless the
    /// database's schema is exactly the build's: a migration pending is
    /// [`StoreError::MigrationsPending`] (Postgres never migrates on open:
    /// the owner, 2026-12-16; [`PostgresSchema`](crate::PostgresSchema)
    /// runs them), and whatever the ports' `validate` refuses (a newer
    /// store, a migration failed, changed or missing) is refused as it
    /// says. Nothing is changed.
    pub async fn open(
        connections: PostgresConnections,
        settings: Settings,
    ) -> Result<PostgresStore, StoreError> {
        crate::migrations::current(&connections).await?;
        Ok(PostgresStore {
            conn: Conn {
                held: connections,
                settings,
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

    /// The signal every store over these connections shares.
    fn signal(&self) -> &CommitSignal {
        &self.conn.held.signal
    }

    /// Every snapshot removed: snapshots are a cache, so the next load of
    /// each stream replays it whole. How many were removed.
    pub async fn purge_snapshots(&self) -> Result<u64, StoreError> {
        self.conn
            .written(async |ex| ex.execute(statements::delete_snapshots()).await)
            .await
    }
}

impl Conn {
    /// A connection of the pool, outside any transaction, with the count
    /// its statements are added to.
    async fn exec(&self) -> Result<Exec<'_, PoolConnection<Postgres>>, StoreError> {
        Ok(Exec {
            conn: self.acquire().await?,
            sent: &self.sent,
            settings: &self.settings,
        })
    }

    /// A connection of the pool, outside any transaction: whatever one
    /// still holds open (a host's pool that does not end it as the
    /// connection comes back) is rolled back first.
    async fn acquire(&self) -> Result<PoolConnection<Postgres>, StoreError> {
        let mut conn = self.held.pool.acquire().await.map_err(unavailable)?;
        if <Postgres as Database>::TransactionManager::get_transaction_depth(&conn) > 0 {
            <Postgres as Database>::TransactionManager::rollback(&mut conn)
                .await
                .map_err(unavailable)?;
        }
        Ok(conn)
    }

    /// The `BEGIN` of a write: READ COMMITTED, its waits on a lock bounded.
    fn begin_write(&self) -> String {
        format!(
            "BEGIN ISOLATION LEVEL READ COMMITTED; SET LOCAL lock_timeout = {}",
            self.settings.lock_timeout.as_millis().max(1)
        )
    }

    /// `body` in one write transaction on a connection of the pool, its
    /// commit logged and then committed once it succeeds, the commit then
    /// pushed to the followers of every store over these connections. Rolled
    /// back however else it ends: an error returned, by an explicit
    /// `ROLLBACK` before the call answers; a panic, or this future dropped
    /// before the commit, by dropping the transaction, whose `ROLLBACK`
    /// sqlx sends before the connection serves again.
    async fn written<T>(
        &self,
        body: impl AsyncFnOnce(&mut Exec<'_, Transaction<'_, Postgres>>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let mut conn = self.acquire().await?;
        self.sent.fetch_add(1, Ordering::Relaxed);
        let tx = conn
            .begin_with(self.begin_write())
            .await
            .map_err(unavailable)?;
        let mut ex = Exec {
            conn: tx,
            sent: &self.sent,
            settings: &self.settings,
        };
        let done = match body(&mut ex).await {
            Ok(done) => ex.log_commit().await.map(|()| done),
            Err(error) => Err(error),
        };
        let done = ex.finish(done).await?;
        self.held.signal.notify();
        Ok(done)
    }

    /// `body` in one `REPEATABLE READ READ ONLY` transaction on a
    /// connection of the pool, so its reads are one moment; ended as
    /// [`Conn::written`] ends, with nothing to log or push.
    async fn moment<T>(
        &self,
        body: impl AsyncFnOnce(&mut Exec<'_, Transaction<'_, Postgres>>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let mut conn = self.acquire().await?;
        self.sent.fetch_add(1, Ordering::Relaxed);
        let tx = conn.begin_with(READ_MOMENT).await.map_err(unavailable)?;
        let mut ex = Exec {
            conn: tx,
            sent: &self.sent,
            settings: &self.settings,
        };
        let done = body(&mut ex).await;
        ex.finish(done).await
    }
}

/// The `BEGIN` of a read of one moment: its first read fixes the snapshot
/// every later one reads.
const READ_MOMENT: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";

// ------------------------------------------------------------ the driver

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
    settings: &'a Settings,
}

impl Exec<'_, Transaction<'_, Postgres>> {
    /// The transaction's end: committed if `done` succeeded, else rolled
    /// back before the call answers, so its locks are let go at once; a
    /// failure to end answered in `done`'s place.
    async fn finish<T>(self, done: Result<T, StoreError>) -> Result<T, StoreError> {
        self.count();
        match done {
            Ok(done) => self.conn.commit().await.map(|()| done).map_err(unavailable),
            Err(error) => {
                // Fails, harmlessly, where the connection is gone: the pool
                // drops it.
                self.conn.rollback().await.ok();
                Err(error)
            }
        }
    }
}

impl<C: DerefMut<Target = PgConnection>> Exec<'_, C> {
    fn count(&self) {
        self.sent.fetch_add(1, Ordering::Relaxed);
    }

    /// The rows `statement` answers.
    async fn rows(&mut self, statement: impl SqlxBinder) -> Result<Vec<PgRow>, StoreError> {
        let (sql, values) = statements::postgres(&statement);
        self.count();
        sqlx::query_with(&sql, values)
            .fetch_all(&mut *self.conn)
            .await
            .map_err(unavailable)
    }

    /// `statement` run: how many rows it changed.
    async fn execute(&mut self, statement: impl SqlxBinder) -> Result<u64, StoreError> {
        let (sql, values) = statements::postgres(&statement);
        self.count();
        let done = sqlx::query_with(&sql, values)
            .execute(&mut *self.conn)
            .await
            .map_err(unavailable)?;
        Ok(done.rows_affected())
    }

    /// The one `i64` column of `statement`'s one row, if it has one.
    async fn scalar(&mut self, statement: impl SqlxBinder) -> Result<Option<i64>, StoreError> {
        let rows = self.rows(statement).await?;
        rows.first()
            .map(|row| row.try_get::<Option<i64>, _>(0))
            .transpose()
            .map(Option::flatten)
            .map_err(unavailable)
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
            pages.push(rows::page::<PostgresDialect>(
                &cover, sequence, wire, &bytes,
            )?);
        }
        Ok(pages)
    }

    /// The stream's head as read in its edition.
    async fn head(&mut self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        Ok(head_after(self.last(stream).await?.as_ref()))
    }

    /// The stream's last page as read in its edition, if any.
    async fn last(&mut self, stream: StreamRef<'_>) -> Result<Option<EventPage>, StoreError> {
        let mut last = self.pages(stream, statements::last(stream)).await?;
        Ok(last.pop())
    }

    /// Whether `stream`, an edition's, has ended (decision 14.129): its own
    /// last page is its `EditionEnded`, or a purge's tombstone right after
    /// it (decision 14.144). Main never ends.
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

    /// The pages `from <= sequence < to`, with the stream's head: the
    /// range and then the head, the caller's transaction making them one
    /// moment; or to the end, in one statement.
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
    /// statement: the rows from `from` and the stream's last row.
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
            covers.push(rows::cover::<PostgresDialect>(aggregate, edition, &root)?);
        }
        Ok(covers)
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        let cover = stream.to_cover();
        let rows = self
            .rows(statements::snapshot_of::<PostgresDialect>(&cover))
            .await?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let bytes: Vec<u8> = row.try_get(0).map_err(unavailable)?;
        let wire: i64 = row.try_get(1).map_err(unavailable)?;
        rows::snapshot::<PostgresDialect>(&cover, wire, &bytes).map(Some)
    }

    /// The first sequence of `stream`'s own rows in its edition: none while
    /// it has no row of its own there.
    async fn own_first(&mut self, stream: StreamRef<'_>) -> Result<Option<i64>, StoreError> {
        self.scalar(statements::own_first(stream)).await
    }

    /// Whether a fork of edition `name` remains: some stream holds a row of
    /// it.
    async fn edition_exists(&mut self, name: &str) -> Result<bool, StoreError> {
        let found = self.rows(statements::edition_exists(name)).await?;
        Ok(!found.is_empty())
    }

    /// `stream`'s head row locked until the transaction ends (made at 0
    /// first if the stream has none): the writers of one stream take turns
    /// here, each reading the head the one before it left.
    async fn lock_stream(&mut self, stream: StreamRef<'_>) -> Result<(), StoreError> {
        self.execute(statements::head_row(stream)?).await?;
        self.rows(statements::lock_head(stream)).await.map(drop)
    }

    /// The events of a write, checked against the stream as read in its
    /// edition, nothing yet inserted: whether the stream holds rows of its
    /// own once they land. The caller holds the stream's lock.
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
                    (false, true) => return self.admit_fork(append).await,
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

    /// A fork, admitted: it lands at its own page's sequence, its parent's
    /// head or any sequence below it (14.36, decision 14.107); a parent
    /// edition holds the stream (decision 14.142).
    async fn admit_fork(&mut self, append: Append<'_>) -> Result<bool, StoreError> {
        let Append {
            stream,
            expected,
            pages,
        } = append;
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
        Ok(true)
    }

    /// A step's positions on edition streams, checked: one on a stream with
    /// no row of its own (and none landing in this write) of an edition
    /// that does not exist is refused `EditionNotFound`.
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
        self.execute(statements::insert_pages::<PostgresDialect>(&cover, pages)?)
            .await?;
        Ok(expected + pages.len() as u64)
    }

    /// The stream part of a write: the stream locked if events land on it,
    /// admitted, the step's positions checked against the edition they
    /// name, the pages inserted, the stream touched. The appended stream's
    /// new length.
    async fn land(&mut self, write: &Write<'_>) -> Result<Option<u64>, StoreError> {
        let admitted = match write.events {
            Some(append) => {
                if !append.pages.is_empty() {
                    self.lock_stream(append.stream).await?;
                }
                Some((append, self.admit(append).await?))
            }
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
    /// transaction; every so often it forgets what is past
    /// [`Settings::changes_kept`].
    async fn touch(&mut self, stream: StreamRef<'_>, purged: bool) -> Result<(), StoreError> {
        let seq = self.scalar(statements::touch(stream, purged)?).await?;
        let kept = self.settings.changes_kept;
        if seq.unwrap_or_default() % Settings::trims_every(kept) != 0 {
            return Ok(());
        }
        let boundary = self.rows(statements::trim_boundary(kept)).await?;
        let Some(row) = boundary.first() else {
            return Ok(());
        };
        let tx: i64 = row.try_get(0).map_err(unavailable)?;
        let seq: i64 = row.try_get(1).map_err(unavailable)?;
        self.execute(statements::forget_changes(tx, seq)).await?;
        self.execute(statements::raise_floor(tx, seq))
            .await
            .map(drop)
    }

    /// This transaction's commit, logged; every so often the log forgets
    /// what is past [`Settings::commits_kept`] and its epoch moves.
    async fn log_commit(&mut self) -> Result<(), StoreError> {
        let seq = self.scalar(statements::log_commit()).await?.unwrap_or(0);
        let kept = self.settings.commits_kept;
        if seq % Settings::trims_every(kept) != 0 {
            return Ok(());
        }
        let through = seq.saturating_sub(i64::try_from(kept).unwrap_or(i64::MAX));
        self.execute(statements::forget_commits(through)).await?;
        self.execute(statements::raise_epoch()).await.map(drop)
    }

    /// `owner`'s `mark`, landed only over the position it expects: refused
    /// [`StoreError::PositionMoved`] otherwise, with the position found.
    async fn put_position(&mut self, owner: &str, mark: Mark<'_>) -> Result<(), StoreError> {
        if self
            .execute(PostgresDialect::put_position(owner, mark)?)
            .await?
            == 1
        {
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

    async fn position(&mut self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        let next = self.scalar(statements::position(key)).await?;
        Ok(next.unwrap_or(0).unsigned_abs())
    }

    async fn remove_letters(&mut self, keys: &[DeadLetterKey<'_>]) -> Result<u64, StoreError> {
        let mut removed = 0;
        for key in keys {
            removed += self.execute(statements::remove_dead_letter(*key)).await?;
        }
        Ok(removed)
    }

    /// Clear `owner`'s pending entries of `ids`: how many were.
    async fn clear_owned(&mut self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        let mut cleared = 0;
        for id in ids {
            cleared += self.execute(statements::clear(*id, owner)).await?;
        }
        Ok(cleared)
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
            letters.push(rows::dead_letter::<PostgresDialect>(
                &cover, kind, &at, &letter,
            )?);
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
                letter: rows::dead_letter::<PostgresDialect>(&cover, kind, &at, &letter)?,
                replays: Vec::new(),
            });
        }
        let ids: Vec<LetterId> = kept.iter().map(|kept| kept.id).collect();
        let mut replays = self.replays(statements::replays_of(&ids), &kept).await?;
        for kept in &mut kept {
            kept.replays = replays.remove(&kept.id).unwrap_or_default();
        }
        Ok(kept)
    }

    /// Replay rows, `(letter, n, replayed_at, outcome, outcome_at,
    /// why_kind, why)` each, decoded by letter id.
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
            let replay = replay_row(&cover, &row)?;
            replays.entry(id).or_default().push(replay);
        }
        Ok(replays)
    }

    /// Every letter about `stream`, in key order.
    async fn letters_of(&mut self, stream: StreamRef<'_>) -> Result<Vec<DeadLetter>, StoreError> {
        self.dead_letters(stream, statements::dead_letters_of(stream))
            .await
    }

    /// Delete every letter about `stream`: how many.
    async fn delete_letters(&mut self, stream: StreamRef<'_>) -> Result<u64, StoreError> {
        self.execute(statements::delete_dead_letters(stream)).await
    }

    /// `EndEdition` in the caller's transaction: an `EditionEnded` stamped
    /// `meta` at the head of each stream forked in edition `name` not yet
    /// ended, each locked and touched. How many it ended.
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
            let root = rows::stream_root::<PostgresDialect>(&root)?;
            let stream = StreamRef::in_edition(&aggregate, name, root);
            self.lock_stream(stream).await?;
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

/// A replay row, `(letter, n, replayed_at, outcome, outcome_at, why_kind,
/// why)`, decoded about the letter on `cover`.
fn replay_row(cover: &Cover, row: &PgRow) -> Result<Replay, StoreError> {
    let replayed_at: Vec<u8> = row.try_get(2).map_err(unavailable)?;
    let outcome: String = row.try_get(3).map_err(unavailable)?;
    let outcome_at: Option<Vec<u8>> = row.try_get(4).map_err(unavailable)?;
    let why_kind: Option<String> = row.try_get(5).map_err(unavailable)?;
    let why: Option<Vec<u8>> = row.try_get(6).map_err(unavailable)?;
    rows::replay::<PostgresDialect>(cover, &replayed_at, &outcome, outcome_at, (why_kind, why))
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

/// A row's stream: its key, from its first three columns, and its cover.
fn stored_stream(row: &PgRow) -> Result<(StoredKey, Cover), StoreError> {
    let aggregate: String = row.try_get(0).map_err(unavailable)?;
    let edition: String = row.try_get(1).map_err(unavailable)?;
    let root: Vec<u8> = row.try_get(2).map_err(unavailable)?;
    let cover = rows::cover::<PostgresDialect>(&aggregate, edition.clone(), &root)?;
    Ok(((aggregate, edition, root), cover))
}

// ------------------------------------------------------------ the ports

impl EventStore for PostgresStore {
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

    /// One READ COMMITTED transaction, begun and committed inside the call:
    /// the stream's head row locked, its length checked against `expected`
    /// under the lock, its pages inserted, the positions moved over the
    /// positions they expect, the outbox entries it clears cleared and then
    /// its own, its owner's letters it removes removed, its dead letters
    /// kept, its commit logged. A failure lands nothing. The store has no
    /// write lock of its own (its writers wait on each stream's row, in the
    /// database), so `write_hooked` tells no hook and `lock_wait` is none,
    /// the ports' defaults.
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.conn
            .written(async |ex| {
                write.foreign_row()?;
                let next_sequence = ex.land(&write).await?;
                for mark in write.marks {
                    ex.put_position(write.owner, *mark).await?;
                }
                // The stream the entries order on: the one the write appends
                // to, at its first sequence; for a write appending none, its
                // trigger's, at the triggering event's sequence (owner ruling
                // 2026-10-31, angzarr-ports' O7).
                let at = match write.events {
                    Some(append) => Some((append.stream, append.expected)),
                    None => write
                        .marks
                        .first()
                        .map(|mark| (mark.stream, mark.next.saturating_sub(1))),
                };
                ex.clear_owned(write.owner, write.cleared).await?;
                for (place, entry) in write.outbox.iter().enumerate() {
                    ex.execute(statements::put_outbox::<PostgresDialect>(entry, at, place)?)
                        .await?;
                }
                for id in write.removed_letters {
                    ex.execute(statements::remove_letter_by_id(*id, write.owner))
                        .await?;
                }
                for letter in write.dead_letters {
                    ex.execute(statements::put_dead_letter::<PostgresDialect>(letter)?)
                        .await?;
                }
                Ok(Written { next_sequence })
            })
            .await
    }

    /// One statement when the read runs to the end, whatever `from`;
    /// otherwise the range and the head in one read moment.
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
            .pages(stream, statements::of_command(stream, command_id))
            .await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.conn.exec().await?.covers(aggregate).await
    }
}

impl SnapshotStore for PostgresStore {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.conn.exec().await?.read_snapshot(stream).await
    }

    async fn write_snapshot(
        &self,
        stream: StreamRef<'_>,
        snapshot: &Snapshot,
    ) -> Result<(), StoreError> {
        let cover = stream.to_cover();
        self.conn
            .written(async |ex| {
                let upsert = statements::upsert_snapshot::<PostgresDialect>(&cover, snapshot)?;
                ex.execute(upsert).await.map(drop)
            })
            .await
    }
}

impl PositionStore for PostgresStore {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        self.conn.exec().await?.position(key).await
    }
}

#[cfg(feature = "purge")]
impl angzarr_ports::Purge for PostgresStore {
    /// One write transaction: the stream's head row locked, so a write
    /// landing between the caller's read and the purge is caught (14.43),
    /// its head checked against `expected`; a refusal rolls back,
    /// deleting nothing.
    async fn purge(&self, stream: StreamRef<'_>, expected: u64) -> Result<u64, StoreError> {
        self.conn
            .written(async |ex| {
                ex.lock_stream(stream).await?;
                let last = ex.last(stream).await?;
                let actual = head_after(last.as_ref()).next_sequence;
                if actual != expected {
                    return Err(StoreError::conflict(stream, expected, actual));
                }
                let deleted = ex.purge_events(stream, last.as_ref(), actual).await?;
                let cover = stream.to_cover();
                ex.execute(statements::delete_snapshot::<PostgresDialect>(&cover))
                    .await?;
                // The positions on it stay: they are its drivers' record of
                // what their handlers processed, which a purge never touches
                // (14.68).
                ex.delete_letters(stream).await?;
                if deleted > 0 {
                    ex.touch(stream, true).await?;
                }
                Ok(deleted)
            })
            .await
    }
}

#[cfg(feature = "purge")]
impl<C: DerefMut<Target = PgConnection>> Exec<'_, C> {
    /// The stream's own events after its last tombstone deleted (an
    /// edition's fork stays, it is what makes the edition, and so does an
    /// ended stream's end, which keeps it ended: decision 14.144), and a
    /// tombstone after them at the head as the stream reads, if there were
    /// any. The tombstone is inserted first, where the stream runs on (the
    /// trigger takes a row nowhere else), then the events below it are
    /// deleted. How many were.
    async fn purge_events(
        &mut self,
        stream: StreamRef<'_>,
        last: Option<&EventPage>,
        actual: u64,
    ) -> Result<u64, StoreError> {
        let own = match stream.edition {
            None => Some(-1),
            Some(_) => self.own_first(stream).await?,
        };
        let Some(fork) = own else {
            return Ok(0);
        };
        let mut from = u64::try_from(fork + 1).unwrap_or(0);
        let candidates = self
            .pages(stream, statements::tombstone_candidates(stream))
            .await?;
        if let Some(latest) = candidates.iter().find(|page| tombstone::is(page)) {
            from = from.max(latest.plain_sequence() + 1);
        }
        let end = match last {
            Some(page) if is_ended(page) => actual - 1,
            _ => actual,
        };
        if end <= from {
            return Ok(0);
        }
        let cover = stream.to_cover();
        let closed = [tombstone::page(actual)];
        self.execute(statements::insert_pages::<PostgresDialect>(
            &cover, &closed,
        )?)
        .await?;
        self.execute(statements::delete_events_between::<PostgresDialect>(
            &cover, from, end,
        ))
        .await
    }
}

/// Without the `purge` feature purge is not enabled: the port refuses
/// ([`StoreError::PurgeNotEnabled`]) with no statement sent, and the
/// statements that remove history are not compiled in.
#[cfg(not(feature = "purge"))]
impl angzarr_ports::Purge for PostgresStore {
    async fn purge(&self, _stream: StreamRef<'_>, _expected: u64) -> Result<u64, StoreError> {
        Err(StoreError::PurgeNotEnabled)
    }
}

/// Reads are one statement each; a drain is one write transaction, so what
/// it answers is what it removed.
impl DeadLetterStore for PostgresStore {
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
                ex.delete_letters(stream).await?;
                Ok(drained)
            })
            .await
    }

    async fn remove_dead_letters(&self, keys: &[DeadLetterKey<'_>]) -> Result<u64, StoreError> {
        self.conn
            .written(async |ex| ex.remove_letters(keys).await)
            .await
    }

    /// One statement: every letter no replay of has landed read, decoded
    /// and counted. A letter that does not decode is counted against the
    /// component it is kept under, never failing the count.
    async fn letter_counts(&self) -> Result<LetterCounts, StoreError> {
        let mut ex = self.conn.exec().await?;
        let mut counts = LetterCounts::default();
        for row in ex.rows(statements::unreplayed_letters()).await? {
            let component: String = row.try_get(5).map_err(unavailable)?;
            let letter: Vec<u8> = row.try_get(6).map_err(unavailable)?;
            match AngzarrDeadLetter::decode(letter.as_slice()) {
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

    /// One write transaction: the letter found, its replays counted, the
    /// replay kept after them. Two replays recorded at once of one letter
    /// both count the same place: the second's key is taken, and it is
    /// refused (transient), its call retried.
    async fn record_replay(&self, id: LetterId, replay: &Replay) -> Result<bool, StoreError> {
        self.conn
            .written(async |ex| {
                if ex.rows(statements::kept_letter(id)).await?.is_empty() {
                    return Ok(false);
                }
                let n = ex.scalar(statements::replays_counted(id)).await?;
                let put = statements::put_replay::<PostgresDialect>(
                    id,
                    n.unwrap_or(0).unsigned_abs(),
                    replay,
                )?;
                ex.execute(put).await?;
                Ok(true)
            })
            .await
    }
}

/// `rows` of `runtime_state`, `(domain, root, component)` each, as
/// suspensions.
fn suspensions(rows: Vec<PgRow>) -> Result<Vec<Suspension>, StoreError> {
    (rows.into_iter())
        .map(|row| {
            let root: Vec<u8> = row.try_get(1).map_err(unavailable)?;
            rows::suspension::<PostgresDialect>(
                row.try_get(0).map_err(unavailable)?,
                &root,
                row.try_get(2).map_err(unavailable)?,
            )
        })
        .collect()
}

/// The runtime's operational state in table `runtime_state`, each change
/// one write transaction.
impl RuntimeStore for PostgresStore {
    async fn suspend(&self, suspension: &Suspension) -> Result<(), StoreError> {
        self.conn
            .written(async |ex| {
                let put = statements::put_suspension::<PostgresDialect>(suspension)?;
                ex.execute(put).await.map(drop)
            })
            .await
    }

    /// One delete of exactly its row: none deleted is
    /// [`StoreError::SuspensionNotFound`], and nothing is committed.
    async fn resume_suspension(&self, suspension: &Suspension) -> Result<(), StoreError> {
        self.conn
            .written(
                async |ex| match ex.execute(statements::lift_suspension(suspension)).await? {
                    0 => Err(suspension.not_found()),
                    _ => Ok(()),
                },
            )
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

impl Editions for PostgresStore {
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
                stream: Some(rows::cover::<PostgresDialect>(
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

    /// One write transaction: every stream of the edition ends together,
    /// or none does. Main is never touched.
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
fn outbox_entries(rows: Vec<PgRow>) -> Result<Vec<OutboxEntry>, StoreError> {
    let undecodable =
        |e: prost::DecodeError| StoreError::transient(crate::error::undecodable(e.to_string()));
    let mut entries = Vec::new();
    for row in rows {
        let id: Vec<u8> = row.try_get(0).map_err(unavailable)?;
        let message: Vec<u8> = row.try_get(2).map_err(unavailable)?;
        let trigger: Vec<u8> = row.try_get(4).map_err(unavailable)?;
        entries.push(OutboxEntry {
            id: rows::stream_root::<PostgresDialect>(&id)?,
            origin: row.try_get(1).map_err(unavailable)?,
            message: angzarr_ports::angzarr_proto::Any::decode(prost::bytes::Bytes::from(message))
                .map_err(undecodable)?,
            edition: row.try_get(3).map_err(unavailable)?,
            trigger: EventRef::decode(prost::bytes::Bytes::from(trigger)).map_err(undecodable)?,
        });
    }
    Ok(entries)
}

impl Outbox for PostgresStore {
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

impl ReadStore for PostgresStore {
    type Reads<'s> = PostgresRead<'s>;

    /// A `REPEATABLE READ READ ONLY` transaction on one connection of the
    /// pool, its first read at once: the unit's moment is that read's.
    /// The unit holds the connection until it is dropped; the handle goes
    /// on serving writes and reads on the pool's others.
    async fn begin_read(&self) -> Result<PostgresRead<'_>, StoreError> {
        let mut ex = Exec {
            conn: self.conn.acquire().await?,
            sent: &self.conn.sent,
            settings: &self.conn.settings,
        };
        ex.count();
        <Postgres as Database>::TransactionManager::begin(&mut ex.conn, Some(READ_MOMENT.into()))
            .await
            .map_err(unavailable)?;
        let mut unit = PostgresRead { ex };
        // Any read fixes the moment.
        unit.ex.rows(statements::feed()).await?;
        Ok(unit)
    }
}

/// A read-only unit: one `REPEATABLE READ` transaction, seeing the
/// database as it began. Dropped, it ends, having written nothing, and its
/// connection goes back to the pool.
pub struct PostgresRead<'s> {
    ex: Exec<'s, PoolConnection<Postgres>>,
}

impl Drop for PostgresRead<'_> {
    /// The unit's `ROLLBACK` is queued on the connection, sent before the
    /// pool hands it out again: nothing here waits.
    fn drop(&mut self) {
        <Postgres as Database>::TransactionManager::start_rollback(&mut self.ex.conn);
    }
}

impl PostgresRead<'_> {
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

impl CommitNotify for PostgresStore {
    /// Every commit through any store over these connections (the host
    /// shares them, or clones of them, between the stores it wants woken
    /// together). A commit over other connections, this process's or
    /// another's, does not reach it: LISTEN/NOTIFY is not used, and the
    /// change token ([`Watch`]) and the feed ([`Changes`]) see those.
    fn next_commit(&self) -> CommitWait {
        self.signal().wait()
    }
}

/// A feed cursor's bytes: the feed's identity, then the change's
/// transaction and place, eight big-endian bytes each. Opaque to the
/// follower.
struct FeedAt {
    identity: i64,
    tx: i64,
    seq: i64,
}

impl FeedAt {
    fn cursor(&self) -> ChangeCursor {
        let mut bytes = self.identity.to_be_bytes().to_vec();
        bytes.extend(self.tx.to_be_bytes());
        bytes.extend(self.seq.to_be_bytes());
        ChangeCursor::from_bytes(bytes)
    }

    /// The position `cursor` names, if it is one of these.
    fn of(cursor: &ChangeCursor) -> Option<FeedAt> {
        let bytes = cursor.as_bytes();
        let part = |at: usize| -> Option<i64> {
            Some(i64::from_be_bytes(bytes.get(at..at + 8)?.try_into().ok()?))
        };
        (bytes.len() == 24).then_some(())?;
        Some(FeedAt {
            identity: part(0)?,
            tx: part(8)?,
            seq: part(16)?,
        })
    }

    fn place(&self) -> (i64, i64) {
        (self.tx, self.seq)
    }
}

impl<C: DerefMut<Target = PgConnection>> Exec<'_, C> {
    /// The feed's identity and floor, and where it stands now: its last
    /// settled change, or its floor when it has none.
    async fn feed(&mut self) -> Result<(FeedAt, FeedAt), StoreError> {
        let rows = self.rows(statements::feed()).await?;
        let row = rows.first().ok_or_else(|| unavailable(NO_FEED))?;
        let identity: i64 = row.try_get(0).map_err(unavailable)?;
        let floor = FeedAt {
            identity,
            tx: row.try_get(1).map_err(unavailable)?,
            seq: row.try_get(2).map_err(unavailable)?,
        };
        let last = self.rows(statements::last_settled()).await?;
        let now = match last.first() {
            Some(row) => FeedAt {
                identity,
                tx: row.try_get(0).map_err(unavailable)?,
                seq: row.try_get(1).map_err(unavailable)?,
            },
            None => FeedAt { ..floor },
        };
        Ok((floor, now))
    }
}

/// The feed's one row, missing: the schema is not the build's.
const NO_FEED: &str = "the change feed's row is missing";

impl crate::error::Driven for &str {}

impl Changes for PostgresStore {
    /// The feed kept in the database, in the transactions of the commits
    /// it tells of: it survives a restart and is the same to every process.
    /// Read below the oldest transaction still running, so a change is told
    /// once nothing before it can still land: a long transaction holds the
    /// feed back, and nothing is skipped.
    async fn changes_cursor(&self) -> Result<ChangeCursor, StoreError> {
        let (_, now) = self.conn.exec().await?.feed().await?;
        Ok(now.cursor())
    }

    async fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> Result<Changed, StoreError> {
        self.conn
            .moment(async |moment| {
                let (floor, now) = moment.feed().await?;
                let at = match FeedAt::of(since) {
                    Some(at)
                        if at.identity == floor.identity
                            && (floor.place()..=now.place()).contains(&at.place()) =>
                    {
                        at
                    }
                    _ => return Ok(Changed::Overflow { next: now.cursor() }),
                };
                moment.changes_after(at, limit).await
            })
            .await
    }
}

impl<C: DerefMut<Target = PgConnection>> Exec<'_, C> {
    /// Up to `limit` settled changes after `at`, each stream once in the
    /// order first touched, at its head now.
    async fn changes_after(&mut self, at: FeedAt, limit: usize) -> Result<Changed, StoreError> {
        let count = u64::try_from(limit.max(1)).unwrap_or(u64::MAX);
        let taken = self
            .rows(statements::changes_after(at.tx, at.seq, count))
            .await?;
        let mut next = at;
        let mut changes: Vec<StreamChange> = Vec::new();
        for row in taken {
            next.tx = row.try_get(0).map_err(unavailable)?;
            next.seq = row.try_get(1).map_err(unavailable)?;
            let aggregate: String = row.try_get(2).map_err(unavailable)?;
            let edition: String = row.try_get(3).map_err(unavailable)?;
            let root: Vec<u8> = row.try_get(4).map_err(unavailable)?;
            let purged: bool = row.try_get(5).map_err(unavailable)?;
            let stream = rows::cover::<PostgresDialect>(&aggregate, edition, &root)?;
            match changes.iter_mut().find(|change| change.stream == stream) {
                Some(seen) => seen.purged |= purged,
                None => changes.push(StreamChange {
                    stream,
                    head: 0,
                    purged,
                }),
            }
        }
        for change in &mut changes {
            change.head = self
                .head(StreamRef::try_from(&change.stream)?)
                .await?
                .next_sequence;
        }
        Ok(Changed::Streams {
            changes,
            next: next.cursor(),
        })
    }
}

impl Watch for PostgresStore {
    /// The commit log's rows counted and its trim epoch, in one statement:
    /// every transaction that changed anything logged one row as it
    /// committed, so a commit, through any handle or process, adds a row;
    /// a trim forgets rows and raises the epoch. No commit leaves both as
    /// they were, and with nothing committed neither moves. No writer waits
    /// on another to log its commit (each adds a row of its own), but a
    /// trim, a sixteenth of [`Settings::commits_kept`] apart.
    async fn change_token(&self) -> Result<ChangeToken, StoreError> {
        let rows = self
            .conn
            .exec()
            .await?
            .rows(statements::change_token())
            .await?;
        let row = rows.first().ok_or_else(|| unavailable(NO_FEED))?;
        let count: i64 = row.try_get(0).map_err(unavailable)?;
        let epoch: i64 = row.try_get(1).map_err(unavailable)?;
        // Their bits as they are: a token is only compared for equality.
        Ok(ChangeToken::new([count as u64, epoch as u64]))
    }
}

impl ReadUntilTime for PostgresStore {
    /// The prefix recorded at or before `until`, and the stream's head, in
    /// one read moment.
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

impl ReadByCorrelation for PostgresStore {
    /// Every stream holding an event of the correlation in main or in the
    /// edition, each read as `read` reads it in the edition, in one read
    /// moment: those with pages of it, one book each.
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
                        root: rows::stream_root::<PostgresDialect>(&root)?,
                    };
                    if let Some(book) = moment.correlated(stream, correlation_id).await? {
                        books.push(book);
                    }
                }
                Ok(books)
            })
            .await
    }
}

impl<C: DerefMut<Target = PgConnection>> Exec<'_, C> {
    /// `stream`'s pages of the correlation, as a book at its head: none if
    /// it has none.
    async fn correlated(
        &mut self,
        stream: StreamRef<'_>,
        correlation_id: Uuid,
    ) -> Result<Option<EventBook>, StoreError> {
        let pages = self
            .pages(stream, statements::of_correlation(stream, correlation_id))
            .await?;
        if pages.is_empty() {
            return Ok(None);
        }
        let head = self.head(stream).await?;
        Ok(Some(EventBook {
            cover: Some(stream.to_cover()),
            pages,
            snapshot: None,
            next_sequence: Some(Sequence::at(head.next_sequence)),
        }))
    }
}

/// How many streams one statement of a listing reads.
const LISTED: u64 = 512;

impl ListStreams for PostgresStore {
    /// Every stream, or one aggregate's, each with its head, from the
    /// stream heads a page of streams at a time: no event read, so the
    /// cost is per stream (decision 14.166). Not one snapshot: a stream
    /// written while it lists is listed with the head it had when reached.
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        let mut exec = self.conn.exec().await?;
        let mut heads = Vec::new();
        let mut after = None;
        loop {
            let page = PostgresDialect::streams_after(aggregate, after.as_ref(), LISTED);
            let rows = exec.rows(page).await?;
            let full = rows.len() as u64 == LISTED;
            for row in rows {
                let (key, cover) = stored_stream(&row)?;
                let head: i64 = row.try_get(3).map_err(unavailable)?;
                heads.push((cover, u64::try_from(head).unwrap_or_default()));
                after = Some(key);
            }
            if !full {
                return Ok(heads);
            }
        }
    }
}

impl Processed for PostgresStore {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        let rows = self
            .conn
            .exec()
            .await?
            .rows(statements::handler_positions(handler))
            .await?;
        let mut positions = Vec::new();
        for row in rows {
            let (_, cover) = stored_stream(&row)?;
            let next: i64 = row.try_get(3).map_err(unavailable)?;
            positions.push((cover, next.unsigned_abs()));
        }
        Ok(positions)
    }
}

/// Each stream's export rows, gathered table by table: a stream's pages
/// first, then its snapshot, its positions and its letters.
#[derive(Default)]
struct Gathered(BTreeMap<StoredKey, Vec<ExportRow>>);

impl Gathered {
    /// Add one row of each of `rows`, its stream from its first columns
    /// and the rest made by `make`.
    fn add(
        &mut self,
        rows: Vec<PgRow>,
        mut make: impl FnMut(Cover, &PgRow) -> Result<ExportRow, StoreError>,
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
/// under Postgres's limit of 65,535 parameters a statement.
const IMPORT_CHUNK: usize = 256;

impl<C: DerefMut<Target = PgConnection>> Exec<'_, C> {
    /// Land a checked import plan into this transaction: its mark taken
    /// first (so importers take turns), refused
    /// [`StoreError::ImportTargetNotEmpty`] if the store holds a row; its
    /// streams' pages under the mark, each stream touched once; then its
    /// snapshots, positions, dead letters (the letters' id moved past
    /// theirs) and suspensions.
    async fn land_import(&mut self, plan: &ImportPlan) -> Result<(), StoreError> {
        self.execute(statements::bulk_load_begin::<PostgresDialect>()?)
            .await?;
        if !self.rows(statements::holds_any_row()).await?.is_empty() {
            return Err(StoreError::ImportTargetNotEmpty);
        }
        for planned in &plan.streams {
            for chunk in planned.pages.chunks(IMPORT_CHUNK) {
                let insert = statements::insert_pages::<PostgresDialect>(&planned.stream, chunk)?;
                self.execute(insert).await?;
            }
            self.touch(StreamRef::try_from(&planned.stream)?, false)
                .await?;
        }
        self.execute(statements::bulk_load_end()).await?;
        for (stream, snapshot) in &plan.snapshots {
            let upsert = statements::upsert_snapshot::<PostgresDialect>(stream, snapshot)?;
            self.execute(upsert).await?;
        }
        for (stream, handler, next) in &plan.positions {
            let stream = StreamRef::try_from(stream)?;
            let position = statements::import_position::<PostgresDialect>(stream, handler, *next)?;
            self.execute(position).await?;
        }
        self.land_letters(&plan.dead_letters).await?;
        for suspension in &plan.suspensions {
            let put = statements::put_suspension::<PostgresDialect>(suspension)?;
            self.execute(put).await?;
        }
        Ok(())
    }

    /// Imported letters under their own ids, with their replays; the next
    /// letter's id past them.
    async fn land_letters(&mut self, letters: &[KeptLetter]) -> Result<(), StoreError> {
        for kept in letters {
            let letter = statements::import_dead_letter::<PostgresDialect>(kept)?;
            self.execute(letter).await?;
            for (n, replay) in kept.replays.iter().enumerate() {
                let put = statements::put_replay::<PostgresDialect>(kept.id, n as u64, replay)?;
                self.execute(put).await?;
            }
        }
        if !letters.is_empty() {
            self.rows(statements::letter_ids_past_held()).await?;
        }
        Ok(())
    }
}

impl Import for PostgresStore {
    /// The rows judged whole ([`angzarr_ports::import::plan`]), then one
    /// write transaction: the store found empty and every row landed, or
    /// nothing is.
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

impl Export for PostgresStore {
    fn backend(&self) -> &str {
        env!("CARGO_PKG_NAME")
    }

    /// Every table's rows in one read moment (`REPEATABLE READ`), gathered
    /// by stream in the key's order, then the suspensions in their order,
    /// then the pending outbox. Pages, snapshots and letters are given as
    /// their columns hold them, each page and snapshot as the current wire
    /// writes it.
    async fn export(&self) -> Result<Vec<ExportRow>, StoreError> {
        self.conn
            .moment(async |moment| {
                let mut gathered = Gathered::default();
                moment.export_streams(&mut gathered).await?;
                let mut replays = moment.replays(statements::export_replays(), &[]).await?;
                let letters = moment.rows(statements::export_dead_letters()).await?;
                gathered.add(letters, |stream, row| {
                    let kind: i64 = row.try_get(3).map_err(unavailable)?;
                    let at: Vec<u8> = row.try_get(4).map_err(unavailable)?;
                    let id: i64 = row.try_get(7).map_err(unavailable)?;
                    let id = LetterId(id.unsigned_abs());
                    Ok(ExportRow::DeadLetter {
                        at: rows::letter_place::<PostgresDialect>(&stream, kind, &at)?,
                        stream,
                        component: row.try_get(5).map_err(unavailable)?,
                        stored: row.try_get(6).map_err(unavailable)?,
                        id,
                        replays: replays.remove(&id).unwrap_or_default(),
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

impl<C: DerefMut<Target = PgConnection>> Exec<'_, C> {
    /// The streams' pages, snapshots and positions, gathered.
    async fn export_streams(&mut self, gathered: &mut Gathered) -> Result<(), StoreError> {
        let pages = self.rows(statements::export_pages()).await?;
        gathered.add(pages, |stream, row| {
            let sequence: i64 = row.try_get(3).map_err(unavailable)?;
            let wire: i64 = row.try_get(5).map_err(unavailable)?;
            let stored: Vec<u8> = row.try_get(4).map_err(unavailable)?;
            Ok(ExportRow::Page {
                stored: rows::current_page::<PostgresDialect>(&stream, sequence, wire, stored)?,
                stream,
                sequence: sequence.unsigned_abs(),
            })
        })?;
        let snapshots = self.rows(statements::export_snapshots()).await?;
        gathered.add(snapshots, |stream, row| {
            let wire: i64 = row.try_get(4).map_err(unavailable)?;
            let stored: Vec<u8> = row.try_get(3).map_err(unavailable)?;
            Ok(ExportRow::Snapshot {
                stored: rows::current_snapshot::<PostgresDialect>(&stream, wire, stored)?,
                stream,
            })
        })?;
        let positions = self.rows(statements::export_positions()).await?;
        gathered.add(positions, |stream, row| {
            let next: i64 = row.try_get(4).map_err(unavailable)?;
            Ok(ExportRow::Position {
                stream,
                handler: row.try_get(3).map_err(unavailable)?,
                next: next.unsigned_abs(),
            })
        })
    }
}

#[cfg(test)]
#[path = "store.test.rs"]
mod tests;
