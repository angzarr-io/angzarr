//! What a store reads and writes with: connections the host made and
//! holds, handed in as sqlx pools ([`SqliteConnections`]). A store
//! opens no connection for a call: every call and every read unit takes one
//! of these and gives it back. [`crate::connect`] is the host's way to make
//! them as the store's guarantees want them; a host may make its own
//! instead.
//!
//! One thing opens a connection of its own: a test write
//! ([`EventStore::probe`](angzarr_ports::EventStore::probe)), since only an
//! open by path finds the file deleted, replaced or made read-only. The way
//! to is [`crate::connect`]'s to give, with the connections it makes to a
//! file. Connections a host made carry none: a store over them tests on one
//! of the calls', which finds a full disk and misses those three.

use std::path::PathBuf;
use std::sync::Arc;

use angzarr_ports::CommitSignal;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection, SqlitePool};
use sqlx::ConnectOptions;
use sqlx_core::sync::AsyncSemaphore;

use crate::connect::Backer;
use crate::returns::{Returns, Taken};

/// The connections one store, or several sharing them, reads and writes
/// with: pools the host made, and holds as long as it likes. Cloned, the
/// clones are the same connections and the same commit signal: every
/// store over them wakes the others' followers ([`CommitNotify`]).
///
/// What a store needs of them, on a file:
///
/// - `calls`: the connections its reads and writes run on, side by side.
///   A write is `BEGIN IMMEDIATE`, so they must be able to write (a store
///   over read-only ones refuses every write, `unavailable`). Each has
///   `secure_delete` on, or what its writes replace and what SQLite moves
///   between pages stays in the file, out of reach of a later delete; a
///   delete turns it on for itself, whoever made its connection.
/// - `reads`: the connections its read units read on, one held by each
///   unit while it is open. Kept apart from `calls`, so units open at once
///   never leave the store without a connection to write on; read-only, so
///   a unit cannot write.
/// - `watch`: exactly one connection, never replaced, that change tokens
///   are read on ([`Watch`]): its `PRAGMA data_version` and
///   `total_changes()` are its own counts, so a second connection's could
///   repeat a token given out across a commit. It must write nothing.
///
/// In memory, one pool of exactly one connection is all three: every
/// connection to `:memory:` is a database of its own.
///
/// A connection a call took goes back outside any transaction: the store
/// rolls back whatever a connection still holds open before it uses it,
/// and the pools of [`crate::connect`] roll back as each connection comes back.
/// Its way back is driven by the store's callers, never by a task of the
/// caller's runtime: a caller whose runtime ends with its call, or with
/// the call still running, loses the store no connection. A call answers
/// without waiting for that way back to end; the next call to need the
/// connection, or [`close`](SqliteConnections::close), finishes it. So
/// between calls a connection may still be held on its way back: close the
/// pools through [`close`](SqliteConnections::close), not each pool's own,
/// and share them by cloning these, never by putting a second
/// `SqliteConnections` over the same pools, whose callers would not finish
/// this one's returns.
///
/// [`CommitNotify`]: angzarr_ports::CommitNotify
/// [`Watch`]: angzarr_ports::Watch
#[derive(Clone)]
pub struct SqliteConnections {
    held: Arc<Held>,
}

/// What a store over a database in memory is named
/// ([`EventStore::name`](angzarr_ports::EventStore::name)).
pub const IN_MEMORY: &str = ":memory:";

/// The pools, and what goes with them.
pub(crate) struct Held {
    pub(crate) calls: SqlitePool,
    pub(crate) reads: SqlitePool,
    pub(crate) watch: SqlitePool,
    /// Whether the one connection is the database itself.
    pub(crate) in_memory: bool,
    /// Notified after each commit through any store over these.
    pub(crate) signal: CommitSignal,
    /// The connections let go of on their way back to these pools, driven
    /// by every store's callers, never left to a caller's runtime.
    pub(crate) returns: Arc<Returns>,
    /// Where a backup before a migration is written: see [`Backups`].
    pub(crate) backups: Backups,
    /// The way to open a test write's connection, where whoever made these
    /// gave one ([`crate::connect`] does, for a file).
    pub(crate) probing: Option<Probing>,
    /// How many connections [`crate::connect`] opened for these.
    #[cfg(test)]
    pub(crate) opened: Arc<std::sync::atomic::AtomicU64>,
}

/// How a store tests that its file takes writes
/// ([`EventStore::probe`](angzarr_ports::EventStore::probe)): one
/// connection at a time, opened for the test write and closed after it.
pub(crate) struct Probing {
    /// How it is made: as the calls' connections are, the file never
    /// created.
    options: SqliteConnectOptions,
    /// Held by the test write under way.
    pub(crate) turn: AsyncSemaphore,
}

impl Probing {
    /// A new connection to the file, for one test write.
    pub(crate) async fn connect(&self) -> Result<SqliteConnection, sqlx::Error> {
        self.options.connect().await
    }
}

/// Where a store writes the backup it takes before a migration or an undo
/// that changes what it holds.
#[derive(Clone, Debug)]
pub enum Backups {
    /// At `<path>.pre-<applied level>-<UTC time>`: for a database
    /// `state.db`, `path` is that file's to back up beside it (the owner's
    /// ruling), or one in the host's own backup directory;
    /// named by the host's time and made on the host's filesystem, its
    /// [`Backer`]'s. Without one, none is taken, and the migration or
    /// undo goes on.
    At(PathBuf, Option<Backer>),
    /// None taken.
    Skip,
}

/// By the name of a store over these.
impl std::fmt::Debug for SqliteConnections {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SqliteConnections")
            .field(&self.name())
            .finish()
    }
}

impl SqliteConnections {
    /// The connections to a file: `calls`, `reads` and `watch` as
    /// [`SqliteConnections`] says; backups written as `backups` says.
    pub fn on_file(
        calls: SqlitePool,
        reads: SqlitePool,
        watch: SqlitePool,
        backups: Backups,
    ) -> SqliteConnections {
        SqliteConnections::of(calls, reads, watch, false, backups)
    }

    /// The one connection to a database in memory, the pool of it: a pool
    /// of exactly one connection, never replaced.
    pub fn in_memory(only: SqlitePool) -> SqliteConnections {
        SqliteConnections::of(only.clone(), only.clone(), only, true, Backups::Skip)
    }

    /// The pools, as [`on_file`](SqliteConnections::on_file) and
    /// [`in_memory`](SqliteConnections::in_memory) give them.
    pub(crate) fn of(
        calls: SqlitePool,
        reads: SqlitePool,
        watch: SqlitePool,
        in_memory: bool,
        backups: Backups,
    ) -> SqliteConnections {
        SqliteConnections {
            held: Arc::new(Held {
                calls,
                reads,
                watch,
                in_memory,
                signal: CommitSignal::new(),
                returns: Arc::default(),
                backups,
                probing: None,
                #[cfg(test)]
                opened: Arc::default(),
            }),
        }
    }

    /// These, a store over them given the way to open a connection for its
    /// test write: as `options` do, the file never created.
    pub(crate) fn probed(mut self, options: SqliteConnectOptions) -> Self {
        Arc::get_mut(&mut self.held)
            .expect("given as they are made")
            .probing = Some(Probing {
            options: options.create_if_missing(false),
            turn: AsyncSemaphore::new(true, 1),
        });
        self
    }

    /// These, counting the connections opened for them on `opened`.
    #[cfg(test)]
    pub(crate) fn counted(mut self, opened: Arc<std::sync::atomic::AtomicU64>) -> Self {
        Arc::get_mut(&mut self.held)
            .expect("counted as they are made")
            .opened = opened;
        self
    }

    /// What a store over these is named: the calls' file's path, or
    /// `:memory:` for a database in memory.
    pub(crate) fn name(&self) -> String {
        match self.held.in_memory {
            true => IN_MEMORY.to_string(),
            false => self
                .held
                .calls
                .connect_options()
                .get_filename()
                .display()
                .to_string(),
        }
    }

    /// The pools and what goes with them.
    pub(crate) fn held(&self) -> &Held {
        &self.held
    }

    /// A connection of the calls' pool, its way back driven by the
    /// store's callers ([`Returns`]).
    pub(crate) async fn taken(&self) -> Result<Taken, sqlx::Error> {
        self.held.returns.acquire(&self.held.calls).await
    }

    /// The watch's connection made to read the file now. SQLite opens the
    /// write-ahead log beside a file at a connection's first read, by its
    /// path: left to a test write that asks it whose file this is, it could
    /// find another store's there.
    pub(crate) async fn reached(&self) -> Result<(), sqlx::Error> {
        let mut watch = self.held.returns.acquire(&self.held.watch).await?;
        sqlx::query("PRAGMA schema_version")
            .execute(&mut *watch)
            .await
            .map(drop)
    }

    /// Close every connection, the watch's first, then the read units',
    /// waiting until each is closed: the calls' connections, the ones that
    /// write, close last, so the last close of the file checkpoints the WAL
    /// and removes it. Every store over these, and every clone of them, is
    /// closed with them.
    ///
    /// In a build that deletes, the log is emptied first: SQLite's own last close
    /// does it only where that connection can write and finds no other still
    /// there, and the last may be another's. One that is in the middle of a read
    /// of the log keeps it, for the next that closes, or opens, the file to write.
    pub async fn close(&self) {
        let held = &self.held;
        for pool in [&held.watch, &held.reads] {
            close_all(&held.returns, pool).await;
        }
        #[cfg(feature = "delete")]
        self.log_emptied().await;
        close_all(&held.returns, &held.calls).await;
    }

    /// The write-ahead log emptied, as far as no other's read of it is under way
    /// ([`log_emptied`]). Without a connection left to do it on, it is not.
    #[cfg(feature = "delete")]
    async fn log_emptied(&self) {
        let held = &self.held;
        held.returns.settle(&held.calls).await;
        if held.calls.num_idle() == 0 {
            return;
        }
        if let Ok(mut conn) = self.taken().await {
            let _ = log_emptied(&mut conn).await;
        }
    }

    /// Wait until every connection a call has let go of is back in its
    /// pool ([`Returns::settle`]).
    pub(crate) async fn settled(&self) {
        let held = &self.held;
        for pool in [&held.watch, &held.reads, &held.calls] {
            held.returns.settle(pool).await;
        }
    }
}

/// The write-ahead log beside the file of `conn` moved into it and cut to nothing,
/// tried once and waiting on no lock. Without a log (a rollback journal, a
/// database in memory) SQLite does nothing.
#[cfg(feature = "delete")]
pub(crate) async fn log_emptied(conn: &mut Taken) -> Result<(), sqlx::Error> {
    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(conn.waiting_on_no_lock().await?)
        .await
        .map(drop)
}

/// Close `pool` once every connection of it is back in it, and wait until
/// each is closed. sqlx-core 0.9.1's `Pool::close` (`src/pool/inner.rs`,
/// `PoolInner::close`) closes the idle connections one after another, but
/// one still on its way back is closed by its own return instead
/// (`src/pool/connection.rs`, `Floating::return_to_pool` on a closed pool),
/// apart from the pool's loop. SQLite removes a WAL at the last close of the
/// file only, and two connections closing at once can each find the other
/// still open, so neither removes it. Waiting for every connection to be
/// idle first ([`Returns::settle`]) makes the closes one after another,
/// and the last of them the last close of the file.
async fn close_all(returns: &Returns, pool: &SqlitePool) {
    returns.settle(pool).await;
    pool.close().await;
}
