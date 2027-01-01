//! A connection of the host's pool while a call has it, and how long the call waits
//! for the server on it.
//!
//! A machine or a network that is gone without a word ends no wait: what was sent
//! has arrived, so TCP sends nothing again, and sqlx offers no keepalive and has no
//! limit but the pool's, for getting a connection. So each wait for the server has
//! one here, on the host's time.

use std::future::{poll_fn, Future};
use std::ops::{Deref, DerefMut};
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use angzarr_ports::{Time, TimeLimit};
use sea_query_sqlx::SqlxValues;
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnection, PgRow};
use sqlx::{AssertSqlSafe, Database, Postgres, SqlSafeStr, SqlStr};
use sqlx_core::transaction::TransactionManager;

use crate::store::Settings;

type Transactions = <Postgres as Database>::TransactionManager;

/// A connection lent by the pool. Dropped, it goes back, a transaction still open
/// rolled back first; one whose server fell silent is closed instead, and the pool
/// may open another at once.
pub(crate) struct Lent {
    conn: PoolConnection<Postgres>,
    patience: Patience,
}

/// How long a server is waited for.
#[derive(Clone)]
pub(crate) struct Patience {
    time: Arc<dyn Time>,
    answer: Duration,
    /// A wait came to its limit: whatever the server says next answers that.
    lost: bool,
}

impl Lent {
    pub(crate) fn new(
        conn: PoolConnection<Postgres>,
        time: Arc<dyn Time>,
        settings: &Settings,
    ) -> Lent {
        let patience = Patience::new(time, settings);
        Lent { conn, patience }
    }

    /// The connection, and what to wait on it with.
    pub(crate) fn asks(&mut self) -> (&mut PgConnection, &mut Patience) {
        (&mut self.conn, &mut self.patience)
    }

    /// The rows that the statement `(sql, values)` answers.
    pub(crate) async fn rows(
        &mut self,
        (sql, values): (SqlStr, SqlxValues),
    ) -> Result<Vec<PgRow>, sqlx::Error> {
        let (conn, patience) = self.asks();
        let mut rows = sqlx::query_with(sql, values).fetch(conn);
        patience.rows(|cx| rows.as_mut().poll_next(cx)).await
    }

    /// The statement `(sql, values)` run: how many rows it changed.
    pub(crate) async fn execute(
        &mut self,
        (sql, values): (SqlStr, SqlxValues),
    ) -> Result<u64, sqlx::Error> {
        let (conn, patience) = self.asks();
        let done = sqlx::query_with(sql, values).execute(conn);
        Ok(patience.until(done).await?.rows_affected())
    }

    pub(crate) async fn begin(&mut self, begin: String) -> Result<(), sqlx::Error> {
        let begin = AssertSqlSafe(begin).into_sql_str();
        let (conn, patience) = self.asks();
        (patience.until(Transactions::begin(conn, Some(begin)))).await
    }

    pub(crate) async fn commit(mut self) -> Result<(), sqlx::Error> {
        let (conn, patience) = self.asks();
        (patience.until(Transactions::commit(conn))).await
    }

    /// Its transaction rolled back, the connection kept.
    pub(crate) async fn end(&mut self) -> Result<(), sqlx::Error> {
        let (conn, patience) = self.asks();
        (patience.until(Transactions::rollback(conn))).await
    }

    /// Fails, harmlessly, where the connection is gone. Where the server does not
    /// answer, the connection is closed, which rolls back
    /// too.
    pub(crate) async fn rollback(mut self) {
        if !self.patience.lost {
            let _ = self.end().await;
        }
    }
}

impl Deref for Lent {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        &self.conn
    }
}

/// Statements with no limit of their own.
impl DerefMut for Lent {
    fn deref_mut(&mut self) -> &mut PgConnection {
        &mut self.conn
    }
}

impl Drop for Lent {
    /// On its way back sqlx asks the server whether the connection still serves, which
    /// is a wait as any other: a caller that left may have left a silent one. Not
    /// waited for, or for too long, it is closed.
    fn drop(&mut self) {
        Transactions::start_rollback(&mut self.conn);
        let returned = self.conn.return_to_pool();
        if self.patience.lost {
            return;
        }
        let mut patience = self.patience.clone();
        sqlx_core::rt::spawn(async move {
            let returned = async {
                returned.await;
                Ok(())
            };
            // Closed by being dropped, with nobody to tell.
            let _ = patience.until(returned).await;
        });
    }
}

impl Patience {
    /// As long as `settings` have a server waited for, on the host's `time`.
    pub(crate) fn new(time: Arc<dyn Time>, settings: &Settings) -> Patience {
        Patience {
            time,
            answer: TimeLimit::from(settings.answer_timeout).into(),
            lost: false,
        }
    }

    /// `work`, or [`std::io::ErrorKind::TimedOut`] once it has waited for too long.
    pub(crate) async fn until<T>(
        &mut self,
        work: impl Future<Output = Result<T, sqlx::Error>>,
    ) -> Result<T, sqlx::Error> {
        let Patience { time, answer, lost } = self;
        let mut work = pin!(work);
        let mut silence = None;
        poll_fn(|cx| {
            if let Poll::Ready(done) = work.as_mut().poll(cx) {
                return Poll::Ready(done);
            }
            let silence = silence.get_or_insert_with(|| time.sleep(*answer));
            silence.as_mut().poll(cx).map(|()| {
                *lost = true;
                let silent = std::io::Error::from(std::io::ErrorKind::TimedOut);
                Err(sqlx::Error::from(silent))
            })
        })
        .await
    }

    /// Every row that `next` polls for, each waited for anew.
    pub(crate) async fn rows(
        &mut self,
        mut next: impl FnMut(&mut Context<'_>) -> Poll<Option<Result<PgRow, sqlx::Error>>>,
    ) -> Result<Vec<PgRow>, sqlx::Error> {
        let mut rows = Vec::new();
        while let Some(row) = (self.until(poll_fn(|cx| next(cx).map(Option::transpose)))).await? {
            rows.push(row);
        }
        Ok(rows)
    }
}
