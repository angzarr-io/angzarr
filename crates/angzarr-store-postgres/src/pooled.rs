//! Whether a pooler between the store and Postgres keeps the prepared statements of its
//! clients apart.
//!
//! sqlx numbers the statements of each connection, `sqlx_s_1` and on. A pooler that lends
//! a server connection for one transaction at a time and hands those names on as they are
//! has two clients give one name to two statements, and one's may run with the other's
//! values. Nothing in a transaction can help that, so such a pooler is refused.

use std::sync::Arc;

use angzarr_ports::{SignedDuration, StoreError};
use sea_query::Values;
use sea_query_sqlx::SqlxValues;
use sqlx::{AssertSqlSafe, Row, SqlSafeStr};

use crate::error::{unavailable, Driven, PgError};
use crate::lent::{Lent, Patience};
use crate::store::{PostgresConnections, Settings};

/// Row `(pid, as_named)`: the server process that answers, and whether it holds a
/// statement by a name that sqlx gave: this one's, unless something between renames them.
const WHO: &str = "SELECT pg_backend_pid(), EXISTS (SELECT FROM pg_prepared_statements \
     WHERE starts_with(name, 'sqlx_s_'))";

/// How often two connections take turns.
const TURNS: usize = 3;

/// How long a second connection is waited for: where there is none to be had, nothing is
/// learnt, and nobody is held up.
const SECOND: SignedDuration = SignedDuration::from_secs(1);

/// Refuse a pooler that mixes up prepared statements
/// ([`PgError::StatementsMixed`]): one server process that serves two connections of
/// ours, both open, or a connection that goes from one process to another, where the
/// names arrive as sqlx gave them. Neither happens with Postgres itself or with a pooler
/// that lends by session, so neither is ever refused. Such a pooler is missed if all the
/// while it gives each of the two a process of its own, or if the pool has one
/// connection: a statement that then meets another's name fails with the same words.
pub(crate) async fn keeps_names_apart(
    connections: &PostgresConnections,
    settings: &Settings,
) -> Result<(), StoreError> {
    let mut one = connections.acquire(settings).await?;
    let (process, as_named) = who(&mut one).await.map_err(unavailable)?;
    if !as_named || connections.pool().options().get_max_connections() < 2 {
        return Ok(());
    }
    let briefly = Settings {
        answer_timeout: SECOND,
        ..settings.clone()
    };
    let mut patience = Patience::new(Arc::clone(connections.time()), &briefly);
    let mixed = patience.until(async {
        let taken = connections.pool().acquire().await?;
        let mut two = Lent::new(taken, Arc::clone(connections.time()), &briefly);
        for _ in 0..TURNS {
            let other = who(&mut two).await?.0;
            // Asked after it, so that the first is known to be open still.
            let again = who(&mut one).await?.0;
            if other == process || again != process {
                return Ok(true);
            }
        }
        Ok(false)
    });
    match mixed.await {
        Ok(true) => Err(StoreError::unwritable(PgError::StatementsMixed.cause())),
        Err(error) if error.cause() == PgError::StatementsMixed => Err(unavailable(error)),
        _ => Ok(()),
    }
}

/// [`WHO`] by `conn`, in a transaction, ended before it answers: two messages that a
/// pooler cannot send to two processes.
async fn who(conn: &mut Lent) -> Result<(i32, bool), sqlx::Error> {
    conn.begin("BEGIN READ ONLY".to_string()).await?;
    let asked = (
        AssertSqlSafe(WHO).into_sql_str(),
        SqlxValues(Values(Vec::new())),
    );
    let rows = conn.rows(asked).await?;
    conn.end().await?;
    let row = rows.first().ok_or(sqlx::Error::RowNotFound)?;
    Ok((row.try_get(0)?, row.try_get(1)?))
}
