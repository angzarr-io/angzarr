//! The list, a projector: every alarm that is set, in one SQLite table, so that
//! what is due is found by its instant and no stream is read for it.
//!
//! The table has the list's name. Each event leaves it as it would if it came
//! once: a row is put there, or taken away, by its key.

use angzarr_embedded::markup::{
    AsyncProjector, Bug, Projecting, ProjectionContext, Received, Report, RetryableStatus,
    projecting,
};
use angzarr_embedded::v1::{Cover, StreamDeleted, StreamEnded, Uuid};
use angzarr_embedded::{
    DiagnosticToWire as _, GeneratedDescriptors as _, Payload as _, PayloadError, Registry,
    type_name,
};
use angzarr_store_sqlite::sqlx::{self, AssertSqlSafe, SqlitePool};
use prost::Name as _;

use crate::SchedulerError;
use crate::descriptors::DESCRIPTORS;
use crate::domain::{AlarmArmed, SchedulerAggregateEvent};

/// The name that the list is declared by.
const DECLARED: &str = "projector-scheduler-list";

/// Registers the list on `pool`, its table made if there is none; `named`, or as
/// it is declared.
pub(crate) async fn register(
    registry: &mut Registry,
    pool: SqlitePool,
    named: Option<&str>,
) -> Result<(), SchedulerError> {
    let mut descriptor = DESCRIPTORS.descriptor(DECLARED)?;
    if let Some(name) = named {
        descriptor.name = name.to_string();
    }
    let list = AlarmList::on(pool, &descriptor.name).await?;
    registry.projector(descriptor, list)?;
    Ok(())
}

/// The list named `name`, in the table of that name.
struct AlarmList {
    pool: SqlitePool,
    name: String,
    /// `name`, quoted as SQLite's identifier.
    table: String,
}

/// What an event changes in the list.
enum Change {
    /// The alarm is set: its row is put there, in place of an earlier one.
    Set(AlarmArmed),
    /// The alarm of this name is no longer set.
    Gone(String),
    /// The scheduler's stream is over, and all its alarms with it.
    AllGone,
}

impl AlarmList {
    /// The list `name` on `pool`, its table made if there is none.
    async fn on(pool: SqlitePool, name: &str) -> Result<AlarmList, SchedulerError> {
        let list = AlarmList {
            table: quoted(name),
            name: name.to_string(),
            pool,
        };
        let made = list.make().await;
        made.map_err(|error| SchedulerError::in_list(name, &error))?;
        Ok(list)
    }

    async fn make(&self) -> Result<(), sqlx::Error> {
        let table = &self.table;
        let index = quoted(&format!("{}-due", self.name));
        let made = format!(
            "CREATE TABLE IF NOT EXISTS {table} ( \
                 scheduler_root BLOB NOT NULL, \
                 alarm_id TEXT NOT NULL, \
                 target_aggregate TEXT NOT NULL, \
                 target_root BLOB NOT NULL, \
                 at_seconds INTEGER NOT NULL, \
                 at_nanos INTEGER NOT NULL, \
                 correlation BLOB NOT NULL, \
                 armed_at_sequence INTEGER NOT NULL, \
                 PRIMARY KEY (scheduler_root, alarm_id) \
             ) STRICT, WITHOUT ROWID; \
             CREATE INDEX IF NOT EXISTS {index} ON {table} (at_seconds, at_nanos);"
        );
        let made = sqlx::raw_sql(AssertSqlSafe(made));
        made.execute(&self.pool).await.map(drop)
    }

    /// Makes `change`, of the event that `ctx` is of.
    async fn keep(&self, change: Change, ctx: &ProjectionContext) -> Result<(), sqlx::Error> {
        let table = &self.table;
        let scheduler = root_of(ctx.stream());
        match change {
            Change::Set(armed) => self.put(armed, scheduler, ctx).await,
            Change::Gone(alarm_id) => {
                let gone = format!("DELETE FROM {table} WHERE scheduler_root = ? AND alarm_id = ?");
                let gone = sqlx::query(AssertSqlSafe(gone)).bind(scheduler);
                gone.bind(alarm_id).execute(&self.pool).await.map(drop)
            }
            Change::AllGone => {
                let gone = format!("DELETE FROM {table} WHERE scheduler_root = ?");
                let gone = sqlx::query(AssertSqlSafe(gone)).bind(scheduler);
                gone.execute(&self.pool).await.map(drop)
            }
        }
    }

    /// Puts the row of `armed` there, set in the stream of root `scheduler` by
    /// the event that `ctx` is of.
    async fn put(
        &self,
        armed: AlarmArmed,
        scheduler: Vec<u8>,
        ctx: &ProjectionContext,
    ) -> Result<(), sqlx::Error> {
        let put = format!(
            "INSERT OR REPLACE INTO {} VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            self.table
        );
        sqlx::query(AssertSqlSafe(put))
            .bind(scheduler)
            .bind(armed.alarm_id)
            .bind(&armed.target.aggregate)
            .bind(root_of(&armed.target))
            .bind(armed.at.seconds)
            .bind(armed.at.nanos)
            .bind(ctx.correlation_id().map(bytes).unwrap_or_default())
            .bind(ctx.sequence().cast_signed())
            .execute(&self.pool)
            .await
            .map(drop)
    }
}

/// `name` as an identifier of SQLite's.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

impl AsyncProjector for AlarmList {
    fn project<'a>(
        &'a mut self,
        event: &'a Received<'a>,
        ctx: &'a ProjectionContext,
    ) -> Option<Projecting<'a>> {
        let change = match changes(event) {
            Ok(change) => change?,
            Err(error) => return Some(projecting(async move { Err(Report::of(&error)) })),
        };
        Some(projecting(async move {
            let kept = self.keep(change, ctx).await;
            kept.map_err(|error| retried(&SchedulerError::in_list(&self.name, &error)))
        }))
    }
}

/// Whether `event` says that its stream is over: deleted, or ended.
pub(crate) fn is_over(event: &Received<'_>) -> bool {
    let named = type_name(event.type_url());
    named == StreamDeleted::full_name() || named == StreamEnded::full_name()
}

/// What `event` changes; `None` for one that the list does not follow.
fn changes(event: &Received<'_>) -> Result<Option<Change>, PayloadError> {
    if is_over(event) {
        return Ok(Some(Change::AllGone));
    }
    match SchedulerAggregateEvent::from_any(event.any()) {
        Ok(SchedulerAggregateEvent::AlarmArmed(armed)) => Ok(Some(Change::Set(armed))),
        Ok(SchedulerAggregateEvent::AlarmFired(fired)) => Ok(Some(Change::Gone(fired.alarm_id))),
        Ok(SchedulerAggregateEvent::AlarmCancelled(cancelled)) => {
            Ok(Some(Change::Gone(cancelled.alarm_id)))
        }
        Err(PayloadError::UnknownType { .. }) => Ok(None),
        Err(error) => Err(error),
    }
}

/// `error` as a failure that passes: the event is tried again.
fn retried(error: &SchedulerError) -> Bug {
    let wire = error.to_wire();
    Bug::retryable(RetryableStatus::Unavailable, &wire.code, wire.flat_args())
}

/// The bytes of `stream`'s root.
fn root_of(stream: &Cover) -> Vec<u8> {
    stream.root.as_ref().map(bytes).unwrap_or_default()
}

/// The bytes of `uuid`.
fn bytes(uuid: &Uuid) -> Vec<u8> {
    uuid.value.to_vec()
}

#[cfg(test)]
#[path = "list.test.rs"]
mod tests;
