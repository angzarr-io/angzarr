//! The list, a projector: every alarm that is set, in one SQLite table, so that
//! what is due is found by its instant and no stream is read for it.
//!
//! The table has the list's name. Each event leaves it as it would if it came
//! once: a row is put there, or taken away, by its key.

use angzarr_embedded::markup::{
    AggregateRoot as _, AsyncProjector, Bug, Projecting, ProjectionContext, Received, Report,
    RetryableStatus, projecting,
};
use angzarr_embedded::v1::{ComponentDescriptor, Cover, StreamDeleted, StreamEnded, Uuid};
use angzarr_embedded::{
    DiagnosticToWire as _, GeneratedDescriptors as _, Misconfigured, Payload as _, PayloadError,
    Timestamp, type_name,
};
use angzarr_store_sqlite::sqlx::{self, AssertSqlSafe, SqlitePool};
use prost::Name as _;
use tokio::sync::watch;

use crate::SchedulerError;
use crate::descriptors::DESCRIPTORS;
use crate::domain::{AlarmArmed, SchedulerAggregateEvent, SchedulerAggregateRoot};

/// The name that the list is declared by.
const DECLARED: &str = "projector-scheduler-list";

/// The list's descriptor: `named`, or as it is declared.
pub(crate) fn declared(named: Option<&str>) -> Result<ComponentDescriptor, Misconfigured> {
    let mut descriptor = DESCRIPTORS.descriptor(DECLARED)?;
    if let Some(name) = named {
        descriptor.name = name.to_string();
    }
    Ok(descriptor)
}

/// The list named `name`, in the table of that name. Its clones are one list: the
/// projector's writes to it, the clocks' read it.
#[derive(Clone, Debug)]
pub(crate) struct AlarmList {
    pool: SqlitePool,
    name: String,
    /// `name`, quoted as SQLite's identifier.
    table: String,
    /// Told of each alarm that this process puts there.
    set: watch::Sender<()>,
}

/// An alarm that is due, as its row has it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct DueAlarm {
    pub(crate) scheduler: SchedulerAggregateRoot,
    pub(crate) alarm_id: String,
    pub(crate) target: Cover,
    /// None for a row that has none.
    pub(crate) correlation: Option<Uuid>,
    /// Where the event that set it stands in the scheduler's stream.
    pub(crate) armed_at: u64,
}

/// The columns that [`DueAlarm`] is read from.
type DueRow = (Vec<u8>, String, String, Vec<u8>, Vec<u8>, i64);

impl From<DueRow> for DueAlarm {
    fn from((scheduler, alarm_id, aggregate, target, correlation, armed_at): DueRow) -> DueAlarm {
        DueAlarm {
            scheduler: SchedulerAggregateRoot::of(uuid(scheduler)),
            alarm_id,
            target: Cover {
                aggregate,
                root: Some(uuid(target)),
                edition: None,
            },
            correlation: (!correlation.is_empty()).then(|| uuid(correlation)),
            armed_at: armed_at.cast_unsigned(),
        }
    }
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
    pub(crate) async fn on(pool: SqlitePool, name: &str) -> Result<AlarmList, SchedulerError> {
        let list = AlarmList {
            table: quoted(name),
            name: name.to_string(),
            pool,
            set: watch::Sender::default(),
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
            Change::Set(armed) => {
                self.put(armed, scheduler, ctx).await?;
                self.set.send_replace(());
                Ok(())
            }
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

    /// Told of each alarm that this process puts in the list from now on.
    pub(crate) fn watched(&self) -> watch::Receiver<()> {
        self.set.subscribe()
    }

    /// The alarms whose instant is `now` or has passed, earliest first.
    pub(crate) async fn due(&self, now: Timestamp) -> Result<Vec<DueAlarm>, SchedulerError> {
        let due = format!(
            "SELECT scheduler_root, alarm_id, target_aggregate, target_root, correlation, \
                 armed_at_sequence \
             FROM {} WHERE (at_seconds, at_nanos) <= (?, ?) ORDER BY at_seconds, at_nanos",
            self.table
        );
        let due = sqlx::query_as::<_, DueRow>(AssertSqlSafe(due));
        let due = due.bind(now.seconds).bind(now.nanos);
        let rows = due.fetch_all(&self.pool).await;
        let rows = rows.map_err(|error| SchedulerError::in_list(&self.name, &error))?;
        Ok(rows.into_iter().map(DueAlarm::from).collect())
    }

    /// The first instant after `now` that an alarm is set for.
    pub(crate) async fn next(&self, now: Timestamp) -> Result<Option<Timestamp>, SchedulerError> {
        let next = format!(
            "SELECT at_seconds, at_nanos FROM {} \
             WHERE (at_seconds, at_nanos) > (?, ?) ORDER BY at_seconds, at_nanos LIMIT 1",
            self.table
        );
        let next = sqlx::query_as::<_, (i64, i32)>(AssertSqlSafe(next));
        let next = next.bind(now.seconds).bind(now.nanos);
        let row = next.fetch_optional(&self.pool).await;
        let row = row.map_err(|error| SchedulerError::in_list(&self.name, &error))?;
        Ok(row.map(|(seconds, nanos)| Timestamp { seconds, nanos }))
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

/// The UUID of the bytes that a row holds.
fn uuid(value: Vec<u8>) -> Uuid {
    Uuid {
        value: value.into(),
    }
}

/// The bytes of `uuid`.
fn bytes(uuid: &Uuid) -> Vec<u8> {
    uuid.value.to_vec()
}

#[cfg(test)]
#[path = "list.test.rs"]
mod tests;
