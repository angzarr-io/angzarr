//! The list's table in a SQL database, SQLite or Postgres: one set of statements,
//! built by sea-query as the stores' are, and run by what the host's store crate
//! has for it.

use angzarr_embedded::angzarr_proto::BoxFuture;
use angzarr_embedded::markup::AggregateRoot as _;
use angzarr_embedded::v1::{Cover, Uuid};
use angzarr_embedded::{StoreError, Timestamp};
use angzarr_proto::time::{StoredInstant as _, WireTime as _};
use angzarr_store_sql::{Dialect as _, SqlRunner, SqlTables, Stored};
use sea_query::{
    ColumnDef, DeleteStatement, Expr, ExprTrait as _, Index, IndexCreateStatement, OnConflict,
    Order, Query, SelectStatement, Table, TableCreateStatement,
};

use crate::domain::SchedulerAggregateRoot;
use crate::list::DECLARED;
use crate::table::{AlarmTable, SetAlarm};

const SCHEDULER: &str = "scheduler_root";
const ALARM: &str = "alarm_id";
const SECONDS: &str = "at_seconds";
const NANOS: &str = "at_nanos";
const ARMED_AT: &str = "armed_at_sequence";

/// What both databases call the row that an `INSERT` found no place for.
const EXCLUDED: &str = "excluded";

/// The table's columns. What is no part of its key is what a second setting of an
/// alarm replaces.
const KEY: [&str; 2] = [SCHEDULER, ALARM];
const REST: [&str; 6] = [
    "target_aggregate",
    "target_root",
    SECONDS,
    NANOS,
    "correlation",
    ARMED_AT,
];

/// The list of the alarms that are set, in a table named `projector-scheduler-list`
/// of the database that `T` reaches: angzarr-store-sqlite's `SqliteTables` or
/// angzarr-store-postgres's `PostgresTables`. It may be in the event store's
/// database, and is then backed up and moved together with it.
#[derive(Clone, Debug)]
pub struct SqlAlarms<T> {
    tables: T,
}

impl<T: SqlTables> SqlAlarms<T> {
    /// The list in the database of `tables`.
    pub fn on(tables: T) -> SqlAlarms<T> {
        SqlAlarms { tables }
    }

    async fn removed(&self, gone: DeleteStatement) -> Result<(), StoreError> {
        self.tables.clone().execute(gone).await.map(drop)
    }
}

impl<T: SqlTables + 'static> AlarmTable for SqlAlarms<T> {
    fn make(&self) -> BoxFuture<'_, Result<(), StoreError>> {
        Box::pin(self.tables.make(table(), by_instant()))
    }

    fn put(&self, alarm: SetAlarm) -> BoxFuture<'_, Result<(), StoreError>> {
        let mut put = Query::insert();
        put.into_table(DECLARED)
            .columns(KEY.into_iter().chain(REST));
        let there = Expr::col((DECLARED, ARMED_AT));
        let not_later = there.lte(Expr::col((EXCLUDED, ARMED_AT)));
        let mut replaced = OnConflict::columns(KEY);
        (replaced.update_columns(REST)).action_and_where(not_later);
        put.on_conflict(replaced);
        let put = put.values(row(alarm)).map(|put| put.take());
        Box::pin(async move { self.tables.clone().insert(put).await.map(drop) })
    }

    fn remove<'a>(
        &'a self,
        scheduler: &'a SchedulerAggregateRoot,
        alarm_id: &'a str,
        sequence: u64,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        let mut gone = set_before(sequence, scheduler);
        gone.and_where(Expr::col(ALARM).eq(alarm_id));
        Box::pin(self.removed(gone))
    }

    fn remove_all<'a>(
        &'a self,
        scheduler: &'a SchedulerAggregateRoot,
        sequence: u64,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(self.removed(set_before(sequence, scheduler)))
    }

    fn due(&self, now: Timestamp) -> BoxFuture<'_, Result<Vec<SetAlarm>, StoreError>> {
        let mut due = earliest_first();
        due.columns(KEY.into_iter().chain(REST));
        due.and_where(set_for().lte(instant(now)));
        Box::pin(async move {
            let rows = self.tables.clone().rows(due).await?;
            rows.iter().map(alarm::<T>).collect()
        })
    }

    fn next(&self, now: Timestamp) -> BoxFuture<'_, Result<Option<Timestamp>, StoreError>> {
        let mut next = earliest_first();
        next.columns([SECONDS, NANOS]).limit(1);
        next.and_where(set_for().gt(instant(now)));
        Box::pin(async move {
            let rows = self.tables.clone().rows(next).await?;
            rows.first().map(|row| at::<T>(row, 0)).transpose()
        })
    }
}

/// The table. Its numbers have 64 bits: seconds need them, and one kind of number is
/// all that a row is read by.
fn table() -> TableCreateStatement {
    let text = |name| ColumnDef::new(name).text().not_null().take();
    let bytes = |name| ColumnDef::new(name).blob().not_null().take();
    let number = |name| ColumnDef::new(name).big_integer().not_null().take();
    let [aggregate, root, seconds, nanos, correlation, armed_at] = REST;
    Table::create()
        .table(DECLARED)
        .col(bytes(SCHEDULER))
        .col(text(ALARM))
        .col(text(aggregate))
        .col(bytes(root))
        .col(number(seconds))
        .col(number(nanos))
        .col(bytes(correlation))
        .col(number(armed_at))
        .primary_key(Index::create().col(SCHEDULER).col(ALARM))
        .take()
}

fn by_instant() -> IndexCreateStatement {
    Index::create()
        .name(format!("{DECLARED}-due"))
        .table(DECLARED)
        .col(SECONDS)
        .col(NANOS)
        .take()
}

/// `alarm`'s values, as the columns are listed: no correlation is no bytes.
fn row(alarm: SetAlarm) -> [Expr; 8] {
    let at = prost_types::Timestamp::of(alarm.at);
    let target = alarm.target.root.as_ref().map(bytes);
    let correlation = alarm.correlation.as_ref().map(bytes);
    [
        bytes(alarm.scheduler.uuid()).into(),
        alarm.alarm_id.into(),
        alarm.target.aggregate.into(),
        target.unwrap_or_default().into(),
        at.seconds.into(),
        i64::from(at.nanos).into(),
        correlation.unwrap_or_default().into(),
        alarm.armed_at.cast_signed().into(),
    ]
}

/// The alarm in `row`, whose values are as the columns are listed.
fn alarm<T: SqlRunner>(row: &T::Row) -> Result<SetAlarm, StoreError> {
    let failed = T::Dialect::unavailable;
    let correlation = row.bytes(6).map_err(failed)?;
    Ok(SetAlarm {
        scheduler: SchedulerAggregateRoot::of(uuid(row.bytes(0).map_err(failed)?)),
        alarm_id: row.text(1).map_err(failed)?,
        target: Cover {
            aggregate: row.text(2).map_err(failed)?,
            root: Some(uuid(row.bytes(3).map_err(failed)?)),
            edition: None,
        },
        at: at::<T>(row, 4)?,
        correlation: (!correlation.is_empty()).then(|| uuid(correlation)),
        armed_at: row.number(7).map_err(failed)?.cast_unsigned(),
    })
}

/// The instant whose seconds are in `row`'s column `from`, its nanoseconds next.
fn at<T: SqlRunner>(row: &T::Row, from: usize) -> Result<Timestamp, StoreError> {
    let failed = T::Dialect::unavailable;
    let seconds = row.number(from).map_err(failed)?;
    let nanos = row.number(from + 1).map_err(failed)?;
    let nanos = i32::try_from(nanos).unwrap_or(i32::MAX);
    Ok(prost_types::Timestamp { seconds, nanos }.nearest())
}

/// The rows of the stream `scheduler` that an event before the one at `sequence` set.
fn set_before(sequence: u64, scheduler: &SchedulerAggregateRoot) -> DeleteStatement {
    Query::delete()
        .from_table(DECLARED)
        .and_where(Expr::col(SCHEDULER).eq(bytes(scheduler.uuid())))
        .and_where(Expr::col(ARMED_AT).lt(sequence.cast_signed()))
        .take()
}

fn earliest_first() -> SelectStatement {
    Query::select()
        .from(DECLARED)
        .order_by(SECONDS, Order::Asc)
        .order_by(NANOS, Order::Asc)
        .take()
}

/// The instant of a row.
fn set_for() -> Expr {
    Expr::tuple([Expr::col(SECONDS), Expr::col(NANOS)])
}

fn instant(at: Timestamp) -> Expr {
    let at = prost_types::Timestamp::of(at);
    Expr::tuple([at.seconds.into(), i64::from(at.nanos).into()])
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
