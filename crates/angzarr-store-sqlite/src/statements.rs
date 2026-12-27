//! Every statement the store runs, built with sea-query from the schema's
//! identifiers (`schema`): the SQL stores' shared ones (angzarr-store-sql's
//! `statements`, re-exported here) and SQLite's own below, a pragma SQLite reads
//! as a table among them (`data_version`, `integrity_check`). Run as written
//! where they are used: the pragmas `journal_mode`, `secure_delete` and
//! `busy_timeout` (settings), `wal_checkpoint` (an action) and
//! `schema_version` (read for the file's header alone, see
//! `connect::opened`), the transaction's `BEGIN` verb, the backup's
//! `VACUUM INTO` and the migrations' DDL, whose text sqlx's ledger
//! checksums.

use angzarr_ports::StoreError;
use sea_query::{
    Alias, Asterisk, CaseStatement, Cond, Condition, Expr, ExprTrait, Func, Iden, InsertStatement,
    IntoTableRef, Order, Query, QueryStatementWriter, SelectStatement, SimpleExpr,
    SqliteQueryBuilder, TableRef, UnionType, UpdateStatement,
};
use sea_query_sqlx::SqlxValues;
use sqlx::{AssertSqlSafe, SqlSafeStr, SqlStr};

use crate::error::unavailable;
use crate::schema::{
    Backfills, Events, Keyed, PragmaDataVersion, PragmaIntegrityCheck, Snapshots, SqliteMaster,
    SqlxMigrations, WireStamp, RULES, TABLES,
};

pub(crate) use angzarr_store_sql::statements::*;

/// `statement` as SQLite's text and the values it binds, in order.
///
/// The text is asserted safe to sqlx (`AssertSqlSafe`): sea-query wrote
/// it, and every value is a bound parameter, none spliced into the text.
pub(crate) fn sqlite(statement: &impl QueryStatementWriter) -> (SqlStr, SqlxValues) {
    let (sql, values) = statement.build(SqliteQueryBuilder);
    (AssertSqlSafe(sql).into_sql_str(), SqlxValues(values))
}

/// Row `(domain, edition, root, next_sequence, before_last)` of the first
/// stream after `after` (from the first when `None`), in the key's order: by
/// aggregate, then main first (`''` sorts first), then edition and root. Where
/// there is an `aggregate`, of that one, as `after` is then. `before_last` counts
/// the row just before its last: none where the last is its first, or a
/// tombstone, whose events went. One seek of the key for the stream and one for
/// each of the two (SQLite's min/max optimization over the key's prefix), so
/// listing every stream with its head, one such row at a time, costs per stream
/// and never per event (decision 14.166).
pub(crate) fn stream_after(aggregate: Option<&str>, after: Option<&StoredKey>) -> SelectStatement {
    let listed = Alias::new("s");
    let at = |column: Events| Expr::col((listed.clone(), column));
    let sequence = || Expr::col((Events::Table, Events::Sequence));
    let of_stream = |answered: SimpleExpr| {
        let mut select = Query::select();
        select.expr(answered).from(Events::Table);
        for column in Events::KEY {
            select.and_where(Expr::col((Events::Table, column)).equals((listed.clone(), column)));
        }
        select
    };
    let last = of_stream(Func::max(sequence()).into());
    let mut before_last = of_stream(Func::count(sequence()).into());
    before_last.and_where(sequence().eq(scalar(last.clone()).sub(1)));
    let mut select = Query::select();
    select
        .expr(at(Events::Domain))
        .expr(at(Events::Edition))
        .expr(at(Events::Root))
        .expr(scalar(last).add(1))
        .expr(scalar(before_last))
        .from_as(Events::Table, listed.clone());
    if let Some(aggregate) = aggregate {
        select.and_where(at(Events::Domain).eq(aggregate));
    }
    if let Some((domain, edition, root)) = after {
        let mut key = vec![at(Events::Edition), at(Events::Root)];
        let mut past = vec![Expr::val(edition.clone()), Expr::val(root.clone())];
        // Of one aggregate the domain is the search's already: SQLite would take
        // that and leave the whole key's comparison to each row.
        if aggregate.is_none() {
            key.insert(0, at(Events::Domain));
            past.insert(0, Expr::val(domain.clone()));
        }
        select.and_where(Expr::tuple(key).gt(Expr::tuple(past)));
    }
    select
        .order_by((listed.clone(), Events::Domain), Order::Asc)
        .order_by((listed.clone(), Events::Edition), Order::Asc)
        .order_by((listed, Events::Root), Order::Asc)
        .limit(1)
        .to_owned()
}

/// Row `(data_version, total_changes())`: what a change token is made of.
pub(crate) fn change_token() -> SelectStatement {
    Query::select()
        .column(PragmaDataVersion::DataVersion)
        .expr(Func::cust(Alias::new("total_changes")))
        .from(PragmaDataVersion::Table)
        .to_owned()
}

/// Rows `integrity_check`: each problem SQLite finds checking the whole
/// file, or the one row `ok`.
pub(crate) fn integrity_check() -> SelectStatement {
    Query::select()
        .column(PragmaIntegrityCheck::IntegrityCheck)
        .from(PragmaIntegrityCheck::Table)
        .to_owned()
}

/// Whether a row of `sqlite_master` is the table `name`.
fn table_named(name: SimpleExpr) -> Condition {
    Cond::all()
        .add(Expr::col(SqliteMaster::Type).eq(literal("table")))
        .add(Expr::col(SqliteMaster::Name).eq(name))
}

/// Row `(count(*))`: 1 if the database holds a table `name`, else 0.
pub(crate) fn tables_named(name: &str) -> SelectStatement {
    Query::select()
        .expr(Func::count(Expr::col(Asterisk)))
        .from(SqliteMaster::Table)
        .cond_where(table_named(Expr::val(name)))
        .to_owned()
}

/// Row `(count(*))`: how many rows `table` holds.
pub(crate) fn rows_in(table: impl Iden + 'static) -> SelectStatement {
    Query::select()
        .expr(Func::count(Expr::col(Asterisk)))
        .from(table)
        .to_owned()
}

/// Row `(count(*))`: how many entries the database's schema holds.
pub(crate) fn schema_entries() -> SelectStatement {
    Query::select()
        .expr(Func::count(Expr::col(Asterisk)))
        .from(SqliteMaster::Table)
        .to_owned()
}

/// Rows `(kind, name, text)` of what angzarr's migrations made
/// ([`TABLES`], [`RULES`]), and of nothing that a host keeps beside it: each
/// table (`table`) by each of its columns, and each index (`index`) and trigger
/// (`trigger`) with the text that made it.
pub(crate) fn schema_found() -> SelectStatement {
    let columns = Alias::new("columns");
    let of_table = Func::cust(Alias::new("pragma_table_info"))
        .arg(Expr::col((SqliteMaster::Table, SqliteMaster::Name)));
    let rules = Query::select()
        .columns([SqliteMaster::Type, SqliteMaster::Name, SqliteMaster::Sql])
        .from(SqliteMaster::Table)
        .cond_where(Expr::col(SqliteMaster::Type).is_in(["index", "trigger"]))
        .cond_where(Expr::col(SqliteMaster::Name).is_in(RULES))
        .to_owned();
    let ours = TABLES.map(|(table, _)| table);
    Query::select()
        .column((SqliteMaster::Table, SqliteMaster::Type))
        .column((SqliteMaster::Table, SqliteMaster::Name))
        .column((columns.clone(), Alias::new("name")))
        .from(SqliteMaster::Table)
        .from_function(of_table, columns)
        .cond_where(Expr::col((SqliteMaster::Table, SqliteMaster::Type)).eq(literal("table")))
        .cond_where(Expr::col((SqliteMaster::Table, SqliteMaster::Name)).is_in(ours))
        .union(UnionType::All, rules)
        .to_owned()
}

/// Row `(done)`: whether the backfill `name` has run.
pub(crate) fn backfill_done(name: &str) -> SelectStatement {
    Query::select()
        .column(Backfills::Done)
        .from(Backfills::Table)
        .cond_where(Expr::col(Backfills::Name).eq(name))
        .to_owned()
}

/// Mark the backfill `name` done.
pub(crate) fn backfill_ran(name: &str) -> UpdateStatement {
    Query::update()
        .table(Backfills::Table)
        .value(Backfills::Done, literal(1))
        .cond_where(Expr::col(Backfills::Name).eq(name))
        .to_owned()
}

/// The stamp of a store that holds nothing: the wire package `current`.
pub(crate) fn insert_stamp(current: i64) -> Result<InsertStatement, StoreError> {
    Ok(Query::insert()
        .into_table(WireStamp::Table)
        .columns([WireStamp::Id, WireStamp::Oldest, WireStamp::Newest])
        .values([literal(1), current.into(), current.into()])
        .map_err(unavailable)?
        .to_owned())
}

/// Row `(oldest, newest)`: the store's stamp; its newest NULL where the stamp
/// took it from a damaged row. Its columns are named as [`format()`]'s are.
pub(crate) fn wire_stamp() -> SelectStatement {
    Query::select()
        .column((WireStamp::Table, WireStamp::Oldest))
        .expr(numbered(Expr::col((WireStamp::Table, WireStamp::Newest))))
        .from(WireStamp::Table)
        .to_owned()
}

/// Row `(newest)`: the newest wire package that a row of `table` was written by,
/// NULL where none says so.
pub(crate) fn newest_wire(table: impl Iden + 'static, wire: impl Iden) -> SelectStatement {
    Query::select()
        .expr(Func::max(numbered(Expr::col(wire))))
        .from(table)
        .to_owned()
}

/// `column` where it is an integer, else NULL.
fn numbered(column: SimpleExpr) -> SimpleExpr {
    let kind = Func::cust(Alias::new("typeof")).arg(column.clone());
    CaseStatement::new()
        .case(Expr::expr(kind).eq(literal("integer")), column)
        .into()
}

/// Row `(version, newest)`: the store's highest migration, and the newest wire
/// package its rows were written by; each NULL where there is none, or where
/// the stamp took it from a damaged row. Each column is named with its table:
/// SQLite reads a bare quoted name of no column as a text.
pub(crate) fn format() -> SelectStatement {
    let highest = |column: SimpleExpr, table: TableRef| {
        let select = Query::select()
            .expr(Func::max(column))
            .from(table)
            .to_owned();
        SimpleExpr::SubQuery(None, Box::new(select.into()))
    };
    Query::select()
        .expr(highest(
            Expr::col((SqlxMigrations::Table, SqlxMigrations::Version)),
            SqlxMigrations::Table.into_table_ref(),
        ))
        .expr(highest(
            numbered(Expr::col((WireStamp::Table, WireStamp::Newest))),
            WireStamp::Table.into_table_ref(),
        ))
        .to_owned()
}

/// Rows `(domain, edition, root, sequence, page, wire)` of every page
/// another wire package than `wire` wrote.
pub(crate) fn pages_not_of(wire: i64) -> SelectStatement {
    Query::select()
        .columns(Events::KEY)
        .columns([Events::Sequence, Events::Page, Events::Wire])
        .from(Events::Table)
        .cond_where(Expr::col(Events::Wire).ne(wire))
        .to_owned()
}

/// Rewrite the page at `sequence` of the stream `key` as `page`, written
/// by the wire package `wire`.
pub(crate) fn rewrite_page(
    key: StoredKey,
    sequence: i64,
    page: Vec<u8>,
    wire: i64,
) -> UpdateStatement {
    Query::update()
        .table(Events::Table)
        .value(Events::Page, page)
        .value(Events::Wire, wire)
        .cond_where(keyed::<Events>(key))
        .cond_where(Expr::col(Events::Sequence).eq(sequence))
        .to_owned()
}

/// Rows `(domain, edition, root, snapshot, wire)` of every snapshot another
/// wire package than `wire` wrote.
pub(crate) fn snapshots_not_of(wire: i64) -> SelectStatement {
    export_snapshots()
        .cond_where(Expr::col(Snapshots::Wire).ne(wire))
        .to_owned()
}

/// Rewrite the snapshot at `key` as `snapshot`, written by the wire package
/// `wire`.
pub(crate) fn rewrite_snapshot(key: StoredKey, snapshot: Vec<u8>, wire: i64) -> UpdateStatement {
    Query::update()
        .table(Snapshots::Table)
        .value(Snapshots::Snapshot, snapshot)
        .value(Snapshots::Wire, wire)
        .cond_where(keyed::<Snapshots>(key))
        .to_owned()
}

/// Raise the stamp's oldest to `wire`, and its newest with it where that
/// is below.
pub(crate) fn raise_stamp(wire: i64) -> UpdateStatement {
    Query::update()
        .table(WireStamp::Table)
        .value(WireStamp::Oldest, wire)
        .value(
            WireStamp::Newest,
            Func::greatest([Expr::col(WireStamp::Newest), Expr::val(wire)]),
        )
        .to_owned()
}

/// Row `(name)` once sqlx has made its ledger, `_sqlx_migrations`.
pub(crate) fn ledger_made() -> SelectStatement {
    Query::select()
        .column(SqliteMaster::Name)
        .from(SqliteMaster::Table)
        .cond_where(table_named(literal("_sqlx_migrations")))
        .to_owned()
}

/// Rows `(version, description, installed_on, success, checksum,
/// execution_time)`: sqlx's ledger, in version order. Its columns are named as
/// [`format()`]'s are.
pub(crate) fn ledger() -> SelectStatement {
    let columns = [
        SqlxMigrations::Version,
        SqlxMigrations::Description,
        SqlxMigrations::InstalledOn,
        SqlxMigrations::Success,
        SqlxMigrations::Checksum,
        SqlxMigrations::ExecutionTime,
    ];
    Query::select()
        .columns(columns.map(|column| (SqlxMigrations::Table, column)))
        .from(SqlxMigrations::Table)
        .order_by((SqlxMigrations::Table, SqlxMigrations::Version), Order::Asc)
        .to_owned()
}
