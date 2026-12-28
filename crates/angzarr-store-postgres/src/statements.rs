//! Every statement the store runs, built with sea-query from the schema's
//! identifiers (`schema`): the SQL stores' shared ones (angzarr-store-sql's
//! `statements`, re-exported here) and Postgres's own below. Run as written where
//! they are used: the transactions' `BEGIN`, the locks a write takes
//! ([`LOCKS`]), the look at the catalog ([`MADE_IN`]), and the migrations' DDL,
//! whose text sqlx's ledger checksums.

use angzarr_ports::outbox::Entries;
use angzarr_ports::StreamRef;
use sea_query::{
    Alias, CommonTableExpression, Expr, ExprTrait, Func, Iden, IntoTableRef, JoinType, Order,
    PostgresQueryBuilder, Query, QueryStatementWriter, SelectStatement, UnionType, WithClause,
    WithQuery,
};
use sea_query_sqlx::SqlxValues;
use sqlx::{AssertSqlSafe, SqlSafeStr, SqlStr};

use crate::schema::{DeadLetters, Events, Keyed, Outbox, PgTables, SqlxMigrations, WireStamp};

pub(crate) use angzarr_store_sql::statements::*;

/// `statement` as Postgres's text and the values it binds, in order.
pub(crate) fn postgres(statement: &impl QueryStatementWriter) -> (SqlStr, SqlxValues) {
    let (sql, values) = statement.build(PostgresQueryBuilder);
    (AssertSqlSafe(sql).into_sql_str(), SqlxValues(values))
}

/// Wait for each lock named, in order, and hold it until the transaction ends:
/// an advisory lock of the database's, its key the hash of its name (two names of
/// one hash wait for each other, no worse), after the schema's, so that the stores
/// in two schemas of one database do not wait for each other. A row on a table would
/// do only for what has one: a stream not yet written, a position at 0, have none.
pub(crate) const LOCKS: &str = "SELECT CASE WHEN wanted.exclusive \
     THEN pg_advisory_xact_lock(wanted.key) \
     ELSE pg_advisory_xact_lock_shared(wanted.key) END \
     FROM (SELECT hashtextextended(concat(current_schema(), ' ', name), 0), exclusive \
     FROM unnest($1::text[], $2::bool[]) AS named (name, exclusive)) \
     AS wanted (key, exclusive)";

/// Rows `(made)`: each table of the current schema with its columns, then its
/// indexes and its triggers in force, by name ([`crate::schema::MADE`]).
pub(crate) const MADE_IN: &str = "SELECT made.relname::text || '(' || \
     string_agg(held.attname::text, ' ' ORDER BY held.attnum) || ')' \
     FROM pg_class AS made JOIN pg_attribute AS held ON held.attrelid = made.oid \
     JOIN pg_namespace AS here ON here.oid = made.relnamespace \
     WHERE here.nspname = current_schema() AND made.relkind = 'r' \
     AND held.attnum > 0 AND NOT held.attisdropped GROUP BY made.relname \
     UNION ALL SELECT made.relname::text FROM pg_class AS made \
     JOIN pg_namespace AS here ON here.oid = made.relnamespace \
     WHERE here.nspname = current_schema() AND made.relkind = 'i' \
     UNION ALL SELECT rule.tgname::text FROM pg_trigger AS rule \
     JOIN pg_class AS made ON made.oid = rule.tgrelid \
     JOIN pg_namespace AS here ON here.oid = made.relnamespace \
     WHERE here.nspname = current_schema() \
     AND NOT rule.tgisinternal AND rule.tgenabled <> 'D'";

/// Rows `(domain, edition, root, next_sequence, before_last)` of every stream
/// held, of `aggregate` when there is one, in the key's order
/// ([`angzarr_store_sql::Listed::of`]). One statement that goes from each stream
/// to the next by the primary key, then to its last row and the one before it: a
/// few seeks a stream, however many events it holds.
pub(crate) fn streams(aggregate: Option<&str>) -> WithQuery {
    let listed = || Alias::new("listed");
    let (first, next, last) = (Alias::new("first"), Alias::new("next"), Alias::new("last"));
    let of_listed = |select: &mut SelectStatement| {
        for column in Events::KEY {
            select.and_where(Expr::col((Events::Table, column)).equals((listed(), column)));
        }
    };
    let mut from_first = Query::select();
    from_first
        .columns(Events::KEY)
        .from_subquery(least(aggregate).to_owned(), first);
    let mut after = least(aggregate);
    let key = Events::KEY.map(|column| Expr::col((Events::Table, column)));
    let passed = Events::KEY.map(|column| Expr::col((listed(), column)));
    after.and_where(Expr::tuple(key).gt(Expr::tuple(passed)));
    let from_next = Query::select()
        .columns(Events::KEY.map(|column| (next.clone(), column)))
        .from(listed())
        .join_lateral(JoinType::InnerJoin, after, next, Expr::cust("TRUE"))
        .to_owned();
    from_first.union(UnionType::All, from_next);
    let mut its_last = Query::select();
    its_last
        .column(Events::Sequence)
        .from(Events::Table)
        .order_by(Events::Sequence, Order::Desc)
        .limit(1);
    of_listed(&mut its_last);
    let sequence = || Expr::col((last.clone(), Events::Sequence));
    let mut before_last = Query::select();
    before_last
        .expr(Func::count(Expr::col((Events::Table, Events::Sequence))))
        .from(Events::Table)
        .and_where(Expr::col((Events::Table, Events::Sequence)).eq(sequence().sub(1)));
    of_listed(&mut before_last);
    let held = Query::select()
        .columns(Events::KEY.map(|column| (listed(), column)))
        .expr(sequence().add(1))
        .expr(scalar(before_last))
        .from(listed())
        .join_lateral(
            JoinType::InnerJoin,
            its_last,
            last.clone(),
            Expr::cust("TRUE"),
        )
        .order_by((listed(), Events::Domain), Order::Asc)
        .order_by((listed(), Events::Edition), Order::Asc)
        .order_by((listed(), Events::Root), Order::Asc)
        .to_owned();
    let streams = CommonTableExpression::new()
        .query(from_first)
        .columns(Events::KEY)
        .table_name(listed())
        .to_owned();
    let with = WithClause::new().recursive(true).cte(streams).to_owned();
    held.with(with)
}

/// The key of the first event in the key's order, of `aggregate` when there is
/// one.
fn least(aggregate: Option<&str>) -> SelectStatement {
    let mut select = Query::select();
    select.columns(Events::KEY).from(Events::Table);
    if let Some(aggregate) = aggregate {
        select.and_where(Expr::col(Events::Domain).eq(aggregate));
    }
    for column in Events::KEY {
        select.order_by(column, Order::Asc);
    }
    select.limit(1).to_owned()
}

/// Rows `(hearer, sequence)`: what `made` adds to the outbox, and the lowest of what
/// waited on `stream` before for each of `hearers`, in one statement. Its second part does
/// not see its first, which answers for itself.
pub(crate) fn made_and_waiting(
    stream: StreamRef<'_>,
    made: &[Entries<'_>],
    hearers: &[&str],
) -> Result<Option<WithQuery>, sea_query::error::Error> {
    let (Some(insert), Some(before)) = (add_entries(made), waiting_for_each(stream, hearers))
    else {
        return Ok(None);
    };
    let entry = [Outbox::Hearer, Outbox::Sequence];
    let mut insert = insert?;
    insert.returning(Query::returning().columns(entry));
    let name = Alias::new("made");
    let added = CommonTableExpression::new()
        .query(insert)
        .columns(entry)
        .table_name(name.clone())
        .to_owned();
    let all = Query::select()
        .columns(entry)
        .from(name)
        .union(UnionType::All, before)
        .to_owned();
    Ok(Some(all.with(WithClause::new().cte(added).to_owned())))
}

/// Row `(version, newest)`: the store's highest migration, and the newest wire
/// package its rows were written by.
pub(crate) fn format() -> SelectStatement {
    let highest = |column: Expr, table: sea_query::TableRef| {
        scalar(
            Query::select()
                .expr(Func::max(column))
                .from(table)
                .to_owned(),
        )
    };
    Query::select()
        .expr(highest(
            Expr::col(SqlxMigrations::Version),
            SqlxMigrations::Table.into_table_ref(),
        ))
        .expr(highest(
            Expr::col(WireStamp::Newest),
            WireStamp::Table.into_table_ref(),
        ))
        .to_owned()
}

/// Row `(1)` if sqlx has made its ledger in the current schema. Read from the
/// catalog's rows, never its name cache: a migrator that waited on another's lock
/// reads the table the other committed, where a name looked up before the wait
/// could still answer that there is none.
pub(crate) fn ledger_made() -> SelectStatement {
    Query::select()
        .expr(literal(1))
        .from((PgTables::Schema, PgTables::Table))
        .and_where(Expr::col(PgTables::Schemaname).eq(Expr::cust("current_schema()")))
        .and_where(Expr::col(PgTables::Tablename).eq(SqlxMigrations::Table.to_string()))
        .to_owned()
}

/// Rows `(version, description, installed_on, success, checksum,
/// execution_time)`: sqlx's ledger, in version order, its install time in
/// microseconds since the epoch.
pub(crate) fn ledger() -> SelectStatement {
    Query::select()
        .columns([SqlxMigrations::Version, SqlxMigrations::Description])
        .expr(Expr::cust(
            "(extract(epoch from installed_on) * 1000000)::bigint",
        ))
        .columns([
            SqlxMigrations::Success,
            SqlxMigrations::Checksum,
            SqlxMigrations::ExecutionTime,
        ])
        .from(SqlxMigrations::Table)
        .order_by(SqlxMigrations::Version, Order::Asc)
        .to_owned()
}

/// Move the dead letters' next id past every one held, and never back: an import
/// lands them under their own, and no id is given to another dead letter, not even
/// that of one that is gone.
pub(crate) fn dead_letter_ids_past_held() -> SelectStatement {
    let held = Query::select()
        .expr(Func::max(Expr::col(DeadLetters::Id)))
        .from(DeadLetters::Table)
        .to_owned();
    let ids = || {
        Func::cust(Alias::new("pg_get_serial_sequence"))
            .arg(DeadLetters::Table.to_string())
            .arg(DeadLetters::Id.to_string())
    };
    let unused = Func::cust(Alias::new("nextval")).arg(ids());
    let past = Func::cust(Alias::new("GREATEST"))
        .arg(scalar(held))
        .arg(unused);
    Query::select()
        .expr(Func::cust(Alias::new("setval")).arg(ids()).arg(past))
        .to_owned()
}

#[cfg(test)]
#[path = "statements.test.rs"]
mod tests;
