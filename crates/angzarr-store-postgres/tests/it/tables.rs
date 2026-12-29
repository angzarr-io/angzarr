//! A table of a component's own, in a database of its own.

use angzarr_ports::{StoreError, Unavailability};
use angzarr_store_postgres::sqlx::{self, Connection as _, Executor as _};
use angzarr_store_postgres::PostgresTables;
use angzarr_store_sql::{SqlRunner as _, SqlTables as _, Stored as _};
use sea_query::{ColumnDef, Expr, ExprTrait as _, Index, Query, Table};

use crate::server::{Database, HANGS};

async fn made(tables: &PostgresTables) -> Result<(), StoreError> {
    let table = Table::create()
        .table("own")
        .col(ColumnDef::new("name").text().not_null().primary_key())
        .col(ColumnDef::new("number").big_integer().not_null())
        .take();
    let index = Index::create()
        .name("own-by-number")
        .table("own")
        .col("number")
        .take();
    tables.make(table, index).await
}

/// `name` put there, with `number`: how many rows that changed.
async fn put(tables: &mut PostgresTables, name: &str, number: i64) -> Result<u64, StoreError> {
    let mut put = Query::insert();
    let put = put.into_table("own").columns(["name", "number"]);
    let put = put.values([name.into(), number.into()]);
    tables.insert(put.map(|put| put.take())).await
}

async fn numbers(tables: &mut PostgresTables) -> Vec<i64> {
    let read = Query::select().column("number").from("own").take();
    let rows = tables.rows(read).await.expect("read");
    let numbers = rows.iter().map(|row| row.number(0));
    numbers.collect::<Result<_, _>>().expect("numbers")
}

/// Why: a component makes its table at each start, and what an earlier start put
/// there stays.
#[tokio::test]
async fn a_table_that_is_there_is_left_as_it_is() {
    let database = Database::bare().await;
    let mut tables = PostgresTables::on(database.connections(1).await);
    made(&tables).await.expect("made");
    let seconds = 5_000_000_000;
    assert_eq!(put(&mut tables, "one", seconds).await, Ok(1));
    made(&tables).await.expect("found");
    assert_eq!(numbers(&mut tables).await, [seconds]);
    let gone = Query::delete()
        .from_table("own")
        .and_where(Expr::col("name").eq("one"))
        .take();
    assert_eq!(tables.execute(gone).await, Ok(1));
    assert_eq!(numbers(&mut tables).await, [0; 0]);
}

/// Why: two copies of a program that start at once both find no table. Left to
/// `IF NOT EXISTS`, the second fails on the name as the first commits, and does not
/// start. Both are held here by a third that has the name and gives it up.
#[tokio::test]
async fn two_programs_make_a_table_at_once() {
    let database = Database::bare().await;
    let mut third = database.connect().await;
    let mut held = third.begin().await.expect("begun");
    held.execute("CREATE TABLE own (name text)")
        .await
        .expect("made");
    let starts = |tables: PostgresTables| tokio::spawn(async move { made(&tables).await });
    let copies = [
        starts(PostgresTables::on(database.connections(1).await)),
        starts(PostgresTables::on(database.connections(1).await)),
    ];
    let both_wait = async {
        let mut asks = database.connect().await;
        let waiting = "SELECT count(*) FROM pg_stat_activity \
                       WHERE datname = current_database() AND wait_event_type = 'Lock'";
        while sqlx::query_scalar::<_, i64>(waiting)
            .fetch_one(&mut asks)
            .await
            .expect("asked")
            < 2
        {
            tokio::task::yield_now().await;
        }
    };
    let both_wait = tokio::time::timeout(HANGS, both_wait).await;
    both_wait.expect("both wait");
    held.rollback().await.expect("given up");
    for copy in copies {
        assert_eq!(copy.await.expect("run"), Ok(()));
    }
    let mut tables = PostgresTables::on(database.connections(1).await);
    assert_eq!(numbers(&mut tables).await, [0; 0]);
}

/// Why: an operator is told that the table is not there, in Postgres's own words. The
/// store's answer for one of its own, a newer release's format, would send him to the
/// wrong place.
#[tokio::test]
async fn a_table_that_is_not_there_is_named() {
    let database = Database::bare().await;
    let mut tables = PostgresTables::on(database.connections(1).await);
    let put = put(&mut tables, "one", 1).await.expect_err("no table");
    let read = Query::select().column("number").from("own").take();
    let read = tables.rows(read).await.map(drop).expect_err("no table");
    for failed in [put, read] {
        let text = failed.to_string();
        assert!(text.contains("own\\\" does not exist"), "{text}");
        assert!(
            matches!(&failed, StoreError::Unavailable { class, .. } if *class == Unavailability::Unwritable),
            "{failed:?}"
        );
    }
}
