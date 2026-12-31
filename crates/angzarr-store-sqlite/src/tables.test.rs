//! A table of a component's own, in a file of its own.

use angzarr_ports::StoreError;
use angzarr_store_sql::Stored as _;
use sea_query::{ColumnDef, Expr, ExprTrait as _, Index, Query, Table};
use sqlx::sqlite::SqliteConnectOptions;

use super::*;
use crate::test_database::{database, Database};

async fn tables(file: &Database) -> SqliteTables {
    let options = SqliteConnectOptions::new().filename(file);
    let pool = SqlitePool::connect_with(options.create_if_missing(true)).await;
    SqliteTables::on(pool.expect("the file opens"))
}

async fn made(tables: &SqliteTables) -> Result<(), StoreError> {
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
async fn put(tables: &mut SqliteTables, name: &str, number: Expr) -> Result<u64, StoreError> {
    let mut put = Query::insert();
    let put = put.into_table("own").columns(["name", "number"]);
    let put = put.values([name.into(), number]);
    tables.insert(put.map(|put| put.take())).await
}

async fn numbers(tables: &mut SqliteTables) -> Vec<i64> {
    let read = Query::select().column("number").from("own").take();
    let rows = tables.rows(read).await.expect("read");
    rows.iter()
        .map(|row| row.number(0).expect("a number"))
        .collect()
}

/// Why: a component makes its table at each start, and what an earlier start put
/// there stays.
#[tokio::test]
async fn a_table_that_is_there_is_left_as_it_is() {
    let file = database();
    let mut tables = tables(&file).await;
    made(&tables).await.expect("made");
    let seconds = 5_000_000_000_i64;
    assert_eq!(put(&mut tables, "one", seconds.into()).await, Ok(1));
    made(&tables).await.expect("found");
    assert_eq!(numbers(&mut tables).await, [seconds]);
    let gone = Query::delete()
        .from_table("own")
        .and_where(Expr::col("name").eq("one"))
        .take();
    assert_eq!(tables.execute(gone).await, Ok(1));
    assert_eq!(numbers(&mut tables).await, [0; 0]);
}

/// Why: SQLite keeps a text in a number's column unless the table says that it must
/// not, and whoever reads the row then fails, for as long as it is there.
#[tokio::test]
async fn a_column_holds_only_its_type() {
    let file = database();
    let mut tables = tables(&file).await;
    made(&tables).await.expect("made");
    assert!(put(&mut tables, "one", "a text".into()).await.is_err());
}

/// Why: an operator is told what SQLite said.
#[tokio::test]
async fn a_failure_has_sqlites_own_words() {
    let file = database();
    let mut tables = tables(&file).await;
    let refused = put(&mut tables, "one", 1.into())
        .await
        .expect_err("no table");
    assert!(
        refused.to_string().contains("no such table: own"),
        "{refused}"
    );
    let read = tables
        .rows(Query::select().column("number").from("own").take())
        .await;
    let refused = read.expect_err("no table");
    assert!(
        refused.to_string().contains("no such table: own"),
        "{refused}"
    );
}

/// Why: an application's one database may be in memory, and that is one connection: a
/// component's table is on the store's own, or it is in no database that the store has.
/// Given back as the store's calls give theirs, it holds up neither the next call nor
/// the close.
#[tokio::test]
async fn a_table_over_a_store_s_connections_is_in_its_database() {
    let store = crate::connect::in_memory(&crate::connect::Settings::default()).await;
    let store = store.expect("it opens");
    let mut own = store.tables();
    made(&own).await.expect("made");
    assert_eq!(put(&mut own, "one", 1.into()).await, Ok(1));
    let mut one = store.taken().await.expect("free again");
    let kept: i64 = sqlx::query_scalar("SELECT number FROM own")
        .fetch_one(&mut *one)
        .await
        .expect("it is there");
    assert_eq!(kept, 1);
    drop(one);
    assert_eq!(numbers(&mut own).await, [1]);
    store.close().await;
    assert!(made(&own).await.is_err(), "closed with the store");
}
