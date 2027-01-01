//! Several components of one application, each with its own schema of the one
//! database, through a connection pooler (PgBouncer) that gives them the same few
//! server connections in turn. What a component says once of its connection is lost
//! there, or said to another component: so the suite of the store runs through it too,
//! and the calls of two components are made to take turns on one server connection.
//!
//! The poolers are `just test-postgres`'s, each PgBouncer as it comes but for how it
//! pools ([`Way`]).

use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::contract::{main_stream, page};
use angzarr_ports::{
    BoxFuture, EventStore, Migrations, ReadStore, ReadUnit, SnapshotStore as _, StoreError, Time,
    Timestamp, Write,
};
use angzarr_store_postgres::sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use angzarr_store_postgres::sqlx::{self, Connection as _, PgConnection};
use angzarr_store_postgres::{
    PostgresConnections, PostgresSchema, PostgresStore, PostgresTables, Settings,
};

use crate::server::{options, over, Database, HANGS};

/// How a pooler lends its server connections.
#[derive(Clone, Copy, Debug)]
pub enum Way {
    /// No pooler.
    Direct,
    /// To one client until it leaves, then to another: twenty of them.
    Session,
    /// For a transaction: three of them.
    Transaction,
    /// For a transaction, and there is one.
    Single,
    /// As `Single`, and it knows of no client's prepared statements.
    Untracked,
}

/// The options of a connection to `database` through the pooler.
fn through(way: Way, database: &Database) -> PgConnectOptions {
    let port = match way {
        Way::Direct => "ANGZARR_TEST_POSTGRES_PORT",
        Way::Session => "ANGZARR_TEST_PGBOUNCER_SESSION_PORT",
        Way::Transaction => "ANGZARR_TEST_PGBOUNCER_TRANSACTION_PORT",
        Way::Single => "ANGZARR_TEST_PGBOUNCER_SINGLE_PORT",
        Way::Untracked => "ANGZARR_TEST_PGBOUNCER_UNTRACKED_PORT",
    };
    let port = std::env::var(port).expect("`just test-postgres` names the pooler's port");
    let options = options(&database.0).port(port.parse().expect("a port"));
    // sqlx says one at the start, by which PgBouncer refuses the connection.
    options.extra_float_digits(None)
}

/// The connections of the component whose schema is `schema`.
fn component(way: Way, database: &Database, schema: &str, size: u32) -> PostgresConnections {
    let pool = PgPoolOptions::new()
        .max_connections(size)
        .connect_lazy_with(through(way, database));
    over(pool).in_schema(schema)
}

/// The store of the component whose schema is `schema`, which its `migrate` made.
async fn made(way: Way, database: &Database, schema: &str, size: u32) -> PostgresStore {
    let connections = component(way, database, schema, size);
    let migrate = PostgresSchema::new(connections.clone());
    migrate.run().await.expect("the schema is migrated");
    let store = PostgresStore::open(connections, Settings::default()).await;
    store.expect("a migrated schema opens")
}

/// Every table of `database`, as `schema.table`, asked of the server itself.
async fn tables(database: &Database) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT schemaname || '.' || tablename FROM pg_tables \
         WHERE schemaname NOT IN ('pg_catalog', 'information_schema') ORDER BY 1",
    )
    .fetch_all(&mut database.connect().await)
    .await
    .expect("the catalog")
}

/// The store of one component beside another's, for the suite.
async fn store(way: Way) -> PostgresStore {
    pair(way).await.0
}

/// Two handles on one component's schema, as two of its processes have.
async fn pair(way: Way) -> (PostgresStore, PostgresStore) {
    let database = Database::bare().await;
    made(way, &database, "policy-other", 1).await;
    let one = made(way, &database, "agg-order", 8).await;
    let two = component(way, &database, "agg-order", 8);
    let two = PostgresStore::open(two, Settings::default()).await;
    apart(&database, &["agg-order", "policy-other"]).await;
    (one, two.expect("opens"))
}

/// `schemas` have the same tables each, and no other schema has any.
async fn apart(database: &Database, schemas: &[&str]) {
    let all = tables(database).await;
    let of = |schema: &str| -> Vec<String> {
        let within = format!("{schema}.");
        let names = all.iter().filter_map(|one| one.strip_prefix(&within));
        names.map(str::to_string).collect()
    };
    let first = of(schemas[0]);
    assert!(!first.is_empty(), "no table in {}: {all:?}", schemas[0]);
    for schema in schemas {
        assert_eq!(of(schema), first, "{schema} of {all:?}");
    }
    assert_eq!(all.len(), first.len() * schemas.len(), "elsewhere: {all:?}");
}

/// The suite of `contract.rs`, each check on a component of its own beside another.
macro_rules! suite {
    ($name:ident, $way:expr) => {
        mod $name {
            use super::*;
            use crate::contract::{runtime_sections, sections};

            sections!(super::store($way).await;
                base read_one_handle notify follow follow_letters follow_import until_time
                list_streams processed dead_letters export export_dead_letters
                export_every_kind import export_import migrations buffer
                buffer_export_import
            );
            sections!(super::pair($way).await;
                shared_handles shared_handles_read shared_handles_export
                shared_handles_buffer
            );
            #[cfg(feature = "delete")]
            sections!(super::store($way).await;
                delete read_one_handle_delete follow_delete list_streams_delete
                processed_delete dead_letters_delete
            );

            mod runtime {
                use super::*;

                runtime_sections!(super::store($way).await;
                    export import follow counted counted_import
                );
                runtime_sections!(super::pair($way).await; shared_handles);
            }
        }
    };
}

suite!(session, Way::Session);
suite!(transaction, Way::Transaction);

/// The `migrate` steps of `many` components at once, each over connections that it then
/// closes, as the program does; then a store of each.
async fn migrated_at_once(way: Way, many: usize) {
    let database = Database::bare().await;
    let schemas: Vec<String> = (0..many).map(|n| format!("agg-{n}")).collect();
    let steps: Vec<_> = schemas
        .iter()
        .map(|schema| {
            let connections = component(way, &database, schema, 1);
            tokio::spawn(async move {
                let migrate = PostgresSchema::new(connections.clone());
                let ran = migrate.run().await;
                connections.pool().close().await;
                ran.map(|ran| ran.len())
            })
        })
        .collect();
    for step in steps {
        let ran = step.await.expect("it ends").expect("it is migrated");
        assert_ne!(ran, 0, "it found another's tables");
    }
    let schemas: Vec<&str> = schemas.iter().map(String::as_str).collect();
    apart(&database, &schemas).await;
}

/// Why: the components of a release are migrated at once, and a pooler lends each
/// connection to one after the other. A set of tables in `public`, or two components on
/// one set, is found only when their events are mixed.
#[tokio::test(flavor = "multi_thread")]
async fn components_migrated_at_once_by_session_have_a_schema_each() {
    migrated_at_once(Way::Session, 40).await;
}

/// The same, each transaction of theirs on whichever of three connections is free.
#[tokio::test(flavor = "multi_thread")]
async fn components_migrated_at_once_by_transaction_have_a_schema_each() {
    migrated_at_once(Way::Transaction, 6).await;
}

/// The same, all on one connection.
#[tokio::test(flavor = "multi_thread")]
async fn components_migrated_at_once_on_one_connection_have_a_schema_each() {
    migrated_at_once(Way::Single, 6).await;
}

/// Two components' stores, whose streams of one name differ in length: `n` events in the
/// one, `n + 1` in the other.
async fn two(way: Way) -> (Database, PostgresStore, PostgresStore) {
    let database = Database::bare().await;
    let one = made(way, &database, "agg-order", 2).await;
    let other = made(way, &database, "agg-cart", 2).await;
    (database, one, other)
}

/// How many events `store` has of the stream, by each kind of read there is.
async fn lengths(store: &PostgresStore) -> Vec<usize> {
    let stream = main_stream("same", 1);
    let head = store.head(stream).await.expect("a head").next_sequence;
    let whole = store.read(stream, 0, None).await.expect("a read");
    let part = store.read(stream, 0, Some(9)).await.expect("a read");
    let mut unit = store.begin_read().await.expect("a unit");
    let held = unit.read(stream, 0, None).await.expect("a unit's read");
    drop(unit);
    let listed = store.covers("same").await.expect("the covers").len();
    store.read_snapshot(stream).await.expect("no snapshot");
    let head = usize::try_from(head).expect("few");
    vec![
        head,
        whole.pages.len(),
        part.pages.len(),
        held.pages.len(),
        listed,
    ]
}

async fn saved(store: &PostgresStore, at: u64) {
    let stream = main_stream("same", 1);
    let pages = [page(at, 1)];
    let write = store.write(Write::append("same", stream, at, &pages));
    write.await.expect("it lands");
}

/// Why: on one server connection each call of a component follows one of another's, so a
/// schema that the connection was told is the other's.
#[tokio::test]
async fn components_that_take_turns_on_one_connection_keep_apart() {
    let (database, one, other) = two(Way::Single).await;
    saved(&other, 0).await;
    for n in 0..3 {
        saved(&one, n).await;
        saved(&other, n + 1).await;
        let n = usize::try_from(n).expect("few");
        assert_eq!(lengths(&one).await, [n + 1, n + 1, n + 1, n + 1, 1]);
        assert_eq!(lengths(&other).await, [n + 2, n + 2, n + 2, n + 2, 1]);
    }
    apart(&database, &["agg-order", "agg-cart"]).await;
}

/// Why: a call is several messages to the server, and the pooler may serve another
/// component between any two. Here it must: both wait for the one connection, and it
/// serves who waited first, so that their messages alternate.
#[tokio::test]
async fn calls_of_two_components_that_wait_for_one_connection_keep_apart() {
    let (database, one, other) = two(Way::Single).await;
    saved(&other, 0).await;
    // New statements, for a message more, on each of the connections.
    let (one_of, other_of) = (
        component(Way::Single, &database, "agg-order", 1),
        component(Way::Single, &database, "agg-cart", 1),
    );
    let one = reopened(one_of, one).await;
    let other = reopened(other_of, other).await;
    let held = through(Way::Single, &database);
    let mut held = PgConnection::connect_with(&held).await.expect("connects");
    sqlx::raw_sql("BEGIN")
        .execute(&mut held)
        .await
        .expect("held");
    let stream = main_stream("same", 1);
    let (head, pages) = ([page(0, 1)], [page(1, 1)]);
    let write = one.write(Write::append("same", stream, 0, &head));
    let writes = other.write(Write::append("same", stream, 1, &pages));
    let let_go = async {
        both_wait(&database).await;
        sqlx::raw_sql("COMMIT")
            .execute(&mut held)
            .await
            .expect("let go");
    };
    let (ours, theirs, ()) = tokio::join!(write, writes, let_go);
    ours.expect("the first lands in its own");
    theirs.expect("the second lands in its own");
    sqlx::raw_sql("BEGIN")
        .execute(&mut held)
        .await
        .expect("held");
    let let_go = async {
        both_wait(&database).await;
        sqlx::raw_sql("COMMIT")
            .execute(&mut held)
            .await
            .expect("let go");
    };
    let (ours, theirs, ()) = tokio::join!(one.head(stream), other.head(stream), let_go);
    assert_eq!(ours.expect("a head").next_sequence, 1);
    assert_eq!(theirs.expect("a head").next_sequence, 2);
}

/// The store that `old` is, over connections of its own.
async fn reopened(connections: PostgresConnections, old: PostgresStore) -> PostgresStore {
    drop(old);
    let store = PostgresStore::open(connections, Settings::default()).await;
    store.expect("opens")
}

/// Return once two clients of the pooler wait for a connection to `database`, as it says.
async fn both_wait(database: &Database) {
    let console = through(Way::Single, &Database("pgbouncer".to_string()));
    let mut console = PgConnection::connect_with(&console).await.expect("console");
    let waiting = async {
        loop {
            let pools = sqlx::raw_sql("SHOW POOLS").fetch_all(&mut console).await;
            let pools = pools.expect("its pools");
            let here = pools.iter().find(|pool| {
                let name: &str = sqlx::Row::get(*pool, "database");
                name == database.0
            });
            let waiting = here.map(|pool| sqlx::Row::get_unchecked(pool, "cl_waiting"));
            if waiting == Some("2".to_string()) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    };
    let waiting = tokio::time::timeout(HANGS, waiting).await;
    waiting.expect("both wait for the connection");
}

/// Why: what a component leaves on a server connection, the next client of it has,
/// whoever that is.
#[tokio::test]
async fn nothing_of_a_component_stays_on_the_connection() {
    let (database, one, _) = two(Way::Single).await;
    saved(&one, 0).await;
    lengths(&one).await;
    let next = through(Way::Single, &database);
    let mut next = PgConnection::connect_with(&next).await.expect("connects");
    let left: Vec<String> = sqlx::query_scalar(
        "SELECT name || '=' || setting FROM pg_settings WHERE setting <> reset_val \
         AND name IN ('search_path', 'lock_timeout', 'statement_timeout', \
         'idle_in_transaction_session_timeout', 'default_transaction_isolation') \
         UNION ALL SELECT 'lock ' || objid FROM pg_locks WHERE locktype = 'advisory' \
         AND pid = pg_backend_pid()",
    )
    .fetch_all(&mut next)
    .await
    .expect("what is set there");
    assert!(left.is_empty(), "left there: {left:?}");
}

/// The code of `refused`'s cause.
fn code<T>(refused: Result<T, StoreError>) -> &'static str {
    match refused {
        Err(StoreError::Unavailable { cause, .. }) => cause.code,
        Err(other) => panic!("{other:?}"),
        Ok(_) => "none",
    }
}

const MIXED: &str = "angzarr-store-postgres-statements-mixed";

/// Why: such a pooler runs one component's statement with another's values now and then,
/// and nothing in the store can help it. Each start says so, the first on a server
/// connection that nobody has used among them: it has no name to collide with.
#[tokio::test]
async fn a_pooler_that_mixes_up_prepared_statements_is_refused_at_each_start() {
    let database = Database::new().await;
    let connections = component(Way::Untracked, &database, "public", 2);
    let opened = PostgresStore::open(connections.clone(), Settings::default()).await;
    assert_eq!(code(opened), MIXED, "a component's start");
    let migrated = PostgresSchema::new(connections.clone()).run().await;
    assert_eq!(code(migrated), MIXED, "migrate");
    let made = crate::tables::made(&PostgresTables::on(connections)).await;
    assert_eq!(code(made), MIXED, "a component with a table of its own");
}

/// Why: with one connection the start cannot find it out, and the name that is taken
/// already would be told as some failure of the database's.
#[tokio::test]
async fn a_statements_name_that_another_client_took_says_the_same() {
    let database = Database::new().await;
    for wanted in ["none", MIXED] {
        let one = component(Way::Untracked, &database, "public", 1);
        let ledger = PostgresSchema::new(one).applied().await;
        assert_eq!(code(ledger), wanted);
    }
}

/// Why: most often the name was this client's, and another took it since: the server then
/// finds the wrong number of values. Told as some failure of the database's, it would come
/// back on each try, and nobody would learn what to set.
#[tokio::test]
async fn a_statements_name_that_is_taken_while_in_use_says_the_same() {
    let database = Database::new().await;
    let one = component(Way::Untracked, &database, "public", 1);
    let store = PostgresStore::open(one, Settings::default()).await;
    let store = store.expect("with one connection nothing shows");
    saved(&store, 0).await;
    lengths(&store).await;

    let another = through(Way::Untracked, &database);
    let mut another = PgConnection::connect_with(&another)
        .await
        .expect("connects");
    let names = (1..=100).map(|n| format!("PREPARE sqlx_s_{n} AS SELECT 1;"));
    let takes = format!("DEALLOCATE ALL; {}", names.collect::<String>());
    let taken = sqlx::raw_sql(sqlx::AssertSqlSafe(takes)).execute(&mut another);
    taken.await.expect("the names are taken");

    let stream = main_stream("same", 1);
    for _ in 0..2 {
        assert_eq!(code(store.head(stream).await), MIXED);
        let pages = [page(1, 1)];
        let write = store.write(Write::append("same", stream, 1, &pages));
        assert_eq!(code(write.await), MIXED);
    }
}

/// Why: a pooler ends a call that it lets wait for too long with the same SQLSTATE, and a
/// setting for statements would not mend that. Here the server says it, for another reason.
#[tokio::test]
async fn the_sqlstate_alone_does_not_say_that_statements_are_mixed() {
    let database = Database::new().await;
    let store = made(Way::Direct, &database, "public", 1).await;
    let mut direct = PgConnection::connect_with(&through(Way::Direct, &database))
        .await
        .expect("connects");
    let fails = "CREATE FUNCTION fails() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'cut' USING ERRCODE = '08P01'; END $$; \
         CREATE TRIGGER fails BEFORE INSERT ON events EXECUTE FUNCTION fails()";
    let ran = sqlx::raw_sql(fails).execute(&mut direct).await;
    ran.expect("the trigger is made");

    let pages = [page(0, 1)];
    let write = store.write(Write::append("same", main_stream("same", 1), 0, &pages));
    assert_eq!(code(write.await), "angzarr-store-postgres-unavailable");
}

/// The time as it passes.
struct Passes;

impl Time for Passes {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(after))
    }

    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// Fifteen components that start at once on `way`, again and again, each over at most
/// `size` connections, and each answers.
async fn starts_at_once(way: Way, size: u32) {
    let database = Database::new().await;
    for _ in 0..4 {
        let starts = (0..15).map(|_| {
            let pool = PgPoolOptions::new().max_connections(size);
            let pool = pool.connect_lazy_with(through(way, &database));
            tokio::spawn(async move {
                let connections = PostgresConnections::new(pool.clone(), Arc::new(Passes));
                let connections = connections.in_schema("public");
                let store = PostgresStore::open(connections, Settings::default()).await;
                let answer = store?.identity().await;
                pool.close().await;
                answer
            })
        });
        for start in starts.collect::<Vec<_>>() {
            let answer = start.await.expect("it ends");
            answer.expect("it starts, and answers");
        }
    }
}

/// Why: a component that is refused does not start, so neither Postgres itself nor a
/// pooler that lends by session may ever be taken for one that mixes up statements:
/// not where many start at once, and not with one connection each.
#[tokio::test(flavor = "multi_thread")]
async fn postgres_itself_refuses_no_start() {
    for size in [1, 2, 10] {
        starts_at_once(Way::Direct, size).await;
    }
}

/// The same by session, where the fifteen want thirty connections, and there are twenty:
/// a start that gets no second one does without.
#[tokio::test(flavor = "multi_thread")]
async fn a_pooler_that_lends_by_session_refuses_no_start() {
    for size in [1, 2] {
        starts_at_once(Way::Session, size).await;
    }
}

/// The same by transaction, where the names are kept apart.
#[tokio::test(flavor = "multi_thread")]
async fn a_pooler_that_keeps_statements_apart_refuses_no_start() {
    for size in [1, 2, 10] {
        starts_at_once(Way::Transaction, size).await;
    }
}

/// Why: a component with a table of its own, as the scheduler, is in the same database as
/// the others, and two of them would take each other's rows.
#[tokio::test]
async fn tables_of_two_components_own_keep_apart_on_one_connection() {
    let (database, ..) = two(Way::Single).await;
    let mut own = Vec::new();
    for schema in ["agg-order", "agg-cart"] {
        let tables = PostgresTables::on(component(Way::Single, &database, schema, 2));
        crate::tables::made(&tables).await.expect("made");
        own.push(tables);
    }
    for (number, tables) in (0..).zip(&mut own) {
        let put = crate::tables::put(tables, "one", number).await;
        assert_eq!(put, Ok(1), "the other's row is not here");
    }
    for (number, tables) in (0..).zip(&mut own) {
        assert_eq!(crate::tables::numbers(tables).await, [number]);
    }
    apart(&database, &["agg-order", "agg-cart"]).await;
}
