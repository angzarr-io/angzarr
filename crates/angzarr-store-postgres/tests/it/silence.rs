//! What a database whose machine is gone without a word costs: no wait for it ends by
//! itself, as everything sent has arrived and nothing more comes. The time a call
//! waits is the host's, here passed by hand ([`ByHand`]), and the silence is made: a
//! proxy before the server stops passing a connection's bytes ([`Proxy`]).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::contract::{append, main_stream, page};
use angzarr_ports::{
    CommitNotify, EventStore, ListStreams, ReadStore, StoreError, StreamRef, TimeLimit,
    Unavailability,
};
use angzarr_store_postgres::sqlx::postgres::{PgPool, PgPoolOptions};
use angzarr_store_postgres::sqlx::raw_sql;
use angzarr_store_postgres::{
    PostgresConnections, PostgresStore, PostgresTables, Settings, ANSWER_TIMEOUT,
};
use angzarr_store_sql::SqlRunner as _;
use sea_query::Query;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};

use crate::server::{options, ByHand, Database, HANGS};

/// Passes each connection's bytes to the server and back, until told otherwise.
#[derive(Clone)]
struct Proxy {
    /// The words at which a connection falls silent, once.
    ends_at: Arc<Mutex<Option<&'static str>>>,
    silent: watch::Sender<bool>,
    /// What the server may still say, one read of its bytes for each permit.
    says: Arc<Semaphore>,
}

impl Proxy {
    async fn serve(self, listener: TcpListener, server: u16) {
        loop {
            let (client, _) = listener.accept().await.expect("accepted");
            tokio::spawn(self.clone().pass(client, server));
        }
    }

    /// One connection's bytes. Silent, it is left open: the client hears of no end.
    async fn pass(self, client: TcpStream, server: u16) {
        let server = TcpStream::connect(("127.0.0.1", server)).await;
        let (mut from_client, mut to_client) = client.into_split();
        let (mut from_server, mut to_server) = server.expect("connects").into_split();
        let back = async {
            let mut bytes = vec![0; 1 << 16];
            while let Ok(read @ 1..) = from_server.read(&mut bytes).await {
                self.says.acquire().await.expect("never closed").forget();
                if to_client.write_all(&bytes[..read]).await.is_err() {
                    return;
                }
            }
        };
        let there = async {
            let mut bytes = vec![0; 1 << 16];
            while let Ok(read @ 1..) = from_client.read(&mut bytes).await {
                if self.ends(&bytes[..read]) {
                    return true;
                }
                to_server.write_all(&bytes[..read]).await.expect("sent");
            }
            false
        };
        let silent = tokio::select! {
            silent = there => silent,
            () = back => false,
        };
        if silent {
            // The machine's sessions are gone with it.
            drop((from_server, to_server));
            self.silent.send_replace(true);
            std::future::pending::<()>().await;
        }
    }

    fn ends(&self, bytes: &[u8]) -> bool {
        let mut at = self.ends_at.lock().unwrap();
        let said = |words: &str| {
            let words = words.as_bytes();
            bytes.windows(words.len()).any(|said| said == words)
        };
        at.take_if(|words| said(words)).is_some()
    }

    fn falls_silent_at(&self, words: &'static str) {
        *self.ends_at.lock().unwrap() = Some(words);
    }

    async fn is_silent(&self) {
        let mut silent = self.silent.subscribe();
        let silent = tokio::time::timeout(HANGS, silent.wait_for(|silent| *silent)).await;
        silent.expect("it comes to it").expect("held here");
    }
}

/// A store whose one connection goes through a proxy, on a time of the test's.
struct Far {
    database: Database,
    proxy: Proxy,
    time: ByHand,
    pool: PgPool,
    store: Arc<PostgresStore>,
}

impl Far {
    async fn new() -> Far {
        let database = Database::new().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bound");
        let port = listener.local_addr().expect("bound").port();
        let direct = options(&database.0);
        let proxy = Proxy {
            ends_at: Arc::default(),
            silent: watch::Sender::new(false),
            says: Arc::new(Semaphore::new(Semaphore::MAX_PERMITS)),
        };
        tokio::spawn(proxy.clone().serve(listener, direct.get_port()));
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .test_before_acquire(false)
            .connect_lazy_with(direct.port(port));
        let time = ByHand::default();
        let connections = PostgresConnections::new(pool.clone(), Arc::new(time.clone()));
        let store = PostgresStore::open(connections, Settings::default()).await;
        Far {
            database,
            proxy,
            time,
            pool,
            store: Arc::new(store.expect("opens")),
        }
    }

    /// The store serves on, over another connection, and its pool closes.
    async fn serves_on(&self, next: u64) {
        let pages = [page(next, 2)];
        let written = append(&*self.store, stream(1), next, &pages);
        let written = tokio::time::timeout(HANGS, written).await;
        assert_eq!(written.expect("no hang"), Ok(next + 1));
        let closed = tokio::time::timeout(HANGS, self.pool.close()).await;
        closed.expect("a stop ends");
    }
}

fn stream(n: u8) -> StreamRef<'static> {
    main_stream("task", n)
}

/// How long a store waits for an answer, as a host's timer has it.
fn limit() -> Duration {
    TimeLimit::from(ANSWER_TIMEOUT).into()
}

/// The machine is gone while a write waits for the answer to its `COMMIT`: the write
/// ends, as with a server that is away, and as it may have landed the followers are
/// told to read. The stream, the pool and a stop go on; else each stood still until
/// the program was killed, though the database was back.
#[tokio::test]
async fn a_database_silent_at_a_commit_ends_the_write() {
    let far = Far::new().await;
    let mut follower = far.store.follow();
    far.proxy.falls_silent_at("COMMIT\0");
    let store = Arc::clone(&far.store);
    let write = tokio::spawn(async move { append(&*store, stream(1), 0, &[page(0, 1)]).await });
    far.proxy.is_silent().await;
    far.time.pass(limit());
    let written = tokio::time::timeout(HANGS, write).await;
    let written = written.expect("the write ends").expect("no panic");
    let away = matches!(
        &written,
        Err(StoreError::Unavailable {
            class: Unavailability::Unwritable,
            cause,
        }) if cause.code == "angzarr-store-postgres-unanswered"
    );
    assert!(away, "{written:?}");
    let told = tokio::time::timeout(HANGS, follower.next()).await;
    let told = told.expect("told").pop().expect("of one stream");
    assert_eq!((told.stream, told.pages.len()), (stream(1).to_cover(), 0));
    // The server never had the `COMMIT`.
    far.serves_on(0).await;
}

/// The caller leaves a call whose server is silent: nobody waits for the answer, and
/// yet the connection must not stay lent for ever, or a pool runs dry of them.
#[tokio::test]
async fn a_call_left_during_a_silence_gives_its_connection_up() {
    let far = Far::new().await;
    far.proxy.falls_silent_at("REPEATABLE READ");
    let store = Arc::clone(&far.store);
    let read = tokio::spawn(async move { store.begin_read().await.map(drop) });
    far.proxy.is_silent().await;
    let slept = far.time.slept();
    read.abort();
    assert!(read.await.expect_err("it left").is_cancelled());
    far.time.sleeps_after(slept).await;
    far.time.pass(limit());
    far.serves_on(0).await;
}

/// A component's own table is asked for by something that has to go on, a clock for one:
/// how long a silent server holds it up is the host's to say.
#[tokio::test]
async fn a_table_of_a_components_own_waits_as_long_as_the_host_says() {
    let far = Far::new().await;
    let settings = Settings {
        answer_timeout: angzarr_ports::SignedDuration::from_secs(5),
        ..Settings::default()
    };
    let connections = PostgresConnections::new(far.pool.clone(), Arc::new(far.time.clone()));
    let mut tables = PostgresTables::on(connections).with_settings(settings);
    far.proxy.falls_silent_at("nobody_has_this");
    let asked = Query::select()
        .column("nobody_has_this")
        .from("events")
        .take();
    let asked = tokio::spawn(async move { tables.rows(asked).await.map(drop) });
    far.proxy.is_silent().await;
    far.time.pass(Duration::from_secs(5));
    let given_up = tokio::time::timeout(HANGS, asked).await;
    let given_up = given_up.expect("it ends").expect("no panic");
    let given_up = given_up.expect_err("no answer").to_string();
    assert!(given_up.contains("unanswered"), "{given_up}");
}

/// A long answer is no silence: its rows go on coming, here for many times what the
/// store waits for one, and an export of a big store must come to its end.
#[tokio::test]
async fn an_answer_that_goes_on_coming_is_not_cut_off() {
    let far = Far::new().await;
    let pages: Vec<_> = (0..5_000).map(|sequence| page(sequence, 1)).collect();
    let filled = append(&far.database.open().await, stream(1), 0, &pages).await;
    assert_eq!(filled, Ok(5_000));
    // Its statement is prepared and its connection given back, so what comes next is
    // rows alone.
    far.store.read(stream(1), 0, None).await.expect("reads");
    while far.pool.num_idle() == 0 {
        tokio::task::yield_now().await;
    }
    far.proxy.says.forget_permits(Semaphore::MAX_PERMITS);
    let store = Arc::clone(&far.store);
    let slept = far.time.slept();
    let read = tokio::spawn(async move { store.read(stream(1), 0, None).await });
    far.time.sleeps_after(slept).await;
    let mut waits = 0;
    while !read.is_finished() {
        waits += 1;
        let slept = far.time.slept();
        far.time.pass(limit() * 2 / 3);
        far.proxy.says.add_permits(1);
        while !read.is_finished() && far.time.slept() == slept {
            tokio::task::yield_now().await;
        }
    }
    let read = read.await.expect("no panic").expect("reads");
    assert_eq!(read.pages.len(), 5_000);
    assert!(waits > 3, "past the limit in all: {waits}");
}

/// A listing says each stream as it comes to it. Sorted at its end it would be silent
/// for as long as it takes, and one of some millions be cut off at every try. Seen from
/// one that comes to a stream it cannot pass: the streams before it have come by then.
#[tokio::test]
async fn a_listing_says_each_stream_as_it_comes_to_it() {
    let far = Far::new().await;
    append(&*far.store, stream(1), 0, &[page(0, 1)])
        .await
        .expect("lands");
    far.database
        .run(
            "INSERT INTO events (domain, edition, root, sequence, page, wire, payload_format) \
             SELECT domain, edition, decode(lpad(to_hex(n), 32, 'f'), 'hex'), 0, page, wire, \
             payload_format FROM events, generate_series(1048576, 1050575) AS n; \
             ALTER TABLE events RENAME TO held; \
             CREATE FUNCTION passes() RETURNS bool LANGUAGE plpgsql AS $$ \
             BEGIN PERFORM pg_advisory_xact_lock_shared(1); RETURN true; END $$; \
             CREATE VIEW events AS SELECT * FROM held WHERE CASE \
             WHEN root = decode(lpad(to_hex(1050575), 32, 'f'), 'hex') THEN passes() \
             ELSE true END",
        )
        .await;
    let mut holder = far.database.connect().await;
    let hold = "SELECT pg_advisory_lock(1)";
    raw_sql(hold).execute(&mut holder).await.expect("held");
    let store = Arc::clone(&far.store);
    let slept = far.time.slept();
    let listed = tokio::spawn(async move { store.list_streams(None).await });
    // One wait for the first of its answer, and another for what follows.
    far.time.sleeps_after(slept + 1).await;
    assert!(!listed.is_finished(), "the last stream is not passed");
    let let_go = "SELECT pg_advisory_unlock(1)";
    raw_sql(let_go).execute(&mut holder).await.expect("let go");
    let listed = listed.await.expect("no panic").expect("lists");
    assert_eq!(listed.len(), 2_001);
    assert!(listed.is_sorted_by_key(|(cover, _)| cover.root.clone().map(|root| root.value)));
}
