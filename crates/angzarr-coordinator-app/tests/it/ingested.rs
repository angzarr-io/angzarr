//! An ingester over a Postgres database of its own, and the aggregate that its facts are
//! for, in one application: what a crash leaves, what a copy leaves that is gone for good,
//! two copies at one moment, and that nothing of a fact stays (angzarr-project's
//! `ingester_delivery.feature`). angzarr-embedded has the rest of it, over a store in
//! memory, and its conformance over SQLite.

use std::sync::{Arc, Barrier};
use std::time::Duration;

use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    FeedCursor, IngestRequest, IngestService as _, PositionRequest,
};
use angzarr_embedded::angzarr_router::cpb::{self, CommandHandlerService};
use angzarr_embedded::v1::{
    AggregateDescriptor, ComponentDescriptor, Cover, DeliveryOutcome, FactDescriptor, FactOrigin,
    FactPage, IngesterDescriptor, ReferenceBook, StateDescriptor, Uuid, component_descriptor::Kind,
    fact_page,
};
use angzarr_embedded::{Any, BoxFuture, CodedError, Deadline, Registry, Time, Timestamp};
use angzarr_embedded_host::{App, TokioSpawn, TokioTime};
use angzarr_ports::faulty::{At, Fault, FaultyStore};
use angzarr_ports::migrate::Migrations as _;
use angzarr_store_postgres::sqlx::postgres::{PgPool, PgPoolOptions};
use angzarr_store_postgres::sqlx::{self, AssertSqlSafe, Row as _};
use angzarr_store_postgres::{PostgresConnections, PostgresSchema, PostgresStore, Settings};
use tokio::runtime::Runtime;

use crate::world::database;

const INGESTER: &str = "ingester-payments";
const FEED: &str = "payments-0";
const SETTLED: &str = "test.payment.v1.PaymentSettled";
const RECORDED: &str = "test.payment.v1.PaymentRecorded";
const PAYEE: &str = "Ada Lovelace";
/// How long a test waits for what is certain: only a hang reaches it.
const HANGS: Duration = Duration::from_secs(30);

type Store = FaultyStore<PostgresStore>;

/// A time of which a hundred seconds pass in one of the clock's: what is looked for every
/// ten seconds is looked for soon.
struct Hurried(TokioTime);

const HURRY: u32 = 100;

impl Time for Hurried {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        self.0.sleep(after / HURRY)
    }

    fn now(&self) -> Timestamp {
        self.0.now()
    }

    fn steady(&self) -> Duration {
        self.0.steady() * HURRY
    }

    fn draw(&self) -> f64 {
        self.0.draw()
    }
}

/// Records each payment, and nothing of who paid.
struct Payments;

impl CommandHandlerService for Payments {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        unreachable!("it is sent facts alone")
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::RecordResponse {
            accepted: Some(cpb::Accepted {
                events: vec![any(RECORDED, "")],
                state: None,
            }),
            program_version: "1".to_string(),
            ..Default::default()
        })))
    }
}

fn any(type_name: &str, text: &str) -> Any {
    let value = match text {
        "" => Vec::new(),
        // Field 1, a text.
        text => [&[0x0a, text.len() as u8], text.as_bytes()].concat(),
    };
    Any {
        type_url: format!("/{type_name}"),
        value: value.into(),
    }
}

fn described(name: &str, kind: Kind) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        program_version: "1".to_string(),
        kind: Some(kind),
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    let payment = AggregateDescriptor {
        aggregate: "payment".to_string(),
        state: Some(StateDescriptor {
            type_name: "test.payment.v1.State".to_string(),
        }),
        facts: vec![FactDescriptor {
            type_name: SETTLED.to_string(),
            emits: vec![RECORDED.to_string()],
        }],
        ..Default::default()
    };
    let payment = described("payment", Kind::Aggregate(payment));
    let added = registry.command_handler("payment", Payments, payment);
    added.expect("registered");
    let ingester = IngesterDescriptor {
        sends: vec![SETTLED.to_string()],
    };
    let added = registry.described_ingester(described(INGESTER, Kind::Ingester(ingester)));
    added.expect("registered");
    registry
}

fn account(n: u8) -> Cover {
    Cover {
        aggregate: "payment".to_string(),
        root: Some(Uuid::from_bytes([n; 16])),
        edition: None,
    }
}

/// The payment `n`, of the account `n`, by [`PAYEE`].
fn payment(n: u8) -> ReferenceBook {
    let origin = FactOrigin {
        external_id: format!("pi_{n}"),
        ..Default::default()
    };
    ReferenceBook {
        cover: Some(account(n)),
        page: Some(FactPage {
            payload: Some(any(SETTLED, PAYEE)),
            provenance: Some(fact_page::Provenance::External(origin)),
            ..Default::default()
        }),
    }
}

fn place(at: &str) -> FeedCursor {
    FeedCursor {
        cursor: at.as_bytes().to_vec().into(),
    }
}

/// The payment `n`, of the feed, which stood at its beginning; or of none.
fn request(n: u8, feed: &str) -> IngestRequest {
    IngestRequest {
        feed: feed.to_string(),
        facts: vec![payment(n)],
        held: None,
        through: (!feed.is_empty()).then(|| place(&format!("p{n}"))),
    }
}

/// A database that a test has for itself.
struct Database {
    at: String,
    runtime: Runtime,
}

impl Database {
    fn new(name: &str) -> Database {
        let runtime = Runtime::new().expect("a runtime");
        let at = runtime.block_on(async {
            // One server is for the tests of both builds.
            let at = database(&format!("{name}_{}", std::process::id())).await;
            let schema = PostgresSchema::new(connections(pool(&at)));
            schema.run().await.expect("migrated");
            at
        });
        Database { at, runtime }
    }

    /// `sql` run, by another than any copy.
    fn run(&self, sql: &'static str) {
        self.runtime.block_on(async {
            let ran = sqlx::raw_sql(sql).execute(&pool(&self.at)).await;
            ran.expect("it runs");
        });
    }

    /// How many rows of `table` there are.
    fn rows(&self, table: &str) -> i64 {
        self.number(format!("SELECT count(*) FROM {table}"))
    }

    fn number(&self, sql: String) -> i64 {
        self.runtime.block_on(async {
            let pool = pool(&self.at);
            let row = sqlx::query(AssertSqlSafe(sql)).fetch_one(&pool).await;
            row.expect("it is read").get(0)
        })
    }

    /// The names of its tables.
    fn tables(&self) -> Vec<String> {
        self.runtime.block_on(async {
            let sql = "SELECT table_name::text FROM information_schema.tables \
                       WHERE table_schema = 'public'";
            let rows = sqlx::query(sql).fetch_all(&pool(&self.at)).await;
            let rows = rows.expect("it is read");
            rows.iter().map(|row| row.get(0)).collect()
        })
    }
}

fn pool(at: &str) -> PgPool {
    let pool = PgPoolOptions::new().max_connections(8);
    pool.connect_lazy(at).expect("an address")
}

fn connections(pool: PgPool) -> PostgresConnections {
    PostgresConnections::new(pool, Arc::new(TokioTime::new()))
}

/// One copy of the application, in a process of its own as far as anybody can tell: all
/// that it runs is on its own runtime, and ends with it.
struct Process {
    runtime: Runtime,
    store: Arc<Store>,
    app: Arc<App<Arc<Store>>>,
}

impl Process {
    fn on(database: &Database) -> Process {
        let runtime = Runtime::new().expect("a runtime");
        let (store, app) = runtime.block_on(async {
            let open = PostgresStore::open(connections(pool(&database.at)), Settings::default());
            let store = Arc::new(FaultyStore::new(open.await.expect("opens")));
            let time = Hurried(TokioTime::new());
            let app = App::builder(Arc::clone(&store), registry(), time);
            let spawn = TokioSpawn::new(tokio::runtime::Handle::current());
            let app = app.spawn_on(Arc::new(spawn)).start().await;
            (store, Arc::new(app.expect("the app starts")))
        });
        Process {
            runtime,
            store,
            app,
        }
    }

    /// `request` handed in.
    fn hands_in(&self, request: IngestRequest) -> Result<Vec<DeliveryOutcome>, CodedError> {
        self.runtime.block_on(handed_in(&self.app, request))
    }

    /// Where the feed stands.
    fn stands(&self) -> Option<FeedCursor> {
        let calls = self.app.ingester(INGESTER).expect("an ingester");
        let asked = PositionRequest {
            feed: FEED.to_string(),
        };
        let told = calls.position(&asked, Deadline::NONE);
        self.runtime.block_on(told).expect("told").position
    }

    /// Everything that it took in is sent.
    fn quiet(&self) {
        let quiet = async { tokio::time::timeout(HANGS, self.app.quiet()).await };
        let quiet = self.runtime.block_on(quiet);
        quiet.expect("everything is sent");
    }

    /// How many events the account `n` holds.
    fn recorded(&self, n: u8) -> usize {
        let events = self.runtime.block_on(self.app.events(&account(n)));
        events.expect("read").len()
    }

    /// It ends where it stands: nothing it was doing goes on.
    fn crash(self) {
        self.runtime.shutdown_timeout(HANGS);
    }
}

async fn handed_in(
    app: &Arc<App<Arc<Store>>>,
    request: IngestRequest,
) -> Result<Vec<DeliveryOutcome>, CodedError> {
    let calls = app.ingester(INGESTER).expect("an ingester");
    let answer = calls.ingest(&request, Deadline::NONE).await?;
    Ok(answer.outcomes().collect())
}

/// Wait until `holds`, or fail.
fn until(what: &str, holds: impl Fn() -> bool) {
    let begun = std::time::Instant::now();
    while !holds() {
        assert!(begun.elapsed() < HANGS, "never happened: {what}");
        std::thread::yield_now();
    }
}

/// How the three writes of a fact go, the last that this process makes among them: the one
/// that takes it in, its aggregate's, and the one that removes it.
const ENDS: [&[Fault]; 6] = [
    &[Fault::Unavailable],
    &[Fault::LandsThenFails],
    &[Fault::Sound, Fault::Unavailable],
    &[Fault::Sound, Fault::LandsThenFails],
    &[Fault::Sound, Fault::Sound, Fault::Unavailable],
    &[Fault::Sound, Fault::Sound, Fault::LandsThenFails],
];

/// Why (C-1298, 744): the buffer and the place are one write of the database, the event is
/// another, and the removal a third; whichever of them a crash is before or after, the fact
/// is recorded once and nothing of it stays.
#[test]
fn a_crash_between_any_two_steps_leaves_the_fact_to_be_recorded_once() {
    for feed in [FEED, ""] {
        for (nth, ends) in ENDS.iter().enumerate() {
            let from = if feed.is_empty() { "no_feed" } else { "feed" };
            crashes(
                feed,
                &Database::new(&format!("ingest_crash_{from}_{nth}")),
                ends,
            );
        }
    }
}

fn crashes(feed: &str, database: &Database, ends: &[Fault]) {
    let first = Process::on(database);
    // After its last write it makes none.
    let after = std::iter::repeat_n(Fault::Unavailable, 10_000);
    first.store.fail(ends.iter().cloned().chain(after));
    let confirmed = first.hands_in(request(4, feed)).is_ok();
    assert_eq!(confirmed, ends.len() > 1, "{ends:?}");
    let writes = u32::try_from(ends.len()).expect("few");
    until("its last write", || first.store.attempts() >= writes);
    first.crash();

    let second = Process::on(database);
    let has_it = !feed.is_empty() && second.stands().is_some();
    if !confirmed && !has_it {
        // Its source has it still.
        let again = second.hands_in(request(4, feed)).expect("confirmed");
        assert_eq!(again.len(), 1);
    }
    second.quiet();
    assert_eq!(second.recorded(4), 1, "{feed} {ends:?}");
    assert_eq!(database.rows("buffered_facts"), 0, "{feed} {ends:?}");
    assert_eq!(database.rows("dead_letters"), 0, "{feed} {ends:?}");
    second.crash();
}

/// Why (C-2511): a disk that is full takes no fact, and one that is confirmed all the same
/// is lost, for its source forgets it. Postgres says so itself, on the table that a feed's
/// place is in.
#[test]
fn what_a_full_database_does_not_take_is_not_confirmed_and_is_recorded_once_it_does() {
    let database = Database::new("ingest_full");
    let copy = Process::on(&database);
    copy.hands_in(request(1, FEED)).expect("confirmed");
    copy.quiet();
    database.run(
        "CREATE FUNCTION full_disk() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION USING ERRCODE = 'disk_full'; END $$; \
         CREATE TRIGGER full_disk BEFORE INSERT OR UPDATE ON feeds \
         FOR EACH ROW EXECUTE FUNCTION full_disk()",
    );
    let second = IngestRequest {
        held: Some(place("p1")),
        ..request(2, FEED)
    };
    let refused = copy.hands_in(second.clone()).expect_err("it is full");
    assert_eq!(refused.key, "ANGZARR_REASON_STORE_UNAVAILABLE");
    assert_eq!(copy.stands(), Some(place("p1")));

    database.run("DROP TRIGGER full_disk ON feeds");
    let taken = copy.hands_in(second).expect("confirmed");
    assert_eq!(taken, [DeliveryOutcome::Applied]);
    copy.quiet();
    assert_eq!([copy.recorded(1), copy.recorded(2)], [1, 1]);
    copy.crash();
}

/// Why (C-2514): what one copy confirmed and never sent, no source has any more. The other
/// copy hears nothing of it, but looks.
#[test]
fn what_a_copy_that_is_gone_had_taken_in_is_sent_by_another() {
    for (feed, name) in [(FEED, "ingest_gone_feed"), ("", "ingest_gone_no_feed")] {
        let database = Database::new(name);
        let stays = Process::on(&database);
        stays.quiet();
        let gone = Process::on(&database);
        // It takes in, and nothing that it sends is recorded.
        let after = std::iter::repeat_n(Fault::Unavailable, 10_000);
        gone.store.fail([Fault::Sound].into_iter().chain(after));
        let taken = gone.hands_in(request(4, feed));
        assert_eq!(taken.expect("confirmed"), [DeliveryOutcome::Applied]);
        gone.crash();
        until("the other sends it", || stays.recorded(4) == 1);
        stays.quiet();
        assert_eq!(database.rows("buffered_facts"), 0);
        stays.crash();
    }
}

/// Why (C-2591, C-2513): two copies are both handed a record, during a release or by a
/// sender that was not answered in time. The database alone can say which was first.
#[test]
fn of_two_copies_at_one_moment_one_takes_the_record_in() {
    for (feed, name) in [(FEED, "ingest_twice_feed"), ("", "ingest_twice_no_feed")] {
        let database = Database::new(name);
        let copies = [Process::on(&database), Process::on(&database)];
        let both = Arc::new(Barrier::new(2));
        let calls = copies.each_ref().map(|copy| {
            let both = Arc::clone(&both);
            copy.store.before(At::TakeIn, move |_| {
                both.wait();
            });
            let app = Arc::clone(&copy.app);
            let call = async move { handed_in(&app, request(5, feed)).await };
            copy.runtime.spawn(call)
        });
        let told = calls.map(|call| copies[0].runtime.block_on(call).expect("answered"));
        let applied = |one: &&Result<Vec<_>, _>| one.as_deref() == Ok(&[DeliveryOutcome::Applied]);
        assert_eq!(told.iter().filter(applied).count(), 1, "{told:?}");
        let other = told.iter().find(|one| !applied(one)).expect("the other");
        match (feed, other) {
            ("", Ok(told)) => assert_eq!(told[..], [DeliveryOutcome::Duplicate]),
            (FEED, Err(late)) => assert_eq!(late.key, "ANGZARR_REASON_POSITION_MOVED"),
            other => panic!("{other:?}"),
        }
        copies.iter().for_each(Process::quiet);
        assert_eq!(copies[0].recorded(5), 1);
        copies.into_iter().for_each(Process::crash);
    }
}

/// Why (C-2516, 747): a lasting record of what came in is what the owner will not have. A
/// table that nobody thought of would be one.
#[test]
fn nothing_of_a_recorded_fact_is_in_any_table() {
    let database = Database::new("ingest_nothing_left");
    let name = |text: &str| {
        let hex: String = text.bytes().map(|byte| format!("{byte:02x}")).collect();
        let named = format!("one::text LIKE '%{text}%' OR one::text LIKE '%{hex}%'");
        let tables = database.tables().into_iter();
        let mut found: Vec<String> = tables
            .filter(|table| {
                let sql = format!("SELECT count(*) FROM {table} one WHERE {named}");
                database.number(sql) > 0
            })
            .collect();
        found.sort();
        found
    };
    let copy = Process::on(&database);
    // Taken in, and not sent: the search finds it there, or it would find it nowhere.
    let after = std::iter::repeat_n(Fault::Unavailable, 10_000);
    copy.store.fail([Fault::Sound].into_iter().chain(after));
    copy.hands_in(request(4, FEED)).expect("confirmed");
    assert_eq!(name(PAYEE), ["buffered_facts"]);
    copy.store.fail([]);
    copy.quiet();
    assert_eq!(copy.recorded(4), 1);
    assert_eq!(name(PAYEE), Vec::<String>::new());
    assert_eq!(copy.stands(), Some(place("p4")));
    copy.crash();
}
