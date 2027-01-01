//! The second way a scenario's world stands up its application: an
//! [`App`], built as a host builds one, over a SQLite file, every part passed
//! in. The scenarios of [`HOSTED`] run on it; every other one runs on the
//! kernel over the in-memory store ([`crate::tests::world`]). A step is the
//! same on either: the world's calls and reads go to whichever is there.
//!
//! - The file outlives the App: [`Hosted::stopping`] ends it in order,
//!   [`Hosted::crash`] without a word, and the next call starts another on the
//!   same file, from the same definitions, as a restarted process does.
//! - The App's registry is made at its start, by the world's first call: a
//!   step makes every message it sends before it sends the first.
//! - The time is the scenario's ([`ManualClock`]): nothing passes but what a
//!   step makes pass. A retry waits no time, so tries are counted, not timed,
//!   but where a test is of those waits ([`Hosted::waits_between_tries`]).
//! - What the App stores, a scenario reads, and what a Given holds, it writes,
//!   over connections of its own, as another process does: the App hears
//!   nothing of such a write.
//! - A wait here is for something to happen, never for time to pass, and
//!   fails the scenario after [`SAFETY_NET`].

use angzarr_embedded::SignedDuration;
use std::future::Future;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use angzarr_coordinator::{Exposure, Reach};
use angzarr_embedded::angzarr_ports::faulty::{At, INJECTED};
use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::angzarr_ports::trace::OpenTelemetry;
use angzarr_embedded::angzarr_ports::Cause;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::testing::FaultyStore;
use angzarr_embedded::v1::{CommandBook, Cover, Sequence};
use angzarr_embedded::Backoff;
use angzarr_embedded::{
    Answer, Failure, HandledSync, Input, Registry, Spawn, StoreError, Time, Timestamp,
};
use angzarr_embedded_host::report::Report;
use angzarr_embedded_host::{App, AppBuilder, HostError};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::{CatchUpBehind, StreamCatchUp};
use angzarr_scheduler::Alarms;
use angzarr_store_sqlite::{connect, SqliteStore, SqliteTables};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{ConnectOptions as _, Connection as _};
use test_dir::TestDir;
use tokio::runtime::{Handle, Runtime};
use tokio::task::JoinHandle;
use tracing::instrument::WithSubscriber as _;
use tracing::Dispatch;

use crate::tests::apart::Events;
use crate::tests::clock::ManualClock;
use crate::tests::hold::Hold;
use crate::tests::policy::locked;
use crate::tests::processed::Midway;
use crate::tests::ticking::{Runs, Ticking};
use crate::tests::world::{sref, Coordinator};

/// The scenarios that run on an App, by ID or outline row.
const HOSTED: &[&str] = &[
    "C-0204", "C-0569", "C-0786#2", "C-0786#3", "C-0786#4", "C-0786#5", "C-0786#6", "C-0786#7",
    "C-0677", "C-0808", "C-0838", "C-0880", "C-0883", "C-0884", "C-0886", "C-0887", "C-0965",
    "C-1069#5", "C-1120", "C-1124", "C-1125", "C-1138", "C-1185", "C-1188", "C-1189", "C-1190",
    "C-1191", "C-1192", "C-1193", "C-1199", "C-1210", "C-1276", "C-1435", "C-1449", "C-1450",
    "C-1265", "C-1266", "C-1452", "C-1475", "C-1474#2", "C-1485", "C-1494#2", "C-1503", "C-1504",
    "C-1506", "C-1518", "C-1519", "C-1520", "C-1532", "C-1530", "C-1531", "C-1535", "C-1536",
    "C-1538", "C-1541#1", "C-1727", "C-1800#1", "C-1801", "C-1802", "C-1803", "C-1804", "C-1805",
    "C-1806", "C-1807", "C-1810", "C-1811", "C-1812", "C-1816", "C-1920", "C-1921", "C-1922",
    "C-1923", "C-1924", "C-1925", "C-1926", "C-1927", "C-1928", "C-1929", "C-1930", "C-1931",
    "C-1932", "C-1933", "C-1934", "C-2101", "C-2102", "C-2103#1", "C-2104", "C-2105", "C-2106",
    "C-2109", "C-2110", "C-2111", "C-2112", "C-2113", "C-2120", "C-2123", "C-2251", "C-2264",
    "C-2265", "C-2266", "C-2268", "C-2269", "C-2272", "C-2294", "C-2300", "C-2401", "C-2405",
    "C-2301", "C-2303", "C-2306", "C-2307", "C-2308", "C-2309", "C-2311", "C-2426", "C-2314",
    "C-2459", "C-1541#2", "C-1541#3", "C-1541#4", "C-1541#5", "C-2466", "C-2467", "C-2474",
    "C-2479#1", "C-2479#2", "C-2493#1", "C-2438", "C-2494#1", "C-2494#2", "C-2494#3", "C-2495#1",
    "C-2495#2", "C-2375#1", "C-2375#2", "C-2509", "C-2510", "C-2511#1", "C-2511#3", "C-2512",
    "C-1297", "C-1298", "C-2590", "C-2591", "C-2594#1", "C-2594#2", "C-2595", "C-2592", "C-1299",
    "C-2513", "C-2514", "C-2515", "C-2516#1", "C-1300", "C-2517", "C-2520", "C-2599", "C-2593",
    "C-2518", "C-2604", "C-2605", "C-2610", "C-2611", "C-2612", "C-2635", "C-2256", "C-2616",
    "C-2613", "C-2634", "C-2618", "C-2614", "C-2615",
];

/// How long a wait lasts before it fails the scenario: for an application
/// that never does what it is waited for, never the way a scenario passes.
pub(crate) const SAFETY_NET: Duration = Duration::from_secs(20);

/// The name of the comparison that a write hangs at.
const HANGS: &str = "hangs";

/// What the clock reads as a scenario begins, since the epoch.
const NOW: Duration = Duration::from_secs(1_700_000_000);

/// How long a platform waits for a stop.
pub(crate) const TEN_SECONDS: Duration = Duration::from_secs(10);

/// The App's store: the file's, failing what a step says.
pub(crate) type Store = FaultyStore<SqliteStore>;

/// The application of a scenario, on its file.
pub(crate) struct Hosted {
    running: Option<Running>,
    /// The scenario's own connections to the file, and what they run on.
    seen: SqliteStore,
    outside: Runtime,
    /// Another writer's connection, its write begun and not ended.
    busy: Option<SqliteConnection>,
    /// Another reader's connection, its read begun and not ended.
    reader: Option<SqliteConnection>,
    pub(crate) clock: Arc<ManualClock>,
    /// Every wait that the App asks of it.
    pub(crate) slept: Arc<Mutex<Vec<Duration>>>,
    /// Whether a call is followed by a wait until the handlers have done all
    /// that it led to: not where a Given has one hang or a store refuse.
    pub(crate) settles: bool,
    /// Whether the App's store refuses a write at once while another writer
    /// has the file, in place of waiting for its turn.
    pub(crate) refuses_busy: bool,
    /// Where a write of the App's hangs with the store in its hands, if a Given
    /// has it do so ([`Hosted::hangs_midway`]).
    pub(crate) write_hangs: Option<Arc<Hold>>,
    /// Whether a step has the App's store refuse every write.
    pub(crate) refuses_writes: bool,
    /// How many calls the App lets into an aggregate at once, if a Given says.
    pub(crate) room: Option<NonZeroUsize>,
    /// How long business logic may take, if a Given says, and one component by
    /// its name.
    pub(crate) logic_within: Option<Duration>,
    pub(crate) component_within: Option<(String, Option<Duration>)>,
    /// The start time that the platform gives a handler, by its name.
    pub(crate) start_time: Option<(String, Timestamp)>,
    /// How many streams at once the platform sets for a component, by its name.
    pub(crate) streams_at_once: Option<(String, u16)>,
    /// Whether a step that is tried again waits first, as its platform says, in
    /// place of being tried at once.
    pub(crate) waits_between_tries: bool,
    /// How long the platform waits for a coordinator elsewhere, if it says.
    pub(crate) elsewhere_within: Option<Duration>,
    /// The event bus that it publishes to, if a Given says.
    pub(crate) publishes_to: Option<Events>,
    /// The projector that is held in the middle of an event, if a Given says
    /// ([`Hosted::overtaken`]).
    pub(crate) overtakes: Option<(String, Arc<Midway>)>,
    /// The handler that is still at work, or never done, when the time of a call
    /// that names it has passed, if a Given says ([`Coordinator::outlasted`]).
    pub(crate) outlasts: Option<String>,
    /// Where business logic hangs on the next message ([`Coordinator::hung`]).
    pub(crate) next_hangs: Option<Arc<Hold>>,
    /// The delays between the tries of what waits for the store, if a Given
    /// says.
    pub(crate) retry_on: Option<Backoff>,
    /// Whether the App contains the scheduler (angzarr-scheduler), its list in
    /// the file, and how its clock is run, while the App runs.
    pub(crate) scheduled: bool,
    pub(crate) runs: Runs,
    /// What another writer does to the file at the App's next start, its store
    /// open and nothing else of it made.
    pub(crate) once_opened: Option<&'static str>,
    /// What its platform says of updates to the store's file.
    pub(crate) updates: connect::Migrate,
    file: PathBuf,
    dir: TestDir,
}

/// One run of it, from a start to its stop or crash.
pub(crate) struct Running {
    runtime: Runtime,
    pub(crate) app: Arc<App<Arc<Store>>>,
    pub(crate) store: Arc<Store>,
    /// The scheduler's clock, where the App contains it.
    pub(crate) ticking: Option<Ticking>,
    halted: Arc<AtomicBool>,
    /// The App's tasks that have not ended, and how many those were that run for
    /// as long as it does.
    living: Arc<AtomicUsize>,
    lasting: usize,
}

/// The scenario's spawner, handed to the App: its tasks run on the run's
/// runtime, what they log is the scenario's, and once the process is halted
/// none goes on.
struct Tasks {
    runtime: Handle,
    logged: Dispatch,
    halted: Arc<AtomicBool>,
    living: Arc<AtomicUsize>,
    /// How many of them a thread is at, this moment.
    at_work: Arc<AtomicUsize>,
}

/// The scenario's time, handed to the App, and what it is asked to wait.
struct Slept {
    clock: Arc<ManualClock>,
    asked: Arc<Mutex<Vec<Duration>>>,
}

impl Time for Slept {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        locked(&self.asked).push(after);
        Time::sleep(&*self.clock, after)
    }

    fn now(&self) -> Timestamp {
        Time::now(&*self.clock)
    }

    fn steady(&self) -> Duration {
        Time::steady(&*self.clock)
    }

    fn draw(&self) -> f64 {
        Time::draw(&*self.clock)
    }
}

/// A task that has not ended.
struct Living(Arc<AtomicUsize>);

impl Drop for Living {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Spawn for Tasks {
    fn spawn(&self, mut task: BoxFuture<'static, ()>) {
        let halted = Arc::clone(&self.halted);
        let logged = self.logged.clone();
        let running = std::future::poll_fn(move |cx| match halted.load(Ordering::SeqCst) {
            true => Poll::Pending,
            false => task.as_mut().poll(cx),
        });
        self.living.fetch_add(1, Ordering::SeqCst);
        let living = Living(Arc::clone(&self.living));
        let mut whole = Box::pin(async move {
            // Dropped after the task, and what that held.
            let _living = living;
            running.with_subscriber(logged).await;
        });
        let at_work = Arc::clone(&self.at_work);
        drop(self.runtime.spawn(std::future::poll_fn(move |cx| {
            at_work.fetch_add(1, Ordering::SeqCst);
            let polled = whole.as_mut().poll(cx);
            at_work.fetch_sub(1, Ordering::SeqCst);
            polled
        })));
    }
}

/// The App as its host builds it, not yet started, its store, and what the
/// scheduler's clock is made from, if it contains the scheduler.
struct Built {
    builder: AppBuilder<Arc<Store>>,
    store: Arc<Store>,
    alarms: Option<Alarms>,
}

/// The stack of each of a runtime's threads: 1 MiB, half of what tokio gives a worker,
/// and all that Windows gives a main thread.
///
/// Why: a handler's command goes from the handler through the kernel to the store in one
/// poll, and a program built without optimisation keeps on the stack each step's future that
/// is not made on the heap. An application under development meets that before any other,
/// with its own logic and store on the same stack. The deepest step of these scenarios uses
/// about three quarters of this, which leaves a step room to grow a little; one that has the
/// futures of those under it on the stack again overflows it every time, and not on some
/// interleaving only.
const STACK: usize = 1024 * 1024;

/// A runtime of `workers` threads, whose every task logs to `logged`, if it is
/// said: what serves a connection starts tasks of its own.
pub(crate) fn runtime(workers: usize, logged: Option<&Dispatch>) -> Runtime {
    let dispatch = logged.cloned();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .thread_stack_size(STACK)
        .on_thread_start(move || {
            // For as long as the thread lives.
            std::mem::forget(dispatch.as_ref().map(tracing::dispatcher::set_default));
        })
        .enable_all()
        .build()
        .expect("a runtime")
}

/// The scheduler added to `registry`, its list in `file`, over connections of its
/// own.
async fn schedule(registry: &mut Registry, file: &std::path::Path) -> Alarms {
    let options = SqliteConnectOptions::new().filename(file);
    let pool = sqlx::SqlitePool::connect_with(options).await;
    let tables = SqliteTables::on(pool.expect("the file opens"));
    let added = angzarr_scheduler::register(registry, tables).await;
    added.expect("the scheduler is added")
}

/// The store on `file`, over connections of its own. If it `refuses_busy`, its
/// connections say so to SQLite alone: `Settings::busy_timeout` is also how long
/// an open and a call wait for a connection, which has nothing to do with
/// another writer. A comparison that a write makes by [`HANGS`] is where it
/// `hangs`.
async fn store_on(
    file: &std::path::Path,
    refuses_busy: bool,
    hangs: Option<Arc<Hold>>,
    migrate: connect::Migrate,
) -> Result<SqliteStore, StoreError> {
    let mut settings = connect::Settings {
        connections: 2,
        readers: 1,
        migrate,
        ..connect::Settings::default()
    };
    if refuses_busy {
        settings.options = settings.options.pragma("busy_timeout", "0");
    }
    if let Some(hold) = hangs {
        let compared = move |_: &str, _: &str| {
            hold.block();
            std::cmp::Ordering::Equal
        };
        settings.options = settings.options.collation(HANGS, compared);
    }
    let connections = connect::to_write(file, &settings).await?;
    Ok(SqliteStore::over(connections))
}

/// The scenario's own connections to `file`, or another process's.
pub(crate) async fn outside_on(file: &Path) -> SqliteStore {
    let opened = store_on(file, false, None, connect::Migrate::Apply).await;
    opened.expect("the store's file opens")
}

/// Waits until `holds`, or fails the scenario naming `what`.
pub(crate) fn until(what: &str, holds: impl FnMut() -> bool) {
    assert!(comes_within(SAFETY_NET, holds), "never happened: {what}");
}

/// Waits until `holds`, `net` at most: whether it does.
pub(crate) fn comes_within(net: Duration, mut holds: impl FnMut() -> bool) -> bool {
    for _ in 0..net.as_millis() {
        if holds() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    false
}

/// [`until`], a second passing on `clock` between two looks.
pub(crate) fn until_passing(clock: &ManualClock, what: &str, mut holds: impl FnMut() -> bool) {
    until(what, || {
        clock.advance(Duration::from_secs(1));
        holds()
    });
}

/// A second process that shares the store of the first: connections of its own
/// to the file, of which the first hears nothing.
pub(crate) struct Beside {
    pub(crate) store: SqliteStore,
    runtime: Runtime,
}

impl Beside {
    /// One on `file`.
    pub(crate) fn on(file: &Path) -> Beside {
        let runtime = runtime(1, None);
        let store = runtime.block_on(outside_on(file));
        Beside { store, runtime }
    }

    /// `work`, by the second process, to its end.
    pub(crate) fn block_on<T>(&self, work: impl Future<Output = T>) -> T {
        self.runtime.block_on(work)
    }
}

impl Hosted {
    /// `builder` with what the platform sets for one component alone.
    fn of_one_component(&self, builder: AppBuilder<Arc<Store>>) -> AppBuilder<Arc<Store>> {
        let builder = match self.component_within.clone() {
            Some((component, Some(limit))) => builder.component_within(component, limit),
            Some((component, None)) => builder.component_without_limit(component),
            None => builder,
        };
        let builder = match self.start_time.clone() {
            Some((component, start)) => builder.component_handles_from(component, start),
            None => builder,
        };
        match self.streams_at_once.clone() {
            Some((component, streams)) => builder.component_streams_at_once(component, streams),
            None => builder,
        }
    }

    pub(crate) fn new() -> Hosted {
        let dir = TestDir::new("angzarr-conformance-app");
        let file = dir.path().join("store.db");
        let outside = runtime(1, None);
        let seen = outside.block_on(outside_on(&file));
        // Chance takes nothing off a pause.
        let clock = ManualClock::drawing(1.0);
        clock.set_ahead(NOW);
        // Something always sleeps on the clock, so a step moves it whether or
        // not the App waits for anything.
        let sleeps = Arc::clone(&clock);
        outside.spawn(async move { Time::sleep(&*sleeps, Duration::MAX).await });
        Hosted {
            running: None,
            seen,
            outside,
            busy: None,
            reader: None,
            clock,
            slept: Arc::default(),
            settles: true,
            refuses_busy: false,
            write_hangs: None,
            refuses_writes: false,
            retry_on: None,
            room: None,
            logic_within: None,
            component_within: None,
            start_time: None,
            streams_at_once: None,
            waits_between_tries: false,
            elsewhere_within: None,
            publishes_to: None,
            overtakes: None,
            outlasts: None,
            next_hangs: None,
            scheduled: false,
            runs: Runs::default(),
            once_opened: None,
            updates: connect::Migrate::Apply,
            file,
            dir,
        }
    }

    /// What `asked` of the file, over the scenario's own connections.
    pub(crate) fn outside<'s, T, F>(&'s self, asked: impl FnOnce(&'s SqliteStore) -> F) -> T
    where
        F: Future<Output = T> + 's,
    {
        self.outside.block_on(asked(&self.seen))
    }

    /// The file `name` beside the App's.
    pub(crate) fn beside(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// The App, which has not started, is on `file` from here on, which the
    /// scenario opens as an application does.
    pub(crate) fn moves_to(&mut self, file: PathBuf) {
        assert!(self.running.is_none(), "it has not started");
        self.outside.block_on(async {
            self.seen.close().await.expect("closed");
            self.seen = outside_on(&file).await;
        });
        self.file = file;
    }

    /// `work`, on the scenario's own runtime, to its end.
    pub(crate) fn block_outside<T>(&self, work: impl Future<Output = T>) -> T {
        self.outside.block_on(work)
    }

    /// The projector that is held goes on to what the next call records, and is done
    /// with it before the call takes up its wait: the store's answer comes then. An
    /// operator tells it of the event, for the save itself tells of it with that answer.
    /// The answer to the call's own write, for a policy may be writing what the event
    /// before led to.
    pub(crate) fn overtaken(&self, stream: Cover, last: u64) {
        let (handler, held) = self.overtakes.clone().expect("it is held");
        let running = self.running();
        let app = Arc::clone(&running.app);
        running.store.answer_late_on(stream.clone(), async move {
            held.goes_on.notify_one();
            let caught = caught_up_on(app, handler, Scope::Stream(stream)).await;
            let past: Vec<_> = caught.iter().filter_map(|one| one.position).collect();
            assert_eq!(past, [Sequence::at(last + 1)], "done with the call's event");
        });
    }

    /// The run in hand.
    pub(crate) fn running(&self) -> &Running {
        self.running.as_ref().expect("the App runs")
    }

    /// Another writer begins a write on the file, and does not end it.
    pub(crate) fn keep_busy(&mut self) {
        let options = SqliteConnectOptions::new().filename(&self.file);
        self.busy = Some(self.outside.block_on(async {
            let mut writer = options.connect().await.expect("the file opens");
            let begun = sqlx::query("BEGIN IMMEDIATE").execute(&mut writer).await;
            begun.expect("no other write runs");
            writer
        }));
    }

    /// The writer that [`Hosted::keep_busy`] began ends, having written nothing.
    pub(crate) fn keeps_busy_no_more(&mut self) {
        let writer = self.busy.take().expect("it is busy");
        let closed = self.outside.block_on(writer.close());
        closed.expect("closed");
    }

    /// The file of the App's store.
    pub(crate) fn file(&self) -> &Path {
        &self.file
    }

    /// `statement`, run on the file by another process.
    fn runs(&self, statement: String) {
        let options = SqliteConnectOptions::new().filename(&self.file);
        self.outside.block_on(async {
            let mut other = options.connect().await.expect("the file opens");
            let run = sqlx::raw_sql(sqlx::AssertSqlSafe(statement))
                .execute(&mut other)
                .await;
            run.expect("the statement runs");
        });
    }

    /// The store fails at the event at `sequence` of any stream, with the rows
    /// that the same statement put before it still there, until it is undone
    /// ([`Hosted::fails_no_more`]).
    pub(crate) fn fails_at_sequence(&self, sequence: u64) {
        self.fails_midway(&format!(
            "BEFORE INSERT ON events WHEN NEW.sequence = {sequence}"
        ));
    }

    /// The store fails at `moment` of a write, as SQL words a trigger's, with
    /// what the write did before it still there, until it is undone.
    pub(crate) fn fails_midway(&self, moment: &str) {
        self.runs(format!(
            "CREATE TRIGGER fails_midway {moment} BEGIN SELECT RAISE(FAIL, 'midway'); END"
        ));
    }

    /// The App's next write of an event hangs with the store in its hands
    /// ([`Hosted::write_hangs`]).
    pub(crate) fn hangs_midway(&self) {
        self.runs(format!(
            "CREATE TRIGGER hangs_midway BEFORE INSERT ON events \
             WHEN CAST(NEW.sequence AS TEXT) = 'none' COLLATE {HANGS} \
             BEGIN SELECT 1; END"
        ));
    }

    /// The store takes every write whole again.
    pub(crate) fn fails_no_more(&self) {
        self.runs("DROP TRIGGER fails_midway".to_string());
    }

    /// A backup copy of the file, beside it.
    pub(crate) fn backed_up(&self) -> PathBuf {
        let copy = self.file.with_file_name("backup.db");
        self.runs(format!("VACUUM INTO '{}'", copy.display()));
        copy
    }

    /// Another process begins a read of the file, and does not end it.
    pub(crate) fn is_read_beside(&mut self) {
        let options = SqliteConnectOptions::new().filename(&self.file);
        self.reader = Some(self.outside.block_on(async {
            let mut reader = options.connect().await.expect("the file opens");
            // The read fixes its moment: a transaction alone does not.
            let begun = sqlx::raw_sql("BEGIN; SELECT count(*) FROM events");
            begun.execute(&mut reader).await.expect("it reads");
            reader
        }));
    }

    /// Every connection to the file is closed: the App's, whose process ends,
    /// the other reader's and the scenario's. One after another, each waited for:
    /// one that a crash only drops closes by itself, a read of it still under way,
    /// at a time that nobody knows.
    pub(crate) fn closes(&mut self) {
        let of_app = (self.running.as_ref()).map(|running| Arc::clone(&running.store));
        self.crash();
        let reader = self.reader.take();
        self.outside.block_on(async {
            if let Some(reader) = reader {
                reader.close().await.expect("closed");
            }
            if let Some(store) = of_app {
                store.inner().close().await.expect("closed");
            }
            self.seen.close().await.expect("closed");
        });
    }

    /// A newer release opens the file, which brings it up to date, and closes
    /// it again.
    pub(crate) fn updated_by_a_newer_release(&self) {
        let options = SqliteConnectOptions::new().filename(&self.file);
        self.outside.block_on(async {
            let mut newer = options.connect().await.expect("the file opens");
            let update = "INSERT INTO _sqlx_migrations \
                 (version, description, success, checksum, execution_time) \
                 VALUES (9999, 'of a newer release', TRUE, x'00', 0)";
            let updated = sqlx::query(update).execute(&mut newer).await;
            updated.expect("the update is recorded");
        });
    }

    /// From the App's next write on, nothing of it goes on by itself, as at a
    /// crash: a call still answers, for its caller runs it.
    pub(crate) fn halts_once_recorded(&mut self) {
        self.halts_at(At::Write);
    }

    /// The App halts, as at a crash, when its store is next at `at`.
    pub(crate) fn halts_at(&mut self, at: At) {
        self.settles = false;
        let halted = Arc::clone(&self.running().halted);
        let halt = move |_: &SqliteStore| halted.store(true, Ordering::SeqCst);
        self.running().store.before(at, halt);
    }

    /// The App halts at its `nth` write from now on, as at a crash just before
    /// it: neither that write lands nor any after it. A task is held at its next
    /// poll only, and in the one that it halts in it may try the write again.
    pub(crate) fn halts_before_write(&mut self, nth: u32) {
        self.settles = false;
        let running = self.running();
        let (halted, store) = (Arc::clone(&running.halted), Arc::clone(&running.store));
        let halt = move |_: &SqliteStore| {
            let crashed = StoreError::transient(Cause::new(INJECTED, []));
            store.refuse_writes(Some(crashed));
            halted.store(true, Ordering::SeqCst);
        };
        running.store.before_nth(At::Write, nth, halt);
    }

    /// `statement`, by another writer of the file.
    pub(crate) fn changes(&self, statement: &'static str) {
        let options = SqliteConnectOptions::new().filename(&self.file);
        self.outside.block_on(async {
            let mut writer = options.connect().await.expect("the file opens");
            let changed = sqlx::query(statement).execute(&mut writer).await;
            changed.unwrap_or_else(|e| panic!("{statement}: {e}"));
        });
    }

    /// The App asked to stop, `within` of the clock: its stop under way, to be
    /// awaited ([`Stopping::ended`]).
    pub(crate) fn stopping(&mut self, within: Duration) -> Stopping {
        let running = self.running.take().expect("the App runs");
        self.settles = true;
        Stopping {
            shutdown: running.stopping(within),
            runtime: running.runtime,
        }
    }

    /// The platform stops the App, if it runs, and the process ends: the
    /// scheduler's clock first, then the App.
    pub(crate) fn stops(&mut self) {
        if let Some(running) = self.running.take() {
            running.stops();
        }
    }

    /// The scheduler's clock stopped, the App running on.
    pub(crate) fn stops_its_clock(&mut self) {
        self.running
            .as_mut()
            .expect("the App runs")
            .stops_its_clock();
    }

    /// The platform says that it is `reading`, with no time passing.
    pub(crate) fn says(&self, reading: Duration) {
        self.clock.set_ahead(reading - self.clock.elapsed());
    }

    /// Whether the App runs.
    pub(crate) fn is_running(&self) -> bool {
        self.running.is_some()
    }

    /// The process ends with no stop: every task is dropped where it is, and
    /// every connection with it.
    pub(crate) fn crash(&mut self) {
        assert!(self.ends(), "the crash ends");
    }

    /// Whether the run, if there is one, ended as at a [`Hosted::crash`].
    fn ends(&mut self) -> bool {
        self.settles = true;
        // A connection that a task still held goes back to its pool as the task
        // is dropped, which a runtime does.
        let _entered = self.outside.enter();
        self.running.take().is_none_or(|running| {
            running.halted.store(true, Ordering::SeqCst);
            ends(running.runtime)
        })
    }
}

/// Whether `runtime` ended, each thread of it: one that something blocks is
/// left behind after [`SAFETY_NET`].
fn ends(runtime: Runtime) -> bool {
    let begun = std::time::Instant::now();
    runtime.shutdown_timeout(SAFETY_NET);
    begun.elapsed() < SAFETY_NET
}

/// A call under way.
pub(crate) type UnderWay = JoinHandle<Result<Answer, Failure<std::convert::Infallible>>>;

/// What a synchronous call answers.
type Synced = Result<Answer<HandledSync>, Failure<std::convert::Infallible>>;

/// A stop under way.
pub(crate) struct Stopping {
    shutdown: JoinHandle<()>,
    runtime: Runtime,
}

impl Stopping {
    /// `work` on the runtime of what stops, to its end.
    pub(crate) fn block_on<T>(&self, work: impl Future<Output = T>) -> T {
        let net = async { tokio::time::timeout(SAFETY_NET, work).await };
        (self.runtime.block_on(net)).unwrap_or_else(|_| panic!("never ended"))
    }

    /// Whether it ends with no more time passing on the clock, and what `then`
    /// answers at that moment, before the process ends too, which would end
    /// whatever the stop left running.
    pub(crate) fn ended<T>(self, then: impl FnOnce() -> T) -> (bool, T) {
        let ended = async { tokio::time::timeout(SAFETY_NET, self.shutdown).await };
        let ended = self.runtime.block_on(ended);
        let left = then();
        assert!(ends(self.runtime), "the process ends");
        let ended = ended.map(|ended| ended.expect("the stop does not panic"));
        (ended.is_ok(), left)
    }
}

impl Drop for Hosted {
    fn drop(&mut self) {
        // Its scenario is over: nothing is left to fail.
        let _ended = self.ends();
    }
}

impl Running {
    /// `work`, on the run's runtime, to its end.
    pub(crate) fn block_on<T>(&self, what: &str, work: impl Future<Output = T>) -> T {
        let net = async { tokio::time::timeout(SAFETY_NET, work).await };
        (self.runtime.block_on(net)).unwrap_or_else(|_| panic!("never ended: {what}"))
    }

    /// `work`, begun on the run's runtime, its end not awaited.
    pub(crate) fn begin<T: Send + 'static>(
        &self,
        work: impl Future<Output = T> + Send + 'static,
    ) -> JoinHandle<T> {
        self.runtime.spawn(work)
    }

    /// Whether nothing of it goes on by itself any more.
    pub(crate) fn has_halted(&self) -> bool {
        self.halted.load(Ordering::SeqCst)
    }

    /// The App asked to stop, `within` of the clock, its stop under way.
    pub(crate) fn stopping(&self, within: Duration) -> JoinHandle<()> {
        let app = Arc::clone(&self.app);
        let mut shutdown = Box::pin(async move {
            app.shutdown(within).await;
        });
        // Begun here, so its time counts from what the clock reads now.
        let first = std::future::poll_fn(|cx| Poll::Ready(shutdown.as_mut().poll(cx)));
        let begun = self.runtime.block_on(first);
        self.begin(async move {
            if begun.is_pending() {
                shutdown.await;
            }
        })
    }

    /// [`Hosted::stops`], of this run.
    pub(crate) fn stops(mut self) {
        self.stops_its_clock();
        self.block_on("the App's stop", self.app.shutdown(TEN_SECONDS));
        assert!(ends(self.runtime), "the process ends");
    }

    /// [`Hosted::stops_its_clock`], of this run.
    fn stops_its_clock(&mut self) {
        if let Some(ticking) = self.ticking.take() {
            self.runtime.block_on(ticking.stops());
        }
    }

    /// The calls that `hold` blocks, let go, and ended: none of the App's tasks
    /// is left but those that last.
    pub(crate) fn lets_go(&self, hold: &Hold) {
        hold.let_go();
        until("the calls that hung have ended", || {
            self.living.load(Ordering::SeqCst) == self.lasting
        });
    }

    /// `calls` of the App's tasks run beside those that last.
    #[track_caller]
    pub(crate) fn has_running(&self, calls: usize) {
        let running = || self.living.load(Ordering::SeqCst) - self.lasting;
        until("a call that was answered has ended", || running() <= calls);
        assert_eq!(running(), calls);
    }

    /// Every stream that the handler `name` is behind on, caught up, as an
    /// operator asks it.
    pub(crate) fn caught_up(&self, name: &str) -> Vec<StreamCatchUp> {
        let behind = Scope::Behind(CatchUpBehind { aggregate: None });
        self.caught_up_on(name, behind)
    }

    /// The handler `name`, caught up on `scope`, as an operator asks it.
    pub(crate) fn caught_up_on(&self, name: &str, scope: Scope) -> Vec<StreamCatchUp> {
        let asked = caught_up_on(Arc::clone(&self.app), name.to_string(), scope);
        self.block_on("the catch-up", asked)
    }

    /// The runtime's conditions, as its platform reads them.
    pub(crate) fn conditions(&self) -> RuntimeConditions {
        self.app.runtime_conditions()
    }
}

/// `input`, handled or recorded by `app` as its caller sends it.
pub(crate) async fn called(
    app: Arc<App<Arc<Store>>>,
    input: Input,
) -> Result<Answer, Failure<std::convert::Infallible>> {
    match input {
        Input::Command(book) => app.handle(book).await,
        Input::Fact(book) => app.record(book).await.map(Answer::Accepted),
    }
}

/// [`Running::caught_up`], by `app`.
pub(crate) async fn caught_up(app: Arc<App<Arc<Store>>>, name: String) -> Vec<StreamCatchUp> {
    let behind = Scope::Behind(CatchUpBehind { aggregate: None });
    caught_up_on(app, name, behind).await
}

/// [`Running::caught_up_on`], by `app`.
async fn caught_up_on(app: Arc<App<Arc<Store>>>, name: String, scope: Scope) -> Vec<StreamCatchUp> {
    let asked = app.catch_up(&name, scope).await;
    let mut streams = asked.unwrap_or_else(|e| panic!("{name} is caught up: {e}"));
    let mut caught = Vec::new();
    while let Some(one) = streams.next().await {
        caught.push(one.unwrap_or_else(|e| panic!("{name} is caught up: {e}")));
    }
    caught
}

impl Coordinator {
    /// A process beside the scenario's, on an App of its own, with nothing in
    /// it yet.
    pub(crate) fn on_an_app() -> Coordinator {
        let mut world = Coordinator::empty();
        world.hosted = Some(Box::new(Hosted::new()));
        world
    }

    /// The scenario of `key`, about to begin: on an App if it is of
    /// [`HOSTED`].
    pub(crate) fn runs(&mut self, key: Option<String>) {
        let key = key.unwrap_or_default();
        let id = key.split('#').next().unwrap_or_default();
        let hosted = HOSTED.iter().any(|one| *one == key || *one == id);
        self.hosted = hosted.then(|| Box::new(Hosted::new()));
    }

    /// What follows is on an App, over a file of its own.
    pub(crate) fn goes_on_hosted(&mut self) {
        self.hosted = Some(Box::new(Hosted::new()));
    }

    /// The scenario's application.
    pub(crate) fn hosted(&mut self) -> &mut Hosted {
        self.hosted.as_mut().expect("a scenario on an App")
    }

    /// The App as its host builds it, not yet started: the world's components,
    /// the scenario's file, clock, spawner and observers.
    fn built(
        &mut self,
        runtime: &Runtime,
        halted: &Arc<AtomicBool>,
        (living, at_work): (&Arc<AtomicUsize>, &Arc<AtomicUsize>),
    ) -> Result<Built, StoreError> {
        let mut registry = self.registry();
        let served = (self.aggregates.keys()).map(|name| (name.clone(), Reach::Loopback));
        let exposure = Exposure::new(served);
        let told = Arc::clone(&self.told);
        let mut retry = self.retry;
        if !self.hosted().waits_between_tries {
            retry.backoff.initial = SignedDuration::ZERO;
            retry.backoff.max = SignedDuration::ZERO;
        }
        let logged = self.listener();
        let metrics = Arc::clone(&self.metrics);
        let snapshots = self.snapshots.clone();
        let suspend_after = self.suspend_after;
        let crashes = self.crashes;
        let max_hops = self.max_hops;
        let source = self.apps.source.clone();
        let hosted = self.hosted();
        let hangs = hosted.write_hangs.clone();
        let (busy, updates) = (hosted.refuses_busy, hosted.updates);
        let opened = runtime.block_on(store_on(&hosted.file, busy, hangs, updates))?;
        let store = Arc::new(FaultyStore::new(opened));
        if let Some(statement) = hosted.once_opened.take() {
            hosted.changes(statement);
        }
        let alarms =
            (hosted.scheduled).then(|| runtime.block_on(schedule(&mut registry, &hosted.file)));
        let time = Slept {
            clock: Arc::clone(&hosted.clock),
            asked: Arc::clone(&hosted.slept),
        };
        let builder = App::builder(Arc::clone(&store), registry, time)
            .metrics(metrics)
            .on_retryable(retry)
            .exposed(exposure)
            .spawn_on(Arc::new(Tasks {
                runtime: runtime.handle().clone(),
                logged,
                halted: Arc::clone(halted),
                living: Arc::clone(living),
                at_work: Arc::clone(at_work),
            }))
            .on_serve_report(move |report: &Report<'_>| {
                let Report::Served { report, .. } = report;
                told(report);
            });
        let builder = match self.traced {
            Some(_) => builder.traces(Arc::new(OpenTelemetry)),
            None => builder,
        };
        let hosted = self.hosted();
        let builder = match snapshots {
            Some(policy) => builder.snapshot_policy(policy),
            None => builder,
        };
        let builder = match hosted.retry_on {
            Some(delays) => builder.retry_on(delays),
            None => builder,
        };
        let builder = match hosted.room {
            Some(room) => builder.calls_at_once(room.get()),
            None => builder,
        };
        let builder = match suspend_after {
            Some(streams) => builder.suspend_after(streams.get()),
            None => builder,
        };
        let builder = match crashes {
            Some(crashes) => builder.dead_letter_after_crashes(crashes),
            None => builder,
        };
        let builder = match max_hops {
            Some(hops) => builder.max_hops(hops.get()),
            None => builder,
        };
        let builder = match hosted.logic_within {
            Some(limit) => builder.logic_within(limit),
            None => builder,
        };
        let builder = match &source {
            Some(source) => source.feeds(builder),
            None => builder,
        };
        let builder = match hosted.publishes_to.clone() {
            Some(events) => builder.publish_to(events),
            None => builder,
        };
        let builder = hosted.of_one_component(builder);
        Ok(Built {
            builder,
            store,
            alarms,
        })
    }

    /// What `asked` of the conditions of an App that is built and not started,
    /// on a runtime of its own.
    pub(crate) fn unstarted<T, F>(&mut self, asked: impl FnOnce(RuntimeConditions) -> F) -> T
    where
        F: Future<Output = T>,
    {
        let runtime = runtime(1, None);
        let built = self.built(
            &runtime,
            &Arc::default(),
            (&Arc::default(), &Arc::default()),
        );
        let built = built.expect("the store opens");
        runtime.block_on(asked(built.builder.runtime_conditions()))
    }

    /// The App, started if it does not run.
    pub(crate) fn started(&mut self) -> &Running {
        if self.hosted().running.is_none() {
            let copy = self.copy();
            self.hosted().running = Some(copy);
            self.starts_apart();
        }
        self.hosted().running()
    }

    /// The App started as [`Coordinator::started`] starts it, beside whatever
    /// runs on the file already.
    pub(crate) fn copy(&mut self) -> Running {
        self.opened().expect("the store opens")
    }

    /// The program started on `file`, the store of a release before, which none of
    /// this one has opened: it opens its store itself, as its platform says of
    /// updates ([`Hosted::updates`]), or does not start.
    pub(crate) fn started_on(&mut self, file: PathBuf) -> Result<(), StoreError> {
        assert!(!self.hosted().is_running(), "it has not started");
        self.hosted().file = file;
        let running = self.opened()?;
        let hosted = self.hosted();
        hosted.running = Some(running);
        hosted.outside.block_on(async {
            hosted.seen.close().await.expect("closed");
            hosted.seen = outside_on(&hosted.file).await;
        });
        Ok(())
    }

    /// [`Coordinator::copy`], or why its store does not open.
    fn opened(&mut self) -> Result<Running, StoreError> {
        let runtime = runtime(2, Some(&self.listener()));
        let halted = Arc::<AtomicBool>::default();
        let living = Arc::<AtomicUsize>::default();
        let at_work = Arc::<AtomicUsize>::default();
        let built = self.built(&runtime, &halted, (&living, &at_work))?;
        let started = runtime.block_on(built.builder.start());
        let app = Arc::new(started.expect("the App starts"));
        let hosted = self.hosted();
        // Those that look for what waits end once nothing does.
        use angzarr_embedded::angzarr_ports::{Export as _, ExportRow};
        let waits = |row: &ExportRow| matches!(row, ExportRow::Outbox { .. });
        let kept = hosted.outside(|store| store.export());
        if kept.is_ok_and(|rows| !rows.iter().any(waits)) {
            runtime.block_on(app.quiet());
            // They say that they are done while a thread is still at them.
            until("those that looked have ended", || {
                at_work.load(Ordering::SeqCst) == 0
            });
        }
        let lasting = living.load(Ordering::SeqCst);
        let ticking = built.alarms.map(|alarms| {
            let (clock, runs) = (&hosted.clock, hosted.runs.clone());
            Ticking::on(runtime.handle(), &alarms, &app, clock, runs)
        });
        Ok(Running {
            runtime,
            app,
            store: built.store,
            ticking,
            halted,
            lasting,
            living,
        })
    }

    /// Why the App, its start asked for, does not start.
    pub(crate) fn refused_start(&mut self) -> HostError {
        let runtime = runtime(2, None);
        let built = self.built(
            &runtime,
            &Arc::default(),
            (&Arc::default(), &Arc::default()),
        );
        let built = built.expect("the store opens");
        let started = runtime.block_on(built.builder.start());
        started.err().expect("the start fails")
    }

    /// The time on the scenario's clock.
    pub(crate) fn now(&mut self) -> Timestamp {
        Time::now(&*self.hosted().clock)
    }

    /// `input` sent to the App, its answer not awaited.
    pub(crate) fn begun(&mut self, input: Input) -> UnderWay {
        let logged = self.listener();
        let running = self.started();
        let call = called(Arc::clone(&running.app), input);
        running.begin(async move { call.with_subscriber(logged).await })
    }

    /// `input` sent to the App, whose business logic hangs on it, so that `hold`
    /// blocks `many` calls, and kept with its answer: time passes until it has
    /// one.
    pub(crate) fn hung(&mut self, input: Input, (hold, many): (&Hold, usize)) {
        let call = self.begun(input.clone());
        hold.blocks(many);
        let clock = Arc::clone(&self.hosted().clock);
        until_passing(&clock, "the call is given up", || call.is_finished());
        let answer = self.hosted().running().block_on("the call", call);
        self.handled.push((input, answer.expect("the call ends")));
    }

    /// `input` sent to the App, and kept with its answer, once the handlers
    /// have done what it led to.
    pub(crate) fn sent_to_app(&mut self, input: Input) {
        if let Some(hold) = self.hosted().next_hangs.take() {
            return self.hung(input, (&hold, 1));
        }
        let logged = self.listener();
        let refused = self.snapshot_refused.take();
        let running = self.started();
        if let Some(refused) = refused {
            running.store.fail_snapshot_write_with(1, refused);
        }
        let call = called(Arc::clone(&running.app), input.clone());
        let answer = running.block_on("the call", call.with_subscriber(logged));
        self.handled.push((input, answer));
        self.settled();
    }

    /// The command `book` sent to the App through HandleSync naming `handlers`,
    /// of which `slow` is not done when the call's time has passed: it passes
    /// once every other has answered for the command's event, which a call beside
    /// this one says, and `slow` is at the event that the scenario holds it at, if
    /// it does.
    fn outlasted(&mut self, book: CommandBook, handlers: &[String], slow: &str) -> Synced {
        let stream = book.cover.clone().expect("a stream");
        let logged = self.listener();
        let app = Arc::clone(&self.started().app);
        let (beside, sent) = (Arc::clone(&app), book.clone());
        let named = handlers.to_vec();
        let call = async move { app.handle_sync(book, &named).with_subscriber(logged).await };
        let call = self.hosted().running().begin(call);
        until("the command is recorded", || {
            !self.pages(&stream).is_empty()
        });
        let others = handlers.iter().filter(|name| *name != slow).cloned();
        let others: Vec<String> = others.collect();
        let running = self.hosted().running();
        let answered = running.block_on("the others", beside.handle_sync(sent, &others));
        answered.expect("answered");
        let holds = self.policies.iter().find(|def| def.name == slow);
        if let Some(script) = holds.map(|def| Arc::clone(&def.script)) {
            until("it is at the event that it is held at", || {
                let script = locked(&script);
                script.hangs.is_none() || script.sources.len() > script.hangs_after
            });
        }
        let clock = Arc::clone(&self.hosted().clock);
        until_passing(&clock, "the call's time passes", || call.is_finished());
        let running = self.hosted().running();
        running.block_on("the call", call).expect("the call ends")
    }

    /// `input` sent to the App through HandleSync or RecordSync naming
    /// `projectors`, and kept with its answer, its results apart.
    pub(crate) fn synced_on_app(&mut self, input: Input, projectors: &[String]) {
        let slow = self.hosted().outlasts.clone();
        let answer = match (&input, slow) {
            (Input::Command(book), Some(slow)) => self.outlasted(book.clone(), projectors, &slow),
            _ => self.synced_at_once(&input, projectors),
        };
        let answer = match answer {
            Ok(Answer::Accepted(synced)) => {
                self.results = synced.results;
                Ok(Answer::Accepted(synced.handled))
            }
            Ok(Answer::Refused(refused)) => Ok(Answer::Refused(refused)),
            Err(failure) => Err(failure),
        };
        self.handled.push((input, answer));
    }

    /// [`Coordinator::synced_on_app`], answered with no time passing.
    fn synced_at_once(&mut self, input: &Input, projectors: &[String]) -> Synced {
        let logged = self.listener();
        let running = self.started();
        let app = &running.app;
        let call = async {
            match input.clone() {
                Input::Command(book) => app.handle_sync(book, projectors).await,
                Input::Fact(book) => {
                    (app.record_sync(book, projectors).await).map(Answer::Accepted)
                }
            }
        };
        running.block_on("the call", call.with_subscriber(logged))
    }

    /// Every handler has done what it was told of, unless one hangs or is
    /// held ([`Hosted::settles`]).
    pub(crate) fn settled(&mut self) {
        if self.hosted().settles {
            self.quiet();
            self.settled_apart();
        }
    }

    /// The App has nothing left to do of what it was told.
    pub(crate) fn quiet(&mut self) {
        let running = self.hosted().running();
        running.block_on("the handlers' work", running.app.quiet());
    }
}

/// Why: a scenario that sets the time speaks of what the App then stamps. A
/// clock that the App did not read, or one that only goes forward, would leave
/// such a scenario passing on the sender's time. The policy's command is
/// stamped by the App itself, on its own time, each time on a stream of its
/// own: the times of one stream never go back.
#[test]
fn the_app_stamps_what_the_clock_reads_set_forward_or_back() {
    use crate::tests::apps::{records_each, sends};
    use crate::tests::policy::{locked, Arm};
    let mut world = Coordinator::on_an_app();
    let policy = world.policy("OrderToInventory", "order", "inventory");
    let hour = Duration::from_secs(3600);
    for (item, reads) in [("a", NOW), ("b", NOW + hour), ("c", NOW - hour)] {
        let reserve = (Arm::Command, "ReserveStock");
        locked(&policy).reactions = vec![sends("Noted", "inventory", reserve, item)];
        world.hosted().clock.set_ahead(reads);
        let noted = records_each(&mut world, &[("order-1", "RecordNoted")]);
        crate::tests::block_on(noted);
        let pages = world.pages(&world.cover("inventory", item));
        let meta = pages[0].meta.as_ref().expect("recorded with its meta");
        let stamped = meta.recorded_at.expect("stamped").seconds;
        assert_eq!(u64::try_from(stamped), Ok(reads.as_secs()), "{item}");
    }
}

/// Why: a handler whose write fails tries it again at once, in the poll that it
/// halts in. A crash that failed the one write only would let the next try land,
/// where the store's thread answers before the task yields, and the scenario
/// would find saved what the crash is to have lost (C-1928).
#[test]
fn no_try_of_the_write_that_an_app_halts_before_lands() {
    use angzarr_embedded::angzarr_ports::{EventStore as _, Mark, Write};
    let mut world = Coordinator::on_an_app();
    let order = world.cover("order", "order-1");
    world.started();
    world.hosted().halts_before_write(2);
    let landed = [(0, 1), (1, 2), (1, 2)].map(|(expected, next)| {
        let stream = sref(&order);
        let marks = [Mark {
            stream,
            expected,
            next,
        }];
        let running = world.hosted().running();
        let write = running.store.write(Write::marks("handler", &marks));
        let landed = running.block_on("the write", write).is_ok();
        (landed, running.has_halted())
    });
    assert_eq!(landed, [(true, false), (false, true), (false, true)]);
    assert_eq!(world.position("handler", &order), 1);
}
