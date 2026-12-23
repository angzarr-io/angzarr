//! The kernel over the shared SQLite adapter (angzarr-store-sqlite), on
//! real files: what the local runtime rests on, tested on the store it
//! runs on (the evaluation's S5), beside the ports' suite's checks of the
//! store alone. A tally (every command adds to a count, and a negative is a
//! bug that panics) and the toys' account, ledger and bookkeeping policy.

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::testing::Ready;
use crate::toys::Declares as _;
use crate::Settings;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_store_sqlite::SqliteStore;
use coded_diagnostic::{Arg, Diagnostic, Report};
use file_system::{Fs, Perms};
use test_dir::TestFile;

use crate::toys::{self, cover, cover_in, ledger, ledger_root, AccountCmd, Bookkeeping, Edit};
use crate::v1::{
    command_page, ClientProvenance, CommandBook, CommandPage, Cover, Sequence, Snapshot, Uuid,
};
use crate::{
    pack, Aggregate, Answer, Any, EventStore, Failure, Handled, Kernel, KernelError,
    MemoryDeadLetters, Payload, PayloadError, PositionKey, PositionStore, Recovery, Registry,
    Sampled, State, StoreError, Stream, StreamRef, Timestamp, Upcaster,
};

/// A message in `tally.v1`.
macro_rules! tally_message {
    ($name:ident) => {
        #[derive(Clone, PartialEq, prost::Message)]
        struct $name {
            #[prost(int64, tag = "1")]
            n: i64,
        }

        impl prost::Name for $name {
            const NAME: &'static str = stringify!($name);
            const PACKAGE: &'static str = "tally.v1";
        }
    };
}

tally_message!(Count);
tally_message!(Add);
tally_message!(Added);

impl State for Count {
    /// A prost state is its own anchor, and takes snapshots of itself.
    type Anchor = Self;

    fn snapshot(&self) -> Option<Self> {
        Some(self.clone())
    }

    fn restore(&mut self, anchor: Self) -> Result<(), Report> {
        *self = anchor;
        Ok(())
    }
}

/// `any` as `M`, by its type URL.
fn unpack<M: prost::Message + prost::Name + Default>(any: &Any) -> Result<M, PayloadError> {
    if any.type_url != M::type_url() {
        return Err(PayloadError::UnknownType {
            type_url: any.type_url.clone(),
        });
    }
    M::decode(&any.value[..]).map_err(|error| PayloadError::Decode {
        type_url: any.type_url.clone(),
        error,
    })
}

macro_rules! payload {
    ($name:ident) => {
        impl Payload for $name {
            fn to_any(&self) -> Any {
                pack(self)
            }

            fn to_message(&self) -> crate::Message {
                crate::Message::new(self.to_any().type_url, self.clone())
            }

            fn from_any(any: &Any) -> Result<Self, PayloadError> {
                unpack(any)
            }

            fn type_urls() -> Vec<String> {
                vec![<$name as prost::Name>::type_url()]
            }
        }
    };
}

payload!(Add);
payload!(Added);

/// A tally refuses nothing.
#[derive(Debug)]
struct Never;

impl fmt::Display for Never {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("never")
    }
}

impl Diagnostic for Never {
    fn code(&self) -> &str {
        "tally-never"
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        Vec::new()
    }
}

struct Tally;

impl Aggregate for Tally {
    type State = Count;
    type Command = Add;
    type Fact = std::convert::Infallible;
    type Event = Added;
    type Rejection = Never;
    const NAME: &'static str = "tally";

    fn apply(state: &mut Count, event: &Added, _: &crate::PageContext<'_>) {
        state.n += event.n;
    }
}

impl crate::toys::Declared for Tally {
    const RULES_VERSION: &'static str = "v1";
    fn commands() -> Vec<crate::v1::CommandDescriptor> {
        crate::toys::toy_commands::<Self>()
    }
    fn facts() -> Vec<crate::v1::FactDescriptor> {
        crate::toys::toy_facts::<Self>()
    }
}

/// A one-shot gate in the tally's decide, so a race is forced, never
/// timed: the first decide through an armed gate says it has arrived and
/// waits on its thread until the test lets it go; every later one, and
/// every one through an unarmed gate, passes straight through.
#[derive(Clone, Default)]
struct Gate(Arc<Mutex<Option<Armed>>>);

/// An armed gate's ends: the arrival it sends, the release it awaits.
type Armed = (Sender<()>, Receiver<()>);

/// The test's ends of an armed [`Gate`]: the arrival it hears, the
/// release it sends.
struct Held {
    arrived: Receiver<()>,
    release: Sender<()>,
}

/// How long either end of a gate waits for the other before the test
/// fails rather than hangs.
const GATE_WAIT: Duration = Duration::from_secs(30);

impl Gate {
    /// A gate that stops the first decide through it, and its test's ends.
    fn armed() -> (Gate, Held) {
        let (arrive, arrived) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let gate = Gate(Arc::new(Mutex::new(Some((arrive, released)))));
        (gate, Held { arrived, release })
    }

    /// Stop here if this is the first call through an armed gate.
    fn pass(&self) {
        let armed = self.0.lock().expect("the gate is never poisoned").take();
        if let Some((arrive, released)) = armed {
            arrive.send(()).expect("the test awaits the arrival");
            released
                .recv_timeout(GATE_WAIT)
                .expect("the test releases the gated decide");
        }
    }
}

impl Held {
    /// Once the gated decide has arrived, run `meanwhile` (the other
    /// handle), then let the gated decide go: what `meanwhile` came to.
    async fn while_held<T>(self, meanwhile: impl std::future::Future<Output = T>) -> T {
        self.arrived
            .recv_timeout(GATE_WAIT)
            .expect("the gated decide arrives");
        let outcome = meanwhile.await;
        self.release.send(()).expect("the gated decide still waits");
        outcome
    }
}

/// The tally's handler, on the router's table, deciding through `gate`.
/// A negative `n` is a bug in this toy: the handler panics, as an
/// aggregate's bug would.
fn tally_handlers(
    gate: Gate,
) -> impl FnOnce(
    crate::angzarr_router::aggregate::AggregateDispatch<Count>,
) -> crate::angzarr_router::aggregate::AggregateDispatch<Count> {
    move |table| tally_handlers_through(table, gate)
}

fn tally_handlers_through(
    table: crate::angzarr_router::aggregate::AggregateDispatch<Count>,
    gate: Gate,
) -> crate::angzarr_router::aggregate::AggregateDispatch<Count> {
    table.on_command("tally.v1.Add", move |any, _, _| {
        gate.pass();
        let cmd = Add::from_any(any).expect("routed by type");
        assert!(cmd.n >= 0, "a tally never adds a negative");
        Ok(crate::angzarr_router::aggregate::Emit::of([Added {
            n: cmd.n,
        }
        .to_any()]))
    })
}

fn registry() -> Registry {
    registry_through(Gate::default())
}

/// The tally's registry, its decide through `gate`.
fn registry_through(gate: Gate) -> Registry {
    let mut registry = Registry::new();
    registry
        .register::<Tally>(
            crate::toys::generated::<Tally>(),
            Upcaster::new("tally-up", "tally"),
            tally_handlers(gate),
        )
        .unwrap();
    registry
}

/// Command `id`: add `n` to `stream`.
fn add(stream: Cover, id: u8, n: i64) -> CommandBook {
    CommandBook {
        cover: Some(stream),
        page: Some(CommandPage {
            command_id: Some(Uuid::from_bytes([id; 16])),
            payload: Some(Add { n }.to_any()),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            ..CommandPage::default()
        }),
    }
}

fn sampled(seconds: i64) -> Sampled {
    Sampled {
        now: Timestamp { seconds, nanos: 0 },
        command_id: Uuid::from_bytes([0x07; 16]),
    }
}

/// `book` through the kernel for a `D` stream, over `store`, with the
/// registry's policies: what an accepted command came to. No command
/// these tests send is refused, so a refusal panics.
async fn handle<D: Aggregate>(
    store: &Arc<SqliteStore>,
    registry: &Arc<Registry>,
    book: CommandBook,
) -> Result<Handled, Failure<std::convert::Infallible>> {
    reported::<D>(store, registry, book, &crate::toys::Reports::new()).await
}

/// [`handle`], its handlers' failures told to `reports`.
async fn reported<D: Aggregate>(
    store: &Arc<SqliteStore>,
    registry: &Arc<Registry>,
    book: CommandBook,
    reports: &crate::toys::Reports,
) -> Result<Handled, Failure<std::convert::Infallible>> {
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told());
    match kernel.handle::<D, _>(store, book, &sampled(10)).await? {
        Answer::Accepted(handled) => Ok(handled),
        Answer::Refused(rejected) => panic!("accepted, not refused {rejected:?}"),
    }
}

/// `stream`'s pages as stored.
async fn pages(store: &SqliteStore, stream: &Cover) -> Vec<crate::v1::EventPage> {
    let stream = StreamRef::try_from(stream).unwrap();
    store.read(stream, 0, None).await.unwrap().pages
}

/// The count `stream` holds, folded from its events.
async fn count(store: &SqliteStore, registry: &Registry, stream: &Cover) -> i64 {
    let pages = pages(store, stream).await;
    Stream::<Tally>::replay(stream.clone(), &pages, registry)
        .ready()
        .unwrap()
        .state()
        .n
}

/// A database file of this test run's own: `state.db` in a fresh
/// `TestDir`, removed with what is in it (the file and its WAL files, or a
/// directory made at the path) when the guard drops, the test passing or
/// not. Declared before the stores on it, it drops after them.
fn database() -> TestFile {
    TestFile::new(
        concat!(env!("CARGO_PKG_NAME"), "-kernel-on-sqlite"),
        "state.db",
    )
}

/// The database file at `path` and its WAL files.
fn with_wal(path: &Path) -> [PathBuf; 3] {
    ["", "-wal", "-shm"].map(|suffix| {
        let mut file = path.as_os_str().to_owned();
        file.push(suffix);
        PathBuf::from(file)
    })
}

#[test]
fn a_database_and_its_wal_files_are_gone_once_dropped() {
    let path = database();
    let dir = path.parent().unwrap().to_path_buf();
    let files = with_wal(&path);
    // The real filesystem: the files are a TestFile's, on the disk.
    let fs = file_system::Os::new(os::host(), &dir).unwrap();
    for file in &files {
        fs.write_atomic(file, b"", Perms::Exact(os::Mode::PRIVATE_FILE))
            .unwrap();
    }
    drop(path);
    for file in &files {
        assert!(
            !fs.exists(file).unwrap(),
            "{} was left behind",
            file.display()
        );
    }
    assert!(
        !fs.exists(&dir).unwrap(),
        "{} was left behind",
        dir.display()
    );
}

fn ledger_cover() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    }
}

fn deposit(n: u128, cents: i64) -> CommandBook {
    toys::command(cover("account", 1), AccountCmd::Deposit(cents).to_any()).id(n)
}

fn open_account() -> CommandBook {
    toys::command(cover("account", 1), AccountCmd::Open.to_any()).id(1)
}

// ------------------------------------------------------------- carried

/// A snapshot at or past the head claims events the stream does not hold:
/// not used, and the stream is read from its events, so the commands after
/// it land. (`angzarr-embedded`' own `a_snapshot_at_or_past_the_head_is_not_used`
/// holds `MemoryStore` to the same.)
#[tokio::test]
async fn a_snapshot_at_or_past_the_head_is_not_used() {
    let registry = Arc::new(registry());
    let stream = cover("tally", 1);
    for sequence in [2, 5] {
        let store = open_in_memory().await.unwrap();
        for id in [1, 2] {
            handle::<Tally>(&store, &registry, add(stream.clone(), id, 1))
                .await
                .unwrap();
        }
        let ahead = Snapshot {
            sequence: Some(Sequence::at(sequence)),
            state: Some(pack(&Count { n: 999 })),
            rules_version: "v1".to_string(),
        };
        let at = StreamRef::try_from(&stream).unwrap();
        angzarr_ports::contract::put_snapshot(&store, at, &ahead)
            .await
            .unwrap();
        for (id, head) in [(3, 3), (4, 4)] {
            let handled = handle::<Tally>(&store, &registry, add(stream.clone(), id, 10))
                .await
                .unwrap_or_else(|e| panic!("a snapshot at {sequence}, command {id}: {e}"));
            assert_eq!(handled.books()[0].head(), head);
        }
        assert_eq!(count(&store, &registry, &stream).await, 22);
    }
}

/// A command to a stream not forked into its edition is refused before its
/// handler runs (`ANGZARR_REASON_EDITION_NOT_FORKED`; C-0633), and
/// nothing is written: the SQLite adapter reads an unforked edition stream
/// as main's, as every store does. (`angzarr-embedded`' own
/// `a_command_to_an_edition_is_refused_and_writes_nothing` holds
/// `MemoryStore` to the same.)
#[tokio::test]
async fn a_command_to_an_edition_is_refused_and_writes_nothing() {
    let registry = Arc::new(registry());
    let store = open_in_memory().await.unwrap();
    let stream = cover_in("tally", 1, "what-if");
    let failure = handle::<Tally>(&store, &registry, add(stream.clone(), 1, 1))
        .await
        .err()
        .unwrap();
    let Failure::Kernel(KernelError::Router(refused)) = &failure else {
        panic!("refused before its handler: {failure:?}")
    };
    assert_eq!(refused.key, "ANGZARR_REASON_EDITION_NOT_FORKED");
    assert_eq!(
        refused.code,
        angzarr_router::error::Code::FailedPrecondition
    );
    assert_eq!(failure.recovery(), Recovery::Business);
    assert_eq!(store.covers("tally").await, Ok(vec![]), "nothing written");
}

// ----------------------------------------------------- committed steps

/// On a file: the command commits on its own stream, then the policy's
/// step on the ledger with the policy's position; all of it survives
/// reopening the file.
#[tokio::test]
async fn a_command_and_its_policy_step_each_commit_and_survive_reopening() {
    let mut registry = toys::registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let path = database();
    {
        let store = open(&path).await.unwrap();
        for book in [open_account(), deposit(2, 25)] {
            handle::<toys::Account>(&store, &registry, book)
                .await
                .unwrap();
        }
    }
    let store = open(&path).await.unwrap();
    assert_eq!(pages(&store, &cover("account", 1)).await.len(), 2);
    assert_eq!(pages(&store, &ledger_cover()).await.len(), 2);
    let account = cover("account", 1);
    let key = PositionKey {
        handler: "bookkeeping",
        stream: StreamRef::try_from(&account).unwrap(),
    };
    assert_eq!(store.position(key).await.map(|at| at.next), Ok(2));
}

/// On a file: a policy step its target refuses, which its policy does not
/// translate (a bug, reported by the bus, never the caller's), rolls
/// nothing back; the command's commit stands on disk, and nothing of the
/// step landed.
#[tokio::test]
async fn a_rejected_policy_step_on_a_file_keeps_the_commands_commit() {
    let mut registry = toys::registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let path = database();
    {
        let store = open(&path).await.unwrap();
        handle::<toys::Account>(&store, &registry, open_account())
            .await
            .unwrap();
        let reports = crate::toys::Reports::new();
        let refused = deposit(2, toys::LEDGER_LIMIT + 1);
        let handled = reported::<toys::Account>(&store, &registry, refused, &reports).await;
        assert!(
            handled.is_ok(),
            "the call's own answer: {:?}",
            handled.err()
        );
        let failed = crate::toys::one_failure(&reports, "bookkeeping");
        assert_eq!(
            Diagnostic::code(&failed.cause),
            "ANGZARR_REASON_NO_REFUSAL_HANDLER",
            "the policy's bug: {failed:?}"
        );
    }
    let store = open(&path).await.unwrap();
    assert_eq!(pages(&store, &cover("account", 1)).await.len(), 2);
    assert_eq!(
        pages(&store, &ledger_cover()).await.len(),
        1,
        "the opening's record only"
    );
}

/// On a file: what a crash leaves owed (the command committed, its policy
/// step never ran) is run by no start after reopening (decision 14.166),
/// and by a catch-up an operator triggers, once.
#[tokio::test]
async fn a_catch_up_after_reopening_runs_what_a_crash_left_owed() {
    let mut registry = toys::registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let path = database();
    {
        let store = open(&path).await.unwrap();
        let plain = Arc::new(toys::registry());
        for book in [open_account(), deposit(2, 25)] {
            handle::<toys::Account>(&store, &plain, book).await.unwrap();
        }
    }
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = open(&path).await.unwrap();
    let resumed = kernel.resume(&store, &sampled(20)).await.unwrap();
    assert!(resumed.books().is_empty(), "a start runs nothing owed");
    for (round, expected) in [(0, Some(2)), (1, None)] {
        let store = open(&path).await.unwrap();
        let behind = crate::toys::every_behind();
        let at = sampled(21 + round);
        let caught = kernel.catch_up(&store, "bookkeeping", behind, &at).await;
        let positions: Vec<_> = (caught.unwrap().iter())
            .map(|c| c.position.unwrap_or_default().sequence)
            .collect();
        assert_eq!(positions, Vec::from_iter(expected), "round {round}");
    }
    let store = open(&path).await.unwrap();
    let book = crate::v1::EventBook {
        pages: pages(&store, &ledger_cover()).await,
        ..Default::default()
    };
    assert_eq!(
        toys::payloads::<ledger::Recorded>(&[book])
            .iter()
            .map(|r| r.source_sequence)
            .collect::<Vec<_>>(),
        [0, 1]
    );
}

// ------------------------------------------------------ one handle

/// A decide that panics is a bug the router answers (decision 14.37:
/// ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, its cause ANGZARR_REASON_HANDLER_PANICKED), never an unwind
/// through the kernel: nothing is written, and the handle serves the next
/// command (no transaction left open, no lock held).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicking_decide_writes_nothing_and_frees_the_handle() {
    let store = Arc::new(open_in_memory().await.unwrap());
    let stream = cover("tally", 1);
    let registry = Arc::new(registry());
    let refused = handle::<Tally>(&store, &registry, add(stream.clone(), 1, -1))
        .await
        .err()
        .expect("a bug, answered");
    assert_eq!(refused.recovery(), Recovery::Bug);
    assert!(
        matches!(
            &refused,
            Failure::Kernel(KernelError::Router(e))
                if e.args.get("cause").map(String::as_str) == Some("ANGZARR_REASON_HANDLER_PANICKED")
        ),
        "{refused:?}"
    );
    handle::<Tally>(&store, &registry, add(stream.clone(), 2, 5))
        .await
        .unwrap();
    assert_eq!(count(&store, &registry, &stream).await, 5);
}

/// Exactly once across handles: two handles on one file (two processes'
/// stores) handling the same command at once apply it once. The race is
/// forced: the first handle's decide, on an empty stream, is held at its
/// gate while the second handle applies the command; let go, the first
/// loses the race at its write, the kernel runs it again on the new head
/// (docs/design/pipeline.md, section 4), and that run finds the command already
/// there: DUPLICATE, nothing written twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_same_command_through_two_handles_on_one_file_applies_once() {
    let path = database();
    let one = open(&path).await.unwrap();
    let two = open(&path).await.unwrap();
    let (gate, held) = Gate::armed();
    let gated = Arc::new(registry_through(gate));
    let registry = Arc::new(registry());
    let book = add(cover("tally", 1), 1, 5);
    let first = tokio::spawn({
        let book = book.clone();
        async move {
            let outcome = handle::<Tally>(&one, &gated, book).await;
            (outcome, one)
        }
    });
    let second = held
        .while_held(handle::<Tally>(&two, &registry, book))
        .await;
    let (first, one) = first.await.expect("the gated handle ends");
    assert!(
        matches!(second, Ok(Handled::Applied(_))),
        "the handle not held applies it: {:?}",
        second.as_ref().map(Handled::delivery)
    );
    assert!(
        matches!(first, Ok(Handled::Duplicate(..))),
        "the held handle, run again after losing the race, is a duplicate: {:?}",
        first.as_ref().map(Handled::delivery)
    );
    assert_eq!(count(&one, &registry, &cover("tally", 1)).await, 5);
}

// ------------------------------------------------------- round trips

/// What a command costs in round trips to SQLite, MEASURED, not budgeted:
/// the aim is the fewest, with no hard number. The
/// evaluation counted 11 statements a command (S3). The expectation: a
/// command on a stream with history and no policy needs the snapshot
/// read, the events read (whose pages answer the dedup lookup when no
/// snapshot hides them) and the step's one write (`BEGIN IMMEDIATE`, the
/// length check, the inserts, `COMMIT`), whatever
/// the stream's length. Run with `--ignored` to print it; it fails only if
/// a command's cost grows with the stream's length.
#[tokio::test]
#[ignore = "a measurement: run with --ignored to print a command's round trips"]
async fn measure_a_commands_round_trips() {
    let registry = Arc::new(registry());
    let store = open_in_memory().await.unwrap();
    let stream = cover("tally", 1);
    let mut spent = Vec::new();
    for id in 1..=40 {
        let before = store.round_trips();
        handle::<Tally>(&store, &registry, add(stream.clone(), id, 1))
            .await
            .unwrap();
        spent.push(store.round_trips() - before);
    }
    println!(
        "round trips a command: at 1 event {}, at 20 {}, at 40 {}",
        spent[1], spent[19], spent[39]
    );
    assert_eq!(
        spent[19], spent[39],
        "a command's round trips do not grow with its stream"
    );
}

// ------------------------------------------- a caught-up catch-up's cost

/// A projector that is handed books and answers nothing.
struct Quiet;

impl crate::angzarr_router::cpb::ProjectorService for Quiet {
    fn project<'a>(
        &'a self,
        _: &'a crate::angzarr_router::cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<
        'a,
        Result<
            crate::angzarr_router::cpb::ProjectResponse,
            crate::angzarr_router::error::CodedError,
        >,
    > {
        Box::pin(async move { Ok(crate::angzarr_router::cpb::ProjectResponse::default()) })
    }
}

impl crate::toys::Named for Quiet {
    fn name(&self) -> &str {
        "quiet"
    }
}

/// Why: a catch-up that owes every stream nothing (a projector restarted
/// over a settled store) must cost one read per stream, not the stream's
/// head and then its read: its statements over 2N streams are the same
/// fixed few plus one for each stream more, and it hands nothing. A step
/// that looked a stream's head up before reading it paid two or more.
#[tokio::test]
async fn a_caught_up_catch_up_reads_each_stream_once() {
    let registry = Arc::new(registry());
    let store = open_in_memory().await.unwrap();
    let mut spent = Vec::new();
    let mut had = 0u8;
    for streams in [5u8, 10] {
        for n in had..streams {
            handle::<Tally>(
                &store,
                &registry,
                add(cover("tally", u128::from(n) + 1), n + 1, 3),
            )
            .await
            .unwrap();
        }
        had = streams;
        let mut catch_up = crate::CatchUp::new("quiet", &["tally"], Quiet).unwrap();
        let first = catch_up.step(&store, registry.catalog()).await.unwrap();
        assert_eq!(first.handed().len(), usize::from(streams));
        let before = store.round_trips();
        let second = catch_up.step(&store, registry.catalog()).await.unwrap();
        assert!(second.handed().is_empty(), "nothing is owed");
        spent.push(store.round_trips() - before);
    }
    let [five, ten] = spent[..] else {
        unreachable!()
    };
    assert_eq!(ten - five, 5, "one read for each stream more: {spent:?}");
}

// ------------------------------------------------------ a start's cost

/// A start's cost does not grow with the store (decision 14.166: an
/// application over about 740,000 events outlasted its supervisor's start
/// limit): over 0, 20 and 40 streams owing nothing, `resume` spends the
/// same round trips, for it lists no stream and reads no event, only the
/// outbox entries a crash left unsent.
#[tokio::test]
async fn a_starts_round_trips_do_not_grow_with_the_store() {
    let mut registry = toys::registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let store = open_in_memory().await.unwrap();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let mut spent = Vec::new();
    let mut had = 0u128;
    for streams in [0u128, 20, 40] {
        for n in had..streams {
            let account = cover("account", n + 1);
            for (id, cmd) in [(1, AccountCmd::Open), (2, AccountCmd::Deposit(1))] {
                let book = toys::command(account.clone(), cmd.to_any()).id(n * 10 + id);
                kernel
                    .handle::<toys::Account, _>(&store, book, &sampled(10))
                    .await
                    .unwrap();
            }
        }
        had = streams;
        let before = store.round_trips();
        let resumed = kernel.resume(&store, &sampled(20)).await.unwrap();
        assert!(resumed.books().is_empty(), "settled: nothing owed");
        spent.push(store.round_trips() - before);
    }
    let [none, twenty, forty] = spent[..] else {
        unreachable!()
    };
    assert_eq!((none, none), (twenty, forty), "{spent:?}");
}

/// The behind diagnostic's cost is per stream, never per event (decision
/// 14.166): over 20 and 40 streams of the same length its round trips
/// grow with the streams alone, and doubling every stream's events
/// changes nothing.
#[tokio::test]
async fn the_behind_diagnostics_round_trips_grow_with_its_streams_not_their_events() {
    let mut registry = toys::registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let plain = Arc::new(toys::registry());
    let store = open_in_memory().await.unwrap();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let behind = async |store: &SqliteStore| {
        let before = store.round_trips();
        let answered = kernel.behind_streams(store, "bookkeeping", None).await;
        (answered.unwrap().len(), store.round_trips() - before)
    };
    let opened = async |from: u128, to: u128| {
        for n in from..to {
            let book = toys::command(cover("account", n + 1), AccountCmd::Open.to_any()).id(1);
            handle::<toys::Account>(&store, &plain, book).await.unwrap();
        }
    };
    opened(0, 20).await;
    let (twenty, at_twenty) = behind(&store).await;
    opened(20, 40).await;
    let (forty, at_forty) = behind(&store).await;
    for n in 0..40u128 {
        let book = toys::command(cover("account", n + 1), AccountCmd::Deposit(1).to_any()).id(2);
        handle::<toys::Account>(&store, &plain, book).await.unwrap();
    }
    let (longer, at_longer) = behind(&store).await;
    assert_eq!((twenty, forty, longer), (20, 40, 40));
    assert!(at_forty > at_twenty, "per stream: {at_twenty}, {at_forty}");
    assert_eq!(at_longer, at_forty, "never per event");
}

#[cfg(feature = "purge")]
/// A purged stream is resumed like any: its tombstone is no event a policy
/// is called for, and every position stays where it was.
#[tokio::test]
async fn a_resume_over_a_purged_stream_calls_no_policy_and_keeps_every_position() {
    use crate::Purge;
    let mut registry = toys::registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let store = open_in_memory().await.unwrap();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let [kept, purged] = [cover("account", 1), cover("account", 2)];
    for (n, account) in [&kept, &purged].into_iter().enumerate() {
        for (id, cmd) in [(1, AccountCmd::Open), (2, AccountCmd::Deposit(1))] {
            let book = toys::command(account.clone(), cmd.to_any()).id(n as u128 * 10 + id);
            kernel
                .handle::<toys::Account, _>(&store, book, &sampled(10))
                .await
                .unwrap();
        }
    }
    let head = pages(&store, &purged).await.len() as u64;
    store
        .purge(StreamRef::try_from(&purged).unwrap(), head)
        .await
        .unwrap();
    let recorded = kernel.resume(&store, &sampled(20)).await.unwrap();
    assert!(recorded.steps().is_empty(), "nothing owed");
    for stream in [&kept, &purged] {
        let key = PositionKey {
            handler: "bookkeeping",
            stream: StreamRef::try_from(stream).unwrap(),
        };
        assert_eq!(store.position(key).await.map(|at| at.next), Ok(2));
    }
}

/// A timer that never fires: the bus is woken by nothing but its start.
#[cfg(feature = "purge")]
struct Idle;

#[cfg(feature = "purge")]
impl crate::Time for Idle {
    fn sleep(
        &self,
        _: Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(std::future::pending())
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::EPOCH
    }
}

#[cfg(feature = "purge")]
/// Why: a projector registered after a purge, nothing written since, has
/// only the tombstone to be handed; every event below it is deleted. On the
/// SQLite store as on memory that is no miss (bus-interface.md section 7):
/// a drain to the heads hands the tombstone and ends, rather than holding
/// it as missing until it is dead-lettered and never reaching the head.
#[tokio::test]
async fn a_projector_new_to_a_purged_stream_with_nothing_since_drains_past_its_tombstone() {
    use crate::Purge;
    use angzarr_bus::Bus as _;
    let registry = Arc::new(toys::registry());
    let store = open_in_memory().await.unwrap();
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let purged = cover("account", 1);
    for (id, cmd) in [(1, AccountCmd::Open), (2, AccountCmd::Deposit(1))] {
        let book = toys::command(purged.clone(), cmd.to_any()).id(id);
        kernel
            .handle::<toys::Account, _>(&store, book, &sampled(10))
            .await
            .unwrap();
    }
    let stream = StreamRef::try_from(&purged).unwrap();
    store.purge(stream, 2).await.unwrap();
    let host = crate::Host::new(
        &store,
        &kernel,
        &Idle,
        Duration::from_secs(3600),
        angzarr_bus::Following::FullScan,
    );
    let mut bus = crate::Bus::new(host);
    let credit = angzarr_bus::Credit::new(std::num::NonZeroUsize::MIN);
    let quiet = crate::toys::held(Quiet);
    let scope = angzarr_bus::Scope::aggregate("account");
    let subscription = angzarr_bus::Subscription::projector(scope.clone(), credit, quiet);
    assert!(bus.subscribe(subscription).is_ok());
    let standing = bus.standing();
    let (stop, watching) =
        angzarr_bus::contract::drain_to_heads(&store, &standing, &[("quiet", &scope)])
            .await
            .unwrap();
    let served = angzarr_bus::contract::Tally::new();
    let serving = tokio::time::timeout(
        Duration::from_secs(20),
        bus.serve(stop, served.and(watching)),
    );
    serving.await.expect("the drain ended").unwrap();
    assert_eq!(served.handled(), 1, "the tombstone");
    assert!(served.failures().is_empty(), "no miss");
    let key = PositionKey {
        handler: "quiet",
        stream,
    };
    assert_eq!(
        store.position(key).await.map(|at| at.next),
        Ok(3),
        "past the tombstone"
    );
}

/// A store over connections the store crate's `connect` made to the file
/// at `path`, as a host opens one to write.
async fn open(path: &Path) -> Result<Arc<SqliteStore>, StoreError> {
    Ok(Arc::new(SqliteStore::over(
        angzarr_store_sqlite::connect::to_write(path, &Default::default()).await?,
    )))
}

/// A store over a database in memory's one connection.
async fn open_in_memory() -> Result<Arc<SqliteStore>, StoreError> {
    Ok(Arc::new(SqliteStore::over(
        angzarr_store_sqlite::connect::in_memory(&Default::default()).await?,
    )))
}
