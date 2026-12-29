//! Handlers that go on running while a step waits, stops them or starts them
//! again: the App over a store in memory, which counts what is read of its
//! streams and tells its handlers of a commit only as the scenario has it.

use angzarr_embedded::SignedDuration;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::{Backoff, CommitSignal, Timestamp, Touched};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::v1::{event_page, CommandBook, Cover, EventPage};
use angzarr_embedded::OnRetryable;
use angzarr_embedded_host::report::Report;
use angzarr_embedded_host::{App, TokioSpawn};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;

use crate::tests::answer::status;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::catch_up::{mark, Yielding};
use crate::tests::clock::ManualClock;
use crate::tests::handler_failure::gives;
use crate::tests::hold::Hold;
use crate::tests::hosted::{runtime, until, SAFETY_NET};
use crate::tests::policies::of_its_rows_kind;
use crate::tests::policy::{internal, locked};
use crate::tests::processed::Midway;
use crate::tests::projecting::{event_names, inline_named, run_inline, Pace};
use crate::tests::world::Coordinator;

/// The App of a scenario whose handlers run on tasks, and what its steps say of
/// them.
#[derive(Default)]
pub(crate) struct OnTasks {
    running: Option<Running>,
    /// What each handler hangs on, if one does.
    hold: Option<Arc<Hold>>,
    /// The handler the scenario speaks of.
    name: String,
    /// The stream it speaks of.
    stream: Option<Cover>,
    /// The events that the handler had been given of it before the step that
    /// tells of more.
    before: usize,
    /// What the App's clock reads as it starts, since the epoch.
    reads: Duration,
    /// The handler that its host gives a start time, and that.
    pub(crate) start_time: Option<(String, Timestamp)>,
    /// The first event of it that the handler had not handled.
    from: u64,
}

struct Running {
    runtime: tokio::runtime::Runtime,
    app: Arc<App<Arc<Yielding>>>,
    clock: Arc<ManualClock>,
    store: Arc<Yielding>,
    /// What tells the handlers of a commit, where the store's own does not.
    told: Option<CommitSignal>,
}

impl Drop for OnTasks {
    fn drop(&mut self) {
        // A thread that hangs keeps the runtime from its end.
        if let Some(hold) = self.hold.take() {
            hold.let_go();
        }
    }
}

/// Who tells the handlers of what is committed.
#[derive(Clone, Copy, PartialEq)]
enum Told {
    /// The store, as an application's does.
    ByCommits,
    /// The scenario's steps alone ([`arrives`]).
    BySteps,
}

/// The bytes of events that wait for one handler in memory, as angzarr-bus's
/// `event_hub` says it.
const HELD: usize = 1 << 20;

/// Longer than any scenario moves the time.
const NEVER: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2295
    given(
        r#"^the (projector|policy|reactor) "(\w+)" of aggregate "order" has handled the events of order "([\w-]+)" up to sequence (\d+)$"#,
        |w, c| {
            follows(w, c.text(0), c.text(1));
            let next = c.arg::<u64>(3) + 1;
            let order = w.cover("order", c.text(2));
            w.write(&order, &vec!["Happened"; next as usize]);
            mark(w, c.text(1), c.text(2), next);
            w.apps.on_tasks.stream = Some(order);
            starts(w, Told::BySteps);
            done()
        },
    ),
    when(r"^<what arrives>$", |w, _| {
        match &*w.row["what arrives"].clone() {
            "the event at sequence 5 arrives" => arrives(w, 5),
            "the event at sequence 5 arrives, and those at 6 and 7 while it is still busy with it" => {
                arrives_while_busy(w);
                goes_on(w);
            }
            "the event at sequence 7 arrives, those at 5 and 6 never having come" => {
                let order = the_stream(w);
                w.write(&order, &["Happened", "Happened"]);
                arrives(w, 7);
            }
            "the event at sequence 4 arrives once more" => arrives(w, 4),
            other => panic!("no such arrival: {other}"),
        }
        quiet(w);
        done()
    }),
    then(
        r"^it is given (nothing|the events? at .+), each once and in that order$",
        |w, c| {
            assert_eq!(given_since(w), sequences_in(c.text(0)));
            done()
        },
    ),
    then(
        r"^(nothing|the events at sequences .+ alone) (?:was|were) read from the event store$",
        |w, c| {
            assert_eq!(read(w), sequences_in(c.text(0)));
            done()
        },
    ),
    // C-2296
    given(
        r#"^the events at sequences 6 and 7 of it arrived while the (?:projector|policy|reactor) "(\w+)" was busy with the one at 5, which then failed for good and is a dead letter$"#,
        |w, c| {
            fails_with(w, c.text(0), Some(internal("LEDGER_MISMATCH")));
            arrives_while_busy(w);
            goes_on(w);
            quiet(w);
            let letters = w.letters();
            let held: Vec<u64> = (letters.iter())
                .filter(|one| one.stream == the_stream(w))
                .map(|one| one.event.plain_sequence())
                .collect();
            assert_eq!((held, given_since(w)), (vec![5], vec![5]));
            done()
        },
    ),
    when(
        r#"^the (?:projector|policy|reactor) "(\w+)" can handle it, and the event at sequence 8 arrives$"#,
        |w, c| {
            fails_with(w, c.text(0), None);
            forgets(w);
            arrives(w, 8);
            quiet(w);
            done()
        },
    ),
    // C-2297
    given(
        r#"^a projector "(\w+)" is busy with an event of order "([\w-]+)" that <event bus> brought it$"#,
        |w, c| {
            w.holds_for("event bus", "the in-process bus");
            follows(w, "projector", c.text(0));
            w.apps.on_tasks.stream = Some(w.cover("order", c.text(1)));
            starts(w, Told::BySteps);
            hangs(w);
            arrives(w, 0);
            the_hold(w).blocks(1);
            done()
        },
    ),
    given(
        r"^more events of that order arrive meanwhile than that bus may hold in memory$",
        |w, _| {
            for sequence in 1..=OTHERS {
                let order = the_stream(w);
                let page = large(w, &order);
                w.append_pages(&order, &[page]);
                arrives(w, sequence);
            }
            are_taken(w);
            done()
        },
    ),
    when(r#"^"(\w+)" is done with the first$"#, |w, _| {
        assert_eq!(given_since(w), [0]);
        forgets(w);
        goes_on(w);
        quiet(w);
        done()
    }),
    then(
        r"^it is given all the others, each once and in sequence order$",
        |w, _| {
            assert_eq!(given_since(w), (1..=OTHERS).collect::<Vec<_>>());
            done()
        },
    ),
    then(
        r"^only those that the bus did not hold were read from the event store$",
        |w, _| {
            let held = (HELD / LARGE) as u64;
            assert_eq!(read(w), (held + 1..=OTHERS).collect::<Vec<_>>());
            done()
        },
    ),
    // C-1478
    given(
        r#"^"(\w+)", fed over <event bus>, is behind on order "([\w-]+)", all of whose events were recorded before "\w+" was added$"#,
        |w, c| {
            w.holds_for("event bus", "the in-process bus");
            w.caught.inline = true;
            w.apps.on_tasks.name = c.arg(0);
            let order = w.cover("order", c.text(1));
            assert!(!w.pages(&order).is_empty());
            assert_eq!(w.position(c.text(0), &order), 0);
            done()
        },
    ),
    given(
        r#"^it failed on order "([\w-]+)" and left a dead letter, with no later event behind it, and its cause has passed$"#,
        |w, c| {
            let name = w.apps.on_tasks.name.clone();
            let order = w.cover("order", c.text(0));
            let cause = Some(internal("LEDGER_MISMATCH"));
            *locked(&w.projectors[&name].down) = cause;
            records(w, &order, "Happened");
            quiet(w);
            assert_eq!(w.letters().len(), 1);
            *locked(&w.projectors[&name].down) = None;
            done()
        },
    ),
    given(
        r#"^a crash cut off its work on order "([\w-]+)"$"#,
        |w, c| {
            let name = w.apps.on_tasks.name.clone();
            let midway = Arc::<Midway>::default();
            *locked(&w.projectors[&name].pauses) = Some(Arc::clone(&midway));
            let order = w.cover("order", c.text(0));
            records(w, &order, "Happened");
            block_on(w, "it is at work", midway.reached.notified());
            crash(w);
            done()
        },
    ),
    when(r"^the coordinator starts again$", |w, _| {
        let name = w.apps.on_tasks.name.clone();
        if name.is_empty() {
            starts_again(w);
            return done();
        }
        locked(&w.projectors[&name].books).clear();
        starts(w, Told::ByCommits);
        quiet(w);
        done()
    }),
    then(
        r#"^"(\w+)" is handed what it had not handled of order "([\w-]+)", with no further event of it, and nothing of the other two$"#,
        |w, c| {
            let order = w.cover("order", c.text(1));
            let books = locked(&w.projectors[c.text(0)].books).clone();
            let handed: Vec<_> = (books.iter())
                .flat_map(|book| {
                    book.pages
                        .iter()
                        .map(|page| (&book.cover, page.plain_sequence()))
                })
                .collect();
            assert_eq!(handed, [(&Some(order), 0)]);
            done()
        },
    ),
    then(r"^the start listed no stream$", |w, _| {
        let store = &w.apps.on_tasks.running().store;
        assert_eq!(store.listed.load(Ordering::SeqCst), 0);
        done()
    }),
    // C-1479
    given(
        r#"^"(\w+)", fed over <event bus>, has processed (?:the events at sequences 0 to (\d+)|nothing) of order "([\w-]+)"$"#,
        |w, c| {
            w.holds_for("event bus", "the in-process bus");
            w.caught.inline = true;
            let from = match c.text(1) {
                "" => 0,
                last => last.parse::<u64>().expect("a sequence") + 1,
            };
            if from > 0 {
                mark(w, c.text(0), c.text(2), from);
            }
            let stream = Some(w.cover("order", c.text(2)));
            let tasks = &mut w.apps.on_tasks;
            (tasks.name, tasks.stream, tasks.from) = (c.arg(0), stream, from);
            done()
        },
    ),
    given(
        r"^it was added after all of the events were committed$",
        |w, _| {
            let name = w.apps.on_tasks.name.clone();
            assert_eq!(w.position(&name, &the_stream(w)), 0);
            done()
        },
    ),
    when(
        r#"^the coordinator starts again, and (?:the operator asks for "(\w+)" to be caught up on it|the event at sequence \d+ of it is committed here)$"#,
        |w, c| {
            starts(w, Told::ByCommits);
            quiet(w);
            assert_eq!(
                given_since(w),
                [0_u64; 0],
                "nothing waits for a handler that was not there"
            );
            match c.text(0) {
                "" => {
                    let order = the_stream(w);
                    records(w, &order, "Happened");
                }
                name => asks_to_catch_up(w, name),
            }
            quiet(w);
            done()
        },
    ),
    then(
        r#"^"\w+" is handed every event of it that it had not handled, each once, in sequence order$"#,
        |w, _| {
            let head = w.pages(&the_stream(w)).len() as u64;
            let from = w.apps.on_tasks.from;
            assert_eq!(given_since(w), (from..head).collect::<Vec<_>>());
            done()
        },
    ),
    // C-1477
    given(
        r#"^the (projector|policy|reactor) "(\w+)" of aggregate "order" has handled the events at sequences 0 to 2 of order "([\w-]+)"$"#,
        |w, c| {
            is_run(w, c.text(0), c.text(1));
            let order = w.cover("order", c.text(2));
            w.apps.on_tasks.stream = Some(order.clone());
            for event in &EVENTS[..3] {
                records(w, &order, event);
            }
            quiet(w);
            assert_eq!(given_since(w), [0, 1, 2]);
            done()
        },
    ),
    given(
        r"^it failed on the event at sequence 3 with its own code (\w+), (which may pass|a permanent failure), and a dead letter was saved$",
        |w, c| {
            let name = w.apps.on_tasks.name.clone();
            let mut why = internal(c.text(0));
            if c.text(1) == "which may pass" {
                why.code = status("UNAVAILABLE");
            }
            fails_with(w, &name, Some(why));
            let order = the_stream(w);
            records(w, &order, EVENTS[3]);
            quiet(w);
            holds_the_third(w, c.text(0));
            done()
        },
    ),
    when(r"^the coordinator crashes and restarts$", |w, _| {
        crash(w);
        forgets(w);
        starts(w, Told::ByCommits);
        quiet(w);
        done()
    }),
    then(
        r#"^the \w+ "\w+" is handed nothing of that order, and the dead letter still holds the event and its reason (\w+)$"#,
        |w, c| {
            assert_eq!(given_since(w), [0_u64; 0]);
            holds_the_third(w, c.text(0));
            done()
        },
    ),
    when(
        r#"^the \w+ "(\w+)" can handle it, and that order records an event at sequence 4$"#,
        |w, c| {
            fails_with(w, c.text(0), None);
            let order = the_stream(w);
            records(w, &order, EVENTS[4]);
            quiet(w);
            done()
        },
    ),
    then(
        r#"^the \w+ "\w+" is handed the events at sequences 3 and 4 of it, in that order, and the dead letter has left the DLQ$"#,
        |w, _| {
            assert_eq!(given_since(w), [3, 4]);
            assert_eq!(of_the_stream(w).len(), 0);
            done()
        },
    ),
    // C-1715
    given(
        r#"^a projector "(\w+)" of aggregate "order", running <logic runs>, whose logic ends that process at the OrderPlaced event of order "([\w-]+)"$"#,
        |w, c| {
            w.holds_for("logic runs", "in the application's own process");
            is_run(w, "projector", c.text(0));
            w.apps.on_tasks.stream = Some(w.cover("order", c.text(1)));
            done()
        },
    ),
    when(
        r#"^order "[\w-]+" records OrderPlaced, and the application is started again twice, the order recording nothing more$"#,
        |w, _| {
            ends_the_process_at(w, Some("OrderPlaced"));
            ends_the_process_at(w, None);
            ends_the_process_at(w, None);
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed OrderPlaced after the event and at each start, the application ends each time, and no dead letter is written$"#,
        |w, c| {
            let handed = inline_named(w, c.text(0)).map(|one| locked(&one.handed).clone());
            let placed = (the_stream(w), "OrderPlaced".to_string());
            assert_eq!(handed, Some(vec![placed; 3]));
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    when(r"^a corrected release is started$", |w, _| {
        starts(w, Told::ByCommits);
        quiet(w);
        done()
    }),
    then(
        r#"^"(\w+)" projects OrderPlaced once, and the application goes on$"#,
        |w, c| {
            let order = the_stream(w);
            let projected = |w: &Coordinator| {
                inline_named(w, c.text(0)).map(|one| locked(&one.projected).clone())
            };
            let placed = (order.clone(), "OrderPlaced".to_string());
            assert_eq!(projected(w), Some(vec![placed.clone()]));
            records(w, &order, "OrderConfirmed");
            quiet(w);
            let confirmed = (order, "OrderConfirmed".to_string());
            assert_eq!(projected(w), Some(vec![placed, confirmed]));
            done()
        },
    ),
    // C-1474
    given(r"^the application's event bus is <event bus>$", |w, _| {
        w.holds_for("event bus", "the in-process bus");
        done()
    }),
    given(
        r#"^neither "(\w+)" nor "(\w+)" can finish its work on any OrderCreated event$"#,
        |w, c| {
            w.caught.inline = true;
            w.apps.on_tasks.hold = Some(Arc::default());
            let hold = the_hold(w);
            let projector = &w.projectors[c.text(0)];
            *locked(&projector.hangs) = Some(Arc::clone(&hold));
            let policy = w.policies.iter().find(|def| def.name == c.text(1));
            locked(&policy.expect("the policy").script).hangs = Some(hold);
            done()
        },
    ),
    then(
        r#"^it was returned before either "(\w+)" or "(\w+)" had finished$"#,
        |w, c| {
            // Both are at it still, after the answer.
            the_hold(w).blocks(2);
            let order = w.order();
            assert_eq!([0, 1].map(|one| w.position(c.text(one), &order)), [0, 0]);
            done()
        },
    ),
];

/// What the events of C-1477's order are called, each by its sequence.
const EVENTS: [&str; 5] = [
    "OrderPlaced",
    "ItemAdded",
    "ItemRemoved",
    "OrderConfirmed",
    "OrderShipped",
];

/// How many events come while the projector of C-2297 is busy, and how large
/// each is: more of them than [`HELD`] has room for.
const OTHERS: u64 = 5;
const LARGE: usize = 300 << 10;

impl OnTasks {
    /// Whether the scenario's handlers run here.
    pub(crate) fn is_used(&self) -> bool {
        self.hold.is_some()
    }

    fn running(&self) -> &Running {
        self.running.as_ref().expect("the App runs")
    }
}

/// The steps speak of `stream` from here on.
pub(crate) fn speaks_of(w: &mut Coordinator, stream: &Cover) {
    w.apps.on_tasks.stream = Some(stream.clone());
}

fn the_stream(w: &Coordinator) -> Cover {
    w.apps
        .on_tasks
        .stream
        .clone()
        .expect("the stream spoken of")
}

fn the_hold(w: &Coordinator) -> Arc<Hold> {
    Arc::clone(w.apps.on_tasks.hold.as_ref().expect("a handler hangs"))
}

/// The handler `name`, whose books are kept whole.
pub(crate) fn follows(w: &mut Coordinator, kind: &str, name: &str) {
    crate::tests::deletes::follows(w, kind, name);
    w.apps.on_tasks.name = name.to_string();
}

/// The handler `name`, known by the names of the events that it is handed.
pub(crate) fn is_run(w: &mut Coordinator, kind: &str, name: &str) {
    match kind {
        "projector" => drop(run_inline(w, name, "order").clone()),
        _ => {
            w.policy(name, "order", "inventory");
            of_its_rows_kind(w);
        }
    }
    w.apps.on_tasks.name = name.to_string();
}

/// `name` fails so on every event of the stream; on none, with none.
pub(crate) fn fails_with(w: &mut Coordinator, name: &str, why: Option<CodedError>) {
    let stream = the_stream(w);
    if let Some(projector) = inline_named(w, name) {
        return projector.sticks_on(&stream, why);
    }
    if let Some(projected) = w.projectors.get(name) {
        *locked(&projected.down) = why;
        return;
    }
    let script = w.policy(name, "order", "inventory");
    locked(&script).stuck = why.map(|why| (stream, why)).into_iter().collect();
}

/// The App started on the world's components and what its store holds.
fn starts(w: &mut Coordinator, told: Told) {
    for event in EVENTS.iter().chain(&["Happened"]) {
        w.business("order").sent(&format!("Record{event}"));
    }
    starts_as_it_is(w, told);
}

/// [`starts`], told by its store, with every handler that the scenario has.
pub(crate) fn starts_by_commits(w: &mut Coordinator) {
    w.caught.inline = true;
    starts(w, Told::ByCommits);
}

/// The program started again on what its store holds, on whichever application the
/// scenario runs, and all done that it finds to do: nobody records anything, or
/// asks for anything.
pub(crate) fn starts_again(w: &mut Coordinator) {
    if w.hosted.is_some() {
        w.started();
        w.settled();
        return;
    }
    w.caught.inline = true;
    starts_as_it_is(w, Told::ByCommits);
    quiet(w);
    crash(w);
}

/// The clock of the App that runs: it stands until a step moves it.
pub(crate) fn clock(w: &Coordinator) -> Arc<ManualClock> {
    Arc::clone(&w.apps.on_tasks.running().clock)
}

/// The clock of the App reads `at`, since the epoch: now, or once it starts. No wait of
/// the App's is over by it.
pub(crate) fn says(w: &mut Coordinator, at: Duration) {
    w.apps.on_tasks.reads = at;
    if w.apps.on_tasks.running.is_some() {
        let clock = clock(w);
        clock.set_ahead(at - clock.elapsed());
    }
}

/// The App that runs, and its store.
pub(crate) fn app(w: &Coordinator) -> Arc<App<Arc<Yielding>>> {
    Arc::clone(&w.apps.on_tasks.running().app)
}

pub(crate) fn store(w: &Coordinator) -> &Yielding {
    &w.apps.on_tasks.running().store
}

fn starts_as_it_is(w: &mut Coordinator, told: Told) {
    w.begin();
    let told = (told == Told::BySteps).then(CommitSignal::new);
    let mut store = Yielding::over(&w.store);
    store.told.clone_from(&told);
    let store = Arc::new(store);
    let runtime = runtime(4, Some(&w.listener()));
    // Its time stands, or a step moves it: no limit passes, and a try waits for
    // nothing.
    let retry = OnRetryable {
        backoff: Backoff {
            initial: SignedDuration::ZERO,
            max: SignedDuration::ZERO,
            ..w.retry.backoff
        },
        ..w.retry
    };
    let clock = ManualClock::new();
    clock.set_ahead(w.apps.on_tasks.reads);
    let reported = Arc::clone(&w.told);
    let builder = App::builder(Arc::clone(&store), w.registry(), Arc::clone(&clock))
        .on_retryable(retry)
        .logic_within(NEVER)
        .metrics(w.metrics.clone())
        .on_serve_report(move |report: &Report<'_>| {
            let Report::Served { report, .. } = report;
            reported(report);
        })
        .spawn_on(Arc::new(TokioSpawn::new(runtime.handle().clone())));
    let builder = match w.apps.on_tasks.start_time.clone() {
        Some((name, start)) => builder.component_handles_from(name, start),
        None => builder,
    };
    let app = runtime.block_on(builder.start());
    let app = Arc::new(app.expect("the App starts"));
    w.apps.on_tasks.running = Some(Running {
        runtime,
        app,
        clock,
        store,
        told,
    });
}

/// The process ends, with no stop.
pub(crate) fn crash(w: &mut Coordinator) {
    let running = w.apps.on_tasks.running.take().expect("the App runs");
    running.runtime.shutdown_timeout(SAFETY_NET);
}

/// `work` on the App's runtime, ended.
pub(crate) fn block_on<T>(
    w: &Coordinator,
    what: &str,
    work: impl std::future::Future<Output = T>,
) -> T {
    let runtime = &w.apps.on_tasks.running().runtime;
    let net = async { tokio::time::timeout(SAFETY_NET, work).await };
    (runtime.block_on(net)).unwrap_or_else(|_| panic!("never ended: {what}"))
}

/// Every handler has done what it was told of.
pub(crate) fn quiet(w: &Coordinator) {
    let app = Arc::clone(&w.apps.on_tasks.running().app);
    block_on(w, "the handlers' work", app.quiet());
}

/// `event` recorded on `order` by a command that the App, started if it does not
/// run, handles.
pub(crate) fn records(w: &mut Coordinator, order: &Cover, event: &str) {
    let book = w.command(order, &format!("Record{event}"));
    handles(w, book);
    let answer = w.answer();
    assert_eq!(answer.delivery(), Some("APPLIED"), "{answer:?}");
}

/// `book` sent to the App, and kept with its answer, whatever its handlers do.
pub(crate) fn handles(w: &mut Coordinator, book: CommandBook) {
    if w.apps.on_tasks.running.is_none() {
        starts(w, Told::ByCommits);
    }
    let app = Arc::clone(&w.apps.on_tasks.running().app);
    let called = app.handle(book.clone());
    let answer = block_on(w, "the call", called);
    w.handled.push((book.into(), answer));
}

/// The operator asks for `name` to be caught up on the stream, and is told that
/// it was.
fn asks_to_catch_up(w: &Coordinator, name: &str) {
    let app = Arc::clone(&w.apps.on_tasks.running().app);
    let scope = Scope::Stream(the_stream(w));
    block_on(w, "the catch-up", async {
        let mut caught = (app.catch_up(&(), name, scope).await).expect("answered");
        while let Some(one) = caught.next().await {
            assert!(one.is_ok(), "{one:?}");
        }
    });
}

/// The event at `sequence` of the stream arrives for its handlers, recorded now
/// if it was not.
fn arrives(w: &mut Coordinator, sequence: u64) {
    let stream = the_stream(w);
    if w.pages(&stream).len() as u64 == sequence {
        w.write(&stream, &["Happened"]);
    }
    let page = w.pages(&stream)[sequence as usize].clone();
    tells(w, stream, page);
}

fn tells(w: &Coordinator, stream: Cover, page: EventPage) {
    let told = w.apps.on_tasks.running().told.as_ref();
    told.expect("the steps tell")
        .wrote(&[Touched::wrote(stream, &[page])]);
}

/// The handler hangs at every event, until it [`goes_on`].
fn hangs(w: &mut Coordinator) {
    let hold = Arc::<Hold>::default();
    w.apps.on_tasks.hold = Some(Arc::clone(&hold));
    let name = &w.apps.on_tasks.name;
    if let Some(projected) = w.projectors.get(name) {
        *locked(&projected.hangs) = Some(hold);
        return;
    }
    let policy = w.policies.iter().find(|def| def.name == *name);
    locked(&policy.expect("the handler").script).hangs = Some(hold);
}

fn goes_on(w: &Coordinator) {
    the_hold(w).let_go();
}

/// The event at 5 arrives, and those at 6 and 7 while the handler hangs at it.
fn arrives_while_busy(w: &mut Coordinator) {
    hangs(w);
    arrives(w, 5);
    the_hold(w).blocks(1);
    arrives(w, 6);
    arrives(w, 7);
    are_taken(w);
}

/// Every event that arrived is in the handler's hands or waits for it: one of
/// another order arrives last, and once the handler is at that one too, the bus
/// has taken in all that came before.
fn are_taken(w: &mut Coordinator) {
    let other = w.cover("order", "order-of-another");
    w.write(&other, &["Happened"]);
    let page = w.pages(&other)[0].clone();
    tells(w, other, page);
    the_hold(w).blocks(2);
}

/// An event as large as [`LARGE`], next on `order`.
fn large(w: &mut Coordinator, order: &Cover) -> EventPage {
    let sequence = w.pages(order).len();
    w.write(&w.cover("order", "order-of-a-pattern"), &["Happened"]);
    let mut page = w.pages(&w.cover("order", "order-of-a-pattern"))[0].clone();
    page.sequence = Some(angzarr_embedded::v1::Sequence::at(sequence as u64));
    if let Some(event_page::Body::Event(event)) = &mut page.body {
        event.value = vec![0; LARGE].into();
    }
    page
}

/// The sequences of the stream's events that the handler was given, in order,
/// by the names of its events where that is all it keeps.
fn given_all(w: &Coordinator) -> Vec<u64> {
    let (name, stream) = (&w.apps.on_tasks.name, the_stream(w));
    let Some(projector) = inline_named(w, name) else {
        let books = crate::tests::processed::handed(w, name, &stream);
        let pages = books.iter().flat_map(|book| &book.pages);
        return pages.map(EventPage::plain_sequence).collect();
    };
    let recorded = event_names(&angzarr_embedded::v1::EventBook {
        pages: w.pages(&stream),
        ..Default::default()
    });
    let at = |event: &String| recorded.iter().position(|one| one == event);
    (locked(&projector.handed).iter())
        .filter(|(of, _)| *of == stream)
        .map(|(_, event)| at(event).expect("an event of the stream") as u64)
        .collect()
}

/// [`given_all`], but for what it was given before [`forgets`].
pub(crate) fn given_since(w: &Coordinator) -> Vec<u64> {
    given_all(w).split_off(w.apps.on_tasks.before)
}

/// What the handler was given so far, and what was read, is not asked of again.
pub(crate) fn forgets(w: &mut Coordinator) {
    w.apps.on_tasks.before = given_all(w).len();
    if let Some(running) = &w.apps.on_tasks.running {
        locked(&running.store.read).clear();
    }
}

/// The sequences of the stream's events that were read from the store, in order.
fn read(w: &Coordinator) -> Vec<u64> {
    let stream = the_stream(w);
    let store = &w.apps.on_tasks.running().store;
    (locked(&store.read).iter())
        .filter(|(of, _)| *of == stream)
        .map(|(_, sequence)| *sequence)
        .collect()
}

/// The sequences that a step names; none, of "nothing".
pub(crate) fn sequences_in(text: &str) -> Vec<u64> {
    text.split(|c: char| !c.is_ascii_digit())
        .filter_map(|number| number.parse().ok())
        .collect()
}

/// The dead letters on the stream.
pub(crate) fn of_the_stream(w: &Coordinator) -> Vec<angzarr_embedded::Letter> {
    let mut letters = w.letters();
    letters.retain(|one| one.stream == the_stream(w));
    letters
}

/// One dead letter holds the event at sequence 3 of the stream, for `code`.
fn holds_the_third(w: &Coordinator, code: &str) {
    let letters = of_the_stream(w);
    let [letter] = &letters[..] else {
        panic!("one: {letters:?}");
    };
    assert_eq!(letter.event.plain_sequence(), 3);
    assert_eq!(letter.handler, w.apps.on_tasks.name);
    assert!(gives(letter, code), "{letter:?}");
}

/// The process started, `event` recorded, if one is, and the process ended by the
/// projector's logic, which gets no further than the event it ends it at.
fn ends_the_process_at(w: &mut Coordinator, event: Option<&str>) {
    let name = w.apps.on_tasks.name.clone();
    let order = the_stream(w);
    let projector = inline_named(w, &name).expect("the projector").clone();
    projector.paced(Some(order.clone()), Pace::hangs());
    match event {
        Some(event) => records(w, &order, event),
        None => starts(w, Told::ByCommits),
    }
    until("its logic is at an event", || {
        projector.in_hand.load(Ordering::SeqCst) == 1
    });
    crash(w);
    locked(&projector.paces).clear();
}
