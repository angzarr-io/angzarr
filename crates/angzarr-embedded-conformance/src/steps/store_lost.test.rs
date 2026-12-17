//! A store lost for good while a bus-served projector is handed an event
//! (runtime_health.feature, C-1193; decision 14.164, angzarr-project's
//! `health.md` section 5): angzarr-embedded-host's `App` hosting the bus
//! over the scenario's store, made to fail through angzarr-ports'
//! `FaultyStore`, then an App over the store again, the restart.

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{Credit, Scope, Subscription};
use angzarr_embedded::angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_embedded::angzarr_ports::{Cause, Changes, CommitNotify};
use angzarr_embedded::angzarr_router::cpb::{ProjectRequest, ProjectResponse};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::router::{DynProjectorHandler, ProjectorHandler};
use angzarr_embedded::v1::{Cover, RuntimeCondition};
use angzarr_embedded::{DeadLetterLog, DeadLetterStore, StoreError, StreamRef};
use angzarr_embedded_host::{App, TokioSpawn};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" that is served$"#,
        |w, c| {
            served_projector(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    when(
        r#"^the store's connection is lost for good while "(\w+)" is handed an event$"#,
        |w, c| Box::pin(async move { lost_while_handed(w, c.arg(0)).await }),
    ),
    then(r"^no dead letter is kept for that event$", |w, _| {
        no_letter(w);
        done()
    }),
    then(
        r"^the event is handed again once the runtime has restarted$",
        |w, _| {
            handed_again(w);
            done()
        },
    ),
];

/// The bus-served projector the scenario names, and the event it is
/// handed.
#[derive(Default)]
pub(crate) struct Lost {
    /// Its name and source aggregate.
    projector: Option<(String, String)>,
    /// The stream of the event it was handed when the store was lost.
    stream: Option<Cover>,
}

/// A projector keeping the stream and sequence of every event it is
/// handed.
#[derive(Clone)]
struct Handed {
    name: String,
    handed: Arc<Mutex<Vec<(Cover, u64)>>>,
}

impl Handed {
    fn new(name: &str) -> Handed {
        Handed {
            name: name.to_string(),
            handed: Arc::default(),
        }
    }

    fn all(&self) -> Vec<(Cover, u64)> {
        let handed = self.handed.lock();
        handed.unwrap_or_else(PoisonError::into_inner).clone()
    }
}

impl ProjectorHandler for Handed {
    fn name(&self) -> &str {
        &self.name
    }

    async fn dispatch(&self, request: &ProjectRequest) -> Result<ProjectResponse, CodedError> {
        let book = request.events.clone().unwrap_or_default();
        let stream = book.cover.unwrap_or_default();
        let mut handed = self.handed.lock().unwrap_or_else(PoisonError::into_inner);
        for page in &book.pages {
            handed.push((stream.clone(), page.plain_sequence()));
        }
        Ok(ProjectResponse::default())
    }
}

/// How often the App's bus polls the store, beside the commits that wake
/// it.
const EVERY: Duration = Duration::from_millis(5);

/// How long the scenario waits for the App before it is a hang.
const PATIENCE: Duration = Duration::from_secs(20);

/// A runtime of the App's own, as a host's.
fn runtime() -> tokio::runtime::Runtime {
    let built = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build();
    built.expect("a runtime")
}

/// An App over `store` serving `projector` of `source` on its bus, its
/// tasks on `runtime`.
async fn started<S>(
    w: &Coordinator,
    store: S,
    runtime: &tokio::runtime::Runtime,
    (projector, source): (&Handed, &str),
) -> App<Arc<S>>
where
    S: angzarr_embedded::Store
        + angzarr_embedded::Outbox
        + angzarr_embedded::Processed
        + angzarr_embedded::ListStreams
        + angzarr_embedded::ReadStore
        + angzarr_embedded::Watch
        + CommitNotify
        + Changes
        + angzarr_embedded::angzarr_ports::FeedCursors
        + Send
        + Sync
        + 'static,
{
    let log: Arc<dyn DeadLetterLog> = w.log.clone();
    let handler: Box<dyn DynProjectorHandler> = Box::new(projector.clone());
    let one = Credit::new(NonZeroUsize::MIN);
    let subscription = Subscription::projector(Scope::aggregate(source), one, handler);
    let builder = App::builder(Arc::new(store), w.registry())
        .spawn_on(Arc::new(TokioSpawn::new(runtime.handle().clone())))
        .dead_letter_log(log)
        .on_retryable(w.retry)
        .bus_from_store(EVERY, [subscription]);
    builder.start().await.expect("the app starts")
}

/// Resolves once the App's bus, standing as `standing`, serves `name`,
/// within the scenario's patience.
async fn served(standing: Option<angzarr_embedded::angzarr_bus::Standing>, name: &str) {
    let standing = standing.expect("the App serves a bus");
    let waited = tokio::time::timeout(PATIENCE, standing.wait(name));
    waited.await.expect("served in time");
}

/// Resolves once `done` holds, within the scenario's patience.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let waited = tokio::time::timeout(PATIENCE, async {
        while !done() {
            tokio::time::sleep(EVERY).await;
        }
    });
    waited.await.unwrap_or_else(|_| panic!("{what} in time"));
}

fn served_projector(w: &mut Coordinator, name: String, source: String) {
    w.aggregate(&source);
    w.lost.projector = Some((name, source));
}

/// The scenario's projector, its name and source.
fn named(w: &Coordinator, name: &str) -> (String, String) {
    let served = w.lost.projector.clone();
    let (named, source) = served.expect("a projector that is served");
    assert_eq!(named, name, "the projector the scenario serves");
    (named, source)
}

async fn lost_while_handed(w: &mut Coordinator, name: String) {
    let (name, source) = named(w, &name);
    w.begin();
    let stream = w.cover(&source, "0192a6b0-0000-7000-8000-0000000000c1");
    let runtime = runtime();
    let faulty = FaultyStore::new(w.store.clone());
    let projector = Handed::new(&name);
    let app = runtime.block_on(started(w, faulty.clone(), &runtime, (&projector, &source)));
    // Lost at the App's next write: the position the bus writes once the
    // projector has answered. The event is committed by another writer.
    let lost = StoreError::Lost {
        cause: Cause::new("x-database-moved", []),
    };
    faulty.fail([Fault::Error(lost)]);
    let ended = runtime.block_on(async {
        served(app.standing(), &name).await;
        w.record(&stream, "OrderCreated", None).await;
        until("the event handed", || !projector.all().is_empty()).await;
        let conditions = app.runtime_conditions();
        until("the store lost", || {
            conditions.holds(RuntimeCondition::StoreLost)
        })
        .await;
        app.shutdown().await.bus.expect("the App serves a bus")
    });
    assert_eq!(projector.all(), [(stream.clone(), 0)], "handed it, once");
    let ended = ended.expect_err("the serve ended on the lost store");
    assert!(
        angzarr_embedded::angzarr_bus::Lost::is_lost(&ended),
        "{ended}"
    );
    w.lost.stream = Some(stream);
}

fn no_letter(w: &mut Coordinator) {
    let stream = w.lost.stream.clone().expect("an event handed");
    assert_eq!(w.log.letters(), [], "no letter raised");
    let sref = StreamRef::try_from(&stream).expect("a stream");
    let kept = runtime().block_on(w.store.dead_letters(sref));
    assert_eq!(kept.expect("the letters"), [], "no letter kept");
}

/// The restart catches nothing up (decision 14.166), and the store's own
/// transport redelivers nothing a serve left unsettled, as a broker would:
/// the event is handed again by the catch-up the restarted App is asked
/// for, as an operator triggers it.
fn handed_again(w: &mut Coordinator) {
    let stream = w.lost.stream.clone().expect("an event handed");
    let (name, source) = w.lost.projector.clone().expect("a projector");
    let runtime = runtime();
    let projector = Handed::new(&name);
    let sampled = w.next_sample();
    runtime.block_on(async {
        let app = started(w, w.store.clone(), &runtime, (&projector, &source)).await;
        served(app.standing(), &name).await;
        let scope = angzarr_embedded::CatchUpScope::Stream(stream.clone());
        let caught = app.catch_up(&(), &name, scope, &sampled).await;
        caught.expect("the catch-up is answered");
        until("handed again", || !projector.all().is_empty()).await;
        app.shutdown().await;
    });
    assert_eq!(projector.all(), [(stream, 0)], "handed again");
}
