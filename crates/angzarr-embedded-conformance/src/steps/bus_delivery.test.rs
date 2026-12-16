//! A projector served on a bus, not the registry, as an embedded
//! application serves one: angzarr-embedded-host's `App` hosting the bus
//! (`AppBuilder::bus_from_store`), over the scenario's store and registry,
//! on a runtime of its own. What the bus path owes the coordinator
//! contract, which angzarr delivers to its projectors asynchronously, from
//! the store's positions: a projector that keeps failing is held for each
//! retry delay, then dead-lettered at the cap and passed
//! (dead_letter_queue.feature, C-0445).

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{Credit, Scope, Subscription};
use angzarr_embedded::angzarr_router::cpb::{ProjectRequest, ProjectResponse};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::router::{DynProjectorHandler, ProjectorHandler};
use angzarr_embedded::v1::Cover;
use angzarr_embedded::DeadLetterLog;
use angzarr_embedded_host::{App, BusSubscription, OneStore, TokioSpawn};

use crate::tests::answer::status;
use crate::tests::bind::{done, given, when, Binding, Captures as _};
use crate::tests::policy::internal;
use crate::tests::world::Coordinator;

/// A projector the bus serves: its name, its source aggregate, the failure
/// every call of it answers, and how many calls it was handed.
#[derive(Clone)]
pub(crate) struct OnBus {
    pub(crate) name: String,
    pub(crate) source: String,
    failure: CodedError,
    pub(crate) calls: Arc<AtomicUsize>,
}

impl ProjectorHandler for OnBus {
    fn name(&self) -> &str {
        &self.name
    }

    async fn dispatch(&self, _: &ProjectRequest) -> Result<ProjectResponse, CodedError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(self.failure.clone())
    }
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a projector "(\w+)" subscribed to "([\w-]+)" whose handler fails (\w+) with reason (\w+), its cause (\w+)$"#,
        |w, c| {
            projector_failing(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    when(
        r#"^an OrderCreated event for "([\w-]+)" is delivered to the projector and its retries are exhausted$"#,
        |w, c| Box::pin(async move { delivered_to_projector(w, c.arg(0)).await }),
    ),
];

fn projector_failing(
    w: &mut Coordinator,
    name: String,
    source: String,
    grpc: String,
    reason: String,
    cause: String,
) {
    w.aggregate(&source);
    let mut failure = internal(&reason);
    failure.grpc = status(&grpc);
    failure.extras = std::iter::once(("cause".to_string(), cause)).collect();
    w.on_bus.push(OnBus {
        name,
        source,
        failure,
        calls: Arc::default(),
    });
}

/// How often the App's bus polls the store, beside the commits that wake
/// it.
const EVERY: Duration = Duration::from_millis(5);

/// How long the scenario waits for the bus before it is a hang.
const PATIENCE: Duration = Duration::from_secs(20);

/// The scenario's projectors on the bus.
fn subscriptions(w: &Coordinator) -> Vec<BusSubscription> {
    (w.on_bus.iter())
        .map(|on| {
            let projector: Box<dyn DynProjectorHandler> = Box::new(on.clone());
            let scope = Scope::aggregate(&on.source);
            Subscription::projector(scope, Credit::new(NonZeroUsize::MIN), projector)
        })
        .collect()
}

/// The scenario's application, hosting its bus, an OrderCreated recorded
/// on `cover` once each of its projectors is served (a serve's start
/// catches nothing up, decision 14.166), served until the dead-letter log
/// holds `letters`, then shut down, the bus's serve drained.
fn served_until_letters(w: &mut Coordinator, letters: usize, cover: &Cover) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("a runtime");
    let log: Arc<dyn DeadLetterLog> = w.log.clone();
    let app = App::builder(OneStore::new(w.store.clone()), w.registry())
        .spawn_on(Arc::new(TokioSpawn::new(runtime.handle().clone())))
        .dead_letter_log(log)
        .on_retryable(w.retry)
        .bus_from_store(EVERY, subscriptions(w));
    let names: Vec<String> = w.on_bus.iter().map(|on| on.name.clone()).collect();
    runtime.block_on(async {
        let app = app.start().await.expect("the app starts");
        let standing = app.standing().expect("it serves a bus");
        let served = async {
            for name in &names {
                standing.wait(name).await;
            }
        };
        let served = tokio::time::timeout(PATIENCE, served);
        served.await.expect("the bus served in time");
        w.begin();
        w.record(cover, "OrderCreated", None).await;
        let lettered = tokio::time::timeout(PATIENCE, async {
            while w.log.letters().len() < letters {
                tokio::time::sleep(EVERY).await;
            }
        });
        lettered.await.expect("the bus dead-lettered in time");
        let stopped = app.shutdown().await;
        assert!(stopped.bus.is_some_and(|served| served.is_ok()), "served");
    });
}

async fn delivered_to_projector(w: &mut Coordinator, order: String) {
    let cover = w.cover("order", &order);
    served_until_letters(w, w.on_bus.len(), &cover);
    let attempts = (w.retry.max_retries + 1) as usize;
    for on in &w.on_bus {
        assert_eq!(on.calls.load(Ordering::SeqCst), attempts, "{}", on.name);
    }
}
