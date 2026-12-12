//! A projector served on the kernel's bus (`angzarr_embedded::Bus`), not
//! the registry: what the bus path owes the coordinator contract, which
//! angzarr delivers to its projectors asynchronously, from the store's
//! positions. A projector that keeps failing is retried to the kernel's
//! cap, then dead-lettered and passed (dead_letter_queue.feature, C-0445).

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cucumber::{given, when};

use angzarr_embedded::angzarr_bus::{drain_to_heads, Bus as _, Credit, Following, Scope};
use angzarr_embedded::angzarr_bus::{Report, Subscription};
use angzarr_embedded::angzarr_router::cpb::{ProjectRequest, ProjectResponse};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::router::{DynProjectorHandler, ProjectorHandler};
use angzarr_embedded::{Bus, Host, Wait};

use crate::tests::answer::status;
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

/// The bus's own timer: every wait over once everything else waiting has
/// been polled. A held delivery's delay (each failed attempt of a
/// projector is held for the retry policy's delay, the last dead-lettered
/// and passed) and the store's poll take no time here, yet each yields: a
/// wait over at once would let the poll's loop starve the deliveries.
struct AtOnce;

impl Wait for AtOnce {
    fn wait(&self, _: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        let mut yielded = false;
        Box::pin(std::future::poll_fn(move |cx| {
            if yielded {
                return std::task::Poll::Ready(());
            }
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }))
    }

    fn draw(&self) -> f64 {
        0.0
    }
}

#[given(
    regex = r#"^a projector "(\w+)" subscribed to "([\w-]+)" whose handler fails (\w+) with reason (\w+), its cause (\w+)$"#
)]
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

/// Every projector on the bus served what the store holds now, then the
/// bus stopped.
async fn served_to_heads(w: &Coordinator) {
    let registry = w.registry();
    let kernel = w.kernel(&registry);
    let clock = angzarr_embedded::Timestamp::default;
    let host = Host::new(
        &w.store,
        &kernel,
        &clock,
        &AtOnce,
        EVERY,
        Following::FullScan,
    );
    let mut bus = Bus::new(host);
    let scopes: Vec<(String, Scope)> = (w.on_bus.iter())
        .map(|on| (on.name.clone(), Scope::aggregate(&on.source)))
        .collect();
    for on in &w.on_bus {
        let projector: Box<dyn DynProjectorHandler> = Box::new(on.clone());
        let scope = Scope::aggregate(&on.source);
        let subscription =
            Subscription::projector(scope, Credit::new(NonZeroUsize::MIN), projector);
        bus.subscribe(subscription)
            .expect("the projector subscribes");
    }
    let named: Vec<(&str, &Scope)> = scopes.iter().map(|(n, s)| (n.as_str(), s)).collect();
    let (stop, mut watching) = drain_to_heads(&w.store, &named).await.expect("the heads");
    let served = bus.serve(stop, move |report: &Report<'_>| watching(report));
    assert!(served.await.is_ok(), "the bus served");
}

/// How often the bus polls the store: what its timer makes of it.
const EVERY: Duration = Duration::from_millis(1);

#[when(
    regex = r#"^an OrderCreated event for "([\w-]+)" is delivered to the projector and its retries are exhausted$"#
)]
async fn delivered_to_projector(w: &mut Coordinator, order: String) {
    w.begin();
    let cover = w.cover("order", &order);
    w.record(&cover, "OrderCreated", None).await;
    served_to_heads(w).await;
    let attempts = (w.retry.max_retries + 1) as usize;
    for on in &w.on_bus {
        assert_eq!(on.calls.load(Ordering::SeqCst), attempts, "{}", on.name);
    }
}
