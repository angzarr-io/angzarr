//! A runtime's own health, served (decision 14.164; angzarr-project's
//! `health.md` and `readiness-admin.md` §4): the three `grpc.health.v1`
//! statuses that follow from its [`RuntimeConditions`], and
//! `ReadinessAdminService`'s `GetRuntimeReadiness` and
//! `WatchRuntimeReadiness` over the same conditions ([`RuntimeReadiness`]).
//!
//! The statuses are set on the server's health service before it serves
//! and again at each change, by a task handed to the host's spawner
//! ([`follow`]): `angzarr-liveness` NOT_SERVING only while a condition a
//! restart mends holds, `angzarr-readiness` NOT_SERVING while any holds,
//! and `""` NOT_SERVING whenever either is. A listener that ends while
//! the server runs turns all three NOT_SERVING until it stops
//! ([`Served`]): no client is routed to a port no one serves, and a
//! restart mends it.

use std::future::{poll_fn, Future};
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use angzarr_ports::runtime_readiness::{
    NextChange, RuntimeConditions, Statuses, LIVENESS_SERVICE, READINESS_SERVICE,
};
use angzarr_proto_transport_distributed::v1::readiness_admin_service_server::ReadinessAdminService;
use angzarr_proto_transport_distributed::v1::{
    BehindStream, CatchUpRequest, GetComponentReadinessRequest, GetRuntimeReadinessRequest,
    ListBehindStreamsRequest, ListComponentReadinessRequest, ListComponentReadinessResponse,
    ListHeldStreamsRequest, ListHeldStreamsResponse, StreamCatchUp, WatchComponentReadinessRequest,
    WatchRuntimeReadinessRequest,
};
use tokio::sync::watch;
use tonic::{Request, Response, Status};
use tonic_health::server::HealthReporter;
use tonic_health::ServingStatus;

use crate::edge::unimplemented;

/// `serving` as a grpc.health status.
fn status(serving: bool) -> ServingStatus {
    match serving {
        true => ServingStatus::Serving,
        false => ServingStatus::NotServing,
    }
}

/// `now` set on `health` where it differs from `before` (every status,
/// when there is none before): liveness, readiness, then the overall one.
/// A status set again as it was would send every open Watch a repeat.
async fn apply(health: &HealthReporter, now: Statuses, before: Option<Statuses>) {
    let set = [
        (LIVENESS_SERVICE, now.liveness, before.map(|b| b.liveness)),
        (
            READINESS_SERVICE,
            now.readiness,
            before.map(|b| b.readiness),
        ),
        ("", now.overall, before.map(|b| b.overall)),
    ];
    for (service, serving, was) in set {
        if was != Some(serving) {
            health.set_service_status(service, status(serving)).await;
        }
    }
}

/// What a server's health serves, set on its health service: its
/// runtime's statuses ([`RuntimeConditions::statuses`]), or every one
/// NOT_SERVING once a listener has ended while the server runs (no
/// condition of the runtime says so; a restart mends it). Each set is made
/// under one lock, so the last set is of the latest state, whichever task
/// (the follower, a listener's, the shutdown) makes it.
pub(crate) struct Served {
    health: HealthReporter,
    conditions: RuntimeConditions,
    /// A listener has ended while the server runs.
    listener_ended: AtomicBool,
    /// The statuses last set; none before the first.
    applied: tokio::sync::Mutex<Option<Statuses>>,
}

impl Served {
    /// `conditions`' statuses, to be set on `health`.
    pub(crate) fn new(health: HealthReporter, conditions: RuntimeConditions) -> Arc<Served> {
        Arc::new(Served {
            health,
            conditions,
            listener_ended: AtomicBool::new(false),
            applied: tokio::sync::Mutex::new(None),
        })
    }

    /// What is served now.
    fn statuses(&self) -> Statuses {
        match self.listener_ended.load(Ordering::SeqCst) {
            true => Statuses {
                liveness: false,
                readiness: false,
                overall: false,
            },
            false => self.conditions.statuses(),
        }
    }

    /// The statuses set on the health service where they differ from
    /// those set last.
    pub(crate) async fn set(&self) {
        let mut applied = self.applied.lock().await;
        let now = self.statuses();
        apply(&self.health, now, *applied).await;
        *applied = Some(now);
    }

    /// A listener ended while the server runs: every status NOT_SERVING,
    /// from now until the server stops.
    pub(crate) async fn listener_ended(&self) {
        self.listener_ended.store(true, Ordering::SeqCst);
        self.set().await;
    }
}

/// `served`'s statuses set at each change of its conditions after
/// `seen`, until `stop` fires (or its sender is dropped with the server).
pub(crate) async fn follow(served: Arc<Served>, mut seen: u64, mut stop: watch::Receiver<bool>) {
    loop {
        let mut stopped = pin!(stop.wait_for(|stopped| *stopped));
        let mut changed = pin!(served.conditions.changed(seen));
        let next = poll_fn(|cx| match stopped.as_mut().poll(cx) {
            Poll::Ready(_) => Poll::Ready(None),
            Poll::Pending => changed.as_mut().poll(cx).map(Some),
        })
        .await;
        let Some(now) = next else {
            return;
        };
        seen = now;
        served.set().await;
    }
}

/// `ReadinessAdminService` answering the runtime's own readiness, from
/// `conditions`: `GetRuntimeReadiness` its readiness now,
/// `WatchRuntimeReadiness` its readiness now and then at each change (the
/// latest always sent). A component's readiness (`ListComponentReadiness`,
/// `GetComponentReadiness`, `WatchComponentReadiness`) is UNIMPLEMENTED
/// here, with a typed status.
#[derive(Clone, Debug)]
pub struct RuntimeReadiness {
    conditions: RuntimeConditions,
}

impl RuntimeReadiness {
    /// The runtime readiness of `conditions`, served.
    pub fn new(conditions: RuntimeConditions) -> RuntimeReadiness {
        RuntimeReadiness { conditions }
    }
}

/// The runtime's readiness now, then at each change: Health/Watch's
/// semantics, the latest always sent, never a repeat.
pub struct Watched {
    conditions: RuntimeConditions,
    /// The version last sent; none before the first.
    sent: Option<u64>,
    /// The wait for the next change, while one is awaited.
    next: Option<NextChange>,
}

impl tokio_stream::Stream for Watched {
    type Item = Result<angzarr_proto::v1::RuntimeReadiness, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if let Some(sent) = this.sent {
            let next = this
                .next
                .get_or_insert_with(|| this.conditions.changed(sent));
            match Pin::new(next).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(_) => this.next = None,
            }
        }
        this.sent = Some(this.conditions.version());
        Poll::Ready(Some(Ok(this.conditions.readiness())))
    }
}

/// The empty stream a component's watch is answered with: never, since the
/// call is UNIMPLEMENTED.
type NoComponents = tokio_stream::Empty<Result<angzarr_proto::v1::ComponentReadiness, Status>>;

/// The empty stream a receiver's behind streams are answered with: never,
/// since the call is UNIMPLEMENTED here.
type NoBehind = tokio_stream::Empty<Result<BehindStream, Status>>;

/// The empty stream a receiver's catch-up is answered with: never, since
/// the call is UNIMPLEMENTED here.
type NoCatchUp = tokio_stream::Empty<Result<StreamCatchUp, Status>>;

#[tonic::async_trait]
impl ReadinessAdminService for RuntimeReadiness {
    async fn list_component_readiness(
        &self,
        _request: Request<ListComponentReadinessRequest>,
    ) -> Result<Response<ListComponentReadinessResponse>, Status> {
        Err(unimplemented("list_component_readiness"))
    }

    async fn get_component_readiness(
        &self,
        _request: Request<GetComponentReadinessRequest>,
    ) -> Result<Response<angzarr_proto::v1::ComponentReadiness>, Status> {
        Err(unimplemented("get_component_readiness"))
    }

    async fn list_held_streams(
        &self,
        _request: Request<ListHeldStreamsRequest>,
    ) -> Result<Response<ListHeldStreamsResponse>, Status> {
        Err(unimplemented("list_held_streams"))
    }

    type WatchComponentReadinessStream = NoComponents;

    async fn watch_component_readiness(
        &self,
        _request: Request<WatchComponentReadinessRequest>,
    ) -> Result<Response<NoComponents>, Status> {
        Err(unimplemented("watch_component_readiness"))
    }

    async fn get_runtime_readiness(
        &self,
        _request: Request<GetRuntimeReadinessRequest>,
    ) -> Result<Response<angzarr_proto::v1::RuntimeReadiness>, Status> {
        Ok(Response::new(self.conditions.readiness()))
    }

    type ListBehindStreamsStream = NoBehind;

    /// The runtime holds no event receiver's positions: the receiver's own
    /// coordinator answers which of its streams are behind (decision
    /// 14.166; angzarr-embedded's in process, `Kernel::behind_streams`).
    async fn list_behind_streams(
        &self,
        _request: Request<ListBehindStreamsRequest>,
    ) -> Result<Response<NoBehind>, Status> {
        Err(unimplemented("list_behind_streams"))
    }

    type CatchUpStream = NoCatchUp;

    /// As [`Self::list_behind_streams`]: a catch-up is the receiver's own
    /// coordinator's (decision 14.166).
    async fn catch_up(
        &self,
        _request: Request<CatchUpRequest>,
    ) -> Result<Response<NoCatchUp>, Status> {
        Err(unimplemented("catch_up"))
    }

    type WatchRuntimeReadinessStream = Watched;

    async fn watch_runtime_readiness(
        &self,
        _request: Request<WatchRuntimeReadinessRequest>,
    ) -> Result<Response<Watched>, Status> {
        Ok(Response::new(Watched {
            conditions: self.conditions.clone(),
            sent: None,
            next: None,
        }))
    }
}
