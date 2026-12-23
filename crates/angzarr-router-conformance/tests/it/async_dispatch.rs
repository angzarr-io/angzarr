//! Kernel-facing dispatch is async (owner ruling 2026-10-30); business code
//! stays sync.
//!
//! The coordinator awaits [`CommandHandlerService::handle`] and
//! [`CommandHandlerService::record`], [`PolicyService::react`] and
//! [`PolicyService::handle_refusal`], and [`ProjectorService::project`].
//! The router's own components ([`AggregateDispatch`], [`PolicyDispatch`],
//! [`ProcessManagerDispatch`], [`ProjectorDispatch`]) wrap the
//! business code's synchronous functions in a ready future: they answer on
//! the first poll, exactly what their synchronous dispatch answers. A
//! hand-written component (a remote one, in the coordinator) awaits real
//! I/O: the router's dispatch is pending until it answers. Every future is
//! `Send` off wasm32, so a server spawns dispatch on a multi-threaded
//! runtime.

#![cfg(not(target_arch = "wasm32"))]

use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;

use angzarr_router::aggregate::AggregateDispatch;
use angzarr_router::cpb;
use angzarr_router::cpb::{CommandHandlerService, PolicyService, ProjectorService};
use angzarr_router::error::CodedError;
use angzarr_router::policy::PolicyDispatch;
use angzarr_router::process_manager::ProcessManagerDispatch;
use angzarr_router::projector::ProjectorDispatch;
use angzarr_router::router::RouterBuilder;
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;
use angzarr_router_conformance as conf;
use futures::channel::oneshot;
use futures::poll;

/// The answer a remote component is waiting on: taken by its one call.
type Pending<T> = Mutex<Option<oneshot::Receiver<T>>>;

fn waiting<T>() -> (oneshot::Sender<T>, Pending<T>) {
    let (answer, answered) = oneshot::channel();
    (answer, Mutex::new(Some(answered)))
}

async fn answer_of<T>(pending: &Pending<T>) -> T {
    let answered = pending.lock().unwrap().take().expect("one call");
    answered.await.expect("the test answers")
}

/// An aggregate behind I/O: its answers arrive when the test sends them.
struct AwaitedAggregate {
    handled: Pending<cpb::HandleResponse>,
    recorded: Pending<cpb::RecordResponse>,
}

impl AwaitedAggregate {
    /// One awaiting its Handle answer on `handled`; its Record is never
    /// called.
    fn handling(handled: Pending<cpb::HandleResponse>) -> Self {
        AwaitedAggregate {
            handled,
            recorded: Mutex::new(None),
        }
    }
}

impl CommandHandlerService for AwaitedAggregate {
    fn handle<'a>(
        &'a self,
        _req: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move { Ok(answer_of(&self.handled).await) })
    }
    fn record<'a>(
        &'a self,
        _req: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { Ok(answer_of(&self.recorded).await) })
    }
}

/// A policy behind I/O.
struct AwaitedPolicy {
    reactions: Pending<cpb::ReactResponse>,
    translation: Pending<cpb::HandleRefusalResponse>,
}

impl PolicyService for AwaitedPolicy {
    fn react<'a>(
        &'a self,
        _req: &'a cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move { Ok(answer_of(&self.reactions).await) })
    }
    fn handle_refusal<'a>(
        &'a self,
        _req: &'a angzarr_router::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move { Ok(answer_of(&self.translation).await) })
    }
}

/// A process manager behind I/O: a wrapped trigger answered from
/// `reactions`, a wrapped refusal from `translation`.
struct AwaitedProcessManager {
    reactions: Pending<cpb::RecordResponse>,
    translation: Pending<cpb::RecordResponse>,
}

impl CommandHandlerService for AwaitedProcessManager {
    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            let fact = (req.fact.as_ref())
                .and_then(|book| book.page.as_ref())
                .and_then(|page| page.payload.as_ref())
                .map_or("", |any| angzarr_router::type_name_from_url(&any.type_url));
            let refusal = fact == <cpb::RecordRefusal as prost::Name>::full_name();
            let pending = if refusal {
                &self.translation
            } else {
                &self.reactions
            };
            Ok(answer_of(pending).await)
        })
    }
}

/// The RecordRefusal a process manager's coordinator wraps a refusal in.
fn wrapped_refusal() -> cpb::RecordRequest {
    cpb::RecordRequest {
        fact: Some(angzarr_router::pb::ReferenceBook {
            page: Some(angzarr_router::pb::FactPage {
                payload: Some(conf::any_of(&cpb::RecordRefusal::default())),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// A projector behind I/O.
struct AwaitedProjector(Pending<cpb::ProjectResponse>);

impl ProjectorService for AwaitedProjector {
    fn project<'a>(
        &'a self,
        _req: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move { Ok(answer_of(&self.0).await) })
    }
}

fn answered_with(label: &str) -> cpb::HandleResponse {
    cpb::HandleResponse {
        rules_version: label.to_string(),
        ..Default::default()
    }
}

fn recorded_with(label: &str) -> cpb::RecordResponse {
    cpb::RecordResponse {
        rules_version: label.to_string(),
        ..Default::default()
    }
}

fn pm_answered_with(label: &str) -> cpb::RecordResponse {
    cpb::RecordResponse {
        rules_version: label.to_string(),
        ..Default::default()
    }
}

fn projected(label: &str) -> cpb::ProjectResponse {
    cpb::ProjectResponse {
        projection: Some(angzarr_router::angzarr_proto::Any {
            type_url: angzarr_router::type_url(label),
            value: Default::default(),
        }),
        preview: None,
    }
}

fn reacted() -> cpb::ReactResponse {
    cpb::ReactResponse {
        outputs: vec![angzarr_router::policy::command(
            Some(conf::uuid_of("inv-7")),
            conf::any_of(&conf::orders::v1::ReserveStock {
                item: "apple".to_string(),
            }),
        )],
    }
}

fn stock_unreserved() -> angzarr_router::angzarr_proto::Any {
    angzarr_router::angzarr_proto::Any {
        type_url: angzarr_router::type_url("orders.v1.StockUnreserved"),
        value: Default::default(),
    }
}

fn trigger() -> cpb::ReactRequest {
    cpb::ReactRequest {
        events: Some(conf::order_placed_book(&[1])),
    }
}

/// A fact for the counter: an Increased, recorded by an aggregate that
/// takes none, so its answer is the router's own.
fn fact() -> cpb::RecordRequest {
    cpb::RecordRequest {
        fact: Some(angzarr_router::pb::ReferenceBook {
            cover: Some(conf::cover_of("counter", "counter-1")),
            page: Some(conf::fact_page(
                conf::any_of(&conf::counter::Increased {}),
                "fact-1",
            )),
        }),
        ..Default::default()
    }
}

// The race this is about: the router's dispatch must not answer before the
// component does. The test holds the answer back, polls (pending), sends
// it, polls again (ready, with that answer): the interleaving is forced,
// not hoped for.
#[tokio::test]
async fn a_router_awaits_an_aggregate_that_answers_later() {
    let (answer, pending) = waiting();
    let router = RouterBuilder::new()
        .aggregate("remote", AwaitedAggregate::handling(pending))
        .build()
        .expect("one aggregate");
    let req = conf::increase_command(1);
    let mut dispatched = pin!(router.dispatch_handle(&req));
    assert!(poll!(dispatched.as_mut()).is_pending());
    answer.send(answered_with("later")).unwrap();
    assert_eq!(
        poll!(dispatched.as_mut()),
        Poll::Ready(Ok(answered_with("later")))
    );
}

#[tokio::test]
async fn a_router_awaits_a_projector_that_answers_later() {
    let (answer, pending) = waiting();
    let router = RouterBuilder::new()
        .projector("remote-projector", AwaitedProjector(pending))
        .build()
        .expect("one projector");
    let run = conf::delivery("counter", 1);
    let mut dispatched = pin!(router.dispatch_project(&run));
    assert!(poll!(dispatched.as_mut()).is_pending());
    answer.send(projected("later")).unwrap();
    assert_eq!(
        poll!(dispatched.as_mut()),
        Poll::Ready(Ok(projected("later")))
    );
}

// A remote policy is held by its service's trait alone, as the
// coordinator holds every component.
#[tokio::test]
async fn a_boxed_policy_is_awaited_until_it_answers() {
    let (reactions, pending_reactions) = waiting();
    let (translation, pending_translation) = waiting();
    let policy: Box<dyn PolicyService> = Box::new(AwaitedPolicy {
        reactions: pending_reactions,
        translation: pending_translation,
    });

    let req = trigger();
    let mut handled = pin!(PolicyService::react(&policy, &req, Deadline::NONE));
    assert!(poll!(handled.as_mut()).is_pending());
    reactions.send(reacted()).unwrap();
    assert_eq!(poll!(handled.as_mut()), Poll::Ready(Ok(reacted())));

    let req = angzarr_router::pb::RefusedCommand::default();
    let mut translated = pin!(PolicyService::handle_refusal(&policy, &req, Deadline::NONE));
    assert!(poll!(translated.as_mut()).is_pending());
    let fact = cpb::HandleRefusalResponse {
        outputs: vec![angzarr_router::policy::fact(None, stock_unreserved())],
        state: None,
    };
    translation.send(fact.clone()).unwrap();
    assert_eq!(poll!(translated.as_mut()), Poll::Ready(Ok(fact)));
}

// A remote process manager is held boxed too, and its Record of a wrapped
// trigger or refusal is awaited until it answers (decision 14.168).
#[tokio::test]
async fn a_boxed_process_manager_is_awaited_until_it_answers() {
    let (reactions, pending_reactions) = waiting();
    let (translation, pending_translation) = waiting();
    let pm: Box<dyn CommandHandlerService> = Box::new(AwaitedProcessManager {
        reactions: pending_reactions,
        translation: pending_translation,
    });
    let router = RouterBuilder::new()
        .process_manager("remote-pm", pm)
        .build()
        .expect("one process manager");

    let req = conf::order_placed_delivery(&[1]);
    let mut reacting = pin!(router.dispatch_record(&req));
    assert!(poll!(reacting.as_mut()).is_pending());
    reactions.send(pm_answered_with("reacted")).unwrap();
    assert_eq!(
        poll!(reacting.as_mut()),
        Poll::Ready(Ok(pm_answered_with("reacted")))
    );

    let req = wrapped_refusal();
    let mut translating = pin!(router.dispatch_record(&req));
    assert!(poll!(translating.as_mut()).is_pending());
    translation.send(pm_answered_with("translated")).unwrap();
    assert_eq!(
        poll!(translating.as_mut()),
        Poll::Ready(Ok(pm_answered_with("translated")))
    );
}

#[tokio::test]
async fn boxed_aggregates_and_projectors_dispatch_as_themselves() {
    let (handled, pending_handled) = waiting();
    let (recorded, pending_recorded) = waiting();
    let aggregate: Box<dyn CommandHandlerService> = Box::new(AwaitedAggregate {
        handled: pending_handled,
        recorded: pending_recorded,
    });
    handled.send(answered_with("boxed")).unwrap();
    recorded.send(recorded_with("boxed")).unwrap();
    let router = RouterBuilder::new()
        .aggregate("remote", aggregate)
        .build()
        .expect("one boxed aggregate");
    assert_eq!(
        router.dispatch_handle(&conf::increase_command(1)).await,
        Ok(answered_with("boxed"))
    );
    assert_eq!(
        router.dispatch_record(&fact()).await,
        Ok(recorded_with("boxed"))
    );

    let (answer, pending) = waiting();
    let projector: Box<dyn ProjectorService> = Box::new(AwaitedProjector(pending));
    answer.send(projected("boxed")).unwrap();
    assert_eq!(
        ProjectorService::project(&projector, &conf::delivery("counter", 1), Deadline::NONE).await,
        Ok(projected("boxed"))
    );
}

/// `future`'s first poll, which must be its answer.
async fn first_poll<F: Future>(future: F) -> F::Output {
    match poll!(pin!(future)) {
        Poll::Ready(answer) => answer,
        Poll::Pending => panic!("business code is synchronous: no I/O to wait on"),
    }
}

/// A policy whose one refusal callback answers StockUnreserved.
fn translating() -> PolicyDispatch {
    PolicyDispatch::new("p").on_refused(|_command, _refusal, _ctx| {
        Ok(vec![angzarr_router::policy::fact(None, stock_unreserved())])
    })
}

// No behaviour change: each of the router's own components answers on the
// first poll, and answers what its synchronous dispatch answers.
#[tokio::test]
async fn the_routers_own_components_answer_on_the_first_poll() {
    let counter: AggregateDispatch<_> = conf::counter_aggregate(Default::default());
    let req = conf::increase_command(2);
    assert_eq!(
        first_poll(CommandHandlerService::handle(
            &counter,
            &req,
            Deadline::NONE
        ))
        .await,
        counter.handle(&req)
    );
    let unknown = conf::unhandled_command();
    assert_eq!(
        first_poll(CommandHandlerService::handle(
            &counter,
            &unknown,
            Deadline::NONE
        ))
        .await,
        counter.handle(&unknown)
    );
    let unheard = fact();
    assert_eq!(
        first_poll(CommandHandlerService::record(
            &counter,
            &unheard,
            Deadline::NONE
        ))
        .await,
        counter.record(&unheard)
    );

    let policy: PolicyDispatch = conf::order_policy(Default::default());
    let source = conf::policy_event_source("test.counter.Increased", 3);
    assert_eq!(
        first_poll(PolicyService::react(&policy, &source, Deadline::NONE)).await,
        policy.react(&source)
    );
    let refusal = angzarr_router::pb::RefusedCommand::default();
    let translating = translating();
    assert_eq!(
        first_poll(PolicyService::handle_refusal(
            &translating,
            &refusal,
            Deadline::NONE
        ))
        .await,
        translating.handle_refusal(&refusal)
    );
    assert_eq!(
        translating.handle_refusal(&refusal).map(|t| t
            .outputs
            .into_iter()
            .filter_map(|o| o.body)
            .collect::<Vec<_>>()),
        Ok(vec![cpb::output::Body::Fact(stock_unreserved())]),
        "the translation is answered"
    );

    let pm: ProcessManagerDispatch<_> = conf::fulfillment_pm("1.0.0", conf::Sends::ReserveStock);
    let delivery = conf::order_placed_delivery(&[3]);
    assert_eq!(
        first_poll(CommandHandlerService::record(
            &pm,
            &delivery,
            Deadline::NONE
        ))
        .await,
        pm.record(&delivery)
    );
    let refused = wrapped_refusal();
    assert_eq!(
        first_poll(CommandHandlerService::record(&pm, &refused, Deadline::NONE)).await,
        pm.record(&refused)
    );

    let projector: ProjectorDispatch<_> = conf::counter_projector(&["counter"]);
    let run = conf::delivery("counter", 2);
    assert_eq!(
        first_poll(ProjectorService::project(&projector, &run, Deadline::NONE)).await,
        projector.dispatch(&run)
    );
}

#[tokio::test]
async fn a_router_hosting_its_own_components_answers_on_the_first_poll() {
    let router = RouterBuilder::new()
        .aggregate("counter", conf::counter_aggregate(Default::default()))
        .build()
        .expect("one aggregate");
    let req = conf::increase_command(1);
    let answer = first_poll(router.dispatch_handle(&req)).await;
    assert_eq!(
        answer,
        conf::counter_aggregate(Default::default()).handle(&req)
    );
    assert!(answer.is_ok());
    let unheard = fact();
    assert_eq!(
        first_poll(router.dispatch_record(&unheard)).await,
        conf::counter_aggregate(Default::default()).record(&unheard)
    );

    let router = RouterBuilder::new()
        .policy(translating())
        .build()
        .expect("one policy");
    let source = trigger();
    assert_eq!(
        first_poll(router.dispatch_react(&source)).await,
        translating().react(&source)
    );
    let refusal = angzarr_router::pb::RefusedCommand::default();
    assert_eq!(
        first_poll(router.dispatch_handle_refusal(&refusal)).await,
        translating().handle_refusal(&refusal)
    );

    let router = RouterBuilder::new()
        .process_manager(
            "fulfillment",
            conf::fulfillment_pm("1.0.0", conf::Sends::Nothing),
        )
        .build()
        .expect("one process manager");
    let delivery = conf::order_placed_delivery(&[2]);
    assert_eq!(
        first_poll(router.dispatch_record(&delivery)).await,
        conf::fulfillment_pm("1.0.0", conf::Sends::Nothing).record(&delivery)
    );

    let router = RouterBuilder::new()
        .projector("counter-view", conf::counter_projector(&["counter"]))
        .build()
        .expect("one projector");
    let run = conf::delivery("counter", 1);
    assert_eq!(
        first_poll(router.dispatch_project(&run)).await,
        conf::counter_projector(&["counter"]).dispatch(&run)
    );
}

/// Compiles only when `future` is `Send`.
fn sent<F: Future + Send>(future: F) -> F {
    future
}

// A server spawns dispatch onto a multi-threaded runtime: the router and its
// boxed components are shared across tasks, and every dispatch future is
// `Send`. The spawn compiling is half the test; its answer the other.
#[tokio::test(flavor = "multi_thread")]
async fn dispatch_spawns_on_a_multi_threaded_runtime() {
    let (answer, pending) = waiting();
    let router = Arc::new(
        RouterBuilder::new()
            .aggregate("remote", AwaitedAggregate::handling(pending))
            .build()
            .expect("one aggregate"),
    );
    let shared = Arc::clone(&router);
    let task =
        tokio::spawn(async move { sent(shared.dispatch_handle(&conf::increase_command(1))).await });
    answer.send(answered_with("spawned")).unwrap();
    assert_eq!(task.await.unwrap(), Ok(answered_with("spawned")));

    let policy: Arc<dyn PolicyService> = Arc::new(conf::order_policy(Default::default()));
    let task = tokio::spawn(async move {
        let source = conf::policy_event_source("test.counter.Increased", 1);
        sent(PolicyService::react(&*policy, &source, Deadline::NONE)).await
    });
    assert!(task.await.unwrap().is_ok());
}
