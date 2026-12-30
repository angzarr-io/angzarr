//! The table, asked of the finished program in the shop's pods: the ordinary build, and
//! the one that deletes, as this test is built. A call works once its effect is seen, by
//! another way than its own answer.

use std::collections::BTreeMap;
use std::fmt::Debug;

use angzarr_component_serve_app::default_reservation::DefaultReservation;
use angzarr_component_serve_app::domain::shop::v1::{
    AggregateRoot as _, Bug, OrderClient, OrderPlaced, OrderRoot, Outputs, ReactorContext,
    Receipts, ReceiptsSends, Verdict,
};
use angzarr_component_serve_app::{adapters, descriptors};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    AggregateFrom, CatchUpBehind, CatchUpRequest, DeregisterAdminRequest, DiscardDeadLetterRequest,
    EndStreamRequest, GetComponentReadinessRequest, GetRuntimeReadinessRequest, IngestRequest,
    ListAdminRegistrationsRequest, ListComponentReadinessRequest, ListDeadLettersRequest,
    ListStreamsRequest, PositionRequest, Query, RegisterAdminRequest, ReplayDeadLettersRequest,
    ResumeSuspensionRequest, SubscribeRequest, SuspendAggregateRequest, SuspendStreamRequest,
    admin_registry_service_client::AdminRegistryServiceClient, catch_up_request,
    dead_letter_queue_service_client::DeadLetterQueueServiceClient,
    event_query_service_client::EventQueryServiceClient,
    event_stream_service_client::EventStreamServiceClient,
    ingest_service_client::IngestServiceClient,
    readiness_admin_service_client::ReadinessAdminServiceClient, replay_dead_letters_request,
    replayed_dead_letter, stream_admin_service_client::StreamAdminServiceClient, subscribe_request,
    subscribe_response, suspension_admin_service_client::SuspensionAdminServiceClient,
};
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::v1::{
    AngzarrDeadLetter, Cover, DeleteStreamRequest, ReadinessCondition, RuntimeCondition, Uuid,
    component_descriptor::Kind,
};
use angzarr_embedded::{
    GeneratedDescriptors as _, Misconfigured, Registry, SendOptions, type_name,
};
use angzarr_proto_status::from_status;
use tokio::sync::{mpsc, watch};
use tonic::transport::Channel;
use tonic::{Response, Status};

use super::{CALLS, SENT, Stands};
use crate::callers::{ANSWERED, id, order, sent_over, stock};
use crate::program::{Lines, SAFETY_NET, channel, until};
use crate::world::{Broker, World};

const POLICY: &str = "policy-order-stock";
const RECEIPTS: &str = "reactor-order-receipt";
const PLACED: &str = "shop.v1.OrderPlaced";
const SHORT: &str = "shop.v1.OrderShort";
const ENDED: &str = "io.angzarr.v1.StreamEnded";
const DELETE: &str = "io.angzarr.v1.DeleteStreamRequest";
const DELETED: &str = "io.angzarr.v1.StreamDeleted";

/// At how many streams the core stops for good, unless it is told otherwise.
const UNTIL_SUSPENDED: u32 = 128;

/// What was found of each call: nothing where its effect was seen, else what it was
/// refused with.
#[derive(Default)]
struct Asked(BTreeMap<&'static str, Option<String>>);

impl Asked {
    /// The effect of `call` was seen.
    fn works(&mut self, call: &'static str) {
        assert!(self.0.insert(call, None).is_none(), "{call}, twice");
    }

    /// `call` was refused `with` this.
    fn refused(&mut self, call: &'static str, with: impl Into<String>) {
        let before = self.0.insert(call, Some(with.into()));
        assert!(before.is_none(), "{call}, twice");
    }

    /// `call` was refused as `answered` says.
    fn refuses<T: Debug>(&mut self, call: &'static str, answered: Result<Response<T>, Status>) {
        let Err(status) = answered else {
            panic!("{call} is answered: it wants another row, and its effect seen");
        };
        let error = from_status(&status);
        let with = match error.key.as_str() {
            // No error of angzarr's: nothing there has the call.
            "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR" => format!("{:?}", status.code()),
            key => key.to_string(),
        };
        self.refused(call, with);
    }
}

/// Why (ruling 756): what the core promises is to hold in the finished program too, with a
/// business process, a database and a broker around it: the core's own tests cannot see
/// what the program forgot to pass on.
#[tokio::test(flavor = "multi_thread")]
async fn every_call_stands_in_the_finished_program_as_its_row_says() {
    // Both builds are asked with one database server beneath them.
    let name = match cfg!(feature = "delete") {
        true => "calls_deleting",
        false => "calls",
    };
    let mut world = World::open(name, Broker::nats()).await;
    let mut asked = Asked::default();
    commands_and_facts(&world, &mut asked).await;
    reads(&world, &mut asked).await;
    a_handler_that_fails(&mut world, &mut asked).await;
    what_a_handler_sends(&mut world, &mut asked).await;
    a_streams_end(&world, &mut asked).await;
    a_streams_delete(&world, &mut asked).await;
    not_offered(&world, &mut asked).await;
    a_process_that_is_lost(&mut world, &mut asked).await;

    let rows = CALLS
        .iter()
        .chain(&SENT)
        .map(|(call, stands)| match stands {
            Stands::Works => (*call, None),
            Stands::Refused { with, .. } => (*call, Some(with.to_string())),
        });
    assert_eq!(asked.0, rows.collect(), "what was found, and the rows");
}

/// Order 1 is placed and told of a shortage; nobody can be waited for.
async fn commands_and_facts(world: &World, asked: &mut Asked) {
    let orders = OrderClient::new(sent_over("order", &channel(world.calls("order"))));
    let root = || OrderRoot::of(id(1));
    world.callers.receives("lamp", 100_000).await;
    world.callers.orders(1, "lamp", 1).await;
    let events = async || world.callers.events(1).await.expect("read");
    assert_eq!(events().await, [PLACED]);
    asked.works("CommandHandlerCoordinatorService.Handle");

    let fact = orders.record_shortage(root()).left(4);
    fact.send_with(SendOptions::new("a count").within(ANSWERED))
        .await
        .expect("recorded");
    assert_eq!(events().await, [PLACED, SHORT]);
    asked.works("CommandHandlerCoordinatorService.Record");

    let command = orders.place_order(root()).item("lamp").quantity(1);
    let waits = SendOptions::new(id(2)).within(ANSWERED).wait_for([POLICY]);
    let refused = command.send_with(waits).await.expect_err("nobody waits");
    asked.refused(
        "CommandHandlerCoordinatorService.HandleSync",
        refused.code(),
    );
    let fact = orders.record_shortage(root()).left(4);
    let waits = SendOptions::new("another count")
        .within(ANSWERED)
        .wait_for([POLICY]);
    let refused = fact.send_with(waits).await.expect_err("nobody waits");
    asked.refused(
        "CommandHandlerCoordinatorService.RecordSync",
        refused.code(),
    );
    assert_eq!(events().await, [PLACED, SHORT], "a refusal leaves nothing");
}

/// Order 1's events are read, its stream is listed, and order 2 is heard of as it comes.
async fn reads(world: &World, asked: &mut Asked) {
    let at = channel(world.calls("order"));
    let mut queries = EventQueryServiceClient::new(at.clone());
    let query = Query {
        cover: Some(order(1)),
        ..Default::default()
    };
    let books = queries.get_events(query.clone()).await.expect("read");
    let mut books = books.into_inner();
    let mut read = Vec::new();
    while let Some(book) = books.message().await.expect("read") {
        let events = book.pages.iter().filter_map(page_event);
        read.extend(events.map(|event| type_name(&event.type_url).to_string()));
    }
    assert_eq!(read, [PLACED, SHORT]);
    asked.works("EventQueryService.GetEvents");
    let book = queries.get_event_book(query).await;
    asked.refuses("EventQueryService.GetEventBook", book);

    let heads = queries.list_streams(ListStreamsRequest::default()).await;
    let mut heads = heads.expect("listed").into_inner();
    let head = heads.message().await.expect("listed").expect("order 1");
    let root = head.cover.and_then(|cover| cover.root);
    let last = head.last_sequence.map(|last| last.sequence);
    assert_eq!((root, last), (order(1).root, Some(1)));
    assert_eq!(heads.message().await.expect("listed"), None);
    asked.works("EventQueryService.ListStreams");

    let target = subscribe_request::Target::Aggregate(AggregateFrom {
        aggregate: "order".to_string(),
    });
    let target = Some(target);
    let mut streams = EventStreamServiceClient::new(at);
    let heard = streams.subscribe(SubscribeRequest { target }).await;
    let mut heard = heard.expect("subscribed").into_inner();
    let first = heard.message().await.expect("open").and_then(|it| it.what);
    let connected = matches!(first, Some(subscribe_response::What::Connected(_)));
    assert!(connected, "{first:?}");
    world.callers.orders(2, "lamp", 1).await;
    let next = tokio::time::timeout(SAFETY_NET, heard.message()).await;
    let next = next.expect("in time").expect("open");
    let Some(subscribe_response::What::Events(book)) = next.and_then(|it| it.what) else {
        panic!("no events");
    };
    assert_eq!(book.cover.and_then(|cover| cover.root), order(2).root);
    asked.works("EventStreamService.Subscribe");
}

/// A reactor that says which order it handled, unless it is broken.
struct Receipt {
    handled: mpsc::UnboundedSender<Cover>,
    broken: watch::Receiver<bool>,
}

impl Receipts for Receipt {
    async fn order_placed_verdict(
        &self,
        _: &OrderPlaced,
        _: &ReactorContext,
    ) -> Result<Verdict<Outputs<ReceiptsSends>>, Bug> {
        match *self.broken.borrow() {
            true => Err(Bug::new("broken")),
            false => Ok(Verdict::Deliver),
        }
    }

    async fn order_placed(
        &self,
        _: &OrderPlaced,
        ctx: &ReactorContext,
    ) -> Result<Outputs<ReceiptsSends>, Bug> {
        let stream = ctx.trigger().stream.clone().expect("a stream");
        // Nobody listens any more once the reactor has been asked for its part.
        let _ = self.handled.send(stream);
        Ok(Outputs::new())
    }
}

/// The next `count` streams that the reactor handled, by root.
async fn next(handled: &mut mpsc::UnboundedReceiver<Cover>, count: usize) -> Vec<Option<Uuid>> {
    let mut roots = Vec::new();
    for _ in 0..count {
        let next = tokio::time::timeout(SAFETY_NET, handled.recv()).await;
        roots.push(next.expect("in time").expect("the reactor runs").root);
    }
    roots.sort_unstable_by_key(|root| format!("{root:?}"));
    roots
}

/// A reactor that comes late is given what was before it; it breaks, is suspended, and is
/// let go on once it is mended, its dead letters after that.
async fn a_handler_that_fails(world: &mut World, asked: &mut Asked) {
    world.adds(RECEIPTS, RECEIPTS, Vec::new()).await;
    let (handled, mut handles) = mpsc::unbounded_channel();
    let (breaks, broken) = watch::channel(false);
    world.stand_in(RECEIPTS, adapters::Receipts(Receipt { handled, broken }));
    world.works(RECEIPTS).await;
    let at = channel(world.management(RECEIPTS));
    let component = RECEIPTS.to_string();

    let mut readiness = ReadinessAdminServiceClient::new(at.clone());
    let everything = CatchUpRequest {
        component: component.clone(),
        scope: Some(catch_up_request::Scope::Behind(CatchUpBehind::default())),
    };
    let caught = readiness.catch_up(everything).await.expect("begun");
    let mut caught = caught.into_inner();
    while caught.message().await.expect("caught up").is_some() {}
    let mut old = vec![order(1).root, order(2).root];
    old.sort_unstable_by_key(|root| format!("{root:?}"));
    assert_eq!(next(&mut handles, 2).await, old);
    asked.works("ReadinessAdminService.CatchUp");

    breaks.send_replace(true);
    let broken = 1001..1001 + UNTIL_SUSPENDED;
    for n in broken.clone() {
        world.callers.orders(n, "lamp", 1).await;
    }
    let stands = GetComponentReadinessRequest {
        component: component.clone(),
    };
    let suspended = async || {
        let mut readiness = readiness.clone();
        let stands = readiness.get_component_readiness(stands.clone()).await;
        let conditions = stands.expect("answered").into_inner().conditions;
        conditions.contains(&ReadinessCondition::Suspended.into())
    };
    until("it is suspended", async || suspended().await.then_some(())).await;
    asked.works("ReadinessAdminService.GetComponentReadiness");

    let queue = DeadLetterQueueServiceClient::new(at.clone());
    let letter = only_letter(&queue, order(broken.start)).await;
    assert_eq!(letter.handler, RECEIPTS);
    asked.works("DeadLetterQueueService.ListDeadLetters");

    breaks.send_replace(false);
    let whole = ResumeSuspensionRequest {
        component,
        ..Default::default()
    };
    let mut suspensions = SuspensionAdminServiceClient::new(at);
    let resumed = suspensions.resume_suspension(whole).await;
    resumed.expect("lifted");
    assert!(!suspended().await, "it goes on");
    world.callers.orders(3, "lamp", 1).await;
    assert_eq!(next(&mut handles, 1).await, [order(3).root]);
    asked.works("SuspensionAdminService.ResumeSuspension");

    replayed(&queue, letter.id).await;
    assert_eq!(next(&mut handles, 1).await, [order(broken.start).root]);
    asked.works("DeadLetterQueueService.ReplayDeadLetters");
    a_letter_thrown_out(&queue, order(broken.start + 1), asked).await;
}

/// The dead letter `id` is handled as an operator puts it back.
async fn replayed(queue: &DeadLetterQueueServiceClient<Channel>, id: i64) {
    let which = Some(replay_dead_letters_request::Which::Id(id));
    let mut queue = queue.clone();
    let replayed = queue.replay_dead_letters(ReplayDeadLettersRequest { which });
    let mut replayed = replayed.await.expect("begun").into_inner();
    let answer = replayed.message().await.expect("tried").expect("one");
    let outcome = answer.outcome;
    let done = matches!(outcome, Some(replayed_dead_letter::Outcome::Handled(_)));
    assert!(done, "{outcome:?}");
}

/// The dead letters of `stream`.
async fn letters(
    queue: &DeadLetterQueueServiceClient<Channel>,
    stream: Cover,
) -> Vec<AngzarrDeadLetter> {
    let its = ListDeadLettersRequest {
        stream: Some(stream),
        ..Default::default()
    };
    let listed = queue.clone().list_dead_letters(its).await;
    listed.expect("listed").into_inner().dead_letters
}

/// The one dead letter of `stream`.
async fn only_letter(
    queue: &DeadLetterQueueServiceClient<Channel>,
    stream: Cover,
) -> AngzarrDeadLetter {
    let mut letters = letters(queue, stream).await;
    assert_eq!(letters.len(), 1, "{letters:?}");
    letters.remove(0)
}

/// An operator throws out the one dead letter of `stream`.
async fn a_letter_thrown_out(
    queue: &DeadLetterQueueServiceClient<Channel>,
    stream: Cover,
    asked: &mut Asked,
) {
    let letter = only_letter(queue, stream.clone()).await;
    let thrown_out = DiscardDeadLetterRequest {
        id: letter.id,
        ..Default::default()
    };
    let discarded = queue.clone().discard_dead_letter(thrown_out).await;
    discarded.expect("thrown out");
    assert_eq!(letters(queue, stream).await, []);
    asked.works("DeadLetterQueueService.DiscardDeadLetter");
}

/// The policy, in a pod of its own, reserves stock, tells an order that there is too
/// little, and has the stock of an item deleted. The ordinary build does not start it, as
/// it declares deletes; there one that declares none stands in for it.
async fn what_a_handler_sends(world: &mut World, asked: &mut Asked) {
    if !cfg!(feature = "delete") {
        a_policy_that_deletes_is_not_started(world, asked).await;
        world.stand_in(POLICY, keeping_all);
        world.restart_coordinator(POLICY, &Lines::default()).await;
    }
    world.callers.receives("chair", 5).await;
    world.callers.orders(11, "chair", 3).await;
    assert_eq!(world.reserved("chair", 1).await, [3]);
    asked.works("a handler's command");

    world.callers.orders(12, "chair", 4).await;
    let told = async || (world.callers.events(12).await).filter(|events| events.len() > 1);
    assert_eq!(until("the order is told", told).await, [PLACED, SHORT]);
    asked.works("a handler's fact");

    if cfg!(feature = "delete") {
        world.callers.recalls(13, "chair").await;
        let all = async || world.callers.all_of("chair").await;
        let deleted = async || all().await.filter(|events| events == &[DELETED]);
        until("the stock is deleted", deleted).await;
        asked.works("a handler's delete");
    }
}

/// The policy's coordinator says that it has no use for one that deletes.
async fn a_policy_that_deletes_is_not_started(world: &mut World, asked: &mut Asked) {
    let Some((delete, Stands::Refused { with, .. })) = SENT.last() else {
        panic!("this build deletes nothing");
    };
    let lines = Lines::default();
    world.replace_coordinator(POLICY, &lines).await;
    let said = || lines.all().iter().any(|line| line.contains(with));
    until("the log says so", async || said().then_some(())).await;
    asked.refused(delete, *with);
}

/// The shop's policy, which declares every message of its own but the delete.
fn keeping_all(registry: &mut Registry) -> Result<(), Misconfigured> {
    let mut descriptor = descriptors::DESCRIPTORS.descriptor(POLICY)?;
    let Some(Kind::Policy(policy)) = &mut descriptor.kind else {
        panic!("a policy: {descriptor:?}");
    };
    policy.sends.retain(|sent| sent != DELETE);
    let policy = adapters::Reservation(DefaultReservation);
    registry.policy(descriptor, policy).map(|_| ())
}

/// Order 2 ends, and takes nothing more.
async fn a_streams_end(world: &World, asked: &mut Asked) {
    let mut admin = StreamAdminServiceClient::new(channel(world.management("order")));
    let end = EndStreamRequest {
        stream: Some(order(2)),
        request_id: Some(id(21)),
        ..Default::default()
    };
    admin.end_stream(end).await.expect("ended");
    let events = async || world.callers.events(2).await.expect("read");
    assert_eq!(events().await, [PLACED, ENDED]);
    let orders = OrderClient::new(sent_over("order", &channel(world.calls("order"))));
    let late = orders.place_order(OrderRoot::of(id(2)));
    let options = SendOptions::new(id(22)).within(ANSWERED);
    let late = late.item("lamp").quantity(1).send_with(options).await;
    late.expect_err("it has ended");
    assert_eq!(events().await, [PLACED, ENDED]);
    asked.works("StreamAdminService.EndStream");
}

/// An operator deletes the stock of an item.
async fn a_streams_delete(world: &World, asked: &mut Asked) {
    world.callers.receives("table", 5).await;
    let mut admin = StreamAdminServiceClient::new(channel(world.management("stock")));
    let delete = DeleteStreamRequest {
        stream: Some(stock("table")),
        request_id: Some(id(31)),
        ..Default::default()
    };
    let answered = admin.delete_stream(delete).await;
    let events = world.callers.all_of("table").await.expect("read");
    if cfg!(feature = "delete") {
        answered.expect("deleted");
        assert_eq!(events, [DELETED]);
        asked.works("StreamAdminService.DeleteStream");
    } else {
        assert_eq!(events, ["shop.v1.StockReceived"]);
        asked.refuses("StreamAdminService.DeleteStream", answered);
    }
}

/// What an operator is told that the program does not have.
async fn not_offered(world: &World, asked: &mut Asked) {
    let at = channel(world.management(POLICY));
    let mut suspensions = SuspensionAdminServiceClient::new(at.clone());
    let stream = suspensions.suspend_stream(SuspendStreamRequest::default());
    asked.refuses("SuspensionAdminService.SuspendStream", stream.await);
    let whole = suspensions.suspend_aggregate(SuspendAggregateRequest::default());
    asked.refuses("SuspensionAdminService.SuspendAggregate", whole.await);
    let mut readiness = ReadinessAdminServiceClient::new(at.clone());
    let all = readiness.list_component_readiness(ListComponentReadinessRequest::default());
    asked.refuses("ReadinessAdminService.ListComponentReadiness", all.await);
    let mut ingests = IngestServiceClient::new(at.clone());
    let stands = ingests.position(PositionRequest::default());
    asked.refuses("IngestService.Position", stands.await);
    let taken = ingests.ingest(IngestRequest::default());
    asked.refuses("IngestService.Ingest", taken.await);
    let mut registry = AdminRegistryServiceClient::new(at);
    let one = registry.register_admin(RegisterAdminRequest::default());
    asked.refuses("AdminRegistryService.RegisterAdmin", one.await);
    let one = registry.deregister_admin(DeregisterAdminRequest::default());
    asked.refuses("AdminRegistryService.DeregisterAdmin", one.await);
    let all = registry.list_admin_registrations(ListAdminRegistrationsRequest::default());
    asked.refuses("AdminRegistryService.ListAdminRegistrations", all.await);
}

/// The stock's business process ends, and its coordinator says that it has none.
async fn a_process_that_is_lost(world: &mut World, asked: &mut Asked) {
    let at = channel(world.management("stock"));
    let conditions = async || {
        let mut readiness = ReadinessAdminServiceClient::new(at.clone());
        let stands = readiness.get_runtime_readiness(GetRuntimeReadinessRequest::default());
        stands.await.expect("answered").into_inner().conditions
    };
    assert_eq!(conditions().await, [0; 0], "all is well");
    world.loses("stock");
    let lost = [i32::from(RuntimeCondition::Unregistered)];
    let told = async || (conditions().await == lost).then_some(());
    until("it is told", told).await;
    asked.works("ReadinessAdminService.GetRuntimeReadiness");
}
