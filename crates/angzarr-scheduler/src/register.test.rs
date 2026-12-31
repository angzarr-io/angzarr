//! What an application's registry holds once the scheduler is added.

use angzarr_embedded::Remote;
use angzarr_embedded::angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_embedded::angzarr_proto_transport_distributed::v1 as distributed;
use angzarr_embedded::v1::{CommandBook, ComponentKind, DeleteStreamRequest, ReferenceBook};
use angzarr_embedded::{GeneratedDescriptors as _, Misconfigured};

use super::*;
use crate::descriptors::DESCRIPTORS;
use crate::memory::MemoryAlarms;
use crate::scheduler::Scheduler;

const LIST: &str = "projector-scheduler-list";
const DELIVERY: &str = "policy-scheduler-delivery";

/// Why: each of the three has the name that the specification declares: Delivery's
/// is in the id of every fact it sends, and under another a target would record an
/// alarm twice.
#[tokio::test]
async fn the_scheduler_its_list_and_delivery_are_registered() {
    let mut registry = Registry::new();
    listed_in(&mut registry, MemoryAlarms::default())
        .await
        .expect("added");
    let kinds = ["agg-scheduler", LIST, DELIVERY].map(|name| registry.kind_of(name));
    let expected = [
        ComponentKind::Aggregate,
        ComponentKind::Projector,
        ComponentKind::Policy,
    ];
    assert_eq!(kinds, expected.map(Some));
}

/// Why: a second scheduler in one application would fire each alarm twice over, so
/// it is refused at the start, by the name that is taken.
#[tokio::test]
async fn a_second_scheduler_is_refused() {
    let mut registry = Registry::new();
    listed_in(&mut registry, MemoryAlarms::default())
        .await
        .expect("added");
    let refused = listed_in(&mut registry, MemoryAlarms::default()).await;
    assert_taken(refused, "agg-scheduler");
}

/// `refused` names `taken` as the component that is registered already.
#[track_caller]
fn assert_taken(refused: Result<Alarms, SchedulerError>, taken: &str) {
    let component = taken.to_string();
    let taken = Misconfigured::DuplicateComponent { component };
    assert_eq!(refused.err(), Some(SchedulerError::Misconfigured(taken)));
}

/// Why: a host whose database cannot be reached as it starts tries again. A scheduler left
/// registered by the first try would have the second refused for its name, which
/// hides what is wrong, and no try would ever succeed.
#[tokio::test]
async fn a_try_that_failed_in_the_database_is_made_again() {
    let mut registry = Registry::new();
    let table = MemoryAlarms::default();
    table.is_away(true);
    let failed = listed_in(&mut registry, table.clone()).await;
    assert!(
        matches!(&failed, Err(SchedulerError::List { list, .. }) if list == LIST),
        "{failed:?}"
    );
    let kinds = ["agg-scheduler", LIST, DELIVERY].map(|name| registry.kind_of(name));
    assert_eq!(kinds, [None; 3]);
    table.is_away(false);
    let again = listed_in(&mut registry, table).await;
    assert_eq!(again.err(), None);
}

/// Why: the application's own component can have a name that the scheduler needs.
/// Whichever of the three it is, none is registered and no table is made.
#[tokio::test]
async fn a_name_that_the_application_has_already_leaves_nothing() {
    for taken in [LIST, DELIVERY] {
        let table = MemoryAlarms::default();
        let mut registry = Registry::new();
        let mut own = DESCRIPTORS.descriptor(DELIVERY).expect("declared");
        own.name = taken.to_string();
        let policy = crate::delivery::Delivery;
        registry.policy(own, policy).expect("the application's");

        let refused = listed_in(&mut registry, table.clone()).await;
        assert_taken(refused, taken);
        assert_eq!(registry.kind_of("agg-scheduler"), None, "{taken}");
        assert!(!table.is_made(), "{taken}");
    }
}

/// Why: one aggregate has one owner. Where the application has a `scheduler`
/// already, here under another component's name or in another process, the
/// refusal leaves no table behind.
#[tokio::test]
async fn an_aggregate_that_is_taken_leaves_nothing() {
    let mut here = Registry::new();
    let mut own = DESCRIPTORS.descriptor("agg-scheduler").expect("declared");
    own.name = "own-scheduler".to_string();
    here.aggregate(own, Scheduler::default).expect("registered");
    let mut elsewhere = Registry::new();
    (elsewhere.remote("scheduler", Remote::new(Elsewhere))).expect("routed");

    for mut registry in [here, elsewhere] {
        let table = MemoryAlarms::default();
        let refused = listed_in(&mut registry, table.clone()).await;
        assert_taken(refused, "scheduler");
        assert_eq!(registry.kind_of(DELIVERY), None);
        assert!(!table.is_made());
    }
}

/// A process that has the scheduler's streams, and that no test calls.
struct Elsewhere;

/// The calls that [`Elsewhere`] answers, none of which is made.
macro_rules! never_called {
    ($($call:ident($asked:ty) -> $answer:ty),+ $(,)?) => {
        $(fn $call<'a>(
            &'a self,
            _: &'a $asked,
            _: Deadline,
        ) -> BoxFuture<'a, Result<$answer, CodedError>> {
            unreachable!("no test calls {}", stringify!($call))
        })+
    };
}

impl distributed::CommandHandlerCoordinatorService for Elsewhere {
    never_called! {
        handle(CommandBook) -> distributed::CommandResult,
        record(ReferenceBook) -> distributed::Accepted,
        handle_sync(distributed::HandleSyncRequest) -> distributed::CommandSyncResult,
        record_sync(distributed::RecordSyncRequest) -> distributed::AcceptedSync,
    }
}

impl distributed::StreamAdminService for Elsewhere {
    never_called! {
        end_stream(distributed::EndStreamRequest) -> distributed::EndStreamResponse,
        delete_stream(DeleteStreamRequest) -> distributed::DeleteStreamResponse,
    }
}
