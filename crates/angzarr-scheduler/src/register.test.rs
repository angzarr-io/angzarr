//! What an application's registry holds once the scheduler is added.

use angzarr_embedded::Remote;
use angzarr_embedded::angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_embedded::angzarr_proto_transport_distributed::v1 as distributed;
use angzarr_embedded::v1::{CommandBook, ComponentKind, DeleteStreamRequest, ReferenceBook};
use angzarr_embedded::{GeneratedDescriptors as _, Misconfigured};
use angzarr_store_sqlite::sqlx::{query_scalar, sqlite::SqlitePoolOptions};

use super::*;
use crate::descriptors::DESCRIPTORS;
use crate::scheduler::Scheduler;

const LIST: &str = "projector-scheduler-list";
const DELIVERY: &str = "policy-scheduler-delivery";

/// A pool on a database in memory: one connection, as each has its own.
async fn pool() -> SqlitePool {
    let one = SqlitePoolOptions::new().max_connections(1);
    let opened = one.connect("sqlite::memory:").await;
    opened.expect("a database in memory")
}

/// Why: each of the three has the name that the specification declares: Delivery's
/// is in the id of every fact it sends, and under another a target would record an
/// alarm twice.
#[tokio::test]
async fn the_scheduler_its_list_and_delivery_are_registered() {
    let mut registry = Registry::new();
    register(&mut registry, pool().await).await.expect("added");
    let kinds = ["scheduler", LIST, DELIVERY].map(|name| registry.kind_of(name));
    let expected = [
        ComponentKind::Aggregate,
        ComponentKind::Projector,
        ComponentKind::Policy,
    ];
    assert_eq!(kinds, expected.map(Some));
}

/// Why: a list under a new name reads the history again only if its position is
/// another's too, and that goes by the component's name: a new table under the old
/// component would stay empty, and no alarm in it would ever fire.
#[tokio::test]
async fn a_list_of_another_name_is_another_component() {
    let mut registry = Registry::new();
    let added = register_with_list(&mut registry, pool().await, "scheduler-list-2").await;
    added.expect("added");
    assert_eq!(registry.kind_of(LIST), None);
    let listed = registry.kind_of("scheduler-list-2");
    assert_eq!(listed, Some(ComponentKind::Projector));
}

/// Why: a second scheduler in one application would fire each alarm twice over, so
/// it is refused at the start, by the name that is taken.
#[tokio::test]
async fn a_second_scheduler_is_refused() {
    let mut registry = Registry::new();
    register(&mut registry, pool().await).await.expect("added");
    let refused = register(&mut registry, pool().await).await;
    let taken = Misconfigured::DuplicateComponent {
        component: "scheduler".to_string(),
    };
    assert_eq!(refused, Err(SchedulerError::Misconfigured(taken)));
}

/// The tables that `pool`'s database has.
async fn tables(pool: &SqlitePool) -> i64 {
    let counted = query_scalar("SELECT count(*) FROM sqlite_schema WHERE type = 'table'");
    counted.fetch_one(pool).await.expect("counted")
}

/// `refused` names `taken` as the component that is registered already.
#[track_caller]
fn assert_taken(refused: Result<(), SchedulerError>, taken: &str) {
    let component = taken.to_string();
    let taken = Misconfigured::DuplicateComponent { component };
    assert_eq!(refused, Err(SchedulerError::Misconfigured(taken)));
}

/// Why: a host whose database cannot be reached as it starts tries again. A scheduler left
/// registered by the first try would have the second refused for its name, which
/// hides what is wrong, and no try would ever succeed.
#[tokio::test]
async fn a_try_that_failed_in_the_database_is_made_again() {
    let mut registry = Registry::new();
    let away = pool().await;
    away.close().await;
    let failed = register(&mut registry, away).await;
    assert!(
        matches!(&failed, Err(SchedulerError::List { list, .. }) if list == LIST),
        "{failed:?}"
    );
    let kinds = ["scheduler", LIST, DELIVERY].map(|name| registry.kind_of(name));
    assert_eq!(kinds, [None; 3]);
    let again = register(&mut registry, pool().await).await;
    assert_eq!(again, Ok(()));
}

/// Why: a list named as another of the scheduler's components is refused by the
/// registry. Its table would stay in the host's database, nobody's, and the
/// components registered before it would have the corrected try refused.
#[tokio::test]
async fn a_list_named_as_another_component_leaves_nothing() {
    for taken in ["scheduler", DELIVERY] {
        let pool = pool().await;
        let mut registry = Registry::new();
        let refused = register_with_list(&mut registry, pool.clone(), taken).await;
        assert_taken(refused, taken);
        assert_eq!(tables(&pool).await, 0, "{taken}");
        assert_eq!(register(&mut registry, pool).await, Ok(()), "{taken}");
    }
}

/// Why: the application's own component can have a name that the scheduler needs.
/// Whichever of the three it is, none is registered and no table is made.
#[tokio::test]
async fn a_name_that_the_application_has_already_leaves_nothing() {
    for taken in [LIST, DELIVERY] {
        let pool = pool().await;
        let mut registry = Registry::new();
        let mut own = DESCRIPTORS.descriptor(DELIVERY).expect("declared");
        own.name = taken.to_string();
        let policy = crate::delivery::Delivery;
        registry.policy(own, policy).expect("the application's");

        let refused = register(&mut registry, pool.clone()).await;
        assert_taken(refused, taken);
        assert_eq!(registry.kind_of("scheduler"), None, "{taken}");
        assert_eq!(tables(&pool).await, 0, "{taken}");
    }
}

/// Why: one aggregate has one owner. Where the application has a `scheduler`
/// already, here under another component's name or in another process, the
/// refusal leaves no table behind.
#[tokio::test]
async fn an_aggregate_that_is_taken_leaves_nothing() {
    let mut here = Registry::new();
    let mut own = DESCRIPTORS.descriptor("scheduler").expect("declared");
    own.name = "agg-scheduler".to_string();
    here.aggregate(own, Scheduler::default).expect("registered");
    let mut elsewhere = Registry::new();
    (elsewhere.remote("scheduler", Remote::new(Elsewhere))).expect("routed");

    for mut registry in [here, elsewhere] {
        let pool = pool().await;
        let refused = register(&mut registry, pool.clone()).await;
        assert_taken(refused, "scheduler");
        assert_eq!(registry.kind_of(DELIVERY), None);
        assert_eq!(tables(&pool).await, 0);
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
