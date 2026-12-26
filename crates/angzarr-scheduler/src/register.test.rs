//! What an application's registry holds once the scheduler is added.

use angzarr_embedded::Misconfigured;
use angzarr_embedded::v1::ComponentKind;
use angzarr_store_sqlite::sqlx::sqlite::SqlitePoolOptions;

use super::*;

const LIST: &str = "projector-scheduler-list";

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
    let kinds = ["scheduler", LIST, "policy-scheduler-delivery"].map(|name| registry.kind_of(name));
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
