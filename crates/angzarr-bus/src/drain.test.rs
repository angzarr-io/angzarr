//! A drain to the heads: a stop fired once every subscription has handled up
//! to the stream heads read at the start, and not before.

use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{EventStore, Mark, PositionKey, PositionStore, StreamRef, Write};
use angzarr_proto::v1::{event_page, Cover, EventPage, Sequence, Uuid};
use angzarr_proto::Any;
use coded_diagnostic::Report as Cause;

use super::*;
use crate::standing::Standing;
use crate::{Failed, Outcome};

fn stream(aggregate: &str, n: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(Uuid::from_bytes([n; 16])),
        edition: None,
    }
}

async fn append(store: &MemoryStore, stream: &Cover, count: u64) {
    let sref = StreamRef::try_from(stream).unwrap();
    for _ in 0..count {
        let head = EventStore::head(store, sref).await.unwrap().next_sequence;
        let page = [EventPage {
            sequence: Some(Sequence::at(head)),
            body: Some(event_page::Body::Event(Any::default())),
            meta: None,
        }];
        store
            .write(Write::append(sref.aggregate, sref, head, &page))
            .await
            .unwrap();
    }
}

async fn record(store: &MemoryStore, name: &str, stream: &Cover, mark: u64) {
    let sref = StreamRef::try_from(stream).unwrap();
    let key = PositionKey {
        handler: name,
        stream: sref,
    };
    let at = [Mark {
        stream: sref,
        expected: store.position(key).await.unwrap(),
        next: mark,
    }];
    store.write(Write::marks(name, &at)).await.unwrap();
}

fn handled<'a>(subscription: &'a str, stream: &'a Cover, sequence: u64) -> Report<'a> {
    Report::Handled {
        subscription,
        stream,
        sequence,
    }
}

fn failed(subscription: &str, stream: &Cover, sequence: u64, outcome: Outcome) -> Failed {
    Failed {
        subscription: subscription.to_string(),
        stream: stream.clone(),
        sequence: Some(sequence),
        cause: Cause::new("angzarr-bus-test-failed"),
        status: None,
        outcome,
    }
}

#[tokio::test]
async fn test_a_store_with_nothing_to_serve_is_drained_at_once() {
    let store = MemoryStore::new();
    let scope = Scope::aggregate("account");
    let (stop, _report) = drain_to_heads(&store, &Standing::default(), &[("probe", &scope)])
        .await
        .unwrap();
    assert!(stop.is_fired());
}

#[tokio::test]
async fn test_a_subscription_already_at_the_heads_is_drained_at_once() {
    let store = MemoryStore::new();
    let a = stream("account", 1);
    append(&store, &a, 2).await;
    record(&store, "probe", &a, 2).await;
    let scope = Scope::aggregate("account");
    let (stop, _report) = drain_to_heads(&store, &Standing::default(), &[("probe", &scope)])
        .await
        .unwrap();
    assert!(stop.is_fired());
}

#[tokio::test]
async fn test_the_stop_fires_when_the_last_event_before_the_heads_is_handled_and_not_before() {
    let store = MemoryStore::new();
    let a = stream("account", 1);
    append(&store, &a, 3).await;
    let scope = Scope::aggregate("account");
    let (stop, mut report) = drain_to_heads(&store, &Standing::default(), &[("probe", &scope)])
        .await
        .unwrap();
    assert!(!stop.is_fired());
    report(&handled("probe", &a, 0));
    report(&handled("probe", &a, 1));
    assert!(!stop.is_fired(), "two of three");
    report(&handled("probe", &a, 2));
    assert!(stop.is_fired());
}

#[tokio::test]
async fn test_a_stored_mark_is_where_the_subscription_starts() {
    let store = MemoryStore::new();
    let a = stream("account", 1);
    append(&store, &a, 3).await;
    record(&store, "probe", &a, 2).await;
    let scope = Scope::aggregate("account");
    let (stop, mut report) = drain_to_heads(&store, &Standing::default(), &[("probe", &scope)])
        .await
        .unwrap();
    assert!(!stop.is_fired());
    report(&handled("probe", &a, 2));
    assert!(stop.is_fired(), "only the third was owed");
}

#[tokio::test]
async fn test_every_subscription_and_every_stream_of_its_scope_is_waited_for() {
    let store = MemoryStore::new();
    let (a, b) = (stream("account", 1), stream("account", 2));
    append(&store, &a, 1).await;
    append(&store, &b, 1).await;
    let scope = Scope::aggregate("account");
    let (stop, mut report) = drain_to_heads(
        &store,
        &Standing::default(),
        &[("one", &scope), ("two", &scope)],
    )
    .await
    .unwrap();
    report(&handled("one", &a, 0));
    report(&handled("one", &b, 0));
    report(&handled("two", &a, 0));
    assert!(!stop.is_fired(), "two has not handled b");
    report(&handled("two", &b, 0));
    assert!(stop.is_fired());
}

#[tokio::test]
async fn test_streams_outside_a_subscriptions_scope_are_not_waited_for() {
    let store = MemoryStore::new();
    append(&store, &stream("shelf", 1), 5).await;
    let a = stream("account", 1);
    append(&store, &a, 1).await;
    let scope = Scope::aggregate("account");
    let (stop, mut report) = drain_to_heads(&store, &Standing::default(), &[("probe", &scope)])
        .await
        .unwrap();
    report(&handled("probe", &a, 0));
    assert!(stop.is_fired());
}

#[tokio::test]
async fn test_an_event_failed_and_passed_counts_as_served() {
    let store = MemoryStore::new();
    let a = stream("account", 1);
    append(&store, &a, 1).await;
    let scope = Scope::aggregate("account");
    let (stop, mut report) = drain_to_heads(&store, &Standing::default(), &[("probe", &scope)])
        .await
        .unwrap();
    assert!(!stop.is_fired());
    report(&Report::Failed(&failed("probe", &a, 0, Outcome::Passed)));
    assert!(stop.is_fired(), "its position moved past the event");
}

#[tokio::test]
async fn test_a_held_or_dead_lettered_failure_is_not_served() {
    let store = MemoryStore::new();
    let a = stream("account", 1);
    append(&store, &a, 1).await;
    let scope = Scope::aggregate("account");
    let (stop, mut report) = drain_to_heads(&store, &Standing::default(), &[("probe", &scope)])
        .await
        .unwrap();
    report(&Report::Failed(&failed("probe", &a, 0, Outcome::Held)));
    report(&Report::Failed(&failed(
        "probe",
        &a,
        0,
        Outcome::DeadLettered,
    )));
    assert!(!stop.is_fired(), "its position did not move");
}

#[tokio::test]
async fn test_what_is_committed_after_the_heads_were_read_is_not_waited_for() {
    let store = MemoryStore::new();
    let a = stream("account", 1);
    append(&store, &a, 1).await;
    let scope = Scope::aggregate("account");
    let (stop, mut report) = drain_to_heads(&store, &Standing::default(), &[("probe", &scope)])
        .await
        .unwrap();
    append(&store, &a, 1).await;
    report(&handled("probe", &a, 0));
    assert!(stop.is_fired());
}

#[tokio::test]
async fn test_a_report_of_another_subscription_moves_nothing() {
    let store = MemoryStore::new();
    let a = stream("account", 1);
    append(&store, &a, 1).await;
    let scope = Scope::aggregate("account");
    let (stop, mut report) = drain_to_heads(&store, &Standing::default(), &[("probe", &scope)])
        .await
        .unwrap();
    report(&handled("other", &a, 0));
    assert!(!stop.is_fired());
}

/// Why: a serve's start catches nothing up (decision 14.166), so a drain
/// that only watched would wait forever on what was committed before it.
/// It asks the serve to catch up each stream a subscription is behind on,
/// to the head it waits for, and nothing of a stream already there.
#[tokio::test]
async fn test_each_stream_owed_is_asked_to_catch_up_to_its_head() {
    let store = MemoryStore::new();
    let (a, b) = (stream("account", 1), stream("account", 2));
    append(&store, &a, 3).await;
    append(&store, &b, 2).await;
    record(&store, "probe", &b, 2).await;
    let scope = Scope::aggregate("account");
    let standing = Standing::default();
    let (stop, _report) = drain_to_heads(&store, &standing, &[("probe", &scope)])
        .await
        .unwrap();
    assert!(!stop.is_fired());
    let asked: Vec<_> = (standing.take(|_| true).into_iter())
        .map(|asked| (asked.subscription.clone(), asked.stream.clone(), asked.head))
        .collect();
    assert_eq!(asked, [("probe".to_string(), a, 3)], "a alone, to its head");
}
