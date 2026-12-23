//! The host's resend of what its policies and process managers owe, on
//! its own clock: an owner with no further traffic still delivers an
//! output its relay left owed (the owner's ruling).

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::CommandHandlerService;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::policy::{fact, PolicyDispatch};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    component_descriptor, AggregateDescriptor, ComponentDescriptor, EventDescriptor,
    FactDescriptor, PolicyDescriptor, StateDescriptor,
};
use angzarr_embedded::{Any, CommitNotify, OnRetryable, Outbox, Registry};
use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::memory::MemoryStore;

use crate::app::runtime_health_tests::Gated;
use crate::seating::{cover, pages, registry, sampled, send, SEATED};
use crate::App;

const BOOK: &str = "test.ledger.v1.Book";
const BOOKED: &str = "test.ledger.v1.Booked";
const POLICY: &str = "saga-table-ledger";

fn any(type_name: &str) -> Any {
    Any {
        type_url: format!("/{type_name}"),
        value: Default::default(),
    }
}

/// A ledger recording each Book fact as Booked: a fact is never refused,
/// so one not recorded is owed and sent again, never dead-lettered
/// (decision 14.120).
struct Ledger;

impl CommandHandlerService for Ledger {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move { unreachable!("it takes no commands") })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::RecordResponse {
                accepted: Some(cpb::Accepted {
                    events: vec![any(BOOKED)],
                    ..cpb::Accepted::default()
                }),
                rules_version: "1".to_string(),
            })
        })
    }
}

fn ledger_descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: "Ledger".to_string(),
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: "ledger".to_string(),
            state: Some(StateDescriptor {
                type_name: "test.ledger.v1.State".to_string(),
            }),
            commands: Vec::new(),
            events: vec![EventDescriptor {
                type_name: BOOKED.to_string(),
                commutes_with: Vec::new(),
            }],
            facts: vec![FactDescriptor {
                type_name: BOOK.to_string(),
                emits: vec![BOOKED.to_string()],
                ..FactDescriptor::default()
            }],
        })),
    }
}

/// The policy from the table to the ledger: each Seated books a fact.
fn booking() -> PolicyDispatch {
    PolicyDispatch::new(POLICY)
        .sending([BOOK])
        .on_event("table", SEATED, |_, page| {
            let root = page.cover.and_then(|c| c.root.clone());
            Ok(vec![fact(root, any(BOOK))])
        })
}

fn booking_descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: POLICY.to_string(),
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Policy(PolicyDescriptor {
            input_aggregates: vec!["table".to_string()],
            sends: vec![BOOK.to_string()],
            per_call: 0,
        })),
    }
}

/// The table and the player, the ledger, and the booking policy from the
/// table to the ledger.
fn booked() -> Registry {
    let mut registry = registry();
    let ledger = registry.command_handler("ledger", Ledger, ledger_descriptor());
    ledger.unwrap();
    (registry.described_policy(booking_descriptor(), booking())).unwrap();
    registry
}

/// The ledger's pages in `store`.
fn ledger_pages(store: &MemoryStore) -> usize {
    pages(store, &cover("ledger")).len()
}

/// The owner's ruling (the host-clock resend): an owner with no further
/// traffic must still deliver its owed outputs. An App
/// whose booking policy's fact to the ledger is not recorded (the
/// ledger's write unavailable, no retries) leaves it owed; with no
/// further call, nothing is sent until the host's clock lets the resend
/// run, and then the ledger records it and nothing is owed. Guards an
/// owed output stranded until its owner's next event or the next start,
/// and a resend run on a clock of angzarr's own.
#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_policys_owed_output_is_sent_on_the_hosts_clock() {
    let timer = Gated::default();
    let once = OnRetryable {
        max_retries: 0,
        ..OnRetryable::default()
    };
    let app = App::builder(Arc::new(FaultyStore::new(MemoryStore::new())), booked())
        .spawn_on(crate::counted::current())
        .time_with(Arc::new(timer.clone()))
        .on_retryable(once)
        .start()
        .await
        .unwrap();
    // The table's write and the policy's outbox write land; the ledger's
    // write of the fact does not.
    app.store()
        .fail([Fault::Sound, Fault::Sound, Fault::Unavailable]);
    let at = sampled(1);
    let seat = app.handle(send("table", 1, "test.table.v1.Seat"), &at);
    seat.await.expect("the caller's answer is its decision");
    let inner = app.store().inner();
    app.quiet().await;
    assert_eq!(ledger_pages(inner), 0, "the fact owed, not recorded");
    let owed = Outbox::pending(inner, 10).await.unwrap();
    assert_eq!(owed.len(), 1, "owed in the outbox: {owed:?}");
    // Nothing but the host's clock moves it: no call, no event.
    tokio::task::yield_now().await;
    assert_eq!(ledger_pages(inner), 0, "not before the host's clock");

    timer.open();
    resent(inner).await;
    app.shutdown(std::time::Duration::ZERO).await;
}

/// `inner`'s ledger recorded once and nothing owed, waited for commit by
/// commit within a test's patience: what the host's resend comes to. Each
/// of the resend's writes is a commit: the ledger's, then the entry
/// cleared.
async fn resent(inner: &MemoryStore) {
    let resent = async {
        loop {
            let committed = inner.next_commit();
            let owed = Outbox::pending(inner, 10).await.unwrap();
            if ledger_pages(inner) == 1 && owed.is_empty() {
                return;
            }
            committed.await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(10), resent).await;
    let owed = Outbox::pending(inner, 10).await.unwrap();
    assert!(
        waited.is_ok(),
        "never resent: {} pages, owed {owed:?}",
        ledger_pages(inner)
    );
}

/// Why: a host that has shut its App down may move, back up or delete the
/// store's file, and a kernel it took from the App and kept must not hold
/// the file open under it: a kernel is given its store at each call, and
/// keeps none.
#[tokio::test]
async fn a_kernel_kept_after_shutdown_keeps_no_store() {
    let store = Arc::new(MemoryStore::new());
    let held = Arc::downgrade(&store);
    let app = App::builder(store, booked())
        .spawn_on(crate::counted::current())
        .start()
        .await
        .unwrap();
    let at = sampled(1);
    let seat = app.handle(send("table", 1, "test.table.v1.Seat"), &at);
    seat.await.expect("the store is open and used");
    let kernel = app.kernel();
    app.shutdown(Duration::ZERO).await;
    assert_eq!(held.strong_count(), 0, "the store is let go");
    drop(kernel);
}
