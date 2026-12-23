//! Projectors written by hand as the generated `ProjectorService`, run
//! after the commit and awaited before the call returns: a failure is the
//! caller's error with the events committed, one projector's failure does
//! not stop the others, and each is handed the books of the aggregates it
//! is registered for, and of no other.

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::toys::Declares as _;
use crate::Settings;
use std::sync::{Arc, Mutex};

use coded_diagnostic::Diagnostic as _;

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, ledger, ledger_root, registry, set, Account, AccountCmd, Edit, Ledger,
    Shelf,
};
use crate::v1::{CommandBook, Cover};
use crate::{Aggregate, Answer, Failure, Kernel, MemoryDeadLetters, Payload, Registry};

/// A projector keeping the aggregate of each book it is handed, or, when
/// `failing`, failing every book with its bug.
#[derive(Clone)]
struct Books {
    name: &'static str,
    failing: bool,
    seen: Arc<Mutex<Vec<String>>>,
}

impl Books {
    /// A healthy projector named `name`.
    fn named(name: &'static str) -> Books {
        Books {
            name,
            failing: false,
            seen: Arc::default(),
        }
    }

    /// A projector named `name` failing every book.
    fn failing(name: &'static str) -> Books {
        Books {
            failing: true,
            ..Books::named(name)
        }
    }

    /// The aggregates of the books it was handed, in order.
    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

impl crate::angzarr_router::cpb::ProjectorService for Books {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            if self.failing {
                return Err(CodedError::bug("toy-view-down", []));
            }
            let events = request.events.clone().unwrap_or_default();
            let aggregate = events.cover.unwrap_or_default().aggregate;
            self.seen.lock().unwrap().push(aggregate);
            Ok(cpb::ProjectResponse::default())
        })
    }
}

impl crate::toys::Named for Books {
    fn name(&self) -> &str {
        self.name
    }
}

/// `book` handled at `seconds` through the kernel and `store`, its
/// handlers run beside it: what the call answered, and their failures.
fn reported<D: Aggregate>(
    store: &MemoryStore,
    registry: &Arc<Registry>,
    book: CommandBook,
    seconds: i64,
) -> (
    Result<Answer, Failure<std::convert::Infallible>>,
    Vec<angzarr_bus::Failed>,
) {
    let (log, reports) = (
        Arc::new(MemoryDeadLetters::new()),
        crate::toys::Reports::new(),
    );
    let answered = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told())
    .handle::<D, _>(store, book, &at(seconds))
    .ready();
    (answered, reports.failed())
}

/// [`reported`]'s answer alone.
fn handled<D: Aggregate>(
    store: &MemoryStore,
    registry: &Arc<Registry>,
    book: CommandBook,
    seconds: i64,
) -> Result<Answer, Failure<std::convert::Infallible>> {
    reported::<D>(store, registry, book, seconds).0
}

/// `Open`, command 1, to account 1.
fn open() -> CommandBook {
    command(cover("account", 1), AccountCmd::Open.to_any()).id(1)
}

/// A projector's failure is never the caller's (decision 14.171): the
/// call answers what it committed, the bus reports the failure naming the
/// projector, and those events stay committed; a coded bug is reported as
/// a handler's unhandled error.
#[test]
fn a_projectors_failure_is_reported_and_the_events_stay_committed() {
    let mut registry = registry();
    registry
        .handler_projector(&["account"], Books::failing("balances"))
        .unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let (answered, failures) = reported::<Account>(&store, &registry, open(), 1);
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[0].subscription, "balances");
    assert_eq!(
        failures[0].cause.code(),
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"
    );
    let answered = crate::toys::accepted(answered.expect("the call's own answer"));
    let books: Vec<_> = (answered.books().iter())
        .map(|book| (book.cover.clone(), book.pages.len()))
        .collect();
    assert_eq!(books, [(Some(cover("account", 1)), 1)], "the opening");
    assert_eq!(
        pages(&store, &cover("account", 1)).len(),
        1,
        "and it stays committed"
    );
}

/// One projector's failure does not stop the others: each still receives
/// its events, and every failure is reported, in registration order.
#[test]
fn a_projectors_failure_does_not_stop_the_others() {
    let trail = Books::named("trail");
    let mut registry = registry();
    registry
        .handler_projector(&["account"], Books::failing("balances"))
        .unwrap()
        .handler_projector(&["account"], Books::failing("audit"))
        .unwrap()
        .handler_projector(&["account"], trail.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let (answered, failures) = reported::<Account>(&store, &registry, open(), 1);
    assert!(answered.is_ok(), "the call's own answer: {answered:?}");
    let names: Vec<_> = (failures.iter())
        .map(|failed| failed.subscription.as_str())
        .collect();
    assert_eq!(names, ["balances", "audit"]);
    assert_eq!(trail.seen(), ["account"], "the healthy one still received");
}

/// A hand-written projector registered for several source aggregates
/// (`Registry::described_projector`) is handed each committed book of every
/// one of them, and of no other.
#[test]
fn a_hand_written_projector_projects_the_aggregates_it_is_registered_for() {
    let books = Books::named("books");
    let mut registry = registry();
    registry
        .handler_projector(&["account", "ledger"], books.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    handled::<Account>(&store, &registry, open(), 1).unwrap();
    let record = ledger::Record {
        source_sequence: 0,
        cents: 5,
    };
    let to_ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    handled::<Ledger>(
        &store,
        &registry,
        command(to_ledger, record.to_any()).id(2),
        2,
    )
    .unwrap();
    handled::<Shelf>(
        &store,
        &registry,
        command(cover("shelf", 1), set("pens", 3)).id(3),
        3,
    )
    .unwrap();
    assert_eq!(books.seen(), ["account", "ledger"]);
}

/// A projector keeping the payload of every event it is handed, as the
/// `Bytes` it arrived in (a refcount on them, never a copy).
#[derive(Clone)]
struct Payloads {
    name: &'static str,
    seen: Arc<Mutex<Vec<prost::bytes::Bytes>>>,
}

impl Payloads {
    fn named(name: &'static str) -> Payloads {
        Payloads {
            name,
            seen: Arc::default(),
        }
    }

    /// The payloads it was handed, in order.
    fn seen(&self) -> Vec<prost::bytes::Bytes> {
        self.seen.lock().unwrap().clone()
    }
}

impl crate::angzarr_router::cpb::ProjectorService for Payloads {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let pages = request.events.iter().flat_map(|book| &book.pages);
            let payloads = pages.filter_map(crate::angzarr_router::page_event);
            let mut seen = self.seen.lock().unwrap();
            seen.extend(payloads.map(|any| any.value.clone()));
            Ok(cpb::ProjectResponse::default())
        })
    }
}

impl crate::toys::Named for Payloads {
    fn name(&self) -> &str {
        self.name
    }
}

/// Why: one committed book fans out to every projector over its aggregate,
/// each handed its own copy of the book. The payload is `Bytes`, so that
/// copy is a refcount on the one encoding the aggregate produced, never a
/// copy of the payload per consumer: two projectors of one book are handed
/// payloads in the very same allocation. A payload type that copied on
/// clone (prost-types' `Vec<u8>`) hands each its own, and fails this.
#[test]
fn every_projector_of_a_book_shares_its_payloads_allocation() {
    let first = Payloads::named("first");
    let second = Payloads::named("second");
    let mut registry = registry();
    registry
        .handler_projector(&["account"], first.clone())
        .unwrap();
    registry
        .handler_projector(&["account"], second.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    handled::<Account>(&store, &registry, open(), 1).unwrap();
    let deposit = command(cover("account", 1), AccountCmd::Deposit(70).to_any()).id(2);
    handled::<Account>(&store, &registry, deposit, 2).unwrap();
    let (first, second) = (first.seen(), second.seen());
    assert_eq!(first, second, "both are handed the same events");
    let deposited = first.last().expect("the deposit's event");
    assert!(!deposited.is_empty(), "a payload with bytes to share");
    let shared = second.last().expect("the deposit's event");
    assert_eq!(
        deposited.as_ptr(),
        shared.as_ptr(),
        "the two projectors' payloads are one allocation"
    );
}
