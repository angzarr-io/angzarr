//! Projectors written by hand as angzarr-router's `ProjectorHandler`, run
//! after the commit and awaited before the call returns: a failure is the
//! caller's error with the events committed, one projector's failure does
//! not stop the others, and each is handed the books of the aggregates it
//! is registered for, and of no other.

use crate::toys::Declares as _;
use std::sync::{Arc, Mutex};

use coded_diagnostic::Diagnostic as _;

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, ledger, ledger_root, no_retries, registry, set, Account, AccountCmd, Edit,
    Ledger, Shelf,
};
use crate::v1::{CommandBook, Cover};
use crate::{Aggregate, Answer, Failure, Kernel, MemoryDeadLetters, Payload, Recovery, Registry};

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

impl crate::angzarr_router::router::ProjectorHandler for Books {
    fn name(&self) -> &str {
        self.name
    }

    async fn dispatch(
        &self,
        request: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        if self.failing {
            return Err(CodedError::bug("toy-view-down", []));
        }
        let events = request.events.clone().unwrap_or_default();
        let aggregate = events.cover.unwrap_or_default().aggregate;
        self.seen.lock().unwrap().push(aggregate);
        Ok(cpb::ProjectResponse::default())
    }
}

/// `book` handled at `seconds` through the kernel and `store`, with no
/// retries.
fn handled<D: Aggregate>(
    store: &MemoryStore,
    registry: &Registry,
    book: CommandBook,
    seconds: i64,
) -> Result<Answer, Failure<std::convert::Infallible>> {
    let log = MemoryDeadLetters::new();
    Kernel::new(registry)
        .log_with(&log)
        .on_retryable(no_retries())
        .handle::<D, _>(store, book, &at(seconds))
        .ready()
}

/// `Open`, command 1, to account 1.
fn open() -> CommandBook {
    command(cover("account", 1), AccountCmd::Open.to_any()).id(1)
}

/// A failure is the caller's ERROR, raised after the commit: a
/// `Failure::Projection` naming the projector and carrying what the chain
/// committed, and those events stay committed; a coded bug is reported as
/// a handler's unhandled error, and the recovery is a retry.
#[test]
fn a_failure_is_the_callers_error_and_the_events_stay_committed() {
    let mut registry = registry();
    registry
        .handler_projector(&["account"], Books::failing("balances"))
        .unwrap();
    let store = MemoryStore::new();
    let failure = handled::<Account>(&store, &registry, open(), 1)
        .expect_err("a failing projection is the caller's error");
    assert_eq!(failure.recovery(), Recovery::Retry);
    let Failure::Projection {
        committed,
        failures,
        ..
    } = failure
    else {
        panic!("a failing projection is the caller's Failure::Projection");
    };
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[0].0, "balances");
    assert_eq!(
        failures[0].1.code(),
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"
    );
    let books: Vec<_> = (committed.iter())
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
/// its events, and every failure is reported in the one
/// `Failure::Projection`, in registration order.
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
    let store = MemoryStore::new();
    let failure = handled::<Account>(&store, &registry, open(), 1)
        .expect_err("the failures are the caller's error");
    let Failure::Projection { failures, .. } = failure else {
        panic!("the failures are the caller's Failure::Projection");
    };
    let names: Vec<_> = failures.iter().map(|(name, _)| name.as_str()).collect();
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
