//! Same-stream concurrency is optimistic (design-by-test; the owner's
//! ruling of 2026-10-30): two commands to one stream at once both load and
//! both decide; the store takes the first write and refuses the second
//! (`StoreError::Conflict`). The loser is run again on the new head, under
//! the race re-run cap (decision 14.84), and what that run comes to
//! depends on whether it said what it expected:
//!
//! - **No expected sequence** (`Command.handling` unset): it is decided
//!   again on the new head, and succeeds.
//! - **An expected sequence** (STRICT, the default conflict mode): the
//!   re-run meets the staleness check, and the head it expected is gone: it
//!   is answered ABORTED `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH
//!   { expected, actual }` before its handler runs again, the same answer
//!   as a command already behind at load (conflict-modes.md).
//!
//! Each test forces the race: both commands' handlers wait at a barrier
//! that only the two of them together can pass, so both have loaded the
//! same head before either writes. No sleep decides the outcome.

use crate::Settings;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::{Barrier, Mutex};

use angzarr_router::cpb::CommandHandlerService;
use angzarr_router::cpb::{
    handle_response, Accepted, HandleRequest, HandleResponse, RecordRequest, RecordResponse,
};
use angzarr_router::error::{Code, CodedError};
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;

use crate::toys::prelude::*;
use crate::toys::{at, command, command_id, cover, mismatch_of, Edit};
use crate::v1::{
    component_descriptor, AggregateDescriptor, AngzarrReason, CommandBook, ComponentDescriptor,
    StateDescriptor,
};
use std::convert::Infallible;

use crate::{Answer, Any, Failure, Handled, Kernel, MemoryDeadLetters, Recovery, Registry};

/// `failure` is the coordinator's stale answer, `expected` against the
/// head `head`: ABORTED `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`, never
/// a refusal (ABORTED is the coordinator's only status, conflict-modes.md),
/// which its caller retries after re-reading and re-deciding.
fn assert_stale(failure: &Failure<Infallible>, expected: u64, head: u64) {
    assert_eq!(mismatch_of(failure), Some((expected, head)), "{failure:?}");
    let Failure::Kernel(crate::KernelError::Router(coded)) = failure else {
        panic!("the coordinator's answer: {failure:?}");
    };
    assert_eq!(
        coded.key,
        AngzarrReason::ExpectedSequenceMismatch.as_str_name()
    );
    assert_eq!(coded.code, Code::Aborted);
    assert_eq!(failure.recovery(), Recovery::Retry);
}

/// Whether `result` is an applied command.
fn applied(result: &Result<Answer, Failure<Infallible>>) -> bool {
    matches!(result, Ok(Answer::Accepted(Handled::Applied(_))))
}

/// How many of the first dispatches meet at the barrier: the two racing
/// commands' first decisions. Any later dispatch (a retry) passes.
const RACERS: usize = 2;

/// An aggregate, `till`, whose first [`RACERS`] dispatches wait for each
/// other at a barrier: both have loaded before either decides. It records
/// how many events each dispatch saw, and answers one `Rung` event.
struct Racing {
    barrier: Barrier,
    dispatched: AtomicUsize,
    /// The length of the stream each dispatch was handed, in the order
    /// they came out of the barrier (or, past it, entered).
    saw: Mutex<Vec<usize>>,
}

impl Racing {
    fn new() -> Racing {
        Racing {
            barrier: Barrier::new(RACERS),
            dispatched: AtomicUsize::new(0),
            saw: Mutex::new(Vec::new()),
        }
    }
}

impl CommandHandlerService for &'static Racing {
    fn handle<'a>(
        &'a self,
        request: &'a HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        Box::pin(async move {
            if self.dispatched.fetch_add(1, Ordering::SeqCst) < RACERS {
                self.barrier.wait();
            }
            let seen = request.history.as_ref().map_or(0, |e| e.pages.len());
            self.saw.lock().unwrap().push(seen);
            Ok(HandleResponse {
                answer: Some(handle_response::Answer::Accepted(Accepted {
                    events: vec![any("/toy.till.v1.Rung")],
                    state: None,
                    outputs: Vec::new(),
                    causes: Vec::new(),
                })),
                rules_version: "till-1".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _request: &'a RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("the till takes no facts") })
    }
}

fn any(type_url: &str) -> Any {
    Any {
        type_url: type_url.to_string(),
        value: Default::default(),
    }
}

fn till_descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: "Till".to_string(),
        rules_version: "till-1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: "till".to_string(),
            state: Some(StateDescriptor {
                type_name: "toy.till.v1.State".to_string(),
            }),
            commands: vec![crate::toys::emitting(
                "toy.till.v1.Ring",
                &["toy.till.v1.Rung"],
            )],
            ..AggregateDescriptor::default()
        })),
    }
}

/// Command `n` to the till's stream 1, expecting `expected` if given.
fn ring(n: u128, expected: Option<u64>) -> CommandBook {
    let mut book = command(cover("till", 1), any("/toy.till.v1.Ring"));
    if let Some(page) = book.page.as_mut() {
        page.command_id = Some(command_id(n));
    }
    match expected {
        Some(expected) => book.expecting(expected),
        None => book,
    }
}

/// `books` handled at once, each on a thread of its own with a runtime
/// of its own, through one kernel over one store: their results, in the
/// order given.
fn race(
    registry: &Arc<Registry>,
    log: &Arc<MemoryDeadLetters>,
    store: &MemoryStore,
    books: [CommandBook; 2],
) -> Vec<Result<Answer, Failure<Infallible>>> {
    let kernel = Kernel::new(Settings::new(registry.clone()).log_with(log.clone()));
    std::thread::scope(|scope| {
        let racers: Vec<_> = books
            .into_iter()
            .enumerate()
            .map(|(k, book)| {
                let kernel = &kernel;
                scope.spawn(move || {
                    tokio::runtime::Builder::new_current_thread()
                        .build()
                        .unwrap()
                        .block_on(kernel.handle_any(store, book, &at(k as i64 + 1)))
                })
            })
            .collect();
        racers.into_iter().map(|r| r.join().unwrap()).collect()
    })
}

fn registry_of(racing: &'static Racing) -> Registry {
    let mut registry = Registry::new();
    registry
        .command_handler("till", racing, till_descriptor())
        .unwrap();
    registry
}

/// Neither command set an expected sequence: both decide on the empty
/// stream, one write wins, and the loser is re-loaded and decided again on
/// the new head, so both are applied. The stream holds both events,
/// gapless; the loser's handler ran twice, the second time on the
/// winner's event.
#[test]
fn a_lost_race_without_an_expected_sequence_is_retried_on_the_new_head() {
    let racing: &'static Racing = Box::leak(Box::new(Racing::new()));
    let registry = Arc::new(registry_of(racing));
    let log = Arc::new(MemoryDeadLetters::new());
    let store = MemoryStore::new();
    let results = race(&registry, &log, &store, [ring(1, None), ring(2, None)]);

    for (k, result) in results.iter().enumerate() {
        assert!(
            applied(result),
            "command {}: {:?}",
            k + 1,
            result.as_ref().err()
        );
    }
    let sequences: Vec<_> = pages(&store, &cover("till", 1))
        .iter()
        .map(|p| p.plain_sequence())
        .collect();
    assert_eq!(sequences, [0, 1]);
    assert_eq!(
        *racing.saw.lock().unwrap(),
        [0, 0, 1],
        "both raced on the empty stream; the loser decided again on the winner's event"
    );
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// Both commands expected the empty stream (sequence 0): both pass the
/// check, both decide, one write wins. The loser is run again, and its
/// re-run meets the staleness check: ABORTED EXPECTED_SEQUENCE_MISMATCH, 0
/// against the head 1, before its handler runs again, and never
/// dead-lettered. The stream holds the winner's event only.
#[test]
fn a_lost_race_with_an_expected_sequence_is_aborted_on_its_rerun() {
    let racing: &'static Racing = Box::leak(Box::new(Racing::new()));
    let registry = Arc::new(registry_of(racing));
    let log = Arc::new(MemoryDeadLetters::new());
    let store = MemoryStore::new();
    let results = race(
        &registry,
        &log,
        &store,
        [ring(1, Some(0)), ring(2, Some(0))],
    );

    let applied = results.iter().filter(|r| applied(r)).count();
    let errors: Vec<_> = results.iter().filter_map(|r| r.as_ref().err()).collect();
    assert_eq!(applied, 1, "one write wins: {errors:?}");
    assert_stale(errors[0], 0, 1);
    assert_eq!(
        racing.dispatched.load(Ordering::SeqCst),
        RACERS,
        "the loser's re-run is answered before its handler"
    );
    assert_eq!(pages(&store, &cover("till", 1)).len(), 1);
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// The check at load: a command expecting sequence 0 of a stream already
/// at 1 is answered before its handler runs, as a lost race's re-run is:
/// ABORTED EXPECTED_SEQUENCE_MISMATCH, 0 against the head 1.
#[test]
fn an_expected_sequence_already_passed_is_aborted_before_its_handler() {
    let racing: &'static Racing = Box::leak(Box::new(Racing::new()));
    // Past the barrier: no race here, every dispatch passes.
    racing.dispatched.store(RACERS, Ordering::SeqCst);
    let registry = Arc::new(registry_of(racing));
    let log = Arc::new(MemoryDeadLetters::new());
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry.clone()).log_with(log.clone()));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let first = runtime.block_on(kernel.handle_any(&store, ring(1, None), &at(1)));
    assert!(applied(&first), "{:?}", first.err());

    let late = runtime
        .block_on(kernel.handle_any(&store, ring(2, Some(0)), &at(2)))
        .expect_err("aborted");
    assert_stale(&late, 0, 1);
    assert_eq!(
        racing.dispatched.load(Ordering::SeqCst),
        RACERS + 1,
        "answered before its handler"
    );
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}
