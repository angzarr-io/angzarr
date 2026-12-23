//! A projector's own failure under its failure setting, on a served bus
//! (decision 14.163): SKIP moves its position past the run it
//! dead-lettered; PARK, the default, holds that stream at the run, its
//! later events waiting while its other streams flow; HALT, or a park past
//! the bound, stops it on every stream. A run that does not decode moves
//! past under every setting. And on a driven bus, which retries nothing,
//! a retryable failure is held in the runtime's memory, with no letter
//! (decision 14.165).

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::Settings;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};

use coded_diagnostic::Diagnostic as _;

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{CodedError, RetryableStatus};
use crate::toys::prelude::*;

use crate::toys::{
    at, command, cover, no_retries, opened, registry, Account, AccountCmd, Edit as _,
};
use crate::v1::{CommandBook, Cover};
use crate::{Kernel, MemoryDeadLetters, OnHandlerFailure, Payload as _, Registry};

/// How [`Fails`] fails a book of a stream it is told to.
#[derive(Clone, Copy)]
enum How {
    /// Its bug: dead-lettered at once.
    Bug,
    /// A retryable failure: with retrying off, neither retried nor
    /// dead-lettered.
    Retryable,
    /// Its input does not decode.
    Undecodable,
}

/// A projector failing every book of the streams it is told to, as
/// `how` says, and keeping the streams and sequences of the others.
#[derive(Clone)]
struct Fails {
    failing: Arc<Mutex<Vec<Cover>>>,
    how: How,
    seen: Arc<Mutex<Vec<(Cover, u64)>>>,
}

impl Fails {
    fn on(streams: &[Cover], how: How) -> Fails {
        Fails {
            failing: Arc::new(Mutex::new(streams.to_vec())),
            how,
            seen: Arc::default(),
        }
    }

    /// Fails nothing from now on.
    fn mended(&self) {
        self.failing.lock().unwrap().clear();
    }

    /// The sequences of `stream` it projected, in order.
    fn seen_on(&self, stream: &Cover) -> Vec<u64> {
        (self.seen.lock().unwrap().iter())
            .filter(|(s, _)| s == stream)
            .map(|(_, at)| *at)
            .collect()
    }
}

impl crate::angzarr_router::cpb::ProjectorService for Fails {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            let stream = book.cover.clone().unwrap_or_default();
            if self.failing.lock().unwrap().contains(&stream) {
                return Err(match self.how {
                    How::Bug => CodedError::bug("toy-view-down", []),
                    How::Retryable => {
                        CodedError::retryable_bug(RetryableStatus::Unavailable, "toy-view-away", [])
                    }
                    How::Undecodable => CodedError::bug(crate::PayloadError::DECODE, []),
                });
            }
            let mut seen = self.seen.lock().unwrap();
            for page in &book.pages {
                seen.push((stream.clone(), page.plain_sequence()));
            }
            Ok(cpb::ProjectResponse::default())
        })
    }
}

impl crate::toys::Named for Fails {
    fn name(&self) -> &str {
        "summary"
    }
}

/// Account `n`'s deposit of `cents`, its command id `id`.
fn deposit(n: u128, cents: i64, id: u128) -> CommandBook {
    command(cover("account", n), AccountCmd::Deposit(cents).to_any()).id(id)
}

/// The registry with `projector` registered for the accounts.
fn with(projector: &Fails) -> Registry {
    let mut registry = registry();
    registry
        .handler_projector(&["account"], projector.clone())
        .unwrap();
    registry
}

/// Accounts 1 and 2 opened (sequences 0 and 1, before the projector is
/// watched) and handed a deposit each (sequence 2), then account 1 a
/// second (sequence 3), through a kernel doing `setting`: the projector
/// fails every book of account 1, each run from its position.
fn after_account_1_fails(setting: OnHandlerFailure, how: How) -> (Fails, MemoryStore, usize) {
    let projector = Fails::on(&[cover("account", 1)], how);
    let registry = Arc::new(with(&projector));
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries())
            .on_handler_failure(setting),
    ));
    let store = MemoryStore::new();
    let plain = Arc::new(registry_without());
    opened(&store, &plain, 1, 0);
    opened(&store, &plain, 2, 0);
    let _first = kernel
        .handle::<Account, _>(&store, deposit(1, 5, 3), &at(20))
        .ready();
    let _other = kernel
        .handle::<Account, _>(&store, deposit(2, 5, 3), &at(21))
        .ready();
    let _second = kernel
        .handle::<Account, _>(&store, deposit(1, 6, 4), &at(22))
        .ready();
    (projector, store, log.letters().len())
}

/// The registry with no projector: what opens the accounts before the
/// projector's run is watched.
fn registry_without() -> Registry {
    registry()
}

/// Decision 14.163, PARK (the default): a projector's bug on one stream
/// is dead-lettered, its position stays at the run it failed, and the
/// stream's later event waits behind it, while its other streams flow.
/// Guards a projector that moves past every failure (C-1158).
#[test]
fn under_park_a_projectors_failure_parks_its_stream() {
    let (projector, store, letters) = after_account_1_fails(OnHandlerFailure::Park, How::Bug);
    assert_eq!(
        letters, 1,
        "dead-lettered once, the later event never handed"
    );
    assert_eq!(
        position(&store, "summary", &cover("account", 1)),
        0,
        "held at the run it failed: from the opening"
    );
    assert!(projector.seen_on(&cover("account", 1)).is_empty());
    assert_eq!(projector.seen_on(&cover("account", 2)), [0, 1, 2], "flows");
}

/// Decision 14.163, SKIP (C-1157): a call whose projector first catches
/// up on events it was never handed (it was registered after them), fails
/// on them and is moved past them, is handed the call's own book in that
/// same call: the stream goes on. Guards the committed book left owed
/// behind a passed catch-up, handed only by the stream's next commit or
/// a resume.
#[test]
fn under_skip_a_call_hands_its_own_book_after_a_passed_catch_up() {
    let projector = Fails::on(&[cover("account", 1)], How::Bug);
    let registry = Arc::new(with(&projector));
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries())
            .on_handler_failure(OnHandlerFailure::Skip),
    ));
    let store = MemoryStore::new();
    opened(&store, &Arc::new(registry_without()), 1, 0);
    let handled = kernel
        .handle::<Account, _>(&store, deposit(1, 5, 3), &at(20))
        .ready();
    assert!(handled.is_ok(), "the call's own answer: {handled:?}");
    let lettered: Vec<Vec<u64>> = (log.letters().iter())
        .map(|letter| match &letter.payload {
            Some(crate::v1::angzarr_dead_letter::Payload::RejectedEvents(book)) => book
                .pages
                .iter()
                .map(|page| page.plain_sequence())
                .collect(),
            other => panic!("events: {other:?}"),
        })
        .collect();
    assert_eq!(
        lettered,
        [vec![0], vec![1], vec![2]],
        "the catch-up, then the call's own event, an event at a time"
    );
    assert_eq!(position(&store, "summary", &cover("account", 1)), 3);
}

/// Decision 14.163, SKIP: the projector moves past each run it
/// dead-lettered, and is handed the stream's later events, to the
/// stream's head. Guards SKIP taken as PARK.
#[test]
fn under_skip_a_projector_moves_past_its_failure() {
    let (_, store, letters) = after_account_1_fails(OnHandlerFailure::Skip, How::Bug);
    assert_eq!(
        letters, 4,
        "each event, an event at a time, dead-lettered and moved past"
    );
    assert_eq!(position(&store, "summary", &cover("account", 1)), 4);
}

/// Decision 14.163, HALT: the projector's first failure stops it on every
/// stream: account 2's deposit is not projected. Guards HALT taken as
/// PARK (C-1163's halt, C-1161's for a projector).
#[test]
fn under_halt_a_projectors_failure_stops_it_on_every_stream() {
    let (projector, store, letters) = after_account_1_fails(OnHandlerFailure::Halt, How::Bug);
    assert_eq!(letters, 1);
    assert_eq!(position(&store, "summary", &cover("account", 1)), 0);
    assert!(
        projector.seen_on(&cover("account", 2)).is_empty(),
        "halted: account 2 not projected"
    );
}

/// Bad parsing never retries and is never held (decision 14.163): a run
/// that does not decode is dead-lettered and moved past under PARK and
/// HALT alike. Guards a parked run handed again and failing for ever.
#[test]
fn a_run_that_does_not_decode_moves_past_under_every_setting() {
    for setting in [OnHandlerFailure::Park, OnHandlerFailure::Halt] {
        let (projector, store, letters) = after_account_1_fails(setting, How::Undecodable);
        assert_eq!(letters, 4, "{setting:?}: each event dead-lettered");
        assert_eq!(position(&store, "summary", &cover("account", 1)), 4);
        assert_eq!(projector.seen_on(&cover("account", 2)), [0, 1, 2]);
    }
}

/// Decision 14.165 (C-1147, C-1208): a projector's retryable failure on a
/// driven bus (nothing retried in a call) writes no letter; the stream is
/// held in the
/// runtime's memory, named until a later run on it lands, and a restart
/// (a fresh memory) holds nothing: the stream is work owed, run when the
/// stream's next event arrives (decision 14.166). Guards a transient
/// dead-lettered, or a hold nobody can see.
#[test]
fn a_retryable_failure_not_retried_is_held_in_memory_with_no_letter() {
    let projector = Fails::on(&[cover("account", 1)], How::Retryable);
    let registry = Arc::new(with(&projector));
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = || {
        crate::Driven::new(Kernel::new(
            Settings::new(registry.clone()).log_with(log.clone()),
        ))
    };
    let running = kernel();
    let store = MemoryStore::new();
    opened(&store, &Arc::new(registry_without()), 1, 0);
    let handled = running
        .handle::<Account, _>(&store, deposit(1, 5, 3), &at(20))
        .ready();
    assert!(handled.is_ok(), "the call's own answer: {handled:?}");
    assert!(
        log.letters().is_empty(),
        "a transient is never dead-lettered"
    );
    assert_eq!(running.held_in_memory("summary"), [cover("account", 1)]);
    assert_eq!(position(&store, "summary", &cover("account", 1)), 0);

    let restarted = kernel();
    assert!(restarted.held_in_memory("summary").is_empty(), "memory");
    projector.mended();
    let resumed = restarted.resume(&store, &at(30)).ready();
    assert!(resumed.is_ok(), "{:?}", resumed.err());
    let seen = projector.seen_on(&cover("account", 1));
    assert!(seen.is_empty(), "a start hands nothing: {seen:?}");
    let next = restarted
        .handle::<Account, _>(&store, deposit(1, 7, 4), &at(31))
        .ready();
    assert!(next.is_ok(), "the next event lands");
    assert_eq!(
        projector.seen_on(&cover("account", 1)),
        [0, 1, 2, 3],
        "the owed events, then the new one, in order"
    );
    assert!(log.letters().is_empty());
    assert!(
        restarted.held_in_memory("summary").is_empty(),
        "a run that lands holds nothing"
    );
}

/// A projector's own failure setting, apart from the application's.
/// Guards a projector's setting ignored for the application's.
#[test]
fn a_projector_follows_its_own_setting() {
    let projector = Fails::on(&[cover("account", 1)], How::Bug);
    let registry = Arc::new(with(&projector));
    let log = Arc::new(MemoryDeadLetters::new());
    let halt = crate::FailureSetting {
        mode: OnHandlerFailure::Halt,
        park_bound: NonZeroU32::MIN,
    };
    let own = crate::HandlerFailures::new().component("summary", halt);
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries())
            .on_handler_failure(OnHandlerFailure::Skip)
            .handler_failures(own.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &Arc::new(registry_without()), 1, 0);
    let _ = kernel
        .handle::<Account, _>(&store, deposit(1, 5, 3), &at(20))
        .ready();
    assert_eq!(position(&store, "summary", &cover("account", 1)), 0, "held");
    assert!(kernel.halted("summary", 1));
}

/// Decision 14.163, SKIP: the stream flows at once after a projector's
/// own failure (C-1157). One call handing a projector two streams' owed
/// books, its failure on the first stream dead-lettered and passed, the
/// second is projected in that same call. Guards a run that stops the
/// projector at its first failure, leaving the rest owed.
#[test]
fn under_skip_one_call_projects_what_follows_a_failure() {
    let projector = Fails::on(&[cover("account", 1)], How::Bug);
    let registry = Arc::new(with(&projector));
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries())
            .on_handler_failure(OnHandlerFailure::Skip),
    );
    let store = MemoryStore::new();
    let plain = Arc::new(registry_without());
    opened(&store, &plain, 1, 0);
    opened(&store, &plain, 2, 0);
    let caught = crate::toys::triggered(&kernel, &store, "summary", &at(30));
    let outcomes: Vec<_> = caught
        .iter()
        .map(|c| (c.outcome(), c.dead_lettered))
        .collect();
    let caught_up = crate::toys::CatchUpOutcome::CaughtUp;
    assert_eq!(
        outcomes,
        [(caught_up, 2), (caught_up, 0)],
        "one call, both; each failing event dead-lettered, an event at a time"
    );
    assert_eq!(log.letters().len(), 2);
    assert_eq!(position(&store, "summary", &cover("account", 1)), 2);
    assert_eq!(projector.seen_on(&cover("account", 2)), [0, 1], "same call");
}

/// Decision 14.163, PARK: a stream parked for a projector is handed
/// nothing until its letter is cleared, through a SIMPLE call naming the
/// projector too. The call cannot answer that projection and gives no
/// partial answer (sync_modes.feature), so it fails as a named projector
/// handed nothing does: SYNC_PROJECTION_FAILED, its cause the projector
/// stopped on the stream; the decision stays committed. Guards a named
/// projector handed a parked stream's book, out of the park's order.
#[test]
fn a_simple_call_does_not_hand_its_named_projector_a_parked_stream() {
    let (projector, store, _) = after_account_1_fails(OnHandlerFailure::Park, How::Bug);
    projector.mended();
    let registry = Arc::new(with(&projector));
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries())
            .on_handler_failure(OnHandlerFailure::Park),
    );
    let named = ["summary".to_string()];
    let answered = kernel
        .handle_sync(&store, deposit(1, 7, 5), &named, &at(23))
        .ready();
    assert!(projector.seen_on(&cover("account", 1)).is_empty(), "parked");
    let Err(crate::Failure::Kernel(crate::KernelError::SyncProjectionFailed {
        projector,
        cause,
        ..
    })) = answered
    else {
        panic!("not the named projection's failure: {answered:?}");
    };
    assert_eq!(projector, "summary");
    assert_eq!(cause.code(), "angzarr-embedded-handler-stopped");
    assert_eq!(position(&store, "summary", &cover("account", 1)), 0);
    let stream = pages(&store, &cover("account", 1));
    assert_eq!(stream.len(), 5, "the decision committed");
}
