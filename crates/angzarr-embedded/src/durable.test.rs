//! Dead letters are durable (owner ruling 2026-10-31, Q5): what a step
//! with no caller left gives up on is kept in the store, in the SAME write
//! as the position the step moves past (or alone, when the position
//! stays). A reaction's step is the bus's (decision 14.171): its letters
//! are the store's and the log's, never the call's answer. A command its
//! caller waits for is the caller's: its failure is answered, its line
//! logged, and nothing kept.

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::toys::Declares as _;
use crate::Settings;
use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::memory::MemoryStore;
use std::sync::Arc;

/// The in-memory store, failing what a test says.
type Recording = FaultyStore<MemoryStore>;

/// The write `n` writes from now (0: the next) failing with `fault`, the
/// ones before it sound.
fn failing(n: usize, fault: Fault) -> Vec<Fault> {
    let mut faults = vec![Fault::Sound; n];
    faults.push(fault);
    faults
}
use crate::toys::prelude::*;
use crate::v1::angzarr_dead_letter::Payload;
use crate::v1::{CommandBook, Cover};
use crate::{
    DeadLetterAt, DeadLetterStore, Failure, Kernel, MemoryDeadLetters, OnHandlerFailure,
    Payload as _,
};
use angzarr_router::error::CodedError;

use crate::toys::{
    at, command, cover, fact, opened, registry, Account, AccountCmd, Bookkeeping, Edit, Unlucky,
    LEDGER_LIMIT,
};

fn deposit(n: u128, cents: i64) -> CommandBook {
    command(cover("account", 1), AccountCmd::Deposit(cents).to_any()).id(n)
}

/// The places and components of `letters`, in order.
fn places(letters: &[crate::DeadLetter]) -> Vec<(Cover, DeadLetterAt, String)> {
    letters
        .iter()
        .map(|l| (l.stream.clone(), l.at, l.letter.source_component.clone()))
        .collect()
}

/// The letters the store keeps about `stream`.
fn kept(store: &Recording, stream: &Cover) -> Vec<crate::DeadLetter> {
    let at = crate::StreamRef::try_from(stream).unwrap();
    store.inner().dead_letters(at).ready().unwrap()
}

/// A policy's bug, moved past under SKIP: its letter is kept in the one
/// write that moves the policy's position past the trigger, no other write
/// keeps any, and it is the very letter the log was handed.
#[test]
fn a_policys_bug_is_kept_in_the_write_that_moves_its_position_past_it() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Skip),
    ))
    .told(reports.told());
    let store = Recording::default();
    opened(store.inner(), &plain, 1, 0);
    let account = cover("account", 1);
    crate::toys::caught_up(store.inner(), &registry, &account);
    let trigger = slice(store.inner(), &account).next_sequence;

    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 13), &at(30))
        .ready();
    assert!(handled.is_ok(), "the call's own answer: {handled:?}");
    let failed = crate::toys::one_failure(&reports, "unlucky");
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the policy's own error: {failed:?}"
    );
    let at_trigger = (
        account.clone(),
        DeadLetterAt::Sequence(trigger),
        "unlucky".to_string(),
    );
    let letters = kept(&store, &account);
    assert_eq!(places(&letters), std::slice::from_ref(&at_trigger));
    assert_eq!(
        letters[0].letter,
        crate::toys::one_letter(log.letters()),
        "the letter the log was handed"
    );
    let with_letters: Vec<_> = store
        .writes()
        .into_iter()
        .filter(|w| !w.letters.is_empty())
        .collect();
    assert_eq!(
        with_letters.len(),
        1,
        "one write keeps it: {with_letters:?}"
    );
    assert_eq!(
        with_letters[0].positions,
        [("unlucky".to_string(), account.clone(), trigger + 1)],
        "the write that moves the position past the trigger"
    );
    assert_eq!(with_letters[0].letters, [at_trigger]);
    assert!(with_letters[0].landed);
}

/// A refused command of a policy that translates no refusals is kept as
/// the refusal callback's request, whole (`RejectedRefusal`; decision
/// 14.151), keyed by its trigger's stream (dead-letters.md: the stream
/// concerned is rejected_refusal's trigger.cover) at the refused command's
/// derived id, so two refused commands of one trigger keep a letter each,
/// in a write of their own: the policy's position moved past its trigger
/// in its outbox write, before the command was sent and refused (decision
/// 14.118).
#[test]
fn a_refused_policy_command_is_kept_with_the_position_it_moves_past() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Skip),
    ));
    let store = Recording::default();
    opened(store.inner(), &plain, 1, 0);
    let account = cover("account", 1);
    crate::toys::caught_up(store.inner(), &registry, &account);

    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), &at(30))
        .ready();
    assert!(handled.is_ok(), "the call's own answer: {handled:?}");
    let letters = &kept(&store, &account);
    assert_eq!(letters.len(), 1, "{letters:?}");
    let Some(Payload::RejectedRefusal(request)) = &letters[0].letter.payload else {
        panic!("the refusal callback's request: {letters:?}");
    };
    let refused = request.command.as_ref().expect("the refused command");
    let id = (refused.page.as_ref())
        .and_then(|page| page.command_id.clone())
        .unwrap();
    assert_eq!(letters[0].stream, account, "its trigger's stream");
    assert_eq!(
        letters[0].at,
        DeadLetterAt::Command(crate::angzarr_ports::Uuid::try_from(&id).unwrap())
    );
    let carrying: Vec<_> = store
        .writes()
        .into_iter()
        .filter(|w| !w.letters.is_empty())
        .collect();
    assert_eq!(carrying.len(), 1, "{carrying:?}");
    assert!(carrying[0].positions.is_empty(), "{carrying:?}");
    let moved = (store.writes().into_iter())
        .filter(|w| {
            (w.positions.iter())
                .any(|(name, stream, _)| name == "bookkeeping" && *stream == account)
        })
        .count();
    assert_eq!(moved, 1, "the outbox write moved it, once");
}

/// Under [`OnHandlerFailure::Park`], the position stays, so the letter's write
/// moves nothing and says beside it that the handler waits, and the letter parks the stream (decision
/// 14.163): a resume hands the parked trigger nothing again, so the
/// letter stays the one kept and is not raised again.
#[test]
fn under_park_a_policys_bug_is_kept_alone_and_never_run_again() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Park),
    ));
    let store = Recording::default();
    opened(store.inner(), &plain, 1, 0);
    let account = cover("account", 1);
    crate::toys::caught_up(store.inner(), &registry, &account);
    let trigger = position(store.inner(), "unlucky", &account);

    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 13), &at(30))
        .ready();
    assert!(handled.is_ok(), "the call's own answer: {handled:?}");
    assert_eq!(kept(&store, &account).len(), 1, "kept");
    let carrying: Vec<_> = store
        .writes()
        .into_iter()
        .filter(|w| !w.letters.is_empty())
        .collect();
    assert_eq!(carrying.len(), 1, "{carrying:?}");
    assert_eq!(
        carrying[0].positions,
        [("unlucky".to_string(), account.clone(), trigger)],
        "it stays at the trigger, and the same write says it waits there"
    );
    assert!(carrying[0].wrote.is_none(), "no events");

    let resumed = kernel.resume(&store, &at(31)).ready();
    assert!(
        resumed.is_ok(),
        "the parked trigger is not run: {:?}",
        resumed.err()
    );
    assert_eq!(kept(&store, &account).len(), 1, "kept once, under its key");
    assert_eq!(log.lines().len(), 1, "raised once");
}

/// A fact is never dead-lettered (decision 14.120): one whose handler fails
/// is its sender's, answered with the handler's bug, which it retries;
/// nothing is written, no letter kept or answered.
#[test]
fn a_fact_whose_handler_fails_is_answered_and_never_dead_lettered() {
    let registry = Arc::new(registry());
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = Recording::default();
    let bad = fact(
        cover("account", 1),
        crate::pack(&crate::toys::account::fact::PaymentReceived { cents: -1 }),
        "pi_bad",
    );
    let failure = kernel
        .record::<Account, _>(&store, bad, &at(30))
        .ready()
        .err()
        .expect("its sender is answered");
    assert!(
        matches!(&failure, Failure::Kernel(crate::KernelError::Router(_))),
        "the handler's bug: {failure:?}"
    );
    assert!(failure.dead_letters().is_empty(), "{failure:?}");
    assert!(kept(&store, &cover("account", 1)).is_empty());
    assert!(log.letters().is_empty(), "{:?}", log.letters());
    assert!(store.writes().is_empty(), "{:?}", store.writes());
}

/// A fact not recorded is never dead-lettered, so the kernel's log seam is
/// its only record (C-0492, C-0786): each failure is logged with the
/// stream, the fact's type, its fact_id and the reason.
#[test]
fn a_fact_not_recorded_is_logged_with_its_stream_type_and_id() {
    let registry = Arc::new(registry());
    let kernel = crate::Driven::serving(Kernel::new(Settings::new(registry.clone())));
    let store = Recording::default();
    let bad = fact(
        cover("account", 1),
        crate::pack(&crate::toys::account::fact::PaymentReceived { cents: -1 }),
        "pi_bad",
    );
    let logged = crate::testing::Logged::new();
    let mut codes = Vec::new();
    for _resent in 0..2 {
        let failure = tracing::dispatcher::with_default(&logged.dispatch(), || {
            kernel
                .record::<Account, _>(&store, bad.clone(), &at(30))
                .ready()
                .err()
        })
        .expect("its sender is answered");
        codes.push(coded_diagnostic::Diagnostic::code(&failure).to_string());
    }
    let failed = logged.of(crate::log::FACT);
    assert_eq!(failed.len(), 2, "each failure: {failed:?}");
    let field = |n: usize, name| failed[n].field(name).unwrap_or_default().to_string();
    let payload = bad.page.unwrap_or_default().payload.unwrap_or_default();
    assert_eq!(
        field(0, crate::log::STREAM),
        crate::error::cover_text(&cover("account", 1))
    );
    assert_eq!(
        field(0, crate::log::FACT_TYPE),
        crate::type_name(&payload.type_url)
    );
    assert!(!field(0, crate::log::FACT_ID).is_empty());
    assert_eq!(
        field(0, crate::log::FACT_ID),
        field(1, crate::log::FACT_ID),
        "a resend names the same fact"
    );
    assert_eq!(field(0, crate::log::REASON), codes[0]);
}

/// The log seam's "a fact not recorded" line is a fact's alone: a
/// policy's command its destination refuses is translated or
/// dead-lettered, never logged as a fact not recorded, or an operator
/// reading the fact log would chase a fact that was never sent.
#[test]
fn a_policys_refused_command_is_never_logged_as_a_fact_not_recorded() {
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = Recording::default();
    opened(&store, &registry, 1, 0);
    let ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(crate::toys::ledger_root()),
        edition: None,
    };
    let before = pages(store.inner(), &ledger).len();
    let logged = crate::testing::Logged::new();
    let _answered = tracing::dispatcher::with_default(&logged.dispatch(), || {
        kernel
            .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), &at(30))
            .ready()
    });
    let after = pages(store.inner(), &ledger).len();
    assert_eq!(after, before, "the ledger refused it");
    let facts = logged.of(crate::log::FACT);
    assert!(facts.is_empty(), "no fact was sent: {facts:?}");
}

/// A projector (a `ProjectorService`) that fails with a bug.
struct Broken;

impl angzarr_router::cpb::ProjectorService for Broken {
    fn project<'a>(
        &'a self,
        _: &'a crate::angzarr_router::cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<crate::angzarr_router::cpb::ProjectResponse, CodedError>> {
        Box::pin(async move { Err(CodedError::bug("toy-view-broken", [])) })
    }
}

impl crate::toys::Named for Broken {
    fn name(&self) -> &str {
        "broken-view"
    }
}

/// A projector's bug, after the commit, has no caller left to hold it: its
/// letter is kept, keyed by the event's stream and sequence, the very
/// letter the log was handed.
#[test]
fn a_projectors_bug_is_kept_and_answered() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.handler_projector(&["account"], Broken).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told());
    let store = Recording::default();
    opened(store.inner(), &plain, 1, 0);
    let account = cover("account", 1);
    crate::toys::caught_up(store.inner(), &registry, &account);
    let first = slice(store.inner(), &account).next_sequence;

    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 5), &at(30))
        .ready();
    assert!(handled.is_ok(), "the call's own answer: {handled:?}");
    let _failed = crate::toys::one_failure(&reports, "broken-view");
    let at_first = (
        account.clone(),
        DeadLetterAt::Sequence(first),
        "broken-view".to_string(),
    );
    let letters = kept(&store, &account);
    assert_eq!(places(&letters), [at_first]);
    assert_eq!(letters[0].letter, crate::toys::one_letter(log.letters()));
}

/// A fact given up at the race re-run cap is never dead-lettered (decision
/// 14.120): its sender is answered RETRY_CAP_EXHAUSTED, and retries; no
/// letter is kept.
#[test]
fn a_fact_given_up_at_the_race_cap_is_answered_and_never_kept() {
    // The race fixture is races.test.rs's; here, the fact's own: a store
    // that loses its one race.
    let registry = Arc::new(registry());
    let log = Arc::new(MemoryDeadLetters::new());
    let retry = crate::OnRetryable {
        max_race_runs: std::num::NonZeroU32::MIN,
        ..crate::OnRetryable::default()
    };
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(retry),
    ));
    let store = Recording::default();
    opened(store.inner(), &registry, 1, 0);
    let account = cover("account", 1);
    let head = slice(store.inner(), &account).next_sequence;
    store.fail(failing(
        0,
        Fault::Error(crate::StoreError::conflict(
            crate::StreamRef::try_from(&account).unwrap(),
            head,
            head + 1,
        )),
    ));
    let paid = fact(
        account.clone(),
        crate::pack(&crate::toys::account::fact::PaymentReceived { cents: 4 }),
        "pi_lost",
    );
    let failure = kernel
        .record::<Account, _>(&store, paid, &at(30))
        .ready()
        .err()
        .expect("its sender is answered");
    assert!(
        matches!(
            &failure,
            Failure::Kernel(crate::KernelError::RetryCapExhausted { stream, .. }) if **stream == account
        ),
        "{failure:?}"
    );
    assert!(kept(&store, &account).is_empty());
    assert!(log.letters().is_empty(), "{:?}", log.letters());
}

/// A call's letters reach the kernel's log as they are raised, a bare
/// line as a whole letter's.
#[test]
fn a_calls_letters_reach_the_kernels_log() {
    use crate::DeadLetterLog;
    let log = MemoryDeadLetters::new();
    let letters = crate::dead_letter::CallLetters::new(&log, None);
    letters.write("DEAD_LETTER x: a line");
    assert_eq!(log.lines(), ["DEAD_LETTER x: a line"]);
    assert!(
        letters.take().is_empty(),
        "a bare line is no letter of the call's"
    );
}

/// [`MemoryDeadLetters::drain`] takes what was written, once.
#[test]
fn memory_dead_letters_drain_takes_what_was_written_once() {
    use crate::DeadLetterLog;
    let log = MemoryDeadLetters::new();
    let letter = crate::v1::AngzarrDeadLetter {
        source_component: "x".to_string(),
        ..crate::v1::AngzarrDeadLetter::default()
    };
    log.letter(&letter);
    assert_eq!(log.drain(), [letter]);
    assert!(log.drain().is_empty(), "once");
    assert!(log.lines().is_empty(), "its lines with it");
}

/// Every dead letter is stamped `occurred_at` from the host's clock, the
/// instant the step that raised it was sampled at (what its events'
/// `recorded_at` reads too: a reaction's step, the bus's own sample, never
/// the call's), a UTC instant (decision 14.66): the letter the log is
/// handed and the one the store keeps alike.
#[test]
fn a_dead_letter_occurs_at_its_steps_sampled_instant() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let clock = Arc::new(crate::toys::Clock::at(1_700_000_123));
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .time_with(clock.clone()),
    ));
    let store = Recording::default();
    opened(store.inner(), &plain, 1, 0);
    crate::toys::caught_up(store.inner(), &registry, &cover("account", 1));
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 13), &at(30))
        .ready();
    assert!(handled.is_ok(), "the call's own answer: {handled:?}");
    let step = at(1_700_000_123).now;
    let logged = log.letters();
    assert_eq!(logged.len(), 1, "the policy's bug dead-lettered");
    assert_eq!(logged[0].occurred_at, Some(step));
    let kept = kept(&store, &cover("account", 1));
    assert_eq!(kept[0].letter.occurred_at, Some(step));
}
