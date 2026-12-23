//! A handler's failures through the kernel, on untyped pieces: a ledger
//! the kernel knows only as the generated `CommandHandlerService` (a remote
//! one, say), the account's own handlers on a hand-written table, and a
//! refusal fact's source. What a failure's status makes of it (a refusal,
//! a retryable bug, a fatal bug), whether it is run again under the
//! backoff, handed back to a waiting caller or dead-lettered, and where a
//! policy's position is left.

use crate::toys::Declares as _;
use crate::Settings;
use std::convert::Infallible;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use angzarr_ports::memory::MemoryStore;
use coded_diagnostic::{Arg, Diagnostic};

use super::retries_tests::Waits;
use super::tests::FailsFacts;
use crate::angzarr_router::aggregate::Emit;
use crate::angzarr_router::cpb;
use crate::angzarr_router::cpb::CommandHandlerService;
use crate::angzarr_router::error::{Code, CodedError, HandlerError, RetryableStatus};
use crate::angzarr_router::policy::PolicyDispatch;
use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::toys::prelude::*;
use crate::toys::{
    at, command, command_id, correlation, cover, ledger, ledger_root, no_retries, Account,
    AccountCmd, AccountFact, Edit, Ledger, Refused, LEDGER_LIMIT,
};
use crate::v1::event_meta::Causation;
use crate::v1::{CommandBook, ComponentKind, Cover};
use crate::{
    Answer, Failure, Handled, Kernel, KernelError, MemoryDeadLetters, OnHandlerFailure,
    OnRetryable, Payload, Recovery, Registry, StepError, Upcaster,
};

/// A handler boxed as `dyn`, as a registry takes one it knows only by
/// angzarr-router's trait.
type Boxed = Box<dyn crate::angzarr_router::cpb::CommandHandlerService>;

/// The rules version every remote ledger here answers and registers by.
const REMOTE_RULES: &str = "remote-1";

/// The ledger's one stream.
fn ledger_cover() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    }
}

/// The ledger's command, as its full name.
fn record_type() -> String {
    <ledger::Record as prost::Name>::full_name()
}

/// A ledger `Record` of one cent, packed.
fn record() -> crate::Any {
    crate::pack(&ledger::Record {
        source_sequence: 0,
        cents: 1,
    })
}

/// A client's `Record` `n` to the ledger.
fn record_to_ledger(n: u128) -> CommandBook {
    command(ledger_cover(), record()).id(n)
}

/// The router's error `failure` is, at the origin or down the chain.
#[track_caller]
fn coded<R: fmt::Debug>(failure: &Failure<R>) -> &CodedError {
    match failure {
        Failure::Kernel(KernelError::Router(error)) => error,
        Failure::Downstream(downstream) => match &downstream.error {
            StepError::Kernel(KernelError::Router(error)) => error,
            other => panic!("the router's error, not {other:?}"),
        },
        other => panic!("the router's error, not {other:?}"),
    }
}

// ---------------------------------------------------------------- a remote ledger

/// A ledger the kernel knows only as the generated `CommandHandlerService` (a
/// remote one, say), written by hand, registered by its descriptor
/// ([`remote_descriptor`]: its state and its rules version); it answers
/// every command with one `Recorded` of the stream's head.
struct Remote;

impl CommandHandlerService for Remote {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            let next = req.history.as_ref().map_or(0, |b| b.head());
            Ok(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![crate::pack(&ledger::Recorded {
                        source_sequence: next,
                        cents: 1,
                    })],
                    state: None,
                    outputs: Vec::new(),
                    causes: Vec::new(),
                })),
                rules_version: REMOTE_RULES.to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { as_recorded(self.handle(&as_handle(req), Deadline::NONE).await) })
    }
}

/// `req`, a fact, as the request a handler here answers a command: its
/// history and its instant (these handlers read nothing else).
fn as_handle(req: &cpb::RecordRequest) -> cpb::HandleRequest {
    cpb::HandleRequest {
        command: None,
        history: req.history.clone(),
        recorded_at: req.recorded_at,
        window: Vec::new(),
    }
}

/// A handler's answer to a command, as its answer to a fact: accepted with
/// the same events, or the same failure. A fact cannot be refused.
fn as_recorded(
    answer: Result<cpb::HandleResponse, CodedError>,
) -> Result<cpb::RecordResponse, CodedError> {
    let response = answer?;
    match response.answer {
        Some(cpb::handle_response::Answer::Accepted(accepted)) => Ok(cpb::RecordResponse {
            accepted: Some(accepted),
            rules_version: response.rules_version,
        }),
        other => panic!("a fact is never refused: {other:?}"),
    }
}

/// [`Remote`]'s descriptor, as angzarr-build generates it (decision
/// 14.42): what every remote ledger here registers by.
fn remote_descriptor() -> crate::v1::ComponentDescriptor {
    crate::toys::descriptor_of::<Ledger>(REMOTE_RULES)
}

/// A hand-written `CommandHandlerService`, boxed as `dyn`, registers as an
/// aggregate: the kernel dispatches its commands through it, stamps and
/// writes what it answers, and deduplicates a retry.
#[test]
fn a_boxed_command_handler_registers_as_an_aggregate() {
    let mut registry = Registry::new();
    let remote: Boxed = Box::new(Remote);
    registry
        .command_handler("ledger", remote, remote_descriptor())
        .unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let note = || record_to_ledger(4).correlated(4);
    let handled = kernel.handle_any(&store, note(), &at(9)).ready().unwrap();
    assert!(matches!(handled, Answer::Accepted(Handled::Applied(_))));
    let written = pages(&store, &ledger_cover());
    assert_eq!(written.len(), 1);
    assert_eq!(
        crate::angzarr_router::page_event(&written[0]),
        Some(&crate::pack(&ledger::Recorded {
            source_sequence: 0,
            cents: 1,
        }))
    );
    let meta = written[0].meta.clone().expect("stamped");
    assert_eq!(meta.rules_version, REMOTE_RULES);
    assert_eq!(
        meta.causation,
        Some(Causation::Command(crate::v1::CommandCause {
            command_id: Some(command_id(4)),
            provenance: Some(crate::v1::command_cause::Provenance::Client(
                crate::v1::ClientCause {}
            )),
        }))
    );
    assert_eq!(meta.correlation_id, Some(correlation(4)));
    let again = kernel.handle_any(&store, note(), &at(9)).ready().unwrap();
    assert!(
        matches!(again, Answer::Accepted(Handled::Duplicate(..))),
        "a retry is a duplicate"
    );
    drop(kernel);
    let mut registry = Arc::into_inner(registry).expect("the kernel is gone");
    assert_eq!(
        registry
            .command_handler("ledger", Remote, remote_descriptor())
            .err(),
        Some(crate::Misconfigured::DuplicateComponent {
            component: "ledger".to_string()
        })
    );
}

/// A [`Remote`] that keeps the `HandleRequest.recorded_at` of each input
/// it is handed.
struct Clocked(Arc<Mutex<Vec<Option<crate::Timestamp>>>>);

impl CommandHandlerService for Clocked {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            self.0.lock().unwrap().push(req.recorded_at);
            Remote.handle(req, Deadline::NONE).await
        })
    }

    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { as_recorded(self.handle(&as_handle(req), Deadline::NONE).await) })
    }
}

/// The kernel stamps the input's acceptance time on the `HandleRequest` it
/// hands the handler (decision 14.37, `HandleRequest.recorded_at`), and
/// its events carry that same instant as their `EventMeta.recorded_at`,
/// held to `max(the stream's last, now)`: a later input sampled earlier is
/// stamped at the last.
#[test]
fn the_kernel_stamps_the_inputs_acceptance_time_on_the_contextual_command() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut registry = Registry::new();
    registry
        .command_handler("ledger", Clocked(Arc::clone(&seen)), remote_descriptor())
        .unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let note = |id| record_to_ledger(id).correlated(4);
    kernel.handle_any(&store, note(4), &at(9)).ready().unwrap();
    kernel.handle_any(&store, note(5), &at(5)).ready().unwrap();
    let nine = at(9).now;
    assert_eq!(
        *seen.lock().unwrap(),
        [Some(nine), Some(nine)],
        "stamped on the input, held to the stream's last"
    );
    let stamped: Vec<_> = pages(&store, &ledger_cover())
        .iter()
        .map(|page| page.meta.as_ref().and_then(|m| m.recorded_at))
        .collect();
    assert_eq!(stamped, [Some(nine), Some(nine)], "the events' instant");
}

/// The answer a remote handler that cannot be reached gives:
/// angzarr-embedded-host's `ANGZARR_REASON_HANDLER_UNAVAILABLE`
/// (UNAVAILABLE, its cause in its metadata).
fn unreachable_answer() -> CodedError {
    CodedError {
        errors: Vec::new(),
        key: "ANGZARR_REASON_HANDLER_UNAVAILABLE".to_string(),
        args: [
            ("aggregate".to_string(), "ledger".to_string()),
            ("cause".to_string(), "not-running".to_string()),
        ]
        .into(),
        code: Code::Unavailable,
    }
}

/// A remote ledger that cannot be reached until `up` ([`unreachable_answer`]);
/// reached, it answers as [`Remote`].
struct Flaky {
    up: Arc<AtomicBool>,
}

impl CommandHandlerService for Flaky {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            match self.up.load(SeqCst) {
                true => Remote.handle(req, Deadline::NONE).await,
                false => Err(unreachable_answer()),
            }
        })
    }

    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { as_recorded(self.handle(&as_handle(req), Deadline::NONE).await) })
    }
}

/// The account toy, `remote` as the ledger, and a policy sending the ledger
/// a `Record` on each account's `Deposited`.
fn remote_registry(remote: Boxed) -> Registry {
    let mut registry = Registry::new();
    crate::toys::register::<Account>(&mut registry, Upcaster::new("account-upcaster", "account"))
        .unwrap();
    registry
        .command_handler("ledger", remote, remote_descriptor())
        .unwrap();
    registry
        .dispatch_policy(
            PolicyDispatch::new("account-ledger")
                .sending([record_type()])
                .on_event("account", "toy.account.v1.Deposited", |_, _| {
                    Ok(vec![crate::angzarr_router::policy::command(
                        Some(ledger_root()),
                        record(),
                    )])
                }),
        )
        .unwrap();
    registry
}

/// Account 1 opened (command 1, at 1 s), then a deposit (command 2, at
/// 2 s), whose `Deposited` is the policy's trigger, through `kernel`
/// (reporting to `reports`): the policy step's failure the bus reported
/// last, the deposit's call answering its own commit (decision 14.171).
#[track_caller]
fn open_then_deposit(
    kernel: &crate::Driven<'_>,
    store: &MemoryStore,
    reports: &crate::toys::Reports,
) -> angzarr_bus::Failed {
    let open = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    kernel
        .handle::<Account, _>(store, open, &at(1))
        .ready()
        .expect("the account opens");
    let deposit = command(cover("account", 1), AccountCmd::Deposit(5).to_any()).id(2);
    let deposited = kernel.handle::<Account, _>(store, deposit, &at(2)).ready();
    assert!(deposited.is_ok(), "the deposit's own answer: {deposited:?}");
    let reported = reports.of("account-ledger");
    reported
        .last()
        .cloned()
        .expect("the policy's step reported")
}

/// `failed`'s cause's code: the router's error's own, as the bus reports it.
fn code_of(failed: &angzarr_bus::Failed) -> &str {
    failed.cause.code()
}

/// An unreachable remote handler is a retryable failure, never a
/// rejection. At the origin the caller retries; as a policy's step on a
/// driven bus its output stays owed in the outbox (decision 14.118),
/// nothing is dead-lettered, and the next start sends it again once the
/// handler is reachable.
#[test]
fn an_unreachable_remote_handler_is_retried_by_position() {
    let up = Arc::new(AtomicBool::new(false));
    let registry = Arc::new(remote_registry(Box::new(Flaky { up: up.clone() })));
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told());

    let origin = kernel
        .handle_any(&store, record_to_ledger(3), &at(9))
        .ready()
        .expect_err("unreachable");
    assert!(
        matches!(
            &origin,
            Failure::Kernel(KernelError::HandlerUnavailable { cause, .. }) if cause == "not-running"
        ),
        "{origin:?}"
    );
    assert_eq!(origin.recovery(), Recovery::Retry);
    assert_eq!(origin.code(), "ANGZARR_REASON_HANDLER_UNAVAILABLE");

    let held = open_then_deposit(&kernel, &store, &reports);
    assert_eq!(code_of(&held), origin.code(), "{held:?}");
    assert_eq!(
        held.status,
        Some(angzarr_proto::google::rpc::Code::Unavailable),
        "a retry's: {held:?}"
    );
    assert!(log.lines().is_empty(), "retryable: nothing dead-lettered");
    assert!(pages(&store, &ledger_cover()).is_empty());

    up.store(true, SeqCst);
    kernel.drive(&store, None, None).ready().expect("started");
    assert_eq!(
        pages(&store, &ledger_cover()).len(),
        1,
        "sent again once reachable"
    );
}

/// A remote ledger down for its first `down_for` dispatches (as [`Flaky`]
/// down, retryable), then up; `calls` counts every dispatch.
struct Recovering {
    down_for: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
}

impl CommandHandlerService for Recovering {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, SeqCst);
            let down = self
                .down_for
                .fetch_update(SeqCst, SeqCst, |n| n.checked_sub(1))
                .is_ok();
            let up = Arc::new(AtomicBool::new(!down));
            Flaky { up }.handle(req, Deadline::NONE).await
        })
    }

    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { as_recorded(self.handle(&as_handle(req), Deadline::NONE).await) })
    }
}

/// Retries 3 times, from 10 ms, tripling, at most 50 ms apart, each wait
/// moved up to half of it either side at random.
fn capped() -> OnRetryable {
    OnRetryable {
        max_retries: 3,
        max_race_runs: crate::DEFAULT_RACE_RUNS,
        backoff: crate::Backoff {
            initial: std::time::Duration::from_millis(10),
            multiplier: 3.0,
            max: std::time::Duration::from_millis(50),
            jitter: 0.5,
        },
    }
}

/// [`remote_registry`] with [`Recovering`], down for `down_for`
/// dispatches; and its dispatch count.
fn recovering(down_for: usize) -> (Arc<Registry>, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let registry = Arc::new(remote_registry(Box::new(Recovering {
        down_for: Arc::new(AtomicUsize::new(down_for)),
        calls: Arc::clone(&calls),
    })));
    (registry, calls)
}

/// Retrying is on by default, with no config: three retries, from 100 ms,
/// doubling, at most 5 s apart, each wait moved up to a fifth either side
/// at random.
#[test]
fn retrying_is_on_by_default() {
    use std::time::Duration;
    let registry = Arc::new(crate::toys::registry());
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    assert_eq!(
        kernel.retryable(),
        OnRetryable {
            max_retries: 3,
            max_race_runs: crate::DEFAULT_RACE_RUNS,
            backoff: crate::Backoff {
                initial: Duration::from_millis(100),
                multiplier: 2.0,
                max: Duration::from_secs(5),
                jitter: 0.2,
            },
        }
    );
}

/// A retryable failure (decision 14.37: neither a business refusal nor a
/// bug) is retried with exponential backoff (10, 30, then 50 ms, the most,
/// not 90), each wait moved by its jitter (a draw of 0.25 at a jitter of
/// 0.5 takes a quarter off), as many times as the cap allows, then handed back
/// to its caller as last answered. The caller is waiting, so nothing is
/// dead-lettered (owner ruling, 2026-10-31: only work with no caller left
/// is; a policy's step is, below).
#[test]
fn a_retryable_failure_is_retried_with_backoff_and_jitter_then_handed_back() {
    let (registry, calls) = recovering(usize::MAX);
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::drawing(0.25));
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(capped())
            .time_with(waits.clone()),
    ));
    let failed = kernel
        .handle_any(&store, record_to_ledger(3), &at(9))
        .ready()
        .expect_err("still unreachable after the cap");
    assert!(
        matches!(
            &failed,
            Failure::Kernel(KernelError::HandlerUnavailable { .. })
        ),
        "{failed:?}"
    );
    assert_eq!(calls.load(SeqCst), 4, "the first attempt and 3 retries");
    assert_eq!(waits.micros(), [7_500, 22_500, 37_500]);
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// `max_retries = 0` turns retrying off: a retryable failure goes back to
/// the caller at once, waits for nothing and is not dead-lettered; as a
/// policy's step, its position holds, so a resume runs it again.
#[test]
fn no_retries_turns_retrying_off() {
    let (registry, calls) = recovering(usize::MAX);
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(OnRetryable {
                max_retries: 0,
                ..capped()
            })
            .time_with(waits.clone()),
    ));
    let failed = kernel
        .handle_any(&store, record_to_ledger(3), &at(9))
        .ready();
    assert!(failed.is_err());
    assert_eq!(calls.load(SeqCst), 1);
    assert!(waits.micros().is_empty());
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// A fact is never dead-lettered (decision 14.120): a fact whose remote
/// handler fails retryably, with retrying off, is handed back to its
/// sender at once, which holds it and retries; the handler is called
/// once, and nothing is written or dead-lettered.
#[test]
fn a_facts_retryable_failure_is_handed_back_and_never_dead_lettered() {
    let (registry, calls) = recovering(usize::MAX);
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(OnRetryable {
                max_retries: 0,
                ..capped()
            })
            .time_with(waits.clone()),
    ));
    let failed = kernel
        .record_any(
            &store,
            crate::toys::fact(ledger_cover(), record(), "ext-1"),
            &at(9),
        )
        .ready()
        .err()
        .expect("the remote is unreachable");
    assert!(
        matches!(
            &failed,
            Failure::Kernel(KernelError::HandlerUnavailable { .. })
        ),
        "{failed:?}"
    );
    assert_eq!(calls.load(SeqCst), 1, "never run again");
    assert!(waits.micros().is_empty());
    assert!(log.lines().is_empty(), "{:?}", log.lines());
    assert!(pages(&store, &ledger_cover()).is_empty(), "nothing written");
}

/// As a policy's step, the same: retried up to the cap, then
/// dead-lettered. A destination unreachable to the cap is the
/// destination's failure, never the sender's (decision 14.163): the
/// policy's position moves past the trigger whatever its setting, so a
/// resume does not run the step again.
#[test]
fn a_policy_steps_retryable_failure_is_dead_lettered_after_the_cap() {
    let letter = format!(
        "ledger: ANGZARR_REASON_HANDLER_UNAVAILABLE aggregate=ledger cause=not-running stream={} retry_count=3",
        crate::error::cover_text(&ledger_cover())
    );
    for setting in [
        OnHandlerFailure::Skip,
        OnHandlerFailure::Park,
        OnHandlerFailure::Halt,
    ] {
        let (registry, calls) = recovering(usize::MAX);
        let store = MemoryStore::new();
        let log = Arc::new(MemoryDeadLetters::new());
        let waits = Arc::new(Waits::default());
        let reports = crate::toys::Reports::new();
        let kernel = crate::Driven::serving(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(capped())
                .time_with(waits.clone())
                .on_handler_failure(setting),
        ))
        .told(reports.told());
        let held = open_then_deposit(&kernel, &store, &reports);
        assert_eq!(
            held.status,
            Some(angzarr_proto::google::rpc::Code::Unavailable),
            "the policy's step is unreachable: {held:?}"
        );
        assert_eq!(calls.load(SeqCst), 4, "{setting:?}");
        assert_eq!(waits.micros(), [10_000, 30_000, 50_000], "{setting:?}");
        let lines = log.lines();
        assert_eq!(lines.len(), 1, "{setting:?}: {lines:?}");
        assert!(lines[0].contains(&letter), "{letter}: {lines:?}");
        let _ = kernel.resume(&store, &at(3)).ready();
        assert_eq!(calls.load(SeqCst), 4, "not run again, {setting:?}");
    }
}

/// A retryable failure that clears within the cap writes nothing extra: no
/// dead letter, the step's events once, and only the backoffs it needed.
#[test]
fn a_success_within_the_cap_writes_nothing_extra() {
    let (registry, calls) = recovering(2);
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(capped())
            .time_with(waits.clone()),
    ));
    let handled = kernel
        .handle_any(&store, record_to_ledger(3), &at(9))
        .ready();
    assert!(
        matches!(handled, Ok(Answer::Accepted(Handled::Applied(_)))),
        "{:?}",
        handled.err()
    );
    assert_eq!(calls.load(SeqCst), 3);
    assert_eq!(waits.micros(), [10_000, 30_000]);
    assert!(log.lines().is_empty(), "{:?}", log.lines());
    assert_eq!(pages(&store, &ledger_cover()).len(), 1);
}

/// A remote ledger that fails every command with `error`, counting its
/// dispatches.
struct Counted {
    error: CodedError,
    calls: Arc<AtomicUsize>,
}

impl CommandHandlerService for Counted {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, SeqCst);
            Err(self.error.clone())
        })
    }

    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { as_recorded(self.handle(&as_handle(req), Deadline::NONE).await) })
    }
}

/// [`remote_registry`] with [`Counted`] failing every command with
/// `error`; and its dispatch count.
fn failing_with(error: CodedError) -> (Arc<Registry>, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let registry = Arc::new(remote_registry(Box::new(Counted {
        error,
        calls: Arc::clone(&calls),
    })));
    (registry, calls)
}

/// [`failing_with`] a code of the ledger's own, one the router does not
/// know, under status `grpc`, with no args.
fn counted(code: &str, grpc: Code) -> (Arc<Registry>, Arc<AtomicUsize>) {
    failing_with(CodedError {
        errors: Vec::new(),
        key: code.to_string(),
        args: Default::default(),
        code: grpc,
    })
}

/// ABORTED is the coordinator's alone (the owner's ruling Q1): a handler
/// answering it has a bug. Its outside caller is answered the bug at once,
/// never retried, and the command is dead-lettered as its handler's bug,
/// its own code the cause.
#[test]
fn a_handlers_own_aborted_is_its_bug_to_an_outside_caller() {
    let (registry, calls) = counted("TOY_LEDGER_MOVED", Code::Aborted);
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(capped())
            .time_with(waits.clone()),
    ));
    let failed = kernel
        .handle_any(&store, record_to_ledger(3), &at(9))
        .ready();
    let Err(Failure::Kernel(KernelError::Router(coded))) = failed else {
        panic!("the handler's bug: {failed:?}");
    };
    assert_eq!(coded.code, Code::Internal, "never ABORTED");
    assert_eq!(calls.load(SeqCst), 1, "not retried");
    assert!(waits.micros().is_empty());
    crate::toys::assert_letter(
        &crate::toys::one_letter(log.letters()),
        ComponentKind::Aggregate,
        &crate::toys::reason(
            "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
            &[("cause", "TOY_LEDGER_MOVED"), ("cause.status", "ABORTED")],
        ),
        0,
    );
}

/// Only the runtime answers INVALID_ARGUMENT (decision 14.163): a
/// handler's own INVALID_ARGUMENT would blame its caller for a malformed
/// input, so the runtime remaps it to the handler's bug, INTERNAL
/// ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, its key the `cause`, its args
/// `cause.<arg>` and `cause.status` the status it answered. Guards a
/// sender parked, or a caller told its input was malformed, for a
/// handler's own fault.
#[test]
fn a_handlers_own_invalid_argument_is_its_bug() {
    let registry = failing_with(CodedError {
        errors: Vec::new(),
        key: "TOY_LEDGER_PICKY".to_string(),
        args: [("seat".to_string(), "3".to_string())].into(),
        code: Code::InvalidArgument,
    })
    .0;
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let failed = Kernel::new(Settings::new(registry.clone()).log_with(log.clone()))
        .handle_any(&store, record_to_ledger(3), &at(9))
        .ready();
    let Err(Failure::Kernel(KernelError::Router(coded))) = failed else {
        panic!("the handler's bug: {failed:?}");
    };
    assert_eq!(coded.code, Code::Internal, "never INVALID_ARGUMENT");
    assert_eq!(coded.key, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    crate::toys::assert_letter(
        &crate::toys::one_letter(log.letters()),
        ComponentKind::Aggregate,
        &crate::toys::reason(
            "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
            &[
                ("cause", "TOY_LEDGER_PICKY"),
                ("cause.seat", "3"),
                ("cause.status", "INVALID_ARGUMENT"),
            ],
        ),
        0,
    );
}

/// A handler's own INVALID_ARGUMENT or ABORTED with no key of its own has
/// the status's name as its `cause` (decision 14.163), so its letter
/// still names what it answered.
#[test]
fn a_handlers_keyless_status_is_its_cause() {
    for (grpc, name) in [
        (Code::InvalidArgument, "INVALID_ARGUMENT"),
        (Code::Aborted, "ABORTED"),
    ] {
        let remapped = crate::route::from_handler(CodedError {
            errors: Vec::new(),
            key: String::new(),
            args: Default::default(),
            code: grpc,
        });
        assert_eq!(remapped.code, Code::Internal, "{name}");
        assert_eq!(remapped.args.get("cause").map(String::as_str), Some(name));
        assert_eq!(
            remapped.args.get("cause.status").map(String::as_str),
            Some(name)
        );
    }
}

/// The router's own INVALID_ARGUMENT keys are the runtime's answer, not a
/// handler's (decision 14.163): a key of `AngzarrReason` passes as
/// answered, the sender's malformed output for it to follow its setting.
#[test]
fn the_routers_own_invalid_argument_is_not_remapped() {
    let routers = CodedError {
        errors: Vec::new(),
        key: angzarr_proto::v1::AngzarrReason::NotItsStream
            .as_str_name()
            .to_string(),
        args: Default::default(),
        code: Code::InvalidArgument,
    };
    assert_eq!(crate::route::from_handler(routers.clone()), routers);
}

/// A bug of the fatal kind (INTERNAL, UNKNOWN, DATA_LOSS) is dead-lettered
/// at once, never retried; any other status that is no refusal and not
/// ABORTED (UNAVAILABLE, UNIMPLEMENTED and the rest) is a retryable bug:
/// retried, then handed back to its waiting caller, not dead-lettered.
#[test]
fn a_fatal_bug_is_never_retried_and_a_retryable_one_is() {
    for (grpc, attempts, letters) in [
        (Code::Internal, 1, 1),
        (Code::Unknown, 1, 1),
        (Code::DataLoss, 1, 1),
        (Code::Unavailable, 4, 0),
        (Code::Unimplemented, 4, 0),
    ] {
        let (registry, calls) = counted("TOY_LEDGER_BROKE", grpc);
        let store = MemoryStore::new();
        let log = Arc::new(MemoryDeadLetters::new());
        let waits = Arc::new(Waits::default());
        let kernel = crate::Driven::serving(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(capped())
                .time_with(waits.clone()),
        ));
        let failed = kernel
            .handle_any(&store, record_to_ledger(3), &at(9))
            .ready();
        assert!(failed.is_err(), "{grpc:?}");
        assert_eq!(calls.load(SeqCst), attempts, "{grpc:?}");
        assert_eq!(log.lines().len(), letters, "{grpc:?}: {:?}", log.lines());
    }
}

/// [`failing_with`] a code the router does not know, `TOY_LEDGER_BROKE`,
/// under status `grpc`, with a `seat` arg.
fn faulty(grpc: Code) -> Arc<Registry> {
    failing_with(CodedError {
        errors: Vec::new(),
        key: "TOY_LEDGER_BROKE".to_string(),
        args: [("seat".to_string(), "3".to_string())].into(),
        code: grpc,
    })
    .0
}

/// `lines` is one dead letter, of the ledger's record command, its line
/// holding `cause` (the key and args, as answered) and no English.
#[track_caller]
fn dead_lettered(lines: &[String], cause: &str) {
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].starts_with(crate::DEAD_LETTER_PREFIX),
        "{}",
        lines[0]
    );
    assert!(
        lines[0].contains(cause),
        "its own key and args, as answered, {cause}: {}",
        lines[0]
    );
    assert!(!lines[0].contains("broke"), "no English: {}", lines[0]);
    assert!(
        lines[0].contains(" command_id="),
        "the command: {}",
        lines[0]
    );
}

/// A resume over `store` finds nothing still owed and dead-letters
/// nothing: the position moved past the trigger.
#[track_caller]
fn nothing_left_owed(registry: &Arc<Registry>, store: &MemoryStore) {
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let resumed = kernel
        .resume(store, &at(9))
        .ready()
        .expect("nothing left owed");
    assert!(
        resumed.steps().is_empty(),
        "the position moved past the trigger"
    );
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// A code the router does not know, failed with a fatal bug's status
/// (INTERNAL, UNKNOWN, DATA_LOSS), is a bug, never a rejection: the
/// router's error, `Recovery::Bug`, dead-lettered by its code and args (no
/// English), at the origin and as a policy's step, whose position moves
/// past the trigger, as for a policy's own error: the dead letter is the
/// record to replay, so a resume does not run it again.
#[test]
fn an_unknown_code_failed_under_a_fatal_status_is_a_dead_lettered_bug() {
    let cause = "ledger: TOY_LEDGER_BROKE seat=3";
    for grpc in [Code::Internal, Code::Unknown, Code::DataLoss] {
        let registry = faulty(grpc);
        let store = MemoryStore::new();
        let log = Arc::new(MemoryDeadLetters::new());
        let kernel = Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(no_retries()),
        );

        let origin = kernel
            .handle_any(&store, record_to_ledger(3), &at(9))
            .ready()
            .expect_err("failed");
        assert_eq!(coded(&origin).key, "TOY_LEDGER_BROKE", "{grpc:?}");
        assert!(matches!(origin, Failure::Kernel(_)), "{grpc:?}: {origin:?}");
        assert_eq!(origin.recovery(), Recovery::Bug, "{grpc:?}");
        dead_lettered(&log.lines(), cause);
        assert!(
            log.lines()[0].contains(&command_id(3).to_string()),
            "the origin's command id: {:?}",
            log.lines()
        );

        let log = Arc::new(MemoryDeadLetters::new());
        let reports = crate::toys::Reports::new();
        let kernel = crate::Driven::new(Kernel::new(
            Settings::new(registry.clone()).log_with(log.clone()),
        ))
        .told(reports.told());
        let held = open_then_deposit(&kernel, &store, &reports);
        assert_eq!(code_of(&held), "TOY_LEDGER_BROKE", "{grpc:?}");
        assert_eq!(
            held.status,
            angzarr_proto::google::rpc::Code::try_from(grpc as i32).ok(),
            "{grpc:?}: as its handler failed it"
        );
        dead_lettered(&log.lines(), cause);

        nothing_left_owed(&registry, &store);
    }
}

/// A policy's one output failing as its handler's bug moves the policy's
/// position past the trigger once, with its outbox write (decision
/// 14.118): a second write of the same position, after every output is
/// dispatched, is a needless write per failed step (one the store covers
/// or refuses).
#[test]
fn a_policys_one_failed_output_moves_its_position_in_one_write() {
    use angzarr_ports::faulty::FaultyStore;
    let registry = faulty(Code::Internal);
    let store = FaultyStore::new(MemoryStore::new());
    let reports = crate::toys::Reports::new();
    let kernel =
        crate::Driven::new(Kernel::new(Settings::new(registry.clone()))).told(reports.told());
    let open = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    let _opened = kernel.handle::<Account, _>(&store, open, &at(1)).ready();
    let deposit = command(cover("account", 1), AccountCmd::Deposit(5).to_any()).id(2);
    let held = kernel.handle::<Account, _>(&store, deposit, &at(2)).ready();
    assert!(held.is_ok(), "the deposit's own answer: {held:?}");
    assert_eq!(
        reports.of("account-ledger").len(),
        1,
        "its output failed: {:?}",
        reports.failed()
    );
    let past = ("account-ledger".to_string(), cover("account", 1), 2);
    let marks = (store.writes().iter())
        .filter(|w| w.positions.contains(&past))
        .count();
    assert_eq!(
        marks,
        1,
        "moved past the deposit, once: {:?}",
        store.writes()
    );
}

/// Under `OnHandlerFailure::Park`, a handler's bug in a policy's step is
/// still dead-lettered, but its destination's bug is the destination's
/// failure, never the sender's (decision 14.163): the policy moves past
/// its trigger whatever its setting, so a resume runs nothing again.
#[test]
fn under_park_a_destinations_bug_in_a_policys_step_moves_it_past() {
    let registry = faulty(Code::Internal);
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Park),
    ))
    .told(reports.told());
    let held = open_then_deposit(&kernel, &store, &reports);
    assert_eq!(code_of(&held), "TOY_LEDGER_BROKE");
    assert_eq!(log.lines().len(), 1, "{:?}", log.lines());
    let resumed = kernel.resume(&store, &at(9)).ready();
    assert!(resumed.is_ok(), "nothing owed: {:?}", resumed.err());
    assert_eq!(
        log.lines().len(),
        1,
        "never dead-lettered again: {:?}",
        log.lines()
    );
}

/// The account toy, the toy ledger, and a policy (a hand-written table, as
/// a remote one answers) whose React fails each account's `Deposited`
/// with `error`.
fn reacting_with(error: CodedError) -> Registry {
    let mut registry = Registry::new();
    crate::toys::register::<Account>(&mut registry, Upcaster::new("account-upcaster", "account"))
        .unwrap();
    crate::toys::register::<Ledger>(&mut registry, Upcaster::new("ledger-upcaster", "ledger"))
        .unwrap();
    registry
        .dispatch_policy(
            PolicyDispatch::new("account-ledger")
                .sending([record_type()])
                .on_event("account", "toy.account.v1.Deposited", move |_, _| {
                    Err(HandlerError::Coded(error.clone()))
                }),
        )
        .unwrap();
    registry
}

/// prost's error for bytes that do not decode.
fn decode_error() -> prost::DecodeError {
    <Cover as prost::Message>::decode(&[0xff_u8][..]).expect_err("not a Cover")
}

/// Owner's ruling, 2026-12-14: bad parsing never retries, it is always
/// dead-lettered. A policy's React that cannot parse its input, answered
/// under the router's key for it (ANGZARR_REASON_PAYLOAD_UNDECODABLE, a
/// payload that does not decode, whatever its kind), fails the same on every run:
/// under `OnHandlerFailure::Park` too its trigger is dead-lettered once, the
/// reason as answered, and its position moves past it, so the stream is
/// never parked by it (decision 14.163). Told by its key, never its
/// status: the policy's own INTERNAL error under any other key, bare or as
/// a handler's bug, parks the stream at the trigger, and a resume hands
/// the parked trigger nothing again: no second run, no second letter.
#[test]
fn under_park_a_policys_unparseable_input_moves_past_and_its_own_bug_parks() {
    let own = CodedError {
        errors: Vec::new(),
        key: "TOY_POLICY_BROKE".to_string(),
        args: Default::default(),
        code: Code::Internal,
    };
    for (error, unparseable) in [
        (
            CodedError::undecodable(
                crate::angzarr_router::error::PayloadKind::Event,
                "/toy.account.v1.Deposited",
                "toy.account.v1.Deposited",
                &decode_error().to_string(),
            ),
            true,
        ),
        (own, false),
        (CodedError::bug("TOY_POLICY_BROKE", []), false),
    ] {
        let registry = Arc::new(reacting_with(error.clone()));
        let store = MemoryStore::new();
        let log = Arc::new(MemoryDeadLetters::new());
        let reports = crate::toys::Reports::new();
        let kernel = crate::Driven::serving(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(no_retries())
                .on_handler_failure(OnHandlerFailure::Park),
        ))
        .told(reports.told());
        let failed = open_then_deposit(&kernel, &store, &reports);
        assert_eq!(
            failed.status,
            Some(angzarr_proto::google::rpc::Code::Internal),
            "the policy's own failure: {failed:?}"
        );
        let lines = log.lines();
        assert_eq!(lines.len(), 1, "{}: {lines:?}", error.key);
        assert!(lines[0].contains(&error.key), "as answered: {lines:?}");
        let trigger = 1;
        let held = crate::toys::position(&store, "account-ledger", &cover("account", 1));
        assert_eq!(
            held > trigger,
            unparseable,
            "{}: moved past only when unparseable, at {held}",
            error.key
        );
        let resumed = kernel.resume(&store, &at(9)).ready();
        assert!(resumed.is_ok(), "{}: {:?}", error.key, resumed.err());
        assert_eq!(log.lines().len(), 1, "{}: never run again", error.key);
    }
}

/// A handler's bug (angzarr-router's `CodedError::bug`, decision 14.37) is
/// INTERNAL ANGZARR_REASON_UNHANDLED_HANDLER_ERROR with the handler's own
/// code and args as its cause: `Recovery::Bug`, dead-lettered by that code
/// and its cause (`cause=<code>`, `cause.<arg>`), at the origin and as a
/// policy's step, whose position moves past the trigger.
#[test]
fn a_handlers_bug_is_dead_lettered_with_its_code_as_the_cause() {
    let (registry, _) = failing_with(CodedError::bug(
        "TOY_LEDGER_BROKE",
        [("seat".to_string(), "3".to_string())],
    ));
    let cause =
        "ledger: ANGZARR_REASON_UNHANDLED_HANDLER_ERROR cause=TOY_LEDGER_BROKE cause.seat=3";
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    );

    let origin = kernel
        .handle_any(&store, record_to_ledger(3), &at(9))
        .ready()
        .expect_err("failed");
    assert!(matches!(origin, Failure::Kernel(_)), "{origin:?}");
    assert_eq!(coded(&origin).key, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    assert_eq!(origin.recovery(), Recovery::Bug);
    dead_lettered(&log.lines(), cause);

    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told());
    let held = open_then_deposit(&kernel, &store, &reports);
    assert_eq!(code_of(&held), "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    assert_eq!(
        held.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "a bug"
    );
    dead_lettered(&log.lines(), cause);

    nothing_left_owed(&registry, &store);
}

// ---------------------------------------------------------------- a refusal fact's source

/// A registry with [`FailsFacts`] failing with `error` as the source of a
/// policy that sends the toy ledger a `Record` it refuses (over its limit)
/// on each `Opened`, and answers every refusal with a fact of the
/// account's, which the account fails on; and a store with account 1
/// holding no event.
fn refused_into(error: CodedError) -> (Arc<Registry>, MemoryStore) {
    let mut registry = Registry::new();
    registry
        .command_handler(
            "account",
            FailsFacts(error),
            crate::toys::descriptor_of::<Account>("v2"),
        )
        .unwrap();
    crate::toys::register::<Ledger>(&mut registry, Upcaster::new("ledger-upcaster", "ledger"))
        .unwrap();
    registry
        .dispatch_policy(
            PolicyDispatch::new("account-ledger")
                .sending([record_type(), payment_type()])
                .on_event("account", "toy.account.v1.Opened", |_, _| {
                    Ok(vec![crate::angzarr_router::policy::command(
                        Some(ledger_root()),
                        crate::pack(&ledger::Record {
                            source_sequence: 0,
                            cents: LEDGER_LIMIT + 1,
                        }),
                    )])
                })
                // Its refusal callback answers the refusal with a fact of
                // the account's, to the trigger's root.
                .on_refused(|_, _, ctx| {
                    let root = ctx.trigger.cover.and_then(|cover| cover.root.clone());
                    let fact = AccountFact::PaymentReceived(0).to_any();
                    Ok(vec![crate::angzarr_router::policy::fact(root, fact)])
                }),
        )
        .unwrap();
    let registry = Arc::new(registry);
    (registry, MemoryStore::new())
}

/// The full name of the account's payment fact, the refusal callback's
/// answer, which the policy sends beside its record.
fn payment_type() -> String {
    crate::type_name(&AccountFact::PaymentReceived(0).to_any().type_url).to_string()
}

/// Account 1's opening, the policy's trigger.
fn open() -> CommandBook {
    command(cover("account", 1), AccountCmd::Open.to_any()).id(2)
}

/// A refusal fact its source fails on with its own bug is parked there
/// at the retry cap (decision 14.147): dead-lettered as rejected_fact at
/// the source, the source's reason as answered, and the policy's position
/// moves on under either policy-bug setting (the fact is not the policy's
/// bug), so a resume sends nothing again.
#[test]
fn a_refusal_fact_its_source_fails_on_with_its_bug_is_parked_there() {
    for setting in [OnHandlerFailure::Skip, OnHandlerFailure::Park] {
        let (registry, store) = refused_into(CodedError::bug("TOY_ACCOUNT_FACT_BROKE", []));
        let log = Arc::new(MemoryDeadLetters::new());
        let kernel = crate::Driven::serving(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(no_retries())
                .on_handler_failure(setting),
        ));
        let _ = kernel.handle_any(&store, open(), &at(9)).ready();
        let letters = log.letters();
        let [letter] = letters.as_slice() else {
            panic!("{setting:?}: one letter: {letters:?}");
        };
        assert!(
            matches!(
                &letter.payload,
                Some(crate::v1::angzarr_dead_letter::Payload::RejectedFact(_))
            ),
            "{setting:?}: the fact parked: {letter:?}"
        );
        assert_eq!(letter.source_component, "account", "{setting:?}");
        assert!(
            format!("{:?}", letter.why).contains("TOY_ACCOUNT_FACT_BROKE"),
            "{setting:?}: {letter:?}"
        );

        let resumed = kernel.resume(&store, &at(9)).ready();
        assert!(
            resumed.is_ok(),
            "{setting:?}: moved on: {:?}",
            resumed.err()
        );
        assert_eq!(log.letters().len(), 1, "{setting:?}: parked once");
    }
}

/// A refusal fact its source fails on with a retryable bug is retried to
/// the cap, then held, never dead-lettered (decision 14.120): the bus
/// reports the source's failure as last answered, the fact owed in the
/// outbox, and after the next start it is owed there still.
#[test]
fn a_refusal_fact_its_source_cannot_take_yet_is_retried_then_held() {
    let (registry, store) = refused_into(CodedError {
        errors: Vec::new(),
        key: "TOY_ACCOUNT_BUSY".to_string(),
        args: Default::default(),
        code: Code::Unavailable,
    });
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(capped())
            .time_with(waits.clone()),
    ))
    .told(reports.told());
    let opened = kernel.handle_any(&store, open(), &at(9)).ready();
    assert!(opened.is_ok(), "the opening's own answer: {opened:?}");
    assert_eq!(waits.micros()[..3], [10_000, 30_000, 50_000]);
    let failed = reports.of("account-ledger");
    let failed = failed.last().expect("the source still cannot take it");
    assert_eq!(code_of(failed), "TOY_ACCOUNT_BUSY", "as last answered");
    assert!(log.lines().is_empty(), "{:?}", log.lines());
    assert_eq!(owed(&store), 1, "the refusal fact owed");

    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told());
    kernel.drive(&store, None, None).ready().expect("started");
    assert_eq!(owed(&store), 1, "owed there still");
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

// ---------------------------------------------------------------- the account's own handlers

/// The account's bug: a defect, never a business answer, keyed and with
/// its args like any diagnostic; its English is for a person, never the
/// wire.
#[derive(Debug)]
struct AccountBroke {
    seat: i64,
}

impl fmt::Display for AccountBroke {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the account at seat {} broke", self.seat)
    }
}

impl Diagnostic for AccountBroke {
    fn code(&self) -> &str {
        "toy-account-broke"
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("seat", self.seat.into())]
    }
}

/// The account toy registered with `open` as its only handler, on
/// angzarr-router's table: the opening's.
fn account_opening_with(
    open: impl Fn() -> Result<Emit<crate::toys::account::AccountState>, HandlerError>
        + Send
        + Sync
        + 'static,
) -> Registry {
    let mut registry = Registry::new();
    registry
        .register::<Account>(
            crate::toys::generated::<Account>(),
            Upcaster::new("account-upcaster", "account"),
            |table| table.on_command("toy.account.cmd.v1.Open", move |_, _, _| open()),
        )
        .unwrap();
    registry
}

/// Account 1's opening (command `n`, at `n` s) through `kernel`.
fn opening(kernel: &Kernel, store: &MemoryStore, n: u128) -> Result<Answer, Failure<Infallible>> {
    let book = command(cover("account", 1), AccountCmd::Open.to_any()).id(n);
    kernel
        .handle::<Account, _>(store, book, &at(n as i64))
        .ready()
}

/// A handler's bug is a bug, never a refusal: INTERNAL
/// ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, `Recovery::Bug`, dead-lettered
/// with the bug's code as its `cause` and its args as `cause.<arg>`, no
/// English, and nothing written.
#[test]
fn a_handlers_bug_is_dead_lettered_and_writes_nothing() {
    let registry = Arc::new(account_opening_with(|| {
        Err(crate::route::bug(&AccountBroke { seat: 3 }))
    }));
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    ));

    let failure = opening(&kernel, &store, 1).expect_err("the account broke");

    assert!(
        matches!(&failure, Failure::Kernel(KernelError::Router(_))),
        "{failure:?}"
    );
    assert_eq!(
        coded(&failure).key,
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
        "a bug, not a refusal: {failure:?}"
    );
    assert_eq!(failure.recovery(), Recovery::Bug);
    let lines = log.lines();
    assert_eq!(lines.len(), 1, "dead-lettered once: {lines:?}");
    let cause =
        "account: ANGZARR_REASON_UNHANDLED_HANDLER_ERROR cause=toy-account-broke cause.seat=3";
    assert!(lines[0].contains(cause), "{cause}: {}", lines[0]);
    assert!(
        !lines[0].contains("the account at"),
        "no English: {}",
        lines[0]
    );
    crate::toys::assert_letter(
        &crate::toys::one_letter(log.letters()),
        ComponentKind::Aggregate,
        &crate::toys::reason(
            "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
            &[("cause", "toy-account-broke"), ("cause.seat", "3")],
        ),
        0,
    );
    assert!(
        pages(&store, &cover("account", 1)).is_empty(),
        "nothing written"
    );
}

/// A handler's refusal is the command's answer, never the call's failure,
/// and carries no status (decision 14.124): its typed object, nothing
/// dead-lettered and nothing written.
#[test]
fn a_handlers_refusal_is_the_commands_answer() {
    let registry = Arc::new(crate::toys::registry());
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    ));
    let deposit = command(cover("account", 1), AccountCmd::Deposit(4).to_any()).id(1);

    let answer = kernel
        .handle::<Account, _>(&store, deposit, &at(1))
        .ready()
        .expect("answered, not failed");

    let rejected = crate::toys::refused(answer);
    assert_eq!(rejected.rejection::<Refused>(), Some(&Refused::NotOpen));
    assert!(log.lines().is_empty(), "a refusal is not dead-lettered");
    assert!(
        pages(&store, &cover("account", 1)).is_empty(),
        "nothing written"
    );
}

/// The account's opening, probing an outside dependency down for its first
/// `down_for` attempts: while it is down the opening's handler (or, with
/// `step`, its continuation step) fails with a retryable bug, UNAVAILABLE,
/// [`AccountBroke`] at seat 5 (6 in the step); once it is up, an
/// `Opened`. And how many attempts reached the dependency.
fn probing(down_for: usize, step: bool) -> (Arc<Registry>, Arc<AtomicUsize>) {
    let attempts = Arc::new(AtomicUsize::new(0));
    let down_for = Arc::new(AtomicUsize::new(down_for));
    let probe = {
        let attempts = Arc::clone(&attempts);
        move |seat: i64| -> Result<(), HandlerError> {
            attempts.fetch_add(1, SeqCst);
            let down = down_for
                .fetch_update(SeqCst, SeqCst, |n| n.checked_sub(1))
                .is_ok();
            match down {
                true => Err(probe_failure(seat)),
                false => Ok(()),
            }
        }
    };
    let registry = Arc::new(account_opening_with(move || {
        let opened = Emit::of([crate::toys::AccountEvent::Opened.to_any()]);
        if !step {
            return probe(5).map(|()| opened);
        }
        let probe = probe.clone();
        Ok(opened.then(move |_, _| probe(6).map(|()| Emit::none())))
    }));
    (registry, attempts)
}

/// A probe's failure at `seat` while its dependency is down: a retryable
/// bug, UNAVAILABLE, as a handler marks one (angzarr-router's
/// `CodedError::retryable_bug`).
fn probe_failure(seat: i64) -> HandlerError {
    let broke = AccountBroke { seat };
    HandlerError::Coded(CodedError::retryable_bug(
        RetryableStatus::Unavailable,
        broke.code(),
        angzarr_coordinator_base::flat_args(&broke),
    ))
}

/// A handler's retryable bug is retried up to the cap, each wait the
/// backoff moved by its jitter (a quarter off, here), through the
/// injected `Time`; then the caller
/// gets it as ANGZARR_REASON_UNHANDLED_HANDLER_ERROR with its cause, under
/// its status, `Recovery::Retry`. The caller is waiting, so nothing is
/// dead-lettered, and nothing is written.
#[test]
fn a_handlers_retryable_bug_is_retried_to_the_cap_then_handed_back() {
    let (registry, attempts) = probing(usize::MAX, false);
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::drawing(0.25));
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(capped())
            .time_with(waits.clone()),
    ));

    let failed = opening(&kernel, &store, 3).expect_err("still down after the cap");

    let error = coded(&failed);
    assert_eq!(
        error.key, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
        "{failed:?}"
    );
    assert_eq!(
        error.args.get("cause").map(String::as_str),
        Some("toy-account-broke")
    );
    assert_eq!(error.code, Code::Unavailable, "{failed:?}");
    assert_eq!(failed.recovery(), Recovery::Retry);
    assert_eq!(attempts.load(SeqCst), 4, "the first attempt and 3 retries");
    assert_eq!(waits.micros(), [7_500, 22_500, 37_500]);
    assert!(log.lines().is_empty(), "{:?}", log.lines());
    assert!(
        pages(&store, &cover("account", 1)).is_empty(),
        "nothing written"
    );
}

/// A retryable bug that clears within the cap writes once and nothing
/// extra: the decision's event, no dead letter, only the backoffs it
/// needed. A step's, the same.
#[test]
fn a_success_within_the_cap_writes_once_and_nothing_extra() {
    for step in [false, true] {
        let (registry, attempts) = probing(2, step);
        let store = MemoryStore::new();
        let log = Arc::new(MemoryDeadLetters::new());
        let waits = Arc::new(Waits::default());
        let kernel = crate::Driven::serving(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(capped())
                .time_with(waits.clone()),
        ));

        let handled = opening(&kernel, &store, 3);

        assert!(
            matches!(handled, Ok(Answer::Accepted(Handled::Applied(_)))),
            "step {step}: {:?}",
            handled.err()
        );
        assert_eq!(attempts.load(SeqCst), 3, "step {step}");
        assert_eq!(waits.micros(), [10_000, 30_000], "step {step}");
        assert!(log.lines().is_empty(), "step {step}: {:?}", log.lines());
        assert_eq!(
            pages(&store, &cover("account", 1)).len(),
            1,
            "step {step}: written once"
        );
    }
}

/// An aggregate's input goes through the router too: a command type the
/// account has no handler for is the router's
/// `ANGZARR_REASON_UNKNOWN_COMMAND_TYPE`, and nothing is written.
#[test]
fn an_aggregates_unknown_command_is_the_routers_unknown_command_type() {
    let registry = Arc::new(crate::toys::registry());
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    ));
    let unknown = command(
        cover("account", 1),
        crate::pack(&crate::toys::account::v9::Bonus { cents: 1 }),
    )
    .id(1);
    let failed = kernel
        .handle::<Account, _>(&store, unknown, &at(1))
        .ready()
        .expect_err("a command the account does not handle is refused");
    assert_eq!(
        coded(&failed).key,
        "ANGZARR_REASON_UNKNOWN_COMMAND_TYPE",
        "{failed}"
    );
    assert!(pages(&store, &cover("account", 1)).is_empty());
    // The router's own error on malformed input is a bug (INTERNAL; the
    // owner's ruling, 2026-10-29): alerted and dead-lettered under the
    // router's key, with its args, never a refusal (decision 14.48).
    assert_eq!(failed.recovery(), Recovery::Bug);
    let lines = log.lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].contains("account: ANGZARR_REASON_UNKNOWN_COMMAND_TYPE "),
        "{lines:?}"
    );
    assert!(
        lines[0].contains("type_url=/toy.account.v9.Bonus"),
        "{lines:?}"
    );
}

/// How many outputs the policies owe: written to the outbox with their
/// position, not yet delivered (decision 14.118).
fn owed(store: &MemoryStore) -> usize {
    crate::Outbox::pending(store, usize::MAX)
        .ready()
        .unwrap()
        .len()
}
