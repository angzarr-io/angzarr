//! What a served bus runs again, and how often: a projector's or a
//! policy's retryable failure is waited out under the backoff, run again
//! up to `max_retries` times and then dead-lettered with its retries;
//! with retrying off (a retry budget of zero), it is reported at once. A
//! failure's class decides which are retryable. A reaction's failure is
//! the bus's report, never the call's answer (decision 14.171); driven
//! (sync inline), nothing is retried and a transient failure is owed,
//! never lettered.

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::toys::Declares as _;
use crate::Settings;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::memory::MemoryStore;

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{Code, CodedError, RetryableStatus};
use crate::toys::prelude::*;
use crate::toys::Reports;
use crate::toys::{at, command, cover, ledger_root, opened, registry, Account, AccountCmd, Edit};
use crate::Driven;
use crate::{Failure, Kernel, KernelError, MemoryDeadLetters, OnRetryable, Payload};

/// `registry`'s kernel on a served bus, retrying as `retry` says, waiting
/// on `waits`, its letters in `log`, its failures told to `reports`.
fn served<'k>(
    registry: &'k Arc<crate::Registry>,
    (log, waits): (&'k Arc<MemoryDeadLetters>, &'k Arc<Waits>),
    retry: OnRetryable,
    reports: &'k Reports,
) -> Driven<'k> {
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(retry)
            .time_with(waits.clone()),
    );
    Driven::serving(kernel).told(reports.told())
}

/// How many outputs the policies owe: written to the outbox with their
/// position, not yet delivered (decision 14.118).
fn owed(store: &MemoryStore) -> usize {
    crate::Outbox::pending(store, usize::MAX)
        .ready()
        .unwrap()
        .len()
}

fn deposit(n: u128, cents: i64) -> crate::v1::CommandBook {
    command(cover("account", 1), AccountCmd::Deposit(cents).to_any()).id(n)
}

/// Two retries, 10 ms doubling, no jitter.
fn two_retries() -> OnRetryable {
    OnRetryable {
        max_retries: 2,
        backoff: crate::Backoff {
            initial: Duration::from_millis(10),
            multiplier: 2.0,
            max: Duration::from_secs(1),
            jitter: 0.0,
        },
        ..OnRetryable::default()
    }
}

/// Waits that complete at once, kept in order; every jitter draw `draw`
/// (0.5 by default: each wait the backoff's own, moved neither way).
pub(crate) struct Waits {
    waited: Mutex<Vec<Duration>>,
    draw: f64,
}

impl Default for Waits {
    fn default() -> Waits {
        Waits::drawing(0.5)
    }
}

impl Waits {
    /// Waits whose every jitter draw is `draw`.
    pub(crate) fn drawing(draw: f64) -> Waits {
        Waits {
            waited: Mutex::default(),
            draw,
        }
    }

    pub(crate) fn waited(&self) -> Vec<Duration> {
        self.waited.lock().unwrap().clone()
    }

    /// Each wait, in microseconds, rounded: a jittered wait is a float's
    /// product, exact only to the nanosecond.
    pub(crate) fn micros(&self) -> Vec<u128> {
        self.waited()
            .iter()
            .map(|d| (d.as_nanos() + 500) / 1_000)
            .collect()
    }
}

impl crate::Time for Waits {
    fn sleep(
        &self,
        backoff: Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        self.waited.lock().unwrap().push(backoff);
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        self.draw
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::EPOCH
    }
}

fn down() -> CodedError {
    CodedError::retryable_bug(RetryableStatus::Unavailable, "toy-down", [])
}

/// A projector failing retryably its first `fail_first` calls.
struct FlakyProjector {
    fail_first: usize,
    calls: Arc<AtomicUsize>,
}

impl angzarr_router::cpb::ProjectorService for FlakyProjector {
    fn project<'a>(
        &'a self,
        _: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            match self.calls.fetch_add(1, SeqCst) < self.fail_first {
                true => Err(down()),
                false => Ok(cpb::ProjectResponse::default()),
            }
        })
    }
}

impl crate::toys::Named for FlakyProjector {
    fn name(&self) -> &str {
        "flaky-view"
    }
}

/// Run a deposit through a kernel with a `FlakyProjector` registered,
/// retrying as `retry` says: the failures the bus reported (the call
/// answering its own commit), the projector's calls, the waits and the
/// dead letters.
fn through_projector(
    fail_first: usize,
    retry: OnRetryable,
) -> (
    Vec<angzarr_bus::Failed>,
    usize,
    Vec<Duration>,
    Vec<crate::v1::AngzarrDeadLetter>,
) {
    let plain = Arc::new(registry());
    let mut registry = registry();
    let calls = Arc::new(AtomicUsize::new(0));
    registry
        .handler_projector(
            &["account"],
            FlakyProjector {
                fail_first,
                calls: calls.clone(),
            },
        )
        .unwrap();
    let registry = Arc::new(registry);
    let (log, waits, reports) = (
        Arc::new(MemoryDeadLetters::new()),
        Arc::new(Waits::default()),
        Reports::new(),
    );
    let kernel = served(&registry, (&log, &waits), retry, &reports);
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let answered = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready();
    assert!(
        answered.is_ok(),
        "the call answers its commit: {answered:?}"
    );
    (
        reports.failed(),
        calls.load(SeqCst),
        waits.waited(),
        log.letters(),
    )
}

/// A projector that fails retryably and then recovers is run again after
/// each backoff, each failed attempt reported held, nothing dead-lettered.
#[test]
fn a_projector_failing_retryably_is_run_again_until_it_recovers() {
    let (reported, calls, waited, letters) = through_projector(2, two_retries());
    let outcomes: Vec<_> = reported.iter().map(|failed| failed.outcome).collect();
    assert_eq!(outcomes, [angzarr_bus::Outcome::Held; 2], "{reported:?}");
    assert_eq!(calls, 3, "the first attempt and two retries");
    assert_eq!(
        waited,
        [Duration::from_millis(10), Duration::from_millis(20)]
    );
    assert!(letters.is_empty(), "{letters:?}");
}

/// One that never recovers is run `max_retries` more times and then
/// dead-lettered with the retries it had, its stream parked (the default
/// setting).
#[test]
fn a_projector_failing_retryably_to_its_cap_is_dead_lettered_with_its_retries() {
    let (reported, calls, waited, letters) = through_projector(usize::MAX, two_retries());
    assert_eq!(reported.len(), 3, "each attempt's failure: {reported:?}");
    assert!(
        reported
            .iter()
            .all(|failed| failed.subscription == "flaky-view"
                && failed.status == Some(angzarr_proto::google::rpc::Code::Unavailable)
                && failed.outcome == angzarr_bus::Outcome::Held),
        "{reported:?}"
    );
    assert_eq!(calls, 3);
    assert_eq!(
        waited[..2],
        [Duration::from_millis(10), Duration::from_millis(20)],
        "a backoff before each retry"
    );
    let letter = crate::toys::one_letter(letters);
    assert_eq!(letter.retry_count, 2);
}

/// Retrying off is a retry budget of zero (the owner's ruling,
/// 2026-12-17): the first failure spends it, run once and dead-lettered
/// at once with no retries, its stream then under its setting (parked,
/// the default), never held for ever.
#[test]
fn a_projector_failing_retryably_with_retrying_off_is_dead_lettered_at_once() {
    let (reported, calls, _, letters) = through_projector(usize::MAX, crate::toys::no_retries());
    let [failed] = reported.as_slice() else {
        panic!("the projector's failure reported once: {reported:?}");
    };
    assert_eq!(failed.subscription, "flaky-view");
    assert_eq!(failed.outcome, angzarr_bus::Outcome::Held, "parked");
    assert_eq!(calls, 1, "never run again");
    assert_eq!(crate::toys::one_letter(letters).retry_count, 0);
}

/// A policy answering a deposit with a record for the ledger, after
/// failing retryably its first `fail_first` calls.
struct FlakyPolicy {
    fail_first: usize,
    calls: Arc<AtomicUsize>,
    translates: Arc<AtomicUsize>,
}

impl angzarr_router::cpb::PolicyService for FlakyPolicy {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            if self.calls.fetch_add(1, SeqCst) < self.fail_first {
                return Err(down());
            }
            let record = crate::pack(&crate::toys::ledger::Record {
                source_sequence: 0,
                cents: 1,
            });
            let output = crate::angzarr_router::policy::command(Some(ledger_root()), record);
            Ok(cpb::ReactResponse {
                outputs: crate::angzarr_router::policy::caused_by(
                    vec![output],
                    first_page(request),
                ),
            })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a angzarr_router::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move {
            self.translates.fetch_add(1, SeqCst);
            Err(CodedError::bug("toy-translates-nothing", []))
        })
    }
}

impl crate::toys::Named for FlakyPolicy {
    fn name(&self) -> &str {
        "flaky-policy"
    }

    fn input_aggregates(&self) -> &[String] {
        crate::toys::sources!("account")
    }
    fn sends(&self) -> &[String] {
        crate::toys::sends!(crate::toys::ledger::Record)
    }
}

/// Deposit through a kernel whose policy fails retryably its first
/// `fail_first` calls: the failures the bus reported (the call answering
/// its own commit), the ledger's events, the policy's calls, the waits.
fn through_policy(
    fail_first: usize,
    retry: OnRetryable,
) -> (Vec<angzarr_bus::Failed>, usize, usize, Vec<Duration>) {
    let plain = Arc::new(registry());
    let mut registry = registry();
    let calls = Arc::new(AtomicUsize::new(0));
    registry
        .component_policy(FlakyPolicy {
            fail_first,
            calls: calls.clone(),
            translates: Arc::default(),
        })
        .unwrap();
    let registry = Arc::new(registry);
    let (log, waits, reports) = (
        Arc::new(MemoryDeadLetters::new()),
        Arc::new(Waits::default()),
        Reports::new(),
    );
    let kernel = served(&registry, (&log, &waits), retry, &reports);
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let answered = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready();
    assert!(
        answered.is_ok(),
        "the call answers its commit: {answered:?}"
    );
    let ledger = crate::v1::Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    let recorded = crate::toys::pages(&store, &ledger).len();
    (
        reports.failed(),
        recorded,
        calls.load(SeqCst),
        waits.waited(),
    )
}

/// A policy that fails retryably and recovers is called again after each
/// backoff, and its answer lands.
#[test]
fn a_policy_failing_retryably_is_called_again_until_it_recovers() {
    let (reported, recorded, calls, waited) = through_policy(2, two_retries());
    assert!(reported.is_empty(), "the policy recovered: {reported:?}");
    assert_eq!(recorded, 1, "the ledger's record landed");
    assert_eq!(calls, 3);
    assert_eq!(
        waited,
        [Duration::from_millis(10), Duration::from_millis(20)]
    );
}

/// One that never recovers is called `max_retries` more times and its step
/// then fails as a bug, its own code reported.
#[test]
fn a_policy_failing_retryably_to_its_cap_fails_its_step() {
    let (reported, recorded, calls, waited) = through_policy(usize::MAX, two_retries());
    let [failed] = reported.as_slice() else {
        panic!("the policy never recovered: {reported:?}");
    };
    assert_eq!(failed.subscription, "flaky-policy");
    assert!(
        failed.cause.to_string().contains("cause=toy-down"),
        "its own code: {failed:?}"
    );
    assert_eq!(recorded, 0);
    assert_eq!(calls, 3);
    assert_eq!(
        waited[..2],
        [Duration::from_millis(10), Duration::from_millis(20)],
        "a backoff before each retry"
    );
}

/// With retrying off (a retry budget of zero) the policy is called once,
/// its failure reported and its stream then under its setting (parked,
/// the default), never run again.
#[test]
fn a_policy_failing_retryably_with_retrying_off_is_called_once() {
    let (reported, _, calls, _) = through_policy(usize::MAX, crate::toys::no_retries());
    let outcomes: Vec<_> = reported.iter().map(|f| f.outcome).collect();
    assert_eq!(
        outcomes,
        [angzarr_bus::Outcome::Held],
        "parked: {reported:?}"
    );
    assert_eq!(calls, 1);
}

// ------------------------------------------------------- failure classes

/// Which failures are run again, and as which class.
#[test]
fn an_unavailable_handler_or_upcaster_is_a_retryable_bug() {
    let handler: Failure<crate::Rejected> = Failure::Kernel(KernelError::HandlerUnavailable {
        stream: Box::new(cover("account", 1)),
        cause: "not-running".to_string(),
    });
    let upcaster: Failure<crate::Rejected> = Failure::Kernel(KernelError::Upcast {
        stream: Box::new(cover("account", 1)),
        error: crate::UpcastError::Unavailable {
            cause: coded_diagnostic::Report::new("toy-down"),
        },
    });
    for failure in [handler, upcaster] {
        assert_eq!(
            super::failure_class(&failure),
            Some(crate::error::Class::BugRetryable),
            "{failure:?}"
        );
    }
}

/// An upcast rule failing is a bug of the rule, not an unavailable
/// upcaster: nothing to run again.
#[test]
fn an_upcast_rule_failing_is_not_run_again() {
    let failure: Failure<crate::Rejected> = Failure::Kernel(KernelError::Upcast {
        stream: Box::new(cover("account", 1)),
        error: crate::UpcastError::AnswerKeys,
    });
    assert_eq!(super::failure_class(&failure), None);
}

/// A store error is run again only when it is of the retry recovery, a
/// conflict never (the race rerun's); and a router error by its status.
#[test]
fn a_store_error_is_run_again_only_when_it_says_retry() {
    use crate::StoreError;
    let class =
        |error: StoreError| super::failure_class(&Failure::Kernel(KernelError::Store(error)));
    assert_eq!(
        class(StoreError::transient(angzarr_ports::Cause::new(
            "x-down",
            []
        ))),
        Some(crate::error::Class::BugRetryable)
    );
    assert_eq!(
        class(StoreError::Conflict {
            stream: Box::new(cover("account", 1)),
            expected: 1,
            actual: 2,
        }),
        None
    );
    assert_eq!(
        class(StoreError::NewerThanBuild {
            applied: 2,
            build: 1,
        }),
        None
    );
    assert_eq!(
        super::failure_class(&Failure::Kernel(KernelError::Router(down()))),
        Some(crate::error::Class::BugRetryable)
    );
}

/// A retryable bug is run again whoever waits on the step: the caller of
/// its own command as the kernel's own steps (C-0444). ABORTED, a business
/// status to re-read and resend at once, is the kernel's alone to run
/// again: a waiting caller is answered it and resends itself. A kernel's
/// step answered ABORTED and never run again would fail a policy's
/// command a re-read would have landed.
#[test]
fn a_retryable_bug_is_run_again_for_any_caller_aborted_for_the_kernel() {
    use super::Caller::{Kernel, Waiting};
    let aborted = CodedError {
        errors: Vec::new(),
        key: "toy-aborted".to_string(),
        args: Default::default(),
        code: crate::angzarr_router::error::Code::Aborted,
    };
    let failure = |error| Failure::<crate::Rejected>::Kernel(KernelError::Router(error));
    let cases = [
        (down(), Waiting, true),
        (down(), Kernel, true),
        (aborted.clone(), Waiting, false),
        (aborted, Kernel, true),
    ];
    for (error, caller, again) in cases {
        let retryable = super::Run::retryable(&failure(error.clone()), caller);
        assert_eq!(retryable, again, "{} for {caller:?}", error.key);
    }
}

// --------------------------------------------------------- what is answered

/// The kernel's own snapshot policy is the one it was given.
#[test]
fn a_kernel_answers_the_snapshot_policy_it_was_given() {
    let registry = registry();
    let policy = crate::SnapshotPolicy::every(std::num::NonZeroU64::new(7).unwrap());
    let kernel = Kernel::new(Settings::new(registry).snapshot_policy(policy.clone()));
    assert_ne!(policy, crate::SnapshotPolicy::default());
    assert_eq!(kernel.snapshots(), &policy);
}

/// A policy answering the first account's events with a fact the account
/// handler cannot take (a negative payment: its ingest panics, a bug).
struct NegativePayment;

impl angzarr_router::cpb::PolicyService for NegativePayment {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            let from_one = request.events.as_ref().and_then(|t| t.cover.as_ref())
                == Some(&cover("account", 1));
            let outputs = match from_one {
                true => vec![crate::angzarr_router::policy::fact(
                    cover("account", 2).root,
                    crate::toys::AccountFact::PaymentReceived(-1).to_any(),
                )],
                false => Vec::new(),
            };
            Ok(cpb::ReactResponse {
                outputs: crate::angzarr_router::policy::caused_by(outputs, first_page(request)),
            })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a angzarr_router::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move { Err(CodedError::bug("toy-translates-nothing", [])) })
    }
}

impl crate::toys::Named for NegativePayment {
    fn name(&self) -> &str {
        "negative-payment"
    }

    fn input_aggregates(&self) -> &[String] {
        crate::toys::sources!("account")
    }
    fn sends(&self) -> &[String] {
        crate::toys::sends!(crate::toys::account::fact::PaymentReceived)
    }
}

/// A well-formed fact its destination cannot record because of its own bug
/// (the account's ingest panics: INTERNAL) must not stall its sender for
/// ever (decision 14.147): retried under the retry policy, waiting out
/// each backoff, then parked at the cap as rejected_fact at the
/// destination, whose bug it is, its retries counted; the policy's
/// position moves past the trigger, which is not dead-lettered.
#[test]
fn a_policys_fact_its_destinations_bug_fails_is_parked_there_at_the_cap_and_the_policy_moves_on() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.component_policy(NegativePayment).unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    let account = cover("account", 1);
    crate::toys::caught_up(&store, &registry, &account);
    let trigger = crate::toys::slice(&store, &account).next_sequence;
    let (waits, reports) = (Arc::new(Waits::default()), Reports::new());
    let log = Arc::new(crate::MemoryDeadLetters::new());
    let handled = served(&registry, (&log, &waits), two_retries(), &reports)
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready();
    assert!(handled.is_ok(), "the call answers its commit: {handled:?}");
    let kept = crate::DeadLetterStore::kept_letters(&store, None, 10)
        .ready()
        .unwrap();
    let [kept] = kept.as_slice() else {
        panic!("one letter kept: {kept:?}");
    };
    let kept = &kept.letter;
    assert_eq!(
        kept.stream,
        cover("account", 2),
        "on the stream it was sent to"
    );
    assert!(
        matches!(kept.at, angzarr_ports::DeadLetterAt::Command(_)),
        "by its fact id: {kept:?}"
    );
    assert_eq!(
        waits.waited(),
        [Duration::from_millis(10), Duration::from_millis(20)],
        "retried to the cap, each backoff waited out"
    );
    let letter = crate::toys::one_letter(log.letters());
    let Some(crate::v1::angzarr_dead_letter::Payload::RejectedFact(fact)) = &letter.payload else {
        panic!("the fact parked: {letter:?}");
    };
    assert_eq!(fact.cover, Some(cover("account", 2)), "{letter:?}");
    let page = fact.page.as_ref().expect("its page");
    assert!(page.fact_id.is_some(), "its id as sent: {fact:?}");
    assert!(
        matches!(
            page.provenance,
            Some(crate::v1::fact_page::Provenance::Produced(_))
        ),
        "its provenance as sent: {fact:?}"
    );
    assert_eq!(letter.source_component, "account", "the destination's bug");
    assert_eq!(
        letter.source_component_kind(),
        crate::v1::ComponentKind::Aggregate
    );
    assert_eq!(letter.retry_count, 2);
    assert_eq!(
        crate::toys::position(&store, "negative-payment", &account),
        trigger + 1,
        "past the deposit"
    );
}

/// A policy answering the account's opening with a fact for the ledger.
struct FactToLedger;

impl angzarr_router::cpb::PolicyService for FactToLedger {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            let recorded = crate::pack(&crate::toys::ledger::Recorded {
                source_sequence: 0,
                cents: 1,
            });
            let fact = crate::outputs::output("ledger", ledger_root(), recorded, true);
            Ok(cpb::ReactResponse {
                outputs: crate::angzarr_router::policy::caused_by(vec![fact], first_page(request)),
            })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a angzarr_router::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move { Err(CodedError::bug("toy-translates-nothing", [])) })
    }
}

impl crate::toys::Named for FactToLedger {
    fn name(&self) -> &str {
        "fact-to-ledger"
    }

    fn input_aggregates(&self) -> &[String] {
        crate::toys::sources!("account")
    }
    fn sends(&self) -> &[String] {
        crate::toys::sends!(crate::toys::ledger::Recorded)
    }
}

/// A fact that fails for a transient cause (its destination unreachable)
/// is not the destination's bug: it is never parked within the retry
/// policy's cap (decision 14.148), and the fact stays owed in the outbox,
/// the policy's position past its trigger with the outbox write (decision
/// 14.118), to send the fact again.
#[test]
fn a_policys_fact_its_unreachable_destination_fails_holds_the_policy() {
    let mut registry = crate::Registry::new();
    crate::toys::register::<Account>(
        &mut registry,
        crate::Upcaster::new("account-upcaster", "account"),
    )
    .unwrap();
    registry
        .command_handler(
            "ledger",
            Answering(down()),
            crate::toys::descriptor_of::<crate::toys::Ledger>("v2"),
        )
        .unwrap();
    registry.component_policy(FactToLedger).unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let account = cover("account", 1);
    let (waits, reports) = (Arc::new(Waits::default()), Reports::new());
    let log = Arc::new(crate::MemoryDeadLetters::new());
    let _ = served(&registry, (&log, &waits), two_retries(), &reports)
        .handle::<Account, _>(
            &store,
            command(account.clone(), AccountCmd::Open.to_any()),
            &at(30),
        )
        .ready();
    assert_eq!(waits.waited().len(), 2, "retried");
    assert!(
        log.letters().is_empty(),
        "never parked: {:?}",
        log.letters()
    );
    assert_eq!(
        crate::toys::position(&store, "fact-to-ledger", &account),
        1,
        "past the opening with the outbox write"
    );
    assert_eq!(owed(&store), 1, "the fact owed");
}

// ------------------------------------------- a destination that answers badly

/// A ledger whose business process answers every command with `answer`.
struct Answering(CodedError);

impl angzarr_router::cpb::CommandHandlerService for Answering {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move { Err(self.0.clone()) })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { Err(self.0.clone()) })
    }
}

/// What a deposit's policy step came to when the ledger it commands answers
/// `answer`, retrying as `retry` says: the failures the bus reported, how
/// many times the policy was asked to translate a refusal, the dead
/// letters, the policy's position on the account, and the outputs owed.
fn against_ledger_answering(
    answer: CodedError,
    retry: OnRetryable,
) -> (
    Vec<angzarr_bus::Failed>,
    usize,
    Vec<crate::v1::AngzarrDeadLetter>,
    u64,
    usize,
) {
    let mut registry = crate::Registry::new();
    crate::toys::register::<Account>(
        &mut registry,
        crate::Upcaster::new("account-upcaster", "account"),
    )
    .unwrap();
    registry
        .command_handler(
            "ledger",
            Answering(answer),
            crate::toys::descriptor_of::<crate::toys::Ledger>("v2"),
        )
        .unwrap();
    let translates = Arc::new(AtomicUsize::new(0));
    registry
        .component_policy(FlakyPolicy {
            fail_first: 0,
            calls: Arc::default(),
            translates: translates.clone(),
        })
        .unwrap();
    let registry = Arc::new(registry);
    let (log, waits, reports) = (
        Arc::new(MemoryDeadLetters::new()),
        Arc::new(Waits::default()),
        Reports::new(),
    );
    let kernel = served(&registry, (&log, &waits), retry, &reports);
    let store = MemoryStore::new();
    opened(&store, &Arc::new(self::registry()), 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let answered = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready();
    assert!(
        answered.is_ok(),
        "the call answers its commit: {answered:?}"
    );
    let position = crate::toys::position(&store, "flaky-policy", &cover("account", 1));
    let letters = log.letters();
    (
        reports.failed(),
        translates.load(SeqCst),
        letters,
        position,
        owed(&store),
    )
}

/// A retryable failure of the destination, with retrying off, is neither
/// dead-lettered nor run past: the step fails as the destination did and
/// its output stays owed in the outbox, to be sent again.
#[test]
fn a_destinations_retryable_failure_with_retrying_off_keeps_the_output_owed() {
    let (reported, _, letters, _, owed) =
        against_ledger_answering(down(), crate::toys::no_retries());
    let [failed] = reported.as_slice() else {
        panic!("the step fails downstream: {reported:?}");
    };
    assert_eq!(
        (failed.status, failed.sequence),
        (Some(angzarr_proto::google::rpc::Code::Unavailable), Some(2)),
        "as the destination did, on the deposit"
    );
    assert!(letters.is_empty(), "{letters:?}");
    assert_eq!(owed, 1, "the deposit's output owed");
}

/// The same failure run to its cap is dead-lettered once, with its retries,
/// and the position moves past the trigger.
#[test]
fn a_destinations_retryable_failure_run_to_its_cap_is_dead_lettered_once() {
    let (reported, _, letters, position, owed) = against_ledger_answering(down(), two_retries());
    assert_eq!(reported.len(), 1, "{reported:?}");
    assert_eq!(owed, 0, "nothing owed past the cap");
    assert_eq!(crate::toys::one_letter(letters).retry_count, 2);
    assert_eq!(position, 3, "past the deposit, the account's third event");
}

/// ABORTED is the coordinator's alone (the owner's ruling Q1): a handler
/// answering it has a bug, never a race to run again. The destination's
/// ABORTED is dead-lettered at once as its handler's bug, its own code the
/// cause, with no retry under any retry setting, never translated, and the
/// policy's position moves past its trigger.
#[test]
fn a_destinations_own_aborted_is_its_bug_dead_lettered_at_once() {
    use crate::v1::angzarr_dead_letter::Why;
    for retry in [two_retries(), crate::toys::no_retries()] {
        let answer = CodedError {
            errors: Vec::new(),
            key: "toy-moved".to_string(),
            args: Default::default(),
            code: Code::Aborted,
        };
        let (reported, translates, letters, position, _) = against_ledger_answering(answer, retry);
        assert_eq!(reported.len(), 1, "{reported:?}");
        assert_eq!(translates, 0, "an ABORTED answer reaches no HandleRefusal");
        let letter = crate::toys::one_letter(letters);
        assert_eq!(
            letter.source_component_kind(),
            crate::v1::ComponentKind::Aggregate,
            "the destination's bug, not the policy's"
        );
        let Some(Why::Reason(reason)) = &letter.why else {
            panic!("a reason: {letter:?}");
        };
        assert_eq!(reason.code, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
        let args = reason.flat_args();
        assert!(
            args.contains(&("cause".to_string(), "toy-moved".to_string())),
            "{args:?}"
        );
        assert_eq!(letter.retry_count, 0, "never run again");
        assert_eq!(position, 3, "past the deposit, the account's third event");
    }
}

// ------------------------------------------------------- refusal callbacks

/// Account deposits to the ledger, translating each refusal into a payment
/// of 0 cents, a fact of the account; but its refusal callback fails as a
/// retryable bug (UNAVAILABLE) its first `fail_first` calls.
pub(crate) struct FlakyAnswering {
    pub(crate) fail_first: usize,
    pub(crate) calls: Arc<AtomicUsize>,
}

impl crate::Policy for FlakyAnswering {
    type Sources = Account;
    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        crate::Policy::on_event(&crate::toys::Bookkeeping, event, ctx)
    }

    fn on_refused(&self, refused: &crate::Refused) -> Result<Vec<cpb::Output>, crate::markup::Bug> {
        if self.calls.fetch_add(1, SeqCst) < self.fail_first {
            return Err(crate::markup::Bug::retryable(
                RetryableStatus::Unavailable,
                "toy-answering-down",
                [],
            ));
        }
        Ok(vec![crate::angzarr_router::policy::fact(
            Some(refused.source_root()),
            crate::toys::AccountFact::PaymentReceived(0).to_any(),
        )])
    }
}

impl crate::toys::DeclaredPolicy for FlakyAnswering {
    const NAME: &'static str = "flaky-answering";
    const SENDS: &'static [crate::markup::TypeName] = &[
        crate::markup::TypeName::of::<crate::toys::ledger::Record>(),
        crate::markup::TypeName::of::<crate::toys::account::fact::PaymentReceived>(),
    ];
}

/// The payments (a refusal's translation) recorded on account 1: its
/// `Received` events.
pub(crate) fn refusals_answered(store: &MemoryStore) -> usize {
    let pages = crate::toys::pages(store, &cover("account", 1));
    let answered = |page: &&crate::v1::EventPage| {
        crate::angzarr_router::page_event(page)
            .is_some_and(|event| event.type_url.ends_with("Received"))
    };
    pages.iter().filter(answered).count()
}

/// A deposit above the ledger's limit, whose record the ledger refuses,
/// through a kernel whose `FlakyAnswering` fails its first `fail_first`
/// refusals, retrying as `retry` says: the callback's calls, the waits,
/// the dead letters and the refusals answered on the account.
fn through_refusal(
    fail_first: usize,
    retry: OnRetryable,
) -> (
    usize,
    Vec<Duration>,
    Vec<crate::v1::AngzarrDeadLetter>,
    usize,
) {
    let plain = Arc::new(registry());
    let mut registry = registry();
    let calls = Arc::new(AtomicUsize::new(0));
    registry
        .declared_policy(FlakyAnswering {
            fail_first,
            calls: calls.clone(),
        })
        .unwrap();
    let registry = Arc::new(registry);
    let (log, waits, reports) = (
        Arc::new(MemoryDeadLetters::new()),
        Arc::new(Waits::default()),
        Reports::new(),
    );
    let kernel = served(&registry, (&log, &waits), retry, &reports);
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    let _answered = kernel
        .handle::<Account, _>(&store, deposit(3, crate::toys::LEDGER_LIMIT + 1), &at(30))
        .ready();
    let answered = refusals_answered(&store);
    (calls.load(SeqCst), waits.waited(), log.letters(), answered)
}

/// A policy's refusal callback failing as a retryable bug is a policy's
/// call like React: run again after each backoff (command-handling.md §3,
/// every framework retry loop), and its answer lands, with nothing
/// dead-lettered. Guards the callback's retryable bug dead-lettered at
/// once, never retried, where React's is.
#[test]
fn a_refusal_callback_failing_retryably_is_called_again_until_it_recovers() {
    let (calls, waited, letters, answered) = through_refusal(2, two_retries());
    assert_eq!(calls, 3);
    assert_eq!(
        waited,
        [Duration::from_millis(10), Duration::from_millis(20)]
    );
    assert!(letters.is_empty(), "{letters:?}");
    assert_eq!(answered, 1, "the third call's payment recorded");
}

/// One that never recovers is called `max_retries` more times, then its
/// request dead-lettered as rejected_refusal with its retries (decision
/// 14.151), so a redrive re-runs the callback.
#[test]
fn a_refusal_callback_failing_retryably_to_its_cap_is_dead_lettered_with_its_retries() {
    let (calls, waited, letters, answered) = through_refusal(usize::MAX, two_retries());
    assert_eq!(calls, 3);
    assert_eq!(waited.len(), 2);
    let letter = crate::toys::one_letter(letters);
    assert!(
        matches!(
            letter.payload,
            Some(crate::v1::angzarr_dead_letter::Payload::RejectedRefusal(_))
        ),
        "{letter:?}"
    );
    assert_eq!(letter.retry_count, 2, "{letter:?}");
    assert_eq!(answered, 0);
}

/// With retrying off the refusal callback is called once, its request
/// dead-lettered with no retries.
#[test]
fn a_refusal_callback_failing_retryably_with_retrying_off_is_called_once() {
    let (calls, waited, letters, _) = through_refusal(usize::MAX, crate::toys::no_retries());
    assert_eq!(calls, 1);
    assert!(waited.is_empty());
    assert_eq!(crate::toys::one_letter(letters).retry_count, 0);
}

/// The sequence of the first page `request` hands: the cause a one-event
/// reaction names (decision 14.141).
fn first_page(request: &cpb::ReactRequest) -> crate::v1::Sequence {
    (request.events.as_ref())
        .and_then(|book| book.pages.first())
        .and_then(|page| page.sequence)
        .unwrap_or_default()
}

// ------------------------------------------ a store lost or damaged mid-step

/// What a deposit's policy step came to when every write after the
/// deposit's own and its policy's outbox write failed
/// ([`against_a_store_failing`]).
struct MidStep {
    /// The failures the bus reported.
    reported: Vec<angzarr_bus::Failed>,
    /// How the drive after the call ended: a store lost for good ends it.
    drove: Result<(), crate::Undriven>,
    /// The dead letters raised.
    letters: Vec<crate::v1::AngzarrDeadLetter>,
    /// The backoffs waited out.
    waited: Vec<Duration>,
    /// How many writes the ledger's stream was attempted by.
    ledger: usize,
    /// The outputs owed.
    owed: usize,
}

/// What a deposit's policy step came to when every write after the
/// deposit's own and its policy's outbox write fails with `error`,
/// retrying as [`two_retries`] says.
async fn against_a_store_failing(error: crate::StoreError) -> MidStep {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry
        .component_policy(FlakyPolicy {
            fail_first: 0,
            calls: Arc::default(),
            translates: Arc::default(),
        })
        .unwrap();
    let registry = Arc::new(registry);
    let (log, waits, reports) = (
        Arc::new(MemoryDeadLetters::new()),
        Arc::new(Waits::default()),
        Reports::new(),
    );
    let kernel = served(&registry, (&log, &waits), two_retries(), &reports);
    let store = FaultyStore::new(MemoryStore::new());
    opened(store.inner(), &plain, 1, 0);
    crate::toys::caught_up(store.inner(), &registry, &cover("account", 1));
    let mut faults = vec![Fault::Sound, Fault::Sound];
    faults.extend(std::iter::repeat_n(Fault::Error(error), 16));
    store.fail(faults);
    let since = angzarr_ports::Changes::changes_cursor(&store).await.ok();
    let answered = (kernel.kernel())
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .await;
    assert!(
        answered.is_ok(),
        "the call answers its commit: {answered:?}"
    );
    let drove = kernel.drive(&store, since.as_ref(), None).await;
    let ledger = (store.writes().iter())
        .filter(|write| (write.wrote.as_ref()).is_some_and(|(s, _)| s.aggregate == "ledger"))
        .count();
    MidStep {
        reported: reports.failed(),
        drove,
        letters: log.letters(),
        waited: waits.waited(),
        ledger,
        owed: owed(store.inner()),
    }
}

/// `step`, a store failure mid-step, neither retried nor dead-lettered:
/// the ledger's write attempted once, and its output still owed.
fn held_without_a_letter(step: &MidStep) {
    assert!(
        step.letters.is_empty(),
        "no dead letter: {:?}",
        step.letters
    );
    assert_eq!(step.waited, [], "no retry in place");
    assert_eq!(step.ledger, 1, "the ledger's write attempted once");
    assert_eq!(step.owed, 1, "the deposit's output still owed");
}

/// C-1193, decision 14.164 (health.md section 5): a store lost for good is
/// never retried in place, since every later call on that connection
/// fails or cannot be trusted, and never dead-lettered for, since the
/// failure is the store's, not the handler's (and no letter could be
/// written). The output stays owed, so it is sent again once the runtime
/// has restarted.
#[tokio::test]
async fn a_store_lost_mid_step_is_neither_retried_in_place_nor_dead_lettered() {
    let lost = crate::StoreError::Lost {
        cause: angzarr_ports::Cause::new("toy-lost", []),
    };
    let step = against_a_store_failing(lost).await;
    assert!(
        matches!(
            &step.drove,
            Err(crate::Undriven::Failed(KernelError::Store(
                crate::StoreError::Lost { .. }
            )))
        ),
        "the serve ends on the lost store: {:?}",
        step.drove
    );
    held_without_a_letter(&step);
}

/// C-1192, decision 14.164 (health.md section 5): damage is the store's,
/// never the handler's: a step that met it is held, never dead-lettered
/// for it, and never retried in hope; an operator repairs or restores the
/// store. The output stays owed.
#[tokio::test]
async fn a_store_damaged_mid_step_is_neither_retried_nor_dead_lettered() {
    let damaged = crate::StoreError::Damaged {
        cause: angzarr_ports::Cause::new("toy-damaged", []),
    };
    let step = against_a_store_failing(damaged).await;
    let outcomes: Vec<_> = step.reported.iter().map(|f| f.outcome).collect();
    assert_eq!(
        outcomes,
        [angzarr_bus::Outcome::Passed],
        "its position past with its outbox write, the output owed"
    );
    held_without_a_letter(&step);
}

/// A policy whose business code is away: every event it is handed fails
/// it retryably, each counted.
#[derive(Default)]
struct AwayPolicy {
    handed: Arc<AtomicUsize>,
}

impl crate::Policy for AwayPolicy {
    type Sources = Account;
    fn on_event(
        &self,
        _: &crate::markup::Received<'_>,
        _: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        self.handed.fetch_add(1, SeqCst);
        Err(crate::markup::Bug::retryable(
            RetryableStatus::Unavailable,
            "toy-away",
            [],
        ))
    }
}

impl crate::toys::DeclaredPolicy for AwayPolicy {
    const NAME: &'static str = "away";
    const SENDS: &'static [crate::markup::TypeName] =
        &[crate::markup::TypeName::of::<crate::toys::ledger::Record>()];
}

/// Why: run sync inline (driven), a reaction's transient failure is owed,
/// never dead-lettered (decisions 14.165 and 14.171,
/// delivery_configurations.feature C-1269): nothing in a call retries,
/// and a letter for a failure a retry may mend would count against the
/// policy as one to replay. Retrying on, the driven call hands the event
/// once, writes no letter, keeps the position at the event and holds the
/// stream in the runtime's memory.
#[tokio::test]
async fn a_driven_policys_transient_failure_is_owed_and_never_lettered() {
    let store = MemoryStore::new();
    let mut registry = registry();
    let away = AwayPolicy::default();
    let handed = Arc::clone(&away.handed);
    registry.declared_policy(away).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let retry = OnRetryable {
        max_retries: 3,
        ..OnRetryable::default()
    };
    let driven = Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(retry),
    ));
    let book = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    let answered = driven.handle::<Account, _>(&store, book, &at(10)).await;
    assert!(answered.is_ok(), "the call's own answer");
    assert_eq!(handed.load(SeqCst), 1, "handed once, never retried");
    assert_eq!(log.letters().len(), 0, "never lettered");
    let account = cover("account", 1);
    assert_eq!(crate::toys::position(&store, "away", &account), 0, "owed");
    assert_eq!(driven.held_in_memory("away"), [account], "held");
}
