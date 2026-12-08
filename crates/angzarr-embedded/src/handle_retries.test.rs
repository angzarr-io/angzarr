//! What the kernel runs again, and how often: a projector's or a policy's
//! retryable failure is waited out under the backoff, run again up to
//! `max_retries` times and then dead-lettered with its retries; with
//! retrying off, it is returned at once. A failure's class decides which
//! are retryable; what a call dead-letters it answers.

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::memory::MemoryStore;

use crate::angzarr_router::error::{CodedError, RetryableStatus};
use crate::angzarr_router::hpb;
use crate::toys::prelude::*;
use crate::toys::{at, command, cover, ledger_root, opened, registry, Account, AccountCmd, Edit};
use crate::{Failure, Kernel, KernelError, MemoryDeadLetters, OnRetryable, Payload, StepError};

fn deposit(n: u128, cents: i64) -> crate::v1::CommandBook {
    command(cover("account", 1), AccountCmd::Deposit(cents).to_any()).id(n)
}

/// Two retries, 10 ms doubling, no jitter.
fn two_retries() -> OnRetryable {
    OnRetryable {
        max_retries: 2,
        initial_backoff: Duration::from_millis(10),
        multiplier: 2.0,
        max_backoff: Duration::from_secs(1),
        jitter: 0.0,
        ..OnRetryable::default()
    }
}

/// Waits that complete at once, kept; every jitter draw 0.
#[derive(Default)]
struct Waits(Mutex<Vec<Duration>>);

impl Waits {
    fn waited(&self) -> Vec<Duration> {
        self.0.lock().unwrap().clone()
    }
}

impl crate::Wait for Waits {
    fn wait(
        &self,
        backoff: Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        self.0.lock().unwrap().push(backoff);
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.0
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

impl angzarr_router::router::ProjectorHandler for FlakyProjector {
    fn name(&self) -> &str {
        "flaky-view"
    }

    async fn dispatch(&self, _: &hpb::ProjectRequest) -> Result<hpb::ProjectResponse, CodedError> {
        match self.calls.fetch_add(1, SeqCst) < self.fail_first {
            true => Err(down()),
            false => Ok(hpb::ProjectResponse::default()),
        }
    }
}

/// Run a deposit through a kernel with a `FlakyProjector` registered,
/// retrying as `retry` says: what the call answered, the projector's calls,
/// the waits and the dead letters.
fn through_projector(
    fail_first: usize,
    retry: OnRetryable,
) -> (
    Result<(), Failure<crate::Rejected>>,
    usize,
    Vec<Duration>,
    Vec<crate::v1::AngzarrDeadLetter>,
) {
    let plain = registry();
    let mut registry = registry();
    let calls = Arc::new(AtomicUsize::new(0));
    registry
        .projector_handler(
            &["account"],
            FlakyProjector {
                fail_first,
                calls: calls.clone(),
            },
        )
        .unwrap();
    let (log, waits) = (MemoryDeadLetters::new(), Waits::default());
    let kernel = Kernel::new(&registry)
        .log_with(&log)
        .on_retryable(retry)
        .wait_with(&waits);
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    let answered = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready()
        .map(|_| ());
    (answered, calls.load(SeqCst), waits.waited(), log.letters())
}

/// A projector that fails retryably and then recovers is run again after
/// each backoff, and the call answers its commit with no dead letter.
#[test]
fn a_projector_failing_retryably_is_run_again_until_it_recovers() {
    let (answered, calls, waited, letters) = through_projector(2, two_retries());
    assert!(answered.is_ok(), "{answered:?}");
    assert_eq!(calls, 3, "the first attempt and two retries");
    assert_eq!(
        waited,
        [Duration::from_millis(10), Duration::from_millis(20)]
    );
    assert!(letters.is_empty(), "{letters:?}");
}

/// One that never recovers is run `max_retries` more times and then
/// dead-lettered with the retries it had.
#[test]
fn a_projector_failing_retryably_to_its_cap_is_dead_lettered_with_its_retries() {
    let (answered, calls, waited, letters) = through_projector(usize::MAX, two_retries());
    assert!(
        matches!(answered, Err(Failure::Projection { .. })),
        "{answered:?}"
    );
    assert_eq!(calls, 3);
    assert_eq!(waited.len(), 2);
    let letter = crate::toys::one_letter(letters);
    assert_eq!(letter.retry_count, 2);
}

/// With retrying off the failure is returned at once, run once, waited on
/// never and not dead-lettered, as a step's is.
#[test]
fn a_projector_failing_retryably_with_retrying_off_is_returned_at_once() {
    let (answered, calls, waited, letters) =
        through_projector(usize::MAX, crate::toys::no_retries());
    assert!(
        matches!(answered, Err(Failure::Projection { .. })),
        "{answered:?}"
    );
    assert_eq!(calls, 1);
    assert!(waited.is_empty());
    assert!(letters.is_empty(), "{letters:?}");
}

/// A policy answering a deposit with a record for the ledger, after
/// failing retryably its first `fail_first` calls.
struct FlakyPolicy {
    fail_first: usize,
    calls: Arc<AtomicUsize>,
    translates: Arc<AtomicUsize>,
}

impl angzarr_router::router::PolicyComponent for FlakyPolicy {
    fn name(&self) -> &str {
        "flaky-policy"
    }

    fn input_domain(&self) -> &str {
        "account"
    }

    async fn react(&self, _: &hpb::ReactRequest) -> Result<hpb::ReactResponse, CodedError> {
        if self.calls.fetch_add(1, SeqCst) < self.fail_first {
            return Err(down());
        }
        let record = crate::pack(&crate::toys::ledger::Record {
            source_sequence: 0,
            cents: 1,
        });
        Ok(hpb::ReactResponse {
            outputs: vec![crate::angzarr_router::policy::command(
                Some(ledger_root()),
                record,
            )],
        })
    }

    async fn translate(
        &self,
        _: &hpb::TranslateRequest,
    ) -> Result<hpb::TranslateResponse, CodedError> {
        self.translates.fetch_add(1, SeqCst);
        Err(CodedError::bug("toy-translates-nothing", []))
    }
}

/// Deposit through a kernel whose policy fails retryably its first
/// `fail_first` calls: the call's answer, the policy's calls, the waits.
fn through_policy(
    fail_first: usize,
    retry: OnRetryable,
) -> (
    Result<crate::Handled, Failure<crate::Rejected>>,
    usize,
    Vec<Duration>,
) {
    let plain = registry();
    let mut registry = registry();
    let calls = Arc::new(AtomicUsize::new(0));
    registry
        .policy_component(
            FlakyPolicy {
                fail_first,
                calls: calls.clone(),
                translates: Arc::default(),
            },
            "ledger",
        )
        .unwrap();
    let (log, waits) = (MemoryDeadLetters::new(), Waits::default());
    let kernel = Kernel::new(&registry)
        .log_with(&log)
        .on_retryable(retry)
        .wait_with(&waits);
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let answered = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready();
    (answered, calls.load(SeqCst), waits.waited())
}

/// A policy that fails retryably and recovers is called again after each
/// backoff, and its answer lands.
#[test]
fn a_policy_failing_retryably_is_called_again_until_it_recovers() {
    let (answered, calls, waited) = through_policy(2, two_retries());
    let handled = answered.expect("the policy recovered");
    assert_eq!(handled.books().len(), 2, "the account, then the ledger");
    assert_eq!(calls, 3);
    assert_eq!(
        waited,
        [Duration::from_millis(10), Duration::from_millis(20)]
    );
}

/// One that never recovers is called `max_retries` more times and its step
/// then fails as a bug.
#[test]
fn a_policy_failing_retryably_to_its_cap_fails_its_step() {
    let (answered, calls, waited) = through_policy(usize::MAX, two_retries());
    let failure = answered.err().expect("the policy never recovered");
    assert!(
        matches!(
            failure,
            Failure::Downstream {
                error: StepError::Kernel(KernelError::Router(_)),
                ..
            }
        ),
        "{failure:?}"
    );
    assert_eq!(calls, 3);
    assert_eq!(waited.len(), 2);
}

/// With retrying off the policy is called once.
#[test]
fn a_policy_failing_retryably_with_retrying_off_is_called_once() {
    let (answered, calls, waited) = through_policy(usize::MAX, crate::toys::no_retries());
    assert!(answered.is_err());
    assert_eq!(calls, 1);
    assert!(waited.is_empty());
}

// ------------------------------------------------------- failure classes

/// Which failures are run again, and as which class.
#[test]
fn an_unavailable_handler_or_upcaster_is_a_retryable_bug() {
    let handler: Failure<crate::Rejected> = Failure::Kernel(KernelError::HandlerUnavailable {
        stream: cover("account", 1),
        cause: "not-running".to_string(),
    });
    let upcaster: Failure<crate::Rejected> = Failure::Kernel(KernelError::Upcast {
        stream: cover("account", 1),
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
        stream: cover("account", 1),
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
        class(StoreError::Unavailable(angzarr_ports::Cause::new(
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

// --------------------------------------------------------- what is answered

/// The kernel's own snapshot policy is the one it was given.
#[test]
fn a_kernel_answers_the_snapshot_policy_it_was_given() {
    let registry = registry();
    let policy = crate::SnapshotPolicy::every_write();
    let kernel = Kernel::new(&registry).snapshot_policy(&policy);
    assert!(std::ptr::eq(kernel.snapshots(), &policy));
}

/// A policy answering the first account's events with a fact the account
/// handler cannot take (a negative payment: its ingest panics, a bug).
struct NegativePayment;

impl angzarr_router::router::PolicyComponent for NegativePayment {
    fn name(&self) -> &str {
        "negative-payment"
    }

    fn input_domain(&self) -> &str {
        "account"
    }

    async fn react(&self, request: &hpb::ReactRequest) -> Result<hpb::ReactResponse, CodedError> {
        let from_one =
            request.trigger.as_ref().and_then(|t| t.cover.as_ref()) == Some(&cover("account", 1));
        let outputs = match from_one {
            true => vec![crate::angzarr_router::policy::fact(
                cover("account", 2).root,
                crate::toys::AccountFact::PaymentReceived(-1).to_any(),
            )],
            false => Vec::new(),
        };
        Ok(hpb::ReactResponse { outputs })
    }

    async fn translate(
        &self,
        _: &hpb::TranslateRequest,
    ) -> Result<hpb::TranslateResponse, CodedError> {
        Err(CodedError::bug("toy-translates-nothing", []))
    }
}

/// A dead-lettered fact fails no step: the call answers what it recorded
/// and the letter the fact left.
#[test]
fn a_call_answers_the_dead_letters_it_wrote() {
    let plain = registry();
    let mut registry = registry();
    registry
        .policy_component(NegativePayment, "account")
        .unwrap();
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let handled = Kernel::new(&registry)
        .on_retryable(crate::toys::no_retries())
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready()
        .expect("a dead-lettered fact fails no step");
    assert_eq!(handled.dead_letters().len(), 1);
}

// ------------------------------------------- a destination that answers badly

/// A ledger whose business process answers every command with `answer`.
struct Answering(CodedError);

impl angzarr_router::router::CommandHandler for Answering {
    fn name(&self) -> &str {
        "ledger"
    }

    fn command_types(&self) -> Vec<String> {
        Vec::new()
    }

    async fn dispatch(&self, _: &hpb::HandleRequest) -> Result<hpb::HandleResponse, CodedError> {
        Err(self.0.clone())
    }
}

/// What a deposit's policy step came to when the ledger it commands answers
/// `answer`, retrying as `retry` says: the call's answer, how many times the
/// policy was asked to translate a refusal, the dead letters, and the
/// policy's position on the account.
fn against_ledger_answering(
    answer: CodedError,
    retry: OnRetryable,
) -> (
    Result<crate::Handled, Failure<crate::Rejected>>,
    usize,
    Vec<crate::v1::AngzarrDeadLetter>,
    u64,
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
            crate::toys::descriptor_of::<crate::toys::Ledger>(
                crate::v1::ComponentKind::Aggregate,
                "v2",
                &[],
            ),
        )
        .unwrap();
    let translates = Arc::new(AtomicUsize::new(0));
    registry
        .policy_component(
            FlakyPolicy {
                fail_first: 0,
                calls: Arc::default(),
                translates: translates.clone(),
            },
            "ledger",
        )
        .unwrap();
    let (log, waits) = (MemoryDeadLetters::new(), Waits::default());
    let kernel = Kernel::new(&registry)
        .log_with(&log)
        .on_retryable(retry)
        .wait_with(&waits);
    let store = MemoryStore::new();
    opened(&store, &self::registry(), 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let answered = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready();
    let position = crate::toys::position(&store, "flaky-policy", &cover("account", 1));
    (answered, translates.load(SeqCst), log.letters(), position)
}

/// A retryable failure of the destination, with retrying off, is neither
/// dead-lettered nor run past: the step fails as the destination did and the
/// policy's position stays at its trigger, to be run again.
#[test]
fn a_destinations_retryable_failure_with_retrying_off_holds_the_policys_position() {
    let (answered, _, letters, position) =
        against_ledger_answering(down(), crate::toys::no_retries());
    let Err(Failure::Downstream { path, .. }) = &answered else {
        panic!("the step fails downstream");
    };
    assert!(letters.is_empty(), "{letters:?}");
    let trigger = path[0].cause.sequence;
    assert_eq!(position, trigger, "held at the deposit, its trigger");
}

/// The same failure run to its cap is dead-lettered once, with its retries,
/// and the position moves past the trigger.
#[test]
fn a_destinations_retryable_failure_run_to_its_cap_is_dead_lettered_once() {
    let (answered, _, letters, position) = against_ledger_answering(down(), two_retries());
    assert!(answered.is_err());
    assert_eq!(crate::toys::one_letter(letters).retry_count, 2);
    assert_eq!(position, 3, "past the deposit, the account's third event");
}

/// A destination's ABORTED refusal is re-run to its cap and dead-lettered as
/// answered: never translated by the policy into a refusal fact.
#[test]
fn a_destinations_aborted_refusal_is_never_translated() {
    use crate::angzarr_router::error::BusinessStatus;
    let refusal = crate::pack(&crate::toys::ToyRefusal {
        code: "toy-moved".to_string(),
    });
    for retry in [two_retries(), crate::toys::no_retries()] {
        let answer = CodedError::refused(BusinessStatus::Aborted, refusal.clone());
        let (answered, translates, _, _) = against_ledger_answering(answer, retry);
        assert!(answered.is_err());
        assert_eq!(translates, 0, "an ABORTED refusal reaches no Translate");
    }
}
