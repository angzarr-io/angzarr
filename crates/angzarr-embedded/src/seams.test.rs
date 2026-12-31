//! What every caller of the kernel used to write around it, now the
//! kernel's: a stream loaded as step 3 loads it, the
//! state a commit left (from the commit itself, with no read after it),
//! the aggregate's own refusal typed, and a command shaped from the state
//! and sent at the head it was shaped from, shaped again when it loses
//! the race.

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::toys::Declares as _;
use crate::Settings;
use angzarr_proto::time::SignedDuration;
use std::cell::Cell;
use std::sync::Arc;

use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::memory::MemoryStore;

/// The in-memory store, failing what a test says.
type Recording = FaultyStore<MemoryStore>;
use crate::toys::prelude::*;
use crate::toys::{
    accepted, at, command, cover, ledger_root, no_retries, opened, refused, registry, Account,
    AccountCmd, Bookkeeping, Edit, Ledger, Refused,
};
use crate::v1::{CommandBook, Cover};
use crate::{
    Aggregate, Answer, Failure, Handled, Kernel, KernelError, OnRetryable, Payload, Stream,
};

fn deposit(n: u128, cents: i64) -> CommandBook {
    command(cover("account", 1), AccountCmd::Deposit(cents).into_any()).id(n)
}

fn ledger_cover() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    }
}

/// The account stream `cover("account", 1)` replayed from its events, as a
/// reader without the kernel would: the state the seams must agree with.
fn replayed(store: &impl EventStore) -> crate::toys::account::AccountState {
    let account = cover("account", 1);
    Stream::<Account>::replay(account.clone(), &pages(store, &account), &registry())
        .ready()
        .expect("it replays")
        .state()
        .clone()
}

/// Waits that complete at once, kept; every jitter draw 0.
#[derive(Default)]
struct Waits(std::sync::Mutex<Vec<std::time::Duration>>);

impl crate::Time for Waits {
    fn sleep(
        &self,
        backoff: std::time::Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        self.0.lock().unwrap().push(backoff);
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::Timestamp {
        crate::Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
}

impl Waits {
    fn waited(&self) -> Vec<std::time::Duration> {
        self.0.lock().unwrap().clone()
    }
}

/// Three race runs, 10 ms doubling: a cap a test reaches.
fn three_runs() -> OnRetryable {
    OnRetryable {
        max_retries: 2,
        max_race_runs: std::num::NonZeroU32::new(3).unwrap(),
        backoff: crate::Backoff {
            initial: SignedDuration::from_millis(10),
            multiplier: 2.0,
            max: SignedDuration::from_secs(1),
            jitter: 0.0,
        },
    }
}

// ---------------------------------------------------------------- load

#[test]
fn a_stream_with_no_events_loads_as_the_fresh_state_at_head_0() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    let (stream, head) = Kernel::new(Settings::new(registry.clone()))
        .load::<Account, _>(&store, &cover("account", 1))
        .ready()
        .expect("it loads");
    assert_eq!(head, 0);
    assert!(stream.is_empty());
    assert_eq!(stream.state(), &registry.fresh::<Account>());
}

#[test]
fn a_stream_loads_as_its_replay_and_its_head() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 40);
    let (stream, head) = Kernel::new(Settings::new(registry.clone()))
        .load::<Account, _>(&store, &cover("account", 1))
        .ready()
        .expect("it loads");
    assert_eq!(head, 2);
    assert_eq!(stream.len(), 2);
    assert_eq!(stream.state(), &replayed(&store));
    assert_eq!(stream.state().cents, 40);
}

/// Loaded as the kernel's step 3 loads it: from the newest usable
/// snapshot, then the events after it.
#[test]
fn a_stream_loads_from_its_newest_usable_snapshot() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    crate::toys::opened_by(&crate::toys::snapshotting(&registry), &store, 1, 40);
    let snapshot = store
        .read_snapshot(sref(&cover("account", 1)))
        .ready()
        .unwrap()
        .expect("the account snapshots");
    let (stream, head) = Kernel::new(Settings::new(registry.clone()))
        .load::<Account, _>(&store, &cover("account", 1))
        .ready()
        .expect("it loads");
    assert_eq!(
        stream.first(),
        snapshot.plain_sequence() + 1,
        "resumed, not replayed"
    );
    assert_eq!(head, 2);
    assert_eq!(stream.state(), &replayed(&store));
}

/// A snapshot under a program version the registry does not take is not used: the
/// stream is read from its events.
#[test]
fn a_snapshot_the_registry_does_not_take_is_skipped() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    crate::toys::opened_by(&crate::toys::snapshotting(&registry), &store, 1, 40);
    let mut snapshot = store
        .read_snapshot(sref(&cover("account", 1)))
        .ready()
        .unwrap()
        .unwrap();
    snapshot.state.as_mut().unwrap().type_url = "/toy.account.v9.Other".to_string();
    angzarr_ports::contract::put_snapshot(&store, sref(&cover("account", 1)), &snapshot)
        .ready()
        .unwrap();
    let (stream, _) = Kernel::new(Settings::new(registry.clone()))
        .load::<Account, _>(&store, &cover("account", 1))
        .ready()
        .expect("it loads");
    assert_eq!(stream.first(), 0, "replayed from its events");
    assert_eq!(stream.state(), &replayed(&store));
}

#[test]
fn a_cover_of_another_aggregate_is_refused_as_the_wrong_aggregate() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    let refused = Kernel::new(Settings::new(registry.clone()))
        .load::<Account, _>(&store, &cover("ledger", 1))
        .ready()
        .err();
    assert_eq!(
        refused,
        Some(KernelError::WrongAggregate {
            stream: Box::new(cover("ledger", 1)),
            expected: "account",
        })
    );
}

// ---------------------------------------------------------------- state

/// The state a command left is its commit's: what the stream held when
/// it was loaded, and what it wrote. A write landing after the commit is
/// not in it, so a change that committed never reads as another's.
#[test]
fn the_state_a_command_left_is_its_commits_with_no_read_after_it() {
    let registry = Arc::new(registry());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(no_retries()),
    ));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 40);
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 5), at(30))
        .ready()
        .map(accepted)
        .expect("it commits");
    let committed = replayed(&store);
    kernel
        .handle::<Account, _>(&store, deposit(4, 7), at(31))
        .ready()
        .expect("a later write lands");
    let state = handled
        .state::<Account>(&cover("account", 1), &registry)
        .expect("it folds")
        .expect("the command's stream");
    assert_eq!(state, committed);
    assert_eq!(state.cents, 45);
}

#[test]
fn a_decision_with_no_events_leaves_the_state_it_was_decided_on() {
    let registry = Arc::new(registry());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(no_retries()),
    ));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 0);
    let sweep = command(cover("account", 1), AccountCmd::Sweep.into_any()).id(3);
    let handled = kernel
        .handle::<Account, _>(&store, sweep, at(30))
        .ready()
        .map(accepted)
        .expect("nothing to sweep");
    assert_eq!(handled.books(), Vec::new());
    assert_eq!(
        handled
            .state::<Account>(&cover("account", 1), &registry)
            .unwrap(),
        Some(replayed(&store))
    );
}

/// A call answers its own stream alone (decision 14.171): a policy step's
/// target, committed by the bus, is no stream of the call's, so it has no
/// state in it, while the store holds the step's commit.
#[test]
fn a_policy_steps_target_has_no_state_in_the_call() {
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 0);
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 25), at(30))
        .ready()
        .map(accepted)
        .expect("the chain commits");
    assert_eq!(
        handled.state::<Ledger>(&ledger_cover(), &registry).unwrap(),
        None
    );
    assert!(
        !pages(&store, &ledger_cover()).is_empty(),
        "the step's commit"
    );
}

#[test]
fn a_stream_the_call_never_loaded_has_no_state_in_it() {
    let registry = Arc::new(registry());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(no_retries()),
    ));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 0);
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 5), at(30))
        .ready()
        .map(accepted)
        .unwrap();
    assert_eq!(
        handled
            .state::<Account>(&cover("account", 2), &registry)
            .unwrap(),
        None
    );
}

/// A duplicate recorded nothing: its stream is the caller's to load.
#[test]
fn a_duplicate_has_no_state_of_its_own() {
    let registry = Arc::new(registry());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(no_retries()),
    ));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 0);
    kernel
        .handle::<Account, _>(&store, deposit(3, 5), at(30))
        .ready()
        .unwrap();
    let again = kernel
        .handle::<Account, _>(&store, deposit(3, 5), at(31))
        .ready()
        .map(accepted)
        .unwrap();
    assert!(matches!(again, Handled::Duplicate(..)));
    assert_eq!(
        again
            .state::<Account>(&cover("account", 1), &registry)
            .unwrap(),
        None
    );
}

#[test]
fn a_stream_of_another_aggregate_does_not_fold_as_this_one() {
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 0);
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 25), at(30))
        .ready()
        .map(accepted)
        .unwrap();
    assert!(handled
        .state::<Ledger>(&cover("account", 1), &registry)
        .is_err());
}

// ---------------------------------------------------------------- typed rejection

/// A refusal is the command's answer, not the call's failure (decision
/// 14.124): it comes back in the answer's refused arm, the aggregate's own
/// rejection typed, keyed by its refusal object's type name (there is no
/// reason key for a refusal).
#[test]
fn an_aggregates_refusal_comes_back_typed_as_its_rejection() {
    let registry = Arc::new(registry());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(no_retries()),
    ));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 3);
    let withdraw = command(cover("account", 1), AccountCmd::Withdraw(10).into_any()).id(3);
    let answer = kernel
        .handle::<Account, _>(&store, withdraw, at(30))
        .ready()
        .expect("answered, not failed");
    let rejected = refused(answer);
    assert_eq!(
        rejected.rejection::<<Account as Aggregate>::Rejection>(),
        Some(&Refused::Overdrawn { short: 8 })
    );
    assert_eq!(
        coded_diagnostic::Diagnostic::code(rejected.report()),
        "toy.v1.ToyRefusal",
        "a typed refusal, keyed by its object's type"
    );
    assert_eq!(
        rejected.refusal_object(),
        &crate::toys::toy_refusal(&Refused::Overdrawn { short: 8 }),
        "its object, as a remote refusal's is"
    );
    assert_eq!(rejected.rejection::<String>(), None, "nothing else");
}

/// A handler that fails under a business status with its own code and
/// args alone, as an aggregate in another process may, has not refused
/// (decision 14.95: only a typed refusal is one): its failure is the
/// router's error, its key and status kept, with no typed rejection, and
/// nothing is dead-lettered.
#[test]
fn a_business_status_with_no_typed_refusal_is_no_refusal() {
    use crate::angzarr_router::error::{Code, CodedError, HandlerError};
    let mut registry = crate::Registry::new();
    registry
        .register::<Account>(
            crate::toys::generated::<Account>(),
            crate::Upcaster::new("account-upcaster", "account"),
            |table| {
                table.on_command("toy.account.cmd.v1.Open", |_, _, _| {
                    Err(HandlerError::Coded(CodedError {
                        errors: Vec::new(),
                        key: "REMOTE_REFUSED".to_string(),
                        args: [("why".to_string(), "closed".to_string())].into(),
                        code: Code::FailedPrecondition,
                    }))
                })
            },
        )
        .unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let failure = Kernel::new(Settings::new(registry.clone()))
        .handle::<Account, _>(
            &store,
            command(cover("account", 1), AccountCmd::Open.into_any()),
            at(30),
        )
        .ready()
        .err()
        .unwrap();
    let Failure::Kernel(KernelError::Router(coded)) = &failure else {
        panic!("the router's error: {failure:?}");
    };
    assert_eq!(coded.key, "REMOTE_REFUSED");
    assert_eq!(coded.code, Code::FailedPrecondition);
    assert_eq!(crate::toys::letters(&store), []);
}

// ---------------------------------------------------------------- shaped

/// The shape decides from the loaded state; its command is sent at the
/// head it read, STRICT, and its value comes back beside the outcome.
#[test]
fn a_shaped_command_is_decided_from_the_state_and_sent_at_its_head() {
    let registry = Arc::new(registry());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(no_retries()),
    ));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 40);
    let (handled, seen) = kernel
        .handle_shaped::<Account, _, _, _>(
            &store,
            &cover("account", 1),
            crate::toys::command_id(30),
            at(30),
            |state| (Some(AccountCmd::Withdraw(state.cents / 2)), state.cents),
        )
        .ready()
        .expect("it commits");
    assert_eq!(seen, 40);
    let handled = handled.expect("sent");
    assert!(matches!(handled, Answer::Accepted(Handled::Applied(_))));
    assert_eq!(replayed(&store).cents, 40 - 20 - crate::toys::FEE);
    let meta = pages(&store, &cover("account", 1))[2].meta.clone().unwrap();
    assert_eq!(
        meta.causation,
        Some(crate::v1::event_meta::Causation::Command(
            crate::v1::CommandCause {
                command_id: Some(crate::toys::command_id(30)),
                provenance: Some(crate::v1::command_cause::Provenance::Client(
                    crate::v1::ClientCause {}
                )),
            }
        )),
        "under the id that its caller gave"
    );
}

#[test]
fn a_shape_that_makes_nothing_sends_nothing_and_answers_its_value() {
    let registry = Arc::new(registry());
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 40);
    let (handled, value) = kernel
        .handle_shaped::<Account, _, AccountCmd, _>(
            &store,
            &cover("account", 1),
            crate::toys::command_id(30),
            at(30),
            |_| (None, "declined"),
        )
        .ready()
        .expect("nothing failed");
    assert!(handled.is_none());
    assert_eq!(value, "declined");
    assert_eq!(pages(&store, &cover("account", 1)).len(), 2, "nothing sent");
}

/// The race, forced: a write lands between the shape's load and its send.
/// The send is stale at the head it was shaped from; the kernel loads
/// again and shapes again, so the command is decided on the stream as it
/// now is, and lands once.
#[test]
fn a_shaped_command_that_loses_the_race_is_shaped_again_on_the_new_head() {
    let registry = Arc::new(registry());
    let waits = Arc::new(Waits::default());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).time_with(waits.clone()),
    ));
    let other = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 40);
    let shaped = Cell::new(0);
    let (handled, seen) = kernel
        .handle_shaped::<Account, _, _, _>(
            &store,
            &cover("account", 1),
            crate::toys::command_id(30),
            at(30),
            |state| {
                shaped.set(shaped.get() + 1);
                if shaped.get() == 1 {
                    other
                        .handle::<Account, _>(&store, deposit(9, 100), at(29))
                        .ready()
                        .map(accepted)
                        .expect("the interloper lands");
                }
                (Some(AccountCmd::Withdraw(state.cents / 2)), state.cents)
            },
        )
        .ready()
        .expect("it commits on the new head");
    assert_eq!(shaped.get(), 2, "shaped again after the lost race");
    assert_eq!(seen, 140, "the value of the shape that was sent");
    assert!(matches!(handled, Some(Answer::Accepted(_))));
    assert_eq!(replayed(&store).cents, 140 - 70 - crate::toys::FEE);
    assert_eq!(pages(&store, &cover("account", 1)).len(), 4, "landed once");
    assert_eq!(waits.waited().len(), 1, "one backoff between the runs");
}

/// A stream that keeps moving under every shape is given up at the race
/// re-run cap, every run included, and handed back: a caller waiting for
/// it holds it, so nothing is dead-lettered.
#[test]
fn a_shaped_command_that_keeps_losing_is_given_up_at_the_race_cap() {
    let registry = Arc::new(registry());
    let waits = Arc::new(Waits::default());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(three_runs())
            .time_with(waits.clone()),
    ));
    let other = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 40);
    let shaped = Cell::new(0u128);
    let failure = kernel
        .handle_shaped::<Account, _, _, _>(
            &store,
            &cover("account", 1),
            crate::toys::command_id(30),
            at(30),
            |_| {
                shaped.set(shaped.get() + 1);
                other
                    .handle::<Account, _>(&store, deposit(10 + shaped.get(), 1), at(29))
                    .ready()
                    .map(accepted)
                    .expect("the interloper lands");
                (Some(AccountCmd::Deposit(5)), ())
            },
        )
        .ready()
        .expect_err("given up");
    assert_eq!(shaped.get(), 3);
    assert_eq!(
        failure,
        Failure::Kernel(KernelError::RetryCapExhausted {
            stream: Box::new(cover("account", 1)),
            attempts: 3,
            cap: 3,
        })
    );
    assert_eq!(crate::toys::letters(&store), []);
    assert_eq!(
        waits.waited(),
        [
            std::time::Duration::from_millis(10),
            std::time::Duration::from_millis(20)
        ]
    );
}

/// Why (AGG-RECORD-002, C-1600): its caller sent one command, however often the
/// kernel shaped it and sent it on. A line for each would say that several came,
/// and tell of a sequence error that nobody was answered.
#[test]
fn a_shaped_command_leaves_one_line_however_often_it_is_sent() {
    use crate::v1::AngzarrReason::{ExpectedSequenceMismatch, RetryCapExhausted};
    // How often another write comes first, whether the next load fails, whether
    // the last shape makes a command, and what the line says.
    let mismatch = Some(ExpectedSequenceMismatch.as_str_name());
    let given_up = Some(RetryCapExhausted.as_str_name());
    let away = Some("angzarr-ports-store-unavailable");
    let ends = [
        ((1, false, true), "accepted", None),
        ((3, false, true), "failed", given_up),
        ((1, false, false), "sequence_error", mismatch),
        ((1, true, true), "failed", away),
    ];
    for ((overtaken, unread, made), outcome, reason) in ends {
        let registry = Arc::new(registry());
        let retry = crate::OnRetryable {
            max_retries: 0,
            ..three_runs()
        };
        let settings = Settings::new(registry.clone()).on_retryable(retry);
        let kernel = Kernel::new(settings.time_with(Arc::new(Waits::default())));
        let store = Recording::default();
        opened(&store, &registry, 1, 40);
        let shaped = Cell::new(0u64);
        let (to, when, logged) = (cover("account", 1), at(30), crate::testing::Logged::new());
        let shape = |_: &<Account as Aggregate>::State| {
            shaped.set(shaped.get() + 1);
            if shaped.get() <= overtaken {
                let book = deposit(10 + u128::from(shaped.get()), 1);
                let other = Kernel::new(Settings::new(registry.clone()));
                // Its own line is not this command's.
                tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
                    let landed = other.handle::<Account, _>(&store, book, at(29)).ready();
                    landed.map(accepted).expect("the other write lands");
                });
                if unread {
                    store.fail_read(1);
                }
            }
            let last = shaped.get() > overtaken;
            ((made || !last).then_some(AccountCmd::Deposit(5)), ())
        };
        let handled = kernel.handle_shaped::<Account, _, _, _>(
            &store,
            &to,
            crate::toys::command_id(30),
            when,
            shape,
        );
        let _ended = logged.during(handled).ready();
        let lines = logged.of(crate::log::COMMAND);
        let [line] = &lines[..] else {
            panic!("{outcome}: one line: {lines:?}");
        };
        assert_eq!(line.field(crate::log::OUTCOME), Some(outcome));
        assert_eq!(line.field(crate::log::REASON), reason, "{outcome}");
    }
}

/// A store that cannot say while the shape loads is the kernel's to retry,
/// as it retries its own step's load.
#[test]
fn a_shaped_load_that_fails_retryably_is_tried_again() {
    let registry = Arc::new(registry());
    let waits = Arc::new(Waits::default());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(three_runs())
            .time_with(waits.clone()),
    ));
    let store = Recording::default();
    opened(&store, &registry, 1, 40);
    store.fail_read(1);
    let (handled, _) = kernel
        .handle_shaped::<Account, _, _, _>(
            &store,
            &cover("account", 1),
            crate::toys::command_id(30),
            at(30),
            |_| (Some(AccountCmd::Deposit(5)), ()),
        )
        .ready()
        .expect("it lands on the retry");
    assert!(matches!(handled, Some(Answer::Accepted(_))));
    assert_eq!(waits.waited(), [std::time::Duration::from_millis(10)]);
    assert_eq!(replayed(store.inner()).cents, 45);
}

#[test]
fn a_shaped_load_that_keeps_failing_is_handed_back_at_the_retry_cap() {
    let registry = Arc::new(registry());
    let waits = Arc::new(Waits::default());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(three_runs())
            .time_with(waits.clone()),
    ));
    let store = Recording::default();
    opened(&store, &registry, 1, 40);
    for n in 0..3 {
        store.fail_read(n + 1);
    }
    let failure = kernel
        .handle_shaped::<Account, _, _, _>(
            &store,
            &cover("account", 1),
            crate::toys::command_id(30),
            at(30),
            |_| (Some(AccountCmd::Deposit(5)), ()),
        )
        .ready()
        .expect_err("given up");
    assert!(matches!(
        failure,
        Failure::Kernel(KernelError::Store(crate::StoreError::Unavailable { .. }))
    ));
    assert_eq!(waits.waited().len(), 2, "max_retries retries");
}

/// A shaped command's refusal is its answer, as an unshaped one's is,
/// with the shape's value beside it: the caller decided on it.
#[test]
fn a_shaped_command_the_aggregate_refuses_comes_back_typed() {
    let registry = Arc::new(registry());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(no_retries()),
    ));
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 3);
    let (answer, value) = kernel
        .handle_shaped::<Account, _, _, _>(
            &store,
            &cover("account", 1),
            crate::toys::command_id(30),
            at(30),
            |_| (Some(AccountCmd::Withdraw(10)), "shaped"),
        )
        .ready()
        .expect("answered, not failed");
    assert_eq!(value, "shaped");
    assert_eq!(
        refused(answer.expect("sent")).rejection::<Refused>(),
        Some(&Refused::Overdrawn { short: 8 })
    );
}

// ------------------------------------------------- typed rejection, interleaved

/// A refusal marked with the stream it refused: the till's root's last
/// byte.
#[derive(Clone, Debug, PartialEq)]
struct Mark(u8);

impl std::fmt::Display for Mark {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl coded_diagnostic::Diagnostic for Mark {
    fn code(&self) -> &str {
        "toy-till-marked"
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![("stream", u64::from(self.0).into())]
    }
}

/// Pending once, then ready: a handler that awaits something before it
/// refuses.
struct YieldOnce(bool);

impl std::future::Future for YieldOnce {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        match std::mem::replace(&mut self.0, true) {
            true => std::task::Poll::Ready(()),
            false => {
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        }
    }
}

/// A till whose handler suspends once, then refuses with the [`Mark`] of
/// the stream it was handed.
struct Suspending;

impl crate::angzarr_router::cpb::CommandHandlerService for Suspending {
    fn handle<'a>(
        &'a self,
        request: &'a crate::angzarr_router::cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<
        'a,
        Result<
            crate::angzarr_router::cpb::HandleResponse,
            crate::angzarr_router::error::CodedError,
        >,
    > {
        Box::pin(async move {
            use crate::angzarr_router::cpb::{handle_response, HandleResponse};
            YieldOnce(false).await;
            let root = request
                .history
                .cover
                .as_ref()
                .and_then(|c| c.root.as_ref())
                .map_or(0, |r| r.value[15]);
            let refusal = crate::toys::toy_refusal(&Mark(root));
            match crate::rejection(Mark(root), refusal) {
                crate::angzarr_router::error::HandlerError::Refused(refusal) => {
                    Ok(HandleResponse {
                        answer: Some(handle_response::Answer::Refused(refusal.into_packed())),
                        program_version: "till-1".to_string(),
                        serialization: None,
                    })
                }
                other => panic!("a refusal: {other:?}"),
            }
        })
    }

    fn record<'a>(
        &'a self,
        _request: &'a crate::angzarr_router::cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<
        'a,
        Result<
            crate::angzarr_router::cpb::RecordResponse,
            crate::angzarr_router::error::CodedError,
        >,
    > {
        Box::pin(async move { unreachable!("a till takes no facts") })
    }
}

/// Two dispatches suspended on one thread at once, each resumed in turn:
/// each refusal is kept for the dispatch whose handler made it, never the
/// other's, whatever order they are polled in.
#[test]
fn interleaved_dispatches_each_keep_their_own_refusal() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let mut registry = crate::Registry::new();
    use crate::v1::{
        component_descriptor, AggregateDescriptor, CommandDescriptor, ComponentDescriptor,
        StateDescriptor,
    };
    let descriptor = ComponentDescriptor {
        name: "Till".to_string(),
        program_version: "till-1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: "till".to_string(),
            state: Some(StateDescriptor {
                type_name: "toy.till.v1.State".to_string(),
            }),
            commands: vec![CommandDescriptor {
                type_name: "toy.till.v1.Ring".to_string(),
                refuses: vec!["toy.v1.ToyRefusal".to_string()],
                emits: vec!["toy.till.v1.Rung".to_string()],
                ..CommandDescriptor::default()
            }],
            ..AggregateDescriptor::default()
        })),
    };
    registry
        .command_handler("till", Suspending, descriptor)
        .unwrap();
    let registry = Arc::new(registry);
    let kernel = Kernel::new(Settings::new(registry.clone()).on_retryable(no_retries()));
    let store = MemoryStore::new();
    let ring = |n: u128| {
        command(
            cover("till", n),
            crate::Any {
                type_url: "/toy.till.v1.Ring".to_string(),
                value: Default::default(),
            },
        )
    };
    let (one, two) = (at(1), at(2));
    let mut first = std::pin::pin!(kernel.handle_any(&store, ring(1), one));
    let mut second = std::pin::pin!(kernel.handle_any(&store, ring(2), two));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    let Poll::Ready(first) = first.as_mut().poll(&mut cx) else {
        panic!("the first resumes to its end");
    };
    let Poll::Ready(second) = second.as_mut().poll(&mut cx) else {
        panic!("the second resumes to its end");
    };
    let mark = |answer: &Result<Answer, Failure<std::convert::Infallible>>| {
        answer
            .as_ref()
            .ok()
            .and_then(Answer::refused)
            .and_then(|rejected| rejected.rejection::<Mark>())
            .cloned()
    };
    assert_eq!(mark(&first), Some(Mark(1)));
    assert_eq!(mark(&second), Some(Mark(2)));
}
