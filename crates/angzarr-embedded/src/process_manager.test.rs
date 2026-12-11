//! A process manager through the kernel, on untyped pieces: the account,
//! registered by hand (the escape hatch) as its descriptor declares it, a
//! process manager started only by `Open`, beside the ledger, the
//! bookkeeping policy into it, and a hand-written policy back from it
//! ([`Welcome`]). Its instance is keyed by its root, which its policies
//! name with the correlation; the start rule, the correlation it is given,
//! and a reaction refused for want of an instance.

use crate::toys::Declares as _;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;

use crate::angzarr_router::error::GrpcCode;
use crate::markup::{Commands, PolicyContext, Report, TypeName};
use crate::toys::prelude::*;
use crate::toys::{
    at, coded, command, correlation, fact, ledger, ledger_root, no_retries,
    register_account_process_manager, Account, AccountCmd, AccountFact, Bookkeeping, Edit, Ledger,
};
use crate::v1::{CommandBook, Cover, EventRef, Sequence, Uuid};
use crate::{
    Answer, Failure, Handled, Kernel, MemoryDeadLetters, Payload, Policy, Recorded, Recovery,
    Registry, Stream, Upcaster,
};

/// The deposit [`Welcome`] makes.
const WELCOME: i64 = 5;

/// A ledger entry of no money (what bookkeeping books for an account's
/// opening) welcomes an account with a deposit of [`WELCOME`]: the account
/// its trigger's correlation names, as a policy addressing a process
/// manager names its instance, or, given `to`, the one account it names
/// whatever the correlation. It counts the refusals it is handed.
struct Welcome {
    to: Option<Uuid>,
    refusals: Arc<AtomicUsize>,
}

impl Welcome {
    /// Welcoming the account of the trigger's correlation.
    fn by_correlation() -> Welcome {
        Welcome {
            to: None,
            refusals: Arc::default(),
        }
    }

    /// Welcoming the one account at `root`.
    fn to(root: Uuid) -> Welcome {
        Welcome {
            to: Some(root),
            refusals: Arc::default(),
        }
    }
}

impl Policy for Welcome {
    type Sources = Ledger;
    type Target = Account;

    fn on_event(
        &self,
        event: &crate::Any,
        ctx: &PolicyContext,
    ) -> Result<Option<Commands<Account>>, Report> {
        let Ok(recorded) = ledger::Recorded::from_any(event) else {
            return Ok(None);
        };
        if recorded.cents != 0 {
            return Ok(None);
        }
        let root = (self.to.clone()).unwrap_or_else(|| ctx.correlation_id().clone());
        Ok(Some(
            Commands::none().send(root, &AccountCmd::Deposit(WELCOME)),
        ))
    }

    fn on_refused(
        &self,
        refused: &crate::Refused,
    ) -> Result<Vec<crate::angzarr_router::cpb::Output>, Report> {
        self.refusals.fetch_add(1, SeqCst);
        Err(crate::no_refusal_handler(refused))
    }
}

impl crate::toys::DeclaredPolicy for Welcome {
    const NAME: &'static str = "welcome";
    const SENDS: &'static [TypeName] = &[TypeName::of::<crate::toys::account::cmd::Deposit>()];
}

/// The account as a process manager, and the ledger.
fn accounts() -> Registry {
    let mut registry = Registry::new();
    register_account_process_manager(&mut registry);
    crate::toys::register::<Ledger>(&mut registry, Upcaster::new("ledger-upcaster", "ledger"))
        .unwrap();
    registry
}

/// The account instance whose root is correlation `n`.
fn instance(n: u128) -> Cover {
    Cover {
        aggregate: "account".to_string(),
        root: Some(correlation(n)),
        edition: None,
    }
}

/// The ledger's one stream.
fn ledger_cover() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    }
}

/// `Open`, command `id`, to the instance at correlation `n`, in that
/// correlation.
fn open(n: u128, id: u128) -> CommandBook {
    command(instance(n), AccountCmd::Open.to_any())
        .id(id)
        .correlated(n)
}

/// A client's record of nothing on the ledger, command `id`, in
/// correlation `n`.
fn nothing_recorded(n: u128, id: u128) -> CommandBook {
    let record = ledger::Record {
        source_sequence: 0,
        cents: 0,
    };
    command(ledger_cover(), record.to_any())
        .id(id)
        .correlated(n)
}

/// `book` handled at `seconds` through the kernel and `store`, with no
/// retries, its dead letters to `log`.
fn handled(
    store: &MemoryStore,
    registry: &Registry,
    log: &MemoryDeadLetters,
    book: CommandBook,
    seconds: i64,
) -> Result<Answer, Failure<std::convert::Infallible>> {
    Kernel::new(registry)
        .log_with(log)
        .on_retryable(no_retries())
        .handle_any(store, book, &at(seconds))
        .ready()
}

/// What `book`'s chain recorded, settled. Panics on a refusal or a
/// duplicate.
#[track_caller]
fn settled(
    store: &MemoryStore,
    registry: &Registry,
    log: &MemoryDeadLetters,
    book: CommandBook,
    seconds: i64,
) -> Recorded {
    match handled(store, registry, log, book, seconds) {
        Ok(Answer::Accepted(Handled::Applied(recorded))) => recorded,
        other => panic!("applied, not {other:?}"),
    }
}

/// The aggregates of the steps `recorded` committed, in commit order,
/// each with the type names of its events.
fn steps(recorded: &Recorded) -> Vec<(String, Vec<String>)> {
    (recorded.steps().iter())
        .map(|book| {
            let names = (book.pages.iter())
                .map(|page| {
                    let event = crate::angzarr_router::page_event(page).expect("an event");
                    crate::type_name(&event.type_url).to_string()
                })
                .collect();
            (book.cover.clone().unwrap_or_default().aggregate, names)
        })
        .collect()
}

/// The correlation each of `stream`'s pages carries, in order.
fn correlations(store: &MemoryStore, stream: &Cover) -> Vec<Option<Uuid>> {
    (pages(store, stream).iter())
        .map(|page| page.meta.as_ref().and_then(|m| m.correlation_id.clone()))
        .collect()
}

/// A fact that is not a starting one, for a correlation with no instance,
/// is never dead-lettered (decision 14.120): its sender is answered the
/// start rule's key, and retries; nothing recorded, no letter.
#[test]
fn a_non_starting_fact_for_no_instance_is_answered_and_never_dead_lettered() {
    let registry = accounts();
    let store = MemoryStore::new();
    let log = MemoryDeadLetters::new();
    let paid = fact(
        instance(3),
        AccountFact::PaymentReceived(5).to_any(),
        "timeout-3",
    );
    let answered = Kernel::new(&registry)
        .log_with(&log)
        .on_retryable(no_retries())
        .record_any(&store, paid, &at(2))
        .ready()
        .err()
        .expect("no instance to record it");
    assert_eq!(coded(&answered).code, "ANGZARR_REASON_PM_NO_INSTANCE");
    assert!(pages(&store, &instance(3)).is_empty(), "nothing recorded");
    assert!(log.letters().is_empty(), "{:?}", log.letters());
}

/// In memory, the kernel's start rule reads whether the stream holds an
/// instance: a non-starting command is refused on an empty stream, and
/// decided once a starting one made the instance.
#[test]
fn a_streams_instance_is_what_the_start_rule_reads() {
    let registry = accounts();
    let log = MemoryDeadLetters::new();
    let mut account = Stream::<Account>::new(correlation(11), None).unwrap();
    let deposit = |id| {
        command(instance(11), AccountCmd::Deposit(5).to_any())
            .id(id)
            .correlated(11)
    };
    let refused = account
        .execute(deposit(2), &registry, &at(3), &log)
        .ready()
        .expect_err("no instance");
    assert_eq!(coded(&refused).code, "ANGZARR_REASON_PM_NO_INSTANCE");
    assert_eq!(coded(&refused).grpc, GrpcCode::FailedPrecondition);
    assert_eq!(refused.recovery(), Recovery::Business);
    account
        .execute(open(11, 3), &registry, &at(3), &log)
        .ready()
        .unwrap();
    assert!(account
        .execute(deposit(4), &registry, &at(3), &log)
        .ready()
        .is_ok());
    assert_eq!(account.len(), 2);
}

/// A correlation left unset is given the instance's root: its events
/// carry it (an aggregate's would carry the command's id).
#[test]
fn an_unset_correlation_is_given_the_root() {
    let registry = accounts();
    let store = MemoryStore::new();
    let log = MemoryDeadLetters::new();
    let unset = command(instance(6), AccountCmd::Open.to_any()).id(2);
    handled(&store, &registry, &log, unset, 2).unwrap();
    assert_eq!(correlations(&store, &instance(6)), [Some(correlation(6))]);
}

/// A policy addressing a process manager names the instance by the
/// event's correlation, its root.
#[test]
fn a_policy_names_a_process_managers_root_with_the_correlation() {
    let trigger = EventRef {
        stream: Some(ledger_cover()),
        sequence: Some(Sequence::at(0)),
    };
    let ctx = PolicyContext::new(trigger, correlation(7), crate::toys::instant(1));
    let recorded = ledger::Recorded {
        source_sequence: 0,
        cents: 0,
    };
    let commands = Welcome::by_correlation()
        .on_event(&recorded.to_any(), &ctx)
        .unwrap()
        .expect("the policy handles a record of nothing");
    assert_eq!(
        commands.orders(),
        [(correlation(7), AccountCmd::Deposit(WELCOME).to_any())]
    );
}

/// A policy's command the target accepts flows on, each step committed on
/// its own, in order: the account's opening; the record bookkeeping sends
/// the ledger; the welcome the ledger's policy sends back to the account
/// of its correlation (naming the instance's root with the correlation);
/// then that deposit's own record. Bookkeeping books every account event,
/// so the chain ends on the ledger's second record, which welcomes no one.
#[test]
fn an_accepted_command_flows_through_both_policies_step_by_step() {
    let mut registry = accounts();
    registry.declared_policy(Bookkeeping).unwrap();
    registry.declared_policy(Welcome::by_correlation()).unwrap();
    let store = MemoryStore::new();
    let log = MemoryDeadLetters::new();
    let recorded = settled(&store, &registry, &log, open(1, 1), 2);
    let step = |aggregate: &str, event: &str| (aggregate.to_string(), vec![event.to_string()]);
    assert_eq!(
        steps(&recorded),
        [
            step("account", "toy.account.v1.Opened"),
            step("ledger", "toy.ledger.v1.Recorded"),
            step("account", "toy.account.v1.Deposited"),
            step("ledger", "toy.ledger.v1.Recorded"),
        ]
    );
    assert_eq!(pages(&store, &instance(1)).len(), 2, "opened, welcomed");
    assert!(log.letters().is_empty(), "{:?}", log.letters());
}

/// A reaction to a process manager with no instance is refused by the
/// framework (`ANGZARR_REASON_PM_NO_INSTANCE`), not with a typed refusal,
/// so it never reaches the policy's ReactToRefusal: it is dead-lettered by
/// the account, under that key, never English; its letter is its record,
/// so the step is done and the chain settles, and the trigger stays
/// committed.
#[test]
fn a_reaction_the_framework_refuses_is_dead_lettered() {
    let mut registry = accounts();
    let welcome = Welcome::by_correlation();
    let refusals = Arc::clone(&welcome.refusals);
    registry.declared_policy(welcome).unwrap();
    let store = MemoryStore::new();
    let log = MemoryDeadLetters::new();
    let answer = handled(&store, &registry, &log, nothing_recorded(5, 2), 2);
    assert!(
        matches!(answer, Ok(Answer::Accepted(_))),
        "the letter is the step's record: {answer:?}"
    );
    assert_eq!(pages(&store, &ledger_cover()).len(), 1, "the trigger stays");
    assert!(pages(&store, &instance(5)).is_empty(), "no instance made");
    let lines = log.lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].contains("account: ANGZARR_REASON_PM_NO_INSTANCE"),
        "the key as the spec spells it: {lines:?}"
    );
    assert!(lines[0].contains(" stream=account/"), "{lines:?}");
    assert_eq!(refusals.load(SeqCst), 0, "never the policy's refusal");
}

/// A process manager's input whose correlation is not its root is
/// delivered to the root its cover names, keeping its correlation.
#[test]
fn a_process_manager_input_in_another_correlation_is_admitted() {
    let registry = accounts();
    let store = MemoryStore::new();
    let log = MemoryDeadLetters::new();
    let elsewhere = command(instance(4), AccountCmd::Open.to_any())
        .id(2)
        .correlated(5);
    let admitted = handled(&store, &registry, &log, elsewhere, 2);
    assert!(admitted.is_ok(), "{admitted:?}");
    assert_eq!(
        correlations(&store, &instance(4)),
        [Some(correlation(5))],
        "its events carry its correlation"
    );
}

/// One process-manager instance takes the inputs of several correlations:
/// each record, in its own correlation, welcomes the one account its
/// policy names, and each event carries its input's correlation.
#[test]
fn several_correlations_reach_one_process_manager_instance() {
    let shared = correlation(9);
    let mut registry = accounts();
    registry
        .declared_policy(Welcome::to(shared.clone()))
        .unwrap();
    let store = MemoryStore::new();
    let log = MemoryDeadLetters::new();
    handled(&store, &registry, &log, open(9, 1), 1).unwrap();
    for (n, id) in [(1, 2), (2, 3)] {
        settled(&store, &registry, &log, nothing_recorded(n, id), 2);
    }
    assert_eq!(
        correlations(&store, &instance(9)),
        [Some(shared), Some(correlation(1)), Some(correlation(2))]
    );
    let events: Vec<_> = (pages(&store, &instance(9)).iter())
        .map(|page| {
            let event = crate::angzarr_router::page_event(page).expect("an event");
            crate::toys::AccountEvent::from_any(event).unwrap()
        })
        .collect();
    assert_eq!(
        events,
        [
            crate::toys::AccountEvent::Opened,
            crate::toys::AccountEvent::Deposited(WELCOME),
            crate::toys::AccountEvent::Deposited(WELCOME),
        ]
    );
}
