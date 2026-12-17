//! A typed process manager through the kernel (decisions 14.118 and
//! 14.136): `tracking`, written on [`ProcessManager`] as a generated
//! adapter is, follows the account. Each test says which rule it holds the
//! typed side to; the kernel's own rules are process_manager.test.rs's.

use std::sync::{Arc, Mutex};

use crate::angzarr_router::process_manager::Reaction;
use crate::markup::{PolicyContext, Refused};
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, ledger, ledger_root, no_retries, Account, AccountCmd, AccountEvent,
};
use crate::v1::angzarr_dead_letter::{Payload as Letter, Why};
use crate::v1::{
    component_descriptor, ComponentDescriptor, Cover, ProcessManagerDescriptor, StateDescriptor,
    Uuid,
};
use crate::{Kernel, MemoryDeadLetters, Misconfigured, Payload, ProcessManager, Registry, State};

const NAME: &str = "tracking";
const OPENED: &str = "toy.account.v1.Opened";
const RECORDED: &str = "toy.ledger.v1.Recorded";
const RECORD: &str = "toy.ledger.cmd.v1.Record";

/// The source sequence of the event its refusal callback records.
const REFUSED: u64 = 99;

/// The process manager, its own state: the next account sequence it is
/// owed and how many of its own events it has folded; the cents of each
/// `Record` it sends (above the ledger's limit, the ledger refuses it);
/// every refusal its callback was handed, with the count folded then; and
/// where each event it folded sat, as its `apply` was handed it.
#[derive(Clone, Default)]
struct Tracking {
    next_source: u64,
    folded: i64,
    cents: i64,
    refusals: Arc<Mutex<Vec<(Refused, i64)>>>,
    folds: Arc<Mutex<Vec<Folded>>>,
}

/// An event's place as an `apply` was handed it: its stream, its sequence
/// and its meta.
type Folded = (
    Option<Cover>,
    crate::v1::Sequence,
    Option<crate::v1::EventMeta>,
);

impl State for Tracking {
    type Anchor = ledger::LedgerSnapshot;
}

/// Its own event, `Recorded`, naming `at` and carrying the count folded
/// so far as its cents.
fn recorded(at: u64, folded: i64) -> angzarr_proto::Any {
    crate::pack(&ledger::Recorded {
        source_sequence: at,
        cents: folded,
    })
}

impl ProcessManager for Tracking {
    const AGGREGATE: &'static str = NAME;
    type Event = ledger::Recorded;
    type Sources = Account;

    fn apply(state: &mut Self, event: &ledger::Recorded, page: &crate::PageContext<'_>) {
        state.next_source = event.source_sequence + 1;
        state.folded += 1;
        let folded = (page.cover.cloned(), page.sequence, page.meta.cloned());
        state.folds.lock().unwrap().push(folded);
    }

    /// An `Opened` records its event and sends the ledger a `Record`; a
    /// `Deposited` records its event alone; any other event is not
    /// handled.
    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        ctx: &PolicyContext,
    ) -> Result<Option<Reaction>, crate::markup::Bug> {
        let event = event.any();
        let at = ctx.trigger().sequence.unwrap_or_default().sequence;
        let mut reaction = Reaction {
            events: vec![recorded(at, self.folded)],
            outputs: Vec::new(),
        };
        match AccountEvent::from_any(event) {
            Ok(AccountEvent::Opened) => {
                let record = ledger::Record {
                    source_sequence: at,
                    cents: self.cents,
                };
                let output = crate::angzarr_router::policy::command(
                    Some(ledger_root()),
                    crate::pack(&record),
                );
                reaction.outputs.push(output);
                Ok(Some(reaction))
            }
            Ok(AccountEvent::Deposited(_)) => Ok(Some(reaction)),
            _ => Ok(None),
        }
    }

    fn on_refused(&self, refused: &Refused) -> Result<Reaction, crate::markup::Bug> {
        let mut refusals = self.refusals.lock().unwrap();
        refusals.push((refused.clone(), self.folded));
        Ok(Reaction {
            events: vec![recorded(REFUSED, self.folded)],
            outputs: Vec::new(),
        })
    }
}

/// `tracking` without a refusal callback: the trait's default.
#[derive(Clone, Default)]
struct Untranslating(Tracking);

impl State for Untranslating {
    type Anchor = ledger::LedgerSnapshot;
}

impl ProcessManager for Untranslating {
    const AGGREGATE: &'static str = NAME;
    type Event = ledger::Recorded;
    type Sources = Account;

    fn apply(state: &mut Self, event: &ledger::Recorded, page: &crate::PageContext<'_>) {
        Tracking::apply(&mut state.0, event, page);
    }

    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        ctx: &PolicyContext,
    ) -> Result<Option<Reaction>, crate::markup::Bug> {
        self.0.on_event(event, ctx)
    }
}

/// `tracking`'s descriptor, of `aggregate`, reading `sources`, started by
/// an `Opened`.
fn descriptor(aggregate: &str, sources: &[&str]) -> ComponentDescriptor {
    ComponentDescriptor {
        name: NAME.to_string(),
        rules_version: "1.0.0".to_string(),
        kind: Some(component_descriptor::Kind::ProcessManager(
            ProcessManagerDescriptor {
                aggregate: aggregate.to_string(),
                state: Some(StateDescriptor {
                    type_name: "toy.ledger.v1.LedgerSnapshot".to_string(),
                }),
                input_aggregates: sources.iter().map(|s| s.to_string()).collect(),
                starting_types: vec![OPENED.to_string()],
                sends: vec![RECORD.to_string()],
                events: vec![RECORDED.to_string()],
            },
        )),
    }
}

/// The toys with `P`, built by `fresh`, registered by its descriptor.
fn registered<P: ProcessManager>(fresh: impl Fn() -> P + Send + Sync + 'static) -> Registry {
    let mut registry = crate::toys::registry();
    registry
        .process_manager(descriptor(NAME, &["account"]), fresh)
        .unwrap();
    registry
}

/// The correlation every command carries: the instance's root.
fn correlation() -> Uuid {
    crate::toys::correlation(7)
}

/// The instance's stream.
fn instance() -> Cover {
    Cover {
        aggregate: NAME.to_string(),
        root: Some(correlation()),
        edition: None,
    }
}

/// `payload` to account 1 under [`correlation`], id `n`, handled through a
/// kernel over `store` logging to `log`.
fn run(
    store: &MemoryStore,
    registry: &Registry,
    log: &MemoryDeadLetters,
    payload: AccountCmd,
    n: u128,
) {
    let mut book = command(cover("account", 1), payload.to_any());
    let page = book.page.as_mut().unwrap();
    page.correlation_id = Some(correlation());
    page.command_id = Some(crate::toys::command_id(n));
    let kernel = crate::testing::Driven::new(
        Kernel::new(registry)
            .log_with(log)
            .on_retryable(no_retries()),
    );
    let _answered = kernel
        .handle::<Account, _>(store, book, &at(n as i64))
        .ready();
}

/// Each own event the instance's stream holds, decoded.
fn own(store: &MemoryStore) -> Vec<ledger::Recorded> {
    pages(store, &instance())
        .iter()
        .map(|page| {
            let event = crate::angzarr_router::page_event(page).expect("an event");
            ledger::Recorded::from_any(event).expect("its own event")
        })
        .collect()
}

/// A typed process manager handed an event answers on its state as folded
/// from its instance's stream: its own events land there, each folded
/// through its `apply` before the next event is handed over, and its
/// output reaches the destination (decision 14.118).
#[test]
fn a_typed_process_manager_answers_on_its_state_folded_from_its_stream() {
    let registry = registered(Tracking::default);
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
    run(&store, &registry, &log, AccountCmd::Open, 1);
    run(&store, &registry, &log, AccountCmd::Deposit(5), 2);
    assert_eq!(
        own(&store),
        vec![
            ledger::Recorded {
                source_sequence: 0,
                cents: 0,
            },
            ledger::Recorded {
                source_sequence: 1,
                cents: 1,
            },
        ],
        "the second answer saw the first event folded"
    );
    let ledger = pages(
        &store,
        &Cover {
            aggregate: "ledger".to_string(),
            root: Some(ledger_root()),
            edition: None,
        },
    );
    assert_eq!(ledger.len(), 1, "the Record it sent was recorded");
    assert!(log.letters().is_empty(), "{:?}", log.letters());
}

/// A refusal of a command it sent comes back to its one refusal callback,
/// handed the refused command and the refusal on its state as folded, and
/// what the callback answers lands on its instance's stream (the owner's
/// ruling Q3).
#[test]
fn a_refused_command_comes_back_to_its_refusal_callback_on_its_state() {
    let refusals = Arc::default();
    let tracking = Tracking {
        cents: crate::toys::LEDGER_LIMIT + 1,
        refusals: Arc::clone(&refusals),
        ..Tracking::default()
    };
    let registry = registered(move || tracking.clone());
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
    run(&store, &registry, &log, AccountCmd::Open, 1);
    let refusals = refusals.lock().unwrap();
    assert_eq!(refusals.len(), 1, "called once");
    let (refused, folded) = &refusals[0];
    assert_eq!(*folded, 1, "React's event folded first");
    let sent = refused.command::<crate::toys::domain::Record>().unwrap();
    assert_eq!(sent.cents, crate::toys::LEDGER_LIMIT + 1);
    assert_eq!(refused.trigger().stream, Some(cover("account", 1)));
    assert_eq!(
        own(&store).last(),
        Some(&ledger::Recorded {
            source_sequence: REFUSED,
            cents: 1,
        })
    );
    assert!(log.letters().is_empty(), "{:?}", log.letters());
}

/// An applier sees the same meta for an event when deciding as on replay
/// (`PageContext::meta`'s promise): each event the process manager answers,
/// React's and its refusal callback's, is folded while deciding with the
/// meta its stream stores it under, causation included. Guards the router
/// folding with no causation while the kernel stores produced provenance
/// naming the trigger (review r5 F4), so a state rebuilt later differs
/// from the one decided on.
#[test]
fn an_applier_sees_an_event_alike_deciding_and_on_replay() {
    let folds = Arc::default();
    let tracking = Tracking {
        cents: crate::toys::LEDGER_LIMIT + 1,
        folds: Arc::clone(&folds),
        ..Tracking::default()
    };
    let registry = registered(move || tracking.clone());
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
    run(&store, &registry, &log, AccountCmd::Open, 1);
    run(&store, &registry, &log, AccountCmd::Deposit(5), 2);
    assert!(log.letters().is_empty(), "{:?}", log.letters());
    let stored = pages(&store, &instance());
    assert_eq!(stored.len(), 3, "React's, the callback's, React's");
    let folds = folds.lock().unwrap().clone();
    // Each decided once, then replayed by every later answer: 0 by the
    // callback and the second React, 1 by the second React.
    assert_eq!(folds.len(), 6, "{folds:?}");
    for page in &stored {
        let at = page.sequence.unwrap_or_default();
        let replay = (Some(instance()), at, page.meta.clone());
        let seen: Vec<&Folded> = folds.iter().filter(|(_, s, _)| *s == at).collect();
        assert!(!seen.is_empty(), "{at:?} folded");
        for folded in seen {
            assert_eq!(*folded, replay, "{at:?}");
        }
    }
}

/// One with no refusal callback answers a refusal as a bug, the router's
/// ANGZARR_REASON_NO_REFUSAL_HANDLER, and the refused command is
/// dead-lettered rejected_refusal (decisions 14.89 and 14.151).
#[test]
fn one_with_no_refusal_callback_dead_letters_the_refusal() {
    let tracking = Tracking {
        cents: crate::toys::LEDGER_LIMIT + 1,
        ..Tracking::default()
    };
    let registry = registered(move || Untranslating(tracking.clone()));
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
    run(&store, &registry, &log, AccountCmd::Open, 1);
    let letters = log.letters();
    assert_eq!(letters.len(), 1, "{letters:?}");
    let Some(Why::Reason(reason)) = &letters[0].why else {
        panic!("a reason: {:?}", letters[0]);
    };
    assert_eq!(reason.code, "ANGZARR_REASON_NO_REFUSAL_HANDLER");
    assert!(
        matches!(letters[0].payload, Some(Letter::RejectedRefusal(_))),
        "{:?}",
        letters[0].payload
    );
}

/// `instance`'s next page: its own event's type, in bytes that do not
/// decode, as a store holding a corrupt row hands it back.
fn garbled(store: &MemoryStore, instance: &Cover) {
    let head = slice(store, instance).next_sequence;
    let page = crate::v1::EventPage {
        sequence: Some(crate::v1::Sequence::at(head)),
        body: Some(crate::v1::event_page::Body::Event(angzarr_proto::Any {
            type_url: format!("/{RECORDED}"),
            value: vec![0xff_u8].into(),
        })),
        meta: None,
    };
    let write = crate::Write::append(NAME, sref(instance), head, std::slice::from_ref(&page));
    store.write(write).ready().expect("the page is written");
}

/// Owner's ruling, 2026-12-14: bad parsing never retries, it is always
/// dead-lettered. A process manager whose instance's history does not
/// decode cannot rebuild its state on any run: under
/// [`crate::OnHandlerFailure::Park`] too the trigger it was handed is
/// dead-lettered once and its position moves past it, so a resume finds
/// nothing owed.
#[test]
fn under_park_a_history_that_does_not_decode_moves_the_process_manager_past() {
    let registry = registered(Tracking::default);
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
    run(&store, &registry, &log, AccountCmd::Open, 1);
    assert!(log.letters().is_empty(), "{:?}", log.letters());
    garbled(&store, &instance());
    let mut book = command(cover("account", 1), AccountCmd::Deposit(5).to_any());
    let page = book.page.as_mut().unwrap();
    page.correlation_id = Some(correlation());
    page.command_id = Some(crate::toys::command_id(2));
    let reports = crate::testing::Reports::new();
    let kernel = crate::testing::Driven::serving(
        Kernel::new(&registry)
            .log_with(&log)
            .on_retryable(no_retries())
            .on_handler_failure(crate::OnHandlerFailure::Park),
    )
    .reporting_to(&reports);
    let handled = kernel.handle::<Account, _>(&store, book, &at(2)).ready();
    assert!(handled.is_ok(), "the call's own answer: {handled:?}");
    let failed = crate::toys::one_failure(&reports, NAME);
    assert_eq!(
        failed.outcome,
        angzarr_bus::Outcome::Passed,
        "moved past: {failed:?}"
    );
    let letters = log.letters();
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert!(
        format!("{:?}", letters[0].why).contains("ANGZARR_REASON_FOLD_FAILED\"")
            && format!("{:?}", letters[0].why).contains("angzarr-embedded-payload-decode"),
        "the history's decode failure: {:?}",
        letters[0].why
    );
    assert_eq!(
        position(&store, NAME, &cover("account", 1)),
        2,
        "moved past"
    );
    let resumed = kernel.resume(&store, &at(3)).ready();
    assert!(resumed.is_ok(), "nothing owed: {:?}", resumed.err());
    assert_eq!(log.letters().len(), 1, "never dead-lettered again");
}

/// A typed process manager registers on what its descriptor says: refused
/// for another kind's descriptor, and for one of another aggregate or
/// reading a source it does not, which is another process manager's
/// (ruling R9: the descriptor is the declaration, held to the Rust).
#[test]
fn a_typed_process_manager_registers_by_its_descriptor() {
    let refused = |descriptor| {
        Registry::new()
            .process_manager(descriptor, Tracking::default)
            .err()
    };
    let another = Some(Misconfigured::DescriptorNotItsComponent {
        component: NAME.to_string(),
        kind: "COMPONENT_KIND_PROCESS_MANAGER".to_string(),
    });
    assert_eq!(refused(descriptor("elsewhere", &["account"])), another);
    assert_eq!(refused(descriptor(NAME, &["shelf"])), another);
    let aggregate = crate::toys::generated::<crate::toys::Ledger>();
    assert_eq!(
        refused(aggregate),
        Some(Misconfigured::DescriptorOfAnotherKind {
            component: "ledger".to_string(),
            kind: "COMPONENT_KIND_AGGREGATE".to_string(),
            expected: "COMPONENT_KIND_PROCESS_MANAGER".to_string(),
        })
    );
}

/// A typed process manager is served by a bus as the registry takes one:
/// by its descriptor, its name and sources the descriptor's, and refused
/// as [`Registry::process_manager`] refuses a descriptor that is not its
/// own (ruling R9).
#[test]
fn a_typed_process_manager_is_served_by_a_bus_by_its_descriptor() {
    let served = crate::BusPolicy::managed(descriptor(NAME, &["account"]), Tracking::default)
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(served.name(), NAME);
    assert_eq!(served.sources(), ["account"]);
    let refused = crate::BusPolicy::managed(descriptor("elsewhere", &["account"]), || {
        Tracking::default()
    });
    assert_eq!(
        refused.err(),
        Some(Misconfigured::DescriptorNotItsComponent {
            component: NAME.to_string(),
            kind: "COMPONENT_KIND_PROCESS_MANAGER".to_string(),
        })
    );
}
