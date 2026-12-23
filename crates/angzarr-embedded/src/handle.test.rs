//! The chain as a sequence of committed steps: atomicity covers one
//! handling step, never a chain. A command commits on its own stream; each
//! policy step after it is one atomic write to one stream, committed with
//! the policy's position on its source; a step that fails keeps every commit before it, and a step left
//! undone (a crash, a failed store) is run by position when its stream's
//! next event arrives or at a triggered catch-up, deduplicated by its
//! derived command id. The call waits for the chain to settle.

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::toys::Declares as _;
use crate::Settings;
use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::memory::MemoryStore;
use std::sync::Arc;

/// The in-memory store, failing what a test says.
type Recording = FaultyStore<MemoryStore>;
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::toys::prelude::*;
use crate::v1::event_meta::Causation;
use crate::v1::{command_cause, CommandBook, EventMeta, EventRef, Produced, Sequence};
use crate::{
    ids, Failure, Kernel, KernelError, MemoryDeadLetters, OnHandlerFailure, Payload, Recovery,
    Step, StepError,
};

use crate::toys::{
    accepted, at, command, cover, cover_in, ledger, ledger_root, opened, payloads, registry,
    stored, triggered, two_ledgers, two_ledgers_root, Account, AccountCmd, Bookkeeping, Edit,
    Ledger, TwoLedgers, Undecodable, Unlucky, LEDGER_LIMIT,
};

/// Event `sequence` of `stream`, as a cause names it.
fn event_ref(stream: crate::v1::Cover, sequence: u64) -> EventRef {
    EventRef {
        stream: Some(stream),
        sequence: Some(Sequence::at(sequence)),
    }
}

/// The causation of the events of the `index`-th command `component` sent
/// for `trigger`, `depth` steps from the client: its derived id
/// (identity-and-streams.md §3.2) and its produced provenance.
fn produced_cause(trigger: &EventRef, component: &str, index: u32, depth: u32) -> Causation {
    Causation::Command(crate::v1::CommandCause {
        command_id: Some(ids::reaction_id(trigger, component, index).unwrap()),
        provenance: Some(command_cause::Provenance::Produced(Produced {
            causation: Some(trigger.clone()),
            component: component.to_string(),
            depth,
        })),
    })
}

fn deposit(n: u128, cents: i64) -> CommandBook {
    command(cover("account", 1), AccountCmd::Deposit(cents).to_any()).id(n)
}

fn ledger_cover() -> crate::v1::Cover {
    crate::v1::Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    }
}

/// The call `answered` its own decision (a reaction's failure is never
/// its caller's), and the bus reported `name`'s failure: its last.
#[track_caller]
fn reported<A: std::fmt::Debug, E: std::fmt::Debug>(
    answered: Result<A, E>,
    reports: &crate::toys::Reports,
    name: &str,
) -> angzarr_bus::Failed {
    assert!(answered.is_ok(), "the call's own decision: {answered:?}");
    let failed = reports.of(name);
    let last = failed.last().cloned();
    last.unwrap_or_else(|| panic!("{name}'s failure: {:?}", reports.failed()))
}

#[test]
fn a_policys_events_carry_the_derived_command_id_as_causation_and_no_trigger() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));

    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 25).correlated(8), &at(30))
        .ready()
        .unwrap();
    let answered = accepted(handled).books();
    assert_eq!(answered.len(), 1, "the account's, the call's own decision");
    let books = [answered[0].clone(), stored(&store, &ledger_cover())];
    assert_eq!(books[1].cover, Some(ledger_cover()));
    assert_eq!(
        payloads::<ledger::Recorded>(&books[1..]),
        [ledger::Recorded {
            source_sequence: 2,
            cents: 25
        }]
    );

    let trigger = event_ref(cover("account", 1), 2);
    let meta: EventMeta = books[1].pages[0].meta.clone().unwrap();
    assert_eq!(
        meta.causation,
        Some(produced_cause(&trigger, "bookkeeping", 0, 1)),
        "the direct cause is the command, UUIDv5 of (trigger, component, \
         index) as angzarr derives it, its provenance the trigger, the \
         policy and one step from the client (decision 13.3)"
    );
    assert_eq!(
        meta.correlation_id,
        Some(crate::toys::correlation(8)),
        "the trigger's"
    );
    assert_eq!(
        meta.recorded_at.unwrap().seconds,
        0,
        "the step's own instant, sampled by the bus from the host's time \
         (none given: the epoch), never the call's"
    );
}

/// A policy step its target refuses with a typed refusal reaches the
/// policy's ONE HandleRefusal callback (decision 14.89); a policy that does not
/// translate answers a bug, ANGZARR_REASON_NO_REFUSAL_HANDLER: the call
/// fails with the path to the step, but rolls nothing back, the command's
/// commit stands. What the callback was handed is dead-lettered whole, as
/// rejected_refusal (decision 14.151; C-1108): the trigger's book, the
/// refused command as it was sent and the refusal, so a redrive re-runs
/// that callback, never the command; under SKIP the policy's position
/// moves past the trigger, and nothing runs it again: a retry of the
/// command is a duplicate, and owes nothing.
#[test]
fn a_refused_policy_step_that_is_not_translated_keeps_the_commands_commit_and_is_dead_lettered() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Skip),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let before = slice(&store, &cover("account", 1)).next_sequence;

    kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), &at(30))
        .ready()
        .expect("the policy's bug is the bus's report, not the call's answer");
    // The step: the ledger's command, caused by the account's deposit.
    let failed = crate::toys::one_failure(&reports, "bookkeeping");
    assert_eq!(
        (failed.stream.clone(), failed.sequence),
        (cover("account", 1), Some(2))
    );
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&failed.cause),
        "ANGZARR_REASON_NO_REFUSAL_HANDLER",
        "{failed:?}"
    );
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the policy's bug"
    );
    assert_eq!(
        slice(&store, &cover("account", 1)).next_sequence,
        before + 1,
        "the command's deposit committed, and stays"
    );
    assert_eq!(
        pages(&store, &ledger_cover()),
        [],
        "the step landed nothing"
    );
    let lines = log.lines();
    assert_eq!(lines.len(), 1, "the refused step, dead-lettered");
    assert!(lines[0].starts_with(crate::DEAD_LETTER_PREFIX));
    let letter = crate::toys::one_letter(log.letters());
    let why = crate::toys::reason(
        "ANGZARR_REASON_NO_REFUSAL_HANDLER",
        &[("command_type", "/toy.ledger.cmd.v1.Record")],
    );
    crate::toys::assert_letter(&letter, crate::v1::ComponentKind::Policy, &why, 0);
    // The callback's request: the command as delivered, its stamp whole.
    let Some(crate::v1::angzarr_dead_letter::Payload::RejectedRefusal(request)) = &letter.payload
    else {
        panic!("the refusal callback's request: {letter:?}");
    };
    let trigger = request.trigger.as_ref().expect("the trigger's book");
    assert_eq!(trigger.cover.as_ref(), Some(&cover("account", 1)));
    assert!(
        trigger.pages.iter().any(|page| page.plain_sequence() == 2),
        "the triggering deposit: {trigger:?}"
    );
    let refusal = request.refusal.as_ref().expect("the typed refusal");
    assert_eq!(crate::type_name(&refusal.type_url), "toy.v1.ToyRefusal");
    assert_eq!(request.instance, None, "a policy's: no instance");
    let refused = request.command.as_ref().expect("the refused command");
    let page = refused.page.as_ref().expect("its page");
    assert!(page.command_id.is_some(), "its id: {refused:?}");
    assert!(
        page.correlation_id.is_some(),
        "its correlation: {refused:?}"
    );
    let Some(crate::v1::command_page::Provenance::Produced(produced)) = &page.provenance else {
        panic!("produced: {refused:?}");
    };
    assert!(produced.causation.is_some(), "its trigger: {refused:?}");
    assert_eq!(produced.component, "bookkeeping");
    assert_eq!(refused.cover.as_ref(), Some(&ledger_cover()));
    assert_eq!(letter.source_component, "bookkeeping");
    assert_eq!(
        position(&store, "bookkeeping", &cover("account", 1)),
        before + 1,
        "past the refused trigger"
    );

    let retried = kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), &at(31))
        .ready()
        .unwrap();
    assert!(matches!(accepted(retried), crate::Handled::Duplicate(..)));
    assert_eq!(pages(&store, &ledger_cover()), [], "nothing run again");
    assert_eq!(log.lines().len(), 1);
}

/// Each ledger entry under [`DEEP`] cents → one more cent on a ledger of
/// its own: a chain that grows one step per entry, a new stream each time.
struct Deeper;

/// How many cents [`Deeper`] chains to: deeper than any limit a kernel
/// once had.
const DEEP: i64 = 12;

impl crate::Policy for Deeper {
    type Sources = Ledger;
    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        let event = event.any();
        let Ok(recorded) = <ledger::Recorded as crate::Payload>::from_any(event) else {
            return Ok(None);
        };
        if recorded.cents >= DEEP {
            return Ok(None);
        }
        let cents = recorded.cents + 1;
        let record = ledger::Record {
            source_sequence: crate::toys::trigger_sequence(ctx),
            cents,
        };
        let root = ids::compute_root("ledger", &cents.to_string()).unwrap();
        Ok(Some(
            crate::markup::Commands::<Ledger>::none()
                .send(root, &record)
                .into_outputs(),
        ))
    }
}

impl crate::toys::DeclaredPolicy for Deeper {
    const NAME: &'static str = "deeper";
    const SENDS: &'static [crate::markup::TypeName] = &[
        crate::markup::TypeName::of::<crate::toys::ledger::Record>(),
        crate::markup::TypeName::of::<crate::toys::account::fact::PaymentReceived>(),
    ];
}

/// No step cap and no depth limit (rule A21, C-1059): a chain of
/// reactions runs as deep as its business code takes it, each step one
/// deeper in its provenance, and nothing is dead-lettered for its depth.
/// Cycles are the generator's static check; a runaway shows in the depth.
#[test]
fn a_deep_chain_is_never_stopped_by_its_depth() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    registry.declared_policy(Deeper).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));

    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 1), &at(30))
        .ready()
        .unwrap();
    assert_eq!(
        accepted(handled).dead_letters(),
        [],
        "nothing for its depth"
    );
    let deepest = crate::v1::Cover {
        aggregate: "ledger".to_string(),
        root: Some(ids::compute_root("ledger", &DEEP.to_string()).unwrap()),
        edition: None,
    };
    let pages = pages(&store, &deepest);
    assert_eq!(pages.len(), 1, "the deepest step ran like the first");
    let Some(Causation::Command(cause)) = pages[0].meta.as_ref().unwrap().causation.as_ref() else {
        panic!("a command's events: {:?}", pages[0].meta);
    };
    let Some(command_cause::Provenance::Produced(produced)) = cause.provenance.as_ref() else {
        panic!("produced: {cause:?}");
    };
    assert_eq!(
        produced.depth,
        u32::try_from(DEEP).unwrap(),
        "one deeper per step: bookkeeping at 1, then one per cent"
    );
    assert!(log.lines().is_empty(), "no letter: {:?}", log.lines());
}

/// The kernel measures what an operator alerts on (the metrics port):
/// every decision's input depth for the aggregate taking it (rule A21, C-0993,
/// C-1059: no cap, so a runaway shows only here), and every refusal per
/// command and refusal type (rule A13, C-0988: a refusal is an OK answer,
/// so no status metric shows it). The client's deposit is depth 0 in
/// "account"; the policy's Record, refused by the ledger, depth 1 in
/// "ledger", counted once.
#[test]
fn the_kernel_measures_each_inputs_depth_and_each_refusal() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let metrics = Arc::new(angzarr_ports::metrics::Recorder::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).metrics(metrics.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));

    let _ = kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), &at(30))
        .ready();
    assert_eq!(metrics.depths("account"), [0]);
    assert_eq!(metrics.depths("ledger"), [1]);
    assert_eq!(
        metrics.refusals("toy.ledger.cmd.v1.Record", "toy.v1.ToyRefusal"),
        1
    );
    assert_eq!(metrics.measures().len(), 3, "{:?}", metrics.measures());
    kernel
        .measured_by()
        .serve_failed("projector-account", "x-down");
    assert_eq!(
        metrics.serve_failures("projector-account", "x-down"),
        1,
        "what a bus beside the kernel measures through is the kernel's"
    );
}

/// Editions are explicit per-stream forks (decision 14.107): a command to
/// a stream not forked into its edition is refused before its handler runs
/// (`ANGZARR_REASON_EDITION_NOT_FORKED`, FAILED_PRECONDITION; C-0633), the
/// framework's key, never a typed refusal, and nothing is written.
/// angzarr-embedded creates no edition.
#[test]
fn a_command_to_an_edition_not_forked_is_refused_and_writes_nothing() {
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    let stream = cover_in("account", 1, "what-if");
    let open = command(stream.clone(), AccountCmd::Open.to_any());
    let failure = kernel
        .handle::<Account, _>(&store, open, &at(30))
        .ready()
        .err()
        .unwrap();
    let Failure::Kernel(KernelError::Router(coded)) = &failure else {
        panic!("refused before its handler: {failure:?}")
    };
    assert_eq!(coded.key, "ANGZARR_REASON_EDITION_NOT_FORKED");
    assert_eq!(
        coded.code,
        crate::angzarr_router::error::Code::FailedPrecondition
    );
    // The stream alone: its edition is the other arg (C-0633), as the store's
    // own refusal of the write names it.
    assert_eq!(
        coded.args.get("stream").map(String::as_str),
        Some("account/0a000000-0000-0000-0000-000000000001")
    );
    assert_eq!(
        coded.args.get("edition").map(String::as_str),
        Some("what-if")
    );
    assert_eq!(failure.recovery(), Recovery::Business);
    assert_eq!(streams(&store), [], "nothing written");
    assert!(
        log.lines().is_empty(),
        "the caller's: nothing dead-lettered"
    );
}

/// An input to a stream whose edition has ended (its EditionEnded
/// written) is answered FAILED_PRECONDITION `ANGZARR_REASON_EDITION_ENDED`,
/// naming the stream and the edition, before business code (C-1066; the
/// owner's ruling Q4, checked per stream): nothing is written, and not the
/// store's own write refusal after the handler ran.
#[test]
fn an_input_to_an_ended_edition_is_refused_before_its_handler() {
    use angzarr_ports::Editions as _;
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 10);
    let stream = cover_in("account", 1, "what-if");
    crate::toys::fork(&store, &stream);
    store
        .end_edition("what-if", &crate::v1::EventMeta::default())
        .ready()
        .expect("ended");
    let before = pages(&store, &stream).len();
    let failure = Kernel::new(Settings::new(registry.clone()))
        .handle::<Account, _>(
            &store,
            command(stream.clone(), AccountCmd::Deposit(5).to_any()),
            &at(30),
        )
        .ready()
        .expect_err("refused");
    let Failure::Kernel(KernelError::Router(coded)) = &failure else {
        panic!("refused before its handler: {failure:?}")
    };
    assert_eq!(coded.key, "ANGZARR_REASON_EDITION_ENDED");
    assert_eq!(
        coded.code,
        crate::angzarr_router::error::Code::FailedPrecondition
    );
    // The stream alone: its edition is the other arg (C-0633), as the store's
    // own refusal of the write names it.
    assert_eq!(
        coded.args.get("stream").map(String::as_str),
        Some("account/0a000000-0000-0000-0000-000000000001")
    );
    assert_eq!(
        coded.args.get("edition").map(String::as_str),
        Some("what-if")
    );
    assert_eq!(pages(&store, &stream).len(), before, "nothing written");
}

/// Once forked, an edition stream takes commands, on its own timeline.
#[test]
fn a_command_to_a_forked_edition_is_decided_there() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 10);
    let stream = cover_in("account", 1, "what-if");
    crate::toys::fork(&store, &stream);
    let handled = crate::toys::handle::<Account>(
        &store,
        &registry,
        command(stream.clone(), AccountCmd::Deposit(5).to_any()),
        &at(30),
    )
    .expect("forked: decided");
    assert_eq!(accepted(handled).books()[0].cover, Some(stream));
    assert_eq!(
        slice(&store, &cover("account", 1)).next_sequence,
        2,
        "main untouched"
    );
}

/// An edition's run of a policy starts at its fork (decision 14.107): the
/// events below the fork are main's, settled on main, and handed to the
/// edition's policies as the edition's own they would re-send, inside the
/// edition, what main had already sent for them.
#[test]
fn an_editions_policy_starts_at_its_fork_not_at_mains_earlier_events() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 10);
    let account = cover_in("account", 1, "what-if");
    crate::toys::fork(&store, &account);
    let ledger = crate::policy::cover_in("ledger", &account, &ledger_root());
    crate::toys::fork(&store, &ledger);
    let log = Arc::new(MemoryDeadLetters::new());
    crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .handle::<Account, _>(
        &store,
        command(account, AccountCmd::Deposit(5).to_any()),
        &at(30),
    )
    .ready()
    .expect("the edition's deposit is decided");
    let recorded: Vec<i64> = pages(&store, &ledger)
        .iter()
        .filter_map(crate::angzarr_router::page_event)
        .map(|event| {
            <ledger::Recorded as crate::Payload>::from_any(event)
                .unwrap()
                .cents
        })
        .collect();
    assert_eq!(
        recorded,
        [5],
        "only the edition's own deposit reaches the edition's ledger"
    );
}

/// How many stored v0 `Credited` events [`counted_credited`] has upcast.
static CREDITED_UPCAST: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// The account's rule bringing a v0 `Credited` to a `Deposited`, counted.
fn counted_credited(
    credited: crate::toys::account::v0::Credited,
) -> Result<crate::toys::account::Deposited, coded_diagnostic::Report> {
    CREDITED_UPCAST.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    Ok(crate::toys::account::Deposited {
        cents: credited.euros * 100,
    })
}

/// An edition's policies settle from its fork, and only the events a
/// policy is handed are upcast: main's events below the fork, read with
/// the edition's stream, are no policy's (decision 14.107) and never sent
/// to the upcaster. Here main holds a stored v0 `Credited` below the
/// edition's fork, and `bookkeeping` settles the edition from 0. Guards an
/// upcast per page no policy is owed: a sidecar's round trip each, and its
/// failure failing a settle that needed none of them (review r3 F12).
#[test]
fn an_editions_settle_upcasts_only_the_events_a_policy_is_handed() {
    use crate::v1::{command_cause, ClientCause, CommandCause, EventPage};
    let plain = Arc::new(crate::toys::registry_with_upcasters());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 10);
    let main = cover("account", 1);
    let credited = crate::pack(&crate::toys::account::v0::Credited { euros: 2 });
    let stored = EventPage {
        body: Some(crate::v1::event_page::Body::Event(credited)),
        meta: Some(EventMeta {
            causation: Some(Causation::Command(CommandCause {
                command_id: Some(crate::toys::command_id(77)),
                provenance: Some(command_cause::Provenance::Client(ClientCause {})),
            })),
            correlation_id: Some(crate::toys::command_id(77)),
            recorded_at: Some(crate::toys::instant(12)),
            rules_version: "v2".to_string(),
        }),
        sequence: Some(Sequence::at(2)),
    };
    let write = crate::Write::append("account", sref(&main), 2, std::slice::from_ref(&stored));
    store.write(write).ready().unwrap();
    let account = cover_in("account", 1, "what-if");
    crate::toys::fork(&store, &account);
    let ledger = crate::policy::cover_in("ledger", &account, &ledger_root());
    crate::toys::fork(&store, &ledger);
    let deposit = command(account, AccountCmd::Deposit(5).to_any());
    crate::toys::handle::<Account>(&store, &plain, deposit, &at(30)).expect("decided");

    let mut registry = crate::Registry::new();
    let upcaster = crate::Upcaster::new("account-upcaster", "account")
        .rule::<crate::toys::account::v0::Credited, crate::toys::account::Deposited>(
        counted_credited,
    );
    crate::toys::register::<Account>(&mut registry, upcaster).unwrap();
    let ledger_upcaster = crate::Upcaster::new("ledger-upcaster", "ledger");
    crate::toys::register::<Ledger>(&mut registry, ledger_upcaster).unwrap();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    crate::toys::caught_up(&store, &registry, &main);
    let before = CREDITED_UPCAST.load(std::sync::atomic::Ordering::SeqCst);
    let caught = triggered(
        &Kernel::new(Settings::new(registry.clone())),
        &store,
        "bookkeeping",
        &at(40),
    );
    assert!(!caught.is_empty(), "the edition's stream is owed");
    let upcast = CREDITED_UPCAST.load(std::sync::atomic::Ordering::SeqCst) - before;
    assert_eq!(upcast, 0, "main's events below the fork are no policy's");
    let recorded: Vec<i64> = (pages(&store, &ledger).iter())
        .filter_map(crate::angzarr_router::page_event)
        .map(|event| {
            let recorded = <ledger::Recorded as crate::Payload>::from_any(event);
            recorded.unwrap().cents
        })
        .collect();
    assert_eq!(recorded, [5], "the edition's own deposit, as before");
}

#[test]
fn a_policys_target_is_in_its_sources_edition() {
    let target =
        crate::policy::cover_in("ledger", &cover_in("account", 1, "what-if"), &ledger_root());
    assert_eq!(
        target.edition.as_deref(),
        Some("what-if"),
        "a policy never crosses timelines"
    );
}

/// A hand-written policy translates nothing by default (decision 14.89):
/// its refusal callback answers ANGZARR_REASON_NO_REFUSAL_HANDLER, a bug,
/// naming the refused command's type; there is no pass-through.
#[test]
fn a_hand_written_policy_translates_no_refusal() {
    let refused_command = command(
        ledger_cover(),
        crate::pack(&ledger::Record {
            source_sequence: 2,
            cents: 1,
        }),
    );
    let refused = crate::Refused::new(
        refused_command,
        crate::pack(&crate::toys::ToyRefusal {
            code: "toy-ledger-too-large".to_string(),
        }),
        event_ref(cover("account", 1), 2),
        EventMeta::default(),
    );
    let answer = crate::Policy::on_refused(&Bookkeeping, &refused);
    assert_eq!(answer, Err(crate::no_refusal_handler(&refused)));
}

#[test]
fn a_book_for_another_aggregate_is_refused() {
    let registry = Arc::new(registry());
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    let failure = kernel
        .handle::<Ledger, _>(
            &store,
            command(cover("account", 1), AccountCmd::Open.to_any()),
            &at(30),
        )
        .ready()
        .err()
        .unwrap();
    assert_eq!(
        failure,
        Failure::Kernel(KernelError::WrongAggregate {
            stream: Box::new(cover("account", 1)),
            expected: "ledger"
        })
    );
}

/// Each step loads what every step before it committed: the second
/// deposit's ledger step finds the first's record. What a call answers is
/// its own commit, the stream it was sent to; what its reactions committed
/// is the store's (each step answers its own stream only).
#[test]
fn each_step_loads_what_the_steps_before_it_committed() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready()
        .unwrap();
    let handled = kernel
        .handle::<Account, _>(&store, deposit(4, 5), &at(31))
        .ready()
        .unwrap();
    let crate::Handled::Applied(recorded) = accepted(handled) else {
        panic!("applied");
    };
    assert_eq!(
        recorded
            .books()
            .iter()
            .map(|b| (b.cover.clone().unwrap(), b.pages.len(), b.head()))
            .collect::<Vec<_>>(),
        [(cover("account", 1), 1, 4)],
        "the call's own stream"
    );
    let ledger = pages(&store, &ledger_cover());
    assert_eq!(ledger.len(), 2, "each deposit's record");
    assert_eq!(
        ledger[1].plain_sequence(),
        1,
        "after the first deposit's record"
    );
    assert!(recorded
        .events::<Ledger>(&ledger_cover(), &registry)
        .unwrap()
        .is_empty());
    assert!(recorded
        .events::<Ledger>(&cover("account", 1), &registry)
        .is_err());
    assert!(recorded
        .events::<Account>(&cover("account", 9), &registry)
        .unwrap()
        .is_empty());
}

/// Every deposit's amount, projected after commit: the projector port,
/// each book's account events decoded by type.
#[derive(Clone)]
struct Deposits(std::sync::Arc<std::sync::Mutex<Vec<i64>>>, &'static str);

impl Default for Deposits {
    fn default() -> Self {
        Deposits::named("deposits")
    }
}

impl Deposits {
    fn named(name: &'static str) -> Self {
        Deposits(std::sync::Arc::default(), name)
    }

    fn seen(&self) -> Vec<i64> {
        self.0.lock().unwrap().clone()
    }
}

impl angzarr_router::cpb::ProjectorService for Deposits {
    fn project<'a>(
        &'a self,
        request: &'a angzarr_router::cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<
        'a,
        Result<angzarr_router::cpb::ProjectResponse, angzarr_router::error::CodedError>,
    > {
        Box::pin(async move {
            for page in request.events.iter().flat_map(|events| &events.pages) {
                let any = angzarr_router::page_event(page)
                    .cloned()
                    .unwrap_or_default();
                if let Ok(crate::toys::AccountEvent::Deposited(cents)) =
                    crate::toys::AccountEvent::from_any(&any)
                {
                    self.0.lock().unwrap().push(cents);
                }
            }
            Ok(angzarr_router::cpb::ProjectResponse::default())
        })
    }
}

impl crate::toys::Named for Deposits {
    fn name(&self) -> &str {
        self.1
    }
}

/// A failing policy step is the bus's report, never the call's answer, and
/// the command's events are committed, so every projector must still fold
/// them: a write is never left unannounced because a reaction failed.
#[test]
fn a_failing_policy_step_still_hands_the_committed_events_to_the_projectors() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let deposits = Deposits::default();
    registry
        .handler_projector(&["account"], deposits.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));

    kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), &at(30))
        .ready()
        .expect("the call's own decision");
    let failed = crate::toys::one_failure(&reports, "bookkeeping");
    assert_eq!(failed.stream, cover("account", 1), "the policy's failure");
    assert_eq!(
        deposits.seen(),
        [LEDGER_LIMIT + 1],
        "the committed deposit reached the projector"
    );
}

/// A projector that panics on every book.
struct Panicking;

impl angzarr_router::cpb::ProjectorService for Panicking {
    fn project<'a>(
        &'a self,
        _: &'a angzarr_router::cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<
        'a,
        Result<angzarr_router::cpb::ProjectResponse, angzarr_router::error::CodedError>,
    > {
        Box::pin(async move { panic!("the view is corrupt") })
    }
}

impl crate::toys::Named for Panicking {
    fn name(&self) -> &str {
        "boom"
    }
}

/// A projector that panics is a bug of that projector alone: the bus
/// reports its failure, its panic as its cause, a dead letter is kept for
/// its events, and the projectors registered after it still fold the
/// commit. The call is answered its own decision.
#[test]
fn a_panicking_projector_is_reported_and_the_projectors_after_it_still_run() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    let deposits = Deposits::default();
    registry.handler_projector(&["account"], Panicking).unwrap();
    registry
        .handler_projector(&["account"], deposits.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));

    kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready()
        .expect("the call's own decision");
    let failed = reports.failed();
    assert_eq!(failed.len(), 1, "only the panicking projector failed");
    assert_eq!(failed[0].subscription, "boom");
    assert!(
        failed[0]
            .cause
            .to_string()
            .contains("angzarr-embedded-projector-panicked"),
        "{failed:?}"
    );
    assert_eq!(deposits.seen(), [25], "the projector after it ran");
    let letter = crate::toys::one_letter(log.letters());
    assert_eq!(
        letter.source_component_kind,
        crate::v1::ComponentKind::Projector as i32
    );
    assert_eq!(letter.retry_count, 0, "a bug, never retried");
}

/// A projector that counts the tombstones it is handed.
#[cfg(feature = "purge")]
#[derive(Clone, Default)]
struct Tombstones(std::sync::Arc<std::sync::Mutex<Vec<(u64, u64)>>>);

#[cfg(feature = "purge")]
impl angzarr_router::cpb::ProjectorService for Tombstones {
    fn project<'a>(
        &'a self,
        request: &'a angzarr_router::cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<
        'a,
        Result<angzarr_router::cpb::ProjectResponse, angzarr_router::error::CodedError>,
    > {
        Box::pin(async move {
            if let Some(book) = &request.events {
                for page in book
                    .pages
                    .iter()
                    .filter(|p| angzarr_ports::tombstone::is(p))
                {
                    self.0
                        .lock()
                        .unwrap()
                        .push((page.plain_sequence(), book.head()));
                }
            }
            Ok(angzarr_router::cpb::ProjectResponse::default())
        })
    }
}

impl crate::toys::Named for Tombstones {
    fn name(&self) -> &str {
        "tombstones"
    }
}

/// A purge made through the kernel reaches every inline projector, as a
/// commit does: its tombstone is a committed book, so a read model that
/// folds inline forgets what was purged without waiting for a catch-up.
#[cfg(feature = "purge")]
#[test]
fn a_purge_through_the_kernel_hands_its_tombstone_to_the_projectors() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    let seen = Tombstones::default();
    registry
        .handler_projector(&["account"], seen.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 5);

    let removed = kernel
        .purge(&store, crate::toys::sref(&cover("account", 1)), 2, &at(40))
        .ready()
        .unwrap();
    assert_eq!(removed, 2, "the account's two events");
    assert_eq!(seen.0.lock().unwrap().clone(), [(2, 3)], "announced once");
    let stored = pages(&store, &cover("account", 1));
    assert!(angzarr_ports::tombstone::is(stored.last().unwrap()));
}

/// A purge that removes nothing appends no tombstone, so there is nothing
/// to announce; a purge refused as stale changes nothing and announces
/// nothing, and is the call's failure.
#[cfg(feature = "purge")]
#[test]
fn a_purge_that_changes_nothing_announces_nothing() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    let seen = Tombstones::default();
    registry
        .handler_projector(&["account"], seen.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::Driven::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 5);

    let stale = kernel
        .purge(&store, crate::toys::sref(&cover("account", 1)), 1, &at(40))
        .ready()
        .err()
        .unwrap();
    assert!(
        matches!(stale, Failure::Kernel(KernelError::Store(_))),
        "{stale:?}"
    );
    assert_eq!(seen.0.lock().unwrap().len(), 0);

    kernel
        .purge(&store, crate::toys::sref(&cover("account", 1)), 2, &at(41))
        .ready()
        .unwrap();
    let again = kernel
        .purge(&store, crate::toys::sref(&cover("account", 1)), 3, &at(42))
        .ready()
        .unwrap();
    assert_eq!(again, 0, "nothing after the tombstone");
    assert_eq!(seen.0.lock().unwrap().len(), 1, "no second tombstone");
}

/// Projectors run inline on what each step committed, of their sources'
/// streams only: the command's events, not the ledger's the policy wrote.
/// What the call recorded is typed only when asked, from its pages.
#[test]
fn projectors_run_after_commit_over_their_sources_streams() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let deposits = Deposits::default();
    registry
        .handler_projector(&["account"], deposits.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready()
        .unwrap();
    assert_eq!(
        deposits.seen(),
        [25],
        "only the new events, only the account's"
    );

    let crate::Handled::Applied(recorded) = accepted(handled) else {
        panic!("applied");
    };
    let account = recorded
        .events::<Account>(&cover("account", 1), &registry)
        .unwrap();
    assert_eq!(account.len(), 1, "the deposit the call recorded");
    assert_eq!(
        pages(&store, &ledger_cover()).len(),
        1,
        "the policy's step, the store's"
    );
    assert_eq!(
        recorded
            .events::<Ledger>(&cover("account", 1), &registry)
            .err(),
        Some(KernelError::Replay(crate::ReplayError::WrongAggregate {
            found: "account".to_string(),
            expected: "ledger"
        }))
    );
    assert_eq!(
        recorded
            .events::<Ledger>(&cover("ledger", 9), &registry)
            .unwrap(),
        [],
        "a stream the call did not touch: nothing recorded"
    );
}

#[test]
fn a_duplicate_runs_no_projector_and_commits_nothing() {
    let mut registry = registry();
    let deposits = Deposits::default();
    registry
        .handler_projector(&["account"], deposits.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &Arc::new(crate::toys::registry()), 1, 0);
    let open = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    let handled = kernel
        .handle::<Account, _>(&store, open, &at(30))
        .ready()
        .unwrap();
    assert!(matches!(accepted(handled), crate::Handled::Duplicate(..)));
    assert!(deposits.seen().is_empty());
}

/// The handler's future is `Send` over a store whose futures are, so a
/// server spawns it on a multi-threaded runtime.
#[test]
fn handle_is_a_send_future_over_a_send_store() {
    fn send<T: Send>(t: T) -> T {
        t
    }
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    let handled = send(kernel.handle::<Account, _>(&store, deposit(3, 25), &at(30)))
        .ready()
        .unwrap();
    assert_eq!(accepted(handled).books().len(), 1, "the call's own");
    assert_eq!(pages(&store, &ledger_cover()).len(), 3, "its reactions'");
    let resumed = send(kernel.resume(&store, &at(31))).ready().unwrap();
    assert!(resumed.books().is_empty(), "nothing owed");
}

/// The account stream as stored.
fn account_stream(store: &MemoryStore, registry: &crate::Registry) -> crate::Stream<Account> {
    let pages = pages(store, &cover("account", 1));
    crate::Stream::replay(cover("account", 1), &pages, registry)
        .ready()
        .unwrap()
}

/// Account deposits → the ledger, and nothing else: a policy that targets
/// from the event, so the ledger is owed only some of the account's events.
struct DepositsOnly;

impl crate::Policy for DepositsOnly {
    type Sources = Account;
    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        let event = event.any();
        let Ok(crate::toys::AccountEvent::Deposited(cents)) =
            crate::toys::AccountEvent::from_any(event)
        else {
            return Ok(None);
        };
        let record = ledger::Record {
            source_sequence: crate::toys::trigger_sequence(ctx),
            cents,
        };
        Ok(Some(
            crate::markup::Commands::<Ledger>::none()
                .send(ledger_root(), &record)
                .into_outputs(),
        ))
    }
}

impl crate::toys::DeclaredPolicy for DepositsOnly {
    const NAME: &'static str = "deposits-only";
    const SENDS: &'static [crate::markup::TypeName] = &[
        crate::markup::TypeName::of::<crate::toys::ledger::Record>(),
        crate::markup::TypeName::of::<crate::toys::account::fact::PaymentReceived>(),
    ];
}

/// A policy's error is a bug its step cannot run past: the step is
/// dead-lettered with the error's code as its reason and its args, never
/// its English, the call fails downstream with it as
/// [`StepError::PolicyFailed`], a defect (not a business rejection), and
/// under SKIP the policy's position moves past the trigger, as for a
/// refused command's step, so nothing runs it again. The command's commit
/// stands, and the next event is handled as usual.
#[test]
fn a_policys_error_dead_letters_its_step_and_moves_its_position_past_it() {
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
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let before = slice(&store, &cover("account", 1)).next_sequence;

    kernel
        .handle::<Account, _>(&store, deposit(3, 13), &at(30))
        .ready()
        .expect("the policy's error is the bus's report, not the call's answer");
    let failed = crate::toys::one_failure(&reports, "unlucky");
    // As the wire carries a handler's bug: the router's key, the policy's
    // own code and args its cause.
    assert_eq!(
        failed.cause.to_string(),
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR cause=toy-unlucky-deposit cause.cents=13"
    );
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "a defect, alertable, not a business refusal"
    );
    assert_eq!(failed.outcome, angzarr_bus::Outcome::Passed, "under SKIP");
    assert_eq!(
        slice(&store, &cover("account", 1)).next_sequence,
        before + 1,
        "the command's deposit committed, and stays"
    );
    assert_eq!(pages(&store, &ledger_cover()), [], "the step sent nothing");
    let lines = log.lines();
    assert_eq!(lines.len(), 1, "the failed step, dead-lettered: {lines:?}");
    assert!(lines[0].starts_with(crate::DEAD_LETTER_PREFIX));
    assert!(
        lines[0].contains("unlucky: ANGZARR_REASON_UNHANDLED_HANDLER_ERROR cause=toy-unlucky-deposit cause.cents=13"),
        "the policy, its bug's key, its error's code as the cause, and its args: {}",
        lines[0]
    );
    // A policy's error is a handler's bug, keyed as the router keys one;
    // the trigger is the payload, processing_failed, never retried, not
    // transient (decision 14.48).
    let letter = crate::toys::one_letter(log.letters());
    let reason = crate::toys::reason(
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
        &[("cause", "toy-unlucky-deposit"), ("cause.cents", "13")],
    );
    crate::toys::assert_letter(&letter, crate::v1::ComponentKind::Policy, &reason, 0);
    assert!(
        matches!(
            &letter.payload,
            Some(crate::v1::angzarr_dead_letter::Payload::RejectedEvents(book))
                if book.cover == Some(cover("account", 1))
        ),
        "{letter:?}"
    );
    assert!(
        !lines[0].contains("cannot happen"),
        "no English: {}",
        lines[0]
    );
    assert_eq!(
        position(&store, "unlucky", &cover("account", 1)),
        before + 1,
        "past the trigger it failed on"
    );

    kernel
        .handle::<Account, _>(&store, deposit(4, 5), &at(31))
        .ready()
        .expect("the next event is handled as usual");
    let book = crate::v1::EventBook {
        pages: pages(&store, &ledger_cover()),
        ..Default::default()
    };
    assert_eq!(
        payloads::<ledger::Recorded>(&[book])
            .iter()
            .map(|r| (r.source_sequence, r.cents))
            .collect::<Vec<_>>(),
        [(before + 1, 5)],
        "the next deposit, and only it"
    );
    assert_eq!(
        position(&store, "unlucky", &cover("account", 1)),
        before + 2
    );
    assert_eq!(log.lines().len(), 1, "nothing more dead-lettered");
}

/// What a kernel does with an event handler's failure unless told
/// otherwise (decision 14.163): it parks the stream, PARK, and halts the
/// handler past 100 parked streams; the application's setting is every
/// handler's but one given its own. Guards a default that halts or
/// skips, and one handler's setting leaking to another.
#[test]
fn a_kernel_parks_a_handlers_failure_by_default() {
    let registry = Arc::new(registry());
    let log = Arc::new(MemoryDeadLetters::new());
    let park = crate::FailureSetting::default();
    assert_eq!(park.mode, OnHandlerFailure::Park);
    assert_eq!(park.park_bound.get(), 100);
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    assert_eq!(kernel.failure_setting("unlucky"), park);
    let skip = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).on_handler_failure(OnHandlerFailure::Skip),
    ));
    assert_eq!(skip.failure_setting("unlucky").mode, OnHandlerFailure::Skip);
    let halt = crate::FailureSetting {
        mode: OnHandlerFailure::Halt,
        park_bound: std::num::NonZeroU32::new(3).unwrap(),
    };
    let own = crate::HandlerFailures::new().component("unlucky", halt);
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .on_handler_failure(OnHandlerFailure::Skip)
            .handler_failures(own.clone()),
    ));
    assert_eq!(kernel.failure_setting("unlucky"), halt);
    assert_eq!(kernel.failure_setting("other").mode, OnHandlerFailure::Skip);
}

/// Under [`OnHandlerFailure::Park`], a policy's error is still dead-lettered
/// and reported as the policy's bug, INTERNAL, but the policy's
/// position stays at the trigger and its letter parks the stream
/// (decision 14.163): a resume hands the parked trigger nothing again, no
/// second run and no second letter, until an operator clears the letter.
#[test]
fn under_park_a_policys_error_parks_its_stream() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Park),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let held = position(&store, "unlucky", &cover("account", 1));

    kernel
        .handle::<Account, _>(&store, deposit(3, 13), &at(30))
        .ready()
        .expect("the policy's error is the bus's report, not the call's answer");
    let failed = crate::toys::one_failure(&reports, "unlucky");
    assert_eq!(
        (failed.status, failed.outcome),
        (
            Some(angzarr_proto::google::rpc::Code::Internal),
            angzarr_bus::Outcome::Held
        ),
        "the policy's bug, its stream parked: {failed:?}"
    );
    assert_eq!(log.lines().len(), 1, "dead-lettered: {:?}", log.lines());
    assert_eq!(
        position(&store, "unlucky", &cover("account", 1)),
        held,
        "the position stays"
    );

    let resumed = kernel.resume(&store, &at(31)).ready();
    assert!(resumed.is_ok(), "parked, not run: {:?}", resumed.err());
    assert_eq!(log.lines().len(), 1, "never dead-lettered again");
    assert_eq!(
        position(&store, "unlucky", &cover("account", 1)),
        held,
        "still parked"
    );
}

/// Account `n`'s deposit of `cents` (command id 3, after its opening's).
fn deposit_to(n: u128, cents: i64) -> CommandBook {
    command(cover("account", n), AccountCmd::Deposit(cents).to_any()).id(3)
}

/// Accounts 1 to 3 opened and [`Unlucky`] caught up on each, on a kernel
/// doing `setting` with a park bound of `bound`; accounts 1 and 2 then
/// handed an unlucky deposit each (each the policy's failure where it
/// runs), and account 3 a lucky one. Whether the policy ran on account
/// 3's (its ledger record written, its position past it), and the letters.
fn after_two_parked(setting: OnHandlerFailure, bound: u32) -> (bool, Arc<MemoryDeadLetters>) {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(setting)
            .park_bound(std::num::NonZeroU32::new(bound).unwrap()),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    for n in 1..=3 {
        opened(&store, &plain, n, 0);
        crate::toys::caught_up(&store, &registry, &cover("account", n));
    }
    let lucky_at = position(&store, "unlucky", &cover("account", 3));
    let first = kernel
        .handle::<Account, _>(&store, deposit_to(1, 13), &at(30))
        .ready();
    assert!(first.is_ok(), "the call's own decision: {first:?}");
    assert_eq!(
        crate::toys::one_failure(&reports, "unlucky").stream,
        cover("account", 1),
        "account 1: the policy's failure"
    );
    // Account 2's fails too, unless its handler is halted already.
    let _second = kernel
        .handle::<Account, _>(&store, deposit_to(2, 13), &at(30))
        .ready();
    let _lucky = kernel
        .handle::<Account, _>(&store, deposit_to(3, 5), &at(31))
        .ready();
    let ran = position(&store, "unlucky", &cover("account", 3)) > lucky_at;
    assert_eq!(
        ran,
        !pages(&store, &ledger_cover()).is_empty(),
        "its record written exactly when it ran"
    );
    (ran, log)
}

/// Decision 14.163: under PARK a handler's failure holds only its stream,
/// so a handler with parked streams within its park bound still handles
/// every other stream. Guards a park that stops the whole handler.
#[test]
fn under_park_within_its_bound_a_handler_runs_its_other_streams() {
    let (ran, log) = after_two_parked(OnHandlerFailure::Park, 2);
    assert!(ran, "two parked streams, a bound of two: still running");
    assert_eq!(log.letters().len(), 2, "one letter per parked stream");
}

/// Decision 14.163: under PARK a handler whose parked streams exceed its
/// park bound HALTs: it handles no stream, including one that never
/// failed. Guards the bound never reached, a bad deploy parking every
/// stream one by one.
#[test]
fn under_park_past_its_bound_a_handler_halts_on_every_stream() {
    let (ran, log) = after_two_parked(OnHandlerFailure::Park, 1);
    assert!(!ran, "two parked streams past a bound of one: halted");
    assert_eq!(log.letters().len(), 2, "the halt letters nothing more");
}

/// Decision 14.163: under HALT a handler's first failure halts it: the
/// first stream is parked, and the handler handles no stream after it,
/// whatever the park bound. Guards HALT taken as PARK.
#[test]
fn under_halt_a_handlers_first_failure_stops_it_on_every_stream() {
    let (ran, log) = after_two_parked(OnHandlerFailure::Halt, 100);
    assert!(!ran, "halted at its first failure");
    assert_eq!(
        log.letters().len(),
        1,
        "the second stream's failure is never reached: {:?}",
        log.lines()
    );
}

/// Decision 14.163: under SKIP a handler's failure moves it past its
/// trigger, so no failure, however many, stops it. Guards SKIP counting
/// toward a halt.
#[test]
fn under_skip_no_failure_stops_a_handler() {
    let (ran, log) = after_two_parked(OnHandlerFailure::Skip, 1);
    assert!(ran, "never halted");
    assert_eq!(log.letters().len(), 2);
}

/// Decision 14.163, SKIP (C-1157): a call whose policy, behind the
/// stream's head (registered after its history), first catches up on an
/// earlier event, fails on it and is moved past it, reacts to the call's
/// own event in that same call: the stream goes on. Guards the committed
/// event left owed behind a passed catch-up, handed only by the stream's
/// next commit or a resume (the shape an inline projector had).
#[test]
fn under_skip_a_call_reacts_to_its_own_event_after_a_passed_catch_up() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(crate::toys::no_retries())
            .on_handler_failure(OnHandlerFailure::Skip),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    // Opened (0) and an unlucky deposit (1), the policy never handed them.
    opened(&store, &plain, 1, 13);
    assert_eq!(position(&store, "unlucky", &cover("account", 1)), 0);
    let failed = kernel
        .handle::<Account, _>(&store, deposit(3, 5), &at(30))
        .ready();
    assert!(failed.is_ok(), "the call's own decision: {failed:?}");
    let reported = crate::toys::one_failure(&reports, "unlucky");
    assert_eq!(
        (reported.sequence, reported.outcome),
        (Some(1), angzarr_bus::Outcome::Passed),
        "the catch-up's failure, reported and passed"
    );
    assert_eq!(log.letters().len(), 1, "the unlucky deposit, lettered");
    let recorded: Vec<u64> = (pages(&store, &ledger_cover()).iter())
        .filter_map(crate::angzarr_router::page_event)
        .map(|event| {
            <crate::toys::ledger::Recorded as crate::Payload>::from_any(event)
                .unwrap()
                .source_sequence
        })
        .collect();
    assert_eq!(recorded, [2], "the call's own deposit, reacted to");
    assert_eq!(position(&store, "unlucky", &cover("account", 1)), 3);
}

/// Every letter `store` keeps about `stream` deleted through `kernel`'s
/// DLQ admin, as an operator deletes it (decision 14.168: the position
/// moved past its event, its park mark gone, its handler's halt read from
/// the marks left and, lifted, the handler caught up).
fn delete_letters(kernel: &Kernel, store: &MemoryStore, stream: &crate::v1::Cover) {
    let kept = crate::DeadLetterStore::kept_letters(store, None, usize::MAX).ready();
    for letter in kept.unwrap() {
        if &letter.letter.stream != stream {
            continue;
        }
        let deleted = kernel.delete_dead_letter(store, letter.id, &at(40)).ready();
        assert_eq!(deleted.unwrap(), crate::toys::removed());
    }
}

/// Decision 14.176 (C-1162): a halt is read from the parked streams and
/// nothing else, so it lifts the moment a release brings them back within
/// the bound. Under PARK with a bound of one, two parked streams halt the
/// policy; one letter deleted lifts it at once, the release catching it
/// up on every stream it is behind on (a third account's deposit dropped
/// while it was halted is handed), the other stream still parked by its
/// letter. Guards the hysteresis that kept a handler halted until no
/// stream was parked.
#[test]
fn a_halt_lifts_once_the_parked_streams_are_back_within_the_bound() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let bound = std::num::NonZeroU32::new(1).unwrap();
    let reports = crate::toys::Reports::new();
    let running = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Park)
            .park_bound(bound),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    for n in 1..=3 {
        opened(&store, &plain, n, 0);
        crate::toys::caught_up(&store, &registry, &cover("account", n));
    }
    for n in 1..=2 {
        let failed = (running.handle::<Account, _>(&store, deposit_to(n, 13), &at(30))).ready();
        assert!(failed.is_ok(), "the call's own decision: {failed:?}");
    }
    assert!(
        running.halted("unlucky", 2),
        "two parked past a bound of one"
    );
    let dropped_at = position(&store, "unlucky", &cover("account", 3));
    let _dropped = (running.handle::<Account, _>(&store, deposit_to(3, 5), &at(31))).ready();
    assert_eq!(
        position(&store, "unlucky", &cover("account", 3)),
        dropped_at,
        "halted: account 3's deposit dropped"
    );

    delete_letters(&running, &store, &cover("account", 1));
    assert!(
        !running.halted("unlucky", 1),
        "one parked, within the bound"
    );
    assert!(
        position(&store, "unlucky", &cover("account", 3)) > dropped_at,
        "the deposit dropped under the halt handed at its lift"
    );
    let second = cover("account", 2);
    let parked = crate::DeadLetterStore::park_mark(&store, "unlucky", sref(&second));
    assert_eq!(parked.ready().unwrap().len(), 1, "account 2 still parked");
}

/// Decision 14.176 (C-1206, C-1207): one halt rule, running and at a
/// restart. Over the same park marks a running kernel, which saw the
/// failures and the release, and a fresh one, a restart, stop the same
/// delivery: both halted with two streams parked past a bound of one,
/// both running with one. Guards a halt kept in a running runtime's
/// memory, which a restart cannot keep, so the two disagree.
#[test]
fn a_restart_and_a_running_runtime_agree_on_a_halt() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let bound = std::num::NonZeroU32::new(1).unwrap();
    let kernel = || {
        crate::Driven::serving(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_handler_failure(OnHandlerFailure::Park)
                .park_bound(bound),
        ))
    };
    let running = kernel();
    let store = MemoryStore::new();
    for n in 1..=3 {
        opened(&store, &plain, n, 0);
        crate::toys::caught_up(&store, &registry, &cover("account", n));
    }
    for n in 1..=2 {
        let failed = (running.handle::<Account, _>(&store, deposit_to(n, 13), &at(30))).ready();
        assert!(failed.is_ok(), "the call's own decision: {failed:?}");
    }
    let third = cover("account", 3);
    let at3 = position(&store, "unlucky", &third);
    let stops = |kernel: &crate::Driven<'_>| {
        (kernel.stopped(&store, "unlucky", &third, at3))
            .ready()
            .unwrap()
    };
    assert_eq!(
        (stops(&running), stops(&kernel())),
        (true, true),
        "two parked"
    );

    let first = cover("account", 1);
    let kept = crate::DeadLetterStore::dead_letters(&store, sref(&first));
    let kept = kept.ready().unwrap();
    let keys: Vec<_> = kept.iter().map(|l| l.key().unwrap()).collect();
    let removed = crate::DeadLetterStore::remove_dead_letters(&store, &keys).ready();
    assert_eq!(removed, Ok(1));
    assert_eq!(
        (stops(&running), stops(&kernel())),
        (false, false),
        "one parked, within the bound: running and restarted alike"
    );
}

/// Decision 14.163, SKIP: a handler's own failure "leaves its stream
/// flowing at once" (handler_failure.feature, C-1157): one call handing a
/// policy several owed events of a stream, the one it fails on is
/// dead-lettered and passed, and the events after it are handed in the
/// same call, its letter counted in the call's answer. Guards an inline
/// run that stops at the first failure, leaving later events owed until
/// the next commit or catch-up.
#[test]
fn under_skip_one_call_hands_the_events_after_a_failure() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 13);
    crate::toys::handle::<Account>(&store, &plain, deposit_to(1, 5), &at(20)).unwrap();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Skip),
    ));
    let caught = triggered(&kernel, &store, "unlucky", &at(30));
    assert_eq!(
        (caught.len(), caught[0].outcome(), caught[0].dead_lettered),
        (1, crate::toys::CatchUpOutcome::CaughtUp, 1),
        "{caught:?}"
    );
    assert_eq!(log.letters().len(), 1, "the unlucky deposit, lettered");
    assert_eq!(
        position(&store, "unlucky", &cover("account", 1)),
        3,
        "past the failure and the deposit after it, in one call"
    );
    let ledger = crate::v1::Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    assert_eq!(pages(&store, &ledger).len(), 1, "5 recorded");
}

/// Decision 14.163: each event handler follows its own failure setting.
/// The application skips, one policy is set to HALT: its failure halts
/// it, while the application's setting would have moved it past. Guards
/// a per-handler setting ignored for the application's.
#[test]
fn a_handlers_own_setting_overrides_the_applications() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let halt = crate::FailureSetting {
        mode: OnHandlerFailure::Halt,
        park_bound: crate::DEFAULT_PARK_BOUND,
    };
    let own = crate::HandlerFailures::new().component("unlucky", halt);
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Skip)
            .handler_failures(own.clone()),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let held = position(&store, "unlucky", &cover("account", 1));
    let failed = kernel
        .handle::<Account, _>(&store, deposit(3, 13), &at(30))
        .ready();
    let failed = reported(failed, &reports, "unlucky");
    assert_eq!(
        failed.outcome,
        angzarr_bus::Outcome::Held,
        "the policy's failure"
    );
    assert_eq!(
        position(&store, "unlucky", &cover("account", 1)),
        held,
        "held under its own HALT, not moved past under the application's SKIP"
    );
    assert!(kernel.halted("unlucky", 1));
}

/// A stream parked under PARK stays parked under a kernel whose setting
/// is now SKIP: PARK is state the failure wrote, its park mark, and an
/// event of a parked stream is dropped whatever the setting (decision
/// 14.168, event-receivers.md §2 step 3), until a replay or a delete of
/// its letter releases it. Guards a park lifted by a setting's change,
/// its event handed again out from under its letter.
#[test]
fn a_stream_parked_under_park_stays_parked_under_skip() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let held = position(&store, "unlucky", &cover("account", 1));
    let reports = crate::toys::Reports::new();
    let parking = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Park),
    ))
    .told(reports.told());
    let failed = parking
        .handle::<Account, _>(&store, deposit(3, 13), &at(30))
        .ready();
    let failed = reported(failed, &reports, "unlucky");
    assert_eq!(
        failed.outcome,
        angzarr_bus::Outcome::Held,
        "the policy's failure"
    );
    assert_eq!(position(&store, "unlucky", &cover("account", 1)), held);
    let account = cover("account", 1);
    let mark = crate::DeadLetterStore::park_mark(&store, "unlucky", sref(&account));
    assert_eq!(mark.ready().unwrap().len(), 1, "parked by its letter");
    let skipping = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Skip),
    ));
    let _again = triggered(&skipping, &store, "unlucky", &at(31));
    assert_eq!(log.lines().len(), 1, "handed nothing: dropped");
    assert_eq!(
        position(&store, "unlucky", &cover("account", 1)),
        held,
        "still at the trigger"
    );
}

/// Whether a kernel halts a handler with a given number of parked streams
/// (what a host reports as HALTED): under SKIP never, under PARK past its
/// bound, under HALT at the first, each asked of a fresh kernel, the halt
/// a function of the count alone (decision 14.176). Guards the halt and the
/// readiness a host reports disagreeing at the bound.
#[test]
fn a_kernels_halt_follows_its_setting_and_bound() {
    let registry = Arc::new(registry());
    let bound = std::num::NonZeroU32::new(2).unwrap();
    let halts = |setting| -> Vec<bool> {
        (0..=3)
            .map(|parked| {
                Kernel::new(
                    Settings::new(registry.clone())
                        .on_handler_failure(setting)
                        .park_bound(bound),
                )
                .halted("unlucky", parked)
            })
            .collect()
    };
    assert_eq!(halts(OnHandlerFailure::Skip), [false; 4]);
    assert_eq!(halts(OnHandlerFailure::Park), [false, false, false, true]);
    assert_eq!(halts(OnHandlerFailure::Halt), [false, true, true, true]);
}

/// Owner's ruling, 2026-12-14: bad parsing never retries, it is always
/// dead-lettered. A generated policy whose trigger does not decode fails
/// the same on every run: under [`OnHandlerFailure::Park`] too it is
/// dead-lettered once, reported as the policy's bug with the decode
/// failure its cause, and its position moves past the trigger, so a
/// resume finds nothing owed and dead-letters nothing more.
#[test]
fn under_park_a_policys_trigger_that_does_not_decode_moves_past_it() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Undecodable).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Park),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    let account = cover("account", 1);
    crate::toys::caught_up(&store, &registry, &account);
    let held = position(&store, "undecodable", &account);

    let failure = kernel
        .handle::<Account, _>(&store, deposit(3, 5), &at(30))
        .ready();
    let failed = reported(failure, &reports, "undecodable");
    assert_eq!(
        (failed.status, failed.outcome),
        (
            Some(angzarr_proto::google::rpc::Code::Internal),
            angzarr_bus::Outcome::Passed
        ),
        "the policy's bug, moved past: {failed:?}"
    );
    let lines = log.lines();
    assert_eq!(lines.len(), 1, "dead-lettered: {lines:?}");
    assert!(
        lines[0].contains("cause=angzarr-embedded-payload-decode"),
        "the reason as recorded: {lines:?}"
    );
    assert_eq!(
        position(&store, "undecodable", &account),
        held + 1,
        "moved past the trigger"
    );
    let resumed = kernel.resume(&store, &at(31)).ready();
    assert!(resumed.is_ok(), "nothing owed: {:?}", resumed.err());
    assert_eq!(log.lines().len(), 1, "never dead-lettered again");
}

/// Under [`OnHandlerFailure::Park`], a policy's refusal answer that fails is
/// still dead-lettered as the policy's bug, and its letter, keyed by the
/// refused command's id, parks the trigger's stream all the same (decision
/// 14.168: PARK is state, never read from how a letter is keyed). The
/// policy's position moved past the trigger with its outbox write, before
/// the command was sent and refused (decision 14.118): the park mark, not
/// the position, holds the stream.
#[test]
fn under_park_a_policys_refusal_answer_error_parks_its_stream() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(UnansweringBookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Park),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let held = position(&store, "unanswering-bookkeeping", &cover("account", 1));
    let failure = kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), &at(30))
        .ready();
    let failed = reported(failure, &reports, "unanswering-bookkeeping");
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the policy's bug: {failed:?}"
    );
    assert_eq!(log.lines().len(), 1, "dead-lettered: {:?}", log.lines());
    assert_eq!(
        position(&store, "unanswering-bookkeeping", &cover("account", 1)),
        held + 1,
        "moved with the outbox write"
    );
    let account = cover("account", 1);
    let mark = crate::DeadLetterStore::park_mark(&store, "unanswering-bookkeeping", sref(&account));
    let mark = mark.ready().unwrap();
    let kept = crate::DeadLetterStore::kept_letters(&store, None, 10)
        .ready()
        .unwrap();
    assert_eq!(mark, [kept[0].id], "its letter parks the trigger's stream");
    assert!(
        matches!(kept[0].letter.at, crate::DeadLetterAt::Command(_)),
        "keyed by the refused command's id: {:?}",
        kept[0].letter.at
    );
}

#[test]
fn a_filtered_policy_reaches_its_target_only_for_the_events_it_targets() {
    let mut registry = registry();
    registry.declared_policy(DepositsOnly).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    for book in [
        command(cover("account", 1), AccountCmd::Open.to_any()).id(1),
        deposit(2, 5),
        command(cover("account", 1), AccountCmd::Withdraw(2).to_any()).id(3),
        deposit(4, 7),
    ] {
        kernel
            .handle::<Account, _>(&store, book, &at(30))
            .ready()
            .unwrap();
    }
    let book = crate::v1::EventBook {
        pages: pages(&store, &ledger_cover()),
        ..Default::default()
    };
    assert_eq!(
        payloads::<ledger::Recorded>(&[book])
            .iter()
            .map(|r| (r.source_sequence, r.cents))
            .collect::<Vec<_>>(),
        [(1, 5), (3, 7)],
        "the deposits, and only the deposits, in source order"
    );
    assert_eq!(
        position(&store, "deposits-only", &cover("account", 1)),
        4,
        "past every event, the untargeted included"
    );
}

/// A policy's command for an aggregate the kernel cannot route is the policy's
/// bug: never delivered, its triggering event dead-lettered
/// (`rejected_events`, C-0736) under
/// `ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE`, naming the command, and
/// the position past the trigger as [`OnHandlerFailure::Skip`] says
/// (bus-interface.md §6: "a malformed reaction is the policy's bug: it is
/// dead-lettered, and the position moves past the trigger
/// (`OnHandlerFailure::Skip`, the default)"). Guards a malformed output held
/// at its trigger whatever the bug setting, its step dead-lettered again by
/// every later step on the stream.
#[test]
fn a_policy_book_for_an_unregistered_target_dead_letters_its_trigger() {
    let store = unroutable_policy_command(OnHandlerFailure::Skip);
    assert_eq!(
        position(&store, "bookkeeping", &cover("account", 1)),
        1,
        "past the trigger, as the bug setting says"
    );
}

/// Under [`OnHandlerFailure::Park`] the same malformed output is dead-lettered
/// and its position stays at the trigger (bus-interface.md §6: "or stays
/// (`OnHandlerFailure::Park`)"), parked until the policy is
/// fixed. Guards PARK ignored for a malformed reaction.
#[test]
fn under_park_a_policy_book_for_an_unregistered_target_parks_its_stream() {
    let store = unroutable_policy_command(OnHandlerFailure::Park);
    assert_eq!(
        position(&store, "bookkeeping", &cover("account", 1)),
        0,
        "the position stays"
    );
}

/// Bookkeeping, its ledger unregistered, stepped on account 1's opening by
/// a kernel doing `on_bug`: the step's failure checked (the malformed
/// command, a bug, its trigger dead-lettered naming the command, nothing
/// delivered, refused whole, no output stepped), then the store.
fn unroutable_policy_command(on_bug: OnHandlerFailure) -> MemoryStore {
    let mut registry = crate::Registry::new();
    registry.declared_policy(Bookkeeping).unwrap();
    registry
        .register::<Account>(
            crate::toys::generated::<Account>(),
            crate::Upcaster::new("u", "account"),
            crate::toys::handlers::<crate::toys::Account>(),
        )
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(on_bug),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    let failure = kernel
        .handle::<Account, _>(
            &store,
            command(cover("account", 1), AccountCmd::Open.to_any()),
            &at(30),
        )
        .ready();
    let failed = reported(failure, &reports, "bookkeeping");
    let error = StepError::Kernel(KernelError::Malformed(crate::Malformed::UnknownAggregate {
        aggregate: "ledger".to_string(),
    }));
    assert_eq!(
        failed.cause.to_string(),
        coded_diagnostic::Report::of(&error).to_string()
    );
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the kernel's book: a bug"
    );
    let lines = log.lines();
    assert_eq!(lines.len(), 1);
    assert!(lines[0].starts_with(crate::DEAD_LETTER_PREFIX));
    assert!(
        lines[0]
            .contains("bookkeeping: ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE aggregate=ledger command_type=toy.ledger.cmd.v1.Record sequence=0 stream=account/"),
        "{}",
        lines[0]
    );
    let letters = log.letters();
    let Some(crate::v1::angzarr_dead_letter::Payload::RejectedEvents(trigger)) =
        &letters[0].payload
    else {
        panic!("the trigger, not the command: {:?}", letters[0].payload);
    };
    assert_eq!(trigger.cover.as_ref(), Some(&cover("account", 1)));
    assert_eq!(
        trigger
            .pages
            .iter()
            .map(|p| p.plain_sequence())
            .collect::<Vec<_>>(),
        [0]
    );
    assert_eq!(
        streams(&store),
        [cover("account", 1)],
        "the command's commit stands"
    );
    store
}

/// A policy reacts to its source's events in stream order (policies.md §1,
/// "in stream order"), so a command's chain reacts to everything its
/// policies still owe on the stream, from each one's position, before and
/// with its own events: here a policy registered after the account's
/// opening reacts to the opening's two events with the first deposit. Each
/// event once: the second deposit's chain runs one ledger step, for its
/// own event, not the first's again.
#[test]
fn a_commands_chain_reacts_to_everything_its_policies_still_owe_in_order() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    for n in [3, 4] {
        kernel
            .handle::<Account, _>(&store, deposit(n, 1), &at(30))
            .ready()
            .unwrap();
    }
    let ledger = slice(store.inner(), &ledger_cover()).pages;
    let book = crate::v1::EventBook {
        pages: ledger,
        ..Default::default()
    };
    assert_eq!(
        payloads::<ledger::Recorded>(&[book])
            .iter()
            .map(|r| r.source_sequence)
            .collect::<Vec<_>>(),
        [0, 1, 2, 3],
        "every account event, in stream order, once"
    );
    assert_eq!(
        store.landed()[2..],
        [
            Some(cover("account", 1)),
            None,
            Some(ledger_cover()),
            None,
            Some(ledger_cover()),
            None,
            Some(ledger_cover()),
            Some(cover("account", 1)),
            None,
            Some(ledger_cover()),
        ],
        "after the two opening commands: the first deposit, then the three \
         ledger steps it owes (the opening's two, its own), each after the \
         policy's own write of its position and its outbox entry; the \
         second deposit, then its one"
    );
}

#[test]
fn a_chain_on_a_stream_loaded_from_a_snapshot_records_only_its_events() {
    let mut registry = registry();
    let (one, two) = (Deposits::named("first"), Deposits::named("second"));
    registry
        .handler_projector(&["account"], one.clone())
        .unwrap()
        .handler_projector(&["account"], two.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &Arc::new(crate::toys::registry()), 1, 7);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let source = account_stream(&store, &registry);
    angzarr_ports::contract::put_snapshot(
        &store,
        sref(&cover("account", 1)),
        &source.snapshot(&registry).unwrap(),
    )
    .ready()
    .unwrap();
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready()
        .unwrap();
    let crate::Handled::Applied(recorded) = accepted(handled) else {
        panic!("applied");
    };
    let events = recorded
        .events::<Account>(&cover("account", 1), &registry)
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].sequence(), 2);
    let seen = [one.seen(), two.seen()];
    assert_eq!(seen, [vec![25], vec![25]], "both projectors ran");
}

#[test]
fn a_triggers_commands_are_indexed_in_target_order() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(TwoLedgers).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    kernel
        .handle::<Account, _>(&store, deposit(3, 5), &at(30))
        .ready()
        .unwrap();
    let trigger = event_ref(cover("account", 1), 2);
    for index in [0u8, 1] {
        let pages = pages(&store, &two_ledgers(index));
        assert_eq!(
            pages[0].meta.as_ref().unwrap().causation,
            Some(produced_cause(&trigger, "two-ledgers", u32::from(index), 1)),
            "target {index}'s command is the trigger's {index}th"
        );
    }
}

/// Reaction fan-out (the owner's addition): several policies on one source
/// aggregate, through the builder, each run for every event of that aggregate, in
/// the order they were registered (per event, every policy; per policy,
/// every target), each as its own committed step, after the command's own;
/// each policy's position in its own write, with its outbox entries,
/// before its targets' (decision 14.118).
#[test]
fn every_policy_on_a_source_runs_for_each_of_its_events_in_registration_order() {
    let mut registry = registry();
    registry.declared_policy(TwoLedgers).unwrap();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = Recording::default();
    let open = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    for (book, second) in [(open, 30), (deposit(2, 5), 31)] {
        kernel
            .handle::<Account, _>(&store, book, &at(second))
            .ready()
            .unwrap();
    }
    let per_event = [
        Some(cover("account", 1)),
        None,
        Some(two_ledgers(0)),
        Some(two_ledgers(1)),
        None,
        Some(ledger_cover()),
    ];
    assert_eq!(
        store.landed(),
        [per_event.clone(), per_event].concat(),
        "per event: the command, TwoLedgers' targets in order, then Bookkeeping's"
    );
    for target in [two_ledgers(0), two_ledgers(1), ledger_cover()] {
        let book = crate::v1::EventBook {
            pages: slice(store.inner(), &target).pages,
            ..Default::default()
        };
        assert_eq!(
            payloads::<ledger::Recorded>(&[book])
                .iter()
                .map(|r| r.source_sequence)
                .collect::<Vec<_>>(),
            [0, 1],
            "{target:?} reached for each account event"
        );
    }
}

/// A policy's position is its own (the store's owner-scoped write): its
/// targets' writes put none, and the position moves past the trigger in
/// the policy's own write, from the mark it was read at, its outputs
/// written to the outbox in it, before its targets' writes (decision
/// 14.118). A crash between them leaves the entries pending, sent when the
/// policy is next served, and the policy is never run again for that
/// trigger; targets that landed are deduplicated by the outputs' ids.
#[test]
fn a_policy_step_moves_its_position_in_its_own_write_before_its_events() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(TwoLedgers).unwrap();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(store.inner(), &registry, &cover("account", 1));
    kernel
        .handle::<Account, _>(&store, deposit(3, 5), &at(30))
        .ready()
        .unwrap();
    let writes = store.writes();
    let account = cover("account", 1);
    let [command, two, first, last, booked, bookkeeping] = &writes[writes.len() - 6..] else {
        panic!("six writes for the deposit: {writes:?}");
    };
    assert_eq!(command.wrote, Some((account.clone(), 1)));
    assert_eq!(command.positions, [], "a command's write puts no position");
    assert_eq!(first.wrote, Some((two_ledgers(0), 1)));
    assert_eq!(first.positions, [], "a target's write puts no position");
    assert_eq!(last.wrote, Some((two_ledgers(1), 1)));
    assert_eq!(last.positions, [], "a target's write puts no position");
    assert_eq!(two.wrote, None, "the policy's own write");
    assert_eq!(
        two.positions,
        [("two-ledgers".to_string(), account.clone(), 3)]
    );
    assert_eq!(bookkeeping.wrote, Some((ledger_cover(), 1)));
    assert_eq!(bookkeeping.positions, []);
    assert_eq!(booked.wrote, None, "the policy's own write");
    assert_eq!(
        booked.positions,
        [("bookkeeping".to_string(), account.clone(), 3)]
    );
    assert_eq!(position(store.inner(), "bookkeeping", &account), 3);
}

/// A step the store fails (here, the policy's write of its position and
/// its outbox) keeps every write before it, and writes nothing more: its
/// policy's position stays where the last committed step put it. The
/// account is opened with the policy registered, so the position past the
/// opening is an ordinary step's. The call is answered its own decision;
/// the store's failure is the bus's report, UNAVAILABLE, the work owed
/// (decision 14.171). A resume runs nothing of it (decision 14.166): the
/// stream's next commit catches the policy up from its position first,
/// the owed step, then the new event's.
#[test]
fn a_step_the_store_failed_is_run_when_its_stream_next_commits() {
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told());
    let store = Recording::default();
    opened(&store, &registry, 1, 0);
    let account = cover("account", 1);
    assert_eq!(
        position(store.inner(), "bookkeeping", &account),
        2,
        "the opening's own ledger steps put it"
    );
    let before = store.writes().len();
    store.fail(failing(1, Fault::Unavailable));
    let failure = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready();
    let failed = reported(failure, &reports, "bookkeeping");
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&failed.cause),
        "angzarr-ports-store-unavailable",
        "{failed:?}"
    );
    assert_eq!(
        (failed.status, failed.outcome),
        (
            Some(angzarr_proto::google::rpc::Code::Unavailable),
            angzarr_bus::Outcome::Held
        )
    );
    assert!(log.lines().is_empty(), "the store's, never dead-lettered");
    assert_eq!(
        pages(store.inner(), &account).len(),
        3,
        "the deposit stands"
    );
    assert_eq!(
        pages(store.inner(), &ledger_cover()).len(),
        2,
        "the opening's two records; the deposit's step landed nothing"
    );
    let writes = store.writes();
    assert_eq!(
        writes[before..]
            .iter()
            .map(|w| (w.wrote.clone(), w.landed))
            .collect::<Vec<_>>(),
        [(Some((account.clone(), 1)), true), (None, false)],
        "the command's write, then the policy's failed one, and nothing after it"
    );
    assert_eq!(position(store.inner(), "bookkeeping", &account), 2);

    let resumed = kernel.resume(&store, &at(31)).ready().unwrap();
    assert!(resumed.books().is_empty(), "a start runs no owed step");
    assert_eq!(position(store.inner(), "bookkeeping", &account), 2);
    (kernel
        .handle::<Account, _>(&store, deposit(4, 5), &at(32))
        .ready())
    .unwrap();
    let ledger = stored(store.inner(), &ledger_cover());
    assert_eq!(
        payloads::<ledger::Recorded>(&[ledger])[2..],
        [
            ledger::Recorded {
                source_sequence: 2,
                cents: 25
            },
            ledger::Recorded {
                source_sequence: 3,
                cents: 5
            }
        ],
        "the owed step first, then the new event's, in stream order"
    );
    assert_eq!(position(store.inner(), "bookkeeping", &account), 4);
}

/// Account events → a sweep of account 9, which holds nothing: a policy
/// whose target decides no event.
struct SweepNine;

impl crate::Policy for SweepNine {
    type Sources = Account;
    fn on_event(
        &self,
        _: &crate::markup::Received<'_>,
        _: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        let root = cover("account", 9).root.unwrap();
        Ok(Some(
            crate::markup::Commands::<Account>::none()
                .send(root, &AccountCmd::Sweep)
                .into_outputs(),
        ))
    }
}

impl crate::toys::DeclaredPolicy for SweepNine {
    const NAME: &'static str = "sweep-nine";
    const SENDS: &'static [crate::markup::TypeName] = &[crate::markup::TypeName::of::<
        crate::toys::account::cmd::Sweep,
    >()];
}

/// A policy step whose target decides no event writes no event, but still
/// puts its policy's position past the trigger, alone: the trigger is
/// handled, and nothing is owed.
#[test]
fn a_policy_step_that_decides_no_event_still_moves_its_position() {
    let mut registry = registry();
    registry.declared_policy(SweepNine).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = Recording::default();
    let open = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    kernel
        .handle::<Account, _>(&store, open, &at(30))
        .ready()
        .unwrap();
    let account = cover("account", 1);
    assert_eq!(
        streams(store.inner()),
        [cover("account", 1)],
        "the sweep wrote no event"
    );
    let opened = angzarr_proto::v1::Snapshot {
        sequence: Some(Sequence::at(0)),
        state: Some(crate::pack(&crate::toys::account::AccountState {
            open: true,
            ..Default::default()
        })),
        rules_version: "v2".to_string(),
    };
    assert_eq!(
        store.writes(),
        [
            angzarr_ports::faulty::WriteRecord {
                wrote: Some((account.clone(), 1)),
                positions: vec![],
                letters: vec![],
                snapshot: Some(opened),
                landed: true,
            },
            angzarr_ports::faulty::WriteRecord {
                wrote: None,
                positions: vec![("sweep-nine".to_string(), account.clone(), 1)],
                letters: vec![],
                snapshot: None,
                landed: true,
            },
        ],
        "the command's write with the state it leaves, then the step's \
         position alone"
    );
    assert_eq!(position(store.inner(), "sweep-nine", &account), 1);
    let resumed = kernel.resume(&store, &at(31)).ready().unwrap();
    assert!(resumed.books().is_empty(), "nothing owed");
    assert_eq!(store.writes().len(), 2, "and nothing run again");
}

/// The refusals a policy was handed, each as its HandleRefusal callback reads
/// it.
type Answered = std::sync::Arc<std::sync::Mutex<Vec<crate::Refused>>>;

/// Account deposits → the ledger, translating its refusals: every refusal
/// it is handed, kept, and answered with a payment of 0 cents, a fact of
/// the account.
struct AnsweringBookkeeping(Answered);

impl crate::Policy for AnsweringBookkeeping {
    type Sources = Account;
    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        crate::Policy::on_event(&Bookkeeping, event, ctx)
    }

    fn on_refused(
        &self,
        refused: &crate::Refused,
    ) -> Result<Vec<crate::angzarr_router::cpb::Output>, crate::markup::Bug> {
        self.0.lock().unwrap().push(refused.clone());
        Ok(vec![crate::angzarr_router::policy::fact(
            Some(refused.source_root()),
            crate::toys::AccountFact::PaymentReceived(0).to_any(),
        )])
    }
}

impl crate::toys::DeclaredPolicy for AnsweringBookkeeping {
    const NAME: &'static str = "answering-bookkeeping";
    const SENDS: &'static [crate::markup::TypeName] = &[
        crate::markup::TypeName::of::<crate::toys::ledger::Record>(),
        crate::markup::TypeName::of::<crate::toys::account::fact::PaymentReceived>(),
    ];
}

/// As [`Bookkeeping`], translating refusals; but a refusal of a record for
/// more than its limit cannot happen, so its answer is its error, a bug.
struct UnansweringBookkeeping;

impl crate::Policy for UnansweringBookkeeping {
    type Sources = Account;
    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        crate::Policy::on_event(&Bookkeeping, event, ctx)
    }

    fn on_refused(
        &self,
        refused: &crate::Refused,
    ) -> Result<Vec<crate::angzarr_router::cpb::Output>, crate::markup::Bug> {
        let trigger = (refused.trigger().sequence.as_ref()).map_or(0, |s| s.sequence);
        let unanswerable = crate::markup::Report::new("toy-unanswerable-refusal");
        Err(crate::markup::IntoBug::into_bug(
            unanswerable.arg("trigger", trigger),
        ))
    }
}

impl crate::toys::DeclaredPolicy for UnansweringBookkeeping {
    const NAME: &'static str = "unanswering-bookkeeping";
    const SENDS: &'static [crate::markup::TypeName] = &[
        crate::markup::TypeName::of::<crate::toys::ledger::Record>(),
        crate::markup::TypeName::of::<crate::toys::account::fact::PaymentReceived>(),
    ];
}

/// A policy's HandleRefusal callback reads the refused command whole, as it
/// was delivered (its target's stream, its derived id, the trigger's
/// correlation, its produced provenance: the trigger as its causation, the
/// policy as its component), its target's typed refusal (which carries no
/// status, decision 14.124), and the trigger and its metadata.
#[test]
fn a_policys_translate_reads_the_refused_command_and_its_refusal() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    let refusals = Answered::default();
    registry
        .declared_policy(AnsweringBookkeeping(std::sync::Arc::clone(&refusals)))
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    kernel
        .handle::<Account, _>(&store, deposit(3, 5), &at(30))
        .ready()
        .unwrap();
    kernel
        .handle::<Account, _>(&store, deposit(4, LEDGER_LIMIT + 1), &at(31))
        .ready()
        .unwrap();
    let refusals = refusals.lock().unwrap();
    let [refused] = refusals.as_slice() else {
        panic!("one refusal: {refusals:?}");
    };
    let trigger = event_ref(cover("account", 1), 3);
    let book = refused.command_book();
    assert_eq!(
        book.cover,
        Some(ledger_cover()),
        "the refused command's target"
    );
    let page = book.page.as_ref().expect("its page");
    assert_eq!(
        page.command_id,
        Some(ids::reaction_id(&trigger, "answering-bookkeeping", 0).unwrap()),
        "the refused command's derived id"
    );
    let stored = pages(&store, &cover("account", 1))[3].meta.clone().unwrap();
    assert!(stored.correlation_id.is_some());
    assert_eq!(
        page.correlation_id, stored.correlation_id,
        "the trigger's correlation"
    );
    let Some(crate::v1::command_page::Provenance::Produced(produced)) = &page.provenance else {
        panic!("produced: {book:?}");
    };
    assert_eq!(produced.causation, Some(trigger.clone()));
    assert_eq!(produced.component, "answering-bookkeeping");
    let record: ledger::Record =
        prost::Message::decode(&refused.command_payload().value[..]).unwrap();
    assert_eq!(record.cents, LEDGER_LIMIT + 1);
    assert_eq!(
        refused.refusal_object(),
        &crate::toys::toy_refusal(&crate::toys::TooLarge)
    );
    assert_eq!(refused.trigger(), &trigger);
    assert_eq!(refused.meta(), &stored, "the trigger's metadata, whole");
}

/// The fact a HandleRefusal callback answers goes to the trigger's exact stream
/// as a step of its own (decision 14.89), its id derived from the refused
/// command's (decision 14.145), its provenance produced by the policy for
/// the trigger; the step is done and the call succeeds.
#[test]
fn a_translated_refusal_is_recorded_on_the_triggers_stream() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry
        .declared_policy(AnsweringBookkeeping(Answered::default()))
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), &at(30))
        .ready()
        .expect("translated: the chain goes on");
    let handled = accepted(handled);
    let account = cover("account", 1);
    let stored = pages(&store, &account);
    assert_eq!(
        stored.len(),
        4,
        "the deposit, then the refusal fact's event"
    );
    let trigger = event_ref(account.clone(), 2);
    let refused_id = ids::reaction_id(&trigger, "answering-bookkeeping", 0).unwrap();
    let Some(Causation::Fact(cause)) = stored[3].meta.clone().unwrap().causation else {
        panic!("a fact's event: {:?}", stored[3]);
    };
    assert_eq!(
        cause.fact_id,
        Some(ids::refusal_output_id(&refused_id, "answering-bookkeeping", 0).unwrap()),
        "derived from the refused command's id"
    );
    let Some(crate::v1::fact_cause::Provenance::Produced(produced)) = cause.provenance else {
        panic!("produced: {:?}", stored[3]);
    };
    assert_eq!(produced.causation, Some(trigger.clone()), "the trigger");
    assert_eq!(produced.component, "answering-bookkeeping");
    // The refused step landed nothing; the refusal fact's own event (at 3)
    // is one the policy reacts to, as to any.
    let recorded: Vec<_> = payloads::<ledger::Recorded>(&[crate::v1::EventBook {
        pages: pages(&store, &ledger_cover()),
        ..Default::default()
    }])
    .iter()
    .map(|r| r.source_sequence)
    .collect();
    assert_eq!(recorded, [3]);
    assert!(log.lines().is_empty(), "{:?}", log.lines());
    let answered = handled.books();
    let book = answered
        .iter()
        .find(|b| b.cover == Some(account.clone()))
        .expect("the account's book");
    assert_eq!(
        book.pages
            .iter()
            .map(|p| p.plain_sequence())
            .collect::<Vec<_>>(),
        [2],
        "the deposit's event, the call's own; the refusal fact's is the store's"
    );
}

/// A policy's refusal answer that fails is a bug: the step is reported as
/// the policy's, a defect, INTERNAL, is dead-lettered by the error's
/// code and args with no English, writes no refusal fact, and under SKIP
/// the policy's position moves past the trigger, so the next event is
/// handled as usual.
#[test]
fn a_policys_refusal_answer_error_dead_letters_as_policy_failed() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(UnansweringBookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Skip),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let before = slice(&store, &cover("account", 1)).next_sequence;
    let failure = kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), &at(30))
        .ready();
    let failed = reported(failure, &reports, "unanswering-bookkeeping");
    assert_eq!(
        failed.cause.to_string(),
        format!(
            "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR cause=toy-unanswerable-refusal cause.trigger={before}"
        )
    );
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal)
    );
    assert_eq!(
        slice(&store, &cover("account", 1)).next_sequence,
        before + 1,
        "the deposit stays, and no refusal fact was recorded"
    );
    assert_eq!(
        pages(&store, &ledger_cover()),
        [],
        "the refused step landed nothing"
    );
    let lines = log.lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].contains(&format!(
            "unanswering-bookkeeping: ANGZARR_REASON_UNHANDLED_HANDLER_ERROR cause=toy-unanswerable-refusal cause.trigger={before}"
        )),
        "{}",
        lines[0]
    );
    let reason = crate::toys::reason(
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
        &[
            ("cause", "toy-unanswerable-refusal"),
            ("cause.trigger", &before.to_string()),
        ],
    );
    crate::toys::assert_letter(
        &crate::toys::one_letter(log.letters()),
        crate::v1::ComponentKind::Policy,
        &reason,
        0,
    );
    assert!(!lines[0].contains("cannot happen"), "{}", lines[0]);
    assert_eq!(
        position(&store, "unanswering-bookkeeping", &cover("account", 1)),
        before + 1,
        "past the trigger"
    );

    kernel
        .handle::<Account, _>(&store, deposit(4, 5), &at(31))
        .ready()
        .expect("the next event is handled as usual");
    assert_eq!(
        position(&store, "unanswering-bookkeeping", &cover("account", 1)),
        before + 2
    );
    assert_eq!(log.lines().len(), 1, "nothing more dead-lettered");
}

/// A crash between a command's commit and its policy steps (here the
/// store failing the policy's write) leaves them owed. A client's retry of
/// the command is answered as a duplicate, which commits nothing, so its
/// drive hands nothing (decision 14.171): the owed step runs at the next
/// start, whose drive reads what changed since each receiver's restart
/// cursor, or at the stream's next event.
#[test]
fn a_retry_after_a_crash_leaves_what_its_stream_owes_to_the_next_start() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(store.inner(), &registry, &cover("account", 1));
    // A start: each receiver's restart cursor kept.
    kernel.drive(&store, None, None).ready().expect("started");
    store.fail(failing(1, Fault::Unavailable));
    kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready()
        .expect("the call's own decision");
    let retried = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(31))
        .ready()
        .unwrap();
    assert!(matches!(accepted(retried), crate::Handled::Duplicate(..)));
    assert_eq!(pages(store.inner(), &ledger_cover()), [], "still owed");
    kernel.drive(&store, None, None).ready().expect("restarted");
    assert_eq!(
        pages(store.inner(), &ledger_cover()).len(),
        1,
        "the owed step ran"
    );
    assert_eq!(
        position(store.inner(), "bookkeeping", &cover("account", 1)),
        3
    );
}

/// The ledger [`Deeper`] sends `cents` cents to.
fn deeper_ledger(cents: i64) -> crate::v1::Cover {
    crate::v1::Cover {
        aggregate: "ledger".to_string(),
        root: Some(ids::compute_root("ledger", &cents.to_string()).unwrap()),
        edition: None,
    }
}

/// The toys with a chain of two hops for a deposit of `DEEP - 1` cents:
/// the account → `bookkeeping` → the ledger → `deeper` → the ledger of
/// [`DEEP`] cents.
fn two_hops() -> crate::Registry {
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    registry.declared_policy(Deeper).unwrap();
    registry
}

/// A crash after a policy step's events land and before its outbox entry
/// is marked done (here the answer to the step's write is lost, on a driven
/// bus) leaves the entry owed while its events stand: the stream's own
/// reactions run all the same, the ledger of [`DEEP`] cents written, since
/// the bus hands what the store holds. The next start sends the owed entry
/// again, which finds itself applied (a duplicate) and lands nothing
/// twice. Guards the chain stopping one hop in, and a re-sent entry
/// booked twice (review r3 F6).
#[test]
fn a_step_found_applied_when_sent_again_settles_its_stream_once() {
    let plain = Arc::new(registry());
    let registry = Arc::new(two_hops());
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(store.inner(), &registry, &cover("account", 1));
    kernel.drive(&store, None, None).ready().expect("started");
    // The deposit's write, `bookkeeping`'s outbox write, then the ledger's
    // step lands and its answer is lost.
    store.fail(failing(2, Fault::LandsThenFails));
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, DEEP - 1), &at(30))
        .ready();
    assert!(handled.is_ok(), "the call's own decision: {handled:?}");
    assert_eq!(pages(store.inner(), &ledger_cover()).len(), 1, "one hop");
    assert_eq!(
        pages(store.inner(), &deeper_ledger(DEEP)).len(),
        1,
        "the landed hop's reactions ran"
    );
    assert_eq!(owed(store.inner()), 1, "the entry, its answer lost, owed");

    kernel.drive(&store, None, None).ready().expect("restarted");
    assert_eq!(owed(store.inner()), 0, "sent again, found applied");
    assert_eq!(
        pages(store.inner(), &ledger_cover()).len(),
        1,
        "never twice"
    );
    assert_eq!(
        pages(store.inner(), &deeper_ledger(DEEP)).len(),
        1,
        "never twice"
    );
    assert_eq!(position(store.inner(), "deeper", &ledger_cover()), 1);
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// A policy step whose write fails is run again, retrying on (a served
/// bus's retry), and finds itself applied when its events had landed: it
/// settles as the first application would, its stream's own reactions
/// run, the ledger of [`DEEP`] cents written, nothing dead-lettered.
/// Guards a chain stopped one hop in, its step counted twice or its
/// duplicate dead-lettered (review r3 F6). `faults` from the deposit's
/// write on: the deposit's, `bookkeeping`'s outbox write, then the
/// ledger's step.
fn a_step_found_applied_on_its_retry_finishes_the_chain(faults: Vec<Fault>) {
    let plain = Arc::new(registry());
    let registry = Arc::new(two_hops());
    let (log, waits) = (
        Arc::new(MemoryDeadLetters::new()),
        Arc::new(Waits::default()),
    );
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .time_with(waits.clone()),
    ));
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(store.inner(), &registry, &cover("account", 1));
    store.fail(faults);
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, DEEP - 1), &at(30))
        .ready()
        .unwrap();
    assert!(matches!(accepted(handled), crate::Handled::Applied(_)));
    assert_eq!(waits.0.lock().unwrap().len(), 1, "run again once");
    assert_eq!(
        pages(store.inner(), &ledger_cover()).len(),
        1,
        "never twice"
    );
    assert_eq!(
        pages(store.inner(), &deeper_ledger(DEEP)).len(),
        1,
        "the chain finished"
    );
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// The ledger's step write fails once, nothing landed.
#[test]
fn a_step_whose_write_failed_is_run_again_and_finishes_the_chain() {
    a_step_found_applied_on_its_retry_finishes_the_chain(failing(2, Fault::Unavailable));
}

/// The ledger's events land, and the answer to their write is lost.
#[test]
fn a_step_whose_answer_was_lost_is_found_applied_and_finishes_the_chain() {
    a_step_found_applied_on_its_retry_finishes_the_chain(failing(2, Fault::LandsThenFails));
}

/// A policy added to an aggregate with history owes it everything, and a
/// start runs none of it (decision 14.166): a catch-up an operator
/// triggers runs it from the start (position 0), one step per event,
/// stream by stream, each answered caught up from no position. Guards a
/// start that walks the store, and a catch-up that skips history.
#[test]
fn a_catch_up_runs_a_new_policy_over_its_sources_history() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 7);
    opened(&store, &plain, 2, 9);
    let resumed = kernel.resume(&store, &at(39)).ready().unwrap();
    assert!(resumed.books().is_empty(), "a start runs nothing owed");
    let caught = triggered(&kernel, &store, "bookkeeping", &at(40));
    let answered: Vec<_> = (caught.iter())
        .map(|c| (c.from_position, c.position, c.outcome(), c.done, c.total))
        .collect();
    let (caught_up, two) = (crate::toys::CatchUpOutcome::CaughtUp, crate::toys::seq(2));
    assert_eq!(
        answered,
        [(None, two, caught_up, 1, 2), (None, two, caught_up, 2, 2)]
    );
    assert_eq!(
        payloads::<ledger::Recorded>(&[stored(&store, &ledger_cover())])
            .iter()
            .map(|r| (r.source_sequence, r.cents))
            .collect::<Vec<_>>(),
        [(0, 0), (1, 7), (0, 0), (1, 9)],
        "every account's events, account by account, in order"
    );
    for n in [1, 2] {
        assert_eq!(position(&store, "bookkeeping", &cover("account", n)), 2);
    }
}

/// A step that landed before its position was put (or a position put back)
/// is run again from the position and deduplicated by its derived command
/// id: nothing lands twice.
#[test]
fn a_caught_up_step_that_already_landed_is_a_duplicate() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    triggered(&kernel, &store, "bookkeeping", &at(30));
    let account = cover("account", 1);
    crate::testing::mark(&store, "bookkeeping", sref(&account), 0)
        .ready()
        .unwrap();
    let caught = triggered(&kernel, &store, "bookkeeping", &at(31));
    assert_eq!(caught.len(), 1, "{caught:?}");
    assert_eq!(pages(&store, &ledger_cover()).len(), 2, "nothing twice");
    assert_eq!(position(&store, "bookkeeping", &account), 2);
}

/// A command whose write the store fails is the store's error, and nothing
/// is written (or run after it).
#[test]
fn a_store_that_cannot_write_fails_the_command_with_nothing_written() {
    let registry = Arc::new(registry());
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(crate::toys::no_retries()),
    ));
    let store = Recording::default();
    store.fail(failing(0, Fault::Unavailable));
    let failure = kernel
        .handle::<Account, _>(
            &store,
            command(cover("account", 1), AccountCmd::Open.to_any()),
            &at(30),
        )
        .ready()
        .err()
        .unwrap();
    assert!(matches!(
        failure,
        Failure::Kernel(KernelError::Store(crate::StoreError::Unavailable { .. }))
    ));
    assert_eq!(failure.recovery(), Recovery::Retry);
    assert_eq!(streams(store.inner()), []);
}

/// Waits that complete at once, kept; every jitter draw 0.5, so each wait
/// is its backoff, moved neither way.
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
        0.5
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::EPOCH
    }
}

/// A policy's step whose write fails once with `error` is reloaded and
/// run again after one backoff: it lands, and nothing is dead-lettered.
fn a_policy_step_failing_once_lands_on_its_retry(error: crate::StoreError) {
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .time_with(waits.clone()),
    ));
    let store = Recording::default();
    opened(&store, &registry, 1, 0);
    // The deposit's write, the policy's outbox write, then its step's.
    store.fail(failing(2, Fault::Error(error)));
    kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready()
        .unwrap();
    assert_eq!(
        pages(store.inner(), &ledger_cover()).len(),
        3,
        "the deposit's step landed on its retry"
    );
    assert_eq!(waits.0.lock().unwrap().len(), 1);
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// A policy's step whose write lost a race (a store conflict, ABORTED) has
/// the kernel for its caller: reloaded and run again.
#[test]
fn a_policy_steps_lost_race_is_reloaded_and_run_again() {
    a_policy_step_failing_once_lands_on_its_retry(crate::StoreError::Conflict {
        stream: Box::new(ledger_cover()),
        expected: 2,
        actual: 3,
    });
}

/// A policy's step whose store could not say is a retryable bug: run again.
#[test]
fn a_policy_steps_unavailable_store_is_run_again() {
    a_policy_step_failing_once_lands_on_its_retry(crate::StoreError::transient(
        angzarr_ports::Cause::new(
            angzarr_store_sqlite::SqlError::Unavailable {
                errno: Some(5),
                detail: String::new(),
            }
            .code(),
            [],
        ),
    ));
}

/// Why: a kernel given no time must never start a thread, read the wall
/// clock or key a random source (the host is in control): it runs on
/// [`Inert`](crate::Inert), so its sleeps end at once (a retry runs
/// straight after the failure, on every target, wasm32 included), its
/// draws move no jitter, and no SIMPLE call is timed out, a sleep that
/// ends at once being no deadline; given the host's time, a SIMPLE call
/// is bounded by the default deadline.
#[test]
fn a_kernel_given_no_time_waits_for_nothing_and_times_no_call() {
    use std::task::{Context, Poll, Waker};
    let registry = Arc::new(registry());
    let kernel = crate::Driven::new(Kernel::new(Settings::new(registry.clone())));
    let mut cx = Context::from_waker(Waker::noop());
    let mut hour = kernel.time().sleep(std::time::Duration::from_secs(3600));
    assert_eq!(hour.as_mut().poll(&mut cx), Poll::Ready(()));
    assert_eq!(kernel.time().draw(), 0.5, "no jitter");
    assert_eq!(kernel.time().now(), crate::UnixTime::EPOCH);
    assert_eq!(kernel.sync_deadline(), None);
    let waits = Arc::new(Waits::default());
    let timed = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).time_with(waits.clone()),
    ));
    assert_eq!(timed.sync_deadline(), Some(crate::DEFAULT_SYNC_DEADLINE));
}

/// A command with no expected sequence whose write lost a race (the
/// store's conflict: another write to its stream landed first) is the
/// kernel's own race: it is reloaded and decided again on the new head,
/// after one backoff under the retry policy, for an outside caller too
/// (decision 14.45). It lands, and nothing is dead-lettered.
#[test]
fn an_outside_callers_lost_race_without_an_expected_sequence_is_run_again() {
    let registry = Arc::new(registry());
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .time_with(waits.clone()),
    ));
    let store = Recording::default();
    opened(&store, &registry, 1, 0);
    store.fail(failing(
        0,
        Fault::Error(crate::StoreError::Conflict {
            stream: Box::new(cover("account", 1)),
            expected: 2,
            actual: 3,
        }),
    ));
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready();
    assert!(
        matches!(
            handled,
            Ok(crate::Answer::Accepted(crate::Handled::Applied(_)))
        ),
        "{:?}",
        handled.err()
    );
    assert_eq!(
        *waits.0.lock().unwrap(),
        [crate::OnRetryable::default().backoff.initial],
        "run again once, after the first backoff"
    );
    assert_eq!(pages(&store, &cover("account", 1)).len(), 3);
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// A lost race whose rollback then failed (audit finding F10: the store
/// answers a cascade, the conflict first, the rollback's failure after) is
/// still a lost race: the kernel classifies a store error by its first, so
/// it is run again on the new head and lands, nothing dead-lettered, never
/// taken for the rollback's own class.
#[test]
fn a_lost_race_whose_rollback_failed_is_still_run_again() {
    let registry = Arc::new(registry());
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .time_with(waits.clone()),
    ));
    let store = Recording::default();
    opened(&store, &registry, 1, 0);
    let rollback = crate::StoreError::Lost {
        cause: angzarr_ports::Cause::new("angzarr-store-sqlite-driver-failed", []),
    };
    store.fail(failing(
        0,
        Fault::Error(crate::StoreError::conflict(cover("account", 1), 2, 3).then(rollback)),
    ));
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready();
    assert!(
        matches!(
            handled,
            Ok(crate::Answer::Accepted(crate::Handled::Applied(_)))
        ),
        "{:?}",
        handled.err()
    );
    assert_eq!(
        *waits.0.lock().unwrap(),
        [crate::OnRetryable::default().backoff.initial],
        "run again once, after the first backoff"
    );
    assert_eq!(pages(&store, &cover("account", 1)).len(), 3);
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// A command whose sender set its expected sequence, and whose write lost a
/// race (here the store's conflict, its head unmoved), is run again under
/// the race re-run cap (decision 14.84): its re-run meets the staleness
/// check against the head it loads again, which is its expected sequence
/// still, so it is decided and lands; nothing is dead-lettered.
#[test]
fn an_outside_callers_lost_race_with_an_expected_sequence_is_run_again_and_checked() {
    let registry = Arc::new(registry());
    let log = Arc::new(MemoryDeadLetters::new());
    let waits = Arc::new(Waits::default());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .time_with(waits.clone()),
    ));
    let store = Recording::default();
    opened(&store, &registry, 1, 0);
    store.fail(failing(
        0,
        Fault::Error(crate::StoreError::Conflict {
            stream: Box::new(cover("account", 1)),
            expected: 2,
            actual: 3,
        }),
    ));
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 25).expecting(2), &at(30))
        .ready();
    assert!(
        matches!(
            handled,
            Ok(crate::Answer::Accepted(crate::Handled::Applied(_)))
        ),
        "{:?}",
        handled.err()
    );
    assert_eq!(
        *waits.0.lock().unwrap(),
        [crate::OnRetryable::default().backoff.initial],
        "run again once, after the first backoff"
    );
    assert!(log.lines().is_empty(), "{:?}", log.lines());
}

/// What an [`Unchecked`] policy's HandleRefusal answers.
type Translated = fn(&angzarr_router::pb::RefusedCommand) -> Result<cpb::ReactResponse, CodedError>;

/// A policy of the account's events, behind a router that checks nothing:
/// it answers whatever `answer` builds for the triggering event, as a
/// remote policy's business code might (decision 14.42), and translates a
/// refusal as `translated` says; each output caused by the page it names,
/// else the trigger's first ([`caused_by_first`]).
struct Unchecked {
    answer: fn(&crate::v1::EventBook) -> Vec<cpb::Output>,
    translated: Translated,
}

impl Unchecked {
    /// Answering `answer`, translating nothing: the router's default.
    fn answering(answer: fn(&crate::v1::EventBook) -> Vec<cpb::Output>) -> Unchecked {
        Unchecked {
            answer,
            translated: |_| {
                Err(crate::spec_coded(
                    crate::v1::AngzarrReason::NoRefusalHandler,
                    [],
                ))
            },
        }
    }
}

impl crate::angzarr_router::cpb::PolicyService for Unchecked {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            let trigger = request.events.clone().unwrap_or_default();
            Ok(cpb::ReactResponse {
                outputs: caused_by_first(&trigger, (self.answer)(&trigger)),
            })
        })
    }
    fn handle_refusal<'a>(
        &'a self,
        request: &'a angzarr_router::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move {
            let trigger = request.trigger.clone().unwrap_or_default();
            let answer = (self.translated)(request)?;
            Ok(cpb::HandleRefusalResponse {
                state: None,
                outputs: caused_by_first(&trigger, answer.outputs),
            })
        })
    }
}

impl crate::toys::Named for Unchecked {
    fn name(&self) -> &str {
        "unchecked"
    }
    fn input_aggregates(&self) -> &[String] {
        crate::toys::sources!("account")
    }
    fn sends(&self) -> &[String] {
        crate::toys::sends!(
            crate::toys::ledger::Record,
            crate::toys::account::cmd::Open,
            crate::toys::account::fact::PaymentReceived,
            crate::toys::account::Opened,
        )
    }
}

/// `outputs`, each one left uncaused naming `trigger`'s first page, as a
/// router's context stamps it (decision 14.141).
fn caused_by_first(trigger: &crate::v1::EventBook, outputs: Vec<cpb::Output>) -> Vec<cpb::Output> {
    let first = trigger.pages.first().and_then(|page| page.sequence);
    (outputs.into_iter())
        .map(|output| cpb::Output {
            cause: output.cause.or(first),
            ..output
        })
        .collect()
}

/// A ledger `Record` for the stream rooted at `root`, as a policy's
/// business code returns it: a command Output, its root named.
fn record_at(root: crate::v1::Uuid) -> cpb::Output {
    crate::angzarr_router::policy::command(
        Some(root),
        crate::pack(&ledger::Record {
            source_sequence: 0,
            cents: 1,
        }),
    )
}

/// What the kernel refuses `answer`'s outputs with, as a policy of the
/// account's opening, nothing delivered: the
/// trigger dead-lettered under the refusal's key and args, as reported,
/// and the position past the trigger, as the default bug setting says.
fn unchecked_refusal(answer: fn(&crate::v1::EventBook) -> Vec<cpb::Output>) -> Refusal {
    unchecked_refusal_under(OnHandlerFailure::Skip, answer)
}

/// A refusal of a policy's answer, as its letter keeps it: its key and its
/// args as text.
struct Refusal {
    code: String,
    extras: std::collections::BTreeMap<String, String>,
    /// The status the bus reported it under.
    status: Option<angzarr_proto::google::rpc::Code>,
    /// The failure the bus reported.
    cause: coded_diagnostic::Report,
}

/// [`unchecked_refusal`] under `setting`: the position past the
/// trigger under [`OnHandlerFailure::Skip`], at it under
/// [`OnHandlerFailure::Park`] and [`OnHandlerFailure::Halt`]. The refusal
/// is the policy's bug, never the opening's caller's: the bus reports it
/// INTERNAL, and its letter keeps its key and args.
fn unchecked_refusal_under(
    setting: OnHandlerFailure,
    answer: fn(&crate::v1::EventBook) -> Vec<cpb::Output>,
) -> Refusal {
    let mut registry = registry();
    registry
        .component_policy(Unchecked::answering(answer))
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let store = MemoryStore::new();
    crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(setting),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.to_any()),
        &at(30),
    )
    .ready()
    .expect("the policy's bug is the bus's report, not the call's answer");
    assert_eq!(streams(&store), [cover("account", 1)], "nothing delivered");
    let failed = crate::toys::one_failure(&reports, "unchecked");
    let letter = crate::toys::one_letter(log.letters());
    let Some(crate::v1::angzarr_dead_letter::Why::Reason(reason)) = &letter.why else {
        panic!("a reason: {letter:?}");
    };
    assert!(
        failed.cause.to_string().starts_with(&reason.code),
        "reported as kept: {failed:?}"
    );
    let why = crate::v1::angzarr_dead_letter::Why::Reason(reason.clone());
    crate::toys::assert_letter(&letter, crate::v1::ComponentKind::Policy, &why, 0);
    assert!(
        matches!(
            &letter.payload,
            Some(crate::v1::angzarr_dead_letter::Payload::RejectedEvents(book))
                if book.cover == Some(cover("account", 1))
        ),
        "the trigger: {letter:?}"
    );
    let expected = match setting {
        OnHandlerFailure::Skip => 1,
        OnHandlerFailure::Park | OnHandlerFailure::Halt => 0,
    };
    assert_eq!(
        position(&store, "unchecked", &cover("account", 1)),
        expected,
        "the position follows the bug setting, {setting:?}"
    );
    Refusal {
        code: reason.code.clone(),
        extras: reason.flat_args().into_iter().collect(),
        status: failed.status,
        cause: failed.cause,
    }
}

/// An output names the handed event that caused it (decision 14.141): one
/// naming a page the handed book does not hold is never taken as the
/// first page's; the whole answer is the policy's bug, INTERNAL
/// ANGZARR_REASON_CAUSE_NOT_IN_BOOK naming the policy, the trigger's stream
/// and the sequence named, nothing delivered, the trigger dead-lettered
/// and the position following the bug setting.
#[test]
fn a_policys_output_caused_by_no_page_of_its_book_refuses_its_whole_answer() {
    let refused = unchecked_refusal(|_| {
        vec![
            record_at(ledger_root()),
            cpb::Output {
                cause: Some(crate::v1::Sequence::at(5)),
                ..record_at(ledger_root())
            },
        ]
    });
    assert_eq!(
        refused.code,
        crate::v1::AngzarrReason::CauseNotInBook.as_str_name()
    );
    assert_eq!(refused.extras["component"], "unchecked");
    assert_eq!(refused.extras["sequence"], "5");
    assert_eq!(
        refused.extras["stream"],
        crate::error::cover_text(&cover("account", 1))
    );
}

/// A refusal callback's output names the triggering event by its page of
/// the handed book, as React's does (decision 14.141; reason-keys.md
/// §10.30): one naming no page of it is the policy's bug, nothing of the
/// answer delivered, the refused command dead-lettered.
#[test]
fn a_refusal_callbacks_output_caused_by_no_page_of_its_book_is_the_policys_bug() {
    let mut registry = registry();
    registry
        .component_policy(Unchecked {
            answer: |_| {
                vec![crate::angzarr_router::policy::command(
                    Some(ledger_root()),
                    crate::pack(&ledger::Record {
                        source_sequence: 0,
                        cents: LEDGER_LIMIT + 1,
                    }),
                )]
            },
            translated: |_| {
                let fact = crate::angzarr_router::policy::fact(
                    cover("account", 1).root,
                    crate::toys::AccountFact::PaymentReceived(0).to_any(),
                );
                Ok(cpb::ReactResponse {
                    outputs: crate::angzarr_router::policy::caused_by(
                        vec![fact],
                        crate::v1::Sequence::at(9),
                    ),
                })
            },
        })
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let store = MemoryStore::new();
    let reports = crate::toys::Reports::new();
    let failure = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.to_any()),
        &at(30),
    )
    .ready();
    let failed = reported(failure, &reports, "unchecked");
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the policy's bug: {failed:?}"
    );
    let letter = crate::toys::one_letter(log.letters());
    let Some(crate::v1::angzarr_dead_letter::Why::Reason(reason)) = &letter.why else {
        panic!("a reason: {letter:?}");
    };
    assert_eq!(
        reason.code,
        crate::v1::AngzarrReason::CauseNotInBook.as_str_name()
    );
    assert!(
        matches!(
            &letter.payload,
            Some(crate::v1::angzarr_dead_letter::Payload::RejectedRefusal(_))
        ),
        "the refusal callback's request: {letter:?}"
    );
    assert_eq!(
        pages(&store, &cover("account", 1)).len(),
        1,
        "the opening alone"
    );
}

/// The kernel, not the router, checks a policy's answer (decision 14.42):
/// an output with no root (or one not 16 bytes) refuses the whole answer
/// as the policy's bug, ANGZARR_REASON_POLICY_COMMAND_NO_ROOT naming its
/// destination and type, INTERNAL; nothing is delivered, not even an
/// output that was well formed.
#[test]
fn a_policys_output_with_no_root_refuses_its_whole_answer() {
    for refused in [
        unchecked_refusal(|_| {
            vec![
                record_at(ledger_root()),
                cpb::Output {
                    cover: Some(crate::v1::Cover {
                        root: None,
                        ..Default::default()
                    }),
                    ..record_at(ledger_root())
                },
            ]
        }),
        unchecked_refusal(|_| {
            vec![cpb::Output {
                cover: Some(crate::v1::Cover {
                    root: Some(crate::v1::Uuid {
                        value: Vec::new().into(),
                    }),
                    ..Default::default()
                }),
                ..record_at(ledger_root())
            }]
        }),
    ] {
        assert_eq!(refused.code, "ANGZARR_REASON_POLICY_COMMAND_NO_ROOT");
        assert_eq!(
            refused.extras.get("aggregate").map(String::as_str),
            Some("ledger")
        );
        assert_eq!(
            refused.extras.get("command_type").map(String::as_str),
            Some("toy.ledger.cmd.v1.Record")
        );
        assert_eq!(
            refused.status,
            Some(angzarr_proto::google::rpc::Code::Internal)
        );
    }
}

/// A policy's output of a type it does not list in its sends refuses
/// the whole answer as its bug (decision 14.126, C-0992):
/// ANGZARR_REASON_UNDECLARED_OUTPUT naming the policy and the type,
/// INTERNAL; nothing is sent, not even a declared output before it, and
/// the trigger is dead-lettered.
#[test]
fn a_policys_output_it_does_not_list_in_its_sends_refuses_its_whole_answer() {
    let refused = unchecked_refusal(|_| {
        let recorded = crate::pack(&ledger::Recorded {
            source_sequence: 0,
            cents: 1,
        });
        vec![
            record_at(ledger_root()),
            crate::angzarr_router::policy::command(Some(ledger_root()), recorded),
        ]
    });
    assert_eq!(refused.code, "ANGZARR_REASON_UNDECLARED_OUTPUT");
    assert_eq!(
        refused.extras.get("component").map(String::as_str),
        Some("unchecked")
    );
    assert_eq!(
        refused.extras.get("output_type").map(String::as_str),
        Some("toy.ledger.v1.Recorded")
    );
    assert_eq!(
        refused.status,
        Some(angzarr_proto::google::rpc::Code::Internal)
    );
}

/// An undeclared output is the policy's bug (policies.md section 2, the
/// UNDECLARED_OUTPUT reason key), so its trigger's position follows
/// `on_handler_failure` as every policy bug's does: past the trigger under
/// SKIP, parked at it under PARK and HALT.
#[test]
fn an_undeclared_outputs_position_follows_the_bug_setting() {
    for setting in [
        OnHandlerFailure::Skip,
        OnHandlerFailure::Park,
        OnHandlerFailure::Halt,
    ] {
        let refused = unchecked_refusal_under(setting, |_| {
            let recorded = crate::pack(&ledger::Recorded {
                source_sequence: 0,
                cents: 1,
            });
            vec![crate::angzarr_router::policy::command(
                Some(ledger_root()),
                recorded,
            )]
        });
        assert_eq!(
            refused.code, "ANGZARR_REASON_UNDECLARED_OUTPUT",
            "{setting:?}"
        );
    }
}

/// An output addressing its trigger's own stream refuses the whole answer
/// (decision 14.71): ANGZARR_REASON_POLICY_TARGETS_ITS_TRIGGER, naming the
/// stream and the output's type. A refusal only the kernel makes is
/// reported unchanged, in the router's shape: its metadata are the
/// kernel error's args, each as text.
#[test]
fn a_policys_output_to_its_triggers_own_stream_refuses_its_whole_answer() {
    use coded_diagnostic::{Arg, Diagnostic as _};
    let refused = unchecked_refusal(|source| {
        vec![crate::angzarr_router::policy::fact(
            source.cover.as_ref().and_then(|c| c.root.clone()),
            crate::toys::AccountFact::PaymentReceived(1).to_any(),
        )]
    });
    assert_eq!(refused.code, "ANGZARR_REASON_POLICY_TARGETS_ITS_TRIGGER");
    let stream = crate::error::cover_text(&cover("account", 1));
    assert_eq!(
        refused.extras.get("stream").map(String::as_str),
        Some(stream.as_str())
    );
    let args = refused.cause.args();
    for (name, value) in [
        ("command_type", "toy.account.fact.v1.PaymentReceived"),
        ("stream", stream.as_str()),
    ] {
        assert!(
            args.iter()
                .any(|(n, arg)| *n == name && matches!(arg, Arg::Str(t) if t == value)),
            "the metadata {name}, as an arg: {args:?}"
        );
    }
}

/// Each output is delivered stamped by the kernel (decision 14.79): to the
/// destination at its root in the trigger's edition, under the id derived
/// from (trigger, policy, its index), the trigger's correlation, the
/// trigger as its causation; and the policy's position moves past the
/// trigger with the last.
#[test]
fn a_policys_outputs_are_delivered_stamped_each_by_its_index() {
    let mut registry = registry();
    registry
        .component_policy(Unchecked::answering(|_| {
            vec![
                record_at(two_ledgers_root(0)),
                record_at(two_ledgers_root(1)),
            ]
        }))
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let store = MemoryStore::new();
    let open = command(cover("account", 1), AccountCmd::Open.to_any()).correlated(5);
    crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .handle::<Account, _>(&store, open, &at(30))
    .ready()
    .expect("delivered");
    assert!(log.lines().is_empty(), "{:?}", log.lines());
    let trigger = event_ref(cover("account", 1), 0);
    for index in 0..2 {
        let ledger = crate::v1::Cover {
            aggregate: "ledger".to_string(),
            root: Some(two_ledgers_root(index as u8)),
            edition: None,
        };
        let stored = pages(&store, &ledger);
        assert_eq!(stored.len(), 1, "ledger {index}");
        let meta = stored[0].meta.clone().unwrap();
        assert_eq!(
            meta.causation,
            Some(produced_cause(&trigger, "unchecked", index, 1)),
            "ledger {index}"
        );
        assert_eq!(meta.correlation_id, Some(crate::toys::correlation(5)));
    }
    assert_eq!(position(&store, "unchecked", &cover("account", 1)), 1);
}

/// The account's opening under a policy answering a fact to account 2 of
/// a type account's router has no fact handler for, on a kernel doing
/// `on_bug`: the failure reported, the store after, and the letters raised.
fn a_fact_of_no_handlers_type(
    on_bug: OnHandlerFailure,
) -> (angzarr_bus::Failed, MemoryStore, Arc<MemoryDeadLetters>) {
    let mut registry = registry();
    registry
        .component_policy(Unchecked::answering(|source| {
            let fact = crate::outputs::output(
                "account",
                crate::toys::root(2),
                crate::toys::AccountEvent::Opened.to_any(),
                true,
            );
            match source.cover.as_ref() == Some(&cover("account", 1)) {
                true => vec![fact],
                false => Vec::new(),
            }
        }))
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let store = MemoryStore::new();
    let failure = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(crate::toys::no_retries())
            .on_handler_failure(on_bug),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.to_any()),
        &at(30),
    )
    .ready();
    (reported(failure, &reports, "unchecked"), store, log)
}

/// A policy's fact its destination's router takes in no handler
/// (ANGZARR_REASON_NO_FACT_HANDLER) is the policy's bad output, not a
/// failure to retry (C-1068, C-0978): its trigger is dead-lettered as
/// rejected_events with the destination's reason and the position moves
/// past it ([`OnHandlerFailure::Skip`]); the fact itself is in no letter and
/// nothing records it.
#[test]
fn a_policys_fact_of_no_handlers_type_is_the_policys_bug_and_its_trigger_dead_lettered() {
    let (failed, store, log) = a_fact_of_no_handlers_type(OnHandlerFailure::Skip);
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the policy's bug: {failed:?}"
    );
    let letter = crate::toys::one_letter(log.letters());
    assert_eq!(
        letter.source_component_kind(),
        crate::v1::ComponentKind::Policy
    );
    assert!(
        matches!(
            &letter.payload,
            Some(crate::v1::angzarr_dead_letter::Payload::RejectedEvents(book))
                if book.cover == Some(cover("account", 1))
        ),
        "the trigger, never the fact: {letter:?}"
    );
    assert!(
        format!("{letter:?}").contains("ANGZARR_REASON_NO_FACT_HANDLER"),
        "the destination's reason: {letter:?}"
    );
    assert_eq!(streams(&store), [cover("account", 1)], "nothing recorded");
    assert_eq!(
        position(&store, "unchecked", &cover("account", 1)),
        1,
        "past the trigger"
    );
}

/// Under [`OnHandlerFailure::Park`] the same bad fact is the sender's own
/// failure (decision 14.163: `ANGZARR_REASON_NO_FACT_HANDLER` follows the
/// sender's setting): its trigger is dead-lettered once and parks the
/// stream at it. Guards the sender's own mistake taken for its
/// destination's, moving it past whatever its setting.
#[test]
fn under_park_a_policys_fact_of_no_handlers_type_parks_its_stream() {
    let (failed, store, log) = a_fact_of_no_handlers_type(OnHandlerFailure::Park);
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the policy's bug: {failed:?}"
    );
    let letter = crate::toys::one_letter(log.letters());
    assert!(
        matches!(
            &letter.payload,
            Some(crate::v1::angzarr_dead_letter::Payload::RejectedEvents(book))
                if book.cover == Some(cover("account", 1))
        ),
        "the trigger, as the default dead-letters it: {letter:?}"
    );
    assert!(
        format!("{letter:?}").contains("ANGZARR_REASON_NO_FACT_HANDLER"),
        "the destination's reason: {letter:?}"
    );
    assert!(
        parked(&store, "unchecked", &cover("account", 1)),
        "parked at the trigger"
    );
}

/// Under [`OnHandlerFailure::Park`], a bad fact that is the first of two
/// outputs parks the stream at the trigger even once the second is
/// delivered (decision 14.163): the position is decided after every
/// output, and the sender's own failure holds it. Guards the bad fact
/// passed by the later output's write, which would carry the position.
#[test]
fn under_park_a_bad_fact_before_a_delivered_output_parks_its_stream() {
    let mut registry = registry();
    registry
        .component_policy(Unchecked::answering(|source| {
            let bad = crate::outputs::output(
                "account",
                crate::toys::root(2),
                crate::toys::AccountEvent::Opened.to_any(),
                true,
            );
            let open = crate::angzarr_router::policy::command(
                cover("account", 3).root,
                AccountCmd::Open.to_any(),
            );
            match source.cover.as_ref() == Some(&cover("account", 1)) {
                true => vec![bad, open],
                false => Vec::new(),
            }
        }))
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let store = MemoryStore::new();
    let reports = crate::toys::Reports::new();
    let failed = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(crate::toys::no_retries())
            .on_handler_failure(OnHandlerFailure::Park),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.to_any()),
        &at(30),
    )
    .ready();
    let failed = reported(failed, &reports, "unchecked");
    assert_eq!(failed.sequence, Some(0), "the bad fact's trigger");
    assert_eq!(log.letters().len(), 1, "the trigger dead-lettered");
    assert_eq!(pages(&store, &cover("account", 3)).len(), 1, "delivered");
    assert!(
        parked(&store, "unchecked", &cover("account", 1)),
        "parked at the trigger"
    );
}

/// A ledger whose coordinator answers every fact INVALID_ARGUMENT under
/// its key, and every command a business status.
struct RejectsMalformed(&'static str);

impl crate::angzarr_router::cpb::CommandHandlerService for RejectsMalformed {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move { Err(toy_refused()) })
    }
    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            Err(CodedError {
                errors: Vec::new(),
                key: self.0.to_string(),
                args: Default::default(),
                code: crate::angzarr_router::error::Code::InvalidArgument,
            })
        })
    }
}

/// A policy's fact its destination's runtime rejects INVALID_ARGUMENT as
/// malformed (`ANGZARR_REASON_NOT_ITS_STREAM`) is the policy's bad
/// output, not a failure to retry (C-1068): the step fails as the
/// policy's bug, its trigger is dead-lettered as rejected_events with the
/// destination's reason, the fact is sent once and in no letter, and the
/// position follows the sender's setting (decision 14.163: INVALID_ARGUMENT
/// is of the caller's class, the sender's own): past the trigger under
/// SKIP, parked at it under PARK and HALT.
#[test]
fn a_policys_fact_rejected_as_malformed_is_the_policys_bug() {
    let malformed = angzarr_proto::v1::AngzarrReason::NotItsStream.as_str_name();
    for on_bug in [
        OnHandlerFailure::Skip,
        OnHandlerFailure::Park,
        OnHandlerFailure::Halt,
    ] {
        let (store, letter) = a_fact_rejected(on_bug, malformed);
        assert!(
            matches!(
                &letter.payload,
                Some(crate::v1::angzarr_dead_letter::Payload::RejectedEvents(book))
                    if book.cover == Some(cover("account", 1))
            ),
            "the trigger: {letter:?}"
        );
        assert_eq!(
            parked(&store, "unchecked", &cover("account", 1)),
            on_bug != OnHandlerFailure::Skip,
            "the setting's, {on_bug:?}"
        );
    }
}

/// A destination handler's own INVALID_ARGUMENT is remapped to its bug
/// (decision 14.163: only the runtime answers INVALID_ARGUMENT), so it is
/// the destination's failure, never the sender's: the sender moves past
/// its trigger whatever its setting, the letter the command's. Guards a
/// sender parked because its destination's handler blamed it.
#[test]
fn a_destination_handlers_own_invalid_argument_moves_the_sender_past() {
    for on_bug in [OnHandlerFailure::Park, OnHandlerFailure::Halt] {
        let mut registry = crate::Registry::new();
        crate::toys::register::<Account>(
            &mut registry,
            crate::Upcaster::new("account-upcaster", "account"),
        )
        .unwrap();
        registry
            .command_handler(
                "ledger",
                PickyLedger,
                crate::toys::descriptor_of::<Ledger>("v2"),
            )
            .unwrap();
        registry
            .component_policy(Unchecked::answering(|_| {
                vec![record_at(two_ledgers_root(0))]
            }))
            .unwrap();
        let registry = Arc::new(registry);
        let log = Arc::new(MemoryDeadLetters::new());
        let reports = crate::toys::Reports::new();
        let store = MemoryStore::new();
        let failure = crate::Driven::serving(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_handler_failure(on_bug),
        ))
        .told(reports.told())
        .handle::<Account, _>(
            &store,
            command(cover("account", 1), AccountCmd::Open.to_any()),
            &at(30),
        )
        .ready();
        let failed = reported(failure, &reports, "unchecked");
        assert_eq!(
            failed.status,
            Some(angzarr_proto::google::rpc::Code::Internal),
            "the destination's bug: {failed:?}"
        );
        let letter = crate::toys::one_letter(log.letters());
        assert!(
            matches!(
                &letter.payload,
                Some(crate::v1::angzarr_dead_letter::Payload::RejectedCommand(_))
            ),
            "the command's, {on_bug:?}: {letter:?}"
        );
        let why = format!("{:?}", letter.why);
        assert!(
            why.contains("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"),
            "{why}"
        );
        assert!(
            why.contains("INVALID_ARGUMENT"),
            "its status, the cause's: {why}"
        );
        assert_eq!(
            position(&store, "unchecked", &cover("account", 1)),
            1,
            "past the trigger, {on_bug:?}"
        );
    }
}

/// A ledger whose handler answers every command INVALID_ARGUMENT under a
/// key of its own: a handler blaming its caller.
struct PickyLedger;

impl crate::angzarr_router::cpb::CommandHandlerService for PickyLedger {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            Err(CodedError {
                errors: Vec::new(),
                key: "TOY_PICKY".to_string(),
                args: Default::default(),
                code: crate::angzarr_router::error::Code::InvalidArgument,
            })
        })
    }
    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("the ledger takes no facts here") })
    }
}

/// A policy's fact to a ledger whose coordinator rejects it
/// INVALID_ARGUMENT under `code`, on a kernel doing `on_bug`: the step's
/// failure checked (a bug, one letter naming `code`), then the store and
/// the letter.
fn a_fact_rejected(
    on_bug: OnHandlerFailure,
    code: &'static str,
) -> (MemoryStore, crate::v1::AngzarrDeadLetter) {
    let mut registry = crate::Registry::new();
    crate::toys::register::<Account>(
        &mut registry,
        crate::Upcaster::new("account-upcaster", "account"),
    )
    .unwrap();
    registry
        .command_handler(
            "ledger",
            RejectsMalformed(code),
            crate::toys::descriptor_of::<Ledger>("v2"),
        )
        .unwrap();
    registry
        .component_policy(Unchecked::answering(|_| {
            vec![crate::angzarr_router::policy::fact(
                Some(ledger_root()),
                crate::pack(&ledger::Record {
                    source_sequence: 0,
                    cents: 1,
                }),
            )]
        }))
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let store = MemoryStore::new();
    let failure = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(crate::toys::no_retries())
            .on_handler_failure(on_bug),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.to_any()),
        &at(30),
    )
    .ready();
    let failed = reported(failure, &reports, "unchecked");
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the policy's bug: {failed:?}"
    );
    let letter = crate::toys::one_letter(log.letters());
    assert!(format!("{letter:?}").contains(code), "{letter:?}");
    (store, letter)
}

/// A ledger whose business process answers every input with a business
/// status and no typed refusal: what a remote one may answer a fact,
/// though a fact is never refused.
struct RefusesAll;

impl crate::angzarr_router::cpb::CommandHandlerService for RefusesAll {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move { Err(toy_refused()) })
    }
    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { Err(toy_refused()) })
    }
}

/// A business status with no typed refusal, `TOY_REFUSED`.
fn toy_refused() -> CodedError {
    CodedError {
        errors: Vec::new(),
        key: "TOY_REFUSED".to_string(),
        args: Default::default(),
        code: crate::angzarr_router::error::Code::FailedPrecondition,
    }
}

/// The account toy, and a ledger whose business process refuses every
/// input ([`RefusesAll`]).
fn refusing_ledger() -> crate::Registry {
    let mut registry = crate::Registry::new();
    crate::toys::register::<Account>(
        &mut registry,
        crate::Upcaster::new("account-upcaster", "account"),
    )
    .unwrap();
    registry
        .command_handler(
            "ledger",
            RefusesAll,
            crate::toys::descriptor_of::<Ledger>("v2"),
        )
        .unwrap();
    registry
}

/// A policy's fact its destination's business process answers with a
/// business status, which a fact never is refused with (decision 14.72):
/// its process's bug, never dead-lettered (decision 14.120; C-0977), so
/// the policy's step fails and its output stays owed in the outbox, to
/// send it again. Not the refusal path: no HandleRefusal, no refusal fact.
#[test]
fn a_policys_fact_answered_with_a_rejection_holds_the_policy_and_is_never_dead_lettered() {
    let mut registry = refusing_ledger();
    registry
        .component_policy(Unchecked::answering(|_| {
            vec![crate::angzarr_router::policy::fact(
                Some(ledger_root()),
                crate::pack(&ledger::Record {
                    source_sequence: 0,
                    cents: 1,
                }),
            )]
        }))
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let store = MemoryStore::new();
    let reports = crate::toys::Reports::new();
    let failure = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(crate::toys::no_retries()),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.to_any()),
        &at(30),
    )
    .ready();
    let failed = reported(failure, &reports, "unchecked");
    assert_eq!(
        failed.outcome,
        angzarr_bus::Outcome::Passed,
        "the fact's step; its output stays owed in the outbox"
    );
    assert!(
        log.letters().is_empty(),
        "never dead-lettered: {:?}",
        log.letters()
    );
    assert_eq!(streams(&store), [cover("account", 1)], "no refusal fact");
    assert_eq!(
        position(&store, "unchecked", &cover("account", 1)),
        1,
        "moved with its outbox write (decision 14.118)"
    );
    assert_eq!(owed(&store), 1, "the fact owed, to send it again");
}

/// A client's fact its business process answers with a status is that
/// process's answer, by its status alone (command-handling.md §3): its
/// sender is answered it, keyed as the process keyed it, and retries;
/// never refused, never dead-lettered (decision 14.120; C-0786), and
/// nothing is written.
#[test]
fn a_clients_fact_answered_with_a_status_is_answered_and_never_dead_lettered() {
    let registry = Arc::new(refusing_ledger());
    let log = Arc::new(MemoryDeadLetters::new());
    let store = MemoryStore::new();
    let fact = crate::toys::fact(
        ledger_cover(),
        crate::pack(&ledger::Record {
            source_sequence: 0,
            cents: 1,
        }),
        "rec-1",
    );
    let failure = Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(crate::toys::no_retries()),
    )
    .record::<Ledger, _>(&store, fact, &at(30))
    .ready()
    .err()
    .expect("its sender is answered");
    let Failure::Kernel(KernelError::Router(coded)) = &failure else {
        panic!("the process's answer: {failure:?}");
    };
    assert_eq!(coded, &toy_refused());
    assert!(
        log.letters().is_empty(),
        "never dead-lettered: {:?}",
        log.letters()
    );
    assert!(streams(&store).is_empty(), "nothing written");
}

/// An account whose business process records an `Opened` for every
/// command, and fails every fact, a refusal fact included, with its error
/// (a business status here; a bug or a retryable one in
/// handler_failures.test.rs).
pub(super) struct FailsFacts(pub(super) CodedError);

impl crate::angzarr_router::cpb::CommandHandlerService for FailsFacts {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![crate::toys::AccountEvent::Opened.to_any()],
                    state: None,
                    outputs: Vec::new(),
                    causes: Vec::new(),
                })),
                rules_version: "v2".to_string(),
            })
        })
    }
    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { Err(self.0.clone()) })
    }
}

/// A refusal callback answers as React does (decision 14.140), so its
/// outputs are held to the policy's sends as React's are: an output of a
/// type the sends do not list is the policy's bug, INTERNAL
/// ANGZARR_REASON_UNDECLARED_OUTPUT, nothing of the answer delivered, the
/// refused command dead-lettered.
#[test]
fn a_refusal_callbacks_undeclared_output_is_the_policys_bug() {
    let mut registry = registry();
    registry
        .component_policy(Unchecked {
            answer: |_| {
                vec![crate::angzarr_router::policy::command(
                    Some(ledger_root()),
                    crate::pack(&ledger::Record {
                        source_sequence: 0,
                        cents: LEDGER_LIMIT + 1,
                    }),
                )]
            },
            translated: |_| {
                // A ledger event: no command or fact the policy sends.
                let undeclared = crate::pack(&ledger::Recorded {
                    source_sequence: 0,
                    cents: 1,
                });
                Ok(cpb::ReactResponse {
                    outputs: vec![crate::angzarr_router::policy::fact(
                        cover("account", 1).root,
                        undeclared,
                    )],
                })
            },
        })
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let store = MemoryStore::new();
    let reports = crate::toys::Reports::new();
    let failure = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.to_any()),
        &at(30),
    )
    .ready();
    let failed = reported(failure, &reports, "unchecked");
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the policy's bug: {failed:?}"
    );
    let letter = crate::toys::one_letter(log.letters());
    let Some(crate::v1::angzarr_dead_letter::Why::Reason(reason)) = &letter.why else {
        panic!("a reason: {letter:?}");
    };
    assert_eq!(
        reason.code,
        crate::v1::AngzarrReason::UndeclaredOutput.as_str_name()
    );
    assert!(
        matches!(
            &letter.payload,
            Some(crate::v1::angzarr_dead_letter::Payload::RejectedRefusal(_))
        ),
        "the refusal callback's request: {letter:?}"
    );
    assert_eq!(
        pages(&store, &cover("account", 1)).len(),
        1,
        "the opening alone"
    );
}

/// A policy's refusal callback may send its trigger's own stream a fact,
/// its compensation, and never a command (decision 14.71, as amended by
/// 14.184): one is its bug, POLICY_TARGETS_ITS_TRIGGER, nothing sent and
/// the refusal dead-lettered. Guards a policy commanding the very
/// aggregate it reacts to by way of its refusal, a loop of its own.
#[test]
fn a_refusal_callbacks_command_to_its_triggers_own_stream_is_the_policys_bug() {
    let mut registry = registry();
    registry
        .component_policy(Unchecked {
            answer: |_| {
                vec![crate::angzarr_router::policy::command(
                    Some(ledger_root()),
                    crate::pack(&ledger::Record {
                        source_sequence: 0,
                        cents: LEDGER_LIMIT + 1,
                    }),
                )]
            },
            translated: |_| {
                Ok(cpb::ReactResponse {
                    outputs: vec![crate::angzarr_router::policy::command(
                        cover("account", 1).root,
                        AccountCmd::Open.to_any(),
                    )],
                })
            },
        })
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let store = MemoryStore::new();
    let open = command(cover("account", 1), AccountCmd::Open.to_any());
    let _reported = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .handle::<Account, _>(&store, open, &at(30))
    .ready();
    let letter = crate::toys::one_letter(log.letters());
    assert!(
        crate::dead_letter_line(&letter).contains("ANGZARR_REASON_POLICY_TARGETS_ITS_TRIGGER"),
        "{letter:?}"
    );
    assert!(
        matches!(
            &letter.payload,
            Some(crate::v1::angzarr_dead_letter::Payload::RejectedRefusal(_))
        ),
        "the refusal callback's request: {letter:?}"
    );
}

/// A refusal fact its source's business process answers with a business
/// status (decision 14.72): a bug of that process, as a failing handler
/// is; the refusal fact is the policy's fact, never dead-lettered
/// (decision 14.120), so the policy's step fails and its output stays owed
/// in the outbox, to send it again.
#[test]
fn a_refusal_fact_answered_with_a_rejection_holds_the_policy_and_is_never_dead_lettered() {
    let mut registry = crate::Registry::new();
    registry
        .command_handler(
            "account",
            FailsFacts(toy_refused()),
            crate::toys::descriptor_of::<Account>("v2"),
        )
        .unwrap();
    crate::toys::register::<Ledger>(
        &mut registry,
        crate::Upcaster::new("ledger-upcaster", "ledger"),
    )
    .unwrap();
    registry
        .component_policy(Unchecked {
            answer: |_| {
                vec![crate::angzarr_router::policy::command(
                    Some(ledger_root()),
                    crate::pack(&ledger::Record {
                        source_sequence: 0,
                        cents: LEDGER_LIMIT + 1,
                    }),
                )]
            },
            translated: |_| {
                Ok(cpb::ReactResponse {
                    outputs: vec![crate::angzarr_router::policy::fact(
                        cover("account", 1).root,
                        crate::toys::AccountFact::PaymentReceived(0).to_any(),
                    )],
                })
            },
        })
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let store = MemoryStore::new();
    let reports = crate::toys::Reports::new();
    let failure = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(crate::toys::no_retries()),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.to_any()),
        &at(30),
    )
    .ready();
    let failed = reported(failure, &reports, "unchecked");
    assert_eq!(
        failed.outcome,
        angzarr_bus::Outcome::Passed,
        "the refusal fact's step; its output stays owed in the outbox"
    );
    assert!(
        log.letters().is_empty(),
        "never dead-lettered: {:?}",
        log.letters()
    );
    assert_eq!(
        pages(&store, &cover("account", 1)).len(),
        1,
        "the opening alone: no refusal fact recorded"
    );
    assert_eq!(
        position(&store, "unchecked", &cover("account", 1)),
        1,
        "moved with its outbox write (decision 14.118)"
    );
    assert_eq!(owed(&store), 1, "the fact owed, to send it again");
}

/// A step folds its stream once, the router's fold that decides it: the
/// kernel decodes and folds nothing again to type what it recorded. That
/// is done when a caller asks (`Recorded::events`), and only for what
/// the chain recorded.
#[test]
fn a_step_folds_its_stream_once() {
    use crate::toys::APPLIED;
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    let folds = |n: u128| {
        APPLIED.with(|applied| applied.set(0));
        crate::toys::handle::<Account>(&store, &registry, deposit(n, 1), &at(20)).unwrap();
        APPLIED.with(std::cell::Cell::get)
    };
    // Loaded from the snapshot the last step wrote, the router folds the
    // one event it decides onto it; nothing folds it again.
    assert_eq!((folds(3), folds(4)), (1, 1));
}

/// The write `n` writes from now (0: the next) failing with `fault`, the
/// ones before it sound.
fn failing(n: usize, fault: angzarr_ports::faulty::Fault) -> Vec<angzarr_ports::faulty::Fault> {
    let mut faults = vec![angzarr_ports::faulty::Fault::Sound; n];
    faults.push(fault);
    faults
}

/// A typed refusal is the business's final answer and carries no status
/// (decision 14.124): it has no class to run again, so the kernel never
/// re-runs a refused command, whoever its caller.
#[test]
fn a_refusal_has_no_class_to_run_again() {
    let refusal = crate::pack(&crate::toys::ToyRefusal {
        code: "toy-moved".to_string(),
    });
    let refused: Failure<super::Rejected> = Failure::Rejected(super::Rejected::of(refusal));
    assert_eq!(super::failure_class(&refused), None);
}

// ------------------------------------- a position never skips an owed event

/// A position is the policy's record of what it has settled: it must
/// never move past an event the policy has not settled. Under
/// [`OnHandlerFailure::Park`] a policy's bug holds its position at the
/// trigger so a catch-up runs the step again; a later command's chain on
/// the same stream must not move it past that trigger, or the held step
/// is lost for good (no catch-up runs it, no letter says so).
#[test]
fn a_later_commands_chain_never_moves_a_held_position_past_its_trigger() {
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(OnHandlerFailure::Park),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 0);
    let account = cover("account", 1);
    let held = position(&store, "unlucky", &account);
    let failed = kernel
        .handle::<Account, _>(&store, deposit(3, 13), &at(30))
        .ready();
    let failed = reported(failed, &reports, "unlucky");
    assert_eq!(failed.outcome, angzarr_bus::Outcome::Held, "the bug parks");
    assert_eq!(position(&store, "unlucky", &account), held, "held");

    let _later = kernel
        .handle::<Account, _>(&store, deposit(4, 5), &at(31))
        .ready();
    let now = position(&store, "unlucky", &account);
    assert!(
        now <= held,
        "the held trigger (sequence {held}) is still owed: position {now}"
    );
}

/// A store failure holds a policy's position, so a catch-up runs the
/// step again (the module's contract). A later command on the same
/// stream, whose chain runs before that catch-up (as a concurrent command's
/// may, while the failed chain has not settled), must leave the failed
/// step owed: once resumed, every event of the stream is booked, each
/// once.
#[test]
fn a_step_the_store_failed_is_still_owed_after_a_later_commands_chain() {
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told());
    let store = Recording::default();
    opened(&store, &registry, 1, 0);
    // The deposit's write, then the policy's outbox write fails.
    store.fail(failing(1, Fault::Unavailable));
    let failed = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready();
    let failed = reported(failed, &reports, "bookkeeping");
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Unavailable),
        "the store's failure: {failed:?}"
    );
    let _later = kernel
        .handle::<Account, _>(&store, deposit(4, 5), &at(31))
        .ready();
    let _resumed = kernel.resume(&store, &at(32)).ready();
    let book = crate::v1::EventBook {
        pages: pages(store.inner(), &ledger_cover()),
        ..Default::default()
    };
    let mut booked: Vec<u64> = payloads::<ledger::Recorded>(&[book])
        .iter()
        .map(|r| r.source_sequence)
        .collect();
    booked.sort_unstable();
    assert_eq!(
        booked,
        [0, 1, 2, 3],
        "every account event booked once, the failed step's (2) included"
    );
}

/// Two commands on one stream settling at once: the second command lands
/// and its whole chain runs after the first command's write and before the
/// first's chain reads its policies' positions. The second's chain owes the
/// first's event too, and settles it in stream order (policies.md §1);
/// reacting only to its own would move the position past the first's
/// event, which the first's chain, reading that position, would then never
/// run. Every event of the stream is booked once, and the position ends
/// past the last.
#[test]
fn two_commands_settling_one_stream_at_once_book_every_event_once() {
    use angzarr_ports::faulty::At;
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(crate::toys::no_retries()),
    ));
    let store = Recording::default();
    opened(&store, &registry, 1, 0);
    // Armed at the first command's write, so it runs at its chain's first
    // position read.
    let armed = store.clone();
    store.before(At::Write, move |_| {
        armed.before(At::Position, |inner: &MemoryStore| {
            let mut registry = crate::toys::registry();
            registry.declared_policy(Bookkeeping).unwrap();
            let registry = Arc::new(registry);
            Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()))
                .handle::<Account, _>(inner, deposit(4, 5), &at(31))
                .ready()
                .expect("the second command and its chain");
        });
    });
    kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready()
        .expect("the first command and its chain");
    assert!(store.ran(At::Position), "the second command ran mid-chain");
    let book = crate::v1::EventBook {
        pages: pages(store.inner(), &ledger_cover()),
        ..Default::default()
    };
    let booked: Vec<u64> = payloads::<ledger::Recorded>(&[book])
        .iter()
        .map(|r| r.source_sequence)
        .collect();
    assert_eq!(booked, [0, 1, 2, 3], "every account event, once, in order");
    assert_eq!(
        position(store.inner(), "bookkeeping", &cover("account", 1)),
        4
    );
}

// ------------ two chains settling one stream: a mark another chain covered

/// Another kernel's whole chain on `account` 1 (a second deposit, settled
/// by [`Bookkeeping`]), as a concurrent command's runs: it settles every
/// event of the stream it owes and marks the position past them all.
fn second_chain(inner: &MemoryStore) {
    let mut registry = crate::toys::registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ))
    .handle::<Account, _>(inner, deposit(4, 5), &at(31))
    .ready()
    .expect("the second command and its chain");
}

/// Two commands on one stream settling at once: the second's whole chain
/// lands after the first's chain read its policy's position and booked its
/// event, just before the first's mark. The second's chain settled the
/// first's event too and marked the position past both, so the first's
/// mark finds the position moved to its next or past: a mark another chain
/// already covered (as angzarr-bus's `Hub::write` and `Reference::output`
/// treat it), not a failure. The first command committed and its chain's
/// work is done, so its call must not fail, and the position stays past
/// every event.
#[test]
fn a_mark_another_chain_covered_before_it_landed_does_not_fail_the_call() {
    use angzarr_ports::faulty::At;
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ));
    let store = Recording::default();
    opened(&store, &registry, 1, 0);
    // Armed at the first chain's position read; its writes after that are
    // its booking's, then its mark's.
    let armed = store.clone();
    store.before(At::Position, move |_| {
        armed.before_nth(At::Write, 2, second_chain);
    });
    let first = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready();
    assert!(store.ran(At::Write), "the second chain ran before the mark");
    if let Err(failure) = &first {
        panic!("the first command's call failed: {failure:?}");
    }
    assert_eq!(
        position(store.inner(), "bookkeeping", &cover("account", 1)),
        4
    );
}

/// The same two chains, the second landing after the first's chain read
/// the stream it settles (the first's event only) and before it loads the
/// ledger to book that event: the first's step then finds its command
/// already booked (a duplicate) and marks the position past its trigger,
/// alone. That mark is conditional on the position the first's run read,
/// so it must not move the position back over the second's event, which
/// the first's run never read and so would never settle again: a position
/// never moves back.
#[test]
fn a_duplicates_mark_never_moves_a_position_back_over_what_another_chain_settled() {
    use angzarr_ports::faulty::At;
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ));
    let store = Recording::default();
    opened(&store, &registry, 1, 0);
    // Armed at the first chain's position read; its reads after that are
    // the account's (what it settles), then the ledger's (its booking's).
    let armed = store.clone();
    store.before(At::Position, move |_| {
        armed.before_nth(At::Read, 2, second_chain);
    });
    let first = kernel
        .handle::<Account, _>(&store, deposit(3, 25), &at(30))
        .ready();
    assert!(
        store.ran(At::Read),
        "the second chain ran before the booking"
    );
    if let Err(failure) = &first {
        panic!("the first command's call failed: {failure:?}");
    }
    assert_eq!(
        position(store.inner(), "bookkeeping", &cover("account", 1)),
        4,
        "the position past every event of the stream"
    );
    let book = crate::v1::EventBook {
        pages: pages(store.inner(), &ledger_cover()),
        ..Default::default()
    };
    let booked: Vec<u64> = payloads::<ledger::Recorded>(&[book])
        .iter()
        .map(|r| r.source_sequence)
        .collect();
    assert_eq!(booked, [0, 1, 2, 3], "every account event, once, in order");
}

// ------------------------------- every output of a reaction is dispatched

/// A ledger whose handler faults (INTERNAL, a bug) for the first of
/// [`TwoLedgers`]' ledgers and records every other command.
struct FaultsFirstLedger;

impl crate::angzarr_router::cpb::CommandHandlerService for FaultsFirstLedger {
    fn handle<'a>(
        &'a self,
        request: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            let root = (request.command.as_ref())
                .and_then(|book| book.cover.as_ref())
                .and_then(|cover| cover.root.clone());
            if root == Some(two_ledgers_root(0)) {
                return Err(CodedError {
                    errors: Vec::new(),
                    key: "toy-ledger-fault".to_string(),
                    args: Default::default(),
                    code: crate::angzarr_router::error::Code::Internal,
                });
            }
            let recorded = ledger::Recorded {
                source_sequence: 0,
                cents: 1,
            };
            Ok(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![recorded.to_any()],
                    state: None,
                    outputs: Vec::new(),
                    causes: Vec::new(),
                })),
                rules_version: "v2".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("the ledger takes no facts here") })
    }
}

/// The account's opening, under a policy answering two outputs (to the
/// first and second of [`TwoLedgers`]' ledgers), the first's handler
/// faulting ([`FaultsFirstLedger`]), on a kernel doing `on_bug`: the store
/// after, and the letters raised.
fn first_of_two_outputs_faults(on_bug: OnHandlerFailure) -> (MemoryStore, Arc<MemoryDeadLetters>) {
    let mut registry = crate::Registry::new();
    crate::toys::register::<Account>(
        &mut registry,
        crate::Upcaster::new("account-upcaster", "account"),
    )
    .unwrap();
    registry
        .command_handler(
            "ledger",
            FaultsFirstLedger,
            crate::toys::descriptor_of::<Ledger>("v2"),
        )
        .unwrap();
    registry
        .component_policy(Unchecked::answering(|_| {
            vec![
                record_at(two_ledgers_root(0)),
                record_at(two_ledgers_root(1)),
            ]
        }))
        .unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let store = MemoryStore::new();
    let failure = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_handler_failure(on_bug),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.to_any()),
        &at(30),
    )
    .ready();
    let failed = reported(failure, &reports, "unchecked");
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&failed.cause),
        "toy-ledger-fault",
        "the handler's bug: {failed:?}"
    );
    (store, log)
}

/// Each output of a reaction is dispatched on its own (angzarr-project's
/// policies.md §5): a handler's bug on one output is dead-lettered, and
/// the outputs after it are still delivered before the position moves past
/// the trigger (the default, [`OnHandlerFailure::Skip`]). Else the later
/// output is lost: neither delivered nor dead-lettered, and nothing runs it
/// again.
#[test]
fn a_faulting_output_does_not_lose_the_outputs_after_it() {
    let (store, log) = first_of_two_outputs_faults(OnHandlerFailure::Skip);
    assert_eq!(
        pages(&store, &two_ledgers(1)).len(),
        1,
        "the second output delivered"
    );
    assert_eq!(
        pages(&store, &two_ledgers(0)),
        [],
        "the first landed nothing"
    );
    assert_eq!(
        log.letters().len(),
        1,
        "the first dead-lettered: {:?}",
        log.lines()
    );
    assert_eq!(
        position(&store, "unchecked", &cover("account", 1)),
        1,
        "past the trigger, every output settled"
    );
}

/// A destination's own bug on an output is the destination's failure,
/// never the sender's (decision 14.163): under [`OnHandlerFailure::Park`]
/// and HALT too the outputs after it are delivered and the sender's
/// position moves past the trigger, its letter the command's, for the
/// destination's operators. Guards a sender parked by a failure that is
/// not its own.
#[test]
fn a_destinations_bug_moves_the_sender_past_whatever_its_setting() {
    for setting in [OnHandlerFailure::Park, OnHandlerFailure::Halt] {
        let (store, log) = first_of_two_outputs_faults(setting);
        assert_eq!(
            pages(&store, &two_ledgers(1)).len(),
            1,
            "the second output delivered, {setting:?}"
        );
        assert_eq!(
            position(&store, "unchecked", &cover("account", 1)),
            1,
            "past the trigger, {setting:?}"
        );
        let letter = crate::toys::one_letter(log.letters());
        assert!(
            matches!(
                letter.payload,
                Some(crate::v1::angzarr_dead_letter::Payload::RejectedCommand(_))
            ),
            "the command's letter, {setting:?}: {letter:?}"
        );
    }
}

/// A failure that holds an output (the store's, with retries off) leaves
/// that output owed in the outbox, the policy's position past the trigger
/// with the outbox write (decision 14.118): the outputs after it are still
/// delivered, and the owed one alone is sent again, never the reaction.
#[test]
fn a_held_output_stays_owed_and_the_rest_are_delivered() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(TwoLedgers).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(crate::toys::no_retries()),
    ));
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    let account = cover("account", 1);
    crate::toys::caught_up(&store, &registry, &account);
    let before = position(store.inner(), "two-ledgers", &account);
    // The command's write and the policy's outbox write land, the first
    // ledger's fails.
    store.fail(failing(2, Fault::Unavailable));
    let failed = kernel
        .handle::<Account, _>(&store, deposit(3, 5), &at(30))
        .ready();
    assert!(failed.is_ok(), "the call's own decision: {failed:?}");
    assert_eq!(
        pages(store.inner(), &two_ledgers(0)),
        [],
        "the first failed"
    );
    assert_eq!(
        pages(store.inner(), &two_ledgers(1)).len(),
        1,
        "the second delivered"
    );
    assert_eq!(
        position(store.inner(), "two-ledgers", &account),
        before + 1,
        "past the trigger with the outbox write"
    );
    assert_eq!(owed(store.inner()), 1, "the first output is still owed");
}

/// Of a reaction's outputs, a store failure is the step's answer whatever
/// failed before it (owner's ruling "store wins everywhere", 2026-12-12):
/// here the first output's step fails on its own (its ledger down, retries
/// off) and the second's write meets the store's failure. Guards the
/// store's failure lost behind the first output's, the call answering a
/// step's failure as if the store were sound. Both outputs stay owed in
/// the outbox (decision 14.118).
#[test]
fn a_store_failure_after_an_outputs_own_failure_is_the_reactions_answer() {
    /// The ledger down for now (UNAVAILABLE): retryable.
    fn down() -> crate::angzarr_router::error::HandlerError {
        use crate::angzarr_router::error::RetryableStatus;
        CodedError::retryable_bug(RetryableStatus::Unavailable, "toy-ledger-down", []).into()
    }
    let plain = Arc::new(registry());
    let mut registry = crate::toys::ledger_failing_first(down);
    registry.declared_policy(TwoLedgers).unwrap();
    let registry = Arc::new(registry);
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ))
    .told(reports.told());
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    let account = cover("account", 1);
    crate::toys::caught_up(&store, &registry, &account);
    let before = position(store.inner(), "two-ledgers", &account);
    // The command's write and the policy's outbox write land; the first
    // output fails before writing; the second's write fails.
    store.fail(failing(2, Fault::Unavailable));
    let failure = kernel
        .handle::<Account, _>(&store, deposit(3, 5), &at(30))
        .ready();
    let failed = reported(failure, &reports, "two-ledgers");
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&failed.cause),
        "angzarr-ports-store-unavailable",
        "the store's failure answered: {failed:?}"
    );
    let last = store.writes().last().cloned().expect("written");
    assert_eq!(
        (last.wrote.map(|(stream, _)| stream), last.landed),
        (Some(two_ledgers(1)), false),
        "at the output the store failed"
    );
    assert_eq!(
        pages(store.inner(), &two_ledgers(0)),
        [],
        "the first failed"
    );
    assert_eq!(pages(store.inner(), &two_ledgers(1)), [], "the second too");
    assert_eq!(
        position(store.inner(), "two-ledgers", &account),
        before + 1,
        "past the trigger with the outbox write"
    );
    assert_eq!(owed(store.inner()), 2, "both outputs still owed");
}

/// A store failure keeping a policy step's dead letters is the step's
/// answer over the step's own failure (owner's ruling "store wins
/// everywhere", 2026-12-12): here the policy's bug, on a driven bus, is
/// dead-lettered with its position held (decision 14.171), and the
/// letter's write fails. Guards the lost letter hidden behind the failure
/// it records: the bus told the policy's bug as if its letter were kept.
/// The position holds.
#[test]
fn a_store_failure_keeping_a_policys_letter_is_the_steps_answer() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let reports = crate::toys::Reports::new();
    let kernel =
        crate::Driven::new(Kernel::new(Settings::new(registry.clone()))).told(reports.told());
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    let account = cover("account", 1);
    crate::toys::caught_up(&store, &registry, &account);
    let held = position(store.inner(), "unlucky", &account);
    // The command's write lands; the policy's letter's write fails.
    store.fail(failing(1, Fault::Unavailable));
    let failure = kernel
        .handle::<Account, _>(&store, deposit(3, 13), &at(30))
        .ready();
    let failed = reported(failure, &reports, "unlucky");
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&failed.cause),
        "angzarr-ports-store-unavailable",
        "the store's failure told: {failed:?}"
    );
    let kept = crate::DeadLetterStore::dead_letters(store.inner(), sref(&account));
    let kept = kept.ready().unwrap();
    assert!(kept.is_empty(), "not kept: {kept:?}");
    assert_eq!(position(store.inner(), "unlucky", &account), held, "held");
}

/// Every output of a reaction failing in a way that moves the position (a
/// handler's bug on each, dead-lettered, under the default
/// [`OnHandlerFailure::Skip`]) moves it past the trigger once every output
/// is dispatched: the last output's write never carried it, an output
/// before it having failed. Guards the position decided by the last
/// failing output in place of the first, which leaves it held, so resume
/// would run the reaction, and dead-letter its outputs, again.
#[test]
fn every_output_failing_past_its_bug_moves_the_position_past_the_trigger() {
    /// The ledger's handler faulting (INTERNAL): its bug.
    fn faults() -> crate::angzarr_router::error::HandlerError {
        CodedError {
            errors: Vec::new(),
            key: "toy-ledger-fault".to_string(),
            args: Default::default(),
            code: crate::angzarr_router::error::Code::Internal,
        }
        .into()
    }
    let plain = Arc::new(registry());
    let mut registry = crate::toys::failing_ledger(faults);
    registry.declared_policy(TwoLedgers).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    let account = cover("account", 1);
    crate::toys::caught_up(&store, &registry, &account);
    let trigger = position(&store, "two-ledgers", &account);
    let failed = kernel
        .handle::<Account, _>(&store, deposit(3, 5), &at(30))
        .ready();
    let failed = reported(failed, &reports, "two-ledgers");
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the outputs' bugs: {failed:?}"
    );
    assert_eq!(
        log.letters().len(),
        2,
        "each dead-lettered: {:?}",
        log.lines()
    );
    assert_eq!(
        position(&store, "two-ledgers", &account),
        trigger + 1,
        "past the trigger, every output settled"
    );
}

/// Why: an answer shows in a failed assertion or a log line by its arm,
/// an accepted one without what it recorded (every page of the chain), a
/// refused one with its refusal: an accepted answer that showed as
/// nothing would hide which arm the call took.
#[test]
fn an_answer_shows_its_arm() {
    let accepted = crate::Answer::<crate::Handled>::Accepted(crate::Handled::Applied(
        crate::Recorded::default(),
    ));
    assert_eq!(format!("{accepted:?}"), "Accepted(..)");
}

/// A policy answering account 1's events in the edition `what-if` with a
/// payment fact for account 2, in that edition.
struct PaymentToTwo;

impl crate::angzarr_router::cpb::PolicyService for PaymentToTwo {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            if book.cover != Some(cover_in("account", 1, "what-if")) {
                return Ok(cpb::ReactResponse::default());
            }
            let fact = crate::angzarr_router::policy::fact(
                cover("account", 2).root,
                crate::toys::AccountFact::PaymentReceived(5).to_any(),
            );
            let first = (book.pages.first()).and_then(|page| page.sequence);
            Ok(cpb::ReactResponse {
                outputs: crate::angzarr_router::policy::caused_by(
                    vec![fact],
                    first.unwrap_or_default(),
                ),
            })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a crate::angzarr_router::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move { Err(CodedError::bug("toy-translates-nothing", [])) })
    }
}

impl crate::toys::Named for PaymentToTwo {
    fn name(&self) -> &str {
        "payment-to-two"
    }

    fn input_aggregates(&self) -> &[String] {
        crate::toys::sources!("account")
    }

    fn sends(&self) -> &[String] {
        crate::toys::sends!(crate::toys::account::fact::PaymentReceived)
    }
}

/// Accounts 1 and 2 opened on main and forked into `what-if`, account 1
/// deposited into there by a kernel without [`PaymentToTwo`]: what a
/// catch-up of it owes, and the trigger's sequence.
fn owed_in_what_if(store: &MemoryStore) -> u64 {
    let plain = Arc::new(registry());
    opened(store, &plain, 1, 0);
    opened(store, &plain, 2, 0);
    let one = cover_in("account", 1, "what-if");
    crate::toys::fork(store, &one);
    crate::toys::fork(store, &cover_in("account", 2, "what-if"));
    let deposit = command(one.clone(), AccountCmd::Deposit(5).to_any());
    let deposited = Kernel::new(Settings::new(plain.clone()))
        .handle::<Account, _>(store, deposit, &at(30))
        .ready();
    assert!(deposited.is_ok(), "{deposited:?}");
    slice(store, &one).next_sequence - 1
}

/// A kernel with [`PaymentToTwo`] catching it up over `store`, as an
/// operator triggers it.
fn resume_paying(store: &MemoryStore) {
    let mut registry = registry();
    registry.component_policy(PaymentToTwo).unwrap();
    let registry = Arc::new(registry);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(crate::toys::no_retries()),
    ));
    let _caught = triggered(&kernel, store, "payment-to-two", &at(31));
}

/// A policy's fact to a stream whose edition has ended is skipped, its
/// step settled (the owner's ruling Q4): the edition takes no input any
/// more, so a policy held on the fact would be held for ever, its stream
/// stalled behind a step that can never land. Its position moves past
/// the trigger and nothing reaches the ended stream.
#[test]
fn a_policys_fact_to_an_ended_edition_is_skipped_and_its_position_moves_past() {
    use angzarr_ports::Editions as _;
    let store = MemoryStore::new();
    let trigger = owed_in_what_if(&store);
    store
        .end_edition("what-if", &crate::v1::EventMeta::default())
        .ready()
        .expect("ended");
    let two = cover_in("account", 2, "what-if");
    let ended = pages(&store, &two).len();
    resume_paying(&store);
    assert_eq!(pages(&store, &two).len(), ended, "nothing reached it");
    let one = cover_in("account", 1, "what-if");
    let held = crate::toys::position(&store, "payment-to-two", &one);
    assert!(held > trigger, "past the deposit: {held}");
}

/// As [`a_policys_fact_to_an_ended_edition_is_skipped_and_its_position_moves_past`],
/// the edition ended between the fact's check and its write: the store's
/// own refusal of the write, under the same reason, skips it alike.
#[test]
fn a_policys_fact_the_store_refuses_as_its_edition_ended_is_skipped() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let plain = Arc::new(registry());
    opened(store.inner(), &plain, 1, 0);
    opened(store.inner(), &plain, 2, 0);
    let (one, two) = (
        cover_in("account", 1, "what-if"),
        cover_in("account", 2, "what-if"),
    );
    crate::toys::fork(store.inner(), &one);
    crate::toys::fork(store.inner(), &two);
    let mut registry = registry();
    registry.component_policy(PaymentToTwo).unwrap();
    let registry = Arc::new(registry);
    let ended = angzarr_ports::StoreError::EditionEnded {
        stream: Box::new(two.clone()),
    };
    // The deposit's write, the policy's outbox write, then the fact's.
    crate::toys::caught_up(store.inner(), &registry, &one);
    store.fail([Fault::Sound, Fault::Sound, Fault::Error(ended)]);
    let deposit = command(one.clone(), AccountCmd::Deposit(5).to_any());
    let deposited = crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ))
    .handle::<Account, _>(&store, deposit, &at(30))
    .ready();
    let wrote = store.writes();
    assert_eq!(
        wrote[2].wrote.as_ref().map(|w| &w.0),
        Some(&two),
        "{wrote:?}"
    );
    assert!(!wrote[2].landed, "refused: {wrote:?}");
    assert_eq!(
        owed(store.inner()),
        0,
        "the fact's entry done, never sent again"
    );
    assert!(deposited.is_ok(), "skipped, not failed: {deposited:?}");
    let trigger = slice(store.inner(), &one).next_sequence - 1;
    let held = crate::toys::position(store.inner(), "payment-to-two", &one);
    assert!(held > trigger, "past the deposit: {held}");
}

/// Which failure a walk over a step's outputs or owed outbox entries
/// answers (owner's rulings, 2026-12-12, "store wins everywhere"): a store
/// failure wins over a step's own whatever failed before it; otherwise the
/// first met stands. Guards the store's failure lost behind an earlier
/// step's, a later step's own failure displacing the store's, and a later
/// failure of either kind displacing the first.
#[test]
fn a_store_failure_wins_the_owed_walks_answer_else_the_first_stands() {
    let store = |code: &'static str| {
        let down = crate::StoreError::transient(angzarr_ports::Cause::new(code, []));
        (Vec::new(), StepError::Kernel(KernelError::Store(down)))
    };
    let own = |code: &'static str| {
        let report = coded_diagnostic::Report::new(code);
        (Vec::new(), StepError::PolicyFailed(report))
    };
    let kept = |walk: Vec<(Vec<Step>, StepError)>| {
        let mut kept = None;
        for met in walk {
            kept = Some(super::keep_failure(kept, met));
        }
        kept.map(|(_, error)| error)
    };
    assert_eq!(kept(vec![]), None);
    assert_eq!(kept(vec![own("a")]), Some(own("a").1));
    assert_eq!(kept(vec![own("a"), own("b")]), Some(own("a").1));
    assert_eq!(kept(vec![own("a"), store("s")]), Some(store("s").1));
    assert_eq!(kept(vec![store("s"), own("a")]), Some(store("s").1));
    assert_eq!(kept(vec![store("s"), store("t")]), Some(store("s").1));
}

/// A call's failure is weighed as a step's (owner's ruling "store wins
/// everywhere", 2026-12-12): a store failure, the kernel's own or one met
/// down the chain, wins over any other; otherwise the first stands. Guards
/// a call's store failure (a served step's unkept letters', a resume's)
/// lost behind a step's own failure, and a first store failure of either
/// shape displaced by a later one.
#[test]
fn a_store_failure_wins_a_calls_answer_else_the_first_stands() {
    type Answered = Failure<std::convert::Infallible>;
    let down = |code: &'static str| {
        let cause = angzarr_ports::Cause::new(code, []);
        StepError::Kernel(KernelError::Store(crate::StoreError::transient(cause)))
    };
    let chain = |error: StepError| {
        Answered::Downstream(Box::new(crate::Downstream {
            path: Vec::new(),
            error,
            dead_letters: Vec::new(),
        }))
    };
    let kernel = |code: &'static str| match down(code) {
        StepError::Kernel(error) => Answered::Kernel(error),
        _ => unreachable!("the kernel's"),
    };
    let own =
        |code: &'static str| chain(StepError::PolicyFailed(coded_diagnostic::Report::new(code)));
    let kept =
        |first: Answered, met: Answered| format!("{:?}", super::keep_failure(Some(first), met));
    let shown = |answered: Answered| format!("{answered:?}");
    assert_eq!(kept(own("a"), own("b")), shown(own("a")));
    assert_eq!(kept(own("a"), kernel("s")), shown(kernel("s")));
    assert_eq!(kept(own("a"), chain(down("s"))), shown(chain(down("s"))));
    assert_eq!(kept(chain(down("s")), kernel("t")), shown(chain(down("s"))));
    assert_eq!(kept(kernel("s"), chain(down("t"))), shown(kernel("s")));
}

/// How many outputs the policies and process managers owe: written to the
/// outbox with their position, not yet delivered (decision 14.118).
fn owed(store: &MemoryStore) -> usize {
    crate::Outbox::pending(store, usize::MAX)
        .ready()
        .unwrap()
        .len()
}

/// Whether `handler`'s park mark holds `stream` (decision 14.168).
fn parked(store: &MemoryStore, handler: &str, stream: &crate::v1::Cover) -> bool {
    let mark = crate::DeadLetterStore::park_mark(store, handler, sref(stream));
    !mark.ready().unwrap().is_empty()
}
