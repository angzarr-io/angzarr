//! The chain as a sequence of committed steps: atomicity covers one
//! handling step, never a chain. A command commits on its own stream; each
//! policy step after it is one atomic write to one stream, committed with
//! the policy's position on its source; a step that fails keeps every commit before it, and a step left
//! undone (a crash, a failed store) is run by position when its stream's
//! next event arrives, at the next start or at a triggered catch-up,
//! deduplicated by its derived command id. The call waits for the chain to settle.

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
use crate::{ids, Failure, Kernel, KernelError, Payload, Recovery};

use crate::toys::{
    accepted, assert_letter, at, command, cover, cover_in, ledger, ledger_root, one_letter, opened,
    payloads, placed, registry, stored, triggered, two_ledgers, two_ledgers_root, Account,
    AccountCmd, Bookkeeping, Edit, Ledger, TwoLedgers, Unlucky, LEDGER_LIMIT, RECORD,
};

/// Event `sequence` of `stream`, as a cause names it.
fn event_ref(stream: crate::v1::Cover, sequence: u64) -> EventRef {
    EventRef {
        stream: Some(stream),
        sequence: Some(Sequence::at(sequence)),
    }
}

/// The causation of the events of the ledger's first `Record` that
/// `component` sent to `to` for `trigger`, `depth` steps from the client: its
/// derived id (identity-and-streams.md §3.2) and its produced provenance.
fn produced_cause(
    trigger: &EventRef,
    component: &str,
    to: &crate::v1::Cover,
    depth: u32,
) -> Causation {
    let record = placed(to, RECORD, 0);
    Causation::Command(crate::v1::CommandCause {
        command_id: Some(ids::reaction_id(trigger, component, record).unwrap()),
        provenance: Some(command_cause::Provenance::Produced(Produced {
            causation: Some(trigger.clone()),
            component: component.to_string(),
            depth,
        })),
    })
}

fn deposit(n: u128, cents: i64) -> CommandBook {
    command(cover("account", 1), AccountCmd::Deposit(cents).into_any()).id(n)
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));

    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 25).correlated(8), at(30))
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
        Some(produced_cause(&trigger, "bookkeeping", &ledger_cover(), 1)),
        "the direct cause is the command, UUIDv5 of the trigger, the \
         component and the output's place at its stream as angzarr derives it, its provenance the trigger, the \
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
/// translate answers a bug, ANGZARR_REASON_NO_REFUSAL_HANDLER. The command's
/// commit stands, and the trigger is the letter: its handler stays at it, and
/// a retry of the command, a duplicate, has nothing run again.
#[test]
fn a_refused_policy_step_that_is_not_translated_keeps_the_commands_commit() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let reports = crate::toys::Reports::new();
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let before = slice(&store, &cover("account", 1)).next_sequence;

    kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), at(30))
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
    let why = crate::toys::reason(
        "ANGZARR_REASON_NO_REFUSAL_HANDLER",
        &[("command_type", "/toy.ledger.cmd.v1.Record")],
    );
    let letter = one_letter(&store);
    assert_letter(&letter, ("bookkeeping", &cover("account", 1), 2), &why);
    assert_eq!(
        position(&store, "bookkeeping", &cover("account", 1)),
        before,
        "at the refused trigger"
    );

    let retried = kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), at(31))
        .ready()
        .unwrap();
    assert!(matches!(accepted(retried), crate::Handled::Duplicate(..)));
    assert_eq!(pages(&store, &ledger_cover()), [], "nothing run again");
    assert_eq!(one_letter(&store), letter);
}

/// Each ledger entry under so many cents → one more cent on a ledger of
/// its own: a chain that grows one step per entry, a new stream each time.
struct Deeper(i64);

/// How many cents [`two_hops`] chains to.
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
        if recorded.cents >= self.0 {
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
                .send(root, record)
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

/// An application whose chain of reactions goes on to `until` cents, one hop for
/// each, after a client's deposit of one.
struct Chain {
    registry: Arc<crate::Registry>,
    store: MemoryStore,
}

impl Chain {
    fn new(until: i64) -> Chain {
        let mut chained = registry();
        chained.declared_policy(Bookkeeping).unwrap();
        chained.declared_policy(Deeper(until)).unwrap();
        let chain = Chain {
            registry: Arc::new(chained),
            store: MemoryStore::new(),
        };
        opened(&chain.store, &Arc::new(registry()), 1, 0);
        crate::toys::caught_up(&chain.store, &chain.registry, &cover("account", 1));
        chain
    }

    /// The application, its platform setting `limit`, if it sets one.
    fn kernel(&self, limit: Option<u32>) -> crate::testing::Attended {
        let settings = Settings::new(self.registry.clone());
        let settings = match limit.and_then(std::num::NonZeroU32::new) {
            Some(hops) => settings.max_hops(hops),
            None => settings,
        };
        crate::testing::Attended::new(Kernel::new(settings))
    }

    fn deposits(&self, kernel: &crate::testing::Attended) {
        let deposited = kernel.handle::<Account, _>(&self.store, deposit(3, 1), at(30));
        deposited.ready().expect("the client's own call");
    }

    /// The stream of the chain's link of `cents`.
    fn link(cents: i64) -> crate::v1::Cover {
        match cents {
            1 => ledger_cover(),
            _ => deeper_ledger(cents),
        }
    }

    /// The depth of what each link recorded, up to the first that has nothing.
    fn depths(&self) -> Vec<u32> {
        use crate::angzarr_router::EventMetaExt as _;
        let links = (1..).map(|cents| pages(&self.store, &Chain::link(cents)));
        let recorded = links.map_while(|pages| pages.into_iter().next());
        let meta = recorded.map(|page| page.meta.expect("recorded with its meta"));
        meta.map(|meta| meta.depth()).collect()
    }

    /// Why the chain stopped: of the link of `cents`, one dead letter that names
    /// the limit `hops`, after one try.
    fn stopped_at(&self, cents: i64, hops: &str) {
        let letter = one_letter(&self.store);
        let why = crate::toys::reason(
            "ANGZARR_REASON_HOP_COUNT_EXCEEDED",
            &[
                ("component", "deeper"),
                ("output_type", "toy.ledger.cmd.v1.Record"),
                ("limit", hops),
            ],
        );
        assert_letter(&letter, ("deeper", &deeper_ledger(cents), 0), &why);
        assert_eq!(letter.failures, 1, "never tried again");
        assert_eq!(position(&self.store, "deeper", &deeper_ledger(cents)), 0);
    }
}

/// Why (HANDLER-SEND-003): work that is done in as many hops as the limit allows is
/// done whole. A limit that stopped it one short would leave a dead letter for a
/// chain that ends by itself.
#[test]
fn a_chain_that_ends_at_the_limit_runs_whole() {
    let chain = Chain::new(100);
    chain.deposits(&chain.kernel(None));
    assert_eq!(chain.depths(), Vec::from_iter(1..=100));
    assert_eq!(crate::toys::letters(&chain.store), []);
}

/// Why (rulings 594, 595): handlers whose messages lead back to each other fill the
/// store and nobody is told. So the chain stops at the limit, where nothing of the
/// answer is sent, with a dead letter that says why; and it is the event, not the
/// message, that waits.
#[test]
fn a_chain_that_goes_on_past_the_limit_is_stopped_with_a_dead_letter() {
    let chain = Chain::new(300);
    chain.deposits(&chain.kernel(None));
    assert_eq!(chain.depths(), Vec::from_iter(1..=100));
    chain.stopped_at(100, "100");
}

/// Why (ruling 595): a platform whose chains are meant to be longer raises the
/// limit, and the event that was stopped is handled when it is given again: nothing
/// is lost by the stop.
#[test]
fn a_stopped_chain_goes_on_under_a_higher_limit() {
    let chain = Chain::new(5);
    chain.deposits(&chain.kernel(Some(3)));
    assert_eq!(chain.depths(), [1, 2, 3]);
    chain.stopped_at(3, "3");

    let raised = chain.kernel(Some(5));
    let stopped = [deeper_ledger(3)];
    let given_again = raised.told_of(&chain.store, &stopped);
    given_again.ready().expect("the stream reads");
    assert_eq!(chain.depths(), [1, 2, 3, 4, 5]);
    assert_eq!(crate::toys::letters(&chain.store), []);
}

/// The kernel measures what an operator alerts on (the metrics port):
/// every decision's input depth for the aggregate taking it (C-0993: how near a
/// chain comes to its limit shows only here), and every refusal per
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
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).metrics(metrics.clone()),
    ));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));

    let _ = kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), at(30))
        .ready();
    assert_eq!(metrics.depths("account"), [0]);
    assert_eq!(metrics.depths("ledger"), [1]);
    assert_eq!(
        metrics.refusals("toy.ledger.cmd.v1.Record", "toy.v1.ToyRefusal"),
        1
    );
    use angzarr_ports::metrics::Measure;
    let counted = metrics.measures().into_iter().filter(|measure| {
        matches!(
            measure,
            Measure::CausationDepth { .. } | Measure::Refused { .. }
        )
    });
    assert_eq!(counted.count(), 3, "{:?}", metrics.measures());
    kernel
        .measured_by()
        .relaunch_failed("projector-account", "x-down");
    assert_eq!(
        metrics.relaunch_failures("projector-account", "x-down"),
        1,
        "what a host measures through is the kernel's"
    );
}

/// No edition is known (ruling 417): a command or a fact that names one is
/// refused before anything else happens (C-2291), its sender's to fix
/// (INVALID_ARGUMENT), and nothing is written, no letter either.
#[test]
fn an_input_that_names_an_edition_is_refused_and_records_nothing() {
    let kernel = Kernel::new(Settings::new(Arc::new(registry())));
    let store = MemoryStore::new();
    let stream = cover_in("account", 1, "what-if");
    let open = command(stream.clone(), AccountCmd::Open.into_any());
    let payment = crate::toys::AccountFact::PaymentReceived(5).into_any();
    let paid = crate::toys::fact(stream, payment, "pi_1");
    let refused = [
        kernel
            .handle::<Account, _>(&store, open, at(30))
            .ready()
            .err(),
        kernel
            .record::<Account, _>(&store, paid, at(30))
            .ready()
            .err(),
    ];
    for failure in refused {
        let failure = failure.expect("refused");
        let Failure::Kernel(KernelError::Malformed(malformed)) = &failure else {
            panic!("refused as malformed: {failure:?}")
        };
        let edition = "what-if".to_string();
        assert_eq!(*malformed, crate::Malformed::UnknownEdition { edition });
        assert_eq!(failure.recovery(), Recovery::Invalid);
    }
    assert_eq!(streams(&store), [], "nothing written");
    assert_eq!(crate::toys::letters(&store), []);
}

/// A read of a stream that names an edition is refused as an input to it
/// is (C-2291), before the store is asked.
#[test]
fn a_load_that_names_an_edition_is_refused() {
    let kernel = Kernel::new(Settings::new(Arc::new(registry())));
    let stream = cover_in("account", 1, "what-if");
    let refused = (kernel.load::<Account, _>(&MemoryStore::new(), &stream))
        .ready()
        .map(|(_, head)| head);
    let edition = "what-if".to_string();
    assert_eq!(
        refused,
        Err(KernelError::Malformed(crate::Malformed::UnknownEdition {
            edition
        }))
    );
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    let failure = kernel
        .handle::<Ledger, _>(
            &store,
            command(cover("account", 1), AccountCmd::Open.into_any()),
            at(30),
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    kernel
        .handle::<Account, _>(&store, deposit(3, 25), at(30))
        .ready()
        .unwrap();
    let handled = kernel
        .handle::<Account, _>(&store, deposit(4, 5), at(31))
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
    let reports = crate::toys::Reports::new();
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));

    kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), at(30))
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

/// A projector that panics on every book, counting them.
struct Panicking(Arc<std::sync::atomic::AtomicUsize>);

impl angzarr_router::cpb::ProjectorService for Panicking {
    fn project<'a>(
        &'a self,
        _: &'a angzarr_router::cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<
        'a,
        Result<angzarr_router::cpb::ProjectResponse, angzarr_router::error::CodedError>,
    > {
        Box::pin(async move {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            panic!("the view is corrupt")
        })
    }
}

impl crate::toys::Named for Panicking {
    fn name(&self) -> &str {
        "boom"
    }
}

/// A projector that panics fails alone: it is handed the event again, since a
/// crash may pass (C-0786), the bus reports its failure, its panic as its
/// cause, and the projectors registered after it still fold the commit. The
/// call is answered its own decision.
#[test]
fn a_panicking_projector_is_tried_again_and_reported_and_the_projectors_after_it_still_run() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    let deposits = Deposits::default();
    let panicked = Arc::default();
    registry
        .handler_projector(&["account"], Panicking(Arc::clone(&panicked)))
        .unwrap();
    registry
        .handler_projector(&["account"], deposits.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let reports = crate::toys::Reports::new();
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));

    kernel
        .handle::<Account, _>(&store, deposit(3, 25), at(30))
        .ready()
        .expect("the call's own decision");
    let failed = reports.failed();
    assert_eq!(failed.len(), 1, "only the panicking projector failed");
    assert_eq!(failed[0].subscription, "boom");
    assert!(
        failed[0]
            .cause
            .to_string()
            .contains("ANGZARR_REASON_HANDLER_PANICKED"),
        "{failed:?}"
    );
    assert_eq!(deposits.seen(), [25], "the projector after it ran");
    let tries = panicked.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(tries, 3, "the default");
    let letter = one_letter(&store);
    assert_eq!((&*letter.handler, letter.failures), ("boom", 3));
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

/// A purge made through the kernel reaches every projector, as a
/// commit does: its tombstone is a committed book, so a read model that
/// folds as it is handed forgets what was purged without waiting for a catch-up.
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 5);

    let removed = kernel
        .purge(
            &store,
            crate::toys::sref(&cover("account", 1)),
            2,
            &crate::toys::command_id(40),
            at(40),
        )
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 5);

    let stale = kernel
        .purge(
            &store,
            crate::toys::sref(&cover("account", 1)),
            1,
            &crate::toys::command_id(40),
            at(40),
        )
        .ready()
        .err()
        .unwrap();
    assert!(
        matches!(stale, Failure::Kernel(KernelError::Store(_))),
        "{stale:?}"
    );
    assert_eq!(seen.0.lock().unwrap().len(), 0);

    kernel
        .purge(
            &store,
            crate::toys::sref(&cover("account", 1)),
            2,
            &crate::toys::command_id(40),
            at(41),
        )
        .ready()
        .unwrap();
    let again = kernel
        .purge(
            &store,
            crate::toys::sref(&cover("account", 1)),
            3,
            &crate::toys::command_id(40),
            at(42),
        )
        .ready()
        .unwrap();
    assert_eq!(again, 0, "nothing after the tombstone");
    assert_eq!(seen.0.lock().unwrap().len(), 1, "no second tombstone");
}

/// Projectors run on what each step committed, of their sources'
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, 25), at(30))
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &Arc::new(crate::toys::registry()), 1, 0);
    let open = command(cover("account", 1), AccountCmd::Open.into_any()).id(1);
    let handled = kernel
        .handle::<Account, _>(&store, open, at(30))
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    let handled = send(kernel.handle::<Account, _>(&store, deposit(3, 25), at(30)))
        .ready()
        .unwrap();
    assert_eq!(accepted(handled).books().len(), 1, "the call's own");
    assert_eq!(pages(&store, &ledger_cover()).len(), 3, "its reactions'");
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
                .send(ledger_root(), record)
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

/// C-1158: a policy's error is a bug its step cannot run past: the event is
/// dead-lettered with the error's code as its reason and its args, never its
/// English, a defect (not a business rejection), and the policy's position
/// stays at it. The command's commit stands.
#[test]
fn a_policys_error_dead_letters_its_event() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let reports = crate::toys::Reports::new();
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let before = slice(&store, &cover("account", 1)).next_sequence;

    kernel
        .handle::<Account, _>(&store, deposit(3, 13), at(30))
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
    assert_eq!(failed.outcome, angzarr_bus::Outcome::DeadLettered);
    assert_eq!(
        slice(&store, &cover("account", 1)).next_sequence,
        before + 1,
        "the command's deposit committed, and stays"
    );
    assert_eq!(pages(&store, &ledger_cover()), [], "the step sent nothing");
    let reason = crate::toys::reason(
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
        &[("cause", "toy-unlucky-deposit"), ("cause.cents", "13")],
    );
    let at_trigger = ("unlucky", &cover("account", 1), before);
    assert_letter(&one_letter(&store), at_trigger, &reason);
    assert_eq!(
        position(&store, "unlucky", &cover("account", 1)),
        before,
        "at the trigger it failed on"
    );
}

#[test]
fn a_filtered_policy_reaches_its_target_only_for_the_events_it_targets() {
    let mut registry = registry();
    registry.declared_policy(DepositsOnly).unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    for book in [
        command(cover("account", 1), AccountCmd::Open.into_any()).id(1),
        deposit(2, 5),
        command(cover("account", 1), AccountCmd::Withdraw(2).into_any()).id(3),
        deposit(4, 7),
    ] {
        kernel
            .handle::<Account, _>(&store, book, at(30))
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
/// bug: never delivered, its triggering event dead-lettered (C-0736) under
/// `ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE`, naming the command, and
/// the position at the trigger until the policy is fixed.
/// Guards a malformed reaction passed as its destination's failure is.
#[test]
fn a_policy_book_for_an_unregistered_target_dead_letters_its_trigger() {
    let store = unroutable_policy_command();
    assert_eq!(
        position(&store, "bookkeeping", &cover("account", 1)),
        0,
        "the position stays"
    );
}

/// Bookkeeping, its ledger unregistered, stepped on account 1's opening by
/// a kernel: the step's failure checked (the malformed
/// command, a bug, its trigger dead-lettered naming the command, nothing
/// delivered, refused whole, no output stepped), then the store.
fn unroutable_policy_command() -> MemoryStore {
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
    let reports = crate::toys::Reports::new();
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .told(reports.told());
    let store = MemoryStore::new();
    let failure = kernel
        .handle::<Account, _>(
            &store,
            command(cover("account", 1), AccountCmd::Open.into_any()),
            at(30),
        )
        .ready();
    let failed = reported(failure, &reports, "bookkeeping");
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&failed.cause),
        "ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE"
    );
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the kernel's book: a bug"
    );
    let letter = one_letter(&store);
    assert_eq!(
        (&*letter.handler, letter.event.plain_sequence()),
        ("bookkeeping", 0)
    );
    let crate::Why::Reason(reason) = &letter.latest.why else {
        panic!("a reason: {letter:?}");
    };
    assert_eq!(
        reason.code,
        "ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE"
    );
    let args: std::collections::BTreeMap<_, _> = reason.flat_args().into_iter().collect();
    assert_eq!(args["aggregate"], "ledger");
    assert_eq!(args["command_type"], "toy.ledger.cmd.v1.Record");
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    for n in [3, 4] {
        kernel
            .handle::<Account, _>(&store, deposit(n, 1), at(30))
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
            Some(ledger_cover()),
            None,
            Some(ledger_cover()),
            None,
            Some(ledger_cover()),
            None,
            Some(cover("account", 1)),
            Some(ledger_cover()),
            None,
        ],
        "after the two opening commands: the first deposit, then the three \
         ledger steps it owes (the opening's two, its own), each before the \
         policy's own write of its position; the \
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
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
        .handle::<Account, _>(&store, deposit(3, 25), at(30))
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
fn a_triggers_commands_to_two_streams_are_identified_by_their_streams() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(TwoLedgers).unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    kernel
        .handle::<Account, _>(&store, deposit(3, 5), at(30))
        .ready()
        .unwrap();
    let trigger = event_ref(cover("account", 1), 2);
    for index in [0u8, 1] {
        let pages = pages(&store, &two_ledgers(index));
        assert_eq!(
            pages[0].meta.as_ref().unwrap().causation,
            Some(produced_cause(
                &trigger,
                "two-ledgers",
                &two_ledgers(index),
                1
            )),
            "the first command of its type to ledger {index}"
        );
    }
}

/// Reaction fan-out (the owner's addition): several policies on one source
/// aggregate, through the builder, each run for every event of that aggregate, in
/// the order they were registered (per event, every policy; per policy,
/// every target), each as its own committed step, after the command's own;
/// each policy's position in its own write, after its targets'.
#[test]
fn every_policy_on_a_source_runs_for_each_of_its_events_in_registration_order() {
    let mut registry = registry();
    registry.declared_policy(TwoLedgers).unwrap();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = Recording::default();
    let open = command(cover("account", 1), AccountCmd::Open.into_any()).id(1);
    for (book, second) in [(open, 30), (deposit(2, 5), 31)] {
        kernel
            .handle::<Account, _>(&store, book, at(second))
            .ready()
            .unwrap();
    }
    let per_event = [
        Some(cover("account", 1)),
        Some(two_ledgers(0)),
        Some(two_ledgers(1)),
        None,
        Some(ledger_cover()),
        None,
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
/// the policy's own write, from the mark it was read at, after its targets'
/// writes: before them, a crash between would lose what was not yet sent.
/// After one, the policy is handed the
/// trigger again; targets that landed are deduplicated by the outputs' ids.
#[test]
fn a_policy_step_moves_its_position_in_its_own_write_after_its_events() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(TwoLedgers).unwrap();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(store.inner(), &registry, &cover("account", 1));
    kernel
        .handle::<Account, _>(&store, deposit(3, 5), at(30))
        .ready()
        .unwrap();
    let writes = store.writes();
    let account = cover("account", 1);
    let [command, first, last, two, bookkeeping, booked] = &writes[writes.len() - 6..] else {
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

/// A step the store fails (here, its message's write, the target's) keeps
/// every write before it, and writes nothing more: its
/// policy's position stays where the last committed step put it. The
/// account is opened with the policy registered, so the position past the
/// opening is an ordinary step's. The call is answered its own decision;
/// the store's failure is the bus's report, UNAVAILABLE, the work owed
/// (decision 14.171). The
/// stream's next commit catches the policy up from its position first,
/// the owed step, then the new event's. Nothing is written after the failure.
#[test]
fn a_step_the_store_failed_is_run_when_its_stream_next_commits() {
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let reports = crate::toys::Reports::new();
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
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
        .handle::<Account, _>(&store, deposit(3, 25), at(30))
        .ready();
    let failed = reported(failure, &reports, "bookkeeping");
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&failed.cause),
        "ANGZARR_REASON_STORE_UNAVAILABLE",
        "{failed:?}"
    );
    assert_eq!(
        (failed.status, failed.outcome),
        (
            Some(angzarr_proto::google::rpc::Code::Unavailable),
            angzarr_bus::Outcome::Held { alert: true }
        )
    );
    assert_eq!(crate::toys::letters(store.inner()), [], "the store's");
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
        [
            (Some((account.clone(), 1)), true),
            (Some((ledger_cover(), 1)), false),
        ],
        "the command's write and the ledger's failed one"
    );
    assert_eq!(position(store.inner(), "bookkeeping", &account), 2);
    (kernel
        .handle::<Account, _>(&store, deposit(4, 5), at(32))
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
                .send(root, AccountCmd::Sweep)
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
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).snapshot_policy(crate::toys::each_write()),
    ));
    let store = Recording::default();
    let open = command(cover("account", 1), AccountCmd::Open.into_any()).id(1);
    kernel
        .handle::<Account, _>(&store, open, at(30))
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
        serialization: None,
    };
    assert_eq!(
        store.writes(),
        [
            angzarr_ports::faulty::WriteRecord {
                wrote: Some((account.clone(), 1)),
                positions: vec![],
                failure: None,
                snapshot: Some(opened),
                landed: true,
            },
            angzarr_ports::faulty::WriteRecord {
                wrote: None,
                positions: vec![("sweep-nine".to_string(), account.clone(), 1)],
                failure: None,
                snapshot: None,
                landed: true,
            },
        ],
        "the command's write with the state it leaves, then the step's \
         position alone"
    );
    assert_eq!(position(store.inner(), "sweep-nine", &account), 1);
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
    ) -> Result<Option<crate::Any>, crate::markup::Bug> {
        self.0.lock().unwrap().push(refused.clone());
        Ok(Some(
            crate::toys::AccountFact::PaymentReceived(0).into_any(),
        ))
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
    ) -> Result<Option<crate::Any>, crate::markup::Bug> {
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    kernel
        .handle::<Account, _>(&store, deposit(3, 5), at(30))
        .ready()
        .unwrap();
    kernel
        .handle::<Account, _>(&store, deposit(4, LEDGER_LIMIT + 1), at(31))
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
        Some(
            ids::reaction_id(
                &trigger,
                "answering-bookkeeping",
                placed(&ledger_cover(), RECORD, 0)
            )
            .unwrap()
        ),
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), at(30))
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
    let refused_id = ids::reaction_id(
        &trigger,
        "answering-bookkeeping",
        placed(&ledger_cover(), RECORD, 0),
    )
    .unwrap();
    let Some(Causation::Fact(cause)) = stored[3].meta.clone().unwrap().causation else {
        panic!("a fact's event: {:?}", stored[3]);
    };
    assert_eq!(
        cause.fact_id,
        Some(
            ids::callback_output_id(
                &refused_id,
                "answering-bookkeeping",
                placed(
                    &account,
                    &<crate::toys::account::fact::PaymentReceived as prost::Name>::full_name(),
                    0
                ),
            )
            .unwrap()
        ),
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
    assert_eq!(crate::toys::letters(&store), []);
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
/// code and args with no English, writes no refusal fact, and leaves the
/// policy's position at the trigger.
#[test]
fn a_policys_refusal_answer_error_dead_letters_its_event() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(UnansweringBookkeeping).unwrap();
    let registry = Arc::new(registry);
    let reports = crate::toys::Reports::new();
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let before = slice(&store, &cover("account", 1)).next_sequence;
    let failure = kernel
        .handle::<Account, _>(&store, deposit(3, LEDGER_LIMIT + 1), at(30))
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
    let reason = crate::toys::reason(
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
        &[
            ("cause", "toy-unanswerable-refusal"),
            ("cause.trigger", &before.to_string()),
        ],
    );
    let at_trigger = ("unanswering-bookkeeping", &cover("account", 1), before);
    assert_letter(&one_letter(&store), at_trigger, &reason);
    assert_eq!(
        position(&store, "unanswering-bookkeeping", &cover("account", 1)),
        before,
        "at the trigger"
    );

    kernel
        .handle::<Account, _>(&store, deposit(4, 5), at(31))
        .ready()
        .expect("the account's own command is taken");
    assert_eq!(
        position(&store, "unanswering-bookkeeping", &cover("account", 1)),
        before,
        "the next event waits"
    );
    assert_eq!(one_letter(&store).failures, 2, "tried again with it");
}

/// A crash between a command's commit and its policy steps (here the
/// store failing the policy's write) leaves them owed. A client's retry of
/// the command is answered as a duplicate, which commits nothing, so it hands
/// nothing: the owed step is handed at the next start (BUS-RUN-005), and runs once.
#[test]
fn a_retry_after_a_crash_is_a_duplicate_and_the_start_hands_what_was_owed() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ));
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(store.inner(), &registry, &cover("account", 1));
    store.fail(failing(1, Fault::Unavailable));
    let handled = |id, cents, seconds| {
        let when = at(seconds);
        let handled = kernel.handle::<Account, _>(&store, deposit(id, cents), when);
        accepted(handled.ready().expect("the call's own decision"))
    };
    handled(3, 25, 30);
    let retried = handled(3, 25, 31);
    assert!(matches!(retried, crate::Handled::Duplicate(..)));
    assert_eq!(pages(store.inner(), &ledger_cover()), [], "still owed");
    kernel.started(&store).ready();
    assert_eq!(pages(store.inner(), &ledger_cover()).len(), 1, "it ran");
    handled(4, 5, 32);
    assert_eq!(pages(store.inner(), &ledger_cover()).len(), 2, "both ran");
    assert_eq!(
        position(store.inner(), "bookkeeping", &cover("account", 1)),
        4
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
    registry.declared_policy(Deeper(DEEP)).unwrap();
    registry
}

/// A policy's message whose events land while the answer to their write is
/// lost is sent again: it finds itself
/// applied (a duplicate) and lands nothing twice, and the stream's own
/// reactions run all the same, the ledger of [`DEEP`] cents written. Guards
/// the chain stopping one hop in, and a message sent again booked twice (review
/// r3 F6).
#[test]
fn a_step_found_applied_when_sent_again_settles_its_stream_once() {
    let plain = Arc::new(registry());
    let registry = Arc::new(two_hops());
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(store.inner(), &registry, &cover("account", 1));
    // The deposit's write, then the ledger's
    // step lands and its answer is lost.
    store.fail(failing(1, Fault::LandsThenFails));
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, DEEP - 1), at(30))
        .ready();
    assert!(handled.is_ok(), "the call's own decision: {handled:?}");
    assert_eq!(pages(store.inner(), &ledger_cover()).len(), 1, "one hop");
    assert_eq!(
        pages(store.inner(), &deeper_ledger(DEEP)).len(),
        1,
        "the landed hop's reactions ran"
    );
    let account = cover("account", 1);
    assert_eq!(position(store.inner(), "bookkeeping", &account), 3);
    assert_eq!(position(store.inner(), "deeper", &ledger_cover()), 1);
    assert_eq!(crate::toys::letters(&store), []);
}

/// A policy step whose write fails is run again, retrying on (a served
/// bus's retry), and finds itself applied when its events had landed: it
/// settles as the first application would, its stream's own reactions
/// run, the ledger of [`DEEP`] cents written, nothing dead-lettered.
/// Guards a chain stopped one hop in, its step counted twice or its
/// duplicate dead-lettered (review r3 F6). `faults` from the deposit's
/// write on: the deposit's, then the ledger's step.
fn a_step_found_applied_on_its_retry_finishes_the_chain(faults: Vec<Fault>) {
    let plain = Arc::new(registry());
    let registry = Arc::new(two_hops());
    let waits = Arc::new(Waits::default());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).time_with(waits.clone()),
    ));
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    crate::toys::caught_up(store.inner(), &registry, &cover("account", 1));
    store.fail(faults);
    let handled = kernel
        .handle::<Account, _>(&store, deposit(3, DEEP - 1), at(30))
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
    assert_eq!(crate::toys::letters(&store), []);
}

/// The ledger's step write fails once, nothing landed.
#[test]
fn a_step_whose_write_failed_is_run_again_and_finishes_the_chain() {
    a_step_found_applied_on_its_retry_finishes_the_chain(failing(1, Fault::Unavailable));
}

/// The ledger's events land, and the answer to their write is lost.
#[test]
fn a_step_whose_answer_was_lost_is_found_applied_and_finishes_the_chain() {
    a_step_found_applied_on_its_retry_finishes_the_chain(failing(1, Fault::LandsThenFails));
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 7);
    opened(&store, &plain, 2, 9);
    let caught = triggered(&kernel, &store, "bookkeeping");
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = MemoryStore::new();
    opened(&store, &plain, 1, 0);
    triggered(&kernel, &store, "bookkeeping");
    let account = cover("account", 1);
    crate::testing::mark(&store, "bookkeeping", sref(&account), 0)
        .ready()
        .unwrap();
    let caught = triggered(&kernel, &store, "bookkeeping");
    assert_eq!(caught.len(), 1, "{caught:?}");
    assert_eq!(pages(&store, &ledger_cover()).len(), 2, "nothing twice");
    assert_eq!(position(&store, "bookkeeping", &account), 2);
}

/// A command whose write the store fails is the store's error, and nothing
/// is written (or run after it).
#[test]
fn a_store_that_cannot_write_fails_the_command_with_nothing_written() {
    let registry = Arc::new(registry());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ));
    let store = Recording::default();
    store.fail(failing(0, Fault::Unavailable));
    let failure = kernel
        .handle::<Account, _>(
            &store,
            command(cover("account", 1), AccountCmd::Open.into_any()),
            at(30),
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

    fn now(&self) -> crate::Timestamp {
        crate::Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
}

/// A policy's step whose write fails once with `error` is reloaded and
/// run again after one backoff: it lands, and nothing is dead-lettered.
fn a_policy_step_failing_once_lands_on_its_retry(error: crate::StoreError) {
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let waits = Arc::new(Waits::default());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).time_with(waits.clone()),
    ));
    let store = Recording::default();
    opened(&store, &registry, 1, 0);
    // The deposit's write, then the policy's step's.
    store.fail(failing(1, Fault::Error(error)));
    kernel
        .handle::<Account, _>(&store, deposit(3, 25), at(30))
        .ready()
        .unwrap();
    assert_eq!(
        pages(store.inner(), &ledger_cover()).len(),
        3,
        "the deposit's step landed on its retry"
    );
    assert_eq!(waits.0.lock().unwrap().len(), 1);
    assert_eq!(crate::toys::letters(&store), []);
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let mut cx = Context::from_waker(Waker::noop());
    let mut hour = kernel.time().sleep(std::time::Duration::from_secs(3600));
    assert_eq!(hour.as_mut().poll(&mut cx), Poll::Ready(()));
    assert_eq!(kernel.time().draw(), 0.5, "no jitter");
    assert_eq!(kernel.time().now(), crate::Timestamp::UNIX_EPOCH);
    assert_eq!(kernel.sync_deadline(), None);
    let waits = Arc::new(Waits::default());
    let timed = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).time_with(waits.clone()),
    ));
    assert_eq!(timed.sync_deadline(), Some(crate::DEFAULT_SYNC_DEADLINE));
}

/// The wait before the first run again.
fn first_backoff() -> std::time::Duration {
    crate::TimeLimit::from(crate::OnRetryable::default().backoff.initial).into()
}

/// A command with no expected sequence whose write lost a race (the
/// store's conflict: another write to its stream landed first) is the
/// kernel's own race: it is reloaded and decided again on the new head,
/// after one backoff under the retry policy, for an outside caller too
/// (decision 14.45). It lands, and nothing is dead-lettered.
#[test]
fn an_outside_callers_lost_race_without_an_expected_sequence_is_run_again() {
    let registry = Arc::new(registry());
    let waits = Arc::new(Waits::default());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).time_with(waits.clone()),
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
        .handle::<Account, _>(&store, deposit(3, 25), at(30))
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
        [first_backoff()],
        "run again once, after the first backoff"
    );
    assert_eq!(pages(&store, &cover("account", 1)).len(), 3);
    assert_eq!(crate::toys::letters(&store), []);
}

/// A lost race whose rollback then failed (audit finding F10: the store
/// answers a cascade, the conflict first, the rollback's failure after) is
/// still a lost race: the kernel classifies a store error by its first, so
/// it is run again on the new head and lands, nothing dead-lettered, never
/// taken for the rollback's own class.
#[test]
fn a_lost_race_whose_rollback_failed_is_still_run_again() {
    let registry = Arc::new(registry());
    let waits = Arc::new(Waits::default());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).time_with(waits.clone()),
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
        .handle::<Account, _>(&store, deposit(3, 25), at(30))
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
        [first_backoff()],
        "run again once, after the first backoff"
    );
    assert_eq!(pages(&store, &cover("account", 1)).len(), 3);
    assert_eq!(crate::toys::letters(&store), []);
}

/// A command whose sender set its expected sequence, and whose write lost a
/// race (here the store's conflict, its head unmoved), is run again under
/// the race re-run cap (decision 14.84): its re-run meets the staleness
/// check against the head it loads again, which is its expected sequence
/// still, so it is decided and lands; nothing is dead-lettered.
#[test]
fn an_outside_callers_lost_race_with_an_expected_sequence_is_run_again_and_checked() {
    let registry = Arc::new(registry());
    let waits = Arc::new(Waits::default());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).time_with(waits.clone()),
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
        .handle::<Account, _>(&store, deposit(3, 25).expecting(2), at(30))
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
        [first_backoff()],
        "run again once, after the first backoff"
    );
    assert_eq!(crate::toys::letters(&store), []);
}

/// What an [`Unchecked`] policy's HandleRefusal answers.
type Translated = fn(&angzarr_router::pb::RefusedCommand) -> Result<Option<crate::Any>, CodedError>;

/// A policy of the account's events, behind a router that checks nothing:
/// it answers whatever `answer` builds for the triggering event, as a
/// remote policy's business code might (decision 14.42), and translates a
/// refusal as `translated` says; each of its outputs caused by the page it
/// names, else the trigger's first ([`caused_by_first`]).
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
            Ok(cpb::HandleRefusalResponse {
                compensation: (self.translated)(request)?,
                serialization: None,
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
            crate::toys::account::cmd::Deposit,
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
/// and the position at the trigger. The refusal
/// is the policy's bug, never the opening's caller's: the bus reports it
/// INTERNAL, and its letter keeps its key and args.
fn unchecked_refusal(answer: fn(&crate::v1::EventBook) -> Vec<cpb::Output>) -> Refusal {
    let mut registry = registry();
    registry
        .component_policy(Unchecked::answering(answer))
        .unwrap();
    let registry = Arc::new(registry);
    let reports = crate::toys::Reports::new();
    let store = MemoryStore::new();
    crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .told(reports.told())
        .handle::<Account, _>(
            &store,
            command(cover("account", 1), AccountCmd::Open.into_any()),
            at(30),
        )
        .ready()
        .expect("the policy's bug is the bus's report, not the call's answer");
    assert_eq!(streams(&store), [cover("account", 1)], "nothing delivered");
    let failed = crate::toys::one_failure(&reports, "unchecked");
    let letter = one_letter(&store);
    let crate::Why::Reason(reason) = &letter.latest.why else {
        panic!("a reason: {letter:?}");
    };
    assert!(
        failed.cause.to_string().starts_with(&reason.code),
        "reported as kept: {failed:?}"
    );
    assert_letter(
        &letter,
        ("unchecked", &cover("account", 1), 0),
        &letter.latest.why,
    );
    assert_eq!(
        position(&store, "unchecked", &cover("account", 1)),
        0,
        "the position stays at the trigger"
    );
    Refusal {
        code: reason.code.clone(),
        extras: reason.flat_args().into_iter().collect(),
        status: failed.status,
    }
}

/// A refusal of a policy's answer, as its letter keeps it: its key and its
/// args as text.
struct Refusal {
    code: String,
    extras: std::collections::BTreeMap<String, String>,
    /// The status the bus reported it under.
    status: Option<angzarr_proto::google::rpc::Code>,
}

/// An output names the handed event that caused it (decision 14.141): one
/// naming another event is never taken as the handed one's; the whole answer
/// is the policy's bug, INTERNAL, saying which it named, nothing delivered,
/// the trigger dead-lettered.
#[test]
fn a_policys_output_of_another_event_refuses_its_whole_answer() {
    let refused = unchecked_refusal(|_| {
        vec![
            record_at(ledger_root()),
            cpb::Output {
                cause: Some(crate::v1::Sequence::at(5)),
                ..record_at(ledger_root())
            },
        ]
    });
    assert_eq!(refused.code, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    assert_eq!(refused.extras["cause"], OF_ANOTHER);
    assert_eq!(refused.extras["cause.named"], "5");
    assert_eq!(refused.extras["cause.handed"], "0");
}

/// The cause of the bug of an output naming another event.
const OF_ANOTHER: &str = "angzarr-embedded-output-of-another-event";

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
/// UNDECLARED_OUTPUT reason key), so its position stays at its trigger as
/// at every policy bug's.
#[test]
fn an_undeclared_output_holds_the_position_at_its_trigger() {
    let refused = unchecked_refusal(|_| {
        let recorded = crate::pack(&ledger::Recorded {
            source_sequence: 0,
            cents: 1,
        });
        vec![crate::angzarr_router::policy::command(
            Some(ledger_root()),
            recorded,
        )]
    });
    assert_eq!(refused.code, "ANGZARR_REASON_UNDECLARED_OUTPUT");
}

/// A policy answers the very stream that triggered it: the account's
/// opening is answered with a deposit command to that account, which it
/// decides as any other. Guards the answer refused as the policy's bug,
/// its trigger dead-lettered.
#[test]
fn a_policy_commands_the_stream_that_triggered_it() {
    let mut registry = registry();
    registry
        .component_policy(Unchecked::answering(|source| {
            // The opening alone, or each deposit would answer the last.
            let opened = source.pages.iter().any(|page| page.plain_sequence() == 0);
            let root = source.cover.as_ref().and_then(|cover| cover.root.clone());
            let deposit = AccountCmd::Deposit(5).into_any();
            match opened {
                true => vec![crate::angzarr_router::policy::command(root, deposit)],
                false => Vec::new(),
            }
        }))
        .unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let open = command(cover("account", 1), AccountCmd::Open.into_any());
    crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .handle::<Account, _>(&store, open, at(30))
        .ready()
        .expect("answered");
    assert_eq!(crate::toys::letters(&store), []);
    let recorded = pages(&store, &cover("account", 1)).len();
    assert_eq!(recorded, 2, "the opening, then the deposit it was answered");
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
    let store = MemoryStore::new();
    let open = command(cover("account", 1), AccountCmd::Open.into_any()).correlated(5);
    crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .handle::<Account, _>(&store, open, at(30))
        .ready()
        .expect("delivered");
    assert_eq!(crate::toys::letters(&store), []);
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
            Some(produced_cause(&trigger, "unchecked", &ledger, 1)),
            "ledger {index}"
        );
        assert_eq!(meta.correlation_id, Some(crate::toys::correlation(5)));
    }
    assert_eq!(position(&store, "unchecked", &cover("account", 1)), 1);
}

/// The account's opening under a policy answering a fact to account 2 of
/// a type account's router has no fact handler for: the failure reported, and
/// the store after.
fn a_fact_of_no_handlers_type() -> (angzarr_bus::Failed, MemoryStore) {
    let mut registry = registry();
    registry
        .component_policy(Unchecked::answering(|source| {
            let fact = crate::outputs::output(
                "account",
                crate::toys::root(2),
                crate::toys::AccountEvent::Opened.into_any(),
                true,
            );
            match source.cover.as_ref() == Some(&cover("account", 1)) {
                true => vec![fact],
                false => Vec::new(),
            }
        }))
        .unwrap();
    let registry = Arc::new(registry);
    let reports = crate::toys::Reports::new();
    let store = MemoryStore::new();
    let failure = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.into_any()),
        at(30),
    )
    .ready();
    (reported(failure, &reports, "unchecked"), store)
}

/// A policy's fact its destination's router takes in no handler
/// (ANGZARR_REASON_NO_FACT_HANDLER) is the policy's bad output, not a
/// failure to retry (C-1068, C-0978): its trigger is dead-lettered with the
/// destination's reason, and nothing records the fact. Guards the event passed
/// over.
#[test]
fn a_policys_fact_of_no_handlers_type_is_the_policys_bug_and_its_trigger_dead_lettered() {
    let (failed, store) = a_fact_of_no_handlers_type();
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the policy's bug: {failed:?}"
    );
    let letter = one_letter(&store);
    assert_eq!(
        (&*letter.handler, letter.event.plain_sequence()),
        ("unchecked", 0)
    );
    assert!(
        format!("{letter:?}").contains("ANGZARR_REASON_NO_FACT_HANDLER"),
        "the destination's reason: {letter:?}"
    );
    assert_eq!(streams(&store), [cover("account", 1)], "nothing recorded");
    assert_eq!(
        position(&store, "unchecked", &cover("account", 1)),
        0,
        "at the trigger"
    );
}

/// A bad fact that is the first of two outputs leaves the event unhandled even
/// once the second is delivered: the position is decided after every output. Guards the bad fact
/// passed by the later output's write, which would carry the position.
#[test]
fn a_bad_fact_before_a_delivered_output_leaves_its_event_unhandled() {
    let mut registry = registry();
    registry
        .component_policy(Unchecked::answering(|source| {
            let bad = crate::outputs::output(
                "account",
                crate::toys::root(2),
                crate::toys::AccountEvent::Opened.into_any(),
                true,
            );
            let open = crate::angzarr_router::policy::command(
                cover("account", 3).root,
                AccountCmd::Open.into_any(),
            );
            match source.cover.as_ref() == Some(&cover("account", 1)) {
                true => vec![bad, open],
                false => Vec::new(),
            }
        }))
        .unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let reports = crate::toys::Reports::new();
    let failed = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.into_any()),
        at(30),
    )
    .ready();
    let failed = reported(failed, &reports, "unchecked");
    assert_eq!(failed.sequence, Some(0), "the bad fact's trigger");
    assert_eq!(one_letter(&store).event.plain_sequence(), 0);
    assert_eq!(pages(&store, &cover("account", 3)).len(), 1, "delivered");
    assert_eq!(position(&store, "unchecked", &cover("account", 1)), 0);
}

/// A ledger whose coordinator answers every fact INVALID_ARGUMENT under
/// its key, and every command a business status.
struct RejectsMalformed(&'static str);

impl crate::angzarr_router::cpb::CommandHandlerService for RejectsMalformed {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move { Err(toy_refused()) })
    }
    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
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
/// policy's bug, its trigger is dead-lettered with the destination's reason,
/// and the fact is sent once.
#[test]
fn a_policys_fact_rejected_as_malformed_is_the_policys_bug() {
    let malformed = angzarr_proto::v1::AngzarrReason::NotItsStream.as_str_name();
    let (store, letter) = a_fact_rejected(malformed);
    assert_eq!(
        (&*letter.handler, letter.event.plain_sequence()),
        ("unchecked", 0)
    );
    assert_eq!(position(&store, "unchecked", &cover("account", 1)), 0);
}

/// A destination handler's own INVALID_ARGUMENT is remapped to its bug
/// (C-1170: only the runtime answers INVALID_ARGUMENT), so the letter of the
/// event says the destination failed (C-1526), never that the policy's output
/// was wrong.
#[test]
fn a_destination_handlers_own_invalid_argument_is_not_the_senders() {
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
    let reports = crate::toys::Reports::new();
    let store = MemoryStore::new();
    let failure = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .told(reports.told())
        .handle::<Account, _>(
            &store,
            command(cover("account", 1), AccountCmd::Open.into_any()),
            at(30),
        )
        .ready();
    let failed = reported(failure, &reports, "unchecked");
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the destination's bug: {failed:?}"
    );
    let letter = one_letter(&store);
    let why = format!("{:?}", letter.latest.why);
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
        0,
        "at the trigger"
    );
}

/// A ledger whose handler answers every command INVALID_ARGUMENT under a
/// key of its own: a handler blaming its caller.
struct PickyLedger;

impl crate::angzarr_router::cpb::CommandHandlerService for PickyLedger {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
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
        _: &'a cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("the ledger takes no facts here") })
    }
}

/// A policy's fact to a ledger whose coordinator rejects it
/// INVALID_ARGUMENT under `code`: the step's
/// failure checked (a bug, one letter naming `code`), then the store and
/// the letter.
fn a_fact_rejected(code: &'static str) -> (MemoryStore, crate::Letter) {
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
    let reports = crate::toys::Reports::new();
    let store = MemoryStore::new();
    let failure = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.into_any()),
        at(30),
    )
    .ready();
    let failed = reported(failure, &reports, "unchecked");
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::InvalidArgument),
        "as its destination answered: {failed:?}"
    );
    let letter = one_letter(&store);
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
        _: &'a cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move { Err(toy_refused()) })
    }
    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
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
/// business status, which a fact never is refused with (decision 14.72; C-0977):
/// its process's bug (C-1526), so the policy's event is unhandled, its letter
/// kept. Not the refusal path: no HandleRefusal, no refusal fact.
#[test]
fn a_policys_fact_answered_with_a_rejection_leaves_its_event_unhandled() {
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
    let store = MemoryStore::new();
    let reports = crate::toys::Reports::new();
    let failure = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.into_any()),
        at(30),
    )
    .ready();
    let failed = reported(failure, &reports, "unchecked");
    assert_eq!(
        failed.outcome,
        angzarr_bus::Outcome::DeadLettered,
        "the fact is not answered"
    );
    assert_eq!(one_letter(&store).event.plain_sequence(), 0);
    assert_eq!(streams(&store), [cover("account", 1)], "no refusal fact");
    assert_eq!(
        position(&store, "unchecked", &cover("account", 1)),
        0,
        "not past the trigger"
    );
}

/// A client's fact its business process answers with a status is that
/// process's answer, by its status alone (command-handling.md §3): its
/// sender is answered it, keyed as the process keyed it, and retries;
/// never refused, never dead-lettered (decision 14.120; C-0786), and
/// nothing is written.
#[test]
fn a_clients_fact_answered_with_a_status_is_answered_and_never_dead_lettered() {
    let registry = Arc::new(refusing_ledger());
    let store = MemoryStore::new();
    let fact = crate::toys::fact(
        ledger_cover(),
        crate::pack(&ledger::Record {
            source_sequence: 0,
            cents: 1,
        }),
        "rec-1",
    );
    let failure =
        Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()))
            .record::<Ledger, _>(&store, fact, at(30))
            .ready()
            .err()
            .expect("its sender is answered");
    let Failure::Kernel(KernelError::Router(coded)) = &failure else {
        panic!("the process's answer: {failure:?}");
    };
    assert_eq!(coded, &toy_refused());
    assert_eq!(crate::toys::letters(&store), []);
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
        _: &'a cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![crate::toys::AccountEvent::Opened.into_any()],
                    state: None,
                })),
                rules_version: "v2".to_string(),
                serialization: None,
            })
        })
    }
    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { Err(self.0.clone()) })
    }
}

/// The dead letter's reason, of an account's opening whose policy asked the
/// ledger for more than it takes and, refused, compensated with `translated`:
/// nothing but the opening is recorded.
fn why_compensated(translated: Translated) -> crate::v1::Diagnostic {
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
            translated,
        })
        .unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let reports = crate::toys::Reports::new();
    let failure = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .told(reports.told())
        .handle::<Account, _>(
            &store,
            command(cover("account", 1), AccountCmd::Open.into_any()),
            at(30),
        )
        .ready();
    let failed = reported(failure, &reports, "unchecked");
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Internal),
        "the policy's bug: {failed:?}"
    );
    let letter = one_letter(&store);
    assert_eq!(letter.event.plain_sequence(), 0, "its trigger's");
    assert_eq!(
        pages(&store, &cover("account", 1)).len(),
        1,
        "the opening alone"
    );
    match letter.latest.why {
        crate::Why::Reason(reason) => reason,
        other => panic!("a reason: {other:?}"),
    }
}

/// A refusal's compensation is held to the policy's sends as React's outputs
/// are: one of a type the sends do not list is the policy's bug, INTERNAL
/// ANGZARR_REASON_UNDECLARED_OUTPUT, nothing recorded, the trigger
/// dead-lettered.
#[test]
fn an_undeclared_compensation_is_the_policys_bug() {
    let reason = why_compensated(|_| {
        // A ledger event: no command or fact the policy sends.
        Ok(Some(crate::pack(&ledger::Recorded {
            source_sequence: 0,
            cents: 1,
        })))
    });
    assert_eq!(
        reason.code,
        crate::v1::AngzarrReason::UndeclaredOutput.as_str_name()
    );
}

/// Why (ruling 509, C-1078): a compensation names no target, and goes to the
/// stream whose event caused the command. A generated callback cannot answer
/// anything but a fact of that aggregate; one written by hand can, and what
/// its sends list for another aggregate would be put to this one, to fail there
/// as if the account were at fault. It is the policy's own bug, and says so.
#[test]
fn a_compensation_that_the_events_aggregate_takes_as_no_fact_is_the_policys_bug() {
    let reason = why_compensated(|_| {
        Ok(Some(crate::pack(&ledger::Record {
            source_sequence: 0,
            cents: 1,
        })))
    });
    assert_eq!(
        reason.code,
        crate::v1::AngzarrReason::UnhandledHandlerError.as_str_name()
    );
    let args = reason.flat_args();
    for (name, value) in [
        ("cause", "angzarr-embedded-compensation-no-fact-of"),
        ("cause.aggregate", "account"),
    ] {
        let arg = (name.to_string(), value.to_string());
        assert!(args.contains(&arg), "{arg:?}: {args:?}");
    }
}

/// A refusal fact its source's business process answers with a business
/// status (decision 14.72): a bug of that process, as a failing handler
/// is; so the policy's event is unhandled, its letter kept.
#[test]
fn a_refusal_fact_answered_with_a_rejection_leaves_its_event_unhandled() {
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
                Ok(Some(
                    crate::toys::AccountFact::PaymentReceived(0).into_any(),
                ))
            },
        })
        .unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let reports = crate::toys::Reports::new();
    let failure = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ))
    .told(reports.told())
    .handle::<Account, _>(
        &store,
        command(cover("account", 1), AccountCmd::Open.into_any()),
        at(30),
    )
    .ready();
    let failed = reported(failure, &reports, "unchecked");
    assert_eq!(
        failed.outcome,
        angzarr_bus::Outcome::DeadLettered,
        "the refusal fact is not answered"
    );
    assert_eq!(one_letter(&store).event.plain_sequence(), 0);
    assert_eq!(
        pages(&store, &cover("account", 1)).len(),
        1,
        "the opening alone: no refusal fact recorded"
    );
    assert_eq!(
        position(&store, "unchecked", &cover("account", 1)),
        0,
        "not past the trigger"
    );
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
    let kernel = crate::toys::snapshotting(&registry);
    crate::toys::opened_by(&kernel, &store, 1, 5);
    let folds = |n: u128| {
        APPLIED.with(|applied| applied.set(0));
        let sampled = at(20);
        let handled = kernel.handle::<Account, _>(&store, deposit(n, 1), sampled);
        handled.ready().unwrap();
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

// ------------------------------------- a position never skips an owed event

/// A position is the policy's record of what it has settled: it must
/// never move past an event the policy has not settled. A policy's bug holds its position at the
/// trigger so a catch-up runs the step again; a later command's chain on
/// the same stream must not move it past that trigger, or the held step
/// is lost for good (no catch-up runs it, no letter says so).
#[test]
fn a_later_commands_chain_never_moves_a_held_position_past_its_trigger() {
    let mut registry = registry();
    registry.declared_policy(Unlucky).unwrap();
    let registry = Arc::new(registry);
    let reports = crate::toys::Reports::new();
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .told(reports.told());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 0);
    let account = cover("account", 1);
    let held = position(&store, "unlucky", &account);
    let failed = kernel
        .handle::<Account, _>(&store, deposit(3, 13), at(30))
        .ready();
    let failed = reported(failed, &reports, "unlucky");
    assert_eq!(
        failed.outcome,
        angzarr_bus::Outcome::DeadLettered,
        "the bug"
    );
    assert_eq!(position(&store, "unlucky", &account), held, "held");

    let _later = kernel
        .handle::<Account, _>(&store, deposit(4, 5), at(31))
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
    let reports = crate::toys::Reports::new();
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ))
    .told(reports.told());
    let store = Recording::default();
    opened(&store, &registry, 1, 0);
    // The deposit's write, then the ledger's fails.
    store.fail(failing(1, Fault::Unavailable));
    let failed = kernel
        .handle::<Account, _>(&store, deposit(3, 25), at(30))
        .ready();
    let failed = reported(failed, &reports, "bookkeeping");
    assert_eq!(
        failed.status,
        Some(angzarr_proto::google::rpc::Code::Unavailable),
        "the store's failure: {failed:?}"
    );
    let _later = kernel
        .handle::<Account, _>(&store, deposit(4, 5), at(31))
        .ready();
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
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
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
                .handle::<Account, _>(inner, deposit(4, 5), at(31))
                .ready()
                .expect("the second command and its chain");
        });
    });
    kernel
        .handle::<Account, _>(&store, deposit(3, 25), at(30))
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
    crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ))
    .handle::<Account, _>(inner, deposit(4, 5), at(31))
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
    let kernel = crate::testing::Attended::new(Kernel::new(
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
        .handle::<Account, _>(&store, deposit(3, 25), at(30))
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

// ------------------------------- every output of a reaction is dispatched

/// A ledger whose handler faults (INTERNAL, a bug) for the first of
/// [`TwoLedgers`]' ledgers and records every other command.
struct FaultsFirstLedger;

impl crate::angzarr_router::cpb::CommandHandlerService for FaultsFirstLedger {
    fn handle<'a>(
        &'a self,
        request: &'a cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            let root = (request.command.cover.as_ref()).and_then(|cover| cover.root.clone());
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
                    events: vec![recorded.into_any()],
                    state: None,
                })),
                rules_version: "v2".to_string(),
                serialization: None,
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("the ledger takes no facts here") })
    }
}

/// The account's opening, under a policy answering two outputs (to the
/// first and second of [`TwoLedgers`]' ledgers), the first's handler
/// faulting ([`FaultsFirstLedger`]): the store
/// after.
fn first_of_two_outputs_faults() -> MemoryStore {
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
    let reports = crate::toys::Reports::new();
    let store = MemoryStore::new();
    let failure = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .told(reports.told())
        .handle::<Account, _>(
            &store,
            command(cover("account", 1), AccountCmd::Open.into_any()),
            at(30),
        )
        .ready();
    let failed = reported(failure, &reports, "unchecked");
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&failed.cause),
        "toy-ledger-fault",
        "the handler's bug: {failed:?}"
    );
    store
}

/// Each output of a reaction is dispatched on its own (angzarr-project's
/// policies.md §5): after a handler's bug on one output the others are still
/// delivered (C-1521). The position stays at the trigger: the first is not answered.
#[test]
fn a_faulting_output_does_not_lose_the_outputs_after_it() {
    let store = first_of_two_outputs_faults();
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
    assert_eq!(one_letter(&store).event.plain_sequence(), 0);
    assert_eq!(
        position(&store, "unchecked", &cover("account", 1)),
        0,
        "at the trigger"
    );
}

/// An output that fails (the store's failure, with retries off) holds its
/// event, the position not past it: the outputs after it are still
/// delivered (ruling 409).
#[test]
fn an_output_that_fails_holds_its_event_and_the_rest_are_delivered() {
    let plain = Arc::new(registry());
    let mut registry = registry();
    registry.declared_policy(TwoLedgers).unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ));
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    let account = cover("account", 1);
    crate::toys::caught_up(&store, &registry, &account);
    let before = position(store.inner(), "two-ledgers", &account);
    // The command's write lands, the first ledger's fails.
    store.fail(failing(1, Fault::Unavailable));
    let failed = kernel
        .handle::<Account, _>(&store, deposit(3, 5), at(30))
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
        before,
        "not past the trigger"
    );
}

/// Of a reaction's outputs, a store failure is the step's answer whatever
/// failed before it (owner's ruling "store wins everywhere", 2026-12-12):
/// here the first output's step fails on its own (its ledger down, retries
/// off) and the second's write meets the store's failure. Guards the
/// store's failure lost behind the first output's, the call answering a
/// step's failure as if the store were sound.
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
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ))
    .told(reports.told());
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    let account = cover("account", 1);
    crate::toys::caught_up(&store, &registry, &account);
    let before = position(store.inner(), "two-ledgers", &account);
    // The command's write lands; the first
    // output fails before writing; the second's write fails.
    store.fail(failing(1, Fault::Unavailable));
    let failure = kernel
        .handle::<Account, _>(&store, deposit(3, 5), at(30))
        .ready();
    let failed = reported(failure, &reports, "two-ledgers");
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&failed.cause),
        "ANGZARR_REASON_STORE_UNAVAILABLE",
        "the store's failure answered: {failed:?}"
    );
    let writes = store.writes();
    let refused = writes.iter().find(|write| !write.landed).expect("one");
    assert_eq!(
        refused.wrote.clone().map(|(stream, _)| stream),
        Some(two_ledgers(1)),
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
        before,
        "not past the trigger"
    );
}

/// A store failure keeping a policy step's dead letters is the step's
/// answer over the step's own failure (owner's ruling "store wins
/// everywhere", 2026-12-12): here the policy's bug is
/// dead-lettered with its position held, and the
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
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .told(reports.told());
    let store = Recording::default();
    opened(&store, &plain, 1, 0);
    let account = cover("account", 1);
    crate::toys::caught_up(&store, &registry, &account);
    let held = position(store.inner(), "unlucky", &account);
    // The command's write lands; the policy's letter's write fails.
    store.fail(failing(1, Fault::Unavailable));
    let failure = kernel
        .handle::<Account, _>(&store, deposit(3, 13), at(30))
        .ready();
    let failed = reported(failure, &reports, "unlucky");
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&failed.cause),
        "ANGZARR_REASON_STORE_UNAVAILABLE",
        "the store's failure told: {failed:?}"
    );
    assert_eq!(crate::toys::letters(store.inner()), [], "not kept");
    assert_eq!(position(store.inner(), "unlucky", &account), held, "held");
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
