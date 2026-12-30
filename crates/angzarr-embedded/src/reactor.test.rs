//! A reactor (decision 14.173) as the kernel runs it, on a policy's step:
//! registered by its descriptor, delivered one trigger at a time, served
//! and on tasks alike, a verdict taken before every effect, its outputs
//! keyed by their reaction ids, and nothing it handled handed again.

use crate::Remote;
use crate::Settings;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::trace::{taken, OpenTelemetry, TraceContext};
use angzarr_router::cpb;
use angzarr_router::cpb::ReactorService;
use angzarr_router::error::{CodedError, RetryableStatus};
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;

use crate::event_handlers::tests::reads;
use crate::toys::prelude::*;
use crate::toys::Edit as _;
use crate::toys::RECORD;
use crate::toys::{at, cover, ledger, ledger_root, opened, registry, AccountCmd, AccountEvent};
use crate::traced::Traced;
use crate::v1::{ComponentKind, Cover, EventBook, EventRef, Sequence};
use crate::{Kernel, Misconfigured, Payload as _, Registry, WireTime};

/// The reactor every test registers.
const BOOKER: &str = "booker";

/// What the outside world saw of a reactor, in order.
#[derive(Clone, Debug, PartialEq)]
enum Seen {
    /// A verdict asked: of a trigger (its sequence) or a refusal, with the
    /// key it was handed.
    Asked(Option<u64>, Option<crate::v1::Uuid>),
    /// An effect run on a trigger (its sequence), with its key.
    Booked(u64, Option<crate::v1::Uuid>),
    /// An effect run on a refusal, with its key.
    Compensated(Option<crate::v1::Uuid>),
}

/// How a toy reactor's verdict answers a trigger's book: a closure over
/// the outputs its effect would answer.
type Verdicts =
    Arc<dyn Fn(Vec<cpb::Output>) -> Result<cpb::VerdictResponse, CodedError> + Send + Sync>;

/// A reactor booking a carrier for each account event it is handed: its
/// effect logs the booking and answers a ledger `Record` of the event's
/// sequence and cents (a deposit's, else 0); its verdict answers as it is
/// told.
#[derive(Clone)]
struct Booker {
    seen: Arc<Mutex<Vec<Seen>>>,
    verdicts: Verdicts,
    /// The cents of each Record it answers, over the trigger's own.
    cents: Option<i64>,
    /// What it answers its trigger's event 0 with in place of a Record,
    /// and any other event with nothing.
    back: Option<cpb::Output>,
    /// Every refusal its effect was handed.
    refusals: Arc<Mutex<Vec<crate::v1::RefusedCommand>>>,
    /// Beside each call about a refusal, the place in a trace that it brought.
    places: Arc<Mutex<Vec<Option<Arc<TraceContext>>>>>,
}

impl Booker {
    fn new(
        verdicts: impl Fn(Vec<cpb::Output>) -> Result<cpb::VerdictResponse, CodedError>
            + Send
            + Sync
            + 'static,
    ) -> Booker {
        Booker {
            seen: Arc::default(),
            verdicts: Arc::new(verdicts),
            cents: None,
            back: None,
            refusals: Arc::default(),
            places: Arc::default(),
        }
    }

    /// A reactor answering DELIVER.
    fn delivering() -> Booker {
        Booker::new(|_| Ok(verdict(cpb::ReactorVerdict::Deliver, Vec::new())))
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    /// The sequences of the triggers its effect ran on, in order.
    fn booked(&self) -> Vec<u64> {
        let booked = self.seen().into_iter().filter_map(|seen| match seen {
            Seen::Booked(sequence, _) => Some(sequence),
            _ => None,
        });
        booked.collect()
    }

    /// What its effect answers for `book`: one output per event.
    fn outputs(&self, book: &EventBook) -> Vec<cpb::Output> {
        book.pages
            .iter()
            .flat_map(|page| self.output(page))
            .collect()
    }

    /// What its effect answers for `page`.
    fn output(&self, page: &crate::v1::EventPage) -> Vec<cpb::Output> {
        let at = page.sequence.unwrap_or_default();
        if let Some(back) = &self.back {
            let first = (at.sequence == 0).then(|| back.clone());
            return angzarr_router::caused_by(first.into_iter().collect(), at);
        }
        let deposited = angzarr_router::page_event(page)
            .and_then(|any| AccountEvent::from_any(any).ok())
            .map_or(0, |event| match event {
                AccountEvent::Deposited(cents) => cents,
                _ => 0,
            });
        let record = ledger::Record {
            source_sequence: at.sequence,
            cents: self.cents.unwrap_or(deposited),
        };
        let output = angzarr_router::policy::command(Some(ledger_root()), record.into_any());
        angzarr_router::caused_by(vec![output], at)
    }
}

impl ReactorService for Booker {
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactorTrigger,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(async move {
            let book = req.trigger.clone().unwrap_or_default();
            for page in &book.pages {
                let at = page.sequence.unwrap_or_default().sequence;
                let key = req.key.clone();
                self.seen.lock().unwrap().push(Seen::Booked(at, key));
            }
            Ok(cpb::ReactorResponse {
                outputs: self.outputs(&book),
            })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        req: &'a cpb::ReactorRefusal,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move {
            self.places.lock().unwrap().push(taken());
            self.seen
                .lock()
                .unwrap()
                .push(Seen::Compensated(req.key.clone()));
            let refused = req.refusal.clone().unwrap_or_default();
            self.refusals.lock().unwrap().push(refused);
            Ok(cpb::HandleRefusalResponse::default())
        })
    }

    fn verdict<'a>(
        &'a self,
        req: &'a cpb::VerdictRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        Box::pin(async move {
            use cpb::verdict_request::Cause;
            let (at, key, outputs) = match &req.cause {
                Some(Cause::Trigger(trigger)) => {
                    let book = trigger.trigger.clone().unwrap_or_default();
                    (sequence_of(&book), trigger.key.clone(), self.outputs(&book))
                }
                Some(Cause::Refusal(refusal)) => {
                    self.places.lock().unwrap().push(taken());
                    (None, refusal.key.clone(), Vec::new())
                }
                None => (None, None, Vec::new()),
            };
            self.seen.lock().unwrap().push(Seen::Asked(at, key));
            (self.verdicts)(outputs)
        })
    }
}

/// A reactor declared idempotent: its effects alone, no verdict of its own.
/// A reactor reads its sources' events as a policy or projector does, so
/// an aggregate it reads, made remote after it registered, is refused
/// (`ANGZARR_REASON_REMOTE_SOURCE`, naming it): a remote aggregate's
/// events are its coordinator's, never read here, and the reactor would
/// never run. Guards a reactor left out of the readers a remote
/// aggregate is held to.
#[test]
fn an_aggregate_a_reactor_reads_is_refused_as_remote() {
    let mut held = registry();
    let mut reading = descriptor(BOOKER, false);
    if let Some(crate::v1::component_descriptor::Kind::Reactor(declared)) = &mut reading.kind {
        declared.input_aggregates = vec!["bank".to_string()];
    }
    held.reactor(reading, Booker::delivering()).unwrap();
    assert_eq!(
        held.remote("bank", Remote::new(crate::toys::Elsewhere))
            .err(),
        Some(Misconfigured::RemoteSource {
            aggregate: "bank".to_string(),
            component: BOOKER.to_string(),
        })
    );
    assert!(!held.catalog().is_remote("bank"), "nothing listed");
}

struct Mailer(Booker);

impl ReactorService for Mailer {
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactorTrigger,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(async move { self.0.react(req, Deadline::NONE).await })
    }
}

/// The verdict `verdict`, carrying `outputs`.
fn verdict(verdict: cpb::ReactorVerdict, outputs: Vec<cpb::Output>) -> cpb::VerdictResponse {
    cpb::VerdictResponse {
        verdict: verdict.into(),
        outputs,
    }
}

/// The plain sequence of the one stored event `book` holds.
fn sequence_of(book: &EventBook) -> Option<u64> {
    let first = book.pages.first()?;
    first.sequence.map(|at| at.sequence)
}

/// The reactor `name`'s descriptor: reading the account's events, sending
/// the ledger's `Record`, declared idempotent or not.
fn descriptor(name: &str, idempotent: bool) -> crate::v1::ComponentDescriptor {
    crate::v1::ComponentDescriptor {
        name: name.to_string(),
        rules_version: crate::toys::TOY_RULES.to_string(),
        kind: Some(crate::v1::component_descriptor::Kind::Reactor(
            crate::v1::ReactorDescriptor {
                input_aggregates: vec!["account".to_string()],
                sends: vec![<ledger::Record as prost::Name>::full_name()],
                idempotent,
                shared_facts: Vec::new(),
            },
        )),
    }
}

/// The toys' registry with `booker` registered as [`BOOKER`].
fn with(booker: &Booker) -> Registry {
    let mut held = registry();
    held.reactor(descriptor(BOOKER, false), booker.clone())
        .unwrap();
    held
}

/// Account 1's stream.
fn account() -> Cover {
    cover("account", 1)
}

/// The trigger key of account 1's event at `sequence` for [`BOOKER`].
fn key(sequence: u64) -> Option<crate::v1::Uuid> {
    let trigger = EventRef {
        stream: Some(account()),
        sequence: Some(Sequence::at(sequence)),
    };
    crate::ids::trigger_key(&trigger, BOOKER).ok()
}

/// The ledger every Record is booked into.
fn the_ledger() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    }
}

/// The ledger's Records: each its source sequence and the id of the
/// command that recorded it.
fn ledger_records(store: &MemoryStore) -> Vec<(u64, Option<crate::v1::Uuid>)> {
    let recorded = pages(store, &the_ledger()).into_iter().filter_map(|page| {
        let any = angzarr_router::page_event(&page)?;
        let record = <ledger::Recorded as prost::Message>::decode(&any.value[..]).ok()?;
        let id = match page.meta.and_then(|meta| meta.causation) {
            Some(crate::v1::event_meta::Causation::Command(cause)) => cause.command_id,
            _ => None,
        };
        Some((record.source_sequence, id))
    });
    recorded.collect()
}

/// The reaction id of [`BOOKER`]'s Record on account 1's event at
/// `sequence`.
fn reaction(sequence: u64) -> Option<crate::v1::Uuid> {
    let trigger = EventRef {
        stream: Some(account()),
        sequence: Some(Sequence::at(sequence)),
    };
    let to = the_ledger();
    crate::ids::reaction_id(&trigger, BOOKER, crate::toys::placed(&to, RECORD, 0)).ok()
}

/// Every letter the store keeps: its last reason's key and the kind of the
/// component that failed.
fn letters(store: &MemoryStore) -> Vec<(String, ComponentKind)> {
    let kept = crate::toys::letters(store).into_iter();
    kept.map(|letter| {
        (
            crate::toys::last_code(&letter).to_string(),
            letter.handler_kind,
        )
    })
    .collect()
}

/// `kernel`'s registry's receivers handed account 1's events once `live` has
/// committed them, and told of them again for as long as a failed step leaves
/// `done` untrue, which it is by the third time.
async fn served<S>(store: &S, kernel: &Kernel, live: impl FnOnce(), mut done: impl FnMut() -> bool)
where
    S: crate::Store
        + angzarr_ports::DeadLetterStore
        + angzarr_ports::Delete
        + angzarr_ports::CommitNotify
        + Clone
        + 'static,
{
    live();
    let attended = crate::testing::Attended::new(kernel.clone());
    attended.told_of(store, &[account()]).await.unwrap();
    for _ in 0..3 {
        if done() {
            return;
        }
        attended.told_of(store, &[account()]).await.unwrap();
    }
    assert!(done(), "still owed");
}

/// Account 1 opened, then 5 deposited, written through a registry with no
/// reactor, so nothing reacts to them while they are written.
fn opened_plainly(store: &MemoryStore) {
    opened(store, &Arc::new(registry()), 1, 5);
}

// ------------------------------------------------------------ registration

/// A reactor is registered by its descriptor, as a reader: listed as a
/// reactor, its name a reader's, and refused as a reader is (a name taken,
/// no source), for a descriptor of another kind, and for a verdict its
/// declaration does not call for. Guards a reactor declared idempotent
/// given a verdict the runtime would never ask, and one not declared so
/// given none, whose effect would then run unasked.
#[test]
fn a_reactor_is_registered_by_its_descriptor_and_refused_as_a_reader_is() {
    let booker = Booker::delivering();
    let held = with(&booker);
    assert_eq!(held.kind_of(BOOKER), Some(ComponentKind::Reactor));
    assert!(held.catalog().unnamed(BOOKER).is_err());

    let mut again = with(&booker);
    let taken = again
        .reactor(descriptor(BOOKER, false), booker.clone())
        .err();
    let named = |component: &str| component.to_string();
    assert_eq!(
        taken,
        Some(Misconfigured::DuplicateComponent {
            component: named(BOOKER)
        })
    );

    let reactor_kind = ComponentKind::Reactor.as_str_name().to_string();
    let mut idempotent = registry();
    let refused = idempotent
        .reactor(descriptor("mailer", true), booker.clone())
        .err();
    let not_its = Some(Misconfigured::DescriptorNotItsComponent {
        component: named("mailer"),
        kind: reactor_kind.clone(),
    });
    assert_eq!(
        refused, not_its,
        "an idempotent reactor implements no verdict"
    );
    let mut asked = registry();
    let refused = asked.idempotent_reactor(descriptor("mailer", false), Mailer(booker.clone()));
    assert_eq!(refused.err(), not_its, "one not declared so must");

    let mut sourceless = registry();
    let mut none = descriptor("nowhere", false);
    if let Some(crate::v1::component_descriptor::Kind::Reactor(declared)) = &mut none.kind {
        declared.input_aggregates.clear();
    }
    assert_eq!(
        sourceless.reactor(none, booker.clone()).err(),
        Some(Misconfigured::NoInputAggregate {
            component: named("nowhere"),
            kind: reactor_kind,
        })
    );

    let mut other = registry();
    let policy = crate::toys::policy_descriptor(BOOKER, &["account"], &[] as &[&str]);
    assert!(matches!(
        other.reactor(policy, booker).err(),
        Some(Misconfigured::DescriptorNoKind { .. })
    ));
}

// ------------------------------------------------------------ delivery

/// Run on its trigger's commit, a
/// reactor's effect runs once per stored event, handed that one event and
/// its key, and its outputs land at the aggregate their type's declaration
/// names, each under its reaction id; its position moves past each.
#[test]
fn a_reactors_effect_runs_once_per_trigger_and_its_outputs_land() {
    let store = MemoryStore::new();
    let booker = Booker::delivering();
    let registry = Arc::new(with(&booker));
    opened(&store, &registry, 1, 5);
    let booked: Vec<Seen> = (booker.seen().into_iter())
        .filter(|seen| matches!(seen, Seen::Booked(..)))
        .collect();
    assert_eq!(booked, [Seen::Booked(0, key(0)), Seen::Booked(1, key(1))]);
    assert_eq!(ledger_records(&store), [(0, reaction(0)), (1, reaction(1))]);
    assert_eq!(position(&store, BOOKER, &account()), 2);
}

/// Decision 14.173: a reactor's private state is its own and rebuildable,
/// and rebuilding it runs no effect. A reactor restarted afresh (a new
/// instance, its state empty) is handed only what its
/// position has not passed: the event committed after it, never those it
/// handled before.
#[tokio::test]
async fn a_restarted_reactor_runs_no_effect_for_what_it_handled() {
    let store = MemoryStore::new();
    let first = Booker::delivering();
    let registry = Arc::new(with(&first));
    let kernel =
        Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()));
    let store = &store;
    let past = |at| move || position(store, BOOKER, &account()) >= at;
    served(store, &kernel, || opened_plainly(store), past(2)).await;
    assert_eq!(first.booked(), [0, 1]);

    let rebuilt = Booker::delivering();
    let again = Arc::new(with(&rebuilt));
    let kernel = Kernel::new(Settings::new(again.clone()).on_retryable(crate::toys::no_retries()));
    let deposit = || {
        let book = crate::toys::command(account(), AccountCmd::Deposit(7).into_any()).id(3);
        crate::toys::handle::<crate::toys::Account>(
            store,
            &Arc::new(crate::toys::registry()),
            book,
            at(30),
        )
        .unwrap();
    };
    served(store, &kernel, deposit, past(3)).await;
    assert_eq!(rebuilt.booked(), [2], "only the event it had not handled");
    assert_eq!(
        first.booked(),
        [0, 1],
        "the first instance ran nothing more"
    );
}

/// A reactor's answer is checked as a policy's: an output its sends do not
/// list is its bug, INTERNAL ANGZARR_REASON_UNDECLARED_OUTPUT, dead-lettered
/// from the reactor, and nothing of the answer is sent.
#[tokio::test]
async fn a_reactors_undeclared_output_is_refused_and_nothing_is_sent() {
    let store = MemoryStore::new();
    let booker = Booker::delivering();
    let mut registry = registry();
    let mut undeclared = descriptor(BOOKER, false);
    if let Some(crate::v1::component_descriptor::Kind::Reactor(declared)) = &mut undeclared.kind {
        declared.sends = vec!["toy.ledger.cmd.v1.Other".to_string()];
    }
    registry.reactor(undeclared, booker.clone()).unwrap();
    let registry = Arc::new(registry);
    let kernel =
        Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()));
    let lettered = || !letters(&store).is_empty();
    served(&store, &kernel, || opened_plainly(&store), lettered).await;
    assert_eq!(ledger_records(&store), [], "nothing sent");
    assert_eq!(
        letters(&store),
        [(
            "ANGZARR_REASON_UNDECLARED_OUTPUT".to_string(),
            ComponentKind::Reactor
        )]
    );
}

// ------------------------------------------------------------ the verdict

/// Decision 14.173: before every effect the verdict is asked, handed the
/// trigger and its stable key exactly as the effect is; DELIVER runs it.
#[tokio::test]
async fn a_deliver_verdict_is_asked_with_the_triggers_key_before_its_effect() {
    let store = MemoryStore::new();
    let booker = Booker::delivering();
    let registry = Arc::new(with(&booker));
    let kernel =
        Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()));
    let past = || position(&store, BOOKER, &account()) >= 2;
    served(&store, &kernel, || opened_plainly(&store), past).await;
    assert_eq!(
        booker.seen(),
        [
            Seen::Asked(Some(0), key(0)),
            Seen::Booked(0, key(0)),
            Seen::Asked(Some(1), key(1)),
            Seen::Booked(1, key(1)),
        ]
    );
}

/// Decision 14.173: SKIP says the effect is applied already. It is not
/// run; the trigger is handled, its position past it, and the outputs the
/// verdict carries are sent under their usual reaction ids.
#[tokio::test]
async fn a_skip_verdict_runs_no_effect_and_its_outputs_are_sent() {
    let store = MemoryStore::new();
    let booker = Booker::new(|outputs| Ok(verdict(cpb::ReactorVerdict::Skip, outputs)));
    let registry = Arc::new(with(&booker));
    let kernel =
        Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()));
    let past = || position(&store, BOOKER, &account()) >= 2;
    served(&store, &kernel, || opened_plainly(&store), past).await;
    assert_eq!(booker.booked(), [0u64; 0], "no effect run");
    assert_eq!(ledger_records(&store), [(0, reaction(0)), (1, reaction(1))]);
}

/// Decision 14.173: a SKIP's outputs are checked as React's are. One its
/// sends do not list is the reactor's bug, ANGZARR_REASON_UNDECLARED_OUTPUT,
/// and nothing is sent (C-1296).
#[tokio::test]
async fn an_undeclared_output_a_skip_carries_is_refused() {
    let store = MemoryStore::new();
    let booker = Booker::new(|_| {
        let stray = crate::toys::AccountFact::PaymentReceived(1).into_any();
        let output = angzarr_router::policy::fact(account().root, stray);
        let caused = angzarr_router::caused_by(vec![output], Sequence::at(0));
        Ok(verdict(cpb::ReactorVerdict::Skip, caused))
    });
    let registry = Arc::new(with(&booker));
    let kernel =
        Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()));
    let lettered = || !letters(&store).is_empty();
    served(&store, &kernel, || opened_plainly(&store), lettered).await;
    assert_eq!(booker.booked(), [0u64; 0], "no effect run");
    assert_eq!(ledger_records(&store), [], "nothing sent");
    assert_eq!(
        letters(&store),
        [(
            "ANGZARR_REASON_UNDECLARED_OUTPUT".to_string(),
            ComponentKind::Reactor
        )]
    );
}

/// Decision 14.173: a verdict that fails (the outside system unreachable)
/// is the event's failure: the effect not run, and the position still at the
/// trigger, whose letter says so.
#[tokio::test]
async fn a_failed_verdict_leaves_its_trigger_unhandled() {
    let store = MemoryStore::new();
    let booker = Booker::new(|_| {
        let unreachable = RetryableStatus::Unavailable;
        Err(CodedError::retryable_bug(
            unreachable,
            "toy-carrier-unreachable",
            [],
        ))
    });
    let registry = Arc::new(with(&booker));
    let kernel =
        Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()));
    let settled = || !booker.seen().is_empty();
    served(&store, &kernel, || opened_plainly(&store), settled).await;
    assert_eq!(booker.booked(), [0u64; 0], "no effect run");
    assert_eq!(ledger_records(&store), [], "nothing sent");
    assert_eq!(position(&store, BOOKER, &account()), 0, "the position held");
    let failed = "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR".to_string();
    assert_eq!(letters(&store), [(failed, ComponentKind::Reactor)]);
}

/// Decision 14.173: a verdict left unset, or a DELIVER carrying outputs, is
/// the reactor's bug, INTERNAL ANGZARR_REASON_REACTOR_VERDICT_INVALID: the
/// effect not run, the trigger dead-lettered and
/// its stream held at it. Neither is ever read as DELIVER or SKIP.
#[tokio::test]
async fn an_invalid_verdict_is_the_reactors_bug() {
    let unset: fn(Vec<cpb::Output>) -> Result<cpb::VerdictResponse, CodedError> =
        |_| Ok(verdict(cpb::ReactorVerdict::Unspecified, Vec::new()));
    let delivering_outputs: fn(Vec<cpb::Output>) -> Result<cpb::VerdictResponse, CodedError> =
        |outputs| Ok(verdict(cpb::ReactorVerdict::Deliver, outputs));
    for (answer, named) in [
        (unset, "unset"),
        (delivering_outputs, "DELIVER with outputs"),
    ] {
        let store = MemoryStore::new();
        let booker = Booker::new(answer);
        let registry = Arc::new(with(&booker));
        let kernel =
            Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()));
        let lettered = || !letters(&store).is_empty();
        served(&store, &kernel, || opened_plainly(&store), lettered).await;
        assert_eq!(booker.booked(), [0u64; 0], "{named}: no effect run");
        assert_eq!(ledger_records(&store), [], "{named}: nothing sent");
        assert_eq!(
            letters(&store),
            [(
                "ANGZARR_REASON_REACTOR_VERDICT_INVALID".to_string(),
                ComponentKind::Reactor
            )],
            "{named}"
        );
        assert_eq!(position(&store, BOOKER, &account()), 0, "{named}: stays");
    }
}

/// Decision 14.173: nothing is written before the effect, so a trigger
/// whose step failed after its effect (its write lost) is handed again,
/// and the verdict is asked again. The reactor that knows its effect is
/// applied answers SKIP with its outputs: the effect runs once, and the
/// outputs land once, under the reaction ids the first delivery's would
/// have had.
#[tokio::test]
async fn a_trigger_handed_again_after_its_effect_is_verdicted_again() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let booker = Booker::new({
        let asked = Arc::new(Mutex::new(0u32));
        move |outputs| {
            let mut asked = asked.lock().unwrap();
            *asked += 1;
            match *asked {
                1 => Ok(verdict(cpb::ReactorVerdict::Deliver, Vec::new())),
                _ => Ok(verdict(cpb::ReactorVerdict::Skip, outputs)),
            }
        }
    });
    let registry = Arc::new(with(&booker));
    let kernel =
        Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()));
    let inner = store.inner();
    let live = || {
        let book = crate::toys::command(account(), AccountCmd::Open.into_any()).id(1);
        crate::toys::handle::<crate::toys::Account>(
            inner,
            &Arc::new(crate::toys::registry()),
            book,
            at(10),
        )
        .unwrap();
        // The step's one write, after the effect, is lost.
        store.fail([Fault::Unavailable]);
    };
    let past = || position(inner, BOOKER, &account()) >= 1;
    served(&store, &kernel, live, past).await;
    assert_eq!(booker.booked(), [0], "the effect ran once");
    let asked = (booker.seen().into_iter())
        .filter(|seen| matches!(seen, Seen::Asked(..)))
        .count();
    assert_eq!(asked, 2, "the verdict asked at each delivery");
    assert_eq!(ledger_records(inner), [(0, reaction(0))], "recorded once");
}

/// Decision 14.173: an output already recorded at its destination, its
/// trigger handed again (the reactor's position not moved past it), is
/// sent again under the same reaction id and answered DUPLICATE: the
/// destination holds it once (C-1293).
#[tokio::test]
async fn an_output_sent_again_under_its_reaction_id_is_recorded_once() {
    let store = MemoryStore::new();
    let booker = Booker::new(|outputs| Ok(verdict(cpb::ReactorVerdict::Skip, outputs)));
    let registry = Arc::new(with(&booker));
    let kernel =
        Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()));
    let live = || {
        let book = crate::toys::command(account(), AccountCmd::Open.into_any()).id(1);
        crate::toys::handle::<crate::toys::Account>(
            &store,
            &Arc::new(crate::toys::registry()),
            book,
            at(10),
        )
        .unwrap();
        // What the earlier delivery sent landed; its position did not move.
        let record = ledger::Record {
            source_sequence: 0,
            cents: 0,
        };
        let mut sent = crate::toys::command(the_ledger(), record.into_any());
        if let Some(page) = sent.page.as_mut() {
            page.command_id = reaction(0);
        }
        crate::toys::handle::<crate::toys::Ledger>(
            &store,
            &Arc::new(crate::toys::registry()),
            sent,
            at(11),
        )
        .unwrap();
    };
    let past = || position(&store, BOOKER, &account()) >= 1;
    served(&store, &kernel, live, past).await;
    assert_eq!(ledger_records(&store), [(0, reaction(0))], "held once");
}

/// Decision 14.173: a reactor declared idempotent implements no verdict
/// and is never asked: its runtime answers DELIVER in the verdict's place,
/// so every delivery runs its effect, a redelivery's included, with the
/// same key; its outputs' reaction ids make the resend a duplicate.
#[tokio::test]
async fn an_idempotent_reactor_is_never_asked_and_runs_on_every_delivery() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let store = FaultyStore::new(MemoryStore::new());
    let booker = Booker::new(|_| panic!("an idempotent reactor's verdict is never asked"));
    let mut registry = registry();
    let mailer = Mailer(booker.clone());
    registry
        .idempotent_reactor(descriptor(BOOKER, true), mailer)
        .unwrap();
    let registry = Arc::new(registry);
    let kernel =
        Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()));
    let inner = store.inner();
    let live = || {
        let book = crate::toys::command(account(), AccountCmd::Open.into_any()).id(1);
        crate::toys::handle::<crate::toys::Account>(
            inner,
            &Arc::new(crate::toys::registry()),
            book,
            at(10),
        )
        .unwrap();
        store.fail([Fault::Unavailable]);
    };
    let past = || position(inner, BOOKER, &account()) >= 1;
    served(&store, &kernel, live, past).await;
    assert_eq!(
        booker.seen(),
        [Seen::Booked(0, key(0)), Seen::Booked(0, key(0))],
        "run at each delivery, with one key, never asked"
    );
    assert_eq!(ledger_records(inner), [(0, reaction(0))], "recorded once");
}

/// Decision 14.173: HandleRefusal is an effect, so the verdict is asked
/// before it too, handed the refusal and its key (the refused command's
/// id, with the reactor's name): a refused command's compensation runs
/// only on DELIVER.
#[tokio::test]
async fn a_refusal_is_verdicted_before_its_effect() {
    let store = MemoryStore::new();
    let mut booker = Booker::delivering();
    // Over the ledger's limit: the ledger refuses the Record.
    booker.cents = Some(crate::toys::LEDGER_LIMIT + 1);
    let registry = Arc::new(with(&booker));
    let kernel =
        Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()));
    let live = || {
        let book = crate::toys::command(account(), AccountCmd::Open.into_any()).id(1);
        crate::toys::handle::<crate::toys::Account>(
            &store,
            &Arc::new(crate::toys::registry()),
            book,
            at(10),
        )
        .unwrap();
    };
    let compensated = || (booker.seen().iter()).any(|seen| matches!(seen, Seen::Compensated(..)));
    served(&store, &kernel, live, compensated).await;
    let refused = reaction(0).expect("the refused command's id");
    let refusal_key = crate::ids::callback_key(&refused, BOOKER).ok();
    assert_eq!(
        booker.seen(),
        [
            Seen::Asked(Some(0), key(0)),
            Seen::Booked(0, key(0)),
            Seen::Asked(None, refusal_key.clone()),
            Seen::Compensated(refusal_key),
        ]
    );
}

/// Why (C-2402): a reactor in a process of its own goes on with the trace in which it
/// is asked: about a refusal, under the `verdict` and the `act` that are for it.
#[tokio::test]
async fn a_reactor_is_asked_about_a_refusal_in_the_trace_of_the_step() {
    let traced = Traced::new();
    let _installed = tracing::dispatcher::set_default(&traced.dispatch());
    let store = MemoryStore::new();
    let mut booker = Booker::delivering();
    booker.cents = Some(crate::toys::LEDGER_LIMIT + 1);
    let settings = Settings::new(Arc::new(with(&booker)));
    let settings = settings.on_retryable(crate::toys::no_retries());
    let kernel = Kernel::new(settings.traces(Arc::new(OpenTelemetry)));
    let compensated = || (booker.seen().iter()).any(|seen| matches!(seen, Seen::Compensated(..)));
    served(&store, &kernel, || opened_plainly(&store), compensated).await;
    let places = booker.places.lock().unwrap().clone().into_iter();
    let places = places.map(|place| place.expect("a place").traceparent.clone());
    let places: Vec<_> = places.take(2).collect();
    let steps = ["verdict", "act"].map(|name| {
        let step = traced.named(name).remove(1);
        format!("00-{}-{}-01", step.trace, step.id)
    });
    assert_eq!(places, steps, "after those of the event itself");
}

// --------------------------------------------------------- its own stream

/// Decision 14.184, C-1436: a reactor reports what its effect came to back
/// to the stream that triggered it, as a fact or a command, after running
/// its effect or on a SKIP. Guards the kernel refusing it as it refuses a
/// policy, so that a booking could never be recorded on what it was for.
#[test]
fn a_reactor_reports_back_to_the_stream_that_triggered_it() {
    let fact = || {
        let paid = crate::toys::AccountFact::PaymentReceived(1).into_any();
        angzarr_router::policy::fact(account().root, paid)
    };
    let command = || {
        let deposit = AccountCmd::Deposit(1).into_any();
        angzarr_router::policy::command(account().root, deposit)
    };
    let delivering = Booker::delivering;
    let skipping = || Booker::new(|outputs| Ok(verdict(cpb::ReactorVerdict::Skip, outputs)));
    for (named, back, mut booker) in [
        ("a fact", fact(), delivering()),
        ("a command", command(), delivering()),
        ("a SKIP's fact", fact(), skipping()),
    ] {
        booker.back = Some(back);
        let store = MemoryStore::new();
        let mut registry = registry();
        let mut declared = descriptor(BOOKER, false);
        if let Some(crate::v1::component_descriptor::Kind::Reactor(reactor)) = &mut declared.kind {
            reactor.sends = crate::toys::sends!(
                crate::toys::account::cmd::Deposit,
                crate::toys::account::fact::PaymentReceived
            )
            .to_vec();
        }
        registry.reactor(declared, booker.clone()).unwrap();
        let registry = Arc::new(registry);
        opened(&store, &registry, 1, 5);
        assert_eq!(letters(&store), [], "{named}: nothing dead-lettered");
        assert_eq!(
            pages(&store, &account()).len(),
            3,
            "{named}: opened, what came back, deposited"
        );
        assert_eq!(position(&store, BOOKER, &account()), 3, "{named}");
    }
}

// ------------------------------------------------ what a step reads

/// Why (ruling 442; the owner: no network read for every event delivered): each step
/// that an event takes has the event that came, and asks the store for it no more: a
/// projector's, a policy's and its output, a reactor's verdict and its effect, and that
/// of an event that ends as a dead letter.
#[tokio::test(start_paused = true)]
async fn no_step_of_an_event_that_came_reads_it_from_the_store() {
    use crate::event_handler::tests::{bug, Scripted, World};
    let (view, policy) = (Scripted::default(), Scripted::default());
    let failing = Scripted::failing([bug()]);
    let booker = Booker::delivering();
    let worlds = [
        (World::projecting(&view), 0, 0),
        (World::reacting(&policy), 0, 1),
        (World::reacting(&failing), 1, 0),
        (World::new(with(&booker), |settings| settings), 0, 1),
    ];
    let loads = {
        let store = FaultyStore::new(Arc::new(MemoryStore::new()));
        let read = reads(&store);
        let record = crate::pack(&ledger::Record::default());
        let command = crate::toys::command(cover("ledger", 1), record);
        let kernel = Kernel::new(Settings::new(registry()));
        let handled = kernel.handle::<crate::toys::Ledger, _>(&store, command, at(30));
        crate::toys::accepted(handled.await.expect("handled"));
        read.load(Ordering::SeqCst)
    };
    assert_eq!(loads, 1);
    for (nth, (world, letters, booked)) in worlds.into_iter().enumerate() {
        let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
        let handlers = world.running_over(&store).await;
        let read = reads(&store);
        world.commit(1).await;
        handlers.quiet().await;
        let ends = (world.letters().len(), world.booked());
        assert_eq!(ends, (letters, booked), "{nth}");
        // What it sends loads its own target, as any message does.
        assert_eq!(read.load(Ordering::SeqCst), booked * loads, "{nth}");
    }
    assert_eq!((view.handed(), policy.handed()), (vec![0], vec![0]));
    assert_eq!((failing.handed(), booker.booked()), (vec![0], vec![0]));
    let asked = booker
        .seen()
        .iter()
        .filter(|s| matches!(s, Seen::Asked(..)))
        .count();
    assert_eq!(asked, 1, "a verdict");
}

// ------------------------------------------------------------ alone

/// What a reactor is handed for account 1's deposit at `sequence`.
fn handed(sequence: u64) -> cpb::EventCall {
    let deposited = crate::v1::EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(crate::v1::event_page::Body::Event(
            AccountEvent::Deposited(1).into_any(),
        )),
        ..Default::default()
    };
    cpb::EventCall {
        cover: account(),
        event: deposited,
        ..Default::default()
    }
}

/// Why (Editions, "Built now"; ruling 417): a reactor acts on the outside, and
/// would take a trial for the real thing. An event, and a command that came
/// back, whose stream names an edition are refused with the router's reason
/// before its verdict or its effect sees them; the empty name is one too.
#[test]
fn what_names_an_edition_is_refused_before_the_reactor_sees_it() {
    let booker = Booker::delivering();
    let effects = Arc::new(booker.clone());
    let (reacting, _) =
        crate::reactor::Reacting::new(descriptor(BOOKER, false), effects, false).unwrap();
    for edition in ["what-if", ""] {
        let trial = crate::toys::cover_in("account", 1, edition);
        let mut event = handed(1);
        event.cover = trial.clone();
        let command = crate::toys::command(trial, AccountCmd::Open.into_any());
        let to_a_trial = crate::v1::RefusedCommand {
            trigger: Some(crate::toys::handed(&handed(1))),
            command: Some(command),
            ..Default::default()
        };
        let for_a_trial = crate::v1::RefusedCommand {
            trigger: Some(crate::toys::handed(&event)),
            ..Default::default()
        };
        let told = |refused| {
            let answer = cpb::PolicyService::handle_refusal(&reacting, refused, Deadline::NONE);
            crate::testing::block_on_ready(answer).err()
        };
        let reacted = cpb::PolicyService::react(&reacting, &event, Deadline::NONE);
        let expected = CodedError::new(
            angzarr_router::error::Code::InvalidArgument,
            "angzarr-router-unknown-edition",
            [("edition".to_string(), edition.to_string())],
        );
        for refused in [
            crate::testing::block_on_ready(reacted).err(),
            told(&to_a_trial),
            told(&for_a_trial),
        ] {
            assert_eq!(refused.as_ref(), Some(&expected));
        }
    }
    assert_eq!(booker.seen(), [], "neither asked nor run");
}

/// Why (reactors.md section 5): a SKIP on a refusal stands in for what the
/// callback would have answered, one compensation or none, so it may bring no
/// more: a second fact could be lost to a crash after the first, and a command
/// could be refused in turn. More is the reactor's bug, and the effect does not
/// run.
#[test]
fn a_skip_on_a_refusal_brings_one_compensation_or_none() {
    let paid = || crate::toys::AccountFact::PaymentReceived(1).into_any();
    let fact = || angzarr_router::policy::fact(None, paid());
    let command = || angzarr_router::policy::command(account().root, paid());
    let answered = |compensation| {
        Ok(cpb::HandleRefusalResponse {
            compensation,
            serialization: None,
        })
    };
    let invalid = || Err("ANGZARR_REASON_REACTOR_VERDICT_INVALID".to_string());
    for (outputs, expected) in [
        (vec![], answered(None)),
        (vec![fact()], answered(Some(paid()))),
        (vec![fact(), fact()], invalid()),
        (vec![command()], invalid()),
        (vec![cpb::Output::default()], invalid()),
    ] {
        let brought = outputs.clone();
        let booker = Booker::new(move |_| Ok(verdict(cpb::ReactorVerdict::Skip, brought.clone())));
        let effects = Arc::new(booker.clone());
        let (reacting, _) =
            crate::reactor::Reacting::new(descriptor(BOOKER, false), effects, false).unwrap();
        let refused = crate::v1::RefusedCommand::default();
        let told = cpb::PolicyService::handle_refusal(&reacting, &refused, Deadline::NONE);
        let told = crate::testing::block_on_ready(told).map_err(|error| error.key);
        assert_eq!(told, expected, "{outputs:?}");
        assert_eq!(booker.seen(), [Seen::Asked(None, None)], "no effect run");
    }
}

/// Why (Editions, "Built now"; ruling 417): a store that still holds a trial's
/// events has them handed on as any others. The reactor's act must not run for
/// them, and somebody has to be told: they stand as a dead letter.
#[tokio::test]
async fn a_stored_event_of_an_edition_runs_no_effect_and_is_dead_lettered() {
    let store = MemoryStore::new();
    let trial = crate::toys::cover_in("account", 1, "what-if");
    let pages = [handed(0).event];
    let write = crate::Write::append("account", crate::toys::sref(&trial), 0, &pages);
    store.write(write).await.unwrap();
    let booker = Booker::delivering();
    let kernel =
        Kernel::new(Settings::new(Arc::new(with(&booker))).on_retryable(crate::toys::no_retries()));
    let attended = crate::testing::Attended::new(kernel);
    attended.told_of(&store, &[trial]).await.unwrap();
    assert_eq!(booker.seen(), [], "neither asked nor run");
    let [letter] = &crate::toys::letters(&store)[..] else {
        panic!("one letter: {:?}", letters(&store));
    };
    let why = crate::toys::last_reason(letter);
    let unknown = crate::v1::DiagnosticArg::text("cause", "angzarr-router-unknown-edition");
    assert!(why.typed_args.contains(&unknown), "{why:?}");
}

/// Why: a reactor not declared idempotent has to answer `Verdict`, and one
/// that left it out can only be found when it is asked. No retry adds the
/// function, so it is the reactor's bug, naming the call to write, and the
/// effect does not run.
#[test]
fn a_reactor_without_a_verdict_is_a_fatal_bug_naming_the_call() {
    use angzarr_router::error::Code;
    let booker = Booker::delivering();
    let effects = Arc::new(Mailer(booker.clone()));
    let (reacting, _) =
        crate::reactor::Reacting::new(descriptor(BOOKER, false), effects, false).unwrap();
    let error = crate::testing::block_on_ready(cpb::PolicyService::react(
        &reacting,
        &handed(1),
        Deadline::NONE,
    ))
    .expect_err("no verdict");
    assert_eq!(error.code, Code::Internal, "never retried: {error}");
    assert_eq!(
        error.args.get("cause.call").map(String::as_str),
        Some("io.angzarr.component.v1.ReactorService/Verdict"),
        "{error}"
    );
    assert_eq!(booker.booked(), [0u64; 0], "no effect run");
}

/// Why (rulings 463, 477): a generated reactor's author sees no message of the
/// service: the event, all that a policy's author reads of it, the key and the
/// refusal are read for them. One read wrongly would book under another's key,
/// or on another's order.
#[test]
fn what_a_generated_reactor_reads_is_read_from_the_services_messages() {
    use crate::markup::{ReactorContext, Received, Refused};
    use crate::toys::domain;
    let key = crate::v1::Uuid::from_bytes([0x33; 16]);
    let stream = cover("ledger", 9);
    let event = crate::pack(&crate::toys::ledger::Record {
        source_sequence: 0,
        cents: 5,
    });
    let of = EventRef {
        stream: Some(stream.clone()),
        sequence: Some(Sequence { sequence: 4 }),
    };
    let book = EventBook {
        cover: of.stream.clone(),
        pages: vec![crate::v1::EventPage {
            meta: Some(crate::v1::EventMeta {
                recorded_at: Some(WireTime::of(at(7))),
                ..Default::default()
            }),
            sequence: of.sequence,
            body: Some(crate::v1::event_page::Body::Event(event.clone())),
            serialization: None,
        }],
    };
    let trigger = cpb::ReactorTrigger {
        trigger: Some(book.clone()),
        key: Some(key.clone()),
    };
    let command = crate::toys::command(account(), AccountCmd::Deposit(7).into_any());
    let refusal = cpb::ReactorRefusal {
        refusal: Some(crate::v1::RefusedCommand {
            command: Some(command.clone()),
            refusal: Some(event.clone()),
            trigger: Some(book),
            serialization: None,
        }),
        key: Some(key.clone()),
    };
    for ctx in [
        ReactorContext::from(&trigger),
        ReactorContext::from(&refusal),
    ] {
        assert_eq!(*ctx.key(), key);
        assert_eq!(*ctx.trigger(), of);
        assert_eq!(Some(ctx.source_root()), stream.root.as_ref());
        assert_eq!(ctx.recorded_at(), at(7));
    }
    assert_eq!(*Received::from(&trigger).any(), event);
    let refused = Refused::from(&refusal);
    assert_eq!(*refused.command_book(), command);
    assert_eq!(*refused.refusal_object(), event);
    assert_eq!(*refused.trigger(), of);
    assert_eq!(refused.meta().recorded_at, Some(WireTime::of(at(7))));
    let deposited = Ok(Some(Arc::new(domain::Record {
        source_sequence: 0,
        cents: 5,
    })));
    assert_eq!(ReactorContext::from(&refusal).event(), deposited);
    assert_eq!(ReactorContext::from(&trigger).event(), deposited);
    assert_eq!(refused.event(), deposited);
    // To ask for another type is the author's fault, not a delete.
    let another = crate::PayloadError::UnknownType {
        type_url: event.type_url.clone(),
    };
    assert_eq!(refused.event::<domain::Refusal>(), Err(another));
    // So is an event that cannot be read a fault, and not a delete.
    let mut broken = trigger.clone();
    let page = &mut broken.trigger.as_mut().expect("its book").pages[0];
    page.body = Some(crate::v1::event_page::Body::Event(crate::Any {
        value: vec![0xff].into(),
        ..event.clone()
    }));
    let read = ReactorContext::from(&broken).event::<domain::Record>();
    assert!(matches!(read, Err(crate::PayloadError::Decode { .. })));
    let deleted = ReactorContext::from(&trigger).because_deleted();
    assert_eq!(deleted.event::<domain::Record>(), Ok(None));
    assert!(!refused.event_deleted() && !ReactorContext::from(&refusal).event_deleted());
    // An answer to a trigger that names nothing is nobody's panic.
    let empty = cpb::ReactorTrigger::default();
    assert_eq!(Received::from(&empty).type_url(), "");
}

/// Why (C-2298, C-2448, C-2451, ruling 680): a handler's author must learn that the
/// event was deleted meanwhile, and still which event the refused command was sent
/// for; but a delete, or an end, that itself led to the command is that event, not
/// the loss of another.
#[test]
fn an_event_deleted_meanwhile_is_told_as_deleted() {
    use crate::markup::{ReactorContext, Refused};
    use crate::toys::domain;
    let stream = Some(cover("ledger", 9));
    let at = |sequence| EventRef {
        stream: stream.clone(),
        sequence: Some(Sequence { sequence }),
    };
    let refusal = |of: u64, held: crate::Any| {
        let mut command = crate::toys::command(account(), AccountCmd::Deposit(7).into_any());
        let produced = crate::v1::Produced {
            causation: Some(at(of)),
            ..Default::default()
        };
        command.page.as_mut().expect("its page").provenance =
            Some(crate::v1::command_page::Provenance::Produced(produced));
        let page = crate::v1::EventPage {
            sequence: at(4).sequence,
            body: Some(crate::v1::event_page::Body::Event(held)),
            ..Default::default()
        };
        cpb::ReactorRefusal {
            refusal: Some(crate::v1::RefusedCommand {
                command: Some(command),
                trigger: Some(EventBook {
                    cover: stream.clone(),
                    pages: vec![page],
                }),
                ..Default::default()
            }),
            key: None,
        }
    };
    let read = |refusal: cpb::ReactorRefusal| {
        let (refused, ctx) = (Refused::from(&refusal), ReactorContext::from(&refusal));
        assert_eq!(refused.trigger(), ctx.trigger());
        assert_eq!(refused.event_deleted(), ctx.event_deleted());
        assert_eq!(refused.event::<domain::Record>(), ctx.event());
        (refused.trigger().clone(), refused.event_deleted())
    };
    let deleted = || crate::pack(&crate::v1::StreamDeleted {});
    assert_eq!(read(refusal(2, deleted())), (at(2), true));
    assert_eq!(read(refusal(4, deleted())), (at(4), false));
    let later = AccountEvent::Deposited(5).into_any();
    assert_eq!(read(refusal(2, later)), (at(4), false));
}
