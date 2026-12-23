//! A reactor (decision 14.173) as the kernel runs it, on a policy's step:
//! registered by its descriptor, delivered one trigger at a time, served
//! and driven alike, a verdict taken before every effect, its outputs
//! keyed by their reaction ids, and nothing it handled handed again.

use crate::Settings;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::{Bus as _, Following};
use angzarr_router::cpb;
use angzarr_router::cpb::ReactorService;
use angzarr_router::error::{CodedError, RetryableStatus};
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;

use crate::toys::prelude::*;
use crate::toys::Edit as _;
use crate::toys::{at, cover, ledger, ledger_root, opened, registry, AccountCmd, AccountEvent};
use crate::v1::{ComponentKind, Cover, EventBook, EventRef, Sequence};
use crate::DeadLetterStore as _;
use crate::{Bus, Host, Kernel, Misconfigured, OnHandlerFailure, Payload as _, Registry, Time};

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
    /// The sequence of the ledger's stream each Record expects.
    expects: Option<u64>,
    /// What it answers its trigger's event 0 with in place of a Record,
    /// and any other event with nothing.
    back: Option<cpb::Output>,
    /// Every refusal its effect was handed.
    refusals: Arc<Mutex<Vec<crate::v1::RefusedCommand>>>,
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
            expects: None,
            back: None,
            refusals: Arc::default(),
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
        let mut output = angzarr_router::policy::command(Some(ledger_root()), record.to_any());
        output.expected_sequence = self.expects.map(Sequence::at);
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
            for (index, page) in book.pages.iter().enumerate() {
                let at = page.sequence.unwrap_or_default().sequence;
                let key = req.keys.get(index).cloned();
                self.seen.lock().unwrap().push(Seen::Booked(at, key));
            }
            Ok(cpb::ReactorResponse {
                state: None,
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
                    (
                        sequence_of(&book),
                        trigger.keys.first().cloned(),
                        self.outputs(&book),
                    )
                }
                Some(Cause::Refusal(refusal)) => (None, refusal.key.clone(), Vec::new()),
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
        held.remote("bank", crate::toys::Elsewhere).err(),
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
        verdicts: vec![verdict.into()],
        outputs,
        state: None,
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
                per_call: 0,
                state: None,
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
    crate::ids::trigger_fact_id(&trigger, BOOKER).ok()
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

/// The reaction id of [`BOOKER`]'s output 0 on account 1's event at
/// `sequence`.
fn reaction(sequence: u64) -> Option<crate::v1::Uuid> {
    let trigger = EventRef {
        stream: Some(account()),
        sequence: Some(Sequence::at(sequence)),
    };
    crate::ids::reaction_id(&trigger, BOOKER, 0).ok()
}

/// Every letter the store keeps, of any stream: its reason's key and the
/// kind of the component that raised it.
fn letters(store: &MemoryStore) -> Vec<(String, ComponentKind)> {
    let mut found = Vec::new();
    for aggregate in ["account", "ledger"] {
        for stream in store.dead_lettered(aggregate).ready().unwrap() {
            for kept in store.dead_letters(sref(&stream)).ready().unwrap() {
                let code = match &kept.letter.why {
                    Some(crate::v1::angzarr_dead_letter::Why::Reason(reason)) => {
                        reason.code.clone()
                    }
                    other => format!("{other:?}"),
                };
                found.push((code, kept.letter.source_component_kind()));
            }
        }
    }
    found
}

/// A timer that fires as soon as the runtime has run everything else: a
/// held delivery is handed again at once.
struct Soon;

impl Time for Soon {
    fn sleep(&self, _: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(tokio::task::yield_now())
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::from(crate::toys::instant(50))
    }
}

/// `kernel`'s registry's receivers served on a bus over `store` until
/// `done` holds, `live` run once [`BOOKER`] is served: what it commits is
/// handed while served, as a serve's start catches nothing up (decision
/// 14.166). `push` is the store whose commits wake the bus.
async fn served<'h, S>(
    (store, push): (&'h S, &'h MemoryStore),
    kernel: &'h Kernel,
    live: impl FnOnce(),
    mut done: impl FnMut() -> bool,
) where
    S: crate::Store + crate::Outbox + crate::ReadStore + crate::Processed + crate::Watch,
{
    let host = Host::new(
        store,
        kernel,
        &Soon,
        Duration::from_secs(3600),
        Following::FullScan,
    );
    let mut bus = Bus::new(host.pushed_by(push));
    bus.registered().unwrap();
    let standing = bus.standing();
    let (handle, stop) = angzarr_bus::stop();
    let committed = async move {
        standing.wait(BOOKER).await;
        live();
    };
    let serving = async {
        let mut serving = std::pin::pin!(bus.serve(stop, |_: &angzarr_bus::Report<'_>| {}));
        let mut fired = false;
        std::future::poll_fn(|cx| {
            if let std::task::Poll::Ready(ended) = serving.as_mut().poll(cx) {
                return std::task::Poll::Ready(ended);
            }
            if !fired && done() {
                fired = true;
                handle.fire();
            }
            std::task::Poll::Pending
        })
        .await
    };
    let bounded = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(serving, committed).0
    });
    bounded.await.expect("the bus kept waiting").unwrap();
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
    assert!(held.reads_as(BOOKER));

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

/// Driven by the call that commits its trigger (decision 14.171), a
/// reactor's effect runs once per stored event, handed that one event and
/// its key, and its outputs land at the aggregate their type's declaration
/// names, each under its reaction id; its position moves past each.
#[test]
fn driven_a_reactors_effect_runs_once_per_trigger_and_its_outputs_land() {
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

/// Served on a bus, a reactor's effect runs once per stored event, as
/// driven, and its outputs land under their reaction ids.
#[tokio::test]
async fn served_a_reactors_effect_runs_once_per_trigger_and_its_outputs_land() {
    let store = MemoryStore::new();
    let booker = Booker::delivering();
    let registry = Arc::new(with(&booker));
    let kernel =
        Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()));
    let past = || position(&store, BOOKER, &account()) >= 2;
    served((&store, &store), &kernel, || opened_plainly(&store), past).await;
    assert_eq!(booker.booked(), [0, 1]);
    assert_eq!(ledger_records(&store), [(0, reaction(0)), (1, reaction(1))]);
}

/// Decision 14.173: a reactor's private state is its own and rebuildable,
/// and rebuilding it runs no effect. A reactor restarted afresh (a new
/// instance, its state empty) on a new bus is handed only what its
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
    served((store, store), &kernel, || opened_plainly(store), past(2)).await;
    assert_eq!(first.booked(), [0, 1]);

    let rebuilt = Booker::delivering();
    let again = Arc::new(with(&rebuilt));
    let kernel = Kernel::new(Settings::new(again.clone()).on_retryable(crate::toys::no_retries()));
    let deposit = || {
        let book = crate::toys::command(account(), AccountCmd::Deposit(7).to_any()).id(3);
        crate::toys::handle::<crate::toys::Account>(
            store,
            &Arc::new(crate::toys::registry()),
            book,
            &at(30),
        )
        .unwrap();
    };
    served((store, store), &kernel, deposit, past(3)).await;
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
    served(
        (&store, &store),
        &kernel,
        || opened_plainly(&store),
        lettered,
    )
    .await;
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
    served((&store, &store), &kernel, || opened_plainly(&store), past).await;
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
    served((&store, &store), &kernel, || opened_plainly(&store), past).await;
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
        let stray = crate::toys::AccountFact::PaymentReceived(1).to_any();
        let output = angzarr_router::policy::fact(account().root, stray);
        let caused = angzarr_router::caused_by(vec![output], Sequence::at(0));
        Ok(verdict(cpb::ReactorVerdict::Skip, caused))
    });
    let registry = Arc::new(with(&booker));
    let kernel =
        Kernel::new(Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()));
    let lettered = || !letters(&store).is_empty();
    served(
        (&store, &store),
        &kernel,
        || opened_plainly(&store),
        lettered,
    )
    .await;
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
/// is the step's failure, under the reactor's failure setting, the effect
/// not run: dead-lettered at the retry cap, then SKIP moves the position
/// past the trigger, and PARK and HALT hold it (C-1291; HALT's stop of the
/// whole handler is the shared step's, as a policy's).
#[tokio::test]
async fn a_failed_verdict_follows_the_failure_setting() {
    for (mode, held) in [
        (OnHandlerFailure::Skip, 2),
        (OnHandlerFailure::Park, 0),
        (OnHandlerFailure::Halt, 0),
    ] {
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
        let kernel = Kernel::new(
            Settings::new(registry.clone())
                .on_retryable(crate::toys::no_retries())
                .on_handler_failure(mode),
        );
        let settled = || match mode {
            OnHandlerFailure::Skip => position(&store, BOOKER, &account()) >= 2,
            _ => !letters(&store).is_empty(),
        };
        served(
            (&store, &store),
            &kernel,
            || opened_plainly(&store),
            settled,
        )
        .await;
        assert_eq!(booker.booked(), [0u64; 0], "{mode:?}: no effect run");
        assert_eq!(ledger_records(&store), [], "{mode:?}: nothing sent");
        assert_eq!(
            position(&store, BOOKER, &account()),
            held,
            "{mode:?}: the position as the setting says"
        );
        let lettered = letters(&store);
        assert!(!lettered.is_empty(), "{mode:?}: dead-lettered");
        assert!(
            (lettered.iter()).all(|(_, kind)| *kind == ComponentKind::Reactor),
            "{mode:?}: from the reactor: {lettered:?}"
        );
    }
}

/// Decision 14.173: a verdict left unset, or a DELIVER carrying outputs, is
/// the reactor's bug, INTERNAL ANGZARR_REASON_REACTOR_VERDICT_INVALID: the
/// effect not run, the trigger dead-lettered and, under the default PARK,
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
        served(
            (&store, &store),
            &kernel,
            || opened_plainly(&store),
            lettered,
        )
        .await;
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
        assert_eq!(position(&store, BOOKER, &account()), 0, "{named}: parked");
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
        let book = crate::toys::command(account(), AccountCmd::Open.to_any()).id(1);
        crate::toys::handle::<crate::toys::Account>(
            inner,
            &Arc::new(crate::toys::registry()),
            book,
            &at(10),
        )
        .unwrap();
        // The step's one write, after the effect, is lost.
        store.fail([Fault::Unavailable]);
    };
    let past = || position(inner, BOOKER, &account()) >= 1;
    served((&store, inner), &kernel, live, past).await;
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
        let book = crate::toys::command(account(), AccountCmd::Open.to_any()).id(1);
        crate::toys::handle::<crate::toys::Account>(
            &store,
            &Arc::new(crate::toys::registry()),
            book,
            &at(10),
        )
        .unwrap();
        // What the earlier delivery sent landed; its position did not move.
        let record = ledger::Record {
            source_sequence: 0,
            cents: 0,
        };
        let mut sent = crate::toys::command(the_ledger(), record.to_any());
        if let Some(page) = sent.page.as_mut() {
            page.command_id = reaction(0);
        }
        crate::toys::handle::<crate::toys::Ledger>(
            &store,
            &Arc::new(crate::toys::registry()),
            sent,
            &at(11),
        )
        .unwrap();
    };
    let past = || position(&store, BOOKER, &account()) >= 1;
    served((&store, &store), &kernel, live, past).await;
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
        let book = crate::toys::command(account(), AccountCmd::Open.to_any()).id(1);
        crate::toys::handle::<crate::toys::Account>(
            inner,
            &Arc::new(crate::toys::registry()),
            book,
            &at(10),
        )
        .unwrap();
        store.fail([Fault::Unavailable]);
    };
    let past = || position(inner, BOOKER, &account()) >= 1;
    served((&store, inner), &kernel, live, past).await;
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
        let book = crate::toys::command(account(), AccountCmd::Open.to_any()).id(1);
        crate::toys::handle::<crate::toys::Account>(
            &store,
            &Arc::new(crate::toys::registry()),
            book,
            &at(10),
        )
        .unwrap();
    };
    let compensated = || (booker.seen().iter()).any(|seen| matches!(seen, Seen::Compensated(..)));
    served((&store, &store), &kernel, live, compensated).await;
    let refused = reaction(0).expect("the refused command's id");
    let refusal_key = crate::ids::refusal_fact_id(&refused, BOOKER).ok();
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

/// Decision 14.196, C-1489: a reactor's command that expected a sequence
/// its target is not at comes back to its HandleRefusal once, saying that
/// the target has moved, expected and actual, with no refusal, its verdict
/// first as for any refusal; the target records nothing, and the command
/// is neither sent again nor dead-lettered. Guards the number's refusal
/// taken for a failure a retry may mend, the same number sent again to the
/// cap and then lettered, its handler never told.
#[tokio::test]
async fn a_moved_target_comes_back_to_the_reactor_once() {
    let store = MemoryStore::new();
    let mut booker = Booker::delivering();
    booker.expects = Some(5);
    let registry = Arc::new(with(&booker));
    let retrying = crate::OnRetryable::default();
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(retrying)
            .time_with(Arc::new(Soon)),
    );
    let live = || {
        let book = crate::toys::command(account(), AccountCmd::Open.to_any()).id(1);
        crate::toys::handle::<crate::toys::Account>(
            &store,
            &Arc::new(crate::toys::registry()),
            book,
            &at(10),
        )
        .unwrap();
    };
    let settled = || position(&store, BOOKER, &account()) >= 1 || !letters(&store).is_empty();
    served((&store, &store), &kernel, live, settled).await;
    let refusals = booker.refusals.lock().unwrap().clone();
    assert_eq!(refusals.len(), 1, "told once: {:?}", letters(&store));
    let moved = refusals[0].moved.expect("that the target has moved");
    assert_eq!(moved.expected, Some(Sequence::at(5)));
    assert_eq!(moved.actual, Some(Sequence::at(0)));
    assert_eq!(refusals[0].refusal, None, "no refusal beside it");
    assert_eq!(ledger_records(&store), [], "nothing recorded");
    assert_eq!(letters(&store), [], "nothing dead-lettered");
    let asked = (booker.seen().into_iter())
        .filter(|seen| matches!(seen, Seen::Asked(..)))
        .count();
    assert_eq!(asked, 2, "a verdict on the trigger, then on the refusal");
}

// --------------------------------------------------------- its own stream

/// Decision 14.184, C-1436: a reactor reports what its effect came to back
/// to the stream that triggered it, as a fact or a command, after running
/// its effect or on a SKIP. Guards the kernel refusing it as it refuses a
/// policy, so that a booking could never be recorded on what it was for.
#[test]
fn a_reactor_reports_back_to_the_stream_that_triggered_it() {
    let fact = || {
        let paid = crate::toys::AccountFact::PaymentReceived(1).to_any();
        angzarr_router::policy::fact(account().root, paid)
    };
    let command = || {
        let deposit = AccountCmd::Deposit(1).to_any();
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

// ------------------------------------------------------------ a book

/// The one request a reactor declaring a book is handed: account 1's
/// deposits at `sequences`.
fn book(sequences: std::ops::Range<u64>) -> cpb::ReactRequest {
    let deposited = |at| crate::v1::EventPage {
        sequence: Some(Sequence::at(at)),
        body: Some(crate::v1::event_page::Body::Event(
            AccountEvent::Deposited(1).to_any(),
        )),
        ..Default::default()
    };
    cpb::ReactRequest {
        events: Some(EventBook {
            cover: Some(account()),
            pages: sequences.map(deposited).collect(),
            ..EventBook::default()
        }),
    }
}

/// `booker`, declaring a kept state, as a policy's step calls it.
fn reacting(booker: &Booker) -> crate::reactor::Reacting {
    let effects = Arc::new(booker.clone());
    let mut declared = descriptor(BOOKER, false);
    if let Some(crate::v1::component_descriptor::Kind::Reactor(reactor)) = &mut declared.kind {
        reactor.state = Some(crate::v1::StateDescriptor {
            type_name: "toy.ledger.v1.Recorded".to_string(),
        });
    }
    let (reacting, _) = crate::reactor::Reacting::new(declared, effects, false).unwrap();
    reacting
}

/// The sequences that caused `outputs`, in order.
fn causes(outputs: &[cpb::Output]) -> Vec<u64> {
    (outputs.iter())
        .map(|output| output.cause.unwrap_or_default().sequence)
        .collect()
}

/// reactors.md §3, C-1309: a book's verdicts are one per event, SKIPs
/// first. Its effect is handed the delivered events alone, each with its
/// own key, and the answer is both: what the verdict carried for the
/// skipped events, then what the effect answered. Guards one event's
/// verdict taken for the whole book: an applied effect run again, or one
/// not applied left out.
#[test]
fn a_books_effect_runs_on_the_events_its_verdict_delivers() {
    use angzarr_router::cpb::PolicyService as _;
    use cpb::ReactorVerdict::{Deliver, Skip};
    let booker = Booker::new(|outputs| {
        Ok(cpb::VerdictResponse {
            verdicts: vec![Skip.into(), Deliver.into(), Deliver.into()],
            outputs: outputs.into_iter().take(1).collect(),
            state: None,
        })
    });
    let answered = reacting(&booker)
        .react(&book(3..6), Deadline::NONE)
        .ready()
        .unwrap();
    assert_eq!(
        booker.seen(),
        [
            Seen::Asked(Some(3), key(3)),
            Seen::Booked(4, key(4)),
            Seen::Booked(5, key(5)),
        ]
    );
    assert_eq!(causes(&answered.outputs), [3, 4, 5]);
}

/// reactors.md §3, C-1310 and C-1461: what a verdict may not answer is the
/// reactor's bug, INTERNAL REACTOR_VERDICT_INVALID naming the values
/// answered, and no effect is run: verdicts not one per event, a DELIVER
/// before a SKIP, an output for an event not skipped, a state with nothing
/// skipped. Guards an effect run, or an output sent, on a guess.
#[test]
fn a_verdict_a_book_may_not_have_is_the_reactors_bug() {
    use angzarr_router::cpb::PolicyService as _;
    use cpb::ReactorVerdict::{Deliver, Skip, Unspecified};
    let state = || Some(ledger::Recorded::default().to_any());
    type Case = (
        &'static str,
        Vec<cpb::ReactorVerdict>,
        std::ops::Range<usize>,
        Option<crate::Any>,
    );
    let cases: [Case; 6] = [
        ("none answered", vec![], 0..0, None),
        ("one for two events", vec![Skip], 0..0, None),
        ("one unset", vec![Skip, Unspecified], 0..0, None),
        ("a DELIVER before a SKIP", vec![Deliver, Skip], 0..0, None),
        ("an output not of a SKIP", vec![Skip, Deliver], 1..2, None),
        (
            "a state, nothing skipped",
            vec![Deliver, Deliver],
            0..0,
            state(),
        ),
    ];
    for (named, verdicts, carried, state) in cases {
        let answered = verdicts.clone();
        let booker = Booker::new(move |outputs| {
            Ok(cpb::VerdictResponse {
                verdicts: answered.iter().map(|verdict| (*verdict).into()).collect(),
                outputs: outputs[carried.clone()].to_vec(),
                state: state.clone(),
            })
        });
        let refused = reacting(&booker)
            .react(&book(3..5), Deadline::NONE)
            .ready()
            .unwrap_err();
        assert_eq!(
            refused.key, "ANGZARR_REASON_REACTOR_VERDICT_INVALID",
            "{named}"
        );
        let values: Vec<&str> = verdicts.iter().map(|v| v.as_str_name()).collect();
        assert_eq!(
            refused.args.get("verdict").map(String::as_str),
            Some(values.join(", ").as_str()),
            "{named}"
        );
        assert_eq!(booker.booked(), [0u64; 0], "{named}: no effect run");
    }
}

/// reactors.md §3: a reactor declared idempotent is answered DELIVER for
/// every event of its book, so its effect runs on the whole of it, each
/// event with its key. Guards a book of several answered one verdict,
/// which is the bug above.
#[test]
fn an_idempotent_reactors_effect_runs_on_its_whole_book() {
    use angzarr_router::cpb::PolicyService as _;
    let booker = Booker::new(|_| panic!("an idempotent reactor's verdict is never asked"));
    let effects = Arc::new(Mailer(booker.clone()));
    let (mailer, _) =
        crate::reactor::Reacting::new(descriptor(BOOKER, true), effects, true).unwrap();
    let answered = mailer.react(&book(3..5), Deadline::NONE).ready().unwrap();
    assert_eq!(
        booker.seen(),
        [Seen::Booked(3, key(3)), Seen::Booked(4, key(4))]
    );
    assert_eq!(causes(&answered.outputs), [3, 4]);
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
        &book(1..2),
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
