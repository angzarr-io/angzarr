//! A process manager through the kernel, events only, each wrapped as a
//! fact it records (decisions 14.136 and 14.168): `onboarding`, written by
//! hand on the generated `CommandHandlerService`, follows the account.
//! Each test says which rule of `docs/design/process-managers.md` it holds
//! the kernel to.

use crate::Settings;
use std::sync::{Arc, Mutex};

use crate::angzarr_router::cpb::CommandHandlerService;
use crate::angzarr_router::error::CodedError;
use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, cover_in, fork, ledger, ledger_root, no_retries, Account, AccountCmd,
    AccountFact,
};
use crate::v1::{
    component_descriptor, event_meta, ComponentDescriptor, Cover, ProcessManagerDescriptor,
    Sequence, StateDescriptor, Uuid,
};
use crate::{Kernel, MemoryDeadLetters, Payload, Registry};
use angzarr_router::cpb;

const NAME: &str = "onboarding";
const VERSION: &str = "1.0.0";
const OPENED: &str = "toy.account.v1.Opened";
const DEPOSITED: &str = "toy.account.v1.Deposited";
const RECORDED: &str = "toy.ledger.v1.Recorded";
const RECORD: &str = "toy.ledger.cmd.v1.Record";
const PAYMENT: &str = "toy.account.fact.v1.PaymentReceived";

/// What `onboarding` answers each page it is handed: its own `Recorded`
/// event naming the page, and, for an `Opened`, a `Record` command for
/// the ledger (or, when it `pays`, a `PaymentReceived` fact for account
/// 2); reporting `reported` as its rules version.
#[derive(Clone)]
struct Answers {
    reported: &'static str,
    /// Its own event's type, in place of `Recorded`.
    event: Option<angzarr_proto::Any>,
    /// The cause every output names in place of its page.
    cause: Option<Option<Sequence>>,
    /// The causes its events name in place of their pages, one per event.
    event_causes: Option<Vec<Sequence>>,
    /// The sequence of its stream the ledger's `Record` expects.
    expects: Option<u64>,
    fails: Option<CodedError>,
    /// How many of its first calls `fails` fails: every one when `None`.
    fails_times: Option<usize>,
    /// The cents of each `Record` it sends: above the ledger's limit, the
    /// ledger refuses it.
    cents: i64,
    /// It sends account 2 (another stream than its trigger's) a
    /// `PaymentReceived` fact in place of the `Record`.
    pays: bool,
    /// It sends its `Record` twice: two outputs of one step, the first
    /// to a ledger of its own (the first of [`crate::toys::two_ledgers`]),
    /// so the second never waits behind it.
    twice: bool,
    /// It sends its `Record` as a fact: a type the ledger takes as a
    /// command and in no fact handler, its bad output.
    record_as_fact: bool,
    /// Its refusal callback's failure, in place of its answer: its own
    /// `Recorded` event (source sequence [`REFUSED`]) caused by the event
    /// that caused the refused command.
    refusal_fails: Option<CodedError>,
    /// How many of its refusal callback's first calls `refusal_fails`
    /// fails: every one when `None`.
    refusal_fails_times: Option<usize>,
    /// Every refusal it was handed to record.
    refusals: Arc<Mutex<Vec<Refused>>>,
    /// An output its refusal callback answers beside its event.
    refusal_output: Option<cpb::Output>,
    /// The state it answers with its events, as a client library fills
    /// it: how many pages it has been handed, folded from the snapshot
    /// it was offered and the history after it.
    keeps_state: bool,
}

/// The source sequence of the event `onboarding`'s refusal callback
/// answers.
const REFUSED: u64 = 99;

impl Default for Answers {
    fn default() -> Self {
        Answers {
            reported: VERSION,
            event: None,
            cause: None,
            event_causes: None,
            expects: None,
            fails: None,
            fails_times: None,
            cents: 0,
            pays: false,
            twice: false,
            record_as_fact: false,
            refusal_fails: None,
            refusal_fails_times: None,
            refusals: Arc::default(),
            refusal_output: None,
            keeps_state: false,
        }
    }
}

/// A trigger `onboarding` was handed to record (decision 14.168): the
/// request's RecordTrigger unwrapped, beside the request's own parts.
#[derive(Clone, Debug)]
struct Handed {
    /// The fact page as its coordinator wrapped it.
    fact: crate::v1::FactPage,
    /// The trigger the fact wraps.
    events: Option<crate::v1::EventBook>,
    history: Option<crate::v1::EventBook>,
    recorded_at: Option<prost_types::Timestamp>,
}

/// A refusal `onboarding` was handed to record: the request's
/// RecordRefusal unwrapped, beside the request's own parts.
#[derive(Clone, Debug)]
struct Refused {
    fact: crate::v1::FactPage,
    refused: Option<crate::v1::RefusedCommand>,
    history: Option<crate::v1::EventBook>,
    recorded_at: Option<prost_types::Timestamp>,
}

/// `req`'s fact page and its payload's full type name.
fn fact_of(req: &cpb::RecordRequest) -> (crate::v1::FactPage, String) {
    let page = (req.fact.as_ref())
        .and_then(|book| book.page.clone())
        .unwrap_or_default();
    let name = (page.payload.as_ref())
        .map(|any| crate::type_name(&any.type_url).to_string())
        .unwrap_or_default();
    (page, name)
}

/// `onboarding`'s state as `req` hands it: the offered snapshot's count,
/// plus one per event page after it.
fn folded(req: &Handed) -> u64 {
    let history = req.history.clone().unwrap_or_default();
    let offered = (history.snapshot.and_then(|s| s.state))
        .map(|state| {
            use prost::Message as _;
            let decoded = ledger::LedgerSnapshot::decode(&state.value[..]);
            decoded.unwrap().next_source
        })
        .unwrap_or_default();
    offered + history.pages.len() as u64
}

/// The process manager: its answers, and every request it was handed.
struct Onboarding {
    answers: Answers,
    handed: Arc<Mutex<Vec<Handed>>>,
}

impl CommandHandlerService for Onboarding {
    fn record<'a>(
        &'a self,
        req: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            let (fact, name) = fact_of(req);
            let payload = fact.payload.clone().unwrap_or_default();
            if name == "io.angzarr.component.v1.RecordRefusal" {
                let wrapped = <cpb::RecordRefusal as prost::Message>::decode(payload.value);
                let wrapped = wrapped.expect("a refusal");
                let handed = Refused {
                    fact,
                    refused: wrapped.refused,
                    history: req.history.clone(),
                    recorded_at: req.recorded_at,
                };
                return self.on_refusal(&handed);
            }
            let wrapped = <cpb::RecordTrigger as prost::Message>::decode(payload.value);
            let wrapped = wrapped.expect("a trigger");
            let handed = Handed {
                fact,
                events: wrapped.trigger,
                history: req.history.clone(),
                recorded_at: req.recorded_at,
            };
            self.on_trigger(&handed)
        })
    }
}

/// What an accepted answer of `onboarding` holds as it is built.
#[derive(Default)]
struct Answer {
    events: Vec<angzarr_proto::Any>,
    /// The event that caused each of `events`.
    causes: Vec<Sequence>,
    state: Option<angzarr_proto::Any>,
    outputs: Vec<cpb::Output>,
}

impl Answer {
    fn accepted(self, rules_version: &str) -> cpb::RecordResponse {
        cpb::RecordResponse {
            accepted: Some(cpb::Accepted {
                events: self.events,
                state: self.state,
                outputs: self.outputs,
                causes: self.causes,
            }),
            rules_version: rules_version.to_string(),
        }
    }
}

impl Onboarding {
    fn on_trigger(&self, req: &Handed) -> Result<cpb::RecordResponse, CodedError> {
        let calls = {
            let mut handed = self.handed.lock().unwrap();
            handed.push(req.clone());
            handed.len()
        };
        if let Some(error) = &self.answers.fails {
            if self.answers.fails_times.is_none_or(|times| calls <= times) {
                return Err(error.clone());
            }
        }
        let mut response = Answer::default();
        if self.answers.keeps_state {
            let handed = req
                .events
                .as_ref()
                .map_or(0, |book| book.pages.len() as u64);
            let state = ledger::LedgerSnapshot {
                next_source: folded(req) + handed,
                total: 0,
            };
            response.state = Some(crate::pack(&state));
        }
        for page in &req.events.clone().unwrap_or_default().pages {
            let at = page.sequence.unwrap_or_default();
            let cause = self.answers.cause.unwrap_or(Some(at));
            let recorded = ledger::Recorded {
                source_sequence: at.sequence,
                cents: 0,
            };
            let event = (self.answers.event.clone()).unwrap_or_else(|| crate::pack(&recorded));
            response.events.push(event);
            response.causes.push(at);
            let opened = crate::angzarr_router::page_event(page)
                .is_some_and(|event| event.type_url.ends_with(OPENED));
            if opened && self.answers.pays {
                let payment = AccountFact::PaymentReceived(self.answers.cents);
                response.outputs.push(cpb::Output {
                    cover: Some(crate::v1::Cover {
                        root: Some(crate::toys::root(2)),
                        ..Default::default()
                    }),
                    body: Some(cpb::output::Body::Fact(payment.to_any())),
                    cause,
                    expected_sequence: None,
                });
            } else if opened {
                let record = ledger::Record {
                    source_sequence: at.sequence,
                    cents: self.answers.cents,
                };
                let body = match self.answers.record_as_fact {
                    true => cpb::output::Body::Fact(crate::pack(&record)),
                    false => cpb::output::Body::Command(crate::pack(&record)),
                };
                let output = cpb::Output {
                    cover: Some(crate::v1::Cover {
                        root: Some(ledger_root()),
                        ..Default::default()
                    }),
                    body: Some(body),
                    cause,
                    expected_sequence: self.answers.expects.map(Sequence::at),
                };
                if self.answers.twice {
                    let first = cpb::Output {
                        cover: Some(crate::v1::Cover {
                            root: Some(crate::toys::two_ledgers_root(0)),
                            ..Default::default()
                        }),
                        ..output.clone()
                    };
                    response.outputs.push(first);
                }
                response.outputs.push(output);
            }
        }
        if let Some(causes) = &self.answers.event_causes {
            response.causes = causes.clone();
        }
        Ok(response.accepted(self.answers.reported))
    }

    fn on_refusal(&self, req: &Refused) -> Result<cpb::RecordResponse, CodedError> {
        let calls = {
            let mut refusals = self.answers.refusals.lock().unwrap();
            refusals.push(req.clone());
            refusals.len()
        };
        if let Some(error) = &self.answers.refusal_fails {
            if (self.answers.refusal_fails_times).is_none_or(|times| calls <= times) {
                return Err(error.clone());
            }
        }
        let recorded = ledger::Recorded {
            source_sequence: REFUSED,
            cents: 0,
        };
        let answer = Answer {
            events: vec![crate::pack(&recorded)],
            causes: (req.refused.as_ref())
                .and_then(|refused| refused.trigger.as_ref()?.pages.first()?.sequence)
                .into_iter()
                .collect(),
            outputs: self.answers.refusal_output.clone().into_iter().collect(),
            ..Answer::default()
        };
        Ok(answer.accepted(self.answers.reported))
    }
}

/// `onboarding`'s descriptor, named `name`: of the account, started by
/// `starting`.
fn descriptor(name: &str, starting: &str) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        rules_version: VERSION.to_string(),
        kind: Some(component_descriptor::Kind::ProcessManager(
            ProcessManagerDescriptor {
                aggregate: name.to_string(),
                state: Some(StateDescriptor {
                    type_name: "toy.ledger.v1.LedgerSnapshot".to_string(),
                }),
                input_aggregates: vec!["account".to_string()],
                starting_types: vec![starting.to_string()],
                sends: vec![RECORD.to_string(), PAYMENT.to_string()],
                events: vec![RECORDED.to_string()],
                per_call: 0,
            },
        )),
    }
}

/// The toys with `onboarding` answering `answers`, started by `starting`:
/// the registry and what the process manager was handed.
fn registered(starting: &str, answers: Answers) -> (Arc<Registry>, Arc<Mutex<Vec<Handed>>>) {
    registered_on(crate::toys::registry(), starting, answers)
}

/// [`registered`], on `registry` in place of the toys'.
fn registered_on(
    registry: Registry,
    starting: &str,
    answers: Answers,
) -> (Arc<Registry>, Arc<Mutex<Vec<Handed>>>) {
    let (registry, handed) = registered_as(registry, NAME, starting, answers);
    (Arc::new(registry), handed)
}

/// [`registered_on`], the process manager named `name`.
fn registered_as(
    mut registry: Registry,
    name: &'static str,
    starting: &str,
    answers: Answers,
) -> (Registry, Arc<Mutex<Vec<Handed>>>) {
    let handed = Arc::default();
    let onboarding = Onboarding {
        answers,
        handed: Arc::clone(&handed),
    };
    registry
        .described_process_manager(descriptor(name, starting), onboarding)
        .unwrap();
    (registry, handed)
}

/// The correlation every test's commands carry: the instance's root.
fn correlation() -> Uuid {
    crate::toys::correlation(7)
}

/// `payload` to account 1 (in `edition`, when given) under
/// [`correlation`], id `n`.
fn to_account(payload: AccountCmd, n: u128, edition: Option<&str>) -> crate::v1::CommandBook {
    let to = match edition {
        Some(edition) => cover_in("account", 1, edition),
        None => cover("account", 1),
    };
    let mut book = command(to, payload.to_any());
    let page = book.page.as_mut().unwrap();
    page.correlation_id = Some(correlation());
    page.command_id = Some(crate::toys::command_id(n));
    book
}

/// The instance's stream, in `edition` when given.
fn instance(edition: Option<&str>) -> Cover {
    Cover {
        aggregate: NAME.to_string(),
        root: Some(correlation()),
        edition: edition.map(str::to_string),
    }
}

/// `payload` handled through a kernel over `store` logging to `log`.
fn run(
    store: &MemoryStore,
    registry: &Arc<Registry>,
    log: &Arc<MemoryDeadLetters>,
    payload: AccountCmd,
    n: u128,
) {
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    ));
    let _answered = kernel
        .handle::<Account, _>(store, to_account(payload, n, None), &at(n as i64))
        .ready();
}

/// A starting event for a correlation with no instance starts one: the
/// process manager is handed it with an empty history, and its event is
/// appended to its own stream, rooted at the correlation (C-0998). Its
/// event names the handed event as its cause, with produced provenance
/// (C-1077), and its command goes to the ledger produced, with no
/// expected sequence (C-0999).
#[test]
fn a_starting_event_starts_an_instance_and_its_answer_lands() {
    let (registry, handed) = registered(OPENED, Answers::default());
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    run(&store, &registry, &log, AccountCmd::Open, 1);
    let handed = handed.lock().unwrap().clone();
    assert_eq!(handed.len(), 1);
    assert!(handed[0].history.as_ref().unwrap().pages.is_empty());
    let own = pages(&store, &instance(None));
    assert_eq!(own.len(), 1);
    let meta = own[0].meta.clone().unwrap();
    let Some(event_meta::Causation::Event(cause)) = meta.causation else {
        panic!("caused by an event: {meta:?}");
    };
    let produced = cause.produced.unwrap();
    assert_eq!(produced.component, NAME);
    assert_eq!(produced.depth, 1);
    let trigger = produced.causation.unwrap();
    assert_eq!(trigger.stream, Some(cover("account", 1)));
    assert_eq!(trigger.sequence, Some(Sequence::at(0)));
    assert_eq!(meta.correlation_id, Some(correlation()));
    let ledger = pages(
        &store,
        &crate::v1::Cover {
            aggregate: "ledger".to_string(),
            root: Some(ledger_root()),
            edition: None,
        },
    );
    assert_eq!(
        ledger.len(),
        1,
        "the ledger records the command it was sent"
    );
    assert_eq!(position(&store, NAME, &cover("account", 1)), 1);
    assert!(log.letters().is_empty());
}

/// The trigger as the process manager's coordinator wraps it (decision
/// 14.168; process-managers.md §1): the fact RecordTrigger on the
/// instance's stream, produced by the trigger, the process manager and the
/// trigger's depth + 1, under the trigger's correlation, its fact_id the
/// trigger's reaction id with no index. A refusal is wrapped the same way
/// as RecordRefusal, produced by the refused command's trigger, its
/// fact_id from the refused command's id. Guards a wrapped fact whose
/// provenance or ids differ from the spec's, which a remote process
/// manager's client library reads.
#[test]
fn a_trigger_and_a_refusal_are_wrapped_as_produced_facts() {
    let answers = Answers {
        cents: crate::toys::LEDGER_LIMIT + 1,
        ..Answers::default()
    };
    let refusals = Arc::clone(&answers.refusals);
    let (registry, handed) = registered(OPENED, answers);
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    run(&store, &registry, &log, AccountCmd::Open, 1);
    let trigger = crate::v1::EventRef {
        stream: Some(cover("account", 1)),
        sequence: Some(Sequence::at(0)),
    };
    let handed = handed.lock().unwrap().clone();
    let wrapped = &handed[0].fact;
    let Some(crate::v1::fact_page::Provenance::Produced(produced)) = &wrapped.provenance else {
        panic!("produced: {wrapped:?}");
    };
    assert_eq!(produced.causation, Some(trigger.clone()));
    assert_eq!(produced.component, NAME);
    assert_eq!(
        produced.depth, 1,
        "a client's command's event, depth 0, + 1"
    );
    assert_eq!(wrapped.correlation_id, Some(correlation()));
    let id = angzarr_proto::ids::trigger_fact_id(&trigger, NAME).unwrap();
    assert_eq!(wrapped.fact_id, Some(id));
    let refusals = refusals.lock().unwrap().clone();
    let wrapped = &refusals[0].fact;
    let refused = refusals[0].refused.clone().unwrap();
    let command_id = (refused.command.as_ref())
        .and_then(|book| book.page.as_ref())
        .and_then(|page| page.command_id.clone())
        .unwrap();
    let Some(crate::v1::fact_page::Provenance::Produced(produced)) = &wrapped.provenance else {
        panic!("produced: {wrapped:?}");
    };
    assert_eq!(produced.causation, Some(trigger));
    assert_eq!(produced.component, NAME);
    assert_eq!(produced.depth, 1, "as the refused command's own");
    assert_eq!(wrapped.correlation_id, Some(correlation()));
    let id = angzarr_proto::ids::refusal_fact_id(&command_id, NAME).unwrap();
    assert_eq!(wrapped.fact_id, Some(id));
}

/// An event for an instance that exists is handed over whatever its type,
/// with the instance's history (C-0997).
#[test]
fn an_event_of_an_instance_is_handed_its_history() {
    let (registry, handed) = registered(OPENED, Answers::default());
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    run(&store, &registry, &log, AccountCmd::Open, 1);
    run(&store, &registry, &log, AccountCmd::Deposit(5), 2);
    let handed = handed.lock().unwrap().clone();
    assert_eq!(handed.len(), 2);
    assert_eq!(handed[1].history.as_ref().unwrap().pages.len(), 1);
    assert_eq!(pages(&store, &instance(None)).len(), 2);
}

/// The seconds each of the instance's events was recorded at.
fn recorded_seconds(store: &MemoryStore) -> Vec<i64> {
    (pages(store, &instance(None)).iter())
        .map(|page| page.meta.as_ref().and_then(|m| m.recorded_at))
        .map(|at| at.unwrap_or_default().seconds)
        .collect()
}

/// A process manager's events are ordinary stored events, stamped as an
/// aggregate's are: at the later of now and the instance stream's last
/// `recorded_at` (identity-and-streams.md §5), the instant its handler is
/// told. Here the host's clock (the bus's, which samples each step's
/// instant) steps back between two triggers (10s, then 5s). Guards an
/// instance stream whose `recorded_at` goes backwards, so an as-of read of
/// it is no prefix (review r3 F2).
#[test]
fn a_process_managers_events_are_never_recorded_before_its_streams_last() {
    let (registry, handed) = registered(OPENED, Answers::default());
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    let clock = Arc::new(crate::toys::Clock::default());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .time_with(clock.clone()),
    ));
    for (n, payload, seconds) in [(1, AccountCmd::Open, 10), (2, AccountCmd::Deposit(5), 5)] {
        clock.set(seconds);
        let (book, sampled) = (to_account(payload, n, None), at(seconds));
        let handled = kernel.handle::<Account, _>(&store, book, &sampled);
        handled.ready().unwrap();
    }
    assert_eq!(recorded_seconds(&store), [10, 10]);
    let told: Vec<i64> = (handed.lock().unwrap().iter())
        .map(|request| request.recorded_at.unwrap_or_default().seconds)
        .collect();
    assert_eq!(told, [10, 10], "the instant its events are stamped");
}

/// A non-starting event for a correlation with no instance is skipped:
/// never handed over, nothing appended or dead-lettered, counted per
/// process manager and event type, and the position moves past it
/// (C-1061; the owner's ruling Q2).
#[test]
fn a_non_starting_event_with_no_instance_is_skipped() {
    let (registry, handed) = registered(DEPOSITED, Answers::default());
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    let metrics = Arc::new(angzarr_ports::metrics::Recorder::new());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries())
            .metrics(metrics.clone()),
    ));
    let _answered = kernel
        .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
        .ready();
    assert_eq!(metrics.skipped(NAME, OPENED), 1);
    assert!(handed.lock().unwrap().is_empty());
    assert!(pages(&store, &instance(None)).is_empty());
    assert!(log.letters().is_empty());
    assert_eq!(position(&store, NAME, &cover("account", 1)), 1);
}

/// An answer that fails a check is the process manager's bug: nothing is
/// appended or sent, the handed book is dead-lettered as rejected_events
/// under the check's reason, and the position parks at it (the failure
/// setting's default, PARK; decision 14.163): an event not of its own (C-1092), a cause naming
/// no page of the book (C-1079), an output's or an event's, an event with
/// no cause or a cause with no event, and another rules version (C-0559).
#[test]
fn an_answer_failing_a_check_dead_letters_the_book() {
    let foreign = crate::pack(&ledger::Record {
        source_sequence: 0,
        cents: 0,
    });
    let cases = [
        (
            Answers {
                event: Some(foreign),
                ..Answers::default()
            },
            "ANGZARR_REASON_UNDECLARED_EVENT",
        ),
        (
            Answers {
                cause: Some(Some(Sequence::at(7))),
                ..Answers::default()
            },
            "ANGZARR_REASON_CAUSE_NOT_IN_BOOK",
        ),
        (
            Answers {
                event_causes: Some(vec![Sequence::at(7)]),
                ..Answers::default()
            },
            "ANGZARR_REASON_CAUSE_NOT_IN_BOOK",
        ),
        (
            Answers {
                event_causes: Some(Vec::new()),
                ..Answers::default()
            },
            "ANGZARR_REASON_CAUSE_NOT_IN_BOOK",
        ),
        (
            Answers {
                event_causes: Some(vec![Sequence::at(0); 2]),
                ..Answers::default()
            },
            "ANGZARR_REASON_CAUSE_NOT_IN_BOOK",
        ),
        (
            Answers {
                reported: "1.0.1",
                ..Answers::default()
            },
            "ANGZARR_REASON_RULES_VERSION_MISMATCH",
        ),
    ];
    for (answers, reason) in cases {
        let (registry, _) = registered(OPENED, answers);
        let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
        run(&store, &registry, &log, AccountCmd::Open, 1);
        assert!(pages(&store, &instance(None)).is_empty(), "{reason}");
        assert!(
            streams(&store).iter().all(|s| s.aggregate != "ledger"),
            "{reason}"
        );
        let letters = log.letters();
        assert_eq!(letters.len(), 1, "{reason}");
        let letter = &letters[0];
        assert_eq!(letter.source_component, NAME);
        assert!(
            matches!(
                letter.payload,
                Some(crate::v1::angzarr_dead_letter::Payload::RejectedEvents(_))
            ),
            "{reason}"
        );
        assert!(
            format!("{:?}", letter.why).contains(reason),
            "{reason}: {:?}",
            letter.why
        );
        let parked = position(&store, NAME, &cover("account", 1));
        assert_eq!(parked, 0, "{reason}: parked at the trigger, the default");
    }
}

/// A process manager whose handler fails has the book it could not handle
/// dead-lettered as rejected_events, its kind a process manager's, and
/// nothing appended (C-0599).
#[test]
fn a_failing_handler_dead_letters_the_book() {
    let answers = Answers {
        fails: Some(CodedError::bug("toy-broken", [])),
        ..Answers::default()
    };
    let (registry, _) = registered(OPENED, answers);
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    run(&store, &registry, &log, AccountCmd::Open, 1);
    assert!(pages(&store, &instance(None)).is_empty());
    let letters = log.letters();
    assert_eq!(letters.len(), 1);
    assert_eq!(
        letters[0].source_component_kind,
        crate::v1::ComponentKind::ProcessManager as i32
    );
}

/// Owner's ruling, 2026-12-14: bad parsing never retries, it is always
/// dead-lettered. A process manager's React that cannot parse its input
/// (its trigger, or its instance's history as it rebuilds its state),
/// answered under the router's keys for it
/// (ANGZARR_REASON_PAYLOAD_UNDECODABLE) or as its own decode failure's cause, fails the same on every run:
/// under [`crate::OnHandlerFailure::Park`] too its book is dead-lettered once
/// and its position moves past the trigger, parking nothing. Told by its
/// key, never its status: its own bug under any other key parks the
/// stream at the trigger (decision 14.163), and a resume hands the parked
/// trigger nothing again.
#[test]
fn under_park_an_unparseable_input_moves_a_process_manager_past_and_its_own_bug_parks() {
    let decode = <Cover as prost::Message>::decode(&[0xff_u8][..]).expect_err("not a Cover");
    let fold = |cause: &str| {
        let cause = crate::v1::Diagnostic {
            code: cause.to_string(),
            ..Default::default()
        };
        crate::angzarr_router::error::CodedError::fold_failed(
            crate::v1::AngzarrReason::FoldFailed,
            crate::angzarr_router::error::FoldAt::Page {
                sequence: 0,
                type_url: "/toy.ledger.v1.Recorded",
            },
            "/toy.ledger.v1.LedgerSnapshot",
            Some(&cause),
        )
    };
    for (error, unparseable) in [
        (
            CodedError::undecodable(
                crate::angzarr_router::error::PayloadKind::Event,
                "/toy.account.v1.Opened",
                "toy.account.v1.Opened",
                &decode.to_string(),
            ),
            true,
        ),
        (fold("angzarr-embedded-payload-decode"), true),
        (CodedError::bug("angzarr-embedded-payload-decode", []), true),
        (CodedError::bug("toy-broken", []), false),
        (fold("ANGZARR_REASON_HANDLER_PANICKED"), false),
    ] {
        let answers = Answers {
            fails: Some(error.clone()),
            ..Answers::default()
        };
        let (registry, _) = registered(OPENED, answers);
        let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
        let reports = crate::toys::Reports::new();
        let kernel = crate::Driven::serving(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(no_retries())
                .on_handler_failure(crate::OnHandlerFailure::Park),
        ))
        .told(reports.told());
        let failed = kernel
            .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
            .ready();
        assert!(failed.is_ok(), "the call's own answer: {failed:?}");
        assert_eq!(
            reports.of(NAME).len(),
            1,
            "{error}: the step's failure reported"
        );
        assert_eq!(log.letters().len(), 1, "{error}");
        let moved = position(&store, NAME, &cover("account", 1));
        assert_eq!(moved, u64::from(unparseable), "{error}");
        let resumed = kernel.resume(&store, &at(2)).ready();
        assert!(resumed.is_ok(), "{error}: {:?}", resumed.err());
        assert_eq!(
            log.letters().len(),
            1,
            "{error}: a parked trigger is never run again"
        );
    }
}

/// A store failure keeping a process manager step's dead letters is the
/// step's answer over the step's own failure (owner's ruling "store wins
/// everywhere", 2026-12-12): here its handler's bug, on a driven bus, is
/// dead-lettered with its position held (decision 14.171),
/// and the letter's write fails. Guards the lost letter hidden behind the
/// failure it records: the bus telling the handler's bug as if its letter
/// were kept. The position holds.
#[test]
fn a_store_failure_keeping_a_process_managers_letter_is_the_steps_answer() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let answers = Answers {
        fails: Some(CodedError::bug("toy-broken", [])),
        ..Answers::default()
    };
    let (registry, _) = registered(OPENED, answers);
    let store = FaultyStore::new(MemoryStore::new());
    // The account's write lands; the letter's write fails.
    store.fail([Fault::Sound, Fault::Unavailable]);
    let reports = crate::toys::Reports::new();
    let kernel =
        crate::Driven::new(Kernel::new(Settings::new(registry.clone()))).told(reports.told());
    let answered = kernel
        .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
        .ready();
    assert!(answered.is_ok(), "the call's own answer: {answered:?}");
    let failed = crate::toys::one_failure(&reports, NAME);
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&failed.cause),
        "angzarr-ports-store-unavailable",
        "the store's failure told: {failed:?}"
    );
    let account = cover("account", 1);
    let kept = crate::DeadLetterStore::dead_letters(store.inner(), sref(&account));
    assert!(kept.ready().unwrap().is_empty(), "not kept");
    assert_eq!(position(store.inner(), NAME, &account), 0, "held");
}

/// An instance stream not forked in the trigger's edition is refused
/// ANGZARR_REASON_EDITION_NOT_FORKED before business code: nothing is
/// handed over, appended or sent, and the position holds at the trigger,
/// as a fact to an unforked stream holds its sender (decision 14.152,
/// C-1110).
#[test]
fn an_instance_not_forked_in_the_edition_holds_the_position() {
    let (registry, handed) = registered(OPENED, Answers::default());
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    let account = cover_in("account", 1, "what-if");
    fork(&store, &account);
    let reports = crate::toys::Reports::new();
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told());
    let answered = kernel
        .handle::<Account, _>(
            &store,
            to_account(AccountCmd::Open, 1, Some("what-if")),
            &at(1),
        )
        .ready();
    assert!(answered.is_ok(), "the call's own answer: {answered:?}");
    let failed = crate::toys::one_failure(&reports, NAME);
    let failure = format!("{failed:?}");
    assert!(
        failure.contains("ANGZARR_REASON_EDITION_NOT_FORKED"),
        "{failure}"
    );
    assert!(
        !failure.contains("@what-if"),
        "the stream is named apart from its edition, the key's other arg: {failure}"
    );
    assert!(handed.lock().unwrap().is_empty());
    assert!(pages(&store, &instance(Some("what-if"))).is_empty());
    assert_eq!(
        Some(position(&store, NAME, &account)),
        failed.sequence,
        "held at the trigger"
    );
}

/// An edition's run of a process manager starts at the source stream's
/// fork (decision 14.107, as a policy's does): main's events below it were
/// handled on main, and handed again as the edition's they would answer,
/// inside the edition, what main had already answered (C-0639). Only the
/// edition's own deposit reaches the process manager, its instance's
/// edition stream reading main's history through its own fork.
#[test]
fn an_editions_process_manager_starts_at_the_sources_fork() {
    let (registry, handed) = registered(OPENED, Answers::default());
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    run(&store, &registry, &log, AccountCmd::Open, 1);
    assert_eq!(handed.lock().unwrap().len(), 1, "main's Opened");
    let account = cover_in("account", 1, "what-if");
    fork(&store, &account);
    fork(&store, &instance(Some("what-if")));
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    ));
    kernel
        .handle::<Account, _>(
            &store,
            to_account(AccountCmd::Deposit(5), 2, Some("what-if")),
            &at(2),
        )
        .ready()
        .expect("the edition's deposit is decided");
    let handed = handed.lock().unwrap().clone();
    assert_eq!(handed.len(), 2, "only the edition's deposit, once");
    let trigger = handed[1].events.clone().unwrap();
    assert_eq!(trigger.cover, Some(account.clone()));
    let names: Vec<String> = (trigger.pages.iter())
        .filter_map(crate::angzarr_router::page_event)
        .map(|event| event.type_url.clone())
        .collect();
    assert!(names.iter().all(|n| n.ends_with(DEPOSITED)), "{names:?}");
    let own = pages(&store, &instance(Some("what-if")));
    let recorded = (own.iter())
        .filter(|page| crate::angzarr_router::page_event(page).is_some())
        .count();
    assert_eq!(
        recorded, 2,
        "main's one, read through the fork, and the edition's"
    );
}

/// A store that keeps no outbox: [`MemoryStore`]'s streams, snapshots
/// and positions, and none of its outbox.
struct Unkept(MemoryStore);

impl crate::EventStore for Unkept {
    async fn write(
        &self,
        write: angzarr_ports::Write<'_>,
    ) -> Result<angzarr_ports::Written, angzarr_ports::StoreError> {
        self.0.write(write).await
    }

    async fn read(
        &self,
        stream: angzarr_ports::StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<angzarr_ports::Slice, angzarr_ports::StoreError> {
        self.0.read(stream, from, to).await
    }

    async fn find_command(
        &self,
        stream: angzarr_ports::StreamRef<'_>,
        command_id: angzarr_ports::Uuid,
    ) -> Result<Vec<crate::v1::EventPage>, angzarr_ports::StoreError> {
        self.0.find_command(stream, command_id).await
    }

    async fn probe(&self) -> Result<(), angzarr_ports::StoreError> {
        self.0.probe().await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, angzarr_ports::StoreError> {
        self.0.covers(aggregate).await
    }
}

impl angzarr_ports::SnapshotStore for Unkept {
    async fn read_snapshot(
        &self,
        stream: angzarr_ports::StreamRef<'_>,
    ) -> Result<Option<crate::v1::Snapshot>, angzarr_ports::StoreError> {
        self.0.read_snapshot(stream).await
    }

    async fn read_reactor_state(
        &self,
        key: angzarr_ports::PositionKey<'_>,
    ) -> Result<angzarr_ports::ReactorState, angzarr_ports::StoreError> {
        self.0.read_reactor_state(key).await
    }
}

impl angzarr_ports::PositionStore for Unkept {
    async fn position(
        &self,
        key: angzarr_ports::PositionKey<'_>,
    ) -> Result<angzarr_ports::Position, angzarr_ports::StoreError> {
        self.0.position(key).await
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<
        Vec<(Cover, angzarr_ports::Position, Vec<crate::LetterId>)>,
        angzarr_ports::StoreError,
    > {
        self.0.waiting(handler).await
    }
}

/// A process manager's outputs go through the outbox, written with its
/// events and position, so a crash before they are sent loses none
/// (decision 14.118); over a store that keeps none, a kernel with a
/// process manager registered refuses the call, before anything is
/// written, under `ANGZARR_REASON_STORE_NO_OUTBOX` naming the process
/// manager (decision 14.157), never a run without one.
#[test]
fn a_process_manager_over_a_store_with_no_outbox_is_refused() {
    let (registry, handed) = registered(OPENED, Answers::default());
    let (store, log) = (
        Unkept(MemoryStore::new()),
        Arc::new(MemoryDeadLetters::new()),
    );
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    );
    let answered = kernel
        .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
        .ready();
    let Err(crate::Failure::Kernel(error)) = answered else {
        panic!("refused: {answered:?}");
    };
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&error),
        "ANGZARR_REASON_STORE_NO_OUTBOX"
    );
    assert_eq!(
        error.to_string(),
        format!("ANGZARR_REASON_STORE_NO_OUTBOX component={NAME}")
    );
    assert!(pages(&store.0, &cover("account", 1)).is_empty());
    assert!(handed.lock().unwrap().is_empty());
    let resumed = kernel.resume(&store, &at(2)).ready();
    assert!(resumed.is_err(), "a resume is refused alike");
}

/// An output whose send failed after the process manager's write landed
/// stays in the outbox (the write holds it with the position): a resume
/// sends it and clears its entry, so a crash between the write and the
/// send loses no output and sends none twice (decision 14.118, C-1000).
#[test]
fn an_output_left_in_the_outbox_is_sent_on_resume() {
    use angzarr_ports::faulty::{Fault, FaultyStore};
    let (registry, _handed) = registered(OPENED, Answers::default());
    let (store, log) = (
        FaultyStore::new(MemoryStore::new()),
        Arc::new(MemoryDeadLetters::new()),
    );
    let ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    store.fail([Fault::Sound, Fault::Sound, Fault::Unavailable]);
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    ));
    let _answered = kernel
        .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
        .ready();
    let wrote: Vec<_> = store.writes().into_iter().map(|w| w.wrote).collect();
    assert_eq!(pages(store.inner(), &instance(None)).len(), 1, "{wrote:?}");
    assert!(pages(store.inner(), &ledger).is_empty(), "{wrote:?}");
    let owed = crate::Outbox::pending(store.inner(), usize::MAX)
        .ready()
        .unwrap();
    assert_eq!(owed.len(), 1, "the output is owed");
    kernel.resume(&store, &at(2)).ready().unwrap();
    assert_eq!(pages(store.inner(), &ledger).len(), 1, "sent once");
    let owed = crate::Outbox::pending(store.inner(), usize::MAX)
        .ready()
        .unwrap();
    assert!(owed.is_empty(), "its entry is cleared");
    kernel.resume(&store, &at(3)).ready().unwrap();
    assert_eq!(pages(store.inner(), &ledger).len(), 1, "never sent twice");
}

/// Decision 14.160: an outbox entry whose bytes do not decode has no
/// typed book to relay, and no retry makes it decode. A resume
/// dead-letters it at once, as `undecodable` (its bytes as held, its
/// origin the trigger it was written past, its producer), under
/// ANGZARR_REASON_PAYLOAD_UNDECODABLE with kind `command`, retry_count 0,
/// on its origin's stream, and clears it in the write that keeps the
/// letter: nothing is sent, and a second resume finds nothing owed.
#[test]
fn an_owed_entry_that_does_not_decode_is_dead_lettered_and_cleared() {
    use crate::v1::angzarr_dead_letter::{Payload as Letter, Why};
    use angzarr_ports::faulty::{Fault, FaultyStore};
    use angzarr_ports::{OutboxEntry, Write};
    let (registry, _handed) = registered(OPENED, Answers::default());
    let (store, log) = (
        FaultyStore::new(MemoryStore::new()),
        Arc::new(MemoryDeadLetters::new()),
    );
    store.fail([Fault::Sound, Fault::Sound, Fault::Unavailable]);
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    ));
    let _answered = kernel
        .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
        .ready();
    let owed = crate::Outbox::pending(store.inner(), usize::MAX)
        .ready()
        .unwrap();
    let [entry] = owed.as_slice() else {
        panic!("one entry owed: {owed:?}");
    };
    let corrupt = OutboxEntry {
        message: crate::Any {
            value: vec![0xff, 0xff, 0xff].into(),
            ..entry.message.clone()
        },
        ..entry.clone()
    };
    let swap = Write {
        cleared: std::slice::from_ref(&entry.id),
        outbox: std::slice::from_ref(&corrupt),
        ..Write::by(NAME)
    };
    crate::EventStore::write(store.inner(), swap)
        .ready()
        .unwrap();
    let letters = log.letters().len();
    kernel.resume(&store, &at(2)).ready().unwrap();
    let ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    assert!(pages(store.inner(), &ledger).is_empty(), "nothing is sent");
    let owed = crate::Outbox::pending(store.inner(), usize::MAX)
        .ready()
        .unwrap();
    assert!(owed.is_empty(), "the entry is cleared: {owed:?}");
    let origin = entry.trigger.stream.clone().expect("the entry's trigger");
    assert_eq!(origin, cover("account", 1), "written past its trigger");
    let kept = crate::DeadLetterStore::dead_letters(store.inner(), sref(&origin))
        .ready()
        .unwrap();
    let [kept] = kept.as_slice() else {
        panic!("one letter kept on the origin's stream: {kept:?}");
    };
    // Keyed by its failure's identity, the entry's id (owner's ruling):
    // two entries of one trigger that do not decode are two letters.
    assert_eq!(kept.at, angzarr_ports::DeadLetterAt::Command(entry.id));
    let letter = &kept.letter;
    let Some(Letter::Undecodable(undecodable)) = &letter.payload else {
        panic!("the undecodable arm: {letter:?}");
    };
    assert_eq!(undecodable.payload.as_ref(), Some(&corrupt.message));
    assert_eq!(undecodable.origin.as_ref(), Some(&entry.trigger));
    assert_eq!(undecodable.component, NAME);
    assert_eq!(letter.source_component, NAME);
    assert_eq!(letter.retry_count, 0);
    let Some(Why::Reason(reason)) = &letter.why else {
        panic!("a reason: {letter:?}");
    };
    assert_eq!(
        reason.code,
        crate::v1::AngzarrReason::PayloadUndecodable.as_str_name()
    );
    let kind = (reason.flat_args().into_iter()).find(|(name, _)| name == "kind");
    assert_eq!(kind, Some(("kind".to_string(), "command".to_string())));
    assert_eq!(log.letters().len(), letters + 1, "alerted once");
    kernel.resume(&store, &at(3)).ready().unwrap();
    assert_eq!(log.letters().len(), letters + 1, "never retried");
}

/// Decision 14.160 for an entry owed from before the store kept a
/// trigger (SQLite's migration 0012 reads it as the empty EventRef): its
/// letter has no origin to be placed on, yet a resume must still letter it
/// (alerted, its bytes and producer in the letter), keep it at the
/// no-origin place under the entry's id (the owner's ruling: an operator
/// must be able to find and clear it, and a letter only logged cannot be),
/// and clear the entry, never relay or retry it. A store that answered an
/// empty trigger with an error or left the entry owed would retry bytes
/// that never decode, for ever.
#[test]
fn an_owed_entry_with_no_trigger_on_record_that_does_not_decode_is_lettered_and_cleared() {
    use crate::v1::angzarr_dead_letter::Payload as Letter;
    use angzarr_ports::{OutboxEntry, Write};
    let (registry, _handed) = registered(OPENED, Answers::default());
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    ));
    let corrupt = OutboxEntry {
        id: angzarr_ports::Uuid::from_bytes([7; 16]),
        origin: NAME.to_string(),
        message: crate::Any {
            type_url: format!("/{}", <crate::v1::CommandBook as prost::Name>::full_name()),
            value: vec![0xff, 0xff, 0xff].into(),
        },
        edition: None,
        trigger: Default::default(),
    };
    let owed = Write {
        outbox: std::slice::from_ref(&corrupt),
        ..Write::by(NAME)
    };
    crate::EventStore::write(&store, owed).ready().unwrap();
    kernel.resume(&store, &at(1)).ready().unwrap();
    let owed = crate::Outbox::pending(&store, usize::MAX).ready().unwrap();
    assert!(owed.is_empty(), "the entry is cleared: {owed:?}");
    let letters = log.letters();
    let [letter] = letters.as_slice() else {
        panic!("one letter, alerted: {letters:?}");
    };
    let Some(Letter::Undecodable(undecodable)) = &letter.payload else {
        panic!("the undecodable arm: {letter:?}");
    };
    assert_eq!(undecodable.payload.as_ref(), Some(&corrupt.message));
    assert_eq!(undecodable.origin, Some(Default::default()), "no origin");
    assert_eq!(undecodable.component, NAME);
    assert_eq!(letter.source_component, NAME);
    let kept = crate::DeadLetterStore::dead_letters(&store, angzarr_ports::NO_ORIGIN)
        .ready()
        .unwrap();
    let [kept] = kept.as_slice() else {
        panic!("one letter kept at the no-origin place: {kept:?}");
    };
    assert_eq!(kept.at, angzarr_ports::DeadLetterAt::Command(corrupt.id));
    assert_eq!(&kept.letter, letter, "the letter alerted, kept");
    kernel.resume(&store, &at(2)).ready().unwrap();
    assert_eq!(log.letters().len(), 1, "never retried");
}

/// A process manager's step owed by position (its write never landed: a
/// crash before it) is run by no start (decision 14.166): a catch-up an
/// operator triggers runs it, as a policy's is, the account's stream
/// caught up for the process manager alone.
#[test]
fn a_catch_up_runs_a_step_owed_by_position() {
    let (registry, handed) = registered(OPENED, Answers::default());
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    let bare = Arc::new(crate::toys::registry());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(bare.clone()).on_retryable(no_retries()),
    ));
    let _answered = kernel
        .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
        .ready();
    assert!(handed.lock().unwrap().is_empty());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    ));
    kernel.resume(&store, &at(2)).ready().unwrap();
    assert!(handed.lock().unwrap().is_empty(), "a start runs no step");
    let caught = crate::toys::triggered(&kernel, &store, NAME, &at(3));
    assert_eq!(caught.len(), 1, "{caught:?}");
    assert_eq!(handed.lock().unwrap().len(), 1, "the owed step ran");
    assert_eq!(pages(&store, &instance(None)).len(), 1);
    assert_eq!(position(&store, NAME, &cover("account", 1)), 1);
}

/// Two steps owed by position on one stream are run by one catch-up, in
/// order: each step's write is conditional on the position the one before
/// it left (one past its trigger), so a run that held any other position
/// would have its second write refused and the step left owed.
#[test]
fn a_catch_up_runs_every_step_owed_on_a_stream() {
    let (registry, handed) = registered(OPENED, Answers::default());
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    let bare = Arc::new(crate::toys::registry());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(bare.clone()).on_retryable(no_retries()),
    ));
    for (n, payload) in [(1, AccountCmd::Open), (2, AccountCmd::Deposit(5))] {
        let _answered = kernel
            .handle::<Account, _>(&store, to_account(payload, n, None), &at(n as i64))
            .ready();
    }
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    ));
    let caught = crate::toys::triggered(&kernel, &store, NAME, &at(3));
    assert_eq!(
        (caught.len(), caught[0].outcome(), caught[0].position),
        (
            1,
            crate::toys::CatchUpOutcome::CaughtUp,
            crate::toys::seq(2)
        )
    );
    assert_eq!(handed.lock().unwrap().len(), 2, "both owed steps ran");
    assert_eq!(pages(&store, &instance(None)).len(), 2);
    assert_eq!(position(&store, NAME, &cover("account", 1)), 2);
    assert!(log.letters().is_empty(), "{:?}", log.letters());
}

/// A command the process manager sent that its destination refuses comes
/// back to its refusal callback (decision 14.136): handed the trigger's
/// book, the command as sent, the typed refusal and its instance's stream
/// (C-0983), with the instance's history as React's is (C-1062); its
/// answer's events are appended to the instance in one write, each caused
/// by the event that caused the refused command.
#[test]
fn a_refused_command_comes_back_to_the_refusal_callback() {
    let answers = Answers {
        cents: crate::toys::LEDGER_LIMIT + 1,
        ..Answers::default()
    };
    let refusals = Arc::clone(&answers.refusals);
    let (registry, _handed) = registered(OPENED, answers);
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    run(&store, &registry, &log, AccountCmd::Open, 1);
    let refusals = refusals.lock().unwrap().clone();
    assert_eq!(refusals.len(), 1, "called once");
    let refused = refusals[0].refused.clone().unwrap();
    assert_eq!(refused.instance, Some(instance(None)));
    let command = refused.command.unwrap();
    assert_eq!(command.cover.unwrap().aggregate, "ledger");
    assert!(refused.refusal.is_some(), "the typed refusal");
    let trigger = refused.trigger.unwrap();
    assert_eq!(trigger.cover, Some(cover("account", 1)));
    let history = refusals[0].history.clone().unwrap();
    assert_eq!(history.pages.len(), 1, "React's event is its history");
    let own = pages(&store, &instance(None));
    assert_eq!(own.len(), 2, "React's event, then the callback's");
    let meta = own[1].meta.clone().unwrap();
    let Some(event_meta::Causation::Event(cause)) = meta.causation else {
        panic!("caused by an event: {meta:?}");
    };
    let trigger = cause.produced.unwrap().causation.unwrap();
    assert_eq!(trigger.stream, Some(cover("account", 1)));
    assert_eq!(trigger.sequence, Some(Sequence::at(0)));
    assert!(log.letters().is_empty(), "{:?}", log.letters());
    let owed = crate::Outbox::pending(&store, usize::MAX).ready().unwrap();
    assert!(owed.is_empty(), "the refused command's entry is cleared");
}

/// Decision 14.196, C-1489: a process manager's command that expected a
/// sequence its target is not at comes back to its refusal callback once,
/// saying that the target has moved, expected and actual, with no refusal;
/// the target records nothing, and the command is neither sent again nor
/// dead-lettered, retries on or off. Guards the same number sent again to
/// the retry cap and then lettered, its instance never told.
#[test]
fn a_moved_target_comes_back_to_the_refusal_callback_once() {
    let answers = Answers {
        expects: Some(5),
        ..Answers::default()
    };
    let refusals = Arc::clone(&answers.refusals);
    let (registry, _handed) = registered(OPENED, answers);
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    let waits = Arc::new(crate::handle::retries_tests::Waits::default());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .time_with(waits.clone()),
    ));
    let _answered = kernel
        .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
        .ready();
    assert!(log.letters().is_empty(), "{:?}", log.letters());
    let refusals = refusals.lock().unwrap().clone();
    assert_eq!(refusals.len(), 1, "told once");
    let refused = refusals[0].refused.clone().unwrap();
    let moved = refused.moved.expect("that the target has moved");
    assert_eq!(moved.expected, Some(Sequence::at(5)));
    assert_eq!(moved.actual, Some(Sequence::at(0)));
    assert_eq!(refused.refusal, None, "no refusal beside it");
    assert!(
        streams(&store).iter().all(|s| s.aggregate != "ledger"),
        "the target records nothing"
    );
    assert_eq!(
        pages(&store, &instance(None)).len(),
        2,
        "the callback's too"
    );
}

/// The refusal callback is handed its instance's head as React is: its
/// history book's `next_sequence`, the sequence its first event is stored
/// at. Guards the router folding the callback's events from sequence 0
/// while the kernel stores them from the head, so an applier saw one
/// sequence deciding and another on replay.
#[test]
fn a_refusal_callback_is_handed_its_instances_head() {
    let answers = Answers {
        cents: crate::toys::LEDGER_LIMIT + 1,
        ..Answers::default()
    };
    let refusals = Arc::clone(&answers.refusals);
    let (registry, handed) = registered(OPENED, answers);
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    run(&store, &registry, &log, AccountCmd::Open, 1);
    let react = handed.lock().unwrap()[0].history.clone().unwrap();
    assert_eq!(react.next_sequence, Some(Sequence::at(0)), "React's head");
    let refusals = refusals.lock().unwrap().clone();
    assert_eq!(refusals.len(), 1, "called once");
    let history = refusals[0].history.clone().unwrap();
    assert_eq!(history.pages.len(), 1, "React's event is its history");
    assert_eq!(history.next_sequence, Some(Sequence::at(1)), "its head");
    let own = pages(&store, &instance(None));
    assert_eq!(own[1].sequence, Some(Sequence::at(1)), "stored at the head");
}

/// A refusal callback that fails is the process manager's bug: the
/// refused command it was handed is dead-lettered rejected_refusal, its
/// instance's stream named in it, and nothing is appended to the instance
/// (decision 14.151, C-1109).
#[test]
fn a_failing_refusal_callback_dead_letters_the_refused_command() {
    let answers = Answers {
        cents: crate::toys::LEDGER_LIMIT + 1,
        refusal_fails: Some(CodedError::bug("ONBOARDING_BROKEN", [])),
        ..Answers::default()
    };
    let (registry, _handed) = registered(OPENED, answers);
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    run(&store, &registry, &log, AccountCmd::Open, 1);
    assert_eq!(pages(&store, &instance(None)).len(), 1, "React's alone");
    let letters = log.letters();
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].source_component, NAME);
    assert_eq!(
        letters[0].source_component_kind,
        crate::v1::ComponentKind::ProcessManager as i32
    );
    let Some(crate::v1::angzarr_dead_letter::Payload::RejectedRefusal(refused)) =
        letters[0].payload.clone()
    else {
        panic!("rejected_refusal: {:?}", letters[0].payload);
    };
    assert_eq!(refused.instance, Some(instance(None)));
    assert_eq!(refused.command.unwrap().cover.unwrap().aggregate, "ledger");
    let owed = crate::Outbox::pending(&store, usize::MAX).ready().unwrap();
    assert!(owed.is_empty(), "the letter holds it: its entry is cleared");
}

/// An output the kernel cannot route is the process manager's bug, found
/// at its step, before its outbox write, as a policy's is (`Run::orders`,
/// C-0736): its trigger dead-lettered as rejected_events, its position
/// parked at it (PARK, the default; decision 14.163), nothing appended and
/// nothing owed. Guards the order written to the outbox with the position
/// past its trigger, refused only when sent, whatever the setting.
#[test]
fn an_output_the_kernel_cannot_route_is_refused_at_the_step() {
    let mut accounts = Registry::new();
    let upcaster = crate::Upcaster::new("account-upcaster", "account");
    crate::toys::register::<Account>(&mut accounts, upcaster).unwrap();
    let (registry, _) = registered_on(accounts, OPENED, Answers::default());
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    run(&store, &registry, &log, AccountCmd::Open, 1);
    let letters = log.letters();
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert!(
        matches!(
            letters[0].payload,
            Some(crate::v1::angzarr_dead_letter::Payload::RejectedEvents(_))
        ),
        "{:?}",
        letters[0].payload
    );
    assert_eq!(letters[0].source_component, NAME);
    assert_eq!(position(&store, NAME, &cover("account", 1)), 0, "parked");
    assert!(
        pages(&store, &instance(None)).is_empty(),
        "nothing appended"
    );
    let owed = crate::Outbox::pending(&store, usize::MAX).ready().unwrap();
    assert!(owed.is_empty(), "nothing owed: {owed:?}");
}

/// A refusal callback's output the kernel would refuse as any input (a
/// fact type of the account's sent as a command) is the callback's bug:
/// the refused command dead-lettered rejected_refusal (decision 14.151),
/// nothing appended for the callback, nothing owed. Guards the output
/// written to the outbox and refused only when sent, lettered as the
/// trigger's rejected_events.
#[test]
fn a_refusal_callbacks_malformed_output_is_lettered_rejected_refusal() {
    let payment = AccountFact::PaymentReceived(1).to_any();
    let answers = Answers {
        cents: crate::toys::LEDGER_LIMIT + 1,
        refusal_output: Some(cpb::Output {
            cover: Some(crate::v1::Cover {
                root: Some(crate::toys::root(2)),
                ..Default::default()
            }),
            body: Some(cpb::output::Body::Command(payment)),
            cause: None,
            expected_sequence: None,
        }),
        ..Answers::default()
    };
    let (registry, _handed) = registered(OPENED, answers);
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    run(&store, &registry, &log, AccountCmd::Open, 1);
    assert_eq!(pages(&store, &instance(None)).len(), 1, "React's alone");
    let letters = log.letters();
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert!(
        matches!(
            letters[0].payload,
            Some(crate::v1::angzarr_dead_letter::Payload::RejectedRefusal(_))
        ),
        "rejected_refusal: {:?}",
        letters[0].payload
    );
    let owed = crate::Outbox::pending(&store, usize::MAX).ready().unwrap();
    assert!(owed.is_empty(), "nothing owed: {owed:?}");
}

/// What a process manager's step runs on when it loses races: a store
/// that refuses chosen writes as a race lost ([`Fault::Conflict`]), and
/// waits kept, each jitter draw 0.5 (moving no wait).
mod races {
    use super::*;
    use crate::handle::retries_tests::Waits;
    use crate::OnRetryable;
    use angzarr_ports::faulty::{Fault, FaultyStore};
    use std::num::NonZeroU32;

    /// Retrying off, the race re-run cap at `runs`.
    fn capped(runs: u32) -> OnRetryable {
        OnRetryable {
            max_race_runs: NonZeroU32::new(runs).unwrap(),
            ..no_retries()
        }
    }

    /// The kernel's backoffs before its first `n` re-runs, jitter drawn 0.5.
    fn backoffs(n: u32) -> Vec<std::time::Duration> {
        (0..n).map(|k| capped(1).backoff.delay(k, 0.5)).collect()
    }

    /// `payload` handled over `store` on a driven bus, re-running a lost
    /// race as `retry` says (in the step, as either driver does), waiting
    /// on `waits`: what the call answered.
    fn handled(
        store: &FaultyStore<MemoryStore>,
        registry: &Arc<Registry>,
        (log, waits): (&Arc<MemoryDeadLetters>, &Arc<Waits>),
        retry: OnRetryable,
        payload: AccountCmd,
    ) -> Result<crate::Answer, crate::Failure<std::convert::Infallible>> {
        let kernel = Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(retry)
                .time_with(waits.clone()),
        );
        crate::Driven::new(kernel)
            .handle::<Account, _>(store, to_account(payload, 1, None), &at(1))
            .ready()
    }

    /// The account's write, then `conflicts` writes refused as a race
    /// lost.
    fn losing(conflicts: usize) -> Vec<Fault> {
        let mut faults = vec![Fault::Sound];
        faults.extend(std::iter::repeat_with(|| Fault::Conflict).take(conflicts));
        faults
    }

    /// A process manager's write that loses the race to another write of
    /// its instance's stream is run again on the instance's new head, after
    /// a backoff, and its answer lands (decision 14.84): a step given up at
    /// its first lost race would lose the answer.
    #[test]
    fn a_process_manager_losing_a_race_runs_again_and_lands() {
        let (registry, handed) = registered(OPENED, Answers::default());
        let store = FaultyStore::new(MemoryStore::new());
        let (log, waits) = (
            Arc::new(MemoryDeadLetters::new()),
            Arc::new(Waits::default()),
        );
        store.fail(losing(1));
        let answered = handled(
            &store,
            &registry,
            (&log, &waits),
            capped(3),
            AccountCmd::Open,
        );
        assert!(answered.is_ok(), "applied: {:?}", answered.err());
        assert_eq!(handed.lock().unwrap().len(), 2, "run again once");
        assert_eq!(waits.waited(), backoffs(1), "backed off before the re-run");
        assert_eq!(pages(store.inner(), &instance(None)).len(), 1, "landed");
        assert_eq!(position(store.inner(), NAME, &cover("account", 1)), 1);
    }

    /// The owner's ruling: a write refused for contention is logged at warn
    /// or above. Two processes running one process manager race on its
    /// instance's stream; the loser's refused append, which it runs again,
    /// is logged at warn naming the process manager, the instance's stream
    /// and the length it expected.
    #[test]
    fn a_process_managers_lost_race_is_logged_at_warn() {
        let (registry, _handed) = registered(OPENED, Answers::default());
        let store = FaultyStore::new(MemoryStore::new());
        let (log, waits) = (
            Arc::new(MemoryDeadLetters::new()),
            Arc::new(Waits::default()),
        );
        store.fail(losing(1));
        let logged = crate::testing::Logged::new();
        let answered = tracing::dispatcher::with_default(&logged.dispatch(), || {
            handled(
                &store,
                &registry,
                (&log, &waits),
                capped(3),
                AccountCmd::Open,
            )
        });
        assert!(answered.is_ok(), "{:?}", answered.err());
        let answered = crate::toys::Contended::warned(
            NAME,
            &instance(None),
            (0, 1),
            "angzarr-ports-store-conflict",
            "answered",
        );
        assert_eq!(crate::toys::contended(&logged), [answered]);
    }

    /// A process manager's write losing every race is run at most the race
    /// re-run cap's times (decision 14.84), backing off between runs by
    /// the run's own backoff, then given up: never run once only, never
    /// once more, never without end.
    #[test]
    fn a_process_manager_losing_every_race_stops_at_the_race_rerun_cap() {
        let (registry, handed) = registered(OPENED, Answers::default());
        let store = FaultyStore::new(MemoryStore::new());
        let (log, waits) = (
            Arc::new(MemoryDeadLetters::new()),
            Arc::new(Waits::default()),
        );
        store.fail(losing(5));
        let _answered = handled(
            &store,
            &registry,
            (&log, &waits),
            capped(3),
            AccountCmd::Open,
        );
        assert_eq!(handed.lock().unwrap().len(), 3, "run at the cap's runs");
        assert_eq!(waits.waited(), backoffs(2), "backed off between runs");
        assert!(pages(store.inner(), &instance(None)).is_empty());
    }

    /// `onboarding` sending a `Record` the ledger refuses: its refusal
    /// callback runs.
    fn refused() -> (Arc<Registry>, Arc<Mutex<Vec<Refused>>>) {
        let answers = Answers {
            cents: crate::toys::LEDGER_LIMIT + 1,
            ..Answers::default()
        };
        let refusals = Arc::clone(&answers.refusals);
        (registered(OPENED, answers).0, refusals)
    }

    /// The account's write and React's, then `conflicts` writes (the
    /// refusal callback's) refused as a race lost.
    fn callback_losing(conflicts: usize) -> Vec<Fault> {
        let mut faults = vec![Fault::Sound, Fault::Sound];
        faults.extend(std::iter::repeat_with(|| Fault::Conflict).take(conflicts));
        faults
    }

    /// A refusal callback's write that loses the race to another write of
    /// the instance's stream is run again on the new head, after a backoff,
    /// as React's is (decision 14.136): its events land. A callback given
    /// up at its first lost race would lose its answer.
    #[test]
    fn a_refusal_callback_losing_a_race_runs_again_and_lands() {
        let (registry, refusals) = refused();
        let store = FaultyStore::new(MemoryStore::new());
        let (log, waits) = (
            Arc::new(MemoryDeadLetters::new()),
            Arc::new(Waits::default()),
        );
        store.fail(callback_losing(1));
        let answered = handled(
            &store,
            &registry,
            (&log, &waits),
            capped(3),
            AccountCmd::Open,
        );
        assert!(answered.is_ok(), "applied: {:?}", answered.err());
        assert_eq!(refusals.lock().unwrap().len(), 2, "run again once");
        assert_eq!(waits.waited(), backoffs(1), "backed off before the re-run");
        assert_eq!(
            pages(store.inner(), &instance(None)).len(),
            2,
            "React's event, then the callback's"
        );
    }

    /// A refusal callback's write losing every race is run at most the
    /// race re-run cap's times, backing off between runs by the run's own
    /// backoff, then given up: never run once only, never once more, never
    /// without end.
    #[test]
    fn a_refusal_callback_losing_every_race_stops_at_the_race_rerun_cap() {
        let (registry, refusals) = refused();
        let store = FaultyStore::new(MemoryStore::new());
        let (log, waits) = (
            Arc::new(MemoryDeadLetters::new()),
            Arc::new(Waits::default()),
        );
        store.fail(callback_losing(5));
        let _answered = handled(
            &store,
            &registry,
            (&log, &waits),
            capped(3),
            AccountCmd::Open,
        );
        assert_eq!(refusals.lock().unwrap().len(), 3, "run at the cap's runs");
        assert_eq!(waits.waited(), backoffs(2), "backed off between runs");
        assert_eq!(
            pages(store.inner(), &instance(None)).len(),
            1,
            "React's alone"
        );
    }
}

/// What a command the process manager sends meets at a ledger that cannot
/// take it ([`crate::toys::failing_ledger`]): its handler's fault, or the
/// handler down for now.
mod failing_destinations {
    use super::*;
    use crate::angzarr_router::error::{Code, HandlerError, RetryableStatus};

    /// The ledger's handler faulting (INTERNAL): its bug.
    fn faults() -> HandlerError {
        CodedError {
            errors: Vec::new(),
            key: "toy-ledger-fault".to_string(),
            args: Default::default(),
            code: Code::Internal,
        }
        .into()
    }

    /// The ledger's handler unreachable for now (UNAVAILABLE): retryable.
    fn down() -> HandlerError {
        CodedError::retryable_bug(RetryableStatus::Unavailable, "toy-ledger-down", []).into()
    }

    /// `onboarding`, sending its `Record` to a ledger answering `how`, run
    /// on an `Opened` with retrying off: the store, and the letters raised.
    fn sent_to(how: fn() -> HandlerError) -> (MemoryStore, Arc<MemoryDeadLetters>) {
        let failing = crate::toys::failing_ledger(how);
        let (registry, _handed) = registered_on(failing, OPENED, Answers::default());
        let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
        run(&store, &registry, &log, AccountCmd::Open, 1);
        (store, log)
    }

    /// `onboarding` and a second process manager, `welcoming`, both
    /// started by `Opened`, on `registry`, in that order.
    fn two_on(registry: Registry) -> Registry {
        let (registry, _handed) = registered_as(registry, NAME, OPENED, Answers::default());
        registered_as(registry, "welcoming", OPENED, Answers::default()).0
    }

    /// A resume answers a store failure met sending the process managers'
    /// owed outputs, whatever failed before it (owner's ruling,
    /// 2026-12-12): here the first manager's output fails on its own (the
    /// ledger down, left owed) and the second's write meets the store's
    /// failure. Guards the store's failure lost behind the first failure,
    /// the resume answering a step's failure the kernel runs again.
    #[test]
    fn a_store_failure_resuming_after_a_steps_own_failure_is_answered() {
        use angzarr_ports::faulty::{Fault, FaultyStore};
        let registry = Arc::new(two_on(crate::toys::registry()));
        let store = FaultyStore::new(MemoryStore::new());
        // The account's write, then each manager's write and its send
        // failing, `onboarding`'s then `welcoming`'s.
        let failing = [Fault::Sound, Fault::Unavailable];
        store.fail([[Fault::Sound].as_slice(), &failing, &failing].concat());
        let kernel = crate::Driven::new(Kernel::new(Settings::new(registry.clone())));
        let _answered = kernel
            .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
            .ready();
        let owed = |store: &MemoryStore| {
            let owed = crate::Outbox::pending(store, usize::MAX).ready().unwrap();
            owed.len()
        };
        assert_eq!(owed(store.inner()), 2, "{:?}", store.writes());
        let down_once = Arc::new(two_on(crate::toys::ledger_failing_first(down)));
        let kernel = crate::Driven::new(Kernel::new(
            Settings::new(down_once.clone()).on_retryable(no_retries()),
        ));
        store.fail([Fault::Unavailable]);
        let resumed = kernel.resume(&store, &at(3)).ready();
        assert!(
            matches!(&resumed, Err(crate::Failure::Downstream(downstream)) if matches!(downstream.error, crate::StepError::Kernel(crate::KernelError::Store(_)))),
            "the store's failure answered: {:?}",
            resumed.err()
        );
        assert_eq!(owed(store.inner()), 2, "both owed");
    }

    /// How many outputs the process managers owe.
    fn owed(store: &MemoryStore) -> usize {
        let owed = crate::Outbox::pending(store, usize::MAX).ready().unwrap();
        owed.len()
    }

    /// The ledger every `Record` goes to.
    fn ledger_cover() -> Cover {
        Cover {
            aggregate: "ledger".to_string(),
            root: Some(ledger_root()),
            edition: None,
        }
    }

    /// Whether `failure`, a step's the bus reported, is the store's.
    fn store_failed(failure: Option<&angzarr_bus::Failed>) -> bool {
        failure.is_some_and(|failed| {
            coded_diagnostic::Diagnostic::code(&failed.cause) == "angzarr-ports-store-unavailable"
        })
    }

    /// `onboarding` sending its `Record` twice, to two ledgers, the ledger
    /// aggregate down for the first alone ([`crate::toys::ledger_failing_first`]), run on an
    /// `Opened` on a driven bus, the store failing as `script` tells it
    /// before the account's write: the store, and the step's failure the
    /// bus reported last.
    fn sent_twice(
        script: impl FnOnce(&angzarr_ports::faulty::FaultyStore<MemoryStore>),
    ) -> (
        angzarr_ports::faulty::FaultyStore<MemoryStore>,
        Option<angzarr_bus::Failed>,
    ) {
        let twice = Answers {
            twice: true,
            ..Answers::default()
        };
        let down_once = crate::toys::ledger_failing_first(down);
        let (registry, _handed) = registered_as(down_once, NAME, OPENED, twice);
        let registry = Arc::new(registry);
        let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
        script(&store);
        let reports = crate::toys::Reports::new();
        let kernel =
            crate::Driven::new(Kernel::new(Settings::new(registry.clone()))).told(reports.told());
        let answered = kernel
            .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
            .ready();
        assert!(answered.is_ok(), "the call's own answer: {answered:?}");
        (store, reports.of(NAME).last().cloned())
    }

    /// Of a process manager step's outputs, a store failure is the step's
    /// answer whatever failed before it (owner's ruling "store wins
    /// everywhere", 2026-12-12): here its first `Record`'s step fails on
    /// its own (the ledger down, retries off) and the second's write meets
    /// the store's failure. Guards the store's failure lost behind the
    /// first output's, the bus told a failure the kernel runs again as if
    /// the store were sound. Both stay owed, the first as its own
    /// failure leaves it.
    #[test]
    fn a_store_failure_after_an_outputs_own_failure_is_the_steps_answer() {
        use angzarr_ports::faulty::Fault;
        // The account's write, `onboarding`'s write; its first output
        // fails before writing, its second's write fails.
        let faults = [Fault::Sound, Fault::Sound, Fault::Unavailable];
        let (store, failure) = sent_twice(|store| store.fail(faults));
        assert!(store_failed(failure.as_ref()), "the store's: {failure:?}");
        assert_eq!(owed(store.inner()), 2, "both owed");
        assert_eq!(pages(store.inner(), &ledger_cover()), [], "neither landed");
    }

    /// As for a later output's write, a store failure clearing a later
    /// output's entry is the step's answer whatever failed before it
    /// (owner's ruling "store wins everywhere", 2026-12-12): the first
    /// `Record` fails on its own, the second lands and its clear fails.
    /// Guards the clear's failure lost behind the first output's. Both stay
    /// owed: the first as its own failure leaves it, the second uncleared.
    #[test]
    fn a_store_failure_clearing_after_an_outputs_own_failure_is_the_steps_answer() {
        // Its first output fails before writing, so is never cleared; its
        // second lands, and its clear, the step's first, fails.
        let (store, failure) = sent_twice(|store| store.fail_clear(1));
        assert!(store_failed(failure.as_ref()), "the store's: {failure:?}");
        assert_eq!(owed(store.inner()), 2, "both owed");
        let landed = pages(store.inner(), &ledger_cover());
        assert_eq!(landed.len(), 1, "the second landed");
    }

    /// A command the process manager sent whose destination's handler
    /// faults is that handler's bug: dead-lettered once (its dispatch
    /// raised the letter; a second would alert an operator twice for one
    /// fault) and its outbox entry done, cleared. An entry left owed would
    /// be sent again by every resume, each time faulting again.
    #[test]
    fn a_sent_command_whose_handler_faults_is_dead_lettered_once_and_cleared() {
        let (store, log) = sent_to(faults);
        let letters = log.letters();
        assert_eq!(letters.len(), 1, "{letters:?}");
        let Some(crate::v1::angzarr_dead_letter::Payload::RejectedCommand(command)) =
            letters[0].payload.clone()
        else {
            panic!("rejected_command: {:?}", letters[0].payload);
        };
        assert_eq!(command.cover.unwrap().aggregate, "ledger");
        let owed = crate::Outbox::pending(&store, usize::MAX).ready().unwrap();
        assert!(owed.is_empty(), "its entry is done: {owed:?}");
    }

    /// A fact the process manager sends that its destination refuses as
    /// the fact itself bad (here its `Record`, a type the ledger takes in no
    /// fact handler: `ANGZARR_REASON_NO_FACT_HANDLER`) is the process
    /// manager's bug, never a fact to send again (process-managers.md §6,
    /// command-handling.md §3, dead-letters.md §1; C-1068): its trigger is
    /// dead-lettered once, as rejected_events under the destination's
    /// reason, its outbox entry is done, and a resume sends nothing. Guards
    /// the failure mode of the bad fact left owed with no letter, sent again
    /// by every resume for ever.
    #[test]
    fn a_sent_fact_refused_as_bad_output_dead_letters_its_trigger_and_is_cleared() {
        let answers = Answers {
            record_as_fact: true,
            ..Answers::default()
        };
        let (registry, _handed) = registered(OPENED, answers);
        let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
        run(&store, &registry, &log, AccountCmd::Open, 1);
        assert_eq!(owed(&store), 0, "its entry is done: {:?}", log.letters());
        let letter = crate::toys::one_letter(log.letters());
        assert_eq!(letter.source_component, NAME);
        let Some(crate::v1::angzarr_dead_letter::Payload::RejectedEvents(book)) = &letter.payload
        else {
            panic!("rejected_events: {:?}", letter.payload);
        };
        assert_eq!(book.cover, Some(cover("account", 1)), "its trigger's book");
        assert!(
            format!("{:?}", letter.why).contains("ANGZARR_REASON_NO_FACT_HANDLER"),
            "the destination's reason: {:?}",
            letter.why
        );
        let kernel = crate::Driven::new(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(no_retries()),
        ));
        for n in [2, 3] {
            let resumed = kernel.resume(&store, &at(n)).ready();
            assert!(resumed.is_ok(), "{:?}", resumed.err());
        }
        assert_eq!(log.letters().len(), 1, "nothing sent again");
        assert_eq!(owed(&store), 0);
        assert_eq!(pages(&store, &ledger_cover()), [], "nothing recorded");
    }

    /// Under `OnHandlerFailure::Park` the process manager's bad fact is still
    /// done: relayed after the step that wrote it moved the position, its
    /// trigger is dead-lettered, rejected_events under the destination's
    /// reason, and its outbox entry cleared, so a resume sends nothing.
    /// Guards the bad fact left owed and sent again by every resume for
    /// ever.
    #[test]
    fn under_park_a_sent_fact_refused_as_bad_output_is_still_cleared() {
        let answers = Answers {
            record_as_fact: true,
            ..Answers::default()
        };
        let (registry, _handed) = registered(OPENED, answers);
        let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
        let kernel = crate::Driven::new(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(no_retries())
                .on_handler_failure(crate::OnHandlerFailure::Park),
        ));
        let _answered = kernel
            .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
            .ready();
        assert_eq!(owed(&store), 0, "done: {:?}", log.letters());
        let letter = crate::toys::one_letter(log.letters());
        assert_eq!(letter.source_component, NAME);
        let Some(crate::v1::angzarr_dead_letter::Payload::RejectedEvents(book)) = &letter.payload
        else {
            panic!("rejected_events: {:?}", letter.payload);
        };
        assert_eq!(book.cover, Some(cover("account", 1)), "its trigger's book");
        assert!(
            format!("{:?}", letter.why).contains("ANGZARR_REASON_NO_FACT_HANDLER"),
            "the destination's reason: {:?}",
            letter.why
        );
        let resumed = kernel.resume(&store, &at(2)).ready();
        assert!(resumed.is_ok(), "{:?}", resumed.err());
        assert_eq!(log.letters().len(), 1, "nothing sent again");
    }

    /// A refusal callback's events are stamped as React's are, at the
    /// later of now and the instance stream's last `recorded_at`
    /// (identity-and-streams.md §5), the instant the callback is told: here
    /// React's command, owed (its ledger down at 10s on the host's clock),
    /// is refused when a resume at 5s sends it. Guards the callback's event
    /// recorded before React's, the instance's `recorded_at` going
    /// backwards (review r3 F2).
    #[test]
    fn a_refusal_callbacks_events_are_never_recorded_before_its_streams_last() {
        let answers = Answers {
            cents: crate::toys::LEDGER_LIMIT + 1,
            ..Answers::default()
        };
        let refusals = Arc::clone(&answers.refusals);
        let down_once = crate::toys::ledger_failing_first(down);
        let (registry, _handed) = registered_on(down_once, OPENED, answers);
        let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
        let clock = Arc::new(crate::toys::Clock::default());
        let kernel = crate::Driven::new(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .time_with(clock.clone()),
        ));
        let book = to_account(AccountCmd::Open, 1, None);
        clock.set(10);
        let _owed = kernel.handle::<Account, _>(&store, book, &at(10)).ready();
        assert_eq!(owed(&store), 1, "React's command is owed");
        clock.set(5);
        kernel.resume(&store, &at(5)).ready().unwrap();
        let refusals = refusals.lock().unwrap().clone();
        assert_eq!(refusals.len(), 1, "refused when sent");
        assert_eq!(recorded_seconds(&store), [10, 10]);
        let told = refusals[0].recorded_at.unwrap_or_default().seconds;
        assert_eq!(told, 10, "the instant its events are stamped");
    }

    /// A v0 `Credited` stored as account 1's first event, under the
    /// instance's correlation: a stored shape the account's upcaster brings
    /// to its current one.
    fn stored_credited(store: &MemoryStore) {
        use crate::v1::{command_cause, ClientCause, CommandCause, EventMeta, EventPage};
        let credited = crate::pack(&crate::toys::account::v0::Credited { euros: 2 });
        let page = EventPage {
            body: Some(crate::v1::event_page::Body::Event(credited)),
            meta: Some(EventMeta {
                causation: Some(event_meta::Causation::Command(CommandCause {
                    command_id: Some(crate::toys::command_id(1)),
                    provenance: Some(command_cause::Provenance::Client(ClientCause {})),
                })),
                correlation_id: Some(correlation()),
                recorded_at: Some(crate::toys::instant(1)),
                rules_version: VERSION.to_string(),
            }),
            sequence: Some(Sequence::at(0)),
        };
        let account = cover("account", 1);
        let pages = [page];
        let write = crate::Write::append("account", sref(&account), 0, &pages);
        store.write(write).ready().unwrap();
    }

    /// The pages' types of each trigger `onboarding`'s refusal callback
    /// was handed, when its `Record` (started by `starting`), left owed by
    /// the ledger down, is refused as a resume sends it: its trigger a v0
    /// `Credited` the account's `upcaster` brings to its current shape.
    /// Each refusal is answered: nothing owed after, nothing dead-lettered.
    fn handed_when_relayed(upcaster: crate::Upcaster, starting: &str) -> Vec<Vec<String>> {
        let answers = Answers {
            cents: crate::toys::LEDGER_LIMIT + 1,
            ..Answers::default()
        };
        let refusals = Arc::clone(&answers.refusals);
        let down_once = crate::toys::ledger_failing_first_upcasting(down, upcaster);
        let (registry, _handed) = registered_on(down_once, starting, answers);
        let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
        stored_credited(&store);
        let kernel = crate::Driven::new(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(no_retries()),
        ));
        let _owed = crate::toys::triggered(&kernel, &store, NAME, &at(2));
        assert_eq!(owed(&store), 1, "its Record is owed: {:?}", log.letters());
        let resumed = kernel.resume(&store, &at(3)).ready();
        assert!(resumed.is_ok(), "{:?}", resumed.err());
        assert_eq!(owed(&store), 0, "the refused Record's entry is done");
        assert!(log.letters().is_empty(), "{:?}", log.letters());
        let handed = refusals.lock().unwrap().clone();
        (handed.into_iter())
            .map(|request| {
                let trigger = request.refused.and_then(|refused| refused.trigger);
                (trigger.unwrap_or_default().pages.iter())
                    .filter_map(crate::angzarr_router::page_event)
                    .map(|event| crate::type_name(&event.type_url).to_string())
                    .collect()
            })
            .collect()
    }

    /// An owed output's refusal is handed its trigger upcast, as every
    /// reader is handed events (decision 14.39): here a 1:1 rule brings the
    /// stored v0 `Credited` to an `Opened`. Guards the callback deciding on
    /// a stored shape, or failing to decode it (review r3 F3).
    #[test]
    fn an_owed_outputs_refusal_is_handed_its_trigger_upcast() {
        let upcaster = crate::Upcaster::new("account-upcaster", "account")
            .rule::<crate::toys::account::v0::Credited, crate::toys::account::Opened>(
            |_| Ok(crate::toys::account::Opened {}),
        );
        assert_eq!(handed_when_relayed(upcaster, OPENED), [[OPENED]]);
    }

    /// The account's upcaster splitting the stored v0 `Credited` into the
    /// parts named `parts`, in order.
    fn splitting(parts: [&'static str; 2]) -> crate::Upcaster {
        type Split = fn(
            crate::toys::account::v0::Credited,
        ) -> Result<Vec<angzarr_proto::Any>, coded_diagnostic::Report>;
        fn part(name: &str) -> angzarr_proto::Any {
            match name {
                OPENED => crate::pack(&crate::toys::account::Opened {}),
                _ => crate::pack(&crate::toys::account::Deposited { cents: 1 }),
            }
        }
        let split: Split = match parts[0] {
            OPENED => |_| Ok(vec![part(OPENED), part(DEPOSITED)]),
            _ => |_| Ok(vec![part(DEPOSITED), part(OPENED)]),
        };
        crate::Upcaster::new("account-upcaster", "account")
            .split::<crate::toys::account::v0::Credited>(&parts, split)
    }

    /// Each event a process manager answers is caused by the page it names
    /// (`Accepted.causes`; decision 14.187), not by its book's first: here
    /// a split's two parts, one own event each. Guards every event of a
    /// book caused by its first page, the audit trail naming the wrong one.
    #[test]
    fn each_event_is_caused_by_the_page_it_names() {
        let mut toys = Registry::new();
        crate::toys::register::<Account>(&mut toys, splitting([DEPOSITED, OPENED])).unwrap();
        crate::toys::register::<crate::toys::Ledger>(
            &mut toys,
            crate::Upcaster::new("ledger-upcaster", "ledger"),
        )
        .unwrap();
        let (registry, _handed) = registered_on(toys, DEPOSITED, Answers::default());
        let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
        stored_credited(&store);
        let kernel = crate::Driven::new(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(no_retries()),
        ));
        let _caught = crate::toys::triggered(&kernel, &store, NAME, &at(2));
        assert!(log.letters().is_empty(), "{:?}", log.letters());
        let causes: Vec<Option<Sequence>> = (pages(&store, &instance(None)).into_iter())
            .map(|page| {
                let Some(event_meta::Causation::Event(cause)) = page.meta?.causation else {
                    return None;
                };
                cause.produced?.causation?.sequence
            })
            .collect();
        let parts: Vec<Option<u32>> = causes.iter().map(|at| at.map(|at| at.sub)).collect();
        assert_eq!(parts, [Some(0), Some(1)]);
    }

    /// An owed output whose trigger is a split's part (decision 14.123),
    /// here its second, `Opened`, is handed its refusal with the split's
    /// parts. Guards the refusal lost with no trace: no page of the stored
    /// book named the part, and the entry was cleared with no callback and
    /// no letter (review r3 F3).
    #[test]
    fn an_owed_outputs_refusal_triggered_by_a_splits_later_part_is_answered() {
        let upcaster = splitting([DEPOSITED, OPENED]);
        let handed = handed_when_relayed(upcaster, DEPOSITED);
        assert_eq!(handed, [[DEPOSITED, OPENED]]);
    }

    /// As for a later part, the split's first: a stored page is no part
    /// (its sequence carries no part count), so its first part was lost
    /// alike (review r3 F3).
    #[test]
    fn an_owed_outputs_refusal_triggered_by_a_splits_first_part_is_answered() {
        let handed = handed_when_relayed(splitting([OPENED, DEPOSITED]), OPENED);
        assert_eq!(handed, [[OPENED, DEPOSITED]]);
    }

    /// A command the process manager sent whose destination's handler is
    /// down, with retrying off, is neither its bug nor given up: nothing is
    /// dead-lettered and its entry stays owed, for a resume to send again.
    /// Taken for a fault, it would be cleared and lost.
    #[test]
    fn a_sent_command_whose_handler_is_down_stays_owed_with_retries_off() {
        let (store, log) = sent_to(down);
        assert!(log.letters().is_empty(), "{:?}", log.letters());
        let owed = crate::Outbox::pending(&store, usize::MAX).ready().unwrap();
        assert_eq!(owed.len(), 1, "the command is owed: {owed:?}");
    }
}

/// A process manager's React that fails as a retryable bug is run again,
/// as a policy's is, under the kernel's retry settings; any other failure
/// is not.
mod retries {
    use super::*;
    use crate::handle::retries_tests::Waits;
    use crate::OnRetryable;
    use angzarr_router::error::RetryableStatus;

    /// `answers`' React through a kernel retrying `max_retries` times,
    /// waiting on `waits`, over `store`.
    fn run_retrying(store: &MemoryStore, answers: Answers, waits: &Arc<Waits>) -> usize {
        let (registry, handed) = registered(OPENED, answers);
        let log = Arc::new(MemoryDeadLetters::new());
        let retry = OnRetryable {
            max_retries: 3,
            ..OnRetryable::default()
        };
        let kernel = Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(retry)
                .time_with(waits.clone()),
        );
        let _answered = crate::Driven::serving(kernel)
            .handle::<Account, _>(store, to_account(AccountCmd::Open, 1, None), &at(1))
            .ready();
        let calls = handed.lock().unwrap().len();
        calls
    }

    /// A React failing as a retryable bug (UNAVAILABLE) twice is run again,
    /// backing off longer each time, and its third run lands: a failure
    /// not retried would dead-letter a step the next run handles, and a
    /// retry count that never grows would back off alike each time.
    #[test]
    fn a_retryable_react_failure_is_run_again_and_lands() {
        let answers = Answers {
            fails: Some(CodedError::retryable_bug(
                RetryableStatus::Unavailable,
                "onboarding-down",
                [],
            )),
            fails_times: Some(2),
            ..Answers::default()
        };
        let (store, waits) = (MemoryStore::new(), Arc::new(Waits::default()));
        assert_eq!(run_retrying(&store, answers, &waits), 3);
        let retry = OnRetryable::default();
        let backoffs = vec![retry.backoff.delay(0, 0.5), retry.backoff.delay(1, 0.5)];
        assert_eq!(waits.waited(), backoffs, "backed off longer each retry");
        assert_eq!(
            pages(&store, &instance(None)).len(),
            1,
            "the third run landed"
        );
    }

    /// A React failing as a plain bug is never run again, retrying on or
    /// off: run again, it would only fail again, and its book is
    /// dead-lettered at once.
    #[test]
    fn a_react_bug_is_not_run_again() {
        let answers = Answers {
            fails: Some(CodedError::bug("ONBOARDING_BROKEN", [])),
            ..Answers::default()
        };
        let (store, waits) = (MemoryStore::new(), Arc::new(Waits::default()));
        assert_eq!(run_retrying(&store, answers, &waits), 1, "run once");
    }

    /// `onboarding` sending a `Record` the ledger refuses, its refusal
    /// callback failing as a retryable bug (UNAVAILABLE) its first
    /// `fail_first` calls, through a kernel retrying 3 times, waiting on
    /// `waits`, over `store`: the callback's calls and the dead letters.
    fn refused_retrying(
        store: &MemoryStore,
        fail_first: Option<usize>,
        waits: &Arc<Waits>,
    ) -> (usize, Vec<crate::v1::AngzarrDeadLetter>) {
        let answers = Answers {
            cents: crate::toys::LEDGER_LIMIT + 1,
            refusal_fails: Some(CodedError::retryable_bug(
                RetryableStatus::Unavailable,
                "onboarding-down",
                [],
            )),
            refusal_fails_times: fail_first,
            ..Answers::default()
        };
        let refusals = Arc::clone(&answers.refusals);
        let (registry, _handed) = registered(OPENED, answers);
        let log = Arc::new(MemoryDeadLetters::new());
        let retry = OnRetryable {
            max_retries: 3,
            ..OnRetryable::default()
        };
        let kernel = Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(retry)
                .time_with(waits.clone()),
        );
        let _answered = crate::Driven::serving(kernel)
            .handle::<Account, _>(store, to_account(AccountCmd::Open, 1, None), &at(1))
            .ready();
        let calls = refusals.lock().unwrap().len();
        (calls, log.letters())
    }

    /// A refusal callback failing as a retryable bug is a process manager's
    /// handler failing (process-managers.md §6, command-handling.md §3):
    /// run again, backing off longer each time, and its third run's event
    /// lands on the instance, nothing dead-lettered. Guards the callback's
    /// retryable bug dead-lettered at once where React's is retried.
    #[test]
    fn a_retryable_refusal_callback_failure_is_run_again_and_lands() {
        let (store, waits) = (MemoryStore::new(), Arc::new(Waits::default()));
        let (calls, letters) = refused_retrying(&store, Some(2), &waits);
        assert_eq!(calls, 3);
        let retry = OnRetryable::default();
        let backoffs = vec![retry.backoff.delay(0, 0.5), retry.backoff.delay(1, 0.5)];
        assert_eq!(waits.waited(), backoffs, "backed off longer each retry");
        assert!(letters.is_empty(), "{letters:?}");
        assert_eq!(
            pages(&store, &instance(None)).len(),
            2,
            "React's event, then the callback's"
        );
    }

    /// One that never recovers is run to the cap, then the refused command
    /// it was handed is dead-lettered as rejected_refusal with its retries
    /// (decision 14.151), and nothing of it is appended.
    #[test]
    fn a_retryable_refusal_callback_failure_at_the_cap_is_dead_lettered_with_its_retries() {
        let (store, waits) = (MemoryStore::new(), Arc::new(Waits::default()));
        let (calls, letters) = refused_retrying(&store, None, &waits);
        assert_eq!(calls, 4, "the first run and three retries");
        let letter = crate::toys::one_letter(letters);
        assert!(
            matches!(
                letter.payload,
                Some(crate::v1::angzarr_dead_letter::Payload::RejectedRefusal(_))
            ),
            "{letter:?}"
        );
        assert_eq!(letter.retry_count, 3, "{letter:?}");
        assert_eq!(pages(&store, &instance(None)).len(), 1, "React's alone");
    }

    /// A command the process manager sent whose destination's write keeps
    /// failing (the store unavailable) is run again to the retry cap, then
    /// given up: dead-lettered at its retries and its outbox entry done,
    /// cleared. An entry left owed after its letter would be sent again
    /// by every resume, each time dead-lettered again.
    #[test]
    fn a_sent_command_given_up_at_the_retry_cap_is_cleared_from_the_outbox() {
        use angzarr_ports::faulty::{Fault, FaultyStore};
        let (registry, _handed) = registered(OPENED, Answers::default());
        let store = FaultyStore::new(MemoryStore::new());
        let (log, waits) = (
            Arc::new(MemoryDeadLetters::new()),
            Arc::new(Waits::default()),
        );
        let mut faults = vec![Fault::Sound, Fault::Sound];
        faults.extend(std::iter::repeat_with(|| Fault::Unavailable).take(3));
        store.fail(faults);
        let retry = OnRetryable {
            max_retries: 2,
            ..OnRetryable::default()
        };
        let kernel = Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(retry)
                .time_with(waits.clone()),
        );
        let _answered = crate::Driven::serving(kernel)
            .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
            .ready();
        let wrote = store.writes();
        let tried = (wrote.iter())
            .filter(|w| {
                w.wrote
                    .as_ref()
                    .is_some_and(|(c, _)| c.aggregate == "ledger")
            })
            .count();
        assert_eq!(tried, 3, "run to the cap: {wrote:?}");
        let letter = crate::toys::one_letter(log.letters());
        assert_eq!(letter.retry_count, 2, "{letter:?}");
        let owed = crate::Outbox::pending(store.inner(), usize::MAX)
            .ready()
            .unwrap();
        assert!(owed.is_empty(), "its entry is done: {owed:?}");
    }

    /// A fact the process manager sends is never dead-lettered (decision
    /// 14.120) and never given up: one its destination cannot record yet,
    /// its store down through every retry, stays owed in the outbox, and a
    /// resume sends it once the store is back. Its entry cleared as done
    /// would lose the fact.
    #[test]
    fn a_sent_fact_its_destination_cannot_record_stays_owed_through_the_retry_cap() {
        use angzarr_ports::faulty::{Fault, FaultyStore};
        let answers = Answers {
            pays: true,
            cents: 3,
            ..Answers::default()
        };
        let (registry, _handed) = registered(OPENED, answers);
        let store = FaultyStore::new(MemoryStore::new());
        let (log, waits) = (
            Arc::new(MemoryDeadLetters::new()),
            Arc::new(Waits::default()),
        );
        let mut faults = vec![Fault::Sound, Fault::Sound];
        faults.extend(std::iter::repeat_with(|| Fault::Unavailable).take(3));
        store.fail(faults);
        let retry = OnRetryable {
            max_retries: 2,
            ..OnRetryable::default()
        };
        let kernel = crate::Driven::serving(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .on_retryable(retry)
                .time_with(waits.clone()),
        ));
        let _answered = kernel
            .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
            .ready();
        assert_eq!(waits.waited().len(), 2, "run to the cap");
        assert!(log.letters().is_empty(), "{:?}", log.letters());
        let owed = crate::Outbox::pending(store.inner(), usize::MAX)
            .ready()
            .unwrap();
        assert_eq!(owed.len(), 1, "the fact is owed: {owed:?}");
        kernel.resume(&store, &at(2)).ready().unwrap();
        let account = pages(store.inner(), &cover("account", 2));
        let received = (account.iter())
            .filter_map(crate::angzarr_router::page_event)
            .filter(|event| event.type_url.ends_with("Received"))
            .count();
        assert_eq!(received, 1, "sent once the store is back");
    }
}

/// `registry`'s kernel on a served bus, logging to `log`, its handlers'
/// failures moved past (SKIP).
fn skipping<'k>(registry: &'k Arc<Registry>, log: &'k Arc<MemoryDeadLetters>) -> crate::Driven<'k> {
    crate::Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries())
            .on_handler_failure(crate::OnHandlerFailure::Skip),
    ))
}

/// Decision 14.163, SKIP (C-1157): a call whose process manager, behind
/// the stream's head (its earlier event committed without it), first
/// catches up on that event, fails on it and is moved past it, manages
/// the call's own event in that same call: the stream goes on. Guards the
/// committed event left owed behind a passed catch-up, handed only by the
/// stream's next commit or a resume (the shape an inline projector had).
#[test]
fn under_skip_a_call_manages_its_own_event_after_a_passed_catch_up() {
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    // Opened (0), its instance started, the process manager at 1.
    let (started, _) = registered(OPENED, Answers::default());
    run(&store, &started, &log, AccountCmd::Open, 1);
    // A deposit (1) committed without the process manager: it is behind.
    let bare = Arc::new(crate::toys::registry());
    run(&store, &bare, &log, AccountCmd::Deposit(5), 2);
    assert_eq!(position(&store, NAME, &cover("account", 1)), 1);
    let answers = Answers {
        fails: Some(CodedError::bug("toy-broken", [])),
        fails_times: Some(1),
        ..Answers::default()
    };
    let (registry, handed) = registered(OPENED, answers);
    let kernel = skipping(&registry, &log);
    let deposit = to_account(AccountCmd::Deposit(6), 3, None);
    let handled = kernel.handle::<Account, _>(&store, deposit, &at(3)).ready();
    assert!(handled.is_ok(), "the call's own answer: {handled:?}");
    let handed: Vec<Vec<u64>> = (handed.lock().unwrap().iter())
        .map(|request| {
            (request.events.iter().flat_map(|book| &book.pages))
                .map(|page| page.plain_sequence())
                .collect()
        })
        .collect();
    assert_eq!(handed, [vec![1], vec![2]], "the catch-up, then its own");
    assert_eq!(log.letters().len(), 1, "the catch-up, lettered");
    let recorded: Vec<u64> = (pages(&store, &instance(None)).iter())
        .filter_map(crate::angzarr_router::page_event)
        .map(|event| {
            <ledger::Recorded as Payload>::from_any(event)
                .unwrap()
                .source_sequence
        })
        .collect();
    assert_eq!(recorded, [0, 2], "the opening's step, then the call's own");
    assert_eq!(position(&store, NAME, &cover("account", 1)), 3);
}

/// The one letter `store` keeps.
fn one_kept(store: &MemoryStore) -> crate::angzarr_ports::KeptLetter {
    let kept = (crate::DeadLetterStore::kept_letters(store, None, usize::MAX))
        .ready()
        .unwrap();
    let [letter] = kept.as_slice() else {
        panic!("one letter: {kept:?}");
    };
    letter.clone()
}

/// dlq-admin.md §4, event entries: a process manager that failed on an
/// event and was moved past it (SKIP) is handed the event again by its
/// replay, with its instance's history as it is now: its event appended
/// and its command sent once, the replay recorded APPLIED, its position
/// past as it was, and no later run handing the event again. Guards a
/// process manager's SKIP letter refused replay, or one handed twice.
#[test]
fn a_passed_process_manager_letters_replay_runs_its_step_once() {
    let answers = Answers {
        fails: Some(CodedError::bug("toy-broken", [])),
        fails_times: Some(1),
        ..Answers::default()
    };
    let (registry, handed) = registered(OPENED, answers);
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    let kernel = skipping(&registry, &log);
    let open = to_account(AccountCmd::Open, 1, None);
    let _failed = kernel.handle::<Account, _>(&store, open, &at(1)).ready();
    let letter = one_kept(&store);
    let passed = position(&store, NAME, &cover("account", 1));
    assert!(
        pages(&store, &instance(None)).is_empty(),
        "nothing appended"
    );
    let replayed = (kernel.replay_dead_letter(&store, letter.id, &at(30)))
        .ready()
        .unwrap()
        .replay
        .expect("the replay recorded");
    assert_eq!(
        replayed.outcome(),
        angzarr_proto_transport_distributed::v1::ReplayOutcome::Applied
    );
    assert_eq!(
        replayed.warnings,
        [angzarr_proto_transport_distributed::v1::ReplayWarning::Resequenced as i32],
        "below its position: resequenced (C-1248)"
    );
    assert_eq!(handed.lock().unwrap().len(), 2, "handed once more");
    assert_eq!(pages(&store, &instance(None)).len(), 1, "its event, once");
    let ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    assert_eq!(pages(&store, &ledger).len(), 1, "its command, once");
    assert_eq!(position(&store, NAME, &cover("account", 1)), passed);
    let deposit = to_account(AccountCmd::Deposit(5), 2, None);
    kernel
        .handle::<Account, _>(&store, deposit, &at(31))
        .ready()
        .unwrap();
    assert_eq!(handed.lock().unwrap().len(), 3, "the deposit alone");
    assert_eq!(pages(&store, &instance(None)).len(), 2);
    let got = kernel.dead_letter(&store, letter.id).ready().unwrap();
    assert_eq!(got.replays, [replayed], "as recorded");
}

/// Decision 14.168 (event-receivers.md §4.1; C-1246): a resequenced
/// replay to a process manager is validated against its start rule as it
/// is now: an event it no longer starts on, for a correlation with no
/// instance, is recorded FAILED ANGZARR_REASON_PM_NO_INSTANCE, nothing
/// handed and nothing appended. Guards a reattempt that starts an
/// instance the process manager's rule no longer allows.
#[test]
fn a_resequenced_replay_its_start_rule_refuses_is_recorded_pm_no_instance() {
    let answers = Answers {
        fails: Some(CodedError::bug("toy-broken", [])),
        fails_times: Some(1),
        ..Answers::default()
    };
    let (registry, _) = registered(OPENED, answers);
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    let kernel = skipping(&registry, &log);
    let open = to_account(AccountCmd::Open, 1, None);
    let _failed = kernel.handle::<Account, _>(&store, open, &at(1)).ready();
    let letter = one_kept(&store);
    let (restarted, handed) = registered(DEPOSITED, Answers::default());
    let kernel = skipping(&restarted, &log);
    let replayed = (kernel.replay_dead_letter(&store, letter.id, &at(30)))
        .ready()
        .unwrap()
        .replay
        .expect("the replay recorded");
    assert_eq!(
        replayed.outcome(),
        angzarr_proto_transport_distributed::v1::ReplayOutcome::Failed
    );
    let Some(angzarr_proto_transport_distributed::v1::dead_letter_replay::Why::Reason(why)) =
        &replayed.why
    else {
        panic!("a reason: {replayed:?}");
    };
    assert_eq!(why.code, "ANGZARR_REASON_PM_NO_INSTANCE");
    assert!(handed.lock().unwrap().is_empty(), "nothing handed");
    assert!(
        pages(&store, &instance(None)).is_empty(),
        "nothing appended"
    );
}

/// dlq-admin.md §4, refusal entries (decision 14.151): a process manager's
/// refusal callback that failed is run again by its letter's replay,
/// handed the refused command as it was and its instance's history loaded
/// afresh: its answer's event appended once, the replay recorded APPLIED,
/// and no later run calling the callback again. Guards a process
/// manager's refusal letter refused replay, or its answer kept twice.
#[test]
fn a_process_managers_refusal_letters_replay_runs_the_callback_once() {
    let answers = Answers {
        cents: crate::toys::LEDGER_LIMIT + 1,
        refusal_fails: Some(CodedError::bug("toy-translates-nothing", [])),
        refusal_fails_times: Some(1),
        ..Answers::default()
    };
    let refusals = Arc::clone(&answers.refusals);
    let (registry, _) = registered(OPENED, answers);
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    let kernel = skipping(&registry, &log);
    let open = to_account(AccountCmd::Open, 1, None);
    let _failed = kernel.handle::<Account, _>(&store, open, &at(1)).ready();
    let letter = one_kept(&store);
    assert!(
        matches!(
            letter.letter.letter.payload,
            Some(crate::v1::angzarr_dead_letter::Payload::RejectedRefusal(_))
        ),
        "{letter:?}"
    );
    assert_eq!(refusals.lock().unwrap().len(), 1);
    assert_eq!(pages(&store, &instance(None)).len(), 1, "its step's event");
    let replayed = (kernel.replay_dead_letter(&store, letter.id, &at(30)))
        .ready()
        .unwrap()
        .replay
        .expect("the replay recorded");
    assert_eq!(
        replayed.outcome(),
        angzarr_proto_transport_distributed::v1::ReplayOutcome::Applied
    );
    let handed = refusals.lock().unwrap().clone();
    assert_eq!(handed.len(), 2, "run again");
    assert_eq!(
        handed[1].refused, handed[0].refused,
        "the refused command as it was"
    );
    assert_eq!(
        pages(&store, &instance(None)).len(),
        2,
        "its answer's event, once"
    );
    let deposit = to_account(AccountCmd::Deposit(5), 2, None);
    kernel
        .handle::<Account, _>(&store, deposit, &at(31))
        .ready()
        .unwrap();
    assert_eq!(refusals.lock().unwrap().len(), 2, "not run again");
    let got = kernel.dead_letter(&store, letter.id).ready().unwrap();
    assert_eq!(got.replays, [replayed], "as recorded");
}

// ------------------------------------------- snapshots (decision 14.166)

/// A process manager's state is snapshotted by the aggregate's one
/// mechanism (snapshots.md §2): the state its answer carries is stored at
/// the instance's last event, and offered with its next step, which is
/// handed only the events after it. Guards a process manager refolded
/// from its stream's start on every step, and a snapshot offered beside
/// the events it already holds (folded twice).
#[test]
fn a_process_managers_state_is_snapshotted_and_offered_with_its_next_step() {
    let answers = Answers {
        keeps_state: true,
        ..Answers::default()
    };
    let (registry, handed) = registered(OPENED, answers);
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    run(&store, &registry, &log, AccountCmd::Open, 1);
    run(&store, &registry, &log, AccountCmd::Deposit(5), 2);
    run(&store, &registry, &log, AccountCmd::Deposit(6), 3);
    let handed = handed.lock().unwrap().clone();
    let offered: Vec<_> = (handed.iter())
        .map(|req| {
            let history = req.history.clone().unwrap_or_default();
            let at = history.snapshot.map(|s| s.plain_sequence());
            (at, history.pages.len(), folded(req))
        })
        .collect();
    assert_eq!(offered, [(None, 0, 0), (Some(0), 0, 1), (Some(1), 0, 2)]);
    let stored = store.read_snapshot(sref(&instance(None))).ready().unwrap();
    assert_eq!(stored.map(|s| s.plain_sequence()), Some(2));
}

/// `onboarding` keeping its state, over a store that fails what the test
/// says, snapshotted once its instance gains `events` events (every other
/// aggregate never here), its latest states in `cache`: `payloads`
/// handled, each as [`run`] handles one.
fn run_snapshotting(
    store: &angzarr_ports::faulty::FaultyStore<MemoryStore>,
    cache: &crate::StateCache,
    events: u64,
    payloads: &[AccountCmd],
) {
    let answers = Answers {
        keeps_state: true,
        ..Answers::default()
    };
    let (registry, _handed) = registered(OPENED, answers);
    let of = |n| std::num::NonZeroU64::new(n).unwrap();
    let policy = crate::SnapshotPolicy::every(of(1000)).aggregate(NAME, of(events));
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(no_retries())
            .snapshot_policy(policy.clone())
            .state_cache(cache.clone()),
    ));
    for (n, payload) in (1..).zip(payloads) {
        let book = to_account(payload.clone(), n, None);
        let _answered = kernel
            .handle::<Account, _>(store, book, &at(n as i64))
            .ready();
    }
}

/// Why (owner ruling, 2026-12-22): a process manager's step is one write
/// (decision 14.118), its due snapshot in it: one written after it can be
/// lost between the two. The write that appends the event holds the
/// snapshot when the policy says it is due, and none otherwise.
#[test]
fn a_process_managers_due_snapshot_is_in_its_steps_one_write() {
    let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
    let cache = crate::StateCache::new(0);
    let payloads = [
        AccountCmd::Open,
        AccountCmd::Deposit(5),
        AccountCmd::Deposit(6),
    ];
    run_snapshotting(&store, &cache, 2, &payloads);
    let steps: Vec<_> = (store.writes().into_iter())
        .filter_map(|w| {
            let (stream, events) = w.wrote?;
            let moved = w.positions.first().map(|(_, _, next)| *next);
            let at = w.snapshot.map(|s| s.plain_sequence());
            (stream == instance(None)).then_some((events, moved, at))
        })
        .collect();
    assert_eq!(
        steps,
        [
            (1, Some(1), None),
            (1, Some(2), Some(1)),
            (1, Some(3), None)
        ],
        "one write a step: its event, its position, and its snapshot when due"
    );
}

/// Why (owner ruling, 2026-12-22): a process manager's snapshot that
/// cannot be written fails its whole step. No event lands, its position
/// stays before the trigger so the trigger is handled again, no output is
/// owed or sent, and the state cache holds nothing of a step that never
/// committed.
#[test]
fn a_process_managers_snapshot_that_cannot_be_written_fails_its_step() {
    let store = angzarr_ports::faulty::FaultyStore::new(MemoryStore::new());
    let cache = crate::StateCache::new(64 * 1024);
    let full = angzarr_ports::StoreError::unwritable(angzarr_ports::Cause::new(
        angzarr_ports::faulty::INJECTED,
        [],
    ));
    store.fail_snapshot_write_with(1, full);
    run_snapshotting(&store, &cache, 1, &[AccountCmd::Open]);
    let source = cover("account", 1);
    let held = store.inner();
    assert_eq!(pages(held, &source).len(), 1, "the command's own event");
    assert_eq!(pages(held, &instance(None)), [], "no event of the step");
    assert_eq!(
        position(held, NAME, &source),
        0,
        "the trigger is still owed"
    );
    let pending = angzarr_ports::Outbox::pending(held, 9).ready().unwrap();
    assert_eq!(pending, [], "no output owed");
    let ledger = cover_of("ledger", ledger_root());
    assert_eq!(pages(held, &ledger), [], "no output sent");
    let stored = held.read_snapshot(sref(&instance(None))).ready().unwrap();
    assert_eq!(stored, None);
    assert_eq!(cache.get(&instance(None)), None, "{cache:?}");
}

/// `aggregate`'s main stream at `root`.
fn cover_of(aggregate: &str, root: Uuid) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root),
        edition: None,
    }
}

/// A process manager declaring no state is never snapshotted (decision
/// 14.170): a state its answer carries anyway is neither stored nor kept
/// in the state cache, and each step is handed its instance's whole
/// stream. Guards a snapshot or a cache fill that ignores the declaration.
#[test]
fn a_process_manager_declaring_no_state_is_never_snapshotted() {
    let answers = Answers {
        keeps_state: true,
        ..Answers::default()
    };
    let handed = Arc::default();
    let onboarding = Onboarding {
        answers,
        handed: Arc::clone(&handed),
    };
    let mut stateless = descriptor(NAME, OPENED);
    if let Some(component_descriptor::Kind::ProcessManager(pm)) = &mut stateless.kind {
        pm.state = None;
    }
    let mut registry = crate::toys::registry();
    registry
        .described_process_manager(stateless, onboarding)
        .unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let cache = crate::StateCache::new(64 * 1024);
    run_cached(&store, &registry, &cache, AccountCmd::Open, 1);
    run_cached(&store, &registry, &cache, AccountCmd::Deposit(5), 2);
    let stored = store.read_snapshot(sref(&instance(None))).ready().unwrap();
    assert_eq!(stored, None);
    let handed = handed.lock().unwrap().clone();
    let history = handed[1].history.clone().unwrap_or_default();
    assert_eq!((history.snapshot, history.pages.len()), (None, 1));
    assert_eq!(cache.get(&instance(None)), None, "{cache:?}");
}

/// A snapshot of an instance under a rules version its registration does
/// not take is never offered (snapshots.md §3, §4): the step is handed the
/// instance's whole stream. Guards a snapshot offered on its type alone.
#[test]
fn an_instances_snapshot_under_another_rules_version_is_not_offered() {
    let (registry, handed) = registered(OPENED, Answers::default());
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    run(&store, &registry, &log, AccountCmd::Open, 1);
    let snapshot = crate::v1::Snapshot {
        sequence: Some(Sequence::at(0)),
        state: Some(crate::pack(&ledger::LedgerSnapshot {
            next_source: 1,
            total: 0,
        })),
        rules_version: "2.0.0".to_string(),
    };
    let stream = instance(None);
    angzarr_ports::contract::put_snapshot(&store, sref(&stream), &snapshot)
        .ready()
        .unwrap();
    run(&store, &registry, &log, AccountCmd::Deposit(5), 2);
    let handed = handed.lock().unwrap().clone();
    let history = handed[1].history.clone().unwrap_or_default();
    assert_eq!((history.snapshot, history.pages.len()), (None, 1));
}

/// `payload` handled through a kernel over `store` keeping states in
/// `cache` and storing a snapshot only every thousand events.
fn run_cached(
    store: &MemoryStore,
    registry: &Arc<Registry>,
    cache: &crate::StateCache,
    payload: AccountCmd,
    n: u128,
) {
    let rarely = crate::SnapshotPolicy::every(std::num::NonZeroU64::new(1000).unwrap());
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(no_retries())
            .snapshot_policy(rarely.clone())
            .state_cache(cache.clone()),
    ));
    let _answered = kernel
        .handle::<Account, _>(store, to_account(payload, n, None), &at(n as i64))
        .ready();
}

/// The state cache holds an instance's latest state whether or not the
/// snapshot policy stores it, and its next step is offered it from there,
/// the store holding none (decision 14.166). Guards a cache filled only
/// from the store, and one the snapshot policy gates.
#[test]
fn a_cached_state_is_offered_where_the_store_holds_no_snapshot() {
    let answers = Answers {
        keeps_state: true,
        ..Answers::default()
    };
    let (registry, handed) = registered(OPENED, answers);
    let store = MemoryStore::new();
    let cache = crate::StateCache::new(64 * 1024);
    run_cached(&store, &registry, &cache, AccountCmd::Open, 1);
    run_cached(&store, &registry, &cache, AccountCmd::Deposit(5), 2);
    let stored = store.read_snapshot(sref(&instance(None))).ready().unwrap();
    assert_eq!(stored, None, "the policy stored none");
    let handed = handed.lock().unwrap().clone();
    let history = handed[1].history.clone().unwrap_or_default();
    let offered = history.snapshot.map(|s| s.plain_sequence());
    assert_eq!(
        (offered, history.pages.len(), folded(&handed[1])),
        (Some(0), 0, 1)
    );
    assert!(cache.held() >= 1, "{cache:?}");
}

/// A cache of no budget keeps nothing: each step is handed the whole
/// stream. Guards a budget the cache does not hold to.
#[test]
fn a_cache_of_no_budget_offers_nothing() {
    let answers = Answers {
        keeps_state: true,
        ..Answers::default()
    };
    let (registry, handed) = registered(OPENED, answers);
    let store = MemoryStore::new();
    let cache = crate::StateCache::new(0);
    run_cached(&store, &registry, &cache, AccountCmd::Open, 1);
    run_cached(&store, &registry, &cache, AccountCmd::Deposit(5), 2);
    let handed = handed.lock().unwrap().clone();
    let history = handed[1].history.clone().unwrap_or_default();
    assert_eq!((history.snapshot, history.pages.len()), (None, 1));
    assert_eq!((cache.held(), cache.used()), (0, 0));
}

/// A cache is filled on demand, never warmed: a new one over a store
/// holding a snapshot is empty until a step loads the stream, and then
/// holds what the store answered.
#[test]
fn a_new_cache_is_empty_until_a_step_loads_a_stream() {
    let answers = Answers {
        keeps_state: true,
        ..Answers::default()
    };
    let (registry, handed) = registered(OPENED, answers);
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    run(&store, &registry, &log, AccountCmd::Open, 1);
    let cache = crate::StateCache::new(64 * 1024);
    assert_eq!(cache.held(), 0, "nothing at its start");
    run_cached(&store, &registry, &cache, AccountCmd::Deposit(5), 2);
    let handed = handed.lock().unwrap().clone();
    let history = handed[1].history.clone().unwrap_or_default();
    assert_eq!(history.snapshot.map(|s| s.plain_sequence()), Some(0));
    assert!(cache.held() >= 1, "{cache:?}");
}

/// Decision 14.171 with dlq-admin.md, replay (C-1159): a process manager
/// a bus serves, parked at its failure, is replayed on the bus's step,
/// not an inline chain the kernel no longer runs: the replay of its
/// letter hands it the event once more, its event appended and its
/// position moved past, recorded APPLIED. Guards a replay that runs
/// nothing for a kernel fed by the bus and answers FAILED.
#[tokio::test]
async fn a_parked_process_managers_letter_replays_on_the_bus() {
    let answers = Answers {
        fails: Some(CodedError::bug("toy-broken", [])),
        fails_times: Some(1),
        ..Answers::default()
    };
    let (registry, handed) = registered(OPENED, answers);
    let (store, log) = (MemoryStore::new(), Arc::new(MemoryDeadLetters::new()));
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries())
            .on_handler_failure(crate::OnHandlerFailure::Park),
    );
    let driven = crate::Driven::serving(kernel);
    let open = to_account(AccountCmd::Open, 1, None);
    let _answered = driven.handle::<Account, _>(&store, open, &at(1)).await;
    let letter = one_kept(&store);
    assert_eq!(position(&store, NAME, &cover("account", 1)), 0, "parked");
    let sampled = at(30);
    let replayed = driven.replay_dead_letter(&store, letter.id, &sampled);
    let replayed = replayed.await.unwrap().replay;
    let replayed = replayed.expect("the replay recorded");
    assert_eq!(
        replayed.outcome(),
        angzarr_proto_transport_distributed::v1::ReplayOutcome::Applied
    );
    assert_eq!(handed.lock().unwrap().len(), 2, "handed once more");
    assert_eq!(pages(&store, &instance(None)).len(), 1, "its event, once");
    assert_eq!(position(&store, NAME, &cover("account", 1)), 1, "past it");
}
