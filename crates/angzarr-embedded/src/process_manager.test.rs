//! A process manager through the kernel, events only (decision 14.136):
//! `onboarding`, written by hand on angzarr-router's
//! `ProcessManagerHandler`, follows the account. Each test says which rule
//! of `docs/design/process-managers.md` it holds the kernel to.

use std::sync::{Arc, Mutex};

use crate::angzarr_router::error::CodedError;
use crate::angzarr_router::router::ProcessManagerHandler;
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, cover_in, fork, ledger, ledger_root, no_retries, Account, AccountCmd,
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

/// What `onboarding` answers each page it is handed: its own `Recorded`
/// event naming the page, and, for an `Opened`, a `Record` command for
/// the ledger; reporting `reported` as its rules version.
#[derive(Clone)]
struct Answers {
    reported: &'static str,
    /// Its own event's type, in place of `Recorded`.
    event: Option<angzarr_proto::Any>,
    /// The cause every event and output names in place of its page.
    cause: Option<Option<Sequence>>,
    fails: Option<CodedError>,
    /// The cents of each `Record` it sends: above the ledger's limit, the
    /// ledger refuses it.
    cents: i64,
    /// Its refusal callback's failure, in place of its answer: its own
    /// `Recorded` event (source sequence [`REFUSED`]) caused by the event
    /// that caused the refused command.
    refusal_fails: Option<CodedError>,
    /// Every request its refusal callback was handed.
    refusals: Arc<Mutex<Vec<cpb::ProcessManagerReactToRefusalRequest>>>,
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
            fails: None,
            cents: 0,
            refusal_fails: None,
            refusals: Arc::default(),
        }
    }
}

/// The process manager: its answers, and every request it was handed.
struct Onboarding {
    answers: Answers,
    handed: Arc<Mutex<Vec<cpb::ProcessManagerRequest>>>,
}

impl ProcessManagerHandler for Onboarding {
    fn name(&self) -> &str {
        NAME
    }

    async fn react(
        &self,
        req: &cpb::ProcessManagerRequest,
    ) -> Result<cpb::ProcessManagerResponse, CodedError> {
        self.handed.lock().unwrap().push(req.clone());
        if let Some(error) = &self.answers.fails {
            return Err(error.clone());
        }
        let mut response = cpb::ProcessManagerResponse {
            rules_version: self.answers.reported.to_string(),
            ..cpb::ProcessManagerResponse::default()
        };
        for page in &req.events.clone().unwrap_or_default().pages {
            let at = page.sequence.unwrap_or_default();
            let cause = self.answers.cause.unwrap_or(Some(at));
            let recorded = ledger::Recorded {
                source_sequence: at.sequence,
                cents: 0,
            };
            let event = (self.answers.event.clone()).unwrap_or_else(|| crate::pack(&recorded));
            response.events.push(cpb::ProcessManagerEvent {
                event: Some(event),
                cause,
            });
            let opened = crate::angzarr_router::page_event(page)
                .is_some_and(|event| event.type_url.ends_with(OPENED));
            if opened {
                let record = ledger::Record {
                    source_sequence: at.sequence,
                    cents: self.answers.cents,
                };
                response.outputs.push(cpb::Output {
                    root: Some(ledger_root()),
                    body: Some(cpb::output::Body::Command(crate::pack(&record))),
                    cause,
                });
            }
        }
        Ok(response)
    }

    async fn react_to_refusal(
        &self,
        req: &cpb::ProcessManagerReactToRefusalRequest,
    ) -> Result<cpb::ProcessManagerResponse, CodedError> {
        self.answers.refusals.lock().unwrap().push(req.clone());
        if let Some(error) = &self.answers.refusal_fails {
            return Err(error.clone());
        }
        let refused = req.refused.clone().unwrap_or_default();
        let trigger = refused.trigger.unwrap_or_default();
        let recorded = ledger::Recorded {
            source_sequence: REFUSED,
            cents: 0,
        };
        Ok(cpb::ProcessManagerResponse {
            rules_version: self.answers.reported.to_string(),
            events: vec![cpb::ProcessManagerEvent {
                event: Some(crate::pack(&recorded)),
                cause: trigger.pages.first().and_then(|page| page.sequence),
            }],
            ..cpb::ProcessManagerResponse::default()
        })
    }
}

/// `onboarding`'s descriptor: of the account, started by `starting`.
fn descriptor(starting: &str) -> ComponentDescriptor {
    ComponentDescriptor {
        name: NAME.to_string(),
        rules_version: VERSION.to_string(),
        kind: Some(component_descriptor::Kind::ProcessManager(
            ProcessManagerDescriptor {
                aggregate: NAME.to_string(),
                state: Some(StateDescriptor {
                    type_name: "toy.ledger.v1.LedgerSnapshot".to_string(),
                }),
                input_aggregates: vec!["account".to_string()],
                starting_types: vec![starting.to_string()],
                sends: vec![RECORD.to_string()],
                events: vec![RECORDED.to_string()],
            },
        )),
    }
}

/// The toys with `onboarding` answering `answers`, started by `starting`:
/// the registry and what the process manager was handed.
fn registered(
    starting: &str,
    answers: Answers,
) -> (Registry, Arc<Mutex<Vec<cpb::ProcessManagerRequest>>>) {
    let handed = Arc::default();
    let mut registry = crate::toys::registry();
    let onboarding = Onboarding {
        answers,
        handed: Arc::clone(&handed),
    };
    registry
        .described_process_manager(descriptor(starting), onboarding)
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
    registry: &Registry,
    log: &MemoryDeadLetters,
    payload: AccountCmd,
    n: u128,
) {
    let kernel = Kernel::new(registry)
        .log_with(log)
        .on_retryable(no_retries());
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
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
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

/// An event for an instance that exists is handed over whatever its type,
/// with the instance's history (C-0997).
#[test]
fn an_event_of_an_instance_is_handed_its_history() {
    let (registry, handed) = registered(OPENED, Answers::default());
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
    run(&store, &registry, &log, AccountCmd::Open, 1);
    run(&store, &registry, &log, AccountCmd::Deposit(5), 2);
    let handed = handed.lock().unwrap().clone();
    assert_eq!(handed.len(), 2);
    assert_eq!(handed[1].history.as_ref().unwrap().pages.len(), 1);
    assert_eq!(pages(&store, &instance(None)).len(), 2);
}

/// A non-starting event for a correlation with no instance is skipped:
/// never handed over, nothing appended or dead-lettered, counted per
/// process manager and event type, and the position moves past it
/// (C-1061; the owner's ruling Q2).
#[test]
fn a_non_starting_event_with_no_instance_is_skipped() {
    let (registry, handed) = registered(DEPOSITED, Answers::default());
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
    let metrics = angzarr_ports::metrics::Recorder::new();
    let kernel = Kernel::new(&registry)
        .log_with(&log)
        .on_retryable(no_retries())
        .metrics(&metrics);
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
/// under the check's reason, and the position moves past it (the bug
/// setting's default): an event not of its own (C-1092), a cause naming
/// no page of the book (C-1079), and another rules version (C-0559).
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
                reported: "1.0.1",
                ..Answers::default()
            },
            "ANGZARR_REASON_RULES_VERSION_MISMATCH",
        ),
    ];
    for (answers, reason) in cases {
        let (registry, _) = registered(OPENED, answers);
        let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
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
        assert_eq!(position(&store, NAME, &cover("account", 1)), 1, "{reason}");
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
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
    run(&store, &registry, &log, AccountCmd::Open, 1);
    assert!(pages(&store, &instance(None)).is_empty());
    let letters = log.letters();
    assert_eq!(letters.len(), 1);
    assert_eq!(
        letters[0].source_component_kind,
        crate::v1::ComponentKind::ProcessManager as i32
    );
}

/// An instance stream not forked in the trigger's edition is refused
/// ANGZARR_REASON_EDITION_NOT_FORKED before business code: nothing is
/// handed over, appended or sent, and the position holds at the trigger,
/// as a fact to an unforked stream holds its sender (decision 14.152,
/// C-1110).
#[test]
fn an_instance_not_forked_in_the_edition_holds_the_position() {
    let (registry, handed) = registered(OPENED, Answers::default());
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
    let account = cover_in("account", 1, "what-if");
    fork(&store, &account);
    let kernel = Kernel::new(&registry)
        .log_with(&log)
        .on_retryable(no_retries());
    let answered = kernel
        .handle::<Account, _>(
            &store,
            to_account(AccountCmd::Open, 1, Some("what-if")),
            &at(1),
        )
        .ready();
    let failure = format!("{answered:?}");
    assert!(
        failure.contains("ANGZARR_REASON_EDITION_NOT_FORKED"),
        "{failure}"
    );
    assert!(handed.lock().unwrap().is_empty());
    assert!(pages(&store, &instance(Some("what-if"))).is_empty());
    assert_eq!(position(&store, NAME, &account), 0);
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
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
    run(&store, &registry, &log, AccountCmd::Open, 1);
    assert_eq!(handed.lock().unwrap().len(), 1, "main's Opened");
    let account = cover_in("account", 1, "what-if");
    fork(&store, &account);
    fork(&store, &instance(Some("what-if")));
    let kernel = Kernel::new(&registry)
        .log_with(&log)
        .on_retryable(no_retries());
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

    async fn write_snapshot(
        &self,
        stream: angzarr_ports::StreamRef<'_>,
        snapshot: &crate::v1::Snapshot,
    ) -> Result<(), angzarr_ports::StoreError> {
        self.0.write_snapshot(stream, snapshot).await
    }
}

impl angzarr_ports::PositionStore for Unkept {
    async fn position(
        &self,
        key: angzarr_ports::PositionKey<'_>,
    ) -> Result<u64, angzarr_ports::StoreError> {
        self.0.position(key).await
    }
}

/// A process manager's outputs go through the outbox, written with its
/// events and position, so a crash before they are sent loses none
/// (decision 14.118); over a store that keeps none, a kernel with a
/// process manager registered refuses the call, before anything is
/// written, under its own code, never a run without one.
#[test]
fn a_process_manager_over_a_store_with_no_outbox_is_refused() {
    let (registry, handed) = registered(OPENED, Answers::default());
    let (store, log) = (Unkept(MemoryStore::new()), MemoryDeadLetters::new());
    let kernel = Kernel::new(&registry)
        .log_with(&log)
        .on_retryable(no_retries());
    let answered = kernel
        .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
        .ready();
    let Err(crate::Failure::Kernel(error)) = answered else {
        panic!("refused: {answered:?}");
    };
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&error),
        "angzarr-embedded-process-manager-without-outbox"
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
        MemoryDeadLetters::new(),
    );
    let ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    store.fail([Fault::Sound, Fault::Sound, Fault::Unavailable]);
    let kernel = Kernel::new(&registry)
        .log_with(&log)
        .on_retryable(no_retries());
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

/// A process manager's step owed by position (its write never landed: a
/// crash before it) is run by a resume, as a policy's is: the account's
/// stream is resumed for the process manager alone.
#[test]
fn a_resume_runs_a_step_owed_by_position() {
    let (registry, handed) = registered(OPENED, Answers::default());
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
    let bare = crate::toys::registry();
    let kernel = Kernel::new(&bare).on_retryable(no_retries());
    let _answered = kernel
        .handle::<Account, _>(&store, to_account(AccountCmd::Open, 1, None), &at(1))
        .ready();
    assert!(handed.lock().unwrap().is_empty());
    let kernel = Kernel::new(&registry)
        .log_with(&log)
        .on_retryable(no_retries());
    kernel.resume(&store, &at(2)).ready().unwrap();
    assert_eq!(handed.lock().unwrap().len(), 1, "the owed step ran");
    assert_eq!(pages(&store, &instance(None)).len(), 1);
    assert_eq!(position(&store, NAME, &cover("account", 1)), 1);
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
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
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
    let (store, log) = (MemoryStore::new(), MemoryDeadLetters::new());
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
