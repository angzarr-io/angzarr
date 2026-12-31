//! The steps of a request as a tracing system gets them: which stand under which, what
//! each says, and what none says. An application's subscriber is installed around each
//! test, as a host installs its own.
//!
//! The clock is tokio's, stopped: it moves only when every task waits.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::metrics::{Measure, Recorder, UNDECLARED};
use angzarr_ports::trace::{
    within, OpenTelemetry, ACT, AGGREGATE, ATTEMPT, CAUSE_ID, CORRELATION_ID, ERROR_TYPE, EVENTS,
    HANDLER, HANDLER_KIND, LAST_SEQUENCE, MESSAGE_ID, MESSAGE_TYPE, OUTCOME, ROOT, SEQUENCE,
};
use angzarr_ports::{BoxFuture, RuntimeStore as _, Suspended, Suspension};
use angzarr_proto::v1::AngzarrReason;
use angzarr_proto_transport_distributed::v1 as wire;
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use opentelemetry::trace::{SpanId, TraceId};
use tracing::Instrument as _;

use super::present;
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::event_handler::tests::{
    account, away, bug, Books, Scripted, View, World, POLICY, PROJECTOR,
};
use crate::toys::prelude::*;
use crate::toys::Edit as _;
use crate::toys::{
    at, cover, every_behind, ledger_root, nth, registry, Account, AccountCmd, Scope,
};
use crate::traced::{Step, Traced};
use crate::Payload as _;
use crate::Settings;

/// What the toys' deposits and refusals hold, as text: never in a trace.
const CENTS: &str = "987654321";

/// The code of a handler's business code that says it cannot go on now ([`away`]).
const TOY_AWAY: &str = "toy-away";

/// The application's tracing over the account's projector and policy, and what is
/// measured there.
struct Listened {
    world: World,
    traced: Traced,
    measured: Arc<Recorder>,
    _installed: tracing::dispatcher::DefaultGuard,
}

impl Listened {
    fn new(view: &Scripted, policy: &Scripted, set: impl FnOnce(Settings) -> Settings) -> Self {
        let mut registry = registry();
        let view = View(view.clone());
        registry.handler_projector(&["account"], view).unwrap();
        registry.component_policy(Books(policy.clone())).unwrap();
        Listened::to(registry, set)
    }

    fn to(registry: crate::Registry, set: impl FnOnce(Settings) -> Settings) -> Self {
        let traced = Traced::new();
        let measured = Arc::new(Recorder::new());
        let metrics = Arc::clone(&measured);
        let world = World::new(registry, |settings| {
            set(settings.traces(Arc::new(OpenTelemetry)).metrics(metrics))
        });
        Listened {
            _installed: tracing::dispatcher::set_default(&traced.dispatch()),
            world,
            traced,
            measured,
        }
    }

    /// The account's one step named `name`.
    #[track_caller]
    fn one(&self, name: &str) -> Step {
        let steps = self.account(name);
        assert_eq!(steps.len(), 1, "{name}: {steps:?}");
        steps.into_iter().next().expect("one")
    }

    /// The account's steps named `name`.
    fn account(&self, name: &str) -> Vec<Step> {
        let steps = self.traced.named(name).into_iter();
        let of = steps.filter(|step| step.field(AGGREGATE) == "account");
        of.collect()
    }

    /// The outcome of each of the account's steps named `name`.
    fn outcomes(&self, name: &str) -> Vec<String> {
        let steps = self.account(name).into_iter();
        steps.map(|step| step.field(OUTCOME).to_string()).collect()
    }

    /// The steps of the account's events at `handler`.
    fn events(&self, handler: &str) -> Vec<Step> {
        let steps = self.account("event").into_iter();
        let of = steps.filter(|step| step.field(HANDLER) == handler);
        of.collect()
    }
}

/// The step that a caller stands in, its trace and it.
fn caller() -> tracing::Span {
    tracing::info_span!("caller")
}

/// The place in a trace of a caller elsewhere.
fn elsewhere() -> Arc<angzarr_ports::trace::TraceContext> {
    Arc::new(angzarr_ports::trace::TraceContext {
        traceparent: format!("00-{:032x}-{:016x}-01", 0xabc, 0xdef),
        tracestate: String::new(),
    })
}

/// Why (C-2400, C-2401, C-2413, rulings 576, 588, 627): a person who follows one
/// request has to see the whole of it as one tree, and get to it from anything he has
/// at hand: an aggregate and root, a sequence, a type, a command's id, a handler's name.
#[tokio::test(start_paused = true)]
async fn a_command_and_all_that_comes_of_it_are_one_tree() {
    let listened = Listened::new(&Scripted::default(), &Scripted::default(), |set| set);
    let handlers = listened.world.running().await;
    let from = elsewhere();
    // As a server's wrapper has it: the headers' place beside the call.
    let call = std::pin::pin!(listened.world.commit(1));
    angzarr_ports::trace::brought(Some(from), call).await;
    handlers.quiet().await;

    let steps = listened.traced.steps();
    let caller = TraceId::from(0xabc_u128);
    let elsewhere: Vec<_> = steps.iter().filter(|step| step.trace != caller).collect();
    assert!(elsewhere.is_empty(), "one trace: {elsewhere:?}");

    let named = |step: &Step| (step.name.clone(), step.field(AGGREGATE).to_string());
    let above = |step: &Step| match step.under {
        Some(id) if id == SpanId::from(0xdef_u64) => "the caller".to_string(),
        Some(id) => {
            let above = steps.iter().find(|step| step.id == id).expect("exported");
            format!("{} {}", above.name, above.field(AGGREGATE))
        }
        None => "nothing".to_string(),
    };
    let mut tree: Vec<_> = steps
        .iter()
        .map(|step| {
            let (name, aggregate) = named(step);
            (format!("{name} {aggregate}"), above(step))
        })
        .collect();
    tree.sort();
    let of = |step: &str, above: &str| (step.to_string(), above.to_string());
    assert_eq!(
        tree,
        [
            of("command account", "the caller"),
            of("command ledger", "send ledger"),
            of("decide account", "command account"),
            of("decide ledger", "command ledger"),
            of("event account", "command account"),
            of("event account", "command account"),
            of("load account", "command account"),
            of("load ledger", "command ledger"),
            of("send ledger", "event account"),
            of("write account", "command account"),
            of("write ledger", "command ledger"),
        ]
    );

    let id = |id: crate::v1::Uuid| id.to_string();
    let command = listened.one("command");
    let root = account().root.expect("a root");
    assert_eq!(command.field(ROOT), id(root.clone()));
    assert_eq!(command.field(MESSAGE_TYPE), "toy.account.cmd.v1.Open");
    assert_eq!(command.field(MESSAGE_ID), id(crate::toys::command_id(1)));
    let correlation = command.field(CORRELATION_ID).to_string();
    assert!(!correlation.is_empty());
    assert_eq!(command.field(OUTCOME), "accepted");

    let write = listened.one("write");
    assert_eq!(write.field(MESSAGE_ID), id(crate::toys::command_id(1)));
    let wrote = [SEQUENCE, LAST_SEQUENCE, EVENTS, OUTCOME].map(|field| write.field(field));
    assert_eq!(wrote, ["0", "0", "1", "written"]);
    assert_eq!(listened.one("decide").field(ATTEMPT), "1");
    assert_eq!(listened.one("load").field(EVENTS), "0");

    for (handler, kind) in [
        (PROJECTOR, "COMPONENT_KIND_PROJECTOR"),
        (POLICY, "COMPONENT_KIND_POLICY"),
    ] {
        let events = listened.events(handler);
        let [event] = &events[..] else {
            panic!("one at {handler}: {events:?}");
        };
        let says = [HANDLER_KIND, SEQUENCE, ATTEMPT, OUTCOME].map(|field| event.field(field));
        assert_eq!(says, [kind, "0", "1", "handled"]);
        assert_eq!(event.field(ROOT), id(root.clone()));
        assert_eq!(event.field(MESSAGE_TYPE), "toy.account.v1.Opened");
        assert_eq!(event.field(CAUSE_ID), id(crate::toys::command_id(1)));
        assert_eq!(event.field(CORRELATION_ID), correlation);
    }
    for step in &steps {
        let ledger = step.field(AGGREGATE) == "ledger";
        let of = if ledger { ledger_root() } else { root.clone() };
        assert_eq!(step.field(ROOT), id(of), "{step:?}");
        assert_eq!(step.field(CORRELATION_ID), correlation, "{step:?}");
    }
}

/// Why (C-2407, ruling 576): a handler that needs three tries looks like one slow one
/// unless each stands for itself, and the failure is found by its code. The tries
/// stand side by side, under what recorded the event.
#[tokio::test(start_paused = true)]
async fn each_try_of_an_event_is_a_step_beside_the_others() {
    let view = Scripted::failing([away(), away()]);
    let listened = Listened::new(&view, &Scripted::default(), |set| {
        set.on_retryable(crate::OnRetryable::default())
    });
    let handlers = listened.world.running().await;
    listened.world.commit(1).await;
    handlers.quiet().await;

    let tries = listened.events(PROJECTOR);
    let says: Vec<_> = (tries.iter())
        .map(|step| [ATTEMPT, OUTCOME, ERROR_TYPE].map(|field| step.field(field)))
        .collect();
    assert_eq!(
        says,
        [
            ["1", "failed", TOY_AWAY],
            ["2", "failed", TOY_AWAY],
            ["3", "handled", ""],
        ]
    );
    let command = listened.one("command");
    assert!(tries.iter().all(|step| step.under == Some(command.id)));

    // The same three, measured (MANAGE-MEASURE-002).
    let outcomes: Vec<_> = (listened.measured.measures().into_iter())
        .filter_map(|measure| match measure {
            Measure::EventTook {
                handler, outcome, ..
            } => (handler == PROJECTOR).then_some(outcome),
            _ => None,
        })
        .collect();
    assert_eq!(outcomes, ["failed", "failed", "handled"]);
}

/// Why (C-2403, ruling 626): an old event is read because of something that happened
/// now, and that is what a person looks at. In a trace of its own it would be a stray
/// that nobody asks for; in the trace that recorded it, one that ended last month.
#[tokio::test(start_paused = true)]
async fn an_event_that_was_missed_stands_where_it_was_found_out() {
    let listened = Listened::new(&Scripted::default(), &Scripted::default(), |set| set);
    // Two events of before there were handlers.
    listened.world.commit(1).await;
    listened.world.commit(2).await;
    listened.world.was_without(PROJECTOR).await;
    listened.world.was_without(POLICY).await;
    let handlers = listened.world.running().await;
    listened.world.commit(3).await;
    handlers.quiet().await;

    let commands = listened.account("command");
    assert_eq!(commands.len(), 3);
    let last = &commands[2];
    let events = listened.events(PROJECTOR);
    let seen: Vec<_> = events.iter().map(|step| step.field(SEQUENCE)).collect();
    assert_eq!(seen, ["0", "1", "2"]);
    assert!(
        events.iter().all(|step| step.trace == last.trace),
        "{events:?}"
    );

    let loads = listened.account("load_missed");
    let load = loads.iter().find(|step| step.field(HANDLER) == PROJECTOR);
    let load = load.expect("the loading of what it missed");
    assert_eq!(load.trace, last.trace);
    assert!(events.iter().any(|event| load.under == Some(event.id)));
}

/// Why (MANAGE-TRACE-002, C-2404): an event that a start hands on was recorded in a
/// request that may have ended hours ago, and nothing with a trace had it read. So each
/// begins a trace of its own: under its command it would stand in a request long over, and
/// all in one would make a trace as large as the outage. The correlation id finds it.
#[tokio::test(start_paused = true)]
async fn an_event_that_a_start_hands_on_begins_a_trace_of_its_own() {
    let listened = Listened::new(&Scripted::default(), &Scripted::default(), |set| set);
    // Nobody runs: the process ended with two events saved for its handlers.
    listened.world.commit(1).await;
    listened.world.commit(2).await;
    let handlers = listened.world.running().await;
    handlers.quiet().await;

    let commands = listened.account("command");
    let events = listened.events(PROJECTOR);
    let seen: Vec<_> = events.iter().map(|step| step.field(SEQUENCE)).collect();
    assert_eq!(seen, ["0", "1"]);
    assert_ne!(events[0].trace, events[1].trace);
    for (event, command) in events.iter().zip(&commands) {
        assert_eq!((event.under, event.links.len()), (None, 0), "{event:?}");
        assert!(commands.iter().all(|command| command.trace != event.trace));
        let [of_event, of_command] = [event, command].map(|step| step.field(CORRELATION_ID));
        assert_eq!(of_event, of_command);
    }
}

/// Why (C-2407): a step says how long it took. The first try of an event that was missed
/// goes on from the step that its loading began, and were that held until the event is
/// done, the first try would seem to take as long as all of them.
#[tokio::test(start_paused = true)]
async fn the_first_try_of_a_missed_event_ends_before_the_second() {
    let view = Scripted::failing([away()]);
    let listened = Listened::new(&view, &Scripted::default(), |set| {
        set.on_retryable(crate::OnRetryable::default())
    });
    // One event of before there were handlers.
    listened.world.commit(1).await;
    listened.world.was_without(PROJECTOR).await;
    listened.world.was_without(POLICY).await;
    let handlers = listened.world.running().await;
    listened.world.commit(2).await;
    handlers.quiet().await;

    // As they ended.
    let events = listened.events(PROJECTOR);
    let ended = events.iter().map(|step| {
        let [event, attempt] = [SEQUENCE, ATTEMPT].map(|field| step.field(field));
        (event, attempt)
    });
    let ended: Vec<_> = ended.collect();
    assert_eq!(ended, [("0", "1"), ("0", "2"), ("1", "1")]);
}

/// Why (C-2404, ruling 631): an operator who has one stream caught up follows it in his
/// own request; were everything that a handler is behind on in one trace, it would be
/// larger than a tracing system takes, so each stream has one, found from the request.
#[tokio::test(start_paused = true)]
async fn one_stream_is_caught_up_in_the_request_and_many_each_in_a_trace_linked_to_it() {
    let listened = Listened::new(&Scripted::default(), &Scripted::default(), |set| set);
    let world = &listened.world;
    for n in [1, 2] {
        let kernel = &world.kernel;
        let opened = crate::toys::command(cover("account", n), AccountCmd::Open.into_any());
        let handled = kernel.handle::<Account, _>(&*world.store, opened.id(n), at(1));
        handled.await.expect("handled");
    }
    // From before there were handlers, or the start would hand them on.
    world.was_without(PROJECTOR).await;
    world.was_without(POLICY).await;
    let handlers = world.running().await;
    let traces = OpenTelemetry;
    let caught_up = async |scope: Scope| {
        let caller = caller();
        let from = caller.in_scope(|| present(&traces));
        let asked = within(from, || {
            world.kernel.catch_up(&*world.store, PROJECTOR, scope)
        });
        let mut asked = Box::pin(asked)
            .instrument(caller.clone())
            .await
            .expect("asked");
        while let Some(one) = asked.next().await {
            one.expect("caught up");
        }
    };

    caught_up(Scope::Stream(cover("account", 1))).await;
    let request = listened.traced.named("caller").remove(0);
    let events = listened.events(PROJECTOR);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].trace, request.trace, "in the request's own");

    // The other stream, and whatever else it is behind on.
    caught_up(every_behind()).await;
    let request = listened.traced.named("caller").remove(1);
    let events = listened.events(PROJECTOR);
    assert_eq!(events.len(), 2);
    let step = &events[1];
    assert_ne!(step.trace, request.trace, "in one of its own");
    let first = listened.traced.named("operator").into_iter();
    let first: Vec<_> = first.filter(|one| one.trace == step.trace).collect();
    let [first] = &first[..] else {
        panic!("one that it begins with: {first:?}");
    };
    assert_eq!(
        (first.under, &first.links[..]),
        (None, &[request.trace][..])
    );
    let says = [ACT, HANDLER, AGGREGATE].map(|field| first.field(field));
    assert_eq!(says, [crate::log::CATCH_UP, PROJECTOR, "account"]);
    drop(handlers);
}

/// Why (C-2405, C-2406, ruling 626): what an operator puts back is tried because he
/// asked, so it stands in his request; what is put back by its age was asked for by
/// nobody, and begins a trace.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_is_put_back_in_the_operators_trace_or_by_age_in_a_new_one() {
    for by_age in [false, true] {
        let view = Scripted::failing([bug()]);
        let listened = Listened::new(&view, &Scripted::default(), |set| set);
        let world = &listened.world;
        let handlers = world.running().await;
        world.commit(1).await;
        handlers.quiet().await;
        let recorded = listened.one("command").trace;

        let asked = async {
            if by_age {
                let id = world.letters()[0].id;
                let tried = world.kernel.put_back_by_age(&*world.store, id);
                tried.await.expect("put back");
                return;
            }
            let which = Which::Handler(PROJECTOR.to_string());
            let mut asked = world
                .kernel
                .put_back(&*world.store, Some(which))
                .await
                .expect("asked");
            while let Some(one) = asked.next().await {
                one.expect("tried");
            }
        };
        match by_age {
            true => asked.await,
            false => asked.instrument(caller()).await,
        }
        handlers.quiet().await;

        let events = listened.events(PROJECTOR);
        let tried = events.last().expect("tried again");
        assert_eq!(tried.field(OUTCOME), "handled", "by age: {by_age}");
        assert_ne!(tried.trace, recorded, "not in the one that recorded it");
        let operator = listened.traced.named("operator");
        let operator = operator.iter().find(|step| step.trace == tried.trace);
        let operator = operator.expect("it stands under the act");
        assert_eq!(operator.field(ACT), crate::log::PUT_BACK);
        match listened.traced.named("caller").first() {
            Some(caller) => assert_eq!(operator.under, Some(caller.id)),
            None => assert_eq!((operator.under, operator.links.len()), (None, 0)),
        }
    }
}

/// Why (C-2408, ruling 627): a trace goes to a system that many people read and that
/// nothing is erased from. What a message says, a refusal's text and an error's are in
/// none of its steps, nor in what is logged in them.
#[tokio::test(start_paused = true)]
async fn nothing_that_a_message_says_is_in_a_trace() {
    let cents: i64 = CENTS.parse().expect("a number");
    let secret = "gone wrong at 987654321";
    let quoting = crate::angzarr_router::error::CodedError::bug(
        "toy-bug",
        [("ext_err_txt".to_string(), secret.to_string())],
    );
    let failing = Scripted::failing([quoting]);
    let mut registry = registry();
    let view = View(failing);
    registry.handler_projector(&["account"], view).unwrap();
    registry.declared_policy(crate::toys::Bookkeeping).unwrap();
    let listened = Listened::to(registry, |set| set);
    let handlers = listened.world.running().await;
    listened.world.commit(1).await;
    let deposit = crate::toys::command(account(), AccountCmd::Deposit(cents).into_any());
    let store = &*listened.world.store;
    let kernel = &listened.world.kernel;
    // Larger than the ledger takes: the policy's message is refused.
    let handled = kernel.handle::<Account, _>(store, deposit.id(2), at(2));
    handled.await.expect("handled");
    let withdraw = crate::toys::command(account(), AccountCmd::Withdraw(cents + 1).into_any());
    let handled = kernel.handle::<Account, _>(store, withdraw.id(3), at(3));
    handled.await.expect("answered");
    handlers.quiet().await;

    let commands = listened.traced.named("command");
    let refused: Vec<_> = (commands.iter())
        .filter(|step| step.field(OUTCOME) == "refused")
        .map(|step| (step.field(AGGREGATE), step.field(ERROR_TYPE)))
        .collect();
    let refusal = "toy.v1.ToyRefusal";
    assert_eq!(refused.len(), 2, "{commands:?}");
    assert!(refused.contains(&("account", refusal)), "{refused:?}");
    assert!(refused.contains(&("ledger", refusal)), "{refused:?}");
    let steps = listened.traced.steps();
    assert!(steps.iter().any(|step| step.field(ERROR_TYPE) == "toy-bug"));
    for step in steps {
        let step = format!("{step:?}");
        assert!(!step.contains(CENTS), "{step}");
    }
    let measured = format!("{:?}", listened.measured.measures());
    assert!(!measured.contains(CENTS), "{measured}");
}

/// Why (C-2409, ruling 588 (d)): an application that supplies nothing gets nothing, and
/// what it does goes on the same; one that only listens has the steps of each request
/// to print, joined by the correlation id.
#[tokio::test(start_paused = true)]
async fn an_application_that_only_listens_has_steps_and_no_place_is_handed_on() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let handlers = world.running().await;
    world.commit(1).await;
    handlers.quiet().await;
    assert_eq!((view.handed(), world.letters()), (vec![0], vec![]));

    let traced = Traced::new();
    let _installed = tracing::dispatcher::set_default(&traced.dispatch());
    world.commit(2).await;
    handlers.quiet().await;
    let of = |name| traced.named(name).remove(0);
    let (command, event) = (of("command"), of("event"));
    assert_eq!(event.under, None);
    assert_eq!(event.field(CORRELATION_ID), command.field(CORRELATION_ID));
}

/// Why (C-2407): the business logic that ran twice, for another write came between, is
/// why a command was slow; one step for both would hide it.
#[tokio::test(start_paused = true)]
async fn a_run_that_another_write_overtook_is_told() {
    let listened = Listened::new(&Scripted::default(), &Scripted::default(), |set| set);
    let faulty = FaultyStore::new(Arc::clone(&listened.world.store));
    faulty.fail([Fault::Conflict]);
    let handled = listened
        .world
        .kernel
        .handle::<Account, _>(&faulty, nth(1), at(1));
    handled.await.expect("handled");
    assert_eq!(listened.outcomes("write"), ["overtaken", "written"]);
    let runs = listened.account("decide");
    let runs: Vec<_> = runs.iter().map(|step| step.field(ATTEMPT)).collect();
    assert_eq!(runs, ["1", "2"]);
}

/// Why (MANAGE-MEASURE-001, ruling 625): a handler that an operator stopped, or that
/// stopped itself, looks like one that has nothing to do.
#[tokio::test(start_paused = true)]
async fn a_handler_that_waits_for_its_operator_is_measured_as_suspended() {
    let listened = Listened::new(&Scripted::default(), &Scripted::default(), |set| set);
    let world = &listened.world;
    let handlers = world.running().await;
    let suspended = || {
        let measures = listened.measured.measures().into_iter();
        let mut last = measures.filter_map(|measure| match measure {
            Measure::Suspended { handler, suspended } => {
                (handler == PROJECTOR).then_some(suspended)
            }
            _ => None,
        });
        last.next_back()
    };
    let suspended_now = Suspended {
        suspension: Suspension::of_handler(PROJECTOR),
        since: at(1),
    };
    let suspends = world.store.suspend(&suspended_now);
    suspends.await.expect("suspended");
    world.commit(1).await;
    handlers.quiet().await;
    assert_eq!(suspended(), Some(true));
    let resumed = world
        .kernel
        .resume(&*world.store, &suspended_now.suspension);
    resumed.await.expect("resumed");
    assert_eq!(suspended(), Some(false));
}

/// Why (C-2408, MANAGE-MEASURE-002): a client writes the type of what it sends. Were
/// that a label, each new one would make a series of its own for ever, and what he
/// writes there would be read in the measures and the traces, and never erased.
#[tokio::test(start_paused = true)]
async fn a_type_that_nobody_declared_is_one_label_and_not_the_clients_text() {
    let mut registry = registry();
    registry.remote("bank", crate::Remote::new(Away)).unwrap();
    let listened = Listened::to(registry, |set| set);
    let (kernel, store) = (&listened.world.kernel, &*listened.world.store);
    for n in 0..3 {
        for aggregate in ["account", "bank"] {
            let named = crate::Any {
                type_url: format!("/Ada.Lovelace{n}"),
                value: Default::default(),
            };
            let command = crate::toys::command(cover(aggregate, 1), named).id(n + 1);
            let answered = kernel.handle_any(store, command, at(1)).await;
            assert!(answered.is_err(), "{aggregate}: {answered:?}");
        }
        let unknown = AccountCmd::Open.into_any();
        let unknown = crate::toys::command(cover(&format!("Ada{n}"), 1), unknown);
        let refused = kernel.handle_any(store, unknown.id(9), at(1)).await;
        assert!(refused.is_err());
    }
    let measures = listened.measured.measures();
    let types: Vec<_> = (measures.iter())
        .filter_map(|measure| match measure {
            Measure::MessageTook {
                aggregate,
                message_type,
                ..
            } => Some((&**aggregate, &**message_type)),
            _ => None,
        })
        .collect();
    // What goes to a coordinator elsewhere is measured there.
    assert_eq!(types, [("account", UNDECLARED); 3]);
    let steps = listened.traced.steps();
    let sent = steps.iter().filter(|step| step.name == "send");
    let sent: Vec<_> = sent.map(|step| step.field(MESSAGE_TYPE)).collect();
    assert_eq!(sent, [UNDECLARED; 3]);
    for told in [format!("{measures:?}"), format!("{steps:?}")] {
        assert!(!told.contains("Ada"), "{told}");
    }
}

/// A coordinator elsewhere that cannot be reached.
struct Away;

impl angzarr_proto_transport_distributed::v1::CommandHandlerCoordinatorService for Away {
    fn handle<'a>(
        &'a self,
        _: &'a crate::v1::CommandBook,
        _: crate::angzarr_router::Deadline,
    ) -> BoxFuture<'a, Result<wire::CommandResult, CodedError>> {
        Box::pin(std::future::ready(Err(away())))
    }

    crate::toys::never_called! {
        record(crate::v1::ReferenceBook) -> wire::Accepted,
        handle_sync(wire::HandleSyncRequest) -> wire::CommandSyncResult,
        record_sync(wire::RecordSyncRequest) -> wire::AcceptedSync,
    }
}

/// Why (C-2407): the store away is what an operator looks for in the trace of an event
/// that is late. A loading that failed and says nothing looks like one under way.
#[tokio::test(start_paused = true)]
async fn a_loading_that_failed_says_so_in_both_its_steps() {
    let mut registry = registry();
    let view = View(Scripted::default());
    registry.handler_projector(&["account"], view).unwrap();
    let listened = Listened::to(registry, |set| set);
    let world = &listened.world;
    // Nobody runs: one event that no handler was told of.
    world.commit(1).await;
    let faulty = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let handlers = world.running_over(&faulty).await;
    faulty.fail_read(1);
    world.commit(2).await;
    tokio::time::sleep(Duration::from_secs(60)).await;
    handlers.quiet().await;

    let says = |steps: Vec<Step>| {
        let of = steps.into_iter().map(|step| {
            let says = [OUTCOME, ERROR_TYPE].map(|field| step.field(field).to_string());
            (says, step.trace)
        });
        of.collect::<Vec<_>>()
    };
    let recorded = listened.account("command")[1].trace;
    let (loads, events) = (
        says(listened.account("load_missed")),
        says(listened.events(PROJECTOR)),
    );
    let failed = ["failed", angzarr_ports::faulty::INJECTED].map(str::to_string);
    assert_eq!(loads[0], (failed.clone(), recorded), "{loads:?}");
    assert_eq!(events[0], (failed, recorded), "{events:?}");
    let handled = ["handled", ""].map(str::to_string);
    assert_eq!(
        events[1..],
        [(handled.clone(), recorded), (handled, recorded)]
    );
}

/// Why (C-2407): the tries of an event that waited for the store are one after another,
/// however long between. Were each the first, nobody would see that it was the third.
#[tokio::test(start_paused = true)]
async fn the_tries_of_an_event_are_counted_on_while_the_store_is_away() {
    let mut registry = registry();
    let view = View(Scripted::default());
    registry.handler_projector(&["account"], view).unwrap();
    let listened = Listened::to(registry, |set| set);
    let world = &listened.world;
    let faulty = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let handlers = world.running_over(&faulty).await;
    faulty.fail([Fault::Unavailable, Fault::Unavailable]);
    world.commit(1).await;
    tokio::time::sleep(Duration::from_secs(60)).await;
    world.commit(2).await;
    handlers.quiet().await;

    let tries = listened.events(PROJECTOR).into_iter();
    let tries = tries.map(|step| {
        let says = [SEQUENCE, ATTEMPT, OUTCOME].map(|field| step.field(field).to_string());
        says.join(" ")
    });
    let want = ["0 1 failed", "0 2 failed", "0 3 handled", "1 1 handled"];
    assert_eq!(tries.collect::<Vec<_>>(), want);
}

/// Tokio's clock, its steady one with it.
struct Steady(tokio::time::Instant);

impl crate::Time for Steady {
    fn sleep(&self, span: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(span))
    }

    fn draw(&self) -> f64 {
        0.5
    }

    fn now(&self) -> crate::Timestamp {
        crate::Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        self.0.elapsed()
    }
}

/// [`Steady`], and a time of day that goes on with it, from so many seconds after the
/// epoch, until it is set.
struct OfDay(Steady, std::sync::atomic::AtomicI64);

impl OfDay {
    fn new() -> Arc<OfDay> {
        let steady = Steady(tokio::time::Instant::now());
        Arc::new(OfDay(steady, 86_400.into()))
    }
}

impl crate::Time for OfDay {
    fn sleep(&self, span: Duration) -> BoxFuture<'_, ()> {
        self.0.sleep(span)
    }

    fn draw(&self) -> f64 {
        self.0.draw()
    }

    fn now(&self) -> crate::Timestamp {
        at(self.1.load(Ordering::Relaxed)) + self.steady()
    }

    fn steady(&self) -> Duration {
        self.0.steady()
    }
}

impl Listened {
    /// Its account's `n`th command, recorded at the clock's time.
    async fn commit_now(&self, n: u128, clock: &OfDay) {
        let (kernel, store) = (&self.world.kernel, &*self.world.store);
        let now = crate::Time::now(clock);
        let handled = kernel.handle::<Account, _>(store, nth(n), now).await;
        crate::toys::accepted(handled.expect("handled"));
    }

    /// How each try of an event at `handler` ended, but for those that went well.
    fn failed(&self, handler: &str) -> Vec<(String, Option<String>)> {
        let measures = self.measured.measures().into_iter();
        let tries = measures.filter_map(|measure| match measure {
            Measure::EventTook {
                handler: of,
                outcome,
                why,
                ..
            } if of == handler => Some((outcome, why)),
            _ => None,
        });
        let well = ("handled".to_string(), None);
        tries.filter(|one| *one != well).collect()
    }
}

/// Why (C-2492): an operator asks whether a handler is late, and a try that failed says
/// nothing of that: only when the event was handled does. One that waited hours for a
/// person is hours late.
// @spec MANAGE-MEASURE-005
#[tokio::test(start_paused = true)]
async fn an_event_is_as_late_as_it_is_handled_after_its_recording() {
    let view = Scripted::failing([away(), bug()]);
    let clock = OfDay::new();
    let listened = Listened::new(&view, &Scripted::default(), |set| {
        let set = set.time_with(Arc::clone(&clock) as Arc<dyn crate::Time>);
        set.on_retryable(crate::OnRetryable::default())
    });
    let lags = |handler| listened.measured.lags(handler);
    let handlers = listened.world.running().await;
    listened.commit_now(1, &clock).await;
    handlers.quiet().await;
    // Its quick try fails, and the next one for good: it has its dead letter.
    assert_eq!(view.handed(), [0, 0]);
    assert_eq!(lags(PROJECTOR), [], "not handled yet");
    assert_eq!(lags(POLICY), [Duration::ZERO]);

    let waited = Duration::from_secs(2 * 60 * 60);
    tokio::time::sleep(waited).await;
    listened.commit_now(2, &clock).await;
    handlers.quiet().await;
    let late = lags(PROJECTOR);
    assert_eq!(late.len(), 2, "one for each event: {late:?}");
    assert!(late[0] >= waited, "{late:?}");
    assert_eq!(late[1], Duration::ZERO);
    assert_eq!(lags(POLICY), [Duration::ZERO; 2]);
}

/// Why (C-2492): the clock of another computer, or one that is set back, would otherwise
/// show an event handled before it was recorded.
// @spec MANAGE-MEASURE-005
#[tokio::test(start_paused = true)]
async fn an_event_is_never_handled_before_its_recording() {
    let clock = OfDay::new();
    let listened = Listened::new(&Scripted::default(), &Scripted::default(), |set| {
        set.time_with(Arc::clone(&clock) as Arc<dyn crate::Time>)
    });
    listened.commit_now(1, &clock).await;
    clock.1.store(0, Ordering::Relaxed);
    let handlers = listened.world.running().await;
    handlers.quiet().await;
    assert_eq!(listened.measured.lags(PROJECTOR), [Duration::ZERO]);
}

/// The ways that business logic gives no answer, or a bad one, each as the runtime is told
/// of it, and the code that a measure has for it: [`TEXT`] in the place of a code is none.
fn failures() -> [(CodedError, &'static str); 7] {
    use angzarr_proto::unreachable;
    const UNHANDLED: &str = "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR";
    [
        (CodedError::panicked(), "ANGZARR_REASON_HANDLER_PANICKED"),
        (crate::watched::late("a", &account()), unreachable::TIMEOUT),
        (gave_no_answer(unreachable::BROKEN_OFF), "broken-off"),
        (bug(), "toy-bug"),
        (keyed_with_text(), UNHANDLED),
        (CodedError::bug(TEXT, []), UNHANDLED),
        (gave_no_answer(TEXT), "ANGZARR_REASON_HANDLER_UNAVAILABLE"),
    ]
}

fn keyed_with_text() -> CodedError {
    CodedError::new(crate::angzarr_router::error::Code::Internal, TEXT, [])
}

/// What a handler in any language can put where a code belongs.
const TEXT: &str = "order 4711 of alice@example.org is wrong";

fn gave_no_answer(cause: &str) -> CodedError {
    let cause = [("cause".to_string(), cause.to_string())];
    CodedError::spec(AngzarrReason::HandlerUnavailable, cause)
}

/// Why (C-2494): "failed" alone sends an operator to the log of every program. A crash, a
/// call that took too long, a process that ended and the logic's own word are four things
/// to do, and what is only away is none: it goes on by itself.
// @spec MANAGE-MEASURE-006
#[tokio::test(start_paused = true)]
async fn each_failed_try_of_an_event_says_why_and_one_that_is_away_says_what() {
    let not_running = angzarr_proto::unreachable::NOT_RUNNING;
    let script = failures().map(|(error, _)| error).into_iter();
    let view = Scripted::failing(script.chain([gave_no_answer(not_running)]));
    let listened = Listened::new(&view, &Scripted::default(), |set| set);
    let handlers = listened.world.running().await;
    let all = failures().len() + 1;
    for n in 1..=all {
        listened.world.commit(n as u128).await;
        handlers.quiet().await;
    }
    let mut expected: Vec<_> = (failures().iter())
        .map(|(_, why)| ("failed".to_string(), Some((*why).to_string())))
        .collect();
    expected.push(("away".to_string(), Some(not_running.to_string())));
    assert_eq!(listened.failed(PROJECTOR), expected);
    assert_eq!(listened.failed(POLICY), []);
    assert_eq!(listened.measured.lags(PROJECTOR).len(), all);
    for step in listened.traced.steps() {
        assert!(!format!("{step:?}").contains("alice"), "{step:?}");
    }
}

/// Why (C-2494): a reactor's verdict and its act are steps of their own, whose failure is
/// the reactor's word as an event's is.
// @spec MANAGE-MEASURE-006
#[tokio::test(start_paused = true)]
async fn a_reactors_step_has_no_text_for_a_code_either() {
    let traced = Traced::new();
    let _installed = tracing::dispatcher::set_default(&traced.dispatch());
    let of = ("reactor", None);
    let failed = || async { Err::<Option<()>, _>(keyed_with_text()) };
    let verdict = super::judged(of, failed()).await;
    let act = super::acted(of, failed()).await;
    assert!(verdict.is_err() && act.is_err());
    for name in ["verdict", "act"] {
        let steps = traced.named(name);
        let why: Vec<_> = steps.iter().map(|step| step.field(ERROR_TYPE)).collect();
        assert_eq!(why, ["ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"], "{name}");
    }
}

/// The ledger's logic, failing as its script says, then not.
struct Fails {
    failures: Mutex<Vec<CodedError>>,
    logic: Arc<dyn cpb::CommandHandlerService>,
}

impl cpb::CommandHandlerService for Fails {
    fn handle<'a>(
        &'a self,
        request: &'a cpb::HandleCall,
        deadline: crate::angzarr_router::Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        match self.failures.lock().unwrap().pop() {
            Some(failure) => Box::pin(std::future::ready(Err(failure))),
            None => self.logic.handle(request, deadline),
        }
    }

    crate::toys::never_called! {
        record(cpb::RecordCall) -> cpb::RecordResponse,
    }
}

/// Why (C-2494): a command fails for the same reasons as an event, and an operator tells
/// them apart in the same way. What was refused has not failed.
// @spec MANAGE-MEASURE-006
#[tokio::test(start_paused = true)]
async fn each_failed_command_says_why() {
    let failing = failures().map(|(error, _)| error).into_iter();
    let listened = Listened::to(ledger_failing(failing), |set| set);
    let (kernel, store) = (&listened.world.kernel, &*listened.world.store);
    let too_much = |cents| {
        crate::pack(&crate::toys::ledger::Record {
            source_sequence: 0,
            cents,
        })
    };
    let amounts = failures().map(|_| 1).into_iter();
    let amounts = amounts.chain([1, CENTS.parse().expect("a number")]);
    for (n, cents) in amounts.enumerate() {
        let command = crate::toys::command(cover("ledger", 1), too_much(cents));
        let _answered = kernel
            .handle_any(store, command.id(n as u128 + 1), at(1))
            .await;
    }
    let mut expected: Vec<_> = (failures().iter())
        .map(|(_, why)| ("failed".to_string(), Some((*why).to_string())))
        .collect();
    expected.push(("accepted".to_string(), None));
    expected.push(("refused".to_string(), None));
    assert_eq!(ends_of_messages(&listened), expected);
}

/// The ledger, its logic failing as `failing` says, one call after the other.
fn ledger_failing(failing: impl DoubleEndedIterator<Item = CodedError>) -> crate::Registry {
    let ledger = Fails {
        failures: Mutex::new(failing.rev().collect()),
        logic: Arc::clone(registry().handler("ledger").expect("registered")),
    };
    let mut registry = crate::Registry::new();
    let descriptor = crate::toys::generated::<crate::toys::Ledger>();
    registry
        .command_handler("ledger", ledger, descriptor)
        .unwrap();
    registry
}

/// How each command and fact ended, and why, as measured.
fn ends_of_messages(listened: &Listened) -> Vec<(String, Option<String>)> {
    let measures = listened.measured.measures().into_iter();
    let ends = measures.filter_map(|measure| match measure {
        Measure::MessageTook { outcome, why, .. } => Some((outcome, why)),
        _ => None,
    });
    ends.collect()
}

/// A client's command handled, whatever becomes of it.
async fn records_a_cent(listened: &Listened) {
    let (kernel, store) = (&listened.world.kernel, &*listened.world.store);
    let record = crate::pack(&crate::toys::ledger::Record {
        source_sequence: 0,
        cents: 1,
    });
    let command = crate::toys::command(cover("ledger", 1), record);
    let _answered = kernel.handle_any(store, command.id(1), at(1)).await;
}

/// Why (C-2608, ruling 889): a program that crashes on a command is not there for the tries
/// that follow at once, and the last of them says only that. An operator would take the
/// crash for a release. One that was away throughout has not crashed, and a command that
/// a later try got through has not failed.
// @spec MANAGE-ALERT-001
#[tokio::test(start_paused = true)]
async fn a_command_that_crashed_its_logic_says_so_though_later_tries_found_it_away() {
    use angzarr_proto::unreachable::{BROKEN_OFF, NOT_RUNNING};
    let away = || gave_no_answer(NOT_RUNNING);
    let cases = [
        (
            vec![gave_no_answer(BROKEN_OFF), away(), away()],
            Some(BROKEN_OFF),
        ),
        (vec![away(), away(), away()], Some(NOT_RUNNING)),
        (vec![gave_no_answer(BROKEN_OFF), away()], None),
    ];
    for (failing, why) in cases {
        let retryable = crate::OnRetryable::default();
        let registry = ledger_failing(failing.into_iter());
        let listened = Listened::to(registry, |set| set.on_retryable(retryable));
        records_a_cent(&listened).await;
        let outcome = if why.is_some() { "failed" } else { "accepted" };
        let end = (outcome.to_string(), why.map(str::to_string));
        assert_eq!(ends_of_messages(&listened), [end]);
    }
}

/// The ledger's logic, which panics at its first so many calls; then it does not.
struct Panics {
    calls: AtomicU32,
    logic: Arc<dyn cpb::CommandHandlerService>,
}

impl cpb::CommandHandlerService for Panics {
    fn handle<'a>(
        &'a self,
        request: &'a cpb::HandleCall,
        deadline: crate::angzarr_router::Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        let Some(left) = self.calls.load(Ordering::Relaxed).checked_sub(1) else {
            return self.logic.handle(request, deadline);
        };
        self.calls.store(left, Ordering::Relaxed);
        Box::pin(async { panic!("no such page") })
    }

    crate::toys::never_called! {
        record(cpb::RecordCall) -> cpb::RecordResponse,
    }
}

/// Why (C-2608, ruling 907): a crash that the library catches leaves the program running,
/// so nobody but angzarr can report it, and the next try may hide it. Each is measured
/// apart from the command's own end, which is counted once: whoever counts what failed
/// must not find a command that was accepted there.
// @spec MANAGE-ALERT-001
#[tokio::test(start_paused = true)]
async fn each_try_of_a_command_that_crashed_and_was_caught_is_measured_and_the_command_once() {
    let end = |outcome: &str, why: Option<&str>| (outcome.to_string(), why.map(str::to_string));
    let crash = |outcome| end(outcome, Some("ANGZARR_REASON_HANDLER_PANICKED"));
    let cases = [
        (0, vec![end("accepted", None)]),
        (1, vec![crash("tried"), end("accepted", None)]),
        (3, vec![crash("tried"), crash("tried"), crash("failed")]),
    ];
    for (calls, expected) in cases {
        let ledger = Panics {
            calls: AtomicU32::new(calls),
            logic: Arc::clone(registry().handler("ledger").expect("registered")),
        };
        let mut registry = crate::Registry::new();
        let descriptor = crate::toys::generated::<crate::toys::Ledger>();
        registry
            .command_handler("ledger", ledger, descriptor)
            .unwrap();
        let retryable = crate::OnRetryable::default();
        let listened = Listened::to(registry, |set| set.on_retryable(retryable));
        records_a_cent(&listened).await;
        assert_eq!(ends_of_messages(&listened), expected);
        let steps = listened.traced.named("decide").into_iter();
        let crashed = steps.filter(|step| step.field(ERROR_TYPE).contains("PANICKED"));
        assert_eq!(crashed.count(), calls as usize, "each try has its step");
    }
}

/// The ledger's logic in a process that does not run, for so many calls; then it does.
struct Down {
    calls: AtomicU32,
    logic: Arc<dyn cpb::CommandHandlerService>,
}

impl cpb::CommandHandlerService for Down {
    fn handle<'a>(
        &'a self,
        request: &'a cpb::HandleCall,
        deadline: crate::angzarr_router::Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        let left = self.calls.load(Ordering::Relaxed).checked_sub(1);
        let Some(left) = left else {
            return self.logic.handle(request, deadline);
        };
        self.calls.store(left, Ordering::Relaxed);
        let not_running = angzarr_proto::unreachable::NOT_RUNNING;
        let cause = [("cause".to_string(), not_running.to_string())];
        let error = CodedError::spec(AngzarrReason::HandlerUnavailable, cause);
        Box::pin(std::future::ready(Err(error)))
    }

    crate::toys::never_called! {
        record(cpb::RecordCall) -> cpb::RecordResponse,
    }
}

/// Why (C-2407, BUS-AWAY-001, MANAGE-MEASURE-002): an event waits for the target of its
/// message for as long as that is away. Each round is one try, under the command, with
/// the messages sent in it; the wait between is nobody's work. Counted as the handler's
/// time, or each message as a try, the handler would look slow, or to fail often, where
/// it is the target that is down.
#[tokio::test(start_paused = true)]
async fn an_event_that_waits_for_a_target_is_one_try_a_round_and_the_wait_is_in_none() {
    let mut registry = crate::Registry::new();
    crate::toys::register::<Account>(&mut registry, crate::toys::account_upcaster()).unwrap();
    // Three quick ones in the first round, then one in each of two.
    let toys = crate::toys::registry();
    let ledger = Down {
        calls: 5.into(),
        logic: Arc::clone(toys.handler("ledger").expect("registered")),
    };
    let descriptor = crate::toys::generated::<crate::toys::Ledger>();
    registry
        .command_handler("ledger", ledger, descriptor)
        .unwrap();
    let policy = Books(Scripted::default());
    registry.component_policy(policy).unwrap();
    let listened = Listened::to(registry, |set| {
        let set = set.time_with(Arc::new(Steady(tokio::time::Instant::now())));
        set.on_retryable(crate::OnRetryable {
            max_retries: 2,
            ..Default::default()
        })
    });
    let world = &listened.world;
    let handlers = world.running().await;
    world.commit(1).await;
    tokio::time::sleep(Duration::from_secs(600)).await;
    handlers.quiet().await;
    assert_eq!(world.position(POLICY), 1);
    assert_eq!(world.letters(), []);

    let down = angzarr_proto::unreachable::NOT_RUNNING;
    let command = listened.one("command");
    let tries = listened.events(POLICY);
    let sent = listened.traced.named("send");
    let says: Vec<_> = (tries.iter())
        .map(|step| {
            assert_eq!(step.under, Some(command.id));
            let sent = sent.iter().filter(|sent| sent.under == Some(step.id));
            let says = [ATTEMPT, OUTCOME, ERROR_TYPE].map(|field| step.field(field));
            (says, sent.count())
        })
        .collect();
    assert_eq!(
        says,
        [
            (["1", "failed", down], 3),
            (["2", "failed", down], 1),
            (["3", "failed", down], 1),
            (["4", "handled", ""], 1),
        ]
    );
    let measured: Vec<_> = (listened.measured.measures().into_iter())
        .filter_map(|measure| match measure {
            Measure::EventTook { outcome, took, .. } => Some((outcome, took)),
            _ => None,
        })
        .collect();
    let [(first, quick), rest @ ..] = &measured[..] else {
        panic!("one a round: {measured:?}");
    };
    assert_eq!(first, "away");
    assert!(
        *quick < Duration::from_secs(1),
        "its quick tries: {quick:?}"
    );
    let none = |outcome: &str| (outcome.to_string(), Duration::ZERO);
    assert_eq!(rest, [none("away"), none("away"), none("handled")]);
}
