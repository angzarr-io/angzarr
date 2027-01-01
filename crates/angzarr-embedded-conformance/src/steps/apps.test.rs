//! Scenarios that speak of an application as its platform runs it: started,
//! crashed and started again on one file, over a store that is busy or full,
//! its handlers failing or hanging ([`crate::tests::hosted`]).

use angzarr_embedded::angzarr_ports::Cause;
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded::v1::{Cover, RuntimeCondition};
use angzarr_embedded::StoreError;

use crate::tests::answer::{status, Answered};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::failed_messages::{goes_on_by_itself, outlasts_its_target};
use crate::tests::handler_failure::handed_to;
use crate::tests::hosted::{until, until_passing};
use crate::tests::on_tasks::starts_again;
use crate::tests::policies::of_its_rows_kind;
use crate::tests::policy::{locked, Arm, Reaction, Root};
use crate::tests::projecting::{inline_named, run_inline, Pace};
use crate::tests::world::Coordinator;

/// What a scenario on an App keeps between its steps.
#[derive(Default)]
pub(crate) struct Apps {
    /// The components written in Rust, whose messages count what is done to
    /// them.
    pub(crate) objects: crate::tests::objects::Objects,
    /// What the last request to end a stream was answered.
    pub(crate) ended: crate::tests::ended_streams::Answered,
    /// An import, where the scenario is of one.
    pub(crate) transfer: crate::tests::store_transfer::Transfer,
    /// An ingester, if it has one, and its source.
    pub(crate) ingesting: crate::tests::ingesting::Ingesting,
    /// The projector with a database of its own, if it has one.
    pub(crate) own_database: Option<crate::tests::own_database::OwnDatabase>,
    /// The aggregate whose business logic hangs until a Then lets it go, and a
    /// projector that does, of a caller's who waits.
    pub(crate) others: crate::tests::named_handlers::Others,
    pub(crate) midway: Option<std::sync::Arc<crate::tests::processed::Midway>>,
    /// The call whose write has begun.
    pub(crate) begun: Option<crate::tests::begun_writes::Begun>,
    /// What a stopped projector did, and how its stop went.
    pub(crate) stop: crate::tests::stops::Stop,
    /// What its platform is answered about the runtime's health.
    pub(crate) health: Option<crate::tests::stops::Health>,
    /// The other processes, and how the App reaches the streams they hold.
    pub(crate) processes: Vec<crate::tests::processes::Process>,
    pub(crate) reached: Option<crate::tests::processes::Reached>,
    /// The process that has the handlers, where they do not run beside the store,
    /// and, in that one, where the events are.
    pub(crate) apart: Option<crate::tests::apart::Apart>,
    pub(crate) source: Option<std::sync::Arc<crate::tests::apart::Source>>,
    /// The App, served to the other processes, where they send to it.
    pub(crate) served: Option<angzarr_coordinator_grpc::Running>,
    /// Two processes whose connections dropped.
    pub(crate) dropped: Option<crate::tests::other_processes::Dropped>,
    /// The event bus over NATS, where a scenario has one.
    pub(crate) bus: Option<crate::tests::buses::Bus>,
    /// The event bus over RabbitMQ, where a scenario sees what it was sent.
    pub(crate) rabbit: Option<crate::tests::rabbit::Rabbit>,
    /// A broker that does not take one event.
    pub(crate) unwilling: Option<std::sync::Arc<crate::tests::event_buses::Unwilling>>,
    /// Why its platform is told that it does not start.
    pub(crate) refused: Option<Report>,
    /// The alarms of a scenario of the scheduler.
    pub(crate) alarms: crate::tests::scheduler::Schedule,
    /// Where business logic hangs, if it does.
    pub(crate) hangs: Option<std::sync::Arc<crate::tests::hold::Hold>>,
    /// The versions of the two copies that the order's business logic runs as.
    pub(crate) copies: Option<[String; 2]>,
    /// A stop under way.
    pub(crate) stopping: Option<tokio::task::JoinHandle<()>>,
    /// A call under way, of a first caller.
    pub(crate) first: Option<crate::tests::hosted::UnderWay>,
    /// Calls under way at once, each by its stream.
    pub(crate) calls: Vec<crate::tests::application::Call>,
    /// The handler that names some events, whose table is the router's.
    pub(crate) listed: Option<crate::tests::listed_events::Listed>,
    /// What reading a stream must leave as it was.
    pub(crate) before: Option<crate::tests::reads::Before>,
    /// What a store held that was then exported.
    pub(crate) moved: crate::tests::moved_store::Moved,
    /// What the store_keeping scenarios hold between their steps.
    pub(crate) kept: crate::tests::kept_store::Kept,
    /// A client's subscription at the App.
    pub(crate) subscription: Option<crate::tests::processes::Subscription>,
    /// A store of an earlier release, or a new one.
    pub(crate) earlier: crate::tests::earlier_release::Earlier,
    /// The store's trouble, and what became of it.
    pub(crate) trouble: crate::tests::health::Trouble,
    /// What an operator is alerted of it.
    pub(crate) alerted: crate::tests::store_alerts::Alerted,
    /// Of the scenarios of what is away, and of why something failed.
    pub(crate) away: crate::tests::whats_away::Away,
    /// The application that has a store for each aggregate.
    pub(crate) store_each: Option<crate::tests::store_each::StoreEach>,
    /// Handlers that go on running between the steps.
    pub(crate) on_tasks: crate::tests::on_tasks::OnTasks,
    /// What a start is to bring by itself.
    pub(crate) after_a_crash: crate::tests::after_a_crash::AfterACrash,
    /// What the application's settings are read from.
    pub(crate) configured: crate::tests::configuration::Configured,
    /// The handler that works on so many streams at once.
    pub(crate) at_once: crate::tests::streams_at_once::AtOnce,
    /// The handler that is to be told of a message, by name.
    pub(crate) told: Option<String>,
}

/// How many streams one handler handles at once, whose platform says nothing.
pub(crate) const INSTANCES: usize = angzarr_embedded::DEFAULT_STREAMS_AT_ONCE.get();

/// The names of the events the App records on `order`, one after another, each
/// by a command of its own made before the first is sent.
pub(crate) async fn records_each(w: &mut Coordinator, records: &[(&str, &str)]) {
    let books: Vec<_> = (records.iter())
        .map(|(order, command)| {
            let cover = w.cover("order", order);
            w.command(&cover, command)
        })
        .collect();
    for book in books {
        w.handle(book).await;
        let answer = w.answer();
        assert_eq!(answer.delivery(), Some("APPLIED"), "{answer:?}");
    }
}

/// The events of order `order` that the projector `name` was handed, in order.
pub(crate) fn handed(w: &Coordinator, name: &str, order: &str) -> Vec<String> {
    of_order(
        w,
        order,
        &inline_named(w, name).expect("a projector").handed,
    )
}

/// Those of `events` that are order `order`'s, by name.
pub(crate) fn of_order(
    w: &Coordinator,
    order: &str,
    events: &std::sync::Mutex<Vec<(Cover, String)>>,
) -> Vec<String> {
    let stream = w.cover("order", order);
    (locked(events).iter())
        .filter(|(at, _)| *at == stream)
        .map(|(_, event)| event.clone())
        .collect()
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^(?:a runtime whose event bus is <event bus>, and )?a projector "(\w+)" of aggregate "([\w-]+)", (?:beside the store|running <handler runs>, its events carried by <event bus>)$"#,
        |w, c| {
            match w.row.get("handler runs").cloned() {
                Some(runs) => {
                    let bus = w.row["event bus"].clone();
                    w.configured_as(&runs, &bus);
                }
                None => w.holds_for("event bus", "the in-process bus"),
            }
            run_inline(w, c.text(0), c.text(1));
            done()
        },
    ),
    given(
        r#"^the runtime crashed at the very moment that order "([\w-]+)" had recorded (\w+), before it did anything more$"#,
        |w, c| Box::pin(async move { crashed_once_recorded(w, c.text(0), c.text(1)).await }),
    ),
    given(
        r#"^a runtime whose event bus is <event bus>, and a (policy|reactor) "(\w+)" of aggregate "([\w-]+)", beside the store(?:, which has not booked)?$"#,
        |w, c| {
            w.holds_for("event bus", "the in-process bus");
            w.policy(c.text(1), c.text(2), "inventory");
            let handler = w.policies.last_mut().expect("just added");
            handler.reactor = c.text(0) == "reactor";
            done()
        },
    ),
    when(
        r#"^the runtime starts again, and order "[\w-]+" records nothing more$"#,
        |w, _| {
            starts_again(w);
            done()
        },
    ),
    then(
        r#"^"(\w+)" is (handed|asked for its verdict, and then handed) (\w+), once$"#,
        |w, c| {
            let event = (w.cover("order", "order-1"), c.arg(2));
            assert_eq!(handed_to(w, c.text(0)), [event]);
            if c.text(1) != "handed" {
                let def = w.policies.last().expect("the reactor");
                let asked: Vec<_> = (locked(&def.script).asked.iter())
                    .map(|(_, handed_by_then)| *handed_by_then)
                    .collect();
                assert_eq!(asked, [0], "once, and before it was handed the event");
            }
            done()
        },
    ),
    given(
        r#"^"(\w+)" fails INTERNAL on an OrderCreated event of one order$"#,
        |w, c| {
            let failing = (w.cover("order", "order-1"), "OrderCreated".to_string());
            let projector = inline_named(w, c.text(0)).expect("a projector");
            *locked(&projector.fails_on) = Some(failing);
            done()
        },
    ),
    when(
        r"^that order and another each record an OrderCreated event and a later one$",
        |w, _| {
            Box::pin(async move {
                let created = [("order-1", "CreateOrder"), ("order-2", "CreateOrder")];
                let later = [("order-1", "AddItem"), ("order-2", "AddItem")];
                records_each(w, &[created, later].concat()).await;
            })
        },
    ),
    then(
        r#"^no later event of the first order is handed to "(\w+)", and its dead letter is kept$"#,
        |w, c| {
            let events = handed(w, c.text(0), "order-1");
            assert!(events.iter().all(|e| e == "OrderCreated"), "{events:?}");
            assert!(!events.is_empty(), "it was handed the event it fails on");
            let letters = w.handlers().letters();
            let [letter] = &letters[..] else {
                panic!("one dead letter: {letters:?}");
            };
            assert_eq!(letter.handler, c.text(0));
            assert_eq!(letter.stream, w.cover("order", "order-1"));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed both events of the other order, once each, in sequence order$"#,
        |w, c| {
            let events = handed(w, c.text(0), "order-2");
            assert_eq!(events, ["OrderCreated", "ItemAdded"]);
            done()
        },
    ),
    given(
        r#"^the (?:policy|reactor) "(\w+)" of aggregate "([\w-]+)" that answers (\w+) with a (\w+) fact for "([\w-]+)" "([\w-]+)"$"#,
        |w, c| {
            outlasts_its_target(w);
            let script = w.policy(c.text(0), c.text(1), c.text(4));
            w.business(c.text(4)).declare_fact(c.text(3));
            let fact = sends(c.text(2), c.text(4), (Arm::Fact, c.text(3)), c.text(5));
            locked(&script).reactions.push(fact);
            of_its_rows_kind(w);
            done()
        },
    ),
    given(r"^<what fails> twice, and then not again$", |w, _| {
        fails_twice(w);
        done()
    }),
    then(
        r#"^"([\w-]+)" "([\w-]+)" records the fact once, and the position of the (?:policy|reactor) "(\w+)" is past the OrderPlaced event$"#,
        |w, c| {
            goes_on_by_itself(w);
            let target = w.cover(c.text(0), c.text(1));
            assert_eq!(w.pages(&target).len(), 1);
            assert_eq!(w.position(c.text(2), &w.order()), 1);
            let def = (w.policies.iter()).find(|def| def.name == c.text(2));
            let handed = locked(&def.expect("a policy").script).sources.len();
            let asked = w.business(c.text(0)).delivered().len();
            // The one that failed twice was asked three times, the other
            // once.
            assert_eq!(handed.max(asked), 3, "handed {handed}, asked {asked}");
            done()
        },
    ),
    then(
        r"^no dead letter is written(?:,)? and no alert is raised$",
        |w, _| {
            assert_eq!(w.letters(), []);
            assert_eq!(w.alerts(), Vec::<String>::new());
            done()
        },
    ),
    given(
        r"^a started application whose store, SQLite, another writer keeps busy$",
        |w, _| {
            w.aggregate("order");
            w.business("order").sent("CreateOrder");
            w.hosted().refuses_busy = true;
            w.started();
            w.hosted().keep_busy();
            done()
        },
    ),
    when(
        r"^a command's write fails because the store is busy$",
        |w, _| {
            Box::pin(async move {
                let cover = w.order();
                let book = w.command(&cover, "CreateOrder");
                w.handle(book).await;
            })
        },
    ),
    then(
        r"^the caller is answered (\w+) (ANGZARR_REASON_\w+)$",
        |w, c| {
            let answer = w.answer();
            assert_eq!(answer.status(), Some(status(c.text(0))), "{answer:?}");
            assert_eq!(answer.reason(), Some(c.text(1)), "{answer:?}");
            done()
        },
    ),
    then(
        r"^no alert is raised, and the application reports no condition and is ready$",
        |w, _| {
            assert_eq!(w.alerts(), Vec::<String>::new());
            let conditions = w.started().conditions();
            let held = conditions.readiness().conditions;
            assert_eq!(held, Vec::<i32>::new());
            assert!(conditions.statuses().readiness);
            done()
        },
    ),
    given(
        r"^an application running on a store, SQLite, and a newer release that has since brought that store up to date$",
        |w, _| Box::pin(async move { updated_while_a_projector_works(w).await }),
    ),
    when(
        r"^a client sends the application a command that records an event$",
        |w, _| {
            Box::pin(async move {
                let cover = w.cover("order", "order-2");
                let book = w.command(&cover, "RecordOrderPlaced");
                w.handle(book).await;
            })
        },
    ),
    when(
        r"^a projector of the application has handled an event$",
        |w, _| {
            let projector = inline_named(w, VIEW).expect("a projector");
            projector
                .pace(&w.cover("order", "order-1"))
                .expect("it hangs")
                .open();
            done()
        },
    ),
    then(r"^nothing of it is saved$", |w, _| {
        let conditions = w.started().conditions();
        until("the platform is told", || {
            !conditions.readiness().conditions.is_empty()
        });
        assert_eq!(w.pages(&w.cover("order", "order-2")), []);
        assert_eq!(w.position(VIEW, &w.cover("order", "order-1")), 0);
        assert_eq!(w.letters(), []);
        done()
    }),
    then(
        r"^the application stops, and its platform is told (\w+), and that it must be restarted, with a release that knows the new format$",
        |w, c| {
            let conditions = w.started().conditions();
            assert!(!conditions.statuses().liveness, "it asks for a restart");
            let told = conditions.readiness().failures;
            let why = told.iter().filter_map(|failure| failure.cause.as_ref());
            assert_eq!(why.map(|why| &*why.code).collect::<Vec<_>>(), [c.text(0)]);
            if let Some((_, answer)) = w.handled.get(1) {
                assert!(answer.is_err(), "{answer:?}");
                assert_eq!(w.answer().reason(), Some(c.text(0)));
            }
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)", which handled an event of order "order-1" that could not be saved as handled, the disk of the store, SQLite, being full$"#,
        |w, c| Box::pin(async move { handled_not_saved(w, c.text(0), c.text(1)).await }),
    ),
    given(
        r#"^an event of order "([\w-]+)" that was recorded before, and that "(\w+)" had not been handed$"#,
        |w, c| {
            assert_eq!(w.pages(&w.cover("order", c.text(0))).len(), 1);
            assert_eq!(handed(w, c.text(1), c.text(0)), Vec::<String>::new());
            done()
        },
    ),
    when(r"^the disk stays full$", |w, _| {
        for _ in 0..3 {
            let store = std::sync::Arc::clone(&w.started().store);
            let probes = store.probes();
            let clock = &w.hosted().clock;
            until_passing(clock, "the store is tried again", || {
                store.probes() > probes
            });
        }
        done()
    }),
    then(
        r#"^"(\w+)" is not handed the event of order "([\w-]+)", and no dead letter is written$"#,
        |w, c| {
            assert_eq!(handed(w, c.text(0), c.text(1)), Vec::<String>::new());
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(
        r#"^once the disk has room, "(\w+)" handles both events, with no later event needed$"#,
        |w, c| {
            w.started().store.refuse_writes(None);
            let streams = ["order-1", "order-2"].map(|order| w.cover("order", order));
            let clock = std::sync::Arc::clone(&w.hosted().clock);
            until_passing(&clock, "both events are saved as handled", || {
                (streams.iter()).all(|stream| w.position(c.text(0), stream) == 1)
            });
            assert_eq!(handed(w, c.text(0), "order-2").len(), 1);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
];

/// The projector `name` of `source` is about an event of order-1, and one of
/// each of as many other orders as it handles at once, when the disk fills: so
/// the event of order-2, recorded while there was room, has not been handed
/// when it finds that it cannot save that it handled order-1's. That is the
/// first event it ends, and the others only once the condition is there.
async fn handled_not_saved(w: &mut Coordinator, name: &str, source: &str) {
    // Declared before the App starts.
    w.business("order").sent("RecordOrderPlaced");
    let order_1 = w.cover("order", "order-1");
    let (first_ends, others_end) = (Pace::hangs(), Pace::hangs());
    let projector = run_inline(w, name, source);
    projector.paced(Some(order_1.clone()), first_ends.clone());
    projector.paced(None, others_end.clone());
    let projector = projector.clone();
    w.hosted().settles = false;
    let others = (1..INSTANCES).map(|n| format!("order-busy-{n}"));
    let first: Vec<String> = std::iter::once("order-1".to_string())
        .chain(others)
        .collect();
    let first: Vec<_> = first
        .iter()
        .map(|o| (o.as_str(), "RecordOrderPlaced"))
        .collect();
    records_each(w, &first).await;
    until("as many are handled as are at once", || {
        locked(&projector.handed).len() == INSTANCES
    });
    records_each(w, &[("order-2", "RecordOrderPlaced")]).await;
    let full = StoreError::unwritable(Cause::new("x-disk-full", []));
    w.started().store.refuse_writes(Some(full));
    first_ends.open();
    let conditions = w.started().conditions();
    until("the event cannot be saved as handled", || {
        conditions.holds(RuntimeCondition::Unwritable)
    });
    let projected = locked(&projector.projected).clone();
    assert_eq!(projected, [(order_1.clone(), "OrderPlaced".to_string())]);
    assert_eq!(w.position(name, &order_1), 0);
    others_end.open();
}

/// The projector of an application whose store a newer release updates.
const VIEW: &str = "OrderSummary";

/// Order "order-1" records an event, which a projector is at when a newer
/// release updates the store.
async fn updated_while_a_projector_works(w: &mut Coordinator) {
    w.business("order").sent("RecordOrderPlaced");
    let projector = run_inline(w, VIEW, "order");
    projector.paced(None, Pace::hangs());
    let projector = projector.clone();
    w.hosted().settles = false;
    records_each(w, &[("order-1", "RecordOrderPlaced")]).await;
    until("the projector is at the event", || {
        locked(&projector.handed).len() == 1
    });
    w.hosted().updated_by_a_newer_release();
}

/// What the scenario's row names answers UNAVAILABLE twice, then as it does.
fn fails_twice(w: &mut Coordinator) {
    match w.resolve("<what fails>").as_str() {
        "the handler answers UNAVAILABLE to the event" => {
            let script = &w.policies.last().expect("a handler").script;
            locked(script).fails_first = vec![away(), away()];
        }
        r#""inventory" cannot be reached for the fact"# => {
            let target = w.business("inventory");
            target.nth(1, |answer| answer.refuse = Some(away().into()));
            target.nth(2, |answer| answer.refuse = Some(away().into()));
        }
        other => panic!("what fails: {other}"),
    }
}

/// UNAVAILABLE, by business code or by what stands before it.
fn away() -> CodedError {
    CodedError {
        code: Code::Unavailable,
        ..CodedError::bug("LEDGER_OFFLINE", [])
    }
}

/// On an event `on`, a message of `kind` and type to `aggregate`'s `root`.
pub(crate) fn sends(
    on: &str,
    aggregate: &str,
    (arm, message): (Arm, &str),
    root: &str,
) -> Reaction {
    Reaction {
        on: on.to_string(),
        aggregate: aggregate.to_string(),
        command: message.to_string(),
        arm,
        root: Root::Named(root.to_string()),
        covering: None,
        holding: Vec::new(),
        only: Vec::new(),
        deleting: None,
    }
}

/// Order `order` records `event`, and nothing of the App goes on after it.
async fn crashed_once_recorded(w: &mut Coordinator, order: &str, event: &str) {
    let cover = w.cover("order", order);
    let book = w.command(&cover, &format!("Record{event}"));
    w.started();
    w.hosted().halts_once_recorded();
    w.handle(book).await;
    let answer = w.answer();
    assert!(matches!(answer, Answered::Ok(_)), "{answer:?}");
    w.hosted().crash();
    let handled = w.projecting.iter().map(|p| locked(&p.handed).len());
    let answered = (w.policies.iter()).map(|def| locked(&def.script).sources.len());
    let done = handled.chain(answered).sum::<usize>();
    assert_eq!(done, 0, "nothing was done after it");
}
