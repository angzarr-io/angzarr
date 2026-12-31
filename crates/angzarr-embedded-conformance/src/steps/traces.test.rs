//! The traces that a scenario's platform has shown to an operator (tracing.feature), and
//! what is measured of how long the work took (MANAGE-MEASURE-002, C-2411): the kernel
//! under a subscriber as an application installs it, its steps read back as a tracing
//! system is sent them.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::metrics::Measure;
use angzarr_embedded::angzarr_ports::trace::{
    AGGREGATE, ATTEMPT, CAUSE_ID, CORRELATION_ID, ERROR_TYPE, HANDLER, MESSAGE_ID, MESSAGE_TYPE,
    OUTCOME, ROOT, SEQUENCE,
};
use angzarr_embedded::testing::Fault;
use angzarr_embedded::v1::{CommandBook, Uuid};
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use tracing::{Instrument as _, Span};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::rejection;
use crate::tests::catch_up::asks_stream;
use crate::tests::dead_letter_queue::puts_back;
use crate::tests::hosted::{until, until_passing};
use crate::tests::how_it_stands::{runs, unavailable, RESERVE, UNHANDLED};
use crate::tests::on_tasks::starts_by_commits;
use crate::tests::policies::reaction;
use crate::tests::policy::{internal, locked, Root};
use crate::tests::projecting::run_inline;
use crate::tests::scheduler::{given_once, hour, placed_under, RECORD_ALARM};
use crate::tests::suspension::{resumes, suspended_by, suspends_after};
use crate::tests::traced::{Step, Traced};
use crate::tests::world::{package, root, Coordinator};

const ORDER: &str = "order-1";
const STOCK: &str = "inv-7";
const PLACED: &str = "OrderPlaced";
const TO_INVENTORY: &str = "OrderToInventory";
const LEVELS: &str = "StockLevels";
const SCHEDULER: &str = "scheduler";
const HOUR: Duration = Duration::from_secs(60 * 60);
const REFUSED: &str = "OrderRefused";

/// What the operator of the scenario's platform is shown.
pub(crate) struct Shown {
    pub(crate) traced: Traced,
    /// The client's own request, or the operator's: its step.
    client: Span,
    /// What the operator found, of all that he is shown.
    found: Vec<Step>,
}

impl Shown {
    /// What another program of the platform shows its operator: the same traces, and no
    /// request of its own.
    pub(crate) fn by_another_program(&self) -> Box<Shown> {
        Box::new(Shown {
            traced: self.traced.clone(),
            client: Span::none(),
            found: Vec::new(),
        })
    }
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // The Background
    given(
        r#"^an "order" aggregate that answers PlaceOrder with OrderPlaced, and a policy "OrderToInventory" that follows it and answers OrderPlaced with a ReserveStock command for "inventory" "inv-7"$"#,
        |w, _| {
            runs(w, "policy", TO_INVENTORY);
            answers(w, TO_INVENTORY);
            done()
        },
    ),
    given(
        r#"^an "inventory" aggregate that answers ReserveStock with StockReserved, and a projector "StockLevels" that follows it$"#,
        |w, _| {
            let records = Some(vec!["StockReserved".to_string()]);
            (w.business("inventory")).every(|answer| answer.events = records);
            run_inline(w, LEVELS, "inventory");
            done()
        },
    ),
    given(
        r"^a platform that has its traces shown to an operator$",
        |w, _| {
            shows(w);
            done()
        },
    ),
    // C-2400
    given(
        r#"^"inventory" and "StockLevels" run in the same program as "order", and messages reach "inventory" over <command path>$"#,
        |w, _| {
            assert_eq!(w.row["command path"], "in process");
            done()
        },
    ),
    when(
        r#"^a client that traces its own request sends order "order-1" a PlaceOrder command$"#,
        |w, _| Box::pin(async move { by_the_client(w).await }),
    ),
    then(
        r"^the client's trace holds, each under the one before it:$",
        |w, c| {
            let table = c.step.table.as_ref().expect("a table of steps");
            let mut under = None;
            for row in &table.rows[1..] {
                let step = the(w, &row[0]);
                assert!(under.is_none() || step.under == under, "{row:?}: {step:?}");
                under = Some(step.id);
            }
            assert_eq!(table.rows.len(), 7);
            done()
        },
    ),
    then(r"^no other trace holds any of these$", |w, _| {
        let client = the(w, "the client's own request").trace;
        assert!(steps(w).iter().all(|step| step.trace == client));
        done()
    }),
    // C-2401
    given(
        r#"^the (projector|policy|reactor) "(\w+)" of aggregate "order", running <handler runs>, is fed over <event bus>, and is behind on nothing$"#,
        |w, c| {
            runs(w, c.text(0), c.text(1));
            let (at, bus) = (w.row["handler runs"].clone(), w.row["event bus"].clone());
            w.configured_as(&at, &bus);
            done()
        },
    ),
    when(
        r#"^a command records OrderPlaced on order "order-1"$"#,
        |w, _| Box::pin(async move { by_the_client(w).await }),
    ),
    then(
        r#"^the command's trace holds OrderPlaced at the (?:projector|policy|reactor) "(\w+)", under the command$"#,
        |w, c| {
            placed_under_the_command(w, c.text(0));
            done()
        },
    ),
    // C-2402
    given(
        r#"^the business logic of "order", running <logic runs>, traces a step "price the basket" of its own$"#,
        |w, _| {
            assert_eq!(w.row["logic runs"], "in the application's own process");
            w.business("order").every(|answer| answer.traces = true);
            done()
        },
    ),
    when(
        r#"^order "order-1" is sent a PlaceOrder command$"#,
        |w, _| Box::pin(async move { places(w, None).await }),
    ),
    then(
        r#"^the command's trace holds "price the basket", under the business logic's step$"#,
        |w, _| {
            let own = one(w, "price the basket", &[]);
            let logic = one(w, "decide", &[(AGGREGATE, "order")]);
            assert_eq!((own.trace, own.under), (logic.trace, Some(logic.id)));
            done()
        },
    ),
    // C-2403
    when(
        r#"^order "order-1" is sent a PlaceOrder command over <command path> that brings no trace$"#,
        |w, _| {
            assert_eq!(w.row["command path"], "in process");
            Box::pin(async move { places(w, None).await })
        },
    ),
    then(
        r"^a new trace begins with it, and holds what follows from it$",
        |w, _| {
            let command = the(w, "the PlaceOrder command at \"order-1\"");
            assert_eq!(command.under, None);
            assert_eq!(
                the(w, "StockReserved at \"StockLevels\"").trace,
                command.trace
            );
            done()
        },
    ),
    // C-2404
    given(
        r#"^a command under correlation "([\w-]+)" recorded OrderPlaced on order "order-1", which "OrderToInventory" has not handled, since (its program crashed right after OrderPlaced was recorded|it failed on OrderPlaced for good, which left a dead letter|it was not part of the application yet|it answered UNAVAILABLE to every try, which left a dead letter)$"#,
        |w, c| Box::pin(async move { not_handled(w, c.text(0), c.text(1)).await }),
    ),
    given(r"^<since then>$", |w, _| {
        // Each comes to this: the policy runs, and handles what it is given.
        locked(&w.policies[0].script).fails = None;
        done()
    }),
    when(r"^that hour has passed$", |w, _| {
        let clock = Arc::clone(&w.hosted().clock);
        clock.advance(HOUR);
        // Time goes on: the hour may have passed just before the wait for it began.
        until_passing(
            &clock,
            "the dead letter was put back, and that is told",
            || {
                let handled = [(HANDLER, TO_INVENTORY), (OUTCOME, "handled")];
                w.letters().is_empty()
                    && !named(w, "operator", &[]).is_empty()
                    && !named(w, "event", &handled).is_empty()
            },
        );
        done()
    }),
    when(r"^its program starts again$", |w, _| {
        Box::pin(async move { w.restarted().await })
    }),
    when(
        r#"^a command under another correlation records OrderConfirmed on order "order-1"$"#,
        |w, _| Box::pin(async move { confirms(w).await }),
    ),
    when(r"^an operator puts the dead letter back$", |w, _| {
        Box::pin(async move {
            let request = client_of(w);
            let which = Which::Handler(TO_INVENTORY.to_string());
            puts_back(w, Some(which)).instrument(request).await;
        })
    }),
    when(
        r#"^an operator has it brought up to date on order "order-1"$"#,
        |w, _| {
            Box::pin(async move {
                let request = client_of(w);
                let asked = asks_stream(w, TO_INVENTORY.to_string(), ORDER.to_string());
                asked.instrument(request).await;
            })
        },
    ),
    then(
        r#"^OrderPlaced at "OrderToInventory", and the ReserveStock command that it sends, stand in <the trace>$"#,
        |w, _| {
            let cause = match &*w.row["the trace"] {
                "the trace of the command that recorded OrderConfirmed" => the_later(w),
                "a new trace" if &*w.row["cause"] == "its program starts again" => {
                    let event = placed_at_the_policy(w);
                    assert_eq!((event.under, event.links.len()), (None, 0));
                    event
                }
                "a new trace" => {
                    let putting_back = one(w, "operator", &[]);
                    assert_eq!((putting_back.under, putting_back.links.len()), (None, 0));
                    putting_back
                }
                _ => the(w, "the client's own request"),
            };
            let event = placed_at_the_policy(w);
            let sent = the(w, "the ReserveStock command sent");
            assert_eq!((event.trace, sent.trace), (cause.trace, cause.trace));
            assert_eq!(sent.under, Some(event.id));
            done()
        },
    ),
    then(
        r#"^both show correlation "([\w-]+)", as does the trace of the command that recorded OrderPlaced$"#,
        |w, c| {
            let correlation = root(c.text(0)).to_string();
            let command = the(w, "the PlaceOrder command at \"order-1\"");
            let event = placed_at_the_policy(w);
            assert_ne!(command.trace, event.trace);
            for step in [command, event, the(w, "the ReserveStock command sent")] {
                assert_eq!(step.field(CORRELATION_ID), correlation, "{step:?}");
            }
            done()
        },
    ),
    // C-2405
    given(
        r#"^the alarm "pay" of order "order-1" was set in a trace, under correlation "([\w-]+)", for 10:15$"#,
        |w, c| {
            Box::pin(async move {
                w.absent.insert(SCHEDULER.to_string());
                w.hosted().scheduled = true;
                w.hosted().says(hour("10:00"));
                let policy = w.policy("OrderAlarms", "order", SCHEDULER);
                locked(&policy).sends = Some(vec!["ArmAlarm".to_string()]);
                let order = w.business("order");
                order.declare_fact(RECORD_ALARM);
                order.sent("RecordOrderPlaced");
                placed_under(w, ORDER, c.text(0)).await;
            })
        },
    ),
    then(
        r#"^a new trace begins, which holds the RecordAlarm fact at order "order-1" and what follows from it$"#,
        |w, _| {
            given_once(w, ORDER, "pay", "10:15");
            until("the order's step has ended", || {
                !named(w, "fact", &[(AGGREGATE, "order")]).is_empty()
            });
            let first = the_alarm(w);
            assert_eq!((first.under, first.links.len()), (None, 0));
            assert_ne!(
                first.trace,
                one(w, "command", &[(AGGREGATE, "order")]).trace
            );
            assert_eq!(first.trace, one(w, "fact", &[(AGGREGATE, "order")]).trace);
            done()
        },
    ),
    then(r#"^both traces show correlation "([\w-]+)"$"#, |w, c| {
        let correlation = root(c.text(0)).to_string();
        let set = one(w, "command", &[(AGGREGATE, "order")]);
        for step in [set, the_alarm(w)] {
            assert_eq!(step.field(CORRELATION_ID), correlation);
        }
        done()
    }),
    // C-2412
    given(
        r#"^a client's PlaceOrder command for order "order-1" under correlation "([\w-]+)" recorded OrderPlaced, in the client's trace$"#,
        |w, c| {
            Box::pin(async move {
                let request = client_of(w);
                let why = "it was not part of the application yet";
                not_handled(w, c.text(0), why).instrument(request).await;
            })
        },
    ),
    given(
        r#"^"OrderToInventory" missed OrderPlaced, and handled it in the trace of a later command under another correlation, which showed the gap$"#,
        |w, _| {
            Box::pin(async move {
                confirms(w).await;
                assert_eq!(placed_at_the_policy(w).trace, the_later(w).trace);
            })
        },
    ),
    given(
        r#"^its ReserveStock command was recorded by "inv-7", and "StockLevels" handled that in the same later trace$"#,
        |w, _| {
            let handled = the(w, "StockReserved at \"StockLevels\"");
            assert_eq!(handled.trace, the_later(w).trace);
            done()
        },
    ),
    when(
        r#"^the operator searches all traces for correlation "([\w-]+)"$"#,
        |w, c| {
            let correlation = root(c.text(0)).to_string();
            finds(w, |step| step.field(CORRELATION_ID) == correlation);
            done()
        },
    ),
    then(
        r#"^he finds PlaceOrder at "order-1", OrderPlaced at "OrderToInventory", ReserveStock at "inv-7" and StockReserved at "StockLevels"$"#,
        |w, _| {
            for step in [
                the(w, "the PlaceOrder command at \"order-1\""),
                placed_at_the_policy(w),
                the(w, "the ReserveStock command at \"inv-7\""),
                the(w, "StockReserved at \"StockLevels\""),
            ] {
                assert!(shown(w).found.contains(&step), "{step:?}");
            }
            done()
        },
    ),
    then(
        r"^of the later trace he finds no step that is of the later command alone$",
        |w, _| {
            let of_it = the_later(w).field(CORRELATION_ID).to_string();
            let later = steps(w).into_iter();
            let later: Vec<_> = later
                .filter(|step| step.field(CORRELATION_ID) == of_it)
                .collect();
            assert!(
                later.len() >= 4,
                "the command, its history, its logic, its write"
            );
            let found = &shown(w).found;
            assert!(later.iter().all(|step| !found.contains(step)));
            done()
        },
    ),
    // C-2413
    given(
        r#"^order "order-1" was sent a PlaceOrder command with id "([\w-]+)", which recorded OrderPlaced at sequence 0, and "OrderToInventory" handled it$"#,
        |w, c| Box::pin(async move { places(w, Some(root(c.text(0)))).await }),
    ),
    when(
        r"^the operator searches all traces for <what he knows>$",
        |w, _| {
            let (order, named) = (root(ORDER).to_string(), w.row["what he knows"].clone());
            let id = the(w, "the PlaceOrder command at \"order-1\"");
            let id = id.field(MESSAGE_ID).to_string();
            finds(w, |step| {
                let is = |field: &str, value: &str| step.field(field) == value;
                match &*named {
                    "that root and sequence 0" => is(ROOT, &order) && is(SEQUENCE, "0"),
                    "the type OrderPlaced" => is(MESSAGE_TYPE, &typed("order", PLACED)),
                    "the command's id" => is(MESSAGE_ID, &id) || is(CAUSE_ID, &id),
                    "the handler \"OrderToInventory\"" => is(HANDLER, TO_INVENTORY),
                    _ => is(AGGREGATE, "order") && is(ROOT, &order),
                }
            });
            done()
        },
    ),
    then(r"^he finds, among others, <the steps>$", |w, _| {
        let steps = &w.row["the steps"];
        let every = [
            ("the command,", "command", "order"),
            ("the loading of its history", "load", "order"),
            ("its business logic", "decide", "order"),
            ("the write", "write", "order"),
            ("the event at", "event", "order"),
            ("the command that it sent", "send", "inventory"),
        ];
        let named = every.iter().filter(|(text, _, _)| steps.contains(text));
        let named: Vec<_> = named.collect();
        assert!(!named.is_empty(), "{steps}");
        for (text, name, aggregate) in named {
            let is = |step: &&Step| step.name == *name && step.field(AGGREGATE) == *aggregate;
            let found = shown(w).found.iter().filter(is).count();
            assert_eq!(found, 1, "{text}: {:?}", shown(w).found);
        }
        done()
    }),
    // C-2407
    given(r"^<what was slow or went wrong>$", |w, _| {
        let what = w.row["what was slow or went wrong"].clone();
        goes_wrong(w, &what);
        done()
    }),
    then(r"^<the step> shows <how it ended>$", |w, _| {
        let command = the(w, "the PlaceOrder command at \"order-1\"");
        match &*w.row["how it ended"] {
            "that it was refused, and the refusal's type" => {
                let refused = [OUTCOME, ERROR_TYPE].map(|field| command.field(field));
                assert_eq!(refused, ["refused", &typed("order", REFUSED)]);
            }
            "that it failed, and the code of the failure" => {
                let failed = [OUTCOME, ERROR_TYPE].map(|field| command.field(field));
                assert_eq!(failed, ["failed", UNHANDLED]);
            }
            "which run each was, and that the first was overtaken" => overtaken(w, &command),
            "which try each was, and that the first two failed" => tried_thrice(w, &command),
            "the verdict, and how the act ended" => judged_and_acted(w, "ShipmentBooker"),
            other => panic!("no such end: {other}"),
        }
        done()
    }),
    // C-2410
    given(
        r"^<the work> takes (\d) seconds?, and (is accepted|is refused|it is handled|it fails)$",
        |w, c| {
            let works = Some((Arc::clone(&w.waits), seconds(c.arg(0))));
            match c.text(1) {
                "it is handled" => locked(&w.policies[0].script).works = works,
                "it fails" => {
                    let mut script = locked(&w.policies[0].script);
                    (script.works, script.fails) = (works, Some(internal(UNHANDLED)));
                }
                ends => {
                    if ends == "is refused" {
                        turns_down(w, false);
                    }
                    w.business("order").every(|answer| answer.works = works);
                }
            }
            done()
        },
    ),
    when(
        r#"^order "order-1" is sent a PlaceOrder command, and the measures are read$"#,
        |w, _| Box::pin(async move { places(w, None).await }),
    ),
    then(
        r"^they hold one (?:duration of a command|duration of an event) of (\d) seconds?, under <told apart by>$",
        |w, c| {
            let (took, by) = (seconds(c.arg(0)), w.row["told apart by"].clone());
            let outcome = by.rsplit(' ').next().unwrap_or_default().to_string();
            let measures = w.metrics.measures().into_iter();
            let (taken, expected): (Vec<_>, _) = match &*w.row["measured"] {
                "duration of a command" => {
                    let taken = measures.filter(
                        |one| matches!(one, Measure::MessageTook { aggregate, .. } if aggregate == "order"),
                    );
                    let message = Measure::MessageTook {
                        aggregate: "order".to_string(),
                        message_type: typed("order", "PlaceOrder"),
                        outcome,
                        why: None,
                        took,
                    };
                    (taken.collect(), message)
                }
                _ => {
                    let taken = measures.filter(
                        |one| matches!(one, Measure::EventTook { handler, .. } if handler == TO_INVENTORY),
                    );
                    let handler = TO_INVENTORY.to_string();
                    let why = (outcome == "failed").then(|| UNHANDLED.to_string());
                    let target = (outcome == "handled").then(|| "inventory".to_string());
                    let event = Measure::EventTook {
                        handler,
                        target,
                        outcome,
                        why,
                        took,
                    };
                    (taken.collect(), event)
                }
            };
            assert_eq!(taken, [expected]);
            done()
        },
    ),
    then(r"^no root, id or correlation is in them$", |w, _| {
        let measured = format!("{:?}", w.metrics.measures());
        let command = the(w, "the PlaceOrder command at \"order-1\"");
        for field in [ROOT, MESSAGE_ID, CORRELATION_ID] {
            assert!(!command.field(field).is_empty(), "{field}");
            assert!(
                !measured.contains(command.field(field)),
                "{field}: {measured}"
            );
        }
        done()
    }),
    // C-2411
    given(
        r#"^angzarr suspended the projector "(\w+)", and <since then>$"#,
        |w, c| {
            Box::pin(async move {
                run_inline(w, "OrderTotals", "order");
                suspends_after(w, 1);
                suspended_by(w, c.text(0), 1).await;
                if w.row["since then"] == "an operator has resumed it" {
                    resumes(w, c.text(0)).await;
                }
            })
        },
    ),
    // By an application started since, for which no event comes. What was read last is told,
    // and has the next read made: so they are read until it is so.
    when(r"^the measures are read$", |w, _| {
        starts_by_commits(w);
        done()
    }),
    then(
        r#"^they say that "(\w+)" is (suspended|not suspended), and that "(\w+)" is not suspended$"#,
        |w, c| {
            let last = |name: &str| {
                let measured = w.metrics.measures().into_iter().rev();
                let mut of = measured.filter_map(|one| match one {
                    Measure::Suspended { handler, suspended } if handler == name => Some(suspended),
                    _ => None,
                });
                of.next()
            };
            until("they say so", || {
                w.metrics.waits();
                let told = (last(c.text(0)), last(c.text(2)));
                told == (Some(c.text(1) == "suspended"), Some(false))
            });
            done()
        },
    ),
];

fn seconds(many: u64) -> Duration {
    Duration::from_secs(many)
}

/// The full name of `aggregate`'s type `name`.
fn typed(aggregate: &str, name: &str) -> String {
    let package = package(aggregate);
    format!("{}{name}", package.trim_start_matches('/'))
}

/// The scenario's platform shows its operator the traces.
fn shows(w: &mut Coordinator) {
    // The scenarios run one after another.
    let traced = Traced::installed();
    let dispatch = traced.dispatch();
    let client = tracing::dispatcher::with_default(&dispatch, || tracing::info_span!("client"));
    w.traced = Some(Box::new(Shown {
        traced,
        client,
        found: Vec::new(),
    }));
}

/// The policy `name` answers OrderPlaced with a ReserveStock command for "inv-7".
fn answers(w: &mut Coordinator, name: &str) {
    let policy = w.policies.iter().find(|def| def.name == name);
    let sent = reaction(PLACED, "inventory", RESERVE, Root::Named(STOCK.to_string()));
    locked(&policy.expect("the policy").script)
        .reactions
        .push(sent);
}

/// The one step of the order's OrderPlaced at `handler` stands under the command, in its
/// trace.
fn placed_under_the_command(w: &mut Coordinator, handler: &str) {
    if w.apps.apart.is_some() {
        // A step ends after its handler's position is saved.
        w.apart().world.quiet();
    }
    let [event] = &events_at(w, handler)[..] else {
        panic!("one event: {:?}", steps(w));
    };
    let command = the(w, "the PlaceOrder command at \"order-1\"");
    let stands = (event.trace, event.under);
    assert_eq!(stands, (command.trace, Some(command.id)));
    assert_eq!(event.field(MESSAGE_TYPE), typed("order", PLACED));
}

/// C-2401, whose rows name no RabbitMQ: the projector in another program than the order,
/// fed over it.
#[cfg(feature = "rabbitmq")]
pub(crate) fn in_one_trace_over_rabbitmq() {
    let mut w = Coordinator::on_an_app();
    shows(&mut w);
    runs(&mut w, "projector", "OrderSummary");
    w.configured_as("in another process", "RabbitMQ");
    crate::tests::block_on(by_the_client(&mut w));
    placed_under_the_command(&mut w, "OrderSummary");
}

/// What was slow or went wrong in the scenario's row.
fn goes_wrong(w: &mut Coordinator, what: &str) {
    match what {
        r#"the business logic of "order" refuses the command"# => turns_down(w, false),
        r#"the business logic of "order" fails INTERNAL"# => turns_down(w, true),
        "another write overtakes the command once" => w.faults = vec![Fault::Conflict],
        r#""OrderToInventory" answers UNAVAILABLE twice, and then handles it"# => {
            let away = || unavailable(UNHANDLED);
            locked(&w.policies[0].script).fails_first = vec![away(), away()];
        }
        r#"the reactor "ShipmentBooker" says that OrderPlaced is to be acted on"# => {
            runs(w, "reactor", "ShipmentBooker");
        }
        other => panic!("nothing makes this so: {other}"),
    }
}

/// `command`'s business logic ran twice, the first run overtaken.
fn overtaken(w: &Coordinator, command: &Step) {
    let of = |name, field| -> Vec<String> {
        let of = named(w, name, &[(AGGREGATE, "order")]).into_iter();
        of.inspect(|step| assert_eq!(step.under, Some(command.id)))
            .map(|step| step.field(field).to_string())
            .collect()
    };
    assert_eq!(of("decide", ATTEMPT), ["1", "2"]);
    assert_eq!(of("write", OUTCOME), ["overtaken", "written"]);
}

/// The policy's third try, under `command`, was the one that handled its event.
fn tried_thrice(w: &Coordinator, command: &Step) {
    let tries = events_at(w, TO_INVENTORY);
    assert!(tries.iter().all(|step| step.under == Some(command.id)));
    let told = (tries.iter()).map(|step| (step.field(ATTEMPT), step.field(OUTCOME)));
    let told: Vec<_> = told.collect();
    assert_eq!(told, [("1", "failed"), ("2", "failed"), ("3", "handled")]);
}

/// `reactor` was asked for its verdict, and acted.
fn judged_and_acted(w: &Coordinator, reactor: &str) {
    let [event] = &events_at(w, reactor)[..] else {
        panic!("one event: {:?}", steps(w));
    };
    for (name, ended) in [("verdict", "deliver"), ("act", "done")] {
        let step = one(w, name, &[(HANDLER, reactor)]);
        assert_eq!((step.under, step.field(OUTCOME)), (Some(event.id), ended));
    }
}

/// The step that the alarm's trace begins with: the scheduler told that it is due.
#[track_caller]
fn the_alarm(w: &Coordinator) -> Step {
    one(w, "fact", &[(AGGREGATE, SCHEDULER)])
}

fn shown(w: &Coordinator) -> &Shown {
    w.traced.as_deref().expect("traces are shown")
}

/// Every step that ended, the client's own once it has nothing more to ask.
fn steps(w: &Coordinator) -> Vec<Step> {
    shown(w).traced.steps()
}

/// The step of the client's request, or the operator's, which ends with what it is
/// around.
fn client_of(w: &mut Coordinator) -> Span {
    let shown = w.traced.as_mut().expect("traces are shown");
    std::mem::replace(&mut shown.client, Span::none())
}

/// The steps named `name` whose fields are as `with` says.
fn named(w: &Coordinator, name: &str, with: &[(&str, &str)]) -> Vec<Step> {
    let steps = shown(w).traced.named(name).into_iter();
    let is = |step: &Step| (with.iter()).all(|(field, value)| step.field(field) == *value);
    steps.filter(is).collect()
}

#[track_caller]
fn one(w: &Coordinator, name: &str, with: &[(&str, &str)]) -> Step {
    let mut found = named(w, name, with);
    assert_eq!(found.len(), 1, "one {name} with {with:?}: {:?}", steps(w));
    found.remove(0)
}

fn events_at(w: &Coordinator, handler: &str) -> Vec<Step> {
    named(w, "event", &[(HANDLER, handler)])
}

/// OrderPlaced at the policy, where it was handled.
#[track_caller]
fn placed_at_the_policy(w: &Coordinator) -> Step {
    let kind = typed("order", PLACED);
    let with = [
        (HANDLER, TO_INVENTORY),
        (MESSAGE_TYPE, &*kind),
        (OUTCOME, "handled"),
    ];
    one(w, "event", &with)
}

/// The step that the scenario calls `text`.
#[track_caller]
fn the(w: &Coordinator, text: &str) -> Step {
    let (order, stock) = (root(ORDER).to_string(), root(STOCK).to_string());
    let (place, reserve) = (typed("order", "PlaceOrder"), typed("inventory", RESERVE));
    let reserve = [(ROOT, &*stock), (MESSAGE_TYPE, &*reserve)];
    match text {
        "the client's own request" => one(w, "client", &[]),
        "the PlaceOrder command at \"order-1\"" => {
            one(w, "command", &[(ROOT, &order), (MESSAGE_TYPE, &place)])
        }
        "OrderPlaced at \"OrderToInventory\"" => placed_at_the_policy(w),
        "the ReserveStock command sent" => one(w, "send", &reserve),
        "the ReserveStock command at \"inv-7\"" => one(w, "command", &reserve),
        "StockReserved at \"StockLevels\"" => one(w, "event", &[(HANDLER, LEVELS)]),
        other => panic!("no such step: {other}"),
    }
}

/// The step of the command that recorded OrderConfirmed.
fn the_later(w: &Coordinator) -> Step {
    let kind = typed("order", "ConfirmOrder");
    one(w, "command", &[(MESSAGE_TYPE, &kind)])
}

/// The operator is shown every step that is `so`.
fn finds(w: &mut Coordinator, so: impl Fn(&Step) -> bool) {
    let found = steps(w).into_iter().filter(so).collect();
    w.traced.as_mut().expect("traces are shown").found = found;
}

/// Order "order-1" answers `command` with `event`: the command, edited as `edit` says.
fn command(
    w: &mut Coordinator,
    (command, event): (&str, &str),
    edit: impl Fn(&mut CommandBook),
) -> CommandBook {
    let events = Some(vec![event.to_string()]);
    w.business("order").every(|answer| answer.events = events);
    let order = w.cover("order", ORDER);
    let mut book = w.command(&order, command);
    edit(&mut book);
    book
}

/// [`command`], sent.
async fn sends(w: &mut Coordinator, named: (&str, &str), edit: impl Fn(&mut CommandBook)) {
    let book = command(w, named, edit);
    w.handle(book).await;
}

/// PlaceOrder sent to "order-1", under the command id `id`, if one is named.
async fn places(w: &mut Coordinator, id: Option<Uuid>) {
    let named = |book: &mut CommandBook| {
        if let (Some(page), Some(id)) = (book.page.as_mut(), &id) {
            page.command_id = Some(id.clone());
        }
    };
    sends(w, ("PlaceOrder", PLACED), named).await;
}

/// PlaceOrder sent to "order-1" by a client in a step of its own.
async fn by_the_client(w: &mut Coordinator) {
    let client = client_of(w);
    places(w, None).instrument(client).await;
}

/// A command under a correlation of its own records OrderConfirmed.
async fn confirms(w: &mut Coordinator) {
    let own = |_: &mut CommandBook| {};
    sends(w, ("ConfirmOrder", "OrderConfirmed"), own).await;
}

/// OrderPlaced recorded on "order-1" under `correlation`, and the policy has not
/// handled it, for `why`.
async fn not_handled(w: &mut Coordinator, correlation: &str, why: &str) {
    let away_for_now = why.starts_with("it answered UNAVAILABLE");
    if away_for_now {
        w.hosted().put_back_after = Some(HOUR);
    }
    let fails = away_for_now || why.starts_with("it failed");
    let away = match why.starts_with("it was not part") {
        true => std::mem::take(&mut w.policies),
        false => Vec::new(),
    };
    if fails {
        let why = match away_for_now {
            true => unavailable(UNHANDLED),
            false => internal(UNHANDLED),
        };
        locked(&w.policies[0].script).fails = Some(why);
    }
    let under = |book: &mut CommandBook| {
        if let Some(page) = &mut book.page {
            page.correlation_id = Some(root(correlation));
        }
    };
    let book = command(w, ("PlaceOrder", PLACED), under);
    match why.starts_with("its program crashed") {
        true => w.handle_and_end(book).await,
        false => w.handle(book).await,
    }
    w.policies.extend(away);
    assert_eq!(w.position(TO_INVENTORY, &w.cover("order", ORDER)), 0);
    assert_eq!(w.letters().len(), usize::from(fails));
}

/// The business logic of the order refuses what it is sent, or fails on it.
fn turns_down(w: &mut Coordinator, fails: bool) {
    let refusal = match fails {
        true => internal(UNHANDLED).into(),
        false => rejection(&package("order"), REFUSED),
    };
    let order = w.business("order");
    order.declare_refusal("PlaceOrder", REFUSED);
    order.every(|answer| answer.refuse = Some(refusal));
}
