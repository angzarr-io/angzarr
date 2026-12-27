//! application.feature: a target in another process, reached over the
//! connection or the command bus that the platform supplies (C-2101, C-2102), the same business logic wherever it runs (C-2103)
//! and a component in trouble beside others (C-2104), on an App. The
//! other processes are Apps beside it ([`crate::tests::processes`],
//! [`crate::tests::buses`]).

use std::time::Duration;

use angzarr_embedded::angzarr_ports::ListStreams as _;
use angzarr_embedded::coded_diagnostic::{Arg, Diagnostic as _, Report};
use angzarr_embedded::v1::Uuid;
use angzarr_embedded::Input;
use angzarr_embedded_host::HostError;
use cucumber::codegen::Regex;

use crate::tests::answer::{status, Answered};
use crate::tests::apps::{of_order, sends};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{recorded, rejection, Business, Delivered, Rule};
use crate::tests::command_buses::takes_from_a_bus;
use crate::tests::hosted::{until, until_passing, UnderWay};
use crate::tests::policy::{bare, internal, locked, Arm, Reaction};
use crate::tests::processes::{OpenedBy, Process, Reached};
use crate::tests::projecting::{inline_named, run_inline, Pace, Projecting};
use crate::tests::refusals::events_of;
use crate::tests::server::NatsServer;
use crate::tests::world::{package, Coordinator, Waits};
use angzarr_embedded_host::angzarr_embedded_host_config::{stamped, HostConfig};

/// A call under way: its stream's name in the scenario, and its answer.
pub(crate) struct Call {
    to: &'static str,
    call: UnderWay,
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an application whose parts are an aggregate and a projector, both named "(\w+)"$"#,
        |w, c| {
            w.aggregate(c.text(0));
            let mut registry = w.registry();
            let second = Projecting::new(c.text(0), &[c.text(0)]).register(&mut registry);
            w.apps.refused = second.err().map(|refused| Report::of(&refused));
            done()
        },
    ),
    given(
        r#"^an application whose parts are a policy "(\w+)" that follows "(\w+)", which is neither here nor reached by a connection it was handed$"#,
        |w, c| {
            w.policy(c.text(0), c.text(1), "order");
            w.absent.insert(c.arg(1));
            done()
        },
    ),
    given(
        r#"^an application whose parts are a projector "(\w+)", which its platform sets to be suspended once 0 streams have stopped it$"#,
        |w, c| {
            run_inline(w, c.text(0), "order");
            // The builder's own setting takes no 0.
            let settings = stamped("retry:\n  suspend_after: 0\n");
            let refused = HostConfig::from_yaml(&settings, "the platform's settings");
            w.apps.refused = Some(Report::of(&refused.expect_err("refused")));
            done()
        },
    ),
    then(
        r"^the start fails, and the platform is told which setting is wrong, and that the number is at least 1$",
        |w, _| {
            let refused = w.apps.refused.as_ref().expect("the start fails");
            let said = format!("{refused:?}");
            assert!(said.contains("retry.suspend_after"), "{said}");
            assert!(said.contains("u32-from-1"), "{said}");
            done()
        },
    ),
    when(r"^its platform starts it$", |w, _| {
        if w.apps.refused.is_none() {
            let HostError::Register { cause } = w.refused_start() else {
                panic!("refused for its parts");
            };
            w.apps.refused = Some(cause);
        }
        done()
    }),
    then(
        r#"^the start fails, and the platform is told (\w+), naming "(\w+)"(?: and the aggregate "(\w+)")?$"#,
        |w, c| {
            let refused = w.apps.refused.as_ref().expect("the start fails");
            assert_eq!(refused.code(), c.text(0));
            let args = refused.args();
            let named = |name| {
                (args.iter()).find_map(|(arg, value)| match value {
                    Arg::Str(value) if *arg == name => Some(value.as_str()),
                    _ => None,
                })
            };
            match c.text(2) {
                "" => assert_eq!(named("refused"), Some(c.text(1))),
                aggregate => {
                    assert_eq!(named("component"), Some(c.text(1)));
                    assert_eq!(named("aggregate"), Some(aggregate));
                }
            }
            done()
        },
    ),
    then(
        r"^no call is answered, no event is handed to a handler, and nothing is written to a store$",
        |w, _| {
            assert_eq!(w.handled.len(), 0);
            assert!(w
                .policies
                .iter()
                .all(|def| locked(&def.script).sources.is_empty()));
            let streams = w.hosted().outside(|store| store.list_streams(None));
            assert_eq!(streams.expect("read").len(), 0);
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" of this process, answering (\w+) with a (\w+) (command|fact) for "([\w-]+)" "([\w-]+)"$"#,
        |w, c| {
            let arm = match c.text(3) {
                "fact" => Arm::Fact,
                _ => Arm::Command,
            };
            let output = sends(c.text(1), c.text(4), (arm, c.text(2)), c.text(5));
            sends_elsewhere(w, c.text(0), c.text(4), vec![output]);
            done()
        },
    ),
    given(
        r#"^another process holds "([\w-]+)" "([\w-]+)", and messages reach it over <command path>, by a way that the platform supplies and that (this process opened|the other process opened, which itself listens on no address)$"#,
        |w, c| {
            w.holds_for("command path", "gRPC");
            let opened = match c.text(2).starts_with("this") {
                true => OpenedBy::This,
                false => OpenedBy::Other,
            };
            held_elsewhere(w, c.text(0), &[c.text(1)], opened);
            done()
        },
    ),
    given(
        r#"^another process holds "([\w-]+)" "([\w-]+)", and messages reach it over <command path>, by a way that the platform supplies and that both joined: the "[\w-]+" command bus, neither listening on an address$"#,
        |w, c| {
            w.holds_for("command path", "NATS");
            takes_from_a_bus(w, NatsServer::start(), &w.cover(c.text(0), c.text(1)));
            done()
        },
    ),
    then(
        r#"^"([\w-]+)" "([\w-]+)" records what it decided on that message, once$"#,
        |w, c| {
            recorded_elsewhere(w, 0, c.text(0), c.text(1));
            done()
        },
    ),
    then(
        r#"^the position of "(\w+)" on order "([\w-]+)" passes the OrderPlaced event$"#,
        |w, c| {
            assert_eq!(w.position(c.text(0), &w.cover("order", c.text(1))), 1);
            done()
        },
    ),
    then(
        r"^neither process opened another connection for it$",
        |w, _| {
            match &w.apps.bus {
                Some(bus) => assert_eq!(bus.connected(), [1, 1]),
                None => w.apps.processes[0].has_one_connection(),
            }
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" that answers (\w+) with a (\w+) command for "([\w-]+)" "([\w-]+)" and one for "[\w-]+" "([\w-]+)"$"#,
        |w, c| {
            let command = (Arm::Command, c.text(2));
            let to = |root| sends(c.text(1), c.text(3), command, root);
            let outputs = vec![to(c.text(4)), to(c.text(5))];
            sends_elsewhere(w, c.text(0), c.text(3), outputs);
            done()
        },
    ),
    given(
        r#"^one process holds "([\w-]+)" "([\w-]+)" and another "[\w-]+" "([\w-]+)", each reached over <command path>, by a connection that it opened to this process$"#,
        |w, c| {
            w.holds_for("command path", "gRPC");
            held_elsewhere(w, c.text(0), &[c.text(1), c.text(2)], OpenedBy::Other);
            done()
        },
    ),
    given(
        r"^the platform says for each stream which connection leads to it$",
        |w, _| {
            assert!(w.apps.reached.is_some());
            done()
        },
    ),
    then(
        r#"^"([\w-]+)" "([\w-]+)" and "[\w-]+" "([\w-]+)" each record their own reservation, once, each in the process that holds it$"#,
        |w, c| {
            for (at, root) in [c.text(1), c.text(2)].into_iter().enumerate() {
                recorded_elsewhere(w, at, c.text(0), root);
                w.apps.processes[at].has_one_connection();
            }
            done()
        },
    ),
    given(
        r#"^the business logic of an "order" aggregate, a policy "OrderToInventory" and an "inventory" aggregate, the same in every row$"#,
        |w, _| {
            the_same_logic(w);
            done()
        },
    ),
    given(
        r"^the platform runs it <logic runs>, with <event bus> and a store that is SQLite$",
        |w, _| {
            w.holds_for("logic runs", "in the application's own process");
            w.holds_for("event bus", "the in-process bus");
            w.started();
            done()
        },
    ),
    when(
        r#"^a client sends order "order-1" a CreateOrder command, an AddItem command that it refuses, and a RecordShipmentDispatch fact$"#,
        |w, _| Box::pin(async move { the_same_messages(w).await }),
    ),
    then(
        r"^the client is answered accepted, refused, and accepted$",
        |w, _| {
            let answers = w.answers();
            let [Answered::Ok(_), Answered::Refused(_), Answered::Ok(_)] = &answers[..] else {
                panic!("accepted, refused, accepted: {answers:?}");
            };
            done()
        },
    ),
    then(
        r#"^order "order-1" holds the OrderCreated and ShipmentDispatched events, and "inventory" what the policy's command for OrderCreated led to$"#,
        |w, _| {
            let order = w.cover("order", "order-1");
            assert_eq!(events_of(w, &order), ["OrderCreated", "ShipmentDispatched"]);
            let inventory = w.cover("inventory", "inv-7");
            assert_eq!(events_of(w, &inventory), [recorded("ReserveStock")]);
            done()
        },
    ),
    // Every row is held to one reference, and so to every other row: what the
    // kernel over a store in memory, the tier's other way to run a scenario,
    // gives the same logic for the same messages. One row is to be run so far:
    // the others are parked.
    then(
        r"^each piece of business logic was given the same requests as in every other row$",
        |w, _| {
            Box::pin(async move {
                let mut reference = Coordinator::new();
                let now = w.now();
                reference.clock = Some(now);
                reference.waits = std::sync::Arc::new(Waits::at(now));
                the_same_logic(&mut reference);
                the_same_messages(&mut reference).await;
                assert_eq!(given_to_each(w), given_to_each(&mut reference));
            })
        },
    ),
    given(
        r#"^aggregates "order" and "payment", and projectors "OrderSummary" and "OrderAudit" of "order", their coordinators all in one process$"#,
        |w, _| {
            for aggregate in ["order", "payment"] {
                w.business(aggregate).sent("RecordNoted");
            }
            for projector in ["OrderSummary", "OrderAudit"] {
                run_inline(w, projector, "order");
            }
            done()
        },
    ),
    given(
        r#"^"(\w+)" (hangs|fails INTERNAL) on every event of order "([\w-]+)"$"#,
        |w, c| {
            let stream = w.cover("order", c.text(2));
            let projector = inline_named(w, c.text(0)).expect("a projector").clone();
            match c.text(1) {
                "hangs" => {
                    projector.paced(Some(stream), Pace::hangs());
                    w.hosted().settles = false;
                }
                _ => {
                    let bug = internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
                    projector.sticks_on(&stream, Some(bug));
                }
            }
            done()
        },
    ),
    given(
        r#"^the business logic of "([\w-]+)" hangs on every command for order "([\w-]+)"$"#,
        |w, c| {
            let root = w.cover("order", c.text(1)).root.expect("a root");
            w.apps.hangs = Some(w.business(c.text(0)).hangs_on(vec![root]));
            done()
        },
    ),
    when(
        r#"^orders "order-1" and "order-2" and payment "pay-1" are each sent a command$"#,
        |w, _| {
            for (aggregate, to) in [
                ("order", "order-1"),
                ("order", "order-2"),
                ("payment", "pay-1"),
            ] {
                sent(w, aggregate, to);
            }
            done()
        },
    ),
    given(
        r#"^the business logic of "order", running <logic runs>, has hung on a command for each of the orders "([\w-]+)", "([\w-]+)" and "([\w-]+)", past the time that the platform allows$"#,
        |w, c| {
            w.holds_for("logic runs", "in the application's own process");
            let orders = [c.text(0), c.text(1), c.text(2)].map(|to| w.cover("order", to));
            let roots = orders
                .iter()
                .map(|order| order.root.clone().expect("a root"));
            let hold = w.business("order").hangs_on(roots.collect());
            for (at, order) in orders.iter().enumerate() {
                let command = w.command(order, "AddItem");
                w.hung(command.into(), (&hold, at + 1));
            }
            w.apps.hangs = Some(hold);
            done()
        },
    ),
    when(
        r#"^a client sends each of these three orders two more AddItem commands, and order "([\w-]+)" one$"#,
        |w, c| {
            Box::pin(async move {
                let hung: Vec<_> = w.handled.iter().map(|(input, _)| input.clone()).collect();
                for input in hung.iter().chain(&hung) {
                    let cover = input.cover().expect("a cover").clone();
                    let again = w.command(&cover, "AddItem");
                    w.handle(again).await;
                }
                let cover = w.cover("order", c.text(0));
                let other = w.command(&cover, "AddItem");
                w.handle(other).await;
            })
        },
    ),
    then(r#"^order "([\w-]+)" accepts its command$"#, |w, c| {
        let (input, _) = w.handled.last().expect("a command");
        assert_eq!(input.cover(), Some(&w.cover("order", c.text(0))));
        assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
        done()
    }),
    then(
        r"^the other six are each answered UNAVAILABLE with reason ANGZARR_REASON_HANDLER_UNAVAILABLE, which tells the client that sending the same again may help, and business logic is not given them$",
        |w, _| {
            for (_, answer) in &w.handled[3..9] {
                let answer = Answered::of(answer);
                assert_eq!(answer.status(), Some(status("UNAVAILABLE")), "{answer:?}");
                let reason = Some("ANGZARR_REASON_HANDLER_UNAVAILABLE");
                assert_eq!(answer.reason(), reason, "{answer:?}");
            }
            // The three that hang, and the other order's.
            assert_eq!(w.business("order").delivered().len(), 4);
            done()
        },
    ),
    then(
        r"^three of the threads that the platform gave are taken by calls that hang, and no more$",
        |w, _| {
            assert_eq!(w.apps.hangs.as_ref().expect("they hang").blocked(), 3);
            w.hosted().running().has_running(3);
            done()
        },
    ),
    when(
        r"^these three calls have ended, and the client sends the six commands again$",
        |w, _| {
            Box::pin(async move {
                let hold = w.apps.hangs.take().expect("they hang");
                w.hosted().running().lets_go(&hold);
                let six = w.handled[3..9].iter().map(|(input, _)| input.clone());
                for input in six.collect::<Vec<_>>() {
                    w.handle(input).await;
                }
            })
        },
    ),
    then(
        r"^each is accepted, and no thread is still taken$",
        |w, _| {
            let answers = w.answers();
            assert_eq!(answers.len(), 16);
            for answer in &answers[10..] {
                assert_eq!(answer.delivery(), Some("APPLIED"), "{answer:?}");
            }
            w.hosted().running().has_running(0);
            done()
        },
    ),
    // C-2306
    given(
        r#"^aggregates "(\w+)" and "(\w+)", whose business logic runs <logic runs> and answers a command after (\d+ \w+)$"#,
        |w, c| {
            w.holds_for("logic runs", "in the application's own process");
            takes_its_time(w, &[c.text(0), c.text(1)], c.text(2));
            done()
        },
    ),
    given(
        r#"^the platform allows business logic 2 seconds, and for "(\w+)" <its own limit>$"#,
        |w, c| {
            let own = span(&w.row["its own limit"]);
            w.hosted().logic_within = Some(Duration::from_secs(2));
            w.hosted().component_within = Some((c.arg(0), own));
            done()
        },
    ),
    when(
        r#"^a client sends order "([\w-]+)" a command, and another client sends payment "([\w-]+)" one$"#,
        |w, c| {
            answered_after(w, ("order", c.text(0)), Duration::from_secs(2));
            let passes = span(&w.row["answer"]).expect("when it is answered");
            answered_after(w, ("payment", c.text(1)), passes);
            done()
        },
    ),
    then(
        r"^the first client is answered, once 2 seconds have passed, UNAVAILABLE with reason ANGZARR_REASON_HANDLER_UNAVAILABLE$",
        |w, _| {
            answered(&w.answers()[0], "UNAVAILABLE");
            done()
        },
    ),
    // C-2306, C-2307
    then(
        r"^the (?:client is answered (accepted), after .+|second client is answered (.+))$",
        |w, c| {
            answered(&w.answer(), &[c.text(0), c.text(1)].concat());
            done()
        },
    ),
    // C-2307
    given(
        r#"^an aggregate "(\w+)", whose business logic answers a command after (\d+ \w+), and a platform that says nothing of how long that may take$"#,
        |w, c| {
            takes_its_time(w, &[c.text(0)], c.text(1));
            done()
        },
    ),
    when(r#"^a client sends order "([\w-]+)" a command$"#, |w, c| {
        let passes = span(&w.row["answer"]).expect("when it is answered");
        answered_after(w, ("order", c.text(0)), passes);
        done()
    }),
    // C-2308
    given(
        r#"^a policy "(\w+)" that answers (\w+) with a (\w+) command for "([\w-]+)", whose coordinator runs in another process and is reached over <command path>$"#,
        |w, c| {
            let output = sends(c.text(1), c.text(3), (Arm::Command, c.text(2)), "inv-7");
            sends_elsewhere(w, c.text(0), c.text(3), vec![output]);
            match &*w.row["command path"] {
                "NATS" => {
                    takes_from_a_bus(w, NatsServer::start(), &w.cover(c.text(3), "inv-7"));
                }
                _ => {
                    w.holds_for("command path", "gRPC");
                    held_elsewhere(w, c.text(3), &["inv-7"], OpenedBy::This);
                }
            }
            done()
        },
    ),
    given(
        r"^the platform (says nothing of|sets at 5 seconds) how long that coordinator may take, and the coordinator does not answer$",
        |w, c| {
            if let Some(limit) = span(c.text(0)) {
                w.hosted().elsewhere_within = Some(limit);
            }
            let away = w.elsewhere(0).business("inventory");
            away.every(|answer| answer.stall = true);
            // The policy waits for an answer until time passes.
            w.hosted().settles = false;
            done()
        },
    ),
    then(
        r"^the command is given up once (\d+ \w+) have passed, and is sent again under the same id, as after any failure that may pass$",
        |w, c| {
            let limit = span(c.text(0)).expect("a limit");
            until("the command is sent", || sent_elsewhere(w).len() == 1);
            w.hosted().clock.advance_ending(limit);
            until("it is sent again", || sent_elsewhere(w).len() == 2);
            let ids = sent_elsewhere(w);
            assert!(ids[0].is_some());
            assert_eq!(ids[0], ids[1]);
            done()
        },
    ),
    then(r"^<held up>$", |w, _| {
        match w.resolve("<held up>").as_str() {
            r#""OrderSummary" projects nothing of order "order-1""# => {
                let handed = inline_named(w, "OrderSummary")
                    .expect("a projector")
                    .handed
                    .clone();
                until("it is handed the event", || {
                    !of_order(w, "order-1", &handed).is_empty()
                });
                nothing_projected(w);
            }
            r#"whoever sent the command for order "order-1" is told to try again"# => {
                told_to_try_again(w);
            }
            other => panic!("who is held up: {other}"),
        }
        done()
    }),
    then(r"^meanwhile <goes on>$", |w, _| {
        let accepted: &[&str] = match w.resolve("<goes on>").starts_with("all three") {
            true => &["order-1", "order-2", "pay-1"],
            false => &["order-2", "pay-1"],
        };
        for call in std::mem::take(&mut w.apps.calls) {
            if accepted.contains(&call.to) {
                let answer = w.started().block_on("the call", call.call);
                let answer = Answered::of(&answer.expect("the call ends"));
                assert_eq!(
                    answer.delivery(),
                    Some("APPLIED"),
                    "{}: {answer:?}",
                    call.to
                );
            }
        }
        projected(w, "OrderSummary", "order-2");
        projected(w, "OrderAudit", "order-2");
        if accepted.contains(&"order-1") {
            projected(w, "OrderAudit", "order-1");
            nothing_projected(w);
        }
        if let Some(hold) = w.apps.hangs.take() {
            w.hosted().running().lets_go(&hold);
        }
        done()
    }),
];

/// The policy `name` of orders answers with `outputs` for `aggregate`, which no
/// component of the App is of.
pub(crate) fn sends_elsewhere(
    w: &mut Coordinator,
    name: &str,
    aggregate: &str,
    outputs: Vec<Reaction>,
) {
    let policy = w.policy(name, "order", aggregate);
    locked(&policy).reactions = outputs;
    w.absent.insert(aggregate.to_string());
}

/// Each of `roots` of `aggregate` is held by a process of its own, which takes
/// what the App's policy sends, over a connection opened by `opened`.
fn held_elsewhere(w: &mut Coordinator, aggregate: &str, roots: &[&str], opened: OpenedBy) {
    let takes = (&["ReserveStock"][..], &["RecordStockHoldRequest"][..]);
    for root in roots {
        let stream = w.cover(aggregate, root);
        let process = Process::holding(w, &stream, takes, opened);
        w.apps.processes.push(process);
    }
    w.apps.reached = Some(Reached::over(aggregate, &w.apps.processes));
}

/// The `at`th process was given one message, of `root`'s, and its store holds
/// what it decided on it and nothing of any other stream; the App's holds
/// nothing of the aggregate.
pub(crate) fn recorded_elsewhere(w: &mut Coordinator, at: usize, aggregate: &str, root: &str) {
    let stream = w.cover(aggregate, root);
    assert_eq!(w.store_covers(aggregate), []);
    let theirs = w.elsewhere(at);
    let given = theirs.business(aggregate).delivered();
    let [given] = &given[..] else {
        panic!("one message: {given:?}");
    };
    let decided = recorded(&bare(&given.payload().expect("a payload"))).to_string();
    assert_eq!(events_of(theirs, &stream), [decided]);
    assert_eq!(theirs.store_covers(aggregate), [stream]);
}

/// The business logic of C-2103, whatever runs it.
fn the_same_logic(w: &mut Coordinator) {
    let order = w.business("order");
    order.sent("CreateOrder");
    order.declare_fact("RecordShipmentDispatch");
    order.declare_emits("RecordShipmentDispatch", &["ShipmentDispatched"]);
    order.nth(3, |answer| {
        answer.events = Some(vec!["ShipmentDispatched".to_string()]);
    });
    order.rule(Rule {
        input: "AddItem".to_string(),
        once: None,
        refusal: rejection(&package("order"), "OrderClosed"),
    });
    let policy = w.policy("OrderToInventory", "order", "inventory");
    let reserve = (Arm::Command, "ReserveStock");
    locked(&policy).reactions = vec![sends("OrderCreated", "inventory", reserve, "inv-7")];
}

/// The client's three messages, one after another.
async fn the_same_messages(w: &mut Coordinator) {
    let order = w.cover("order", "order-1");
    let create = w.command(&order, "CreateOrder");
    let add = w.command(&order, "AddItem");
    let dispatch = w.fact(&order, "RecordShipmentDispatch", "dispatch-1");
    w.handle(create).await;
    w.handle(add).await;
    w.handle(dispatch).await;
}

/// Every request that each aggregate's business logic and the policy's were
/// given, in order.
fn given_to_each(
    w: &mut Coordinator,
) -> (
    Vec<Delivered>,
    Vec<Delivered>,
    Vec<angzarr_embedded::v1::EventBook>,
) {
    let policy = w.policy("OrderToInventory", "order", "inventory");
    let sources = locked(&policy).sources.clone();
    (
        w.business("order").delivered(),
        w.business("inventory").delivered(),
        sources,
    )
}

/// A command for `aggregate` `to`, sent, its answer not awaited.
fn sent(w: &mut Coordinator, aggregate: &str, to: &'static str) {
    let cover = w.cover(aggregate, to);
    let book = w.command(&cover, "RecordNoted");
    let call = w.begun(Input::Command(book));
    w.apps.calls.push(Call { to, call });
}

/// `projector` projects the event of order `order`.
fn projected(w: &Coordinator, projector: &str, order: &str) {
    let projector = inline_named(w, projector).expect("a projector");
    until("the event is projected", || {
        of_order(w, order, &projector.projected) == ["Noted"]
    });
}

/// "OrderSummary" projected nothing of the order it is in trouble on.
fn nothing_projected(w: &Coordinator) {
    let projector = inline_named(w, "OrderSummary").expect("a projector");
    let projected = of_order(w, "order-1", &projector.projected);
    assert_eq!(projected, Vec::<String>::new());
}

/// The command for order "order-1", whose business logic hangs, is answered that
/// it may be sent again, once the others have been answered and handled, and more
/// time has passed.
fn told_to_try_again(w: &mut Coordinator) {
    let calls = std::mem::take(&mut w.apps.calls);
    let (hung, others): (Vec<_>, Vec<_>) = calls.into_iter().partition(|c| c.to == "order-1");
    until("the others are answered", || {
        others.iter().all(|call| call.call.is_finished())
    });
    w.apps.calls = others;
    w.settled();
    let [hung] = <[Call; 1]>::try_from(hung).ok().expect("one call to it");
    let clock = std::sync::Arc::clone(&w.hosted().clock);
    until_passing(&clock, "its sender is answered", || hung.call.is_finished());
    let answer = w.hosted().running().block_on("the call", hung.call);
    let answer = Answered::of(&answer.expect("the call ends"));
    assert_eq!(answer.status(), Some(status("UNAVAILABLE")), "{answer:?}");
}

/// How long `words` say, if they do: "3 seconds", "10 minutes".
fn span(words: &str) -> Option<Duration> {
    let said = Regex::new(r"(\d+) (second|minute)s").expect("a pattern");
    let said = said.captures(words)?;
    let many: u64 = said[1].parse().expect("a number");
    let unit = if &said[2] == "minute" { 60 } else { 1 };
    Some(Duration::from_secs(many * unit))
}

/// The business logic of each of `aggregates` answers after what `takes` says.
fn takes_its_time(w: &mut Coordinator, aggregates: &[&str], takes: &str) {
    let takes = span(takes).expect("how long it takes");
    let clock = std::sync::Arc::clone(&w.hosted().clock);
    for aggregate in aggregates {
        let business = w.business(aggregate);
        business.sent("RecordNoted");
        business.takes(&clock, takes);
    }
}

/// A command to `aggregate` `to`, answered once `passes` has passed.
fn answered_after(w: &mut Coordinator, (aggregate, to): (&str, &str), passes: Duration) {
    let cover = w.cover(aggregate, to);
    let command = Input::from(w.command(&cover, "RecordNoted"));
    let business = w.business(aggregate);
    let earlier = business.begun();
    let call = w.begun(command.clone());
    until("the time of the call counts", || counts(&business, earlier));
    w.hosted().clock.advance(passes);
    let answer = w.hosted().running().block_on("the call", call);
    w.handled.push((command, answer.expect("the call ends")));
}

/// Whether the time of the call that `business` is asked next, once `earlier` were
/// begun, counts by now. Its logic says so itself: what sleeps on the clock may be
/// left of a call that was given up.
fn counts(business: &Business, earlier: usize) -> bool {
    business.begun() > earlier
}

/// `answer` is what `words` say, whatever they say of the time.
fn answered(answer: &Answered, words: &str) {
    if words.starts_with("accepted") {
        return assert_eq!(answer.delivery(), Some("APPLIED"), "{answer:?}");
    }
    assert!(words.starts_with("UNAVAILABLE"), "{words}");
    assert_eq!(answer.status(), Some(status("UNAVAILABLE")), "{answer:?}");
    let reason = Some("ANGZARR_REASON_HANDLER_UNAVAILABLE");
    assert_eq!(answer.reason(), reason, "{answer:?}");
}

/// The id of each command that the other process was given.
fn sent_elsewhere(w: &mut Coordinator) -> Vec<Option<Uuid>> {
    let given = w.elsewhere(0).business("inventory").delivered();
    let id = |one: &Delivered| match one.input() {
        Some(Input::Command(book)) => book.page.and_then(|page| page.command_id),
        other => panic!("a command: {other:?}"),
    };
    given.iter().map(id).collect()
}

/// Why: a call that was given up while a thread worked on it sleeps on for a moment
/// after its answer is out. Were its sleep taken for the next call's, the time would
/// pass before that call's began to count, which then never ended, in a run now and
/// then. Here the first call is held in that moment.
#[test]
fn what_an_earlier_call_still_sleeps_is_not_taken_for_the_next_ones() {
    let (short, long) = (Duration::from_secs(2), Duration::from_secs(600));
    let mut w = Coordinator::on_an_app();
    takes_its_time(&mut w, &["order", "payment"], "10 minutes");
    w.hosted().logic_within = Some(short);
    w.hosted().component_within = Some(("payment".into(), None));
    let hold = w.business("order").hangs_on(Vec::new());
    answered_after(&mut w, ("order", "order-1"), short);
    answered(&w.answer(), "UNAVAILABLE");
    hold.blocks(1);
    let clock = std::sync::Arc::clone(&w.hosted().clock);
    assert_eq!(clock.wakes().first(), Some(&long), "it sleeps on");
    let payment = w.business("payment");
    assert!(!counts(&payment, 0), "nobody asked it yet");
    answered_after(&mut w, ("payment", "pay-1"), long);
    answered(&w.answer(), "accepted");
    hold.let_go();
}
