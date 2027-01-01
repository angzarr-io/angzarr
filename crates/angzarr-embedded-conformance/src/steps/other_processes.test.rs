//! application.feature: what a target in another process answers, its connection
//! dropped, and a slow command beside another (C-2300, C-2301, C-2303), over gRPC
//! ([`crate::tests::processes`]).

use std::sync::Arc;

use angzarr_coordinator::{Allowlist, BodyKind};
use angzarr_embedded::v1::{Cover, DeliveryOutcome};
use angzarr_embedded::{Any, Input};
use angzarr_embedded_host::App;
use tonic::transport::Channel;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

use crate::tests::answer::Answered;
use crate::tests::application::{recorded_elsewhere, sends_elsewhere, Call};
use crate::tests::apps::{records_each, sends};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::Refusal;
use crate::tests::failed_messages::{goes_on_by_itself, outlasts_its_target, waits};
use crate::tests::hosted::{until, until_passing, Store, SAFETY_NET, TEN_SECONDS};
use crate::tests::policy::{locked, payload, Arm, Translation};
use crate::tests::processes::{Line, Process, Reached};
use crate::tests::refusals::events_of;
use crate::tests::world::Coordinator;

/// The command that these scenarios send.
const RESERVE: &str = "ReserveStock";

/// The event that compensates a refused reservation in the order.
const SHORTAGE: &str = "StockShortage";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2300
    given(
        r#"^a policy "(\w+)" that answers (\w+) with a (\w+) command for "([\w-]+)" "([\w-]+)", which another process holds and which is reached over <command path>$"#,
        |w, c| {
            w.holds_for("command path", "gRPC");
            let reserve = sends(c.text(1), c.text(3), (Arm::Command, c.text(2)), c.text(4));
            sends_elsewhere(w, c.text(0), c.text(3), vec![reserve]);
            let order = w.business("order");
            let shortage = format!("Record{SHORTAGE}");
            order.declare_fact(&shortage);
            let policy = &w.policies.last().expect("the policy").script;
            locked(policy).also_sends = vec![("order".to_string(), shortage)];
            reached_elsewhere(w, &[w.cover(c.text(3), c.text(4))]);
            done()
        },
    ),
    given(
        r#"^"inventory" "[\w-]+" refuses it with OutOfStock$"#,
        |w, _| {
            let refusal = Refusal::Typed(out_of_stock());
            let inventory = w.elsewhere(0).business("inventory");
            inventory.every(|answer| answer.refuse = Some(refusal));
            let policy = &w.policies.last().expect("the policy").script;
            let compensation = Translation::Fact(format!("Record{SHORTAGE}"));
            locked(policy).translation = Some(compensation);
            done()
        },
    ),
    then(
        r#"^the refusal callback of "\w+" is handed the whole refusal, and its compensation is recorded in order "([\w-]+)"$"#,
        |w, c| {
            let policy = &w.policies.last().expect("the policy").script;
            let refusals = locked(policy).refusals.clone();
            let [handed] = &refusals[..] else {
                panic!("one refusal: {refusals:?}");
            };
            assert_eq!(handed.refusal, Some(out_of_stock()));
            let order = w.cover("order", c.text(0));
            assert_eq!(events_of(w, &order), ["OrderPlaced", SHORTAGE]);
            done()
        },
    ),
    given(
        r#"^the process that holds "[\w-]+" "[\w-]+" does not run$"#,
        |w, _| {
            let target = &mut w.apps.processes[0];
            let stopping = target.stopping(TEN_SECONDS);
            target.stops(stopping);
            outlasts_its_target(w);
            done()
        },
    ),
    then(
        r#"^the event waits, with an alert and no dead letter, and once that process runs "([\w-]+)" records it once$"#,
        |w, c| {
            let clock = Arc::clone(&w.hosted().clock);
            until_passing(&clock, "an alert", || !w.alerts().is_empty());
            waits(w);
            w.apps.processes[0].starts();
            goes_on_by_itself(w);
            passes(w, true);
            recorded_elsewhere(w, 0, "inventory", c.text(0));
            done()
        },
    ),
    given(
        r#"^"inventory" "[\w-]+" records it, and its answer is lost$"#,
        |w, _| {
            w.apps.processes[0].line.loses_the_next_answers();
            // However long, the policy waits for the answer until the connection drops.
            outlasts_its_target(w);
            done()
        },
    ),
    then(
        r#"^it is sent again under the same id, answered as a repeat, recorded once, and the position of "\w+" passes the event$"#,
        |w, _| {
            let stock = w.cover("inventory", "inv-7");
            until("it is recorded", || {
                events_of(w.elsewhere(0), &stock) == [RESERVE]
            });
            assert_eq!(answers(w), [], "no answer arrives");
            w.apps.processes[0].line.drops();
            goes_on_by_itself(w);
            assert_eq!(answers(w), [DeliveryOutcome::Duplicate]);
            assert_eq!(w.apps.processes[0].line.made(), 2, "lost, and made again");
            // Told apart by its id: its logic was given it once.
            recorded_elsewhere(w, 0, "inventory", "inv-7");
            passes(w, true);
            done()
        },
    ),
    // C-2301
    given(
        r"^two processes that send each other commands over <command path>, and whose connections dropped and can be made again$",
        |w, _| {
            w.holds_for("command path", "gRPC");
            let dropped = send_each_other(w);
            dropped.lines.iter().for_each(Line::drops);
            w.apps.dropped = Some(dropped);
            done()
        },
    ),
    when(
        r"^each process records an event whose policy sends the other a command$",
        |w, _| {
            Box::pin(async move {
                records_each(w, &[("order-1", "RecordOrderPlaced")]).await;
                let other = w.elsewhere(0);
                let counted = other.cover("inventory", "inv-7");
                other.record(&counted, "StockCounted", None).await;
            })
        },
    ),
    then(
        r"^each command is recorded once by its target, and neither process was started again$",
        |w, _| {
            let order = w.cover("order", "order-1");
            let stock = w.cover("inventory", "inv-7");
            assert_eq!(events_of(w, &order), ["OrderPlaced", FLAG]);
            let theirs = events_of(w.elsewhere(0), &stock);
            assert_eq!(theirs, [RESERVE, "StockCounted"]);
            let Dropped { apps, lines } = w.apps.dropped.take().expect("dropped");
            assert!(Arc::ptr_eq(&apps[0], &w.started().app));
            assert!(Arc::ptr_eq(&apps[1], &w.elsewhere(0).started().app));
            assert_eq!(lines.map(|line| line.made()), [2, 2], "once, and once more");
            done()
        },
    ),
    // C-2303
    given(
        r#"^the business code of "([\w-]+)" has not answered a ReserveStock command for "([\w-]+)", sent to its process over <command path>$"#,
        |w, c| {
            w.holds_for("command path", "gRPC");
            let streams = ["inv-7", "inv-8"].map(|root| w.cover(c.text(0), root));
            w.absent.insert(c.arg(0));
            reached_elsewhere(w, &streams);
            let root = w.cover(c.text(0), c.text(1)).root.expect("a root");
            let hold = w.elsewhere(0).business(c.text(0)).hangs_on(vec![root]);
            sent(w, "inv-7");
            hold.blocks(1);
            w.apps.hangs = Some(hold);
            done()
        },
    ),
    when(
        r#"^a ReserveStock command for "[\w-]+" "inv-8" is sent over the same connection$"#,
        |w, _| {
            sent(w, "inv-8");
            done()
        },
    ),
    then(
        r#"^"([\w-]+)" records it, and its sender is answered, while the first still waits$"#,
        |w, c| {
            recorded(w);
            let stream = w.cover("inventory", c.text(0));
            assert_eq!(events_of(w.elsewhere(0), &stream), [RESERVE]);
            assert!(!w.apps.calls[0].call.is_finished());
            w.apps.hangs.take().expect("it hangs").let_go();
            recorded(w);
            assert_eq!(w.apps.processes[0].line.made(), 1, "one connection");
            done()
        },
    ),
];

/// Two processes, and the connections between them.
pub(crate) struct Dropped {
    /// The App of each, as it ran then.
    apps: [Arc<App<Arc<Store>>>; 2],
    /// The way to each.
    lines: [Line; 2],
}

/// The command that the inventory's process sends an order (C-2301).
const FLAG: &str = "FlagOrder";

/// The inventory's refusal, with something in it to lose.
fn out_of_stock() -> Any {
    Any {
        value: b"none before spring".to_vec().into(),
        ..payload("inventory", "OutOfStock")
    }
}

/// Another process, which runs, holds `streams` of the inventory, and takes what these
/// scenarios send. This one reaches it over one connection.
pub(crate) fn reached_elsewhere(w: &mut Coordinator, streams: &[Cover]) {
    let mut process = Process::away(w, streams, RESERVE);
    let inventory = process.world.business("inventory");
    inventory.declare_refusal(RESERVE, "OutOfStock");
    process.starts();
    w.apps.processes.push(process);
    w.apps.reached = Some(Reached::over("inventory", &w.apps.processes));
}

/// How this process reaches the other.
fn reached(w: &Coordinator) -> &Reached {
    w.apps.reached.as_ref().expect("another process")
}

/// What the other process answered to each message that it recorded, where that arrived.
pub(crate) fn answers(w: &Coordinator) -> Vec<DeliveryOutcome> {
    reached(w).answers()
}

/// Each of two processes has a policy that sends the other's aggregate a
/// command, and each is connected to the other.
fn send_each_other(w: &mut Coordinator) -> Dropped {
    let reserve = sends("OrderPlaced", "inventory", (Arm::Command, RESERVE), "inv-7");
    sends_elsewhere(w, "OrderToInventory", "inventory", vec![reserve]);
    let order = w.business("order");
    order.sent(FLAG);
    order.sent("RecordOrderPlaced");
    let flags = order.type_url(FLAG);

    let (stream, stock) = (w.cover("order", "order-1"), w.cover("inventory", "inv-7"));
    let mut process = Process::away(w, &[stock], RESERVE);
    let (here, there) = (Line::default(), process.line.clone());
    let to_there = process.channel.clone();
    let other = &mut process.world;
    let to_here = other.hosted().block_outside(async { here.channel() });
    let policy = other.policy("InventoryToOrder", "inventory", "order");
    let flag = (Arm::Command, FLAG);
    locked(&policy).reactions = vec![sends("StockCounted", "order", flag, "order-1")];
    other.absent.insert("order".to_string());
    other.business("inventory").sent("RecordStockCounted");
    other.apps.reached = Some(Reached::along(other, to_here.clone(), &stream));
    process.starts();

    w.apps.processes.push(process);
    w.apps.reached = Some(Reached::over("inventory", &w.apps.processes));
    let allowed = Allowlist::none().send(BodyKind::Command, flags);
    w.apps.served = Some(w.served_on(&here, allowed));
    let connected = async { tokio::join!(answers_over(to_here), answers_over(to_there)) };
    w.hosted().block_outside(connected);
    let theirs = Arc::clone(&w.elsewhere(0).started().app);
    Dropped {
        apps: [Arc::clone(&w.started().app), theirs],
        lines: [here, there],
    }
}

/// Whoever `channel` leads to answers over it, so it is connected.
async fn answers_over(channel: Channel) {
    let service = String::new();
    let mut client = HealthClient::new(channel);
    let asked = client.check(HealthCheckRequest { service });
    let answered = tokio::time::timeout(SAFETY_NET, asked).await;
    answered.expect("it answers").expect("it is served");
}

/// A reservation for the inventory's `root` sent, its answer not awaited.
fn sent(w: &mut Coordinator, root: &'static str) {
    let stream = w.cover("inventory", root);
    let book = w.command(&stream, RESERVE);
    let call = w.begun(Input::Command(book));
    w.apps.calls.push(Call { to: root, call });
}

/// The command sent last is answered as recorded.
fn recorded(w: &mut Coordinator) {
    let last = w.apps.calls.pop().expect("a command was sent");
    let answer = w.started().block_on("the call", last.call);
    let answer = Answered::of(&answer.expect("the call ends"));
    assert_eq!(
        answer.delivery(),
        Some("APPLIED"),
        "{}: {answer:?}",
        last.to
    );
}

/// Whether the policy is past the order's event: then nothing is on the DLQ.
#[track_caller]
fn passes(w: &Coordinator, past: bool) {
    let policy = &w.policies.last().expect("the policy").name;
    let position = w.position(policy, &w.cover("order", "order-1"));
    assert_eq!(position, u64::from(past));
    assert_eq!(w.letters().is_empty(), past, "{:?}", w.letters());
}
