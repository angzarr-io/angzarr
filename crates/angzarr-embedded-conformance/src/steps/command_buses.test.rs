//! application.feature: a target in another process that takes its messages from
//! a command bus (C-2300 to C-2304), over a real nats-server
//! ([`crate::tests::buses`]).

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_proto_transport_distributed::v1::command_result;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::v1::{Cover, DeliveryOutcome};
use angzarr_embedded::Any;

use crate::tests::application::{recorded_elsewhere, sends_elsewhere};
use crate::tests::apps::{records_each, sends};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::buses::{Other, To, LIMIT};
use crate::tests::business::Refusal;
use crate::tests::hosted::{until, SAFETY_NET};
use crate::tests::outcomes::reason_of;
use crate::tests::policy::{locked, payload, Arm, Translation};
use crate::tests::refusals::events_of;
use crate::tests::server::NatsServer;
use crate::tests::world::Coordinator;

/// The command that these scenarios send.
const RESERVE: &str = "ReserveStock";

/// How many events are the reservation where its answer is not to fit: each
/// takes far more than the bytes of its name.
const MANY: usize = LIMIT / 32;

/// The event that compensates a refused reservation in the order.
const SHORTAGE: &str = "StockShortage";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2300
    given(
        r#"^a policy "(\w+)" that answers (\w+) with a (\w+) command for "([\w-]+)" "([\w-]+)", which another process holds and takes from its command bus, <command bus>$"#,
        |w, c| {
            w.holds_for("command bus", "NATS");
            let reserve = sends(c.text(1), c.text(3), (Arm::Command, c.text(2)), c.text(4));
            sends_elsewhere(w, c.text(0), c.text(3), vec![reserve]);
            let order = w.business("order");
            let shortage = format!("Record{SHORTAGE}");
            order.declare_fact(&shortage);
            let policy = &w.policies.last().expect("the policy").script;
            locked(policy).also_sends = vec![("order".to_string(), shortage)];
            let server = NatsServer::set_to(&format!("max_payload: {LIMIT}\n"));
            takes_from_a_bus(w, server, &w.cover(c.text(3), c.text(4)));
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
        r#"^no process listens for "([\w-]+)" "([\w-]+)"$"#,
        |w, _| {
            let stopped = w.other(0).joined.stops();
            ends(w.elsewhere(0), stopped);
            done()
        },
    ),
    then(
        r#"^after three tries the event leaves a dead letter with an alert, and once a process listens and the dead letter is put back, "([\w-]+)" records it once$"#,
        |w, c| {
            let letters = w.letters();
            let [letter] = &letters[..] else {
                panic!("one letter: {letters:?}");
            };
            assert_eq!(letter.failures, 3);
            assert_eq!(w.alerts().len(), 1, "{:?}", w.alerts());
            passes(w, false);
            let stream = w.cover("inventory", c.text(0));
            w.other(0).listens(&stream);
            put_back(w);
            passes(w, true);
            recorded_elsewhere(w, 0, "inventory", c.text(0));
            done()
        },
    ),
    given(
        r#"^"inventory" "[\w-]+" records it, and its answer is lost$"#,
        |w, _| {
            w.other(0).joined.taken().loses_the_next_answer();
            // The policy waits for the answer until time passes.
            w.hosted().settles = false;
            done()
        },
    ),
    then(
        r#"^it is sent again under the same id, answered as a repeat, recorded once, and the position of "\w+" passes the event$"#,
        |w, _| {
            let answers = |w: &mut Coordinator| w.other(0).joined.taken().answers();
            until("it is recorded", || answers(w).len() == 1);
            w.hosted().clock.advance_ending(LIMIT_OF_A_CALL);
            w.hosted().settles = true;
            w.settled();
            let told = [DeliveryOutcome::Applied, DeliveryOutcome::Duplicate];
            assert_eq!(answers(w), told);
            // Told apart by its id: its logic was given it once.
            recorded_elsewhere(w, 0, "inventory", "inv-7");
            passes(w, true);
            done()
        },
    ),
    given(
        r"^the command is larger than the command bus is set to carry$",
        |w, _| {
            let policy = &w.policies.last().expect("the policy").script;
            locked(policy).reactions[0].holding = vec![1; LIMIT];
            done()
        },
    ),
    then(
        r"^it is not sent, and the event leaves a dead letter whose reason names the size and the limit$",
        |w, _| {
            assert_eq!(w.other(0).joined.taken().given(), 0);
            let letters = w.letters();
            let [letter] = &letters[..] else {
                panic!("one letter: {letters:?}");
            };
            let reason = reason_of(letter).expect("a reason");
            assert_eq!(number(reason, "limit"), LIMIT as u64);
            assert!(number(reason, "size") > LIMIT as u64, "{reason:?}");
            passes(w, false);
            done()
        },
    ),
    given(
        r"^the answer to it is larger than the command bus is set to carry$",
        |w, _| {
            let inventory = w.elsewhere(0).business("inventory");
            inventory.every(|answer| answer.events = Some(vec![RESERVE.to_string(); MANY]));
            done()
        },
    ),
    then(
        r#"^"([\w-]+)" holds the reservation, "\w+" is told that it was recorded, and its position passes the event$"#,
        |w, c| {
            let stream = w.cover("inventory", c.text(0));
            assert_eq!(events_of(w.elsewhere(0), &stream).len(), MANY);
            let taken = w.other(0).joined.taken();
            assert_eq!(taken.answers(), [DeliveryOutcome::Applied]);
            assert_eq!(taken.given(), 1, "nothing had it sent again");
            passes(w, true);
            done()
        },
    ),
    // C-2301
    given(
        r"^two processes that send each other commands over command buses on one server, <command bus>, and that server went away and came back$",
        |w, _| {
            w.holds_for("command bus", "NATS");
            send_each_other(w);
            let mut bus = w.apps.bus.take().expect("a command bus");
            bus.server_goes_and_comes_back(w);
            w.apps.bus = Some(bus);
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
            let app = Arc::clone(&w.started().app);
            assert!(w.bus().this.taken().is(&app));
            let app = Arc::clone(&w.elsewhere(0).started().app);
            assert!(w.other(0).joined.taken().is(&app));
            assert_eq!(w.bus().connected(), [2, 2], "once, and once more");
            done()
        },
    ),
    // C-2302
    given(
        r#"^one process takes "([\w-]+)" "([\w-]+)" from the command bus, <command bus>, and another "[\w-]+" "([\w-]+)"$"#,
        |w, c| {
            w.holds_for("command bus", "NATS");
            w.joins_a_bus(NatsServer::start(), c.text(0));
            for (at, root) in [c.text(1), c.text(2)].into_iter().enumerate() {
                let stream = w.cover(c.text(0), root);
                joins(w);
                w.other(at).listens(&stream);
            }
            done()
        },
    ),
    when(r"^a command is sent to each of the two streams$", |w, _| {
        for root in ["inv-7", "inv-8"] {
            sent(w, root);
            recorded(w);
        }
        done()
    }),
    then(
        r"^each is recorded once, in the process that holds the stream, and neither process saw the other's$",
        |w, _| {
            for (at, root) in ["inv-7", "inv-8"].into_iter().enumerate() {
                recorded_elsewhere(w, at, "inventory", root);
                assert_eq!(w.other(at).joined.taken().given(), 1);
            }
            done()
        },
    ),
    // C-2303
    given(
        r#"^the business code of "([\w-]+)" has not answered a ReserveStock command for "([\w-]+)", taken from its command bus, <command bus>$"#,
        |w, c| {
            has_not_answered(w, &w.cover(c.text(0), c.text(1)));
            done()
        },
    ),
    when(
        r#"^a ReserveStock command for "[\w-]+" "([\w-]+)" is sent over the same command bus$"#,
        |w, c| {
            sent(w, c.text(0));
            done()
        },
    ),
    then(
        r#"^"([\w-]+)" records it, and its sender is answered, while the first still waits$"#,
        |w, c| {
            recorded(w);
            let stream = w.cover("inventory", c.text(0));
            assert_eq!(events_of(w.elsewhere(0), &stream), [RESERVE]);
            assert!(!w.apps.sent[0].is_finished());
            w.apps.hangs.take().expect("it hangs").let_go();
            recorded(w);
            done()
        },
    ),
    // C-2304
    given(
        r#"^a process has taken a ReserveStock command for "([\w-]+)" "([\w-]+)" from its command bus, <command bus>, and has not answered it$"#,
        |w, c| {
            has_not_answered(w, &w.cover(c.text(0), c.text(1)));
            done()
        },
    ),
    when(r"^that process is asked to stop$", |w, _| {
        let stopping = w.other(0).joined.stops();
        w.apps.stopping = Some(stopping);
        done()
    }),
    then(
        r#"^it takes no further command from the bus, "([\w-]+)" records the reservation, and the sender is told so before the process ends$"#,
        |w, c| {
            sent(w, c.text(0));
            let turned_away = answered(w).expect_err("no process takes it");
            assert_eq!(turned_away.code, Code::Unavailable, "{turned_away:?}");
            assert_eq!(w.other(0).joined.taken().given(), 1);

            w.apps.hangs.take().expect("it hangs").let_go();
            let stopped = w.apps.stopping.take().expect("it stops");
            ends(w.elsewhere(0), stopped);
            let stop = w.elsewhere(0).hosted().stopping(Duration::from_secs(30));
            let stream = w.cover("inventory", c.text(0));
            assert_eq!(events_of(w.elsewhere(0), &stream), [RESERVE]);
            recorded(w);
            let (ended, ()) = stop.ended(|| ());
            assert!(ended, "the application stops");
            done()
        },
    ),
];

/// How long a coordinator elsewhere is waited for, unless the platform says.
const LIMIT_OF_A_CALL: Duration = Duration::from_secs(30);

/// The command that the inventory's process sends an order (C-2301).
const FLAG: &str = "FlagOrder";

/// The inventory's refusal, with something in it to lose.
fn out_of_stock() -> Any {
    Any {
        value: b"none before spring".to_vec().into(),
        ..payload("inventory", "OutOfStock")
    }
}

/// This process sends what is for `stream`'s aggregate over a command bus on
/// `server`, and another process, which holds `stream`, takes it from there.
pub(crate) fn takes_from_a_bus(w: &mut Coordinator, server: NatsServer, stream: &Cover) {
    w.joins_a_bus(server, &stream.aggregate);
    joins(w);
    w.other(0).listens(stream);
}

/// Another process joined, whose "inventory" takes what these scenarios send,
/// and which does not listen yet.
pub(crate) fn joins(w: &mut Coordinator) {
    let mut world = Box::new(Coordinator::on_an_app());
    let inventory = world.business("inventory");
    inventory.declare_refusal(RESERVE, "OutOfStock");
    inventory.declare_fact("RecordStockHoldRequest");
    w.bus().joins(world);
}

/// Each of two processes has a policy that sends the other's aggregate a
/// command, and takes its own from the command bus.
fn send_each_other(w: &mut Coordinator) {
    let reserve = sends("OrderPlaced", "inventory", (Arm::Command, RESERVE), "inv-7");
    sends_elsewhere(w, "OrderToInventory", "inventory", vec![reserve]);
    let order = w.business("order");
    order.sent(FLAG);
    order.sent("RecordOrderPlaced");
    w.joins_a_bus(NatsServer::start(), "inventory");
    joins(w);

    let Other { world, joined } = w.other(0);
    let flag = (Arm::Command, FLAG);
    let policy = world.policy("InventoryToOrder", "inventory", "order");
    locked(&policy).reactions = vec![sends("StockCounted", "order", flag, "order-1")];
    world.absent.insert("order".to_string());
    world.business("inventory").sent("RecordStockCounted");
    world.apps.sends_over = Some(joined.sends_to(world, "order"));
    let stock = world.cover("inventory", "inv-7");
    joined.listens(world, To::Stream(&stock));

    let order = w.cover("order", "order-1");
    let mut bus = w.apps.bus.take().expect("a command bus");
    bus.this.listens(w, To::Stream(&order));
    w.apps.bus = Some(bus);
}

/// The other process listens for every stream of the inventory, was sent a
/// reservation for `stream`, and its business logic hangs on it.
fn has_not_answered(w: &mut Coordinator, stream: &Cover) {
    w.holds_for("command bus", "NATS");
    w.joins_a_bus(NatsServer::start(), &stream.aggregate);
    joins(w);
    let root = stream.root.clone().expect("a root");
    let Other { world, joined } = w.other(0);
    let hold = world.business(&stream.aggregate).hangs_on(vec![root]);
    joined.listens(world, To::Aggregate(&stream.aggregate));
    let book = w.command(stream, RESERVE);
    sent_book(w, book);
    hold.blocks(1);
    w.apps.hangs = Some(hold);
}

/// A reservation for the inventory's `root` sent, its answer not awaited.
fn sent(w: &mut Coordinator, root: &str) {
    let stream = w.cover("inventory", root);
    let book = w.command(&stream, RESERVE);
    sent_book(w, book);
}

fn sent_book(w: &mut Coordinator, book: angzarr_embedded::v1::CommandBook) {
    let bus = w.apps.bus.take().expect("a command bus");
    let sent = bus.this.sends(w, book);
    w.apps.bus = Some(bus);
    w.apps.sent.push(sent);
}

/// What the command sent last is answered.
fn answered(w: &mut Coordinator) -> Result<command_result::Answer, CodedError> {
    let last = w.apps.sent.pop().expect("a command was sent");
    let answered = ends(w, last)?;
    Ok(answered.answer.expect("an answer"))
}

/// The command sent last is answered as recorded.
fn recorded(w: &mut Coordinator) {
    match answered(w) {
        Ok(command_result::Answer::Accepted(accepted)) => {
            assert_eq!(accepted.delivery(), DeliveryOutcome::Applied);
        }
        other => panic!("recorded: {other:?}"),
    }
}

/// `task`, of the process of `w`, ended.
fn ends<T>(w: &mut Coordinator, task: tokio::task::JoinHandle<T>) -> T {
    let net = async { tokio::time::timeout(SAFETY_NET, task).await };
    let ended = w.hosted().block_outside(net);
    ended.expect("it ends").expect("it does not panic")
}

/// The policy's dead letters put back, and all that leads to.
fn put_back(w: &mut Coordinator) {
    let policy = w.policies.last().expect("the policy").name.clone();
    let app = Arc::clone(&w.started().app);
    let asked = async move {
        let put_back = app.put_back(&(), Some(Which::Handler(policy))).await;
        let mut put_back = put_back.expect("the store answers");
        while let Some(one) = put_back.next().await {
            one.expect("it is put back");
        }
    };
    w.started().block_on("the dead letter is put back", asked);
    w.settled();
}

/// Whether the policy is past the order's event: then nothing is on the DLQ.
#[track_caller]
fn passes(w: &Coordinator, past: bool) {
    let policy = &w.policies.last().expect("the policy").name;
    let position = w.position(policy, &w.cover("order", "order-1"));
    assert_eq!(position, u64::from(past));
    assert_eq!(w.letters().is_empty(), past, "{:?}", w.letters());
}

/// The number that `reason`, or what it was caused by, names `arg`.
fn number(reason: &angzarr_embedded::v1::Diagnostic, arg: &str) -> u64 {
    let args = reason.flat_args();
    let named = args.iter().find(|(name, _)| name.ends_with(arg));
    let (_, value) = named.unwrap_or_else(|| panic!("{arg}: {reason:?}"));
    value.parse().expect("a number")
}
