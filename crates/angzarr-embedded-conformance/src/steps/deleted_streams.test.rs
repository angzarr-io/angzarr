//! What is left of a stream that was deleted, and when its handlers hear of it:
//! at once, or once an operator asks (processed_state.feature,
//! runtime_health.feature).

use angzarr_embedded::angzarr_ports::tombstone;
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::testing::{block_on_ready, mark};
use angzarr_embedded::v1::{command_page, Cover, DeleteStreamRequest, EventRef, Sequence};

use crate::tests::asked_deletes::{asks, deleted_untold, REQUEST};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{recorded, rejection};
use crate::tests::catch_up::catches_up_behind;
use crate::tests::deletes::is_gone;
use crate::tests::ended_streams::ended_untold;
use crate::tests::failed_messages::from_orders;
use crate::tests::handler_failure::handed_to;
use crate::tests::on_tasks::starts_again;
use crate::tests::over::names_each;
use crate::tests::policies::{also_sends, last_policy, of_its_rows_kind, reaction, reacts, Header};
use crate::tests::policy::{bare, internal, locked, Arm, Reaction, Root, Translation};
use crate::tests::processed::{handed, Projected};
use crate::tests::projecting::{inline_named, run_inline, Broken};
use crate::tests::suspension::{is_suspended, resumes, suspended};
use crate::tests::world::{cause_of, root, sref, Coordinator};

/// The command an order's delete is answered with, and the correlation it is
/// deleted under.
const RELEASE: &str = "ReleaseReservation";
/// The fact its refusal is compensated with.
const UNRELEASED: &str = "RecordReservationKept";
const CORRELATION: &str = "0192f3a4-5b6c-7d8e-9f01-0000000000c0";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-0880
    given(
        r#"^order "([\w-]+)" holds events at sequences 0 to (\d+) and a snapshot, and a projector "(\w+)" of aggregate "order" has handled them$"#,
        |w, c| {
            let last: u64 = c.arg(1);
            let order = holds(w, c.text(0), last + 1);
            let state = w.aggregate("order").state_type.clone();
            w.snapshot(&order, last, &state, "1.4.2+build.7");
            projects(w, c.text(2), &order, last + 1);
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" holds no event and no snapshot$"#,
        |w, c| {
            let order = w.cover("order", c.text(0));
            assert!(is_gone(w, &order));
            assert!(w.stored_snapshot(&order).is_none());
            done()
        },
    ),
    then(
        r"^whoever reads it is told that it was deleted, at sequence (\d+)$",
        |w, c| {
            marked_at(w, &w.order(), c.arg(0));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed the delete once, at sequence (\d+)$"#,
        |w, c| {
            let handed = events(w, c.text(0));
            assert_eq!(handed, [("StreamDeleted".to_string(), c.arg(1))]);
            done()
        },
    ),
    // C-0881
    given(
        r#"^order "([\w-]+)" was deleted at sequence (\d+), and its handlers were told$"#,
        |w, c| {
            Box::pin(async move {
                let order = holds(w, c.text(0), c.arg(1));
                projects(w, "OrderSummary", &order, c.arg(1));
                // One of them fails on the delete: a deleted stream has no next
                // event, and only its dead letter says that it kept its copies.
                let totals = run_inline(w, "OrderTotals", "order");
                let fails = Broken::Fails(internal("TOTALS_BROKEN"));
                *totals.broken.lock().unwrap() = Some(("StreamDeleted".to_string(), fails));
                crate::tests::deletes::deletes(w, &order).await;
                w.dlq.before = w.letters();
                assert_eq!(w.dlq.before.len(), 1);
                let totals = inline_named(w, "OrderTotals").expect("a projector");
                totals.handed.lock().unwrap().clear();
                let told = [("StreamDeleted".to_string(), c.arg(1))];
                assert_eq!(events(w, "OrderSummary"), told);
                let books = &w.projectors["OrderSummary"].books;
                books.lock().unwrap().clear();
            })
        },
    ),
    then(
        r#"^order "([\w-]+)" is still marked as deleted at sequence (\d+)$"#,
        |w, c| {
            marked_at(w, &w.cover("order", c.text(0)), c.arg(1));
            done()
        },
    ),
    then(
        r#"^no handler of order "[\w-]+" is handed anything$"#,
        |w, _| {
            assert_eq!(events(w, "OrderSummary"), []);
            assert_eq!(handed_to(w, "OrderTotals"), []);
            assert_eq!(w.letters(), w.dlq.before);
            done()
        },
    ),
    // C-1347
    given(
        r#"^a projector "(\w+)" of aggregate "order" has a dead letter for the event at sequence (\d+) of order "([\w-]+)", and is stopped before that event$"#,
        |w, c| {
            Box::pin(async move {
                let order = holds(w, c.text(2), c.arg::<u64>(1) + 2);
                projects(w, c.text(0), &order, c.arg(1));
                let projected = w.projectors.get_mut(c.text(0)).expect("just added");
                projected.fails_at = Some(c.arg(1));
                w.hears_of(&[order]).await;
                let letters = w.letters();
                let [letter] = &letters[..] else {
                    panic!("one letter: {letters:?}");
                };
                assert_eq!(letter.event.plain_sequence(), c.arg::<u64>(1));
                let books = &w.projectors[c.text(0)].books;
                books.lock().unwrap().clear();
            })
        },
    ),
    then(
        r#"^the dead letter is gone, and "(\w+)" is handed the delete of order "[\w-]+" and none of its events$"#,
        |w, c| {
            assert_eq!(w.letters(), []);
            let handed = events(w, c.text(0)).into_iter().map(|(event, _)| event);
            assert_eq!(handed.collect::<Vec<_>>(), ["StreamDeleted"]);
            done()
        },
    ),
    // C-1466
    given(
        r#"^a projector "(\w+)", running <handler runs>, whose coordinator holds a dead letter for order "([\w-]+)" and one for order "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                w.holds_for("handler runs", "beside the store");
                let orders = [c.text(2), c.text(1)].map(|name| holds(w, name, 1));
                projects(w, c.text(0), &orders[0], 0);
                w.projectors
                    .get_mut(c.text(0))
                    .expect("just added")
                    .fails_at = Some(0);
                w.hears_of(&orders).await;
                w.dlq.before = w.letters();
                assert_eq!(w.dlq.before.len(), 2);
                let books = &w.projectors[c.text(0)].books;
                books.lock().unwrap().clear();
            })
        },
    ),
    when(
        r#"^order "([\w-]+)" is deleted and nothing further arrives$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                crate::tests::deletes::deletes(w, &order).await;
            })
        },
    ),
    then(
        r#"^the dead letter for order "([\w-]+)" is gone, and the one for order "([\w-]+)" is as it was$"#,
        |w, c| {
            let [gone, stays] = [c.text(0), c.text(1)].map(|name| w.cover("order", name));
            assert!(w.dlq.before.iter().any(|letter| letter.stream == gone));
            w.dlq.before.retain(|letter| letter.stream == stays);
            assert_eq!(w.letters(), w.dlq.before);
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed the delete only once it is resumed and <what follows>$"#,
        |w, c| {
            Box::pin(async move {
                w.projectors.get_mut(c.text(0)).expect("it runs").fails_at = None;
                w.hears_of(&[w.order()]).await;
                assert_eq!(events(w, c.text(0)), [], "suspended");
                resumes(w, c.text(0)).await;
                follows_then(w, c.text(0)).await;
                let told = [("StreamDeleted".to_string(), 1)];
                assert_eq!(events(w, c.text(0)), told);
            })
        },
    ),
    // C-0772
    given(
        r#"^a projector "(\w+)" of aggregate "order", its position kept in the order's store, that has processed order "([\w-]+)" to sequence (\d+) and is (left out of the program|suspended by angzarr|cut off from it, its business process away)$"#,
        |w, c| {
            let order = w.cover("order", c.text(1));
            w.speak_of(c.text(1));
            projects(w, c.text(0), &order, c.arg::<u64>(2) + 1);
            match c.text(3) {
                "left out of the program" => w.caught.inline = false,
                "suspended by angzarr" => suspended(w, c.text(0)),
                _ => *w.projectors[c.text(0)].down.lock().unwrap() = Some(away()),
            }
            done()
        },
    ),
    then(
        r"^its events are gone at once, and only a mark says that it was deleted$",
        |w, _| {
            assert!(is_gone(w, &w.order()));
            done()
        },
    ),
    then(
        r#"^once <what follows>, "(\w+)" is handed the delete of order "[\w-]+" at sequence (\d+), and none of the events at sequences 3 and 4$"#,
        |w, c| {
            Box::pin(async move {
                let projected = &w.projectors[c.text(0)];
                *projected.down.lock().unwrap() = None;
                let books = projected.books.lock().unwrap().split_off(0);
                if is_suspended(w, c.text(0)) {
                    assert_eq!(books, [], "handed nothing until then");
                    resumes(w, c.text(0)).await;
                }
                follows_then(w, c.text(0)).await;
                let told = [("StreamDeleted".to_string(), c.arg(1))];
                assert_eq!(events(w, c.text(0)), told);
            })
        },
    ),
    then(
        r"^nothing is reported missing and nothing is dead-lettered$",
        |w, _| {
            assert_eq!(w.letters(), []);
            // That its business process was away is told, where it was.
            let alerts = w.alerts();
            assert!(alerts.iter().all(|alert| alert == AWAY), "{alerts:?}");
            done()
        },
    ),
    // C-1548
    given(
        r#"^a projector "(\w+)" of aggregate "order", which has handled every other event of order "([\w-]+)"$"#,
        |w, c| {
            let order = holds(w, c.text(1), 2);
            projects(w, c.text(0), &order, 2);
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" was (ended|deleted), and the runtime crashed before telling "\w+"$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                match c.text(1) {
                    "ended" => ended_untold(w, &order).await,
                    _ => deleted_untold(w, &order).await,
                }
            })
        },
    ),
    when(
        r"^the runtime starts again, and no operator asks for anything$",
        |w, _| {
            starts_again(w);
            done()
        },
    ),
    then(
        r#"^"(\w+)" is told, once, that order "[\w-]+" was (ended|deleted)$"#,
        |w, c| {
            let over = match c.text(1) {
                "ended" => "StreamEnded",
                _ => "StreamDeleted",
            };
            assert_eq!(events(w, c.text(0)), [(over.to_string(), 2)]);
            done()
        },
    ),
    // C-1465
    given(
        r#"^the (?:policy|reactor) "(\w+)" of aggregate "order" that answers an order's delete with a "ReleaseReservation" command for inventory "([\w-]+)"$"#,
        |w, c| {
            let stock = Root::Named(c.arg(1));
            let release = reaction("StreamDeleted", "inventory", RELEASE, stock);
            reacts(w, &from_orders(c.arg(0)), release);
            of_its_rows_kind(w);
            let name = last_policy(w).name;
            also_sends(w, &name, "order", UNRELEASED);
            let callback = Translation::Fact(UNRELEASED.to_string());
            locked(&w.policies.last().expect("the policy").script).translation = Some(callback);
            holds(w, "order-1", 3);
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" is deleted under a request's correlation, and inventory "[\w-]+" (takes|refuses) "ReleaseReservation"$"#,
        |w, c| {
            if c.text(1) == "refuses" {
                let inventory = w.business("inventory");
                inventory.declare_refusal(RELEASE, "NothingReserved");
                let refuses = rejection("/inventory.v1.", "NothingReserved");
                inventory.every(|answer| answer.refuse = Some(refuses));
            }
            let request = DeleteStreamRequest {
                stream: Some(w.cover("order", c.text(0))),
                request_id: Some(root(REQUEST)),
                correlation_id: Some(root(CORRELATION)),
                ..DeleteStreamRequest::default()
            };
            Box::pin(async move { asks(w, &request).await })
        },
    ),
    then(
        r#"^inventory "([\w-]+)" records it once, caused by the delete of order "([\w-]+)" at the sequence it had, under that correlation, which the delete carries too$"#,
        |w, c| {
            let held = w.pages(&w.cover("inventory", c.text(0)));
            let [one] = &held[..] else {
                panic!("once: {held:?}");
            };
            let sent = w.business("inventory").delivered().remove(0);
            assert_eq!(sent.causation(), Some(the_delete(w, c.text(1))));
            let order = w.pages(&w.cover("order", c.text(1))).remove(0);
            for page in [one, &order] {
                let meta = page.meta.clone().expect("a meta");
                assert_eq!(meta.correlation_id, Some(root(CORRELATION)));
            }
            let mark = order.meta.expect("a meta");
            assert_eq!(cause_of(&mark).0, Some(root(REQUEST)));
            done()
        },
    ),
    then(
        r#"^the handler's refusal callback is handed the refusal, the command as it was sent, and the delete of order "([\w-]+)" at the sequence it had, which has no contents; what it compensates with is not recorded, and a dead letter holds that delete, with reason (\w+)$"#,
        |w, c| {
            let script = w.policies.last().expect("the policy").script.clone();
            let refusals = locked(&script).refusals.clone();
            let [one] = &refusals[..] else {
                panic!("one refusal: {refusals:?}");
            };
            let page = one.command.as_ref().and_then(|book| book.page.as_ref());
            let provenance = page.and_then(|page| page.provenance.as_ref());
            let Some(command_page::Provenance::Produced(produced)) = provenance else {
                panic!("the handler's: {one:?}");
            };
            assert_eq!(produced.causation, Some(the_delete(w, c.text(0))));
            let trigger = one.trigger.as_ref().expect("a trigger");
            assert!(tombstone::is(&trigger.pages[0]), "{trigger:?}");
            let sent = w.business("inventory").delivered().remove(0).input();
            assert_eq!(
                sent,
                one.command.clone().map(angzarr_embedded::Input::Command)
            );
            let order = w.cover("order", c.text(0));
            assert!(is_gone(w, &order));
            let [letter] = &w.letters()[..] else {
                panic!("one letter: {:?}", w.letters());
            };
            assert!(tombstone::is(&letter.event), "{letter:?}");
            assert_eq!(letter.stream, order);
            names_each(letter, &[(c.text(1), "order", c.text(0))]);
            done()
        },
    ),
    // C-1728
    given(
        r#"^a policy "(\w+)" that sends facts to the "fulfillment" stream of the same root as the order it follows$"#,
        |w, c| {
            w.policy(c.text(0), "order", "fulfillment");
            w.business("fulfillment").declare_fact("RecordOrderDeleted");
            done()
        },
    ),
    given(
        r#"^"fulfillment" recorded (\w+) there, because of (\w+) of order "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                let started = c.text(0);
                w.business("fulfillment").declare_fact(started);
                tells(w, c.text(1), started);
                let order = w.cover("order", c.text(2));
                w.record(&order, c.text(1), None).await;
                let there = w.cover("fulfillment", c.text(2));
                assert_eq!(names(w, &there), [started]);
            })
        },
    ),
    given(
        r#"^"\w+" answers an order's delete with a (\w+) fact$"#,
        |w, c| {
            tells(w, "StreamDeleted", c.text(0));
            done()
        },
    ),
    then(
        r#"^that "fulfillment" stream still holds (\w+), and after it what "fulfillment" decided on the (\w+) fact$"#,
        |w, c| {
            let there = w.cover("fulfillment", "order-1");
            assert_eq!(names(w, &there), [c.text(0), recorded(c.text(1))]);
            done()
        },
    ),
    then(
        r#"^no other stream of "fulfillment" is told of the delete$"#,
        |w, _| {
            let there = w.cover("fulfillment", "order-1");
            assert_eq!(w.store_covers("fulfillment"), [there]);
            done()
        },
    ),
];

/// The order `name` with `events` events, spoken of from here on.
fn holds(w: &mut Coordinator, name: &str, events: u64) -> Cover {
    let order = w.cover("order", name);
    w.speak_of(name);
    let count = usize::try_from(events).expect("a few");
    w.write(&order, &vec!["Happened"; count]);
    order
}

/// The projector `name` of the orders runs, and has processed `order` up to the
/// event at `next`.
fn projects(w: &mut Coordinator, name: &str, order: &Cover, next: u64) {
    let projected = Projected {
        aggregates: vec!["order".to_string()],
        ..Projected::default()
    };
    w.projectors.insert(name.to_string(), projected);
    w.caught.inline = true;
    block_on_ready(mark(&w.store, name, sref(order), next)).expect("marked");
}

/// What follows for the handler `name`, as the scenario's row says.
async fn follows_then(w: &mut Coordinator, name: &str) {
    match &*w.row["what follows"].clone() {
        "an operator asks for it to be caught up"
        | "it is in the program again, and an operator asks for it to be caught up"
        | "an operator has resumed it, and asks for it to be caught up" => {
            catches_up_behind(w, name).await;
        }
        "the program is started again"
        | "an operator has resumed it, and the program is started again, with nobody asking for a catch-up" => {
            starts_again(w);
        }
        // What was held up goes on, as the bus has it by itself.
        "its business process is back, with nobody asking for a catch-up" => {
            w.hears_of(&[w.order()]).await;
        }
        other => panic!("nothing follows so: {other}"),
    }
}

/// The key a business process that is away fails with.
const AWAY: &str = "orders-away";

/// How one fails.
fn away() -> CodedError {
    CodedError {
        errors: Vec::new(),
        key: AWAY.to_string(),
        args: Default::default(),
        code: Code::Unavailable,
    }
}

/// The policy's fact `fact` in the fulfillment of "order-1", answered to `event`.
fn tells(w: &mut Coordinator, event: &str, fact: &str) {
    let header: Header = crate::tests::policies::last_policy(w);
    let order = Root::Named("order-1".to_string());
    let told = Reaction {
        arm: Arm::Fact,
        ..reaction(event, "fulfillment", fact, order)
    };
    reacts(w, &header, told);
}

/// The events `name` was handed of the order spoken of, by bare type and
/// sequence.
fn events(w: &Coordinator, name: &str) -> Vec<(String, u64)> {
    let books = handed(w, name, &w.order());
    let pages = books.iter().flat_map(|book| &book.pages);
    let event = |page| page_event(page).map(bare).unwrap_or_default();
    pages
        .map(|page| (event(page), page.plain_sequence()))
        .collect()
}

/// The bare types of `stream`'s events.
fn names(w: &Coordinator, stream: &Cover) -> Vec<String> {
    let pages = w.pages(stream);
    pages.iter().filter_map(page_event).map(bare).collect()
}

#[track_caller]
fn marked_at(w: &Coordinator, stream: &Cover, at: u64) {
    assert!(is_gone(w, stream));
    assert_eq!(w.pages(stream)[0].plain_sequence(), at);
}

/// The delete of order `name`, which held three events.
fn the_delete(w: &Coordinator, name: &str) -> EventRef {
    EventRef {
        stream: Some(w.cover("order", name)),
        sequence: Some(Sequence::at(3)),
    }
}
