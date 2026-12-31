//! sync_modes.feature's Handle: a command is accepted or refused to its
//! caller, who waits for the answer (angzarr-embedded's one mode); and
//! HandleSync and RecordSync (`Kernel::handle_sync`, `Kernel::record_sync`),
//! the scenario's projectors registered for the call. The
//! background declares the components the other scenarios of the feature
//! drive; a refusal is the business code's typed one. A synchronous call's
//! refusals before anything runs (no projector named, one not subscribed),
//! what each named projector made of a recorded command's events, and the
//! retry that deduplicates and waits again are the kernel's answers, as the
//! caller is given them.

use std::sync::Arc;

use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::v1::handler_result::Outcome;
use angzarr_embedded::v1::{AlreadyHandled, Cover, EventPage, HandlerAnswer};
use angzarr_embedded::{type_name, Answer, Input};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{rejection, Refusal, Rule};
use crate::tests::messages::{marked, since_sent};
use crate::tests::named_handlers::{follows_the_order, handled};
use crate::tests::own_database::OwnDatabase;
use crate::tests::policies::quoted;
use crate::tests::policy::{locked, Root};
use crate::tests::processed::{Midway, Projected};
use crate::tests::world::{package, Coordinator};

/// The refusal OrderUnknown of the order package, naming `order` when it
/// does (field 1, a string).
fn order_unknown(order: Option<&str>) -> Refusal {
    let mut refusal = rejection(&package("order"), "OrderUnknown");
    if let (Some(order), Refusal::Typed(object)) = (order, &mut refusal) {
        object.value = [&[0x0a, order.len() as u8][..], order.as_bytes()]
            .concat()
            .into();
    }
    refusal
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an "order" aggregate that accepts CreateOrder, and whose CancelOrder names the refusal OrderUnknown, refused for an unknown order$"#,
        |w, _| {
            order_aggregate(w);
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" subscribed to "([\w-]+)"( only)?$"#,
        |w, c| {
            projector_subscribed(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" translating (\w+) into a (\w+) command for "([\w-]+)"$"#,
        |w, c| {
            policy_translating(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^the "order" aggregate declares the fact (\w+)$"#,
        |w, c| {
            declares_the_fact(w, c.arg(0));
            done()
        },
    ),
    when(
        r"^an? (\w+) (command|fact) is sent through (?:Handle|Record)$",
        |w, c| Box::pin(async move { sent_through(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r"^the answer is accepted, holding the (\w+) event(?: with delivery (\w+))?(?: and no results)?$",
        |w, c| {
            accepted_holding(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^the call does not fail$", |w, _| {
        does_not_fail(w);
        done()
    }),
    when(
        r#"^a (\w+) command(?: with command_id "([^"]+)")? is sent through HandleSync naming (.+)$"#,
        |w, c| Box::pin(async move { command_naming(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    // C-0808
    given(
        r#"^a projector "(\w+)" subscribed to "([\w-]+)" that never answers$"#,
        |w, c| {
            projector_subscribed(w, c.arg(0), c.arg(1), String::new());
            let never = Arc::<Midway>::default();
            *locked(&w.projectors[c.text(0)].pauses) = Some(never);
            w.hosted().settles = false;
            w.caught.inline = true;
            done()
        },
    ),
    when(
        r#"^a (\w+) fact is sent through RecordSync naming the projectors (.+)$"#,
        |w, c| {
            let cover = w.order();
            let book = w.fact(&cover, c.text(0), "payment-P1");
            let named = quoted(c.text(1));
            Box::pin(async move { w.handle_sync(book, &named).await })
        },
    ),
    then(
        r#"^its results are exactly one for "(\w+)" and one for "(\w+)", each for that event$"#,
        |w, c| {
            let results: Vec<_> = (w.results.iter())
                .map(|one| (one.handler.as_str(), one.outcome.as_ref()))
                .collect();
            let answered = answered();
            let expected = [c.text(0), c.text(1)].map(|name| (name, Some(&answered)));
            assert_eq!(results, expected);
            for name in [c.text(0), c.text(1)] {
                assert_eq!(times_handed(w, name), 1, "{name}");
            }
            done()
        },
    ),
    then(
        r"^the answer carries nothing of the (\w+) policy$",
        |w, c| {
            assert!(w.policies.iter().any(|policy| policy.name == c.text(0)));
            assert!(w.results.iter().all(|one| one.handler != c.text(0)));
            let Some((_, Ok(Answer::Accepted(handled)))) = w.handled.last() else {
                panic!("accepted");
            };
            let order = w.order();
            let of = |book: &angzarr_embedded::v1::EventBook| book.cover.as_ref() == Some(&order);
            assert!(handled.books().iter().all(of));
            done()
        },
    ),
    // C-1534
    given(
        r#"^the projector "(\w+)" following "order", which on OrderCreated writes the order's row in a database of its own$"#,
        |w, c| {
            w.apps.own_database = Some(OwnDatabase::of(c.text(0)));
            done()
        },
    ),
    then(
        r#"^the answer is accepted, holding the (\w+) event, and for the projector "(\w+)" that it is done, and nothing else$"#,
        |w, c| {
            accepted_holding(w, c.arg(0), "APPLIED".to_string());
            assert_eq!(result(w, c.text(1)), &answered());
            let kept = w.apps.own_database.as_ref().expect("its database");
            assert_eq!(kept.rows(), [0], "the row was there by then");
            done()
        },
    ),
    // C-1458
    given(r#"^angzarr has suspended "(\w+)"$"#, |w, c| {
        crate::tests::suspension::suspended(w, c.text(0));
        done()
    }),
    when(
        r#"^a command to order "([\w-]+)" is sent through HandleSync naming the projector "(\w+)" and "(\w+)"$"#,
        |w, c| {
            Box::pin(async move {
                w.speak_of(c.text(0));
                w.begin();
                let named = [c.arg(1), c.arg(2)];
                command_through_handle_sync(w, "CreateOrder", None, &named).await;
            })
        },
    ),
    then(
        r#"^the answer is accepted, holding the command's events, with the result of "(\w+)"$"#,
        |w, c| {
            accepted_holding(w, "OrderCreated".to_string(), "APPLIED".to_string());
            assert_eq!(result_of(w, c.text(0)), &answered());
            done()
        },
    ),
    // The kernel's call has no deadline here: one that waited would never end.
    then(
        r#"^for the projector "(\w+)" it holds at once the error UNAVAILABLE with reason (\w+) and an arg handler that names it$"#,
        |w, c| {
            let Outcome::Failed(error) = result_of(w, c.text(0)) else {
                panic!("an error: {:?}", w.results);
            };
            // A Diagnostic says no status: its reason is of one alone.
            assert_eq!(error.code, c.text(1));
            let named = ("handler".to_string(), c.arg(0));
            assert!(error.flat_args().contains(&named), "{error}");
            done()
        },
    ),
    then(r"^the command's events stay persisted$", |w, _| {
        assert_eq!(w.pages(&w.order()).len(), 1);
        done()
    }),
    then(
        r#"^the projector "(\w+)" is handed none of the command's events$"#,
        |w, c| {
            assert_eq!(*locked(&w.projectors[c.text(0)].books), []);
            done()
        },
    ),
    // C-1457
    given(
        r#"^"(\w+)" has not yet projected the first two events of order "([\w-]+)", (which it was never given|having failed on the first, its dead letter kept, for a cause that has passed)$"#,
        |w, c| {
            w.caught.inline = true;
            let order = w.cover("order", c.text(1));
            w.speak_of(c.text(1));
            w.write(&order, &["OrderCreated", "ItemAdded"]);
            Box::pin(async move {
                if c.text(2) != "which it was never given" {
                    failed_on_the_first(w, c.text(0), &order).await;
                }
                assert_eq!(w.position(c.text(0), &order), 0);
            })
        },
    ),
    when(
        r#"^a command that records a third and a fourth is sent through HandleSync naming the projector "(\w+)"$"#,
        |w, c| {
            Box::pin(async move {
                let two = ["ItemAdded", "OrderConfirmed"].map(str::to_string);
                w.business("order")
                    .every(|answer| answer.events = Some(two.to_vec()));
                command_naming(
                    w,
                    "ConfirmOrder".to_string(),
                    String::new(),
                    format!("\"{}\"", c.text(0)),
                )
                .await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            })
        },
    ),
    then(
        r#"^"(\w+)" projects the first two events, then the third and the fourth, each once$"#,
        |w, c| {
            let order = w.order();
            let books = crate::tests::processed::handed(w, c.text(0), &order);
            let pages = books.iter().flat_map(|book| &book.pages);
            let projected: Vec<u64> = pages.map(EventPage::plain_sequence).collect();
            assert_eq!(projected, [0, 1, 2, 3]);
            done()
        },
    ),
    then(
        r#"^the answer is accepted, its results holding that of "(\w+)" for the fourth$"#,
        |w, c| {
            assert_eq!(w.answer().delivery(), Some("APPLIED"));
            let [one] = &w.results[..] else {
                panic!("one result: {:?}", w.results);
            };
            assert_eq!(one.handler, c.text(0));
            // Its answer is that it has handled them, and
            // not that it had before the call.
            let outcome = &one.outcome;
            let answered = matches!(outcome, Some(Outcome::Answered(_)));
            assert!(answered, "{outcome:?}");
            assert_eq!(w.position(c.text(0), &w.order()), 4);
            done()
        },
    ),
    // C-1531
    given(
        r#"^"(\w+)" is projecting an earlier event of order "([\w-]+)"$"#,
        |w, c| {
            is_projecting(w, c.arg(0), c.text(1));
            done()
        },
    ),
    when(
        r#"^a command to order "([\w-]+)" is sent through HandleSync naming the projector "(\w+)"$"#,
        |w, c| {
            // Sent as the next step says how the projector meets it.
            let order = w.cover("order", c.text(0));
            let sent = w.command(&order, "AddItem");
            marked(w, &sent.into());
            assert!(w.projectors.contains_key(c.text(1)));
            done()
        },
    ),
    when(
        r#"^"(\w+)" goes straight on to the command's event, before it takes up the call that waits$"#,
        |w, c| {
            goes_straight_on(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^the answer is accepted, its results holding that of "(\w+)" for that event, with what "\w+" answered for it$"#,
        |w, c| {
            assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            assert_eq!(since_sent(w), [("ItemAdded".to_string(), 1)]);
            assert_eq!(result(w, c.text(0)), &answered());
            done()
        },
    ),
    then(r#"^"(\w+)" projects the event once$"#, |w, c| {
        assert_eq!(times_handed(w, c.text(0)), 1);
        done()
    }),
    // C-0811
    given(
        r#"^a CreateOrder command sent through HandleSync naming the (projector|policy|reactor) "(\w+)" recorded its OrderCreated event, and (the call answered its error (\w+), for a cause that passes while the repeated call waits|it has handled the event)$"#,
        |w, c| {
            if c.text(0) != "projector" {
                follows_the_order(w, c.text(1), c.text(0) == "reactor");
            }
            let (name, code): (String, String) = (c.arg(1), c.arg(3));
            Box::pin(async move { was_sent(w, name, &code).await })
        },
    ),
    when(
        r#"^the caller sends the command again with the same command_id through HandleSync naming the (?:projector|policy|reactor) "(\w+)"$"#,
        |w, c| Box::pin(async move { sent_again(w, c.arg(0)).await }),
    ),
    then(
        r"^business code is not invoked, and nothing is recorded$",
        |w, _| {
            assert_eq!(w.business("order").delivered().len(), w.said.asked);
            assert_eq!(since_sent(w), []);
            done()
        },
    ),
    then(
        r#"^the answer is accepted, holding that event with delivery DUPLICATE, and for the (?:projector|policy|reactor) "(\w+)" (what it answered once it had handled the event|that it had already handled it, without its result)$"#,
        |w, c| {
            accepted_holding(w, "OrderCreated".to_string(), "DUPLICATE".to_string());
            let expected = match c.text(1).starts_with("what it answered") {
                true => answered(),
                false => Outcome::AlreadyHandled(AlreadyHandled {}),
            };
            assert_eq!(result(w, c.text(0)), &expected);
            done()
        },
    ),
    then(
        r#"^the (?:projector|policy|reactor) "(\w+)" handled the event once in all$"#,
        |w, c| {
            assert_eq!(handled(w, c.text(0)), 1);
            assert_eq!(w.position(c.text(0), &w.order()), 1);
            done()
        },
    ),
];

fn order_aggregate(w: &mut Coordinator) {
    w.business("order").rule(Rule {
        input: "CancelOrder".to_string(),
        once: None,
        refusal: order_unknown(None),
    });
}

fn projector_subscribed(w: &mut Coordinator, name: String, aggregate: String, _only: String) {
    w.aggregate(&aggregate);
    w.projectors.insert(
        name,
        crate::tests::processed::Projected {
            aggregates: vec![aggregate],
            ..Default::default()
        },
    );
}

fn policy_translating(w: &mut Coordinator, name: String, on: String, command: String, to: String) {
    let header = crate::tests::policies::Header {
        name,
        input: "order".to_string(),
        output: to.clone(),
    };
    let reaction = crate::tests::policies::reaction(&on, &to, &command, Root::TriggerCorrelation);
    crate::tests::policies::reacts(w, &header, reaction);
}

fn declares_the_fact(w: &mut Coordinator, name: String) {
    w.business("order").declare_fact(&name);
}

async fn sent_through(w: &mut Coordinator, name: String, kind: String) {
    w.begin();
    let cover = w.order();
    match kind.as_str() {
        "fact" => {
            let book = w.fact(&cover, &name, "payment-P1");
            w.handle(book).await;
        }
        _ => {
            let book = w.command(&cover, &name);
            match w.apps.on_tasks.is_used() {
                true => crate::tests::on_tasks::handles(w, book),
                false => w.handle(book).await,
            }
        }
    }
}

/// The answer holds the decision's events on the input's stream (the
/// chain's reactions are on others); in process no handler's
/// result is answered with Handle or Record (a `Handled`, never a `HandledSync`).
pub(crate) fn accepted_holding(w: &mut Coordinator, event: String, delivery: String) {
    let (_, result) = w.handled.last().expect("an input was handled");
    let Ok(Answer::Accepted(handled)) = result else {
        panic!("accepted, not {result:?}");
    };
    let outcome = handled.delivery().as_str_name();
    let outcome = outcome.trim_start_matches("DELIVERY_OUTCOME_");
    assert!(delivery.is_empty() || outcome == delivery, "{outcome}");
    let cover = w.order();
    let events: Vec<String> = (handled.books().iter())
        .filter(|book| book.cover.as_ref() == Some(&cover))
        .flat_map(|book| book.pages.clone())
        .filter_map(|page| angzarr_embedded::angzarr_router::page_event(&page).cloned())
        .map(|event| {
            type_name(&event.type_url)
                .rsplit('.')
                .next()
                .unwrap_or_default()
                .to_string()
        })
        .collect();
    assert_eq!(events, [event]);
}

fn does_not_fail(w: &mut Coordinator) {
    assert_eq!(w.answer().status(), None, "{:?}", w.answer());
}

// ------------------------------------------------- HandleSync's projectors

/// `name` of the order package as a command with command id `id` (the
/// world's own when `None`), sent through HandleSync naming `projectors`.
async fn command_through_handle_sync(
    w: &mut Coordinator,
    name: &str,
    id: Option<&str>,
    projectors: &[String],
) {
    let cover = w.order();
    let mut book = w.command(&cover, name);
    if let (Some(id), Some(page)) = (id, book.page.as_mut()) {
        page.command_id = Some(id.parse().expect("a UUID"));
    }
    w.handle_sync(book, projectors).await;
}

pub(crate) async fn command_naming(w: &mut Coordinator, name: String, id: String, named: String) {
    w.begin();
    let id = (!id.is_empty()).then_some(id.as_str());
    command_through_handle_sync(w, &name, id, &quoted(&named)).await;
}

/// `name` told of `order`'s events and failing on the first, for a cause that
/// then passes.
async fn failed_on_the_first(w: &mut Coordinator, name: &str, order: &Cover) {
    let cause = crate::tests::policy::internal("LEDGER_MISMATCH");
    *locked(&w.projectors[name].down) = Some(cause);
    w.hears_of(std::slice::from_ref(order)).await;
    let letters = w.letters();
    assert!(letters.iter().any(|one| one.handler == name), "{letters:?}");
    *locked(&w.projectors[name].down) = None;
    locked(&w.projectors[name].books).clear();
}

/// What the scenario's projectors answer an event they handle.
pub(crate) fn answered() -> Outcome {
    Outcome::Answered(HandlerAnswer::default())
}

/// The one result of the last call, which is `projector`'s.
pub(crate) fn result<'w>(w: &'w Coordinator, projector: &str) -> &'w Outcome {
    let [one] = &w.results[..] else {
        panic!("one result: {:?}", w.results);
    };
    assert_eq!(one.handler, projector);
    one.outcome.as_ref().expect("an outcome")
}

/// The one result of the last call that is `projector`'s.
pub(crate) fn result_of<'w>(w: &'w Coordinator, projector: &str) -> &'w Outcome {
    let mut its = (w.results.iter()).filter(|one| one.handler == projector);
    let (Some(one), None) = (its.next(), its.next()) else {
        panic!("one result of {projector}: {:?}", w.results);
    };
    one.outcome.as_ref().expect("an outcome")
}

/// How many runs handed `projector` the last event of the last command's stream.
fn times_handed(w: &Coordinator, projector: &str) -> usize {
    let last = w.pages(&w.order()).len() as u64 - 1;
    let books = locked(&w.projectors[projector].books);
    let pages = books.iter().flat_map(|book| &book.pages);
    pages.filter(|page| page.plain_sequence() == last).count()
}

/// `projector`, on the App, held in the middle of the first event of `order`.
fn is_projecting(w: &mut Coordinator, projector: String, order: &str) {
    let held = Arc::<Midway>::default();
    *locked(&w.projectors[&projector].pauses) = Some(Arc::clone(&held));
    w.caught.inline = true;
    w.hosted().settles = false;
    w.hosted().overtakes = Some((projector, Arc::clone(&held)));
    let order = w.cover("order", order);
    let earlier = w.command(&order, "CreateOrder");
    // Declared before the App starts, whose registry is made then.
    w.command(&order, "AddItem");
    let call = w.begun(earlier.into());
    let running = w.hosted().running();
    let answer = running.block_on("the earlier call", call);
    assert!(answer.expect("the call ends").is_ok());
    running.block_on("it is projecting", held.reached.notified());
}

/// The command said, sent to the App through HandleSync naming `projector`,
/// which is let go once its event is recorded and done with it before the call
/// goes on.
fn goes_straight_on(w: &mut Coordinator, projector: String) {
    let Some(Input::Command(sent)) = w.said.message.clone() else {
        panic!("the command said");
    };
    let stream = w.order();
    let last = w.pages(&stream).len() as u64;
    w.hosted().overtaken(stream, last);
    w.synced_on_app(sent.into(), &[projector]);
}

/// CreateOrder sent through HandleSync naming `projector`, which fails it if the
/// call is answered with `code`, and handles it if with none.
async fn was_sent(w: &mut Coordinator, projector: String, code: &str) {
    if !code.is_empty() {
        let down = Arc::clone(&w.projectors[&projector].down);
        *locked(&down) = Some(CodedError {
            code: Code::Unavailable,
            ..CodedError::bug("VIEW_OFFLINE", [])
        });
    }
    let sent = w.command(&w.order(), "CreateOrder");
    w.handle_sync(sent.clone(), std::slice::from_ref(&projector))
        .await;
    accepted_holding(w, "OrderCreated".to_string(), "APPLIED".to_string());
    match result(w, &projector) {
        Outcome::Failed(error) => assert_eq!(error.code, code),
        // A policy's holds what it sent.
        Outcome::Answered(_) if !w.projectors.contains_key(&projector) => assert_eq!(code, ""),
        other => assert_eq!((other, code), (&answered(), "")),
    }
    marked(w, &sent.into());
}

/// That command sent again. What the projector fails for passes once the call
/// has it handed the event, before it answers that.
async fn sent_again(w: &mut Coordinator, projector: String) {
    let sent = w.said.message.clone().expect("the command");
    let failing = w.projectors.get(&projector).cloned();
    let failing = failing.filter(|projected| locked(&projected.down).is_some());
    let Some(Projected { down, pauses, .. }) = failing else {
        return w.handle_sync(sent, &[projector]).await;
    };
    let held = Arc::<Midway>::default();
    *locked(&pauses) = Some(Arc::clone(&held));
    let passes = async {
        held.reached.notified().await;
        *locked(&down) = None;
        held.goes_on.notify_one();
        std::future::pending::<()>().await;
    };
    let named = [projector];
    tokio::select! {
        () = w.handle_sync(sent, &named) => {}
        () = passes => {}
    }
}
