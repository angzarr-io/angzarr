//! What business logic is told beside a message (state_building.feature,
//! C-2122): where it belongs, what caused it, and when.

use std::sync::Arc;

use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::v1::{
    command_cause, command_page, event_meta, fact_page, Cover, EventBook, EventMeta, EventRef,
    Sequence, Uuid,
};
use angzarr_embedded::{Input, Timestamp, WireTime};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::Delivered;
use crate::tests::policies::{quoted, reaction};
use crate::tests::policy::{bare, locked, Root};
use crate::tests::processed::Projected;
use crate::tests::world::{root, Coordinator, Waits};

/// What a component was told of one message.
#[derive(Debug, PartialEq)]
struct Told {
    stream: Option<Cover>,
    correlation: Option<Uuid>,
    cause: Cause,
    sequence: Option<u64>,
    when: Option<Timestamp>,
}

/// What caused a message.
#[derive(Debug, PartialEq)]
enum Cause {
    Client,
    Event(EventRef),
    Outside(String),
    Command(Option<Uuid>),
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^all that happens here has correlation "([\w-]+)"$"#,
        |w, c| {
            w.order_correlation = Some(c.arg(0));
            done()
        },
    ),
    when(
        r#"^(.+) is given to the business logic of (the (?:aggregate|policy|reactor|projector) "\w+") at "([^"]+)"$"#,
        |w, c| {
            Box::pin(async move {
                let now = instant(c.text(2));
                match c.text(1) {
                    r#"the aggregate "order""# => gives_a_message(w, c.text(0), now).await,
                    handler => gives_an_event(w, c.text(0), handler, now).await,
                }
            })
        },
    ),
    then(
        r#"^it is told the stream order "([\w-]+)" and that correlation$"#,
        |w, c| {
            let told = told(w);
            assert_eq!(told.stream, Some(w.cover("order", c.text(0))));
            assert_eq!(told.correlation, correlation(w));
            done()
        },
    ),
    then(
        r"^that the message was caused by (.+), and has (?:no sequence|sequence (\d+))$",
        |w, c| {
            let told = told(w);
            assert_eq!(told.cause, worded(w, c.text(0)));
            assert_eq!(told.sequence, c.text(1).parse().ok());
            done()
        },
    ),
    then(
        r#"^that it was (?:accepted|recorded) at "([^"]+)"$"#,
        |w, c| {
            assert_eq!(told(w).when, Some(instant(c.text(0))));
            done()
        },
    ),
];

fn instant(text: &str) -> Timestamp {
    text.parse().expect("an RFC 3339 instant")
}

fn correlation(w: &Coordinator) -> Option<Uuid> {
    w.order_correlation.as_deref().map(root)
}

/// The cause that a scenario words.
fn worded(w: &Coordinator, cause: &str) -> Cause {
    let named = quoted(cause);
    match cause.split('"').next().unwrap_or_default() {
        "a client" => Cause::Client,
        "the carrier's message " => Cause::Outside(named[0].clone()),
        "the command " => Cause::Command(Some(root(&named[0]))),
        "the event at sequence 4 of shipping " => Cause::Event(EventRef {
            stream: Some(w.cover("shipping", &named[0])),
            sequence: Some(Sequence::at(4)),
        }),
        other => panic!("no such cause: {other}"),
    }
}

/// The order aggregate is sent the message that `words` say, accepted at `now`.
async fn gives_a_message(w: &mut Coordinator, words: &str, now: Timestamp) {
    w.clock = Some(now);
    w.waits = Arc::new(Waits::at(now));
    let order = w.cover("order", &quoted(words)[0]);
    if words.starts_with("a client's") {
        let mut book = w.command(&order, "AddItem");
        book.page.as_mut().expect("a page").correlation_id = correlation(w);
        return w.handle(book).await;
    }
    if words.starts_with("a RecordItemDelivery fact") {
        let from = quoted(words)[1].clone();
        w.business("order").declare_fact("RecordItemDelivery");
        let mut book = w.fact(&order, "RecordItemDelivery", &from);
        book.page.as_mut().expect("a page").correlation_id = correlation(w);
        return w.handle(book).await;
    }
    let shipment = w.cover("shipping", &quoted(words)[1]);
    w.write(&shipment, &["ShipmentNoted"; 4]);
    let sent = reaction(
        "ShipmentPacked",
        "order",
        "AddItem",
        Root::Named(quoted(words)[0].clone()),
    );
    locked(&w.policy("ShippingToOrder", "shipping", "order"))
        .reactions
        .push(sent);
    let under = w.order_correlation.clone();
    w.record(&shipment, "ShipmentPacked", under.as_deref())
        .await;
}

/// `handler` is given the event that `words` say, recorded before it was there,
/// at `now`.
async fn gives_an_event(w: &mut Coordinator, words: &str, handler: &str, now: Timestamp) {
    let [command, order, recorded] = &quoted(words)[..] else {
        panic!("a command, an order and a time: {words}");
    };
    let order = w.cover("order", order);
    w.write(&order, &["OrderNoteAdded"; 3]);
    w.clock = Some(instant(recorded));
    let mut book = w.command(&order, "AddItem");
    let page = book.page.as_mut().expect("a page");
    page.command_id = Some(root(command));
    page.correlation_id = correlation(w);
    w.handle(book).await;
    let last = w.pages(&order).pop().expect("the event");
    assert_eq!(page_event(&last).map(bare).as_deref(), Some("ItemAdded"));
    w.clock = Some(now);
    let name = &quoted(handler)[0];
    match handler.split('"').next() {
        Some("the projector ") => {
            let projector = Projected {
                aggregates: vec!["order".to_string()],
                ..Projected::default()
            };
            w.projectors.insert(name.clone(), projector);
            w.caught.inline = true;
        }
        kind => {
            w.policy(name, "order", "inventory");
            let def = w.policies.last_mut().expect("just added");
            def.reactor = kind == Some("the reactor ");
        }
    }
    w.apps.told = Some(name.clone());
    w.hears_of(&[order]).await;
}

/// What the component of the scenario was told of its message.
fn told(w: &mut Coordinator) -> Told {
    match w.apps.told.clone() {
        Some(name) => {
            let books = match w.projectors.get(&name) {
                Some(projector) => locked(&projector.books).clone(),
                None => locked(&w.policies[0].script).sources.clone(),
            };
            of_an_event(books.last().expect("it was handed the event"))
        }
        None => {
            let delivered = w.business("order").delivered();
            of_a_message(delivered.last().expect("it was handed the message"))
        }
    }
}

/// What a handler is told of the one event in `book`.
fn of_an_event(book: &EventBook) -> Told {
    let page = book.pages.last().expect("one event");
    let meta: EventMeta = page.meta.clone().expect("its meta");
    let Some(event_meta::Causation::Command(cause)) = meta.causation else {
        panic!("a command recorded it: {meta:?}");
    };
    assert!(matches!(
        cause.provenance,
        Some(command_cause::Provenance::Client(_))
    ));
    Told {
        stream: book.cover.clone(),
        correlation: meta.correlation_id,
        cause: Cause::Command(cause.command_id),
        sequence: Some(page.plain_sequence()),
        when: meta.recorded_at.and_then(|at| at.time()),
    }
}

/// What an aggregate is told of a message, which has no sequence to tell of.
fn of_a_message(delivered: &Delivered) -> Told {
    let input = delivered.input().expect("a message");
    let (correlation, cause) = match input {
        Input::Command(book) => {
            let page = book.page.expect("a page");
            let cause = match page.provenance.expect("a provenance") {
                command_page::Provenance::Client(_) => Cause::Client,
                command_page::Provenance::Produced(by) => {
                    Cause::Event(by.causation.expect("an event"))
                }
            };
            (page.correlation_id, cause)
        }
        Input::Fact(book) => {
            let page = book.page.expect("a page");
            let cause = match page.provenance.expect("a provenance") {
                fact_page::Provenance::External(origin) => Cause::Outside(origin.external_id),
                fact_page::Provenance::Produced(by) => {
                    Cause::Event(by.causation.expect("an event"))
                }
            };
            (page.correlation_id, cause)
        }
    };
    Told {
        stream: delivered.cover(),
        correlation,
        cause,
        sequence: None,
        when: delivered.recorded_at(),
    }
}
