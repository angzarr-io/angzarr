//! Facts recorded on an aggregate (fact_flow.feature): sequenced like any
//! input, recorded by a declared handler and never refused, their events
//! caused by the fact's id and provenance, deduplicated by their id, never
//! sent as commands; an input with no provenance malformed; and when an
//! input is accepted, the instant stamped on its delivery.

use angzarr_embedded::v1::DeliveryOutcome;
use angzarr_embedded::Timestamp;

use crate::tests::answer::Answered;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{Delivered, Race};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // The kernel has the time from the sample its caller hands it with the
    // call, and no clock of its own: five seconds later is a time it is
    // never told of.
    given(
        r#"^an? (\w+) (command|fact) is accepted for an "order" aggregate at "([^"]+)"$"#,
        |w, c| {
            w.clock = Some(c.text(2).parse().expect("an RFC 3339 instant"));
            let order = w.business("order");
            if c.text(1) == "fact" {
                order.declare_fact(c.text(0));
            }
            order.nth(1, |answer| answer.race = Some(Race::SameStream));
            w.accepting = Some((c.arg(0), c.arg(1)));
            done()
        },
    ),
    given(
        r"^another event is recorded while business logic decides on it$",
        |_, _| done(),
    ),
    when(
        r"^business logic is asked again five seconds later, on the state that includes that event$",
        |w, _| {
            Box::pin(async move {
                let (name, kind) = w.accepting.take().expect("an input");
                accepted_for_order(w, name, kind).await;
            })
        },
    ),
    then(
        r#"^both requests delivered to business code have recorded_at "([^"]+)"$"#,
        |w, c| {
            let at: Timestamp = c.text(0).parse().expect("an RFC 3339 instant");
            let delivered = w.business("order").delivered();
            let stamped: Vec<_> = delivered.iter().map(Delivered::recorded_at).collect();
            assert_eq!(stamped, [Some(&at), Some(&at)]);
            done()
        },
    ),
    then(
        r"^(?:the answer is accepted|the (?:command|reaction) succeeds)$",
        |w, _| {
            answer_accepted(w);
            done()
        },
    ),
];

async fn accepted_for_order(w: &mut Coordinator, name: String, kind: String) {
    w.begin();
    let cover = w.order();
    let book: angzarr_embedded::Input = match kind.as_str() {
        "fact" => {
            w.business("order").declare_fact(&name);
            w.fact(&cover, &name, "delivery-1").into()
        }
        _ => w.command(&cover, &name).into(),
    };
    w.handle(book).await;
}

fn answer_accepted(w: &mut Coordinator) {
    assert_eq!(w.answer(), Answered::Ok(DeliveryOutcome::Applied));
}
