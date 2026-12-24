//! Facts recorded on an aggregate (fact_flow.feature): sequenced like any
//! input, recorded by a declared handler and never refused, their events
//! caused by the fact's id and provenance, deduplicated by their id, never
//! sent as commands; an input with no provenance malformed; and when an
//! input is accepted, the instant stamped on its delivery.

use angzarr_embedded::v1::DeliveryOutcome;
use angzarr_embedded::Timestamp;

use crate::tests::answer::Answered;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(r#"^the coordinator's clock reads "([^"]+)"$"#, |w, c| {
        clock_reads(w, c.arg(0));
        done()
    }),
    when(
        r#"^an? (\w+) (command|fact) is accepted for an "order" aggregate$"#,
        |w, c| Box::pin(async move { accepted_for_order(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r#"^the (?:ContextualCommand|HandleRequest|request) delivered to business code has recorded_at "([^"]+)"$"#,
        |w, c| {
            delivered_recorded_at(w, c.arg(0));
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

fn clock_reads(w: &mut Coordinator, at: String) {
    w.clock = Some(at.parse().expect("an RFC 3339 instant"));
}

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

fn delivered_recorded_at(w: &mut Coordinator, at: String) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let at: Timestamp = at.parse().expect("an RFC 3339 instant");
    assert_eq!(delivered.recorded_at(), Some(&at));
}

fn answer_accepted(w: &mut Coordinator) {
    assert_eq!(w.answer(), Answered::Ok(DeliveryOutcome::Applied));
}
