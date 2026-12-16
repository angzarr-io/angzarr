//! Givens scripting the business process and the coordinator's caps: what
//! the business process answers each delivery, what it reports with it,
//! what lands on the stream while it decides, and how often the
//! coordinator tries again.

use angzarr_embedded::OnRetryable;

use crate::tests::bind::{done, given, Binding, Captures as _};
use crate::tests::business::Race;
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r"^(?:the business process answers every (?:delivery|run) with an ItemAdded event|business code resolves the window by adding the item)$",
        |w, _| {
            answers_every(w);
            done()
        },
    ),
    given(
        r#"^another write to the "order" stream lands (?:at sequence \d+ )?after (the command is loaded|the step's command is loaded|the fact is loaded|each run's load) and before (?:the command|the fact|the input|the reaction|it) is written$"#,
        |w, c| {
            another_write(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^another write lands on a different "order" root's stream after the command is loaded and before it is written$"#,
        |w, _| {
            another_root_write(w);
            done()
        },
    ),
    given(
        r"^the retry cap is reached after (\d+) (?:deliveries|attempts)$",
        |w, c| {
            retry_cap(w, c.arg(0));
            done()
        },
    ),
    given(
        r"^the race re-run cap is (?:reached after )?(\d+)(?: runs)?$",
        |w, c| {
            race_cap(w, c.arg(0));
            done()
        },
    ),
    given(
        r"^the (\w+) aggregate declares (?:facts? )?(\w+)(?: and (\w+))?(?: (?:an? )?facts?)?(?:,? (?:each )?with the \(fact\) option)?$",
        |w, c| {
            declares_facts(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
];

/// Business code's default answer to AddItem is its ItemAdded event (in a
/// conflict window: the window resolved by adding the item).
fn answers_every(w: &mut Coordinator) {
    w.business("order").every(|a| a.refuse = None);
}

fn another_write(w: &mut Coordinator, when: String) {
    let business = w.business("order");
    match when.starts_with("each") {
        true => business.every(|a| a.race = Some(Race::SameStream)),
        false => business.nth(1, |a| a.race = Some(Race::SameStream)),
    }
}

fn another_root_write(w: &mut Coordinator) {
    w.business("order")
        .nth(1, |a| a.race = Some(Race::OtherRoot));
}

fn retry_cap(w: &mut Coordinator, deliveries: u32) {
    w.retry = OnRetryable {
        max_retries: deliveries - 1,
        ..w.retry
    };
}

fn race_cap(w: &mut Coordinator, runs: u32) {
    w.retry = OnRetryable {
        max_race_runs: std::num::NonZeroU32::new(runs).expect("a cap of at least one run"),
        ..w.retry
    };
}

fn declares_facts(w: &mut Coordinator, aggregate: String, first: String, second: String) {
    let business = w.business(&aggregate);
    business.declare_fact(&first);
    if !second.is_empty() {
        business.declare_fact(&second);
    }
}
