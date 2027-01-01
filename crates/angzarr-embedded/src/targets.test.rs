//! What is measured of a try of an event for each target of its messages: how a person sees
//! that nothing gets through to one, whatever the others make of theirs
//! (MANAGE-MEASURE-006).

use std::sync::Arc;

use angzarr_ports::metrics::{Measure, Recorder};

use super::direct_tests::{does, noted, notes, Does, Fails, Rule, World, POLICY};
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::Code;
use crate::toys::cover;
use crate::Registry;

/// An order whose policy sends what `sends` says of each event, and what is measured.
struct Measured {
    world: World,
    recorder: Arc<Recorder>,
}

impl Measured {
    fn of(rule: Rule) -> Measured {
        let recorder = Arc::new(Recorder::new());
        let metrics = Arc::clone(&recorder);
        let world = World::set(Registry::new(), 0, [rule], |set| set.metrics(metrics));
        Measured { world, recorder }
    }

    /// The order's event of `value` recorded and handled, or given up.
    async fn records(&self, value: u64) {
        let live = self.world.started().await;
        self.world.records("order", 1, value).await;
        live.quiet().await;
        live.stops().await;
    }

    /// Each try as it was measured: its target, how it ended, and why.
    fn tries(&self) -> Vec<String> {
        let measures = self.recorder.measures().into_iter();
        let tries = measures.filter_map(|measure| match measure {
            Measure::EventTook {
                target,
                outcome,
                why,
                ..
            } => Some([target, Some(outcome), why].map(|word| word.unwrap_or("-".to_string()))),
            _ => None,
        });
        tries.map(|words| words.join(" ")).collect()
    }
}

/// Of the order's event `value`: to the stock, and back to another order.
fn to_both(value: u64, _: &crate::v1::Cover) -> Vec<cpb::Output> {
    match value {
        1 => vec![does("stock", 7, 1), notes("order", 2, 50)],
        _ => Vec::new(),
    }
}

/// Why (rulings 858, 874): counted once, the try would be a success or a failure of both,
/// and an alert that asks whether anything gets through to the stock would be wrong either
/// way.
// @spec MANAGE-MEASURE-006
#[tokio::test(start_paused = true)]
async fn a_try_is_measured_once_for_each_target_as_that_ended() {
    let measured = Measured::of(Rule::new((POLICY, "order"), to_both));
    let stock = cover("stock", 7);
    measured.world.desk.answers(&stock, [Does::Away]);
    measured.records(1).await;
    let handled = ["order handled -", "stock handled -"];
    let expected = [&["order handled -", "stock away not-running"], &handled[..]].concat();
    // The note that the policy sent is an event of an order, of which it sends nothing.
    let tries = measured.tries();
    let own = |one: &&String| *one != "- handled -";
    assert_eq!(tries.iter().filter(own).collect::<Vec<_>>(), expected);
    assert_eq!(tries.len(), expected.len() + 1, "{tries:?}");
}

/// Why: a stock that takes one order's message of two has not got all through, and is what a
/// person has to look at.
// @spec MANAGE-MEASURE-006
#[tokio::test(start_paused = true)]
async fn of_several_messages_to_one_target_the_one_that_failed_counts() {
    let both = |_: u64, _: &_| {
        vec![
            does("stock", 7, 1),
            does("stock", 8, 1),
            does("stock", 9, 1),
        ]
    };
    let measured = Measured::of(Rule::new((POLICY, "order"), both));
    let fails = [Does::Fails(Code::Internal, "shelf-broken")];
    measured.world.desk.answers(&cover("stock", 8), fails);
    measured.records(1).await;
    assert_eq!(measured.tries(), ["stock failed shelf-broken"]);
}

/// Why: no target can mend what the handler's own logic fails on, and none is named: not
/// where it was asked first, nor where it is told of a refusal, which the stock gave as it
/// should.
// @spec MANAGE-MEASURE-006
#[tokio::test(start_paused = true)]
async fn what_the_handlers_own_logic_fails_on_is_no_targets() {
    let to_stock = |_: u64, _: &_| vec![does("stock", 7, 1)];
    let of = (POLICY, "order");
    let fails = [Fails::Panics];
    let measured = Measured::of(Rule::new(of, to_stock).failing(fails));
    measured.records(1).await;
    let crashed = "- failed ANGZARR_REASON_HANDLER_PANICKED";
    assert_eq!(measured.tries()[0], crashed);

    let rule = Rule::new(of, to_stock).refused(|_| noted(98));
    let measured = Measured::of(rule.failing_told([Fails::With(Code::Internal, "till-broken")]));
    let stock = cover("stock", 7);
    measured.world.desk.answers(&stock, [Does::Refuses]);
    measured.records(1).await;
    let expected = ["stock handled -", "- failed till-broken"];
    assert_eq!(measured.tries()[..2], expected);
}
