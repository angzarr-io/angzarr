//! A chain of reactions that goes on past the limit (HANDLER-SEND-003): whatever
//! kind of handler sends, and whatever it sends, nothing of that answer goes, and
//! the event that it answers is a dead letter.

use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU64, Ordering};

use super::direct_tests::{
    deletes, does, message, noted, notes, rings, Does, Rule, World, HOUR, POLICY,
};
use crate::angzarr_router::cpb;
use crate::toys::{at, cover, why_failed};
use crate::v1::handler_result::Outcome;
use crate::v1::HandlerResult;
use crate::{CommandBookExt as _, OnRetryable, Registry, Settings};

const EXCEEDED: &str = "ANGZARR_REASON_HOP_COUNT_EXCEEDED";

/// `rules`, their platform setting a limit of `hops` and what it says of tries by
/// itself.
fn limited(hops: u32, rules: impl IntoIterator<Item = Rule>) -> World {
    let hops = NonZeroU32::new(hops).expect("not 0");
    let tries = OnRetryable::default().max_retries;
    let set = |settings: Settings| settings.max_hops(hops);
    World::set(Registry::new(), tries, rules, set)
}

/// The kinds of handler that send, each answering as `rule` does.
fn kinds(rule: impl Fn() -> Rule) -> [Rule; 3] {
    [rule(), rule().reactor(), rule().done_before()]
}

/// Why (ruling 595): a limit that some kind of message slipped by would leave rings
/// of that kind without an end; and a part of the answer sent would be sent once for
/// each time that the event is given again.
#[tokio::test(start_paused = true)]
async fn nothing_of_an_answer_past_the_limit_is_sent_whatever_it_holds() {
    let sent: [fn() -> cpb::Output; 4] = [
        || does("stock", 9, 1),
        || notes("stock", 9, 1),
        || rings("stock", 9, 1),
        || deletes(cover("stock", 9)),
    ];
    for one in sent {
        let second = || {
            let answers = move |_, stream: &_| match *stream == cover("stock", 7) {
                true => vec![notes("stock", 8, 1), one()],
                false => Vec::new(),
            };
            Rule::new(("StockToStock", "stock"), answers).deleting()
        };
        for second in kinds(second) {
            // The order's event is a client's, at 0, and stock 7's one hop from it.
            let first = Rule::new((POLICY, "order"), |_, _| vec![does("stock", 7, 1)]);
            let world = limited(1, [first, second]);
            let live = world.started().await;
            world.records("order", 1, 10).await;
            live.quiet().await;
            assert_eq!(world.recorded("stock", 7), [1], "at the limit");
            for n in [8, 9] {
                assert_eq!(world.desk.reached(&cover("stock", n)), [], "past it");
            }
            assert_eq!(world.letter(), (0, EXCEEDED.to_string(), 1), "no retry");
            assert_eq!(world.letters()[0].stream, cover("stock", 7));
            assert_eq!(world.alerts(), 1);
            assert_eq!(world.stands_at(1), 1, "the order's own is handled");
        }
    }
}

/// Why (ruling 595): handlers can lead back to each other through a refusal too. What
/// answers one is as far from the beginning as the command that was refused, so it is
/// recorded at the limit, and the event it records leads no further. (Each ring here
/// ends by itself far past the limit, so that a test of a broken one ends too.)
#[tokio::test(start_paused = true)]
async fn a_ring_that_goes_through_refusals_is_stopped() {
    let again = || {
        let last = AtomicU64::new(10);
        let rule = Rule::new((POLICY, "order"), |value, _| match value {
            ..50 => vec![does("stock", 7, value)],
            _ => Vec::new(),
        });
        rule.refused(move |_| noted(last.fetch_add(1, Ordering::SeqCst) + 1))
    };
    for rule in [again(), again().reactor()] {
        let world = limited(3, [rule]);
        let stock = cover("stock", 7);
        world.desk.answers(&stock, [Does::Refuses; 50]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        live.quiet().await;
        assert_eq!(world.recorded("order", 1), [10, 11, 12, 13]);
        assert_eq!(world.desk.reached(&stock).len(), 3);
        assert_eq!(world.letter(), (3, EXCEEDED.to_string(), 1));
        assert_eq!(world.stands_at(1), 3);
    }
}

/// Why: a caller who waits for a handler that answers itself without end learns why
/// it stopped, as he learns of any other failure, and does not wait out his time.
#[tokio::test(start_paused = true)]
async fn a_caller_who_waits_is_told_of_the_limit() {
    let rule = Rule::new((POLICY, "order"), |value, _| match value {
        ..50 => vec![notes("order", 1, value + 1)],
        _ => Vec::new(),
    });
    let world = limited(3, [rule]);
    let _live = world.started().await;
    let book = crate::v1::CommandBook::command(cover("order", 1), message("order", "Do", 10));
    let book = book.with_id(crate::toys::command_id(1));
    let began = tokio::time::Instant::now();
    let [outcome] = world.waits_for([POLICY], (book, at(1))).await;
    assert!(began.elapsed() < HOUR, "no wait ended it");
    let Outcome::Failed(_) = &outcome else {
        panic!("its error: {outcome:?}");
    };
    let failed = HandlerResult {
        handler: POLICY.to_string(),
        outcome: Some(outcome),
    };
    let why = why_failed(&failed);
    assert_eq!(why["cause"], EXCEEDED, "{why:?}");
    assert_eq!(world.recorded("order", 1), [10, 11, 12, 13]);
}
