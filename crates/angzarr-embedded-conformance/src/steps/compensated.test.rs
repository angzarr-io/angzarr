//! A command whose refusal was compensated is not sent again
//! (policy_refusal.feature, HANDLER-REFUSED-002): the buy-in's own stream says
//! whether its hold was declined, whatever ended the process, or kept the event
//! from being saved as handled, after that.

use std::sync::Arc;

use angzarr_embedded::v1::Cover;
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use tokio::sync::Notify;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{recorded, rejection, Delivered};
use crate::tests::catch_up::Yielding;
use crate::tests::dead_letter_queue::puts_back;
use crate::tests::failed_messages::away;
use crate::tests::policies::{last_policy, reaction};
use crate::tests::policy::{bare, locked, Root, Translation};
use crate::tests::world::{package, root, Coordinator};

const STARTED: &str = "BuyInStarted";
const HOLD: &str = "HoldFunds";
const DECLINE: &str = "RecordHoldDecline";
/// The other message that answers the buy-in's start, and its wallet.
const NOTE: &str = "NoteBuyIn";
const OTHER: &str = "p-2";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a policy "\w+" that answers BuyInStarted with a HoldFunds command, which wallet "([\w-]+)" refused with InsufficientFunds$"#,
        |w, c| {
            let hold = reaction(STARTED, "wallet", HOLD, Root::Named(c.arg(0)));
            locked(&w.policies.last().expect("a policy").script).reactions = vec![hold];
            let wallet = w.business("wallet");
            wallet.declare_refusal(HOLD, "InsufficientFunds");
            let refusal = rejection(&package("wallet"), "InsufficientFunds");
            wallet.every(|answer| answer.refuse = Some(refusal));
            done()
        },
    ),
    given(
        r"^its refusal callback compensated with the RecordHoldDecline fact, which the buy-in recorded, and the coordinator crashed before the BuyInStarted event was saved as handled$",
        |w, _| {
            Box::pin(async move {
                // The event's own, and the fact's; the next is the position's.
                crashes_after(w, 2, None).await;
                assert_eq!(held(w), [STARTED, recorded(DECLINE)]);
            })
        },
    ),
    given(
        r"^its refusal callback compensated with the RecordHoldDecline fact, which the buy-in recorded, and the BuyInStarted event left a dead letter, since another message that answers it could not be delivered$",
        |w, _| {
            Box::pin(async move {
                let note = reaction(STARTED, "wallet", NOTE, Root::Named(OTHER.to_string()));
                let script = Arc::clone(&w.policies.last().expect("a policy").script);
                locked(&script).reactions.push(note);
                (w.business("wallet")).turns_away(Some((root(OTHER), away())));
                w.begin();
                w.record(&buy_in(w), STARTED, None).await;
                assert_eq!(held(w), [STARTED, recorded(DECLINE)]);
                assert_eq!(w.letters().len(), 1);
            })
        },
    ),
    given(
        r"^its (refusal callback had not answered yet|refusal callback had compensated with nothing|compensation had not been recorded yet), and the coordinator crashed before the BuyInStarted event was saved as handled$",
        |w, c| {
            Box::pin(async move {
                match c.text(0) {
                    "refusal callback had not answered yet" => {
                        let asked = Arc::<Notify>::default();
                        let compensates = answers(w, Translation::Never(Arc::clone(&asked)));
                        crashes_after(w, usize::MAX, Some(asked)).await;
                        answers(w, compensates);
                    }
                    "refusal callback had compensated with nothing" => {
                        answers(w, Translation::Nothing);
                        crashes_after(w, 1, None).await;
                    }
                    _ => crashes_after(w, 1, None).await,
                }
                assert_eq!(held(w), [STARTED]);
            })
        },
    ),
    given(
        r#"^wallet "([\w-]+)" has since recorded a deposit that (?:would cover|covers) the hold$"#,
        |w, c| {
            Box::pin(async move {
                w.business("wallet").every(|answer| answer.refuse = None);
                let wallet = w.cover("wallet", c.text(0));
                w.record(&wallet, "FundsDeposited", None).await;
            })
        },
    ),
    when(
        r"^the coordinator starts again, and the buy-in records another event$",
        |w, _| Box::pin(async move { w.record(&buy_in(w), "BuyInNoted", None).await }),
    ),
    when(
        r"^that message can be delivered, and the dead letter is put back$",
        |w, _| {
            Box::pin(async move {
                w.business("wallet").turns_away(None);
                let policy = last_policy(w).name;
                puts_back(w, Some(Which::Handler(policy))).await;
                let noted = w.pages(&w.cover("wallet", OTHER));
                assert_eq!(noted.len(), 1, "the other message is delivered");
            })
        },
    ),
    then(
        r"^HoldFunds is not sent again, and the refusal callback is not called again$",
        |w, _| {
            assert_eq!(holds(w).len(), 1, "sent once");
            let script = &w.policies.last().expect("a policy").script;
            assert_eq!(locked(script).refusals.len(), 1, "told once");
            done()
        },
    ),
    then(
        r#"^HoldFunds is sent again under the same id, and wallet "([\w-]+)" records the hold once$"#,
        |w, c| {
            let ids: Vec<_> = (holds(w).iter())
                .map(|sent| sent.command()?.command.page.as_ref()?.command_id.clone())
                .collect();
            let [first, again] = &ids[..] else {
                panic!("sent twice: {ids:?}");
            };
            assert!(first.is_some());
            assert_eq!(first, again);
            assert_eq!(holds_of(w, c.text(0)), 1);
            done()
        },
    ),
    then(
        r#"^wallet "([\w-]+)" holds nothing for it, the buy-in holds one RecordHoldDecline, and the position of "(\w+)" is past the BuyInStarted event$"#,
        |w, c| {
            assert_eq!(holds_of(w, c.text(0)), 0);
            ends(w, 1, c.text(1));
            done()
        },
    ),
    then(
        r#"^the buy-in holds no RecordHoldDecline, and the position of "(\w+)" is past the BuyInStarted event$"#,
        |w, c| {
            ends(w, 0, c.text(0));
            done()
        },
    ),
];

/// The buy-in holds `declines`, and `policy` has handled its start.
fn ends(w: &Coordinator, declines: usize, policy: &str) {
    let held = held(w);
    let declined = held.iter().filter(|event| **event == recorded(DECLINE));
    assert_eq!(declined.count(), declines, "{held:?}");
    assert!(w.position(policy, &buy_in(w)) >= 1);
    assert_eq!(w.letters(), []);
}

/// The scenario's buy-in.
pub(crate) fn buy_in(w: &Coordinator) -> Cover {
    w.cover("buy-in", "the-buy-in")
}

/// The policy's callback answers so from now on; what it answered before.
pub(crate) fn answers(w: &Coordinator, translation: Translation) -> Translation {
    let script = &w.policies.last().expect("a policy").script;
    let before = locked(script).translation.replace(translation);
    before.expect("the background's")
}

/// The buy-in starts, and the process ends at the first write after `written`
/// streams were written, or once `asked` is told.
pub(crate) async fn crashes_after(w: &mut Coordinator, written: usize, asked: Option<Arc<Notify>>) {
    w.begin();
    let start = w.command(&buy_in(w), &format!("Record{STARTED}"));
    let ends = asked.unwrap_or_default();
    let mut store = Yielding::over(&w.store);
    store.ends = Some(Arc::clone(&ends));
    store.ends_after = Some(written);
    tokio::select! {
        () = ends.notified() => {}
        () = w.handle_over(&store, start) => panic!("the process ended first"),
    }
    assert_eq!(w.position(&last_policy(w).name, &buy_in(w)), 0);
    // What it remembered went with it.
    w.memory = Arc::default();
}

/// The types of the events that `stream` holds.
fn events(w: &Coordinator, stream: &Cover) -> Vec<String> {
    (w.pages(stream).iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect()
}

/// The types of the events that the buy-in holds.
fn held(w: &Coordinator) -> Vec<String> {
    events(w, &buy_in(w))
}

/// Every HoldFunds that a wallet's logic was handed.
pub(crate) fn holds(w: &mut Coordinator) -> Vec<Delivered> {
    let mut delivered = w.business("wallet").delivered();
    delivered.retain(|one| one.payload().is_some_and(|any| bare(&any) == HOLD));
    delivered
}

/// How many holds `wallet` recorded.
fn holds_of(w: &Coordinator, wallet: &str) -> usize {
    let events = events(w, &w.cover("wallet", wallet));
    events
        .iter()
        .filter(|event| **event == recorded(HOLD))
        .count()
}
