//! What a handler is told of a refusal when the stream of the event that led to
//! the command is over (policy_refusal.feature, HANDLER-REFUSED-001): of a
//! deleted one that it was deleted, and nothing that it held; of an ended one
//! its end, where that led to the command. What it compensates with is recorded
//! by neither.

use std::sync::Arc;

use angzarr_embedded::angzarr_ports::tombstone;
use angzarr_embedded::v1::{command_page, AngzarrReason, EventRef, RefusedCommand, Sequence};
use angzarr_embedded::{angzarr_router::page_event, Input};
use tokio::sync::Notify;

use crate::tests::asked_deletes::deleted_untold;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{Race, Refusal};
use crate::tests::compensated::{answers, buy_in, crashes_after, holds};
use crate::tests::deletes::{handed, is_gone};
use crate::tests::ended_streams::ends;
use crate::tests::on_tasks::starts_again;
use crate::tests::over::names_each;
use crate::tests::policies::{last_policy, reaction};
use crate::tests::policy::{bare, locked, Root, Translation};
use crate::tests::policy_facts::the_events_letter;
use crate::tests::refusals::{insufficient_funds, unrecorded};
use crate::tests::world::Coordinator;

const STARTED: &str = "BuyInStarted";
const ENDED: &str = "StreamEnded";
const DECLINE: &str = "RecordHoldDecline";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2298, C-2448
    given(
        r#"^the (policy|reactor) "(\w+)" answered a BuyInStarted event with a HoldFunds command, and the buy-in was then deleted$"#,
        |w, c| {
            holds_on(w, (c.text(0), c.text(1)), STARTED);
            let race = Race::Deletes(buy_in(w));
            let wallet = w.business("wallet");
            wallet.every(|answer| answer.race = Some(race));
            done()
        },
    ),
    when(
        r#"^wallet "p-1" refuses HoldFunds with InsufficientFunds$"#,
        |w, _| {
            Box::pin(async move {
                refuses(w);
                w.begin();
                w.record(&buy_in(w), STARTED, None).await;
            })
        },
    ),
    then(
        r#"^the (?:policy|reactor) "\w+"'s refusal callback is called with the HoldFunds command as it was sent, that refusal, and that the event was deleted, and nothing that the BuyInStarted event held$"#,
        |w, _| {
            let told = callback(w);
            told_of_the_delete(w, &told);
            done()
        },
    ),
    then(
        r#"^"\w+" is asked for its verdict with the HoldFunds command as it was sent, that refusal, and that the event was deleted, and nothing that the BuyInStarted event held$"#,
        |w, _| {
            let script = &w.policies.last().expect("a handler").script;
            let asked = locked(script).asked_of_refusals.clone();
            let [one] = &asked[..] else {
                panic!("asked once: {asked:?}");
            };
            told_of_the_delete(w, one);
            done()
        },
    ),
    then(
        r"^it compensates with its RecordHoldDecline fact, of which the deleted buy-in records nothing, which is logged and alerted, and no dead letter is written$",
        |w, _| {
            unrecorded(w, ("buy-in", DECLINE), AngzarrReason::StreamDeleted);
            assert!(is_gone(w, &buy_in(w)));
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(
        r#"^the (?:policy|reactor) "\w+" is then handed the delete of the buy-in$"#,
        |w, _| {
            let told = [(STARTED, 0), ("StreamDeleted", 1)];
            assert_eq!(handed(w), told.map(|(event, at)| (event.to_string(), at)));
            done()
        },
    ),
    // C-2450
    given(
        r#"^the (policy|reactor) "(\w+)" answered a BuyInStarted event with a HoldFunds command, which wallet "p-1" refused with InsufficientFunds$"#,
        |w, c| {
            holds_on(w, (c.text(0), c.text(1)), STARTED);
            refuses(w);
            done()
        },
    ),
    given(
        r#"^the coordinator crashed before the (?:policy|reactor) "\w+"'s refusal callback had answered, and the buy-in was deleted$"#,
        |w, _| {
            Box::pin(async move {
                let asked = Arc::<Notify>::default();
                let compensates = answers(w, Translation::Never(Arc::clone(&asked)));
                crashes_after(w, usize::MAX, Some(asked)).await;
                answers(w, compensates);
                assert_eq!(holds(w).len(), 1, "it was refused");
                deleted_untold(w, &buy_in(w)).await;
                let script = &w.policies.last().expect("a handler").script;
                locked(script).sources.clear();
            })
        },
    ),
    when(r"^the coordinator runs again$", |w, _| {
        starts_again(w);
        done()
    }),
    then(
        r#"^the (?:policy|reactor) "\w+" is handed the delete of the buy-in, and neither the BuyInStarted event nor the refusal$"#,
        |w, _| {
            assert_eq!(handed(w), [("StreamDeleted".to_string(), 1)]);
            let script = &w.policies.last().expect("a handler").script;
            assert_eq!(locked(script).refusals, []);
            done()
        },
    ),
    then(r"^HoldFunds is not sent again$", |w, _| {
        assert_eq!(holds(w).len(), 1, "sent once");
        done()
    }),
    // C-2451
    given(
        r#"^the (policy|reactor) "(\w+)" answers the end of a buy-in with a HoldFunds command for wallet "p-1"$"#,
        |w, c| {
            holds_on(w, (c.text(0), c.text(1)), ENDED);
            done()
        },
    ),
    when(
        r#"^the buy-in is ended, and wallet "p-1" refuses HoldFunds with InsufficientFunds$"#,
        |w, _| {
            Box::pin(async move {
                refuses(w);
                w.record(&buy_in(w), STARTED, None).await;
                w.begin();
                ends(w, &buy_in(w)).await;
            })
        },
    ),
    then(
        r#"^the (?:policy|reactor) "\w+"'s refusal callback is called with the HoldFunds command as it was sent, that refusal, and the end of the buy-in, which has no contents$"#,
        |w, _| {
            let told = callback(w);
            as_sent(w, &told);
            let trigger = told.trigger.expect("a trigger");
            let events: Vec<_> = trigger.pages.iter().filter_map(page_event).collect();
            let [end] = &events[..] else {
                panic!("the end alone: {events:?}");
            };
            assert_eq!((&*bare(end), end.value.len()), (ENDED, 0));
            done()
        },
    ),
    then(
        r#"^the ended buy-in records nothing of what it compensates with: a dead letter of the (?:policy|reactor) "(\w+)" holds that end, with reason (\w+), and an alert is raised$"#,
        |w, c| {
            assert_eq!(w.pages(&buy_in(w)).len(), 2, "its start and its end");
            the_events_letter(w, ENDED, c.text(1));
            let letter = &w.letters()[0];
            assert_eq!(letter.handler, c.text(0));
            names_each(letter, &[(c.text(1), "buy-in", "the-buy-in")]);
            assert_eq!(w.alerts(), [c.text(1)]);
            done()
        },
    ),
];

/// The background's handler, as the scenario's row has it, answers the buy-in's
/// `event` with a HoldFunds for wallet `p-1`.
fn holds_on(w: &mut Coordinator, (kind, name): (&str, &str), event: &str) {
    let def = w.policies.last_mut().expect("the background's");
    def.name = name.to_string();
    def.reactor = kind == "reactor";
    let hold = reaction(event, "wallet", "HoldFunds", Root::Named("p-1".to_string()));
    locked(&def.script).reactions = vec![hold];
}

/// Every hold is refused.
fn refuses(w: &mut Coordinator) {
    let refusal = Refusal::Typed(insufficient_funds(220, 500));
    let wallet = w.business("wallet");
    wallet.every(|answer| answer.refuse = Some(refusal));
}

/// The one refusal that the handler's callback was handed.
fn callback(w: &Coordinator) -> RefusedCommand {
    let refusals = locked(&w.policies.last().expect("a handler").script)
        .refusals
        .clone();
    let [one] = &refusals[..] else {
        panic!("told once: {refusals:?}");
    };
    one.clone()
}

/// `told` is of the hold as the wallet was handed it, and of the wallet's refusal.
fn as_sent(w: &mut Coordinator, told: &RefusedCommand) {
    let sent = holds(w).remove(0).input();
    assert_eq!(sent, told.command.clone().map(Input::Command));
    assert_eq!(told.refusal, Some(insufficient_funds(220, 500)));
}

/// `told` holds the stream's delete in place of the event, which only the
/// command's causation still names.
fn told_of_the_delete(w: &mut Coordinator, told: &RefusedCommand) {
    as_sent(w, told);
    let trigger = told.trigger.as_ref().expect("a trigger");
    assert_eq!(trigger.cover, Some(buy_in(w)));
    assert_eq!(trigger.pages, w.pages(&buy_in(w)));
    assert!(tombstone::is(&trigger.pages[0]), "{trigger:?}");
    let page = told.command.as_ref().and_then(|book| book.page.as_ref());
    let provenance = page.and_then(|page| page.provenance.as_ref());
    let Some(command_page::Provenance::Produced(produced)) = provenance else {
        panic!("the handler's: {told:?}");
    };
    let event = EventRef {
        stream: Some(buy_in(w)),
        sequence: Some(Sequence::at(0)),
    };
    assert_eq!(produced.causation, Some(event));
    assert_eq!(last_policy(w).name, produced.component);
}
