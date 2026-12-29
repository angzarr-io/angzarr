//! A refused policy command answered by the policy's one HandleRefusal
//! callback (policy_refusal.feature; decisions 46 #5 and 14.89): the
//! target's typed refusal, and the callback's compensation, one fact for the
//! stream whose event caused the command, which the coordinator checks,
//! addresses and stamps, its id derived from the refused command's (decision
//! 14.145). A failure of any other class never reaches HandleRefusal.

use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::v1::{Cover, RefusedCommand};
use angzarr_embedded::{Any, Input};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{recorded, Delivered, Race, Refusal};
use crate::tests::deletes::is_gone;
use crate::tests::ended_streams::ends;
use crate::tests::over::names_each;
use crate::tests::policies::{last_policy, reaction};
use crate::tests::policy::{bare, internal, locked, payload, Root, Translation};
use crate::tests::policy_facts::the_events_letter;
use crate::tests::world::Coordinator;

/// The refusal object a wallet refuses with, as the wire carries it:
/// `available` and `requested`, varint fields 1 and 2.
fn insufficient_funds(available: u64, requested: u64) -> Any {
    fn varint(mut n: u64, out: &mut Vec<u8>) {
        while n >= 0x80 {
            out.push((n as u8) | 0x80);
            n >>= 7;
        }
        out.push(n as u8);
    }
    let mut value = Vec::new();
    for (tag, n) in [(0x08, available), (0x10, requested)] {
        if n > 0 {
            value.push(tag);
            varint(n, &mut value);
        }
    }
    Any {
        type_url: payload("wallet", "InsufficientFunds").type_url,
        value: value.into(),
    }
}

/// The payload of a delivery's fact, if it is one.
fn fact_payload(delivered: &Delivered) -> Option<Any> {
    delivered.is_fact().then(|| delivered.payload()).flatten()
}

/// The facts delivered to `aggregate` (of type `name`, any when empty).
fn facts(w: &mut Coordinator, aggregate: &str, name: &str) -> Vec<Delivered> {
    w.business(aggregate)
        .delivered()
        .into_iter()
        .filter(|d| fact_payload(d).is_some_and(|p| name.is_empty() || bare(&p) == name))
        .collect()
}

/// The policy that builds HoldFunds, and its script.
fn holds_funds(w: &Coordinator) -> &crate::tests::world::PolicyDef {
    w.policies
        .iter()
        .find(|p| p.name == "BuyInToWallet")
        .expect("BuyInToWallet")
}

/// The policy named `name`.
fn named_policy<'w>(w: &'w Coordinator, name: &str) -> &'w crate::tests::world::PolicyDef {
    w.policies
        .iter()
        .find(|p| p.name == name)
        .unwrap_or_else(|| panic!("the policy {name}"))
}

/// The buy-in that is deleted while its hold is refused.
pub(crate) const BUY_IN: &str = "the-buy-in";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a "wallet" aggregate whose HoldFunds lists the refusal InsufficientFunds, and refuses with it when funds are short$"#,
        |w, _| {
            wallet(w);
            done()
        },
    ),
    given(
        r#"^"(\w+)"'s one refusal callback answers an? (\w+) refusal of (\w+) with the (\w+) fact for the trigger's root$"#,
        |w, c| {
            one_callback(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    when(
        r#"^"([\w-]+)" records (BuyInStarted|BuyInCancelled) (?:for \d+ from|for|from) wallet "([\w-]+)"(?: under correlation "([^"]+)")?$"#,
        |w, c| {
            Box::pin(async move { records_buy_in(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await })
        },
    ),
    given(
        r#"^the (policy|reactor) "(\w+)" answers (\w+) with a HoldFunds command of 100 for wallet "([\w-]+)" and one of 500 for wallet "([\w-]+)"$"#,
        |w, c| {
            w.policies.last_mut().expect("the background's").name = c.arg(1);
            w.policies.last_mut().expect("the background's").reactor = c.text(0) == "reactor";
            let mut script = locked(&named_policy(w, c.text(1)).script);
            let hold = |to| reaction(c.text(2), "wallet", "HoldFunds", Root::Named(to));
            script.reactions = vec![hold(c.arg(3)), hold(c.arg(4))];
            done()
        },
    ),
    given(
        r"^its refusal callback compensates InsufficientFunds with the (\w+) fact, naming no target$",
        |w, c| {
            let name = last_policy(w).name;
            one_callback(w, name, String::new(), String::new(), c.arg(0));
            done()
        },
    ),
    // The first hold is taken, and the second asks for more than there is.
    given(r"^each of the two wallets has 220 available$", |w, _| {
        let refusal = Refusal::Typed(insufficient_funds(220, 500));
        w.business("wallet")
            .declare_refusal("HoldFunds", "InsufficientFunds");
        w.business("wallet")
            .nth(2, |answer| answer.refuse = Some(refusal));
        done()
    }),
    when(
        r#"^"([\w-]+)" root "([^"]+)" records (\w+) under correlation "([^"]+)"$"#,
        |w, c| {
            Box::pin(async move {
                w.begin();
                let cover = w.cover(c.text(0), c.text(1));
                w.record(&cover, c.text(2), Some(c.text(3))).await;
            })
        },
    ),
    then(
        r#"^wallet "([\w-]+)" records the hold of 100, and wallet "([\w-]+)" nothing of the 500$"#,
        |w, c| {
            for (name, held) in [(c.text(0), 1), (c.text(1), 0)] {
                let recorded = events_of(w, &w.cover("wallet", name));
                let holds = recorded.iter().filter(|event| *event == "HoldFunds");
                assert_eq!(holds.count(), held, "{name}: {recorded:?}");
            }
            done()
        },
    ),
    then(
        r#"^the (?:policy|reactor) "(\w+)"'s refusal callback is called once, with the (\w+) event and all its contents, the HoldFunds command of 500 as it was sent, and an? (\w+) with available (\d+) and requested (\d+), and no text$"#,
        |w, c| {
            called_once(w, c.arg(0), c.arg(1));
            receives_refusal(w, c.arg(0), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    then(
        r#"^"([\w-]+)" root "([^"]+)" records (\w+) once, its provenance produced, naming the (\w+) event and the (?:policy|reactor) "(\w+)", under that correlation, and no other stream records anything because of the refusal$"#,
        |w, c| {
            answer_recorded(w, (c.text(0), c.text(1)), c.text(2), (c.text(3), c.text(4)));
            done()
        },
    ),
    then(
        r"^neither HoldFunds command is sent again or dead-lettered$",
        |w, _| {
            assert_eq!(hold_commands(w).len(), 2, "each sent once");
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    given(
        r#"^"(\w+)" answers (\w+) with a (\w+) for wallet "([\w-]+)", a command that lists (InsufficientFunds|no refusal)$"#,
        |w, c| {
            let command = c.text(2);
            if c.text(4) != "no refusal" {
                w.business("wallet").declare_refusal(command, c.text(4));
            }
            let mut script = locked(&named_policy(w, c.text(0)).script);
            script.reactions = vec![reaction(
                c.text(1),
                "wallet",
                command,
                Root::Named(c.arg(3)),
            )];
            done()
        },
    ),
    given(
        r#"^wallet "[\w-]+"'s business code fails on it with (?:INTERNAL|its own key (\w+), meant as a refusal)$"#,
        |w, c| {
            let error = match c.text(0) {
                "" => internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"),
                key => CodedError::bug(key, []),
            };
            w.business("wallet")
                .every(|answer| answer.refuse = Some(error.into()));
            done()
        },
    ),
    then(
        r"^the (\w+) is not sent again, a dead letter holds the (\w+) event, its reason (\w+), and an alert is raised$",
        |w, c| {
            let sent = w.business("wallet").delivered();
            let sent = (sent.iter()).filter_map(Delivered::command);
            assert_eq!(sent.count(), 1, "{} sent once", c.text(0));
            the_events_letter(w, c.text(1), c.text(2));
            assert_eq!(w.alerts().len(), 1, "{:?}", w.alerts());
            done()
        },
    ),
    // C-2298
    given(
        r#"^"(\w+)" answered an? (\w+) event with an? (\w+) command, and the buy-in was then deleted$"#,
        |w, c| {
            let def = named_policy(w, c.text(0));
            let answers = locked(&def.script).reactions.clone();
            let [one] = &answers[..] else {
                panic!("one command: {answers:?}");
            };
            assert_eq!((&*one.on, &*one.command), (c.text(1), c.text(2)));
            let buy_in = w.cover("buy-in", BUY_IN);
            w.business("wallet")
                .every(|answer| answer.race = Some(Race::Deletes(buy_in)));
            done()
        },
    ),
    when(r#"^wallet "([\w-]+)" refuses (\w+) with (\w+)$"#, |w, c| {
        Box::pin(async move {
            assert_eq!((c.text(1), c.text(2)), ("HoldFunds", "InsufficientFunds"));
            let refusal = Refusal::Typed(insufficient_funds(220, 500));
            w.business("wallet")
                .every(|answer| answer.refuse = Some(refusal));
            let (buy_in, wallet) = ("buy-in".to_string(), c.arg(0));
            records_buy_in(
                w,
                buy_in,
                "BuyInStarted".to_string(),
                wallet,
                BUY_IN.to_string(),
            )
            .await;
        })
    }),
    then(
        r"^the deleted buy-in records nothing, which is logged and alerted, and no dead letter is written$",
        |w, _| {
            assert!(is_gone(w, &w.cover("buy-in", BUY_IN)));
            assert_eq!(w.alerts(), ["ANGZARR_REASON_STREAM_PURGED"]);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    // C-2451
    given(
        r#"^the (policy|reactor) "(\w+)" answers the end of a buy-in with a HoldFunds command for wallet "([\w-]+)"$"#,
        |w, c| {
            let def = w.policies.last_mut().expect("the background's");
            def.name = c.arg(1);
            def.reactor = c.text(0) == "reactor";
            let hold = reaction("StreamEnded", "wallet", "HoldFunds", Root::Named(c.arg(2)));
            locked(&def.script).reactions = vec![hold];
            done()
        },
    ),
    when(
        r#"^the buy-in is ended, and wallet "[\w-]+" refuses HoldFunds with InsufficientFunds$"#,
        |w, _| {
            Box::pin(async move {
                let refusal = Refusal::Typed(insufficient_funds(220, 500));
                w.business("wallet")
                    .every(|answer| answer.refuse = Some(refusal));
                let buy_in = w.cover("buy-in", BUY_IN);
                w.record(&buy_in, "BuyInStarted", None).await;
                w.begin();
                ends(w, &buy_in).await;
            })
        },
    ),
    then(
        r#"^the (?:policy|reactor) "(\w+)"'s refusal callback is called with the HoldFunds command as it was sent, that refusal, and the end of the buy-in, which has no contents$"#,
        |w, c| {
            let told = the_translation(w, c.text(0));
            let sent = w.business("wallet").delivered().remove(0).input();
            assert_eq!(sent, told.command.map(Input::Command));
            assert_eq!(told.refusal, Some(insufficient_funds(220, 500)));
            let trigger = told.trigger.expect("a trigger");
            let events: Vec<_> = trigger.pages.iter().filter_map(page_event).collect();
            let [end] = &events[..] else {
                panic!("the end alone: {events:?}");
            };
            assert_eq!((&*bare(end), end.value.len()), ("StreamEnded", 0));
            done()
        },
    ),
    then(
        r#"^the ended buy-in records nothing of what it compensates with: a dead letter of the (?:policy|reactor) "(\w+)" holds that end, with reason (\w+), and an alert is raised$"#,
        |w, c| {
            let buy_in = w.cover("buy-in", BUY_IN);
            assert_eq!(w.pages(&buy_in).len(), 2, "its start and its end");
            the_events_letter(w, "StreamEnded", c.text(1));
            let letter = &w.letters()[0];
            assert_eq!(letter.handler, c.text(0));
            names_each(letter, &[(c.text(1), "buy-in", BUY_IN)]);
            assert_eq!(w.alerts(), [c.text(1)]);
            done()
        },
    ),
    then(r#"^"(\w+)"'s refusal callback is not called$"#, |w, c| {
        assert_eq!(locked(&named_policy(w, c.text(0)).script).refusals, []);
        done()
    }),
];

fn wallet(w: &mut Coordinator) {
    w.aggregate("wallet");
}

fn one_callback(
    w: &mut Coordinator,
    name: String,
    _refusal: String,
    _command: String,
    fact: String,
) {
    locked(&named_policy(w, &name).script).translation = Some(Translation::Fact(fact));
}

async fn records_buy_in(
    w: &mut Coordinator,
    name: String,
    event: String,
    wallet: String,
    correlation: String,
) {
    let correlation = if correlation.is_empty() {
        "the-buy-in".to_string()
    } else {
        correlation
    };
    let def = holds_funds(w);
    for reaction in locked(&def.script).reactions.iter_mut() {
        reaction.root = Root::Named(wallet.clone());
    }
    w.begin();
    let aggregate = w.aggregate_of(&name);
    let cover = w.cover(&aggregate, &correlation);
    w.record(&cover, &event, Some(&correlation)).await;
}

/// The one HandleRefusal request the policy was handed: the refused command.
fn the_translation(w: &Coordinator, name: &str) -> RefusedCommand {
    let script = locked(&named_policy(w, name).script);
    assert_eq!(script.refusals.len(), 1, "{:?}", script.refusals);
    script.refusals[0].clone()
}

/// Decoded varint fields 1 and 2 of an InsufficientFunds.
fn funds(object: &Any) -> (u64, u64) {
    let (mut available, mut requested) = (0, 0);
    let mut bytes = object.value.iter().copied();
    while let Some(tag) = bytes.next() {
        let mut n = 0u64;
        let mut shift = 0;
        for byte in bytes.by_ref() {
            n |= u64::from(byte & 0x7f) << shift;
            shift += 7;
            if byte < 0x80 {
                break;
            }
        }
        match tag {
            0x08 => available = n,
            0x10 => requested = n,
            _ => {}
        }
    }
    (available, requested)
}

fn receives_refusal(
    w: &mut Coordinator,
    name: String,
    refusal: String,
    available: u64,
    requested: u64,
) {
    let translation = the_translation(w, &name);
    let refused = translation.refusal.expect("a refusal");
    assert_eq!(bare(&refused), refusal);
    assert_eq!(funds(&refused), (available, requested));
}

/// The bare types of the events `cover` recorded since the first when.
pub(crate) fn events_of(w: &Coordinator, cover: &Cover) -> Vec<String> {
    (w.persisted(cover).iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect()
}

/// Every HoldFunds the wallet's business code was handed.
fn hold_commands(w: &mut Coordinator) -> Vec<Delivered> {
    let delivered = w.business("wallet").delivered();
    (delivered.into_iter())
        .filter(|d| d.payload().is_some_and(|any| bare(&any) == "HoldFunds"))
        .collect()
}

/// `name`'s callback was handed one refusal: the trigger's book, holding
/// `event`, and the second hold as the wallet was handed it.
fn called_once(w: &mut Coordinator, name: String, event: String) {
    let refused = the_translation(w, &name);
    let trigger = refused.trigger.expect("a trigger");
    let events: Vec<String> = (trigger.pages.iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(bare)
        .collect();
    assert_eq!(events, [event]);
    let kept = w.pages(trigger.cover.as_ref().expect("its stream"));
    assert!(kept.contains(&trigger.pages[0]), "with all its contents");
    let sent = refused.command.expect("the refused command");
    let holds = hold_commands(w);
    assert_eq!(holds[1].input(), Some(Input::Command(sent)));
}

/// The one fact the refusal was answered with: `fact`, recorded once on
/// `aggregate`'s stream `root` by the policy `component` because of
/// `event`, in its correlation; and nothing else recorded because of it.
fn answer_recorded(
    w: &mut Coordinator,
    (aggregate, root): (&str, &str),
    fact: &str,
    (event, component): (&str, &str),
) {
    let answers: Vec<Delivered> = (["wallet", "buy-in"].iter())
        .flat_map(|aggregate| facts(w, aggregate, ""))
        .collect();
    let [answer] = &answers[..] else {
        panic!("one fact: {answers:?}");
    };
    let cover = w.cover(aggregate, root);
    assert_eq!(answer.cover(), Some(cover.clone()));
    let events = events_of(w, &cover);
    let of_fact = events.iter().filter(|event| *event == recorded(fact));
    assert_eq!(of_fact.count(), 1, "{events:?}");
    let produced = answer.produced().expect("produced");
    assert_eq!(produced.component, component);
    let cause = produced.causation.expect("a causation");
    let trigger = cause.stream.expect("its stream");
    let at = cause.sequence.map_or(0, |at| at.sequence);
    let page = (w.pages(&trigger).into_iter())
        .find(|page| page.plain_sequence() == at)
        .expect("the trigger");
    let named = angzarr_embedded::angzarr_router::page_event(&page).map(bare);
    assert_eq!(named.as_deref(), Some(event));
    let Some(Input::Fact(book)) = answer.input() else {
        panic!("a fact");
    };
    let correlation = page.meta.and_then(|meta| meta.correlation_id);
    assert_eq!(book.page.and_then(|page| page.correlation_id), correlation);
}
