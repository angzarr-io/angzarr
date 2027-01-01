//! Messages of a handler to a stream that is over, ended or deleted, and the dead
//! letter that each such event leaves behind its handler (policy_facts.feature,
//! HANDLER-FAILURE-001; dead_letter_queue.feature): what it says, that it holds
//! nothing up, and what an operator can do with it.

use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::log;
use angzarr_embedded::v1::Diagnostic;
use angzarr_embedded::Letter;

use crate::tests::answer::status;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::dead_letter_queue::{id_of, numbered, puts_back};
use crate::tests::deletes::deletes;
use crate::tests::ended_streams::ends;
use crate::tests::failed_messages::{from_orders, goes_on, waits};
use crate::tests::handler_deletes::was_handed;
use crate::tests::policies::{arm_of, last_policy, of_its_rows_kind, quoted, reaction, reacts};
use crate::tests::policy::{bare, internal, locked, Reaction, Root};
use crate::tests::policy_facts::reached;
use crate::tests::world::{root, Coordinator};
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;

const PLACED: &str = "OrderPlaced";
const RESERVE: &str = "ReserveStock";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-1487
    given(
        r#"^the (?:policy|reactor) "(\w+)" of aggregate "order", and the "inventory" stream "([\w-]+)", which was (ended|deleted)$"#,
        |w, c| {
            Box::pin(async move {
                w.policy(c.text(0), "order", "inventory");
                of_its_rows_kind(w);
                is_over(w, c.text(1), c.text(2)).await;
            })
        },
    ),
    given(
        r#"^order "([\w-]+)" records (\w+) and then (\w+), and the (?:policy|reactor) "(\w+)" answers \w+ with a (\w+) (command|fact) for "([\w-]+)"$"#,
        |w, c| {
            let sent = Reaction {
                arm: arm_of(c.text(5)),
                ..reaction(c.text(1), "inventory", c.text(4), Root::Named(c.arg(6)))
            };
            reacts(w, &from_orders(c.arg(3)), sent);
            let order = w.cover("order", c.text(0));
            w.write(&order, &[c.text(1), c.text(2)]);
            done()
        },
    ),
    when(
        r#"^the (?:policy|reactor) "\w+" is handed the events of order "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                w.hears_of(&[order]).await;
            })
        },
    ),
    then(
        r#"^the \w+ (command|fact) is sent once, and one dead letter of the (?:policy|reactor) "(\w+)" holds the (\w+) event, with reason (\w+) naming "([\w-]+)" "([\w-]+)", and an alert is raised once$"#,
        |w, c| {
            let sent = match c.text(0) {
                "fact" => log::FACT,
                _ => log::COMMAND,
            };
            // Each that is not taken has one line.
            let told = w.logged.of(sent);
            assert_eq!(told.len(), 1, "sent once: {told:?}");
            let letter = the_letter(w, c.text(1), c.text(2));
            let over = (c.text(3), c.text(4), c.text(5));
            names_each(&letter, &[over]);
            assert_eq!(w.alerts(), [c.text(3)]);
            done()
        },
    ),
    then(
        r#"^the (?:policy|reactor) "(\w+)" is not told that "[\w-]+" is over: nothing comes back to it as a refusal$"#,
        |w, c| {
            let script = w.policy(c.text(0), "order", "inventory");
            assert_eq!(locked(&script).refusals, []);
            done()
        },
    ),
    then(
        r#"^the (?:policy|reactor) "(\w+)" handles the (\w+) event, with no further event needed$"#,
        |w, c| {
            assert!(was_handed(w, c.text(1)));
            assert_eq!(w.position(c.text(0), &w.order()), 2);
            done()
        },
    ),
    // C-2521
    given(
        r#"^a policy "(\w+)" that answers (\w+) with a (\w+) command for "inventory" "([\w-]+)", which was (ended|deleted), and one for "inventory" "([\w-]+)", which was (ended|deleted)$"#,
        |w, c| {
            Box::pin(async move {
                for (stock, over) in [(3, 4), (5, 6)] {
                    let sent =
                        reaction(c.text(1), "inventory", c.text(2), Root::Named(c.arg(stock)));
                    reacts(w, &from_orders(c.arg(0)), sent);
                    is_over(w, c.text(stock), c.text(over)).await;
                }
            })
        },
    ),
    then(
        r#"^one dead letter of "(\w+)" holds the (\w+) event$"#,
        |w, c| {
            the_letter(w, c.text(0), c.text(1));
            done()
        },
    ),
    then(
        r#"^it says that "([\w-]+)" was ended and that "([\w-]+)" was deleted, and holds neither command$"#,
        |w, c| {
            let [letter] = &w.letters()[..] else {
                panic!("one: {:?}", w.letters());
            };
            let ended = ("ANGZARR_REASON_STREAM_ENDED", "inventory", c.text(0));
            let deleted = ("ANGZARR_REASON_STREAM_DELETED", "inventory", c.text(1));
            names_each(letter, &[ended, deleted]);
            assert!(!format!("{letter:?}").contains(RESERVE), "{letter:?}");
            done()
        },
    ),
    // C-2504, C-2505
    given(
        r#"^(?:dead letter (\d+)|a dead letter) of the policy "(\w+)" holds the (\w+) event of order "([\w-]+)", for which it had sent a (\w+) command to (?:"inventory" "([\w-]+)", which|a stream that) was ended$"#,
        |w, c| {
            Box::pin(async move {
                let stock = Some(c.text(5)).filter(|stock| !stock.is_empty());
                let message = (c.text(4), stock.unwrap_or("inv-7"));
                leaves_a_letter(w, c.text(1), (c.text(3), c.text(2)), message).await;
                let order = w.cover("order", c.text(3));
                if !c.text(0).is_empty() {
                    numbered(w, c.arg(0), (c.text(1), &order));
                }
                w.dlq.before = w.letters();
            })
        },
    ),
    given(
        r#"^"(\w+)" has since handled the (\w+) event of that order$"#,
        |w, c| {
            Box::pin(async move {
                w.record(&w.order(), c.text(1), None).await;
                assert_eq!(w.position(c.text(0), &w.order()), 2);
                forgets(w);
            })
        },
    ),
    when(
        r"^<the logic>, and the operator puts back dead letter (\d+)$",
        |w, c| {
            Box::pin(async move {
                if w.row["the logic"] != "nothing has changed" {
                    let corrected = &w.row["the logic"];
                    let stock = quoted(corrected).pop().expect("the stock it names");
                    assert!(corrected.contains(PLACED), "{corrected}");
                    let sent = reaction(PLACED, "inventory", RESERVE, Root::Named(stock));
                    let script = &w.policies.last().expect("the policy").script;
                    locked(script).reactions = vec![sent];
                }
                let which = Which::Id(w.dlq.id(c.arg(0)));
                puts_back(w, Some(which)).await;
            })
        },
    ),
    then(
        r"^dead letter (\d+) is gone, and a new dead letter holds the event, with reason (\w+), and an alert is raised$",
        |w, c| {
            let [letter] = &w.letters()[..] else {
                panic!("one: {:?}", w.letters());
            };
            assert_ne!(id_of(letter), w.dlq.id(c.arg(0)));
            assert_eq!(letter.failure.reasons.items[0].code, c.text(1));
            assert_eq!(w.alerts(), [c.text(1), c.text(1)], "one for each");
            done()
        },
    ),
    then(
        r#"^dead letter \d+ is gone, and "inventory" "([\w-]+)" records the reservation, and no dead letter holds the event$"#,
        |w, c| {
            let stock = w.cover("inventory", c.text(0));
            assert_eq!(w.pages(&stock).len(), 1);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(r#"^"\w+" is not handed (\w+) again$"#, |w, c| {
        assert!(was_handed(w, PLACED), "what was put back");
        assert!(!was_handed(w, c.text(0)));
        done()
    }),
    when(
        r#"^the program is started again, and order "([\w-]+)" records (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                forgets(w);
                w.restarted().await;
                w.record(&w.cover("order", c.text(0)), c.text(1), None)
                    .await;
            })
        },
    ),
    then(r#"^"\w+" is handed (\w+), and not (\w+)$"#, |w, c| {
        assert!(was_handed(w, c.text(0)));
        assert!(!was_handed(w, c.text(1)));
        done()
    }),
    then(
        r"^the dead letter is as it was, and no further alert is raised$",
        |w, _| {
            assert_eq!(w.letters(), w.dlq.before);
            assert_eq!(w.alerts().len(), 1, "the one it had: {:?}", w.alerts());
            done()
        },
    ),
    // C-2626
    given(
        r#"^a corrected release of "(\w+)" answers (\w+) with a command for "inventory" "([\w-]+)", which <what happens>$"#,
        |w, c| {
            let sent = reaction(c.text(1), "inventory", RESERVE, Root::Named(c.arg(2)));
            locked(&w.policy(c.text(0), "order", "inventory")).reactions = vec![sent];
            let why = internal("LEDGER_CLOSED");
            let why = match &*w.row["what happens"] {
                "fails INTERNAL" => why,
                "answers UNAVAILABLE" => CodedError {
                    code: status("UNAVAILABLE"),
                    ..why
                },
                other => panic!("nothing so: {other}"),
            };
            let fails = (root(c.text(2)), why);
            w.business("inventory").turns_away(Some(fails));
            done()
        },
    ),
    when(
        r#"^the operator puts back dead letter (\d+), and order "([\w-]+)" records (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                let which = Which::Id(w.dlq.id(c.arg(0)));
                puts_back(w, Some(which)).await;
                let order = w.cover("order", c.text(1));
                w.record(&order, c.text(2), None).await;
            })
        },
    ),
    then(
        r#"^"(\w+)" handles (\w+), and OrderPlaced <what becomes of it>$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.order();
                let last = w.pages(&order).pop().expect("its events");
                assert_eq!(page_event(&last).map(bare).as_deref(), Some(c.text(1)));
                let past = last.plain_sequence() + 1;
                assert_eq!(w.position(c.text(0), &order), past);
                let put_back = w.dlq.before[0].id;
                w.business("inventory").turns_away(None);
                match &*w.row["what becomes of it"].clone() {
                    "waits by itself, until \"inv-8\" records the reservation" => {
                        assert_eq!(w.letters(), []);
                        w.restarted().await;
                        let stock = w.cover("inventory", "inv-8");
                        assert_eq!(w.pages(&stock).len(), 1);
                    }
                    "is on a new dead letter, which only an operator puts back" => {
                        let new = the_letter(w, c.text(0), PLACED);
                        assert!(new.behind && new.id != put_back, "{new:?}");
                        w.restarted().await;
                        assert_eq!(w.letters(), [new], "by an operator alone");
                    }
                    other => panic!("nothing so: {other}"),
                }
            })
        },
    ),
    // C-2506
    given(
        r#"^a policy "(\w+)" that answers (\w+) with a (\w+) command for "inventory" "([\w-]+)", which was ended, and a (\w+) command for "shipping", which cannot be reached$"#,
        |w, c| {
            Box::pin(async move {
                let header = from_orders(c.arg(0));
                let on = c.text(1);
                let reserves = reaction(on, "inventory", c.text(2), Root::Named(c.arg(3)));
                reacts(w, &header, reserves);
                let ships = reaction(on, "shipping", c.text(4), Root::Named("ship-1".into()));
                reacts(w, &header, ships);
                is_over(w, c.text(3), "ended").await;
                w.business("shipping").sent(c.text(4));
                reached(w, "shipping", false);
            })
        },
    ),
    then(
        r#"^"\w+" is not handed (Order\w+), and no dead letter is written$"#,
        |w, c| {
            waits(w);
            assert!(!was_handed(w, c.text(0)));
            done()
        },
    ),
    then(
        r#"^once "shipping" can be reached, it handles \w+ once, one dead letter holds the (\w+) event with reason (\w+), and "(\w+)" is handed (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                reached(w, "shipping", true);
                goes_on(w).await;
                assert_eq!(w.pages(&w.cover("shipping", "ship-1")).len(), 1);
                let letter = the_letter(w, c.text(2), c.text(0));
                names_each(&letter, &[(c.text(1), "inventory", "inv-7")]);
                assert!(was_handed(w, c.text(3)));
            })
        },
    ),
    // C-2508
    given(r"^<the dead letter>$", |w, _| {
        Box::pin(async move {
            let words = w.row["the dead letter"].clone();
            let [name, order] = &quoted(&words)[..] else {
                panic!("a policy and an order: {words}");
            };
            let cover = w.cover("order", order);
            if words.contains("still fails on") {
                let script = w.policy(name, "order", "inventory");
                (locked(&script).fails_on).push((cover.clone(), PLACED.to_string()));
                w.record(&cover, PLACED, None).await;
            } else {
                assert!(words.contains("a stream that was ended"), "{words}");
                leaves_a_letter(w, name, (order, PLACED), (RESERVE, "inv-7")).await;
            }
            assert!(words.ends_with("left dead letter 31"), "{words}");
            numbered(w, 31, (name, &cover));
            w.dlq.before = w.letters();
            forgets(w);
        })
    }),
    then(
        r#"^dead letter \d+ and its alert are gone, order "([\w-]+)" is as it was, and nothing is handed to any handler$"#,
        |w, c| {
            assert_eq!(w.dlq.thrown_out, Some(Ok(())));
            let policy = last_policy(w).name;
            let thrown_out = the_thrown_out(w);
            assert_eq!(letters_of(w, &policy), [], "whose alert it is");
            assert_eq!(w.letters().len(), w.dlq.before.len() - 1, "no other");
            // Its last event is the letter's, and no event came or went.
            let order = w.cover("order", c.text(0));
            let last = w.pages(&order).pop().expect("its events");
            assert_eq!(last, thrown_out.event);
            let at = last.plain_sequence() + u64::from(thrown_out.behind);
            assert_eq!(w.position(&policy, &order), at, "where it stood");
            let script = &w.policies.last().expect("the policy").script;
            assert_eq!(locked(script).sources, []);
            done()
        },
    ),
    then(
        r#"^once order "([\w-]+)" records OrderShipped, <what follows>$"#,
        |w, c| {
            Box::pin(async move {
                w.record(&w.cover("order", c.text(0)), "OrderShipped", None)
                    .await;
                let handed = [PLACED, "OrderShipped"].map(|event| was_handed(w, event));
                match &*w.row["what follows"] {
                    "\"OrderToInventory\" is handed OrderShipped, and OrderPlaced is on no dead letter" => {
                        assert_eq!(handed, [false, true]);
                        assert_eq!(letters_of(w, "OrderToInventory"), []);
                    }
                    "\"OrderToInventory\" is handed OrderPlaced again and not OrderShipped, and a new dead letter holds OrderPlaced" => {
                        assert_eq!(handed, [true, false]);
                        let letter = the_letter(w, "OrderToInventory", PLACED);
                        assert_ne!(letter.id, the_thrown_out(w).id, "a new one");
                    }
                    other => panic!("nothing follows so: {other}"),
                }
            })
        },
    ),
];

/// The inventory `name` held its stock and was then ended or deleted.
async fn is_over(w: &mut Coordinator, name: &str, over: &str) {
    let stock = w.cover("inventory", name);
    w.write(&stock, &["StockAdded"]);
    match over {
        "ended" => ends(w, &stock).await,
        _ => deletes(w, &stock).await,
    }
}

/// The policy `name` answered the event of the order with a message to a stock that
/// was ended.
async fn leaves_a_letter(
    w: &mut Coordinator,
    name: &str,
    (order, event): (&str, &str),
    (command, stock): (&str, &str),
) {
    let sent = reaction(event, "inventory", command, Root::Named(stock.to_string()));
    reacts(w, &from_orders(name.to_string()), sent);
    is_over(w, stock, "ended").await;
    let order = w.cover("order", order);
    w.record(&order, event, None).await;
    let letter = the_letter(w, name, event);
    names_each(
        &letter,
        &[("ANGZARR_REASON_STREAM_ENDED", "inventory", stock)],
    );
    let held = w.pages(&order).len() as u64;
    assert_eq!(w.position(name, &order), held, "past it");
}

/// The letter that a scenario numbers 31, as it was before it was thrown out.
fn the_thrown_out(w: &Coordinator) -> &Letter {
    let id = w.dlq.id(31);
    let mut before = w.dlq.before.iter();
    before.find(|one| id_of(one) == id).expect("it was there")
}

/// What the policy was handed is forgotten: what a Then speaks of came after.
fn forgets(w: &Coordinator) {
    let script = &w.policies.last().expect("the policy").script;
    locked(script).sources.clear();
}

/// The one letter that `handler` has of the scenario's order, which holds `event`.
fn the_letter(w: &Coordinator, handler: &str, event: &str) -> Letter {
    let its = letters_of(w, handler);
    let [letter] = &its[..] else {
        panic!("one letter: {:?}", w.letters());
    };
    let held = page_event(&letter.event).map(bare);
    assert_eq!(held.as_deref(), Some(event));
    letter.clone()
}

fn letters_of(w: &Coordinator, handler: &str) -> Vec<Letter> {
    let order = w.order();
    let letters = w.letters().into_iter();
    (letters.filter(|one| one.handler == handler && one.stream == order)).collect()
}

/// `letter`'s reasons are one for each of `over`, in any order: the key, and the
/// aggregate and the root that it names.
#[track_caller]
pub(crate) fn names_each(letter: &Letter, over: &[(&str, &str, &str)]) {
    let reasons = &letter.failure.reasons.items;
    assert_eq!(reasons.len(), over.len(), "{reasons:?}");
    for (code, aggregate, name) in over {
        let stream = root(name).to_string();
        let names = |reason: &&Diagnostic| {
            let args = reason.flat_args();
            let has = |value: &str| args.iter().any(|(_, arg)| arg.contains(value));
            reason.code == *code && has(aggregate) && has(&stream)
        };
        let named = reasons.iter().filter(names).count();
        assert_eq!(named, 1, "{code} of {aggregate} {name}: {reasons:?}");
    }
}
