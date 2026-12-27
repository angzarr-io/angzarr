//! A client's, a handler's or an outside system's message, as the scenarios
//! word it, handed to the coordinator, and what became of it: a repeat, the
//! sequence it states, a write that comes first (concurrency.feature), and a
//! message that is malformed, of no known type, or meets a failure
//! (fact_flow.feature).

use std::sync::Arc;

use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::v1::{
    command_page, event_meta, fact_page, ConflictMode, Cover, EventRef, FactOrigin, Produced,
    Sequence,
};
use angzarr_embedded::{Answer, Input};
use cucumber::codegen::Regex;

use crate::tests::answer::{status, Answered};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{recorded, rejection, Delivered, Race};
use crate::tests::catch_up::Yielding;
use crate::tests::policies::quoted;
use crate::tests::policy::bare;
use crate::tests::world::{package, Coordinator};

/// The message a scenario speaks of, and what the world held before it was
/// sent.
#[derive(Default)]
pub(crate) struct Said {
    /// The message, to be sent or sent again.
    pub(crate) message: Option<Input>,
    /// The copies being decided at one moment.
    copies: Vec<Input>,
    /// What the message, the query or the subscription was refused with.
    pub(crate) told: Option<Answered>,
    /// How often the order's business logic had been asked.
    pub(crate) asked: usize,
    /// How many events its stream held.
    held: usize,
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(r#"^order "([\w-]+)" holds events:$"#, |w, c| {
        let cover = w.cover("order", c.text(0));
        let table = c.step.table.as_ref().expect("a table of events");
        for (at, row) in table.rows.iter().skip(1).enumerate() {
            assert_eq!(row[0], at.to_string(), "the events in order");
            w.write(&cover, &[row[1].as_str()]);
        }
        done()
    }),
    given(r#"^order "([\w-]+)" holds events$"#, |w, c| {
        let cover = w.cover("order", c.text(0));
        w.write(&cover, &["OrderCreated", "ItemAdded"]);
        done()
    }),
    when(
        r#"^a client sends (an? .+) whose stream is order "([\w-]+)" in the edition "([^"]+)"$"#,
        |w, c| {
            let cover = Cover {
                edition: Some(c.arg(2)),
                ..w.cover("order", c.text(1))
            };
            Box::pin(async move { sends_in_an_edition(w, c.text(0), cover).await })
        },
    ),
    then(
        r"^the call fails INVALID_ARGUMENT, naming the edition field, and saying that the edition is unknown$",
        |w, _| {
            let answer = w.said.told.take().expect("a refusal");
            assert_eq!(
                answer.status(),
                Some(status("INVALID_ARGUMENT")),
                "{answer:?}"
            );
            let reason = answer.reason().expect("a reason");
            assert!(reason.ends_with("unknown-edition"), "{answer:?}");
            assert_eq!(answer.arg("edition"), Some("what-if"), "{answer:?}");
            done()
        },
    ),
    // The query and the subscription were refused before either opened, so
    // neither was answered an event.
    then(
        r"^nothing is recorded, and no event is answered$",
        |w, _| {
            assert_eq!(w.store_covers("order"), [w.order()]);
            assert_eq!(w.pages(&w.order()).len(), 2);
            done()
        },
    ),
    given(r"^its next event will be at sequence (\d+)$", |w, c| {
        assert_eq!(w.pages(&w.order()).len(), c.arg::<usize>(0));
        done()
    }),
    given(
        r#"^(an? .+) was applied to order "([\w-]+)", recording an event at sequence 3, and (.+)$"#,
        |w, c| {
            Box::pin(async move {
                let cover = w.cover("order", c.text(1));
                let states = Regex::new("STRICT|AGGREGATE_HANDLES|COMMUTATIVE").unwrap();
                let stated = states.is_match(c.text(0)).then_some(3);
                let message = message(w, c.text(0), &cover, stated);
                w.said.message = Some(message.clone());
                w.handle(message).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
                since(w, &cover, c.text(2)).await;
            })
        },
    ),
    when(r"^it is sent again with the same id, (.+)$", |w, c| {
        Box::pin(async move {
            let mut message = w.said.message.clone().expect("a message");
            restated(&mut message, c.text(0));
            sends(w, message).await;
        })
    }),
    then(
        r"^the answer is accepted, with delivery (\w+), holding that event at sequence (\d+) and no other$",
        |w, c| {
            assert_eq!(w.answer().delivery(), Some(c.text(0)), "{:?}", w.answer());
            assert_eq!(answered(w), [c.arg::<u64>(1)]);
            done()
        },
    ),
    then(
        r"^business logic is not asked, and nothing is recorded(?: on any stream)?$",
        |w, _| {
            assert_eq!(asked(w), 0, "business logic is not asked");
            nothing_recorded(w);
            done()
        },
    ),
    // C-1719
    when(
        r"^a client sends (an? \w+ (?:command|fact)) without an id(?:, its type marking no parts of one)?$",
        |w, c| {
            Box::pin(async move {
                let cover = w.order();
                let mut message = message(w, &format!("a client's {}", c.text(0)), &cover, None);
                without_an_id(&mut message);
                sends(w, message).await;
            })
        },
    ),
    // C-1719#3, C-1720, C-1721: a RecordPriceSeen has a shop, a day and when it
    // was sent, and marks the first two.
    when(
        r"^a client sends a RecordPriceSeen fact without an id, its type marking shop and day, and both are empty$",
        |w, _| {
            let seen = price_seen(w, "", ("", 0), NOON);
            Box::pin(sends(w, seen))
        },
    ),
    given(
        r"^RecordPriceSeen marks shop and day as the parts of its id(?:, and not the time it was sent)?$",
        |w, _| {
            marks_its_parts(w);
            done()
        },
    ),
    given(
        r#"^order "order-1" recorded a RecordPriceSeen fact (?:without an id|with the id "([\w-]+)"), for shop "(\w+)" and day (\d+)$"#,
        |w, c| {
            let seen = price_seen(w, c.text(0), (c.text(1), c.arg(2)), NOON);
            Box::pin(async move {
                sends(w, seen).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            })
        },
    ),
    when(
        r#"^a client sends (?:another without an id|one with the id "([\w-]+)"), for shop "(\w+)" and day (\d+)(, sent an hour later)?$"#,
        |w, c| {
            let at = if c.text(3).is_empty() { NOON } else { NOON + 1 };
            let seen = price_seen(w, c.text(0), (c.text(1), c.arg(2)), at);
            Box::pin(sends(w, seen))
        },
    ),
    then(
        r#"^the answer is accepted, with delivery (\w+), and order "order-1" holds (one event|two events) of such facts$"#,
        |w, c| {
            assert_eq!(w.answer().delivery(), Some(c.text(0)), "{:?}", w.answer());
            let order = w.order();
            let pages = w.pages(&order);
            let seen = (pages.iter()).filter_map(angzarr_embedded::angzarr_router::page_event);
            let seen = seen.filter(|event| event.type_url.ends_with(".PriceSeen"));
            let held = if c.text(1) == "one event" { 1 } else { 2 };
            assert_eq!(seen.count(), held);
            done()
        },
    ),
    then(
        r#"^business logic is not asked, and nothing is recorded on order "[\w-]+"$"#,
        |w, _| {
            assert_eq!(asked(w), 0, "business logic is not asked");
            nothing_recorded(w);
            done()
        },
    ),
    given(
        r"^(\w+)'s type (?:is declared|declares) (\w+|no conflict mode)$",
        |w, c| {
            declares(w, c.text(0), c.text(1));
            done()
        },
    ),
    given(
        r"^two copies of (a client's AddItem command), with the same id and both stating sequence (\d+), are being decided at the same moment$",
        |w, c| {
            let cover = w.order();
            let copy = message(w, c.text(0), &cover, Some(c.arg(1)));
            w.said.copies = vec![copy.clone(), copy];
            done()
        },
    ),
    when(r"^both have been answered$", |w, _| {
        Box::pin(both_answered(w))
    }),
    then(
        r#"^order "([\w-]+)" holds one (\w+) event of it, at sequence (\d+)$"#,
        |w, c| {
            assert_eq!(since_sent(w), [(c.arg(1), c.arg(2))]);
            done()
        },
    ),
    then(
        r"^both answers are accepted and hold that event, one with delivery APPLIED and the other DUPLICATE$",
        |w, _| {
            let answers = w.answers();
            let mut deliveries: Vec<_> = answers.iter().map(Answered::delivery).collect();
            deliveries.sort_unstable();
            assert_eq!(deliveries, [Some("APPLIED"), Some("DUPLICATE")]);
            let events: Vec<Vec<u64>> = (w.handled.iter()).map(|(_, a)| sequences(a)).collect();
            assert_eq!(events, [vec![3], vec![3]]);
            done()
        },
    ),
    given(
        r"^(.+), and a command whose type is declared (\w+)$",
        |w, c| {
            declares(w, "AddItem", c.text(1));
            let cover = stream(w, c.text(0));
            w.speak_of_stream(cover);
            done()
        },
    ),
    given(
        r"^another order records an event while the command is being decided$",
        |w, _| {
            races(w, Race::OtherRoot);
            done()
        },
    ),
    when(
        r"^a client sends it that command, stating sequence (\d+)$",
        |w, c| {
            Box::pin(async move {
                let cover = w.order();
                let message = message(w, "a client's AddItem command", &cover, Some(c.arg(0)));
                sends(w, message).await;
            })
        },
    ),
    then(
        r"^business logic decides once, with nothing the sender had not seen$",
        |w, _| {
            assert_eq!(asked(w), 1);
            assert_eq!(unseen(&last(w)), []);
            done()
        },
    ),
    then(
        r"^(?:the command's|its) event is recorded at sequence (\d+)$",
        |w, c| {
            let sequences: Vec<u64> = since_sent(w).into_iter().map(|(_, at)| at).collect();
            assert_eq!(sequences, [c.arg::<u64>(0)]);
            done()
        },
    ),
    when(
        r"^a client sends an AddItem command that states sequence (\d+) to (.+), and (nothing else happens|another write comes first, at sequence \d+, while it is decided)$",
        |w, c| {
            Box::pin(async move {
                let cover = stream(w, c.text(1));
                w.speak_of_stream(cover.clone());
                if c.text(2).starts_with("another") {
                    races(w, Race::SameStream);
                }
                let message = message(w, "a client's AddItem command", &cover, Some(c.arg(0)));
                sends(w, message).await;
            })
        },
    ),
    then(
        r#"^the call fails ABORTED with reason ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH, expected "(\d+)" and actual "(\d+)"$"#,
        |w, c| {
            moved(w, c.text(0), c.text(1));
            done()
        },
    ),
    then(
        r"^business logic was asked (never|once), and nothing of the command is recorded$",
        |w, c| {
            assert_eq!(asked(w), usize::from(c.text(0) == "once"));
            nothing_of_it(w);
            done()
        },
    ),
    then(
        r"^the same command, stating sequence (\d+), is then decided$",
        |w, c| {
            Box::pin(async move {
                let mut message = w.said.message.clone().expect("the command");
                expecting(&mut message, Some(c.arg(0)));
                sends(w, message).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
                assert_eq!(since_sent(w), [("ItemAdded".to_string(), c.arg(0))]);
            })
        },
    ),
    given(
        r"^AddItem's type is declared AGGREGATE_HANDLES, and business logic adds the item whatever came between$",
        |w, _| {
            declares(w, "AddItem", "AGGREGATE_HANDLES");
            done()
        },
    ),
    given(
        r"^AddItem's type is declared COMMUTATIVE, and ItemAdded is declared to commute with OrderNoteAdded(?: and nothing else)?$",
        |w, _| {
            declares(w, "AddItem", "COMMUTATIVE");
            w.business("order")
                .commutes("ItemAdded", &["OrderNoteAdded"]);
            done()
        },
    ),
    given(
        r"^AddItem's type is declared COMMUTATIVE, and ItemAdded is declared to commute with itself$",
        |w, _| {
            declares(w, "AddItem", "COMMUTATIVE");
            w.business("order").commutes("ItemAdded", &["ItemAdded"]);
            done()
        },
    ),
    given(
        r#"^three clients have each read order "([\w-]+)" as it is, its next event to be at sequence (\d+)$"#,
        |w, c| {
            assert_eq!(
                w.pages(&w.cover("order", c.text(0))).len(),
                c.arg::<usize>(1)
            );
            done()
        },
    ),
    when(
        r"^each of the three sends it an AddItem command that states sequence (\d+)$",
        |w, c| {
            Box::pin(async move {
                let cover = w.order();
                for _ in 0..3 {
                    let message = message(w, "a client's AddItem command", &cover, Some(c.arg(0)));
                    w.handle(message).await;
                }
            })
        },
    ),
    then(
        r"^all three are accepted, their ItemAdded events recorded at sequences (\d+), (\d+) and (\d+)$",
        |w, c| {
            let recorded: Vec<u64> = (w.handled.iter())
                .flat_map(|(_, one)| sequences(one))
                .collect();
            assert_eq!(recorded, [c.arg::<u64>(0), c.arg(1), c.arg(2)]);
            done()
        },
    ),
    given(
        r#"^a client's AddItem command "([^"]+)" for order "([\w-]+)" that carries no correlation$"#,
        |w, c| {
            let cover = w.cover("order", c.text(1));
            let mut message = message(w, "a client's AddItem command", &cover, None);
            if let Some(page) = command_page_of(&mut message) {
                page.command_id = c.text(0).parse().ok();
                page.correlation_id = None;
            }
            w.said.message = Some(message);
            done()
        },
    ),
    when(
        r#"^it is given to the business logic of the aggregate "order"$"#,
        |w, _| {
            Box::pin(async move {
                let message = w.said.message.clone().expect("a message");
                sends(w, message).await;
            })
        },
    ),
    then(
        r#"^the correlation that it is told is "([^"]+)", the command's own id$"#,
        |w, c| {
            let mut told = last(w).input().expect("a message");
            let page = command_page_of(&mut told).expect("a command");
            assert_eq!(page.correlation_id, c.text(0).parse().ok());
            done()
        },
    ),
    when(
        r#"^a client sends order "([\w-]+)" an AddItem command that states sequence (\d+), (?:and|though) (.+)$"#,
        |w, c| {
            Box::pin(async move {
                let cover = w.cover("order", c.text(0));
                let first = Regex::new(r"^another write comes first, an? (\w+) at").unwrap();
                if let Some(write) = first.captures(c.text(2)) {
                    races(w, Race::SameStreamEvent(write[1].to_string()));
                }
                let message = message(w, "a client's AddItem command", &cover, Some(c.arg(1)));
                sends(w, message).await;
            })
        },
    ),
    then(
        r"^business logic last decides on the state after sequence (\d+), and is told that the sender had not seen (.+)$",
        |w, c| {
            let last = last(w);
            assert_eq!(seen(&last).last(), Some(&c.arg(0)));
            let of = Regex::new(r"the (\w+) at sequence (\d+)").unwrap();
            let told: Vec<(String, u64)> = (of.captures_iter(c.text(1)))
                .map(|one| (one[1].to_string(), one[2].parse().unwrap()))
                .collect();
            assert_eq!(unseen(&last), told);
            done()
        },
    ),
    then(
        r"^(?:one ItemAdded event of the command is recorded|the command is accepted, its ItemAdded event recorded),? right after that$",
        |w, _| {
            assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            let after = seen(&last(w)).last().map_or(0, |last| last + 1);
            assert_eq!(answered(w), [after]);
            let of_it = since_sent(w);
            let items = of_it.iter().filter(|(event, _)| event == "ItemAdded");
            assert_eq!(items.count(), 1, "{of_it:?}");
            done()
        },
    ),
    then(
        r"^business logic decides once, on the state after sequence (\d+)$",
        |w, c| {
            assert_eq!(asked(w), 1);
            assert_eq!(seen(&last(w)).last(), Some(&c.arg(0)));
            done()
        },
    ),
    then(r"^nothing of the command is recorded$", |w, _| {
        nothing_of_it(w);
        done()
    }),
    when(
        r#"^(a client|a policy|a carrier) sends (an? [A-Z]\w+ (?:command|fact)(?: that states no sequence)?) to (order "[\w-]+"|a new order(?: that follows one that was deleted)?)$"#,
        |w, c| {
            Box::pin(async move {
                if c.text(2).ends_with("deleted") {
                    let gone = w.cover("order", "order-gone");
                    w.write(&gone, &["OrderCreated"]);
                    crate::tests::deletes::deletes(w, &gone).await;
                }
                let cover = stream(w, c.text(2));
                w.speak_of_stream(cover.clone());
                let words = format!("{}'s {}", c.text(0), c.text(1));
                let message = message(w, &words, &cover, None);
                sends(w, message).await;
            })
        },
    ),
    then(
        r"^business logic decides on all of that stream's (\d+) events$",
        |w, c| {
            assert_eq!(asked(w), 1);
            assert_eq!(seen(&last(w)), (0..c.arg(0)).collect::<Vec<u64>>());
            done()
        },
    ),
    given(
        r#"^business logic is deciding (.+) for order "([\w-]+)"$"#,
        |w, c| {
            let cover = w.cover("order", c.text(1));
            w.said.message = Some(message(w, c.text(0), &cover, None));
            done()
        },
    ),
    when(
        r"^another write lands an event at sequence 3 first$",
        |w, _| {
            Box::pin(async move {
                races(w, Race::SameStream);
                let events = Some(vec!["DecidedFirst".to_string()]);
                w.business("order").nth(1, |answer| answer.events = events);
                let message = w.said.message.clone().expect("a message");
                sends(w, message).await;
            })
        },
    ),
    then(
        r"^business logic decides again, knowing that event$",
        |w, _| {
            assert_eq!(asked(w), 2);
            assert_eq!(seen(&last(w)), [0, 1, 2, 3]);
            done()
        },
    ),
    then(
        r"^the message is accepted, and only what was decided the second time is recorded, at sequence 4$",
        |w, _| {
            assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            let second = recorded(&bare(&last(w).payload().unwrap())).to_string();
            let came_first = ("OrderNoteAdded".to_string(), 3);
            assert_eq!(since_sent(w), [came_first, (second, 4)]);
            done()
        },
    ),
    given(
        r#"^another write to order "[\w-]+" comes first each time business logic decides$"#,
        |w, _| {
            let race = Some(Race::SameStream);
            w.business("order").every(|answer| answer.race = race);
            done()
        },
    ),
    when(
        r"^a client sends (an? [A-Z]\w+ (?:command|fact)(?: that states no sequence)?) through (Handle|HandleSync|Record|RecordSync)$",
        |w, c| {
            Box::pin(async move {
                let cover = w.order();
                let words = format!("a client's {}", c.text(0));
                let message = message(w, &words, &cover, None);
                match c.text(1).ends_with("Sync") {
                    true => sends_naming(w, message, &["OrderSummary".to_string()]).await,
                    false => sends(w, message).await,
                }
            })
        },
    ),
    then(
        r"^the call fails ABORTED with reason ANGZARR_REASON_RETRY_CAP_EXHAUSTED, which tells it to try again later$",
        |w, _| {
            fails(w, "ABORTED", "ANGZARR_REASON_RETRY_CAP_EXHAUSTED", "");
            done()
        },
    ),
    then(
        r"^nothing of the message is recorded, and no dead letter is kept$",
        |w, _| {
            nothing_of_it(w);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    given(
        r#"^an "order" aggregate that takes the commands (\w+) and (\w+), and the facts (\w+) and (\w+)$"#,
        |w, c| {
            let order = w.business("order");
            order.sent(c.text(0));
            order.sent(c.text(1));
            order.declare_fact(c.text(2));
            order.declare_fact(c.text(3));
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" following "([\w-]+)", and a projector "(\w+)" and a policy "(\w+)" following "([\w-]+)" only$"#,
        |w, c| {
            follows(w, c.text(0), c.text(1));
            follows(w, c.text(2), c.text(4));
            w.policy(c.text(3), c.text(4), c.text(4));
            done()
        },
    ),
    given(
        r#"^an "([\w-]+)" aggregate whose command (\w+) names its stream by its string field "sku", and whose fact (\w+) names it by its io.angzarr.v1.UUID field "bin"$"#,
        |w, c| {
            use angzarr_embedded::v1::RootKind;
            let business = w.business(c.text(0));
            business.sent(c.text(1));
            business.declare_root(c.text(1), 1, RootKind::NaturalKey);
            business.declare_fact(c.text(2));
            business.declare_root(c.text(2), 1, RootKind::Uuid);
            done()
        },
    ),
    when(
        r#"^a client sends (an AddItem command that does not say who sent it, through Handle|a RecordShipmentDispatch fact that does not say where it came from, through Record|a command with no content|an AddItem command whose content does not decode|a command for the aggregate "\w+"|an? \w+ (?:command|fact), (?:unknown to "order"|as a (?:command|fact))|an AddLine command)$"#,
        |w, c| Box::pin(async move { sends_faulty(w, c.text(0)).await }),
    ),
    when(
        r"^a client sends an AddItem command through HandleSync, naming (.+)$",
        |w, c| {
            Box::pin(async move {
                let cover = w.order();
                let message = message(w, "a client's AddItem command", &cover, None);
                sends_naming(w, message, &quoted(c.text(0))).await;
            })
        },
    ),
    when(
        r#"^a client sends a ReserveStock command with (?:sku "([^"]*)"|an empty sku) to the stream that "([\w-]+)" names$"#,
        |w, c| {
            Box::pin(async move {
                let key = field(c.text(0).as_bytes());
                let cover = keyed(c.text(1));
                sends_keyed(w, "a client's ReserveStock command", cover, key).await;
            })
        },
    ),
    when(
        r"^a client sends a RecordStockCount fact for one bin to the stream of another$",
        |w, _| {
            Box::pin(async move {
                let (one, another) = (w.cover("inventory", "bin-1"), w.cover("inventory", "bin-2"));
                let bin = one.root.expect("a root");
                let key = field(&field(&bin.value));
                sends_keyed(w, "a client's RecordStockCount fact", another, key).await;
            })
        },
    ),
    then(
        r"^the call fails (\w+)(?: with reason (\w+))?(?:(?:,| and) (.+?))?, which tells it (not to send the same again|that sending the same again may help)$",
        |w, c| {
            fails(w, c.text(0), c.text(1), c.text(2));
            tells(w, c.text(3).starts_with("that"));
            done()
        },
    ),
    given(
        r"^business logic crashes on every (\w+) command, though its process lives$",
        |w, c| {
            let order = w.business("order");
            order.sent(c.text(0));
            order.every(|answer| answer.crashes = true);
            done()
        },
    ),
    // C-2123
    given(
        r#"^the business logic of "order", running <logic runs>, (.+?),? on every AddItem command$"#,
        |w, c| {
            w.holds_for("logic runs", "in the application's own process");
            fails_so(w, c.text(0));
            done()
        },
    ),
    when(r"^a client sends an AddItem command$", |w, _| {
        Box::pin(async move {
            let order = w.order();
            let command = message(w, "a client's AddItem command", &order, None);
            sends(w, command).await;
        })
    }),
    then(
        r"^the client is told that sending the same again <may help>$",
        |w, _| {
            tells(w, w.row["may help"] == "may help");
            done()
        },
    ),
    then(r"^nothing is recorded$", |w, _| {
        nothing_recorded(w);
        if let Some(hold) = w.apps.hangs.take() {
            w.hosted().running().lets_go(&hold);
            nothing_recorded(w);
        }
        done()
    }),
    when(
        r"^a client sends an AddItem command (once|twice)$",
        |w, c| {
            Box::pin(async move {
                let times = if c.text(0) == "once" { 1 } else { 2 };
                for _ in 0..times {
                    let cover = w.order();
                    let message = message(w, "a client's AddItem command", &cover, None);
                    sends(w, message).await;
                }
            })
        },
    ),
    then(
        r"^each call fails UNAVAILABLE, which tells it that sending the same again may help$",
        |w, _| {
            for answer in w.answers() {
                assert_eq!(answer.status(), Some(status("UNAVAILABLE")), "{answer:?}");
            }
            done()
        },
    ),
    then(
        r#"^(one alert is|two alerts are) raised naming "([\w-]+)", and nothing is recorded, and no dead letter is kept$"#,
        |w, c| {
            let raised = w.logged.of(angzarr_embedded::log::HANDLER);
            let named = (raised.iter())
                .filter(|line| line.field(angzarr_embedded::log::COMPONENT) == Some(c.text(1)));
            let alerts = if c.text(0) == "one alert is" { 1 } else { 2 };
            assert_eq!(named.count(), alerts, "{raised:?}");
            assert_eq!(w.alerts().len(), alerts, "no other");
            nothing_recorded(w);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(
        r"^no alert is raised, and no dead letter is kept$",
        |w, _| {
            assert_eq!(w.letters(), []);
            assert_eq!(w.alerts(), [] as [String; 0]);
            done()
        },
    ),
    given(
        r#"^the "order" upcaster turns (\w+) into (\w+), which "order" does not take$"#,
        |w, c| {
            let not_taken = "not taken".to_string();
            crate::tests::upcasting::sidecar_upcasts(
                w,
                "order".to_string(),
                c.arg(0),
                c.arg(1),
                not_taken,
            );
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" was cancelled, its OrderCancelled event at sequence 3 its last$"#,
        |w, c| {
            let cover = w.cover("order", c.text(0));
            w.write(
                &cover,
                &["OrderCreated", "ItemAdded", "ItemAdded", "OrderCancelled"],
            );
            done()
        },
    ),
    given(
        r#"^a CapturePayment command for order "([\w-]+)" is refused$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.business("order");
                order.declare_refusal("CapturePayment", "OrderClosed");
                order.rule(crate::tests::business::Rule {
                    input: "CapturePayment".to_string(),
                    once: Some("OrderCancelled".to_string()),
                    refusal: rejection(&package("order"), "OrderClosed"),
                });
                let cover = w.cover("order", c.text(0));
                let command = message(w, "a client's CapturePayment command", &cover, None);
                sends(w, command).await;
                let answer = w.answer();
                assert!(matches!(answer, Answered::Refused(_)), "{answer:?}");
            })
        },
    ),
    when(
        r#"^a RecordPaymentCapture fact is recorded on order "([\w-]+)", and its business logic answers (.+)$"#,
        |w, c| {
            Box::pin(async move {
                let events = Some(events(c.text(1)));
                w.business("order").every(|answer| answer.events = events);
                let cover = w.cover("order", c.text(0));
                let fact = message(w, "a carrier's RecordPaymentCapture fact", &cover, None);
                sends(w, fact).await;
            })
        },
    ),
    then(
        r"^the answer is accepted, with delivery (APPLIED), holding (an? \w+ event.*)$",
        |w, c| {
            assert_eq!(w.answer().delivery(), Some(c.text(0)), "{:?}", w.answer());
            let (_, answer) = w.handled.last().expect("an answer");
            let named: Vec<String> = pages(answer).iter().filter_map(named).collect();
            assert_eq!(named, events(c.text(1)));
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" holds (.+) from sequence (\d+) on, and nothing after$"#,
        |w, c| {
            let expected: Vec<(String, u64)> =
                events(c.text(1)).into_iter().zip(c.arg(2)..).collect();
            assert_eq!(since_sent(w), expected);
            done()
        },
    ),
    given(r#"^order "([\w-]+)" holds 3 events, and (.+)$"#, |w, c| {
        let cover = w.cover("order", c.text(0));
        w.write(&cover, &["OrderCreated", "ItemAdded", "ItemAdded"]);
        troubled(w, Some(c.text(1)));
        done()
    }),
    then(
        r"^nothing is recorded, and no dead letter is kept$",
        |w, _| {
            nothing_recorded(w);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(
        r"^once that has passed, the client sends the same again, and it is accepted, its events recorded once, from sequence 3$",
        |w, _| {
            Box::pin(async move {
                troubled(w, None);
                let message = w.said.message.clone().expect("the message");
                sends(w, message).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
                let sequences: Vec<u64> = since_sent(w).into_iter().map(|(_, at)| at).collect();
                assert_eq!(sequences, [3]);
            })
        },
    ),
    when(
        r#"^(a client's AddItem command|an? .+ (?:from outside|that the policy).+), of correlation "([^"]+)", records two events on order "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                let cover = w.cover("order", c.text(2));
                let mut message = message(w, c.text(0), &cover, None);
                let correlation = Some(c.text(1).parse().expect("a UUID"));
                match &mut message {
                    Input::Command(book) => {
                        book.page.as_mut().unwrap().correlation_id = correlation
                    }
                    Input::Fact(book) => book.page.as_mut().unwrap().correlation_id = correlation,
                }
                let events = Some(vec!["ItemAdded".to_string(), "ItemAdded".to_string()]);
                w.business("order").every(|answer| answer.events = events);
                sends(w, message).await;
            })
        },
    ),
    then(r"^both name as their cause (.+)$", |w, _| {
        let delivered = last(w);
        let pages = w.pages(&w.order());
        let caused: Vec<_> = pages[w.said.held..]
            .iter()
            .map(|page| page.meta.clone())
            .collect();
        assert_eq!(caused.len(), 2, "{caused:?}");
        for meta in caused.into_iter().flatten() {
            names_as_cause(&delivered, meta.causation.expect("a cause"));
        }
        done()
    }),
    then(r"^both carry that correlation$", |w, _| {
        let input = last(w).input().expect("the message");
        let sent = match input {
            Input::Command(book) => book.page.unwrap().correlation_id,
            Input::Fact(book) => book.page.unwrap().correlation_id,
        };
        assert!(sent.is_some(), "a correlation");
        for page in &w.pages(&w.order())[w.said.held..] {
            assert_eq!(page.meta.as_ref().unwrap().correlation_id, sent);
        }
        done()
    }),
    given(
        r#"^the "order" aggregate is registered with rules version "([^"]+)"$"#,
        |w, c| {
            w.registered_at("order", c.text(0));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" holds events at sequences 0 to 7, and a snapshot of its state at sequence (\d+), recorded under that version$"#,
        |w, c| {
            let (state, version) = registered(w);
            snapshotted(w, c.text(0), c.arg(1), &state, &version);
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" holds events at sequences 0 to 7, and a snapshot at sequence (\d+) of type (\w+), recorded under rules version "([^"]*)"$"#,
        |w, c| {
            let state = format!("/{}{}", package("order"), c.text(2));
            snapshotted(w, c.text(0), c.arg(1), &state, c.text(3));
            done()
        },
    ),
    then(
        r"^business logic is given the snapshot and (the events at sequences 6 and 7 alone|no event)$",
        |w, c| {
            let history = last(w).history().cloned().expect("a history");
            assert!(history.snapshot.is_some(), "{history:?}");
            let events: &[u64] = if c.text(0) == "no event" {
                &[]
            } else {
                &[6, 7]
            };
            assert_eq!(seen(&last(w)), events);
            done()
        },
    ),
    then(
        r"^it decides on the state that all (\d+) events give$",
        |w, c| {
            // The state stored for the first events, and each event after
            // them: what a snapshot holds is its writer's.
            let history = last(w).history().cloned().expect("a history");
            let snapshot = history.snapshot.expect("a snapshot");
            let state = snapshot.state.expect("a state");
            assert_eq!(state.value.as_ref(), b"given", "the state that was stored");
            let next = snapshot.sequence.expect("a sequence").sequence + 1;
            assert_eq!(seen(&last(w)), (next..c.arg(0)).collect::<Vec<u64>>());
            assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            done()
        },
    ),
    then(
        r"^business logic is given no snapshot, and the events at sequences 0 to 7$",
        |w, _| {
            let history = last(w).history().cloned().expect("a history");
            assert_eq!(history.snapshot, None);
            assert_eq!(seen(&last(w)), (0..8).collect::<Vec<u64>>());
            done()
        },
    ),
    given(
        r#"^the "order" upcaster turns (OrderPlacedV1) into (OrderPlaced)$"#,
        |w, c| {
            let (old, new) = (c.arg(0), c.arg(1));
            crate::tests::upcasting::sidecar_upcasts(w, "order".into(), old, new, String::new());
            done()
        },
    ),
    then(
        r"^business logic is given an (\w+) event at sequence 0, and never an (\w+)$",
        |w, c| {
            let history = last(w).history().cloned().expect("a history");
            let given: Vec<_> = history.pages.iter().filter_map(named).collect();
            assert_eq!(given.first().map(String::as_str), Some(c.text(0)));
            assert!(given.iter().all(|event| event != c.text(1)), "{given:?}");
            done()
        },
    ),
    then(
        r"^the stored event at sequence 0 is still an (\w+)$",
        |w, c| {
            let first = w.pages(&w.order()).first().and_then(named);
            assert_eq!(first.as_deref(), Some(c.text(0)));
            done()
        },
    ),
    given(
        r#"^(order "[\w-]+"|the "inventory" stream that the sku "[^"]+" names) holds (\d+) events$"#,
        |w, c| {
            let cover = match c.text(0).starts_with("order") {
                true => stream(w, c.text(0)),
                false => keyed(&quoted(c.text(0))[1]),
            };
            if c.arg::<usize>(1) > 0 {
                w.write(&cover, &vec!["ItemAdded"; c.arg(1)]);
            }
            w.speak_of_stream(cover);
            done()
        },
    ),
    when(
        r"^a client sends it (an? .*command.*) through Handle$",
        |w, c| {
            Box::pin(async move {
                let (name, events) = match c.text(0) {
                    "a CreateOrder command listing two items" => (
                        "CreateOrder",
                        Some(vec!["OrderCreated", "ItemAdded", "ItemAdded"]),
                    ),
                    "a command its business logic answers with no event" => {
                        ("AddItem", Some(Vec::new()))
                    }
                    words => (words.split(' ').nth(1).unwrap(), None),
                };
                let cover = w.order();
                let events = events.map(|all| all.into_iter().map(str::to_string).collect());
                w.business(&cover.aggregate)
                    .every(|answer| answer.events = events);
                let words = format!("a client's {name} command");
                match quoted(c.text(0)).first() {
                    Some(sku) => {
                        use angzarr_embedded::v1::RootKind;
                        let inventory = w.business("inventory");
                        inventory.declare_root(name, 1, RootKind::NaturalKey);
                        let reserved = Some(vec!["StockReserved".to_string()]);
                        inventory.every(|answer| answer.events = reserved);
                        sends_keyed(w, &words, cover, field(sku.as_bytes())).await;
                    }
                    None => {
                        let message = message(w, &words, &cover, None);
                        sends(w, message).await;
                    }
                }
            })
        },
    ),
    then(
        r"^the answer is accepted, with delivery APPLIED, holding (one \w+ event|an OrderCreated and then two ItemAdded events|no event)$",
        |w, c| {
            assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            let expected: Vec<&str> = match c.text(0) {
                "no event" => Vec::new(),
                "an OrderCreated and then two ItemAdded events" => {
                    vec!["OrderCreated", "ItemAdded", "ItemAdded"]
                }
                one => vec![one.split(' ').nth(1).unwrap()],
            };
            let answer = &w.handled.last().expect("an answer").1;
            let held: Vec<String> = pages(answer).iter().filter_map(named).collect();
            assert_eq!(held, expected);
            done()
        },
    ),
    then(
        r"^those events are the stream's next, from sequence (\d+) on, and it holds nothing after them$",
        |w, c| {
            let answer = &w.handled.last().expect("an answer").1;
            let recorded: Vec<(String, u64)> = (pages(answer).iter())
                .map(|page| (named(page).unwrap_or_default(), page.plain_sequence()))
                .collect();
            assert_eq!(since_sent(w), recorded);
            let next = c.arg::<u64>(0)..;
            let sequences: Vec<u64> = next.take(recorded.len()).collect();
            assert_eq!(answered(w), sequences);
            done()
        },
    ),
    given(
        r#"^the "order" aggregate refuses (.+) with the refusal (.+)$"#,
        |w, c| {
            let (command, refusal) = (refused_command(c.text(0)), refusal(c.text(1)));
            w.business("order")
                .declare_refusal(command, &bare(&refusal));
            let refuse = Some(crate::tests::business::Refusal::Typed(refusal));
            w.business("order").every(|answer| answer.refuse = refuse);
            done()
        },
    ),
    when(
        r#"^(a client through Handle|a client through HandleSync, naming "\w+"|a policy) sends (a CancelOrder .+|an AddItem for .+)$"#,
        |w, c| {
            Box::pin(async move {
                let cover = w.order();
                let sender = c.text(0).split(' ').nth(1).unwrap();
                let words = format!("a {sender}'s {} command", refused_command(c.text(1)));
                let message = message(w, &words, &cover, None);
                match &quoted(c.text(0))[..] {
                    [] => sends(w, message).await,
                    handlers => sends_naming(w, message, handlers).await,
                }
            })
        },
    ),
    then(
        r"^the answer is refused, carrying (.+), and no text of the business logic's$",
        |w, c| {
            assert_eq!(w.answer(), Answered::Refused(refusal(c.text(0))));
            done()
        },
    ),
    then(
        r"^it holds no event and no handler's result, and nothing is recorded$",
        |w, _| {
            assert_eq!(w.results, []);
            nothing_recorded(w);
            done()
        },
    ),
];

/// The "order" aggregate's state type and rules version.
fn registered(w: &mut Coordinator) -> (String, String) {
    let order = w.aggregate("order");
    let state = format!("/{}", order.state_type);
    (state, order.rules_version.clone())
}

/// Order `order` holding eight events, and the snapshot the rest says.
fn snapshotted(w: &mut Coordinator, order: &str, at: u64, state: &str, version: &str) {
    let cover = w.cover("order", order);
    w.write(&cover, &["ItemAdded"; 8]);
    w.snapshot(&cover, at, state, version);
}

/// The type of the command `words` says that "order" refuses.
fn refused_command(words: &str) -> &str {
    words.split(' ').nth(1).expect("a type")
}

/// The refusal `words` says: its type, and what it holds of the order.
fn refusal(words: &str) -> angzarr_embedded::Any {
    let name = Regex::new(r"^\w+").unwrap();
    let name = name.find(words).expect("a type").as_str();
    let mut refusal = match rejection(&package("order"), name) {
        crate::tests::business::Refusal::Typed(any) => any,
        other => panic!("a typed refusal: {other:?}"),
    };
    if let Some(order) = quoted(words).first() {
        refusal.value = field(order.as_bytes()).into();
    }
    refusal
}

/// The message `words` says, to `cover`, a command stating the sequence
/// `stated`: a client's, an outside system's, or one that a policy
/// produced.
pub(crate) fn message(
    w: &mut Coordinator,
    words: &str,
    cover: &Cover,
    stated: Option<u64>,
) -> Input {
    let of = Regex::new(r"([A-Z]\w+) (command|fact)").unwrap();
    let of = of.captures(words).expect("a message");
    let (name, is_fact) = (of[1].to_string(), &of[2] == "fact");
    for mode in ["STRICT", "AGGREGATE_HANDLES", "COMMUTATIVE"] {
        if words.contains(mode) {
            declares(w, &name, mode);
        }
    }
    let handler = words.contains("policy");
    let produced = handler.then(|| Produced {
        causation: Some(EventRef {
            stream: Some(w.cover("shipping", "ship-1")),
            sequence: Some(Sequence::at(4)),
        }),
        component: "shipping-to-order".to_string(),
        depth: 1,
    });
    let mut message = if is_fact {
        let business = w.business(&cover.aggregate);
        business.declare_fact(&name);
        let quoted = quoted(words.split_once("external_id ").map_or("", |(_, id)| id));
        let external_id = quoted.first().map_or("ship-S1", String::as_str);
        let mut book = w.fact(cover, &name, external_id);
        if let (Some(produced), Some(page)) = (produced, book.page.as_mut()) {
            page.fact_id = Some(angzarr_embedded::v1::Uuid::from_bytes([0x0f; 16]));
            page.provenance = Some(fact_page::Provenance::Produced(produced));
        }
        Input::from(book)
    } else {
        let mut book = w.command(cover, &name);
        if let (Some(produced), Some(page)) = (produced, book.page.as_mut()) {
            page.provenance = Some(command_page::Provenance::Produced(produced));
        }
        Input::from(book)
    };
    expecting(&mut message, stated);
    message
}

/// The page of `message`, a command.
fn command_page_of(message: &mut Input) -> Option<&mut angzarr_embedded::v1::CommandPage> {
    match message {
        Input::Command(book) => book.page.as_mut(),
        Input::Fact(_) => None,
    }
}

/// `message` with nothing that says which one it is.
pub(crate) fn without_an_id(message: &mut Input) {
    match message {
        Input::Command(book) => book.page.as_mut().expect("a page").command_id = None,
        Input::Fact(book) => {
            let page = book.page.as_mut().expect("a page");
            page.provenance = Some(fact_page::Provenance::External(Default::default()));
        }
    }
}

/// The hour that a price was seen at, unless a scenario says a later one.
const NOON: u8 = 12;

/// The order's RecordPriceSeen marks its fields 1, the shop, and 2, the day; its
/// field 3 is when it was sent.
fn marks_its_parts(w: &mut Coordinator) {
    let order = w.business("order");
    order.declare_fact("RecordPriceSeen");
    order.mark_id_parts("RecordPriceSeen", &[1, 2]);
}

/// A client's RecordPriceSeen of `shop` and `day`, sent at the hour `at`, with
/// the id `id`, or none if it is empty. A field that is empty is not on the wire.
fn price_seen(w: &mut Coordinator, id: &str, (shop, day): (&str, u8), at: u8) -> Input {
    marks_its_parts(w);
    let order = w.order();
    let mut message = message(w, "a client's RecordPriceSeen fact", &order, None);
    let origin = FactOrigin {
        external_id: id.to_string(),
        ..FactOrigin::default()
    };
    if let Input::Fact(book) = &mut message {
        let page = book.page.as_mut().expect("a page");
        page.provenance = Some(fact_page::Provenance::External(origin));
    }
    let mut bytes = Vec::new();
    if !shop.is_empty() {
        bytes.extend(field(shop.as_bytes()));
    }
    if day != 0 {
        bytes.extend([0x10, day]);
    }
    bytes.extend([0x18, at]);
    content(&mut message, bytes);
    message
}

/// `message`, stating the sequence `stated`: only a client's command can, and
/// one of a handler's that is to is a scenario that cannot be played.
fn expecting(message: &mut Input, stated: Option<u64>) {
    use angzarr_embedded::v1::Handling;
    let handling = stated.map(|at| Handling {
        expected_sequence: Some(Sequence::at(at)),
    });
    let page = command_page_of(message).and_then(|page| page.provenance.as_mut());
    match page {
        Some(command_page::Provenance::Client(client)) => client.handling = handling,
        _ => assert_eq!(handling, None, "a handler's command states no sequence"),
    }
}

/// `message` as it is sent again: the sequence it states, or its content,
/// as `how` says.
fn restated(message: &mut Input, how: &str) {
    if let Some(stated) = how.strip_prefix("stating sequence ") {
        expecting(message, Some(stated.parse().expect("a sequence")));
    }
    if how.starts_with("naming \"") {
        content(message, b"pear".to_vec());
    }
}

/// `message`'s payload holding `bytes`.
fn content(message: &mut Input, bytes: Vec<u8>) {
    let payload = match message {
        Input::Command(book) => book.page.as_mut().and_then(|page| page.payload.as_mut()),
        Input::Fact(book) => book.page.as_mut().and_then(|page| page.payload.as_mut()),
    };
    payload.expect("a payload").value = bytes.into();
}

/// What came of `cover`'s stream between the message and its repeat.
async fn since(w: &mut Coordinator, cover: &Cover, what: &str) {
    match what {
        "nothing else happened" => {}
        "the stream was ended" => crate::tests::ended_streams::ends(w, cover).await,
        "the stream has moved on to sequence 7" => w.write(cover, &["OrderNoteAdded"; 4]),
        "an event of a type that this release does not know was recorded at sequence 4" => {
            w.write(cover, &["later.v9.Unheard"]);
        }
        other => panic!("not said here: {other}"),
    }
}

/// The aggregate `message` is for.
fn aggregate(message: &Input) -> String {
    message
        .cover()
        .map_or_else(String::new, |cover| cover.aggregate.clone())
}

/// What the world holds before `message` is sent, kept to compare with.
pub(crate) fn marked(w: &mut Coordinator, message: &Input) {
    w.begin();
    w.said.message = Some(message.clone());
    let cover = message.cover().cloned().unwrap_or_default();
    if w.aggregates.contains_key(&cover.aggregate) {
        w.said.asked = w.business(&cover.aggregate).delivered().len();
        w.said.held = w.pages(&cover).len();
        w.speak_of_stream(cover);
    }
}

/// What `words` says a client sends, to the stream `cover`, which names an
/// edition.
async fn sends_in_an_edition(w: &mut Coordinator, words: &str, cover: Cover) {
    w.said.told = Some(match words {
        "a query for events" => crate::tests::queries::refused_query(w, cover),
        "a subscription" => crate::tests::subscriptions::refused_stream(w, cover),
        _ => {
            let message = message(w, &format!("a client's {words}"), &cover, None);
            w.handle(message).await;
            w.answer()
        }
    });
}

/// `message`, sent and answered.
pub(crate) async fn sends(w: &mut Coordinator, message: Input) {
    marked(w, &message);
    w.handle(message).await;
}

/// `message`, sent through its synchronous call, naming `handlers`.
async fn sends_naming(w: &mut Coordinator, message: Input, handlers: &[String]) {
    if w.projectors.is_empty() {
        follows(w, "OrderSummary", "order");
    }
    marked(w, &message);
    w.handle_sync(message, handlers).await;
}

/// The message `words` says, to `cover`, its key field `key`.
async fn sends_keyed(w: &mut Coordinator, words: &str, cover: Cover, key: Vec<u8>) {
    let mut message = message(w, words, &cover, None);
    content(&mut message, key);
    sends(w, message).await;
}

/// A message holding `value` in its field 1, a string's, a message's or some
/// bytes, as the wire has it.
pub(crate) fn field(value: &[u8]) -> Vec<u8> {
    let len = u8::try_from(value.len()).expect("a short value");
    [&[0x0a, len], value].concat()
}

/// The "inventory" stream that the key `sku` names.
pub(crate) fn keyed(sku: &str) -> Cover {
    Cover {
        aggregate: "inventory".to_string(),
        root: angzarr_embedded::ids::compute_root("inventory", sku).ok(),
        edition: None,
    }
}

/// A message with the fault `words` says.
async fn sends_faulty(w: &mut Coordinator, words: &str) {
    let cover = match words {
        r#"a command for the aggregate "nonexistent""# => w.cover("nonexistent", "one"),
        _ => w.order(),
    };
    let name = Regex::new(r"([A-Z]\w+) (command|fact)").unwrap();
    let (name, kind) = match name.captures(words) {
        Some(of) => (of[1].to_string(), of[2].to_string()),
        None => ("AddItem".to_string(), "command".to_string()),
    };
    let kind = match words {
        _ if words.ends_with("as a command") => "command",
        _ if words.ends_with("as a fact") => "fact",
        _ => &kind,
    };
    let type_url = format!("/{}{name}", package("order"));
    let named = cover.aggregate.clone();
    let addressed = Cover {
        aggregate: "order".to_string(),
        ..cover
    };
    let mut message: Input = match kind {
        "fact" => w
            .fact(&addressed, "RecordShipmentDispatch", "ship-S1")
            .into(),
        _ => w.command(&addressed, "AddItem").into(),
    };
    match &mut message {
        Input::Command(book) => {
            book.cover.as_mut().expect("a cover").aggregate = named;
            faulty_command(book.page.as_mut().expect("a page"), &type_url, words);
        }
        Input::Fact(book) => {
            let page = book.page.as_mut().expect("a page");
            page.payload.as_mut().expect("a payload").type_url = type_url;
            if words.contains("does not say where it came from") {
                page.provenance = None;
            }
        }
    }
    if words.ends_with("does not decode") {
        // Business logic with a router of its own, which decodes for it.
        crate::tests::objects::order_in_rust(w);
        content(&mut message, b"\xff".to_vec());
    }
    sends(w, message).await;
}

/// `page`, of the type `type_url`, with what `words` says is missing left
/// out.
fn faulty_command(page: &mut angzarr_embedded::v1::CommandPage, type_url: &str, words: &str) {
    page.payload.as_mut().expect("a payload").type_url = type_url.to_string();
    if words.contains("does not say who sent it") {
        page.provenance = None;
    }
    if words == "a command with no content" {
        page.payload = None;
    }
}

/// The order's business logic fails as `words` say, on every message.
fn fails_so(w: &mut Coordinator, words: &str) {
    let order = w.business("order");
    let may_pass = CodedError {
        code: Code::Unavailable,
        ..CodedError::bug("LEDGER_OFFLINE", [])
    };
    let refuse = |answer: &mut crate::tests::business::Answer, error: CodedError| {
        answer.refuse = Some(error.into())
    };
    match words {
        "fails, saying that this may pass" => {
            order.every(|answer| refuse(answer, may_pass));
        }
        "crashes, that process living on" => order.every(|answer| answer.crashes = true),
        "hangs past the time that the platform allows" => {
            let hold = order.hangs_on(Vec::new());
            w.hosted().next_hangs = Some(std::sync::Arc::clone(&hold));
            w.apps.hangs = Some(hold);
        }
        "fails, and does not say that this may pass" => {
            order.every(|answer| refuse(answer, CodedError::bug("LEDGER_BROKEN", [])));
        }
        "answers with an event that it did not declare" => {
            order.declare_emits("AddItem", &["ItemAdded"]);
            order.every(|answer| answer.events = Some(vec!["ItemMislaid".to_string()]));
        }
        other => panic!("how it fails: {other}"),
    }
}

/// The trouble a scenario puts the aggregate in, or its end (`None`).
fn troubled(w: &mut Coordinator, trouble: Option<&str>) {
    let own = |code: &str| CodedError {
        code: Code::Unavailable,
        ..CodedError::bug(code, [])
    };
    let refuse = match trouble {
        None => None,
        Some("the business process of \"order\" cannot be reached") => {
            Some(own("ANGZARR_REASON_HANDLER_UNAVAILABLE"))
        }
        Some("business logic fails, saying that it may pass, with its own code LEDGER_OFFLINE") => {
            Some(own("LEDGER_OFFLINE"))
        }
        Some("business logic has not yet answered a client's AddItem command for it") => {
            w.apps.hangs = Some(w.business("order").hangs_on(Vec::new()));
            return;
        }
        Some("the upcaster of \"order\" cannot be reached") => {
            w.sidecar("order").down = true;
            return;
        }
        Some(other) => return crate::tests::admission::troubled(w, other),
    };
    if trouble.is_none() {
        crate::tests::admission::passes(w);
        w.sidecar("order").down = false;
    }
    let refuse = refuse.map(Into::into);
    w.business("order").every(|answer| {
        answer.refuse = refuse;
        answer.crashes = false;
    });
}

/// The projector `name`, following `aggregate`.
fn follows(w: &mut Coordinator, name: &str, aggregate: &str) {
    w.aggregate(aggregate);
    let projected = crate::tests::processed::Projected {
        aggregates: vec![aggregate.to_string()],
        ..Default::default()
    };
    w.projectors.insert(name.to_string(), projected);
}

/// The conflict mode of `command`, as its type declares it: one that
/// declares none is STRICT.
fn declares(w: &mut Coordinator, command: &str, mode: &str) {
    let mode = match mode {
        "no conflict mode" => return,
        "STRICT" => ConflictMode::Unspecified,
        mode => ConflictMode::from_str_name(&format!("CONFLICT_MODE_{mode}")).expect("a mode"),
    };
    w.business("order").conflict(command, mode);
}

/// What lands while the first delivery is decided.
fn races(w: &mut Coordinator, race: Race) {
    let asked = w.business("order").delivered().len();
    w.business("order")
        .nth(asked + 1, |answer| answer.race = Some(race));
}

/// The stream `words` says, as it is.
fn stream(w: &mut Coordinator, words: &str) -> Cover {
    if words.starts_with("a new order") {
        return w.cover("order", "order-new");
    }
    if words.starts_with("order ") {
        return w.cover("order", &quoted(words)[0]);
    }
    assert_eq!(
        words, "an order with a snapshot at sequence 50, and events at sequences 51 and 52",
        "no such stream"
    );
    let cover = w.cover("order", "order-snapshot");
    w.write(&cover, &["ItemAdded"; 53]);
    let (state, version) = registered(w);
    w.snapshot(&cover, 50, &state, &version);
    cover
}

/// Two copies of one command decided at the same moment: both have read the
/// stream before either writes.
async fn both_answered(w: &mut Coordinator) {
    let copies = std::mem::take(&mut w.said.copies);
    marked(w, &copies[0]);
    let registry = Arc::new(w.registry());
    let samples = [w.next_sample().0, w.next_sample().0];
    let store = Yielding::over(&w.store);
    let kernel = w.kernel(&registry);
    let [one, two] = [0, 1].map(|n| {
        let Input::Command(book) = copies[n].clone() else {
            panic!("a command: {:?}", copies[n]);
        };
        kernel.kernel().handle_any(&store, book, samples[n])
    });
    let both = async { tokio::join!(one, two) };
    let (one, two) = kernel.during(&store, both).await;
    w.handled.extend(copies.into_iter().zip([one, two]));
}

/// How often the business logic was asked about the message.
fn asked(w: &mut Coordinator) -> usize {
    if w.apps.objects.has_the_order() {
        return w.apps.objects.asked_to_add();
    }
    let message = w.said.message.clone().expect("a message");
    let name = aggregate(&message);
    match w.aggregates.contains_key(&name) {
        true => w.business(&name).delivered().len() - w.said.asked,
        false => 0,
    }
}

/// What it was asked last.
fn last(w: &mut Coordinator) -> Delivered {
    let message = w.said.message.clone().expect("a message");
    let delivered = w.business(&aggregate(&message)).delivered();
    delivered.last().cloned().expect("business logic was asked")
}

/// The sequences of the events it was handed.
fn seen(delivered: &Delivered) -> Vec<u64> {
    let history = delivered.history().map(|book| book.pages.clone());
    (history.unwrap_or_default().iter())
        .map(angzarr_embedded::v1::EventPage::plain_sequence)
        .collect()
}

/// The events it was told the sender had not seen, by type and sequence.
fn unseen(delivered: &Delivered) -> Vec<(String, u64)> {
    let request = delivered.command().expect("a command");
    (request.window.iter())
        .map(|page| (named(page).unwrap_or_default(), page.plain_sequence()))
        .collect()
}

/// The bare type of `page`'s event.
fn named(page: &angzarr_embedded::v1::EventPage) -> Option<String> {
    page_event(page).map(bare)
}

/// The events of the message's stream since it was sent, by type and
/// sequence.
pub(crate) fn since_sent(w: &Coordinator) -> Vec<(String, u64)> {
    let cover = w.said.message.as_ref().and_then(Input::cover);
    (w.pages(cover.expect("a stream")).iter())
        .skip(w.said.held)
        .map(|page| (named(page).unwrap_or_default(), page.plain_sequence()))
        .collect()
}

/// No stream of any aggregate holds what the message would have recorded,
/// nor anything else.
pub(crate) fn nothing_recorded(w: &mut Coordinator) {
    let message = w.said.message.as_ref().expect("a message");
    let aggregate = aggregate(message);
    match w.aggregates.contains_key(&aggregate) {
        true => assert_eq!(since_sent(w), []),
        false => assert_eq!(w.store_covers(&aggregate), []),
    }
}

/// Nothing the message's decision named is recorded: another write that came
/// first is not its.
fn nothing_of_it(w: &mut Coordinator) {
    let payload = w.said.message.as_ref().and_then(|m| m.payload().cloned());
    let name = bare(&payload.expect("a payload"));
    let of_it = recorded(&name).to_string();
    let held = since_sent(w);
    assert!(held.iter().all(|(event, _)| *event != of_it), "{held:?}");
}

/// The pages `answer` holds.
pub(crate) fn pages(
    answer: &Result<Answer, angzarr_embedded::Failure<std::convert::Infallible>>,
) -> Vec<angzarr_embedded::v1::EventPage> {
    let Ok(Answer::Accepted(handled)) = answer else {
        panic!("accepted, not {answer:?}");
    };
    (handled.books().iter())
        .flat_map(|book| book.pages.clone())
        .collect()
}

/// The sequences of the events `answer` holds.
fn sequences(
    answer: &Result<Answer, angzarr_embedded::Failure<std::convert::Infallible>>,
) -> Vec<u64> {
    (pages(answer).iter())
        .map(angzarr_embedded::v1::EventPage::plain_sequence)
        .collect()
}

/// The sequences of the events the last answer holds.
fn answered(w: &Coordinator) -> Vec<u64> {
    sequences(&w.handled.last().expect("an answer").1)
}

/// The events `words` lists: `a PaymentCaptured event and then a
/// PaymentUnexpected event, which flags the fact`.
fn events(words: &str) -> Vec<String> {
    let of = Regex::new(r"an? (\w+) event").unwrap();
    of.captures_iter(words)
        .map(|one| one[1].to_string())
        .collect()
}

/// The last call was told that its target is at `actual`, not `expected`.
fn moved(w: &Coordinator, expected: &str, actual: &str) {
    let answer = w.answer();
    assert_eq!(answer.status(), Some(status("ABORTED")), "{answer:?}");
    let reason = "ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH";
    assert_eq!(answer.reason(), Some(reason), "{answer:?}");
    assert_eq!(answer.arg("expected"), Some(expected), "{answer:?}");
    assert_eq!(answer.arg("actual"), Some(actual), "{answer:?}");
}

/// The last call failed `code`, for `reason` if one is named, its args
/// those `naming` says: a field that is wrong, or `name "value"`.
pub(crate) fn fails(w: &Coordinator, code: &str, reason: &str, naming: &str) {
    let answer = w.answer();
    assert_eq!(answer.status(), Some(status(code)), "{answer:?}");
    if !reason.is_empty() {
        assert_eq!(answer.reason(), Some(reason), "{answer:?}");
    }
    let text = format!("{answer:?}");
    match naming {
        "" => {}
        "naming the provenance field" => assert!(text.contains("provenance"), "{text}"),
        "naming the payload field" => assert!(text.contains("payload"), "{text}"),
        "naming the aggregate" => assert!(text.contains("nonexistent"), "{text}"),
        "naming its type" => {
            let message = w.said.message.as_ref().and_then(Input::payload);
            let sent = &message.expect("a payload").type_url;
            assert_eq!(answer.arg("type_url"), Some(sent.as_str()), "{text}");
        }
        _ => names_args(w, &answer, naming),
    }
}

/// `answer`'s args, as `naming` says them.
fn names_args(w: &Coordinator, answer: &Answered, naming: &str) {
    if naming == "naming the id" {
        let id = match w.said.message {
            Some(Input::Command(_)) => "no-command-id",
            _ => "empty-external-id",
        };
        let reason = answer.reason().expect("a reason");
        return assert!(reason.ends_with(id), "{answer:?}");
    }
    if naming.contains("the stream") {
        let cover = w.said.message.as_ref().and_then(Input::cover);
        let stream = crate::tests::streams::text(cover.expect("a cover"));
        assert_eq!(answer.arg("stream"), Some(stream.as_str()), "{answer:?}");
    }
    if naming == "with no cause" {
        assert_eq!(answer.arg("cause"), None, "{answer:?}");
    }
    if let Some((_, field)) = naming.split_once("the field ") {
        // The answer has no arg of its own for it: the reader's text says it.
        let text = answer.arg("ext_err_txt").expect("why it does not decode");
        let field = format!("field={}", field.trim_matches('"'));
        assert!(text.contains(&field), "{field} in {answer:?}");
    }
    if naming.contains(" its type") {
        let message = w.said.message.as_ref().and_then(Input::payload);
        let sent = &message.expect("a payload").type_url;
        assert_eq!(answer.arg("type_url"), Some(sent.as_str()), "{answer:?}");
    }
    let of = Regex::new(r#"([\w.]+) (?:"([^"]*)"|([A-Z]\w+))"#).unwrap();
    for arg in of.captures_iter(naming) {
        let name = match &arg[1] {
            "type" => "input_type",
            "naming" if answer.arg("aggregate").is_none() => "component",
            "naming" => "aggregate",
            "field" => continue,
            other => other,
        };
        let value = arg.get(2).or(arg.get(3)).map_or("", |value| value.as_str());
        let given = answer
            .arg(name)
            .unwrap_or_else(|| panic!("{name} of {answer:?}"));
        assert!(
            given == value || given.ends_with(&format!(".{value}")),
            "{name} of {answer:?}"
        );
    }
    if naming.ends_with("the bin sent") {
        let bin = w.cover("inventory", "bin-1").root.expect("a root");
        assert_eq!(
            answer.arg("key"),
            Some(bin.to_string().as_str()),
            "{answer:?}"
        );
    }
}

/// Whether the last call's status says that the same again may help.
fn tells(w: &Coordinator, may_help: bool) {
    use angzarr_embedded::angzarr_proto::google::rpc::Code;
    let code = w.answer().status().expect("a failure");
    assert_eq!(code == Code::Unavailable, may_help, "{code:?}");
}

/// `causation` names `delivered`: its id, and what sent it.
fn names_as_cause(delivered: &Delivered, causation: event_meta::Causation) {
    use angzarr_embedded::v1::{command_cause, fact_cause};
    let input = delivered.input().expect("the message");
    match (causation, input) {
        (event_meta::Causation::Command(cause), Input::Command(book)) => {
            let page = book.page.expect("a page");
            assert_eq!(cause.command_id, page.command_id);
            match (cause.provenance, page.provenance) {
                (
                    Some(command_cause::Provenance::Client(_)),
                    Some(command_page::Provenance::Client(_)),
                ) => {}
                (
                    Some(command_cause::Provenance::Produced(named)),
                    Some(command_page::Provenance::Produced(sent)),
                ) => assert_eq!(named, sent),
                other => panic!("another sender: {other:?}"),
            }
        }
        (event_meta::Causation::Fact(cause), Input::Fact(book)) => {
            let page = book.page.expect("a page");
            assert_eq!(cause.fact_id, page.fact_id);
            match (cause.provenance, page.provenance) {
                (
                    Some(fact_cause::Provenance::External(named)),
                    Some(fact_page::Provenance::External(sent)),
                ) => {
                    let id = angzarr_embedded::ids::external_fact_id(&sent.external_id);
                    assert_eq!(cause.fact_id, Some(id), "derived from its external id");
                    assert_eq!(named, sent);
                }
                (
                    Some(fact_cause::Provenance::Produced(named)),
                    Some(fact_page::Provenance::Produced(sent)),
                ) => assert_eq!(named, sent),
                other => panic!("another origin: {other:?}"),
            }
        }
        other => panic!("another message: {other:?}"),
    }
}
