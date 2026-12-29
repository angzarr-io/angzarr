//! An event handler that angzarr suspends, for the streams it stopped at, and
//! the operator's resume of it (handler_failure.feature,
//! handler_suspension.feature, catch_up.feature, dead_letter_queue.feature).

use std::num::NonZeroU32;
use std::sync::Arc;

use angzarr_embedded::angzarr_ports::{RuntimeStore as _, Suspended, Suspension};
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::log::{ACT, ACTS, ASKED, OUTCOME};
use angzarr_embedded::testing::{block_on_ready, LoggedEvent};
use angzarr_embedded::v1::Cover;
use angzarr_embedded::Letter;
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_proto_transport_distributed::v1::replayed_dead_letter::Outcome;
use angzarr_proto_transport_distributed::v1::{CatchUpOutcome, ResumeSuspensionRequest};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::catch_up::{asks_catch_up, the_caught};
use crate::tests::dead_letter_queue::{id_of, letter, lists_of, puts_back};
use crate::tests::deletes::deletes;
use crate::tests::handler_failure::handed_to;
use crate::tests::policies::{reaction, reacts, Header};
use crate::tests::policy::{internal, locked, Root};
use crate::tests::projecting::{inline_named, run_inline, run_inline_of, Broken};
use crate::tests::whats_away::given_up;
use crate::tests::world::Coordinator;

/// The event that a handler of these scenarios stops at.
const PLACED: &str = "OrderPlaced";

/// What its aggregate's fault answers a command.
const FAULT: &str = "STOCK_LEDGER_BROKEN";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-1716
    given(
        r#"^a projector "(\w+)" of aggregates "order" and "payment", its platform setting (none|three), and a policy "(\w+)" from "order" to "inventory"$"#,
        |w, c| {
            run_inline_of(w, c.text(0), &["order", "payment"]);
            w.policy(c.text(2), "order", "inventory");
            if c.text(1) == "three" {
                suspends_after(w, 3);
            }
            done()
        },
    ),
    given(
        r#"^"(\w+)" (fails INTERNAL|crashes) on the OrderPlaced event of each order from "order-1" to "order-\d+", but handles every other event$"#,
        |w, c| {
            let how = match c.text(1) {
                "crashes" => Broken::Crashes,
                _ => Broken::Fails(internal(FAULT)),
            };
            breaks(w, c.text(0), PLACED, how);
            done()
        },
    ),
    when(
        r#"^order "order-(\d+)" records OrderPlaced, the others having done so before$"#,
        |w, c| {
            Box::pin(async move {
                let last: u32 = c.arg(0);
                let name = w.projecting[0].name.clone();
                stops_at(w, 1..=last - 1).await;
                assert!(!is_suspended(w, &name), "not until the last");
                stops_at(w, last..=last).await;
            })
        },
    ),
    then(
        r#"^"(\w+)"(?:, not suspended until then,)? is suspended on "order"(?: and on "payment")?, and an alert of its own says so$"#,
        |w, c| {
            assert!(is_suspended(w, c.text(0)));
            assert_eq!(*locked(&w.suspended), [c.text(0)], "once");
            done()
        },
    ),
    then(
        r#"^when order "([\w-]+)" and payment "([\w-]+)" record an event, "(\w+)" is handed neither, and "(\w+)" is handed the order's$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                let payment = w.cover("payment", c.text(1));
                forgets(w, c.text(2));
                w.record(&order, "OrderNoted", None).await;
                w.record(&payment, "PaymentTaken", None).await;
                assert_eq!(handed_to(w, c.text(2)), []);
                let policy = handed_to(w, c.text(3));
                assert_eq!(policy.last(), Some(&(order, "OrderNoted".to_string())));
            })
        },
    ),
    then(r#"^after a restart "(\w+)" is still suspended$"#, |w, c| {
        Box::pin(async move {
            restarts(w).await;
            handed_nothing_and_suspended(w, c.text(0));
        })
    }),
    // C-1501
    given(
        r#"^a projector "(\w+)" of aggregate "order" that angzarr has suspended, with a dead letter for each order that it failed on$"#,
        |w, c| {
            Box::pin(async move {
                suspends_after(w, 3);
                suspended_by(w, c.text(0), 3).await;
                w.dlq.before = w.letters();
                assert_eq!(w.dlq.before.len(), 3);
            })
        },
    ),
    when(
        r#"^an operator asks many times for the dead letters of "(\w+)"$"#,
        |w, c| {
            Box::pin(async move {
                for _ in 0..8 {
                    lists_of(w, c.text(0)).await;
                }
            })
        },
    ),
    then(r"^every answer is the same$", |w, _| {
        if let Some(first) = w.stands.first() {
            assert_eq!(w.stands.len(), 8);
            let suspended =
                |stands: &angzarr_embedded::v1::ComponentReadiness| stands.suspensions.len() == 1;
            assert!(first.as_ref().is_ok_and(suspended), "{first:?}");
            assert!(w.stands.iter().all(|one| one == first), "{:?}", w.stands);
            return done();
        }
        let every = &w.dlq.every;
        assert_eq!(every.len(), 8);
        assert_eq!(every[0].len(), 3, "each letter");
        assert!(every.iter().all(|one| *one == every[0]), "{every:?}");
        done()
    }),
    then(
        r#"^"(\w+)" is handed no event, its dead letters are unchanged, and the suspension stands$"#,
        |w, c| {
            handed_nothing_and_suspended(w, c.text(0));
            assert_eq!(w.letters(), w.dlq.before);
            done()
        },
    ),
    // C-1717
    given(
        r#"^a projector "(\w+)" of aggregate "order", its business logic running <logic runs>, its platform setting three$"#,
        |w, c| {
            w.holds_for("logic runs", "in the application's own process");
            run_inline(w, c.text(0), "order");
            suspends_after(w, 3);
            done()
        },
    ),
    given(
        r#"^two orders on whose events "(\w+)" failed INTERNAL$"#,
        |w, c| {
            Box::pin(async move {
                breaks(w, c.text(0), PLACED, Broken::Fails(internal(FAULT)));
                stops_at(w, 1..=2).await;
                assert_eq!(w.letters().len(), 2);
            })
        },
    ),
    when(r"^<what happens> of a third order$", |w, _| {
        Box::pin(async move {
            let happens = w.row["what happens"].clone();
            a_third_order(w, &happens).await;
        })
    }),
    then(
        r#"^"(\w+)" is not suspended, and is handed the events of further orders as soon as it can be reached$"#,
        |w, c| {
            Box::pin(async move {
                assert!(!is_suspended(w, c.text(0)));
                mended(w, c.text(0));
                forgets(w, c.text(0));
                stops_at(w, 4..=4).await;
                let further = (w.cover("order", "order-4"), PLACED.to_string());
                assert_eq!(handed_to(w, c.text(0)), [further]);
            })
        },
    ),
    // C-1718
    given(
        r#"^a projector "(\w+)" of aggregate "order", suspended because it failed INTERNAL on the OrderPlaced events of 128 orders, "order-1" among them$"#,
        |w, c| Box::pin(async move { suspended_by(w, c.text(0), 128).await }),
    ),
    given(
        r#"^(a corrected release runs|the release that fails on them still runs)$"#,
        |w, c| {
            if c.text(0) == "a corrected release runs" {
                let name = w.projecting[0].name.clone();
                mended(w, &name);
            }
            done()
        },
    ),
    when(
        r#"^an operator resumes "(\w+)", and order "([\w-]+)" records (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                forgets(w, c.text(0));
                resumes(w, c.text(0)).await;
                let order = w.cover("order", c.text(1));
                w.record(&order, c.text(2), None).await;
            })
        },
    ),
    then(
        r#"^it is handed the OrderPlaced event of "([\w-]+)" first, and (projects it and then (\w+), and that dead letter has left the DLQ|fails, with an alert, that dead letter counting one failure more, and is not suspended)$"#,
        |w, c| {
            let order = w.cover("order", c.text(0));
            let name = w.projecting[0].name.clone();
            let placed = PLACED.to_string();
            let mut letters = w.letters();
            letters.retain(|letter| letter.stream == order);
            if !c.text(2).is_empty() {
                assert_eq!(handed(w, &name, &order), [placed, c.arg(2)]);
                assert_eq!(letters, []);
                return done();
            }
            assert_eq!(handed(w, &name, &order), [placed]);
            assert_eq!(letters[0].failures, 2);
            let alerts = w.alerts();
            assert_eq!(alerts.len(), 128 + 1, "each failure's");
            assert!(!is_suspended(w, &name));
            done()
        },
    ),
    then(r"^it is handed nothing of the other 127$", |w, _| {
        let name = w.projecting[0].name.clone();
        let order = w.cover("order", "order-1");
        let handed = handed_to(w, &name);
        assert!(handed.iter().all(|(of, _)| *of == order), "{handed:?}");
        done()
    }),
    // C-1723
    given(
        r#"^a policy "(\w+)" from "order" to "inventory" and "shipping", its platform setting three$"#,
        |w, c| {
            let header = Header {
                name: c.arg(0),
                input: "order".to_string(),
                output: "inventory".to_string(),
            };
            let stock = Root::Named("inv-1".to_string());
            let ship = Root::Named("ship-1".to_string());
            reacts(
                w,
                &header,
                reaction(PLACED, "inventory", "ReserveStock", stock),
            );
            let shipped = reaction("OrderShipped", "shipping", "BookCarrier", ship);
            reacts(w, &header, shipped);
            w.business("shipping").sent("BookCarrier");
            suspends_after(w, 3);
            done()
        },
    ),
    given(
        r#"^"inventory" fails INTERNAL on every ReserveStock command$"#,
        |w, _| {
            let fails = internal(FAULT).into();
            w.business("inventory")
                .every(|answer| answer.refuse = Some(fails));
            done()
        },
    ),
    when(
        r#"^three orders each record OrderPlaced, which "\w+" answers with a ReserveStock command$"#,
        |w, _| Box::pin(async move { stops_at(w, 1..=3).await }),
    ),
    then(
        r#"^when a further order records OrderShipped, which it would answer with a command for "shipping", it is handed nothing$"#,
        |w, _| {
            Box::pin(async move {
                let name = w.policies[0].name.clone();
                let before = handed_to(w, &name);
                let order = w.cover("order", "order-4");
                w.record(&order, "OrderShipped", None).await;
                assert_eq!(handed_to(w, &name), before);
                assert!(w.business("shipping").delivered().is_empty());
            })
        },
    ),
    // C-1905
    given(
        r#"^the projector "(\w+)" of aggregate "order", its platform setting three, which angzarr suspended because it failed INTERNAL on the OrderPlaced events of orders "order-1", "order-2" and "order-3"$"#,
        |w, c| {
            Box::pin(async move {
                suspends_after(w, 3);
                suspended_by(w, c.text(0), 3).await;
            })
        },
    ),
    given(
        r#"^a corrected release of (?:the projector )?"(\w+)" runs$"#,
        |w, c| {
            mended(w, c.text(0));
            forgets(w, c.text(0));
            done()
        },
    ),
    when(r"^<what happens>$", |w, _| {
        Box::pin(async move {
            let happens = w.row["what happens"].clone();
            if happens.starts_with("its child process") {
                return given_up(w, &happens);
            }
            to_a_suspended_handler(w, &happens).await;
        })
    }),
    then(
        r#"^(?:the projector )?"(\w+)" is handed nothing, and is still suspended$"#,
        |w, c| {
            handed_nothing_and_suspended(w, c.text(0));
            done()
        },
    ),
    // C-1906, C-2287
    given(
        r#"^(?:a|the) projector "(\w+)" of (?:aggregate "order"|(aggregates "order" and "payment")), which angzarr suspended after it had failed on the OrderPlaced event of order "order-1"(?: and had handled the PaymentTaken event of payment "([\w-]+)")?$"#,
        |w, c| {
            Box::pin(async move {
                suspends_after(w, 1);
                if !c.text(1).is_empty() {
                    run_inline_of(w, c.text(0), &["order", "payment"]);
                    let payment = w.cover("payment", c.text(2));
                    w.record(&payment, "PaymentTaken", None).await;
                    let taken = (payment, "PaymentTaken".to_string());
                    assert_eq!(handed_to(w, c.text(0)), [taken]);
                }
                suspended_by(w, c.text(0), 1).await;
            })
        },
    ),
    given(
        r#"^order "([\w-]+)" then recorded (\w+), and payment "([\w-]+)" (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                let payment = w.cover("payment", c.text(2));
                w.record(&order, c.text(1), None).await;
                w.record(&payment, c.text(3), None).await;
            })
        },
    ),
    given(
        r#"^order "([\w-]+)" recorded (\w+) while it was suspended$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                w.record(&order, c.text(1), None).await;
                w.dlq.before = w.letters();
            })
        },
    ),
    when(
        r#"^an operator resumes (?:the projector )?"(\w+)", and (?:then <what happens>|neither order records an event)$"#,
        |w, c| {
            Box::pin(async move {
                resumes(w, c.text(0)).await;
                if let Some(happens) = w.row.get("what happens").cloned() {
                    goes_on(w, c.text(0), &happens).await;
                }
            })
        },
    ),
    then(
        r#"^it is handed (\w+(?:(?:, \w+)* and \w+)?) of (order|payment) "([\w-]+)", in that order, each once, and nothing else$"#,
        |w, c| {
            let name = w.projecting[0].name.clone();
            let stream = w.cover(c.text(1), c.text(2));
            let said = c.text(0).replace(" and ", ", ");
            let said = said.split(", ").map(|event| (stream.clone(), event.into()));
            assert_eq!(handed_to(w, &name), said.collect::<Vec<_>>());
            done()
        },
    ),
    then(
        r#"^the projector "(\w+)" is not suspended, and is handed nothing$"#,
        |w, c| {
            assert!(!is_suspended(w, c.text(0)));
            assert_eq!(handed_to(w, c.text(0)), []);
            done()
        },
    ),
    then(
        r#"^the dead letter of order "[\w-]+" is as it was$"#,
        |w, _| {
            let of_the_operator = |letters: Vec<Letter>| -> Vec<Letter> {
                // Whether its stream counts to a suspension is the store's.
                let counts = |letter| Letter {
                    counts: false,
                    ..letter
                };
                letters.into_iter().map(counts).collect()
            };
            assert_eq!(w.letters().len(), 1);
            let before = of_the_operator(w.dlq.before.clone());
            assert_eq!(of_the_operator(w.letters()), before);
            done()
        },
    ),
    // C-2277
    given(
        r#"^angzarr has suspended "(\w+)", which is behind on order "[\w-]+"$"#,
        |w, c| {
            suspended(w, c.text(0));
            done()
        },
    ),
    then(r"^the answer reports that order suspended$", |w, _| {
        let outcomes = the_caught(w).iter().map(|caught| caught.outcome());
        let outcomes: Vec<_> = outcomes.collect();
        assert_eq!(outcomes, [CatchUpOutcome::Suspended]);
        done()
    }),
    // C-1903
    given(
        r#"^"(\w+)" can handle the event of dead letter (\d+) now$"#,
        |w, c| {
            let stream = letter(w, c.arg(1)).stream;
            let projector = inline_named(w, c.text(0)).expect("a projector");
            projector.sticks_on(&stream, None);
            done()
        },
    ),
    given(
        r#"^angzarr suspended the projector "(\w+)", whose corrected release runs$"#,
        |w, c| {
            run_inline(w, c.text(0), "order");
            suspended(w, c.text(0));
            done()
        },
    ),
    when(r#"^the operator resumes "(\w+)"$"#, |w, c| {
        Box::pin(async move { asks_to_resume(w, c.text(0)).await })
    }),
    when(
        r#"^the operator puts back all dead letters of "(\w+)", which has none$"#,
        |w, c| {
            run_inline(w, c.text(0), "order");
            let which = Which::Handler(c.arg(0));
            Box::pin(async move { puts_back(w, Some(which)).await })
        },
    ),
    then(
        r"^the operator is told (that the event was handled|that it is gone|that it has none|that it goes on|that it is not suspended)$",
        |w, c| {
            match c.text(0) {
                "that the event was handled" => {
                    assert!(matches!(told(w)[..], [Outcome::Handled(_)]));
                }
                "that it is gone" => {
                    assert_eq!(w.dlq.thrown_out, Some(Ok(())));
                    let id = w.dlq.id(8);
                    assert!(w.letters().iter().all(|one| id_of(one) != id));
                }
                "that it has none" => assert_eq!(told(w), []),
                "that it goes on" => assert_eq!(w.resumed, Some(Ok(()))),
                _ => {
                    let refused = w.resumed.clone().expect("asked").expect_err("refused");
                    assert_eq!(refused.key, "ANGZARR_REASON_SUSPENSION_NOT_FOUND");
                }
            }
            done()
        },
    ),
    then(
        r"^the log holds one line for it, which names the act, what it was asked for, and that outcome$",
        |w, _| {
            let lines = w.logged.of(ACTS);
            let [line] = &lines[..] else {
                panic!("one line: {lines:?}");
            };
            let field = |name| LoggedEvent::field(line, name).unwrap_or_default();
            let said = (field(ACT), field(ASKED), field(OUTCOME));
            let id = letter_id(w);
            let expected = match w.row["act"].as_str() {
                "resumes \"OrderBoard\"" => ("resume", "OrderBoard", "resumed: 1"),
                "resumes \"OrderSummary\"" => (
                    "resume",
                    "OrderSummary",
                    "ANGZARR_REASON_SUSPENSION_NOT_FOUND",
                ),
                "puts back dead letter 8" => ("put_back", &*id, "handled: 1"),
                "throws out dead letter 8" => ("throw_out", &*id, "gone: 1"),
                _ => ("put_back", "every one of OrderTotals", "none"),
            };
            assert_eq!(said, expected);
            done()
        },
    ),
];

/// What the log says dead letter 8 was asked for as: by its id in the store.
fn letter_id(w: &Coordinator) -> String {
    format!("dead letter {}", w.dlq.id(8))
}

/// How each dead letter put back ended.
fn told(w: &Coordinator) -> Vec<Outcome> {
    let told = w.dlq.told().iter();
    told.map(|one| one.outcome.clone().expect("an outcome"))
        .collect()
}

// ------------------------------------------------------- a handler that breaks

pub(crate) fn suspends_after(w: &mut Coordinator, streams: u32) {
    w.suspend_after = NonZeroU32::new(streams);
}

/// The projector `name` does `how` on each `event` from here on.
fn breaks(w: &Coordinator, name: &str, event: &str, how: Broken) {
    let projector = inline_named(w, name).expect("a projector");
    *projector.broken.lock().unwrap() = Some((event.to_string(), how));
}

/// A release of the projector `name` that handles everything runs.
fn mended(w: &Coordinator, name: &str) {
    let projector = inline_named(w, name).expect("a projector");
    *projector.broken.lock().unwrap() = None;
    *projector.every.lock().unwrap() = None;
}

/// What the projector `name` was handed, forgotten: a Then speaks of what came
/// after.
fn forgets(w: &Coordinator, name: &str) {
    let projector = inline_named(w, name).expect("a projector");
    projector.handed.lock().unwrap().clear();
}

/// The events of `stream` that `name` was handed.
fn handed(w: &Coordinator, name: &str, stream: &Cover) -> Vec<String> {
    let handed = handed_to(w, name).into_iter();
    handed
        .filter(|(of, _)| of == stream)
        .map(|(_, event)| event)
        .collect()
}

/// Each of the orders `numbers` records OrderPlaced, one after the other.
async fn stops_at(w: &mut Coordinator, numbers: std::ops::RangeInclusive<u32>) {
    for n in numbers {
        let order = w.cover("order", &format!("order-{n}"));
        w.record(&order, PLACED, None).await;
    }
}

/// The projector `name`, suspended by the last of the `orders` it stopped at.
pub(crate) async fn suspended_by(w: &mut Coordinator, name: &str, orders: u32) {
    run_inline(w, name, "order");
    breaks(w, name, PLACED, Broken::Fails(internal(FAULT)));
    stops_at(w, 1..=orders).await;
    assert!(is_suspended(w, name));
    forgets(w, name);
}

/// What `happens` of a third order, the projector having stopped at two.
async fn a_third_order(w: &mut Coordinator, happens: &str) {
    let name = w.projecting[0].name.clone();
    let first = w.cover("order", "order-1");
    match happens {
        "\"OrderSummary\" answers UNAVAILABLE for an event" => {
            let away = CodedError {
                code: Code::Unavailable,
                ..CodedError::bug("LEDGER_OFFLINE", [])
            };
            let projector = inline_named(w, &name).expect("a projector");
            *projector.every.lock().unwrap() = Some(away);
        }
        "one of the two dead letters is put back and handled, and \"OrderSummary\" then fails INTERNAL on an event" =>
        {
            mended(w, &name);
            puts_back(w, Some(Which::Stream(first))).await;
            breaks(w, &name, PLACED, Broken::Fails(internal(FAULT)));
        }
        "one of the two orders is deleted, and \"OrderSummary\" then fails INTERNAL on an event" => {
            deletes(w, &first).await;
        }
        "\"OrderSummary\" fails INTERNAL on the delete" => {
            mended(w, &name);
            stops_at(w, 3..=3).await;
            breaks(w, &name, "StreamDeleted", Broken::Fails(internal(FAULT)));
            let third = w.cover("order", "order-3");
            deletes(w, &third).await;
            assert_eq!(w.letters().len(), 3, "the delete's among them");
            return;
        }
        other => panic!("nothing happens so: {other}"),
    }
    stops_at(w, 3..=3).await;
    let third = w.cover("order", "order-3");
    let letters = w.letters();
    assert!(letters.iter().any(|one| one.stream == third), "{letters:?}");
}

/// What `happens` while the projector is suspended, three orders having
/// stopped it, or else to an event that waits.
async fn to_a_suspended_handler(w: &mut Coordinator, happens: &str) {
    let first = w.cover("order", "order-1");
    match happens {
        "order \"order-1\" and order \"order-4\" each record an event" => {
            let fourth = w.cover("order", "order-4");
            for order in [first, fourth] {
                w.record(&order, "OrderNoted", None).await;
            }
        }
        "an operator puts back the dead letter of order \"order-1\"" => {
            puts_back(w, Some(Which::Stream(first))).await;
        }
        "order \"order-1\" is deleted, so that fewer than three orders have stopped it" => {
            deletes(w, &first).await;
            assert_eq!(w.letters().len(), 2);
        }
        "the application is started again" => restarts(w).await,
        other => crate::tests::away_targets::to_a_waiting_event(w, other).await,
    }
}

/// What `happens` once an operator resumed `name`.
async fn goes_on(w: &mut Coordinator, name: &str, happens: &str) {
    match happens {
        "order \"order-1\" records OrderShipped" => {
            let order = w.cover("order", "order-1");
            w.record(&order, "OrderShipped", None).await;
        }
        "the operator puts back the dead letter of order \"order-1\"" => {
            let order = w.cover("order", "order-1");
            puts_back(w, Some(Which::Stream(order))).await;
        }
        "the operator asks for it to be caught up on payment \"pay-1\"" => {
            let payment = w.cover("payment", "pay-1");
            asks_catch_up(w, name, Scope::Stream(payment)).await;
        }
        other => panic!("nothing happens so: {other}"),
    }
}

// ------------------------------------------------------- suspended and resumed

/// The application started again: nothing of what it remembered is left.
async fn restarts(w: &mut Coordinator) {
    w.memory = Arc::default();
    w.restarted().await;
}

/// Whether `name` is suspended whole, on every aggregate it follows.
pub(crate) fn is_suspended(w: &Coordinator, name: &str) -> bool {
    let kept = block_on_ready(w.store.suspensions(name)).expect("read");
    let kept: Vec<Suspension> = kept.into_iter().map(|held| held.suspension).collect();
    assert!(kept.is_empty() || kept == [Suspension::of_handler(name)]);
    !kept.is_empty()
}

/// `name` suspended whole, as angzarr leaves it.
pub(crate) fn suspended(w: &mut Coordinator, name: &str) {
    let suspended = Suspended {
        suspension: Suspension::of_handler(name),
        since: w.next_sample().0,
    };
    block_on_ready(w.store.suspend(&suspended)).expect("suspended");
}

/// An operator's request that the handler `name` goes on, answered.
async fn asks_to_resume(w: &mut Coordinator, name: &str) {
    let request = ResumeSuspensionRequest {
        component: name.to_string(),
        ..ResumeSuspensionRequest::default()
    };
    let registry = Arc::new(w.registry());
    let (kernel, store) = (w.kernel(&registry), w.store.clone());
    let call = kernel.kernel().resume_suspension(&store, &request);
    w.resumed = Some(w.heard(kernel.during(&store, call)).await);
}

/// The handler `name` resumed.
pub(crate) async fn resumes(w: &mut Coordinator, name: &str) {
    asks_to_resume(w, name).await;
    assert_eq!(w.resumed, Some(Ok(())));
}

#[track_caller]
fn handed_nothing_and_suspended(w: &Coordinator, name: &str) {
    match w.projectors.get(name) {
        Some(projected) => assert_eq!(*projected.books.lock().unwrap(), []),
        None => assert_eq!(handed_to(w, name), []),
    }
    assert!(is_suspended(w, name));
}
