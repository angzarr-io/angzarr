//! Scenarios that speak of an application as its platform runs it: started,
//! crashed and started again on one file, over a store that is busy or full,
//! its handlers failing or hanging ([`crate::tests::hosted`]).

use angzarr_embedded::angzarr_ports::Cause;
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded::v1::Cover;
use angzarr_embedded::StoreError;

use crate::tests::answer::{status, Answered};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{rejection, Rule};
use crate::tests::hosted::{until, until_passing};
use crate::tests::policy::{locked, Arm, Reaction, Root};
use crate::tests::projecting::{inline_named, run_inline, Pace};
use crate::tests::refusals::{events_of, BUY_IN};
use crate::tests::world::Coordinator;

/// What a scenario on an App keeps between its steps.
#[derive(Default)]
pub(crate) struct Apps {
    /// An import, where the scenario is of one.
    pub(crate) transfer: crate::tests::store_transfer::Transfer,
    /// The projector with a database of its own, if it has one.
    pub(crate) own_database: Option<crate::tests::own_database::OwnDatabase>,
    /// The call whose write has begun.
    pub(crate) begun: Option<crate::tests::begun_writes::Begun>,
    /// What a stopped projector did, and how its stop went.
    pub(crate) stop: crate::tests::stops::Stop,
    /// What its platform is answered about the runtime's health.
    pub(crate) health: Option<crate::tests::stops::Health>,
    /// The other processes, and how the App reaches the streams they hold.
    pub(crate) processes: Vec<crate::tests::processes::Process>,
    pub(crate) reached: Option<crate::tests::processes::Reached>,
    /// Why its platform is told that it does not start.
    pub(crate) refused: Option<Report>,
    /// Calls under way at once, each by its stream.
    pub(crate) calls: Vec<crate::tests::application::Call>,
}

/// How many streams one handler handles at once (angzarr-embedded's
/// `INSTANCES`).
pub(crate) const INSTANCES: usize = 8;

/// The names of the events the App records on `order`, one after another, each
/// by a command of its own made before the first is sent.
pub(crate) async fn records_each(w: &mut Coordinator, records: &[(&str, &str)]) {
    let books: Vec<_> = (records.iter())
        .map(|(order, command)| {
            let cover = w.cover("order", order);
            w.command(&cover, command)
        })
        .collect();
    for book in books {
        w.handle(book).await;
        let answer = w.answer();
        assert_eq!(answer.delivery(), Some("APPLIED"), "{answer:?}");
    }
}

/// The events of order `order` that the projector `name` was handed, in order.
pub(crate) fn handed(w: &Coordinator, name: &str, order: &str) -> Vec<String> {
    of_order(
        w,
        order,
        &inline_named(w, name).expect("a projector").handed,
    )
}

/// Those of `events` that are order `order`'s, by name.
pub(crate) fn of_order(
    w: &Coordinator,
    order: &str,
    events: &std::sync::Mutex<Vec<(Cover, String)>>,
) -> Vec<String> {
    let stream = w.cover("order", order);
    (locked(events).iter())
        .filter(|(at, _)| *at == stream)
        .map(|(_, event)| event.clone())
        .collect()
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)", (?:in the runtime's own process|attached in the process that owns the store)$"#,
        |w, c| {
            run_inline(w, c.text(0), c.text(1));
            done()
        },
    ),
    given(
        r#"^the runtime crashed at the very moment that order "([\w-]+)" had recorded (\w+), before it did anything more$"#,
        |w, c| Box::pin(async move { crashed_once_recorded(w, c.text(0), c.text(1)).await }),
    ),
    when(
        r#"^the runtime starts again, and order "([\w-]+)" records (\w+)$"#,
        |w, c| {
            Box::pin(async move {
                let command = format!("Record{}", c.text(1));
                records_each(w, &[(c.text(0), &command)]).await;
            })
        },
    ),
    then(
        r#"^"(\w+)" is handed (\w+) and then (\w+), each once$"#,
        |w, c| {
            let events = handed(w, c.text(0), "order-1");
            assert_eq!(events, [c.text(1), c.text(2)]);
            done()
        },
    ),
    given(
        r#"^"(\w+)" fails INTERNAL on an OrderCreated event of one order$"#,
        |w, c| {
            let failing = (w.cover("order", "order-1"), "OrderCreated".to_string());
            let projector = inline_named(w, c.text(0)).expect("a projector");
            *locked(&projector.fails_on) = Some(failing);
            done()
        },
    ),
    when(
        r"^that order and another each record an OrderCreated event and a later one$",
        |w, _| {
            Box::pin(async move {
                let created = [("order-1", "CreateOrder"), ("order-2", "CreateOrder")];
                let later = [("order-1", "AddItem"), ("order-2", "AddItem")];
                records_each(w, &[created, later].concat()).await;
            })
        },
    ),
    then(
        r#"^no later event of the first order is handed to "(\w+)", and its dead letter is kept$"#,
        |w, c| {
            let events = handed(w, c.text(0), "order-1");
            assert!(events.iter().all(|e| e == "OrderCreated"), "{events:?}");
            assert!(!events.is_empty(), "it was handed the event it fails on");
            let letters = w.letters();
            let [letter] = &letters[..] else {
                panic!("one dead letter: {letters:?}");
            };
            assert_eq!(letter.handler, c.text(0));
            assert_eq!(letter.stream, w.cover("order", "order-1"));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed both events of the other order, once each, in sequence order$"#,
        |w, c| {
            let events = handed(w, c.text(0), "order-2");
            assert_eq!(events, ["OrderCreated", "ItemAdded"]);
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" of aggregate "([\w-]+)", set to three tries, that answers (\w+) with a (\w+) fact for "([\w-]+)" "([\w-]+)"$"#,
        |w, c| {
            w.retry.max_retries = 2;
            let script = w.policy(c.text(0), c.text(1), c.text(4));
            w.business(c.text(4)).declare_fact(c.text(3));
            let fact = sends(c.text(2), c.text(4), (Arm::Fact, c.text(3)), c.text(5));
            locked(&script).reactions.push(fact);
            done()
        },
    ),
    given(r"^<what fails> twice, and then not again$", |w, _| {
        fails_twice(w);
        done()
    }),
    then(
        r#"^"([\w-]+)" "([\w-]+)" records the fact once, and the position of "(\w+)" is past the OrderPlaced event$"#,
        |w, c| {
            let target = w.cover(c.text(0), c.text(1));
            assert_eq!(w.pages(&target).len(), 1);
            assert_eq!(w.position(c.text(2), &w.order()), 1);
            let def = (w.policies.iter()).find(|def| def.name == c.text(2));
            let handed = locked(&def.expect("a policy").script).sources.len();
            let asked = w.business(c.text(0)).delivered().len();
            // The one that failed twice was asked three times, the other
            // once.
            assert_eq!(handed.max(asked), 3, "handed {handed}, asked {asked}");
            done()
        },
    ),
    then(
        r"^no dead letter is written(?:,)? and no alert is raised$",
        |w, _| {
            assert_eq!(w.letters(), []);
            assert_eq!(w.alerts(), Vec::<String>::new());
            done()
        },
    ),
    given(
        r"^a started application whose store another writer keeps busy$",
        |w, _| {
            w.aggregate("order");
            w.business("order").sent("CreateOrder");
            w.hosted().busy_timeout = std::time::Duration::from_millis(1);
            w.started();
            w.hosted().keep_busy();
            done()
        },
    ),
    when(
        r"^a command's write fails because the store is busy$",
        |w, _| {
            Box::pin(async move {
                let cover = w.order();
                let book = w.command(&cover, "CreateOrder");
                w.handle(book).await;
            })
        },
    ),
    then(
        r"^the caller is answered (\w+) (ANGZARR_REASON_\w+)$",
        |w, c| {
            let answer = w.answer();
            assert_eq!(answer.status(), Some(status(c.text(0))), "{answer:?}");
            assert_eq!(answer.reason(), Some(c.text(1)), "{answer:?}");
            done()
        },
    ),
    then(
        r"^no alert is raised, and the application reports no condition and is ready$",
        |w, _| {
            assert_eq!(w.alerts(), Vec::<String>::new());
            let conditions = w.started().conditions();
            let held = conditions.readiness().conditions;
            assert_eq!(held, Vec::<i32>::new());
            assert!(conditions.statuses().readiness);
            done()
        },
    ),
    given(
        r"^an application running on a store, and a newer release that has since brought that store up to date$",
        |w, _| Box::pin(async move { updated_while_a_projector_works(w).await }),
    ),
    when(
        r"^a client sends the application a command that records an event$",
        |w, _| {
            Box::pin(async move {
                let cover = w.cover("order", "order-2");
                let book = w.command(&cover, "RecordOrderPlaced");
                w.handle(book).await;
            })
        },
    ),
    when(
        r"^a projector of the application has handled an event$",
        |w, _| {
            let projector = inline_named(w, VIEW).expect("a projector");
            projector
                .pace(&w.cover("order", "order-1"))
                .expect("it hangs")
                .open();
            done()
        },
    ),
    then(r"^nothing of it is saved$", |w, _| {
        let conditions = w.started().conditions();
        until("the platform is told", || {
            !conditions.readiness().conditions.is_empty()
        });
        assert_eq!(w.pages(&w.cover("order", "order-2")), []);
        assert_eq!(w.position(VIEW, &w.cover("order", "order-1")), 0);
        assert_eq!(w.letters(), []);
        done()
    }),
    then(
        r"^the application stops, and its platform is told (\w+), and that it must be restarted, with a release that knows the new format$",
        |w, c| {
            let conditions = w.started().conditions();
            assert!(!conditions.statuses().liveness, "it asks for a restart");
            let told = conditions.readiness().failures;
            let why = told.iter().filter_map(|failure| failure.cause.as_ref());
            assert_eq!(why.map(|why| &*why.code).collect::<Vec<_>>(), [c.text(0)]);
            if let Some((_, answer)) = w.handled.get(1) {
                assert!(answer.is_err(), "{answer:?}");
                assert_eq!(w.answer().reason(), Some(c.text(0)));
            }
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)", which handled an event of order "order-1" that could not be saved as handled, the store's disk being full$"#,
        |w, c| Box::pin(async move { handled_not_saved(w, c.text(0), c.text(1)).await }),
    ),
    given(
        r#"^an event of order "([\w-]+)" that was recorded before, and that "(\w+)" had not been handed$"#,
        |w, c| {
            assert_eq!(w.pages(&w.cover("order", c.text(0))).len(), 1);
            assert_eq!(handed(w, c.text(1), c.text(0)), Vec::<String>::new());
            done()
        },
    ),
    when(r"^the disk stays full$", |w, _| {
        for _ in 0..3 {
            let store = std::sync::Arc::clone(&w.started().store);
            let probes = store.probes();
            let clock = &w.hosted().clock;
            until_passing(clock, "the store is tried again", || {
                store.probes() > probes
            });
        }
        done()
    }),
    then(
        r#"^"(\w+)" is not handed the event of order "([\w-]+)", and no dead letter is written$"#,
        |w, c| {
            assert_eq!(handed(w, c.text(0), c.text(1)), Vec::<String>::new());
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(
        r#"^once the disk has room, "(\w+)" handles both events, with no later event needed$"#,
        |w, c| {
            w.started().store.refuse_writes(None);
            let streams = ["order-1", "order-2"].map(|order| w.cover("order", order));
            let clock = std::sync::Arc::clone(&w.hosted().clock);
            until_passing(&clock, "both events are saved as handled", || {
                (streams.iter()).all(|stream| w.position(c.text(0), stream) == 1)
            });
            assert_eq!(handed(w, c.text(0), "order-2").len(), 1);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" that answers (\w+) with a (\w+) command, which wallet "([\w-]+)" refuses with (\w+)$"#,
        |w, c| {
            let script = w.policy(c.text(0), "buy-in", "wallet");
            let hold = sends(c.text(1), "wallet", (Arm::Command, c.text(2)), c.text(3));
            locked(&script).reactions = vec![hold];
            w.business("wallet").rule(Rule {
                input: c.arg(2),
                once: None,
                refusal: rejection(&crate::tests::world::package("wallet"), c.text(4)),
            });
            done()
        },
    ),
    given(
        r#"^its refusal callback answered with the (\w+) fact for the buy-in, which recorded it, and the coordinator crashed before the (\w+) event was saved as handled$"#,
        |w, c| Box::pin(async move { crashed_once_told(w, c.text(1)).await }),
    ),
    when(
        r"^the coordinator starts again, and the buy-in records another event$",
        |w, _| {
            Box::pin(async move {
                let buy_in = w.cover("buy-in", BUY_IN);
                w.record(&buy_in, "BuyInNoted", None).await;
            })
        },
    ),
    then(
        r"^HoldFunds is sent again under the same id and refused again, and the refusal callback is called again$",
        |w, _| {
            let holds = w.business("wallet").delivered();
            let ids = holds.iter().map(|hold| {
                let request = hold.command().expect("a command");
                let page = request.command.as_ref().and_then(|book| book.page.as_ref());
                page.expect("a page").command_id.clone().expect("an id")
            });
            let ids: Vec<_> = ids.collect();
            assert_eq!(ids.len(), 2);
            assert_eq!(ids[0], ids[1]);
            let def = (w.policies.iter()).find(|def| def.name == "BuyInToWallet");
            let refusals = locked(&def.expect("the policy").script).refusals.len();
            assert_eq!(refusals, 2);
            done()
        },
    ),
    then(
        r#"^the buy-in holds one (\w+), and the position of "(\w+)" is past the BuyInStarted event$"#,
        |w, c| {
            let buy_in = w.cover("buy-in", BUY_IN);
            let recorded = crate::tests::business::recorded(c.text(0)).to_string();
            let events = events_of(w, &buy_in);
            assert_eq!(
                events.iter().filter(|e| **e == recorded).count(),
                1,
                "{events:?}"
            );
            assert_eq!(w.position(c.text(1), &buy_in), events.len() as u64);
            done()
        },
    ),
];

/// The projector `name` of `source` is about an event of order-1, and one of
/// each of as many other orders as it handles at once, when the disk fills: so
/// the event of order-2, recorded while there was room, has not been handed
/// when it finds that it cannot save that it handled order-1's.
async fn handled_not_saved(w: &mut Coordinator, name: &str, source: &str) {
    // Declared before the App starts.
    w.business("order").sent("RecordOrderPlaced");
    let open = Pace::hangs();
    let projector = run_inline(w, name, source);
    projector.paced(None, open.clone());
    let projector = projector.clone();
    w.hosted().settles = false;
    let others = (1..INSTANCES).map(|n| format!("order-busy-{n}"));
    let first: Vec<String> = std::iter::once("order-1".to_string())
        .chain(others)
        .collect();
    let first: Vec<_> = first
        .iter()
        .map(|o| (o.as_str(), "RecordOrderPlaced"))
        .collect();
    records_each(w, &first).await;
    until("as many are handled as are at once", || {
        locked(&projector.handed).len() == INSTANCES
    });
    records_each(w, &[("order-2", "RecordOrderPlaced")]).await;
    let full = StoreError::unwritable(Cause::new("x-disk-full", []));
    w.started().store.refuse_writes(Some(full));
    open.open();
    let conditions = w.started().conditions();
    until("the event cannot be saved as handled", || {
        !conditions.readiness().conditions.is_empty()
    });
    assert_eq!(of_order(w, "order-1", &projector.projected).len(), 1);
    assert_eq!(w.position(name, &w.cover("order", "order-1")), 0);
}

/// The projector of an application whose store a newer release updates.
const VIEW: &str = "OrderSummary";

/// Order "order-1" records an event, which a projector is at when a newer
/// release updates the store.
async fn updated_while_a_projector_works(w: &mut Coordinator) {
    w.business("order").sent("RecordOrderPlaced");
    let projector = run_inline(w, VIEW, "order");
    projector.paced(None, Pace::hangs());
    let projector = projector.clone();
    w.hosted().settles = false;
    records_each(w, &[("order-1", "RecordOrderPlaced")]).await;
    until("the projector is at the event", || {
        locked(&projector.handed).len() == 1
    });
    w.hosted().updated_by_a_newer_release();
}

/// The buy-in records `event`, its hold is refused and the callback's fact
/// recorded; the process ends before the write that would save the event as
/// handled lands: the third, after the event's and the fact's.
async fn crashed_once_told(w: &mut Coordinator, event: &str) {
    let buy_in = w.cover("buy-in", BUY_IN);
    let book = w.command(&buy_in, &format!("Record{event}"));
    w.started();
    w.hosted().halts_before_write(3);
    w.handle(book).await;
    until("the process ends", || w.hosted().halted());
    w.hosted().crash();
    assert_eq!(
        w.pages(&buy_in).len(),
        2,
        "the event, and the callback's fact"
    );
    assert_eq!(w.position("BuyInToWallet", &buy_in), 0);
}

/// What the scenario's row names answers UNAVAILABLE twice, then as it does.
fn fails_twice(w: &mut Coordinator) {
    match w.resolve("<what fails>").as_str() {
        r#""OrderToInventory" answers UNAVAILABLE to the event"# => {
            let def = (w.policies.iter()).find(|def| def.name == "OrderToInventory");
            let script = &def.expect("a policy").script;
            locked(script).fails_first = vec![away(), away()];
        }
        r#""inventory" cannot be reached for the fact"# => {
            let target = w.business("inventory");
            target.nth(1, |answer| answer.refuse = Some(away().into()));
            target.nth(2, |answer| answer.refuse = Some(away().into()));
        }
        other => panic!("what fails: {other}"),
    }
}

/// UNAVAILABLE, by business code or by what stands before it.
fn away() -> CodedError {
    CodedError {
        code: Code::Unavailable,
        ..CodedError::bug("LEDGER_OFFLINE", [])
    }
}

/// On an event `on`, a message of `kind` and type to `aggregate`'s `root`.
pub(crate) fn sends(
    on: &str,
    aggregate: &str,
    (arm, message): (Arm, &str),
    root: &str,
) -> Reaction {
    Reaction {
        on: on.to_string(),
        aggregate: aggregate.to_string(),
        command: message.to_string(),
        arm,
        root: Root::Named(root.to_string()),
        covering: None,
        holding: Vec::new(),
        deleting: None,
    }
}

/// Order `order` records `event`, and nothing of the App goes on after it.
async fn crashed_once_recorded(w: &mut Coordinator, order: &str, event: &str) {
    let cover = w.cover("order", order);
    let book = w.command(&cover, &format!("Record{event}"));
    w.started();
    w.hosted().halt();
    w.handle(book).await;
    let answer = w.answer();
    assert!(matches!(answer, Answered::Ok(_)), "{answer:?}");
    w.hosted().crash();
    let handed = w.projecting.iter().map(|p| locked(&p.handed).len());
    assert_eq!(handed.sum::<usize>(), 0, "nothing was done after it");
}
