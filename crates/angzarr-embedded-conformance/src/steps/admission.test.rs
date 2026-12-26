//! What an application takes and what it turns away: a call cut short before
//! its write begins (fact_flow.feature, C-1124), an aggregate that hangs, is busy
//! or has stopped (C-0786), and a stop (component_admission.feature).
//!
//! A call is its caller's own future, so a client that gives it up while
//! business code is still deciding drops the whole step with it, and nothing it
//! would have written is written. The same command id sent again is decided
//! afresh. A deadline is kept by the server that the call is served by.

use std::future::Future as _;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Waker};

use std::time::Duration;

use angzarr_embedded::angzarr_ports::{Cause, UnixTime};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::v1::{event_meta, Uuid};
use angzarr_embedded::{Input, StoreError, Time as _};

use crate::tests::answer::{status, Answered};
use crate::tests::apps::{records_each, sends as reaction};
use crate::tests::begun_writes::WITHIN;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::recorded;
use crate::tests::hosted::until;
use crate::tests::messages::{marked, message, nothing_recorded, sends, since_sent};
use crate::tests::policy::{locked, Arm};
use crate::tests::refusals::events_of;
use crate::tests::streams::sequence_of;
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    when(r"^the client drops the call$", |w, _| {
        drops_the_call(w);
        done()
    }),
    when(r"^the client's deadline passes$", |w, _| {
        passes_the_deadline(w);
        done()
    }),
    then(
        r"^the call fails, as it passes, DEADLINE_EXCEEDED with reason ANGZARR_REASON_DEADLINE_PASSED, arg deadline the instant that passed, and no text$",
        |w, _| {
            let told = w.said.told.as_ref().expect("the call fails");
            assert_eq!(told.status(), Some(status("DEADLINE_EXCEEDED")));
            assert_eq!(told.reason(), Some("ANGZARR_REASON_DEADLINE_PASSED"));
            let passed: UnixTime = w.hosted.as_ref().expect("an App").clock.now();
            let named = CodedError::deadline_passed(passed);
            assert_eq!(told.arg("deadline"), Some(&*named.args["deadline"]));
            done()
        },
    ),
    then(r"^the client is answered nothing$", |w, _| {
        assert!(w.handled.is_empty(), "{:?}", w.handled);
        done()
    }),
    then(
        r"^the command records nothing, even when business logic then answers it$",
        |w, _| {
            w.business("order").every(|answer| answer.stall = false);
            nothing_recorded(w);
            done()
        },
    ),
    then(
        r"^sent again with the same id, it is decided afresh, its ItemAdded event recorded at sequence 3 with delivery APPLIED$",
        |w, _| {
            Box::pin(async move {
                let message = w.said.message.clone().expect("the message");
                sends(w, message).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
                assert_eq!(since_sent(w), [("ItemAdded".to_string(), 3)]);
            })
        },
    ),
    given(
        r#"^an? "([\w-]+)" aggregate "([\w-]+)" at next_sequence 3$"#,
        |w, c| {
            let cover = w.cover(c.text(0), c.text(1));
            w.write(&cover, &["OrderCreated", "ItemAdded", "ItemAdded"]);
            done()
        },
    ),
    // C-1120
    given(
        r#"^the "order" component's inbox holds a first AddItem command for "order" "([\w-]+)", accepted from a caller who waits$"#,
        |w, c| {
            w.speak_of(c.text(0));
            deciding(w);
            done()
        },
    ),
    given(
        r#"^the "order" component has been asked to stop$"#,
        |w, _| {
            stops(w, Duration::from_secs(3600));
            done()
        },
    ),
    when(
        r#"^a second caller sends another AddItem command for "order" "([\w-]+)" through Handle and waits for the answer$"#,
        |w, c| {
            Box::pin(async move {
                let cover = w.cover("order", c.text(0));
                let second = w.command(&cover, "AddItem");
                w.handle(second).await;
            })
        },
    ),
    then(
        r"^the first caller is answered accepted, its ItemAdded event persisted at sequence 3$",
        |w, _| {
            w.apps.hangs.as_ref().expect("it is decided").let_go();
            let answer = first(w);
            assert_eq!(answer.delivery(), Some("APPLIED"), "{answer:?}");
            assert_eq!(since_sent(w), [("ItemAdded".to_string(), 3)]);
            done()
        },
    ),
    then(
        r#"^the second caller is answered UNAVAILABLE with reason (\w+) and arg component "([\w-]+)"$"#,
        |w, c| {
            let second = w.answer();
            assert_eq!(second.status(), Some(status("UNAVAILABLE")), "{second:?}");
            assert_eq!(second.reason(), Some(c.text(0)));
            assert_eq!(second.arg("component"), Some(c.text(1)));
            done()
        },
    ),
    then(
        r"^business code is invoked for the first AddItem command only$",
        |w, _| {
            let delivered = w.business("order").delivered();
            assert_eq!(delivered.len(), 1, "{delivered:?}");
            let first = w.said.message.as_ref().expect("the first");
            assert_eq!(id(&delivered[0].input().expect("a command")), id(first));
            done()
        },
    ),
    then(
        r#"^the "order" component stops once its inbox is empty$"#,
        |w, _| {
            stopped(w);
            done()
        },
    ),
    // C-2112
    given(
        r#"^a client's AddItem command for "order" "([\w-]+)", which business logic is still deciding$"#,
        |w, c| {
            w.speak_of(c.text(0));
            deciding(w);
            done()
        },
    ),
    when(
        r"^the platform stops the application within ten seconds, and business logic has not answered when they are over$",
        |w, _| {
            stops(w, Duration::from_secs(10));
            let clock = Arc::clone(&w.hosted().clock);
            clock.advance(Duration::from_secs(9));
            let stopping = w.apps.stopping.as_ref().expect("a stop");
            assert!(!stopping.is_finished(), "it ends before its time");
            clock.advance_ending(Duration::from_secs(1));
            done()
        },
    ),
    then(
        r"^the application stops when the ten seconds are over, and not before$",
        |w, _| {
            stopped(w);
            assert_eq!(w.apps.hangs.as_ref().expect("it hangs").blocked(), 1);
            done()
        },
    ),
    then(
        r"^the client's call fails, and tells it that sending the same again may help$",
        |w, _| {
            let answer = first(w);
            assert_eq!(answer.status(), Some(status("UNAVAILABLE")), "{answer:?}");
            done()
        },
    ),
    when(
        r"^the application is started again, and the client sends the same command again, with the same id$",
        |w, _| {
            Box::pin(async move {
                w.apps.hangs.take().expect("it hangs").let_go();
                w.hosted().crash();
                let message = w.said.message.clone().expect("the command");
                w.handle(message).await;
            })
        },
    ),
    then(
        r#"^it is accepted, and order "([\w-]+)" holds its ItemAdded event once$"#,
        |w, _| {
            assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            assert_eq!(since_sent(w), [("ItemAdded".to_string(), 3)]);
            done()
        },
    ),
    // C-2113
    given(
        r#"^a policy "(\w+)" is answering the OrderPlaced event of order "([\w-]+)" when the platform stops the application within ten seconds$"#,
        |w, c| {
            Box::pin(async move {
                let hold = Arc::<crate::tests::hold::Hold>::default();
                let policy = w.policy(c.text(0), "order", "inventory");
                let reserve = (Arm::Command, RESERVE);
                locked(&policy).reactions =
                    vec![reaction("OrderPlaced", "inventory", reserve, "inv-7")];
                locked(&policy).hangs = Some(Arc::clone(&hold));
                w.business("inventory").sent(RESERVE);
                w.hosted().settles = false;
                records_each(w, &[(c.text(1), "RecordOrderPlaced")]).await;
                hold.blocks(1);
                w.apps.hangs = Some(hold);
                stops(w, Duration::from_secs(10));
            })
        },
    ),
    when(
        r#"^it answers with a ReserveStock command for "inventory" "([\w-]+)", and a client sends "inventory" "[\w-]+" another$"#,
        |w, c| {
            Box::pin(async move {
                let cover = w.cover("inventory", c.text(0));
                let another = w.command(&cover, RESERVE);
                w.handle(another).await;
                w.apps.hangs.take().expect("it answers").let_go();
                stopped(w);
            })
        },
    ),
    then(
        r#"^"inventory" "([\w-]+)" records the policy's reservation, and the position of "(\w+)" passes the OrderPlaced event$"#,
        |w, c| {
            let cover = w.cover("inventory", c.text(0));
            assert_eq!(events_of(w, &cover), [recorded(RESERVE)]);
            let delivered = w.business("inventory").delivered();
            assert_eq!(delivered.len(), 1, "{delivered:?}");
            let (client, _) = w.handled.last().expect("the client's");
            assert_ne!(id(&delivered[0].input().expect("a command")), id(client));
            let placed = sequence_of(w, "order-1", "OrderPlaced");
            assert_eq!(
                w.position(c.text(1), &w.cover("order", "order-1")),
                placed + 1
            );
            done()
        },
    ),
    // C-0786
    then(
        r#"^the call fails (with no second call to business logic|at once), UNAVAILABLE with reason (\w+)(?:, naming "([\w-]+)")?, which tells it that sending the same again may help$"#,
        |w, c| {
            let answer = w.answer();
            assert_eq!(answer.status(), Some(status("UNAVAILABLE")), "{answer:?}");
            assert_eq!(answer.reason(), Some(c.text(1)));
            if !c.text(2).is_empty() {
                assert_eq!(answer.arg("component"), Some(c.text(2)), "{answer:?}");
            }
            let asked = w.said.asked;
            assert_eq!(w.business("order").delivered().len(), asked);
            done()
        },
    ),
];

const RESERVE: &str = "ReserveStock";

/// The id of `input`, a command.
fn id(input: &Input) -> Option<Uuid> {
    match input {
        Input::Command(book) => book.page.as_ref()?.command_id.clone(),
        Input::Fact(_) => panic!("a command, not {input:?}"),
    }
}

/// Nothing of the last command sent is on its stream.
pub(crate) fn recorded_nothing(w: &Coordinator) {
    let (client, _) = w.handled.last().expect("a command");
    let pages = w.pages(client.cover().expect("its stream"));
    let causes = pages.iter().filter_map(|page| page.meta.clone()?.causation);
    for cause in causes {
        let event_meta::Causation::Command(cause) = cause else {
            continue;
        };
        assert_ne!(cause.command_id, id(client));
    }
}

/// The first caller's AddItem command for the scenario's order, business logic
/// deciding it until a step lets it go.
fn deciding(w: &mut Coordinator) {
    let order = w.order();
    let hold = w.business("order").hangs_on(Vec::new());
    let first = Input::from(w.command(&order, "AddItem"));
    marked(w, &first);
    w.apps.first = Some(w.begun(first));
    hold.blocks(1);
    w.apps.hangs = Some(hold);
}

/// What the first caller is answered.
fn first(w: &mut Coordinator) -> Answered {
    let call = w.apps.first.take().expect("a first call");
    let answer = w.hosted().running().block_on("the first call", call);
    Answered::of(&answer.expect("the call ends"))
}

/// The platform stops the App `within` of the clock.
fn stops(w: &mut Coordinator, within: Duration) {
    w.hosted().settles = false;
    w.apps.stopping = Some(w.hosted().running().stopping(within));
}

/// The stop ends, with no more time passing.
fn stopped(w: &mut Coordinator) {
    let stopping = w.apps.stopping.take().expect("a stop");
    let ended = w.hosted().running().block_on("the stop", stopping);
    ended.expect("the stop does not panic");
}

/// The trouble `words` says that order "order-1"'s aggregate, on an App, is in.
pub(crate) fn troubled(w: &mut Coordinator, words: &str) {
    let business = w.business("order");
    business.sent("AddItem");
    match words {
        "business logic hangs, past the time the platform allows it" => {
            let hold = business.hangs_on(Vec::new());
            w.hosted().next_hangs = Some(Arc::clone(&hold));
            w.apps.hangs = Some(hold);
        }
        r#"an earlier call for "order-1" still hangs in the application's own process"# => {
            let hold = business.hangs_on(Vec::new());
            let order = w.cover("order", "order-1");
            let earlier = w.command(&order, "AddItem");
            w.hung(earlier.into(), (&hold, 1));
            w.apps.hangs = Some(hold);
        }
        r#""order" has as many calls waiting as it has room for"# => {
            w.hosted().room = Some(NonZeroUsize::MIN);
            let other = w.cover("order", "order-2");
            let root = other.root.clone().expect("a root");
            let hold = w.business("order").hangs_on(vec![root]);
            let waiting = w.command(&other, "AddItem");
            w.apps.first = Some(w.begun(waiting.into()));
            hold.blocks(1);
            w.apps.hangs = Some(hold);
        }
        "business logic crashes on the message, though its process lives" => {
            business.every(|answer| answer.crashes = true);
        }
        "the store cannot be written" => {
            let full = StoreError::unwritable(Cause::new("x-disk-full", []));
            w.started().store.refuse_writes(Some(full));
            w.hosted().refuses_writes = true;
        }
        r#""order" has stopped"# => {
            w.started();
            stops(w, Duration::ZERO);
            stopped(w);
        }
        other => panic!("not brought about here: {other}"),
    }
}

/// That trouble is over.
pub(crate) fn passes(w: &mut Coordinator) {
    if w.hosted.is_none() {
        return;
    }
    match w.apps.hangs.take() {
        Some(hold) => w.hosted().running().lets_go(&hold),
        None if w.hosted().refuses_writes => {
            w.hosted().refuses_writes = false;
            w.started().store.refuse_writes(None);
        }
        None => w.hosted().crash(),
    }
    if w.apps.first.is_some() {
        first(w);
    }
}

/// The client's call, over a connection to the App, its deadline passing while
/// business code is still deciding.
fn passes_the_deadline(w: &mut Coordinator) {
    let cover = w.order();
    let input = message(w, "a client's AddItem command", &cover, None);
    marked(w, &input);
    let Input::Command(book) = input else {
        panic!("a command, not {input:?}");
    };
    let client = w.client("order", "AddItem");
    let clock = Arc::clone(&w.hosted().clock);
    let call = client.sends(w.hosted().running(), book, WITHIN);
    until("business code decides", || {
        !w.business("order").delivered().is_empty()
    });
    clock.advance_ending(WITHIN);
    let answer = w.hosted().running().block_on("the call", call);
    let failed = answer.expect("the call ends").expect_err("it fails");
    // Its reason alone, no words of anybody's.
    assert_eq!(failed.message(), "ANGZARR_REASON_DEADLINE_PASSED");
    w.said.told = Some(Answered::of_status(&failed));
}

/// The client's call, its first poll run to where it waits on business
/// code, then dropped by its client.
fn drops_the_call(w: &mut Coordinator) {
    let cover = w.order();
    let input = message(w, "a client's AddItem command", &cover, None);
    marked(w, &input);
    let Input::Command(book) = input else {
        panic!("a command, not {input:?}");
    };
    let registry = Arc::new(w.registry());
    let sampled = w.next_sample();
    let store = w.store.clone();
    {
        let kernel = w.kernel(&registry);
        let mut call = pin!(kernel.handle_any(&store, book, &sampled));
        let mut context = Context::from_waker(Waker::noop());
        let polled = call.as_mut().poll(&mut context);
        assert!(
            polled.is_pending(),
            "answered before business code: {polled:?}"
        );
    }
    let delivered = w.business("order").delivered();
    assert_eq!(delivered.len(), 1, "business code decides: {delivered:?}");
}
