//! How a handler stands, as an operator is answered (readiness.feature,
//! readiness_admin.feature): from the store alone, by a call that changes
//! nothing. C-1138 runs on an App, whose readiness its platform reads.

use std::sync::Arc;

use angzarr_embedded::angzarr_ports::RuntimeStore as _;
use angzarr_embedded::angzarr_router::error::{Code, CodedError, PayloadKind};
use angzarr_embedded::testing::{block_on_ready, Fault};
use angzarr_embedded::v1::{
    ComponentKind, ComponentReadiness, Cover, EventBook, EventPage, ReadinessCondition, Suspension,
};
use angzarr_embedded::{OnRetryable, Timestamp, WireTime};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::rejection;
use crate::tests::catch_up::mark;
use crate::tests::policies::reaction;
use crate::tests::policy::{internal, locked, Root, Translation};
use crate::tests::policy_facts::the_events_letter;
use crate::tests::processed::{handed, Projected};
use crate::tests::projecting::run_inline;
use crate::tests::scheduler::{hour, since_epoch};
use crate::tests::suspension::{suspended, suspended_by, suspends_after};
use crate::tests::world::{package, Coordinator, Waits};

/// An order that a scenario does not speak of.
const ELSE: &str = "another order";
const PLACED: &str = "OrderPlaced";
pub(crate) const RESERVE: &str = "ReserveStock";
const SHORT: &str = "OutOfStock";
pub(crate) const UNHANDLED: &str = "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-1138
    given(
        r#"^the (projector|policy|reactor) "(\w+)" of aggregate "order" that has handled everything else it was given$"#,
        |w, c| {
            Box::pin(async move {
                runs(w, c.text(0), c.text(1));
                let other = w.cover("order", ELSE);
                w.record(&other, PLACED, None).await;
                assert_eq!(w.position(c.text(1), &other), 1);
            })
        },
    ),
    given(
        r#"^(every one of the few tries failed UNAVAILABLE|the event could not be decoded|it answered with a message it does not declare, which is a permanent failure|it failed on the refusal of a command it sent|the target of its command lost its race at every one of the few tries|the target of its command failed on it for good), for an event of order "([\w-]+)"$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(1));
                fails(w, &order, c.text(0));
                w.record(&order, PLACED, None).await;
            })
        },
    ),
    when(
        r"^an operator lists the DLQ, and asks how that handler stands$",
        |w, _| {
            Box::pin(async move {
                let name = the_handler(w);
                asks(w, &name).await;
            })
        },
    ),
    then(
        r"^there is one dead letter, which names the handler, holds the event, and gives the reason (\w+)$",
        |w, c| {
            the_events_letter(w, PLACED, c.text(0));
            assert_eq!(w.letters()[0].handler, the_handler(w));
            done()
        },
    ),
    // Its events come from the store beside it, over no connection.
    then(
        r"^the handler reports nothing suspended, and that it is connected$",
        |w, _| {
            let name = the_handler(w);
            stands(w, &name, &[]);
            done()
        },
    ),
    then(r"^the process is still ready$", |w, _| {
        assert!(w.started().conditions().statuses().readiness);
        done()
    }),
    // C-2290
    given(
        r#"^a projector "(\w+)" of aggregate "order", which angzarr suspended, all of it, at (\d\d:\d\d)$"#,
        |w, c| {
            Box::pin(async move {
                reads(w, c.text(1));
                suspends_after(w, 1);
                suspended_by(w, c.text(0), 1).await;
            })
        },
    ),
    when(
        r#"^an operator asks at (\d\d:\d\d) how "(\w+)" stands$"#,
        |w, c| {
            Box::pin(async move {
                reads(w, c.text(0));
                asks(w, c.text(1)).await;
            })
        },
    ),
    then(
        r"^it reports one suspension, of the whole handler, since (\d\d:\d\d)$",
        |w, c| {
            let name = w.projecting[0].name.clone();
            stands(w, &name, &[since_epoch(hour(c.text(0)))]);
            done()
        },
    ),
    // C-1501
    when(
        r#"^an operator asks many times how "(\w+)" stands$"#,
        |w, c| {
            Box::pin(async move {
                for _ in 0..8 {
                    asks(w, c.text(0)).await;
                }
            })
        },
    ),
    // C-1150, C-1152
    given(
        r#"^a runtime running the aggregate "order" and the projector "(\w+)" of aggregate "order"$"#,
        |w, c| {
            run_inline(w, c.text(0), "order");
            done()
        },
    ),
    given(r#"^angzarr has suspended "(\w+)", all of it$"#, |w, c| {
        suspended(w, c.text(0));
        done()
    }),
    when(r#"^the operator gets the readiness of "(\w+)"$"#, |w, c| {
        Box::pin(async move { asks(w, c.text(0)).await })
    }),
    then(
        r#"^the answer is the readiness of "(\w+)": suspended, and no other condition$"#,
        |w, c| {
            let kept = block_on_ready(w.store.suspensions(c.text(0))).expect("read");
            stands(w, c.text(0), &[kept[0].since]);
            done()
        },
    ),
    // C-0958
    given(
        r#"^the (projector|policy|reactor) "(\w+)" of aggregate "order" has processed (nothing|the events at sequences 0 and 1) of order "([\w-]+)"$"#,
        |w, c| {
            match c.text(0) {
                "projector" => {
                    let projected = Projected {
                        aggregates: vec!["order".to_string()],
                        ..Projected::default()
                    };
                    w.projectors.insert(c.arg(1), projected);
                    w.caught.inline = true;
                }
                kind => runs(w, kind, c.text(1)),
            }
            // That it has not handled either.
            w.write(&w.cover("order", ELSE), &["Happened"]);
            if c.text(2) != "nothing" {
                mark(w, c.text(1), c.text(3), 2);
            }
            w.speak_of(c.text(3));
            done()
        },
    ),
    when(
        r#"^the event at sequence (\d+) of that stream arrives for the (?:projector|policy|reactor) "\w+"$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.order();
                assert_eq!(w.pages(&order).len(), c.arg::<usize>(0), "its next");
                w.record(&order, "Happened", None).await;
            })
        },
    ),
    then(
        r#"^the (?:projector|policy|reactor) "(\w+)" is handed that stream's events at sequences (\d+) to (\d+), each exactly once and only when it has handled the one before, in sequence order, and nothing of any other stream$"#,
        |w, c| {
            let calls = handed(w, c.text(0), &w.order());
            let sequences = |book: &EventBook| -> Vec<u64> {
                book.pages.iter().map(EventPage::plain_sequence).collect()
            };
            let each: Vec<_> = (c.arg::<u64>(1)..=c.arg(2)).map(|at| vec![at]).collect();
            assert_eq!(calls.iter().map(sequences).collect::<Vec<_>>(), each);
            assert_eq!(handed(w, c.text(0), &w.cover("order", ELSE)), []);
            done()
        },
    ),
    then(
        r"^nothing that it is given tells an event that was stored from the one that arrived$",
        |w, _| {
            let stored = w.pages(&w.order());
            let policies = w.policies.iter().map(|def| &def.name);
            for name in policies.chain(w.projectors.keys()) {
                let calls = handed(w, name, &w.order());
                for page in calls.iter().flat_map(|book| &book.pages) {
                    let at = usize::try_from(page.plain_sequence()).expect("few");
                    assert_eq!(*page, stored[at]);
                }
            }
            done()
        },
    ),
    then(
        r#"^the (?:projector|policy|reactor) "(\w+)" reports no condition$"#,
        |w, c| {
            Box::pin(async move {
                asks(w, c.text(0)).await;
                stands(w, c.text(0), &[]);
            })
        },
    ),
];

/// The clock of the application reads `at` from here on.
fn reads(w: &mut Coordinator, at: &str) {
    w.waits = Arc::new(Waits::at(Timestamp::UNIX_EPOCH + hour(at)));
}

/// The one handler of the scenario.
pub(crate) fn the_handler(w: &Coordinator) -> String {
    let policies = w.policies.iter().map(|def| &def.name);
    let projecting = w.projecting.iter().map(|one| &one.name);
    let mut names = policies.chain(projecting);
    names.next().expect("a handler").clone()
}

/// The handler `name` of the orders runs, of the kind that `kind` names.
pub(crate) fn runs(w: &mut Coordinator, kind: &str, name: &str) {
    if kind == "projector" {
        run_inline(w, name, "order");
        return;
    }
    let script = w.policy(name, "order", "inventory");
    w.policies.last_mut().expect("just added").reactor = kind == "reactor";
    locked(&script).sends = Some(vec![RESERVE.to_string()]);
    w.business("inventory").declare_refusal(RESERVE, SHORT);
}

/// The handler fails on what `order` records, as `how` says.
fn fails(w: &mut Coordinator, order: &Cover, how: &str) {
    let why = match how {
        "every one of the few tries failed UNAVAILABLE" => unavailable(UNHANDLED),
        "the event could not be decoded" => {
            let event = w.type_url("order", PLACED);
            let full = event.trim_start_matches('/');
            CodedError::undecodable(PayloadKind::Event, &event, full, "cut short")
        }
        _ => return fails_by_its_command(w, how),
    };
    match w.policies.last() {
        Some(def) => locked(&def.script).stuck.push((order.clone(), why)),
        None => w.projecting[0].sticks_on(order, Some(why)),
    }
}

/// [`fails`], by the command that the policy answers with.
fn fails_by_its_command(w: &mut Coordinator, how: &str) {
    const STOCK: &str = "inv-7";
    let script = Arc::clone(&w.policies.last().expect("a policy").script);
    let sent = reaction(PLACED, "inventory", RESERVE, Root::Named(STOCK.to_string()));
    locked(&script).reactions.push(sent);
    let inventory = w.business("inventory");
    match how {
        "it answered with a message it does not declare, which is a permanent failure" => {
            locked(&script).reactions[0].command = "RecountStock".to_string();
        }
        "it failed on the refusal of a command it sent" => {
            let refusal = rejection(&package("inventory"), SHORT);
            inventory.every(|answer| answer.refuse = Some(refusal));
            locked(&script).translation = Some(Translation::Fails(internal(UNHANDLED)));
        }
        "the target of its command lost its race at every one of the few tries" => {
            // After the event's own write.
            let retry = OnRetryable::default();
            let runs = retry.max_race_runs.get() * (1 + retry.max_retries);
            let lost = std::iter::repeat_n(Fault::Conflict, runs as usize);
            let faults = std::iter::once(Fault::Sound).chain(lost);
            w.started().store.fail(faults);
        }
        "the target of its command failed on it for good" => {
            inventory.every(|answer| answer.refuse = Some(internal(UNHANDLED).into()));
        }
        other => panic!("no such failure: {other}"),
    }
}

pub(crate) fn unavailable(reason: &str) -> CodedError {
    CodedError {
        code: Code::Unavailable,
        ..internal(reason)
    }
}

/// How the component `name` stands, asked of the application, and kept.
pub(crate) async fn asks(w: &mut Coordinator, name: &str) {
    let answered = match w.hosted.is_some() {
        true => {
            let running = w.started();
            let asked = running.app.component_readiness(name);
            running.block_on("how it stands", asked)
        }
        false => {
            let kernel = w.kernel(&Arc::new(w.registry()));
            let store = w.store.clone();
            kernel.kernel().component_readiness(&store, name).await
        }
    };
    w.stands.push(answered);
}

/// The last answer is that the handler `name` is suspended whole since each of
/// `since`, of which there is one or none, and has no other condition.
#[track_caller]
pub(crate) fn stands(w: &Coordinator, name: &str, since: &[Timestamp]) {
    let answered: &ComponentReadiness = (w.stands.last().expect("asked").as_ref()).expect("told");
    let whole = |since: &Timestamp| Suspension {
        component: name.to_string(),
        aggregate: String::new(),
        stream: None,
        since: Some(WireTime::of(*since)),
    };
    let suspensions: Vec<_> = since.iter().map(whole).collect();
    assert_eq!(answered.suspensions, suspensions);
    let conditions: Vec<_> = answered.conditions().collect();
    let suspended = since.iter().map(|_| ReadinessCondition::Suspended);
    assert_eq!(conditions, suspended.collect::<Vec<_>>());
    assert_eq!(answered.component, name);
    let policy = w.policies.iter().find(|def| def.name == name);
    let kind = match policy.map(|def| def.reactor) {
        None => ComponentKind::Projector,
        Some(false) => ComponentKind::Policy,
        Some(true) => ComponentKind::Reactor,
    };
    assert_eq!(answered.component_kind(), kind);
}
