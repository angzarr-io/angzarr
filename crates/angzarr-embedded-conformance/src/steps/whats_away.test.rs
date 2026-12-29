//! What the measures say of what is away and of why something failed, and how long the
//! store takes (tracing.feature, MANAGE-MEASURE-005 and -006); and who is told of business
//! logic that is started no more (handler_failure.feature, C-2501). The recorder stands in
//! for whatever collects.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::faulty::At;
use angzarr_embedded::angzarr_ports::metrics::Measure;
use angzarr_embedded::angzarr_router::error::AngzarrReason;
use angzarr_embedded_host::angzarr_embedded_host_config::ComponentKindConfig;
use angzarr_embedded_host::remote::causes;
use cucumber::codegen::LocalBoxFuture;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business_process::{loses_its_handler, Children};
use crate::tests::health::trouble;
use crate::tests::hosted::{until, until_passing};
use crate::tests::policy::internal;
use crate::tests::projecting::{run_inline, Pace};
use crate::tests::world::Coordinator;

/// How often a handler is tried whose failure may pass: once more than for a call that its
/// process still took as it ended.
const TRIES: u32 = 2;
/// How long the business logic takes, and how long the store does.
const DECIDES: Duration = Duration::from_secs(3);
const WRITES: Duration = Duration::from_secs(2);
/// How long the platform allows business logic.
const LIMIT: Duration = Duration::from_secs(60);
/// The code that a handler gives of its own failure.
const OWN: &str = "LEDGER_MISMATCH";
/// A command whose event the scenario's policy does not answer.
const CONFIRMS: &str = "RecordOrderConfirmed";
/// The condition of a store that cannot be written.
const UNWRITABLE: &str = "unwritable";

/// What these scenarios hold between their steps.
#[derive(Default)]
pub(crate) struct Away {
    /// Whether the scenario is one of these.
    asked: bool,
}

impl Away {
    pub(crate) fn is_asked(&self) -> bool {
        self.asked
    }
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2493
    given(
        r"^a started application whose measures say that nothing is away$",
        |w, _| {
            w.apps.away.asked = true;
            starts(w);
            // A handler has nothing to do for as long as nothing can be saved.
            w.hosted().settles = false;
            nothing_is_away(w);
            done()
        },
    ),
    then(r"^they say that <they say>$", |w, _| {
        assert_eq!(w.row["they say"], "the store cannot be written");
        assert_eq!(holding(w), [UNWRITABLE]);
        done()
    }),
    when(r"^<it is over>, and the measures are read$", |w, _| {
        w.started().store.refuse_writes(None);
        let order = w.order();
        let command = w.command(&order, CONFIRMS);
        Box::pin(async move {
            w.handle(command).await;
            assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
        })
    }),
    then(
        r"^they say that nothing is away, and still count <what was lost>$",
        |w, _| {
            assert_eq!(w.row["what was lost"], "nothing");
            nothing_is_away(w);
            let measures = w.metrics.measures();
            let lost = |one: &Measure| {
                matches!(
                    one,
                    Measure::ComponentLost { .. } | Measure::BusDisconnected { .. }
                )
            };
            assert!(!measures.iter().any(lost), "{measures:?}");
            done()
        },
    ),
    // C-2494
    when(
        r"^<what happens> as it is given an event, and the measures are read$",
        |w, _| {
            let (name, _) = w.projectors.pop_first().expect("the scenario's projector");
            let happens = w.row["what happens"].clone();
            fails_as_it_is_given(w, name, &happens)
        },
    ),
    then(
        r#"^they hold <one try> of "(\w+)", with <the cause>$"#,
        |w, c| {
            let expected = match &*w.row["the cause"] {
                "a crash" => vec![AngzarrReason::HandlerPanicked.as_str_name()],
                "the time limit" => vec![causes::TIMEOUT],
                "the code that it gave" => vec![OWN],
                // It is found out as it is asked, or known by then.
                "what is away" => vec![causes::NOT_RUNNING, causes::TRANSPORT],
                other => panic!("no such cause: {other}"),
            };
            let ended = match &*w.row["one try"] {
                "one that failed" => "failed",
                "one that waits" => "away",
                other => panic!("no such try: {other}"),
            };
            // Of the row of the child process: its process still took one, which broke off
            // with it and tells nothing of logic that cannot be reached. The next one does.
            let passed_over = (ended == "away").then_some(causes::BROKEN_OFF);
            let tries = until_tried(w, c.text(0), passed_over);
            for (outcome, why) in tries {
                let why = why.unwrap_or_default();
                assert_eq!(outcome, ended, "{why}");
                assert!(expected.contains(&&*why), "{why}");
            }
            done()
        },
    ),
    // C-2495
    when(
        r#"^a client sends order "([\w-]+)" a command, <the store does>, and the measures are read$"#,
        |w, c| {
            let full = match &*w.row["the store does"] {
                "and the write takes two seconds" => false,
                "whose write fails since the disk is full" => true,
                other => panic!("the store does no such thing: {other}"),
            };
            w.hosted().logic_within = Some(LIMIT);
            starts(w);
            w.speak_of(c.text(0));
            sends(w, full);
            done()
        },
    ),
    then(
        r"^they hold <a write>, apart from the time of the business logic$",
        |w, _| {
            let expected = match &*w.row["a write"] {
                "a write of two seconds" => (None, WRITES),
                "a write that failed, with the full disk as the cause" => {
                    (Some("x-disk-full".to_string()), WRITES)
                }
                other => panic!("no such write: {other}"),
            };
            let measures = w.metrics.measures();
            let writes = measures.iter().filter_map(|one| match one {
                Measure::StoreTook {
                    operation,
                    why,
                    took,
                } if operation == "write" => Some((why.clone(), *took)),
                _ => None,
            });
            // The command's own is the first; what its handlers save follows it.
            assert_eq!({ writes }.next(), Some(expected));
            let command = measures.iter().find_map(|one| match one {
                Measure::MessageTook { took, .. } => Some(*took),
                _ => None,
            });
            assert_eq!(command, Some(DECIDES + WRITES), "it holds both");
            done()
        },
    ),
    // C-2501
    given(
        r#"^an aggregate "order" whose business logic runs in a child process$"#,
        |_, _| done(),
    ),
    then(
        r#"^an alert is raised once that names "order" and why its business logic is not started again$"#,
        |w, _| {
            // Its component's name, which every line of it holds.
            let why = match w.row["what happens"].contains("unhealthy") {
                true => "unhealthy",
                false => "EMBEDDED_REASON_CHILD_NOT_SERVING",
            };
            let alerts = lines(w).into_iter().filter(|(level, _)| level == "ERROR");
            let alerts: Vec<_> = alerts.map(|(_, reason)| reason).collect();
            assert_eq!(alerts, [Some(why.to_string())]);
            done()
        },
    ),
    then(
        r"^each end and each new start of the child process is in the log$",
        |w, _| {
            let expected = match w.row["what happens"].contains("unhealthy") {
                true => [None, Some("unhealthy"), None, Some("unhealthy")].to_vec(),
                false => [None, Some("refused")].to_vec(),
            };
            let told = lines(w).into_iter().filter(|(level, _)| level == "INFO");
            let told: Vec<_> = told.map(|(_, reason)| reason).collect();
            let expected: Vec<_> = (expected.into_iter())
                .map(|reason| reason.map(str::to_string))
                .collect();
            assert_eq!(told, expected);
            done()
        },
    ),
];

/// What `happens` of the application.
pub(crate) fn is_away<'a>(w: &'a mut Coordinator, happens: &str) -> LocalBoxFuture<'a, ()> {
    assert_eq!(happens, "the disk of its store, SQLite, is full");
    let order = w.order();
    let command = w.command(&order, CONFIRMS);
    w.started().store.refuse_writes(Some(trouble("is full")));
    Box::pin(async move {
        w.handle(command).await;
        assert!(w.answer().status().is_some(), "{:?}", w.answer());
    })
}

/// What `happens` to the projector `name` as it is given an event.
fn fails_as_it_is_given<'a>(
    w: &'a mut Coordinator,
    name: String,
    happens: &str,
) -> LocalBoxFuture<'a, ()> {
    if happens == "its business logic in a child process cannot be reached" {
        let projector = [(ComponentKindConfig::Projector, &*name)];
        let children = Children::measured(&projector, TRIES, &w.metrics, |_| {});
        w.children = Some(Box::new(children));
        loses_its_handler(w, "order-1");
        return done();
    }
    let order = w.order();
    let projector = run_inline(w, &name, "order");
    match happens {
        "its business logic crashes" => projector.crashes_on(&order),
        "its business logic does not answer in time" => projector.paced(None, Pace::hangs()),
        "its business logic says that it cannot handle this one" => {
            projector.sticks_on(&order, Some(internal(OWN)));
        }
        other => panic!("nothing happens so: {other}"),
    }
    w.hosted().logic_within = Some(LIMIT);
    w.hosted().settles = false;
    w.business("order").sent("RecordOrderPlaced");
    let command = w.command(&order, "RecordOrderPlaced");
    Box::pin(async move {
        w.handle(command).await;
        let clock = Arc::clone(&w.hosted().clock);
        until_passing(&clock, "its dead letter", || !w.letters().is_empty());
    })
}

/// The one child of `order`'s, which `happens` to until its host starts it no more.
pub(crate) fn given_up(w: &mut Coordinator, happens: &str) {
    let silent = match happens {
        "its child process has been unhealthy again after each of the restarts that its platform allows" => {
            false
        }
        "its child process is set up so that it cannot say how it is" => true,
        other => panic!("nothing happens so: {other}"),
    };
    let set = |child: &crate::tests::child::Child| child.is_unwell(silent);
    let children = Children::measured(&[], TRIES, &w.metrics, set);
    w.children = Some(Box::new(children));
    until("it is given up", || {
        w.metrics
            .losses(crate::tests::child::ORDER)
            .last()
            .map(String::as_str)
            == Some("given_up")
    });
}

/// What the host logged of its child.
fn lines(w: &Coordinator) -> Vec<(String, Option<String>)> {
    w.children.as_ref().expect("a child").of_children()
}

/// A command of order `order-1`, decided in [`DECIDES`] and written in [`WRITES`], or not
/// written then, the disk `full`.
fn sends(w: &mut Coordinator, full: bool) {
    let order = w.order();
    let command = w.command(&order, CONFIRMS);
    let hold = w.business("order").hangs_on(Vec::new());
    let clock = Arc::clone(&w.hosted().clock);
    let store = Arc::clone(&w.hosted().running().store);
    if full {
        store.refuse_writes(Some(trouble("is full")));
    }
    let writes = Arc::clone(&clock);
    store.before(At::Write, move |_| writes.advance(WRITES));
    let call = w.begun(command.into());
    hold.blocks(1);
    clock.advance(DECIDES);
    hold.let_go();
    let answer = w.hosted().running().block_on("the call", call);
    let answer = answer.expect("the call ends");
    assert_eq!(answer.is_err(), full, "{answer:?}");
}

/// The conditions that hold, as a collection is told them.
fn holding(w: &Coordinator) -> Vec<String> {
    let told = w.metrics.conditions_now().into_iter();
    told.filter(|(_, holds)| *holds)
        .map(|(name, _)| name)
        .collect()
}

/// No condition holds, and each is told of all the same.
fn nothing_is_away(w: &Coordinator) {
    let told = w.metrics.conditions_now();
    assert!(told.iter().any(|(name, _)| name == UNWRITABLE), "{told:?}");
    assert_eq!(holding(w), [""; 0]);
}

/// How each try of `handler` at order "order-1"'s event ended, once one did, but for
/// those of the cause `passed_over`.
fn until_tried(
    w: &Coordinator,
    handler: &str,
    passed_over: Option<&str>,
) -> Vec<(String, Option<String>)> {
    let mut tries = Vec::new();
    until("a try ends", || {
        let measures = w.metrics.measures().into_iter();
        let of = measures.filter_map(|one| match one {
            Measure::EventTook {
                handler: of,
                outcome,
                why,
                ..
            } if of == handler => Some((outcome, why)),
            _ => None,
        });
        // One before it was there at all.
        let of = of.filter(|(outcome, _)| outcome != "handled");
        let is_told = |why: &Option<String>| passed_over.is_none() || why.as_deref() != passed_over;
        tries = of.filter(|(_, why)| is_told(why)).collect();
        !tries.is_empty()
    });
    tries
}

/// The application, started, whose order handles [`CONFIRMS`].
fn starts(w: &mut Coordinator) {
    w.business("order").sent(CONFIRMS);
    w.started();
}
