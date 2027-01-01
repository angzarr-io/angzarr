//! How many streams a handler works on at once, as its platform says it (C-2604,
//! C-2605), and what a platform is told of a setting that means nothing (C-2617).

use std::sync::atomic::Ordering;

use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded::Misconfigured;
use angzarr_embedded_host::angzarr_embedded_host_config::{stamped, HostConfig};
use angzarr_embedded_host::HostError;

use crate::tests::apps::records_each;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::hosted::until;
use crate::tests::policy::locked;
use crate::tests::projecting::{inline_named, run_inline, Pace, Projecting};
use crate::tests::world::Coordinator;

/// The projector that the scenarios speak of.
const NAME: &str = "OrderSummary";
/// The setting of the crashes after which an event is a dead letter.
const CRASHES: &str = "dead_letter_after_crashes";

/// What lets the projector be done with the first order, and how many streams it was at
/// before that.
#[derive(Default)]
pub(crate) struct AtOnce {
    first: Option<Pace>,
    before: usize,
    /// The crashes that the platform's file sets.
    crashes: Option<String>,
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^the platform of the projector "(\w+)" (?:names no number|sets (\d+))$"#,
        |w, c| {
            assert_eq!(c.text(0), NAME);
            if !c.text(1).is_empty() {
                w.hosted().streams_at_once = Some((c.arg(0), c.arg(1)));
            }
            done()
        },
    ),
    // It ends no event before a step lets it: whatever is begun then is begun beside
    // all that it has in hand.
    given(r#"^"(\w+)" is long about each event$"#, |w, c| {
        w.projectors.remove(c.text(0));
        w.business("order").sent("RecordOrderPlaced");
        let first = w.cover("order", "order-1");
        let pace = Pace::hangs();
        let projector = run_inline(w, c.text(0), "order");
        projector.paced(Some(first), pace.clone());
        projector.paced(None, Pace::hangs());
        w.apps.at_once.first = Some(pace);
        w.hosted().settles = false;
        done()
    }),
    when(r"^each of (\d+) orders records an event$", |w, c| {
        Box::pin(async move {
            let orders = (1..=c.arg::<usize>(0)).map(|n| format!("order-{n}"));
            let orders: Vec<_> = orders.collect();
            let records = orders.iter().map(|one| (&**one, "RecordOrderPlaced"));
            records_each(w, &records.collect::<Vec<_>>()).await;
        })
    }),
    then(
        r#"^"\w+" is at work on the events of <at once> orders, and the others wait$"#,
        |w, _| {
            let projector = projector(w).clone();
            let at_once = w.row["at once"].parse().expect("a number");
            until("it is at as many as it may be", || {
                projector.in_hand.load(Ordering::SeqCst) == at_once
            });
            assert_eq!(locked(&projector.handed).len(), at_once);
            w.apps.at_once.before = at_once;
            done()
        },
    ),
    then(
        r"^when it is done with one of them, it begins with one that waited$",
        |w, _| {
            let projector = projector(w).clone();
            let AtOnce { first, before, .. } = &w.apps.at_once;
            first.as_ref().expect("the first order's").open();
            until("one that waited is begun", || {
                locked(&projector.handed).len() == before + 1
            });
            assert_eq!(projector.in_hand.load(Ordering::SeqCst), *before);
            done()
        },
    ),
    given(
        r#"^the platform sets (\d+) streams at once for the (projector|aggregate) "(\w+)"$"#,
        |w, c| {
            if c.text(1) == "projector" {
                run_inline(w, c.text(2), "order");
            }
            w.hosted().streams_at_once = Some((c.arg(2), c.arg(0)));
            done()
        },
    ),
    given(r"^the platform sets the crashes to (-1|many)$", |w, c| {
        w.apps.at_once.crashes = Some(c.text(0).to_string());
        done()
    }),
    when(r"^it starts the application$", |w, _| {
        if let Some(crashes) = &w.apps.at_once.crashes {
            let file = stamped(&format!("retry:\n  {CRASHES}: {crashes}\n"));
            let refused = HostConfig::from_yaml(&file, "angzarr.yaml");
            w.apps.refused = Some(Report::of(&refused.expect_err("it means nothing")));
            return done();
        }
        let HostError::Register { cause } = w.refused_start() else {
            panic!("refused for a setting");
        };
        w.apps.refused = Some(cause);
        done()
    }),
    then(
        r"^the start fails, and the platform is told which setting is wrong, and why$",
        |w, _| {
            if w.apps.at_once.crashes.is_some() {
                let refused = w.apps.refused.as_ref().expect("refused").to_string();
                assert!(refused.contains(CRASHES), "{refused}");
                return done();
            }
            let set = w.hosted().streams_at_once.clone();
            let (component, streams) = set.expect("one is set");
            let wanted = match streams {
                0 => Misconfigured::ZeroLimit {
                    limit: format!("component_streams_at_once({component})"),
                },
                _ => Misconfigured::HandlesNoEvents { component },
            };
            assert_eq!(w.apps.refused, Some(Report::of(&wanted)));
            done()
        },
    ),
];

fn projector(w: &Coordinator) -> &Projecting {
    inline_named(w, NAME).expect("the projector")
}
