//! What the coordinator measures, through angzarr-ports' metrics port (a
//! `Recorder` the world's kernel measures into): refusals per command and
//! refusal type (rule A13: a refusal is an OK answer, so no status metric
//! shows it; C-0988) and each input's causation depth (rule A21: no chain
//! is capped, a runaway shows in the depth; C-0993, C-1059).

use angzarr_embedded::type_name;
use angzarr_embedded::v1::{
    command_cause, event_meta, CommandCause, EventMeta, EventRef, Produced, Uuid,
};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::recorded;
use crate::tests::policy::{bare, depth};
use crate::tests::world::Coordinator;

/// A type's bare name: `CancelOrder` for `orders.v1.CancelOrder`.
fn bare_name(full: &str) -> &str {
    full.rsplit('.').next().unwrap_or_default()
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an (\w+) event recorded for order "([\w-]+)" by a command whose provenance names causation depth (\d+)$"#,
        |w, c| {
            recorded_at_depth(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    when(r"^the policy reacts to that (\w+) event$", |w, c| {
        Box::pin(async move { reacts_to_that(w, c.arg(0)).await })
    }),
    then(
        r"^the (\w+) command's provenance names causation depth (\d+)$",
        |w, c| {
            command_at_depth(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the coordinator's causation-depth measure records (\d+) for "([\w-]+)"$"#,
        |w, c| {
            depth_measured(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the coordinator's refusal count for (\w+) and (\w+) rises by one$",
        |w, c| {
            refusal_counted(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the reaction at depth (\d+) is sent like the first$",
        |w, c| {
            deep_reaction_sent(w, c.arg(0));
            done()
        },
    ),
];

fn recorded_at_depth(w: &mut Coordinator, event: String, order: String, depth: u32) {
    let cover = w.cover("order", &order);
    let produced = Produced {
        causation: Some(EventRef::default()),
        component: "upstream".to_string(),
        depth,
    };
    let meta = EventMeta {
        correlation_id: cover.root.clone(),
        causation: Some(event_meta::Causation::Command(CommandCause {
            command_id: Some(Uuid::from_bytes([0x0d; 16])),
            provenance: Some(command_cause::Provenance::Produced(produced)),
        })),
        ..EventMeta::default()
    };
    w.write_recorded(&cover, &event, meta);
}

async fn reacts_to_that(w: &mut Coordinator, _event: String) {
    w.begin();
    let caught = w.catch_up_all().await;
    assert!(!caught.is_empty(), "the policy reacts");
}

/// Every event `command` recorded, of any stream of any aggregate: its
/// recorded event's pages.
fn recorded_by(w: &Coordinator, command: &str) -> Vec<angzarr_embedded::v1::EventPage> {
    let event = recorded(command).to_string();
    let aggregates: Vec<String> = w.aggregates.keys().cloned().collect();
    let covers = aggregates
        .iter()
        .flat_map(|aggregate| w.store_covers(aggregate));
    let pages = covers.flat_map(|cover| w.pages(&cover));
    let of_event = |page: &angzarr_embedded::v1::EventPage| {
        angzarr_embedded::angzarr_router::page_event(page).is_some_and(|any| bare(any) == event)
    };
    pages.filter(of_event).collect()
}

fn command_at_depth(w: &mut Coordinator, command: String, expected: u32) {
    let depths: Vec<u32> = recorded_by(w, &command).iter().map(depth).collect();
    assert_eq!(depths, [expected], "the {command} command's events");
}

fn depth_measured(w: &mut Coordinator, expected: u32, aggregate: String) {
    let depths = w.metrics.depths(&aggregate);
    assert!(depths.contains(&expected), "{aggregate}: {depths:?}");
}

fn refusal_counted(w: &mut Coordinator, command: String, refusal: String) {
    let counted = (w.metrics.measures().into_iter()).filter(|measure| {
        matches!(measure, angzarr_embedded::angzarr_ports::metrics::Measure::Refused {
            command_type, refusal_type
        } if bare_name(command_type) == command && bare_name(refusal_type) == refusal)
    });
    assert_eq!(counted.count(), 1, "{:?}", w.metrics.measures());
}

/// The chain's step at `depth` ran as its first did: one event of the
/// same type, recorded by a command at that depth.
fn deep_reaction_sent(w: &mut Coordinator, deep: u32) {
    let (_, first) = w.handled.first().expect("the chain's command");
    assert!(first.is_ok(), "the chain settled: {first:?}");
    let command = "AddItem";
    let at = |wanted: u32| -> Vec<String> {
        (recorded_by(w, command).iter())
            .filter(|page| depth(page) == wanted)
            .filter_map(angzarr_embedded::angzarr_router::page_event)
            .map(|any| type_name(&any.type_url).to_string())
            .collect()
    };
    let (first, deepest) = (at(1), at(deep));
    assert_eq!(first.len(), 1, "the first reaction: {first:?}");
    assert_eq!(deepest, first, "the reaction at depth {deep}");
}
