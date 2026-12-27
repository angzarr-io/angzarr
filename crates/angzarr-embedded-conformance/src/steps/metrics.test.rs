//! What the coordinator measures, through angzarr-ports' metrics port (a
//! `Recorder` the world's kernel measures into): refusals per command and
//! refusal type (rule A13: a refusal is an OK answer, so no status metric
//! shows it; C-0988) and each input's causation depth (rule A21: no chain
//! is capped, a runaway shows in the depth; C-0993, C-1059).

use angzarr_embedded::type_name;

use crate::tests::bind::{done, then, Binding, Captures as _};
use crate::tests::business::recorded;
use crate::tests::policy::{bare, depth};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    then(
        r#"^the coordinator's causation-depth measure records (\d+) for "([\w-]+)"$"#,
        |w, c| {
            depth_measured(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the provenance of the first reaction names causation depth 1, and that of the ninth, sent like the first, depth (\d+)$",
        |w, c| {
            deep_reaction_sent(w, c.arg(0));
            done()
        },
    ),
];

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

fn depth_measured(w: &mut Coordinator, expected: u32, aggregate: String) {
    let depths = w.metrics.depths(&aggregate);
    assert!(depths.contains(&expected), "{aggregate}: {depths:?}");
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
