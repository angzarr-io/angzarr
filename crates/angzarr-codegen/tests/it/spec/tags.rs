//! The tags on the scenarios the runner does not run, each naming why: the
//! one record of where angzarr-cli and the codegen tier part.
//!
//! - `divergence_*`: angzarr-cli does otherwise, deliberately; the why is
//!   its reason.
//! - `unsupported_*`: angzarr-cli has no surface of the kind.
//! - `unbound*`: angzarr-cli may well satisfy it, but no step binding
//!   drives it yet.
//!
//! No kind promises a pass. The tagged scenarios run on their own after the
//! rest ([`angzarr_scenario_tags::stale`]): one that passes fails the run,
//! naming its tag, which no longer holds: bind its scenario, or, if
//! angzarr-cli does not meet it, make the binding that let it pass assert
//! what its line says.
//!
//! A tag names a scenario by its ID (`C-0517`) or one row of an outline's
//! examples, counted from 1 across its tables (`C-0517#2`). The rules are
//! angzarr-scenario-tags'; this module holds the codegen tier's tags.

pub use angzarr_scenario_tags::{Ended, Ending, Tag, Tier, key, stale};

/// What a scenario's business binary does at run time, built from what
/// is generated: no binding builds and runs one.
const UNBOUND_BUILT: Tag = Tag {
    name: "unbound_built_binary",
    why: "a built binary's behaviour: no binding builds and runs the generated code",
};

/// A hand-written handler attribute that disagrees with the message's
/// option: the generator writes the attribute from the option, so it
/// never meets one; a source of the user's carrying one is read by no
/// entry point yet (a design question, reported with the stage).
const UNBOUND_HANDWRITTEN: Tag = Tag {
    name: "unbound_handwritten_attribute",
    why: "a hand-written attribute contradicting the option: no entry point reads a user's markup against the protos",
};

/// What the spec marks `@parked`: wanted, and built by nobody now.
const PARKED: Tag = Tag {
    name: "unsupported_parked",
    why: "the spec parks it (@parked): nothing is built for it until its revival condition holds",
};

/// Files left as they were by a refused generation: angzarr-codegen writes
/// none, it answers text or an error. angzarr-build writes them, once all is
/// generated; its tests hold it.
const UNBOUND_FILES: Tag = Tag {
    name: "unbound_files_written",
    why: "angzarr-codegen writes no file: angzarr-build does, and its tests hold that a refused generation writes none",
};

/// The events that an aggregate declares itself for a fact that any aggregate may
/// take.
const UNBOUND_FACT_EVENTS: Tag = Tag {
    name: "unbound_fact_events",
    why: "not built: the generator reads no message nested in an aggregate's marker for such a fact, and lets it answer with every event of its own",
};

/// Every tagged scenario, by ID or outline row, in the tier's file order.
const TAGGED: &[(&str, Tag)] = &[
    // component_options.feature
    ("C-2286#7", UNBOUND_FACT_EVENTS),
    ("C-2286#8", UNBOUND_FACT_EVENTS),
    ("C-2452", UNBOUND_FACT_EVENTS),
    ("C-2453", UNBOUND_FACT_EVENTS),
    ("C-2140", UNBOUND_FILES),
    ("C-0877", UNBOUND_HANDWRITTEN),
    ("C-2143", UNBOUND_BUILT),
    ("C-2141#7", PARKED),
    ("C-2141#8", PARKED),
    ("C-2141#9", PARKED),
    ("C-2141#10", PARKED),
    ("C-2141#11", PARKED),
    ("C-2141#12", PARKED),
    ("C-2141#13", PARKED),
    // Built and run by angzarr-build-surface-app: a policy's rows in its
    // ends.test.rs, a reactor's in its default_shipment_booker.test.rs
    // (a_delete_or_an_end_that_no_author_answered_is_its_dead_letter).
    ("C-2144#1", UNBOUND_BUILT),
    ("C-2144#2", UNBOUND_BUILT),
    ("C-2144#3", UNBOUND_BUILT),
    ("C-2144#4", UNBOUND_BUILT),
    ("C-2144#5", UNBOUND_BUILT),
    ("C-2144#6", UNBOUND_BUILT),
    // The rows of the generated client in its client.test.rs
    // (an_empty_field_that_names_the_stream_is_refused_before_anything_is_sent).
    ("C-2145#1", UNBOUND_BUILT),
    ("C-2145#2", UNBOUND_BUILT),
    ("C-2145#3", UNBOUND_BUILT),
    ("C-2145#4", UNBOUND_BUILT),
    // Built and run by angzarr-build-surface-app: its
    // default_alarm_policy.test.rs
    // (an_alarm_goes_to_each_aggregate_that_its_policy_names).
    ("C-2146", UNBOUND_BUILT),
    ("C-2147", UNBOUND_BUILT),
    // descriptor.feature
    ("C-2454", UNBOUND_FACT_EVENTS),
    ("C-0565", UNBOUND_BUILT),
];

/// The codegen tier's tags, of the three kinds.
pub const TIER: Tier = Tier {
    name: "codegen",
    kinds: &["divergence_", "unsupported_", "unbound"],
    tagged: TAGGED,
};
