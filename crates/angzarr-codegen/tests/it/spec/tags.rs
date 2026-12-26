//! The tags on the scenarios the runner does not run, each naming why: the
//! one record of where angzarr-cli and the codegen tier part.
//!
//! - `divergence_*`: angzarr-cli does otherwise, deliberately; the why is
//!   its reason.
//! - `unsupported_*`: angzarr-cli has no surface of the kind.
//! - `unbound*`: angzarr-cli may well satisfy it, but no step binding
//!   drives it yet.
//! - `pending_*`: a generated shape the embedded runtime or a client does
//!   not take yet; the generator emits it with the runtime's rework.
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

/// A client's answer, accepted or one of a per-command refusal union
/// (decision 14.124). angzarr-codegen generates the component side only
/// (wire types, domain layers, adapters, register(), the Python dispatch,
/// JSON and descriptors): no generated code sends a command or reads its
/// answer, so there is no client answer to shape. The scenario's handler
/// half (a command's `<Command>Refuses` choice) is generated and held by
/// tests/it/refusals.rs.
const PENDING_CLIENT_ANSWER: Tag = Tag {
    name: "pending_client_answer",
    why: "the generator emits no client surface (no generated code sends a command or reads its answer); the handler's per-command refusal choice is generated",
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

/// Every tagged scenario, by ID or outline row, in the tier's file order.
const TAGGED: &[(&str, Tag)] = &[
    // component_options.feature
    ("C-2140", UNBOUND_FILES),
    ("C-1047", PENDING_CLIENT_ANSWER),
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
    ("C-2145#1", PENDING_CLIENT_ANSWER),
    ("C-2145#2", PENDING_CLIENT_ANSWER),
    ("C-2145#3", UNBOUND_BUILT),
    ("C-2145#4", UNBOUND_BUILT),
    // Built and run by angzarr-build-surface-app: its
    // default_alarm_policy.test.rs
    // (an_alarm_goes_to_each_aggregate_that_its_policy_names).
    ("C-2146", UNBOUND_BUILT),
    ("C-2147", UNBOUND_BUILT),
    // descriptor.feature
    ("C-0565", UNBOUND_BUILT),
    ("C-0716#4", PARKED),
];

/// The codegen tier's tags, of the four kinds.
pub const TIER: Tier = Tier {
    name: "codegen",
    kinds: &["divergence_", "unsupported_", "unbound", "pending_"],
    tagged: TAGGED,
};
