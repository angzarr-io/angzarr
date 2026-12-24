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

/// A purge as an output (decision 14.174): the runtime takes none yet, so
/// no generated choice offers one. What else the scenario says, each choice
/// exactly the `sends`, is held by the goldens and tests/it/refusals.rs.
const PENDING_PURGE_OUTPUT: Tag = Tag {
    name: "pending_purge_output",
    why: "no handler can send a purge: the runtime takes the purge meta-event with piece C4",
};

/// A reactor's code (decision 14.173): the generator emits none, a reactor
/// being registered by hand over its descriptor.
const PENDING_REACTOR: Tag = Tag {
    name: "pending_reactor_generation",
    why: "no reactor's interface is generated; a policy's callback, generated, does take the moved target",
};

/// A policy following two aggregates refused (rule GEN-FOLLOW-001): the
/// generator takes a policy of several sources.
const PENDING_ONE_SOURCE: Tag = Tag {
    name: "pending_one_source",
    why: "a policy of several sources is generated, not refused: the limit of one is not built",
};

/// Every tagged scenario, by ID or outline row, in the tier's file order.
const TAGGED: &[(&str, Tag)] = &[
    // component_options.feature
    ("C-1042#1", PENDING_PURGE_OUTPUT),
    ("C-1042#2", PENDING_REACTOR),
    ("C-1044", PENDING_PURGE_OUTPUT),
    ("C-0861#2", PENDING_REACTOR),
    ("C-1047", PENDING_CLIENT_ANSWER),
    ("C-0876", UNBOUND_BUILT),
    ("C-0877", UNBOUND_HANDWRITTEN),
    ("C-1078", PENDING_PURGE_OUTPUT),
    ("C-1730#1", PENDING_ONE_SOURCE),
    ("C-1730#2", PENDING_REACTOR),
    // descriptor.feature
    ("C-0565", UNBOUND_BUILT),
];

/// The codegen tier's tags, of the four kinds.
pub const TIER: Tier = Tier {
    name: "codegen",
    kinds: &["divergence_", "unsupported_", "unbound", "pending_"],
    tagged: TAGGED,
};
