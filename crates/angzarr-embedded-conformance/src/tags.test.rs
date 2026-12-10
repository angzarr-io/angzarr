//! The tags on the scenarios the runner does not run, each naming why: the
//! one record of where angzarr-embedded and the coordinator contract part.
//!
//! - `divergence_*`: angzarr-embedded is not angzarr. The wire meaning is
//!   shared, the execution model is not, and here the difference is
//!   deliberate: the tag's `why` is the design's reason.
//! - `unsupported_*`: angzarr-embedded has no surface of the kind the
//!   scenario drives.
//! - `unbound_*`: angzarr-embedded may well satisfy it, but no step binding
//!   drives it yet.
//!
//! A tag names a scenario by its ID (`C-0558`) or one row of an outline's
//! examples, counted from 1 across its tables (`C-0558#4`).

use std::collections::BTreeMap;

use cucumber::feature::Ext as _;
use cucumber::gherkin::{Feature, GherkinEnv, Scenario};

/// Why a scenario is not run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Tag {
    /// The tag, `divergence_`, `unsupported_` or `unbound_` and the reason.
    pub(crate) name: &'static str,
    pub(crate) why: &'static str,
}

/// The command chain runs in process and waits to settle. A command
/// commits on its own stream; each policy step after it is its own atomic
/// write to one stream, with the policy's position on its source, run
/// before the call returns. No command is ever queued: there is no
/// HandleAsync, no command waiting for its component to register, and no
/// mode chooses how much of the chain a caller waits for: every caller
/// waits for all of it, a SIMPLE call (`Kernel::handle_sync`, whose named
/// projectors' projections it answers too) as a DECISION call. A step left
/// undone (a crash, a failed store) is resumed by position
/// (`Kernel::resume`) and deduplicated by its derived command id. angzarr
/// runs the same steps asynchronously, from a queue of commands.
///
/// The bus (`Bus`, in `bus.rs`) is the other path and is not this
/// divergence: it delivers stored EVENTS asynchronously to the projectors
/// and policies the registry does not hold, from the store's positions,
/// retried and dead-lettered by the hub's policy. It carries no command, so
/// the scenarios of an asynchronous command stay tagged.
const IN_PROCESS_CHAIN: Tag = Tag {
    name: "divergence_in_process_chain",
    why: "commands run in process and the caller waits for all of the chain, whatever the mode: no command is queued, so no asynchronous command exists (the bus delivers events, not commands)",
};

/// The chain writes no transient outbox. Each step of a command's chain is
/// delivered in process, so it writes no outbox entry; its positions say
/// what is still owed. Its command ids are the derived ones, so the audit
/// record is identical.
///
/// A policy served on a bus (`Kernel::react_served`, in `served.rs`) is the
/// exception and does write one: its stamped outputs, with the policy's
/// position past the trigger, in one write, relayed in process at once and
/// cleared, the pending ones relayed when the policy is next served. The
/// scenarios below that name an outbox entry across a crash or a deleted
/// edition are driven by a coordinator the runner does not host, and none
/// has a step that serves a policy on a bus yet.
const NO_OUTBOX: Tag = Tag {
    name: "divergence_no_outbox",
    why: "the command chain delivers each step in process and writes no outbox entry (positions say what is owed); only a policy served on a bus writes one, and no step drives that path",
};

/// No edition administration RPC. Editions are core (the kernel reads
/// and writes them, refuses an input to a stream not forked or ended, and
/// ends an edition, `Kernel::end_edition`), but ForkStream and ListEditions
/// are the distributed transport's (docs/design/edition-meta-events.md):
/// angzarr-embedded serves neither. An application forks a stream, and
/// lists its editions, through its store.
const NO_EDITION_ADMIN: Tag = Tag {
    name: "unsupported_edition_admin",
    why: "the edition administration RPCs ForkStream and ListEditions are the distributed transport's: angzarr-embedded serves neither (EndEdition is Kernel::end_edition)",
};

/// No query interface. angzarr-embedded serves no query RPC
/// (EventQueryService, ListStreams, a TemporalQuery) and no Subscribe: an
/// application reads its streams through its store, and the kernel loads
/// them for itself.
const NO_QUERY: Tag = Tag {
    name: "unsupported_query",
    why: "no query interface (queries, ListStreams, Subscribe): streams are read through the store",
};

/// No dead letter administration. Dead letters are written to the store's
/// dead letter table; the administration RPCs (list, replay, discard) are
/// the distributed transport's, and angzarr-embedded serves none.
const NO_DLQ_ADMIN: Tag = Tag {
    name: "unsupported_dlq_admin",
    why: "the dead letter administration RPCs are the distributed transport's: angzarr-embedded serves none",
};

/// No CloudEvents output: angzarr-embedded publishes nothing to a sink.
const NO_CLOUDEVENTS: Tag = Tag {
    name: "unsupported_cloudevents",
    why: "no CloudEvents sink: nothing is published outside the process",
};

/// No payload is stored by reference (a claim check), so none can fail to
/// be retrieved.
const NO_CLAIM_CHECK: Tag = Tag {
    name: "unsupported_claim_check",
    why: "no payload is stored by reference",
};

/// The host's component discovery (a child described once serving, its
/// descriptor validated) and a component's serving status drive a child
/// process: no binding runs one here yet. The host's own tests pin them.
const UNBOUND_HOST: Tag = Tag {
    name: "unbound_host",
    why: "the host's: a child's discovery and serving status; no binding runs a child process yet",
};

/// The fold is business code's: angzarr-router's, which runs the
/// handler-contract tier for it. A binding here needs a typed domain of
/// its own; the kernel's part, the history it delivers, is C-0287's.
const UNBOUND_FOLD: Tag = Tag {
    name: "unbound_router_fold",
    why: "the fold is business code's (angzarr-router's); no typed domain binds it here",
};

/// No step binding drives the scenario yet.
/// HandleSync is the kernel's `Kernel::handle_sync`, held to these
/// scenarios by its own tests (angzarr-embedded's `sync.test.rs`).
const UNBOUND_SYNC: Tag = Tag {
    name: "unbound_sync",
    why: "Kernel::handle_sync serves it, tested in the kernel's sync.test.rs; no step binding drives HandleSync yet",
};

const UNBOUND: Tag = Tag {
    name: "unbound",
    why: "no step binding drives it yet",
};

/// Wire versioning (a store stamped with its package, legacy detection, the
/// frozen-package gates) is not built in angzarr-embedded or its stores: no
/// binding drives it and no store stamps a version yet.
const UNBOUND_WIRE_VERSIONING: Tag = Tag {
    name: "unbound_wire_versioning",
    why: "store version stamping, legacy detection and the frozen-package gates are not implemented yet",
};

/// Process managers taking events: the kernel hands a process manager
/// commands and facts and starts one on them, and an event-caused process
/// manager event has no causation arm (`EventMeta.causation` is a command
/// or a fact), a public contract the owner has yet to settle.
const UNBOUND_PM_EVENTS: Tag = Tag {
    name: "unbound_pm_events",
    why: "process managers taking events is escalated: EventMeta.causation has no arm for an event-caused process manager event, and the kernel hands a process manager commands and facts",
};

/// Refusal counts are metrics, and angzarr-embedded has no metrics port
/// yet.
const UNBOUND_METRICS: Tag = Tag {
    name: "unbound_metrics",
    why: "pending: metrics port (owner decision)",
};

/// The kernel accepts a stale COMMUTATIVE command whose pairs commute, but
/// has no log seam to record the acceptance on.
const UNBOUND_COMMUTATIVE_LOG: Tag = Tag {
    name: "unbound_commutative_log",
    why: "no log seam: a stale COMMUTATIVE command is accepted at the head, but the mode, expected sequence, head and pairs matched are recorded in no trace or log",
};

/// Split upcasts (decision 14.123) are not built: the kernel keys an
/// upcaster's answer by plain sequence, so a split is answered as a keying
/// error, and no part, part count or split check exists.
const UNBOUND_UPCAST_SPLIT: Tag = Tag {
    name: "unbound_upcast_split",
    why: "the kernel keys an upcaster's answer by plain sequence: a split event is a keying error, so no part, part count or ANGZARR_REASON_SPLIT_INCOMPLETE check exists yet",
};

/// A catch-up projector reads its sources past its positions, so it is
/// never handed an event twice; a live redelivery is the generic bus's,
/// whose dedup by its window angzarr-bus's conformance suite holds.
const UNBOUND_BUS_REDELIVERY: Tag = Tag {
    name: "unbound_bus_redelivery",
    why: "a redelivered live event is the generic bus's (deduplicated by its window, held by angzarr-bus's conformance suite); no binding drives a bus redelivery to a projector here",
};

/// A failure the kernel answers (a fact it cannot record, a policy's fact
/// it retries) is written to no log: the kernel's one log seam is the dead
/// letter log, and a fact is never dead-lettered.
const UNBOUND_FAILURE_LOG: Tag = Tag {
    name: "unbound_failure_log",
    why: "no log seam: a failure the kernel answers and does not dead-letter is logged nowhere, so its stream, type and fact_id cannot be observed",
};

/// The kernel checks a policy's outputs for a root and its one output
/// domain, but not each output's type against the descriptor's `sends`.
const UNBOUND_POLICY_SENDS: Tag = Tag {
    name: "unbound_policy_sends",
    why: "the kernel does not check an output's type against the policy descriptor's sends: ANGZARR_REASON_UNDECLARED_OUTPUT is not raised yet",
};

/// A policy is registered over one input domain
/// (`router::PolicyComponent::input_domain`).
const UNBOUND_MULTI_SOURCE_POLICY: Tag = Tag {
    name: "unbound_multi_source_policy",
    why: "a policy is registered over one input domain: a policy reacting to events of several domains is not built yet",
};

/// The kernel stops an in-process chain past its depth limit
/// (`Kernel::limit`, `DEFAULT_DEPTH_LIMIT` 8, `ChainTooDeep`), where the
/// spec has no limit, only a measure (rule A21), and the measure waits on
/// the metrics port.
const UNBOUND_DEPTH_UNLIMITED: Tag = Tag {
    name: "unbound_depth_unlimited",
    why: "the kernel still stops a chain past its depth limit (Kernel::limit, ChainTooDeep), and the causation-depth measure is pending: metrics port (owner decision)",
};

/// The in-memory store ends an edition's streams in one transaction: a
/// store that ends some of them and keeps failing on another cannot be
/// driven through it.
const UNBOUND_PARTIAL_END: Tag = Tag {
    name: "unbound_partial_end",
    why: "the in-memory store ends every stream of an edition in one transaction, so an EndEdition that ends some streams and keeps failing on another cannot be driven",
};

/// No binding hosts a catch-up projector following a domain's streams
/// through an EndEdition, nor snapshots each of main's parts around an
/// edition's life.
const UNBOUND_EDITION_LIFE: Tag = Tag {
    name: "unbound_edition_life",
    why: "no binding follows a projector over an edition's streams, nor snapshots main's streams, outbox, positions and projections around an edition's life",
};

/// Every tagged scenario, by ID or outline row, in the tier's file order.
const TAGGED: &[(&str, Tag)] = &[
    // component_discovery.feature
    ("C-0561", UNBOUND_HOST),
    ("C-0562", UNBOUND_HOST),
    ("C-0563", UNBOUND_HOST),
    ("C-0564", UNBOUND_HOST),
    ("C-0687", UNBOUND_HOST),
    ("C-0836", UNBOUND_HOST),
    ("C-0566", UNBOUND_HOST),
    ("C-0567", UNBOUND_HOST),
    // catch_up.feature
    ("C-0959", UNBOUND_BUS_REDELIVERY),
    ("C-0961", UNBOUND_PM_EVENTS),
    // concurrency.feature
    ("C-1009", IN_PROCESS_CHAIN),
    ("C-1016", UNBOUND_COMMUTATIVE_LOG),
    ("C-0460", UNBOUND),
    // dead_letter_queue.feature
    ("C-0996", IN_PROCESS_CHAIN),
    ("C-0738", IN_PROCESS_CHAIN),
    ("C-0744", IN_PROCESS_CHAIN),
    ("C-0445", UNBOUND),
    ("C-0447", NO_CLAIM_CHECK),
    ("C-0732", IN_PROCESS_CHAIN),
    ("C-0733", IN_PROCESS_CHAIN),
    // dlq_admin.feature
    ("C-0802", NO_DLQ_ADMIN),
    ("C-1029", NO_DLQ_ADMIN),
    ("C-0804", NO_DLQ_ADMIN),
    ("C-1030", NO_DLQ_ADMIN),
    ("C-1031", NO_DLQ_ADMIN),
    ("C-1032", NO_DLQ_ADMIN),
    // edition_forks.feature
    ("C-0628", NO_EDITION_ADMIN),
    ("C-0631", NO_EDITION_ADMIN),
    ("C-0812", NO_EDITION_ADMIN),
    ("C-0634", NO_QUERY),
    ("C-0817", NO_QUERY),
    ("C-0814", NO_EDITION_ADMIN),
    ("C-0636", NO_EDITION_ADMIN),
    ("C-0661", NO_EDITION_ADMIN),
    ("C-0662", NO_EDITION_ADMIN),
    ("C-1051", UNBOUND_FAILURE_LOG),
    ("C-0639", UNBOUND_PM_EVENTS),
    ("C-1057", NO_EDITION_ADMIN),
    ("C-1067", UNBOUND_FAILURE_LOG),
    ("C-1053", UNBOUND_EDITION_LIFE),
    ("C-1064", UNBOUND_PARTIAL_END),
    ("C-1056", UNBOUND_EDITION_LIFE),
    // edition_propagation.feature
    ("C-0144", UNBOUND_PM_EVENTS),
    // fact_flow.feature
    ("C-0492", UNBOUND_FAILURE_LOG),
    ("C-0786", UNBOUND_FAILURE_LOG),
    // policy_addressing.feature
    ("C-0992", UNBOUND_POLICY_SENDS),
    ("C-0993", UNBOUND_METRICS),
    ("C-0994", UNBOUND_MULTI_SOURCE_POLICY),
    ("C-1059", UNBOUND_DEPTH_UNLIMITED),
    // policy_facts.feature
    ("C-0977", UNBOUND_FAILURE_LOG),
    // policy_refusal.feature
    ("C-0616", NO_OUTBOX),
    ("C-0983", UNBOUND_PM_EVENTS),
    ("C-1062", UNBOUND_PM_EVENTS),
    // process_manager_delivery.feature
    ("C-0997", UNBOUND_PM_EVENTS),
    ("C-0998", UNBOUND_PM_EVENTS),
    ("C-1061", UNBOUND_PM_EVENTS),
    ("C-0578", UNBOUND_PM_EVENTS),
    ("C-0999", UNBOUND_PM_EVENTS),
    ("C-1000", UNBOUND_PM_EVENTS),
    ("C-1001", UNBOUND_PM_EVENTS),
    ("C-1002", UNBOUND_PM_EVENTS),
    ("C-0599", UNBOUND_PM_EVENTS),
    ("C-0603", UNBOUND_PM_EVENTS),
    // projector_delivery.feature
    ("C-0838", UNBOUND),
    ("C-0841", NO_CLOUDEVENTS),
    ("C-0842", NO_CLOUDEVENTS),
    // query_server.feature
    ("C-0588", NO_QUERY),
    ("C-0589", NO_QUERY),
    // rules_version.feature
    ("C-0521", UNBOUND_PM_EVENTS),
    ("C-0554", NO_QUERY),
    ("C-0555", NO_QUERY),
    ("C-0556", NO_QUERY),
    ("C-0560", NO_QUERY),
    ("C-0558#4", IN_PROCESS_CHAIN),
    ("C-0559", UNBOUND_PM_EVENTS),
    // state_building.feature
    ("C-0281", UNBOUND_FOLD),
    ("C-0282", UNBOUND_FOLD),
    ("C-0283", UNBOUND_FOLD),
    ("C-0284", UNBOUND_FOLD),
    ("C-0285", UNBOUND_FOLD),
    ("C-0286", UNBOUND_FOLD),
    ("C-0288", UNBOUND_FOLD),
    ("C-0289", UNBOUND_FOLD),
    ("C-0290", UNBOUND_FOLD),
    ("C-0291", UNBOUND_FOLD),
    ("C-0292", UNBOUND_FOLD),
    ("C-0293", UNBOUND_FOLD),
    ("C-0294", UNBOUND_FOLD),
    ("C-0295", UNBOUND_FOLD),
    ("C-0296", UNBOUND_FOLD),
    ("C-0297", UNBOUND_FOLD),
    ("C-0298", UNBOUND_FOLD),
    ("C-0299", UNBOUND_FOLD),
    ("C-0300", UNBOUND_FOLD),
    ("C-0301", UNBOUND_FOLD),
    ("C-0302", UNBOUND_FOLD),
    // subscriptions.feature
    ("C-0822", NO_QUERY),
    ("C-0823", NO_QUERY),
    ("C-0824", NO_QUERY),
    ("C-0825", NO_QUERY),
    ("C-0826", NO_QUERY),
    ("C-0827", NO_QUERY),
    ("C-0828", NO_QUERY),
    ("C-0829", NO_QUERY),
    ("C-0830", NO_QUERY),
    ("C-0831", NO_QUERY),
    ("C-0832", NO_QUERY),
    ("C-0953", NO_QUERY),
    ("C-0954", NO_QUERY),
    ("C-0955", NO_QUERY),
    ("C-0956", NO_QUERY),
    ("C-0957", NO_QUERY),
    // sync_modes.feature
    ("C-0425", IN_PROCESS_CHAIN),
    ("C-0427", IN_PROCESS_CHAIN),
    ("C-0988", UNBOUND_METRICS),
    ("C-0429", IN_PROCESS_CHAIN),
    ("C-0989", UNBOUND_SYNC),
    ("C-0808", UNBOUND_SYNC),
    ("C-0809", UNBOUND_SYNC),
    ("C-0810", UNBOUND_SYNC),
    ("C-0677", UNBOUND_SYNC),
    ("C-0811", UNBOUND_SYNC),
    ("C-0991", UNBOUND_SYNC),
    // temporal_query.feature
    ("C-0402", NO_QUERY),
    ("C-0403", NO_QUERY),
    ("C-0404", NO_QUERY),
    ("C-0405", NO_QUERY),
    ("C-0406", NO_QUERY),
    ("C-0408", NO_QUERY),
    // upcasting.feature
    ("C-0585", NO_QUERY),
    ("C-0586", UNBOUND),
    ("C-0680", UNBOUND_PM_EVENTS),
    ("C-0681", UNBOUND_HOST),
    ("C-1003", UNBOUND_UPCAST_SPLIT),
    ("C-1004", NO_QUERY),
    ("C-1005", UNBOUND_UPCAST_SPLIT),
    ("C-1006", UNBOUND_UPCAST_SPLIT),
    ("C-1007", UNBOUND_UPCAST_SPLIT),
    // wire_versioning.feature
    ("C-0883", UNBOUND_WIRE_VERSIONING),
    ("C-0884", UNBOUND_WIRE_VERSIONING),
    ("C-0885", UNBOUND_WIRE_VERSIONING),
    ("C-0886", UNBOUND_WIRE_VERSIONING),
    ("C-0887", UNBOUND_WIRE_VERSIONING),
    ("C-0888", UNBOUND_WIRE_VERSIONING),
    ("C-0889", UNBOUND_WIRE_VERSIONING),
    ("C-0890", UNBOUND_WIRE_VERSIONING),
    ("C-0891", UNBOUND_WIRE_VERSIONING),
    ("C-0892", UNBOUND_WIRE_VERSIONING),
    ("C-0893", UNBOUND_WIRE_VERSIONING),
];

/// The scenario's ID, its one `@C-NNNN` tag.
pub(crate) fn id(scenario: &Scenario) -> Option<&str> {
    let mut ids = scenario
        .tags
        .iter()
        .filter(|tag| tag.starts_with("C-"))
        .map(String::as_str);
    let id = ids.next();
    match ids.next() {
        None => id,
        Some(_) => None,
    }
}

/// An expanded outline row: its number, counted from 1 across the
/// outline's examples' tables, and its values by their header.
struct Row {
    number: usize,
    values: BTreeMap<String, String>,
}

/// The outline row `scenario` was expanded from, if it was.
fn row(scenario: &Scenario) -> Option<Row> {
    let mut first = 1;
    for examples in &scenario.examples {
        let rows = examples.table.as_ref().map_or(&[][..], |t| &t.rows[..]);
        let Some((header, values)) = rows.split_first() else {
            continue;
        };
        // An expanded row sits at its table's line plus its index plus two.
        let offset = scenario
            .position
            .line
            .checked_sub(examples.position.line + 2);
        if let Some(index) = offset.filter(|i| *i < values.len()) {
            let values = header
                .iter()
                .cloned()
                .zip(values[index].iter().cloned())
                .collect();
            return Some(Row {
                number: first + index,
                values,
            });
        }
        first += values.len();
    }
    None
}

/// The scenario's outline row's values by their header: empty for a
/// scenario that is no outline's row. cucumber fills in an outline's
/// placeholders, but not one with a space in its name (`<snapshot
/// version>`): a step resolves those from these.
pub(crate) fn values(scenario: &Scenario) -> BTreeMap<String, String> {
    row(scenario).map(|row| row.values).unwrap_or_default()
}

/// The scenario's key: its ID, then, for an outline's row, `#` and the row
/// counted from 1 across its examples' tables.
pub(crate) fn key(scenario: &Scenario) -> Option<String> {
    let id = id(scenario)?;
    Some(match row(scenario) {
        Some(row) => format!("{id}#{}", row.number),
        None => id.to_string(),
    })
}

/// The tag on `scenario`, by its row's key, else its ID.
pub(crate) fn of(scenario: &Scenario) -> Option<Tag> {
    let key = key(scenario)?;
    let id = id(scenario)?;
    let tagged = |wanted: &str| {
        TAGGED
            .iter()
            .find(|(k, _)| *k == wanted)
            .map(|(_, tag)| *tag)
    };
    tagged(&key).or_else(|| tagged(id))
}

/// Every scenario of the tier, its outlines expanded, in file order.
fn scenarios(features: &str) -> Vec<Scenario> {
    let mut paths: Vec<_> = std::fs::read_dir(features)
        .expect("the coordinator-contract tier")
        .map(|entry| entry.expect("a directory entry").path())
        .filter(|path| path.extension().is_some_and(|e| e == "feature"))
        .collect();
    paths.sort();
    paths
        .iter()
        .map(|path| {
            Feature::parse_path(path, GherkinEnv::default())
                .and_then(|f| f.expand_examples().map_err(|e| panic!("{e}")))
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()))
        })
        .flat_map(|feature| {
            let rules = feature.rules.into_iter().flat_map(|r| r.scenarios);
            feature
                .scenarios
                .into_iter()
                .chain(rules)
                .collect::<Vec<_>>()
        })
        .collect()
}

/// What the run left out, by tag, and how many it ran.
pub(crate) fn listing(features: &str) -> String {
    let all = scenarios(features);
    let mut by_tag: BTreeMap<&str, (Tag, Vec<String>)> = BTreeMap::new();
    for scenario in &all {
        if let Some(tag) = of(scenario) {
            let key = key(scenario).unwrap_or_default();
            by_tag
                .entry(tag.name)
                .or_insert((tag, Vec::new()))
                .1
                .push(key);
        }
    }
    let tagged: usize = by_tag.values().map(|(_, keys)| keys.len()).sum();
    let mut out = format!(
        "coordinator-contract: {} scenarios (outline rows counted), {} bound, {} tagged\n",
        all.len(),
        all.len() - tagged,
        tagged
    );
    for (name, (tag, keys)) in by_tag {
        out += &format!(
            "  @{name} ({}): {}\n    {}\n",
            keys.len(),
            tag.why,
            keys.join(" ")
        );
    }
    out
}

/// Every scenario carries one ID.
#[test]
fn every_scenario_has_one_id() {
    for scenario in scenarios(&super::features()) {
        assert!(
            id(&scenario).is_some(),
            "{}: {:?}",
            scenario.name,
            scenario.tags
        );
    }
}

/// Every tag names a scenario, or one of its rows, of the tier, once.
#[test]
fn every_tag_names_a_scenario_once() {
    let all = scenarios(&super::features());
    let keys: Vec<String> = all.iter().filter_map(key).collect();
    let ids: Vec<&str> = all.iter().filter_map(id).collect();
    for (n, (wanted, _)) in TAGGED.iter().enumerate() {
        assert!(
            ids.contains(wanted) || keys.iter().any(|k| k == wanted),
            "{wanted} is no scenario of the tier"
        );
        assert!(
            !TAGGED[..n].iter().any(|(k, _)| k == wanted),
            "{wanted} is tagged twice"
        );
    }
}

/// Every tag is a divergence, an unsupported surface or unbound.
#[test]
fn every_tag_is_of_a_kind() {
    for (key, tag) in TAGGED {
        assert!(
            ["divergence_", "unsupported_", "unbound"]
                .iter()
                .any(|kind| tag.name.starts_with(kind)),
            "{key}: {}",
            tag.name
        );
    }
}
