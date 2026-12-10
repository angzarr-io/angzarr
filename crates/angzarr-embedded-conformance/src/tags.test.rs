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
/// them for itself. An application that serves its reads does it through
/// angzarr-coordinator-grpc; the slow subscriber (C-0956) is bound that
/// way (`steps/subscriptions.test.rs`); the rest stay tagged here, some
/// covered by that crate's own tests, cited by ID.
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
/// handler-contract tier for it. A binding here needs a typed aggregate of
/// its own; the kernel's part, the history it delivers, is C-0287's.
const UNBOUND_FOLD: Tag = Tag {
    name: "unbound_router_fold",
    why: "the fold is business code's (angzarr-router's); no typed aggregate binds it here",
};

/// HandleSync is the kernel's `Kernel::handle_sync`, held to these
/// scenarios by its own tests (angzarr-embedded's `sync.test.rs`). The
/// world drives it (`Coordinator::handle_sync`), but these scenarios'
/// steps are not bound yet.
const UNBOUND_SYNC: Tag = Tag {
    name: "unbound_sync",
    why: "Kernel::handle_sync serves it, tested in the kernel's sync.test.rs; the world drives HandleSync, but these scenarios' steps are not bound yet",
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
/// commands and facts and starts one on them, and records no event-caused
/// process manager event (`EventMeta.causation`'s `event` arm, decision
/// 14.136).
const UNBOUND_PM_EVENTS: Tag = Tag {
    name: "unbound_pm_events",
    why: "slice 7b: process managers taking events: the kernel hands a process manager commands and facts, and writes no EventCause",
};

/// A stream forked from an edition (`ForkStreamRequest.parent`,
/// `EditionCreated.parent`): the kernel forks from main only, and reads an
/// edition over main.
const UNBOUND_FORK_FROM_EDITION: Tag = Tag {
    name: "unbound_fork_from_edition",
    why: "slice 7b: forking from an edition and reading through its ancestors; the kernel forks from main only",
};

/// The caller's permission to end editions or list streams: no caller
/// identity reaches EndEdition or ListStreams.
const UNBOUND_PERMISSION: Tag = Tag {
    name: "unbound_permission_denied",
    why: "slice 7b: PERMISSION_DENIED for EndEdition and ListStreams; no caller identity reaches either",
};

/// An output or a process manager event naming a cause outside the book it
/// answered (ANGZARR_REASON_CAUSE_NOT_IN_BOOK): the kernel does not check
/// the cause against the book.
const UNBOUND_CAUSE_NOT_IN_BOOK: Tag = Tag {
    name: "unbound_cause_not_in_book",
    why: "slice 7b: CAUSE_NOT_IN_BOOK enforcement; the kernel does not check an answer's cause against its book",
};

/// A policy's refusal callback answering outputs over its sends (decision
/// 14.140), stamped as React's: the kernel records the callback's first
/// fact on the trigger's stream, its id the refused command's.
const UNBOUND_REFUSAL_OUTPUTS: Tag = Tag {
    name: "unbound_refusal_outputs",
    why: "slice 7b: a policy's ReactToRefusal outputs stamped as React's; the kernel records one fact, its id the refused command's",
};

/// The purge of an ended edition's stream.
const UNBOUND_ENDED_PURGE: Tag = Tag {
    name: "unbound_ended_edition_purge",
    why: "slice 7b: purging an ended edition's stream; no binding ends an edition before its purge",
};

/// An aggregate subscription across every edition, or to one edition
/// through its ancestors (`AggregateFrom.edition`, `OneEdition`): a
/// subscription with no edition is taken as main.
const UNBOUND_EDITION_SUBSCRIPTIONS: Tag = Tag {
    name: "unbound_edition_subscriptions",
    why: "slice 7b: an aggregate subscription to every edition, and one edition's through its ancestors; a subscription with no edition is taken as main",
};

/// angzarr-embedded takes no event book from outside: every book it hands
/// a handler it builds itself, from the store, splicing its upcaster's
/// answer (angzarr-proto's `split::splice`), which refuses a split not
/// answered whole as the upcaster's rule bug (C-0821#3). No surface
/// receives a book it could refuse ANGZARR_REASON_SPLIT_INCOMPLETE.
const NO_BOOK_INPUT: Tag = Tag {
    name: "unsupported_book_input",
    why: "no surface takes an event book from outside: every book is built by the kernel's own upcast splice, which refuses a split not answered whole as the upcaster's rule bug",
};

/// Every answer checked against its component's declarations (decision
/// 14.146): R9's run-time checks, bound by this branch as each lands.
const UNBOUND_ANSWER_DECLARATIONS: Tag = Tag {
    name: "unbound_answer_declarations",
    why: "R9: the kernel does not yet check an answer's events against emits, nor compare the rules version before judging a refusal",
};

/// The (root) field (decision 14.150): an input of a rooted type checked
/// against the stream its field names, and a rooted output sent to it.
const UNBOUND_ROOT_FIELDS: Tag = Tag {
    name: "unbound_root_fields",
    why: "R9: the kernel does not yet read a root field from the descriptor; the markup's rooted_by checks a natural key in the handler",
};

/// A fact its destination cannot record: bounded retries, then parked as a
/// dead letter, the sender moving on (decisions 14.147, 14.148).
const UNBOUND_FACT_STALL: Tag = Tag {
    name: "unbound_fact_stall",
    why: "slice 7d: the fact stall; the kernel retries an unrecordable fact without bound and parks none",
};

/// A refusal callback's outputs taking their ids from the refused command
/// (decision 14.145).
const UNBOUND_REFUSAL_OUTPUT_IDS: Tag = Tag {
    name: "unbound_refusal_output_ids",
    why: "slice 7d: refusal output ids derived from the refused command; the kernel records the callback's one fact",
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
    ("C-0961", UNBOUND_PM_EVENTS),
    // concurrency.feature
    ("C-1009", IN_PROCESS_CHAIN),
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
    ("C-1083", UNBOUND_FORK_FROM_EDITION),
    ("C-1084", UNBOUND_FORK_FROM_EDITION),
    ("C-0631", NO_EDITION_ADMIN),
    ("C-0812", NO_EDITION_ADMIN),
    ("C-0634", NO_QUERY),
    ("C-0817", NO_QUERY),
    ("C-0814", NO_EDITION_ADMIN),
    ("C-0636", NO_EDITION_ADMIN),
    ("C-0661", NO_EDITION_ADMIN),
    ("C-0662", NO_EDITION_ADMIN),
    ("C-0639", UNBOUND_PM_EVENTS),
    ("C-1085", UNBOUND_PERMISSION),
    ("C-1057", NO_EDITION_ADMIN),
    // edition_propagation.feature
    ("C-0144", UNBOUND_PM_EVENTS),
    // fact_flow.feature
    // policy_addressing.feature
    // policy_facts.feature
    ("C-1080", UNBOUND_CAUSE_NOT_IN_BOOK),
    // policy_refusal.feature
    ("C-0980", UNBOUND_REFUSAL_OUTPUTS),
    ("C-0616", NO_OUTBOX),
    ("C-0983", UNBOUND_PM_EVENTS),
    ("C-1062", UNBOUND_PM_EVENTS),
    // process_manager_delivery.feature
    ("C-0997", UNBOUND_PM_EVENTS),
    ("C-0998", UNBOUND_PM_EVENTS),
    ("C-1061", UNBOUND_PM_EVENTS),
    ("C-0578", UNBOUND_PM_EVENTS),
    ("C-0999", UNBOUND_PM_EVENTS),
    ("C-1077", UNBOUND_PM_EVENTS),
    ("C-1079", UNBOUND_CAUSE_NOT_IN_BOOK),
    ("C-1000", UNBOUND_PM_EVENTS),
    ("C-1001", UNBOUND_PM_EVENTS),
    ("C-1002", UNBOUND_PM_EVENTS),
    ("C-0599", UNBOUND_PM_EVENTS),
    ("C-0603", UNBOUND_PM_EVENTS),
    // processed_state.feature
    ("C-1087", UNBOUND_ENDED_PURGE),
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
    ("C-1086", UNBOUND_PERMISSION),
    ("C-0953", NO_QUERY),
    ("C-0954", NO_QUERY),
    ("C-0955", NO_QUERY),
    ("C-1081", UNBOUND_EDITION_SUBSCRIPTIONS),
    ("C-1082", UNBOUND_EDITION_SUBSCRIPTIONS),
    ("C-0957", NO_QUERY),
    // sync_modes.feature
    ("C-0425", IN_PROCESS_CHAIN),
    ("C-0427", IN_PROCESS_CHAIN),
    ("C-0429", IN_PROCESS_CHAIN),
    ("C-0808", UNBOUND_SYNC),
    ("C-0809", UNBOUND_SYNC),
    ("C-0810", UNBOUND_SYNC),
    ("C-0677", UNBOUND_SYNC),
    ("C-0811", UNBOUND_SYNC),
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
    ("C-1004", NO_QUERY),
    ("C-1007", NO_BOOK_INPUT),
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
    // answer_declarations.feature
    ("C-1089", UNBOUND_ANSWER_DECLARATIONS),
    ("C-1090", UNBOUND_ANSWER_DECLARATIONS),
    ("C-1091", UNBOUND_ANSWER_DECLARATIONS),
    ("C-1092", UNBOUND_ANSWER_DECLARATIONS),
    ("C-1093", UNBOUND_ANSWER_DECLARATIONS),
    // root_fields.feature
    ("C-1104", UNBOUND_ROOT_FIELDS),
    ("C-1105", UNBOUND_ROOT_FIELDS),
    ("C-1106", UNBOUND_ROOT_FIELDS),
    ("C-1107", UNBOUND_ROOT_FIELDS),
    // policy_facts.feature, dead_letter_queue.feature, edition_forks.feature
    ("C-0977", UNBOUND_FACT_STALL),
    ("C-1051", UNBOUND_FACT_STALL),
    ("C-1095", UNBOUND_FACT_STALL),
    ("C-1096", UNBOUND_FACT_STALL),
    ("C-1097", UNBOUND_FACT_STALL),
    ("C-1098", UNBOUND_FACT_STALL),
    ("C-1099", UNBOUND_FACT_STALL),
    // policy_refusal.feature
    ("C-1088", UNBOUND_REFUSAL_OUTPUT_IDS),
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
