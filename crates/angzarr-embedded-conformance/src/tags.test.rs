//! The tags on the scenarios the runner does not run, each naming why: the
//! one record of where angzarr-embedded and the coordinator contract part.
//!
//! - `divergence_*`: angzarr-embedded is not angzarr. The wire meaning is
//!   shared, the execution model is not, and here the difference is
//!   deliberate: the tag's `why` is the design's reason. Some step of its
//!   scenario fails, one embedded cannot drive or a Then it does not
//!   meet, though others may pass.
//! - `unsupported_*`: angzarr-embedded has no surface of the kind the
//!   scenario drives, so its scenario cannot pass.
//! - `unbound_*`: angzarr-embedded may well satisfy it, but no step binding
//!   drives it yet, so its scenario cannot pass.
//!
//! No kind promises a pass. The tagged scenarios run on their own after the
//! rest ([`stale`]): one that passes fails the run, naming its tag, which
//! no longer holds: bind its scenario, or, if embedded does not meet it,
//! make the binding that let it pass assert what its line says.
//!
//! A tag names a scenario by its ID (`C-0558`) or one row of an outline's
//! examples, counted from 1 across its tables (`C-0558#4`).

use std::collections::BTreeMap;

use cucumber::event::ScenarioFinished;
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
/// lists its editions, through its store. EndEdition is served by
/// angzarr-embedded-serve, through angzarr-coordinator-grpc's edge, over
/// the kernel's (C-1085).
const NO_EDITION_ADMIN: Tag = Tag {
    name: "unsupported_edition_admin",
    why: "the edition administration RPCs ForkStream and ListEditions are the distributed transport's: angzarr-embedded serves neither (EndEdition is Kernel::end_edition, served by angzarr-embedded-serve)",
};

/// A query is never answered with a snapshot. angzarr-embedded-serve
/// serves GetEvents and Subscribe through angzarr-reads' engine, whose
/// every book starts at sequence 0 or at the query's lower bound: it
/// offers no snapshot, so it never judges one by the snapshot rule
/// (rules version, state type) or by a temporal query's point. The rows
/// whose answer holds no snapshot are bound (`steps/queries.test.rs`).
const NO_QUERY_SNAPSHOT: Tag = Tag {
    name: "unsupported_query_snapshot",
    why: "the read engine (angzarr-reads) never answers a query with a snapshot: every book starts at sequence 0 or the query's lower bound, so no snapshot is offered, judged by the rules version or cut at a temporal point",
};

/// No correlation read is served. angzarr-coordinator-grpc's edge answers
/// GetCorrelatedEvents and a Subscribe naming a correlation
/// (`CorrelationFrom`) UNIMPLEMENTED, malformed or not: neither the query
/// nor the subscription of a correlation's streams exists to drive.
const NO_CORRELATION_READS: Tag = Tag {
    name: "unsupported_correlation_reads",
    why: "GetCorrelatedEvents and Subscribe's CorrelationFrom are answered UNIMPLEMENTED by angzarr-coordinator-grpc's edge, which angzarr-embedded-serve serves",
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

/// The embedded runtime takes a component's shape (its name, kind and
/// routing) only when it starts: its kernel routes by it for good. A
/// restarted child describing another component than its first child did
/// is refused (`ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT`, or
/// `ANGZARR_REASON_DESCRIPTOR_NO_KIND` for another kind), stopped, and the
/// component stays registered as the first child described it (C-1128,
/// angzarr-embedded-host's). A distributed coordinator takes a reconnected
/// business process's new description instead (decision 14.10).
const SHAPE_AT_START: Tag = Tag {
    name: "divergence_shape_at_start",
    why: "embedded takes a component's shape only at start (decision 14.157)",
};

/// The fold is business code's: angzarr-router's `Rebuilder` folds the
/// book the kernel assembles. The kernel's part, the book (its usable
/// snapshot, only the pages after it, its next_sequence), is bound:
/// C-0287 and C-0295 to C-0298 (`steps/state_building.test.rs`). No runner
/// runs these: angzarr-router-conformance runs the handler-contract tier
/// only, whose fold scenarios are its own (handling.feature's C-0688 and
/// C-0670's fold rows, counter_dispatch.feature's C-0698), and this tier's
/// business code is scripted, with no typed state to fold. Two would not
/// pass against the router as written: C-0293 asks
/// ANGZARR_REASON_PERSISTED_EVENT_CORRUPT for an event whose bytes do not
/// decode, where the handler-contract tier (C-0698) and the router answer
/// ANGZARR_REASON_FOLD_FAILED; and C-0294's missing required field has no
/// proto3 meaning.
const UNBOUND_FOLD: Tag = Tag {
    name: "unbound_router_fold",
    why: "the fold is business code's (angzarr-router's Rebuilder), and no runner runs these: the router's runs the handler-contract tier only, and this tier's scripted business code folds no typed state",
};

const UNBOUND: Tag = Tag {
    name: "unbound",
    why: "no step binding drives it yet",
};

/// Wire versioning (decision 14.113) is a persistent store's and the
/// spec's: angzarr-store-sqlite stamps a store with its package, tells a
/// legacy one by the shape of its rows and refuses one it cannot read
/// (`stamp`, `probe::detect_wire`, under its own tests), and the
/// frozen-package and breaking gates are angzarr-project's (`proto-frozen`,
/// `proto-breaking`). This runner runs the kernel over angzarr-ports'
/// MemoryStore, which keeps no rows to stamp or open, and no binding drives
/// a SQLite store or a proto gate.
const UNBOUND_WIRE_VERSIONING: Tag = Tag {
    name: "unbound_wire_versioning",
    why: "the stamp, legacy detection and refusals are angzarr-store-sqlite's and the frozen and breaking gates angzarr-project's; this runner's in-memory store keeps no rows to stamp, and no binding drives a SQLite store or a proto gate",
};

/// A process manager is handed one stored event per step: the kernel runs
/// one step per trigger (its instance read, its answer written with the
/// trigger's position), so a book of several events never reaches one.
/// Each event's own cause is bound by C-0559 and C-1079.
const DIVERGENCE_PM_ONE_EVENT: Tag = Tag {
    name: "divergence_pm_one_event_per_step",
    why: "the kernel hands a process manager one stored event per step, never a book of several; each event's own cause is bound (C-0559, C-1079)",
};

/// A process manager's step held for a transient cause: its instance's
/// stream not forked in the trigger's edition (decision 14.152). The
/// kernel refuses the step before business code and holds the position,
/// as it holds a fact's sender; the longer, transient bound at which the
/// trigger is dead-lettered and the position moves on is built with
/// policies on their own tasks (task gloomy-widget).
const UNBOUND_PM_TRANSIENT: Tag = Tag {
    name: "unbound_pm_transient",
    why: "the transient bound is built with policies on their own tasks (gloomy-widget): a process manager's step whose instance is not forked in the edition holds its position and is never dead-lettered yet",
};

/// A fact failing for a transient cause, retried within the longer bound,
/// then dead-lettered as `rejected_fact` (decisions 14.148 and 14.149):
/// the kernel parks a fact its destination's bug fails at the retry cap
/// (decision 14.147); the transient bound is built with policies on their
/// own tasks (task gloomy-widget).
const SLICE_7D_FACT_STALL: Tag = Tag {
    name: "unbound_fact_stall",
    why: "transient bound built with policies on their own tasks (gloomy-widget)",
};

/// A component's admission (decision 14.156): its bounded inbox, shedding
/// a call that finds it full (`ANGZARR_REASON_COMPONENT_BUSY`), its stop,
/// serving what it accepted and refusing what comes after
/// (`ANGZARR_REASON_COMPONENT_STOPPED`), a caller's deadline
/// (`ANGZARR_REASON_DEADLINE_PASSED`), and a step whose write has begun
/// completed though its caller is gone, are the local dispatcher's, slice
/// S2 of components on their own tasks (task gloomy-widget), which the
/// components are served through from S4 and S5. Until then a call is its
/// caller's own future, run in process: it has no inbox to fill, no stop
/// to find and no deadline, and nothing completes a write its caller
/// dropped. A call dropped before its write begins is bound (C-1124#2).
const UNBOUND_COMPONENT_TASKS: Tag = Tag {
    name: "unbound_component_tasks",
    why: "the inbox, the stop and the caller's deadline are the local dispatcher's (slice S2 of components on their own tasks, gloomy-widget), which components are served through from S4 and S5: until then a call is its caller's own future, with no inbox, no stop, no deadline, and nothing to complete a begun write its caller dropped",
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

/// A policy's rooted output (decision 14.150): the generated sender
/// derives its root from its field, which this business-blind tier never
/// runs.
const UNBOUND_ROOT_FIELD: Tag = Tag {
    name: "unbound_root_field",
    why: "R9: a generated policy derives a rooted output's root from its field (markup::Outputs::send over the generated Rooted, bound in angzarr-codegen as C-1100, and run end to end on generated code in angzarr-build-surface-app's roots tests); this business-blind tier scripts its policies' outputs on the wire, so no generated sender runs here",
};

/// Every tagged scenario, by ID or outline row, in the tier's file order.
const TAGGED: &[(&str, Tag)] = &[
    // answer_declarations.feature
    // component_admission.feature
    ("C-1119", UNBOUND_COMPONENT_TASKS),
    ("C-1120", UNBOUND_COMPONENT_TASKS),
    ("C-1121", UNBOUND_COMPONENT_TASKS),
    // The bus pulls a subscription only within its credit and sheds
    // nothing (angzarr-bus's contract, credit_bounds_what_is_in_flight); no
    // step holds a bus subscription full yet.
    ("C-1122", UNBOUND),
    ("C-1123", UNBOUND_COMPONENT_TASKS),
    ("C-1124#1", UNBOUND_COMPONENT_TASKS),
    ("C-1125", UNBOUND_COMPONENT_TASKS),
    // component_discovery.feature
    ("C-0561", UNBOUND_HOST),
    ("C-0562", UNBOUND_HOST),
    ("C-0563", UNBOUND_HOST),
    ("C-1127", SHAPE_AT_START),
    ("C-0564", UNBOUND_HOST),
    ("C-0687", UNBOUND_HOST),
    ("C-0836", UNBOUND_HOST),
    ("C-0566", UNBOUND_HOST),
    ("C-0567", UNBOUND_HOST),
    // catch_up.feature
    // concurrency.feature
    ("C-1009", IN_PROCESS_CHAIN),
    ("C-0460", UNBOUND),
    // dead_letter_queue.feature
    ("C-0996", IN_PROCESS_CHAIN),
    ("C-0738", IN_PROCESS_CHAIN),
    ("C-0744", IN_PROCESS_CHAIN),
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
    ("C-1051", SLICE_7D_FACT_STALL),
    ("C-1110", UNBOUND_PM_TRANSIENT),
    ("C-0628", NO_EDITION_ADMIN),
    ("C-0631", NO_EDITION_ADMIN),
    ("C-0812", NO_EDITION_ADMIN),
    ("C-0817#2", NO_CORRELATION_READS),
    ("C-0814", NO_EDITION_ADMIN),
    ("C-0636", NO_EDITION_ADMIN),
    ("C-0661", NO_EDITION_ADMIN),
    ("C-0662", NO_EDITION_ADMIN),
    ("C-1057", NO_EDITION_ADMIN),
    // edition_propagation.feature
    // fact_flow.feature
    // policy_addressing.feature
    // policy_facts.feature
    ("C-0977", SLICE_7D_FACT_STALL),
    ("C-1097", NO_DLQ_ADMIN),
    ("C-1098", SLICE_7D_FACT_STALL),
    ("C-1099", SLICE_7D_FACT_STALL),
    // policy_refusal.feature
    ("C-0616", NO_OUTBOX),
    // process_manager_delivery.feature
    ("C-1077", DIVERGENCE_PM_ONE_EVENT),
    // processed_state.feature
    // projector_delivery.feature
    ("C-0838", UNBOUND),
    ("C-0841", NO_CLOUDEVENTS),
    ("C-0842", NO_CLOUDEVENTS),
    // root_fields.feature
    ("C-1104", UNBOUND_ROOT_FIELD),
    ("C-1107", IN_PROCESS_CHAIN),
    // rules_version.feature
    ("C-0554#1", NO_QUERY_SNAPSHOT),
    ("C-0555#1", NO_QUERY_SNAPSHOT),
    ("C-0560#1", NO_QUERY_SNAPSHOT),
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
    ("C-0299", UNBOUND_FOLD),
    ("C-0300", UNBOUND_FOLD),
    ("C-0301", UNBOUND_FOLD),
    ("C-0302", UNBOUND_FOLD),
    // subscriptions.feature
    ("C-0827", NO_CORRELATION_READS),
    ("C-0828", NO_CORRELATION_READS),
    ("C-0829", NO_CORRELATION_READS),
    ("C-0830#4", NO_CORRELATION_READS),
    ("C-0830#5", NO_CORRELATION_READS),
    ("C-0830#6", NO_CORRELATION_READS),
    ("C-0830#7", NO_CORRELATION_READS),
    ("C-0830#8", NO_CORRELATION_READS),
    ("C-0831#2", NO_CORRELATION_READS),
    // sync_modes.feature
    ("C-0425", IN_PROCESS_CHAIN),
    ("C-0427", IN_PROCESS_CHAIN),
    ("C-0429", IN_PROCESS_CHAIN),
    // temporal_query.feature
    ("C-0402", NO_QUERY_SNAPSHOT),
    ("C-0404", NO_QUERY_SNAPSHOT),
    ("C-0405", NO_QUERY_SNAPSHOT),
    // upcasting.feature
    ("C-0586", UNBOUND),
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

/// What the run left out, by tag, with how each tag's scenarios ended when
/// run on their own (`ended`), and how many it ran: `unrun` names the bound
/// scenarios this build does not run.
pub(crate) fn listing(features: &str, ended: &[Ended], unrun: &[&str]) -> String {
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
    let unrun = match unrun {
        [] => String::new(),
        _ => format!(
            " ({} not run in this build: {})",
            unrun.len(),
            unrun.join(" ")
        ),
    };
    let mut out = format!(
        "coordinator-contract: {} scenarios (outline rows counted), {} bound{unrun}, {} tagged\n",
        all.len(),
        all.len() - tagged,
        tagged
    );
    for (name, (tag, keys)) in by_tag {
        let of_tag: Vec<&Ended> = ended.iter().filter(|(_, t, _)| t.name == name).collect();
        out += &format!(
            "  @{name} ({}): {}\n    {}\n    {}\n",
            keys.len(),
            tag.why,
            keys.join(" "),
            ran(&of_tag)
        );
    }
    out
}

/// How a scenario ended when it was run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Ending {
    /// Every step passed.
    Passed,
    /// A step matched no binding.
    Unbound,
    /// A bound step failed.
    Failed,
}

impl Ending {
    /// How the scenario `finished` ended.
    pub(crate) fn of(finished: &ScenarioFinished) -> Ending {
        match finished {
            ScenarioFinished::StepPassed => Ending::Passed,
            ScenarioFinished::StepSkipped => Ending::Unbound,
            ScenarioFinished::StepFailed(..) | ScenarioFinished::BeforeHookFailed(_) => {
                Ending::Failed
            }
        }
    }
}

/// A tagged scenario, run: its key, its tag and how it ended.
pub(crate) type Ended = (String, Tag, Ending);

/// The tags that no longer hold, each as the run names it: every tagged
/// scenario that passed, whatever its kind (the module's header says what
/// each kind promises: none promises a pass).
pub(crate) fn stale(ended: &[Ended]) -> Vec<String> {
    (ended.iter())
        .filter(|(_, _, ending)| *ending == Ending::Passed)
        .map(|(key, tag, _)| {
            format!(
                "{key} passes, so its tag @{} no longer holds: bind it (take its row out of tags::TAGGED)",
                tag.name
            )
        })
        .collect()
}

/// How the tagged scenarios of `ended` ended, counted.
fn ran(ended: &[&Ended]) -> String {
    let count = |wanted: Ending| ended.iter().filter(|(_, _, e)| *e == wanted).count();
    format!(
        "ran: {} at a step no binding matches, {} at a failing step, {} passed",
        count(Ending::Unbound),
        count(Ending::Failed),
        count(Ending::Passed),
    )
}

/// A tagged scenario that passes is named, with the tag to remove: a tag
/// whose scenario passes hides nothing, and left in place it keeps the
/// scenario out of the run that would catch it failing again. One that
/// fails, at a step no binding matches or at a bound step, is not named.
#[test]
fn a_tagged_scenario_that_passes_is_named() {
    let ended = [
        ("C-0001".to_string(), UNBOUND, Ending::Passed),
        ("C-0002".to_string(), UNBOUND, Ending::Unbound),
        ("C-0003#2".to_string(), IN_PROCESS_CHAIN, Ending::Failed),
        ("C-0004#1".to_string(), IN_PROCESS_CHAIN, Ending::Passed),
    ];
    assert_eq!(
        stale(&ended),
        [
            "C-0001 passes, so its tag @unbound no longer holds: bind it (take its row out of tags::TAGGED)",
            "C-0004#1 passes, so its tag @divergence_in_process_chain no longer holds: bind it (take its row out of tags::TAGGED)",
        ]
    );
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
