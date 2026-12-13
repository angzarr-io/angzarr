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
//! A tag names a scenario by its ID (`C-0517`) or one row of an outline's
//! examples, counted from 1 across its tables (`C-0517#2`).

use std::collections::BTreeMap;

use cucumber::feature::Ext as _;
use cucumber::gherkin::{Feature, GherkinEnv, Scenario};

/// Why a scenario is not run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tag {
    pub name: &'static str,
    pub why: &'static str,
}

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
/// tests/refusals.rs.
const PENDING_CLIENT_ANSWER: Tag = Tag {
    name: "pending_client_answer",
    why: "the generator emits no client surface (no generated code sends a command or reads its answer); the handler's per-command refusal choice is generated",
};

/// A refusal the tier names by its spec key (decision 14.157): the
/// generator answers its crate's own code for it until its errors move to
/// the keys.
const UNBOUND_REASON_KEY: Tag = Tag {
    name: "unbound_reason_key",
    why: "the refusal's spec key (decision 14.157): the generator still answers its crate's code",
};

/// Every tagged scenario, by ID or outline row, in the tier's file order.
const TAGGED: &[(&str, Tag)] = &[
    // component_options.feature
    ("C-1037", UNBOUND_REASON_KEY),
    ("C-0855", UNBOUND_REASON_KEY),
    ("C-0857", UNBOUND_REASON_KEY),
    ("C-0582", UNBOUND_REASON_KEY),
    ("C-0859", UNBOUND_REASON_KEY),
    ("C-1039", UNBOUND_REASON_KEY),
    ("C-1040", UNBOUND_REASON_KEY),
    ("C-1041", UNBOUND_REASON_KEY),
    ("C-1111", UNBOUND_REASON_KEY),
    ("C-0879", UNBOUND_REASON_KEY),
    ("C-1043", UNBOUND_REASON_KEY),
    ("C-1047", PENDING_CLIENT_ANSWER),
    ("C-1049", UNBOUND_REASON_KEY),
    ("C-1070", UNBOUND_REASON_KEY),
    ("C-1050", UNBOUND_REASON_KEY),
    ("C-0626", UNBOUND_REASON_KEY),
    ("C-0627", UNBOUND_REASON_KEY),
    ("C-0865", UNBOUND_REASON_KEY),
    ("C-0876", UNBOUND_BUILT),
    ("C-0877", UNBOUND_HANDWRITTEN),
    ("C-1102", UNBOUND_REASON_KEY),
    // descriptor.feature
    ("C-0565", UNBOUND_BUILT),
];

/// The scenario's ID, its one `@C-NNNN` tag.
pub fn id(scenario: &Scenario) -> Option<&str> {
    let mut ids = scenario
        .tags
        .iter()
        .filter(|t| t.starts_with("C-"))
        .map(String::as_str);
    let id = ids.next();
    match ids.next() {
        None => id,
        Some(_) => None,
    }
}

/// The number, from 1 across its examples' tables, of the outline row
/// `scenario` was expanded from, if it was.
fn row(scenario: &Scenario) -> Option<usize> {
    let mut first = 1;
    for examples in &scenario.examples {
        let rows = examples
            .table
            .as_ref()
            .map_or(0, |t| t.rows.len().saturating_sub(1));
        // An expanded row sits at its table's line plus its index plus two.
        let offset = scenario
            .position
            .line
            .checked_sub(examples.position.line + 2);
        if let Some(index) = offset.filter(|i| *i < rows) {
            return Some(first + index);
        }
        first += rows;
    }
    None
}

/// The scenario's key: its ID, then `#` and its row for an outline's row.
pub fn key(scenario: &Scenario) -> Option<String> {
    let id = id(scenario)?;
    Some(match row(scenario) {
        Some(row) => format!("{id}#{row}"),
        None => id.to_string(),
    })
}

/// The tag on `scenario`, by its row's key, else its ID.
pub fn of(scenario: &Scenario) -> Option<Tag> {
    let (key, id) = (key(scenario)?, id(scenario)?);
    let tagged = |wanted: &str| TAGGED.iter().find(|(k, _)| *k == wanted).map(|(_, t)| *t);
    tagged(&key).or_else(|| tagged(id))
}

/// Every scenario of the tier, its outlines expanded, in file order.
fn scenarios(features: &str) -> Vec<Scenario> {
    let mut paths: Vec<_> = std::fs::read_dir(features)
        .expect("the tier")
        .map(|entry| entry.expect("a directory entry").path())
        .filter(|path| path.extension().is_some_and(|e| e == "feature"))
        .collect();
    paths.sort();
    let parsed = paths.iter().map(|path| {
        let feature = Feature::parse_path(path, GherkinEnv::default())
            .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        feature
            .expand_examples()
            .unwrap_or_else(|e| panic!("{}: {e}", path.display()))
    });
    parsed
        .flat_map(|f| {
            f.scenarios
                .into_iter()
                .chain(f.rules.into_iter().flat_map(|r| r.scenarios))
        })
        .collect()
}

/// What the run left out, by tag, and how many it ran.
pub fn listing(features: &str) -> String {
    let all = scenarios(features);
    let mut by_tag: BTreeMap<&str, (Tag, Vec<String>)> = BTreeMap::new();
    for scenario in &all {
        if let Some(tag) = of(scenario) {
            let entry = by_tag.entry(tag.name).or_insert((tag, Vec::new()));
            entry.1.push(key(scenario).unwrap_or_default());
        }
    }
    let tagged: usize = by_tag.values().map(|(_, keys)| keys.len()).sum();
    let mut out = format!(
        "codegen: {} scenarios (outline rows counted), {} bound, {} tagged\n",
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

/// Every scenario carries one ID; every tag names a scenario, or one of
/// its rows, once, and is of a kind.
pub fn check(features: &str) {
    let all = scenarios(features);
    for scenario in &all {
        assert!(
            id(scenario).is_some(),
            "{}: {:?}",
            scenario.name,
            scenario.tags
        );
    }
    let keys: Vec<String> = all.iter().filter_map(key).collect();
    let ids: Vec<&str> = all.iter().filter_map(id).collect();
    for (n, (wanted, tag)) in TAGGED.iter().enumerate() {
        assert!(
            ids.contains(wanted) || keys.iter().any(|k| k == wanted),
            "{wanted} is no scenario"
        );
        assert!(
            !TAGGED[..n].iter().any(|(k, _)| k == wanted),
            "{wanted} is tagged twice"
        );
        let kinds = ["divergence_", "unsupported_", "unbound", "pending_"];
        assert!(
            kinds.iter().any(|kind| tag.name.starts_with(kind)),
            "{wanted}: {}",
            tag.name
        );
    }
}
