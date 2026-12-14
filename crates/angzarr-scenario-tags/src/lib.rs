//! Test-only: the tags on the scenarios a spec tier's runner does not run,
//! each naming why, and the checks that keep them true. A runner (the
//! codegen tier's in angzarr-codegen, the coordinator-contract tier's in
//! angzarr-embedded-conformance) holds its tier's tags in a [`Tier`] and
//! takes this crate as a dev-dependency.
//!
//! A tag is of a kind, its name's prefix, and the tier says which kinds it
//! takes ([`Tier::kinds`]): `divergence_*` (the runtime does otherwise,
//! deliberately; the why is its reason), `unsupported_*` (it has no surface
//! of the kind), `unbound*` (it may well satisfy it, but no step binding
//! drives it yet), `pending_*` (a shape the runtime does not take yet).
//!
//! No kind promises a pass. The tagged scenarios run on their own after the
//! rest, and one that passes fails the run ([`stale`]), naming its tag,
//! which no longer holds: bind its scenario, or, if the runtime does not
//! meet it, make the binding that let it pass assert what its line says.
//!
//! A tag names a scenario by its ID (`C-0517`) or one row of an outline's
//! examples, counted from 1 across its tables (`C-0517#2`).
//!
//! Everything here answers a test, so a broken tier (a feature that does not
//! parse, a scenario with no ID, a tag naming no scenario) panics, naming
//! what is wrong: there is no error type.
//!
//! The tier's `.feature` files are read through the host's
//! [`file_system::Fs`], from the directory the runner names, and parsed by
//! cucumber's gherkin from their text.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cucumber::event::ScenarioFinished;
use cucumber::feature::Ext as _;
use cucumber::gherkin::{Feature, GherkinEnv, Scenario};
use file_system::Fs;

/// Why a scenario is not run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tag {
    /// The tag: its kind's prefix and the reason (`divergence_no_outbox`).
    pub name: &'static str,
    /// Why, in a line.
    pub why: &'static str,
}

/// A tier's tags: what its runner leaves out, and the kinds a tag of it
/// may be.
#[derive(Clone, Copy, Debug)]
pub struct Tier {
    /// The tier's name, heading its listing (`codegen`).
    pub name: &'static str,
    /// The prefixes a tag's name may start with.
    pub kinds: &'static [&'static str],
    /// Every tagged scenario, by ID or outline row, in the tier's file order.
    pub tagged: &'static [(&'static str, Tag)],
}

/// The scenario's ID, its one `@C-NNNN` tag.
pub fn id(scenario: &Scenario) -> Option<&str> {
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
pub fn values(scenario: &Scenario) -> BTreeMap<String, String> {
    row(scenario).map(|row| row.values).unwrap_or_default()
}

/// The scenario's key: its ID, then, for an outline's row, `#` and the row
/// counted from 1 across its examples' tables.
pub fn key(scenario: &Scenario) -> Option<String> {
    let id = id(scenario)?;
    Some(match row(scenario) {
        Some(row) => format!("{id}#{}", row.number),
        None => id.to_string(),
    })
}

/// Every scenario of the tier in `features`, read through `fs`, its
/// outlines expanded, in file order.
fn scenarios(fs: &dyn Fs, features: &Path) -> Vec<Scenario> {
    let mut paths: Vec<PathBuf> = fs
        .read_dir(features)
        .unwrap_or_else(|e| panic!("the tier {}: {e}", features.display()))
        .into_iter()
        .map(|entry| features.join(entry.name))
        .filter(|path| path.extension().is_some_and(|e| e == "feature"))
        .collect();
    paths.sort();
    paths
        .iter()
        .map(|path| {
            let text = fs
                .read_to_string(path)
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            let feature = Feature::parse(text, GherkinEnv::default())
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            feature
                .expand_examples()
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

impl Tier {
    /// The tag on `scenario`, by its row's key, else its ID.
    pub fn of(&self, scenario: &Scenario) -> Option<Tag> {
        let key = key(scenario)?;
        let id = id(scenario)?;
        let tagged = |wanted: &str| {
            self.tagged
                .iter()
                .find(|(k, _)| *k == wanted)
                .map(|(_, tag)| *tag)
        };
        tagged(&key).or_else(|| tagged(id))
    }

    /// What the run left out, by tag, with how each tag's scenarios ended
    /// when run on their own (`ended`), and how many it ran: `unrun` names
    /// the bound scenarios this build does not run. The tier is read from
    /// `features` through `fs`.
    pub fn listing(&self, fs: &dyn Fs, features: &Path, ended: &[Ended], unrun: &[&str]) -> String {
        let all = scenarios(fs, features);
        let mut by_tag: BTreeMap<&str, (Tag, Vec<String>)> = BTreeMap::new();
        for scenario in &all {
            if let Some(tag) = self.of(scenario) {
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
            "{}: {} scenarios (outline rows counted), {} bound{unrun}, {} tagged\n",
            self.name,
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

    /// Every scenario of the tier in `features`, read through `fs`, carries
    /// one ID.
    pub fn check_ids(&self, fs: &dyn Fs, features: &Path) {
        for scenario in scenarios(fs, features) {
            assert!(
                id(&scenario).is_some(),
                "{}: {:?}",
                scenario.name,
                scenario.tags
            );
        }
    }

    /// Every tag names a scenario, or one of its rows, of the tier in
    /// `features`, read through `fs`, once.
    pub fn check_names(&self, fs: &dyn Fs, features: &Path) {
        let all = scenarios(fs, features);
        let keys: Vec<String> = all.iter().filter_map(key).collect();
        let ids: Vec<&str> = all.iter().filter_map(id).collect();
        for (n, (wanted, _)) in self.tagged.iter().enumerate() {
            assert!(
                ids.contains(wanted) || keys.iter().any(|k| k == wanted),
                "{wanted} is no scenario of the tier"
            );
            assert!(
                !self.tagged[..n].iter().any(|(k, _)| k == wanted),
                "{wanted} is tagged twice"
            );
        }
    }

    /// Every tag is of one of the tier's kinds.
    pub fn check_kinds(&self) {
        for (key, tag) in self.tagged {
            assert!(
                self.kinds.iter().any(|kind| tag.name.starts_with(kind)),
                "{key}: {}",
                tag.name
            );
        }
    }
}

/// How a scenario ended when it was run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    /// Every step passed.
    Passed,
    /// A step matched no binding.
    Unbound,
    /// A bound step failed.
    Failed,
}

impl Ending {
    /// How the scenario `finished` ended.
    pub fn of(finished: &ScenarioFinished) -> Ending {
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
pub type Ended = (String, Tag, Ending);

/// The tags that no longer hold, each as the run names it: every tagged
/// scenario that passed, whatever its kind (the crate's header says what
/// each kind promises: none promises a pass).
pub fn stale(ended: &[Ended]) -> Vec<String> {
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

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
