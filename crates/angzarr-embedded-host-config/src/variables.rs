//! The settings of the host config from environment variables: each key of
//! angzarr.yaml has one, whose name [`angzarr_yaml::variables`] makes of the key, and
//! which goes before the file. This crate is handed the variables and reads no
//! environment.

use std::collections::BTreeMap;
use std::ffi::OsString;

use angzarr_yaml::variables::{part, Settings, Taken, VariableError};
use angzarr_yaml::versioned::{LoadError, LoadProblem};
use angzarr_yaml::Value;
use coded_diagnostic::Report;

use crate::{loader, ComponentKindConfig, HostConfig, IN_PROCESS_LANGUAGE, KEY, KIND};

/// What the variables of angzarr's settings begin with, before a `_`.
pub const PREFIX: &str = "ANGZARR";

/// The variables of angzarr's that are no setting of the file, or begin so: each is read
/// by a program of its own, so it is no slip that a host config does not know it.
const KNOWN: [&str; 3] = ["ANGZARR_LOG", "ANGZARR_SOCKET", "ANGZARR_COORDINATOR_"];

/// The components that the application's program holds itself.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InProgram {
    /// Each one's name and kind: what the `component` entries are where the file lists
    /// none.
    pub components: Vec<(String, ComponentKindConfig)>,
    /// The application's aggregates, by name: what `store.snapshots.aggregate` may have. A
    /// component need not have its aggregate's name. `None` while they are not known: a
    /// variable of any is taken then, and it is known whether it is one's once the
    /// config is read again with them.
    pub aggregates: Option<Vec<String>>,
}

/// A host config that cannot be read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unread {
    /// The file is what is wrong.
    File(LoadError),
    /// A variable is.
    Variable(VariableError),
}

/// Every setting of the host config, and the name of its variable.
///
/// # Panics
///
/// Where the schema has a setting that no variable can name, or two that would share one:
/// a slip in this crate, which its tests find.
pub fn settings() -> Settings {
    Settings::of::<HostConfig>(PREFIX).expect("each setting has a variable of its own")
}

impl HostConfig {
    /// Whether `text` has a `component` entry, or cannot be read.
    pub fn lists_components(text: &str) -> bool {
        loader()
            .load(None, text)
            .map_or(true, |document| listed(&document))
    }

    /// [`HostConfig::from_yaml`], with `variables` before the file: what a variable says
    /// is held to the schema as what the file says is. Where there is no file, `text` is
    /// empty. Where the file lists no component, the `component` entries are those that
    /// are `here`, so a program in Rust alone needs no list, and each has its variables.
    pub fn from_yaml_and(
        text: &str,
        source: &str,
        variables: &BTreeMap<OsString, OsString>,
        here: &InProgram,
    ) -> Result<(HostConfig, Taken), Unread> {
        let mut document = loader().load(Some(source), text).map_err(Unread::File)?;
        document.remove(KEY);
        if !listed(&document) && !here.components.is_empty() {
            *document.entry("component") = Value::Seq(here.entries());
        }
        let aggregates = match &here.aggregates {
            Some(known) => known.clone(),
            None => aggregates(&document, variables),
        };
        let taken = settings()
            .over(&mut document, variables, &aggregates)
            .map_err(Unread::Variable)?;
        match angzarr_yaml::from_value(&document) {
            Ok(config) => Ok((config, taken)),
            Err(error) => Err(match taken.refused(&error) {
                Some(refused) => Unread::Variable(refused),
                None => Unread::File(LoadError {
                    kind: KIND.to_string(),
                    source: Some(source.to_string()),
                    problem: LoadProblem::Decode(Report::of(&error)),
                }),
            }),
        }
    }
}

/// Whether `document` has a `component` entry.
fn listed(document: &Value) -> bool {
    let entries = document.get("component").and_then(Value::as_seq);
    entries.is_some_and(|entries| !entries.is_empty())
}

/// The key of one aggregate's setting, `<name>` in place of its name.
const OF_AGGREGATE: &str = "store.snapshots.aggregate.<name>.every";

/// The variables that do nothing for the application whose program and aggregates are
/// `here`: those that name no setting ([`Taken::unknown`]) and are none of angzarr's others
/// either, a slip or a platform's own; and those of an aggregate that is not there.
pub fn strange(taken: &Taken, here: &InProgram) -> Vec<String> {
    let known = |variable: &str| match KNOWN.iter().find(|known| variable.starts_with(*known)) {
        Some(known) => known.ends_with('_') || known.len() == variable.len(),
        None => false,
    };
    let nobodys = |key: &str| {
        let aggregates = here.aggregates.as_ref();
        let of = between(OF_AGGREGATE, "<name>", key);
        of.is_some_and(|of| aggregates.is_some_and(|all| !all.iter().any(|one| one == of)))
    };
    let unknown = taken.unknown().iter();
    let unknown = unknown.filter(|variable| !known(variable)).cloned();
    let given = taken.set().filter(|given| nobodys(&given.key));
    unknown
        .chain(given.map(|given| given.variable.clone()))
        .collect()
}

impl InProgram {
    /// Its components as the file would list them.
    fn entries(&self) -> Vec<Value> {
        let entry = |(name, kind): &(String, ComponentKindConfig)| {
            let keys = [
                ("name", name.as_str()),
                ("kind", kind.as_str()),
                ("language", IN_PROCESS_LANGUAGE),
            ];
            Value::Map(
                keys.map(|(key, value)| (key.to_string(), Value::scalar(value)))
                    .into(),
            )
        };
        self.components.iter().map(entry).collect()
    }
}

/// What `text` has where `pattern` has `hole`, if it is otherwise the same.
fn between<'a>(pattern: &str, hole: &str, text: &'a str) -> Option<&'a str> {
    let (before, after) = pattern.split_once(hole)?;
    text.strip_prefix(before)?.strip_suffix(after)
}

/// Aggregates that `variables` would be of, by a name that each could have. One that
/// `document` has there is left out: that is its name.
fn aggregates(document: &Value, variables: &BTreeMap<OsString, OsString>) -> Vec<String> {
    let listed = settings().listed().into_iter();
    let mut named = listed.filter(|setting| setting.key == OF_AGGREGATE);
    let Some(setting) = named.next() else {
        return Vec::new();
    };
    let has = document.get("store").and_then(|at| at.get("snapshots"));
    let has = has.and_then(|at| at.get("aggregate")?.as_map());
    let has = has.unwrap_or_default();
    let has: Vec<String> = has.iter().map(|(name, _)| part(name)).collect();
    let of = |variable: &OsString| {
        let name = between(&setting.variable, "<NAME>", variable.to_str()?)?;
        let new = !name.is_empty() && !has.iter().any(|one| one == name);
        new.then(|| name.to_ascii_lowercase())
    };
    variables.keys().filter_map(of).collect()
}

#[cfg(test)]
#[path = "variables.test.rs"]
mod tests;
