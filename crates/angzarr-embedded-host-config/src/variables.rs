//! The settings of the host config from environment variables: each key of
//! angzarr.yaml has one, whose name [`angzarr_yaml::variables`] makes of the key, and
//! which goes before the file. This crate is handed the variables and reads no
//! environment.

use std::collections::BTreeMap;
use std::ffi::OsString;

use angzarr_yaml::variables::{Settings, Taken, VariableError};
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
    /// Its aggregates, by name: what `store.snapshots.aggregate` may have besides those
    /// that the file has there.
    pub aggregates: Vec<String>,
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
        let aggregates = aggregates(&document).chain(here.aggregates.iter().cloned());
        let aggregates: Vec<String> = aggregates.collect();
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

/// Of the variables that name no setting ([`Taken::unknown`]), those that are none of
/// angzarr's others either: a slip, or a platform's own.
pub fn strange(taken: &Taken) -> Vec<String> {
    let known = |variable: &str| match KNOWN.iter().find(|known| variable.starts_with(*known)) {
        Some(known) => known.ends_with('_') || known.len() == variable.len(),
        None => false,
    };
    let unknown = taken.unknown().iter();
    unknown
        .filter(|variable| !known(variable))
        .cloned()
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

/// The aggregates that `document`'s `component` entries list, by the component's name.
fn aggregates(document: &Value) -> impl Iterator<Item = String> + '_ {
    let entries = document.get("component").and_then(Value::as_seq);
    let named = |entry: &Value| {
        let kind = entry.get("kind")?.as_str()?;
        let aggregate = kind == ComponentKindConfig::Aggregate.as_str();
        aggregate.then(|| entry.get("name")?.as_str().map(str::to_string))?
    };
    entries.unwrap_or_default().iter().filter_map(named)
}

#[cfg(test)]
#[path = "variables.test.rs"]
mod tests;
