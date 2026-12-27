//! The dependency model rules are checked against: every module of every
//! workspace target, and every edge from a module to what it references.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

/// Whether an edge is library code or test-only code (`#[cfg(test)]` items
/// and modules, `tests/`, benches, examples, dev-dependencies).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Scope {
    Lib,
    Test,
}

/// A reference from module `from` to `to`.
///
/// `to` is a workspace module path (`angzarr_router::error`) or an external
/// path as written (`std::ffi::c_void`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Edge {
    pub from: String,
    pub to: String,
    pub scope: Scope,
    pub file: PathBuf,
    pub line: usize,
    /// The reference as written in the source (or the manifest entry).
    pub via: String,
}

/// An item a declaration check reads ([`crate::declared`]): its name as
/// the check reports it, the module declaring it, and where.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Declared {
    pub name: String,
    pub module: String,
    pub file: PathBuf,
    pub line: usize,
}

impl Declared {
    /// The library name of the crate declaring it: its module's first
    /// segment.
    pub fn crate_name(&self) -> &str {
        self.module.split("::").next().unwrap_or_default()
    }
}

#[derive(Debug, Default)]
pub struct Model {
    /// Module path → the file that declares its items.
    pub modules: BTreeMap<String, PathBuf>,
    /// Library names of the workspace's crates.
    pub workspace_crates: BTreeSet<String>,
    pub edges: Vec<Edge>,
    /// Every `pub trait` of library (not test-only) code.
    pub pub_traits: Vec<Declared>,
    /// Every `#[cfg(test)]` field of a struct of library code, named
    /// `Struct.field` (`Struct.0` for a tuple struct's).
    pub cfg_test_fields: Vec<Declared>,
}

impl Model {
    /// True iff `target` lies inside the workspace: a module of a workspace
    /// crate.
    pub fn is_internal(&self, target: &str) -> bool {
        let head = target.split("::").next().unwrap_or_default();
        self.workspace_crates.contains(head)
    }
}

#[cfg(test)]
#[path = "model.test.rs"]
mod model_tests;
