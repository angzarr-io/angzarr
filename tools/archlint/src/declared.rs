//! The declaration checks, outside `archlint.toml`'s rules and run only
//! when asked (`--duplicate-traits`, `--cfg-test-fields`): what a module
//! declares rather than what it references.
//!
//! - A `pub trait` whose name more than one crate declares: a host-given
//!   capability has one trait, in angzarr-ports or rust-support, and a
//!   crate never declares its own ([`duplicate_traits`]).
//! - A `#[cfg(test)]` field of a struct of library code: a test seam is a
//!   production port the test implements, never a field only a test build
//!   has ([`Model::cfg_test_fields`]).

use std::collections::BTreeMap;
use std::path::Path;

use syn::spanned::Spanned;
use syn::{Fields, Item, Visibility};

use crate::model::{Declared, Model};
use crate::scan::is_cfg_test;

/// The `pub trait`s and the `#[cfg(test)]` struct fields `item` declares
/// in `module`, read from `file`.
pub fn of(item: &Item, module: &str, file: &Path) -> (Vec<Declared>, Vec<Declared>) {
    let at = |name: String, line: usize| Declared {
        name,
        module: module.to_string(),
        file: file.to_path_buf(),
        line,
    };
    match item {
        Item::Trait(t) if matches!(t.vis, Visibility::Public(_)) => (
            vec![at(t.ident.to_string(), t.ident.span().start().line)],
            Vec::new(),
        ),
        Item::Struct(s) => {
            let fields = test_fields(&s.fields)
                .map(|(name, line)| at(format!("{}.{name}", s.ident), line))
                .collect();
            (Vec::new(), fields)
        }
        _ => (Vec::new(), Vec::new()),
    }
}

/// Each `#[cfg(test)]` field of `fields`: its name (its index in a tuple
/// struct) and line.
fn test_fields(fields: &Fields) -> impl Iterator<Item = (String, usize)> + '_ {
    (fields.iter().enumerate())
        .filter(|(_, field)| is_cfg_test(&field.attrs))
        .map(|(index, field)| match &field.ident {
            Some(ident) => (ident.to_string(), ident.span().start().line),
            None => (index.to_string(), field.ty.span().start().line),
        })
}

/// Each `pub trait` name more than one crate declares, with every
/// declaration of it, by name.
pub fn duplicate_traits(model: &Model) -> BTreeMap<&str, Vec<&Declared>> {
    let mut by_name: BTreeMap<&str, Vec<&Declared>> = BTreeMap::new();
    for declared in &model.pub_traits {
        by_name.entry(&declared.name).or_default().push(declared);
    }
    by_name.retain(|_, declared| {
        let first = declared[0].crate_name();
        declared.iter().any(|d| d.crate_name() != first)
    });
    by_name
}

#[cfg(test)]
#[path = "declared.test.rs"]
mod declared_tests;
