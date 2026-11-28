//! The YAML form of the suite's migration registry (rust-support's
//! `migrate` and `migrate-files`): this crate's reader as a
//! [`migrate_files::Loader`], so a YAML document is loaded as the typed
//! object of the version it is stamped with and carried up by the registry,
//! in memory, like a JSON or TOML one.
//!
//! - [`Yaml::probe`](Loader::probe) reads the root stamp through [`parse`]. A
//!   YAML scalar is text and nothing else (the subset has no coercion), so
//!   the stamp is [`Found::Text`] and the layout reads its digits; an empty,
//!   comment-only or null document is an empty mapping, with no stamp, as
//!   [`crate::versioned`] reads it.
//! - [`Yaml::read`](Loader::read) decodes the tree strictly into the
//!   version's type through [`from_value`]: an unknown key, a missing one or
//!   a scalar the type does not take is refused, as everywhere in this crate.
//! - **Read-only.** There is no [`Writer`](migrate_files::Writer): this crate
//!   writes a [`Value`] tree ([`crate::write`]) but has no serde serializer
//!   to render a typed object, so a YAML document migrates in memory and can
//!   not be written back by the registry's `write_back` (the mistake does not
//!   compile). A tool that upgrades a YAML file keeps
//!   [`crate::versioned::Loader::upgrade`], which works on the tree.
//!
//! [`crate::versioned`] stays as it was: its steps edit an untyped tree, this
//! form's are typed `TryFrom`s between the versions' objects, and a kind
//! chooses one.

use std::any::Any;

use migrate_files::{FilesError, Found, Loader};
use serde::de::DeserializeOwned;

use crate::{from_value, parse, Value};

/// YAML, as a form of the registry.
#[derive(Clone, Copy, Debug, Default)]
pub struct Yaml;

fn parse_error(text: impl std::fmt::Display) -> FilesError {
    FilesError::Parse {
        format: "yaml".to_string(),
        ext_err_txt: text.to_string(),
    }
}

impl Loader for Yaml {
    fn name(&self) -> &'static str {
        "yaml"
    }

    fn probe(&self, text: &str, key: &str) -> Result<Found, FilesError> {
        let doc = parse(text).map_err(parse_error)?;
        Ok(match doc {
            Value::Null => Found::Absent,
            Value::Map(_) => match doc.get(key) {
                None => Found::Absent,
                Some(Value::Scalar(s)) => Found::Text(s.clone()),
                Some(Value::Null) => Found::Other("null"),
                Some(Value::Seq(_)) => Found::Other("list"),
                Some(Value::Map(_)) => Found::Other("mapping"),
            },
            Value::Scalar(_) | Value::Seq(_) => Found::NotAMapping,
        })
    }

    fn read<T: DeserializeOwned + Any>(&self, text: &str) -> Result<T, FilesError> {
        let doc = match parse(text).map_err(parse_error)? {
            Value::Null => Value::Map(Vec::new()),
            doc => doc,
        };
        from_value::<T>(&doc).map_err(parse_error)
    }
}

#[cfg(test)]
#[path = "form.test.rs"]
mod tests;
