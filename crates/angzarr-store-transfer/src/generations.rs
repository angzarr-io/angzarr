//! The file's versions and the steps between them (the project's rule,
//! "Persisted formats carry their own version"). A file says its version
//! once, in its header ([`version_of`]); each version this build reads
//! keeps the code that parsed it, frozen ([`v1`] to [`v8`]), and a
//! tidemark [`Registry`] steps a file from its version to the next, in
//! memory, up to [`SCHEMA_VERSION`](crate::SCHEMA_VERSION) ([`registry`]).
//! Reading never writes: storing an older file at the current version is
//! [`upgrade`](crate::upgrade), an act of its own.
//!
//! A version spells the framework's fields alone. Every `Any` (a business
//! event, a state, a refusal) is an opaque JSON value no step looks into,
//! but for a purge's tombstone, the framework's own event, whose type
//! moved into the spec ([`v3`]'s step). JSON names fields, so a field
//! renumbered keeps its name and needs no step; a renamed or reshaped one
//! does.
//!
//! | `schema_version` | Header written as | By |
//! |---|---|---|
//! | 1 | `"generation": "20261019"` | angzarr `82f01b8` and before (spec `153e6aa`) |
//! | 2 | `"generation": "20261209"` | angzarr `7741044` (spec `d80461b`) |
//! | 3 | `"generation": "20261210"`, then `"schema_version": 3` | angzarr `39fea79` on (spec `cd71fc5`) |
//! | 4 | `"schema_version": 4` | angzarr with the runtime store on (spec `3193e2c`): a `suspension` record (decision 14.165) |
//! | 5 | `"schema_version": 5` | angzarr with dead letter ids (spec `398c4d1`): a dead letter's id and replays |
//! | 6 | `"schema_version": 6` | angzarr with park marks (spec `8789d49`): the stream a letter parks, a replay's warnings, preview and hold |
//! | 7 | `"schema_version": 7` | angzarr with reactors' states (spec `5b0d35d`): a `reactorState` record, counted by the end |
//! | 8 | `"schema_version": 8` | angzarr with what a handler waits on (spec `5b0d35d`): a position's `waiting` and `target`, a suspension's `edition` |
//!
//! A version 3 file written before the spec held the tombstone (angzarr
//! `39fea79` to `d6b1439`) names angzarr-ports' `StreamClosed`; it is read
//! as naming the spec's ([`v3`]), the one framework type that moved.

use std::fmt;

use coded_diagnostic::{code, Arg, Diagnostic};
use serde_json::{Map, Value};
use tidemark::{MigrateError, Registry, Version};

pub use crate::record::{At, Count};

pub mod v1;
pub mod v2;
pub mod v3;
pub mod v4;
pub mod v5;
pub mod v6;
pub mod v7;
pub mod v8;

/// The header's key for the file's version.
pub const VERSION_KEY: &str = "schema_version";

/// The key the versions before `schema_version` were told by.
pub const GENERATION_KEY: &str = "generation";

/// The generations a header named before it carried `schema_version`, and
/// the version each is. An unknown date is no version: `DIGITS` would read
/// a date as a version, and break the chain.
const GENERATIONS: [(&str, Version); 3] = [("20261019", 1), ("20261209", 2), ("20261210", 3)];

/// The oldest version this build reads.
pub const OLDEST: Version = 1;

/// One record and the line of the file it was read from (the header is
/// line 1).
#[derive(Clone, Debug, PartialEq)]
pub struct Lined<R> {
    pub line: u64,
    pub record: R,
}

/// Why a step left a record out: an older dead letter whose payload has
/// no counterpart in the next version. Nothing else is ever left out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Omission {
    /// A refused fact (`rejectedCommand` holding a `fact`): version 2 holds
    /// no refused fact.
    RejectedFact,
    /// A policy's refused fact (`rejectedReaction` holding a `fact`).
    ReactionFact,
    /// A failed edition removal: editions are never removed (decision
    /// 14.129).
    EditionRemoval,
    /// Rejected events carrying presence notices, which the spec dropped.
    PresenceNotices,
}

/// A record a step left out, by its line: what an import reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeftOut {
    pub line: u64,
    pub why: Omission,
}

impl fmt::Display for LeftOut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for LeftOut {
    fn code(&self) -> &str {
        match self.why {
            Omission::RejectedFact => code!("left-out-rejected-fact"),
            Omission::ReactionFact => code!("left-out-reaction-fact"),
            Omission::EditionRemoval => code!("left-out-edition-removal"),
            Omission::PresenceNotices => code!("left-out-presence-notices"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("line", Arg::from(self.line))]
    }
}

/// The steps from [`OLDEST`] to the current version, checked: a version
/// added without its step fails here, when it is built
/// (`generations.test.rs` builds it).
pub fn registry() -> Registry<v8::Export> {
    Registry::<v8::Export>::builder(OLDEST, crate::SCHEMA_VERSION)
        .forward::<v1::Export, v2::Export>(1)
        .forward::<v2::Export, v3::Export>(2)
        .forward::<v3::Export, v4::Export>(3)
        .forward::<v4::Export, v5::Export>(4)
        .forward::<v5::Export, v6::Export>(5)
        .forward::<v6::Export, v7::Export>(6)
        .forward::<v7::Export, v8::Export>(7)
        .build()
        .expect("the steps run from the oldest version to the current one by one")
}

/// The version `header` (the header record's object) says, before any
/// other field of it is read: `schema_version`, an integer; or, for the
/// files written before it, the `generation` it names. With neither, the
/// file is of the oldest generation ([`OLDEST`], the persisted-format
/// rule), so every step applies, and a file that is not one is the oldest
/// version's decoder's to refuse. Refused as corrupt ([`MigrateError::BadVersion`]): a
/// `schema_version` that is no non-negative integer, a `generation` this
/// build never wrote.
pub fn version_of(header: &Map<String, Value>) -> Result<Version, MigrateError> {
    if let Some(found) = header.get(VERSION_KEY) {
        return found
            .as_u64()
            .and_then(|v| Version::try_from(v).ok())
            .ok_or_else(|| MigrateError::BadVersion {
                key: VERSION_KEY.to_string(),
                found: found.to_string(),
            });
    }
    match header.get(GENERATION_KEY) {
        None => Ok(OLDEST),
        Some(found) => GENERATIONS
            .iter()
            .find(|(date, _)| found.as_str() == Some(date))
            .map(|(_, version)| *version)
            .ok_or_else(|| MigrateError::BadVersion {
                key: GENERATION_KEY.to_string(),
                found: found.to_string(),
            }),
    }
}

#[cfg(test)]
#[path = "generations.test.rs"]
mod tests;
