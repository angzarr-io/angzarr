//! The persisted formats, versioned by tidemark: an entry's ENVELOPE (one
//! JSON line in a Maildir file) and a queue's METADATA (its guarantee).
//!
//! Each is a JSON object whose root holds `schema_version`, read before any
//! other field: a non-negative integer, or the document is refused as
//! corrupt ([`MigrateError::BadVersion`]); none is tidemark's unstamped 0,
//! which no version here reads. A version newer than this build's is
//! refused naming both ([`MigrateError::TooNew`]); one this build reads is
//! decoded strictly as its version's shape (no field it lacks) and stepped
//! to the current one. Reading never writes. The current version of each is
//! 1, the oldest this build reads, with no step.
//!
//! ```json
//! {"schema_version":1,"key":"fact-7","ordering_key":"session-a","sequence":42,"time":1765584000123456789,"payload":{"text":"hi"}}
//! {"schema_version":1,"guarantee":"at-most-once"}
//! ```
//!
//! `ordering_key` is left out for none. `time` is the host clock's, in
//! nanoseconds since the Unix epoch (0 before it). `payload` is the
//! queue's codec's JSON.

use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{Map, Value};
use tidemark::{MigrateError, Registry, Version};

/// The current version of the envelope and of the metadata.
pub const SCHEMA_VERSION: Version = 1;

/// The root key of a document's version.
pub const VERSION_KEY: &str = "schema_version";

/// The oldest version this build reads.
const OLDEST: Version = 1;

/// Version 1's documents, frozen.
pub mod v1 {
    use serde::{Deserialize, Serialize};
    use serde_json::Value;
    use tidemark::Version;

    use crate::Guarantee;

    /// One entry: what was put, where, and when.
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Envelope {
        pub schema_version: Version,
        pub key: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub ordering_key: Option<String>,
        pub sequence: u64,
        pub time: u64,
        pub payload: Value,
    }

    /// A queue's metadata: the guarantee it was created with.
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Meta {
        pub schema_version: Version,
        pub guarantee: Guarantee,
    }
}

/// The envelope's steps from the oldest version this build reads to the
/// current one, checked when built.
pub fn envelopes() -> Registry<v1::Envelope> {
    Registry::<v1::Envelope>::builder(OLDEST, SCHEMA_VERSION)
        .build()
        .expect("the current version is the oldest: no step to check")
}

/// The metadata's steps, as [`envelopes`].
pub fn metas() -> Registry<v1::Meta> {
    Registry::<v1::Meta>::builder(OLDEST, SCHEMA_VERSION)
        .build()
        .expect("the current version is the oldest: no step to check")
}

/// The version a document's `root` says, before any other field of it is
/// read. Refused as corrupt: a `schema_version` that is no non-negative
/// integer a version holds.
pub fn version_of(root: &Map<String, Value>) -> Result<Version, MigrateError> {
    let Some(found) = root.get(VERSION_KEY) else {
        return Ok(tidemark::UNSTAMPED);
    };
    (found.as_u64())
        .and_then(|version| Version::try_from(version).ok())
        .ok_or_else(|| MigrateError::BadVersion {
            key: VERSION_KEY.to_string(),
            found: found.to_string(),
        })
}

/// Why bytes are no document this build reads.
#[derive(Clone, Debug, PartialEq)]
pub enum Unread {
    /// Not one line ending in a newline.
    NotOneLine,
    /// Not JSON, or not its version's shape: the parser's text.
    Corrupt(String),
    /// A root that is no object, or a version this build does not read.
    Version(MigrateError),
}

/// `document`, one line and its newline.
pub fn encode(document: &impl Serialize) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(document).expect("a document of plain fields serialises");
    bytes.push(b'\n');
    bytes
}

/// The document `bytes` hold under `registry`, stepped to the current
/// version: one line, its version read from its root first, then decoded
/// strictly as that version's. Nothing is written.
pub fn decode<C: DeserializeOwned + 'static>(
    registry: &Registry<C>,
    bytes: &[u8],
) -> Result<C, Unread> {
    let body = (bytes.strip_suffix(b"\n"))
        .filter(|body| !body.contains(&b'\n'))
        .ok_or(Unread::NotOneLine)?;
    let value: Value = serde_json::from_slice(body).map_err(|e| Unread::Corrupt(e.to_string()))?;
    let root = (value.as_object()).ok_or(Unread::Version(MigrateError::RootNotAMapping))?;
    let version = version_of(root).map_err(Unread::Version)?;
    registry.readable(version).map_err(Unread::Version)?;
    let document: C = serde_json::from_value(value).map_err(|e| Unread::Corrupt(e.to_string()))?;
    (registry.migrate_from(document, version))
        .map(|migrated| migrated.object)
        .map_err(Unread::Version)
}

#[cfg(test)]
#[path = "envelope.test.rs"]
mod tests;
