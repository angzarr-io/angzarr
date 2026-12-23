//! Two re-fold digests compared across the crossing: the old build's
//! digest of the source, stepped to the current version as its export is,
//! against the new build's digest of the import.
//!
//! A digest says what it is and its version in a header line,
//! `{"header": {"format": "angzarr-fold-digest", "schema_version": N}}`.
//! One written before digests carried a header (angzarr `82f01b8`) is
//! read at the version the caller gives: its export's.

use std::collections::BTreeMap;
use std::io::BufRead;

use angzarr_ports::angzarr_proto::v1::Cover;
use prost::Message;
use prost_reflect::DescriptorPool;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;
use tidemark::{Registry, Version};

use crate::error::ImportError;
use crate::generations::{self, v1, v2, v3, v4, v5, v6, v7, v8, Count, Lined};
use crate::import::Decoder;
use crate::SCHEMA_VERSION;

/// What a digest file is: its header's `format`.
pub const DIGEST_FORMAT: &str = "angzarr-fold-digest";

/// One stream of a digest of some version: its cover in that version's
/// spelling, its head, its state (an expanded `Any`; none when the
/// aggregate takes no snapshot).
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Line<C> {
    pub cover: C,
    pub head: Count,
    #[serde(default)]
    pub state: Option<Value>,
}

/// A digest of the version whose cover is `C`, its lines with their line
/// numbers.
#[derive(Clone, Debug, PartialEq)]
pub struct Digest<C> {
    pub lines: Vec<Lined<Line<C>>>,
}

fn stepped<A, B>(old: Digest<A>, cover: fn(A) -> B) -> Digest<B> {
    Digest {
        lines: (old.lines.into_iter())
            .map(|Lined { line, record }| Lined {
                line,
                record: Line {
                    cover: cover(record.cover),
                    head: record.head,
                    state: record.state,
                },
            })
            .collect(),
    }
}

/// Version 1 to 2: the cover is spelled alike.
impl From<Digest<v1::Cover>> for Digest<v2::Cover> {
    fn from(old: Digest<v1::Cover>) -> Self {
        stepped(old, v2::cover)
    }
}

/// Version 2 to 3: a cover's `domain` is its `aggregate`.
impl From<Digest<v2::Cover>> for Digest<v3::Cover> {
    fn from(old: Digest<v2::Cover>) -> Self {
        stepped(old, v3::cover)
    }
}

/// The digest's steps, as the export's ([`generations::registry`]).
/// Versions 4 to 8 spell a cover as version 3 does (the same type), so
/// their steps change nothing.
fn registry() -> Registry<Digest<v8::Cover>> {
    Registry::<Digest<v8::Cover>>::builder(generations::OLDEST, SCHEMA_VERSION)
        .forward::<Digest<v1::Cover>, Digest<v2::Cover>>(1)
        .forward::<Digest<v2::Cover>, Digest<v3::Cover>>(2)
        .forward::<Digest<v3::Cover>, Digest<v4::Cover>>(3)
        .forward::<Digest<v4::Cover>, Digest<v5::Cover>>(4)
        .forward::<Digest<v5::Cover>, Digest<v6::Cover>>(5)
        .forward::<Digest<v6::Cover>, Digest<v7::Cover>>(6)
        .forward::<Digest<v7::Cover>, Digest<v8::Cover>>(7)
        .build()
        .expect("the steps run from the oldest version to the current one by one")
}

/// How two digests compare, stream by stream (each named by its cover).
#[derive(Clone, Debug, PartialEq, Default)]
pub struct DigestVerdict {
    /// Same head, and a state of the same type folded alike.
    pub equal: Vec<Cover>,
    /// Same head, but no state to compare: either side has none, or the
    /// two are of different types (the app changed its snapshot form).
    /// Never counted as equal.
    pub not_compared: Vec<Cover>,
    /// A different head, a state folded otherwise, or a stream on one
    /// side only.
    pub differ: Vec<Cover>,
}

impl DigestVerdict {
    /// Whether every stream compared equal: none differs and none went
    /// uncompared.
    pub fn all_equal(&self) -> bool {
        self.differ.is_empty() && self.not_compared.is_empty()
    }
}

/// Compare `old`, a digest the build that wrote an export of version
/// `old_version` took of the source (read at its header's version if it
/// has one), with `new`, this build's of the import. Both are stepped to
/// the current version and decoded through `pool`, so the comparison is of
/// the same messages, whatever spelling each was written in. Refused as a
/// file is ([`ImportError`]): a version this build does not read, a line
/// that is no digest line, a state the pool cannot name.
pub fn compare_digests<R1: BufRead, R2: BufRead>(
    old: R1,
    old_version: Version,
    new: R2,
    pool: &DescriptorPool,
) -> Result<DigestVerdict, ImportError> {
    let decoder = Decoder::new(pool)?;
    let old = streams(&decoder, read(old, old_version)?)?;
    let mut new = streams(&decoder, read(new, SCHEMA_VERSION)?)?;
    let mut verdict = DigestVerdict::default();
    for (key, (cover, head, state)) in old {
        let Some((_, new_head, new_state)) = new.remove(&key) else {
            verdict.differ.push(cover);
            continue;
        };
        let place = match (state, new_state) {
            _ if head != new_head => &mut verdict.differ,
            (Some(a), Some(b)) if a.type_url == b.type_url => {
                if a == b {
                    &mut verdict.equal
                } else {
                    &mut verdict.differ
                }
            }
            _ => &mut verdict.not_compared,
        };
        place.push(cover);
    }
    verdict
        .differ
        .extend(new.into_values().map(|(cover, ..)| cover));
    Ok(verdict)
}

/// Each stream of `digest`, decoded: by its cover's bytes, its cover,
/// head and state.
type Streams = BTreeMap<Vec<u8>, (Cover, u64, Option<angzarr_ports::angzarr_proto::Any>)>;

fn streams(decoder: &Decoder<'_>, digest: Digest<v8::Cover>) -> Result<Streams, ImportError> {
    let mut streams = BTreeMap::new();
    for Lined { line, record } in digest.lines {
        let cover: Cover = decoder.cover(&record.cover, line)?;
        let state = match &record.state {
            Some(state) => Some(decoder.any(state, line)?),
            None => None,
        };
        streams.insert(cover.encode_to_vec(), (cover, record.head.0, state));
    }
    Ok(streams)
}

/// A digest read and stepped to the current version: at its header's
/// version, or at `version` without a header.
fn read<R: BufRead>(input: R, version: Version) -> Result<Digest<v8::Cover>, ImportError> {
    let mut lines = Vec::new();
    for (number, line) in (1u64..).zip(input.lines()) {
        let line = line.map_err(|e| ImportError::Read {
            kind: format!("{:?}", e.kind()),
            ext_err_txt: e.to_string(),
        })?;
        let value: Value = serde_json::from_str(&line).map_err(|e| ImportError::Unparsable {
            line: number,
            ext_err_txt: e.to_string(),
        })?;
        lines.push((number, value));
    }
    let version = match lines.first().and_then(|(_, first)| first.get("header")) {
        Some(header) => {
            let header = header
                .as_object()
                .filter(|h| h.get("format").and_then(Value::as_str) == Some(DIGEST_FORMAT));
            let header = header.ok_or(ImportError::NotAnExport { line: 1 })?;
            let version = generations::version_of(header)
                .map_err(|cause| ImportError::Migrate { line: 1, cause })?;
            lines.remove(0);
            version
        }
        None => version,
    };
    let registry = registry();
    let at_header = |cause| ImportError::Migrate { line: 1, cause };
    registry.readable(version).map_err(at_header)?;
    let migrated = match version {
        1 => registry.migrate_from(parsed::<v1::Cover>(&lines)?, 1),
        2 => registry.migrate_from(parsed::<v2::Cover>(&lines)?, 2),
        _ => registry.migrate_from(parsed::<v8::Cover>(&lines)?, version),
    };
    Ok(migrated
        .map_err(|cause| ImportError::Migrate { line: 0, cause })?
        .object)
}

fn parsed<C: DeserializeOwned>(lines: &[(u64, Value)]) -> Result<Digest<C>, ImportError> {
    let lines = (lines.iter())
        .map(|(line, value)| {
            let record =
                serde_json::from_value(value.clone()).map_err(|e| ImportError::Unparsable {
                    line: *line,
                    ext_err_txt: e.to_string(),
                })?;
            Ok(Lined {
                line: *line,
                record,
            })
        })
        .collect::<Result<_, ImportError>>()?;
    Ok(Digest { lines })
}

#[cfg(test)]
#[path = "digest.test.rs"]
mod tests;
