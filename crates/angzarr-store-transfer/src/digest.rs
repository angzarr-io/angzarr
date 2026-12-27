//! Two re-fold digests compared across a crossing: the digest of the source
//! against the digest of the import.
//!
//! A digest says what it is and its version in a header line,
//! `{"header": {"format": "angzarr-fold-digest", "schema_version": N}}`,
//! and is refused, as an export is, at any version but this build's.

use std::collections::BTreeMap;
use std::io::BufRead;

use angzarr_ports::angzarr_proto::v1::Cover;
use prost::Message;
use prost_reflect::DescriptorPool;

use crate::error::ImportError;
use crate::import::{parsed, read, Decoder};
use crate::record::DigestLine;

/// What a digest file is: its header's `format`.
pub const DIGEST_FORMAT: &str = "angzarr-fold-digest";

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

/// Compare `old`, a digest of the source an export was taken of, with
/// `new`, one of its import. Both are decoded through `pool`, so the
/// comparison is of the messages. Refused as a file is ([`ImportError`]):
/// another version than this build's, a line that is no digest line, a state
/// the pool cannot name.
pub fn compare_digests<R1: BufRead, R2: BufRead>(
    old: R1,
    new: R2,
    pool: &DescriptorPool,
) -> Result<DigestVerdict, ImportError> {
    let decoder = Decoder::new(pool)?;
    let old = streams(&decoder, old)?;
    let mut new = streams(&decoder, new)?;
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

/// Each stream of a digest, decoded: by its cover's bytes, its cover,
/// head and state.
type Streams = BTreeMap<Vec<u8>, (Cover, u64, Option<angzarr_ports::angzarr_proto::Any>)>;

fn streams<R: BufRead>(decoder: &Decoder<'_>, digest: R) -> Result<Streams, ImportError> {
    let (_, lines) = read(digest, DIGEST_FORMAT)?;
    let mut streams = BTreeMap::new();
    for (line, record) in parsed::<DigestLine>(lines)? {
        let cover: Cover = decoder.cover(&record.cover, line)?;
        let state = match &record.state {
            Some(state) => Some(decoder.any(state, line)?),
            None => None,
        };
        streams.insert(cover.encode_to_vec(), (cover, record.head.0, state));
    }
    Ok(streams)
}
