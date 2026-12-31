//! Wire versions of what a store keeps (decision 14.113,
//! docs/design/wire-versioning.md in angzarr-project): a store records the
//! package that wrote each page and snapshot, a reader decodes a row as
//! that package and maps it step by step to the current types, and every
//! write is current.
//!
//! A version is its package's ordinal: `io.angzarr.v0` is [`WireVersion::V0`],
//! the envelope angzarr 4d7ef35 wrote (angzarr-project 9999733), before
//! `io.angzarr.v1` was renumbered in place; `io.angzarr.v1` is
//! [`WireVersion::V1`], the current one. [`v0`] holds the frozen copy of the
//! stored set that old stores hold: `EventPage` (with `EventMeta`,
//! `FactOrigin`, `UUID`) and `Snapshot`. Both are spelled here, field for
//! field as the frozen spec has them, so this crate builds with no spec
//! file the pin may not yet carry; a frozen package never changes, so the
//! copy cannot drift.
//!
//! The versions are the suite's versioned-document registry's (rust-support's
//! `tidemark`): [`pages`] and [`snapshots`] are `Registry`s whose `forward[0]`
//! is the v0 to v1 crossing, an ordinary `From` (so `TryFrom`) between the
//! two versions' types, and a stored row of a known version is loaded by the
//! registry's protobuf form ([`decode_page`], [`decode_snapshot`]) with the
//! store's `wire` column as the version. The next break is `forward[1]`.

use std::sync::OnceLock;

use tidemark::{MigrateError, Registry};
use tidemark_prost::{self as form, Decoders};

use crate::v1;

/// The package that wrote a stored row, as its ordinal.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct WireVersion(pub u8);

impl WireVersion {
    /// `io.angzarr.v0`: the envelope as angzarr 4d7ef35 wrote it.
    pub const V0: WireVersion = WireVersion(0);
    /// `io.angzarr.v1`.
    pub const V1: WireVersion = WireVersion(1);
    /// The package this build writes.
    pub const CURRENT: WireVersion = WireVersion::V1;
    /// A row no one has classified yet (the column's default).
    pub const UNSTAMPED: u8 = 255;

    /// The proto package this version is.
    pub fn package(self) -> Option<&'static str> {
        match self {
            WireVersion::V0 => Some("io.angzarr.v0"),
            WireVersion::V1 => Some("io.angzarr.v1"),
            _ => None,
        }
    }
}

/// Why a stored row did not become a current type.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum WireError {
    /// A version this build has no decoder for.
    Unknown(u8),
    /// The bytes are not that version's message; the decoder's words.
    Undecodable(String),
}

/// The frozen `io.angzarr.v0` stored set.
pub mod v0 {
    use bytes::Bytes;

    #[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
    pub struct Uuid {
        #[prost(bytes = "bytes", tag = "1")]
        pub value: Bytes,
    }

    #[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
    pub struct FactOrigin {
        #[prost(string, tag = "1")]
        pub external_id: String,
        #[prost(string, tag = "2")]
        pub description: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct EventMeta {
        /// The `causation` oneof's one arm.
        #[prost(message, optional, tag = "17")]
        pub command_id: Option<Uuid>,
        #[prost(message, optional, tag = "16")]
        pub fact: Option<FactOrigin>,
        #[prost(message, optional, tag = "14")]
        pub correlation_id: Option<Uuid>,
        #[prost(message, optional, tag = "5")]
        pub recorded_at: Option<prost_types::Timestamp>,
        #[prost(string, tag = "7")]
        pub rules_version: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct EventPage {
        #[prost(message, optional, tag = "3")]
        pub payload: Option<crate::Any>,
        #[prost(message, optional, tag = "8")]
        pub meta: Option<EventMeta>,
        #[prost(uint64, tag = "9")]
        pub sequence: u64,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Snapshot {
        #[prost(uint64, tag = "2")]
        pub sequence: u64,
        #[prost(message, optional, tag = "3")]
        pub state: Option<crate::Any>,
        #[prost(string, tag = "5")]
        pub rules_version: String,
    }
}

/// The v0 to v1 crossing: each stored message's `From` its v0 copy, and so
/// its `TryFrom` (the registry's step is a `TryFrom`; nothing here fails).
mod from_v0 {
    use super::v0;
    use crate::v1::{self, event_meta::Causation, fact_cause};

    impl From<v0::Uuid> for v1::Uuid {
        fn from(old: v0::Uuid) -> v1::Uuid {
            v1::Uuid { value: old.value }
        }
    }

    impl From<v0::FactOrigin> for v1::FactOrigin {
        fn from(old: v0::FactOrigin) -> v1::FactOrigin {
            v1::FactOrigin {
                external_id: old.external_id,
                description: old.description,
            }
        }
    }

    /// A fact's cause carries its id (v0's command id) and its external
    /// origin; any other event's is its command's, its provenance unknown
    /// and so unset. (v0 recorded `command_id` on every persisted event and
    /// `fact` iff a Fact produced it.)
    impl From<v0::EventMeta> for v1::EventMeta {
        fn from(old: v0::EventMeta) -> v1::EventMeta {
            let command_id = old.command_id.map(v1::Uuid::from);
            let causation = match (old.fact, command_id) {
                (Some(origin), fact_id) => Some(Causation::Fact(v1::FactCause {
                    fact_id,
                    provenance: Some(fact_cause::Provenance::External(origin.into())),
                })),
                (None, Some(command_id)) => Some(Causation::Command(v1::CommandCause {
                    command_id: Some(command_id),
                    provenance: None,
                })),
                (None, None) => None,
            };
            v1::EventMeta {
                causation,
                correlation_id: old.correlation_id.map(v1::Uuid::from),
                recorded_at: old.recorded_at,
                program_version: old.rules_version,
            }
        }
    }

    impl From<v0::EventPage> for v1::EventPage {
        fn from(old: v0::EventPage) -> v1::EventPage {
            v1::EventPage {
                body: old.payload.map(v1::event_page::Body::Event),
                meta: old.meta.map(v1::EventMeta::from),
                sequence: Some(v1::Sequence::at(old.sequence)),
                serialization: None,
            }
        }
    }

    impl From<v0::Snapshot> for v1::Snapshot {
        fn from(old: v0::Snapshot) -> v1::Snapshot {
            v1::Snapshot {
                sequence: Some(v1::Sequence::at(old.sequence)),
                state: old.state,
                program_version: old.rules_version,
                serialization: None,
            }
        }
    }
}

/// The pages' registry: version 0 to the current, `forward[0]` the crossing.
pub fn pages() -> &'static Registry<v1::EventPage> {
    static PAGES: OnceLock<Registry<v1::EventPage>> = OnceLock::new();
    PAGES.get_or_init(|| {
        Registry::<v1::EventPage>::builder(
            u32::from(WireVersion::V0.0),
            u32::from(WireVersion::CURRENT.0),
        )
        .forward::<v0::EventPage, v1::EventPage>(u32::from(WireVersion::V0.0))
        .build()
        .unwrap_or_else(|e| panic!("the wire's page registry is built wrong: {e}"))
    })
}

/// The snapshots' registry, as [`pages`].
pub fn snapshots() -> &'static Registry<v1::Snapshot> {
    static SNAPSHOTS: OnceLock<Registry<v1::Snapshot>> = OnceLock::new();
    SNAPSHOTS.get_or_init(|| {
        Registry::<v1::Snapshot>::builder(
            u32::from(WireVersion::V0.0),
            u32::from(WireVersion::CURRENT.0),
        )
        .forward::<v0::Snapshot, v1::Snapshot>(u32::from(WireVersion::V0.0))
        .build()
        .unwrap_or_else(|e| panic!("the wire's snapshot registry is built wrong: {e}"))
    })
}

fn page_decoders() -> &'static Decoders {
    static DECODERS: OnceLock<Decoders> = OnceLock::new();
    DECODERS.get_or_init(|| {
        Decoders::new()
            .at::<v0::EventPage>(u32::from(WireVersion::V0.0))
            .at::<v1::EventPage>(u32::from(WireVersion::V1.0))
    })
}

fn snapshot_decoders() -> &'static Decoders {
    static DECODERS: OnceLock<Decoders> = OnceLock::new();
    DECODERS.get_or_init(|| {
        Decoders::new()
            .at::<v0::Snapshot>(u32::from(WireVersion::V0.0))
            .at::<v1::Snapshot>(u32::from(WireVersion::V1.0))
    })
}

/// A load's failure as the wire's: the bytes that are not the version's
/// message, or a version nothing here decodes.
fn wire_error(error: MigrateError, wire: u8) -> WireError {
    match error {
        MigrateError::Undecodable { ext_err_txt, .. } => WireError::Undecodable(ext_err_txt),
        _ => WireError::Unknown(wire),
    }
}

/// A stored page of `wire`, as the current type.
///
/// # Errors
/// [`WireError::Unknown`] for a version this build does not know,
/// [`WireError::Undecodable`] for bytes that are not that version's page.
pub fn decode_page(wire: u8, bytes: &[u8]) -> Result<v1::EventPage, WireError> {
    form::load(pages(), page_decoders(), bytes, u32::from(wire))
        .map(|loaded| loaded.object)
        .map_err(|e| wire_error(e, wire))
}

/// A stored snapshot of `wire`, as the current type; errors as
/// [`decode_page`].
pub fn decode_snapshot(wire: u8, bytes: &[u8]) -> Result<v1::Snapshot, WireError> {
    form::load(snapshots(), snapshot_decoders(), bytes, u32::from(wire))
        .map(|loaded| loaded.object)
        .map_err(|e| wire_error(e, wire))
}

#[cfg(test)]
#[path = "wire.test.rs"]
mod tests;
