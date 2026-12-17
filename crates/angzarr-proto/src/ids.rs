//! Boundary helpers for the wire `UUID` type (`types.proto`, the `uuid` and
//! `derived_ids` regions).
//!
//! Operations use [`v1::Uuid`] values: compare, store and pass the 16 bytes.
//! Text appears only at display and input boundaries, through
//! [`Display`](fmt::Display) (canonical lowercase hyphenated text, RFC 9562)
//! and [`FromStr`] (the hyphenated form, either case). Conversions to and
//! from `[u8; 16]` and [`uuid::Uuid`] are lossless.
//!
//! Framework-derived values are UUIDv5 under three fixed namespaces:
//! [`compute_root`] (`"{aggregate}:{key}"` under [`ROOT_NAMESPACE`]),
//! [`reaction_id`] (the cause, component and index as netstrings under
//! [`COMMAND_NAMESPACE`]), [`refusal_output_id`] (the refused command's id,
//! component and index, under the same namespace), and [`external_fact_id`] /
//! [`external_fact_correlation`] (one value: `external_id` under
//! [`FACT_CORRELATION_NAMESPACE`]).

use std::fmt;
use std::str::FromStr;

use crate::v1;

/// Namespace for derived roots: `d4741b1a-52cd-43cf-add1-3dbb9615510b`.
/// Generated once as a random UUIDv4; never changes.
pub const ROOT_NAMESPACE: uuid::Uuid = uuid::uuid!("d4741b1a-52cd-43cf-add1-3dbb9615510b");

/// Namespace for an external fact's id, which is also its default
/// correlation: `e9ef0ae2-6fc6-4c14-b713-ef03971dd867`. Generated once as a
/// random UUIDv4; never changes. Separate from [`ROOT_NAMESPACE`] so a fact's
/// id never equals a root by accident (`"{aggregate}:{key}"` is also a valid
/// external id).
pub const FACT_CORRELATION_NAMESPACE: uuid::Uuid =
    uuid::uuid!("e9ef0ae2-6fc6-4c14-b713-ef03971dd867");

/// Namespace for reaction ids, the ids of what an event handler sends:
/// `e2c9f744-9fe1-4b4b-bfee-ae514dde293b`. Generated once as a random
/// UUIDv4; never changes (changing it would change every derived command id,
/// and deduplication looks stored ids up).
pub const COMMAND_NAMESPACE: uuid::Uuid = uuid::uuid!("e2c9f744-9fe1-4b4b-bfee-ae514dde293b");

/// Why a value is not a well-formed UUID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UuidError {
    /// The wire value is not exactly 16 bytes (the coordinator answers this
    /// INVALID_ARGUMENT); carries the actual length.
    Length(usize),
    /// The text is not a hyphenated 8-4-4-4-12 hex UUID.
    Text,
    /// An aggregate passed to [`compute_root`] contains `':'`, the separator.
    AggregateContainsColon,
    /// A cause passed to [`reaction_id`] has no stream or no sequence, or
    /// its stream has no root.
    MissingCause,
    /// A trigger stream's edition is set but empty (main is unset).
    EmptyEdition,
    /// A component name passed to [`reaction_id`] or [`refusal_output_id`]
    /// is empty.
    EmptyComponent,
}

impl fmt::Display for UuidError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UuidError::Length(n) => write!(f, "a UUID is 16 bytes, got {n}"),
            UuidError::Text => f.write_str("not a hyphenated 8-4-4-4-12 hex UUID"),
            UuidError::AggregateContainsColon => f.write_str("an aggregate never contains ':'"),
            UuidError::MissingCause => {
                f.write_str("the cause needs a stream with a root, and a sequence")
            }
            UuidError::EmptyEdition => f.write_str("a set edition is never empty"),
            UuidError::EmptyComponent => f.write_str("a reacting component has a name"),
        }
    }
}

impl std::error::Error for UuidError {}

impl v1::Uuid {
    /// The UUID holding these 16 bytes.
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self {
            value: bytes::Bytes::copy_from_slice(&bytes),
        }
    }

    /// The 16 bytes, or [`UuidError::Length`] when the wire value is
    /// malformed.
    pub fn to_bytes(&self) -> Result<[u8; 16], UuidError> {
        <[u8; 16]>::try_from(&self.value[..]).map_err(|_| UuidError::Length(self.value.len()))
    }

    /// True iff the value is exactly 16 bytes, the only check the framework
    /// makes on a client-supplied UUID.
    pub fn is_well_formed(&self) -> bool {
        self.value.len() == 16
    }
}

impl From<[u8; 16]> for v1::Uuid {
    fn from(bytes: [u8; 16]) -> Self {
        Self::from_bytes(bytes)
    }
}

impl TryFrom<&v1::Uuid> for [u8; 16] {
    type Error = UuidError;
    fn try_from(id: &v1::Uuid) -> Result<Self, UuidError> {
        id.to_bytes()
    }
}

impl From<uuid::Uuid> for v1::Uuid {
    fn from(id: uuid::Uuid) -> Self {
        Self::from_bytes(id.into_bytes())
    }
}

impl TryFrom<&v1::Uuid> for uuid::Uuid {
    type Error = UuidError;
    fn try_from(id: &v1::Uuid) -> Result<Self, UuidError> {
        id.to_bytes().map(uuid::Uuid::from_bytes)
    }
}

/// Canonical text: 36 lowercase characters, hyphenated 8-4-4-4-12. A
/// malformed wire value (not 16 bytes) cannot be canonical text, so it is
/// shown as `invalid-uuid:` followed by its bytes in lowercase hex, which
/// [`FromStr`] never accepts.
impl fmt::Display for v1::Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.to_bytes() {
            Ok(bytes) => fmt::Display::fmt(&uuid::Uuid::from_bytes(bytes).hyphenated(), f),
            Err(_) => {
                f.write_str("invalid-uuid:")?;
                self.value.iter().try_for_each(|b| write!(f, "{b:02x}"))
            }
        }
    }
}

/// Parses the hyphenated 8-4-4-4-12 form, in either case. Other forms
/// (simple, braced, URN) are refused, so every language accepts the same
/// input.
impl FromStr for v1::Uuid {
    type Err = UuidError;
    fn from_str(s: &str) -> Result<Self, UuidError> {
        if s.len() != 36 {
            return Err(UuidError::Text);
        }
        uuid::Uuid::try_parse(s)
            .map(Self::from)
            .map_err(|_| UuidError::Text)
    }
}

/// A derived root: UUIDv5([`ROOT_NAMESPACE`], `"{aggregate}:{key}"`), the name
/// being the UTF-8 bytes with no normalisation. Refuses an aggregate containing
/// `':'`, which would make the name ambiguous.
pub fn compute_root(aggregate: &str, key: &str) -> Result<v1::Uuid, UuidError> {
    if aggregate.contains(':') {
        return Err(UuidError::AggregateContainsColon);
    }
    let name = format!("{aggregate}:{key}");
    Ok(uuid::Uuid::new_v5(&ROOT_NAMESPACE, name.as_bytes()).into())
}

/// An external fact's id: UUIDv5([`FACT_CORRELATION_NAMESPACE`],
/// `external_id`). Deduplication of the fact on its stream keys on it. A
/// produced fact takes its [`reaction_id`] instead.
pub fn external_fact_id(external_id: &str) -> v1::Uuid {
    uuid::Uuid::new_v5(&FACT_CORRELATION_NAMESPACE, external_id.as_bytes()).into()
}

/// An external fact's correlation when it supplies none: the same value as
/// [`external_fact_id`], as a client command's absent correlation is its
/// command id.
pub fn external_fact_correlation(external_id: &str) -> v1::Uuid {
    external_fact_id(external_id)
}

/// Appends `s` as a netstring: its byte length in decimal, `':'`, the bytes,
/// `','`.
fn netstring(name: &mut Vec<u8>, s: &[u8]) {
    name.extend_from_slice(s.len().to_string().as_bytes());
    name.push(b':');
    name.extend_from_slice(s);
    name.push(b',');
}

/// The id of the `index`-th output (0-based, in the order the handler
/// answered them, commands and facts counted together) the event handler
/// named `component` (a policy or a process manager) sends for the event
/// `cause` (`types.proto`, `derived_ids` region; identity-and-streams.md
/// §3.2): UUIDv5([`COMMAND_NAMESPACE`], name), where name is the netstrings
/// of the cause's aggregate, edition (`""` for main), root (canonical lowercase
/// text), sequence (decimal), its part (decimal) only when the part is not
/// 0, then `component` and `index` (decimal). An unsplit event's ids are
/// those of its part 0.
///
/// Refuses a cause without a stream, root or sequence, a malformed root
/// ([`UuidError::Length`]), a set empty edition and an empty component.
pub fn reaction_id(
    cause: &v1::EventRef,
    component: &str,
    index: u32,
) -> Result<v1::Uuid, UuidError> {
    let mut name = reaction_name(cause, component)?;
    netstring(&mut name, index.to_string().as_bytes());
    Ok(uuid::Uuid::new_v5(&COMMAND_NAMESPACE, &name).into())
}

/// The fact_id of the `RecordTrigger` a process manager named `component`
/// records for the event `cause` (decision 14.168; identity-and-streams.md
/// §3.3): [`reaction_id`]'s name with no index netstring, so it never
/// equals the id of anything the process manager sends. Never a
/// deduplication key: the wrapped fact is never stored.
///
/// Refuses what [`reaction_id`] refuses.
pub fn trigger_fact_id(cause: &v1::EventRef, component: &str) -> Result<v1::Uuid, UuidError> {
    let name = reaction_name(cause, component)?;
    Ok(uuid::Uuid::new_v5(&COMMAND_NAMESPACE, &name).into())
}

/// [`reaction_id`]'s name, its index netstring not yet appended.
fn reaction_name(cause: &v1::EventRef, component: &str) -> Result<Vec<u8>, UuidError> {
    let stream = cause.stream.as_ref().ok_or(UuidError::MissingCause)?;
    let root = stream.root.as_ref().ok_or(UuidError::MissingCause)?;
    let at = cause.sequence.as_ref().ok_or(UuidError::MissingCause)?;
    let root = uuid::Uuid::from_bytes(root.to_bytes()?);
    let edition = match stream.edition.as_deref() {
        Some("") => return Err(UuidError::EmptyEdition),
        Some(e) => e,
        None => "",
    };
    if component.is_empty() {
        return Err(UuidError::EmptyComponent);
    }
    let mut name = Vec::with_capacity(112 + edition.len() + component.len());
    netstring(&mut name, stream.aggregate.as_bytes());
    netstring(&mut name, edition.as_bytes());
    netstring(&mut name, root.hyphenated().to_string().as_bytes());
    netstring(&mut name, at.sequence.to_string().as_bytes());
    if at.sub > 0 {
        netstring(&mut name, at.sub.to_string().as_bytes());
    }
    netstring(&mut name, component.as_bytes());
    Ok(name)
}

/// The id of the `index`-th output (0-based, commands and facts counted
/// together) a refusal callback (a policy's ReactToRefusal, or a process
/// manager's RecordRefusal) of the component named `component` answers for
/// the refusal of the command `refused` (decision 14.145;
/// identity-and-streams.md §3.3): UUIDv5([`COMMAND_NAMESPACE`], name),
/// where name is the netstrings of the refused command's id (canonical
/// lowercase text), `component` and `index` (decimal). Three netstrings
/// where a [`reaction_id`]'s name has six or seven, so the two never
/// coincide; not the trigger's, so a compensation never shares an id with
/// the trigger's own reaction.
///
/// Refuses a malformed command id ([`UuidError::Length`]) and an empty
/// component.
pub fn refusal_output_id(
    refused: &v1::Uuid,
    component: &str,
    index: u32,
) -> Result<v1::Uuid, UuidError> {
    let mut name = refusal_name(refused, component)?;
    netstring(&mut name, index.to_string().as_bytes());
    Ok(uuid::Uuid::new_v5(&COMMAND_NAMESPACE, &name).into())
}

/// The fact_id of the `RecordRefusal` a process manager named `component`
/// records for the refusal of the command `refused` (decision 14.168;
/// identity-and-streams.md §3.3): [`refusal_output_id`]'s name with no
/// index netstring, so it never equals the id of anything it sends.
///
/// Refuses what [`refusal_output_id`] refuses.
pub fn refusal_fact_id(refused: &v1::Uuid, component: &str) -> Result<v1::Uuid, UuidError> {
    let name = refusal_name(refused, component)?;
    Ok(uuid::Uuid::new_v5(&COMMAND_NAMESPACE, &name).into())
}

/// [`refusal_output_id`]'s name, its index netstring not yet appended.
fn refusal_name(refused: &v1::Uuid, component: &str) -> Result<Vec<u8>, UuidError> {
    let refused = uuid::Uuid::from_bytes(refused.to_bytes()?);
    if component.is_empty() {
        return Err(UuidError::EmptyComponent);
    }
    let mut name = Vec::with_capacity(56 + component.len());
    netstring(&mut name, refused.hyphenated().to_string().as_bytes());
    netstring(&mut name, component.as_bytes());
    Ok(name)
}
