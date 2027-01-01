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
//! [`reaction_id`] (the cause, component, target, type and place as
//! netstrings under [`COMMAND_NAMESPACE`]), [`callback_output_id`] (the same
//! with the id of the command that came back for the cause), and
//! [`external_fact_id`] (`external_id` under [`FACT_CORRELATION_NAMESPACE`])
//! and [`marked_fact_id`] (the parts of a fact without one, under the same).

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use crate::{v1, wire_fields};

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
    /// A component name passed to [`reaction_id`] or [`callback_output_id`]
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

impl v1::event_meta::Causation {
    /// The id of the input that produced the event, whichever kind it is: what
    /// deduplication finds.
    pub fn input_id(&self) -> Option<&v1::Uuid> {
        match self {
            Self::Command(cause) => cause.command_id.as_ref(),
            Self::Fact(cause) => cause.fact_id.as_ref(),
            Self::Request(cause) => cause.request_id.as_ref(),
        }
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
    let named = RootedName::new(aggregate).ok_or(UuidError::AggregateContainsColon)?;
    Ok(named.root(key))
}

/// The name of an aggregate whose roots are derived from keys: one without `':'`. Made in
/// a constant, it is checked as the program is compiled, and a root of it cannot fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RootedName<'a>(&'a str);

impl<'a> RootedName<'a> {
    /// `aggregate`, unless it has a `':'`.
    pub const fn new(aggregate: &'a str) -> Option<RootedName<'a>> {
        let bytes = aggregate.as_bytes();
        let mut at = 0;
        while at < bytes.len() {
            if bytes[at] == b':' {
                return None;
            }
            at += 1;
        }
        Some(RootedName(aggregate))
    }

    /// The root that `key` names under it, as [`compute_root`] says.
    pub fn root(self, key: &str) -> v1::Uuid {
        let name = format!("{}:{key}", self.0);
        uuid::Uuid::new_v5(&ROOT_NAMESPACE, name.as_bytes()).into()
    }
}

/// An external fact's id: UUIDv5([`FACT_CORRELATION_NAMESPACE`],
/// `external_id`). Deduplication of the fact on its stream keys on it, and it is
/// the correlation of a fact that states none. A
/// produced fact takes its [`reaction_id`] instead.
pub fn external_fact_id(external_id: &str) -> v1::Uuid {
    uuid::Uuid::new_v5(&FACT_CORRELATION_NAMESPACE, external_id.as_bytes()).into()
}

/// The id of an external fact without an external id, from the fields `parts`
/// (their numbers) that its type `type_name` marks as the parts of one, read from
/// the bytes of its `payload` (identity-and-streams.md §3.3):
/// UUIDv5([`FACT_CORRELATION_NAMESPACE`], name), where name is the netstrings of
/// the stream's `aggregate`, its `root` (canonical lowercase text) and the type,
/// then of the number and the value of each part that is set, by ascending number.
/// A number is its unsigned value in decimal, anything else its bytes. `None` when
/// no part is set: nothing says which fact it is. `None` too when one is there more
/// than once, a list or a map: its bytes do not say where an element ends, nor is
/// their order fixed, so two facts could share the id, or one have two.
pub fn marked_fact_id(
    aggregate: &str,
    root: &v1::Uuid,
    type_name: &str,
    payload: &[u8],
    parts: &[u32],
) -> Option<v1::Uuid> {
    let set = set_parts(payload, parts)?;
    if set.is_empty() {
        return None;
    }
    let mut name = Vec::new();
    netstring(&mut name, aggregate.as_bytes());
    netstring(&mut name, root.to_string().as_bytes());
    netstring(&mut name, type_name.as_bytes());
    for (part, value) in set {
        netstring(&mut name, part.to_string().as_bytes());
        netstring(&mut name, &value);
    }
    Some(uuid::Uuid::new_v5(&FACT_CORRELATION_NAMESPACE, &name).into())
}

/// Each of `parts` that the message `bytes` holds, by its number, its value as
/// [`marked_fact_id`] names it; `None` when it holds one more than once. What
/// follows a field that cannot be read is not there: no decoder takes such a
/// message.
fn set_parts(mut bytes: &[u8], parts: &[u32]) -> Option<BTreeMap<u64, Vec<u8>>> {
    let mut set = BTreeMap::new();
    while let Some((number, wire, body, varint)) = wire_fields::field(&mut bytes) {
        if !parts.iter().any(|part| u64::from(*part) == number) {
            continue;
        }
        let value = match (wire, body) {
            (wire_fields::FIXED64 | wire_fields::FIXED32, Some(body)) => {
                // Its least byte first.
                let least_last = body.iter().rev();
                let number = least_last.fold(0, |n, byte| n << 8 | u64::from(*byte));
                number.to_string().into_bytes()
            }
            (_, Some(body)) => body.to_vec(),
            (_, None) => varint.to_string().into_bytes(),
        };
        if set.insert(number, value).is_some() {
            return None;
        }
    }
    Some(set)
}

/// Appends `s` as a netstring: its byte length in decimal, `':'`, the bytes,
/// `','`.
fn netstring(name: &mut Vec<u8>, s: &[u8]) {
    name.extend_from_slice(s.len().to_string().as_bytes());
    name.push(b':');
    name.extend_from_slice(s);
    name.push(b',');
}

/// Which message of one answer an id is of: where it goes, its type, and its
/// place among the answer's messages of that type to that stream, from 0.
/// Not its place in the whole answer: a corrected handler that put a message
/// before the others would have one of them dropped and another recorded
/// twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Placed<'a> {
    /// The target stream's aggregate.
    pub aggregate: &'a str,
    /// The target stream's root.
    pub root: &'a v1::Uuid,
    /// The payload's fully-qualified type name.
    pub type_name: &'a str,
    /// Its place, from 0.
    pub place: u32,
}

impl Placed<'_> {
    /// Its four netstrings, appended to `name`.
    fn named(self, name: &mut Vec<u8>) -> Result<(), UuidError> {
        netstring(name, self.aggregate.as_bytes());
        netstring(name, canonical(self.root)?.as_bytes());
        netstring(name, self.type_name.as_bytes());
        netstring(name, self.place.to_string().as_bytes());
        Ok(())
    }
}

/// `id` as canonical lowercase text.
fn canonical(id: &v1::Uuid) -> Result<String, UuidError> {
    Ok(uuid::Uuid::from_bytes(id.to_bytes()?)
        .hyphenated()
        .to_string())
}

/// The id of the message `output` that the event handler named `component` (a
/// policy or a reactor) sends for the event `cause` (`types.proto`,
/// `derived_ids` region; identity-and-streams.md §3.2):
/// UUIDv5([`COMMAND_NAMESPACE`], name), where name is eight netstrings: the
/// cause's aggregate, root (canonical lowercase text) and sequence (decimal),
/// `component`, and `output`'s four.
///
/// Refuses a cause without a stream, root or sequence, a malformed root
/// ([`UuidError::Length`]) and an empty component.
pub fn reaction_id(
    cause: &v1::EventRef,
    component: &str,
    output: Placed<'_>,
) -> Result<v1::Uuid, UuidError> {
    let mut name = reaction_name(cause, component)?;
    output.named(&mut name)?;
    Ok(uuid::Uuid::new_v5(&COMMAND_NAMESPACE, &name).into())
}

/// The stable key of the event `cause` for the reactor named `component`
/// (`ReactorTrigger.key`): [`reaction_id`]'s name with no output, so it never
/// equals the id of anything the reactor sends.
///
/// Refuses what [`reaction_id`] refuses.
pub fn trigger_key(cause: &v1::EventRef, component: &str) -> Result<v1::Uuid, UuidError> {
    let name = reaction_name(cause, component)?;
    Ok(uuid::Uuid::new_v5(&COMMAND_NAMESPACE, &name).into())
}

/// [`reaction_id`]'s name, its output not yet appended.
fn reaction_name(cause: &v1::EventRef, component: &str) -> Result<Vec<u8>, UuidError> {
    let stream = cause.stream.as_ref().ok_or(UuidError::MissingCause)?;
    let root = stream.root.as_ref().ok_or(UuidError::MissingCause)?;
    let at = cause.sequence.as_ref().ok_or(UuidError::MissingCause)?;
    if component.is_empty() {
        return Err(UuidError::EmptyComponent);
    }
    let mut name = Vec::new();
    netstring(&mut name, stream.aggregate.as_bytes());
    netstring(&mut name, canonical(root)?.as_bytes());
    netstring(&mut name, at.sequence.to_string().as_bytes());
    netstring(&mut name, component.as_bytes());
    Ok(name)
}

/// The id of the message `output` that the refusal callback of the event
/// handler named `component` answers for the refused command `command`, its id
/// (decision 14.145; identity-and-streams.md §3.3): UUIDv5
/// ([`COMMAND_NAMESPACE`], name), where name is the netstrings of `command`
/// (canonical lowercase text), `component` and `output`'s four. Six netstrings
/// where a [`reaction_id`]'s name has eight, so no two coincide: a compensation
/// never shares an id with the trigger's own reaction.
///
/// Refuses a malformed command id or root ([`UuidError::Length`]) and an
/// empty component.
pub fn callback_output_id(
    command: &v1::Uuid,
    component: &str,
    output: Placed<'_>,
) -> Result<v1::Uuid, UuidError> {
    let mut name = callback_name(command, component)?;
    output.named(&mut name)?;
    Ok(uuid::Uuid::new_v5(&COMMAND_NAMESPACE, &name).into())
}

/// The stable key of the refusal of the command `command`, its id, for the
/// reactor named `component` (`ReactorRefusal.key`): [`callback_output_id`]'s
/// name with no output, so it never equals the id of anything the reactor
/// sends.
///
/// Refuses what [`callback_output_id`] refuses.
pub fn callback_key(command: &v1::Uuid, component: &str) -> Result<v1::Uuid, UuidError> {
    let name = callback_name(command, component)?;
    Ok(uuid::Uuid::new_v5(&COMMAND_NAMESPACE, &name).into())
}

/// What the names of [`callback_output_id`] and [`callback_key`] begin with.
fn callback_name(command: &v1::Uuid, component: &str) -> Result<Vec<u8>, UuidError> {
    if component.is_empty() {
        return Err(UuidError::EmptyComponent);
    }
    let mut name = Vec::new();
    netstring(&mut name, canonical(command)?.as_bytes());
    netstring(&mut name, component.as_bytes());
    Ok(name)
}
