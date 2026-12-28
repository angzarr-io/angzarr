//! The declarations as the protos hold them: the options that mark a
//! component, a command or a fact, and the words nested in the messages they
//! mark, each naming messages by its fields' types (component-options.md
//! sections 1 and 2). Nothing here is named by a string but a component and
//! an aggregate.

use std::collections::BTreeSet;

use prost_reflect::{
    DescriptorPool, DynamicMessage, ExtensionDescriptor, FieldDescriptor, Kind, MessageDescriptor,
    Value,
};

use angzarr_proto::v1::ConflictMode;

use super::{ANY, ComponentKind, Root, RootKind, UUID};
use crate::error::MarkupError;

const COMPONENT: &str = "io.angzarr.v1.component";
const COMMAND: &str = "io.angzarr.v1.command";
const FACT: &str = "io.angzarr.v1.fact";
const ROOT: &str = "io.angzarr.v1.root";
const ID_PART: &str = "io.angzarr.v1.id_part";

/// The words of a declaration, each a message nested in it.
pub(super) const TAKES: &str = "Takes";
pub(super) const KEEPS: &str = "Keeps";
pub(super) const FOLLOWS: &str = "Follows";
pub(super) const SENDS: &str = "Sends";
pub(super) const EMITS: &str = "Emits";
pub(super) const REFUSES: &str = "Refuses";
pub(super) const COMMUTES_WITH: &str = "CommutesWith";

/// The words a marker of `kind` may have.
fn words_of(kind: ComponentKind) -> &'static [&'static str] {
    match kind {
        ComponentKind::Aggregate => &[TAKES, KEEPS],
        ComponentKind::Policy | ComponentKind::Reactor => &[FOLLOWS, SENDS],
        ComponentKind::Projector => &[FOLLOWS],
    }
}

/// A component's marker, read: what its option and its words say.
pub(super) struct Marker {
    pub message: MessageDescriptor,
    pub kind: ComponentKind,
    pub component_name: String,
    /// The aggregate an aggregate owns; empty for every other kind.
    pub aggregate: String,
    /// A reactor's `idempotent`.
    pub idempotent: bool,
    pub takes: Vec<MessageDescriptor>,
    pub keeps: Option<MessageDescriptor>,
    pub follows: Vec<MessageDescriptor>,
    pub sends: Vec<MessageDescriptor>,
}

/// angzarr's declaration options as a descriptor set has them.
pub(super) struct Markup {
    component: ExtensionDescriptor,
    command: ExtensionDescriptor,
    fact: ExtensionDescriptor,
    root: ExtensionDescriptor,
    id_part: ExtensionDescriptor,
}

impl Markup {
    /// `None` for a set that never imported options.proto.
    pub fn of(pool: &DescriptorPool) -> Option<Markup> {
        Some(Markup {
            component: pool.get_extension_by_name(COMPONENT)?,
            command: pool.get_extension_by_name(COMMAND)?,
            fact: pool.get_extension_by_name(FACT)?,
            root: pool.get_extension_by_name(ROOT)?,
            id_part: pool.get_extension_by_name(ID_PART)?,
        })
    }

    /// Whether `message` is a command.
    pub fn is_command(&self, message: &MessageDescriptor) -> bool {
        message.options().has_extension(&self.command)
    }

    /// Whether `message` is a fact.
    pub fn is_fact(&self, message: &MessageDescriptor) -> bool {
        message.options().has_extension(&self.fact)
    }

    /// How a command's stale expected sequence is judged; STRICT
    /// (unspecified) where it names no mode, and for a fact.
    pub fn conflict(&self, message: &MessageDescriptor) -> ConflictMode {
        value(message, &self.command)
            .and_then(|command| {
                (command.get_field_by_name("conflict")?.as_enum_number())
                    .and_then(|n| ConflictMode::try_from(n).ok())
            })
            .unwrap_or(ConflictMode::Unspecified)
    }

    /// The marker `message` is; `None` when it marks no component, or an
    /// ingester in a file that is not generated here. Refused: one with no
    /// kind (an ingester that is `generated` among them), an ill-formed name, a nested message that is no
    /// word of its kind, a word naming no message, and a second field in
    /// Keeps.
    pub fn marker(
        &self,
        message: &MessageDescriptor,
        generated: bool,
    ) -> Result<Option<Marker>, MarkupError> {
        let Some(options) = value(message, &self.component) else {
            return Ok(None);
        };
        if !generated && options.has_field_by_name("ingester") {
            return Ok(None);
        }
        let component = || message.full_name().to_string();
        let Some((kind, declaration)) = ComponentKind::declared(&options) else {
            return Err(MarkupError::UnsupportedKind {
                component: component(),
                kind: 0,
            });
        };
        let component_name = string_field(&options, "component_name");
        if !crate::names::well_formed(&component_name) {
            return Err(MarkupError::ComponentName {
                component: component(),
                name: component_name,
            });
        }
        let aggregate = string_field(&declaration, "aggregate");
        if kind == ComponentKind::Aggregate && !crate::names::aggregate_well_formed(&aggregate) {
            return Err(MarkupError::AggregateName {
                component: component(),
                aggregate,
            });
        }
        let takes = word(message, TAKES)?;
        let facts = self.facts_elsewhere(message, &takes)?;
        let mut words = words_of(kind).to_vec();
        words.extend(facts.iter().map(MessageDescriptor::name));
        if let Some(stray) = nested(message).find(|n| !words.contains(&n.name())) {
            return Err(unresolved(message, stray.full_name()));
        }
        let keeps = named(message, KEEPS)?;
        if let Some(second) = keeps.get(1) {
            return Err(unresolved(message, second.full_name()));
        }
        Ok(Some(Marker {
            message: message.clone(),
            kind,
            component_name,
            aggregate,
            idempotent: bool_field(&declaration, "idempotent"),
            takes,
            keeps: keeps.into_iter().next(),
            follows: word(message, FOLLOWS)?,
            sends: word(message, SENDS)?,
        }))
    }

    /// Those of `takes`, what the aggregate `marker` takes, that are facts of
    /// another package: it says itself which events it records for each. Two of
    /// one name are refused, since it says so by the name alone.
    fn facts_elsewhere(
        &self,
        marker: &MessageDescriptor,
        takes: &[MessageDescriptor],
    ) -> Result<Vec<MessageDescriptor>, MarkupError> {
        let mut facts: Vec<MessageDescriptor> = Vec::new();
        for fact in takes {
            if !self.is_fact(fact) || fact.package_name() == marker.package_name() {
                continue;
            }
            if let Some(first) = facts.iter().find(|first| first.name() == fact.name()) {
                return Err(MarkupError::FactsOfOneName {
                    message: marker.full_name().to_string(),
                    first: first.full_name().to_string(),
                    second: fact.full_name().to_string(),
                });
            }
            facts.push(fact.clone());
        }
        Ok(facts)
    }

    /// The fields of `message` marked `(root)`.
    pub fn marked_roots(&self, message: &MessageDescriptor) -> Vec<FieldDescriptor> {
        marked(&self.root, message)
    }

    /// The fields of `message` marked `(id_part)`.
    pub fn marked_id_parts(&self, message: &MessageDescriptor) -> Vec<FieldDescriptor> {
        marked(&self.id_part, message)
    }

    /// The numbers of the fields that the fact `message` marks `(id_part)`,
    /// ascending; refused when one of them is, or may hold, a list or a map
    /// (identity-and-streams.md section 3.3).
    pub fn id_parts(&self, message: &MessageDescriptor) -> Result<Vec<u32>, MarkupError> {
        let parts = self.marked_id_parts(message);
        if let Some(field) = parts.iter().find(|field| may_have_many(field)) {
            return Err(MarkupError::IdPartFieldType {
                message: message.full_name().to_string(),
                field: field.name().to_string(),
            });
        }
        let mut numbers: Vec<u32> = parts.iter().map(FieldDescriptor::number).collect();
        numbers.sort_unstable();
        Ok(numbers)
    }

    /// The `(root)` field of the input `message`, and its kind: a singular
    /// `string` (a natural key) or `io.angzarr.v1.UUID` (the root itself),
    /// outside any oneof; refused otherwise, and when two fields are marked
    /// (decision 14.150).
    pub fn root(&self, message: &MessageDescriptor) -> Result<Option<Root>, MarkupError> {
        let marked = self.marked_roots(message);
        let field = match marked.as_slice() {
            [] => return Ok(None),
            [one] => one.clone(),
            [first, second, ..] => {
                return Err(MarkupError::TwoRootFields {
                    message: message.full_name().to_string(),
                    field: first.name().to_string(),
                    other: second.name().to_string(),
                });
            }
        };
        let unrootable = || MarkupError::RootFieldType {
            message: message.full_name().to_string(),
            field: field.name().to_string(),
        };
        if field.is_list() || field.is_map() || field.containing_oneof().is_some() {
            return Err(unrootable());
        }
        let kind = match field.kind() {
            Kind::String => RootKind::NaturalKey,
            Kind::Message(m) if m.full_name() == UUID => RootKind::Uuid,
            _ => return Err(unrootable()),
        };
        Ok(Some(Root { field, kind }))
    }
}

/// Whether `field` is a list or a map, or its message holds one, at any depth, as
/// an Any may; each message is looked at once, for one may hold itself.
fn may_have_many(field: &FieldDescriptor) -> bool {
    let mut seen = BTreeSet::new();
    let mut fields = vec![field.clone()];
    while let Some(field) = fields.pop() {
        if field.is_list() || field.is_map() {
            return true;
        }
        let Kind::Message(held) = field.kind() else {
            continue;
        };
        if held.full_name() == ANY {
            return true;
        }
        if seen.insert(held.full_name().to_string()) {
            fields.extend(held.fields());
        }
    }
    false
}

/// The declaration of `message` holds or names `type_name`, which it does
/// not take there.
pub(super) fn unresolved(message: &MessageDescriptor, type_name: &str) -> MarkupError {
    MarkupError::Misplaced {
        message: message.full_name().to_string(),
        type_name: type_name.to_string(),
    }
}

/// The messages nested in `message`, the entries of its maps left out.
fn nested(message: &MessageDescriptor) -> impl Iterator<Item = MessageDescriptor> {
    message.child_messages().filter(|m| !m.is_map_entry())
}

/// The message each field of the word `name` of `message` names, in order;
/// none when it has no such word. Refused when a field's type is no message.
fn named(message: &MessageDescriptor, name: &str) -> Result<Vec<MessageDescriptor>, MarkupError> {
    nested(message)
        .filter(|m| m.name() == name)
        .flat_map(|m| m.fields().collect::<Vec<_>>())
        .map(|field| match field.kind() {
            Kind::Message(found) => Ok(found),
            _ => Err(unresolved(message, field.full_name())),
        })
        .collect()
}

/// [`named`], each message once.
pub(super) fn word(
    message: &MessageDescriptor,
    name: &str,
) -> Result<Vec<MessageDescriptor>, MarkupError> {
    let mut once: Vec<MessageDescriptor> = Vec::new();
    for found in named(message, name)? {
        if !once.contains(&found) {
            once.push(found);
        }
    }
    Ok(once)
}

/// The events that the aggregate `marker` declares for `fact`, one of another
/// package: the message nested in it that has the fact's name, and its Emits.
/// Refused where there is none, or a word beside it.
pub(super) fn fact_events(
    marker: &MessageDescriptor,
    fact: &MessageDescriptor,
) -> Result<(MessageDescriptor, Vec<MessageDescriptor>), MarkupError> {
    let undeclared = || MarkupError::FactEventsUndeclared {
        message: marker.full_name().to_string(),
        type_name: fact.full_name().to_string(),
    };
    let declared = nested(marker).find(|n| n.name() == fact.name());
    let declared = declared.ok_or_else(undeclared)?;
    only_words(&declared, &[EMITS], &BTreeSet::new())?;
    if nested(&declared).next().is_none() {
        return Err(undeclared());
    }
    let events = word(&declared, EMITS)?;
    Ok((declared, events))
}

/// `message`, a command, a fact or an event, holding a nested message that is
/// none of `words` and that no field uses (`used`): refused, since a
/// misspelled word would be passed over in silence.
pub(super) fn only_words(
    message: &MessageDescriptor,
    words: &[&str],
    used: &BTreeSet<String>,
) -> Result<(), MarkupError> {
    match nested(message).find(|n| !words.contains(&n.name()) && !used.contains(n.full_name())) {
        Some(stray) => Err(unresolved(message, stray.full_name())),
        None => Ok(()),
    }
}

/// The full name of every message a field of `messages`, or of a message
/// nested in one, has as its type.
pub(super) fn used(messages: &[MessageDescriptor]) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    for message in messages {
        found.extend(message.fields().filter_map(|field| match field.kind() {
            Kind::Message(m) => Some(m.full_name().to_string()),
            _ => None,
        }));
        found.extend(used(&message.child_messages().collect::<Vec<_>>()));
    }
    found
}

/// The value `message` sets of the message option `ext`.
fn value(message: &MessageDescriptor, ext: &ExtensionDescriptor) -> Option<DynamicMessage> {
    let options = message.options();
    if !options.has_extension(ext) {
        return None;
    }
    match options.get_extension(ext).into_owned() {
        Value::Message(value) => Some(value),
        _ => None,
    }
}

/// The fields of `message` marked with the bool option `ext`.
fn marked(ext: &ExtensionDescriptor, message: &MessageDescriptor) -> Vec<FieldDescriptor> {
    (message.fields())
        .filter(|field| {
            let options = field.options();
            options.has_extension(ext)
                && matches!(options.get_extension(ext).as_ref(), Value::Bool(true))
        })
        .collect()
}

fn string_field(message: &DynamicMessage, name: &str) -> String {
    match message.get_field_by_name(name).as_deref() {
        Some(Value::String(s)) => s.clone(),
        _ => String::new(),
    }
}

/// A bool field's value: false when unset or not a bool.
fn bool_field(message: &DynamicMessage, name: &str) -> bool {
    matches!(
        message.get_field_by_name(name).as_deref(),
        Some(Value::Bool(true))
    )
}
