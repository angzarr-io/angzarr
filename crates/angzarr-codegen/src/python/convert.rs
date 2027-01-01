//! The converters between the wire's pb2 messages and the plain types,
//! and the tables of them the dispatch reads.

use prost_reflect::{FieldDescriptor, Kind, MessageDescriptor};

use crate::model;

use super::names::{attribute, class, enum_class, fields, keyword};
use super::{Types, Unit, alias, element_kind};

/// The converter names of a message, by its class, as no two have one: `_to_Card`,
/// `_from_Card`.
pub(super) fn converters(m: &MessageDescriptor) -> (String, String) {
    let class = class(m);
    (format!("_to_{class}"), format!("_from_{class}"))
}

/// A message's pb2 class, through its module's alias: `_cards.Card`.
pub(super) fn pb2_class(m: &MessageDescriptor) -> String {
    let local = m
        .full_name()
        .strip_prefix(m.package_name())
        .map_or(m.full_name(), |rest| rest.trim_start_matches('.'));
    (local.split('.')).fold(alias(m), |of, name| attribute(&of, name))
}

/// What reads an enum's number of the wire, which its sender may know and this project
/// not: the message is one that it cannot read then, as in every language.
pub(super) const MEMBER: &str = "\n\ndef _member(kind, number, field):\n    \
    \"\"\"``number`` of the wire as a member of ``kind``. A newer sender may know one that\n    \
    this project does not: what holds it, in ``field``, cannot be read then.\"\"\"\n    \
    try:\n        \
    return kind(number)\n    \
    except ValueError as exc:\n        \
    message, _, name = field.rpartition(\".\")\n        \
    raise _az.any_decode_error(f\"/{message}\", ValueError(f\"{name}: {exc}\")) from exc\n";

/// What writes an enum's member as the wire's number. A member of another enum has one too,
/// which there says something else. Its answer has no type, for the wire's own is not one
/// that a member's value has.
pub(super) const NUMBER: &str = "\n\ndef _number(kind, value, field) -> _Any:\n    \
    \"\"\"``value``, a member of ``kind``, as the wire has it in ``field``; one of another\n    \
    enum is refused.\"\"\"\n    \
    if not isinstance(value, kind):\n        \
    given = type(value).__name__\n        \
    raise _az.Bug(\"enum-member-of-another\", field=field, given=given)\n    \
    return int(value)\n";

/// What reads and what writes a time that a message always has: one without it was made by a mistake, and
/// a time made up for it would be taken for what the sender said.
pub(super) const THERE: &str = "\n\ndef _there(pb, name):\n    \
    \"\"\"The time ``name`` of ``pb``, which cannot be read without it.\"\"\"\n    \
    if not pb.HasField(name):\n        \
    raise _az.any_decode_error(f\"/{pb.DESCRIPTOR.full_name}\", ValueError(f\"{name}: not set\"))\n    \
    return getattr(pb, name)\n\n\n\
    def _said(time, field):\n    \
    \"\"\"``time``, which the message always has in ``field``.\"\"\"\n    \
    if time is None:\n        \
    raise _az.Bug(\"field-empty\", field=field)\n    \
    return time\n";

/// What converts one value of `field`, wire to plain and plain to wire, each what a call
/// has before the value and after it; none for one that is the same on both sides.
struct Conversion {
    to: (String, String),
    from: (String, String),
}

impl Conversion {
    fn of(field: &FieldDescriptor) -> Option<Conversion> {
        let call = |function: &str| (format!("{function}("), ")".to_string());
        let (to, from) = match element_kind(field) {
            Kind::Message(m) if m.full_name() == model::TIMESTAMP => {
                (call("_az.from_timestamp"), call("_az.to_timestamp"))
            }
            Kind::Message(m) if m.full_name() == model::DURATION => {
                (call("_az.from_duration"), call("_az.to_duration"))
            }
            Kind::Message(m) => {
                let (to, from) = converters(&m);
                (call(&to), call(&from))
            }
            Kind::Enum(e) => {
                let of = |function| {
                    let opening = format!("{function}(_d.{}, ", enum_class(&e));
                    (opening, format!(", \"{}\")", field.full_name()))
                };
                (of("_member"), of("_number"))
            }
            _ => return None,
        };
        Some(Conversion { to, from })
    }

    fn to(&self, wire: &str) -> String {
        format!("{}{wire}{}", self.to.0, self.to.1)
    }

    fn from(&self, value: &str) -> String {
        format!("{}{value}{}", self.from.0, self.from.1)
    }
}

/// `field`'s two conversions, wire to plain and plain to wire, of the whole of it: `wire`
/// and `value` read it on either side.
fn conversions(
    types: &Types,
    field: &FieldDescriptor,
    wire: &str,
    value: &str,
) -> (String, String) {
    // A message's absence is None, and so is an `optional` field's: None back to the pb2
    // constructor leaves the field unset.
    let there = format!("if pb.HasField({:?}) else None", field.name());
    let each = Conversion::of(field);
    match (&each, field.is_map(), field.is_list()) {
        (None, true, _) => (format!("dict({wire})"), format!("dict({value})")),
        (None, _, true) => (format!("tuple({wire})"), format!("list({value})")),
        (None, ..) if field.supports_presence() => (format!("{wire} {there}"), value.to_string()),
        (None, ..) => (wire.to_string(), value.to_string()),
        (Some(each), true, _) => (
            format!("{{k: {} for k, v in {wire}.items()}}", each.to("v")),
            format!("{{k: {} for k, v in {value}.items()}}", each.from("v")),
        ),
        (Some(each), _, true) => (
            format!("tuple({} for v in {wire})", each.to("v")),
            format!("[{} for v in {value}]", each.from("v")),
        ),
        (Some(each), ..) if types.always_there(field) => (
            each.to(&format!("_there(pb, {:?})", field.name())),
            each.from(&format!("_said({value}, {:?})", field.full_name())),
        ),
        (Some(each), ..) if field.supports_presence() => (
            format!("{} {there}", each.to(wire)),
            format!("None if {value} is None else {}", each.from(value)),
        ),
        (Some(each), ..) => (each.to(wire), each.from(value)),
    }
}

/// The two converters of one message, wire to plain and plain to wire.
pub(super) fn converter_pair(unit: &Unit, m: &MessageDescriptor) -> String {
    let plain = format!("_d.{}", class(m));
    let (to, from) = converters(m);
    let mut to_args = String::new();
    let mut from_args = String::new();
    for (f, name) in fields(&unit.types, m) {
        let (into, out) = conversions(
            &unit.types,
            &f,
            &attribute("pb", f.name()),
            &format!("value.{name}"),
        );
        to_args.push_str(&format!("        {name}={into},\n"));
        from_args.push_str(&format!("        {},\n", keyword(f.name(), &out)));
    }
    format!(
        "\n\ndef {to}(pb) -> {plain}:\n    return {plain}(\n{to_args}    )\n\n\n\
         def {from}(value: {plain}):\n    return {}(\n{from_args}    )\n",
        pb2_class(m),
    )
}

/// `# {doc}\nNAME = {\n    _d.X: _from_x,\n}\n`: each plain type of
/// `messages`, and its converter to the wire.
pub(super) fn table(doc: &str, name: &str, messages: &[MessageDescriptor]) -> String {
    let entries: String = messages
        .iter()
        .map(|m| {
            let (_, from) = converters(m);
            format!("    _d.{}: {from},\n", class(m))
        })
        .collect();
    format!("\n\n# {doc}\n{name} = {{\n{entries}}}\n")
}

/// `# {doc}\nNAME = {\n    "x.v1.X": (_x_pb2.X, _to_X),\n}\n`: each of `messages` by its
/// full name, with its wire type and its converter to the plain type.
pub(super) fn wire_table(doc: &str, name: &str, messages: &[MessageDescriptor]) -> String {
    let entries: String = messages
        .iter()
        .map(|m| {
            let (to, _) = converters(m);
            format!("    \"{}\": ({}, {to}),\n", m.full_name(), pb2_class(m))
        })
        .collect();
    format!("\n\n# {doc}\n{name} = {{\n{entries}}}\n")
}
