//! `domain.py`: the messages as frozen dataclasses and integer enums, a
//! typed refusal's diagnostic, an event's `from_<command>`.

use prost_reflect::{Kind, MessageDescriptor};

use crate::common::{refusal_key, refusal_reason, wire_name};
use crate::model::ComponentKind;

use super::names::{beside, class, commands, enum_class, fields, is_refusal, member, renamed};
use super::{GENERATED, Unit, capital, reached};

/// The plain type of one value of `kind`, and its zero where it has one.
fn value_type(kind: &Kind) -> (String, Option<String>) {
    match kind {
        Kind::Message(m) => (class(m), None),
        Kind::Enum(e) => {
            let name = enum_class(e);
            let zero = e
                .values()
                .find(|v| v.number() == 0)
                .map(|v| format!("{name}.{}", member(e, v.name())));
            (name, zero)
        }
        Kind::Double | Kind::Float => ("float".to_string(), Some("0.0".to_string())),
        Kind::Bool => ("bool".to_string(), Some("False".to_string())),
        Kind::String => ("str".to_string(), Some("\"\"".to_string())),
        Kind::Bytes => ("bytes".to_string(), Some("b\"\"".to_string())),
        _ => ("int".to_string(), Some("0".to_string())),
    }
}

/// A field's plain type and its default.
fn field_type(field: &prost_reflect::FieldDescriptor) -> (String, String) {
    if let Kind::Message(entry) = field.kind()
        && entry.is_map_entry()
    {
        let (key, _) = value_type(&entry.map_entry_key_field().kind());
        let (value, _) = value_type(&entry.map_entry_value_field().kind());
        return (
            format!("dict[{key}, {value}]"),
            "_field(default_factory=dict)".to_string(),
        );
    }
    let (ty, zero) = value_type(&field.kind());
    if field.is_list() {
        return (format!("tuple[{ty}, ...]"), "()".to_string());
    }
    match zero {
        Some(zero) if !field.supports_presence() => (ty, zero),
        _ => (format!("{ty} | None"), "None".to_string()),
    }
}

/// The name that the default of `field` reads, if it reads one that a field may have:
/// its enum's class, or a map's `dict`.
pub(super) fn read(field: &prost_reflect::FieldDescriptor) -> Option<String> {
    if field.is_map() {
        return Some("dict".to_string());
    }
    let (ty, default) = field_type(field);
    (matches!(field.kind(), Kind::Enum(_)) && default.contains('.')).then_some(ty)
}

/// What an aggregate's decision reads and fails with, re-exported.
const DECISION_REEXPORTS: &str = "# What a decision reads besides its command and state, and the class it\n\
    # fails with, raised, a diagnostic key and its args, never text;\n\
    # re-exported so the logic imports only this module. A business \"no\" is\n\
    # not raised: a decision returns one of its typed refusals.\n\
    # - Bug(key, **args): a defect, never a business answer; the runtime alerts\n\
    #   it and dead-letters the command (ANGZARR_REASON_UNHANDLED_HANDLER_ERROR,\n\
    #   its key and args the cause).\n\
    from angzarr_client.router import Bug as Bug\n\
    from angzarr_client.router import CommandContext as CommandContext\n";

/// `domain.py`'s re-exports of the harness, with the comment saying what
/// each is for: an aggregate's context and the class a decision fails
/// with; or an event handler's page context and its `Bug`, with, when it
/// has a refusal callback, that callback's context (`RefusalContext`).
fn reexports(unit: &Unit) -> String {
    if unit.kind() == ComponentKind::Aggregate {
        return DECISION_REEXPORTS.to_string();
    }
    let refused = unit.refusal.is_some();
    let mut out = String::from(
        "# What a handler reads besides its event (its page's context: the book's\n\
         # cover, the source aggregate and root among it, and the page's sequence),\n",
    );
    if refused {
        out.push_str(
            "# what the refusal callback reads besides the refused command and its\n\
             # refusal (the trigger's page context and the command as it was sent),\n",
        );
    }
    out.push_str(
        "# and the class it fails with, raised, a diagnostic key and its args,\n\
         # never text; re-exported so the logic imports only this module.\n\
         # - Bug(key, **args): a defect; the runtime alerts it\n\
         #   (ANGZARR_REASON_UNHANDLED_HANDLER_ERROR, its key and args the cause).\n\
         from angzarr_client.router import Bug as Bug\n\
         from angzarr_client.router import PageContext as PageContext\n",
    );
    if refused {
        out.push_str("from angzarr_client.router import RefusalContext as RefusalContext\n");
    }
    out
}

/// The helpers of every typed refusal's diagnostic (decision 14.50).
const REFUSAL_HELPERS: &str = "\n\ndef _args(refusal, named) -> dict[str, object]:\n    \
    \"\"\"A typed refusal's diagnostic args: each field it sets, by name, an enum\n    \
    by its member's name; each name as the protos have it, by ``named`` where\n    \
    Python has it otherwise.\n    \
    \"\"\"\n    \
    args = {}\n    \
    for f in dataclasses.fields(refusal):\n        \
    value = getattr(refusal, f.name)\n        \
    if value is None or value == f.default or value in ((), {}):\n            \
    continue\n        \
    if isinstance(value, enum.Enum):\n            \
    value = named.get(f\"{type(value).__name__}.{value.name}\", value.name)\n        \
    args[named.get(f.name, f.name)] = value\n    \
    return args\n";

pub(super) fn domain_py(served: &str, unit: &Unit) -> String {
    let (messages, enums) = reached(unit);
    let refusals: Vec<&MessageDescriptor> =
        messages.iter().filter(|m| is_refusal(unit, m)).collect();
    let maps = messages.iter().any(|m| m.fields().any(|f| f.is_map()));
    let mut out = format!(
        "{GENERATED}\"\"\"{}'s messages as plain Python: frozen dataclasses and\n\
         integer enums, with no protobuf in them. The dispatch converts the wire's\n\
         messages to these and back.\n\"\"\"\n\n\
         from __future__ import annotations\n\n\
         {}import enum\n\
         from dataclasses import dataclass{}\n\n{}",
        capital(served),
        if refusals.is_empty() {
            ""
        } else {
            "import dataclasses\n"
        },
        if maps { ", field as _field" } else { "" },
        reexports(unit),
    );
    for e in &enums {
        out.push_str(&format!("\n\nclass {}(enum.IntEnum):\n", enum_class(e)));
        for v in e.values() {
            out.push_str(&format!("    {} = {}\n", member(e, v.name()), v.number()));
        }
    }
    for m in &messages {
        out.push_str(&format!(
            "\n\n@dataclass(frozen=True)\nclass {}:\n",
            class(m)
        ));
        let fields = fields(unit, m);
        if fields.is_empty() && !refusals.contains(&m) {
            out.push_str("    pass\n");
        }
        for (f, name) in fields {
            let (ty, default) = field_type(&f);
            out.push_str(&format!("    {name}: {ty} = {default}\n"));
        }
        for (command, name) in commands(unit, m) {
            out.push_str(&from_command(unit, m, &command, &name));
        }
        if refusals.contains(&m) {
            out.push_str(&diagnostic(unit, m));
        }
    }
    if !refusals.is_empty() {
        out.push_str(REFUSAL_HELPERS);
    }
    out
}

/// A typed refusal's `key` and `args`: its diagnostic, the generator's.
/// Its key is Rust's for the same refusal ([`crate::refusal_key`]): its
/// full name, then the reason's wire name when it declares a nested
/// `Reason` enum as its `reason`; an unset reason keys as the refusal
/// alone.
fn diagnostic(unit: &Unit, refusal: &MessageDescriptor) -> String {
    let base = refusal_key(refusal.full_name(), None);
    let key = match refusal_reason(refusal) {
        Some(reason) => {
            let enum_type = enum_class(&reason);
            let entries: String = reason
                .values()
                .filter(|v| v.number() != 0)
                .map(|v| {
                    let key = refusal_key(refusal.full_name(), Some(wire_name(&reason, v.name())));
                    format!(
                        "            {enum_type}.{}: {key:?},\n",
                        member(&reason, v.name())
                    )
                })
                .collect();
            format!("{{\n{entries}        }}.get(self.reason, {base:?})")
        }
        None => format!("{base:?}"),
    };
    let named: String = (renamed(unit, refusal).iter())
        .map(|(name, proto)| format!("            {name:?}: {proto:?},\n"))
        .collect();
    let named = match named.as_str() {
        "" => "{}".to_string(),
        named => format!("{{\n{named}        }}"),
    };
    format!(
        "\n    def key(self) -> str:\n        \
         \"\"\"Its diagnostic key: its full name and its reason.\"\"\"\n        \
         return {key}\n\n    \
         def args(self) -> dict[str, object]:\n        \
         \"\"\"Its diagnostic args: the fields it sets.\"\"\"\n        \
         return _args(self, {named})\n",
    )
}

/// The classmethod `name` of `event`, building it from `command`:
/// each field they share by name and Python type copied, every other field
/// a keyword-only parameter, so a missing keyword, or one naming a copied
/// field, is Python's own TypeError.
fn from_command(
    unit: &Unit,
    event: &MessageDescriptor,
    command: &MessageDescriptor,
    name: &str,
) -> String {
    let own = fields(unit, event);
    let given = fields(unit, command);
    let (cls, cmd) = (beside("cls", &own), beside("cmd", &own));
    let mut params = String::new();
    let mut args = String::new();
    let mut keywords = false;
    for (f, field) in &own {
        let (ty, _) = field_type(f);
        let shared = (given.iter()).find(|(c, _)| c.name() == f.name() && field_type(c).0 == ty);
        if let Some((_, theirs)) = shared {
            args.push_str(&format!("            {field}={cmd}.{theirs},\n"));
            continue;
        }
        if !keywords {
            params.push_str("        *,\n");
            keywords = true;
        }
        params.push_str(&format!("        {field}: {ty},\n"));
        args.push_str(&format!("            {field}={field},\n"));
    }
    format!(
        "\n    @classmethod\n    def {name}(\n        {cls},\n        {cmd}: {command},\n        /,\n\
         {params}    ) -> {event}:\n        \
         \"\"\"This event from ``{cmd}``: every field they share copied, the rest given.\n\n        \
         A missing keyword, or one naming a copied field, is a TypeError.\n        \
         \"\"\"\n        return {cls}(\n{args}        )\n",
        command = class(command),
        event = class(event),
    )
}
