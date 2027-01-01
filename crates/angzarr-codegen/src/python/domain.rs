//! `domain.py`: the messages as frozen dataclasses and integer enums, a
//! typed refusal's diagnostic, an event's `from_<command>`.

use prost_reflect::{EnumDescriptor, Kind, MessageDescriptor};

use crate::common::{refusal_key, refusal_reason, wire_name};
use crate::model::{self, ComponentKind};

use super::names::{
    self, beside, class, commands, declared_class, declared_enum, enum_class, fields, given,
    is_refusal, member, renamed,
};
use super::{GENERATED, Types, Unit, capital, element_kind, reached};

/// The plain type of one value of `kind`, as `types` declare it, and its zero where it has
/// one.
fn value_type(types: &Types, kind: &Kind) -> (String, Option<String>) {
    match kind {
        Kind::Message(m) if m.full_name() == model::TIMESTAMP => ("_datetime".to_string(), None),
        Kind::Message(m) if m.full_name() == model::DURATION => ("_timedelta".to_string(), None),
        Kind::Message(m) => (declared_class(types, m), None),
        Kind::Enum(e) => {
            let name = declared_enum(types, e);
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

/// What stands before the first time of a message that always has it.
const ALWAYS_THERE: &str = "    \
    # Always there, as its proto does not say `optional`. A time that is added to a message\n    \
    # whose events are stored already needs that: one without it cannot be read.\n";

/// A field's plain type and its default; none of one that its message always has, which
/// whoever makes the message gives.
fn field_type(types: &Types, field: &prost_reflect::FieldDescriptor) -> (String, Option<String>) {
    if let Kind::Message(entry) = field.kind()
        && entry.is_map_entry()
    {
        let (key, _) = value_type(types, &entry.map_entry_key_field().kind());
        let (value, _) = value_type(types, &entry.map_entry_value_field().kind());
        return (
            format!("dict[{key}, {value}]"),
            Some("_field(default_factory=dict)".to_string()),
        );
    }
    let (ty, zero) = value_type(types, &field.kind());
    if field.is_list() {
        return (format!("tuple[{ty}, ...]"), Some("()".to_string()));
    }
    if types.always_there(field) {
        return (ty, None);
    }
    match zero {
        Some(zero) if !field.supports_presence() => (ty, Some(zero)),
        _ => (format!("{ty} | None"), Some("None".to_string())),
    }
}

/// The name that the default of `field` reads, if it reads one that a field may have:
/// its enum's class, or a map's `dict`.
pub(super) fn read(types: &Types, field: &prost_reflect::FieldDescriptor) -> Option<String> {
    if field.is_map() {
        return Some("dict".to_string());
    }
    let (ty, default) = field_type(types, field);
    let of_its_class = default.is_some_and(|default| default.contains('.'));
    (matches!(field.kind(), Kind::Enum(_)) && of_its_class).then_some(ty)
}

/// The client's names that `domain.py` re-exports for the logic of `unit`: what its
/// functions read and answer beside its messages, and what they raise.
pub(super) fn library(unit: &Unit) -> Vec<&'static str> {
    let mut names = vec!["Bug", "RetryableBug", "RetryableStatus"];
    names.extend(match unit.kind() {
        ComponentKind::Aggregate => ["CommandContext", "PageContext", "end_stream"].as_slice(),
        ComponentKind::Policy => &["PolicyContext", "StreamRoot"],
        ComponentKind::Projector => &["ProjectionContext", "StreamRoot"],
        ComponentKind::Reactor => &["ReactorContext", "StreamRoot"],
        ComponentKind::Ingester => unreachable!("no project has an ingester"),
    });
    if unit.is_judged() {
        names.extend(["Deliver", "Skip"]);
    }
    if unit.kind() == ComponentKind::Policy && unit.refusal.is_some() {
        names.push("RefusalContext");
    }
    if unit.has_alarms() {
        names.extend(["Alarm", "CancelledAlarm", "alarm", "cancel_alarm"]);
    }
    names.sort_unstable();
    names
}

/// `domain.py`'s re-exports of the client, with the comment saying what they are.
fn reexports(unit: &Unit) -> String {
    let [bug, retryable, status] =
        ["Bug", "RetryableBug", "RetryableStatus"].map(|name| given(unit, name));
    let mut out = format!(
        "# What the logic reads and answers beside its messages, and what it raises for a\n\
         # defect, a key and its args, never text; re-exported so that it imports only this\n\
         # module.\n\
         # - {bug}(key, **args): no repeat mends it.\n\
         # - {retryable}(key, status, **args): it may pass, as a database that is down\n\
         #   does; its status is one of {status}.\n\
         # Neither is a kind of the other, so an `except` of one lets the other through; and\n\
         # any other exception that leaves a function is a crash, which no repeat mends.\n",
    );
    if unit.kind() == ComponentKind::Aggregate {
        out.push_str(
            "# A business \"no\" is not raised: a decision returns one of its typed refusals.\n",
        );
    }
    let names = library(unit)
        .into_iter()
        .map(|name| (name, given(unit, name)));
    let names: Vec<(&str, String)> = names.collect();
    if names.iter().any(|(name, here)| name != here) {
        out.push_str(
            "# What angzarr calls as one of the messages is called has `Angzarr` before it here.\n",
        );
    }
    for (name, here) in &names {
        // It has a type of its own here.
        let here = if *name == END { "_end_stream" } else { here };
        out.push_str(&format!("from angzarr.router import {name} as {here}\n"));
    }
    out
}

/// What ends an aggregate's stream, by its name.
const END: &str = "end_stream";

/// Its function, typed so that a type checker takes its answer among any decision's events.
const END_STREAM: &str = "\n\ndef {END}() -> _Any:\n    \
    \"\"\"What a decision, or the record of a fact, answers last of its events to end its\n    \
    stream, which takes nothing after it and is not opened again.\"\"\"\n    \
    return _end_stream()\n";

/// The members of each oneof of `message` that it was declared with, by their names in
/// Python: those of which the wire holds one.
fn oneofs(types: &Types, message: &MessageDescriptor) -> Vec<Vec<String>> {
    let fields = fields(types, message);
    let named = |member: prost_reflect::FieldDescriptor| {
        let field = fields.iter().find(|(field, _)| *field == member);
        field.map(|(_, name)| name.clone())
    };
    let declared = message.oneofs().filter(|oneof| !oneof.is_synthetic());
    let members = declared.map(|oneof| oneof.fields().filter_map(named).collect::<Vec<_>>());
    members.filter(|members| members.len() > 1).collect()
}

/// Whether one of `messages` has a oneof.
fn holds_oneof(types: &Types, messages: &[MessageDescriptor]) -> bool {
    messages.iter().any(|m| !oneofs(types, m).is_empty())
}

/// What a class says of its `oneofs`, in its doc.
fn only_one(oneofs: &[Vec<String>]) -> String {
    let said = oneofs.iter().map(|members| {
        let mut names: Vec<String> = members.iter().map(|name| format!("``{name}``")).collect();
        let last = names.pop().unwrap_or_default();
        format!("Only one of {} and {last} may be set.", names.join(", "))
    });
    let said = crate::common::wrap(&said.collect::<Vec<_>>().join(" "), 75);
    let mut doc = "    \"\"\"".to_string();
    doc.push_str(&said.replace('\n', "\n    "));
    doc.push_str(if said.contains('\n') { "\n    " } else { "" });
    doc.push_str("\"\"\"\n\n");
    doc
}

/// The refusal of a message made with more than one of a oneof's members, of `oneofs`.
fn checks(oneofs: &[Vec<String>]) -> String {
    let checks = oneofs.iter().map(|members| {
        let names: Vec<String> = members.iter().map(|name| format!("{name:?}")).collect();
        super::layout::call(8, "_only_one", &format!("self, {}", names.join(", ")))
    });
    format!(
        "\n    def __post_init__(self) -> None:\n{}",
        checks.collect::<String>()
    )
}

/// What a class with a oneof is checked by as it is made.
const ONLY_ONE: &str = "\n\ndef _only_one(message, *names) -> None:\n    \
    \"\"\"Refuses ``message`` where more than one of its fields ``names`` is set: the wire\n    \
    would hold the last alone.\"\"\"\n    \
    if sum(getattr(message, name) is not None for name in names) > 1:\n        \
    fields = \", \".join(names)\n        \
    raise _Bug(\"oneof-set-twice\", message=type(message).__name__, fields=fields)\n";

/// A choice of types that `domain.py` has a name for, as Rust has it.
pub(super) struct Choice {
    pub(super) name: String,
    /// What it is of, by its full name: the input.
    pub(super) of: String,
    types: Vec<String>,
}

/// The choices that an aggregate's decisions answer with: what each input emits, and what
/// it refuses with, where there are several.
pub(super) fn choices(unit: &Unit) -> Vec<Choice> {
    let mut choices = Vec::new();
    for input in &unit.component.inputs {
        let emits = (names::emits(&unit.component, input), &input.emits);
        let refuses = (names::refuses(&input.message), &input.refuses);
        for (name, types) in [emits, refuses] {
            if types.len() > 1 {
                choices.push(Choice {
                    name,
                    of: input.message.full_name().to_string(),
                    types: types.iter().map(class).collect(),
                });
            }
        }
    }
    choices
}

/// `NAME = A | B`, one type a line where that is too long for one.
fn choice(choice: &Choice) -> String {
    let line = format!("{} = {}", choice.name, choice.types.join(" | "));
    if line.len() <= super::WIDTH {
        return format!("{line}\n");
    }
    format!(
        "{} = (\n    {}\n)\n",
        choice.name,
        choice.types.join("\n    | ")
    )
}

/// The imports from Python's own library of a module that declares `messages`, a
/// `refusing` one among them or not.
fn stdlib(messages: &[MessageDescriptor], refusing: bool, any: bool) -> String {
    let holds = |full: &str| {
        (messages.iter().flat_map(MessageDescriptor::fields))
            .any(|f| matches!(element_kind(&f), Kind::Message(m) if m.full_name() == full))
    };
    let maps = messages.iter().any(|m| m.fields().any(|f| f.is_map()));
    let mut out = String::new();
    for (used, line) in [
        (refusing, "import dataclasses\n"),
        (true, "import enum\n"),
        (!maps, "from dataclasses import dataclass\n"),
        (maps, "from dataclasses import dataclass, field as _field\n"),
        (
            holds(model::TIMESTAMP),
            "from datetime import datetime as _datetime\n",
        ),
        (
            holds(model::DURATION),
            "from datetime import timedelta as _timedelta\n",
        ),
        (any, "from typing import Any as _Any\n"),
    ] {
        if used {
            out.push_str(line);
        }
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

/// What a module of the plain types says of them.
const PLAIN: &str = "messages as plain Python: frozen dataclasses, built with\n\
     named arguments, and integer enums, with no protobuf in them. The dispatch\n\
     converts the wire's messages to these and back. A time is a ``datetime`` in UTC:\n\
     one without its zone is refused, and what is finer than a microsecond is cut off.\n";

/// `domain.py` of a project of one component: its types, what its logic reads and answers
/// beside them, and its choices.
pub(super) fn domain_py(unit: &Unit) -> String {
    let (messages, enums) = reached(unit);
    let classes = Classes::of(&unit.types, &messages);
    let mut out = format!(
        "{GENERATED}\"\"\"{}'s {PLAIN}\"\"\"\n\n\
         from __future__ import annotations\n\n\
         {}\n{}{}",
        capital(&unit.served),
        stdlib(
            &messages,
            classes.refuse(),
            unit.kind() == ComponentKind::Aggregate
        ),
        reexports(unit),
        classes.bug(),
    );
    if unit.kind() == ComponentKind::Aggregate {
        out.push_str(&END_STREAM.replace("{END}", &given(unit, END)));
    }
    out.push_str(&classes.declared(&enums));
    out.push_str(&named_choices(unit));
    out.push_str(&classes.helpers());
    out
}

/// `domain.py` of a component of an application: as [`domain_py`], its types those of the
/// module `messages` that all the components have, a dot before it for each folder up.
pub(super) fn imported_py(unit: &Unit, messages: &str) -> String {
    let (reached, enums) = reached(unit);
    let mut names: Vec<(String, String)> = (reached.iter())
        .map(|m| (declared_class(&unit.types, m), class(m)))
        .chain((enums.iter()).map(|e| (declared_enum(&unit.types, e), enum_class(e))))
        .collect();
    names.sort();
    let names = names.into_iter();
    let names: String = names
        .map(|(theirs, here)| format!("    {theirs} as {here},\n"))
        .collect();
    let of = capital(&unit.served);
    let mut out = format!(
        "{GENERATED}\"\"\"What {served} reads and answers: its messages, which every part of the\n\
         application has from one module, and what angzarr gives beside them.\n\
         \"\"\"\n\nfrom __future__ import annotations\n\n",
        served = of.replacen("The ", "the ", 1),
    );
    let ends = unit.kind() == ComponentKind::Aggregate;
    if ends {
        out.push_str("from typing import Any as _Any\n\n");
    }
    out.push_str(&reexports(unit));
    if !names.is_empty() {
        out.push_str(&format!("from {messages} import (\n{names})\n"));
    }
    if ends {
        out.push_str(&END_STREAM.replace("{END}", &given(unit, END)));
    }
    out.push_str(&named_choices(unit));
    out
}

/// The module that all the components of an application have their types from: `messages`
/// and `enums`, as `types` declare them.
pub(super) fn messages_py(
    types: &Types,
    messages: &[MessageDescriptor],
    enums: &[EnumDescriptor],
) -> String {
    let classes = Classes::of(types, messages);
    format!(
        "{GENERATED}\"\"\"The application's {PLAIN}\"\"\"\n\n\
         from __future__ import annotations\n\n{}\n{}{}{}",
        stdlib(messages, classes.refuse(), false),
        classes.bug(),
        classes.declared(enums),
        classes.helpers(),
    )
}

/// The choices of `unit`'s decisions, each by its name.
fn named_choices(unit: &Unit) -> String {
    let choices = choices(unit);
    if choices.is_empty() {
        return String::new();
    }
    let of = "\n\n# What a decision may answer, where that is one of several.\n";
    std::iter::once(of.to_string())
        .chain(choices.iter().map(choice))
        .collect()
}

/// The classes of the plain types of `messages`.
struct Classes<'a> {
    types: &'a Types,
    messages: &'a [MessageDescriptor],
}

impl<'a> Classes<'a> {
    fn of(types: &'a Types, messages: &'a [MessageDescriptor]) -> Classes<'a> {
        Classes { types, messages }
    }

    /// Whether one of them is a typed refusal.
    fn refuse(&self) -> bool {
        (self.messages.iter()).any(|m| is_refusal(self.types, m))
    }

    /// The import of what a message with a oneof is refused by.
    fn bug(&self) -> &'static str {
        match holds_oneof(self.types, self.messages) {
            true => "from angzarr.router import Bug as _Bug\n",
            false => "",
        }
    }

    /// The class of each of `enums`, then of each message.
    fn declared(&self, enums: &[EnumDescriptor]) -> String {
        let mut out = String::new();
        for e in enums {
            let class = declared_enum(self.types, e);
            out.push_str(&format!("\n\nclass {class}(enum.IntEnum):\n"));
            for v in e.values() {
                out.push_str(&format!("    {} = {}\n", member(e, v.name()), v.number()));
            }
        }
        out.extend(self.messages.iter().map(|m| self.message(m)));
        out
    }

    /// The class of `m`.
    fn message(&self, m: &MessageDescriptor) -> String {
        let (types, refuses) = (self.types, is_refusal(self.types, m));
        let class = declared_class(types, m);
        let mut out = format!("\n\n@dataclass(frozen=True, kw_only=True)\nclass {class}:\n");
        let (fields, oneofs) = (fields(types, m), oneofs(types, m));
        if !oneofs.is_empty() {
            out.push_str(&only_one(&oneofs));
        }
        if fields.is_empty() && !refuses {
            out.push_str("    pass\n");
        }
        let first = fields.iter().position(|(f, _)| types.always_there(f));
        for (at, (f, name)) in fields.into_iter().enumerate() {
            if first == Some(at) {
                out.push_str(ALWAYS_THERE);
            }
            let (ty, default) = field_type(types, &f);
            let default = default.map_or(String::new(), |default| format!(" = {default}"));
            out.push_str(&format!("    {name}: {ty}{default}\n"));
        }
        if !oneofs.is_empty() {
            out.push_str(&checks(&oneofs));
        }
        for (command, name) in commands(types, m) {
            out.push_str(&from_command(types, m, &command, &name));
        }
        if refuses {
            out.push_str(&diagnostic(types, m));
        }
        out
    }

    /// The functions that the classes call.
    fn helpers(&self) -> String {
        let mut out = String::new();
        if holds_oneof(self.types, self.messages) {
            out.push_str(ONLY_ONE);
        }
        if self.refuse() {
            out.push_str(REFUSAL_HELPERS);
        }
        out
    }
}

/// A typed refusal's `key` and `args`: its diagnostic, the generator's.
/// Its key is Rust's for the same refusal ([`crate::refusal_key`]): its
/// full name, then the reason's wire name when it declares a nested
/// `Reason` enum as its `reason`; an unset reason keys as the refusal
/// alone.
fn diagnostic(types: &Types, refusal: &MessageDescriptor) -> String {
    let base = refusal_key(refusal.full_name(), None);
    let key = match refusal_reason(refusal) {
        Some(reason) => {
            let enum_type = declared_enum(types, &reason);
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
    let named: String = (renamed(types, refusal).iter())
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
    types: &Types,
    event: &MessageDescriptor,
    command: &MessageDescriptor,
    name: &str,
) -> String {
    let own = fields(types, event);
    let theirs = fields(types, command);
    let (cls, cmd) = (beside("cls", &own), beside("cmd", &own));
    let mut params = String::new();
    let mut args = String::new();
    let mut keywords = false;
    for (f, field) in &own {
        let (ty, _) = field_type(types, f);
        let shared =
            (theirs.iter()).find(|(c, _)| c.name() == f.name() && field_type(types, c).0 == ty);
        if let Some((_, same)) = shared {
            args.push_str(&format!("            {field}={cmd}.{same},\n"));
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
        command = declared_class(types, command),
        event = declared_class(types, event),
    )
}
