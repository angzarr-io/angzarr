//! `client.py`: the client of an aggregate (`<Aggregate>Client`), a method for each command
//! and fact that it takes, over what all the clients of an application are made of
//! (`_client.py`). It speaks in the plain types: a command is answered `Accepted`, with its
//! events, or with one of the refusals that it names.

use std::collections::BTreeSet;

use prost_reflect::MessageDescriptor;

use crate::model::{Input, RootKind};

use super::convert::{converters, pb2_class};
use super::dispatch::pb2_imports;
use super::layout::{head, wrap};
use super::logic::{emitted, import, refused};
use super::names::{class, client_method, fields};
use super::{GENERATED, Unit};

/// `_client.py`, which is the same in every application.
pub(super) const CLIENT: &str = include_str!("app/client.py");

/// The client of `unit`, an aggregate of an application.
pub(super) fn client_py(unit: &Unit) -> String {
    let aggregate = &unit.component.aggregate;
    let inputs = &unit.component.inputs;
    let mut types = BTreeSet::new();
    for input in inputs {
        types.insert(class(&input.message));
        types.extend(emitted(unit, input));
        types.extend(refused(input));
    }
    types.extend(unit.component.events.iter().map(class));
    let mut name = format!("{}Client", unit.component.name);
    while types.contains(&name) {
        name.push('_');
    }
    let here = unit.place.module("client");
    let (by_call, by_line) = pb2_imports(unit, &here[..here.len() - 1]);
    let importlib = if by_call.is_empty() {
        ""
    } else {
        "import importlib\n"
    };
    let doc = wrap(&format!(
        "\"\"\"{name}: sends ``{aggregate}`` its commands and facts, from a program of its own \
         or a test, and reads its streams.",
    ));
    let mut out = format!(
        "{GENERATED}{doc}\n\"\"\"\n\nfrom __future__ import annotations\n\n\
         {importlib}from typing import Any as _Any\nfrom typing import Never as _Never\n\
         from typing import Unpack as _Unpack\n\
         from uuid import UUID as _UUID\n\n\
         from .. import _client\nfrom . import dispatch as _wire\n{by_line}{}{by_call}",
        import(".domain", &types),
    );
    let events = (inputs.iter().flat_map(|input| &input.emits)).cloned();
    out.push_str(&table("Each event that it may record.", "_EVENTS", events));
    let refusals = (inputs.iter().flat_map(|input| &input.refuses)).cloned();
    out.push_str(&table("Each refusal of a command.", "_REFUSALS", refusals));
    let class_doc = crate::common::wrap(
        &format!(
            "\"\"\"The calls to ``{aggregate}``: ``with {name}.connect(\"127.0.0.1:1310\") as \
             client:``."
        ),
        75,
    );
    out.push_str(&format!(
        "\n\nclass {name}(_client.Client):\n    {}\"\"\"\n",
        class_doc.replace('\n', "\n    ")
    ));
    out.extend(inputs.iter().map(|input| method(unit, input)));
    out.push_str(&read_stream(unit));
    out
}

/// The method that reads a stream back; none of an aggregate that records nothing. Where
/// its commands name a stream by a key, the stream is asked for by that too.
fn read_stream(unit: &Unit) -> String {
    let component = &unit.component;
    if component.events.is_empty() {
        return String::new();
    }
    let roots = component
        .inputs
        .iter()
        .filter_map(|input| input.root.as_ref());
    let keyed = roots
        .into_iter()
        .any(|root| root.kind == RootKind::NaturalKey);
    let (root, by) = match keyed {
        true => ("_UUID | str", "``root``, its id or its key"),
        false => ("_UUID", "``root``"),
    };
    let of = [
        "self".to_string(),
        format!("root: {root}"),
        "*".to_string(),
        "timeout: float = 30.0".to_string(),
    ];
    let returns = format!(
        "tuple[_client.Envelope[{}], ...]",
        super::logic::recorded(unit)
    );
    let doc = crate::common::wrap(
        &format!(
            "\"\"\"The events of the stream of {by}, in order; none of one that nobody wrote to, \
             or that is deleted. **Warning:** there are none either, and no error, where \
             ``expose`` in ``angzarr.yaml`` keeps the aggregate from this caller. \
             ``{}().fold`` makes the state of them. An event that cannot be read is an \
             error, and never left out.\"\"\"",
            super::logic::default_class(unit)
        ),
        75,
    );
    format!(
        "\n{}\n        {}\n        stream = _client.stream_of({:?}, root)\n        \
         return self._read(stream, _EVENTS, timeout)\n",
        head(4, "def read_stream", &of, &returns, ""),
        doc.replace('\n', "\n        "),
        component.aggregate,
    )
}

/// `# {doc}\n{name} = {..}`: each of `messages` once, by its full name, with its type on the
/// wire and what makes it plain.
fn table(doc: &str, name: &str, messages: impl Iterator<Item = MessageDescriptor>) -> String {
    let mut known: Vec<MessageDescriptor> = Vec::new();
    for message in messages {
        if !known.contains(&message) {
            known.push(message);
        }
    }
    let entries = known.iter().map(|m| {
        let (to, _) = converters(m);
        format!(
            "    \"{}\": ({}, _wire.{to}),\n",
            m.full_name(),
            pb2_class(m)
        )
    });
    let entries: String = entries.collect();
    let of = if entries.is_empty() {
        "{}".to_string()
    } else {
        format!("{{\n{entries}}}")
    };
    format!("\n# {doc}\n{name}: _client.Messages = {of}\n")
}

/// The method that sends `input`.
fn method(unit: &Unit, input: &Input) -> String {
    let aggregate = &unit.component.aggregate;
    let ty = class(&input.message);
    let (what, params, id) = match input.fact {
        true => ("fact", ["fact", "fact_id"], fact_id(input)),
        false => ("command", ["command", "command_id"], "command_id: _UUID"),
    };
    let [message, its_id] = params;
    let options = if input.fact {
        "Options"
    } else {
        "CommandOptions"
    };
    let mut of = vec!["self".to_string()];
    let (stream, to) = match &input.root {
        None => {
            of.push("root: _UUID".to_string());
            (format!("({aggregate:?}, root)"), "``root``".to_string())
        }
        Some(root) => {
            let fields = fields(&unit.types, &input.message);
            let field = fields.iter().find(|(field, _)| *field == root.field);
            let field = field.map_or(root.field.name(), |(_, name)| name.as_str());
            let to = match root.kind {
                RootKind::NaturalKey => format!("the key in ``{field}``"),
                RootKind::Uuid => format!("``{field}``"),
            };
            (
                format!("_client.stream_of({aggregate:?}, {message}.{field})"),
                to,
            )
        }
    };
    of.extend([format!("{message}: {ty}"), "*".to_string(), id.to_string()]);
    of.push(format!("**options: _Unpack[_client.{options}]"));
    let events = emitted(unit, input).unwrap_or_else(|| "_Never".to_string());
    let accepted = format!("_client.Accepted[{events}]");
    let returns = std::iter::once(accepted).chain(refused(input));
    let returns = returns.collect::<Vec<_>>().join(" | ");
    let signature = head(
        4,
        &format!("def {}", client_method(&input.message)),
        &of,
        &returns,
        "",
    );
    let (send, answers) = match input.fact {
        true => ("self._fact", "_EVENTS"),
        false => ("self._command", "(_EVENTS, _REFUSALS)"),
    };
    let (_, from) = converters(&input.message);
    format!(
        "\n{signature}\n        \"\"\"Sends the {what} ``{ty}`` to the stream of {to}.\"\"\"\n        \
         answer: _Any = {send}(\n            {stream},\n            _wire.{from}({message}),\n            \
         {its_id},\n            options,\n            {answers},\n        )\n        return answer\n",
    )
}

/// The argument of a fact's id, its sender's name for it: one whose type marks the parts of
/// its id needs none.
fn fact_id(input: &Input) -> &'static str {
    match input.id_parts.is_empty() {
        true => "fact_id: str",
        false => "fact_id: str | None = None",
    }
}
