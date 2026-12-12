//! The dispatch (`_gen/.../<component>_angzarr.py`): the router binding's
//! wire calls converted to calls on the logic, by kind.

use std::collections::BTreeSet;

use prost_reflect::MessageDescriptor;

use crate::common::snake;
use crate::model::{ComponentKind, Input};

use super::convert::{converter_pair, converters, pb2_class, table};
use super::layout::{call, head, wrap};
use super::logic::logic_name;
use super::{
    GENERATED, PythonApp, RefusalPath, Unit, alias, dispatch_package, pb2_module, reached,
    relative, relative_module,
};

/// The dispatch's table type, by kind: the client's public dispatch.
fn dispatch_type(kind: ComponentKind) -> &'static str {
    match kind {
        ComponentKind::Aggregate => "AggregateDispatch",
        ComponentKind::ProcessManager => "ProcessManagerDispatch",
        ComponentKind::Policy => "PolicyDispatch",
        ComponentKind::Projector => "ProjectorDispatch",
    }
}

/// What a dispatch does, for its doc, by kind.
fn dispatch_doc(unit: &Unit, package: &str, logic: &str) -> String {
    let name = &unit.component.name;
    let refusal = if unit.refusal.is_some() {
        " The refusal of a command it sent is converted into its one callback's \
         arguments (the command and its typed refusal), and the callback's answer \
         back as its reactions' is."
    } else {
        ""
    };
    let what = match unit.kind() {
        ComponentKind::Aggregate => "and converts what it returns back: a decision's list of \
             events into the events it records, or its typed refusal into the client's \
             ``Refused``, a fact's list of events into the events it records, a fold's \
             next state into the state."
            .to_string(),
        ComponentKind::ProcessManager => format!(
            "and converts what it returns back: a reaction's ``Reaction``, its own \
             events into the events it records and each output, with its destination \
             root, into a command or a fact, in the arm its destination declares; a \
             fold's next state into the state.{refusal}"
        ),
        ComponentKind::Policy => format!(
            "and converts what it returns back: each output, with its destination \
             root, into a command or a fact, in the arm its destination declares (a \
             fact it records and never refuses).{refusal}"
        ),
        ComponentKind::Projector => "runs its coroutine on the dispatch's event loop, and \
             converts the projection it returns back."
            .to_string(),
    };
    let doc = wrap(&format!(
        "\"\"\"The {name}'s dispatch for the router binding, the client's public \
         ``{}``: each entry decodes the wire payload, converts it to the plain types \
         (:mod:`{package}._gen.domain`), calls ``{logic}``, {what} A hand-written \
         dispatch built on the same public API may be hosted in its place, from \
         ``__main__.py``.",
        dispatch_type(unit.kind()),
    ));
    format!("{doc}\n\"\"\"\n")
}

/// The events a decision, a fact's record or a process manager's reaction
/// returns, a list (decision 14.75), on the wire.
const WIRE_EVENTS: &str = "\n\ndef _wire(result) -> list:\n    \
    return [_EVENTS[type(event)](event) for event in result or ()]\n";

/// A decision's result refused, when it is a typed refusal: the client's
/// `Refused`, an OK answer whose body is the refusal (decision 14.95).
const DECIDED: &str = "\n\ndef _decided(result) -> list:\n    \
    to_wire = _REFUSALS.get(type(result))\n    \
    if to_wire is not None:\n        \
    raise _az.Refused(to_wire(result))\n    \
    return _wire(result)\n";

/// An event handler's outputs on the wire: each `(root, output)` the
/// client's `command` or `fact`, in the arm its destination declares
/// (decision 14.69).
const OUTPUTS: &str = "\n\ndef _outputs(result) -> list:\n    \
    \"\"\"Each output, to its root, a command or a fact as its destination\n    \
    declares it.\n    \
    \"\"\"\n    \
    outputs = []\n    \
    for root, output in result or ():\n        \
    uuid = _t.UUID(value=root)\n        \
    to_wire = _COMMANDS.get(type(output))\n        \
    if to_wire is not None:\n            \
    outputs.append(_az.command(uuid, to_wire(output)))\n        \
    else:\n            \
    outputs.append(_az.fact(uuid, _SENT_FACTS[type(output)](output)))\n    \
    return outputs\n";

/// A process manager's `Reaction` on the wire: its events and its outputs.
const REACTION: &str = "\n\ndef _reaction(result) -> _az.Reaction:\n    \
    \"\"\"The reaction's own events and its outputs, on the wire.\"\"\"\n    \
    return _az.Reaction(events=_wire(result.events), outputs=_outputs(result.outputs))\n";

/// The event loop a projector's coroutines run on.
const EVENT_LOOP: &str = "\n\n# The logic's coroutines run on one event loop, on a thread of its own\n\
    # started with the first: every call shares it, so what the logic opens on\n\
    # it (a connection, a client) stays usable from one event to the next.\n\
    _LOOP = None\n_LOOP_LOCK = threading.Lock()\n\n\n\
    def _run(coroutine):\n    \
    \"\"\"``coroutine`` run to its end on the dispatch's event loop.\"\"\"\n    \
    global _LOOP\n    \
    with _LOOP_LOCK:\n        \
    if _LOOP is None:\n            \
    _LOOP = asyncio.new_event_loop()\n            \
    threading.Thread(\n                \
    target=_LOOP.run_forever, name=\"angzarr-logic\", daemon=True\n            \
    ).start()\n    \
    return asyncio.run_coroutine_threadsafe(coroutine, _LOOP).result()\n";

pub(super) fn dispatch(app: &PythonApp, unit: &Unit) -> String {
    let component = &unit.component;
    let stem = snake(&component.name);
    let package = app.package();
    let logic = logic_name(unit);
    let (messages, _) = reached(unit);
    let here = dispatch_package(unit);
    let mut modules = BTreeSet::new();
    for m in &messages {
        modules.insert((relative(&here, &pb2_module(m)), alias(m)));
    }
    let stdlib = match unit.kind() {
        ComponentKind::Aggregate | ComponentKind::ProcessManager | ComponentKind::Policy => "",
        ComponentKind::Projector => "import asyncio\nimport threading\n\n",
    };
    // A UUID is what an output's root is on the wire.
    let types = match unit.kind() {
        ComponentKind::ProcessManager | ComponentKind::Policy => {
            "from angzarr_client.proto.io.angzarr.v1 import types_pb2 as _t\n"
        }
        ComponentKind::Aggregate | ComponentKind::Projector => "",
    };
    let (domain_from, domain) = relative(&here, &["domain".to_string()]);
    let mut out = format!(
        "{GENERATED}{}\nfrom __future__ import annotations\n\n\
         {stdlib}import angzarr_client.router as _az\n{types}\n\
         from {domain_from} import {domain} as _d\n",
        dispatch_doc(unit, &package, &logic),
    );
    for ((parent, leaf), alias) in &modules {
        out.push_str(&format!("from {parent} import {leaf} as {alias}\n"));
    }
    out.push_str(&format!(
        "from {} import {logic}\n",
        relative_module(&here, &["logic".to_string()])
    ));
    out.push_str(
        "\n\ndef _decode(message, payload):\n    try:\n        message.ParseFromString(payload.value)\n    except Exception as exc:\n        raise _az.any_decode_error(payload.type_url, exc)\n    return message\n",
    );
    for m in &messages {
        out.push_str(&converter_pair(m));
    }
    let returns = format!("_az.{}", dispatch_type(unit.kind()));
    let new = head(
        0,
        &format!("def new_{stem}_dispatch"),
        &[format!("logic: {logic}")],
        &returns,
        "",
    );
    out.push_str(&match unit.kind() {
        ComponentKind::Aggregate => aggregate_dispatch(unit, &new),
        ComponentKind::ProcessManager => process_manager_dispatch(unit, &new),
        ComponentKind::Policy => policy_dispatch(unit, &new),
        ComponentKind::Projector => projector_dispatch(unit, &new),
    });
    out.push_str("    return dispatch\n");
    out
}

/// The registration of the handler `_<method>` with `registrar`, for
/// `message` by its full name.
fn register(registrar: &str, message: &MessageDescriptor, method: &str) -> String {
    call(
        4,
        registrar,
        &format!("\"{}\", _{method}", message.full_name()),
    )
}

/// The table of an event handler's commands that can be refused (each by
/// its full name: its wire type and its converter to the plain type) and
/// `_sent_command`, which unpacks the refused one: a bug when it is none of
/// them.
fn sent_commands(path: &RefusalPath) -> String {
    let entries: String = path
        .refusable
        .iter()
        .map(|c| {
            let (to, _) = converters(c);
            format!("    \"{}\": ({}, {to}),\n", c.full_name(), pb2_class(c))
        })
        .collect();
    format!(
        "\n\n# Each command it sends that can be refused, by its full name: its wire\n\
         # type and its converter to the plain type.\n\
         _SENT_COMMANDS = {{\n{entries}}}\n\n\n\
         def _sent_command(payload):\n    \
         \"\"\"The command ``payload`` packs, as its plain type; a bug when it is\n    \
         none it sends that can be refused.\n    \
         \"\"\"\n    \
         entry = _SENT_COMMANDS.get(payload.type_url.rpartition(\"/\")[2])\n    \
         if entry is None:\n        \
         raise _az.Bug(\"refused-command-unknown\")\n    \
         wire, to_plain = entry\n    \
         return to_plain(_decode(wire(), payload))\n"
    )
}

/// The table of the typed refusals the refusable commands name (each by
/// its full name: its wire type and its converter to the plain type) and
/// `_typed_refusal`, which unpacks the refusal a command was refused with:
/// a bug when the answer holds none, or one the commands do not name (the
/// callback is handed a typed refusal only, decision 14.95).
fn typed_refusals(path: &RefusalPath) -> String {
    let entries: String = path
        .refusals
        .iter()
        .map(|r| {
            let (to, _) = converters(r);
            format!("    \"{}\": ({}, {to}),\n", r.full_name(), pb2_class(r))
        })
        .collect();
    format!(
        "\n\n# Each typed refusal the commands it sends name, by its full name: its\n\
         # wire type and its converter to the plain type.\n\
         _TYPED_REFUSALS = {{\n{entries}}}\n\n\n\
         def _typed_refusal(payload):\n    \
         \"\"\"The typed refusal ``payload`` packs, as its plain type; a bug when it\n    \
         packs none, or one the commands it sends do not name.\n    \
         \"\"\"\n    \
         if not payload.type_url:\n        \
         raise _az.Bug(\"refusal-without-object\")\n    \
         entry = _TYPED_REFUSALS.get(payload.type_url.rpartition(\"/\")[2])\n    \
         if entry is None:\n        \
         raise _az.Bug(\"refusal-unknown\")\n    \
         wire, to_plain = entry\n    \
         return to_plain(_decode(wire(), payload))\n"
    )
}

/// The tables an event handler's outputs are converted by, `_outputs`, and,
/// when it has a refusal callback, the tables and unpackers its arguments
/// are converted by.
fn outputs(unit: &Unit) -> String {
    let mut out = table(
        "Each command it sends, by its plain type: its converter to the wire.",
        "_COMMANDS",
        &unit.commands,
    );
    out.push_str(&table(
        "Each fact it sends, by its plain type: its converter to the wire.",
        "_SENT_FACTS",
        &unit.sent_facts,
    ));
    out.push_str(OUTPUTS);
    if let Some(path) = &unit.refusal {
        out.push_str(&sent_commands(path));
        out.push_str(&typed_refusals(path));
    }
    out
}

/// A stateful component's events table and `_wire`, and the opening of
/// its `new_<component>_dispatch` (`new`): its rebuilder.
fn rebuilder(unit: &Unit, new: &str) -> (String, String) {
    let component = &unit.component;
    let mut out = table(
        "Each event's plain type, and its converter to the wire.",
        "_EVENTS",
        &component.events,
    );
    out.push_str(WIRE_EVENTS);
    let opening = format!(
        "\n\n{new}\n    rebuilder = _az.Rebuilder({})\n",
        pb2_class(&component.anchor)
    );
    (out, opening)
}

/// A stateful component's folds, each registered with its rebuilder.
fn folds(unit: &Unit) -> String {
    let (state_to, state_from) = converters(&unit.component.anchor);
    (unit.component.events.iter())
        .map(|event| fold_handler(event, &state_to, &state_from))
        .collect()
}

/// An aggregate's dispatch: its rebuilder of folds, a decision per command
/// and a record per fact.
fn aggregate_dispatch(unit: &Unit, new: &str) -> String {
    let component = &unit.component;
    let (mut out, opening) = rebuilder(unit, new);
    let mut refusals: Vec<MessageDescriptor> = Vec::new();
    for refusal in component.inputs.iter().flat_map(|i| &i.refuses) {
        if !refusals.contains(refusal) {
            refusals.push(refusal.clone());
        }
    }
    if !refusals.is_empty() {
        out.push_str(&table(
            "Each typed refusal's plain type, and its converter to the wire.",
            "_REFUSALS",
            &refusals,
        ));
        out.push_str(DECIDED);
    }
    let (state_to, _) = converters(&component.anchor);
    out.push_str(&opening);
    out.push_str(&folds(unit));
    out.push('\n');
    out.push_str(&call(
        4,
        "dispatch = _az.AggregateDispatch",
        &format!("\"{}\", \"{}\", rebuilder", unit.name, component.aggregate),
    ));
    for input in &component.inputs {
        out.push_str(&input_handler(input, &state_to));
    }
    out
}

/// A stateful component's fold of `event` through its logic, `state_to`
/// and `state_from` its state's converters, registered with its rebuilder.
fn fold_handler(event: &MessageDescriptor, state_to: &str, state_from: &str) -> String {
    let method = format!("apply_{}", snake(event.name()));
    let (event_to, _) = converters(event);
    let mut out = format!(
        "\n    def _{method}(state, payload, ctx):\n        \
         event = {event_to}(_decode({}(), payload))\n        \
         folded = logic.{method}({state_to}(state), event)\n        \
         state.CopyFrom({state_from}(folded))\n\n",
        pb2_class(event),
    );
    out.push_str(&register("rebuilder.apply_with_context", event, &method));
    out
}

/// An aggregate's decision of a command, or record of a fact, `state_to` its
/// state's converter to the plain type: each returns the events it records.
fn input_handler(input: &Input, state_to: &str) -> String {
    let method = snake(input.message.name());
    let (input_to, _) = converters(&input.message);
    let class = pb2_class(&input.message);
    let (param, answer, registrar) = match (input.fact, input.refuses.is_empty()) {
        (true, _) => ("fact", "_wire", "dispatch.on_fact"),
        (false, true) => ("cmd", "_wire", "dispatch.on_command"),
        (false, false) => ("cmd", "_decided", "dispatch.on_command"),
    };
    let mut out = format!(
        "\n    def _on_{method}(payload, state, cctx):\n        \
         {param} = {input_to}(_decode({class}(), payload))\n        \
         return {answer}(logic.{method}({param}, {state_to}(state), cctx))\n\n"
    );
    out.push_str(&register(
        registrar,
        &input.message,
        &format!("on_{method}"),
    ));
    out
}

/// A process manager's dispatch (decision 14.118): its rebuilder of folds
/// over its own events, a reaction per event it handles, each answering
/// its `Reaction` (its own events, and its outputs, each in the arm its
/// destination declares), and, when a command it sends can refuse, its one
/// refusal callback (decision 14.140).
fn process_manager_dispatch(unit: &Unit, new: &str) -> String {
    let component = &unit.component;
    let (mut out, opening) = rebuilder(unit, new);
    out.push_str(&outputs(unit));
    out.push_str(REACTION);
    let (state_to, _) = converters(&component.anchor);
    out.push_str(&opening);
    out.push_str(&folds(unit));
    out.push('\n');
    out.push_str(&call(
        4,
        "dispatch = _az.ProcessManagerDispatch",
        &format!("\"{}\", \"{}\", rebuilder", unit.name, component.aggregate),
    ));
    for event in &component.handles {
        let method = snake(event.name());
        let (event_to, _) = converters(event);
        out.push_str(&format!(
            "\n    def _{method}(payload, state, ctx):\n        \
             event = {event_to}(_decode({}(), payload))\n        \
             return _reaction(logic.{method}(event, {state_to}(state), ctx))\n\n",
            pb2_class(event),
        ));
        out.push_str(&register("dispatch.on_event", event, &method));
    }
    if unit.refusal.is_some() {
        out.push_str(&format!(
            "\n    def _refused(command, refusal, state, ctx):\n        \
             command = _sent_command(command)\n        \
             typed = _typed_refusal(refusal)\n        \
             return _reaction(logic.refused(command, typed, {state_to}(state), ctx))\n\n    \
             dispatch.on_refused(_refused)\n"
        ));
    }
    out
}

/// A policy's dispatch: a reaction per event of its source, its outputs
/// each in the arm its destination declares (decision 14.69), and, when a
/// command it sends can refuse, its one refusal callback (decisions 14.89,
/// 14.140), answering outputs as a reaction does.
fn policy_dispatch(unit: &Unit, new: &str) -> String {
    let component = &unit.component;
    let mut out = outputs(unit);
    out.push_str(&format!("\n\n{new}\n"));
    out.push_str(&call(
        4,
        "dispatch = _az.PolicyDispatch",
        &format!("\"{}\", \"{}\"", unit.name, component.output_aggregate),
    ));
    let sends: Vec<String> = component.sends.iter().map(|s| format!("{s:?}")).collect();
    out.push_str(&call(4, "dispatch.sending", &sends.join(", ")));
    for event in &component.events {
        let method = snake(event.name());
        let (event_to, _) = converters(event);
        out.push_str(&format!(
            "\n    def _{method}(payload, ctx):\n        \
             event = {event_to}(_decode({}(), payload))\n        \
             source = ctx.cover.root.value if ctx.cover is not None else b\"\"\n        \
             return _outputs(logic.{method}(event, source, ctx))\n\n",
            pb2_class(event),
        ));
        out.push_str(&call(
            4,
            "dispatch.on_event",
            &format!(
                "\"{}\", \"{}\", _{method}",
                component.input_aggregate,
                event.full_name()
            ),
        ));
    }
    if unit.refusal.is_some() {
        out.push_str(
            "\n    def _refused(command, refusal, ctx):\n        \
             command = _sent_command(command)\n        \
             typed = _typed_refusal(refusal)\n        \
             return _outputs(logic.refused(command, typed, ctx))\n\n    \
             dispatch.on_refused(_refused)\n",
        );
    }
    out
}

/// A projector's dispatch: its sources, and a projection per event, each
/// the logic's coroutine run on the dispatch's event loop.
fn projector_dispatch(unit: &Unit, new: &str) -> String {
    let component = &unit.component;
    let mut out = EVENT_LOOP.to_string();
    let (projection_to, projection_from) = converters(&component.anchor);
    out.push_str(&format!("\n\n{new}\n"));
    out.push_str(&call(
        4,
        "dispatch = _az.ProjectorDispatch",
        &format!("\"{}\", {}", unit.name, pb2_class(&component.anchor)),
    ));
    let sources: Vec<String> = unit.sources.iter().map(|s| format!("{s:?}")).collect();
    out.push_str(&call(4, "dispatch.for_aggregates", &sources.join(", ")));
    for event in &component.events {
        let method = format!("project_{}", snake(event.name()));
        let (event_to, _) = converters(event);
        out.push_str(&format!(
            "\n    def _{method}(projection, payload, ctx):\n        \
             event = {event_to}(_decode({}(), payload))\n",
            pb2_class(event),
        ));
        out.push_str(&call(
            8,
            "projected = _run",
            &format!("logic.{method}({projection_to}(projection), event, ctx)"),
        ));
        out.push_str(&format!(
            "        projection.CopyFrom({projection_from}(projected))\n\n"
        ));
        out.push_str(&register("dispatch.on_event", event, &method));
    }
    out
}
