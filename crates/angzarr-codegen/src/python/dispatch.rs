//! The dispatch (`_gen/.../<component>_angzarr.py`): the router binding's
//! wire calls converted to calls on the logic, by kind.

use prost_reflect::MessageDescriptor;

use crate::common::snake;
use crate::model::{ComponentKind, ENDS, Input};

use super::convert::{converter_pair, converters, pb2_class, table};
use super::layout::{call, head, wrap};
use super::logic::logic_name;
use super::names::{folder, import_as, imported, method, module_alias};
use super::{GENERATED, PythonApp, RefusalPath, Unit, is_the_clients, reached};

/// The dispatch's table type, by kind: the client's public dispatch.
fn dispatch_type(kind: ComponentKind) -> &'static str {
    match kind {
        ComponentKind::Aggregate => "AggregateDispatch",
        ComponentKind::Projector => "ProjectorDispatch",
        ComponentKind::Policy => "PolicyDispatch",
        ComponentKind::Reactor | ComponentKind::Ingester => {
            unreachable!("no code is generated for a reactor or an ingester")
        }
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
        ComponentKind::Reactor | ComponentKind::Ingester => {
            unreachable!("no code is generated for a reactor or an ingester")
        }
        ComponentKind::Policy => format!(
            "and converts what it returns back: each output, with its destination \
             root, into a command or a fact, in the arm its destination declares (a \
             fact it records and never refuses).{refusal}"
        ),
        ComponentKind::Projector => {
            "running its coroutine on the dispatch's event loop.".to_string()
        }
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

/// The events a decision or a fact's record returns, a list (decision
/// 14.75), on the wire.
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

/// The event loop a projector's coroutines run on.
const EVENT_LOOP: &str = "\n\n# The logic's coroutines run on one event loop, on a thread of its own\n\
    # started with the first: every call shares it, so what the logic opens on\n\
    # it (a connection, a client) stays usable from one event to the next.\n\
    _LOOP = None\n_LOOP_LOCK = threading.Lock()\n\n\n\
    def _serve(loop):\n    \
    \"\"\"``loop`` run for good: an exit in a task that the logic started ends a run.\"\"\"\n    \
    while True:\n        \
    try:\n            \
    loop.run_forever()\n        \
    except (SystemExit, KeyboardInterrupt):\n            \
    continue\n\n\n\
    async def _kept_in(coroutine):\n    \
    \"\"\"What ``coroutine`` returns. An exit, an interrupt or a cancellation in it is\n    \
    its crash, and not the end of the loop that every event is handled on.\"\"\"\n    \
    try:\n        \
    return await coroutine\n    \
    except (SystemExit, KeyboardInterrupt, asyncio.CancelledError) as left:\n        \
    raise RuntimeError(f\"the logic left its event loop: {left!r}\") from left\n\n\n\
    def _run(coroutine):\n    \
    \"\"\"``coroutine`` run to its end on the dispatch's event loop.\"\"\"\n    \
    global _LOOP\n    \
    with _LOOP_LOCK:\n        \
    if _LOOP is None:\n            \
    _LOOP = asyncio.new_event_loop()\n            \
    threading.Thread(\n                \
    target=_serve, args=(_LOOP,), name=\"angzarr-logic\", daemon=True\n            \
    ).start()\n    \
    return asyncio.run_coroutine_threadsafe(_kept_in(coroutine), _LOOP).result()\n";

pub(super) fn dispatch(app: &PythonApp, unit: &Unit) -> String {
    let component = &unit.component;
    let stem = snake(&component.name);
    let package = app.package();
    let logic = logic_name(unit);
    let (messages, _) = reached(unit);
    let here = folder(&component.marker);
    let (by_call, by_line): (Vec<String>, Vec<String>) = (imported(unit).iter())
        .map(|module| import_as(&here, module, &module_alias(module)))
        .partition(|line| line.starts_with('_'));
    let projector = unit.kind() == ComponentKind::Projector;
    let stdlib: String = [
        (projector, "import asyncio\n"),
        (!by_call.is_empty(), "import importlib\n"),
        (projector, "import threading\n"),
    ]
    .into_iter()
    .filter_map(|(used, line)| used.then_some(line))
    .collect();
    let stdlib = match stdlib.as_str() {
        "" => stdlib,
        _ => format!("{stdlib}\n"),
    };
    // An output's root is a UUID on the wire; a field may hold angzarr's own types.
    let types = match unit.kind() == ComponentKind::Policy || messages.iter().any(is_the_clients) {
        true => "from angzarr_client.proto.io.angzarr.v1 import types_pb2 as _t\n",
        false => "",
    };
    let mut out = format!(
        "{GENERATED}{}\nfrom __future__ import annotations\n\n\
         {stdlib}import angzarr_client.router as _az\n{types}\n\
         {}",
        dispatch_doc(unit, &package, &logic),
        import_as(&here, &["domain".to_string()], "_d"),
    );
    out.push_str(&by_line.concat());
    out.push_str(&format!(
        "from {}logic import {logic}\n",
        ".".repeat(here.len() + 1)
    ));
    out.push_str(&by_call.concat());
    out.push_str(
        "\n\ndef _decode(message, payload):\n    try:\n        message.ParseFromString(payload.value)\n    except Exception as exc:\n        raise _az.any_decode_error(payload.type_url, exc)\n    return message\n",
    );
    for m in &messages {
        out.push_str(&converter_pair(unit, m));
    }
    let returns = format!("_az.{}", dispatch_type(unit.kind()));
    let mut params = vec![format!("logic: {logic}")];
    if named(unit.kind()) {
        params.push(format!("name: str = \"{}\"", unit.name));
    }
    let new = head(
        0,
        &format!("def new_{stem}_dispatch"),
        &params,
        &returns,
        "",
    );
    out.push_str(&match unit.kind() {
        ComponentKind::Aggregate => aggregate_dispatch(unit, &new),
        ComponentKind::Projector => projector_dispatch(unit, &new),
        ComponentKind::Policy => policy_dispatch(unit, &new),
        ComponentKind::Reactor | ComponentKind::Ingester => {
            unreachable!("no code is generated for a reactor or an ingester")
        }
    });
    out.push_str("    return dispatch\n");
    out
}

/// Whether a component of `kind` may be served under another name than it declares,
/// so several times. An aggregate may not: its name is where its streams are.
pub(super) fn named(kind: ComponentKind) -> bool {
    kind != ComponentKind::Aggregate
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

/// What an aggregate's state is on the wire: the state it declares, or its
/// marker, which holds nothing.
fn state_class(unit: &Unit) -> String {
    let component = &unit.component;
    pb2_class(component.state.as_ref().unwrap_or(&component.marker))
}

/// An aggregate's events table and `_wire`, and the opening of its
/// `new_<component>_dispatch` (`new`): its rebuilder.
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
        state_class(unit)
    );
    (out, opening)
}

/// An aggregate's folds, each registered with its rebuilder; one that declares
/// no state is told of each event and folds nothing.
fn folds(unit: &Unit) -> String {
    let events = unit.component.events.iter();
    let Some(state) = &unit.component.state else {
        return events
            .map(|event| {
                format!(
                    "    rebuilder.apply_with_context(\n        \
                     \"{}\", lambda state, payload, ctx: None\n    )\n",
                    event.full_name()
                )
            })
            .collect();
    };
    let (state_to, state_from) = converters(state);
    events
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
    // The state argument of its decisions, when it declares one.
    let state = (component.state.as_ref()).map_or(String::new(), |state| {
        format!(", {}(state)", converters(state).0)
    });
    out.push_str(&opening);
    out.push_str(&folds(unit));
    out.push('\n');
    out.push_str(&call(
        4,
        "dispatch = _az.AggregateDispatch",
        &format!("\"{}\", \"{}\", rebuilder", unit.name, component.aggregate),
    ));
    for input in &component.inputs {
        out.push_str(&input_handler(input, &state));
    }
    out
}

/// An aggregate's fold of `event` through its logic, `state_to` and
/// `state_from` its state's converters, registered with its rebuilder.
fn fold_handler(event: &MessageDescriptor, state_to: &str, state_from: &str) -> String {
    let method = method("apply_", event);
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

/// An aggregate's decision of a command, or record of a fact, handed `state`,
/// its state's argument (empty for none): each returns the events it records.
fn input_handler(input: &Input, state: &str) -> String {
    let method = method("", &input.message);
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
         return {answer}(logic.{method}({param}{state}, cctx))\n\n"
    );
    out.push_str(&register(
        registrar,
        &input.message,
        &format!("on_{method}"),
    ));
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
        &format!("name, \"{}\"", unit.first_target),
    ));
    let sends: Vec<String> = component.sends.iter().map(|s| format!("{s:?}")).collect();
    out.push_str(&call(4, "dispatch.sending", &sends.join(", ")));
    let source = component.sources.first().map_or("", String::as_str);
    for event in &component.events {
        let method = method("", event);
        let (event_to, _) = converters(event);
        out.push_str(&format!(
            "\n    def _on_{method}(payload, ctx):\n        \
             event = {event_to}(_decode({}(), payload))\n        \
             source = ctx.cover.root.value if ctx.cover is not None else b\"\"\n        \
             return _outputs(logic.{method}(event, source, ctx))\n\n",
            pb2_class(event),
        ));
        out.push_str(&call(
            4,
            "dispatch.on_event",
            &format!("\"{source}\", \"{}\", _on_{method}", event.full_name()),
        ));
    }
    for (event, method) in ENDS {
        out.push_str(&format!(
            "\n    def _on_{method}(payload, ctx):\n        \
             source = ctx.cover.root.value if ctx.cover is not None else b\"\"\n        \
             return _outputs(logic.{method}(source, ctx))\n\n",
        ));
        out.push_str(&call(
            4,
            "dispatch.on_event",
            &format!("\"{source}\", \"{event}\", _on_{method}"),
        ));
    }
    if unit.refusal.is_some() {
        out.push_str(
            "\n    def _on_refused(command, refusal, ctx):\n        \
             command = _sent_command(command)\n        \
             typed = _typed_refusal(refusal)\n        \
             return _outputs(logic.refused(command, typed, ctx))\n\n    \
             dispatch.on_refused(_on_refused)\n",
        );
    }
    out
}

/// A projector's dispatch: its sources, and a projection per event, each
/// the logic's coroutine run on the dispatch's event loop.
fn projector_dispatch(unit: &Unit, new: &str) -> String {
    let component = &unit.component;
    let mut out = EVENT_LOOP.to_string();
    let class = pb2_class(&component.marker);
    out.push_str(&format!("\n\n{new}\n"));
    out.push_str(&call(
        4,
        "dispatch = _az.ProjectorDispatch",
        &format!("name, {class}"),
    ));
    let sources: Vec<String> = unit.sources.iter().map(|s| format!("{s:?}")).collect();
    out.push_str(&call(4, "dispatch.for_aggregates", &sources.join(", ")));
    for event in &component.events {
        let method = method("project_", event);
        let (event_to, _) = converters(event);
        let read = format!(
            "        event = {event_to}(_decode({}(), payload))\n",
            pb2_class(event)
        );
        out.push_str(&projection(&method, &read, "event, "));
        out.push_str(&register(
            "dispatch.on_event",
            event,
            &format!("on_{method}"),
        ));
    }
    for (event, method) in ENDS {
        out.push_str(&projection(method, "", ""));
        out.push_str(&call(
            4,
            "dispatch.on_event",
            &format!("\"{event}\", _on_{method}"),
        ));
    }
    out
}

/// The handler `_on_<method>` of a projector's dispatch: `read`, then the logic's
/// `method` run with what it `takes`.
fn projection(method: &str, read: &str, takes: &str) -> String {
    let mut out = format!("\n    def _on_{method}(projection, payload, ctx):\n{read}");
    out.push_str(&call(8, "_run", &format!("logic.{method}({takes}ctx)")));
    out.push('\n');
    out
}
