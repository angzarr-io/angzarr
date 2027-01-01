//! The dispatch (`_gen/.../<component>_angzarr.py`): the router binding's
//! wire calls converted to calls on the logic, by kind.

use prost_reflect::MessageDescriptor;

use crate::common::snake;
use crate::model::{ComponentKind, ENDS, Input};

use super::convert::{
    MEMBER, NUMBER, THERE, converter_pair, converters, pb2_class, table, wire_table,
};
use super::layout::{call, head, wrap};
use super::logic::logic_name;
use super::names::{import_as, import_line, imported, method, module_alias, verdict};
use super::{GENERATED, SCHEDULER, Unit, dispatch_module, reached};

/// The dispatch's table type, by kind: the client's public dispatch.
fn dispatch_type(kind: ComponentKind) -> &'static str {
    match kind {
        ComponentKind::Aggregate => "AggregateDispatch",
        ComponentKind::Projector => "ProjectorDispatch",
        ComponentKind::Policy => "PolicyDispatch",
        ComponentKind::Reactor => "ReactorDispatch",
        ComponentKind::Ingester => unreachable!("no project has an ingester"),
    }
}

/// What a dispatch does, for its doc, by kind.
fn dispatch_doc(unit: &Unit, logic: &str) -> String {
    let name = &unit.component.name;
    let domain = format!(
        "{}.{}",
        unit.place.package,
        unit.place.module("domain").join(".")
    );
    let refusal = if unit.refusal.is_some() {
        " The refusal of a command it sent is converted into its one callback's \
         arguments (the command, its typed refusal and the event that led to it), and \
         the one fact it answers, if any, back."
    } else {
        ""
    };
    let sends = "and converts what it returns back: each output, with its destination \
                 root, into a command or a fact, in the arm its destination declares (a \
                 fact it records and never refuses).";
    let what = match unit.kind() {
        ComponentKind::Aggregate => "and converts what it returns back: a decision's list of \
             events into the events it records, or its typed refusal into the client's \
             ``Refused``, a fact's list of events into the events it records, a fold's \
             next state into the state."
            .to_string(),
        ComponentKind::Ingester => unreachable!("no project has an ingester"),
        ComponentKind::Policy => format!("{sends}{refusal}"),
        ComponentKind::Reactor => {
            format!("{sends} An ``async`` function is awaited first.{refusal}")
        }
        ComponentKind::Projector => {
            "and hands the client an ``async`` function's coroutine to run.".to_string()
        }
    };
    let doc = wrap(&format!(
        "\"\"\"The {name}'s dispatch for the router binding, the client's public \
         ``{}``: each entry decodes the wire payload, converts it to the plain types \
         (:mod:`{domain}`), calls ``{logic}``, {what} A hand-written \
         dispatch built on the same public API may be hosted in its place, from \
         ``__main__.py``.",
        dispatch_type(unit.kind()),
    ));
    format!("{doc}\n\"\"\"\n")
}

/// The decoding of a payload.
const DECODE: &str = "\n\ndef _decode(message, payload):\n    \
    try:\n        \
    message.ParseFromString(payload.value)\n    \
    except Exception as exc:\n        \
    raise _az.any_decode_error(payload.type_url, exc)\n    \
    return message\n";

/// The refusal of a coroutine function of an aggregate's or a policy's logic, whose
/// answer the client is to have at once: known at the start, not at its first message.
fn plain(logic: &str) -> String {
    format!(
        "\n\ndef _plain(logic) -> None:\n    \
         \"\"\"Refuses an ``async`` function of ``logic``: nothing here would run it.\"\"\"\n    \
         for name in vars({logic}):\n        \
         if name.startswith(\"_\"):\n            \
         continue\n        \
         if inspect.iscoroutinefunction(getattr(logic, name)):\n            \
         function = f\"{{type(logic).__qualname__}}.{{name}}\"\n            \
         raise _az.CodedError(\"FUNCTION_ASYNC\", extras={{\"function\": function}})\n"
    )
}

/// What a function answers where it must answer something: one that ends without an answer
/// has failed, it has not answered "nothing". A decision whose author left the `return` out
/// would otherwise accept its command and record no event.
const GIVEN: &str = "\n\ndef _given(answer):\n    \
    \"\"\"``answer``, which is there: a function that ends without one has failed.\"\"\"\n    \
    if answer is None:\n        \
    raise _az.Bug(\"no-answer\")\n    \
    return answer\n";

/// The events a decision or a fact's record returns, a list (decision
/// 14.75), on the wire; the end of the stream, the last of them, as it is.
const WIRE_EVENTS: &str = "\n\ndef _wire(result) -> list:\n    \
    events = []\n    \
    for event in _given(result):\n        \
    to_wire = _EVENTS.get(type(event))\n        \
    if to_wire is not None:\n            \
    events.append(to_wire(event))\n        \
    elif isinstance(event, _t.StreamEnded):\n            \
    events.append(event)\n        \
    else:\n            \
    raise _az.Bug(\"event-not-declared\", type=type(event).__name__)\n    \
    return events\n";

/// A decision's result refused, when it is a typed refusal: the client's
/// `Refused`, an OK answer whose body is the refusal (decision 14.95).
const DECIDED: &str = "\n\ndef _decided(result) -> list:\n    \
    to_wire = _REFUSALS.get(type(result))\n    \
    if to_wire is not None:\n        \
    raise _az.Refused(to_wire(result))\n    \
    return _wire(result)\n";

/// What the client's rebuilder holds of a stream where the state is the logic's own.
const KEPT: &str = "\n\nclass _Kept:\n    \
    \"\"\"The logic's own state of one stream, which each fold replaces.\"\"\"\n\n    \
    def __init__(self, state) -> None:\n        \
    self.state = state\n";

/// An event handler's outputs on the wire: each `(root, output)` the
/// client's `command` or `fact`, in the arm its destination declares
/// (decision 14.69), and an alarm, which the client has a type of its own for.
const OUTPUTS: &str = "\n\ndef _outputs(answer) -> list:\n    \
    \"\"\"Each output, to its root, a command or a fact as its destination\n    \
    declares it; an alarm as it is.\n    \
    \"\"\"\n    \
    outputs = []\n    \
    for output in {ANSWER}:\n        \
    if isinstance(output, (_az.Alarm, _az.CancelledAlarm)):\n            \
    outputs.append(output)\n            \
    continue\n        \
    root, message = output\n        \
    kind = type(message)\n        \
    if kind in _COMMANDS:\n            \
    outputs.append(_az.command(root, _COMMANDS[kind](message)))\n        \
    elif kind in _SENT_FACTS:\n            \
    outputs.append(_az.fact(root, _SENT_FACTS[kind](message)))\n        \
    else:\n            \
    raise _az.Bug(\"output-not-declared\", type=kind.__name__)\n    \
    return outputs\n";

/// The arguments of a refusal callback, and its answer on the wire.
const REFUSED: &str = "\n\ndef _unpacked(types, payload, unknown):\n    \
    \"\"\"What ``payload`` packs, as its plain type, by ``types``; the bug ``unknown``\n    \
    when it is none of them.\n    \
    \"\"\"\n    \
    entry = types.get(payload.type_url.rpartition(\"/\")[2])\n    \
    if entry is None:\n        \
    raise _az.Bug(unknown)\n    \
    wire, to_plain = entry\n    \
    return to_plain(_decode(wire(), payload))\n\n\n\
    def _refused(command, refusal, ctx) -> tuple:\n    \
    \"\"\"What the refusal callback takes: the command, its typed refusal, the event\n    \
    that led to it (None once its stream was deleted or ended, or where the refusal\n    \
    has none), and the context.\n    \
    \"\"\"\n    \
    event = ctx.event\n    \
    led = event is not None and event.type_url.rpartition(\"/\")[2] in _FOLLOWED\n    \
    return (\n        \
    _unpacked(_SENT_COMMANDS, command, \"refused-command-unknown\"),\n        \
    _unpacked(_TYPED_REFUSALS, refusal, \"refusal-unknown\"),\n        \
    _unpacked(_FOLLOWED, event, \"event-unknown\") if led else None,\n        \
    ctx,\n    \
    )\n\n\n\
    def _compensation(fact):\n    \
    \"\"\"The one fact that answers a refusal, or None: it goes to the stream whose\n    \
    event led there. The client refuses any other answer.\n    \
    \"\"\"\n    \
    to_wire = _COMPENSATIONS.get(type(fact))\n    \
    return fact if to_wire is None else to_wire(fact)\n";

/// A reactor's answer converted, that of a coroutine once it is there.
const THEN: &str = "\n\ndef _then(answer, convert) -> _Any:\n    \
    \"\"\"``answer`` by ``convert``; an ``async`` function's once it is there.\"\"\"\n    \
    if not inspect.isawaitable(answer):\n        \
    return convert(answer)\n\n    \
    async def awaited():\n        \
    return convert(await answer)\n\n    \
    return awaited()\n";

/// A reactor's verdict on an act, what it owes on the wire: `owed` converts that.
fn verdict_of(name: &str, owed: &str) -> String {
    format!(
        "\n\ndef {name}(answer):\n    \
         \"\"\"The verdict, what a ``Skip`` owes as its act would answer it.\"\"\"\n    \
         if isinstance(answer, _az.Skip):\n        \
         return _az.Skip({owed})\n    \
         return answer\n"
    )
}

pub(super) fn dispatch(unit: &Unit) -> String {
    let component = &unit.component;
    let stem = snake(&component.name);
    let logic = logic_name(unit);
    let (messages, enums) = reached(unit);
    let mut out = opening(unit, &messages, !enums.is_empty());
    out.push_str(DECODE);
    if !enums.is_empty() {
        out.push_str(MEMBER);
        out.push_str(NUMBER);
    }
    let mut fields = messages.iter().flat_map(MessageDescriptor::fields);
    if fields.any(|field| unit.types.always_there(&field)) {
        out.push_str(THERE);
    }
    if refuses_async(unit.kind()) {
        out.push_str(&plain(&logic));
    }
    if answers(unit) {
        out.push_str(GIVEN);
    }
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
        ComponentKind::Reactor => reactor_dispatch(unit, &new),
        ComponentKind::Ingester => unreachable!("no project has an ingester"),
    });
    out.push_str("    return dispatch\n");
    out
}

/// Whether a function of the logic of `unit` must answer something: not a projector's, nor
/// one of a handler that sends nothing.
fn answers(unit: &Unit) -> bool {
    match unit.kind() {
        ComponentKind::Aggregate => true,
        ComponentKind::Projector => false,
        _ => unit.has_outputs(),
    }
}

/// Whether a coroutine function is none for the logic of a component of `kind`.
fn refuses_async(kind: ComponentKind) -> bool {
    matches!(kind, ComponentKind::Aggregate | ComponentKind::Policy)
}

/// The imports of protoc's modules of the types of `unit` into a module of the package
/// `here`: those that are calls, and those that are statements.
pub(super) fn pb2_imports(unit: &Unit, here: &[String]) -> (String, String) {
    let (by_call, by_line): (Vec<String>, Vec<String>) = (imported(unit).iter())
        .map(|module| import_as(here, &unit.place.pb2(module), &module_alias(module)))
        .partition(|line| line.starts_with('_'));
    (by_call.concat(), by_line.concat())
}

/// The dispatch's doc and its imports, the types of `messages` among them.
fn opening(unit: &Unit, messages: &[MessageDescriptor], enums: bool) -> String {
    let logic = logic_name(unit);
    let mut here = dispatch_module(unit);
    here.pop();
    let place = &unit.place;
    let (by_call, by_line) = pb2_imports(unit, &here);
    let inspects = refuses_async(unit.kind()) || unit.kind() == ComponentKind::Reactor;
    let awaits = matches!(
        unit.kind(),
        ComponentKind::Projector | ComponentKind::Reactor
    );
    let mut stdlib = String::new();
    for (used, line) in [
        (!by_call.is_empty(), "import importlib\n"),
        (inspects, "import inspect\n"),
        // The client awaits an answer that it types as if it were there.
        (awaits || enums, "from typing import Any as _Any\n"),
    ] {
        if used {
            stdlib.push_str(line);
        }
    }
    if !stdlib.is_empty() {
        stdlib.push('\n');
    }
    // The scheduler's messages hold angzarr's own; the end of a stream is one.
    let of_the_scheduler = |m: &MessageDescriptor| m.package_name() == SCHEDULER;
    let held = |m: &MessageDescriptor| super::is_the_clients(m) && !of_the_scheduler(m);
    let mut types = String::new();
    if messages.iter().any(of_the_scheduler) {
        types.push_str("from angzarr.proto.io.angzarr.scheduler.v1 import scheduler_pb2 as _s\n");
    }
    if unit.kind() == ComponentKind::Aggregate || messages.iter().any(held) {
        types.push_str("from angzarr.proto.io.angzarr.v1 import types_pb2 as _t\n");
    }
    format!(
        "{GENERATED}{}\nfrom __future__ import annotations\n\n\
         {stdlib}import angzarr.router as _az\n{types}\n\
         {}{}{}{}",
        dispatch_doc(unit, &logic),
        import_as(&here, &place.module("domain"), "_d"),
        by_line,
        import_line(&here, &place.module("logic"), &logic),
        by_call,
    )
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

/// The line that reads `event` from `payload`, in a handler.
fn read(event: &MessageDescriptor) -> String {
    let (event_to, _) = converters(event);
    format!(
        "        event = {event_to}(_decode({}(), payload))\n",
        pb2_class(event)
    )
}

/// The tables an event handler's outputs are converted by, `_outputs`, and,
/// when it has a refusal callback, the tables its arguments and its answer are
/// converted by.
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
    // One that sends nothing ends without an answer, and that is its answer.
    let answer = if unit.has_outputs() {
        "_given(answer)"
    } else {
        "answer or ()"
    };
    out.push_str(&OUTPUTS.replace("{ANSWER}", answer));
    let Some(path) = &unit.refusal else {
        return out;
    };
    out.push_str(&wire_table(
        "Each command it sends that can be refused, by its full name.",
        "_SENT_COMMANDS",
        &path.refusable,
    ));
    out.push_str(&wire_table(
        "Each typed refusal that those commands name, by its full name.",
        "_TYPED_REFUSALS",
        &path.refusals,
    ));
    out.push_str(&wire_table(
        "Each event it follows, by its full name.",
        "_FOLLOWED",
        &unit.component.events,
    ));
    out.push_str(&table(
        "Each fact that may answer a refusal, by its plain type.",
        "_COMPENSATIONS",
        &unit.compensations,
    ));
    out.push_str(REFUSED);
    out
}

/// The opening of an aggregate's `new_<component>_dispatch` (`new`): its rebuilder, of the
/// state that its proto declares, of the logic's own, or of none.
fn rebuilder(unit: &Unit, new: &str) -> String {
    let factory = match &unit.component.state {
        Some(state) => pb2_class(state),
        None if unit.keeps_its_own() => "lambda: _Kept(logic.new_state())".to_string(),
        None => String::new(),
    };
    format!("\n\n{new}\n    _plain(logic)\n    rebuilder = _az.Rebuilder({factory})\n")
}

/// An aggregate's dispatch: its rebuilder of folds, a decision per command
/// and a record per fact.
fn aggregate_dispatch(unit: &Unit, new: &str) -> String {
    let component = &unit.component;
    let mut out = table(
        "Each event's plain type, and its converter to the wire.",
        "_EVENTS",
        &component.events,
    );
    out.push_str(WIRE_EVENTS);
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
    if unit.keeps_its_own() {
        out.push_str(KEPT);
    }
    // What the client's rebuilder hands its decisions, and their argument of it, when it
    // has a state.
    let (held, state) = match &component.state {
        Some(state) => ("state", format!(", {}(state)", converters(state).0)),
        None if unit.keeps_its_own() => ("kept", ", kept.state".to_string()),
        None => ("state", String::new()),
    };
    out.push_str(&rebuilder(unit, new));
    for event in &component.events {
        out.push_str(&fold_handler(event, component.state.as_ref()));
    }
    out.push('\n');
    out.push_str(&call(
        4,
        "dispatch = _az.AggregateDispatch",
        &format!("\"{}\", \"{}\", rebuilder", unit.name, component.aggregate),
    ));
    for input in &component.inputs {
        out.push_str(&input_handler(input, held, &state));
    }
    out
}

/// An aggregate's fold of `event` through its logic, registered with its rebuilder: into
/// the `state` that its proto declares, or the logic's own.
fn fold_handler(event: &MessageDescriptor, state: Option<&MessageDescriptor>) -> String {
    let method = method("apply_", event);
    let read = read(event);
    let mut out = match state.map(converters) {
        Some((state_to, state_from)) => format!(
            "\n    def _{method}(state, payload, page):\n{read}        \
             folded = _given(logic.{method}({state_to}(state), event, page))\n        \
             state.CopyFrom({state_from}(folded))\n\n",
        ),
        None => format!(
            "\n    def _{method}(kept, payload, page):\n{read}        \
             kept.state = _given(logic.{method}(kept.state, event, page))\n\n",
        ),
    };
    out.push_str(&register("rebuilder.apply_with_context", event, &method));
    out
}

/// An aggregate's decision of a command, or record of a fact, handed `state`, the
/// argument that is its state of what the client `held` (empty for none): each returns the
/// events it records.
fn input_handler(input: &Input, held: &str, state: &str) -> String {
    let method = method("", &input.message);
    let (input_to, _) = converters(&input.message);
    let class = pb2_class(&input.message);
    let (param, answer, registrar) = match (input.fact, input.refuses.is_empty()) {
        (true, _) => ("fact", "_wire", "dispatch.on_fact"),
        (false, true) => ("cmd", "_wire", "dispatch.on_command"),
        (false, false) => ("cmd", "_decided", "dispatch.on_command"),
    };
    // Its proto names no event, so that nothing is what it answers.
    let nothing = if input.emits.is_empty() { " or ()" } else { "" };
    let mut out = format!(
        "\n    def _on_{method}(payload, {held}, ctx):\n        \
         {param} = {input_to}(_decode({class}(), payload))\n        \
         return {answer}(logic.{method}({param}{state}, ctx){nothing})\n\n"
    );
    out.push_str(&register(
        registrar,
        &input.message,
        &format!("on_{method}"),
    ));
    out
}

/// The line that declares what a policy or a reactor sends, as its descriptor does; none
/// for one that sends nothing.
fn sending(unit: &Unit) -> String {
    let sends = &unit.component.sends;
    if sends.is_empty() {
        return String::new();
    }
    let sends: Vec<String> = sends.iter().map(|s| format!("{s:?}")).collect();
    call(4, "dispatch.sending", &sends.join(", "))
}

/// The aggregate whose events a policy or a reactor follows.
fn source(unit: &Unit) -> &str {
    unit.component.sources.first().map_or("", String::as_str)
}

/// A policy's dispatch: a reaction per event of its source, its outputs
/// each in the arm its destination declares (decision 14.69), and, when a
/// command it sends can refuse, its one refusal callback (decisions 14.89,
/// 14.140).
fn policy_dispatch(unit: &Unit, new: &str) -> String {
    let source = source(unit);
    let mut out = outputs(unit);
    out.push_str(&format!(
        "\n\n{new}\n    _plain(logic)\n    dispatch = _az.PolicyDispatch(name)\n{}",
        sending(unit)
    ));
    let mut reaction = |event: &str, method: &str, read: &str, takes: &str| {
        out.push_str(&format!(
            "\n    def _on_{method}(payload, ctx):\n{read}        \
             return _outputs(logic.{method}({takes}ctx))\n\n",
        ));
        let named = format!("\"{source}\", \"{event}\", _on_{method}");
        out.push_str(&call(4, "dispatch.on_event", &named));
    };
    for event in &unit.component.events {
        let method = method("", event);
        reaction(event.full_name(), &method, &read(event), "event, ");
    }
    for (event, method) in ENDS {
        reaction(event, method, "", "");
    }
    if unit.refusal.is_some() {
        out.push_str(
            "\n    def _on_refused(command, refusal, ctx):\n        \
             return _compensation(logic.refused(*_refused(command, refusal, ctx)))\n\n    \
             dispatch.on_refused(_on_refused)\n",
        );
    }
    out
}

/// A reactor's dispatch: an act per event of its source, and, but where every act may be
/// done again, the verdict before each; its outputs and its refusal callback as a policy's.
fn reactor_dispatch(unit: &Unit, new: &str) -> String {
    let judged = unit.is_judged();
    let mut out = outputs(unit);
    out.push_str(THEN);
    if judged {
        out.push_str(&verdict_of("_verdict", "_outputs(answer.owed or ())"));
        if unit.refusal.is_some() {
            out.push_str(&verdict_of(
                "_refusal_verdict",
                "_compensation(answer.owed)",
            ));
        }
    }
    let idempotent = if judged { "" } else { ", idempotent=True" };
    out.push_str(&format!(
        "\n\n{new}\n    dispatch = _az.ReactorDispatch(name{idempotent})\n{}",
        sending(unit)
    ));
    for event in &unit.component.events {
        let method = method("", event);
        let act = Act {
            verdict: judged.then(|| verdict(&snake(event.name()))),
            method,
            read: read(event),
            takes: "event, ",
        };
        out.push_str(&act.registered(source(unit), event.full_name()));
    }
    for (event, method) in ENDS {
        let act = Act {
            verdict: judged.then(|| verdict(method)),
            method: method.to_string(),
            read: String::new(),
            takes: "",
        };
        out.push_str(&act.registered(source(unit), event));
    }
    if unit.refusal.is_some() {
        out.push_str(&refusal_act(judged));
    }
    out
}

/// A reactor's act on an event: the logic's `method`, and its `verdict` where it has one,
/// each run on what `read` reads, which it `takes`.
struct Act {
    method: String,
    verdict: Option<String>,
    read: String,
    takes: &'static str,
}

impl Act {
    /// Its functions, registered for `event` of the aggregate `source`.
    fn registered(&self, source: &str, event: &str) -> String {
        let Act {
            method,
            read,
            takes,
            ..
        } = self;
        let function = |of: &str, method: &str, convert: &str| {
            let line = format!("logic.{method}({takes}ctx), {convert}");
            let run = call(8, "return _then", &line);
            format!("\n    def {of}{method}(payload, ctx):\n{read}{run}")
        };
        let mut out = function("_on_", method, "_outputs");
        let mut named = format!("\"{source}\", \"{event}\", _on_{method}");
        if let Some(verdict) = &self.verdict {
            out.push_str(&function("_on_", verdict, "_verdict"));
            named.push_str(&format!(", _on_{verdict}"));
        }
        out.push('\n');
        out.push_str(&call(4, "dispatch.on_event", &named));
        out
    }
}

/// A reactor's act on a refusal, and its verdict where it is `judged`, registered.
fn refusal_act(judged: bool) -> String {
    let function = |method: &str, convert: &str| {
        format!(
            "\n    def _on_{method}(command, refusal, ctx):\n        \
             args = _refused(command, refusal, ctx)\n        \
             return _then(logic.{method}(*args), {convert})\n"
        )
    };
    let mut out = function("refused", "_compensation");
    let mut named = "_on_refused".to_string();
    if judged {
        out.push_str(&function("refused_verdict", "_refusal_verdict"));
        named.push_str(", _on_refused_verdict");
    }
    out.push('\n');
    out.push_str(&call(4, "dispatch.on_refused", &named));
    out
}

/// A projector's dispatch: its sources, and a projection per event. An `async` function's
/// coroutine is the client's to run, on the one loop that they all share.
fn projector_dispatch(unit: &Unit, new: &str) -> String {
    let component = &unit.component;
    // Its read model is its own: the client keeps nothing for it.
    let mut out = format!("\n\n{new}\n    dispatch = _az.ProjectorDispatch(name, lambda: None)\n");
    let sources: Vec<String> = unit.sources.iter().map(|s| format!("{s:?}")).collect();
    out.push_str(&call(4, "dispatch.for_aggregates", &sources.join(", ")));
    let mut projection = |event: &str, method: &str, read: &str, takes: &str| {
        out.push_str(&format!(
            "\n    def _on_{method}(projection, payload, ctx) -> _Any:\n{read}        \
             return logic.{method}({takes}ctx)\n\n"
        ));
        let named = format!("\"{event}\", _on_{method}");
        out.push_str(&call(4, "dispatch.on_event", &named));
    };
    for event in &component.events {
        let method = method("", event);
        projection(event.full_name(), &method, &read(event), "event, ");
    }
    for (event, method) in ENDS {
        projection(event, method, "", "");
    }
    out
}
