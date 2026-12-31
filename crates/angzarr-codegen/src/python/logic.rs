//! The logic interface (`_gen/logic.py`: an `abc.ABC` of the required methods
//! over the plain types), the CLI's, and its implementation
//! (`default_<component>.py`, a stub of every method), the user's, written once.
//! Every method is required, the one refusal callback of a policy or a reactor when a
//! command it sends can refuse, but a handler's answers to a delete and to an end of a
//! stream it follows, which fail until they are written, and a reactor's verdicts on
//! those two, which are to act.

use std::collections::BTreeSet;

use prost_reflect::MessageDescriptor;

use crate::model::{ComponentKind, ENDS, Input};

use super::layout::{head, wrap};
use super::names::{self, class, method, verdict};
use super::{GENERATED, PythonApp, RefusalPath, Unit};

/// One method of the logic interface.
pub(super) struct Method {
    pub(super) name: String,
    /// What it is of, by its full name: the message that it answers, or its component.
    pub(super) of: String,
    /// `(param, type)`, after `self`.
    params: Vec<(String, String)>,
    returns: String,
    todo: String,
    body: Body,
}

/// What a method of the interface does itself.
enum Body {
    /// Nothing: it is abstract.
    Required,
    /// It fails as unimplemented, the answer to a delete or an end, the event named,
    /// until the author writes it (GEN-ANSWER-003).
    Unwritten(&'static str),
    /// It answers this, which an author may leave so.
    Answers(&'static str),
}

/// The interface's name: its component's, as Rust's trait is named.
pub(super) fn logic_name(unit: &Unit) -> String {
    names::interface(&unit.component.name)
}

/// The name of the class that implements it.
pub(super) fn default_class(unit: &Unit) -> String {
    format!("Default{}", unit.component.name)
}

/// What an interface whose functions may be `async` has them answer, `_Answer[..]`: the
/// answer, or what is awaited for it, so that a type checker takes both.
const ANSWER: &str = "\n# What a plain function answers, or an ``async`` one.\n\
    _T = _TypeVar(\"_T\")\n_Answer = _T | _Awaitable[_T]\n";

/// The state of an interface whose proto declares none: the type variable that the
/// author's class names.
const OWN_STATE: &str = "_State";

/// What a decision of `input` returns: a list of its emits (decision
/// 14.75; None when it lists none: it records no events, decision
/// 14.146), or one of its typed refusals.
fn decided(unit: &Unit, input: &Input) -> String {
    let choice = |types: &[MessageDescriptor], choice: String| match types {
        [] => None,
        [one] => Some(class(one)),
        _ => Some(choice),
    };
    let events = choice(&input.emits, names::emits(&unit.component, input))
        .map_or("None".to_string(), |events| format!("list[{events}]"));
    let refusal = choice(&input.refuses, names::refuses(&input.message));
    std::iter::once(events)
        .chain(refusal)
        .collect::<Vec<_>>()
        .join(" | ")
}

/// The interface's methods, by kind. An aggregate's: a decision per command (or fact)
/// from the state and its context, returning what it emits or a typed refusal, and a fold
/// per event from the state, the event and its page to the next state; of one whose proto
/// declares no state, the state is the author's own, which `new_state` begins, and there is
/// none where nothing is recorded. A policy's: a reaction per event from the event and its
/// context, returning the commands and facts it sends, each with its root, and its alarms.
/// A reactor's: the same, its act, and before each the verdict on it, but where every act
/// may be done again. The one `refused` callback of either, when a command it sends can
/// refuse: the command refused, the refusal, the event that led to it, and its context,
/// answering one fact for the stream of that event, or nothing. A projector's: a
/// projection per event from the event and its context. All of it in the plain types
/// (`domain.py`).
pub(super) fn methods(unit: &Unit) -> Vec<Method> {
    match unit.kind() {
        ComponentKind::Aggregate => aggregate_methods(unit),
        ComponentKind::Projector => projector_methods(unit),
        ComponentKind::Policy => policy_methods(unit),
        ComponentKind::Reactor => reactor_methods(unit),
        ComponentKind::Ingester => unreachable!("no project has an ingester"),
    }
}

/// A `(name, type)` parameter.
fn param(name: &str, ty: &str) -> (String, String) {
    (name.to_string(), ty.to_string())
}

/// `messages`' names as a union.
fn union(messages: &[MessageDescriptor]) -> String {
    messages.iter().map(class).collect::<Vec<_>>().join(" | ")
}

/// `types` as a union that may be nothing.
fn or_none(types: String) -> String {
    match types.as_str() {
        "" => "None".to_string(),
        _ => format!("{types} | None"),
    }
}

/// The type of an aggregate's state, when it has one.
fn state_type(unit: &Unit) -> Option<String> {
    let own = unit.keeps_its_own().then(|| OWN_STATE.to_string());
    (unit.component.state.as_ref()).map(class).or(own)
}

/// An aggregate's methods (see [`methods`]).
fn aggregate_methods(unit: &Unit) -> Vec<Method> {
    let component = &unit.component;
    let state = state_type(unit);
    let new_state = unit.keeps_its_own().then(|| Method {
        name: "new_state".to_string(),
        of: component.marker.full_name().to_string(),
        params: Vec::new(),
        returns: OWN_STATE.to_string(),
        todo: "the state of a stream that has no event yet".to_string(),
        body: Body::Required,
    });
    let decisions = component.inputs.iter().map(|input| {
        let ty = &class(&input.message);
        let (param_name, todo) = if input.fact {
            ("fact", "record")
        } else {
            ("cmd", "decide")
        };
        Method {
            name: method("", &input.message),
            of: input.message.full_name().to_string(),
            params: std::iter::once(param(param_name, ty))
                .chain(state.iter().map(|state| param("state", state)))
                .chain([param("ctx", "CommandContext")])
                .collect(),
            returns: decided(unit, input),
            todo: format!("{todo} {ty}"),
            body: Body::Required,
        }
    });
    (new_state.into_iter().chain(decisions))
        .chain(state.iter().flat_map(|state| folds(unit, state)))
        .collect()
}

/// An aggregate's folds: one per event, from its `state` to the next.
fn folds<'a>(unit: &'a Unit, state: &'a str) -> impl Iterator<Item = Method> + 'a {
    unit.component.events.iter().map(move |event| Method {
        name: method("apply_", event),
        of: event.full_name().to_string(),
        params: vec![
            param("state", state),
            param("event", &class(event)),
            param("page", "PageContext"),
        ],
        returns: state.to_string(),
        todo: format!("fold {} into the state", class(event)),
        body: Body::Required,
    })
}

/// The context that a policy's functions take, or a reactor's.
fn context(unit: &Unit) -> &'static str {
    match unit.kind() {
        ComponentKind::Reactor => "ReactorContext",
        _ => "PolicyContext",
    }
}

/// What the callback of `path`'s refusals takes: the command, the refusal, the event that
/// led to it, and its `context`.
fn refusal_params(unit: &Unit, path: &RefusalPath, context: &str) -> Vec<(String, String)> {
    vec![
        param("command", &union(&path.refusable)),
        param("refusal", &union(&path.refusals)),
        param("event", &or_none(union(&unit.component.events))),
        param("ctx", context),
    ]
}

/// The one refusal callback (see [`methods`]), of what `context` tells.
fn callback(unit: &Unit, context: &str) -> Option<Method> {
    let path = unit.refusal.as_ref()?;
    Some(Method {
        name: "refused".to_string(),
        of: unit.component.marker.full_name().to_string(),
        params: refusal_params(unit, path, context),
        returns: or_none(union(&unit.compensations)),
        todo: "answer the refusal".to_string(),
        body: Body::Required,
    })
}

/// What a policy or a reactor answers an event with: a list of the commands and facts it
/// sends, each to its root, and of its alarms; None where it sends nothing.
fn sent(unit: &Unit) -> String {
    let sends = union(&unit.answers_with);
    let mut outputs = Vec::new();
    if !sends.is_empty() {
        outputs.push(format!("tuple[StreamRoot | UUID, {sends}]"));
    }
    if unit.has_alarms() {
        outputs.push("Alarm | CancelledAlarm".to_string());
    }
    match outputs.as_slice() {
        [] => "None".to_string(),
        outputs => format!("list[{}]", outputs.join(" | ")),
    }
}

/// A handler's answers to its events, each a `verb` of `ctx`, returning `returns`: a method
/// per event it follows.
fn answers(unit: &Unit, verb: &str, ctx: &str, returns: &str) -> Vec<Method> {
    let events = unit.component.events.iter();
    let answer = |event: &MessageDescriptor| {
        let ty = class(event);
        Method {
            name: method("", event),
            of: event.full_name().to_string(),
            params: vec![param("event", &ty), param("ctx", ctx)],
            returns: returns.to_string(),
            todo: format!("{verb} {ty}"),
            body: Body::Required,
        }
    };
    events.map(answer).collect()
}

/// A policy's methods (see [`methods`]).
fn policy_methods(unit: &Unit) -> Vec<Method> {
    let (ctx, sent) = (context(unit), sent(unit));
    let mut methods = answers(unit, "react to", ctx, &sent);
    methods.extend(callback(unit, "RefusalContext"));
    methods.extend(end_methods(ctx, &sent));
    methods
}

/// A reactor's methods (see [`methods`]).
fn reactor_methods(unit: &Unit) -> Vec<Method> {
    let (ctx, sent) = (context(unit), sent(unit));
    let mut acts = answers(unit, "act on", ctx, &sent);
    acts.extend(callback(unit, ctx));
    let ends = end_methods(ctx, &sent);
    if !unit.is_judged() {
        return acts.into_iter().chain(ends).collect();
    }
    let judged = |act: Method| {
        let verdict = Method {
            name: verdict(act.name.trim_end_matches('_')),
            of: act.of.clone(),
            params: act.params.clone(),
            returns: "Deliver | Skip".to_string(),
            todo: "whether to act, or it was done".to_string(),
            body: match act.body {
                Body::Required => Body::Required,
                _ => Body::Answers("Deliver()"),
            },
        };
        [verdict, act]
    };
    acts.into_iter().chain(ends).flat_map(judged).collect()
}

/// A projector's methods (see [`methods`]).
fn projector_methods(unit: &Unit) -> Vec<Method> {
    let ctx = "ProjectionContext";
    let mut methods = answers(unit, "project", ctx, "None");
    methods.extend(end_methods(ctx, "None"));
    methods
}

/// A handler's answers to a delete and to an end of a stream it follows, which
/// it is handed whether its proto names them or not: each a method of its context
/// `ctx`, returning `returns`, that the interface does not require.
fn end_methods<'a>(ctx: &'a str, returns: &'a str) -> impl Iterator<Item = Method> + 'a {
    ENDS.into_iter().map(move |(event, name)| Method {
        name: name.to_string(),
        of: event.to_string(),
        params: vec![param("ctx", ctx)],
        returns: returns.to_string(),
        todo: match name {
            "stream_deleted" => "Nothing to do on a delete? Delete this line.".to_string(),
            _ => "Nothing to do at an end? Delete this line.".to_string(),
        },
        body: Body::Unwritten(event),
    })
}

/// What a signature names that no module of the project has: Python's own, the UUID of
/// its standard library, and the state's type variable.
const NOT_IMPORTED: [&str; 7] = ["", "None", "UUID", "list", "object", "tuple", OWN_STATE];

/// Every name in the parameter and return types of `methods`, each once, sorted.
fn words(methods: &[Method]) -> BTreeSet<String> {
    let types = methods.iter().flat_map(|method| {
        let params = method.params.iter().map(|(_, ty)| ty.as_str());
        params.chain([method.returns.as_str()])
    });
    types
        .flat_map(|ty| ty.split(|c: char| !c.is_alphanumeric() && c != '_'))
        .map(str::to_string)
        .collect()
}

/// The names of `domain.py` that `methods`' signatures name, each once, sorted.
pub(super) fn named_types(methods: &[Method]) -> BTreeSet<String> {
    let mut names = words(methods);
    names.retain(|name| !NOT_IMPORTED.contains(&name.as_str()));
    names
}

/// The import of the UUID that `methods`' outputs name, when they do.
fn uuid(methods: &[Method]) -> &'static str {
    match words(methods).contains("UUID") {
        true => "from uuid import UUID\n",
        false => "",
    }
}

/// `from <module> import (...)` of `names`, one a line; nothing for none.
fn import(module: &str, names: &BTreeSet<String>) -> String {
    if names.is_empty() {
        return String::new();
    }
    let mut out = format!("from {module} import (\n");
    for name in names {
        out.push_str(&format!("    {name},\n"));
    }
    out.push_str(")\n");
    out
}

/// `def name(self, a: A, b: B) -> R:` laid out as black lays it out at
/// `indent`, followed by `tail` (` ...` or nothing).
fn signature(indent: usize, method: &Method, tail: &str) -> String {
    let params: Vec<String> = std::iter::once("self".to_string())
        .chain(method.params.iter().map(|(p, t)| format!("{p}: {t}")))
        .collect();
    let def = format!("def {}", method.name);
    head(indent, &def, &params, &method.returns, tail)
}

/// What a handler's logic does with a delete and an end, for its doc.
const ON_ENDS: &str = " ``stream_deleted`` and ``stream_ended`` answer the delete and the end of a \
    stream it follows: until it is written, each fails as unimplemented, and leaves a dead \
    letter. ``angzarr scaffold python --missing`` adds both, each with the one line to delete \
    where nothing is to be done.";

/// What the logic does, for the interface's doc, by kind.
fn duties(unit: &Unit) -> String {
    let refusal = if unit.refusal.is_some() {
        " Its one ``refused`` callback takes the command refused, the refusal, each \
         a union of exactly those that can be (a type checker holds a match over it \
         exhaustive), and the event that led to it, None once its stream was deleted or \
         ended. It answers one fact, for the stream of that event, or None."
    } else {
        ""
    };
    let plain = " Every function is a plain ``def``: an ``async`` one is refused at the start.";
    let coroutines = " A function may be ``async``: those all run on one event loop, where \
                      one that blocks holds up the others.";
    let sends = "returning what it sends, each with its target root: a command, or a \
                 fact its target declares, which the generated dispatch sends in the \
                 arm the target declares (raising ``Bug`` for a defect).";
    match unit.kind() {
        ComponentKind::Aggregate => {
            let own = if unit.keeps_its_own() {
                " Its proto declares no state, so the state is of your own type, which \
                 you name in brackets behind this class: ``new_state`` begins it and \
                 each fold returns the next. It is folded from the events each time, and \
                 kept nowhere."
            } else {
                ""
            };
            format!(
                "each decision its ``CommandContext`` too, returning its \
                 events or one of its typed refusals (or raising ``Bug`` for a defect), \
                 ``end_stream()`` last of its events to end the stream.{own}{plain}"
            )
        }
        ComponentKind::Ingester => unreachable!("no project has an ingester"),
        ComponentKind::Policy => format!(
            "each reaction its event's ``PolicyContext`` too, {sends}{refusal}{ON_ENDS}{plain}"
        ),
        ComponentKind::Reactor => format!(
            "each act its event's ``ReactorContext`` too, {sends}{}{refusal}{ON_ENDS}{coroutines}",
            judgement(unit)
        ),
        ComponentKind::Projector => format!(
            "each projection its event's ``ProjectionContext`` too, with the event's place in \
             its stream (raising ``Bug`` for a defect).{ON_ENDS}{coroutines}"
        ),
    }
}

/// How a reactor is asked before its acts, for its interface's doc.
fn judgement(unit: &Unit) -> &'static str {
    match unit.is_judged() {
        true => {
            " Before each act its verdict is asked: ``Deliver()`` to act, or ``Skip(owed)`` \
             where the act was done before, ``owed`` what it would have answered."
        }
        false => " It is declared idempotent: each act may be done again, and no verdict is asked.",
    }
}

/// `_gen/logic.py`: the ABC of the methods, each required one abstract, so an
/// implementation lacking it fails to instantiate, naming it.
pub(super) fn interface(app: &PythonApp, unit: &Unit) -> String {
    let component = &unit.component;
    let (name, own) = (logic_name(unit), default_class(unit));
    let owner = match unit.kind() {
        ComponentKind::Aggregate => format!("the {} aggregate's logic", app.aggregate),
        ComponentKind::Projector => format!("the {} projector's logic", unit.name),
        ComponentKind::Policy => format!("the {} policy's logic", unit.name),
        ComponentKind::Reactor => format!("the {} reactor's logic", unit.name),
        ComponentKind::Ingester => unreachable!("no project has an ingester"),
    };
    let mut all = methods(unit);
    let doc = wrap(&format!(
        "\"\"\"{name}: {owner}, for ``{}``, generated from its protos: \
         ``{own}`` (``{}.py``, yours) implements it. It takes and returns \
         the plain types (:mod:`.domain`), {}",
        component.marker.full_name(),
        component.default_module(),
        duties(unit),
    ));
    let awaits = matches!(
        unit.kind(),
        ComponentKind::Projector | ComponentKind::Reactor
    );
    let (collections, typing, variable, bases) = match (unit.keeps_its_own(), awaits) {
        (true, _) => (
            "",
            "from typing import Generic as _Generic\nfrom typing import TypeVar as _TypeVar\n",
            "\n# The author's own state.\n_State = _TypeVar(\"_State\")\n",
            "ABC, _Generic[_State]",
        ),
        (_, true) => (
            "from collections.abc import Awaitable as _Awaitable\n",
            "from typing import TypeVar as _TypeVar\n",
            ANSWER,
            "ABC",
        ),
        _ => ("", "", "", "ABC"),
    };
    let mut out = format!(
        "{GENERATED}{doc}\n\"\"\"\n\nfrom __future__ import annotations\n\n\
         from abc import ABC, abstractmethod\n{collections}{typing}{}\n",
        uuid(&all),
    );
    // What it answers itself is of `domain.py` too.
    out.push_str(&import(".domain", &named_types(&all)));
    out.push_str(&format!("{variable}\n\nclass {name}({bases}):\n"));
    let class_doc = crate::common::wrap(
        &format!(
            "\"\"\"Every method {own} must define: instantiating it without one \
         raises ``TypeError`` naming it.",
        ),
        75,
    );
    out.push_str(&format!("    {}\n    \"\"\"\n", indented(&class_doc)));
    for method in &mut all {
        if awaits {
            method.returns = format!("_Answer[{}]", method.returns);
        }
        out.push_str(&match method.body {
            Body::Required => format!("\n    @abstractmethod\n{}\n", signature(4, method, " ...")),
            Body::Unwritten(event) => format!(
                "\n{}\n        raise NotImplementedError({event:?})\n",
                signature(4, method, "")
            ),
            Body::Answers(answer) => {
                format!("\n{}\n        return {answer}\n", signature(4, method, ""))
            }
        });
    }
    out
}

/// `text`'s lines after its first, indented four spaces: a docstring in a
/// class body.
fn indented(text: &str) -> String {
    text.lines()
        .enumerate()
        .map(|(i, line)| {
            if i == 0 || line.is_empty() {
                line.to_string()
            } else {
                format!("    {line}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The name of the author's own state class: `State`, underscores after it where another
/// class of the file has that.
fn own_state(unit: &Unit, taken: &BTreeSet<String>) -> String {
    let mut name = "State".to_string();
    while taken.contains(&name) || name == logic_name(unit) || name == default_class(unit) {
        name.push('_');
    }
    name
}

/// The user's first implementation, as `default_<component>.py` is created: a stub of
/// every method.
pub(super) fn implementation(unit: &Unit) -> String {
    let (name, own) = (logic_name(unit), default_class(unit));
    let mut stubs = methods(unit);
    stubs.retain(|method| !matches!(method.body, Body::Answers(_)));
    let types = named_types(&stubs);
    let mut out = format!(
        "\"\"\"{own}: the first implementation of ``{name}``, written once by\n\
         ``angzarr scaffold python`` and yours from then on: ``--missing`` adds the\n\
         methods it lacks. One that is not written yet fails when it is run.\n\"\"\"\n\n\
         from __future__ import annotations\n\n",
    );
    let (mut stdlib, mut declared, mut base) = (uuid(&stubs), String::new(), name.clone());
    if unit.keeps_its_own() {
        let state = own_state(unit, &types);
        stdlib = "from dataclasses import dataclass\n";
        declared = format!(
            "@dataclass(frozen=True, kw_only=True)\nclass {state}:\n    \
             \"\"\"What ``{own}`` knows of a stream: yours, folded from its events.\"\"\"\n\n\n"
        );
        base = format!("{name}[{state}]");
        name_state(&mut stubs, &state);
    }
    out.push_str(stdlib);
    if !stdlib.is_empty() {
        out.push('\n');
    }
    out.push_str(&import("._gen.domain", &types));
    out.push_str(&format!(
        "from ._gen.logic import {name}\n\n\n{declared}class {own}({base}):\n"
    ));
    let body: Vec<String> = stubs.iter().map(stub).collect();
    out.push_str(&body.join("\n"));
    out
}

/// The type variable in the signatures of `methods` as the author's class, `state`.
fn name_state(methods: &mut [Method], state: &str) {
    let types = methods.iter_mut().flat_map(|method| {
        let params = method.params.iter_mut().map(|(_, ty)| ty);
        params.chain([&mut method.returns])
    });
    types
        .filter(|ty| *ty == OWN_STATE)
        .for_each(|ty| *ty = state.to_string());
}

/// An implementation method: its signature and a TODO body, or, for the answer to a
/// delete or an end, the one line to delete over what then does nothing; the first state,
/// one with nothing said of it.
fn stub(method: &Method) -> String {
    let signature = signature(4, method, "");
    let todo = &method.todo;
    // The first state is made of nothing; every other method takes something.
    if method.params.is_empty() {
        return format!("{signature}\n        return {}()\n", method.returns);
    }
    if matches!(method.body, Body::Required) {
        return format!("{signature}\n        raise NotImplementedError  # TODO: {todo}\n");
    }
    // Of one that answers nothing; a policy only translates, and keeps none.
    let copies = match (method.name.as_str(), method.returns.as_str()) {
        ("stream_deleted", "None") => "        # Copies of a deleted stream are yours to erase.\n",
        _ => "",
    };
    let nothing = match method.returns.as_str() {
        "None" => "None",
        _ => "[]",
    };
    format!(
        "{signature}\n{copies}        raise NotImplementedError({todo:?})\n        \
         return {nothing}\n"
    )
}
