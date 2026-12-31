//! The logic interface (`_gen/logic.py`: an `abc.ABC` of the required methods
//! over the plain types), the CLI's, and its implementation
//! (`default_<component>.py`, a stub of every method), the user's, written once.
//! Every method is required, a policy's one refusal callback when a command it
//! sends can refuse, but a handler's answers to a delete and to an end of a
//! stream it follows, which fail until they are written.

use std::collections::BTreeSet;

use crate::model::{ComponentKind, Input};

use super::layout::{head, wrap};
use super::names::{self, class, method};
use super::{GENERATED, PythonApp, Unit};

/// One method of the logic interface.
pub(super) struct Method {
    pub(super) name: String,
    /// What it is of, by its full name: the message that it answers, or its component.
    pub(super) of: String,
    /// A coroutine: `async def`.
    asynchronous: bool,
    /// `(param, type)`, after `self`.
    params: Vec<(String, String)>,
    returns: String,
    todo: String,
    /// The event a method that the interface does not require answers, a
    /// delete or an end: until the author writes it, it fails as
    /// unimplemented (GEN-ANSWER-003).
    unwritten: Option<&'static str>,
}

/// The interface's name: its component's, as Rust's trait is named.
pub(super) fn logic_name(unit: &Unit) -> String {
    names::interface(&unit.component.name)
}

/// The name of the class that implements it.
pub(super) fn default_class(unit: &Unit) -> String {
    format!("Default{}", unit.component.name)
}

/// What a decision of `input` returns: a list of its emits (decision
/// 14.75; None when it lists none: it records no events, decision
/// 14.146), or one of its typed refusals.
fn decided(input: &Input) -> String {
    let events = match input.emits.as_slice() {
        [] => "None".to_string(),
        events => {
            let names: Vec<String> = events.iter().map(class).collect();
            format!("list[{}]", names.join(" | "))
        }
    };
    std::iter::once(events)
        .chain(input.refuses.iter().map(class))
        .collect::<Vec<_>>()
        .join(" | ")
}

/// The interface's methods, by kind, every one required. An aggregate's: a
/// decision per command (or fact) from the state and its context (the harness's
/// `CommandContext`, re-exported by `domain.py`), returning what it emits or a
/// typed refusal, and a fold per event from the state to the next state. A
/// policy's: a reaction per event from the event, its source root and its
/// page's context, returning the commands and facts it sends, each with its
/// root. A policy's one `refused` callback, when a command it sends can refuse:
/// the command refused and the refusal, each a choice of exactly those that can
/// be, and its `RefusalContext`, answering as its reactions do, any command or
/// fact its `sends` lists (decisions 14.89, 14.140). A projector's: a coroutine
/// per event from the event and its page's context. An aggregate that declares
/// no state is handed none and folds nothing. All of it in the plain types
/// (`domain.py`).
pub(super) fn methods(unit: &Unit) -> Vec<Method> {
    match unit.kind() {
        ComponentKind::Aggregate => aggregate_methods(unit),
        ComponentKind::Projector => projector_methods(unit),
        ComponentKind::Policy => policy_methods(unit),
        ComponentKind::Reactor | ComponentKind::Ingester => {
            unreachable!("no code is generated for a reactor or an ingester")
        }
    }
}

/// A `(name, type)` parameter.
fn param(name: &str, ty: &str) -> (String, String) {
    (name.to_string(), ty.to_string())
}

/// `messages`' names as a union, `object` for none.
fn union(messages: &[prost_reflect::MessageDescriptor]) -> String {
    match messages {
        [] => "object".to_string(),
        _ => messages.iter().map(class).collect::<Vec<_>>().join(" | "),
    }
}

/// An aggregate's methods (see [`methods`]).
fn aggregate_methods(unit: &Unit) -> Vec<Method> {
    let component = &unit.component;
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
            asynchronous: false,
            params: std::iter::once(param(param_name, ty))
                .chain((component.state.iter()).map(|state| param("state", &class(state))))
                .chain([param("ctx", "CommandContext")])
                .collect(),
            returns: decided(input),
            todo: format!("{todo} {ty}"),
            unwritten: None,
        }
    });
    decisions.chain(folds(unit)).collect()
}

/// An aggregate's folds: one per event, from the state it declares to the next
/// state.
fn folds(unit: &Unit) -> impl Iterator<Item = Method> + '_ {
    let state = unit.component.state.as_ref();
    let folded = state
        .into_iter()
        .flat_map(|state| (unit.component.events.iter()).map(move |event| (class(state), event)));
    folded.map(|(state, event)| Method {
        name: method("apply_", event),
        of: event.full_name().to_string(),
        asynchronous: false,
        params: vec![param("state", &state), param("event", &class(event))],
        returns: state,
        todo: format!("fold {} into the state", class(event)),
        unwritten: None,
    })
}

/// A policy's one refusal callback (see [`methods`]), `returns` its answer.
fn callback(unit: &Unit, returns: String) -> Option<Method> {
    let path = unit.refusal.as_ref()?;
    let params = vec![
        param("command", &union(&path.refusable)),
        param("refusal", &union(&path.refusals)),
        param("ctx", "RefusalContext"),
    ];
    Some(Method {
        name: "refused".to_string(),
        of: unit.component.marker.full_name().to_string(),
        asynchronous: false,
        params,
        returns,
        todo: "answer the refusal".to_string(),
        unwritten: None,
    })
}

/// A policy's methods (see [`methods`]).
fn policy_methods(unit: &Unit) -> Vec<Method> {
    let sent = union(&unit.answers_with);
    let reactions = unit.component.events.iter().map(|event| {
        let ty = class(event);
        Method {
            name: method("", event),
            of: event.full_name().to_string(),
            asynchronous: false,
            params: vec![
                param("event", &ty),
                param("source", "bytes"),
                param("ctx", "PageContext"),
            ],
            returns: format!("list[tuple[bytes, {sent}]]"),
            todo: format!("react to {ty}"),
            unwritten: None,
        }
    });
    let answered = format!("list[tuple[bytes, {}]]", union(&unit.answers_with));
    let params = [param("source", "bytes"), param("ctx", "PageContext")];
    (reactions.chain(callback(unit, answered.clone())))
        .chain(end_methods(false, &params, &answered))
        .collect()
}

/// A handler's answers to a delete and to an end of a stream it follows, which
/// it is handed whether its proto names them or not: each a method of
/// `params`, returning `returns`, that the interface does not require.
fn end_methods<'a>(
    asynchronous: bool,
    params: &'a [(String, String)],
    returns: &'a str,
) -> impl Iterator<Item = Method> + 'a {
    crate::model::ENDS
        .into_iter()
        .map(move |(event, name)| Method {
            name: name.to_string(),
            of: event.to_string(),
            asynchronous,
            params: params.to_vec(),
            returns: returns.to_string(),
            todo: match name {
                "stream_deleted" => "Nothing to do on a delete? Delete this line.".to_string(),
                _ => "Nothing to do at an end? Delete this line.".to_string(),
            },
            unwritten: Some(event),
        })
}

/// A projector's methods (see [`methods`]).
fn projector_methods(unit: &Unit) -> Vec<Method> {
    let projections = unit.component.events.iter().map(|event| {
        let ty = class(event);
        Method {
            name: method("project_", event),
            of: event.full_name().to_string(),
            asynchronous: true,
            params: vec![param("event", &ty), param("ctx", "PageContext")],
            returns: "None".to_string(),
            todo: format!("project {ty}"),
            unwritten: None,
        }
    });
    projections
        .chain(end_methods(true, &[param("ctx", "PageContext")], "None"))
        .collect()
}

/// The plain types `methods`' signatures name, each once, sorted: every name in their
/// parameter and return types but Python's own, which no plain type has.
pub(super) fn named_types(methods: &[Method]) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for method in methods {
        let types = method
            .params
            .iter()
            .map(|(_, ty)| ty.as_str())
            .chain(std::iter::once(method.returns.as_str()));
        for ty in types {
            for word in ty.split(|c: char| !c.is_alphanumeric() && c != '_') {
                if !["", "None", "bytes", "list", "object", "tuple"].contains(&word) {
                    names.insert(word.to_string());
                }
            }
        }
    }
    names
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
    let def = if method.asynchronous {
        "async def"
    } else {
        "def"
    };
    head(
        indent,
        &format!("{def} {}", method.name),
        &params,
        &method.returns,
        tail,
    )
}

/// What a handler's logic does with a delete and an end, for its doc.
const ENDS: &str = " ``stream_deleted`` and ``stream_ended`` answer the delete and the end of a \
    stream it follows: until it is written, each fails as unimplemented, and leaves a dead \
    letter. ``angzarr scaffold python --missing`` adds both, each with the one line to delete \
    where nothing is to be done.";

/// What the logic does, for the interface's doc, by kind.
fn duties(unit: &Unit) -> String {
    let refusal = if unit.refusal.is_some() {
        " Its one ``refused`` callback takes the command refused and the \
         refusal, each a union of exactly those that can be (a type checker holds \
         a match over it exhaustive), and its ``RefusalContext``, and answers as \
         a reaction does, anything its sends lists: it cannot decline."
    } else {
        ""
    };
    match unit.kind() {
        ComponentKind::Aggregate => "each decision its ``CommandContext`` too, returning its \
             events or one of its typed refusals (or raising ``Bug`` for a defect)."
            .to_string(),
        ComponentKind::Reactor | ComponentKind::Ingester => {
            unreachable!("no code is generated for a reactor or an ingester")
        }
        ComponentKind::Policy => format!(
            "each reaction its event's source root and ``PageContext`` too, \
             returning what it sends, each with its target root: a command, or a \
             fact its target declares, which the generated dispatch sends in the \
             arm the target declares (raising ``Bug`` for a defect).{refusal}{ENDS}"
        ),
        ComponentKind::Projector => format!(
            "each projection a coroutine, its event's ``PageContext`` too (the source \
             aggregate is its cover's) (raising ``Bug`` for a defect).{ENDS}"
        ),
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
        ComponentKind::Reactor | ComponentKind::Ingester => {
            unreachable!("no code is generated for a reactor or an ingester")
        }
    };
    let all = methods(unit);
    let doc = wrap(&format!(
        "\"\"\"{name}: {owner}, for ``{}``, generated from its protos: \
         ``{own}`` (``{}.py``, yours) implements it. It takes and returns \
         the plain types (:mod:`.domain`), {}",
        component.marker.full_name(),
        component.default_module(),
        duties(unit),
    ));
    let mut out = format!(
        "{GENERATED}{doc}\n\"\"\"\n\nfrom __future__ import annotations\n\n\
         from abc import ABC, abstractmethod\n\n"
    );
    out.push_str(&import(".domain", &named_types(&all)));
    out.push_str(&format!("\n\nclass {name}(ABC):\n"));
    let class_doc = crate::common::wrap(
        &format!(
            "\"\"\"Every method {own} must define: instantiating it without one \
         raises ``TypeError`` naming it.",
        ),
        75,
    );
    out.push_str(&format!("    {}\n    \"\"\"\n", indented(&class_doc)));
    for method in &all {
        out.push_str(&match method.unwritten {
            None => format!("\n    @abstractmethod\n{}\n", signature(4, method, " ...")),
            Some(event) => format!(
                "\n{}\n        raise NotImplementedError({event:?})\n",
                signature(4, method, "")
            ),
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

/// The user's first implementation, as `default_<component>.py` is created: a stub of
/// every method.
pub(super) fn implementation(unit: &Unit) -> String {
    let (name, own) = (logic_name(unit), default_class(unit));
    let stubs = methods(unit);
    let mut out = format!(
        "\"\"\"{own}: the first implementation of ``{name}``, written once by\n\
         ``angzarr scaffold python`` and yours from then on: ``--missing`` adds the\n\
         methods it lacks. One that is not written yet fails when it is run.\n\"\"\"\n\n\
         from __future__ import annotations\n\n",
    );
    out.push_str(&import("._gen.domain", &named_types(&stubs)));
    out.push_str(&format!(
        "from ._gen.logic import {name}\n\n\nclass {own}({name}):\n"
    ));
    let body: Vec<String> = stubs.iter().map(stub).collect();
    out.push_str(&body.join("\n"));
    out
}

/// An implementation method: its signature and a TODO body, or, for the answer to a
/// delete or an end, the one line to delete over what then does nothing.
fn stub(method: &Method) -> String {
    let signature = signature(4, method, "");
    let todo = &method.todo;
    if method.unwritten.is_none() {
        return format!("{signature}\n        raise NotImplementedError  # TODO: {todo}\n");
    }
    // A projector's, which answers nothing; a policy only translates, and keeps none.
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
