//! The logic interface (`_gen/logic.py`: an `abc.ABC` of the required
//! methods over the plain types), the CLI's, and its implementation
//! (`default_<component>.py`, every method a TODO), the user's, written once. Every
//! method is required: an aggregate has no optional refusal handler (the
//! event handler that sent the command answers its refusal), and a policy's
//! or process manager's one refusal callback is required when a command it
//! sends can refuse.

use std::collections::BTreeSet;

use crate::common::snake;
use crate::model::{ComponentKind, Input};

use super::layout::{head, wrap};
use super::{GENERATED, PythonApp, Unit};

/// One method of the logic interface.
struct Method {
    name: String,
    /// A coroutine: `async def`.
    asynchronous: bool,
    /// `(param, type)`, after `self`.
    params: Vec<(String, String)>,
    returns: String,
    todo: String,
}

/// The interface's name: its component's stem, as Rust's trait is named
/// (Scheme A): an aggregate's or process manager's state less `State`
/// (`PlayerState` as `Player`), a policy's or projector's anchor as it is.
pub(super) fn logic_name(unit: &Unit) -> String {
    unit.component.name.clone()
}

/// What a decision of `input` returns: a list of its emits (decision
/// 14.75; None when it lists none: it records no events, decision
/// 14.146), or one of its typed refusals.
fn decided(input: &Input) -> String {
    let events = match input.emits.as_slice() {
        [] => "None".to_string(),
        events => {
            let names: Vec<&str> = events.iter().map(|e| e.name()).collect();
            format!("list[{}]", names.join(" | "))
        }
    };
    std::iter::once(events)
        .chain(input.refuses.iter().map(|r| r.name().to_string()))
        .collect::<Vec<_>>()
        .join(" | ")
}

/// The interface's methods, by kind, every one required. An aggregate's: a
/// decision per command (or fact) from the state and its context (the
/// harness's `CommandContext`, re-exported by `domain.py`), returning what
/// it emits or a typed refusal, and a fold per event from the state to the
/// next state. A policy's: a reaction per event from the event, its source
/// root and its page's context, returning the target's commands and facts
/// it sends, each with its root. A process manager's: a reaction per event
/// it handles from the event, its state and its page's context, returning
/// its `Reaction` (its own events, and the commands and facts it sends,
/// each with its root), and a fold per own event. A policy's or process
/// manager's one `refused` callback, when a command it sends can refuse:
/// the command refused and the refusal, each a choice of exactly those that
/// can be, and its `RefusalContext`, answering as its reactions do, any
/// command or fact its `sends` lists (decisions 14.89, 14.140). A
/// projector's: a coroutine per event from the projection, the event and
/// its page's context, returning the next projection. All of it in the
/// plain types (`domain.py`).
fn methods(unit: &Unit) -> Vec<Method> {
    match unit.kind() {
        ComponentKind::Aggregate => aggregate_methods(unit),
        ComponentKind::ProcessManager => process_manager_methods(unit),
        ComponentKind::Policy => policy_methods(unit),
        ComponentKind::Projector => projector_methods(unit),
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
        _ => messages
            .iter()
            .map(|m| m.name())
            .collect::<Vec<_>>()
            .join(" | "),
    }
}

/// An aggregate's methods (see [`methods`]).
fn aggregate_methods(unit: &Unit) -> Vec<Method> {
    let component = &unit.component;
    let state = component.anchor.name();
    let decisions = component.inputs.iter().map(|input| {
        let ty = input.message.name();
        let (param_name, todo) = if input.fact {
            ("fact", "record")
        } else {
            ("cmd", "decide")
        };
        Method {
            name: snake(ty),
            asynchronous: false,
            params: vec![
                param(param_name, ty),
                param("state", state),
                param("ctx", "CommandContext"),
            ],
            returns: decided(input),
            todo: format!("{todo} {ty}"),
        }
    });
    decisions.chain(folds(unit)).collect()
}

/// An aggregate's or a process manager's folds: one per event, from the
/// state to the next state.
fn folds(unit: &Unit) -> impl Iterator<Item = Method> + '_ {
    let state = unit.component.anchor.name();
    unit.component.events.iter().map(move |event| {
        let ty = event.name();
        Method {
            name: format!("apply_{}", snake(ty)),
            asynchronous: false,
            params: vec![param("state", state), param("event", ty)],
            returns: state.to_string(),
            todo: format!("fold {ty} into the state"),
        }
    })
}

/// A policy's or process manager's one refusal callback (see [`methods`]),
/// `state` its state's type for a process manager, `returns` its answer.
fn callback(unit: &Unit, state: Option<&str>, returns: String) -> Option<Method> {
    let path = unit.refusal.as_ref()?;
    let mut params = vec![
        param("command", &union(&path.refusable)),
        param("refusal", &union(&path.refusals)),
    ];
    params.extend(state.map(|state| param("state", state)));
    params.push(param("ctx", "RefusalContext"));
    Some(Method {
        name: "refused".to_string(),
        asynchronous: false,
        params,
        returns,
        todo: "answer the refusal".to_string(),
    })
}

/// A process manager's methods (see [`methods`]).
fn process_manager_methods(unit: &Unit) -> Vec<Method> {
    let state = unit.component.anchor.name();
    let reactions = unit.component.handles.iter().map(|event| {
        let ty = event.name();
        Method {
            name: snake(ty),
            asynchronous: false,
            params: vec![
                param("event", ty),
                param("state", state),
                param("ctx", "PageContext"),
            ],
            returns: "Reaction".to_string(),
            todo: format!("react to {ty}"),
        }
    });
    let callback = callback(unit, Some(state), "Reaction".to_string());
    reactions.chain(callback).chain(folds(unit)).collect()
}

/// A policy's methods (see [`methods`]).
fn policy_methods(unit: &Unit) -> Vec<Method> {
    let sent = union(&unit.reacts_with);
    let reactions = unit.component.events.iter().map(|event| {
        let ty = event.name();
        Method {
            name: snake(ty),
            asynchronous: false,
            params: vec![
                param("event", ty),
                param("source", "bytes"),
                param("ctx", "PageContext"),
            ],
            returns: format!("list[tuple[bytes, {sent}]]"),
            todo: format!("react to {ty}"),
        }
    });
    let answered = format!("list[tuple[bytes, {}]]", union(&unit.answers_with));
    reactions.chain(callback(unit, None, answered)).collect()
}

/// A projector's methods (see [`methods`]).
fn projector_methods(unit: &Unit) -> Vec<Method> {
    let projection = unit.component.anchor.name();
    let projections = unit.component.events.iter().map(|event| {
        let ty = event.name();
        Method {
            name: format!("project_{}", snake(ty)),
            asynchronous: true,
            params: vec![
                param("projection", projection),
                param("event", ty),
                param("ctx", "PageContext"),
            ],
            returns: projection.to_string(),
            todo: format!("project {ty}"),
        }
    });
    projections.collect()
}

/// The plain types `methods`' signatures name, each once, sorted: every
/// capitalised name in their parameter and return types.
fn named_types(methods: &[&Method]) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for method in methods {
        let types = method
            .params
            .iter()
            .map(|(_, ty)| ty.as_str())
            .chain(std::iter::once(method.returns.as_str()));
        for ty in types {
            for word in ty.split(|c: char| !c.is_alphanumeric() && c != '_') {
                if word.starts_with(|c: char| c.is_ascii_uppercase()) && word != "None" {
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
        ComponentKind::ProcessManager => format!(
            "each reaction its state and its event's ``PageContext`` too, returning \
             its ``Reaction``: its own events, and what it sends, each with its \
             destination root, a command or a fact as its destination declares it \
             (raising ``Bug`` for a defect). Each fold returns the next state.{refusal}"
        ),
        ComponentKind::Policy => format!(
            "each reaction its event's source root and ``PageContext`` too, \
             returning what it sends, each with its target root: a command, or a \
             fact its target declares, which the generated dispatch sends in the \
             arm the target declares (raising ``Bug`` for a defect).{refusal}"
        ),
        ComponentKind::Projector => "each projection a coroutine, its event's ``PageContext`` \
             too (the source aggregate is its cover's), returning the next projection \
             (raising ``Bug`` for a defect)."
            .to_string(),
    }
}

/// `_gen/logic.py`: the ABC of the required methods, each abstract, so an
/// implementation lacking one fails to instantiate, naming it.
pub(super) fn interface(app: &PythonApp, unit: &Unit) -> String {
    let component = &unit.component;
    let name = logic_name(unit);
    let owner = match unit.kind() {
        ComponentKind::Aggregate => format!("the {} aggregate's logic", app.aggregate),
        ComponentKind::ProcessManager => format!("the {} process manager's logic", unit.name),
        ComponentKind::Policy => format!("the {} policy's logic", unit.name),
        ComponentKind::Projector => format!("the {} projector's logic", unit.name),
    };
    let all = methods(unit);
    let doc = wrap(&format!(
        "\"\"\"{name}: {owner}, for ``{}``, generated from its protos: \
         ``Default{name}`` (``{}.py``, yours) implements it. It takes and returns \
         the plain types (:mod:`.domain`), {}",
        component.anchor.full_name(),
        component.default_module(),
        duties(unit),
    ));
    let mut out = format!(
        "{GENERATED}{doc}\n\"\"\"\n\nfrom __future__ import annotations\n\n\
         from abc import ABC, abstractmethod\n\n"
    );
    out.push_str(&import(
        ".domain",
        &named_types(&all.iter().collect::<Vec<_>>()),
    ));
    out.push_str(&format!("\n\nclass {name}(ABC):\n"));
    let class_doc = crate::common::wrap(
        &format!(
            "\"\"\"Every method Default{name} must define: instantiating it without one \
         raises ``TypeError`` naming it.",
        ),
        75,
    );
    out.push_str(&format!("    {}\n    \"\"\"\n", indented(&class_doc)));
    for method in &all {
        out.push_str(&format!(
            "\n    @abstractmethod\n{}\n",
            signature(4, method, " ...")
        ));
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
/// every method, and no optional or selected one to name
/// ([`crate::ScaffoldFile`]).
pub(super) fn implementation(unit: &Unit) -> (String, Vec<String>, Vec<String>) {
    let name = logic_name(unit);
    let stubs = methods(unit);
    let mut out = format!(
        "\"\"\"Default{name}: the first implementation of ``{name}``, written once by\n\
         ``angzarr scaffold python`` and yours from then on: ``--missing`` adds the\n\
         required methods it lacks, each a TODO.\n\"\"\"\n\n\
         from __future__ import annotations\n\n",
    );
    out.push_str(&import(
        "._gen.domain",
        &named_types(&stubs.iter().collect::<Vec<_>>()),
    ));
    out.push_str(&format!(
        "from ._gen.logic import {name}\n\n\nclass Default{name}({name}):\n"
    ));
    let body: Vec<String> = stubs.iter().map(stub).collect();
    out.push_str(&body.join("\n"));
    (out, Vec::new(), Vec::new())
}

/// An implementation method: its signature and a TODO body.
fn stub(method: &Method) -> String {
    format!(
        "{}\n        raise NotImplementedError  # TODO: {}\n",
        signature(4, method, ""),
        method.todo
    )
}
