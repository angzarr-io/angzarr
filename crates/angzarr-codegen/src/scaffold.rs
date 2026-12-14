//! What a project's protos give an angzarr-embedded application besides the
//! domain types, split so the user never edits a generated file and a run
//! never rewrites the user's (decision item S):
//!
//! - the user's, written once into the source tree by `angzarr scaffold
//!   rust`: per component its first implementation (`Default<Component>` in
//!   `default_<component>.rs`, every
//!   body `todo!()` but the `snapshot` and `restore` its configuration
//!   selects ([`ScaffoldConfig`]), which take snapshots of the state it
//!   holds) of the component's interface, importing nothing of
//!   angzarr-embedded directly: their context types, `Failed`,
//!   `RetryableStatus`, `Compensation` and `Bug` are the generated domain
//!   layer's re-exports and its own (`Failed::retryable_bug(status, &bug)`
//!   included);
//! - the CLI's, regenerated into `OUT_DIR` every build: each component's
//!   interface, a trait over the domain types, in the domain layer
//!   ([`markup_domain`]), so an implementation in another crate implements
//!   it; the adapters ([`adapters`]), each component's angzarr-embedded
//!   markup delegating to its interface; and [`register`], which registers
//!   every adapter with angzarr-embedded's `Registry`, so an application
//!   calls one function.
//!
//! A change to the protos reaches the user as a compile error on their
//! implementation, never inside the generated layer. Pure, as the rest of
//! the crate: descriptors (and, for [`complete`], the user's current file)
//! in, source out. Reading and writing files is angzarr-build's.

use angzarr_proto::v1::ConflictMode;
use proc_macro2::TokenStream;
use quote::{format_ident, quote};

use crate::common::{refusal_choice_name, sent_refusals, snake};
use crate::error::{CodegenError, UseError};
use crate::model::{self, ALL_KINDS, Component, ComponentKind, Input, owner};
use crate::rust::{ident, root};
use crate::{Generated, generate};

/// One file of a scaffold.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ScaffoldFile {
    /// The component's anchor message, e.g. `buyin.v1.WalletState`.
    pub component: String,
    /// Where it goes, relative to the crate's `src` (`wallet.rs`) or the
    /// project's root.
    pub path: String,
    /// The file as it is created: a user's implementation holds a stub of
    /// every required method and of the optional ones it is created with.
    pub source: String,
    pub owner: Owner,
    /// A user's implementation's optional methods, by name: the refusal
    /// callbacks its interface offers and never requires. Every other
    /// method of `source` is required.
    pub optional: Vec<String>,
    /// The optional methods selected for it, by name: each is in `source`, and is added to an
    /// existing file that lacks it.
    pub selected: Vec<String>,
}

impl ScaffoldFile {
    /// A file with no optional methods.
    pub(crate) fn new(component: String, path: String, source: String, owner: Owner) -> Self {
        ScaffoldFile {
            component,
            path,
            source,
            owner,
            optional: Vec::new(),
            selected: Vec::new(),
        }
    }
}

/// Who owns a scaffolded file.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Owner {
    /// The user's: written once when absent; an existing one is only ever
    /// completed with the stubs it lacks.
    User,
    /// The CLI's: rewritten on every run, opening with the generated
    /// marker ([`crate::GENERATED_MARKER`]), never edited by hand.
    Generated,
    /// A file an earlier scaffold wrote and this one no longer does (an
    /// interface now generated elsewhere): reported where it is, never
    /// written or deleted.
    Obsolete,
    /// A generated file another tool writes in the same run (buf's message
    /// types): never written here, and never swept as an orphan.
    External,
}

/// A user's existing file against its fresh scaffold ([`complete`]): the
/// file with what is to be added, and what is reported.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Completion {
    /// The file with the stubs added, when any is: `--missing`'s required
    /// methods, and the selected optional ones.
    pub completed: Option<String>,
    pub notes: Notes,
}

/// What a user's existing file lacks, and has beyond, against its fresh
/// scaffold, each method by name: reported, never acted on.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Notes {
    /// Required methods it lacks and that are not added.
    pub lacks: Vec<String>,
    /// Methods for a message the protos no longer declare there.
    pub obsolete: Vec<String>,
    /// Optional methods its interface offers that it does not define.
    pub optional: Vec<String>,
    /// A manifest's pins that are not this CLI's.
    pub drift: Vec<PinDrift>,
}

/// A dependency a user's manifest pins at another revision than this CLI's
/// scaffold would: reported, the manifest never edited (item S Q8).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct PinDrift {
    /// The dependency, as the manifest names it (`angzarr-client`).
    pub dependency: String,
    /// The revision the manifest pins.
    pub pinned: String,
    /// The revision this CLI pins.
    pub cli: String,
}

/// The scaffold of every component declared in `files`: its first
/// implementation (`Default<Component>` in `default_<component>.rs`), the
/// user's, of its generated interface; and the interface an earlier
/// scaffold wrote beside it (`<anchor>.rs`), now the domain layer's,
/// [`Owner::Obsolete`]. Every
/// method is required, a policy's refusal callback too (decisions 14.89, 14.99),
/// so each is stubbed.
///
/// A policy is scaffolded when an aggregate or a process manager of the
/// descriptor set owns each of its sources and its `output_aggregate`.
pub fn scaffold(descriptor_set: &[u8], files: &[&str]) -> Result<Vec<ScaffoldFile>, CodegenError> {
    scaffold_with(descriptor_set, files, &[], &[], &ScaffoldConfig::default())
}

/// What the scaffold writes beyond each component's required methods, per
/// component: the host config's (`angzarr.yaml`) `component` entries'
/// `scaffold` ([`host_scaffold`](crate::host_scaffold)).
///
/// ```yaml
/// component:
///   - name: orders
///     kind: aggregate
///     language: rust
///     scaffold:
///       snapshots: true
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScaffoldConfig {
    /// The aggregates and process managers, by component name
    /// (`ComponentOptions.component_name`), whose implementation the
    /// scaffold writes taking snapshots: overriding the interface's
    /// `snapshot` and `restore` (angzarr-embedded's `markup::Snapshots`),
    /// over the state it holds. Every other one keeps the interface's
    /// defaults and takes none; its implementation may override them
    /// later all the same, and `--missing` offers them.
    pub snapshots: Vec<String>,
}

/// [`scaffold`], each component's implementation importing its package's
/// domain layer at the Rust path `aggregate` names for it, and holding a wire
/// state at the path `wire` names (`crate::domain` and `crate::wire` for a
/// package neither names), as [`markup_domain_with`] places them, and
/// written as `config` says. A component `config` names that `files`
/// declare as a policy or a projector is refused
/// ([`UseError::ScaffoldNoComponent`]); one they do not declare is
/// another crate's, and left to it.
pub fn scaffold_with(
    descriptor_set: &[u8],
    files: &[&str],
    wire: &[(&str, &str)],
    domain: &[(&str, &str)],
    config: &ScaffoldConfig,
) -> Result<Vec<ScaffoldFile>, CodegenError> {
    let components = model::components(descriptor_set, files, ALL_KINDS)?;
    let pool = model::pool_components(descriptor_set)?;
    let paths = crate::Paths::of(wire, domain)?;
    if let Some(stateless) = components
        .iter()
        .find(|c| !c.kind.is_stateful() && config.snapshots.contains(&c.component_name))
    {
        return Err(UseError::ScaffoldNoComponent {
            component: stateless.component_name.clone(),
        }
        .into());
    }
    let scaffolded: Vec<&Component> = (components.iter())
        .filter(|c| c.is_connected(&pool))
        .collect();
    one_policy_of_each_name(&scaffolded)?;
    let mut out = Vec::new();
    for component in scaffolded {
        let obsolete = snake(component.anchor.name());
        let anchor = component.anchor.full_name().to_string();
        let home = home(component, &pool, Generation::Ordinary)?;
        let methods = interface_methods(component, &pool, home, &paths)?;
        let selected =
            component.kind.is_stateful() && config.snapshots.contains(&component.component_name);
        let stubs: Vec<&Method> = methods
            .iter()
            .filter(|m| m.default.is_none() || selected)
            .collect();
        out.push(ScaffoldFile::new(
            anchor.clone(),
            format!("{obsolete}.rs"),
            String::new(),
            Owner::Obsolete,
        ));
        let mut implementation = ScaffoldFile::new(
            anchor,
            format!("{}.rs", component.default_module()),
            impl_source(component, home, &stubs, wire, domain),
            Owner::User,
        );
        if component.kind.is_stateful() {
            implementation.optional = SNAPSHOT_METHODS.map(String::from).to_vec();
            if selected {
                implementation.selected = implementation.optional.clone();
            }
        }
        out.push(implementation);
    }
    Ok(crate::headed_files(out))
}

/// One method of a component's interface: its name, receiver,
/// parameters and what it returns.
struct Method {
    name: String,
    receiver: &'static str,
    /// `(param, type)`, after the receiver.
    params: Vec<(String, String)>,
    returns: Option<String>,
    /// An async method: the interface's returns the future of `returns`
    /// (`impl Future<Output = ..> + Send`), its implementation's is an
    /// `async fn`.
    asynchronous: bool,
    /// Whether this is a policy's one refusal callback. Every method is
    /// required.
    refused: bool,
    /// The implementation's body, when the scaffold can write it over the
    /// anchor's domain type it holds: `snapshot`'s and `restore`'s. Else
    /// `todo!()`.
    body: Option<&'static str>,
    /// The interface's default body, for a method it does not require:
    /// `snapshot`'s and `restore`'s, which take no snapshot. The scaffold
    /// writes such a method only where its configuration selects it.
    default: Option<String>,
}

impl Method {
    /// The signature as rustfmt lays it out at an indent of 4: on one line
    /// when it fits in 100 columns, else one parameter a line. `prefix`
    /// prefixes the parameters (`_` in an implementation, which writes an
    /// async method as an `async fn`: `implementation`).
    fn signature(&self, prefix: &str, end: &str, implementation: bool) -> String {
        let asyncness = if self.asynchronous && implementation {
            "async "
        } else {
            ""
        };
        let output = match (&self.returns, self.asynchronous && !implementation) {
            (Some(r), true) => format!(" -> impl std::future::Future<Output = {r}> + Send"),
            (Some(r), false) => format!(" -> {r}"),
            (None, _) => String::new(),
        };
        // A receiver naming its parameter (`state: &mut Self`) takes the
        // prefix too.
        let receiver = match self.receiver.contains(':') {
            true => format!("{prefix}{}", self.receiver),
            false => self.receiver.to_string(),
        };
        let params: Vec<String> = std::iter::once(receiver)
            .chain(self.params.iter().map(|(p, t)| format!("{prefix}{p}: {t}")))
            .collect();
        let line = format!(
            "    {asyncness}fn {}({}){output}{end}",
            self.name,
            params.join(", ")
        );
        if line.len() <= MAX_WIDTH {
            return line;
        }
        let params: String = params.iter().map(|p| format!("        {p},\n")).collect();
        format!(
            "    {asyncness}fn {}(\n{params}    ){output}{end}",
            self.name
        )
    }
}

/// rustfmt's default line width, which the scaffold is laid out to.
const MAX_WIDTH: usize = 100;

/// A method name for `message`: its snake case, raw where it is a keyword.
pub(crate) fn method(message: &str) -> String {
    ident(&snake(message)).to_string()
}

/// What `input`'s decision returns (the owner's ruling "R9 generated
/// API"): its emits enum, exactly the events its `emits` lists, a
/// command's over the implementation's state (`Self`), whose `then` steps
/// read it.
fn decided(input: &Input) -> String {
    let name = crate::common::emits_name(input);
    match input.fact {
        true => name,
        false => format!("{name}<Self>"),
    }
}

/// The typed refusal `input` refuses with, as the domain layer names it:
/// its one type, or the choice of several; `None` when it names none.
pub(crate) fn refusal_type(input: &Input) -> Option<String> {
    match input.refuses.as_slice() {
        [] => None,
        [one] => Some(one.name().to_string()),
        _ => Some(refusal_choice_name(&input.message)),
    }
}

/// A `(name, type)` parameter.
fn param(name: &str, ty: impl Into<String>) -> (String, String) {
    (name.to_string(), ty.into())
}

/// A component's interface, by kind, required methods first: a type of a
/// package other than its layer's named at that package's layer in
/// `paths`.
fn interface_methods(
    component: &Component,
    pool: &[Component],
    home: Home,
    paths: &crate::Paths,
) -> Result<Vec<Method>, CodegenError> {
    match component.kind {
        ComponentKind::Projector => projector_methods(component, paths),
        ComponentKind::Policy => policy_methods(component, pool, home, paths),
        ComponentKind::ProcessManager => process_manager_methods(component, pool, paths),
        ComponentKind::Aggregate => Ok(aggregate_methods(component)),
    }
}

/// A projector's interface: a projection per event, in its own package's
/// layer, an event of another package (its aggregate's) named at that
/// package's layer in `paths`.
fn projector_methods(
    component: &Component,
    paths: &crate::Paths,
) -> Result<Vec<Method>, CodegenError> {
    let home = Home::Package(component.anchor.package_name());
    let mut projections = Vec::with_capacity(component.events.len());
    for event in &component.events {
        let ty = crate::rust::at_home_text(event, home, paths)?;
        projections.push(Method {
            name: method(event.name()),
            receiver: "&mut self",
            params: vec![
                param("event", format!("&{ty}")),
                param("ctx", "&ProjectionContext"),
            ],
            returns: Some("Result<(), Bug>".to_string()),
            asynchronous: true,
            refused: false,
            body: None,
            default: None,
        });
    }
    Ok(projections)
}

/// A policy's interface: a reaction per event, each a pure function of the
/// event returning its `Outputs` (the owner's ruling "R9 generated API"),
/// which hold only what its `sends` lists of its destination, and, when a
/// command it sends can refuse, its one required `refused` callback: the
/// command refused (a choice of exactly the sent commands that can
/// refuse), the refusal (a choice of exactly their refusal messages, so a
/// missing arm does not compile) and the refused answer, returning
/// `Outputs` of anything its `sends` lists, of any aggregate (a
/// compensation to its source among them), possibly none, or a `Bug`; it
/// cannot decline (decisions 14.89, 14.126, 14.140). A policy sending no
/// command that can refuse needs none. Its interface is in the layer of
/// `home` ([`home`]): an event of another package is named at that
/// package's layer in `paths`.
fn policy_methods(
    component: &Component,
    pool: &[Component],
    home: Home,
    paths: &crate::Paths,
) -> Result<Vec<Method>, CodegenError> {
    let target = component.target(pool)?;
    let mut reactions = Vec::with_capacity(component.events.len());
    for event in &component.events {
        let ty = crate::rust::at_home_text(event, home, paths)?;
        reactions.push(Method {
            name: method(event.name()),
            receiver: "&self",
            params: vec![
                param("event", format!("&{ty}")),
                param("ctx", "&PolicyContext"),
            ],
            returns: Some(format!(
                "Result<Outputs<{}>, Bug>",
                crate::rust::sends_marker_name(component)
            )),
            asynchronous: false,
            refused: false,
            body: None,
            default: None,
        });
    }
    let callback = refusal_choice(component, target).map(|refusal| Method {
        name: "refused".to_string(),
        receiver: "&self",
        params: vec![
            param("command", sent_command_name(component)),
            param("refusal", refusal),
            param("ctx", "&Refused"),
        ],
        returns: Some(format!(
            "Result<Outputs<{}>, Bug>",
            crate::rust::refusal_sends_marker_name(component)
        )),
        asynchronous: false,
        refused: true,
        body: None,
        default: None,
    });
    Ok(reactions.into_iter().chain(callback).collect())
}

/// A process manager's interface (decisions 14.118, 14.136): a handler per
/// event of another aggregate it handles, each a pure function of its
/// state as folded so far (`&self`), the event and its `PolicyContext`,
/// returning its `Managed` answer, its own events and the commands and
/// facts it sends (only what its `sends` lists, of any aggregate); when a
/// command it sends can refuse, its one required `refused` callback,
/// handed the command refused, the refusal and the refused answer, and
/// answering the same way; a pure fold per own event (`apply_*`, handed
/// its page: [`fold_params`]); then its snapshots ([`snapshot_methods`]).
/// A handled event of another package is named at that package's layer in
/// `paths`.
fn process_manager_methods(
    component: &Component,
    pool: &[Component],
    paths: &crate::Paths,
) -> Result<Vec<Method>, CodegenError> {
    let answer = format!(
        "Result<Managed<{}Event, {}>, Bug>",
        component.name,
        crate::rust::sends_marker_name(component)
    );
    let home = Home::Package(component.anchor.package_name());
    let mut handlers = Vec::with_capacity(component.handles.len());
    for event in &component.handles {
        let ty = crate::rust::at_home_text(event, home, paths)?;
        handlers.push(Method {
            name: method(event.name()),
            receiver: "&self",
            params: vec![
                param("event", format!("&{ty}")),
                param("ctx", "&PolicyContext"),
            ],
            returns: Some(answer.clone()),
            asynchronous: false,
            refused: false,
            body: None,
            default: None,
        });
    }
    let callback = managed_refusal_choice(component, pool).map(|refusal| Method {
        name: "refused".to_string(),
        receiver: "&self",
        params: vec![
            param("command", sent_command_name(component)),
            param("refusal", refusal),
            param("ctx", "&Refused"),
        ],
        returns: Some(answer.clone()),
        asynchronous: false,
        refused: true,
        body: None,
        default: None,
    });
    let folds = component.events.iter().map(|event| Method {
        name: format!("apply_{}", snake(event.name())),
        receiver: "state: &mut Self",
        params: fold_params(event),
        returns: None,
        asynchronous: false,
        refused: false,
        body: None,
        default: None,
    });
    Ok(handlers
        .into_iter()
        .chain(callback)
        .chain(folds)
        .chain(snapshot_methods(component))
        .collect())
}

/// A fold's parameters: its event, and the page it is on (the router's
/// `PageContext`: the stream, the event's sequence and its `EventMeta`,
/// the same at decide time and on replay), so a state may fold where and
/// when its event was recorded without copying either into the payload.
fn fold_params(event: &prost_reflect::MessageDescriptor) -> Vec<(String, String)> {
    vec![
        param("event", format!("&{}", event.name())),
        param("page", "&PageContext<'_>"),
    ]
}

/// The domain layer's choice of the typed refusals a process manager is
/// handed (`<ProcessManager>Refusal`), when a command it sends, of any
/// aggregate of `pool`, can refuse: what its one refusal callback is handed.
pub(crate) fn managed_refusal_choice(manager: &Component, pool: &[Component]) -> Option<String> {
    (crate::common::managed_refusals(manager, pool)
        .next()
        .is_some())
    .then(|| format!("{}Refusal", manager.name))
}

/// The domain layer's choice of an aggregate's facts (`<Aggregate>Fact`), when it
/// takes any: the facts the kernel decodes for it.
pub(crate) fn fact_choice(aggregate: &Component) -> Option<String> {
    (aggregate.kind == ComponentKind::Aggregate && aggregate.inputs.iter().any(|i| i.fact))
        .then(|| format!("{}Fact", aggregate.name))
}

/// The domain layer's choice of the typed refusals `policy` is handed
/// (`<Policy>Refusal`), when a command it sends of `target`'s can refuse:
/// what its one refusal callback is handed.
pub(crate) fn refusal_choice(policy: &Component, target: &Component) -> Option<String> {
    (sent_refusals(policy, target).next().is_some()).then(|| format!("{}Refusal", policy.name))
}

/// The domain layer's choice of the commands `policy` sends that can
/// refuse (`<Policy>Command`): the command its refusal callback is handed.
pub(crate) fn sent_command_name(policy: &Component) -> String {
    format!("{}Command", policy.name)
}

/// An aggregate's or a process manager's interface (the owner's ruling "R9
/// generated API", the Decider pattern): a pure decision per command and a
/// record per fact, each over the state as folded so far (`&self`) and
/// returning its emits enum; a pure fold per event of the state
/// (`apply_*(state, event, page)`: [`fold_params`]); then its snapshots
/// ([`snapshot_methods`]).
fn aggregate_methods(component: &Component) -> Vec<Method> {
    let decisions = component.inputs.iter().map(|input| {
        let ty = input.message.name();
        let out = decided(input);
        let mut params = vec![param("ctx", "&Context")];
        let returns = if input.fact {
            params.insert(0, param("fact", format!("&{ty}")));
            format!("Result<{out}, Bug>")
        } else {
            params.insert(0, param("cmd", format!("&{ty}")));
            let error = refusal_type(input).unwrap_or_else(|| "Unrefusable".to_string());
            match input.conflict {
                // Handed the window, answering only through its resolve
                // (decision 14.122).
                ConflictMode::AggregateHandles => {
                    let window = format!("Window<{}Event>", component.name);
                    params.insert(1, param("window", window));
                    format!("Result<Resolved<{out}>, Failed<{error}>>")
                }
                _ => format!("Result<{out}, Failed<{error}>>"),
            }
        };
        Method {
            name: method(ty),
            receiver: "&self",
            params,
            returns: Some(returns),
            asynchronous: false,
            refused: false,
            body: None,
            default: None,
        }
    });
    // An event its inputs emit that nothing folds changes no state: its
    // fold is the interface's, and does nothing.
    let folds = component.events.iter().map(|event| Method {
        name: format!("apply_{}", snake(event.name())),
        receiver: "state: &mut Self",
        params: fold_params(event),
        returns: None,
        asynchronous: false,
        refused: false,
        body: None,
        default: (component.unfolded.contains(event.full_name()))
            .then(|| "let _ = (state, event, page);".to_string()),
    });
    decisions
        .chain(folds)
        .chain(snapshot_methods(component))
        .collect()
}

/// The names of an aggregate's or a process manager's snapshot methods:
/// what its interface does not require, and its scaffold's configuration
/// selects.
const SNAPSHOT_METHODS: [&str; 2] = ["snapshot", "restore"];

/// An aggregate's or a process manager's snapshots, over its anchor's
/// domain type (its state): `snapshot` and `restore`, which angzarr-embedded's
/// `markup::Snapshots` mirrors and its adapter delegates to. The interface's
/// defaults take none; an implementation overriding both opts in. The
/// scaffold, where its configuration selects them, writes them over the
/// state it holds.
fn snapshot_methods(component: &Component) -> Vec<Method> {
    let state = component.anchor.name();
    let root = crate::rust::RUNTIME;
    vec![
        Method {
            name: "snapshot".to_string(),
            receiver: "&self",
            params: Vec::new(),
            returns: Some(format!("Option<{state}>")),
            asynchronous: false,
            refused: false,
            body: Some("Some(self.state.clone())"),
            default: Some("None".to_string()),
        },
        Method {
            name: "restore".to_string(),
            receiver: "&mut self",
            params: vec![param("state", state)],
            returns: Some("Result<(), Report>".to_string()),
            asynchronous: false,
            refused: false,
            body: Some("self.state = state;\n        Ok(())"),
            default: Some(format!(
                "let _ = state;\n        Err(Report::of(&::{root}::NotSnapshotted::of::<\n            \
                 <{state} as ::{root}::markup::DomainMessage>::Wire,\n        >()))"
            )),
        },
    ]
}

/// A component's interface, as the domain layer declares it: a trait over
/// the domain types, every method required.
fn interface_source(component: &Component, methods: &[Method]) -> String {
    let interface = &component.name;
    let default = component.default_impl();
    let anchor = component.anchor.full_name();
    let what = match component.kind {
        ComponentKind::Projector => {
            "One async method per projected event, of any of its source aggregates \
             (`ctx.stream()` says which), returning its `Bug` when the projection fails: \
             dead-lettered at once, or, marked `retryable` (a dependency down for now), \
             retried with capped backoff first."
        }
        ComponentKind::Policy => {
            "Each reaction takes the event and its context and returns, as a value, its \
             `Outputs`: what it sends its target, a command or a fact the target declares, \
             each sent in the arm the target declares and to the root its type allows: \
             `send` for a type naming its stream by its `(root)` field, `send_to` with a \
             root of the target's aggregate for one naming none. `Outputs` take only what \
             its `sends` lists: anything else does not compile. Or its `Bug`: a defect, \
             since a policy reacts to events the application's own aggregates recorded, \
             dead-lettered at once, or, marked `retryable` (a dependency down for now), \
             reacted to again with capped backoff first. \
             Its one `refused` \
             callback, required when a command it sends can refuse, takes the command \
             refused, a choice of exactly those commands, and the refusal, a choice of \
             exactly their refusal messages (a missing arm does not compile), and answers \
             as a reaction does, its `Outputs` of what its `sends` lists, or its `Bug`: it \
             cannot decline."
        }
        ComponentKind::Aggregate => {
            "The implementation is its state. Each handler is pure: it reads the state as \
             folded so far (`&self`), its input and its `Context`, and returns its input's \
             emits enum, exactly the events its `emits` lists (`Each` for several, \
             `then` a step deciding more once they are applied). Each `apply_` folds an \
             event into the state, and only assigns it; its `PageContext` says where and \
             when the event was recorded (its sequence and `EventMeta`)."
        }
        ComponentKind::ProcessManager => {
            "The implementation is its state, rebuilt from its instance's stream (the \
             one its trigger's correlation names). Each handler takes an event of \
             another aggregate and its `PolicyContext` and returns, as a value, its \
             `Managed` answer: the events it records (`record`), each its own, and what \
             it sends (`send`, `send_to`), a command or a fact of any aggregate, only \
             what its `sends` lists: anything else does not compile. Or its `Bug`: a \
             defect, dead-lettered at once, or, marked `retryable` (a dependency down for \
             now), reacted to again with capped backoff first. Its one `refused` callback, required when a command it sends can \
             refuse, takes the command refused and the refusal, each a choice of exactly \
             those that can be, and answers the same way: it cannot decline. Each \
             `apply_` folds one of its own events into the state, and only assigns it; \
             its `PageContext` says where and when the event was recorded."
        }
    };
    let head = format!(
        "{interface}: the interface of `{anchor}`, generated from its protos: its \
         first implementation, `{default}`, is yours (`angzarr scaffold rust` writes \
         it once), and the generated adapter (`adapters::{interface}`, generic over \
         its implementation, `{default}` unless another is named) carries the \
         markup and calls it."
    );
    let state = "`snapshot` and `restore` are its snapshots, its state as the anchor's \
                 domain type, which angzarr-embedded stores as the anchor's wire type and \
                 resumes a fresh implementation from (`markup::Snapshots`). Their defaults \
                 take none; overriding both opts in.";
    let mut paragraphs = vec![head.as_str(), what];
    if component.kind.is_stateful() {
        paragraphs.push(state);
    }
    let mut out = String::new();
    for (i, paragraph) in paragraphs.iter().enumerate() {
        if i > 0 {
            out.push_str("///\n");
        }
        for line in crate::common::wrap(paragraph, 76).lines() {
            out.push_str(&format!("/// {line}\n"));
        }
    }
    // An aggregate's handlers fail with the generated layer's `Failed`, whose
    // size is not the application's to choose.
    // A decision's emits and a reaction's outputs are over the
    // implementation itself. What the kernel's traits require of what they
    // are implemented for, the adapter over any implementation: a state is
    // rebuilt from its `Default` and cloned across threads; a policy is
    // shared; a projector is moved to the task running it.
    let sized = match component.kind {
        ComponentKind::Aggregate | ComponentKind::ProcessManager => {
            ": Sized + ::core::default::Default + ::core::clone::Clone + ::core::fmt::Debug \
             + ::core::marker::Send + ::core::marker::Sync + 'static"
        }
        ComponentKind::Policy => ": Sized + ::core::marker::Send + ::core::marker::Sync + 'static",
        ComponentKind::Projector => ": ::core::marker::Send + 'static",
    };
    out.push_str(&format!(
        "#[allow(clippy::result_large_err)]\npub trait {interface}{sized} {{\n"
    ));
    let body: Vec<String> = methods
        .iter()
        .map(|m| match &m.default {
            Some(default) => format!(
                "{}\n        {default}\n    }}\n",
                m.signature("", " {", false)
            ),
            None => format!("{}\n", m.signature("", ";", false)),
        })
        .collect();
    out.push_str(&body.join("\n"));
    out.push_str("}\n");
    out
}

/// A component's implementation, as the scaffold writes it: `methods`, its
/// interface's required methods and the ones its configuration selects,
/// over the state it holds. An aggregate's or a process manager's state is
/// its anchor's domain type where that type has a `Default`, so a selected
/// `snapshot` and `restore` clone and assign it; else the anchor's wire
/// type, and their bodies, like every other, are `todo!()`.
fn impl_source(
    component: &Component,
    home: Home,
    methods: &[&Method],
    wire: &[(&str, &str)],
    domain: &[(&str, &str)],
) -> String {
    let interface = &component.name;
    let name = component.default_impl();
    let state = component.anchor.name();
    let package = component.anchor.package_name();
    let (wire, domain) = (rust_path(wire, package, WIRE), home.path(domain));
    let held = component.kind.is_stateful() && crate::rust::has_default(&component.anchor);
    let written = |m: &Method| m.body.filter(|_| held);
    let stubs = if methods.iter().any(|m| written(m).is_some()) {
        "each `todo!()` but\n//! `snapshot` and `restore`, which take snapshots of `state`"
    } else {
        "each `todo!()`"
    };
    let mut out = format!(
        "//! {name}: the first implementation of `{interface}`, the generated domain layer's\n\
         //! interface, written once by `angzarr scaffold rust` and yours from then on:\n\
         //! `--missing` adds the required methods it lacks, {stubs}.\n\n"
    );
    out.push_str(&format!("use {domain}::*;\n\n"));
    if component.kind == ComponentKind::Policy {
        out.push_str(&format!(
            "#[derive(Clone, Debug, Default)]\npub struct {name};\n\n"
        ));
    } else if component.kind == ComponentKind::Projector {
        out.push_str(&format!(
            "/// The projection the methods update.\n\
             #[derive(Clone, Debug, Default)]\n\
             pub struct {name} {{\n    pub state: {wire}::{},\n}}\n\n",
            component.anchor.name()
        ));
    } else if held {
        out.push_str(&format!(
            "/// The state the `apply_` methods fold: the anchor's domain type.\n\
             #[derive(Clone, Debug, Default)]\n\
             pub struct {name} {{\n    pub state: {state},\n}}\n\n"
        ));
    } else {
        out.push_str(&format!(
            "/// The state the `apply_` methods fold: the anchor's wire type, as its\n\
             /// domain type has no `Default`.\n\
             #[derive(Clone, Debug, Default)]\n\
             pub struct {name} {{\n    pub state: {wire}::{},\n}}\n\n",
            component.anchor.name()
        ));
    }
    out.push_str(&format!("impl {interface} for {name} {{\n"));
    let body: Vec<String> = methods
        .iter()
        .map(|m| match written(m) {
            Some(body) => format!("{}\n        {body}\n    }}\n", m.signature("", " {", true)),
            None => format!(
                "{}\n        todo!()\n    }}\n",
                m.signature("_", " {", true)
            ),
        })
        .collect();
    out.push_str(&body.join("\n"));
    out.push_str("}\n");
    out
}

/// `tokens`, a whole file, formatted.
pub(crate) fn file(tokens: TokenStream) -> String {
    let file: syn::File = syn::parse2(tokens).expect("the emitter writes valid Rust");
    prettyplease::unparse(&file)
}

// ------------------------------------------------------------- --missing

/// What [`complete`] does with a user's file that exists.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Existing {
    /// Leave its required methods to the user, reporting the ones it lacks:
    /// the file is the user's.
    Keep,
    /// `--missing`: add the required methods it lacks, changing nothing
    /// else.
    Complete,
}

/// One method of a scaffold or of the user's file: its name, the message it
/// takes first and the parameter it takes it as.
pub(crate) struct Found {
    pub name: String,
    pub ty: String,
    pub param: String,
}

/// `existing`, the user's file for `fresh`'s component, against `fresh`: the
/// required methods it lacks (added with `Existing::Complete`, else
/// reported), the selected optional methods it lacks (added), the optional
/// ones it does not define and the obsolete ones it has (reported), and
/// nothing else changed. A method is present when the user's has one taking
/// the same message; one taking an input as `cmd` where the proto declares
/// a fact (`fact`), or the reverse, is refused, the file left as it is. A
/// file with nothing to complete (a manifest) is kept as it is.
///
/// The methods are inserted in one place, at the end of the trait impl or
/// class; one needing a type the file does not import yet works once the
/// user adds the import.
pub fn complete(
    fresh: &ScaffoldFile,
    existing: &str,
    mode: Existing,
) -> Result<Completion, CodegenError> {
    if fresh.path.ends_with(".py") {
        return Ok(crate::python::complete(fresh, existing, mode)?);
    }
    if fresh.path.ends_with(".toml") {
        return Ok(Completion {
            completed: None,
            notes: Notes {
                drift: pin_drift(&fresh.source, existing),
                ..Notes::default()
            },
        });
    }
    if !fresh.path.ends_with(".rs") {
        return Ok(Completion::default());
    }
    let not_found = || UseError::ScaffoldImplNotFound {
        path: fresh.path.clone(),
        component: fresh.component.clone(),
    };
    let fresh_file = syn::parse_file(&fresh.source).expect("a scaffold parses");
    // A file with neither has nothing to complete.
    let Some(fresh_block) = block(&fresh_file, None) else {
        return Ok(Completion::default());
    };
    let user_file = syn::parse_file(existing).map_err(|_| not_found())?;
    let user_block = block(&user_file, Some(&fresh_block)).ok_or_else(not_found)?;
    let found = |b: &Block| -> Vec<Found> {
        b.methods
            .iter()
            .map(|m| Found {
                name: m.name.clone(),
                ty: m.ty.clone(),
                param: m.param.clone(),
            })
            .collect()
    };
    let (adding, mut completion) = judge(
        fresh,
        &found(&fresh_block),
        &found(&user_block),
        mode,
        &|_| true,
    )?;
    if adding.is_empty() {
        return Ok(completion);
    }

    // The methods as the scaffold lays them out, a blank line before each.
    let mut stubs = String::new();
    for i in adding {
        let method = &fresh_block.methods[i];
        let start = line_start(&fresh.source, method.lines.0);
        let end = line_start(&fresh.source, method.lines.1 + 1);
        stubs.push('\n');
        stubs.push_str(&fresh.source[start..end]);
    }

    let close = user_block.close;
    let line = line_start(existing, close.line);
    let brace = line
        + existing[line..]
            .char_indices()
            .nth(close.column)
            .map_or(0, |(i, _)| i);
    let at = if existing[line..brace].trim().is_empty() {
        line
    } else {
        stubs.insert(0, '\n');
        brace
    };
    let mut completed = existing.to_string();
    completed.insert_str(at, &stubs);
    completion.completed = Some(completed);
    Ok(completion)
}

/// The judgement of a user's file against its fresh scaffold, the two read
/// as [`Found`] methods (`ours` saying which of the user's methods are the
/// scaffold's kind, a message's handler, and not the user's own helpers):
/// the indices of `fresh_methods` to add, and the [`Completion`]'s reports.
/// Refused when the user takes an input as the other kind.
pub(crate) fn judge(
    fresh: &ScaffoldFile,
    fresh_methods: &[Found],
    user_methods: &[Found],
    mode: Existing,
    ours: &dyn Fn(&Found) -> bool,
) -> Result<(Vec<usize>, Completion), UseError> {
    let package = fresh
        .component
        .rsplit_once('.')
        .map_or("", |(package, _)| package);
    let mut adding = Vec::new();
    let mut completion = Completion::default();
    for (i, method) in fresh_methods.iter().enumerate() {
        match user_methods.iter().find(|m| m.ty == method.ty) {
            Some(found)
                if is_input(&found.param)
                    && is_input(&method.param)
                    && found.param != method.param =>
            {
                return Err(UseError::InputMismatch {
                    path: fresh.path.clone(),
                    message: format!("{package}.{}", method.ty),
                    expected: method.param.clone(),
                    found: found.param.clone(),
                });
            }
            Some(_) => {}
            None if fresh.selected.contains(&method.name) => adding.push(i),
            None if fresh.optional.contains(&method.name) => {}
            None if mode == Existing::Complete => adding.push(i),
            None => completion.notes.lacks.push(method.name.clone()),
        }
    }
    let defined = |name: &str| user_methods.iter().any(|m| m.name == name);
    let added = |name: &str| adding.iter().any(|&i| fresh_methods[i].name == name);
    completion.notes.optional = fresh
        .optional
        .iter()
        .filter(|name| !defined(name) && !added(name))
        .cloned()
        .collect();
    completion.notes.obsolete = user_methods
        .iter()
        .filter(|m| ours(m))
        .filter(|m| !fresh_methods.iter().any(|f| f.ty == m.ty))
        .filter(|m| !fresh.optional.contains(&m.name))
        .map(|m| m.name.clone())
        .collect();
    Ok((adding, completion))
}

/// The dependencies `existing`, a user's manifest (TOML), pins at another
/// revision than `fresh`, the manifest as this CLI would write it: each
/// `<name> = { .., rev = "<rev>" .. }` line of `fresh` against the line of
/// the same name in `existing`. A dependency the manifest does not pin by
/// revision (a path, a branch) is the user's choice, and not drift.
pub(crate) fn pin_drift(fresh: &str, existing: &str) -> Vec<PinDrift> {
    let pins = |text: &str| -> Vec<(String, String)> {
        text.lines()
            .filter_map(|line| {
                let (name, value) = line.split_once('=')?;
                let rev = value.split("rev = \"").nth(1)?.split('"').next()?;
                Some((name.trim().to_string(), rev.to_string()))
            })
            .collect()
    };
    let mine = pins(existing);
    pins(fresh)
        .into_iter()
        .filter_map(|(dependency, cli)| {
            let (_, pinned) = mine.iter().find(|(name, _)| *name == dependency)?;
            (*pinned != cli).then(|| PinDrift {
                dependency,
                pinned: pinned.clone(),
                cli,
            })
        })
        .collect()
}

/// The byte offset where 1-based line `line` of `text` starts (the length
/// of `text` past its last line).
fn line_start(text: &str, line: usize) -> usize {
    text.split_inclusive('\n')
        .take(line.saturating_sub(1))
        .map(str::len)
        .sum()
}

/// The parameters that name an input.
fn is_input(param: &str) -> bool {
    param == "cmd" || param == "fact"
}

/// The trait of an interface, or the trait impl of an implementation.
struct Block {
    /// The trait's name, and for an impl its self type.
    key: (String, Option<String>),
    methods: Vec<BlockMethod>,
    close: proc_macro2::LineColumn,
}

/// One method of a [`Block`]: its name, the message it takes (the last
/// segment of its first parameter's type that is not the source root; for
/// a method taking none, its name and `()`) and the parameter it takes it as
/// (a leading `_` dropped), and its first and last lines.
struct BlockMethod {
    name: String,
    ty: String,
    param: String,
    lines: (usize, usize),
}

/// The first trait or trait impl of `file` (with `like`, the one of the
/// same trait and self type).
fn block(file: &syn::File, like: Option<&Block>) -> Option<Block> {
    file.items.iter().find_map(|item| {
        let (key, sigs, close): (_, Vec<(&syn::Signature, usize, usize)>, _) = match item {
            syn::Item::Trait(t) => (
                (t.ident.to_string(), None),
                t.items
                    .iter()
                    .filter_map(|i| match i {
                        syn::TraitItem::Fn(f) => Some((
                            &f.sig,
                            first_line(&f.attrs, f.sig.fn_token.span),
                            last_line(f.semi_token.map(|s| s.span), f.default.as_ref()),
                        )),
                        _ => None,
                    })
                    .collect(),
                t.brace_token.span.close().start(),
            ),
            syn::Item::Impl(imp) => {
                let (path, _) = imp.trait_.as_ref()?;
                let ty = &imp.self_ty;
                (
                    (
                        path.segments.last()?.ident.to_string(),
                        Some(quote!(#ty).to_string()),
                    ),
                    imp.items
                        .iter()
                        .filter_map(|i| match i {
                            syn::ImplItem::Fn(f) => Some((
                                &f.sig,
                                first_line(&f.attrs, f.sig.fn_token.span),
                                f.block.brace_token.span.close().end().line,
                            )),
                            _ => None,
                        })
                        .collect(),
                    imp.brace_token.span.close().start(),
                )
            }
            _ => return None,
        };
        if let Some(like) = like
            && like.key != key
        {
            return None;
        }
        let methods = sigs
            .into_iter()
            .map(|(sig, first, last)| {
                // A method taking no message (an aggregate's `snapshot`)
                // is keyed by its name, written so no message's name is it.
                let (param, ty) = first_message(sig)
                    .unwrap_or_else(|| (String::new(), format!("{}()", sig.ident)));
                BlockMethod {
                    name: sig.ident.to_string(),
                    ty,
                    param,
                    lines: (first, last),
                }
            })
            .collect();
        Some(Block {
            key,
            methods,
            close,
        })
    })
}

fn first_line(attrs: &[syn::Attribute], fn_span: proc_macro2::Span) -> usize {
    attrs
        .first()
        .map_or(fn_span, |a| a.pound_token.span)
        .start()
        .line
}

fn last_line(semi: Option<proc_macro2::Span>, body: Option<&syn::Block>) -> usize {
    match (semi, body) {
        (_, Some(body)) => body.brace_token.span.close().end().line,
        (Some(semi), None) => semi.end().line,
        (None, None) => 0,
    }
}

/// A signature's first parameter naming a message, as `(param, type)`:
/// the source root (`&[u8]`) is passed over.
fn first_message(sig: &syn::Signature) -> Option<(String, String)> {
    sig.inputs.iter().find_map(|input| {
        let syn::FnArg::Typed(typed) = input else {
            return None;
        };
        let syn::Pat::Ident(pat) = &*typed.pat else {
            return None;
        };
        let mut ty = &*typed.ty;
        if let syn::Type::Reference(r) = ty {
            ty = &r.elem;
        }
        let syn::Type::Path(path) = ty else {
            return None;
        };
        let last = path.path.segments.last()?;
        let name = last.ident.to_string();
        // `Option<Refusal>` and the like are not what a method takes first,
        // nor is a fold's state (`state: &mut Self`).
        if !matches!(last.arguments, syn::PathArguments::None) || name == "Self" {
            return None;
        }
        Some((
            pat.ident.to_string().trim_start_matches('_').to_string(),
            name,
        ))
    })
}

// -------------------------------------------------------- generated layer

/// The components of an application in `files`, with `remote` the aggregates
/// served by a child process: every aggregate and projector, every policy
/// whose two aggregates are owned among them, and every process manager
/// each of whose sources is owned in `pool`, the descriptor set's
/// components ([`model::generated`]).
pub(crate) fn application<'a>(
    components: &'a [Component],
    pool: &[Component],
) -> Vec<&'a Component> {
    components
        .iter()
        .filter(|c| model::generated(c, components, pool))
        .collect()
}

/// What a component's ends are resolved in: a process manager's sources
/// and the targets of its `sends` in `pool`, the descriptor set's
/// components, since each may be a reference generated in another crate
/// (named at its package's layer); any other component's in the
/// generation's own `components`.
pub(crate) fn ends<'a>(
    component: &Component,
    components: &'a [Component],
    pool: &'a [Component],
) -> &'a [Component] {
    match component.kind {
        ComponentKind::ProcessManager => pool,
        _ => components,
    }
}

/// `components`' policies each of its own name: two of one name, declared
/// in two packages, would declare the items named after it (its trait,
/// markers and choices, its adapter, its `register_<policy>`) twice in
/// one generation's layers. Refused, naming the first two.
pub(crate) fn one_policy_of_each_name(components: &[&Component]) -> Result<(), UseError> {
    let policies: Vec<&&Component> = (components.iter())
        .filter(|c| c.kind == ComponentKind::Policy)
        .collect();
    for (at, second) in policies.iter().enumerate() {
        if let Some(first) = policies[..at].iter().find(|p| p.name == second.name) {
            return Err(UseError::PolicyNameTaken {
                name: second.name.clone(),
                first: first.anchor.full_name().to_string(),
                second: second.anchor.full_name().to_string(),
            });
        }
    }
    Ok(())
}

/// The generated adapters of every component declared in `files`, as the
/// module `adapters` (carrying the allowances generated code needs, so no
/// include site does): each aggregate's, process manager's, policy's and
/// projector's implementation of angzarr-embedded's kernel traits
/// ([`crate::kernel`]), every handler delegating to the
/// component's interface (the domain layer's trait, [`markup_domain`]) on
/// its implementation: each adapter is generic over it, its first
/// (`crate::default_<component>::Default<Component>`) by default. A
/// policy's adapter has its one refusal callback, reading the target's
/// refusal choice and answering it through its interface's required
/// `refused` with outputs (decisions 14.89, 14.140). An aggregate's or a process
/// manager's adapter implements angzarr-embedded's `markup::Snapshots` over
/// its anchor's domain type through its interface's `snapshot` and
/// `restore`, so it takes snapshots exactly when its implementation
/// overrides them. What a child process serves is in `remote`, an aggregate by its
/// stream aggregate, a policy or a projector by its name in the application.
/// A remote aggregate has no markup here: it is its command set
/// (`CommandTarget`) and its event set (`EventSource`), so a policy can name
/// it as its source or target; it is never registered. A remote policy or
/// projector has nothing here.
pub fn adapters(
    descriptor_set: &[u8],
    files: &[&str],
    remote: &[&str],
) -> Result<String, CodegenError> {
    adapters_with(descriptor_set, files, remote, &[])
}

/// [`adapters`], each component's adapter reading its package's domain
/// layer at the Rust path `aggregate` names for it (`crate::domain` for a
/// package it does not name), as [`markup_domain_with`] places them. Over
/// layers at more than one path, each package's adapters are a module of
/// their own, re-exported, so every adapter is still `adapters::<Component>`.
pub fn adapters_with(
    descriptor_set: &[u8],
    files: &[&str],
    remote: &[&str],
    domain: &[(&str, &str)],
) -> Result<String, CodegenError> {
    let components = model::components(descriptor_set, files, ALL_KINDS)?;
    let pool = model::pool_components(descriptor_set)?;
    let paths = crate::Paths::of(&[], domain)?;
    let generated = application(&components, &pool);
    one_policy_of_each_name(&generated)?;
    // Each package's adapters, in the order their components come.
    let mut packages: Vec<(String, TokenStream)> = Vec::new();
    let mut markup = vec!["Context", "Emit"];
    for component in generated {
        if !component.kind.is_stateful() && remote.contains(&component.component_name.as_str()) {
            continue;
        }
        let is_remote = remote.contains(&component.aggregate.as_str());
        let tokens = match component.kind {
            ComponentKind::Projector => {
                markup.push("ProjectionContext");
                projector_adapter(component, &paths, domain)?
            }
            ComponentKind::Policy => {
                markup.extend(["Commands", "IntoBug", "PolicyContext", "Report"]);
                let home = home(component, &components, Generation::Ordinary)?;
                let methods = policy_methods(component, &components, home, &paths)?;
                let refused = methods.iter().any(|m| m.refused);
                if refused {
                    markup.push("Refused");
                }
                policy_adapter(component, &components, refused, home, (&paths, domain))?
            }
            ComponentKind::ProcessManager if !is_remote => {
                markup.push("Managed");
                if managed_refusal_choice(component, &pool).is_some() {
                    markup.push("Refused");
                }
                process_manager_adapter(component, &pool, &paths, domain)?
            }
            _ if is_remote => {
                markup.extend(["CommandTarget", "EventSource"]);
                if component.inputs.iter().any(|i| !i.fact) {
                    markup.push("Decides");
                }
                if component.inputs.iter().any(|i| i.fact) {
                    markup.push("Ingests");
                }
                remote_aggregate(component)
            }
            _ => {
                aggregate_imports(component, &mut markup);
                aggregate_adapter(component, domain)
            }
        };
        let package = home(component, &components, Generation::Ordinary)?
            .package()
            .unwrap_or_default();
        match packages.iter_mut().find(|(p, _)| p == package) {
            Some((_, items)) => items.extend(tokens),
            None => packages.push((package.to_string(), tokens)),
        }
    }
    let layers = adapter_layers(packages, domain);
    Ok(adapters_module(markup, layers, files))
}

/// The module `adapters` of `layers`, the adapters, importing `markup`
/// from the runtime's markup, as the file written for the crate root to
/// include, naming the `files` it is generated from.
fn adapters_module(mut markup: Vec<&str>, layers: TokenStream, files: &[&str]) -> String {
    markup.sort();
    markup.dedup();
    let root = root();
    let markup: Vec<syn::Ident> = markup.iter().map(|m| format_ident!("{m}")).collect();
    let doc = " The adapter layer: each component's implementation of angzarr-embedded's \
               kernel traits, every \
               handler delegating to the component's interface (the domain layer's \
               trait) on its implementation (the user's). An aggregate's handlers fail \
               with the generated layer's `Failed`, whose size is not the \
               application's to choose.";
    let source = file(quote! {
        #[doc = #doc]
        #[allow(clippy::result_large_err)]
        pub mod adapters {
            #[allow(unused_imports)]
            use #root::markup::{#(#markup),*};
            #layers
        }
    });
    crate::headed(
        ".rs",
        format!(
            "// @generated by angzarr-codegen from {}. Do not edit.\n//\n\
             // Regenerated every build; the implementations are the user's and are\n\
             // never touched.\n\n{source}",
            files.join(", ")
        ),
    )
}

/// The wiring layer of `policies`, a generation of policies alone (decision
/// 14.153): each policy's choices and markers and its interface, every type
/// of its ends, in `pool`, named at its package's layer in `paths`; and the
/// layer's own handler context. The interfaces are `crate::domain`'s.
pub(crate) fn wiring_layer(
    policies: &[&Component],
    pool: &[Component],
    paths: &crate::Paths,
) -> Result<String, CodegenError> {
    let mut items = Vec::with_capacity(policies.len() * 2);
    for policy in policies {
        let target = policy.target(pool)?;
        let methods = policy_methods(policy, pool, Home::Wiring, paths)?;
        items.push(crate::rust::policy_choices(
            policy,
            (target, Home::Wiring),
            pool,
            paths,
        )?);
        items.push(interface_source(policy, &methods));
    }
    Ok(crate::headed(".rs", crate::rust::wiring_layer(&items)))
}

/// The adapters of `policies` over the wiring layer (`crate::domain`), each
/// end of each, in `pool`, named at its package's layer in `paths`, as the
/// module `adapters` generated from `files`.
pub(crate) fn wiring_adapters(
    policies: &[&Component],
    pool: &[Component],
    paths: &crate::Paths,
    files: &[&str],
) -> Result<String, CodegenError> {
    let mut markup = vec!["Commands", "IntoBug", "PolicyContext", "Report"];
    let mut adapters = TokenStream::new();
    for policy in policies {
        let methods = policy_methods(policy, pool, Home::Wiring, paths)?;
        let refused = methods.iter().any(|m| m.refused);
        if refused {
            markup.push("Refused");
        }
        adapters.extend(policy_adapter(
            policy,
            pool,
            refused,
            Home::Wiring,
            (paths, &[]),
        )?);
    }
    let layer: syn::Path = syn::parse_str(DOMAIN).expect("a path that parses");
    let layers = quote! {
        use #layer::*;
        #adapters
    };
    Ok(adapters_module(markup, layers, files))
}

/// The domain layer of a package no path is given for.
pub(crate) const DOMAIN: &str = "crate::domain";
/// The wire types of a package no path is given for.
const WIRE: &str = "crate::wire";

/// The Rust path `paths` names for `package`, else `default`. Every path
/// given is parsed first, where the generation starts ([`crate::Paths`]).
pub(crate) fn rust_path<'a>(
    paths: &[(&'a str, &'a str)],
    package: &str,
    default: &'a str,
) -> &'a str {
    paths
        .iter()
        .find(|(p, _)| *p == package)
        .map_or(default, |(_, rust)| rust)
}

/// What a generation generates: an application's components
/// ([`application`]), or its policies alone, their ends references read
/// from their own crates' layers (decision 14.153, [`crate::policies`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Generation {
    Ordinary,
    PoliciesAlone,
}

/// The layer a component's interface and its choices are declared in.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Home<'a> {
    /// A package's own layer, at the path the generation names for it.
    Package(&'a str),
    /// The wiring crate's one layer, `crate::domain`, in a generation of
    /// policies alone: every package's types are foreign to it.
    Wiring,
}

impl<'a> Home<'a> {
    /// Whether this is `package`'s own layer, whose types it names bare.
    pub(crate) fn holds(self, package: &str) -> bool {
        self == Home::Package(package)
    }

    /// The package whose layer this is; none for the wiring layer.
    pub(crate) fn package(self) -> Option<&'a str> {
        match self {
            Home::Package(package) => Some(package),
            Home::Wiring => None,
        }
    }

    /// Its Rust path: a package's as `domain` names it (`crate::domain`
    /// when it names none), the wiring layer's `crate::domain`.
    pub(crate) fn path(self, domain: &[(&'a str, &'a str)]) -> &'a str {
        match self {
            Home::Package(package) => rust_path(domain, package, DOMAIN),
            Home::Wiring => DOMAIN,
        }
    }
}

/// The layer that declares `component`'s interface, what every emitter
/// asks: in a generation of policies alone, a policy's is the wiring
/// layer; else a policy's is its target's package's (beside the outputs it
/// names, whatever package declares the policy), and any other component's
/// its own. A policy whose target none of `components` owns is refused.
pub(crate) fn home<'a>(
    component: &'a Component,
    components: &'a [Component],
    generation: Generation,
) -> Result<Home<'a>, crate::error::MarkupError> {
    Ok(match (component.kind, generation) {
        (ComponentKind::Policy, Generation::PoliciesAlone) => Home::Wiring,
        (ComponentKind::Policy, Generation::Ordinary) => {
            Home::Package(component.target(components)?.anchor.package_name())
        }
        _ => Home::Package(component.anchor.package_name()),
    })
}

/// The adapters of each package, reading its domain layer: over one layer,
/// the adapters as they are, importing it; over several, each package's in
/// a module of its own importing its layer (and the module above's
/// imports), re-exported.
fn adapter_layers(packages: Vec<(String, TokenStream)>, domain: &[(&str, &str)]) -> TokenStream {
    let path = |package: &str| -> syn::Path {
        syn::parse_str(rust_path(domain, package, DOMAIN)).expect("a path that parses")
    };
    let mut layers: Vec<&str> = packages
        .iter()
        .map(|(p, _)| rust_path(domain, p, DOMAIN))
        .collect();
    layers.dedup();
    if let [] | [_] = layers.as_slice() {
        let layer = path(layers.first().copied().unwrap_or(DOMAIN));
        let items = packages.into_iter().map(|(_, items)| items);
        // A projector of other packages' events alone names nothing of its
        // own layer bare: the import is then unused.
        return quote! {
            #[allow(unused_imports)]
            use #layer::*;
            #(#items)*
        };
    }
    packages
        .into_iter()
        .map(|(package, items)| {
            let layer = path(&package);
            let module = crate::rust::ident(&package.replace('.', "_"));
            let doc = format!(" The adapters of `{package}`'s components, reading its layer.");
            quote! {
                #[doc = #doc]
                mod #module {
                    #[allow(unused_imports)]
                    use super::*;
                    #[allow(unused_imports)]
                    use #layer::*;
                    #items
                }
                pub use self::#module::*;
            }
        })
        .collect()
}

/// A component's adapter: its type, generic over the implementation it
/// wraps (Scheme A: `adapters::Wallet<I: Wallet = DefaultWallet>`, after
/// std's `HashMap<K, V, S = RandomState>`), so another implementation is
/// registered without editing generated code; and the interface each of its
/// handlers delegates to.
struct Adapter {
    name: syn::Ident,
    /// The component's interface, the domain layer's trait,
    /// `<its package's layer>::<Component>` (`crate::domain` by default).
    interface: TokenStream,
    /// Its first implementation, the user's, which it defaults to:
    /// `crate::default_<component>::Default<Component>`.
    default: TokenStream,
    /// Each of its impls' head, over any implementation `I`.
    head: crate::kernel::Head,
}

impl Adapter {
    /// `component`'s adapter, its interface in the layer at the Rust path
    /// `layer` (its [`home`]'s).
    fn of(component: &Component, layer: &str) -> Adapter {
        let layer: syn::Path = syn::parse_str(layer).expect("a path that parses");
        let module = format_ident!("{}", component.default_module());
        let default = format_ident!("{}", component.default_impl());
        let name = ident(&component.name);
        let interface = quote!(#layer::#name);
        Adapter {
            head: crate::kernel::Head {
                ty: quote!(#name<I>),
                interface: interface.clone(),
            },
            interface,
            default: quote!(crate::#module::#default),
            name,
        }
    }

    /// The adapter's type, documented as `component`'s, delegating to the
    /// interface, its implementation the first one unless another is named.
    fn declaration(&self, component: &Component) -> TokenStream {
        let Adapter {
            name,
            interface,
            default,
            ..
        } = self;
        let doc = format!(
            " `{}`, delegating to `{}` on its implementation, `{}` unless another is named.",
            component.anchor.full_name(),
            interface.to_string().replace(' ', ""),
            default.to_string().replace(' ', "")
        );
        // PartialEq where its implementation has one: what a golden
        // replay fixture compares an aggregate's states by.
        quote! {
            #[doc = #doc]
            #[derive(Clone, Debug, Default, PartialEq)]
            pub struct #name<I: #interface = #default>(pub I);
        }
    }
}

/// An aggregate adapter's conversion of each input's emits enum into what
/// the kernel takes, one per input, named `<input>_emits`: a command's
/// `Emit`, each `Then` its continuation, failing as the handler does; a
/// fact's events packed, for its `FactEmit`.
fn steps(component: &Component) -> TokenStream {
    component
        .inputs
        .iter()
        .map(|input| {
            let emits = format_ident!("{}", crate::common::emits_name(input));
            let convert = format_ident!("{}_emits", method(input.message.name()));
            let events: Vec<syn::Ident> = input.emits.iter().map(|e| ident(e.name())).collect();
            if input.fact {
                let root = root();
                return quote! {
                    /// A fact's events, packed, in order.
                    fn #convert(emits: #emits) -> ::std::vec::Vec<#root::Any> {
                        match emits {
                            #(#emits::#events(event) => ::std::vec![#root::markup::pack_message(&event)],)*
                            #emits::Each(all) => all.into_iter().flat_map(Self::#convert).collect(),
                        }
                    }
                };
            }
            let failed = failure(input);
            quote! {
                /// A decision's events, in order, and its continuation.
                fn #convert(emits: #emits<I>) -> Emit<Self> {
                    match emits {
                        #(#emits::#events(event) => Emit::of(event),)*
                        #emits::Each(all) => all
                            .into_iter()
                            .fold(Emit::none(), |emit, next| emit.and(Self::#convert(next))),
                        #emits::Then(first, step) => Self::#convert(*first).then(
                            move |this: &Self, ctx: &Context| -> ::core::result::Result<Emit<Self>, #failed> {
                                step.run(&this.0, ctx).map(Self::#convert)
                            },
                        ),
                    }
                }
            }
        })
        .collect()
}

/// What an aggregate's adapter takes from the markup: an AGGREGATE_HANDLES
/// command's handler the window and `Resolved` too.
fn aggregate_imports(component: &Component, markup: &mut Vec<&'static str>) {
    markup.push("FactEmit");
    let windowed = ConflictMode::AggregateHandles;
    if component
        .inputs
        .iter()
        .any(|input| input.conflict == windowed)
    {
        markup.extend(["Resolved", "WindowOf"]);
    }
}

/// An aggregate's adapter: a handler per input, delegating to its
/// interface, and the kernel's traits ([`crate::kernel::aggregate`]).
fn aggregate_adapter(component: &Component, domain: &[(&str, &str)]) -> TokenStream {
    let adapter = Adapter::of(
        component,
        rust_path(domain, component.anchor.package_name(), DOMAIN),
    );
    let snapshots = snapshots(component, &adapter, domain);
    let declaration = adapter.declaration(component);
    let Adapter {
        interface, head, ..
    } = &adapter;
    let handlers = component.inputs.iter().map(|input| {
        if input.fact {
            fact_method(input, interface)
        } else {
            command_method(input, interface)
        }
    });
    let steps = steps(component);
    let kernel = crate::kernel::aggregate(component, head, interface);
    let deref = head.implement(
        quote!(std::ops::Deref),
        quote! {
            type Target = I;

            fn deref(&self) -> &I {
                &self.0
            }
        },
    );
    let inherent = head.inherent(quote! {
        #(#handlers)*
        #steps
    });
    quote! {
        #declaration

        #deref

        #inherent

        #kernel

        #snapshots
    }
}

/// A process manager's adapter (decisions 14.118, 14.136): its kernel
/// traits ([`crate::kernel::process_manager`]), each handled event handed
/// to its interface's handler, its sources named by their domain layers'
/// `<Aggregate>Event` (each owned in `components`, the descriptor set's,
/// and possibly a reference), and, when its interface has one, its one
/// refusal callback, reading its choices from the refused answer and
/// handing them to the interface's `refused`; its snapshots as an
/// aggregate's; and its event set (`EventSource`), so a policy names it as
/// its source.
fn process_manager_adapter(
    component: &Component,
    components: &[Component],
    paths: &crate::Paths,
    domain: &[(&str, &str)],
) -> Result<TokenStream, CodegenError> {
    let adapter = Adapter::of(
        component,
        rust_path(domain, component.anchor.package_name(), DOMAIN),
    );
    let snapshots = snapshots(component, &adapter, domain);
    let declaration = adapter.declaration(component);
    let Adapter {
        interface, head, ..
    } = &adapter;
    let home = Home::Package(component.anchor.package_name());
    // Its sources, by their domain layers' `<Aggregate>Event`, never their
    // adapters: a source may be a reference, generated in another crate.
    let Some(owners) = (component.sources.iter())
        .map(|aggregate| owner(components, aggregate))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(quote!());
    };
    let sources = (owners.iter())
        .map(|source| {
            let events = format!("{}Event", source.name);
            crate::rust::layer_item(&source.anchor, &events, home, paths)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let handled = (component.handles.iter())
        .map(|event| crate::rust::at_home(event, home, paths))
        .collect::<Result<Vec<_>, _>>()?;
    let callback = managed_refusal_choice(component, components).map(|refusal| {
        let refusal = format_ident!("{refusal}");
        let event = format_ident!("{}Event", component.name);
        let marker = format_ident!("{}", crate::rust::sends_marker_name(component));
        quote! {
            fn refused(
                &self,
                refused: &Refused,
            ) -> ::core::result::Result<Managed<#event, #marker>, Bug> {
                let (command, refusal) = #refusal::read(refused)?;
                #interface::refused(&self.0, command, refusal, refused)
            }
        }
    });
    let kernel = crate::kernel::process_manager(
        component,
        head,
        interface,
        (&sources, &handled),
        callback.is_some(),
    );
    let deref = head.implement(
        quote!(std::ops::Deref),
        quote! {
            type Target = I;

            fn deref(&self) -> &I {
                &self.0
            }
        },
    );
    let inherent = callback.map(|callback| head.inherent(callback));
    Ok(quote! {
        #declaration

        #deref

        #inherent

        #kernel

        #snapshots
    })
}

/// An aggregate adapter's `markup::Snapshots`: its anchor's domain type (its
/// state), and the interface's `snapshot` and `restore`, which take none
/// unless the implementation overrides them. The markup writes the
/// aggregate's or process manager's `State` from it, the anchor's wire type
/// its registered state type and what a snapshot holds.
fn snapshots(component: &Component, adapter: &Adapter, domain: &[(&str, &str)]) -> TokenStream {
    let Adapter {
        interface, head, ..
    } = adapter;
    let layer: syn::Path =
        syn::parse_str(rust_path(domain, component.anchor.package_name(), DOMAIN))
            .expect("a path that parses");
    let state = ident(component.anchor.name());
    let root = root();
    let snapshots = head.implement(
        quote!(#root::markup::Snapshots),
        quote! {
            type Anchor = #layer::#state;

            fn snapshot(&self) -> Option<#layer::#state> {
                #interface::snapshot(&self.0)
            }

            fn restore(&mut self, anchor: #layer::#state) -> Result<(), #root::markup::Report> {
                #interface::restore(&mut self.0, anchor)
            }
        },
    );
    quote! {
        /// Its snapshots: the implementation's, as its interface takes them.
        #snapshots
    }
}

/// An aggregate adapter's handler of the fact `input`, delegating to
/// `interface`: the router's `FactEmit`, its one failure a `Bug`.
fn fact_method(input: &Input, interface: &TokenStream) -> TokenStream {
    let ty = ident(input.message.name());
    let m = format_ident!("{}", method(input.message.name()));
    let convert = format_ident!("{m}_emits");
    let root = root();
    quote! {
        fn #m(
            &self,
            fact: #ty,
            ctx: &Context,
        ) -> Result<FactEmit<Self>, #root::markup::Bug> {
            #interface::#m(&self.0, &fact, ctx)
                .map(|emits| FactEmit::of(Self::#convert(emits)))
                .map_err(#root::markup::Bug::from)
        }
    }
}

/// An aggregate adapter's handler of the command `input`, delegating to
/// `interface` and failing as it does. An AGGREGATE_HANDLES command's
/// takes the window and hands it on, its answer the `Resolved` the
/// interface's resolved (decision 14.122).
fn command_method(input: &Input, interface: &TokenStream) -> TokenStream {
    let ty = ident(input.message.name());
    let m = format_ident!("{}", method(input.message.name()));
    let failed = failure(input);
    let emit = format_ident!("{m}_emits");
    match input.conflict {
        ConflictMode::AggregateHandles => quote! {
            fn #m(
                &self,
                cmd: #ty,
                window: WindowOf<Self>,
                ctx: &Context,
            ) -> Result<Resolved<Emit<Self>>, #failed> {
                #interface::#m(&self.0, &cmd, window, ctx)
                    .map(|resolved| resolved.map(Self::#emit))
            }
        },
        _ => quote! {
            fn #m(&self, cmd: #ty, ctx: &Context) -> Result<Emit<Self>, #failed> {
                #interface::#m(&self.0, &cmd, ctx).map(Self::#emit)
            }
        },
    }
}

/// What a command's handler fails with: its interface's `Failed` of its
/// refusal type, or `Failed<Unrefusable>`.
fn failure(input: &Input) -> TokenStream {
    match refusal_type(input) {
        Some(refusal) => {
            let refusal = ident(&refusal);
            quote!(Failed<#refusal>)
        }
        None => quote!(Failed<Unrefusable>),
    }
}

/// The stand-in of every aggregate and process manager declared in
/// `files` served by a child process, generated from its proto: what a
/// Rust policy names it by, its command set (`CommandTarget`, `Decides` of
/// each command) and its event set (`EventSource`, `Ingests` of each fact),
/// for a crate that hand-writes its policies and generates no adapter of
/// the aggregate. Its domain types are `crate::domain`'s.
pub fn stand_ins(descriptor_set: &[u8], files: &[&str]) -> Result<String, CodegenError> {
    let components = model::components(descriptor_set, files, ALL_KINDS)?;
    let aggregates: Vec<&Component> = components.iter().filter(|c| c.kind.is_stateful()).collect();
    let mut markup = vec!["CommandTarget", "EventSource"];
    if aggregates.iter().any(|d| d.inputs.iter().any(|i| !i.fact)) {
        markup.push("Decides");
    }
    if aggregates.iter().any(|d| d.inputs.iter().any(|i| i.fact)) {
        markup.push("Ingests");
    }
    markup.sort_unstable();
    let markup: Vec<syn::Ident> = markup.iter().map(|m| format_ident!("{m}")).collect();
    let root = root();
    let items = aggregates.into_iter().map(remote_aggregate);
    let source = file(quote! {
        #[allow(unused_imports)]
        use #root::markup::{#(#markup),*};
        #[allow(unused_imports)]
        use crate::domain::*;
        #(#items)*
    });
    Ok(crate::headed(
        ".rs",
        format!(
            "// @generated by angzarr-codegen from {}. Do not edit.\n//\n\
             // The stand-ins of the aggregates a child process serves: each one's command\n\
             // set and event set, as a Rust policy names it as its target or source.\n\
             // Regenerated every build; never registered.\n\n{source}",
            files.join(", ")
        ),
    ))
}

/// A remote aggregate or process manager (served by a child process) as a
/// policy names it: its command set (`CommandTarget`, `Decides` of each
/// command; an aggregate's alone, a process manager taking none) and its
/// event set (`EventSource`, `Ingests` of each fact), each type by its full
/// name. No component stands in for it.
fn remote_aggregate(component: &Component) -> TokenStream {
    let name = ident(&component.name);
    let doc = format!(
        " `{}`, served by a child process: its commands and events, as a \
         policy names it; never registered.",
        component.anchor.full_name()
    );
    let aggregate = &component.aggregate;
    let full = |m: &prost_reflect::MessageDescriptor| m.full_name().to_string();
    let commands: Vec<String> = component
        .inputs
        .iter()
        .filter(|i| !i.fact)
        .map(|i| full(&i.message))
        .collect();
    let events: Vec<String> = component.events.iter().map(full).collect();
    let decides = component.inputs.iter().filter(|i| !i.fact).map(|i| {
        let ty = ident(i.message.name());
        quote!(impl Decides<#ty> for #name {})
    });
    let ingests = component.inputs.iter().filter(|i| i.fact).map(|i| {
        let ty = ident(i.message.name());
        quote!(impl Ingests<#ty> for #name {})
    });
    let target = (component.kind == ComponentKind::Aggregate).then(|| {
        quote! {
            impl CommandTarget for #name {
                const AGGREGATE: &'static str = #aggregate;

                fn command_types() -> Vec<String> {
                    vec![#(#commands.to_string()),*]
                }
            }
        }
    });
    quote! {
        #[doc = #doc]
        #[derive(Clone, Debug, Default)]
        pub struct #name;

        #target

        #(#decides)*

        impl EventSource for #name {
            const AGGREGATE: &'static str = #aggregate;

            fn event_types() -> Vec<String> {
                vec![#(#events.to_string()),*]
            }
        }

        #(#ingests)*
    }
}

/// A policy's adapter: its sources (the owners of its events' aggregates,
/// each named by its `<Aggregate>Event`) and its target (by its
/// `<Aggregate>Output`), at their layers, its
/// `sends` as its declaration lists them, its reaction per event, each
/// output in the arm its target declares, and, when its interface has one
/// (a policy of one source), its one `#[on_refused]` callback delegating to
/// the interface's `refused`.
pub(crate) fn policy_adapter(
    component: &Component,
    components: &[Component],
    refused: bool,
    home: Home,
    (paths, domain): (&crate::Paths, &[(&str, &str)]),
) -> Result<TokenStream, CodegenError> {
    let adapter = Adapter::of(component, home.path(domain));
    let declaration = adapter.declaration(component);
    let Adapter {
        interface, head, ..
    } = &adapter;
    // Each source, the owner of an aggregate its events come from (decision
    // 14.118), in the order first named.
    let sources: Option<Vec<&Component>> = (component.sources.iter())
        .map(|aggregate| owner(components, aggregate))
        .collect();
    let (Some(sources), Some(target)) = (sources, owner(components, &component.output_aggregate))
    else {
        return Ok(quote!());
    };
    // Its ends, by their domain layers: each source's events and its
    // target's outputs (decision 14.153), never their adapters.
    let source_tys = (sources.iter())
        .map(|source| {
            let events = format!("{}Event", source.name);
            crate::rust::layer_item(&source.anchor, &events, home, paths)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let outputs = crate::common::output_name(target);
    let target_ty = crate::rust::layer_item(&target.anchor, &outputs, home, paths)?;
    // Its events, each named from its interface's layer.
    let events = (component.events.iter())
        .map(|event| crate::rust::at_home(event, home, paths))
        .collect::<Result<Vec<_>, _>>()?;
    // Its interface's `Bug` as the router's: fatal, or retryable under the
    // status its handler marked it with; a root it cannot derive, fatal.
    let root = root();
    let methods = component.events.iter().zip(&events).map(|(event, ty)| {
        let m = format_ident!("{}", method(event.name()));
        quote! {
            fn #m(
                &self,
                event: &#ty,
                ctx: &PolicyContext,
            ) -> ::core::result::Result<Commands<#target_ty>, #root::markup::Bug> {
                #interface::#m(&self.0, event, ctx)
                    .map_err(#root::markup::Bug::from)?
                    .into_commands()
                    .map_err(|underived| Report::of(&underived).into_bug())
            }
        }
    });
    // The one callback: the command refused and the refusal, read from the
    // refused answer as the policy's choices of what it sends, handed to
    // the interface; it answers `Outputs` over the policy's sends.
    let callback = refused
        .then(|| {
            let refusal = format_ident!("{}", refusal_choice(component, target)?);
            let marker = format_ident!("{}", crate::rust::refusal_sends_marker_name(component));
            Some(quote! {
                fn refused(&self, refused: &Refused) -> ::core::result::Result<Outputs<#marker>, Bug> {
                    let (command, refusal) = #refusal::read(refused)?;
                    #interface::refused(&self.0, command, refusal, refused)
                }
            })
        })
        .flatten();
    let kernel = crate::kernel::policy(
        component,
        head,
        (&source_tys, &target_ty),
        &events,
        callback.is_some(),
    );
    let inherent = head.inherent(quote! {
        #(#methods)*
        #callback
    });
    Ok(quote! {
        #declaration

        #inherent

        #kernel
    })
}

fn projector_adapter(
    component: &Component,
    paths: &crate::Paths,
    domain: &[(&str, &str)],
) -> Result<TokenStream, CodegenError> {
    let adapter = Adapter::of(
        component,
        rust_path(domain, component.anchor.package_name(), DOMAIN),
    );
    let declaration = adapter.declaration(component);
    let Adapter {
        interface, head, ..
    } = &adapter;
    // Its events, each named from its own layer (another package's at that
    // package's layer).
    let home = Home::Package(component.anchor.package_name());
    let events = (component.events.iter())
        .map(|event| crate::rust::at_home(event, home, paths))
        .collect::<Result<Vec<_>, _>>()?;
    let kernel = crate::kernel::projector(component, head, &events);
    // Its interface's `Bug` as the router's: fatal, or retryable under the
    // status its handler marked it with.
    let root = root();
    let methods = component.events.iter().zip(&events).map(|(event, ty)| {
        let m = format_ident!("{}", method(event.name()));
        quote! {
            async fn #m(
                &mut self,
                event: &#ty,
                ctx: &ProjectionContext,
            ) -> Result<(), #root::markup::Bug> {
                #interface::#m(&mut self.0, event, ctx)
                    .await
                    .map_err(Into::into)
            }
        }
    });
    let inherent = head.inherent(quote! {
        #(#methods)*
    });
    Ok(quote! {
        #declaration

        #inherent

        #kernel
    })
}

/// The domain layer for marked-up components: the domain types, their wire
/// conversions and each one's `DomainMessage` impl, and each component's
/// `<Component>Command` and `<Component>Event` enums with their `Payload`
/// impls, the aggregate's payloads (the adapters name them to the markup);
/// nothing the markup generates itself (no `State` impl).
///
/// The wire types at each package's `wire` path are prost's, built with
/// angzarr's settings (`angzarr_build::wire`): a `bytes` field as
/// `Vec<u8>` (prost's default), a map as a `BTreeMap`
/// (`btree_map(["."])`), an enum field as its `i32`, a message field as an
/// `Option`, `prost::Name` on every message, and angzarr's own types
/// angzarr-proto's. The layer checks the first two where it is compiled: a
/// prost crate built otherwise fails with `angzarr-codegen-wire-bytes` or
/// `angzarr-codegen-wire-map` at the field.
///
/// Each component's interface ([`interface_source`]) is in its package's
/// layer, a policy's in its target's, beside the outputs it names: the
/// trait its adapter delegates to and the user implements, so an
/// implementation in another crate implements it. A domain type taking an
/// interface's name, or its facts' choice's, is refused
/// ([`ProtoError::InterfaceName`](crate::ProtoError::InterfaceName)).
pub fn markup_domain(
    descriptor_set: &[u8],
    files: &[&str],
    wire: &[(&str, &str)],
) -> Result<Vec<Generated>, CodegenError> {
    markup_domain_with(descriptor_set, files, wire, &[])
}

/// [`markup_domain`], each package's layer at the Rust path `aggregate` names
/// for it.
pub fn markup_domain_with(
    descriptor_set: &[u8],
    files: &[&str],
    wire: &[(&str, &str)],
    domain: &[(&str, &str)],
) -> Result<Vec<Generated>, CodegenError> {
    let mut packages = model::build_markup(descriptor_set, files)?;
    let components = model::components(descriptor_set, files, ALL_KINDS)?;
    let pool = model::pool_components(descriptor_set)?;
    let paths = crate::Paths::of(wire, domain)?;
    let generated = application(&components, &pool);
    one_policy_of_each_name(&generated)?;
    for component in generated {
        let ends = ends(component, &components, &pool);
        let home = home(component, &components, Generation::Ordinary)?;
        let methods = interface_methods(component, ends, home, &paths)?;
        let layer = packages
            .entry(home.package().unwrap_or_default().to_string())
            .or_default();
        if component.kind.is_stateful() && component.name == component.anchor.name() {
            return Err(crate::error::ProtoError::StateName {
                message: component.anchor.full_name().to_string(),
                name: format!("{}State", component.anchor.name()),
            }
            .into());
        }
        let mut names = vec![component.name.clone()];
        names.extend(fact_choice(component));
        let choices = match component.kind {
            ComponentKind::Policy => {
                let target = component.target(&components)?;
                names.push(sent_command_name(component));
                names.extend(refusal_choice(component, target));
                Some(crate::rust::policy_choices(
                    component,
                    (target, home),
                    &components,
                    &paths,
                )?)
            }
            ComponentKind::ProcessManager => {
                names.push(sent_command_name(component));
                names.extend(managed_refusal_choice(component, ends));
                Some(crate::rust::process_manager_choices(
                    component, ends, &paths,
                )?)
            }
            _ => None,
        };
        let taken = layer
            .messages
            .iter()
            .map(|m| (m.full_name().to_string(), m.name().to_string()))
            .chain(
                layer
                    .enums
                    .iter()
                    .map(|e| (e.full_name().to_string(), crate::common::enum_name(e))),
            );
        for (message, local) in taken {
            if names.contains(&local) {
                return Err(crate::error::ProtoError::InterfaceName {
                    message,
                    name: local,
                    component: component.anchor.full_name().to_string(),
                }
                .into());
            }
        }
        layer.interfaces.extend(choices);
        layer.interfaces.push(interface_source(component, &methods));
    }
    generate(packages, wire, domain, crate::rust::markup_package)
}
