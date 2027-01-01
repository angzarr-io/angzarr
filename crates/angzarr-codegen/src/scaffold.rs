//! What a project's protos give an angzarr-embedded application besides the
//! domain types, split so the user never edits a generated file and a run
//! never rewrites the user's (decision item S):
//!
//! - the user's, written once into the source tree by `angzarr scaffold
//!   rust`: per component its first implementation (`Default<Component>` in
//!   `default_<component>.rs`, every
//!   body marked unwritten but the `snapshot` and `restore` of a component
//!   declaring its state, which take snapshots of the state it holds) of
//!   the component's interface, importing nothing of
//!   angzarr-embedded directly: their context types, `Failed`,
//!   `RetryableStatus` and `Bug` are the generated domain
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

use crate::common::{message_name, refusal_choice_name, snake};
use crate::error::{CodegenError, UseError};
use crate::model::{self, Component, ComponentKind, Input, owner};
use crate::rust::{Member, ident, prost_type, root};
use crate::{Generated, generate};

/// One file of a scaffold.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ScaffoldFile {
    /// The component's marker message, e.g. `buyin.v1.WalletAggregate`.
    pub component: String,
    /// Where it goes, relative to the crate's `src` (`wallet.rs`) or the
    /// project's root.
    pub path: String,
    /// The file as it is created: a user's implementation holds a stub of
    /// every required method.
    pub source: String,
    pub owner: Owner,
}

impl ScaffoldFile {
    /// A file of `component`'s at `path`.
    pub(crate) fn new(component: String, path: String, source: String, owner: Owner) -> Self {
        ScaffoldFile {
            component,
            path,
            source,
            owner,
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
    /// methods.
    pub completed: Option<String>,
    pub notes: Notes,
}

/// What a user's existing file lacks, and has beyond, against its fresh
/// scaffold, each method by name: reported, never acted on.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Notes {
    /// Required methods it lacks and that are not added; of an application's library
    /// or manifest, the lines that its new main needs, a dependency's under its table's
    /// heading.
    pub lacks: Vec<String>,
    /// Methods for a message the protos no longer declare there.
    pub obsolete: Vec<String>,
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
/// user's, of its generated interface. Every method it requires is stubbed, a
/// policy's or a reactor's refusal callback too (decisions 14.89, 14.99), and a
/// reactor's verdicts.
///
/// A policy or a reactor is scaffolded when an aggregate of the descriptor set owns each of
/// its sources and an aggregate of it takes each of its `sends`. An ingester has no file:
/// its author writes the program that they like.
pub fn scaffold(descriptor_set: &[u8], files: &[&str]) -> Result<Vec<ScaffoldFile>, CodegenError> {
    scaffold_with(descriptor_set, files, &[], &[])
}

/// [`scaffold`], each component's implementation importing its package's
/// domain layer at the Rust path `aggregate` names for it, and holding a wire
/// state at the path `wire` names (`crate::domain` and `crate::wire` for a
/// package neither names), as [`markup_domain_with`] places them. A policy or a
/// reactor whose layer would be another crate's is a wiring crate's
/// ([`crate::policies`]), and imports `crate::domain`, that crate's one layer.
pub fn scaffold_with(
    descriptor_set: &[u8],
    files: &[&str],
    wire: &[(&str, &str)],
    domain: &[(&str, &str)],
) -> Result<Vec<ScaffoldFile>, CodegenError> {
    let components = model::components(descriptor_set, files)?;
    let pool = model::pool_components(descriptor_set)?;
    let paths = crate::Paths::of(wire, domain)?;
    let scaffolded: Vec<&Component> = (components.iter())
        .filter(|c| c.is_connected(&pool) && c.kind != ComponentKind::Ingester)
        .collect();
    one_component_of_each_name(&scaffolded)?;
    let mut out = Vec::new();
    for component in scaffolded {
        let home = implemented_in(component, &pool, &paths);
        // Its types would else be named as this crate's own.
        let nowhere = home
            .package()
            .filter(|package| !domain.is_empty() && !paths.domain.contains_key(*package));
        if let Some(package) = nowhere {
            return Err(UseError::NoDomainPath {
                package: package.to_string(),
                message: component.marker.full_name().to_string(),
            }
            .into());
        }
        let methods = interface_methods(component, &pool, home, &paths)?;
        let stubs: Vec<&Method> = methods.iter().filter(|m| m.is_asked()).collect();
        out.push(ScaffoldFile::new(
            component.marker.full_name().to_string(),
            format!("{}.rs", component.default_module()),
            impl_source(component, home, &stubs, wire, domain),
            Owner::User,
        ));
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
    /// Whether this is a policy's or a reactor's one refusal callback.
    refused: bool,
    /// The implementation's body, when the scaffold can write it over the
    /// state's domain type it holds: `snapshot`'s and `restore`'s. Else
    /// [`unwritten`].
    body: Option<&'static str>,
    /// The interface's default body, for a method it does not require: a
    /// handler's answer to a delete and to an end, which fails until it is
    /// written ([`end_methods`]), and a verdict on one, to act.
    default: Option<String>,
}

impl Method {
    /// Whether an implementation is asked for it: it is required, or its default
    /// fails, as the answers to a delete and to an end do.
    fn is_asked(&self) -> bool {
        self.default.is_none() || model::ENDS.iter().any(|(_, name)| *name == self.name)
    }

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
        let receiver = Some(receiver).filter(|receiver| !receiver.is_empty());
        let params: Vec<String> = (receiver.into_iter())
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
/// API"): its emits enum, exactly the events `component` may answer it with, a
/// command's over the implementation's state (`Self`), whose `then` steps
/// read it.
fn decided(component: &Component, input: &Input) -> String {
    let name = crate::common::emits_name(component, input);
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
        [one] => Some(ident(&message_name(one)).to_string()),
        _ => Some(refusal_choice_name(&input.message)),
    }
}

/// A `(name, type)` parameter.
fn param(name: &str, ty: impl Into<String>) -> (String, String) {
    (name.to_string(), ty.into())
}

/// The interface that `component`'s author implements, as source; none of an ingester,
/// whose program is its author's own and calls by its generated client.
fn interface(
    component: &Component,
    pool: &[Component],
    home: Home,
    paths: &crate::Paths,
) -> Result<Option<String>, CodegenError> {
    if component.kind == ComponentKind::Ingester {
        return Ok(None);
    }
    let methods = interface_methods(component, pool, home, paths)?;
    Ok(Some(interface_source(component, &methods)))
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
        ComponentKind::Aggregate => aggregate_methods(component, paths),
        ComponentKind::Policy | ComponentKind::Reactor => {
            policy_methods(component, pool, home, paths)
        }
        ComponentKind::Ingester => unreachable!("an ingester has no interface"),
    }
}

/// The name of the verdict on what the method `act` does.
pub(crate) fn verdict_of(act: &str) -> String {
    format!("{}_verdict", act.trim_start_matches("r#"))
}

/// `act`, a function of `component` that answers `answer` or a `Bug`, and,
/// before it, the verdict on it, taking what it takes, where `component` is a
/// reactor that is not declared idempotent. The verdict on an act that has a
/// default has one: to act.
fn judged(component: &Component, answer: &str, act: Method) -> impl Iterator<Item = Method> {
    let judged = component.kind == ComponentKind::Reactor && !component.idempotent;
    let verdict = judged.then(|| Method {
        name: verdict_of(&act.name),
        params: act.params.clone(),
        returns: Some(format!("Result<Verdict<{answer}>, Bug>")),
        default: (act.default.as_ref())
            .map(|_| "let _ = ctx;\n        async { Ok(Verdict::Deliver) }".to_string()),
        ..act
    });
    let act = Method {
        returns: Some(format!("Result<{answer}, Bug>")),
        ..act
    };
    verdict.into_iter().chain([act])
}

/// A handler's answers to a delete and to an end of a stream it follows, which
/// it is handed whether its proto names them or not: `like` each but for the
/// name, the event (it holds nothing) and the default, which fails as
/// unimplemented, so what the author wrote nothing for leaves a dead letter
/// until it is written (GEN-ANSWER-003).
fn end_methods(like: impl Fn() -> Method) -> impl Iterator<Item = Method> {
    model::ENDS.into_iter().map(move |(event, name)| {
        let method = like();
        let failing = format!("Err(Bug::unwritten({event:?}))");
        let failing = match method.asynchronous {
            true => format!("async {{ {failing} }}"),
            false => failing,
        };
        Method {
            name: name.to_string(),
            default: Some(format!("let _ = ctx;\n        {failing}")),
            ..method
        }
    })
}

/// A projector's interface: a projection per event, in its own package's
/// layer, an event of another package (its aggregate's) named at that
/// package's layer in `paths`; and its answers to a delete and an end.
fn projector_methods(
    component: &Component,
    paths: &crate::Paths,
) -> Result<Vec<Method>, CodegenError> {
    let home = Home::Package(component.marker.package_name());
    let like = || Method {
        name: String::new(),
        receiver: "&mut self",
        params: vec![param("ctx", "&ProjectionContext")],
        returns: Some("Result<(), Bug>".to_string()),
        asynchronous: true,
        refused: false,
        body: None,
        default: None,
    };
    let mut projections = Vec::with_capacity(component.events.len() + 2);
    for event in &component.events {
        projections.push(on_event(event, like(), home, paths)?);
    }
    projections.extend(end_methods(like));
    Ok(projections)
}

/// A policy's interface: a reaction per event, each a pure function of the
/// event returning its `Outputs` (the owner's ruling "R9 generated API"),
/// which hold only what its `sends` lists of its destination, and, when a
/// command it sends can come back, its one required `refused` callback: the
/// command (a choice of exactly the commands it sends that can be refused), its
/// refusal (a choice of exactly their refusal messages, so a missing arm does
/// not compile) and the refused answer, returning its compensation
/// ([`compensation`]) or a `Bug`; it
/// cannot decline (decisions 14.89, 14.126, 14.140). A policy sending no
/// command that can be refused has none (C-0861). Its interface is in the layer of
/// `home` ([`home`]): an event of another package is named at that
/// package's layer in `paths`.
///
/// A reactor's is the same, each function async, for it acts outside; handed a
/// `ReactorContext`; and behind its verdict ([`judged`]).
fn policy_methods(
    component: &Component,
    pool: &[Component],
    home: Home,
    paths: &crate::Paths,
) -> Result<Vec<Method>, CodegenError> {
    let (reacting, answering) = contexts(component);
    let like = || Method {
        name: String::new(),
        receiver: "&self",
        params: vec![param("ctx", format!("&{reacting}"))],
        returns: None,
        asynchronous: component.kind == ComponentKind::Reactor,
        refused: false,
        body: None,
        default: None,
    };
    let mut reactions = Vec::with_capacity(component.events.len());
    for event in &component.events {
        reactions.push(on_event(event, like(), home, paths)?);
    }
    let compensation = compensation(component, pool, home, paths)?;
    let callback = refusal_choice(component, pool).map(|refusal| Method {
        name: "refused".to_string(),
        receiver: "&self",
        params: vec![
            param("command", sent_command_name(component)),
            param("refusal", refusal),
            param("ctx", format!("&{answering}")),
        ],
        refused: true,
        ..like()
    });
    let compensation = match compensation {
        Some(fact) => format!("Option<{fact}>"),
        None => "()".to_string(),
    };
    let outputs = format!("Outputs<{}>", crate::rust::sends_marker_name(component));
    let acts = |act| judged(component, &outputs, act);
    Ok((reactions.into_iter().flat_map(acts))
        .chain((callback.into_iter()).flat_map(|act| judged(component, &compensation, act)))
        .chain(end_methods(&like).flat_map(acts))
        .collect())
}

/// What `component`, a policy or a reactor, reads beside an event, and beside a
/// refusal.
fn contexts(component: &Component) -> (&'static str, &'static str) {
    match component.kind {
        ComponentKind::Reactor => ("ReactorContext", "ReactorContext"),
        _ => ("PolicyContext", "Refused"),
    }
}

/// A handler's answer to `event`, `like` in all but its name and the event it
/// takes first, named from the layer of `home`.
fn on_event(
    event: &prost_reflect::MessageDescriptor,
    like: Method,
    home: Home,
    paths: &crate::Paths,
) -> Result<Method, CodegenError> {
    let ty = crate::rust::at_home_text(event, home, paths)?;
    let mut method = Method {
        name: method(event.name()),
        ..like
    };
    method.params.insert(0, param("event", format!("&{ty}")));
    Ok(method)
}

/// A fold's parameters: its event, and the page it is on (the router's
/// `PageContext`: the stream, the event's sequence and its `EventMeta`,
/// the same at decide time and on replay), so a state may fold where and
/// when its event was recorded without copying either into the payload.
fn fold_params(event: &prost_reflect::MessageDescriptor) -> Vec<(String, String)> {
    vec![
        param("event", format!("&{}", ident(&message_name(event)))),
        param("page", "&PageContext<'_>"),
    ]
}

/// The domain layer's choice of an aggregate's facts (`<Aggregate>Fact`), when it
/// takes any: the facts the kernel decodes for it.
pub(crate) fn fact_choice(aggregate: &Component) -> Option<String> {
    (aggregate.kind == ComponentKind::Aggregate && aggregate.inputs.iter().any(|i| i.fact))
        .then(|| format!("{}Fact", aggregate.name))
}

/// The domain layer's choice of the refusals of the commands `sender`, a
/// policy or a reactor, sends the aggregates of `pool` (`<Sender>Refusal`), when one can be
/// refused: what its one refusal callback is handed.
pub(crate) fn refusal_choice(sender: &Component, pool: &[Component]) -> Option<String> {
    (crate::common::returnable(sender, pool).next().is_some())
        .then(|| format!("{}Refusal", sender.name))
}

/// What `sender`'s refusal callback may compensate with, as its interface in
/// `home` names it: the one fact there is ([`crate::common::compensations`]),
/// or the choice of several (`<Sender>Compensation`); `None` when its `sends`
/// lists none.
fn compensation(
    sender: &Component,
    pool: &[Component],
    home: Home,
    paths: &crate::Paths,
) -> Result<Option<String>, CodegenError> {
    if let Some(choice) = compensation_choice(sender, pool) {
        return Ok(Some(choice));
    }
    (crate::common::compensations(sender, pool).next())
        .map(|fact| crate::rust::at_home_text(fact, home, paths))
        .transpose()
}

/// The domain layer's choice of what `sender` may compensate a refusal with
/// (`<Sender>Compensation`), when it is one of several facts and a command it
/// sends can be refused.
pub(crate) fn compensation_choice(sender: &Component, pool: &[Component]) -> Option<String> {
    (refusal_choice(sender, pool).is_some()
        && crate::common::compensations(sender, pool).nth(1).is_some())
    .then(|| format!("{}Compensation", sender.name))
}

/// What an aggregate's interface provides over its folds: `apply`, any event handed to
/// its own, and `fold`, a list of them from a fresh state. No author writes either.
fn fold_methods(component: &Component) -> [Method; 2] {
    let root = crate::rust::root().to_string();
    let event = format!("{}Event", component.name);
    let arms = component.events.iter().map(|e| {
        let (arm, apply) = (ident(&message_name(e)), snake(e.name()));
        format!("{event}::{arm}(event) => Self::apply_{apply}(state, event, page),")
    });
    let arms = match component.events.is_empty() {
        true => "let _ = (state, page); match *event {}".to_string(),
        false => format!("match event {{ {} }}", arms.collect::<String>()),
    };
    let provided = |name: &str, receiver, params, returns: Option<&str>, body: String| Method {
        name: name.to_string(),
        receiver,
        params,
        returns: returns.map(str::to_string),
        asynchronous: false,
        refused: false,
        body: None,
        default: Some(body),
    };
    let page = vec![
        param("event", format!("&{event}")),
        param("page", "&PageContext<'_>"),
    ];
    let events = vec![param("events", format!("&[{root}::Envelope<{event}>]"))];
    [
        provided("apply", "state: &mut Self", page, None, arms),
        provided(
            "fold",
            "",
            events,
            Some("Self"),
            format!("{root}::markup::fold(events, Self::apply)"),
        ),
    ]
}

/// The domain layer's choice of the commands `policy` sends that can be
/// refused (`<Policy>Command`): the command its refusal callback is handed.
pub(crate) fn sent_command_name(policy: &Component) -> String {
    format!("{}Command", policy.name)
}

/// An aggregate's interface (the owner's ruling "R9 generated API", the Decider
/// pattern): a pure decision per command and a record per fact, each over the
/// state as folded so far (`&self`) and returning its emits enum; a pure fold
/// per event of the state (`apply_*(state, event, page)`: [`fold_params`]);
/// what folds any of them, and a list ([`fold_methods`]); then its snapshots
/// ([`snapshot_methods`]).
fn aggregate_methods(
    component: &Component,
    paths: &crate::Paths,
) -> Result<Vec<Method>, CodegenError> {
    let decisions = component.inputs.iter().map(|input| {
        let ty = ident(input.message.name());
        let out = decided(component, input);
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
            name: method(input.message.name()),
            receiver: "&self",
            params,
            returns: Some(returns),
            asynchronous: false,
            refused: false,
            body: None,
            default: None,
        }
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
    Ok(decisions
        .chain(folds)
        .chain(fold_methods(component))
        .chain(snapshot_methods(component, paths)?)
        .collect())
}

/// Each decision of `component`, beside its snapshots where it has them
/// ([`snapshot_methods`]).
pub(crate) fn members(component: &Component) -> impl Iterator<Item = Member> {
    let own: &[&str] = match component.state {
        Some(_) => &["snapshot", "restore"],
        None => &[],
    };
    component.inputs.iter().map(move |input| Member {
        declared: input.message.full_name().to_string(),
        name: method(input.message.name()),
        item: component.name.clone(),
        own,
    })
}

/// An aggregate's snapshots, over its declared state's domain type (decision
/// 14.170), named at its package's layer in `paths` where that is not the
/// component's: `snapshot` and `restore`, both required, which
/// angzarr-embedded's `markup::Snapshots` mirrors and its adapter delegates to.
/// The scaffold writes them over the state it holds. A component declaring no
/// state has neither: it is never snapshotted.
fn snapshot_methods(
    component: &Component,
    paths: &crate::Paths,
) -> Result<Vec<Method>, CodegenError> {
    let Some(state) = &component.state else {
        return Ok(Vec::new());
    };
    let home = Home::Package(component.marker.package_name());
    let state = crate::rust::at_home_text(state, home, paths)?;
    Ok(vec![
        Method {
            name: "snapshot".to_string(),
            receiver: "&self",
            params: Vec::new(),
            returns: Some(format!("Option<{state}>")),
            asynchronous: false,
            refused: false,
            body: Some("Some(self.state.clone())"),
            default: None,
        },
        Method {
            name: "restore".to_string(),
            receiver: "&mut self",
            params: vec![param("state", state)],
            returns: Some("Result<(), Report>".to_string()),
            asynchronous: false,
            refused: false,
            body: Some("self.state = state;\n        Ok(())"),
            default: None,
        },
    ])
}

/// What the interface of a component of `kind` asks of its author.
fn handling(kind: ComponentKind) -> &'static str {
    match kind {
        ComponentKind::Projector => {
            "One async method per projected event, of any of its source aggregates \
             (`ctx.stream()` says which), returning its `Bug` when the projection fails: \
             dead-lettered at once, or, marked `retryable` (a dependency down for now), \
             tried again, ever more slowly, until the event is handled."
        }
        ComponentKind::Reactor => {
            "Each act on an event takes the event and its context, may read and write \
             outside, and returns its `Outputs`, built as a client's calls are \
             (`Outputs::new().record_booking(root).booking(id).send()`) by the functions of \
             the target's `<Aggregate>Outputs`, which take only what its `sends` lists; or \
             its `Bug`: dead-lettered at once, or, marked `retryable` (a dependency down for \
             now), run again, ever more slowly, until the event is handled. An event may be handed again after \
             its act was done, by a crash say: `ctx.key()` is the same each time, so give it \
             to what is outside. Unless the reactor is declared idempotent, each act has a \
             `_verdict`, asked first and handed the same: `Deliver` where the act was not \
             done, or `Skip` with what it would have returned, to be sent in its place. Its \
             one `refused` callback, required when a command it sends can be refused, takes \
             the refused command and its refusal, may act outside too, and answers its \
             compensation: a fact of the aggregate it follows that its `sends` lists \
             (`Ok(Compensation::new().hold_lost().short(1).send()?)`), or `None`. \
             It names no target: the fact goes to the stream whose event caused the \
             command."
        }
        ComponentKind::Policy => {
            "Each reaction takes the event and its context and returns, as a value, its \
             `Outputs`: what it sends its target, a command or a fact the target declares, \
             built by the function of its name, a step for each field, then `send()`: \
             `Outputs::new().reserve_stock(root).quantity(2).send()`. The functions are those \
             of the target's `<Aggregate>Outputs` (of a fact that any aggregate may take, \
             `<Fact>Outputs`), to be imported where the target is another package's. A type \
             naming its stream by its `(root)` field takes no root. A message that is there \
             whole is sent by `send`, `send_to` or `send_to_any`, in which the compiler also \
             finds a field that is missing or was added; `delete` takes the root of a stream \
             to delete. `Outputs` take only what \
             its `sends` lists: anything else does not compile. Or its `Bug`: a defect, \
             since a policy reacts to events the application's own aggregates recorded, \
             dead-lettered at once, or, marked `retryable` (a dependency down for now), \
             reacted to again, ever more slowly, until the event is handled. \
             Its one `refused` \
             callback, required when a command it sends can be refused, takes the refused \
             command, a choice of exactly those commands, and its refusal, a choice of \
             exactly those there can be (a missing arm does not compile), and answers its \
             compensation: a fact of the aggregate it follows that its `sends` lists \
             (`Ok(Compensation::new().hold_lost().short(1).send()?)`), or `None`. \
             It names no target: the fact goes to the stream whose event caused \
             the command. Or it answers its `Bug`: it cannot decline."
        }
        ComponentKind::Ingester => unreachable!("an ingester has no interface"),
        ComponentKind::Aggregate => {
            "The implementation is its state. Each handler is pure: it reads the state as \
             folded so far (`&self`), its input and its `Context`, and returns its input's \
             emits enum, exactly the events its `emits` lists (`Each` for several, \
             `then` a step deciding more once they are applied). Each `apply_` folds an \
             event into the state, and only assigns it; its `PageContext` says where and \
             when the event was recorded (its sequence and `EventMeta`). `fold` folds a list \
             of its events, those that `App::read_stream` answers, from a fresh state."
        }
    }
}

/// A component's interface, as the domain layer declares it: a trait over
/// the domain types, every method required.
fn interface_source(component: &Component, methods: &[Method]) -> String {
    let interface = &component.name;
    let default = component.default_impl();
    let marker = component.marker.full_name();
    let what = handling(component.kind);
    let head = format!(
        "{interface}: the interface of `{marker}`, generated from its protos: its \
         first implementation, `{default}`, is yours (`angzarr scaffold components` writes \
         it once), and the generated adapter (`adapters::{interface}`, generic over \
         its implementation, `{default}` unless another is named) carries the \
         markup and calls it."
    );
    let state = "`snapshot` and `restore` are its snapshots, its state as its declared \
                 state's domain type, which angzarr-embedded stores as that type's wire type \
                 and resumes a fresh implementation from (`markup::Snapshots`).";
    let ends = "`stream_deleted` and `stream_ended` answer the delete and the end of a \
                stream it follows. Until it is written, each fails as unimplemented, and \
                leaves a dead letter: `angzarr scaffold components --missing` adds both, each with the one \
                line to delete where nothing is to be done.";
    let mut paragraphs = vec![head.as_str(), what];
    match component.kind {
        ComponentKind::Aggregate if component.state.is_none() => {}
        ComponentKind::Aggregate => paragraphs.push(state),
        ComponentKind::Policy
        | ComponentKind::Projector
        | ComponentKind::Reactor
        | ComponentKind::Ingester => {
            paragraphs.push(ends);
        }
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
    // rebuilt from its `Default` and cloned across threads; a policy and a
    // reactor are shared; a projector is moved to the task running it.
    let sized = match component.kind {
        ComponentKind::Aggregate => {
            ": Sized + ::core::default::Default + ::core::clone::Clone + ::core::fmt::Debug \
             + ::core::marker::Send + ::core::marker::Sync + 'static"
        }
        ComponentKind::Projector => ": ::core::marker::Send + 'static",
        ComponentKind::Policy | ComponentKind::Reactor | ComponentKind::Ingester => {
            ": Sized + ::core::marker::Send + ::core::marker::Sync + 'static"
        }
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

/// How `?` makes a `Bug` of the error of what a handler writes to. angzarr-build-kinds-app
/// has the code of it, which so compiles (a test holds the two together).
const ANOTHER_ERROR: &str = r#"// With this, once in the program, `?` makes a `Bug` of a file's error. The error of a
// database, or of any other crate, is done alike.
//
// impl From<std::io::Error> for Bug {
//     fn from(error: std::io::Error) -> Bug {
//         Bug::new("file-failed").arg("ext_err_txt", error)
//     }
// }
//
// Add `.retryable(RetryableStatus::Unavailable)` where a later try may succeed.

"#;

/// Whether the author of a component of `kind` is shown [`ANOTHER_ERROR`]: it writes
/// outside, and the `Bug` of its `layer` is this crate's, for Rust takes no such impl for
/// another crate's.
fn meets_other_errors(kind: ComponentKind, layer: &str) -> bool {
    matches!(kind, ComponentKind::Projector | ComponentKind::Reactor)
        && layer.starts_with("crate::")
}

/// A component's implementation, as the scaffold writes it: `methods`, its
/// interface's required methods, over the state it holds: an aggregate's
/// declared state, its domain type at its package's layer where that type has a
/// `Default`, so its `snapshot` and `restore` clone and assign it; else that
/// message's wire type, and their bodies are `todo!()`. Every other is [`unwritten`]. A
/// An aggregate that declares no state has no field yet; a handler is a unit.
fn impl_source(
    component: &Component,
    home: Home,
    methods: &[&Method],
    wire: &[(&str, &str)],
    domain: &[(&str, &str)],
) -> String {
    let interface = &component.name;
    let name = component.default_impl();
    let state = (component.state.as_ref()).map(|state| (state, crate::rust::has_default(state)));
    let held = state.is_some_and(|(_, held)| held);
    let written = |m: &Method| m.body.filter(|_| held);
    let mut out = format!(
        "//! {name}: the first implementation of `{interface}`, the generated domain layer's\n\
         //! interface, written once by `angzarr scaffold components` and yours from then on:\n\
         //! `--missing` adds the functions it lacks. One that is not written yet warns when\n\
         //! it is built, and fails when it is run.\n\n"
    );
    out.push_str(&format!("use {}::*;\n\n", home.path(domain)));
    out.push_str(&match state {
        None if component.kind == ComponentKind::Aggregate => format!(
            "/// The state the `apply_` methods fold: a field for each thing that a decision\n\
             /// asks of it.\n\
             #[derive(Clone, Debug, Default)]\npub struct {name} {{}}\n\n"
        ),
        None => format!("#[derive(Clone, Debug, Default)]\npub struct {name};\n\n"),
        Some((state, true)) => {
            let package = state.package_name();
            let ty = match home.holds(package) {
                true => ident(state.name()).to_string(),
                false => {
                    format!(
                        "{}::{}",
                        rust_path(domain, package, DOMAIN),
                        ident(state.name())
                    )
                }
            };
            format!(
                "/// The state the `apply_` methods fold: its domain type.\n\
                 #[derive(Clone, Debug, Default)]\n\
                 pub struct {name} {{\n    pub state: {ty},\n}}\n\n"
            )
        }
        Some((state, false)) => format!(
            "/// The state the `apply_` methods fold: its wire type, as its\n\
             /// domain type has no `Default`.\n\
             #[derive(Clone, Debug, Default)]\n\
             pub struct {name} {{\n    pub state: {}::{},\n}}\n\n",
            rust_path(wire, state.package_name(), WIRE),
            prost_type(state.name())
        ),
    });
    if meets_other_errors(component.kind, home.path(domain)) {
        out.push_str(ANOTHER_ERROR);
    }
    out.push_str(&format!("impl {interface} for {name} {{\n"));
    let body: Vec<String> = methods
        .iter()
        .map(|m| match written(m) {
            Some(body) => format!("{}\n        {body}\n    }}\n", m.signature("", " {", true)),
            None => format!(
                "{}\n        {}\n    }}\n",
                m.signature("_", " {", true),
                unwritten(component.kind, m)
            ),
        })
        .collect();
    out.push_str(&body.join("\n"));
    out.push_str("}\n");
    out
}

/// The body of `method`, of a component of `kind`, until its author writes it: the
/// marker `unwritten!`, a line that the build shows and that fails when it is run, over
/// what the function does once that line is deleted, nothing where that can be said. A
/// function that cannot fail has no marker: it is `todo!()`.
fn unwritten(kind: ComponentKind, method: &Method) -> String {
    let returns = method.returns.as_deref().unwrap_or_default();
    let marked = |what: &str, then: &str| format!("unwritten!({what:?});\n        {then}");
    match (method.name.as_str(), kind) {
        _ if !returns.ends_with("Bug>") && !returns.contains("Failed<") => "todo!()".to_string(),
        _ if returns.starts_with("Result<Verdict<") => format!(
            "// Harmless when done twice? Set `idempotent: true` in the proto: this function goes away.\n        {}",
            marked(
                "Write whether it was done already, then delete this line.",
                "Ok(Verdict::Deliver)",
            )
        ),
        ("stream_deleted", _) => {
            // A policy only translates: it keeps no copies.
            let copies = match kind {
                ComponentKind::Policy => "",
                _ => "// Copies of a deleted stream are yours to erase.\n        ",
            };
            let marked = marked(
                "Nothing to do when a stream is deleted? Delete this line.",
                nothing(returns),
            );
            format!("{copies}{marked}")
        }
        ("stream_ended", _) => marked(
            "Nothing to do when a stream ends? Delete this line.",
            nothing(returns),
        ),
        (_, ComponentKind::Aggregate) => {
            marked("Write the decision, then delete this line.", "todo!()")
        }
        _ if method.refused => marked(
            "Write what the refusal leads to, then delete this line.",
            nothing(returns),
        ),
        _ => marked(
            "Write what it leads to, then delete this line.",
            nothing(returns),
        ),
    }
}

/// What a handler's function that `returns` this answers with nothing to do.
fn nothing(returns: &str) -> &'static str {
    match returns {
        _ if returns.starts_with("Result<Outputs<") => "Ok(Outputs::new())",
        _ if returns.starts_with("Result<Option<") => "Ok(None)",
        _ => "Ok(())",
    }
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

/// One method of a scaffold or of the user's file: its name and, where it names one,
/// the message it takes first and the parameter it takes it as (else both are empty).
pub(crate) struct Found {
    pub name: String,
    pub ty: String,
    pub param: String,
}

/// `existing`, the user's file for `fresh`'s component, against `fresh`: the
/// required methods it lacks (added with `Existing::Complete`, else
/// reported) and the obsolete ones it has (reported), and nothing else
/// changed. A method is present when the user's has one of
/// its name; one taking an input as `cmd` where the proto declares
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
        match user_methods.iter().find(|m| m.name == method.name) {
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
            None if mode == Existing::Complete => adding.push(i),
            None => completion.notes.lacks.push(method.name.clone()),
        }
    }
    completion.notes.obsolete = user_methods
        .iter()
        .filter(|m| ours(m) && !over(m))
        .filter(|m| !fresh_methods.iter().any(|f| f.name == m.name))
        .map(|m| m.name.clone())
        .collect();
    Ok((adding, completion))
}

/// Whether `method` is a verdict on a delete or an end, which its author may write and
/// is not asked for.
fn over(method: &Found) -> bool {
    (model::ENDS.iter()).any(|(_, name)| method.name == verdict_of(name))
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
    let mut fresh = pins(fresh);
    // One that is a dependency and a dev-dependency is told of once.
    let mut told = std::collections::BTreeSet::new();
    fresh.retain(|(name, _)| told.insert(name.clone()));
    fresh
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
/// segment of its first parameter's type that is not the source root) and the
/// parameter it takes it as (a leading `_` dropped), both empty where it names none,
/// and its first and last lines.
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
                let (param, ty) = first_message(sig).unwrap_or_default();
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
/// served by a child process: every aggregate and projector, and every policy,
/// reactor and ingester connected among them ([`Component::is_connected`]).
pub(crate) fn application(components: &[Component]) -> Vec<&Component> {
    components
        .iter()
        .filter(|c| c.is_connected(components))
        .collect()
}

/// `components`' policies, reactors and ingesters each of a name of its own: another
/// component of the name, declared in another package, would declare the items
/// named after it (its adapter, its `register_<component>`, its first
/// implementation) twice in one generation. Refused, naming the first two.
pub(crate) fn one_component_of_each_name(components: &[&Component]) -> Result<(), UseError> {
    for (at, second) in components.iter().enumerate() {
        let mut others = components[..at].iter();
        let first = others.find(|c| c.name == second.name && (c.is_wired() || second.is_wired()));
        if let Some(first) = first {
            return Err(UseError::PolicyNameTaken {
                name: second.name.clone(),
                first: first.marker.full_name().to_string(),
                second: second.marker.full_name().to_string(),
            });
        }
    }
    Ok(())
}

/// The generated adapters of every component declared in `files`, as the module
/// `adapters` (carrying the allowances generated code needs, so no include site
/// does): each aggregate's, policy's, reactor's and projector's implementation of
/// angzarr-embedded's kernel traits ([`crate::kernel`]), every handler
/// delegating to the component's interface (the domain layer's trait,
/// [`markup_domain`]) on its implementation: each adapter is generic over it,
/// its first (`crate::default_<component>::Default<Component>`) by default. A
/// policy's adapter has its one refusal callback, when a command it sends can be
/// refused, reading the target's refusal choice and answering it through its
/// interface's required `refused` with its compensation, one fact or none
/// (decisions 14.89, 14.140). The adapter of an aggregate that declares a state implements angzarr-embedded's `markup::Snapshots` over that state's
/// domain type through its interface's `snapshot` and `restore`. What a child process serves is in
/// `remote`, an aggregate by its stream aggregate, a policy or a projector by
/// its name in the application. A remote aggregate has no markup here: it is
/// its command set (`CommandTarget`) and its event set (`EventSource`), so a
/// policy can name it as its source or target; it is never registered. A remote
/// policy or projector has nothing here.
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
    let components = model::components(descriptor_set, files)?;
    let own = components.len();
    let reach = model::reach(components, descriptor_set)?;
    let components = &reach[..own];
    let paths = crate::Paths::of(&[], domain)?;
    let generated = application(components);
    one_component_of_each_name(&generated)?;
    // Each package's adapters, in the order their components come.
    let mut packages: Vec<(String, TokenStream)> = Vec::new();
    let mut markup = vec!["Context", "Emit"];
    for component in generated {
        if component.kind != ComponentKind::Aggregate
            && remote.contains(&component.component_name.as_str())
        {
            continue;
        }
        let is_remote = remote.contains(&component.aggregate.as_str());
        let tokens = match component.kind {
            ComponentKind::Projector => {
                markup.push("ProjectionContext");
                projector_adapter(component, &paths, domain)?
            }
            ComponentKind::Policy | ComponentKind::Reactor => {
                markup.extend(["Commands", "IntoBug", contexts(component).0, "Report"]);
                let home = home(component, components, Generation::Ordinary);
                let methods = policy_methods(component, &reach, home, &paths)?;
                let refused = methods.iter().any(|m| m.refused);
                if refused {
                    markup.push("Refused");
                }
                policy_adapter(component, &reach, refused, home, (&paths, domain))?
            }
            // Its author's program calls: nothing calls it.
            ComponentKind::Ingester => continue,
            ComponentKind::Aggregate if is_remote => {
                markup.extend(["CommandTarget", "EventSource"]);
                if component.inputs.iter().any(|i| !i.fact) {
                    markup.push("Decides");
                }
                if component.inputs.iter().any(|i| i.fact) {
                    markup.push("Ingests");
                }
                remote_aggregate(component)
            }
            ComponentKind::Aggregate => {
                aggregate_imports(component, &mut markup);
                aggregate_adapter(component, domain)
            }
        };
        let package = home(component, components, Generation::Ordinary)
            .package()
            .unwrap_or_default();
        match packages.iter_mut().find(|(p, _)| p == package) {
            Some((_, items)) => items.extend(tokens),
            None => packages.push((package.to_string(), tokens)),
        }
    }
    for component in application(components) {
        shadows_none(component, components, &markup)?;
    }
    let layers = adapter_layers(packages, domain);
    Ok(adapters_module(markup, layers, files))
}

/// `component`'s adapter with nothing it declares or names by its short name
/// called as one of the runtime's types that the adapters import (`imported`):
/// itself, what it takes, and each event that it follows in its own layer.
fn shadows_none(
    component: &Component,
    components: &[Component],
    imported: &[&str],
) -> Result<(), crate::ProtoError> {
    let home = home(component, components, Generation::Ordinary);
    let followed = (component.events.iter())
        .filter(|e| component.kind != ComponentKind::Aggregate && home.holds(e.package_name()));
    let mut named = (std::iter::once(&component.marker))
        .chain(component.inputs.iter().map(|input| &input.message))
        .chain(followed);
    match named.find(|message| imported.contains(&message.name())) {
        Some(message) => Err(crate::ProtoError::ReservedName {
            message: message.full_name().to_string(),
            name: message.name().to_string(),
        }),
        None => Ok(()),
    }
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
               application's to choose, and are as long as what it declares.";
    let source = file(quote! {
        #[doc = #doc]
        #[allow(clippy::excessive_nesting, clippy::result_large_err, clippy::too_many_lines)]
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

/// The wiring layer of `policies`, reactors and ingesters among them, a generation of policies
/// alone (decision 14.153): each policy's choices and markers and its interface, every type
/// of its ends, in `pool`, named at its package's layer in `paths`; and the
/// layer's own handler context. The interfaces are `crate::domain`'s.
pub(crate) fn wiring_layer(
    policies: &[&Component],
    pool: &[Component],
    paths: &crate::Paths,
) -> Result<String, CodegenError> {
    let mut items = Vec::with_capacity(policies.len() * 2);
    for policy in policies {
        let choices = crate::rust::sender_choices(policy, Home::Wiring, pool, paths)?;
        items.push(choices);
        items.extend(interface(policy, pool, Home::Wiring, paths)?);
    }
    Ok(crate::headed(
        ".rs",
        crate::rust::wiring_layer(policies, &items),
    ))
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
    let mut markup = Vec::new();
    let mut adapters = TokenStream::new();
    for policy in policies {
        if policy.kind == ComponentKind::Ingester {
            continue;
        }
        markup.push(contexts(policy).0);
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
/// asks: in a generation of policies alone, that of one that sends is the
/// wiring layer; else a policy's is the package of the aggregate the first of its
/// `sends` goes to (beside the outputs it names, whatever package declares
/// the policy; its own when it sends nothing), or, of one that sends to the scheduler
/// alone, which another crate has, of the aggregate that it follows; and any other
/// component's its own.
pub(crate) fn home<'a>(
    component: &'a Component,
    components: &'a [Component],
    generation: Generation,
) -> Home<'a> {
    match (component.kind, generation) {
        (_, Generation::PoliciesAlone) if component.is_wired() => Home::Wiring,
        (ComponentKind::Policy, Generation::Ordinary) => {
            let mut sent = crate::common::sent(component, components);
            let target = sent.find(|(_, input)| !component.sets_alarm(input));
            let followed = || {
                let source = component.sources.first();
                let source = source.filter(|_| !component.alarms.is_empty());
                source.and_then(|source| owner(components, source))
            };
            let of = target.map(|(target, _)| target).or_else(followed);
            Home::Package(of.unwrap_or(component).marker.package_name())
        }
        _ => Home::Package(component.marker.package_name()),
    }
}

/// The layer that an implementation of `component` in this crate imports: its
/// [`home`], or the wiring layer where that is a layer of another crate, by its
/// path in `paths`.
fn implemented_in<'a>(
    component: &'a Component,
    pool: &'a [Component],
    paths: &crate::Paths,
) -> Home<'a> {
    let ordinary = home(component, pool, Generation::Ordinary);
    let layer = (ordinary.package()).and_then(|package| paths.domain.get(package));
    let own = |layer: &syn::Path| layer.segments.first().is_some_and(|s| s.ident == "crate");
    match layer.is_none_or(own) {
        true => ordinary,
        false => home(component, pool, Generation::PoliciesAlone),
    }
}

/// The adapters of each package, reading its domain layer: over one layer,
/// the adapters as they are, importing it; over several, each package's in
/// a module of its own importing its layer (and the module above's
/// imports), re-exported.
fn adapter_layers(packages: Vec<(String, TokenStream)>, domain: &[(&str, &str)]) -> TokenStream {
    let path = |layer: &str| -> syn::Path { syn::parse_str(layer).expect("a path that parses") };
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
            let layer = path(rust_path(domain, &package, DOMAIN));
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
/// wraps (`adapters::WalletAggregate<I: WalletAggregate = DefaultWalletAggregate>`, after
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
            component.marker.full_name(),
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
            let emits = format_ident!("{}", crate::common::emits_name(component, input));
            let convert = format_ident!("{}_emits", method(input.message.name()));
            let events: Vec<syn::Ident> = input.emits.iter().map(|e| ident(&message_name(e))).collect();
            if input.fact {
                let root = root();
                return quote! {
                    /// A fact's events, packed, in order.
                    fn #convert(emits: #emits) -> ::std::vec::Vec<#root::Any> {
                        match emits {
                            #(#emits::#events(event) => ::std::vec![#root::markup::pack_message(event)],)*
                            #emits::Each(all) => all.into_iter().flat_map(Self::#convert).collect(),
                            #emits::AndEnd(events) => Self::#convert(*events)
                                .into_iter()
                                .chain([#root::pack(&#root::v1::StreamEnded {})])
                                .collect(),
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
                        #emits::AndEnd(events) => Self::#convert(*events).and_end().into_answer(),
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
        rust_path(domain, component.marker.package_name(), DOMAIN),
    );
    let snapshots = (component.state.as_ref()).map(|state| snapshots(state, &adapter, domain));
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

/// An aggregate's adapter's `markup::Snapshots`: the domain type of `state`,
/// which it declares, and the interface's `snapshot` and `restore` (decision
/// 14.170). The markup writes the component's `State` from it, that type's wire
/// type what a snapshot holds.
fn snapshots(
    state: &prost_reflect::MessageDescriptor,
    adapter: &Adapter,
    domain: &[(&str, &str)],
) -> TokenStream {
    let Adapter {
        interface, head, ..
    } = adapter;
    let layer: syn::Path = syn::parse_str(rust_path(domain, state.package_name(), DOMAIN))
        .expect("a path that parses");
    let state = ident(state.name());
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
        #[doc = " Its snapshots: the implementation's, as its interface takes them."]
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
            fact: &#ty,
            ctx: &Context,
        ) -> Result<FactEmit<Self>, #root::markup::Bug> {
            #interface::#m(&self.0, fact, ctx)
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
                cmd: &#ty,
                window: WindowOf<Self>,
                ctx: &Context,
            ) -> Result<Resolved<Emit<Self>>, #failed> {
                #interface::#m(&self.0, cmd, window, ctx)
                    .map(|resolved| resolved.map(Self::#emit))
            }
        },
        _ => quote! {
            fn #m(&self, cmd: &#ty, ctx: &Context) -> Result<Emit<Self>, #failed> {
                #interface::#m(&self.0, cmd, ctx).map(Self::#emit)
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

/// A remote aggregate (served by a child process) as a policy names it: its
/// command set (`CommandTarget`, `Decides` of each command) and its event set
/// (`EventSource`, `Ingests` of each fact), each type by its full name. No
/// component stands in for it.
fn remote_aggregate(component: &Component) -> TokenStream {
    let name = ident(&component.name);
    let doc = format!(
        " `{}`, served by a child process: its commands and events, as a \
         policy names it; never registered.",
        component.marker.full_name()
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
    quote! {
            #[doc = #doc]
            #[derive(Clone, Debug, Default)]
            pub struct #name;

            impl CommandTarget for #name {
                const AGGREGATE: &'static str = #aggregate;

                fn command_types() -> Vec<String> {
                    vec![#(#commands.to_string()),*]
                }
            }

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

/// A policy's or a reactor's adapter: a policy's source (the aggregate of its
/// events, named by its `<Aggregate>Event`) at its layer; its reaction per event,
/// its answers to a delete and an end, each output in the arm its target declares,
/// and, when its interface has one, its one refusal callback delegating to the
/// interface's `refused`; and a reactor's verdict on each, unless it is declared
/// idempotent.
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
    // Its events, each named from its interface's layer.
    let events = (component.events.iter())
        .map(|event| crate::rust::at_home(event, home, paths))
        .collect::<Result<Vec<_>, _>>()?;
    let delegate = Delegate::of(component, components, interface);
    let methods = (component.events.iter().zip(&events))
        .map(|(event, ty)| delegate.act(&method(event.name()), Some(ty)));
    let ends = model::ENDS.map(|(_, method)| delegate.act(method, None));
    let callback = refused.then(|| delegate.callback()).flatten();
    let kernel = match component.kind {
        ComponentKind::Reactor => {
            crate::kernel::reactor(component, head, &events, callback.is_some())
        }
        _ => {
            // Its source, by its domain layer's events (decision 14.153), never
            // its adapter.
            let source = (component.sources.first()).and_then(|source| owner(components, source));
            let Some(source) = source else {
                return Ok(quote!());
            };
            let source = crate::rust::layer_item(
                &source.marker,
                &format!("{}Event", source.name),
                home,
                paths,
            )?;
            crate::kernel::policy(component, head, &source, &events, callback.is_some())
        }
    };
    let inherent = head.inherent(quote! {
        #(#methods)*
        #(#ends)*
        #callback
    });
    Ok(quote! {
        #declaration

        #inherent

        #kernel
    })
}

/// How the adapter of a policy or a reactor hands each call on to its interface.
struct Delegate<'a> {
    component: &'a Component,
    components: &'a [Component],
    interface: &'a TokenStream,
    /// What its functions read beside an event ([`contexts`]).
    ctx: syn::Ident,
    /// `async`, and its `.await`: a reactor's.
    asyncness: Option<TokenStream>,
    awaited: Option<TokenStream>,
}

impl<'a> Delegate<'a> {
    fn of(
        component: &'a Component,
        components: &'a [Component],
        interface: &'a TokenStream,
    ) -> Delegate<'a> {
        let reactor = component.kind == ComponentKind::Reactor;
        Delegate {
            component,
            components,
            interface,
            ctx: format_ident!("{}", contexts(component).0),
            asyncness: reactor.then(|| quote!(async)),
            awaited: reactor.then(|| quote!(.await)),
        }
    }

    /// Whether each act has a verdict.
    fn judged(&self) -> bool {
        self.asyncness.is_some() && !self.component.idempotent
    }

    /// The function `name` on an event of the type `event`, or on a delete or an
    /// end, which hold nothing; and its verdict.
    fn act(&self, name: &str, event: Option<&TokenStream>) -> TokenStream {
        let Delegate {
            interface,
            ctx,
            asyncness,
            awaited,
            ..
        } = self;
        let marker = format_ident!("{}", crate::rust::sends_marker_name(self.component));
        let param = event.map(|ty| quote!(event: &#ty,));
        let arg = event.map(|_| quote!(event,));
        let act = format_ident!("{name}");
        let verdict = self.judged().then(|| {
            let (root, m) = (root(), format_ident!("{}", verdict_of(name)));
            quote! {
                async fn #m(&self, #param ctx: &#ctx) -> ::core::result::Result<::core::option::Option<::std::vec::Vec<#root::markup::Output>>, #root::markup::Bug> {
                    let verdict = #interface::#m(&self.0, #arg ctx).await;
                    let Verdict::Skip(outputs) = verdict.map_err(#root::markup::Bug::from)? else {
                        return ::core::result::Result::Ok(::core::option::Option::None);
                    };
                    #root::markup::policy_answer(::core::result::Result::<_, #root::markup::Bug>::Ok(outputs))
                }
            }
        });
        quote! {
            #asyncness fn #act(&self, #param ctx: &#ctx) -> ::core::result::Result<Outputs<#marker>, Bug> {
                #interface::#act(&self.0, #arg ctx)#awaited
            }
            #verdict
        }
    }

    /// The one callback: the refused command and its refusal, read from the
    /// refused answer as the choices of what the component sends, handed to the
    /// interface, whose compensation is packed; and its verdict, whose
    /// compensation to send in the callback's place is a fact that names no
    /// stream.
    fn callback(&self) -> Option<TokenStream> {
        let Delegate {
            interface,
            ctx,
            asyncness,
            awaited,
            ..
        } = self;
        let root = root();
        let refusal = format_ident!("{}", refusal_choice(self.component, self.components)?);
        // What the interface answers, as it is bound, and packed.
        let (bound, packed) =
            match crate::common::compensations(self.component, self.components).count() {
                0 => (quote!(()), quote!(::core::option::Option::None)),
                1 => (
                    quote!(compensation),
                    quote!(compensation.map(#root::markup::pack_message)),
                ),
                _ => (
                    quote!(compensation),
                    quote!(compensation.map(#root::Payload::into_any)),
                ),
            };
        // A policy's reads the refused answer itself, a reactor's its context.
        let param = asyncness.as_ref().map(|_| quote!(, ctx: &#ctx));
        let read = param.as_ref().map_or(quote!(refused), |_| quote!(ctx));
        let verdict = self.judged().then(|| {
            quote! {
                async fn refused_verdict(&self, refused: &Refused, ctx: &#ctx) -> ::core::result::Result<::core::option::Option<::std::vec::Vec<#root::markup::Output>>, Bug> {
                    let (command, refusal) = #refusal::read(refused)?;
                    let verdict = #interface::refused_verdict(&self.0, command, refusal, ctx).await?;
                    let Verdict::Skip(#bound) = verdict else {
                        return ::core::result::Result::Ok(::core::option::Option::None);
                    };
                    let compensation: ::core::option::Option<#root::Any> = #packed;
                    let fact = |fact| #root::angzarr_router::policy::fact(::core::option::Option::None, fact);
                    ::core::result::Result::Ok(::core::option::Option::Some(compensation.map(fact).into_iter().collect()))
                }
            }
        });
        Some(quote! {
            #asyncness fn refused(&self, refused: &Refused #param) -> ::core::result::Result<::core::option::Option<#root::Any>, Bug> {
                let (command, refusal) = #refusal::read(refused)?;
                let #bound = #interface::refused(&self.0, command, refusal, #read)#awaited?;
                ::core::result::Result::Ok(#packed)
            }
            #verdict
        })
    }
}

fn projector_adapter(
    component: &Component,
    paths: &crate::Paths,
    domain: &[(&str, &str)],
) -> Result<TokenStream, CodegenError> {
    let adapter = Adapter::of(
        component,
        rust_path(domain, component.marker.package_name(), DOMAIN),
    );
    let declaration = adapter.declaration(component);
    let Adapter {
        interface, head, ..
    } = &adapter;
    // Its events, each named from its own layer (another package's at that
    // package's layer).
    let home = Home::Package(component.marker.package_name());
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
    let ends = model::ENDS.map(|(_, method)| {
        let m = ident(method);
        quote! {
            async fn #m(&mut self, ctx: &ProjectionContext) -> Result<(), #root::markup::Bug> {
                #interface::#m(&mut self.0, ctx).await.map_err(Into::into)
            }
        }
    });
    let inherent = head.inherent(quote! {
        #(#methods)*
        #(#ends)*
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
/// angzarr's settings (`angzarr_build::generate`): a `bytes` field as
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

/// The packages that a generation of `files` has a domain layer of, sorted: those that
/// declare its messages, and those of others that its messages hold.
pub fn domain_packages(descriptor_set: &[u8], files: &[&str]) -> Result<Vec<String>, CodegenError> {
    let packages = model::build_markup(descriptor_set, files)?;
    Ok(packages.into_keys().collect())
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
    let components = model::components(descriptor_set, files)?;
    let own = components.len();
    let reach = model::reach(components, descriptor_set)?;
    let components = &reach[..own];
    let paths = crate::Paths::of(wire, domain)?;
    let generated = application(components);
    one_component_of_each_name(&generated)?;
    for component in generated {
        let home = home(component, components, Generation::Ordinary);
        let layer = packages
            .entry(home.package().unwrap_or_default().to_string())
            .or_default();
        let mut declares = Vec::new();
        if component.is_wired() {
            let choices = crate::rust::sender_choices(component, home, &reach, &paths)?;
            declares.push(choices);
        }
        declares.extend(interface(component, &reach, home, &paths)?);
        let marker = component.marker.full_name().to_string();
        layer.interfaces.push((marker, declares.join("\n")));
    }
    for package in packages.values() {
        crate::rust::names_that_compile(package)?;
        crate::rust::one_item_of_each_name(package)?;
        crate::rust::members_apart(package)?;
    }
    generate(packages, wire, domain, crate::rust::markup_package)
}
