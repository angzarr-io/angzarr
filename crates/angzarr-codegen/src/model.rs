//! What the descriptor set declares, as the emitters need it: components,
//! their inputs (commands and facts) and events, and every message and enum
//! they reach. Every refusal of the protos happens here, so an emitter only
//! writes; the scaffold's own checks (the user's markup) are the scaffold's.

use std::collections::{BTreeMap, BTreeSet};

use prost_reflect::{
    DescriptorPool, DynamicMessage, EnumDescriptor, ExtensionDescriptor, FieldDescriptor, Kind,
    MessageDescriptor, Value,
};

mod resolve;

use angzarr_proto::v1::{CallShape, ConflictMode, RootKind};

use crate::error::{CodegenError, MarkupError, ProtoError, UseError};
use crate::warnings::Warning;

const COMPONENT: &str = "io.angzarr.v1.component";
const COMMAND: &str = "io.angzarr.v1.command";
const FACT: &str = "io.angzarr.v1.fact";
const EVENT: &str = "io.angzarr.v1.event";
const COMMUTES_WITH: &str = "io.angzarr.v1.commutes_with";
const ROOT: &str = "io.angzarr.v1.root";
/// The well-known types the domain layer maps, each as its own type on
/// both sides: angzarr-embedded's `Timestamp`, and prost's `Duration`.
pub(crate) const TIMESTAMP: &str = "google.protobuf.Timestamp";
pub(crate) const DURATION: &str = "google.protobuf.Duration";
/// angzarr's `UUID`, angzarr-proto's own type on both sides.
pub(crate) const UUID: &str = "io.angzarr.v1.UUID";
/// angzarr's `Cover`, a stream's address, angzarr-proto's own type on both
/// sides: what a component addressing another stream holds (the spec's
/// scheduler's `ArmAlarm.target`).
pub(crate) const COVER: &str = "io.angzarr.v1.Cover";
const WELL_KNOWN: &str = "google.protobuf";

/// A component kind a generator emits.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ComponentKind {
    Aggregate,
    Policy,
    ProcessManager,
    /// Only the descriptor's: the markup is the write side.
    Projector,
}

impl ComponentKind {
    /// Its `ComponentKind` name, a `component_kind` arg's value
    /// (`COMPONENT_KIND_AGGREGATE`).
    pub(crate) fn component_kind(self) -> &'static str {
        use angzarr_proto::v1::ComponentKind as Proto;
        match self {
            ComponentKind::Aggregate => Proto::Aggregate,
            ComponentKind::Policy => Proto::Policy,
            ComponentKind::ProcessManager => Proto::ProcessManager,
            ComponentKind::Projector => Proto::Projector,
        }
        .as_str_name()
    }

    /// The kind a `ComponentOptions` declares, by the arm of its `kind`
    /// oneof that is set, with that arm's declaration (decision 14.78);
    /// `None` when no arm is.
    fn declared(options: &DynamicMessage) -> Option<(ComponentKind, DynamicMessage)> {
        const ARMS: [(&str, ComponentKind); 4] = [
            ("aggregate", ComponentKind::Aggregate),
            ("process_manager", ComponentKind::ProcessManager),
            ("policy", ComponentKind::Policy),
            ("projector", ComponentKind::Projector),
        ];
        ARMS.into_iter().find_map(|(arm, kind)| {
            if !options.has_field_by_name(arm) {
                return None;
            }
            match options.get_field_by_name(arm).as_deref() {
                Some(Value::Message(declaration)) => Some((kind, declaration.clone())),
                _ => None,
            }
        })
    }

    /// The kind its name's default reads.
    pub(crate) fn name_kind(self) -> crate::names::NameKind {
        use crate::names::NameKind;
        match self {
            ComponentKind::Aggregate => NameKind::Aggregate,
            ComponentKind::Policy => NameKind::Policy,
            ComponentKind::ProcessManager => NameKind::ProcessManager,
            ComponentKind::Projector => NameKind::Projector,
        }
    }

    /// An aggregate or a process manager: stateful, owning a stream
    /// aggregate and folding its own events into its state. Only an
    /// aggregate takes inputs; a process manager handles events
    /// (decision 14.118).
    pub(crate) fn is_stateful(self) -> bool {
        matches!(
            self,
            ComponentKind::Aggregate | ComponentKind::ProcessManager
        )
    }
}

/// The write side's kinds: what owns a policy's aggregates.
pub(crate) const WRITE_KINDS: &[ComponentKind] = &[
    ComponentKind::Aggregate,
    ComponentKind::Policy,
    ComponentKind::ProcessManager,
];
/// Every kind: what the Rust markup (scaffold, adapters, register, domain
/// layer), the Python scaffold and the descriptors are generated for.
pub(crate) const ALL_KINDS: &[ComponentKind] = &[
    ComponentKind::Aggregate,
    ComponentKind::Policy,
    ComponentKind::ProcessManager,
    ComponentKind::Projector,
];

/// One input of an aggregate: a command (`(command)`), or a fact (`(fact)`,
/// decision 14.91). A process manager takes none (decision 14.118).
pub(crate) struct Input {
    pub message: MessageDescriptor,
    /// The events it may record, each a message of the set: one its
    /// component folds, or one nothing folds (decision 14.146). Empty
    /// means none.
    pub emits: Vec<MessageDescriptor>,
    /// Its typed refusals; always empty for a fact.
    pub refuses: Vec<MessageDescriptor>,
    pub fact: bool,
    /// How the coordinator judges a client's stale command
    /// (`CommandOptions.conflict`, decision 14.122); STRICT for a fact.
    pub conflict: ConflictMode,
    /// Its `(root)` field, the one naming the stream it lands on
    /// (decision 14.150); `None` when it marks none.
    pub root: Option<Root>,
}

/// An input's `(root)` field and how it names the stream.
#[derive(Clone)]
pub(crate) struct Root {
    pub field: FieldDescriptor,
    /// NATURAL_KEY for a `string`, UUID for an `io.angzarr.v1.UUID`.
    pub kind: RootKind,
}

/// One component: its anchor message and what it handles.
pub(crate) struct Component {
    /// The message its declaration is on: what every `(command)`, `(fact)`
    /// and `(event)` naming it names, and whose package holds its inputs.
    pub anchor: MessageDescriptor,
    /// An aggregate's or a process manager's declared state (its
    /// declaration's `state`, decision 14.170): what its events fold into
    /// and what it is snapshotted as, the anchor or a message of any
    /// package. `None`, for one declaring none, which folds into its anchor
    /// ([`Component::fold`]) and is never snapshotted, and for every other
    /// kind.
    pub state: Option<MessageDescriptor>,
    pub kind: ComponentKind,
    /// The generated names' stem, the name of its interface (the domain
    /// layer's trait) and of its adapter: an aggregate's or a process
    /// manager's anchor less one trailing `State` (`WalletState` as
    /// `Wallet`), so a state anchoring it keeps its own name as a domain
    /// type; a policy's or projector's anchor as it is ([`stem`]).
    pub name: String,
    /// Its one required name in an application
    /// (`ComponentOptions.component_name`, decision 14.87).
    pub component_name: String,
    /// The stream aggregate it owns (an aggregate's or a process manager's).
    pub aggregate: String,
    /// A policy's source aggregate, derived from the events it names.
    pub input_aggregate: String,
    /// A process manager's `starting_types`: the full names of the events
    /// it handles that may start an instance, as it declares them.
    pub starting_types: Vec<String>,
    /// What a call hands an event handler (decision 14.174): one event, or
    /// a book of one or more; one event when its declaration says neither.
    pub per_call: CallShape,
    /// A projector's `accepts_resequenced` (decision 14.168): it takes an
    /// event out of order, so a replay of one it skipped may be
    /// resequenced to it. False for every other kind.
    pub accepts_resequenced: bool,
    /// A projector's `keeps_position` (decision 14.172): it keeps its own
    /// position, which angzarr asks its service for. False for every other
    /// kind.
    pub keeps_position: bool,
    /// An aggregate's commands and facts; any other kind takes none.
    pub inputs: Vec<Input>,
    /// An aggregate's or a process manager's events, each once: those it
    /// folds, its own, then those an aggregate's inputs emit that nothing
    /// folds ([`Component::unfolded`]); or the events a policy or projector
    /// reacts to.
    pub events: Vec<MessageDescriptor>,
    /// The events a process manager handles, each once, in the order its
    /// entries name them: another aggregate's event, or one whose entry
    /// overrides its aggregate (component-options.md section 4). Empty for
    /// any other kind.
    pub handles: Vec<MessageDescriptor>,
    /// The full names of the events its inputs emit that it does not fold:
    /// recorded, but its state takes nothing from them.
    pub unfolded: BTreeSet<String>,
    /// An event handler's (a policy's, projector's or process manager's)
    /// source aggregates, each once, in the order of the events it handles:
    /// derived from their owners (decisions 14.78, 14.118). Empty for an
    /// aggregate, which subscribes to nothing.
    pub sources: Vec<String>,
    /// A policy's or process manager's `sends`: the full names of the
    /// commands and facts it may send (decision 14.126).
    pub sends: Vec<String>,
    /// The events each of an aggregate's events commutes with
    /// (`(commutes_with)`, decision 14.122), by the event's full name; an
    /// event declaring none is absent.
    pub commutes: BTreeMap<String, Vec<String>>,
}

/// The stem of the names generated for a component of `kind` anchored on
/// `anchor`: an aggregate's or process manager's anchor less one trailing
/// `State` (`WalletState` as `Wallet`, `BuyInState` as `BuyIn`); any other
/// anchor as it is. A state of the anchor's package taking that name
/// collides with its own trait: refused where the domain layer is built
/// ([`ProtoError::StateName`](crate::ProtoError::StateName)).
pub(crate) fn stem(kind: ComponentKind, anchor: &str) -> String {
    let stated = matches!(
        kind,
        ComponentKind::Aggregate | ComponentKind::ProcessManager
    );
    match anchor.strip_suffix("State") {
        Some(stem) if stated && !stem.is_empty() => stem.to_string(),
        _ => anchor.to_string(),
    }
}

impl Component {
    /// What an aggregate's or a process manager's events fold into: its
    /// declared state, else its anchor (decision 14.170).
    pub fn fold(&self) -> &MessageDescriptor {
        self.state.as_ref().unwrap_or(&self.anchor)
    }

    /// Its first implementation's type, the user's, which its adapter
    /// defaults to: `Default<name>` (`DefaultWallet`).
    pub fn default_impl(&self) -> String {
        format!("Default{}", self.name)
    }

    /// The module of its first implementation, `default_<snake name>`
    /// (`default_wallet`, in `default_wallet.rs`).
    pub fn default_module(&self) -> String {
        format!("default_{}", crate::common::snake(&self.name))
    }

    /// Its interface's handlers, each by its method's name, with the
    /// message it takes: one per input of an aggregate, per event a process
    /// manager handles or a policy or projector reacts to, and a fold
    /// (`apply_<event>`) per event an aggregate or process manager folds.
    fn handlers(&self) -> Vec<(String, &MessageDescriptor)> {
        let (handled, folds): (Vec<&MessageDescriptor>, &[MessageDescriptor]) = match self.kind {
            ComponentKind::Aggregate => (
                self.inputs.iter().map(|i| &i.message).collect(),
                &self.events,
            ),
            ComponentKind::ProcessManager => (self.handles.iter().collect(), &self.events),
            ComponentKind::Policy | ComponentKind::Projector => (self.events.iter().collect(), &[]),
        };
        let folds = folds
            .iter()
            .map(|m| (format!("apply_{}", crate::common::snake(m.name())), m));
        (handled.into_iter())
            .map(|m| (crate::scaffold::method(m.name()), m))
            .chain(folds)
            .collect()
    }

    /// A component an application of `components` runs: a policy each of
    /// whose sources an aggregate or process manager of them owns, and each
    /// of whose `sends` an aggregate of them takes, a process manager each of whose sources one does (the
    /// adapter of either names each source), and any other.
    pub fn is_connected(&self, components: &[Component]) -> bool {
        let owned = |aggregate: &String| owner(components, aggregate).is_some();
        match self.kind {
            ComponentKind::Policy => {
                let sent = crate::common::sent(self, components).count();
                self.sources.iter().all(owned) && sent == self.sends.len()
            }
            ComponentKind::ProcessManager => self.sources.iter().all(owned),
            _ => true,
        }
    }
}

/// Whether a generation of `components` generates `component`: a process
/// manager each of whose sources an aggregate or process manager of `pool`
/// (the descriptor set's components) owns, in the generation or a reference
/// outside it, since nothing names a process manager's adapter but its own
/// registration (decision 14.136); any other component as
/// [`Component::is_connected`] to `components` says.
pub(crate) fn generated(
    component: &Component,
    components: &[Component],
    pool: &[Component],
) -> bool {
    match component.kind {
        ComponentKind::ProcessManager => component.is_connected(pool),
        _ => component.is_connected(components),
    }
}

/// The aggregate or process manager of `components` owning `aggregate`.
pub(crate) fn owner<'a>(components: &'a [Component], aggregate: &str) -> Option<&'a Component> {
    components
        .iter()
        .find(|c| c.kind.is_stateful() && c.aggregate == aggregate)
}

/// Everything generated into one package.
#[derive(Default)]
pub(crate) struct Package {
    pub components: Vec<Component>,
    /// Domain types, in the order they were reached.
    pub messages: Vec<MessageDescriptor>,
    pub enums: Vec<EnumDescriptor>,
    /// Each component's interface the package's layer declares, as source.
    pub interfaces: Vec<String>,
    /// The states this package declares of components anchored in another
    /// (decision 14.170): domain types of this layer, which their
    /// components' layers name at its path.
    pub states: Vec<MessageDescriptor>,
}

impl Package {
    /// Every name the package's layer declares a type under, with what
    /// takes it: each message and enum (its full name), each oneof's
    /// choice (the oneof's full name) and each id newtype (the first field
    /// declaring it), in that order.
    pub(crate) fn names(&self) -> Vec<(String, String)> {
        let mut names: Vec<(String, String)> = self
            .messages
            .iter()
            .map(|m| (m.full_name().to_string(), crate::common::message_name(m)))
            .chain(
                self.enums
                    .iter()
                    .map(|e| (e.full_name().to_string(), crate::common::enum_name(e))),
            )
            .collect();
        for message in &self.messages {
            for oneof in message.oneofs().filter(|o| !o.is_synthetic()) {
                names.push((
                    oneof.full_name().to_string(),
                    crate::common::choice_name(&oneof),
                ));
            }
        }
        let mut ids: Vec<String> = Vec::new();
        for message in &self.messages {
            for field in message.fields() {
                if let Some(id) = crate::options::id_type(&field)
                    && !ids.contains(&id)
                {
                    names.push((field.full_name().to_string(), id.clone()));
                    ids.push(id);
                }
            }
        }
        names
    }
}

impl Package {
    /// Each type of another package a message of this one holds, as the
    /// holding message's full name and the other package, in order.
    pub(crate) fn foreign(&self) -> Vec<(String, String)> {
        let mut foreign = Vec::new();
        for message in &self.messages {
            for field in message.fields() {
                let kind = match field.kind() {
                    Kind::Message(entry) if entry.is_map_entry() => {
                        entry.map_entry_value_field().kind()
                    }
                    kind => kind,
                };
                let package = match kind {
                    Kind::Message(m) if mapped_as_is(&m) => continue,
                    Kind::Message(m) => m.package_name().to_string(),
                    Kind::Enum(e) => e.package_name().to_string(),
                    _ => continue,
                };
                if package != message.package_name() {
                    foreign.push((message.full_name().to_string(), package));
                }
            }
        }
        foreign
    }
}

/// A message the domain layer holds as its own type on both sides
/// (`Timestamp`, `Duration`, angzarr's `UUID` and `Cover`): no domain type
/// of its own.
pub(crate) fn mapped_as_is(m: &MessageDescriptor) -> bool {
    [TIMESTAMP, DURATION, UUID, COVER].contains(&m.full_name())
}

/// The first name of `names` (each what takes it and the name) taken
/// twice, refused, naming both.
fn refuse_taken(names: &[(String, String)]) -> Result<(), ProtoError> {
    for (i, (second, name)) in names.iter().enumerate() {
        if let Some((first, _)) = names[..i].iter().find(|(_, n)| n == name) {
            return Err(ProtoError::NameTaken {
                name: name.clone(),
                first: first.clone(),
                second: second.clone(),
            });
        }
    }
    Ok(())
}

/// The markup domain layer's packages by name: every type the state
/// ([`Component::fold`]), inputs, events and refusals of each aggregate,
/// and the state and own events of each process manager reach, and the
/// events each projector projects but those of another package that an
/// aggregate or process manager of the descriptor set folds, each in its own
/// package's layer (a package of types alone has one). A policy holds no
/// domain type, a process manager none of the events it handles, and a
/// projector none of another package's events an owner folds: those are
/// their owners', generated with them, here or, for a reference, in its own
/// generation. A projector's event of its own package is its layer's, as
/// that package's one layer holds every type of it.
pub(crate) fn build_markup(
    descriptor_set: &[u8],
    files: &[&str],
) -> Result<BTreeMap<String, Package>, CodegenError> {
    let components = components(descriptor_set, files, ALL_KINDS)?
        .into_iter()
        .filter(|c| c.kind != ComponentKind::Policy)
        .collect();
    let pool = pool_components(descriptor_set)?;
    let folded = |event: &MessageDescriptor| {
        (pool.iter()).any(|owner| {
            owner.kind.is_stateful()
                && (owner.events.iter()).any(|e| e.full_name() == event.full_name())
        })
    };
    let packages = packages(components, |c| {
        let own = c.anchor.package_name();
        let events = (c.events.iter())
            .filter(|e| c.kind != ComponentKind::Projector || e.package_name() == own || !folded(e))
            .cloned();
        c.kind
            .is_stateful()
            .then(|| c.fold().clone())
            .into_iter()
            .chain(
                c.inputs
                    .iter()
                    .flat_map(|i| std::iter::once(&i.message).chain(&i.refuses))
                    .cloned()
                    .chain(events),
            )
            .collect()
    })?;
    for package in packages.values() {
        let names = package.names();
        refuse_taken(&names)?;
        let names = names
            .iter()
            .map(|(full, local)| (full.as_str(), local.clone()));
        refuse_reserved(names.clone())?;
        // A command refusing several types refuses with a choice the
        // domain layer names after it: no domain type may take that name.
        for component in &package.components {
            for input in component.inputs.iter().filter(|i| i.refuses.len() > 1) {
                let choice = crate::common::refusal_choice_name(&input.message);
                if let Some((full, _)) = names.clone().find(|(_, local)| *local == choice) {
                    return Err(ProtoError::RefusalChoiceName {
                        message: full.to_string(),
                        name: choice,
                        command: input.message.full_name().to_string(),
                    }
                    .into());
                }
            }
        }
    }
    Ok(packages)
}

/// The names the generated domain layers give the runtime's types, which no
/// domain type may take: a handler's `Context`, a policy reaction's
/// `PolicyContext`, a refused command's `CommandContext`, a projector's
/// `ProjectionContext`, a fold's `PageContext`, the two classes
/// a handler fails with, the defect `Bug`, the typed `Refusal` and the refused answer
/// `Refused`, and Rust's `Failed` of a refusal or of `Unrefusable`, with its `RetryableStatus`.
pub(crate) const RESERVED: &[&str] = &[
    "Context",
    "PolicyContext",
    "CommandContext",
    "ProjectionContext",
    "PageContext",
    "Refused",
    "Refusal",
    "Unrefusable",
    "Bug",
    "Failed",
    "RetryableStatus",
];

/// The first of `names` (each a type's full name and the name the domain
/// layer gives it) that is [`RESERVED`], refused: the generated code would
/// collide, and nothing is renamed silently.
pub(crate) fn refuse_reserved<'a>(
    names: impl IntoIterator<Item = (&'a str, String)>,
) -> Result<(), ProtoError> {
    for (full, local) in names {
        if RESERVED.contains(&local.as_str()) {
            return Err(ProtoError::ReservedName {
                message: full.to_string(),
                name: local,
            });
        }
    }
    Ok(())
}

/// `descriptor_set` decoded, refused when it is not a descriptor set.
pub(crate) fn decode(descriptor_set: &[u8]) -> Result<DescriptorPool, ProtoError> {
    DescriptorPool::decode(descriptor_set).map_err(|e| ProtoError::Descriptors {
        ext_err_txt: e.to_string(),
    })
}

/// Every marked-up component of every file in the descriptor set, so a
/// scaffold finds the owners of a policy's aggregates declared outside the
/// files it scaffolds.
pub(crate) fn pool_components(descriptor_set: &[u8]) -> Result<Vec<Component>, CodegenError> {
    let pool = decode(descriptor_set)?;
    let names: Vec<String> = pool.files().map(|f| f.name().to_string()).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    declare(descriptor_set, &names, WRITE_KINDS, None)
}

/// `components` grouped by their anchor's package, with every type `roots`
/// reaches in its own package.
fn packages(
    components: Vec<Component>,
    roots: impl Fn(&Component) -> Vec<MessageDescriptor>,
) -> Result<BTreeMap<String, Package>, CodegenError> {
    let mut packages: BTreeMap<String, Package> = BTreeMap::new();
    for component in components {
        let mut reach = Reach::default();
        for root in roots(&component) {
            reach.message(&root)?;
        }
        for message in reach.messages {
            let package = packages
                .entry(message.package_name().to_string())
                .or_default();
            if !package.messages.contains(&message) {
                package.messages.push(message);
            }
        }
        for e in reach.enums {
            let package = packages.entry(e.package_name().to_string()).or_default();
            if !package.enums.contains(&e) {
                package.enums.push(e);
            }
        }
        let fold = component.fold();
        if component.kind.is_stateful() && fold.package_name() != component.anchor.package_name() {
            let states = &mut (packages.entry(fold.package_name().to_string()))
                .or_default()
                .states;
            if !states.contains(fold) {
                states.push(fold.clone());
            }
        }
        packages
            .entry(component.anchor.package_name().to_string())
            .or_default()
            .components
            .push(component);
    }
    Ok(packages)
}

/// Every component declared in `files`, in declaration order, refusing a
/// kind outside `kinds`, and a declaration the resolver refuses.
pub(crate) fn components(
    descriptor_set: &[u8],
    files: &[&str],
    kinds: &[ComponentKind],
) -> Result<Vec<Component>, CodegenError> {
    let components = declare(descriptor_set, files, kinds, None)?;
    one_handler_of_each_name(&components)?;
    Ok(components)
}

/// [`components`] as a lint reads them: every rule of the declarations
/// held as generation holds it, with a lint's warnings: an input's `emits`
/// naming an event its component folds none of
/// ([`Warning::UnappliedEmit`]), and the consumers skipped as outside the
/// generation.
pub(crate) fn declarations(
    descriptor_set: &[u8],
    files: &[&str],
) -> Result<(Vec<Component>, Vec<Warning>), CodegenError> {
    let mut warnings = Vec::new();
    let components = declare(descriptor_set, files, ALL_KINDS, Some(&mut warnings))?;
    one_handler_of_each_name(&components)?;
    Ok((components, warnings))
}

/// `components` each with a handler of each name: two messages one of
/// them takes, of one short name in two packages (`Created`), would name
/// two methods of its interface alike, in Rust and in Python. Refused,
/// naming the first two; nothing is renamed silently. The components of
/// the files generated are judged, never another crate's of the set.
fn one_handler_of_each_name(components: &[Component]) -> Result<(), ProtoError> {
    for component in components {
        let names: Vec<(String, String)> = (component.handlers().into_iter())
            .map(|(name, message)| (message.full_name().to_string(), name))
            .collect();
        refuse_taken(&names)?;
    }
    Ok(())
}

/// The components declared in `files`. An unapplied emit is kept, never
/// refused: when `warnings` is given it is warned of there, with the
/// consumers skipped.
fn declare(
    descriptor_set: &[u8],
    files: &[&str],
    kinds: &[ComponentKind],
    mut warnings: Option<&mut Vec<Warning>>,
) -> Result<Vec<Component>, CodegenError> {
    let pool = decode(descriptor_set)?;
    let mut messages = Vec::new();
    for file in files {
        let found = pool
            .get_file_by_name(file)
            .ok_or_else(|| UseError::FileNotInSet {
                file: file.to_string(),
            })?;
        messages.extend(found.messages());
    }
    // A component's inputs and events are wherever the set declares them:
    // the files' messages first, then every other file's.
    let mut declaring = messages.clone();
    for file in pool.files() {
        for message in file.messages() {
            if !declaring.contains(&message) {
                declaring.push(message);
            }
        }
    }
    // A set that never imported options.proto declares no component.
    let Some(markup) = Markup::of(&pool) else {
        return Ok(Vec::new());
    };
    let mut declared = Vec::new();
    for message in &messages {
        declared.extend(markup.declared(message, kinds)?);
    }
    resolve::one_option(&markup, &declaring)?;
    let stateful = markup.stateful();
    // Events first, so a command's `emits` can be checked against them.
    for message in &declaring {
        let folders = markup.folders(&stateful, message);
        for consumer in markup.consumers(message) {
            let skipped = attach_event(&mut declared, message, &consumer, &folders);
            if let (Some(skipped), Some(warnings)) = (skipped, warnings.as_deref_mut()) {
                warnings.push(Warning::ConsumerSkipped {
                    consumer: skipped,
                    event: message.full_name().to_string(),
                });
            }
        }
    }
    for message in &declaring {
        if let Some((input, fact)) = markup.input(message) {
            markup.attach_input(
                &mut declared,
                message,
                &input,
                fact,
                warnings.as_deref_mut(),
            )?;
        }
    }
    // A (root) mark names an input's stream: on any other message it
    // means nothing.
    for message in messages.iter().filter(|m| markup.input(m).is_none()) {
        if let Some(field) = marked_roots(markup.root.as_ref(), message).first() {
            return Err(MarkupError::RootOnNonInput {
                message: message.full_name().to_string(),
                field: field.name().to_string(),
            }
            .into());
        }
    }
    let owners = markup.owners(&declaring);
    for component in &mut declared {
        component.derive_sources(&owners);
        markup.commuting(&mut component.component);
    }
    resolve::check(&markup, &declaring, &declared)?;
    Ok(declared.into_iter().map(|d| d.component).collect())
}

/// angzarr's declaration options as a descriptor set has them:
/// `(component)`, and `(command)`, `(fact)` and `(event)` where its
/// options.proto declares them.
struct Markup<'a> {
    pool: &'a DescriptorPool,
    component: ExtensionDescriptor,
    command: Option<ExtensionDescriptor>,
    fact: Option<ExtensionDescriptor>,
    event: Option<ExtensionDescriptor>,
    /// `(commutes_with)`, where the set's options.proto has one.
    commutes_with: Option<ExtensionDescriptor>,
    /// `(root)`, where the set's options.proto has one.
    root: Option<ExtensionDescriptor>,
}

impl<'a> Markup<'a> {
    /// `None` for a set that never imported options.proto.
    fn of(pool: &'a DescriptorPool) -> Option<Markup<'a>> {
        Some(Markup {
            pool,
            component: pool.get_extension_by_name(COMPONENT)?,
            command: pool.get_extension_by_name(COMMAND),
            fact: pool.get_extension_by_name(FACT),
            event: pool.get_extension_by_name(EVENT),
            commutes_with: pool.get_extension_by_name(COMMUTES_WITH),
            root: pool.get_extension_by_name(ROOT),
        })
    }

    /// The events `message` declares it commutes with
    /// (`(commutes_with)`), by full name.
    fn commutes_with(&self, message: &MessageDescriptor) -> Vec<String> {
        let Some(ext) = self.commutes_with.as_ref() else {
            return Vec::new();
        };
        let options = message.options();
        if !options.has_extension(ext) {
            return Vec::new();
        }
        options
            .get_extension(ext)
            .as_list()
            .map(|l| {
                l.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The kind and aggregate of the component whose command or fact
    /// `full_name` is; `None` when it is no message or no input.
    fn input_owner(&self, full_name: &str) -> Option<(ComponentKind, String)> {
        let message = self.pool.get_message_by_name(full_name)?;
        let (declared, _) = self.input(&message)?;
        self.kind_of(&string_field(&declared, "component"))
    }

    /// The kind and aggregate of the component anchored on `anchor`; `None`
    /// when it is no message or declares no kind.
    fn kind_of(&self, anchor: &str) -> Option<(ComponentKind, String)> {
        let owner = self.pool.get_message_by_name(anchor)?;
        let (kind, declaration) = ComponentKind::declared(&self.component(&owner)?)?;
        Some((kind, string_field(&declaration, "aggregate")))
    }

    /// The commuting events of each event `component` folds that declares
    /// some, kept on the component.
    fn commuting(&self, component: &mut Component) {
        if !component.kind.is_stateful() {
            return;
        }
        for event in &component.events {
            let others = self.commutes_with(event);
            if !others.is_empty() {
                component
                    .commutes
                    .insert(event.full_name().to_string(), others);
            }
        }
    }

    /// The `(component)` `message` declares.
    fn component(&self, message: &MessageDescriptor) -> Option<DynamicMessage> {
        values(message, Some(&self.component)).pop()
    }

    /// The `(command)` or `(fact)` `message` declares, and whether it is
    /// the fact: it is an input. A message declaring both is a command
    /// here; refusing it is the resolver's.
    fn input(&self, message: &MessageDescriptor) -> Option<(DynamicMessage, bool)> {
        values(message, self.command.as_ref())
            .pop()
            .map(|command| (command, false))
            .or_else(|| {
                values(message, self.fact.as_ref())
                    .pop()
                    .map(|fact| (fact, true))
            })
    }

    /// The `(event)` entries of `message`: each a component consuming it.
    fn consumers(&self, message: &MessageDescriptor) -> Vec<DynamicMessage> {
        values(message, self.event.as_ref())
    }

    /// The kind and aggregate of every aggregate and process manager of the
    /// set by its anchor's full name.
    fn stateful(&self) -> BTreeMap<String, (ComponentKind, String)> {
        let mut stateful = BTreeMap::new();
        for file in self.pool.files() {
            for message in file.messages() {
                let Some(options) = self.component(&message) else {
                    continue;
                };
                if let Some((kind, declaration)) = ComponentKind::declared(&options)
                    && kind.is_stateful()
                {
                    stateful.insert(
                        message.full_name().to_string(),
                        (kind, string_field(&declaration, "aggregate")),
                    );
                }
            }
        }
        stateful
    }

    /// The anchors of the components of `stateful` folding `message`, each
    /// once, in the order its entries name them (component-options.md
    /// section 4): each aggregate naming it, whose entry always folds; else,
    /// when no aggregate does, each process manager naming it with no
    /// aggregate override, whose own event it is. A process manager's entry
    /// for an event an aggregate folds, or with an override, folds nothing:
    /// it is a trigger the process manager handles.
    fn folders(
        &self,
        stateful: &BTreeMap<String, (ComponentKind, String)>,
        message: &MessageDescriptor,
    ) -> Vec<String> {
        let entries: Vec<(String, bool)> = (self.consumers(message).iter())
            .map(|c| {
                let overridden = !string_field(c, "aggregate").is_empty();
                (string_field(c, "component"), overridden)
            })
            .collect();
        let of_kind = |wanted: ComponentKind, plain_only: bool| {
            let mut found: Vec<String> = Vec::new();
            for (component, overridden) in &entries {
                let kind = stateful.get(component).map(|(kind, _)| *kind);
                if kind == Some(wanted)
                    && !(plain_only && *overridden)
                    && !found.contains(component)
                {
                    found.push(component.clone());
                }
            }
            found
        };
        let aggregates = of_kind(ComponentKind::Aggregate, false);
        match aggregates.is_empty() {
            true => of_kind(ComponentKind::ProcessManager, true),
            false => aggregates,
        }
    }

    /// The aggregate of the owner of each event of `messages` the set has one
    /// for, by the event's full name: the one aggregate or process manager
    /// folding it ([`Markup::folders`], decision 14.78).
    fn owners(&self, messages: &[MessageDescriptor]) -> BTreeMap<String, String> {
        let stateful = self.stateful();
        let mut owners = BTreeMap::new();
        for message in messages {
            let folders = self.folders(&stateful, message);
            if let Some((_, aggregate)) = folders.first().and_then(|f| stateful.get(f)) {
                owners.insert(message.full_name().to_string(), aggregate.clone());
            }
        }
        owners
    }

    /// The component `message` declares; `None` when it declares none, or
    /// one of a kind outside `kinds` (a projector beside the markup, the
    /// write side). Refused: a declaration setting no kind.
    fn declared(
        &self,
        message: &MessageDescriptor,
        kinds: &[ComponentKind],
    ) -> Result<Option<Declared>, CodegenError> {
        let Some(options) = self.component(message) else {
            return Ok(None);
        };
        let full_name = || message.full_name().to_string();
        let Some((kind, declaration)) = ComponentKind::declared(&options) else {
            // No arm of the kind oneof is set.
            return Err(MarkupError::UnsupportedKind {
                component: full_name(),
                kind: 0,
            }
            .into());
        };
        // The markup is the write side: a projector beside it is skipped.
        if !kinds.contains(&kind) {
            return Ok(None);
        }
        let component_name = string_field(&options, "component_name");
        if !crate::names::well_formed(&component_name) {
            return Err(MarkupError::ComponentName {
                component: full_name(),
                name: component_name,
            }
            .into());
        }
        let state = self.state(message, kind, &declaration)?;
        Ok(Some(Declared {
            entries: Vec::new(),
            component: Component {
                anchor: message.clone(),
                state,
                kind,
                name: stem(kind, message.name()),
                component_name,
                aggregate: string_field(&declaration, "aggregate"),
                input_aggregate: String::new(),
                starting_types: strings_field(&declaration, "starting_types"),
                per_call: call_shape(&declaration),
                accepts_resequenced: bool_field(&declaration, "accepts_resequenced"),
                keeps_position: bool_field(&declaration, "keeps_position"),
                inputs: Vec::new(),
                events: Vec::new(),
                handles: Vec::new(),
                unfolded: BTreeSet::new(),
                sources: Vec::new(),
                sends: strings_field(&declaration, "sends"),
                commutes: BTreeMap::new(),
            },
        }))
    }

    /// The state a stateful component anchored on `anchor` declares
    /// (`declaration`'s `state`, decision 14.170), resolved against the
    /// set: `None` when it declares none, and for a stateless kind;
    /// refused when it names no message.
    fn state(
        &self,
        anchor: &MessageDescriptor,
        kind: ComponentKind,
        declaration: &DynamicMessage,
    ) -> Result<Option<MessageDescriptor>, MarkupError> {
        let named = string_field(declaration, "state");
        if !kind.is_stateful() || named.is_empty() {
            return Ok(None);
        }
        match self.pool.get_message_by_name(&named) {
            Some(state) => Ok(Some(state)),
            None => Err(MarkupError::UnknownState {
                component: anchor.full_name().to_string(),
                state: named,
            }),
        }
    }

    /// The input the `(command)` or `(fact)` `message` declares
    /// (`declared`) added to the component it names, when that is
    /// generated here; refused when nothing declares it, when it names a
    /// process manager, which takes events only (decision 14.118), and when
    /// it is declared outside that component's package (decision 14.154).
    fn attach_input(
        &self,
        components: &mut [Declared],
        message: &MessageDescriptor,
        declared: &DynamicMessage,
        fact: bool,
        unapplied: Option<&mut Vec<Warning>>,
    ) -> Result<(), CodegenError> {
        let named = string_field(declared, "component");
        if let Some((ComponentKind::ProcessManager, _)) = self.kind_of(&named) {
            return Err(MarkupError::InputToProcessManager {
                message: message.full_name().to_string(),
                component: named,
                kind: if fact { "fact" } else { "command" }.to_string(),
            }
            .into());
        }
        if let Some(owner) = Declared::named(components, &named) {
            in_package(message, &owner.component.anchor, fact)?;
            let mut input = command_input(
                self.pool,
                &owner.component,
                message,
                declared,
                fact,
                unapplied,
            )?;
            input.root = root_field(self.root.as_ref(), message)?;
            for event in &input.emits {
                if !owner.component.events.contains(event) {
                    owner.component.events.push(event.clone());
                    owner
                        .component
                        .unfolded
                        .insert(event.full_name().to_string());
                }
            }
            owner.component.inputs.push(input);
            return Ok(());
        }
        // Declared, but outside the files: generated elsewhere.
        match self.pool.get_message_by_name(&named) {
            Some(m) if m.options().has_extension(&self.component) => {
                Ok(in_package(message, &m, fact)?)
            }
            _ => Err(MarkupError::UnknownComponent {
                message: message.full_name().to_string(),
                component: named,
            }
            .into()),
        }
    }
}

/// `input`, a `(command)` (a `(fact)` when `fact`), declared in the package
/// of `anchor`, its aggregate's: else [`MarkupError::ForeignInput`].
fn in_package(
    input: &MessageDescriptor,
    anchor: &MessageDescriptor,
    fact: bool,
) -> Result<(), MarkupError> {
    if input.package_name() == anchor.package_name() {
        return Ok(());
    }
    Err(MarkupError::ForeignInput {
        message: input.full_name().to_string(),
        kind: if fact { "fact" } else { "command" }.to_string(),
        package: input.package_name().to_string(),
        aggregate_package: anchor.package_name().to_string(),
    })
}

/// The values `message` sets of the message option `ext`: one for a
/// singular option, each entry of a repeated one; none when it is unset, or
/// the set lacks the option.
fn values(message: &MessageDescriptor, ext: Option<&ExtensionDescriptor>) -> Vec<DynamicMessage> {
    let options = message.options();
    let Some(ext) = ext.filter(|ext| options.has_extension(ext)) else {
        return Vec::new();
    };
    match options.get_extension(ext).into_owned() {
        Value::Message(m) => vec![m],
        Value::List(entries) => entries
            .into_iter()
            .filter_map(|v| match v {
                Value::Message(m) => Some(m),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// A component as it is declared, with the `(event)` entries naming it.
struct Declared {
    component: Component,
    /// Each event it names, with the aggregate its entry overrides (empty:
    /// none), in the order the set declares them.
    entries: Vec<(MessageDescriptor, String)>,
}

impl Declared {
    /// The one of `components` whose anchor is `full_name`.
    fn named<'d>(components: &'d mut [Declared], full_name: &str) -> Option<&'d mut Declared> {
        components
            .iter_mut()
            .find(|d| d.component.anchor.full_name() == full_name)
    }

    /// `event`, of an `(event)` entry for this component, added to its
    /// events, or, for a process manager's entry that does not fold
    /// (`folds`), to the events it handles; `aggregate` is the entry's
    /// override. A process manager's sources are its handled events' alone.
    fn attach(&mut self, event: &MessageDescriptor, aggregate: String, folds: bool) {
        let handled = self.component.kind == ComponentKind::ProcessManager && !folds;
        let events = match handled {
            true => &mut self.component.handles,
            false => &mut self.component.events,
        };
        if !events.contains(event) {
            events.push(event.clone());
        }
        if handled || !self.component.kind.is_stateful() {
            self.entries.push((event.clone(), aggregate));
        }
    }

    /// An event handler's source aggregates, derived from the events it
    /// handles (decisions 14.78, 14.118): each event's owner's aggregate,
    /// else its entry's override, each once, in order; a policy's
    /// `input_aggregate` is the first. An aggregate subscribes to nothing.
    fn derive_sources(&mut self, owners: &BTreeMap<String, String>) {
        let component = &mut self.component;
        if component.kind == ComponentKind::Aggregate {
            return;
        }
        for (event, aggregate) in &self.entries {
            let source = owners.get(event.full_name()).unwrap_or(aggregate);
            if !source.is_empty() && !component.sources.contains(source) {
                component.sources.push(source.clone());
            }
        }
        if component.kind == ComponentKind::Policy {
            component.input_aggregate = component.sources.first().cloned().unwrap_or_default();
        }
    }
}

/// The `(event)` entry `consumer` of `event` attached to the component it
/// names, which folds it when it is one of `folders`. A consumer outside
/// the set is a reference to a component generated elsewhere (decision
/// 14.50), skipped: its name is returned.
fn attach_event(
    components: &mut [Declared],
    event: &MessageDescriptor,
    consumer: &DynamicMessage,
    folders: &[String],
) -> Option<String> {
    let name = string_field(consumer, "component");
    let folds = folders.contains(&name);
    match Declared::named(components, &name) {
        Some(component) => {
            component.attach(event, string_field(consumer, "aggregate"), folds);
            None
        }
        None => Some(name),
    }
}

/// The input the `(command)` or `(fact)` `message` declares (`declared`;
/// `fact` when it is the `(fact)`) of `component`: its emits, each a
/// message of `pool` (one its component folds none of warned of in
/// `unapplied`, when that is given), and its refusals, each a message of
/// `pool` in the command's own package. A fact declares none.
fn command_input(
    pool: &DescriptorPool,
    component: &Component,
    message: &MessageDescriptor,
    declared: &DynamicMessage,
    fact: bool,
    mut unapplied: Option<&mut Vec<Warning>>,
) -> Result<Input, MarkupError> {
    let command = || message.full_name().to_string();
    let mut emits = Vec::new();
    for event in strings_field(declared, "emits") {
        if let Some(found) = component.events.iter().find(|e| e.full_name() == event) {
            emits.push(found.clone());
            continue;
        }
        let found = pool
            .get_message_by_name(&event)
            .ok_or_else(|| MarkupError::UnknownEmit {
                command: command(),
                event: event.clone(),
            })?;
        if let Some(warnings) = unapplied.as_deref_mut() {
            warnings.push(Warning::UnappliedEmit {
                command: command(),
                event,
            });
        }
        emits.push(found);
    }
    let refuses = strings_field(declared, "refuses")
        .into_iter()
        .map(|refusal| {
            let found =
                pool.get_message_by_name(&refusal)
                    .ok_or_else(|| MarkupError::UnknownRefusal {
                        command: command(),
                        refusal: refusal.clone(),
                    })?;
            if found.package_name() != message.package_name() {
                return Err(MarkupError::ForeignRefusal {
                    command: command(),
                    refusal,
                    package: found.package_name().to_string(),
                    aggregate_package: message.package_name().to_string(),
                });
            }
            Ok(found)
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Input {
        message: message.clone(),
        emits,
        refuses,
        fact,
        conflict: conflict_mode(declared),
        root: None,
    })
}

/// The fields of `message` marked `(root)` (`ext`, where the set has it).
fn marked_roots(
    ext: Option<&ExtensionDescriptor>,
    message: &MessageDescriptor,
) -> Vec<FieldDescriptor> {
    let Some(ext) = ext else {
        return Vec::new();
    };
    message
        .fields()
        .filter(|field| {
            let options = field.options();
            options.has_extension(ext)
                && matches!(options.get_extension(ext).as_ref(), Value::Bool(true))
        })
        .collect()
}

/// The `(root)` field of the input `message`, and its kind: a singular
/// `string` (a natural key) or `io.angzarr.v1.UUID` (the root itself),
/// outside any oneof; refused otherwise, and when two fields are marked
/// (decision 14.150).
fn root_field(
    ext: Option<&ExtensionDescriptor>,
    message: &MessageDescriptor,
) -> Result<Option<Root>, MarkupError> {
    let marked = marked_roots(ext, message);
    let field = match marked.as_slice() {
        [] => return Ok(None),
        [one] => one.clone(),
        [first, second, ..] => {
            return Err(MarkupError::TwoRootFields {
                message: message.full_name().to_string(),
                field: first.name().to_string(),
                other: second.name().to_string(),
            });
        }
    };
    let unrootable = || MarkupError::RootFieldType {
        message: message.full_name().to_string(),
        field: field.name().to_string(),
    };
    if field.is_list() || field.is_map() || field.containing_oneof().is_some() {
        return Err(unrootable());
    }
    let kind = match field.kind() {
        Kind::String => RootKind::NaturalKey,
        Kind::Message(m) if m.full_name() == UUID => RootKind::Uuid,
        _ => return Err(unrootable()),
    };
    Ok(Some(Root { field, kind }))
}

/// The conflict mode a `(command)` names; STRICT (unspecified) where it
/// names none, or for a `(fact)`, which has no such field.
fn conflict_mode(declared: &DynamicMessage) -> ConflictMode {
    let Some(field) =
        prost_reflect::ReflectMessage::descriptor(declared).get_field_by_name("conflict")
    else {
        return ConflictMode::Unspecified;
    };
    declared
        .get_field(&field)
        .as_enum_number()
        .and_then(|n| ConflictMode::try_from(n).ok())
        .unwrap_or(ConflictMode::Unspecified)
}

/// The messages and enums reachable from a component's roots.
#[derive(Default)]
struct Reach {
    seen: BTreeSet<String>,
    messages: Vec<MessageDescriptor>,
    enums: Vec<EnumDescriptor>,
}

impl Reach {
    fn message(&mut self, message: &MessageDescriptor) -> Result<(), ProtoError> {
        if !self.seen.insert(message.full_name().to_string()) {
            return Ok(());
        }
        self.messages.push(message.clone());
        for field in message.fields() {
            let kind = match field.kind() {
                Kind::Message(entry) if entry.is_map_entry() => {
                    entry.map_entry_value_field().kind()
                }
                kind => kind,
            };
            match kind {
                Kind::Message(m) if mapped_as_is(&m) => {}
                Kind::Message(m) if m.package_name() == WELL_KNOWN => {
                    return Err(ProtoError::WellKnownType {
                        message: message.full_name().to_string(),
                        field: field.name().to_string(),
                        type_name: m.full_name().to_string(),
                    });
                }
                Kind::Message(m) => self.message(&m)?,
                Kind::Enum(e) => self.enumeration(&e)?,
                _ => {}
            }
        }
        Ok(())
    }

    fn enumeration(&mut self, e: &EnumDescriptor) -> Result<(), ProtoError> {
        if !self.seen.insert(e.full_name().to_string()) {
            return Ok(());
        }
        if let Some(zero) = e.values().find(|v| v.number() == 0)
            && !zero.name().ends_with("_UNSPECIFIED")
        {
            return Err(ProtoError::EnumZero {
                enum_name: e.full_name().to_string(),
                value: zero.name().to_string(),
            });
        }
        self.enums.push(e.clone());
        Ok(())
    }
}

fn string_field(message: &DynamicMessage, name: &str) -> String {
    match message.get_field_by_name(name).as_deref() {
        Some(Value::String(s)) => s.clone(),
        _ => String::new(),
    }
}

/// A bool field's value: false when unset or not a bool.
fn bool_field(message: &DynamicMessage, name: &str) -> bool {
    matches!(
        message.get_field_by_name(name).as_deref(),
        Some(Value::Bool(true))
    )
}

/// The `per_call` of `declaration`, one event when it is unset or of a kind
/// that declares none.
fn call_shape(declaration: &DynamicMessage) -> CallShape {
    match declaration.get_field_by_name("per_call").as_deref() {
        Some(Value::EnumNumber(n)) if *n == CallShape::Book as i32 => CallShape::Book,
        _ => CallShape::Event,
    }
}

/// A repeated string field's values.
fn strings_field(message: &DynamicMessage, name: &str) -> Vec<String> {
    list_field(message, name)
        .into_iter()
        .filter_map(|v| match v {
            Value::String(s) => Some(s),
            _ => None,
        })
        .collect()
}

fn list_field(message: &DynamicMessage, name: &str) -> Vec<Value> {
    match message.get_field_by_name(name).as_deref() {
        Some(Value::List(values)) => values.clone(),
        _ => Vec::new(),
    }
}
