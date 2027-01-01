//! What the descriptor set declares, as the emitters need it: components,
//! their inputs (commands and facts) and events, and every message and enum
//! they reach. Every refusal of the protos happens here, so an emitter only
//! writes; the scaffold's own checks (the user's markup) are the scaffold's.

use std::collections::{BTreeMap, BTreeSet};

use prost_reflect::{
    DescriptorPool, DynamicMessage, EnumDescriptor, FieldDescriptor, Kind, MessageDescriptor, Value,
};

mod declared;
mod resolve;

use angzarr_proto::v1::ConflictMode;
use declared::Markup;

use crate::error::{CodegenError, ProtoError, UseError};

/// A delete, which a policy or a reactor may name in its Sends
/// (component-options.md section 10).
pub(crate) const DELETE_STREAM: &str = "io.angzarr.v1.DeleteStreamRequest";
/// What is left of a deleted stream, and the last event of an ended one: the
/// meta-event list (event-receivers.md section 2.2), which every event handler
/// is handed, named or not. Each with the method that answers it.
pub(crate) const ENDS: [(&str, &str); 2] = [
    ("io.angzarr.v1.StreamDeleted", "stream_deleted"),
    ("io.angzarr.v1.StreamEnded", "stream_ended"),
];
/// The package of the scheduler, which has the alarms of an application: the one
/// aggregate that a crate's policies send to without its crate, for the application takes
/// it whole (angzarr-scheduler).
const SCHEDULER: &str = "io.angzarr.scheduler.v1";
/// The well-known types the domain layer maps: held as jiff's `Timestamp` and
/// `SignedDuration`, and prost's own on the wire.
pub(crate) const TIMESTAMP: &str = "google.protobuf.Timestamp";
pub(crate) const DURATION: &str = "google.protobuf.Duration";
/// angzarr's `UUID`, angzarr-proto's own type on both sides.
pub(crate) const UUID: &str = "io.angzarr.v1.UUID";
/// angzarr's `Cover`, a stream's address, angzarr-proto's own type on both
/// sides: what a component addressing another stream holds (the spec's
/// scheduler's `ArmAlarm.target`).
pub(crate) const COVER: &str = "io.angzarr.v1.Cover";
/// angzarr's `Sequence`, an event's place in its stream, held as `Cover` is:
/// what a component that names another's event holds.
pub(crate) const SEQUENCE: &str = "io.angzarr.v1.Sequence";
const WELL_KNOWN: &str = "google.protobuf";
/// What holds any message, one with a list or a map among them.
pub(crate) const ANY: &str = "google.protobuf.Any";

/// A component's kind.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ComponentKind {
    Aggregate,
    Policy,
    Projector,
    Reactor,
    Ingester,
}

impl ComponentKind {
    /// Its `ComponentKind` name, a `component_kind` arg's value
    /// (`COMPONENT_KIND_AGGREGATE`).
    pub(crate) fn component_kind(self) -> &'static str {
        use angzarr_proto::v1::ComponentKind as Proto;
        match self {
            ComponentKind::Aggregate => Proto::Aggregate,
            ComponentKind::Policy => Proto::Policy,
            ComponentKind::Projector => Proto::Projector,
            ComponentKind::Reactor => Proto::Reactor,
            ComponentKind::Ingester => Proto::Ingester,
        }
        .as_str_name()
    }

    /// The kind a `ComponentOptions` declares, by the arm of its `kind`
    /// oneof that is set, with that arm's declaration (decision 14.78);
    /// `None` when no arm is.
    fn declared(options: &DynamicMessage) -> Option<(ComponentKind, DynamicMessage)> {
        const ARMS: [(&str, ComponentKind); 5] = [
            ("aggregate", ComponentKind::Aggregate),
            ("policy", ComponentKind::Policy),
            ("projector", ComponentKind::Projector),
            ("reactor", ComponentKind::Reactor),
            ("ingester", ComponentKind::Ingester),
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
            ComponentKind::Projector => NameKind::Projector,
            ComponentKind::Reactor => NameKind::Reactor,
            ComponentKind::Ingester => NameKind::Ingester,
        }
    }
}

/// One input of an aggregate: a command (`(command)`), or a fact (`(fact)`,
/// decision 14.91).
#[derive(Clone)]
pub(crate) struct Input {
    pub message: MessageDescriptor,
    /// The events it may record (its Emits; decision 14.146), empty meaning
    /// none; for a fact of another package, those its aggregate declares for it
    /// (component-options.md section 7).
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
    /// The numbers of a fact's `(id_part)` fields, ascending.
    pub id_parts: Vec<u32>,
}

/// An input's `(root)` field and how it names the stream.
#[derive(Clone)]
pub(crate) struct Root {
    pub field: FieldDescriptor,
    pub kind: RootKind,
}

/// How a `(root)` field names its stream, by its type.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum RootKind {
    /// A `string`: a natural key, whose root is derived.
    NaturalKey,
    /// An `io.angzarr.v1.UUID`: the root itself.
    Uuid,
}

/// One component: its marker and what it handles.
pub(crate) struct Component {
    /// The message its declaration is on, whose package holds its commands
    /// and refusals.
    pub marker: MessageDescriptor,
    /// What an aggregate's Keeps names: the message its events fold into and
    /// that it is snapshotted as (decision 14.170), of any package. `None` for
    /// one that declares none, and for every other kind.
    pub state: Option<MessageDescriptor>,
    pub kind: ComponentKind,
    /// What the generated names stand on: its interface (the domain layer's
    /// trait) and its adapter are named so. Its marker's name.
    pub name: String,
    /// Its one required name in an application
    /// (`ComponentOptions.component_name`, decision 14.87).
    pub component_name: String,
    /// The stream aggregate it owns (an aggregate's).
    pub aggregate: String,
    /// Whether a reactor declares every effect idempotent
    /// (`ReactorDecl.idempotent`).
    pub idempotent: bool,
    /// An aggregate's commands and facts, in the order its Takes names them;
    /// any other kind takes none.
    pub inputs: Vec<Input>,
    /// An aggregate's events, each once: those its commands and facts emit.
    /// Or the events a handler follows, those of the meta-event list left out.
    pub events: Vec<MessageDescriptor>,
    /// An event handler's source aggregates, each once, in the order of the
    /// events it follows: worked out from the events (decision 14.78). Empty
    /// for an aggregate, which subscribes to nothing.
    pub sources: Vec<String>,
    /// The events a handler follows that nothing in the set emits, their
    /// aggregate generated elsewhere.
    pub elsewhere: Vec<MessageDescriptor>,
    /// What its Sends names, by full name, in order (decision 14.126).
    pub sends: Vec<String>,
    /// Those of its `sends` that any aggregate may take: facts whose sender
    /// names the aggregate as well as the root.
    pub shared: Vec<MessageDescriptor>,
    /// Those of its `sends` that the scheduler takes, by full name.
    pub alarms: Vec<String>,
    /// The events each of an aggregate's events commutes with, by the event's
    /// full name, each pair on both (decision 14.122); an event of none is
    /// absent.
    pub commutes: BTreeMap<String, Vec<String>>,
}

impl Component {
    /// Whether `input`, one it takes, is declared in its own package: every
    /// one but a fact that names no events may be. Its layer declares it, and
    /// a sender that names no aggregate reaches this one.
    pub fn at_home(&self, input: &Input) -> bool {
        input.message.package_name() == self.marker.package_name()
    }

    /// Whether `message` is a command or a fact it takes.
    pub fn takes(&self, message: &MessageDescriptor) -> bool {
        self.inputs.iter().any(|input| input.message == *message)
    }

    /// An aggregate's events that another package declares.
    pub fn events_elsewhere(&self) -> impl Iterator<Item = &MessageDescriptor> {
        let own = self.marker.package_name();
        let events = self.events.iter();
        events.filter(move |event| {
            self.kind == ComponentKind::Aggregate && event.package_name() != own
        })
    }

    /// Whether its Sends names a delete.
    pub fn deletes(&self) -> bool {
        self.sends.iter().any(|sent| sent == DELETE_STREAM)
    }

    /// Its first implementation's type, the user's, which its adapter
    /// defaults to: `Default<name>` (`DefaultWallet`).
    pub fn default_impl(&self) -> String {
        format!("Default{}", self.name)
    }

    /// Its field in the generated `Components`, which a program gives it by (`wallet`,
    /// `r#match`).
    pub fn field(&self) -> syn::Ident {
        crate::rust::ident(&crate::common::snake(&self.name))
    }

    /// The module of its first implementation, `default_<snake name>`
    /// (`default_wallet`, in `default_wallet.rs`).
    pub fn default_module(&self) -> String {
        format!("default_{}", crate::common::snake(&self.name))
    }

    /// Its interface's handlers, each by its method's name, with the message it
    /// takes: one per input of an aggregate and a fold (`apply_<event>`) per
    /// event, and the two that fold any of them; one per event a handler follows, and one for a delete and for an
    /// end, each beside its verdict's where a reactor has one. After them, with
    /// itself, what it has besides: the refusal callback of one that `components`
    /// may refuse, and the functions of a reactor's adapter that read the event
    /// ([`crate::kernel::reactor`]).
    fn handlers(&self, components: &[Component]) -> Vec<(String, String)> {
        let handled =
            |m: &MessageDescriptor| (crate::scaffold::method(m.name()), m.full_name().to_string());
        if self.kind == ComponentKind::Aggregate {
            let folds = self.events.iter().map(|m| {
                let fold = format!("apply_{}", crate::common::snake(m.name()));
                (fold, m.full_name().to_string())
            });
            let own = ["apply", "fold"];
            let own = own.map(|name| (name.to_string(), self.marker.full_name().to_string()));
            return (self.inputs.iter().map(|i| handled(&i.message)))
                .chain(folds)
                .chain(own)
                .collect();
        }
        if self.kind == ComponentKind::Ingester {
            return Vec::new();
        }
        let reactor = self.kind == ComponentKind::Reactor;
        let judged = reactor && !self.idempotent;
        let refused = crate::scaffold::refusal_choice(self, components).map(|_| "refused");
        let own = (refused.into_iter()).chain(reactor.then_some("on_event"));
        (self.events.iter().map(handled))
            .chain(ENDS.map(|(event, method)| (method.to_string(), event.to_string())))
            .chain(own.map(|name| (name.to_string(), self.marker.full_name().to_string())))
            .flat_map(|(act, message)| {
                let verdict = judged.then(|| (crate::scaffold::verdict_of(&act), message.clone()));
                verdict.into_iter().chain([(act, message)])
            })
            .collect()
    }

    /// Whether it sends: a policy, a reactor or an ingester, which a wiring crate
    /// generates, for they may follow and send to aggregates of several crates
    /// (decision 14.153, [`crate::policies`]).
    pub fn is_wired(&self) -> bool {
        use ComponentKind::{Ingester, Policy, Reactor};
        matches!(self.kind, Policy | Reactor | Ingester)
    }

    /// A component an application of `components` runs: one that sends each of
    /// whose events an aggregate of them emits, and each of whose `sends` an
    /// aggregate of them takes, or the scheduler, but for a delete and a fact that any
    /// may take (its adapter names each source), and any other.
    pub fn is_connected(&self, components: &[Component]) -> bool {
        let owned = |aggregate: &String| owner(components, aggregate).is_some();
        if !self.is_wired() {
            return true;
        }
        let elsewhere = (crate::common::sent(self, components))
            .filter(|(_, input)| self.sets_alarm(input))
            .count();
        let sent = crate::common::sent(self, components).count();
        let unaddressed = self.shared.len() + usize::from(self.deletes());
        self.elsewhere.is_empty()
            && self.sources.iter().all(owned)
            && sent - elsewhere + self.alarms.len() + unaddressed == self.sends.len()
    }

    /// Whether `input` is one that it sends to the scheduler.
    pub fn sets_alarm(&self, input: &Input) -> bool {
        (self.alarms.iter()).any(|alarm| alarm == input.message.full_name())
    }
}

/// `components`, those that a crate declares, and after them the scheduler where another
/// has it: all that one of them may send to.
pub(crate) fn reach(
    mut components: Vec<Component>,
    descriptor_set: &[u8],
    files: &[&str],
) -> Result<Vec<Component>, CodegenError> {
    let scheduler =
        |c: &Component| c.kind == ComponentKind::Aggregate && c.marker.package_name() == SCHEDULER;
    if !components.iter().any(scheduler) {
        components.extend(
            pool_components(descriptor_set, files)?
                .into_iter()
                .filter(scheduler),
        );
    }
    Ok(components)
}

/// The aggregate of `components` owning `aggregate`.
pub(crate) fn owner<'a>(components: &'a [Component], aggregate: &str) -> Option<&'a Component> {
    components
        .iter()
        .find(|c| c.kind == ComponentKind::Aggregate && c.aggregate == aggregate)
}

/// Everything generated into one package.
#[derive(Default)]
pub(crate) struct Package {
    pub components: Vec<Component>,
    /// Domain types, in the order they were reached.
    pub messages: Vec<MessageDescriptor>,
    pub enums: Vec<EnumDescriptor>,
    /// Each component's interface the package's layer declares, with what it is
    /// over, as source, after the component's marker.
    pub interfaces: Vec<(String, String)>,
    /// The states (decision 14.170) and the events this package declares of
    /// aggregates marked in another: domain types of this layer, which their
    /// aggregates' layers name at its path.
    pub kept_elsewhere: Vec<MessageDescriptor>,
    /// The facts this package declares that any aggregate may take
    /// (component-options.md section 7): domain types of this layer, which the
    /// layers of the aggregates that take them name at its path.
    pub shared_facts: Vec<MessageDescriptor>,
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
            .chain(
                self.taken_from_elsewhere()
                    .map(|m| (m.full_name().to_string(), crate::common::message_name(m))),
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
    /// The facts of other packages that this one's aggregates take
    /// ([`Component::at_home`]) and the events of other packages that they
    /// record, each once: its layer names them as its own.
    pub(crate) fn taken_from_elsewhere(&self) -> impl Iterator<Item = &MessageDescriptor> {
        let mut seen = BTreeSet::new();
        (self.components.iter())
            .flat_map(|c| {
                let taken = c.inputs.iter().filter(|input| !c.at_home(input));
                taken
                    .map(|input| &input.message)
                    .chain(c.events_elsewhere())
            })
            .filter(move |message| seen.insert(message.full_name().to_string()))
    }

    /// Each type of another package a message of this one holds, as the
    /// holding message's full name and the other package, in order; and each
    /// fact or event of another package its aggregates take or record.
    pub(crate) fn foreign(&self) -> Vec<(String, String)> {
        let mut foreign: Vec<(String, String)> = (self.taken_from_elsewhere())
            .map(|m| (m.full_name().to_string(), m.package_name().to_string()))
            .collect();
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

/// A message that angzarr or jiff has the domain layer's type of (`Timestamp`,
/// `Duration`, angzarr's `UUID`, `Cover` and `Sequence`): no domain type of its
/// own.
pub(crate) fn mapped_as_is(m: &MessageDescriptor) -> bool {
    [TIMESTAMP, DURATION, UUID, COVER, SEQUENCE].contains(&m.full_name())
}

/// The first name of `names` (each what takes it and the name) taken
/// twice, refused, naming both.
pub(crate) fn refuse_taken(names: &[(String, String)]) -> Result<(), ProtoError> {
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

/// The markup domain layer's packages by name: every type the state, inputs,
/// events and refusals of each aggregate, the facts of `files` that any
/// aggregate may take, reach, and the events each projector or reactor follows
/// but those of another package that an aggregate of the descriptor set emits, each in
/// its own package's layer (a package of types alone has one). A policy holds
/// no domain type, a projector or a reactor none of another package's events an aggregate
/// emits, and an aggregate none of another package's fact it takes: those are
/// generated with the files that declare them, here or, for a reference, in
/// their own generation. A projector's or a reactor's event of its own package is its
/// layer's, as that package's one layer holds every type of it. A package that
/// declares no component has every type that `files` declare of it, since who
/// uses them may be generated elsewhere, and reads them there.
pub(crate) fn build_markup(
    descriptor_set: &[u8],
    files: &[&str],
) -> Result<BTreeMap<String, Package>, CodegenError> {
    let components = components(descriptor_set, files)?;
    let generated: Vec<bool> = (components.iter())
        .map(|c| c.kind != ComponentKind::Policy && c.is_connected(&components))
        .collect();
    let components = (components.into_iter().zip(generated))
        .filter_map(|(component, generated)| generated.then_some(component))
        .collect();
    let pool = pool_components(descriptor_set, files)?;
    let emitted = |event: &MessageDescriptor| {
        (pool.iter()).any(|owner| {
            owner.kind == ComponentKind::Aggregate
                && (owner.events.iter()).any(|e| e.full_name() == event.full_name())
        })
    };
    let mut packages = packages(components, |c| {
        let own = c.marker.package_name();
        let aggregate = c.kind == ComponentKind::Aggregate;
        let events = (c.events.iter())
            .filter(|e| aggregate || e.package_name() == own || !emitted(e))
            .cloned();
        (c.state.iter().cloned())
            .chain(
                (c.inputs.iter().filter(|input| c.at_home(input)))
                    .flat_map(|i| std::iter::once(&i.message).chain(&i.refuses))
                    .cloned()
                    .chain(events),
            )
            .collect()
    })?;
    for fact in shared_facts(descriptor_set, files)? {
        let mut reach = Reach::default();
        reach.message(&fact)?;
        hold(&mut packages, reach);
        (packages.entry(fact.package_name().to_string()).or_default())
            .shared_facts
            .push(fact);
    }
    for (package, declared) in types_alone(&pool, descriptor_set, files)? {
        hold(&mut packages, declared.clone());
        let kept = &mut packages.entry(package.clone()).or_default().kept_elsewhere;
        // One of another package that these hold is that package's.
        let own = |message: &MessageDescriptor| message.package_name() == package;
        for message in declared.messages.into_iter().filter(own) {
            add(kept, message);
        }
    }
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

/// The facts `files` declare that any aggregate may take.
fn shared_facts(
    descriptor_set: &[u8],
    files: &[&str],
) -> Result<Vec<MessageDescriptor>, CodegenError> {
    let pool = decode(descriptor_set)?;
    let messages: Vec<MessageDescriptor> = pool
        .files()
        .flat_map(|f| f.messages().collect::<Vec<_>>())
        .collect();
    let Some(markup) = Markup::of(&pool) else {
        return Ok(Vec::new());
    };
    let declarations = resolve::read(&markup, &messages, files)?;
    Ok((messages.iter())
        .filter(|m| files.contains(&m.parent_file().name()))
        .filter(|m| declarations.any_may_take(m))
        .cloned()
        .collect())
}

/// The numbers of the fields that the resolved `message` marks as the parts of
/// its id: none unless it is a fact that does.
pub(crate) fn id_parts(message: &MessageDescriptor) -> Vec<u32> {
    let markup = Markup::of(message.parent_pool());
    let parts = markup.and_then(|markup| markup.id_parts(message).ok());
    parts.unwrap_or_default()
}

/// What `files` declare of each package with none of `components`, those of the
/// whole descriptor set: every message and enum, and what they reach.
fn types_alone(
    components: &[Component],
    descriptor_set: &[u8],
    files: &[&str],
) -> Result<BTreeMap<String, Reach>, CodegenError> {
    let pool = decode(descriptor_set)?;
    let mut declared: BTreeMap<String, Reach> = BTreeMap::new();
    for file in files.iter().filter_map(|file| pool.get_file_by_name(file)) {
        let package = file.package_name();
        if (components.iter()).any(|c| c.marker.package_name() == package) {
            continue;
        }
        let reach = declared.entry(package.to_string()).or_default();
        for message in file.messages() {
            reach.message(&message)?;
        }
        for e in file.enums() {
            reach.enumeration(&e)?;
        }
    }
    Ok(declared)
}

/// Every marked-up component of every file in the descriptor set, so a
/// scaffold finds the owners of a policy's aggregates declared outside the
/// `files` it scaffolds.
pub(crate) fn pool_components(
    descriptor_set: &[u8],
    files: &[&str],
) -> Result<Vec<Component>, CodegenError> {
    declare(descriptor_set, files, true)
}

/// `message` added to `held`, unless one of its name is there: the descriptors of one
/// message read from the set twice are not equal.
fn add(held: &mut Vec<MessageDescriptor>, message: MessageDescriptor) {
    if !held.iter().any(|m| m.full_name() == message.full_name()) {
        held.push(message);
    }
}

/// Every type `reach` found, held by its own package's layer.
fn hold(packages: &mut BTreeMap<String, Package>, reach: Reach) {
    for message in reach.messages {
        let package = packages
            .entry(message.package_name().to_string())
            .or_default();
        add(&mut package.messages, message);
    }
    for e in reach.enums {
        let package = packages.entry(e.package_name().to_string()).or_default();
        if !package
            .enums
            .iter()
            .any(|held| held.full_name() == e.full_name())
        {
            package.enums.push(e);
        }
    }
}

/// `components` grouped by their marker's package, with every type `roots`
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
        hold(&mut packages, reach);
        let state = (component.state.iter())
            .filter(|state| state.package_name() != component.marker.package_name());
        for kept in state.chain(component.events_elsewhere()) {
            let package = packages.entry(kept.package_name().to_string());
            let others = &mut package.or_default().kept_elsewhere;
            if !others.contains(kept) {
                others.push(kept.clone());
            }
        }
        packages
            .entry(component.marker.package_name().to_string())
            .or_default()
            .components
            .push(component);
    }
    Ok(packages)
}

/// Every component declared in `files`, in declaration order, refusing a
/// declaration the resolver refuses.
pub(crate) fn components(
    descriptor_set: &[u8],
    files: &[&str],
) -> Result<Vec<Component>, CodegenError> {
    let components = declare(descriptor_set, files, false)?;
    one_handler_of_each_name(&components)?;
    Ok(components)
}

/// `components` each with a handler of each name: two messages one of
/// them takes, of one short name in two packages (`Created`), would name
/// two methods of its interface alike, in Rust and in Python. Refused,
/// naming the first two; nothing is renamed silently. The components of
/// the files generated are judged, never another crate's of the set.
fn one_handler_of_each_name(components: &[Component]) -> Result<(), ProtoError> {
    for component in components {
        let names: Vec<(String, String)> = (component.handlers(components).into_iter())
            .map(|(name, message)| (message, name))
            .collect();
        refuse_taken(&names)?;
    }
    Ok(())
}

/// The components declared in `files`, a file that is named twice being one; of the `whole`
/// set, those of every other file too.
fn declare(
    descriptor_set: &[u8],
    files: &[&str],
    whole: bool,
) -> Result<Vec<Component>, CodegenError> {
    let pool = decode(descriptor_set)?;
    let mut generated: Vec<MessageDescriptor> = Vec::new();
    for file in files {
        let found = pool
            .get_file_by_name(file)
            .ok_or_else(|| UseError::FileNotInSet {
                file: file.to_string(),
            })?;
        if !(generated.iter()).any(|message| message.parent_file() == found) {
            generated.extend(found.messages());
        }
    }
    // What a declaration names is wherever the set declares it: the files'
    // messages first, then every other file's.
    let mut messages = generated.clone();
    for file in pool.files() {
        for message in file.messages() {
            if !messages.contains(&message) {
                messages.push(message);
            }
        }
    }
    // A set that never imported options.proto declares no component.
    let Some(markup) = Markup::of(&pool) else {
        return Ok(Vec::new());
    };
    let declarations = resolve::read(&markup, &messages, files)?;
    resolve::field_marks(&markup, &generated)?;
    Ok(declarations.components((!whole).then_some(files))?)
}

/// The messages and enums reachable from a component's roots.
#[derive(Clone, Default)]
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
