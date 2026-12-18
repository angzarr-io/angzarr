//! What is registered, by name: angzarr-embedded's mirror of the
//! `ComponentDescriptor`s angzarr's coordinator holds, and of the
//! configuration it reads. Read-only to everything but the [`Registry`]
//! that fills it ([`Registry::catalog`]).
//!
//! The pipeline's business-blind steps ([`check`](super::check), the
//! coordinator's) look an aggregate up here by `cover.aggregate` and see only
//! what angzarr's coordinator sees: the state's `StateDescriptor` (its
//! type's name), the rules version, a process manager's starting types,
//! and what its payloads are upcast through. A policy and a projector are
//! listed by their descriptors too: their names and the aggregates they read.
//! Every entry is made from a `ComponentDescriptor`, generated for a Rust
//! component (from its markup or its `Aggregate`) or answered by a child to
//! `Describe`, and is held to the same rules either way; the handlers
//! behind them are the [`Registry`]'s.
//!
//! [`Registry`]: super::Registry
//! [`Registry::catalog`]: super::Registry::catalog

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use angzarr_proto::v1::EventPage;
use angzarr_proto::Any;

use angzarr_proto::v1::{
    component_descriptor, CommandDescriptor, ComponentDescriptor, ComponentKind, ConflictMode,
    EventDescriptor, FactDescriptor, PolicyDescriptor, ProjectorDescriptor, ReactorDescriptor,
    RootField, Snapshot, StateDescriptor,
};

use super::error::UpcastError;
use super::misconfigured::{kind_of, validate_descriptor, Misconfigured};
use super::payload::type_name;
use super::upcast::{UpcastPort, Upcaster};
use super::upcast_rules::{self, Held, Routes, UpcasterDescription, UpcasterReadiness};

/// What an aggregate's descriptor tells the kernel: replaced whole, under
/// its lock, when the aggregate is described again ([`Description::replace`]).
struct Described {
    /// The component's name in its application (`ComponentDescriptor.name`):
    /// what a check of its answers names it by.
    name: String,
    /// The state's descriptor, if it declares one: none is never
    /// snapshotted (decision 14.170).
    state: Option<StateDescriptor>,
    /// The registered rules version.
    rules_version: String,
    /// A process manager's starting event types, by full name, as its
    /// descriptor lists them (`ComponentDescriptor.starting_types`): what
    /// marks the listing a process manager's. `None` for an aggregate.
    starting: Option<BTreeSet<String>>,
    /// An aggregate's commands, by full name, as its descriptor lists
    /// them: each one's conflict mode and the refusals it declares.
    commands: BTreeMap<String, CommandDescriptor>,
    /// An aggregate's facts, by full name, as its descriptor lists them:
    /// each one's emits.
    facts: BTreeMap<String, FactDescriptor>,
    /// A process manager's own events, by full name (its descriptor's
    /// `events`, the events it folds): all it may record on its own
    /// stream. `None` for an aggregate, whose inputs each declare theirs.
    events: Option<BTreeSet<String>>,
    /// An aggregate's pairs of event types declared commuting, by full
    /// name, each pair both ways: a pair commutes when either event's
    /// `commutes_with` names the other (pipeline.md §5).
    commuting: BTreeSet<(String, String)>,
    /// Its current types, by full name, as its descriptor lists them: an
    /// aggregate's events, commands and facts; a process manager's own
    /// events. What an upcaster's chain must end in (decision 14.155).
    current: BTreeSet<String>,
}

/// One aggregate handled here.
struct Listed {
    /// What its descriptor says and what is held of its upcaster, shared
    /// with the handles its coordinator replaces them through.
    shared: ListedShared,
    /// What its payloads are upcast through (decision 14.39): an in-process
    /// [`Upcaster`], or a sidecar. `None`: nothing is upcast.
    upcast: Option<Arc<dyn UpcastPort>>,
}

impl Listed {
    /// What its descriptor says, read under its lock: never held across an
    /// await.
    fn described(&self) -> RwLockReadGuard<'_, Described> {
        self.shared.described()
    }
}

/// What an aggregate's descriptor says, and what is held of its upcaster's
/// description (decision 14.155), each under its own lock, always taken in
/// that order. Cloning it is cheap.
#[derive(Clone)]
pub(crate) struct ListedShared {
    described: Arc<RwLock<Described>>,
    held: upcast_rules::Shared,
}

impl ListedShared {
    fn described(&self) -> RwLockReadGuard<'_, Described> {
        self.described
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Hold `descriptor` as the aggregate's sidecar's description, checked
    /// against the component as registered; the refusal answered.
    pub(crate) fn redescribe_sidecar(
        &self,
        aggregate: &str,
        descriptor: ComponentDescriptor,
    ) -> Result<(), Misconfigured> {
        let described = self.described();
        let mut held = upcast_rules::write(&self.held);
        let Some(Held::Sidecar(sidecar)) = held.as_mut() else {
            return Ok(());
        };
        sidecar.descriptor = Some(descriptor);
        let held = held.as_mut().map(|held| {
            held.recheck(aggregate, &described.component());
            held.readiness()
        });
        match held {
            Some(UpcasterReadiness::Refused(refusal)) => Err(refusal),
            _ => Ok(()),
        }
    }

    /// Forget the sidecar's description: it is described again before it
    /// is asked to upcast anything.
    pub(crate) fn withdraw_sidecar(&self) {
        if let Some(Held::Sidecar(sidecar)) = upcast_rules::write(&self.held).as_mut() {
            sidecar.descriptor = None;
            sidecar.routes = None;
            sidecar.refusal = None;
        }
    }

    /// Its upcaster's readiness: [`UpcasterReadiness::Ready`] with none.
    pub(crate) fn upcaster_readiness(&self) -> UpcasterReadiness {
        (upcast_rules::read(&self.held).as_ref()).map_or(UpcasterReadiness::Ready, Held::readiness)
    }

    /// The rules `aggregate`'s payloads are routed by; `None` with no
    /// upcaster.
    fn routes(&self, aggregate: &str) -> Result<Option<Arc<Routes>>, UpcastError> {
        (upcast_rules::read(&self.held).as_ref())
            .map(|held| held.routes(aggregate))
            .transpose()
    }
}

impl Described {
    /// It, as a sidecar's description is checked against it.
    fn component(&self) -> upcast_rules::Component<'_> {
        upcast_rules::Component {
            name: &self.name,
            current: &self.current,
        }
    }
}

/// An aggregate listed by its descriptor: what its coordinator holds to
/// describe it again. A business process that reconnects is described
/// again (component.proto, Registration; C-0563), and
/// [`Description::replace`] lists its new descriptor whole, at once,
/// before anything more is delivered to it.
#[derive(Clone)]
pub struct Description {
    aggregate: String,
    kind: ComponentKind,
    shared: ListedShared,
    /// What the registered ingesters send: a new descriptor taking one of
    /// it is refused.
    ingesters: IngesterSends,
}

impl fmt::Debug for Description {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Description")
            .field("aggregate", &self.aggregate)
            .finish_non_exhaustive()
    }
}

impl Description {
    /// List `descriptor` as the aggregate's in place of the one it was
    /// registered by: its state, its rules version and a process manager's
    /// starting types, all at once. Refused, the old
    /// one kept, as registering an aggregate refuses a descriptor, and, with
    /// an in-process upcaster, for the first problem decision 14.155 finds
    /// in its rules against the new current types, as
    /// registering that upcaster against it would be. Listed, its upcaster
    /// sidecar's description is checked again against it (decision 14.155,
    /// C-1118): a sidecar whose chain no longer ends in its current types
    /// counts as unreachable, its refusal logged and its readiness
    /// ([`Catalog::upcaster_readiness`]) the refusal. Refused too for a
    /// command it takes that an ingester registered beside it sends
    /// ([`Misconfigured::IngesterSendsCommand`], C-1301), as registering
    /// the aggregate would be.
    pub fn replace(&self, descriptor: ComponentDescriptor) -> Result<(), Misconfigured> {
        let described = described(&self.aggregate, self.kind, descriptor)?;
        // Held until the new one is listed: an ingester registered
        // meanwhile is checked against it.
        let sending = self.ingesters.read();
        sent_and_taken(&sending, |sent| described.commands.contains_key(sent))?;
        let mut listed = self
            .shared
            .described
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut held = upcast_rules::write(&self.shared.held);
        if let Some(Held::InProcess(routes)) = held.as_ref() {
            if let Some(refusal) = routes.refusal(&described.component()) {
                return Err(refusal);
            }
        }
        *listed = described;
        if let Some(held) = held.as_mut() {
            held.recheck(&self.aggregate, &listed.component());
        }
        Ok(())
    }
}

/// What `descriptor` says of `aggregate`, a handler of `kind`, refused as
/// [`validate_descriptor`] refuses it, and when it describes another kind
/// or another aggregate than the one it lists again.
fn described(
    aggregate: &str,
    kind: ComponentKind,
    descriptor: ComponentDescriptor,
) -> Result<Described, Misconfigured> {
    validate_descriptor(&descriptor)?;
    use component_descriptor::Kind;
    let mut commands = BTreeMap::new();
    let mut facts = BTreeMap::new();
    let mut commuting = BTreeSet::new();
    let mut events = None;
    let current: BTreeSet<String>;
    let (named, state, starting) = match descriptor.kind {
        Some(Kind::Aggregate(a)) if kind == ComponentKind::Aggregate => {
            current = (a.events.iter().map(|event| event.type_name.clone()))
                .chain(a.commands.iter().map(|command| command.type_name.clone()))
                .chain(a.facts.iter().map(|fact| fact.type_name.clone()))
                .collect();
            commands = (a.commands.into_iter())
                .map(|command| (command.type_name.clone(), command))
                .collect();
            facts = (a.facts.into_iter())
                .map(|fact| (fact.type_name.clone(), fact))
                .collect();
            commuting = commuting_pairs(&a.events);
            (a.aggregate, a.state, None)
        }
        Some(Kind::ProcessManager(pm)) if kind == ComponentKind::ProcessManager => {
            current = pm.events.iter().cloned().collect();
            events = Some(pm.events.into_iter().collect());
            (
                pm.aggregate,
                pm.state,
                // A listed type URL counts by the name it ends in.
                Some(
                    (pm.starting_types.iter())
                        .map(|t| type_name(t).to_string())
                        .collect(),
                ),
            )
        }
        _ => {
            return Err(Misconfigured::DescriptorNoKind {
                component: descriptor.name,
            })
        }
    };
    if named != aggregate {
        return Err(Misconfigured::DescriptorNotItsComponent {
            component: aggregate.to_string(),
            kind: kind.as_str_name().to_string(),
        });
    }
    Ok(Described {
        name: descriptor.name,
        // A state of no type is none.
        state: state.filter(|s| !s.type_name.is_empty()),
        rules_version: descriptor.rules_version,
        starting,
        commands,
        facts,
        events,
        commuting,
        current,
    })
}

/// Every pair of `events`' types declared commuting, both ways: a
/// declaration on either event of a pair is the pair's.
fn commuting_pairs(events: &[EventDescriptor]) -> BTreeSet<(String, String)> {
    let mut pairs = BTreeSet::new();
    for event in events {
        for other in &event.commutes_with {
            pairs.insert((event.type_name.clone(), other.clone()));
            pairs.insert((other.clone(), event.type_name.clone()));
        }
    }
    pairs
}

/// The aggregate an aggregate's descriptor (an aggregate's or a process
/// manager's) names; `None` for another kind.
pub(crate) fn aggregate_of(descriptor: &ComponentDescriptor) -> Option<&str> {
    use component_descriptor::Kind;
    match &descriptor.kind {
        Some(Kind::Aggregate(a)) => Some(&a.aggregate),
        Some(Kind::ProcessManager(pm)) => Some(&pm.aggregate),
        _ => None,
    }
}

/// types.proto's default snapshot compatibility rule: strip ONE leading
/// "v" or "V" from each version; if both then parse as SemVer 2.0.0, their
/// major and minor numbers are equal (patch, pre-release and build
/// metadata ignored); otherwise the versions, as recorded, are equal.
pub(crate) fn compatible(snapshot: &str, registered: &str) -> bool {
    let stripped = |v: &str| v.strip_prefix(['v', 'V']).unwrap_or(v).to_string();
    match (
        major_minor(&stripped(snapshot)),
        major_minor(&stripped(registered)),
    ) {
        (Some(a), Some(b)) => a == b,
        _ => snapshot == registered,
    }
}

/// `version`'s major and minor numbers, if it is a SemVer 2.0.0 version:
/// `MAJOR.MINOR.PATCH`, each a number with no leading zero, then an
/// optional `-` pre-release and an optional `+` build, each of
/// dot-separated non-empty `[0-9A-Za-z-]` identifiers (a numeric
/// pre-release identifier with no leading zero).
fn major_minor(version: &str) -> Option<(u64, u64)> {
    let (rest, build) = match version.split_once('+') {
        Some((rest, build)) => (rest, Some(build)),
        None => (version, None),
    };
    let (core, pre) = match rest.split_once('-') {
        Some((core, pre)) => (core, Some(pre)),
        None => (rest, None),
    };
    let identifier =
        |id: &str| !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-');
    let numeric = |n: &str| {
        !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) && (n == "0" || !n.starts_with('0'))
    };
    if let Some(build) = build {
        if !build.split('.').all(identifier) {
            return None;
        }
    }
    if let Some(pre) = pre {
        let valid =
            |id: &str| identifier(id) && (!id.bytes().all(|b| b.is_ascii_digit()) || numeric(id));
        if !pre.split('.').all(valid) {
            return None;
        }
    }
    let mut parts = core.split('.');
    let (major, minor, patch) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() || ![major, minor, patch].into_iter().all(numeric) {
        return None;
    }
    Some((major.parse().ok()?, minor.parse().ok()?))
}

/// Every component an application runs, by name, as its descriptor
/// describes it: its aggregates (handled here, or by a coordinator elsewhere),
/// its policies and its projectors.
#[derive(Default)]
pub struct Catalog {
    aggregates: BTreeMap<String, Listed>,
    /// The aggregates whose streams a coordinator elsewhere owns
    /// ([`Registry::remote`](super::Registry::remote)): never one of
    /// `aggregates`.
    remotes: BTreeSet<String>,
    /// The policies' descriptors, in registration order.
    policies: Vec<ComponentDescriptor>,
    /// The reactors' descriptors, in registration order (decision 14.173).
    reactors: Vec<ComponentDescriptor>,
    /// The projectors' descriptors, in registration order.
    projectors: Vec<ComponentDescriptor>,
    /// What the registered ingesters send.
    ingesters: IngesterSends,
}

/// What each registered ingester sends (C-1301), by its name, in
/// registration order: shared by the [`Catalog`] and every
/// [`Description`] it answers, so an aggregate taking a command one sends
/// is refused whichever comes first: the ingester, the aggregate, or the
/// aggregate described again. Its lock is taken before any aggregate's.
#[derive(Clone, Default)]
struct IngesterSends(Arc<RwLock<Vec<Sending>>>);

/// One ingester's name and the full names it sends.
type Sending = (String, Vec<String>);

impl IngesterSends {
    fn read(&self) -> RwLockReadGuard<'_, Vec<Sending>> {
        self.0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, Vec<Sending>> {
        self.0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Refused when one of `ingesters` sends a command `takes` says an
/// aggregate takes ([`Misconfigured::IngesterSendsCommand`], naming the
/// first such ingester and its command).
fn sent_and_taken(
    ingesters: &[Sending],
    takes: impl Fn(&str) -> bool,
) -> Result<(), Misconfigured> {
    for (ingester, sends) in ingesters {
        if let Some(command) = sends.iter().find(|sent| takes(sent)) {
            return Err(Misconfigured::IngesterSendsCommand {
                component: ingester.clone(),
                output_type: command.clone(),
            });
        }
    }
    Ok(())
}

/// An aggregate's upcaster, and the rules its payloads are routed by.
type Routed<'c> = (&'c dyn UpcastPort, Arc<Routes>);

impl Catalog {
    /// List the aggregate `descriptor` names by its descriptor, its current
    /// types the descriptor's and `current` (full names: a typed
    /// aggregate's Rust types'), its payloads upcast through the in-process
    /// `upcaster`, if any. Refused when the aggregate is taken (here or
    /// remote), as [`validate_descriptor`] refuses the descriptor, and for
    /// the first problem decision 14.155 finds in the upcaster's rules
    /// ([`Routes::refusal`]); refused, nothing is listed.
    pub(crate) fn list_aggregate(
        &mut self,
        descriptor: ComponentDescriptor,
        current: Vec<String>,
        upcaster: Option<Upcaster>,
    ) -> Result<Description, Misconfigured> {
        validate_descriptor(&descriptor)?;
        let kind = kind_of(&descriptor);
        let aggregate = aggregate_of(&descriptor)
            .ok_or_else(|| Misconfigured::DescriptorNoKind {
                component: descriptor.name.clone(),
            })?
            .to_string();
        self.free(&aggregate)?;
        let mut described = described(&aggregate, kind, descriptor)?;
        described.current.extend(current);
        let shared = ListedShared {
            described: Arc::new(RwLock::new(described)),
            held: upcast_rules::Shared::default(),
        };
        let mut listed = Listed {
            shared: shared.clone(),
            upcast: None,
        };
        if let Some(upcaster) = upcaster {
            in_process(&mut listed, upcaster)?;
        }
        self.aggregates.insert(aggregate.clone(), listed);
        Ok(Description {
            aggregate,
            kind,
            shared,
            ingesters: self.ingesters.clone(),
        })
    }

    /// Upcast `aggregate`'s payloads through `upcaster`, in process, routed
    /// by its rules as registered (decision 14.155); refused for an
    /// aggregate not listed here, and for the first problem 14.155 finds in
    /// the rules ([`Routes::refusal`]), the upcaster it had kept.
    pub(crate) fn upcast_with(
        &mut self,
        aggregate: &str,
        upcaster: Upcaster,
    ) -> Result<(), Misconfigured> {
        in_process(self.listed_mut(aggregate)?, upcaster)
    }

    /// Upcast `aggregate`'s payloads through `port`, its sidecar configured
    /// as `name`, which counts as unreachable until its coordinator hands
    /// in its description through the handle answered; refused for an
    /// aggregate not listed here.
    pub(crate) fn upcast_sidecar(
        &mut self,
        aggregate: &str,
        name: &str,
        port: Arc<dyn UpcastPort>,
    ) -> Result<UpcasterDescription, Misconfigured> {
        let listed = self.listed_mut(aggregate)?;
        listed.upcast = Some(port);
        *upcast_rules::write(&listed.shared.held) =
            Some(Held::Sidecar(Box::new(upcast_rules::Sidecar {
                name: name.to_string(),
                ..upcast_rules::Sidecar::default()
            })));
        Ok(UpcasterDescription {
            aggregate: aggregate.to_string(),
            listed: listed.shared.clone(),
        })
    }

    /// `aggregate`'s listing, to give it an upcaster; refused for an
    /// aggregate not listed here.
    fn listed_mut(&mut self, aggregate: &str) -> Result<&mut Listed, Misconfigured> {
        self.aggregates
            .get_mut(aggregate)
            .ok_or_else(|| Misconfigured::UpcasterUnknownAggregate {
                aggregate: aggregate.to_string(),
            })
    }

    /// List `aggregate` as a coordinator elsewhere's. Refused when the name is
    /// taken, and when a reader here reads its events: a policy or projector
    /// listed here, or `manager`, a process manager reading them (the
    /// registry holds its sources).
    pub(crate) fn list_remote(
        &mut self,
        aggregate: &str,
        manager: Option<&str>,
    ) -> Result<(), Misconfigured> {
        self.free(aggregate)?;
        let listed = (self.policies.iter())
            .chain(&self.reactors)
            .chain(&self.projectors)
            .find(|reader| reads(reader, aggregate))
            .map(|reader| reader.name.as_str());
        if let Some(reader) = listed.or(manager) {
            return Err(Misconfigured::RemoteSource {
                aggregate: aggregate.to_string(),
                component: reader.to_string(),
            });
        }
        self.remotes.insert(aggregate.to_string());
        Ok(())
    }

    /// List the policy `declared`, of the events of `sources`, at least
    /// one. Refused for no source, a name listed already and a remote
    /// source.
    pub(crate) fn list_policy(
        &mut self,
        sources: &[String],
        declared: crate::policy::Declared<'_>,
    ) -> Result<(), Misconfigured> {
        let name = declared.name;
        if sources.is_empty() {
            return Err(Misconfigured::NoInputAggregate {
                component: name.to_string(),
                kind: ComponentKind::Policy.as_str_name().to_string(),
            });
        }
        let read: Vec<&str> = sources.iter().map(String::as_str).collect();
        self.reader(name, &read, &self.policies)?;
        self.policies.push(ComponentDescriptor {
            name: name.to_string(),
            kind: Some(component_descriptor::Kind::Policy(PolicyDescriptor {
                input_aggregates: sources.to_vec(),
                output_aggregate: declared.output_aggregate.to_string(),
                sends: declared.sends.to_vec(),
            })),
            ..ComponentDescriptor::default()
        });
        Ok(())
    }

    /// List reactor `name` as `declared` (decision 14.173): of the events
    /// of its sources, at least one, sending its `sends`, each to the
    /// aggregate whose declaration takes its type, and whether it is
    /// declared idempotent. Refused for no source, a name listed already
    /// and a remote source.
    pub(crate) fn list_reactor(
        &mut self,
        name: &str,
        declared: &ReactorDescriptor,
    ) -> Result<(), Misconfigured> {
        let sources = &declared.input_aggregates;
        if sources.is_empty() {
            return Err(Misconfigured::NoInputAggregate {
                component: name.to_string(),
                kind: ComponentKind::Reactor.as_str_name().to_string(),
            });
        }
        let read: Vec<&str> = sources.iter().map(String::as_str).collect();
        self.reader(name, &read, &self.reactors)?;
        self.reactors.push(ComponentDescriptor {
            name: name.to_string(),
            kind: Some(component_descriptor::Kind::Reactor(declared.clone())),
            ..ComponentDescriptor::default()
        });
        Ok(())
    }

    /// List projector `name` as `declared`: of the events of its sources,
    /// at least one, whether it accepts resequenced events, and whether it
    /// keeps its own position (`keeps_position`, decision 14.172). Refused
    /// for no source, a name listed already and a remote source.
    pub(crate) fn list_projector(
        &mut self,
        name: &str,
        declared: &ProjectorDescriptor,
        keeps_position: bool,
    ) -> Result<(), Misconfigured> {
        let sources: Vec<&str> = (declared.input_aggregates.iter())
            .map(String::as_str)
            .collect();
        if sources.is_empty() {
            return Err(Misconfigured::NoInputAggregate {
                component: name.to_string(),
                kind: ComponentKind::Projector.as_str_name().to_string(),
            });
        }
        self.reader(name, &sources, &self.projectors)?;
        self.projectors.push(ComponentDescriptor {
            name: name.to_string(),
            kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
                keeps_position,
                ..declared.clone()
            })),
            ..ComponentDescriptor::default()
        });
        Ok(())
    }

    /// Refused when `listed` holds a reader (a policy, a projector) named
    /// `name`, or one of `sources` is remote.
    fn reader(
        &self,
        name: &str,
        sources: &[&str],
        listed: &[ComponentDescriptor],
    ) -> Result<(), Misconfigured> {
        if listed.iter().any(|reader| reader.name == name) {
            return Err(Misconfigured::ComponentRegistered {
                component: name.to_string(),
            });
        }
        if let Some(remote) = sources.iter().find(|s| self.remotes.contains(**s)) {
            return Err(Misconfigured::RemoteSource {
                aggregate: remote.to_string(),
                component: name.to_string(),
            });
        }
        Ok(())
    }

    /// Refused when an ingester listed here sends a command the aggregate
    /// `descriptor` declares it takes ([`Misconfigured::IngesterSendsCommand`],
    /// naming the ingester and the command): what an aggregate registered
    /// after the ingester is refused for.
    pub(crate) fn no_ingester_sends(
        &self,
        descriptor: &ComponentDescriptor,
    ) -> Result<(), Misconfigured> {
        let Some(component_descriptor::Kind::Aggregate(aggregate)) = &descriptor.kind else {
            return Ok(());
        };
        let takes = |sent: &str| (aggregate.commands.iter()).any(|c| c.type_name == sent);
        sent_and_taken(&self.ingesters.read(), takes)
    }

    /// List ingester `name` as sending `sends`; refused, nothing listed,
    /// when an aggregate listed here takes one of them as a command
    /// ([`Misconfigured::IngesterSendsCommand`], naming the ingester and
    /// the command): an ingester records facts only.
    pub(crate) fn list_ingester(&self, name: &str, sends: &[String]) -> Result<(), Misconfigured> {
        let mut sending = self.ingesters.write();
        let ingester = [(name.to_string(), sends.to_vec())];
        sent_and_taken(&ingester, |sent| self.takes_command(sent))?;
        sending.extend(ingester);
        Ok(())
    }

    /// Refused when `aggregate` is handled somewhere already: here or remote.
    fn free(&self, aggregate: &str) -> Result<(), Misconfigured> {
        match self.is_here(aggregate) || self.is_remote(aggregate) {
            true => Err(Misconfigured::AlreadyRegistered {
                aggregate: aggregate.to_string(),
            }),
            false => Ok(()),
        }
    }

    /// Whether `aggregate` is handled here.
    pub(crate) fn is_here(&self, aggregate: &str) -> bool {
        self.aggregates.contains_key(aggregate)
    }

    /// Whether `aggregate` is a coordinator elsewhere's.
    pub(crate) fn is_remote(&self, aggregate: &str) -> bool {
        self.remotes.contains(aggregate)
    }

    /// `aggregate`'s kind: a process manager's or an aggregate's, as
    /// listed here; `UNSPECIFIED` for an aggregate handled elsewhere (its
    /// descriptor is its coordinator's) or not registered.
    pub fn kind(&self, aggregate: &str) -> ComponentKind {
        match self.aggregates.get(aggregate) {
            Some(listed) if listed.described().starting.is_some() => ComponentKind::ProcessManager,
            Some(_) => ComponentKind::Aggregate,
            None => ComponentKind::Unspecified,
        }
    }

    /// `aggregate`'s state descriptor, if it is registered and declares
    /// one: what [`check`](super::check) reads capabilities from. `None`
    /// for one declaring none, which is never snapshotted (decision
    /// 14.170).
    pub fn state(&self, aggregate: &str) -> Option<StateDescriptor> {
        self.aggregates
            .get(aggregate)
            .and_then(|listed| listed.described().state.clone())
    }

    /// Whether `aggregate` is registered and declares its state, and so is
    /// snapshotted (decision 14.170): [`Catalog::state`] without the copy.
    pub(crate) fn snapshotted(&self, aggregate: &str) -> bool {
        (self.aggregates.get(aggregate)).is_some_and(|listed| listed.described().state.is_some())
    }

    /// `aggregate`'s registered rules version: what its events are stamped
    /// with.
    pub fn rules_version(&self, aggregate: &str) -> Option<String> {
        self.aggregates
            .get(aggregate)
            .map(|listed| listed.described().rules_version.clone())
    }

    /// The conflict mode `aggregate`'s descriptor declares for `command`, a
    /// full name (decision 14.122): STRICT for a command it does not list,
    /// and for an aggregate handled elsewhere.
    pub(crate) fn conflict(&self, aggregate: &str, command: &str) -> ConflictMode {
        self.aggregates
            .get(aggregate)
            .and_then(|listed| {
                let described = listed.described();
                described.commands.get(command).map(|c| c.conflict())
            })
            .unwrap_or(ConflictMode::Unspecified)
    }

    /// Whether `aggregate`'s descriptor declares `refusal` among `command`'s
    /// refusals, both full names (decision 14.124): a command it does not
    /// list declares none, so cannot refuse.
    pub(crate) fn declares_refusal(&self, aggregate: &str, command: &str, refusal: &str) -> bool {
        self.aggregates.get(aggregate).is_some_and(|listed| {
            let described = listed.described();
            (described.commands.get(command))
                .is_some_and(|c| c.refuses.iter().any(|r| r == refusal))
        })
    }

    /// The first of `events` (full names) that `aggregate`'s descriptor
    /// does not let `input` (a full name; a fact's when `fact`) record,
    /// with the component's name (decision 14.146): a process manager's
    /// own events bound every input of it; an aggregate's input is bound by
    /// its own emits, empty meaning none, and an input it does not list
    /// emits none. `None` when every event is declared.
    pub(crate) fn undeclared_event<'e>(
        &self,
        aggregate: &str,
        input: &str,
        fact: bool,
        events: impl IntoIterator<Item = &'e str>,
    ) -> Option<(String, String)> {
        let listed = self.aggregates.get(aggregate)?;
        let described = listed.described();
        let emits: &[String] = match (fact, &described.events) {
            (_, Some(own)) => {
                return (events.into_iter())
                    .find(|event| !own.contains(*event))
                    .map(|event| (described.name.clone(), event.to_string()));
            }
            (true, None) => described.facts.get(input).map_or(&[], |f| &f.emits),
            (false, None) => described.commands.get(input).map_or(&[], |c| &c.emits),
        };
        (events.into_iter())
            .find(|event| !emits.iter().any(|e| e == event))
            .map(|event| (described.name.clone(), event.to_string()))
    }

    /// Whether `aggregate`'s descriptor declares events `a` and `b`, full
    /// names, commuting (pipeline.md §5).
    pub(crate) fn commute(&self, aggregate: &str, a: &str, b: &str) -> bool {
        self.aggregates.get(aggregate).is_some_and(|listed| {
            let pair = (a.to_string(), b.to_string());
            listed.described().commuting.contains(&pair)
        })
    }

    /// The aggregate handled here whose descriptor declares `input`, a
    /// command's or a fact's full name, among its commands or its facts:
    /// the aggregate an output of that type is addressed to (policies.md
    /// §4). `None` when none does.
    pub(crate) fn taker(&self, input: &str) -> Option<String> {
        self.aggregates.iter().find_map(|(aggregate, listed)| {
            let described = listed.described();
            (described.commands.contains_key(input) || described.facts.contains_key(input))
                .then(|| aggregate.clone())
        })
    }

    /// Whether an aggregate handled here declares `input`, a full name,
    /// among its commands: what an ingester's sends may never name
    /// (decision 14.173).
    pub(crate) fn takes_command(&self, input: &str) -> bool {
        (self.aggregates.values()).any(|listed| listed.described().commands.contains_key(input))
    }

    /// The `(root)` field `aggregate`'s input type `input` (a full name)
    /// marks, as its descriptor lists it (decision 14.150): `None` when it
    /// marks none, or is no input the descriptor lists.
    pub(crate) fn root_field(&self, aggregate: &str, input: &str) -> Option<RootField> {
        let described = self.aggregates.get(aggregate)?.described();
        match described.commands.get(input) {
            Some(command) => command.root,
            None => described.facts.get(input)?.root,
        }
    }

    /// `pages` of an `aggregate` stream, read from the store, upcast through
    /// the aggregate's one upcaster (decision 14.39): what every reader of a
    /// stored stream is handed, so a reader outside the kernel (an
    /// embedder's own read of a stream) calls this rather than decode what
    /// the store holds. Only the pages whose type a rule takes are sent to
    /// it (decision 14.155); an aggregate with no upcaster, or a read none
    /// of whose pages a rule takes, answers `pages` as they are. A sidecar
    /// not described yet is [`UpcastError::Unavailable`], to retry.
    pub async fn upcast_pages(
        &self,
        aggregate: &str,
        pages: Vec<EventPage>,
    ) -> Result<Vec<EventPage>, UpcastError> {
        Ok(self
            .upcast_lent(aggregate, Cow::Owned(pages))
            .await?
            .into_owned())
    }

    /// `pages`, owned or lent, upcast as [`Catalog::upcast_pages`] upcasts
    /// them: back as they came when no rule takes any of them.
    pub(crate) async fn upcast_lent<'p>(
        &self,
        aggregate: &str,
        pages: Cow<'p, [EventPage]>,
    ) -> Result<Cow<'p, [EventPage]>, UpcastError> {
        match self.routed(aggregate)? {
            None => Ok(pages),
            Some((port, routes)) => {
                super::upcast::upcast_pages(port, &routes, aggregate, pages).await
            }
        }
    }

    /// `payload`, an input to `aggregate`, upcast through its one upcaster
    /// (decision 14.39) when a rule takes its type, else as sent (decision
    /// 14.155).
    pub(crate) async fn upcast_input(
        &self,
        aggregate: &str,
        payload: &Any,
    ) -> Result<Any, UpcastError> {
        match self.routed(aggregate)? {
            None => Ok(payload.clone()),
            Some((port, routes)) => {
                super::upcast::upcast_input(port, &routes, aggregate, payload).await
            }
        }
    }

    /// `aggregate`'s upcaster and the rules its payloads are routed by;
    /// `None` when nothing upcasts them.
    fn routed(&self, aggregate: &str) -> Result<Option<Routed<'_>>, UpcastError> {
        let Some(listed) = self.aggregates.get(aggregate) else {
            return Ok(None);
        };
        let (Some(port), Some(routes)) = (&listed.upcast, listed.shared.routes(aggregate)?) else {
            return Ok(None);
        };
        Ok(Some((&**port, routes)))
    }

    /// Whether `aggregate`'s upcaster can be asked to upcast (decision
    /// 14.155): its sidecar's readiness, which its coordinator reports;
    /// `None` for an aggregate not handled here or with no upcaster.
    pub fn upcaster_readiness(&self, aggregate: &str) -> Option<UpcasterReadiness> {
        let listed = self.aggregates.get(aggregate)?;
        listed.upcast.as_ref()?;
        Some(listed.shared.upcaster_readiness())
    }

    /// The aggregates handled here whose payloads something upcasts, in name
    /// order.
    pub(crate) fn upcast_aggregates(&self) -> impl Iterator<Item = &str> {
        (self.aggregates.iter())
            .filter(|(_, listed)| listed.upcast.is_some())
            .map(|(aggregate, _)| aggregate.as_str())
    }

    /// `aggregate`'s upcaster's chain checked against its current types
    /// (decision 14.155): every problem of an in-process upcaster's rules,
    /// or the refusal of a sidecar's last description. `None` for a sidecar
    /// not described: it cannot be checked.
    pub(crate) fn check_upcaster(&self, aggregate: &str) -> Option<Vec<Misconfigured>> {
        let listed = self.aggregates.get(aggregate)?;
        let described = listed.described();
        let component = described.component();
        match upcast_rules::read(&listed.shared.held).as_ref()? {
            Held::InProcess(routes) => Some(routes.problems(&described.name, &described.current)),
            Held::Sidecar(sidecar) => {
                let descriptor = sidecar.descriptor.as_ref()?;
                let refused = upcast_rules::checked(descriptor, aggregate, &component).err();
                Some(refused.into_iter().collect())
            }
        }
    }

    /// Whether a load may start from `snapshot` of an `aggregate` stream
    /// (docs/design/snapshots.md §3): its state's type, by the name its
    /// type URL ends in, is the registered state's (decision 14.101), and its rules version passes the default
    /// compatibility rule against the registered one ([`compatible`]). A
    /// snapshot that fails is not offered: the stream is replayed from its
    /// events, never migrated. None of an aggregate declaring no state is
    /// usable (decision 14.170).
    pub fn snapshot_usable(&self, aggregate: &str, snapshot: &Snapshot) -> bool {
        let Some(listed) = self.aggregates.get(aggregate) else {
            return false;
        };
        let described = listed.described();
        compatible(&snapshot.rules_version, &described.rules_version)
            && snapshot
                .state
                .as_ref()
                .zip(described.state.as_ref())
                .is_some_and(|(s, registered)| type_name(&s.type_url) == registered.type_name)
    }

    /// The registered policies' names, in registration order: what a
    /// host holds its config's in-process policies to.
    pub fn policy_names(&self) -> impl Iterator<Item = &str> {
        self.policies.iter().map(|policy| policy.name.as_str())
    }

    /// The registered reactors' names, in registration order.
    pub(crate) fn reactor_names(&self) -> impl Iterator<Item = &str> {
        self.reactors.iter().map(|reactor| reactor.name.as_str())
    }

    /// The registered projectors' names, in registration order: what a
    /// host holds its config's in-process projectors to.
    pub fn projector_names(&self) -> impl Iterator<Item = &str> {
        self.projectors
            .iter()
            .map(|projector| projector.name.as_str())
    }

    /// The aggregates handled here, in name order.
    pub fn aggregates(&self) -> impl Iterator<Item = &str> {
        self.aggregates.keys().map(String::as_str)
    }

    /// The aggregates a coordinator elsewhere handles, in name order.
    pub fn remotes(&self) -> impl Iterator<Item = &str> {
        self.remotes.iter().map(String::as_str)
    }

    /// `aggregate`'s name as a component of an application, what a host's
    /// `component` entry lists it by (decision 14.50's default
    /// `component_name`): an aggregate's is its aggregate, a process
    /// manager's `pmg-` and its aggregate. `None` for an aggregate not handled
    /// here.
    pub fn component_name(&self, aggregate: &str) -> Option<String> {
        match self.kind(aggregate) {
            ComponentKind::ProcessManager => Some(format!("pmg-{aggregate}")),
            ComponentKind::Unspecified => None,
            _ => Some(aggregate.to_string()),
        }
    }
}

/// `upcaster` as `listed`'s, in process: described by its rules as
/// registered, checked against its current types (decision 14.155).
/// Refused for the first problem in them ([`Routes::refusal`]), `listed`
/// left as it was: an upcaster installed with a rule taking a current type,
/// or a chain not ending in one, would fail every read of the type.
fn in_process(listed: &mut Listed, upcaster: Upcaster) -> Result<(), Misconfigured> {
    let routes = Routes::of(upcaster.descriptor().rules);
    if let Some(refusal) = routes.refusal(&listed.described().component()) {
        return Err(refusal);
    }
    *upcast_rules::write(&listed.shared.held) = Some(Held::InProcess(Arc::new(routes)));
    listed.upcast = Some(Arc::new(upcaster));
    Ok(())
}

/// The catalog's declarations, as the pipeline's rules read them
/// ([`angzarr_coordinator_base::rules::Declarations`]): its own queries, unchanged.
pub(crate) struct Declares<'c>(pub(crate) &'c Catalog);

impl angzarr_coordinator_base::rules::Declarations for Declares<'_> {
    fn declares_refusal(&self, aggregate: &str, command: &str, refusal: &str) -> bool {
        self.0.declares_refusal(aggregate, command, refusal)
    }

    fn undeclared_event<'e>(
        &self,
        aggregate: &str,
        input: &str,
        fact: bool,
        events: impl IntoIterator<Item = &'e str>,
    ) -> Option<(String, String)> {
        self.0.undeclared_event(aggregate, input, fact, events)
    }

    fn commute(&self, aggregate: &str, a: &str, b: &str) -> bool {
        self.0.commute(aggregate, a, b)
    }
}

/// Whether reader `descriptor` (a policy's or a projector's) reads
/// `aggregate`'s events.
fn reads(descriptor: &ComponentDescriptor, aggregate: &str) -> bool {
    use component_descriptor::Kind;
    match &descriptor.kind {
        Some(Kind::Policy(policy)) => policy.input_aggregates.iter().any(|d| d == aggregate),
        Some(Kind::Projector(projector)) => {
            projector.input_aggregates.iter().any(|d| d == aggregate)
        }
        _ => false,
    }
}

#[cfg(test)]
#[path = "catalog.test.rs"]
mod tests;
