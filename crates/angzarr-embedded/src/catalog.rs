//! What is registered, by name: angzarr-embedded's mirror of the
//! `ComponentDescriptor`s angzarr's coordinator holds, and of the
//! configuration it reads. Read-only to everything but the [`Registry`]
//! that fills it ([`Registry::catalog`]).
//!
//! The pipeline's business-blind steps ([`check`](super::check), the
//! coordinator's) look an aggregate up here by `cover.aggregate` and see only
//! what angzarr's coordinator sees: the state's `StateDescriptor` (its type's
//! name), the program version, and what its payloads are upcast through. A policy
//! and a projector are listed by their descriptors too: their names and the
//! aggregates they read. Every entry is made from a `ComponentDescriptor`,
//! generated for a Rust component (from its markup or its `Aggregate`) or
//! answered by a child to `Describe`, and is held to the same rules either way;
//! the handlers behind them are the [`Registry`]'s.
//!
//! [`Registry`]: super::Registry
//! [`Registry::catalog`]: super::Registry::catalog

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use angzarr_coordinator_base::{Routes, Written};
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_proto::v1::EventPage;
use angzarr_router::cpb::UpcasterService;
use angzarr_router::page_event;
use coded_diagnostic::Diagnostic;

use angzarr_proto::v1::{
    component_descriptor, CommandDescriptor, ComponentDescriptor, ComponentKind, ConflictMode,
    EventDescriptor, FactDescriptor, Snapshot, StateDescriptor,
};

use super::error::{upcaster_ended, UpcastError, UpcasterUndescribed};
use super::misconfigured::{validate_descriptor, Misconfigured};
use super::open_calls::{OpenCalls, Program, Step};
use super::payload::type_name;
use super::upcast::Upcaster;
use super::upcast_rules::{
    self, Checked as _, Held, Reports, UpcasterDescription, UpcasterReadiness,
};

/// What an aggregate's descriptor tells the kernel: replaced whole, under
/// its lock, when the aggregate is described again ([`Description::replace`]).
#[derive(Default)]
struct Described {
    /// The component's name in its application (`ComponentDescriptor.name`):
    /// what a check of its answers names it by.
    name: String,
    /// The state's descriptor, if it declares one: none is never
    /// snapshotted (decision 14.170).
    state: Option<StateDescriptor>,
    /// The registered program version.
    program_version: String,
    /// An aggregate's commands, by full name, as its descriptor lists
    /// them: each one's conflict mode and the refusals it declares.
    commands: BTreeMap<String, CommandDescriptor>,
    /// An aggregate's facts, by full name, as its descriptor lists them:
    /// each one's emits.
    facts: BTreeMap<String, FactDescriptor>,
    /// An aggregate's pairs of event types declared commuting, by full
    /// name, each pair both ways: a pair commutes when either event's
    /// `commutes_with` names the other (pipeline.md §5).
    commuting: BTreeSet<(String, String)>,
    /// Its current types, by full name, as its descriptor lists them: an
    /// aggregate's events, commands and facts. What an upcaster's chain must
    /// end in (decision 14.155). `None`: an event handler's, whose descriptor lists
    /// none.
    current: Option<BTreeSet<String>>,
}

/// One aggregate handled here, or one event handler that has an upcaster of its own.
struct Listed {
    /// What its descriptor says and what is held of its upcaster, shared
    /// with the handles its coordinator replaces them through.
    shared: ListedShared,
    /// What its payloads are upcast through (decision 14.39): an in-process
    /// [`Upcaster`], or a sidecar. `None`: nothing is upcast.
    upcast: Option<Arc<dyn UpcasterService>>,
}

impl Listed {
    /// What its descriptor says, read under its lock: never held across an
    /// await.
    fn described(&self) -> RwLockReadGuard<'_, Described> {
        self.shared.described()
    }

    /// The event handler `name`, to be given its own upcaster.
    fn handler(name: &str) -> Listed {
        let described = Described {
            name: name.to_string(),
            ..Described::default()
        };
        Listed {
            shared: ListedShared {
                described: Arc::new(RwLock::new(described)),
                held: upcast_rules::Shared::default(),
            },
            upcast: None,
        }
    }

    /// Whether it is known without its upcaster that none of `types` is old: each is a
    /// current type of the aggregate, or is none that the handler's upcaster took by its
    /// last description.
    fn needs_none<'t>(&self, mut types: impl Iterator<Item = &'t str>) -> bool {
        let described = self.described();
        let held = upcast_rules::read(&self.shared.held);
        types.all(|one| match &described.current {
            Some(current) => current.contains(type_name(one)),
            None => (held.as_ref()).is_some_and(|held| held.passes(type_name(one))),
        })
    }

    /// The upcaster and the rules that the payloads of what this lists are routed by;
    /// `None` when nothing upcasts them.
    fn routed(&self) -> Result<Option<Routed<'_>>, UpcastError> {
        let (Some(port), Some(routes)) = (&self.upcast, self.shared.routes()?) else {
            return Ok(None);
        };
        Ok(Some((&**port, routes)))
    }

    /// [`Listed::routed`] for payloads of `types`: `None` too while the upcaster cannot
    /// be asked and none of them is old, which goes on.
    fn routed_for<'t, T: Iterator<Item = &'t str>>(
        &self,
        types: impl Fn() -> T,
    ) -> Result<Option<Routed<'_>>, UpcastError> {
        match self.routed() {
            Err(_) if self.needs_none(types()) => Ok(None),
            routed => routed,
        }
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
            held.report(aggregate);
            held.readiness()
        });
        match held {
            Some(UpcasterReadiness::Refused(refusal)) => Err(refusal),
            _ => Ok(()),
        }
    }

    /// Forget the sidecar's description: it is described again before it
    /// is asked to upcast anything.
    pub(crate) fn withdraw_sidecar(&self, aggregate: &str) {
        let mut held = upcast_rules::write(&self.held);
        if let Some(Held::Sidecar(sidecar)) = held.as_mut() {
            sidecar.descriptor = None;
            sidecar.routes = None;
            sidecar.refusal = None;
        }
        if let Some(held) = held.as_mut() {
            held.report(aggregate);
        }
    }

    /// The sidecar told of as away for `why`, once until it can be asked again.
    pub(crate) fn sidecar_stays_away(&self, aggregate: &str, why: &dyn Diagnostic) {
        if let Some(Held::Sidecar(sidecar)) = upcast_rules::write(&self.held).as_mut() {
            if sidecar.routes.is_none() && !std::mem::replace(&mut sidecar.alerted, true) {
                super::log::upcaster_away(&sidecar.name, aggregate, why);
            }
        }
    }

    /// Its upcaster's readiness: [`UpcasterReadiness::Ready`] with none.
    pub(crate) fn upcaster_readiness(&self) -> UpcasterReadiness {
        (upcast_rules::read(&self.held).as_ref()).map_or(UpcasterReadiness::Ready, Held::readiness)
    }

    /// The rules its payloads are routed by; `None` with no
    /// upcaster.
    fn routes(&self) -> Result<Option<Arc<Routes>>, UpcastError> {
        (upcast_rules::read(&self.held).as_ref())
            .map(|held| held.routes())
            .transpose()
    }
}

impl Described {
    /// It, as a sidecar's description is checked against it.
    fn component(&self) -> upcast_rules::Component<'_> {
        upcast_rules::Component {
            name: &self.name,
            current: self.current.as_ref(),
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
    /// registered by: its state and its program version, at once. Refused, the old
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
        let component = self.shared.described().name.clone();
        let described = described(&component, &self.aggregate, descriptor)?;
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
            held.report(&self.aggregate);
        }
        Ok(())
    }
}

/// What `descriptor` says of `aggregate`, the one that `component` is
/// registered for, refused as [`validate_descriptor`] refuses it, and when it
/// describes another kind, another aggregate or another component.
fn described(
    component: &str,
    aggregate: &str,
    descriptor: ComponentDescriptor,
) -> Result<Described, Misconfigured> {
    validate_descriptor(&descriptor)?;
    use component_descriptor::Kind;
    let Some(Kind::Aggregate(aggregates)) = descriptor.kind else {
        return Err(Misconfigured::DescriptorNoKind {
            component: descriptor.name,
        });
    };
    if aggregates.aggregate != aggregate || descriptor.name != component {
        return Err(Misconfigured::DescriptorNotItsComponent {
            component: component.to_string(),
            kind: ComponentKind::Aggregate.as_str_name().to_string(),
            described: descriptor.name,
        });
    }
    let current: BTreeSet<String> = (aggregates.events.iter().map(|event| &event.type_name))
        .chain(aggregates.commands.iter().map(|command| &command.type_name))
        .chain(aggregates.facts.iter().map(|fact| &fact.type_name))
        .cloned()
        .collect();
    Ok(Described {
        name: descriptor.name,
        // A state of no type is none.
        state: aggregates.state.filter(|s| !s.type_name.is_empty()),
        program_version: descriptor.program_version,
        commuting: commuting_pairs(&aggregates.events),
        commands: (aggregates.commands.into_iter())
            .map(|command| (command.type_name.clone(), command))
            .collect(),
        facts: (aggregates.facts.into_iter())
            .map(|fact| (fact.type_name.clone(), fact))
            .collect(),
        current: Some(current),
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

/// The aggregate an aggregate's descriptor names; `None` for another kind.
pub(crate) fn aggregate_of(descriptor: &ComponentDescriptor) -> Option<&str> {
    use component_descriptor::Kind;
    match &descriptor.kind {
        Some(Kind::Aggregate(a)) => Some(&a.aggregate),
        _ => None,
    }
}

/// Every component an application runs, by name, as its descriptor
/// describes it: its aggregates (handled here, or by a coordinator elsewhere),
/// its readers (policies, reactors and projectors).
#[derive(Default)]
pub struct Catalog {
    aggregates: BTreeMap<String, Listed>,
    /// The aggregates whose streams a coordinator elsewhere owns
    /// ([`Registry::remote`](super::Registry::remote)): never one of
    /// `aggregates`.
    remotes: BTreeSet<String>,
    /// Whether every aggregate that is not listed is a coordinator elsewhere's
    /// ([`Registry::others`](super::Registry::others)).
    others: bool,
    /// The readers listed here (policies, reactors (decision 14.173) and
    /// projectors), in registration order.
    readers: Vec<Reader>,
    /// Those of `readers` that have an upcaster of their own, by name: for an event that
    /// waited in a broker while a release of the reader came.
    upcast_readers: BTreeMap<String, Listed>,
    /// What the registered ingesters send.
    ingesters: IngesterSends,
    /// The calls of business logic that are open.
    open_calls: OpenCalls,
    /// The upcasters given before their aggregates, by aggregate, where those may still come
    /// ([`Registry::with_more_to_come`](super::Registry::with_more_to_come)).
    upcasters_ahead: Option<BTreeMap<String, Upcaster>>,
}

/// A reader listed here: its name and its kind.
struct Reader {
    name: String,
    kind: ComponentKind,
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
type Routed<'c> = (&'c dyn UpcasterService, Arc<Routes>);

impl Catalog {
    /// List the aggregate `descriptor` names by its descriptor, its current
    /// types the descriptor's and `current` (full names: a typed
    /// aggregate's Rust types'), its payloads upcast through the in-process
    /// `upcaster`, if any. Refused when the aggregate is taken (here or
    /// remote) or another component has its component's name, as [`validate_descriptor`] refuses the descriptor, and for
    /// the first problem decision 14.155 finds in the upcaster's rules
    /// ([`Checked::refusal`](upcast_rules::Checked::refusal)); refused, nothing is listed.
    pub(crate) fn list_aggregate(
        &mut self,
        descriptor: ComponentDescriptor,
        current: Vec<String>,
        upcaster: Option<Upcaster>,
    ) -> Result<Description, Misconfigured> {
        validate_descriptor(&descriptor)?;
        let aggregate = aggregate_of(&descriptor)
            .ok_or_else(|| Misconfigured::DescriptorNoKind {
                component: descriptor.name.clone(),
            })?
            .to_string();
        self.free(&aggregate)?;
        self.unnamed(&descriptor.name)?;
        let component = descriptor.name.clone();
        let mut described = described(&component, &aggregate, descriptor)?;
        described.current.get_or_insert_default().extend(current);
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
            shared,
            ingesters: self.ingesters.clone(),
        })
    }

    /// Has the upcasters of aggregates that are still to come wait for them.
    pub(crate) fn more_to_come(&mut self) {
        self.upcasters_ahead = Some(BTreeMap::new());
    }

    /// Gives them their aggregates' payloads, refused as [`Catalog::upcast_with`] refuses.
    pub(crate) fn all_came(&mut self) -> Result<(), Misconfigured> {
        let ahead = self.upcasters_ahead.take().unwrap_or_default();
        let mut ahead = ahead.into_iter();
        ahead.try_for_each(|(aggregate, upcaster)| self.upcast_with(&aggregate, upcaster))
    }

    /// Upcast `aggregate`'s payloads through `upcaster`, in process, routed
    /// by its rules as registered (decision 14.155); refused for an
    /// aggregate not listed here, and for the first problem 14.155 finds in
    /// the rules ([`Checked::refusal`](upcast_rules::Checked::refusal)), the upcaster it had kept.
    pub(crate) fn upcast_with(
        &mut self,
        aggregate: &str,
        upcaster: Upcaster,
    ) -> Result<(), Misconfigured> {
        match (&mut self.upcasters_ahead, self.aggregates.get(aggregate)) {
            (Some(ahead), None) => {
                ahead.insert(aggregate.to_string(), upcaster);
                Ok(())
            }
            _ => in_process(self.listed_mut(aggregate)?, upcaster),
        }
    }

    /// Upcast the payloads of `of`, an aggregate or a reader listed here, through
    /// `port`, its sidecar configured as `name`, which counts as unreachable until its
    /// coordinator hands in its description through the handle answered; refused for
    /// anything else.
    pub(crate) fn upcast_sidecar(
        &mut self,
        of: &str,
        name: &str,
        port: Arc<dyn UpcasterService>,
    ) -> Result<UpcasterDescription, Misconfigured> {
        let is_reader = !self.aggregates.contains_key(of) && self.reader_kind(of).is_some();
        let listed = match is_reader {
            true => {
                (self.upcast_readers.entry(of.to_string())).or_insert_with(|| Listed::handler(of))
            }
            false => self.listed_mut(of)?,
        };
        listed.upcast = Some(port);
        let undescribed = UpcasterUndescribed {
            name: of.to_string(),
        };
        let sidecar = upcast_rules::Sidecar::new(name, undescribed);
        *upcast_rules::write(&listed.shared.held) = Some(Held::Sidecar(Box::new(sidecar)));
        Ok(UpcasterDescription {
            of: of.to_string(),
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
    /// taken.
    pub(crate) fn list_remote(&mut self, aggregate: &str) -> Result<(), Misconfigured> {
        self.free(aggregate)?;
        self.remotes.insert(aggregate.to_string());
        Ok(())
    }

    /// List reader `name`, a policy, reactor or projector of `kind`: its registration
    /// has refused a name taken and no source.
    pub(crate) fn list_reader(&mut self, name: &str, kind: ComponentKind) {
        self.readers.push(Reader {
            name: name.to_string(),
            kind,
        });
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

    /// List ingester `name` as sending `sends`; refused, nothing listed, when an aggregate,
    /// here or elsewhere, is named so: what is kept of the ingester's facts is kept under its
    /// name, as an aggregate's is. Refused too when an aggregate listed here takes one of them as a command
    /// ([`Misconfigured::IngesterSendsCommand`], naming the ingester and
    /// the command): an ingester records facts only.
    pub(crate) fn list_ingester(&self, name: &str, sends: &[String]) -> Result<(), Misconfigured> {
        self.free(name)?;
        let mut sending = self.ingesters.write();
        let ingester = [(name.to_string(), sends.to_vec())];
        sent_and_taken(&ingester, |sent| self.takes_command(sent))?;
        sending.extend(ingester);
        Ok(())
    }

    /// The name of each ingester listed here, in registration order.
    pub fn ingesters(&self) -> Vec<String> {
        let ingesters = self.ingesters.read();
        ingesters.iter().map(|(name, _)| name.clone()).collect()
    }

    /// What ingester `name` sends; `None` where none is listed so.
    pub(crate) fn sends_of(&self, name: &str) -> Option<Vec<String>> {
        let ingesters = self.ingesters.read();
        let found = ingesters.iter().find(|(ingester, _)| ingester == name);
        found.map(|(_, sends)| sends.clone())
    }

    /// Refused when `aggregate` is handled somewhere already, here or remote, or is an
    /// ingester's name.
    fn free(&self, aggregate: &str) -> Result<(), Misconfigured> {
        let taken = self.is_here(aggregate) || self.remotes.contains(aggregate);
        match taken || self.sends_of(aggregate).is_some() {
            true => Err(Misconfigured::DuplicateComponent {
                component: aggregate.to_string(),
            }),
            false => Ok(()),
        }
    }

    /// Refused when a component here is named `name`: an aggregate's, a reader or
    /// an ingester, or the publisher ([`PUBLISHER`](super::PUBLISHER)). Its platform knows each by its name, and a reader's
    /// position is keyed by it, so two readers of one name would share one
    /// position, each skipping the events the other handled.
    pub(crate) fn unnamed(&self, name: &str) -> Result<(), Misconfigured> {
        match name == super::PUBLISHER
            || self.owns_as(name)
            || self.reader_kind(name).is_some()
            || self.sends_of(name).is_some()
        {
            true => Err(Misconfigured::DuplicateComponent {
                component: name.to_string(),
            }),
            false => Ok(()),
        }
    }

    /// Whether a component named `name` owns an aggregate here.
    pub(crate) fn owns_as(&self, name: &str) -> bool {
        (self.aggregates.values()).any(|listed| listed.described().name == name)
    }

    /// Whether `aggregate` is handled here.
    pub(crate) fn is_here(&self, aggregate: &str) -> bool {
        self.aggregates.contains_key(aggregate)
    }

    /// Whether `aggregate` is a coordinator elsewhere's: listed as one, or not
    /// listed where all others are elsewhere.
    pub fn is_remote(&self, aggregate: &str) -> bool {
        let other = self.others && !aggregate.is_empty() && !self.is_here(aggregate);
        self.remotes.contains(aggregate) || other
    }

    /// Every aggregate that is not listed is a coordinator elsewhere's.
    pub(crate) fn others_elsewhere(&mut self) {
        self.others = true;
    }

    /// `aggregate`'s kind: an aggregate's when it is listed here; `UNSPECIFIED`
    /// for an aggregate handled elsewhere (its descriptor is its coordinator's)
    /// or not registered.
    pub fn kind(&self, aggregate: &str) -> ComponentKind {
        match self.aggregates.contains_key(aggregate) {
            true => ComponentKind::Aggregate,
            false => ComponentKind::Unspecified,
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

    /// `aggregate`'s registered program version: what its events are stamped
    /// with.
    pub fn program_version(&self, aggregate: &str) -> Option<String> {
        self.aggregates
            .get(aggregate)
            .map(|listed| listed.described().program_version.clone())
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
    /// with the component's name (decision 14.146): an input is bound by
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
        let emits: &[String] = match fact {
            true => described.facts.get(input).map_or(&[], |f| &f.emits),
            false => described.commands.get(input).map_or(&[], |c| &c.emits),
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

    /// Whether `aggregate` may declare `input`, a full name, among its facts:
    /// what a compensation to it may be (policies.md §3). One elsewhere may
    /// declare any: its own coordinator says.
    pub(crate) fn takes_fact(&self, aggregate: &str, input: &str) -> bool {
        self.is_remote(aggregate)
            || (self.aggregates.get(aggregate))
                .is_some_and(|listed| listed.described().facts.contains_key(input))
    }

    /// Whether `input`, a full name, is one that `aggregate`, handled here, declares
    /// among its commands or its facts, or that its upcaster takes.
    pub(crate) fn knows(&self, aggregate: &str, input: &str) -> bool {
        let declares = (self.aggregates.get(aggregate)).is_some_and(|listed| {
            let described = listed.described();
            described.commands.contains_key(input) || described.facts.contains_key(input)
        });
        let routed = || self.aggregates.get(aggregate)?.routed().ok()?;
        let upcast = || routed().is_some_and(|(_, routes)| routes.takes(input));
        declares || upcast()
    }

    /// Whether an aggregate handled here declares `input`, a full name,
    /// among its commands: what an ingester's sends may never name
    /// (decision 14.173).
    pub(crate) fn takes_command(&self, input: &str) -> bool {
        (self.aggregates.values()).any(|listed| listed.described().commands.contains_key(input))
    }

    /// `pages` of an `aggregate` stream, read from the store, upcast through
    /// the aggregate's one upcaster (decision 14.39): what every reader of a
    /// stored stream is handed, so a reader outside the kernel (an
    /// embedder's own read of a stream) calls this rather than decode what
    /// the store holds. Only the pages whose type a rule takes are sent to
    /// it (decision 14.155); an aggregate with no upcaster, or a read none
    /// of whose pages a rule takes, answers `pages` as they are. While its sidecar is
    /// not described, so do pages that are all of its current types; any other is
    /// [`UpcastError::Unavailable`], to retry.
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
        let listed = self.aggregates.get(aggregate);
        self.upcast_of(listed, (aggregate, None), pages).await
    }

    /// `page`, an event of `aggregate` that the handler of `step` is about to be
    /// given, upcast as [`Catalog::upcast_pages`] upcasts it, and then through the
    /// handler's own upcaster: each a call of its own ([`OpenCalls`]).
    pub(crate) async fn upcast_event(
        &self,
        aggregate: &str,
        page: EventPage,
        step: &Step,
    ) -> Result<Vec<EventPage>, UpcastError> {
        let handler = step.handler();
        let (its_aggregates, its_own) = (
            self.aggregates.get(aggregate),
            self.upcast_readers.get(handler),
        );
        let pages = Cow::Owned(vec![page]);
        let pages = self.upcast_of(its_aggregates, (aggregate, Some(step)), pages);
        let pages = self.upcast_of(its_own, (handler, Some(step)), pages.await?);
        let pages = pages.await.map_err(|error| error.of_handler(handler))?;
        Ok(pages.into_owned())
    }

    /// `pages` through the upcaster of `of`, which is `listed`: as they are with none.
    async fn upcast_of<'p>(
        &self,
        listed: Option<&Listed>,
        (of, step): (&str, Option<&Step>),
        pages: Cow<'p, [EventPage]>,
    ) -> Result<Cow<'p, [EventPage]>, UpcastError> {
        let types = || {
            (pages.iter())
                .filter_map(page_event)
                .map(|event| &*event.type_url)
        };
        let Some(listed) = listed else {
            return Ok(pages);
        };
        match listed.routed_for(types)? {
            Some((port, routes)) if routes.takes_any(&pages) => {
                let call = angzarr_coordinator_base::upcast_pages(port, &routes, pages);
                let program = Program::Upcaster(of.to_string());
                let calls = &self.open_calls;
                Ok(calls.called(program, step, (call, upcaster_ended)).await?)
            }
            _ => Ok(pages),
        }
    }

    /// The calls of business logic that are open.
    pub(crate) fn open_calls(&self) -> &OpenCalls {
        &self.open_calls
    }

    /// `input`, the payload of one to `aggregate`, upcast through its one upcaster
    /// (decision 14.39) when a rule takes its type, else as sent (decision
    /// 14.155).
    pub(crate) async fn upcast_input(
        &self,
        aggregate: &str,
        input: Written,
    ) -> Result<Written, UpcastError> {
        let types = || std::iter::once(&*input.payload.type_url);
        let Some(listed) = self.aggregates.get(aggregate) else {
            return Ok(input);
        };
        match listed.routed_for(types)? {
            Some((port, routes)) if routes.takes(type_name(&input.payload.type_url)) => {
                let call = angzarr_coordinator_base::upcast_input(port, &routes, input);
                let program = Program::Upcaster(aggregate.to_string());
                let calls = &self.open_calls;
                Ok(calls.called(program, None, (call, upcaster_ended)).await?)
            }
            _ => Ok(input),
        }
    }

    /// What is listed that may have an upcaster, by name: the aggregates handled here,
    /// and the readers with one of their own.
    fn listed(&self) -> impl Iterator<Item = (&String, &Listed)> {
        self.aggregates.iter().chain(&self.upcast_readers)
    }

    /// `of`, an aggregate or a reader with an upcaster of its own.
    fn listed_as(&self, of: &str) -> Option<&Listed> {
        (self.aggregates.get(of)).or_else(|| self.upcast_readers.get(of))
    }

    /// Whether the upcaster of `of`, an aggregate or a reader, can be asked to upcast
    /// (decision 14.155): its sidecar's readiness, which its coordinator reports;
    /// `None` for one not handled here or with no upcaster.
    pub fn upcaster_readiness(&self, of: &str) -> Option<UpcasterReadiness> {
        let listed = self.listed_as(of)?;
        listed.upcast.as_ref()?;
        Some(listed.shared.upcaster_readiness())
    }

    /// Has `conditions` say from here on whether an upcaster of what is handled
    /// here cannot be asked (`RUNTIME_CONDITION_UPCASTER_UNAVAILABLE`), and why.
    pub fn report_upcasters(&self, conditions: &RuntimeConditions) {
        let reports = Reports::on(conditions.clone());
        for (of, listed) in self.listed() {
            let mut held = upcast_rules::write(&listed.shared.held);
            if let Some(Held::Sidecar(sidecar)) = held.as_mut() {
                sidecar.reports = Some(Arc::clone(&reports));
            }
            if let Some(held) = held.as_mut() {
                held.report(of);
            }
        }
    }

    /// Whether the aggregate that `component` owns is handled here and has an upcaster in
    /// process, one with a rule.
    pub fn upcasts_itself(&self, component: &str) -> bool {
        let mut listed = self.aggregates.values();
        let its = listed.find(|listed| listed.described().name == component);
        its.is_some_and(|its| {
            let held = upcast_rules::read(&its.shared.held);
            matches!(&*held, Some(Held::InProcess(routes)) if !routes.rules().is_empty())
        })
    }

    /// The aggregates handled here whose payloads something upcasts, in name
    /// order, then the readers so.
    pub(crate) fn upcast(&self) -> impl Iterator<Item = &str> {
        (self.listed())
            .filter(|(_, listed)| listed.upcast.is_some())
            .map(|(of, _)| of.as_str())
    }

    /// The chain of the upcaster of `of` checked against its current types
    /// (decision 14.155): every problem of an in-process upcaster's rules,
    /// or the refusal of a sidecar's last description. `None` for a sidecar
    /// not described: it cannot be checked.
    pub(crate) fn check_upcaster(&self, of: &str) -> Option<Vec<Misconfigured>> {
        let listed = self.listed_as(of)?;
        let described = listed.described();
        let component = described.component();
        match upcast_rules::read(&listed.shared.held).as_ref()? {
            Held::InProcess(routes) => Some(routes.problems(component.name, component.current)),
            Held::Sidecar(sidecar) => {
                let descriptor = sidecar.descriptor.as_ref()?;
                let refused = upcast_rules::checked(descriptor, &component).err();
                Some(refused.into_iter().collect())
            }
        }
    }

    /// Whether a load may start from `snapshot` of an `aggregate` stream
    /// (docs/design/snapshots.md §3): its state's type, by the name its
    /// type URL ends in, is the registered state's (decision 14.101), and its program version is the very one
    /// registered: any other build may work the state out differently
    /// (ruling 249), so versions are never compared. A
    /// snapshot that fails is not offered: the stream is replayed from its
    /// events, never migrated. None of an aggregate declaring no state is
    /// usable (decision 14.170).
    pub fn snapshot_usable(&self, aggregate: &str, snapshot: &Snapshot) -> bool {
        let Some(listed) = self.aggregates.get(aggregate) else {
            return false;
        };
        let described = listed.described();
        snapshot.program_version == described.program_version
            && snapshot
                .state
                .as_ref()
                .zip(described.state.as_ref())
                .is_some_and(|(s, registered)| type_name(&s.type_url) == registered.type_name)
    }

    /// The registered policies' names, in registration order: what a
    /// host holds its config's in-process policies to.
    pub fn policy_names(&self) -> impl Iterator<Item = &str> {
        self.reader_names(ComponentKind::Policy)
    }

    /// The registered projectors' names, in registration order: what a
    /// host holds its config's in-process projectors to.
    pub fn projector_names(&self) -> impl Iterator<Item = &str> {
        self.reader_names(ComponentKind::Projector)
    }

    /// The registered reactors' names, in registration order: what a
    /// host holds its config's in-process reactors to.
    pub fn reactor_names(&self) -> impl Iterator<Item = &str> {
        self.reader_names(ComponentKind::Reactor)
    }

    /// The names of the readers of `kind`, in registration order.
    fn reader_names(&self, kind: ComponentKind) -> impl Iterator<Item = &str> {
        (self.readers.iter())
            .filter(move |reader| reader.kind == kind)
            .map(|reader| reader.name.as_str())
    }

    /// The kind of the reader listed as `name`: a policy, a reactor or a
    /// projector; `None` for a name no reader is listed as.
    pub(crate) fn reader_kind(&self, name: &str) -> Option<ComponentKind> {
        (self.readers.iter())
            .find(|reader| reader.name == name)
            .map(|reader| reader.kind)
    }

    /// The aggregates handled here, in name order.
    pub fn aggregates(&self) -> impl Iterator<Item = &str> {
        self.aggregates.keys().map(String::as_str)
    }

    /// The aggregates a coordinator elsewhere handles, in name order.
    pub fn remotes(&self) -> impl Iterator<Item = &str> {
        self.remotes.iter().map(String::as_str)
    }

    /// The name of the component that owns `aggregate`, its descriptor's
    /// (decision 14.87): what a host's config lists it by. `None`
    /// for an aggregate not handled here.
    pub fn component_name(&self, aggregate: &str) -> Option<String> {
        (self.aggregates.get(aggregate)).map(|listed| listed.described().name.clone())
    }
}

/// `upcaster` as `listed`'s, in process: described by its rules as
/// registered, checked against its current types (decision 14.155).
/// Refused for the first problem in them ([`Checked::refusal`](upcast_rules::Checked::refusal)), `listed`
/// left as it was: an upcaster installed with a rule taking a current type,
/// or a chain not ending in one, would fail every read of the type.
fn in_process(listed: &mut Listed, upcaster: Upcaster) -> Result<(), Misconfigured> {
    let routes = Routes::of(upcaster.rules());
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

#[cfg(test)]
#[path = "catalog.test.rs"]
mod tests;
