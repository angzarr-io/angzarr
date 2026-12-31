//! An upcaster's description and what the kernel does with it (decision
//! 14.155; docs/design/upcasting.md §8): each rule states the type it casts
//! from and the type it casts to; the kernel checks the rules against the
//! component's current types, sends its upcaster only the payloads a rule
//! takes, and holds each answer to the types the rules produce.
//!
//! - An in-process [`Upcaster`](super::Upcaster) describes itself from the
//!   rules registered with it ([`Upcaster::descriptor`](super::Upcaster::descriptor)),
//!   checked when it is registered, refused there for the first problem
//!   ([`Checked::refusal`]), and held from that moment. Its component
//!   described again ([`Description::replace`](super::Description::replace))
//!   is checked against its rules the same way, and refused for that
//!   problem, the old descriptor kept.
//! - A sidecar is described by its coordinator, which hands the kernel its
//!   answer to `ComponentService.Describe` at start-up and on every
//!   reconnect ([`UpcasterDescription::replace`]). Until it holds a checked
//!   description the sidecar counts as unreachable: a payload of none of the
//!   component's current types waits, and a waiting caller is answered UNAVAILABLE
//!   `ANGZARR_REASON_UPCASTER_UNAVAILABLE` ([`UpcastError::Unavailable`]); those
//!   of its current types go on. The runtime reports
//!   `RUNTIME_CONDITION_UPCASTER_UNAVAILABLE` meanwhile, and stays ready.
//!   Its description is checked again whenever the component is described
//!   again ([`Description::replace`](super::Description::replace)).
//!
//! The current types are an aggregate's events, commands and facts, as its
//! registered descriptor lists them. An event handler lists none, so the upcaster of
//! one, for the events that waited for it over a release, is checked for two rules
//! taking one type and for a cycle alone, and a chain ends in the type no rule takes.
//! While it is away, what its last description takes waits, and until it has given one
//! every event does.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

use angzarr_coordinator_base::{DiagnosticToWire as _, Routes};
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_proto::v1::{
    component_descriptor, ComponentDescriptor, Diagnostic, RuntimeCondition, UpcastRule,
};
use coded_diagnostic::Report;

use super::error::{UpcastError, UpcasterUndescribed};
use super::misconfigured::Misconfigured;

/// What decision 14.155 checks of an upcaster's rules.
pub(crate) trait Checked {
    /// Every problem 14.155 refuses in these rules, for `component`, whose
    /// current types are `current` (full names), each once, in rule order:
    /// a rule taking a current type, two rules taking one type, and a chain
    /// not ending in a current type (a rule producing nothing, a produced
    /// type neither current nor taken by a rule, a cycle).
    /// With no `current` types known, a handler's, any type no rule takes is
    /// taken for one.
    fn problems(&self, component: &str, current: Option<&BTreeSet<String>>) -> Vec<Misconfigured>;

    /// The first of [`Checked::problems`] for `component`: what refuses
    /// these rules, an in-process upcaster's when it is registered and a
    /// sidecar's when it is described. `None` when they pass.
    fn refusal(&self, component: &Component<'_>) -> Option<Misconfigured> {
        (self.problems(component.name, component.current).into_iter()).next()
    }
}

impl Checked for Routes {
    fn problems(&self, component: &str, current: Option<&BTreeSet<String>>) -> Vec<Misconfigured> {
        let mut problems = Vec::new();
        let mut push = |problem: Misconfigured| {
            if !problems.contains(&problem) {
                problems.push(problem);
            }
        };
        for (n, rule) in self.rules().iter().enumerate() {
            let from_type = rule.from_type.clone();
            if current.is_some_and(|current| current.contains(&rule.from_type)) {
                push(Misconfigured::UpcastFromCurrentType {
                    component: component.to_string(),
                    from_type: from_type.clone(),
                });
            }
            if self.rules()[..n]
                .iter()
                .any(|r| r.from_type == rule.from_type)
            {
                push(Misconfigured::UpcastRuleDuplicate {
                    component: component.to_string(),
                    from_type: from_type.clone(),
                });
            }
            if let Some(to_type) = dead_end(self, rule, current) {
                push(Misconfigured::UpcastChainNotCurrent {
                    component: component.to_string(),
                    from_type,
                    to_type,
                });
            }
        }
        problems
    }
}

/// Where the chain from `start` does not end in `current`: the empty
/// type for a rule producing nothing, a produced type neither current
/// nor taken by a rule, or the type a cycle comes back to; a current
/// type ends a chain, and so does any that no rule takes where none is known. `None`
/// when it ends in one.
fn dead_end(
    routes: &Routes,
    start: &UpcastRule,
    current: Option<&BTreeSet<String>>,
) -> Option<String> {
    let ends =
        |name: &str| current.map_or_else(|| !routes.takes(name), |current| current.contains(name));
    let mut path = vec![start.from_type.as_str()];
    let mut to_type = start.to_type.as_str();
    // A current type ends its chain, whatever rule (refused itself) takes it.
    while !ends(to_type) {
        let next = routes.rule(to_type).filter(|_| !path.contains(&to_type));
        let Some(next) = next else {
            return Some(to_type.to_string());
        };
        path.push(to_type);
        to_type = &next.to_type;
    }
    None
}

/// What the kernel holds of a component's upcaster.
#[derive(Clone, Debug)]
pub(crate) enum Held {
    /// An in-process upcaster: its rules, as registered, routed by at once.
    InProcess(Arc<Routes>),
    /// A sidecar: its last description, and what came of checking it
    /// (boxed: the descriptor is large).
    Sidecar(Box<Sidecar>),
}

/// A sidecar's description, as the kernel holds it.
#[derive(Clone, Debug)]
pub(crate) struct Sidecar {
    /// The configured name its coordinator knows it by.
    pub(crate) name: String,
    /// Why it cannot be asked before its first description: this names whose it is.
    pub(crate) undescribed: UpcasterUndescribed,
    /// Its last answer to `Describe`; `None` before one, and once its
    /// connection went down.
    pub(crate) descriptor: Option<ComponentDescriptor>,
    /// Its rules, once that answer is checked.
    pub(crate) routes: Option<Arc<Routes>>,
    /// The rules that passed last, kept while its connection is down: what says which
    /// types are old where the component does not.
    pub(crate) last: Option<Arc<Routes>>,
    /// Why that answer was refused.
    pub(crate) refusal: Option<Misconfigured>,
    /// What reports it while it cannot be asked: none, until a runtime does.
    pub(crate) reports: Option<Arc<Reports>>,
    /// Whether an alert has told of the outage that it is in.
    pub(crate) alerted: bool,
}

/// The upcasters of one runtime that cannot be asked, reported among its conditions as
/// the one `RUNTIME_CONDITION_UPCASTER_UNAVAILABLE`, which takes no status down.
#[derive(Debug)]
pub(crate) struct Reports {
    conditions: RuntimeConditions,
    away: Mutex<BTreeMap<String, Diagnostic>>,
}

impl Reports {
    pub(crate) fn on(conditions: RuntimeConditions) -> Arc<Reports> {
        Arc::new(Reports {
            conditions,
            away: Mutex::default(),
        })
    }

    /// The upcaster of `of` cannot be asked, for `why`; or it can.
    fn report(&self, of: &str, why: Option<Diagnostic>) {
        let mut away = (self.away.lock()).unwrap_or_else(std::sync::PoisonError::into_inner);
        match why {
            Some(why) => away.insert(of.to_string(), why),
            None => away.remove(of),
        };
        match away.values().next() {
            Some(why) => (self.conditions).set(UPCASTER_UNAVAILABLE, "", Some(why.clone())),
            None => self.conditions.clear(UPCASTER_UNAVAILABLE, ""),
        }
    }
}

const UPCASTER_UNAVAILABLE: RuntimeCondition = RuntimeCondition::UpcasterUnavailable;

impl Sidecar {
    /// The one configured as `name`, not described yet.
    pub(crate) fn new(name: &str, undescribed: UpcasterUndescribed) -> Sidecar {
        Sidecar {
            name: name.to_string(),
            undescribed,
            descriptor: None,
            routes: None,
            last: None,
            refusal: None,
            reports: None,
            alerted: false,
        }
    }

    /// Why it cannot be asked: its description refused, or none held.
    fn cause(&self) -> Report {
        match &self.refusal {
            Some(refusal) => Report::of(refusal),
            None => Report::of(&self.undescribed),
        }
    }
}

/// Whether an upcaster sidecar can be asked to upcast (decision
/// 14.155): what its coordinator reports as its readiness.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpcasterReadiness {
    /// Its description is held, checked: the payloads its rules take go to
    /// it. An in-process upcaster always is.
    Ready,
    /// Not described yet, or its connection went down: it counts as
    /// unreachable until described again.
    Undescribed,
    /// Its description was refused, for this reason: it counts as
    /// unreachable until a description passes.
    Refused(Misconfigured),
}

impl Held {
    /// The rules to route its payloads by; while a sidecar holds
    /// no checked description, [`UpcastError::Unavailable`], to retry.
    pub(crate) fn routes(&self) -> Result<Arc<Routes>, UpcastError> {
        let sidecar = match self {
            Held::InProcess(routes) => return Ok(Arc::clone(routes)),
            Held::Sidecar(sidecar) => sidecar,
        };
        match sidecar.as_ref() {
            Sidecar {
                routes: Some(routes),
                ..
            } => Ok(Arc::clone(routes)),
            sidecar => Err(UpcastError::Unavailable {
                handler: None,
                cause: sidecar.cause(),
            }),
        }
    }

    /// Whether a sidecar's last description says that it does not take the type `name`:
    /// not before it has given one.
    pub(crate) fn passes(&self, name: &str) -> bool {
        let Held::Sidecar(sidecar) = self else {
            return false;
        };
        (sidecar.last.as_ref()).is_some_and(|last| !last.takes(name))
    }

    /// The sidecar reported as it is now: to be called after each change.
    pub(crate) fn report(&mut self, of: &str) {
        let Held::Sidecar(sidecar) = self else {
            return;
        };
        let ready = sidecar.routes.is_some();
        if ready {
            sidecar.alerted = false;
        }
        if let Some(reports) = &sidecar.reports {
            let why = (!ready).then(|| sidecar.cause().to_wire());
            reports.report(of, why);
        }
    }

    /// Its readiness.
    pub(crate) fn readiness(&self) -> UpcasterReadiness {
        let Held::Sidecar(sidecar) = self else {
            return UpcasterReadiness::Ready;
        };
        match (&sidecar.routes, &sidecar.refusal) {
            (Some(_), _) => UpcasterReadiness::Ready,
            (None, Some(refusal)) => UpcasterReadiness::Refused(refusal.clone()),
            (None, None) => UpcasterReadiness::Undescribed,
        }
    }

    /// A sidecar's description checked again, against `component`'s
    /// current types (it was, or its component was, described again): held
    /// or refused, the refusal logged. An in-process upcaster, or a sidecar
    /// not described, is left as it is.
    pub(crate) fn recheck(&mut self, of: &str, component: &Component<'_>) {
        let Held::Sidecar(sidecar) = self else {
            return;
        };
        let Some(descriptor) = &sidecar.descriptor else {
            return;
        };
        match checked(descriptor, component) {
            Ok(routes) => {
                sidecar.routes = Some(Arc::new(routes));
                sidecar.last = sidecar.routes.clone();
                sidecar.refusal = None;
            }
            Err(refusal) => {
                super::log::upcaster_refused(&sidecar.name, of, &refusal);
                sidecar.routes = None;
                sidecar.last = None;
                sidecar.refusal = Some(refusal);
                sidecar.alerted = true;
            }
        }
    }
}

/// What a sidecar's description is checked against: its component as
/// registered.
pub(crate) struct Component<'c> {
    /// Its name (`ComponentDescriptor.name`).
    pub(crate) name: &'c str,
    /// Its current types, by full name; `None` for an event handler, which lists none.
    pub(crate) current: Option<&'c BTreeSet<String>>,
}

/// `descriptor`, a sidecar's answer to `Describe`, checked as 14.155
/// checks it for `component`, in order: a program version; the upcaster arm;
/// its component's name, which both the descriptor and the arm give; then its
/// rules ([`Checked::problems`], the first refused). Its rules when it
/// passes.
pub(crate) fn checked(
    descriptor: &ComponentDescriptor,
    component: &Component<'_>,
) -> Result<Routes, Misconfigured> {
    let name = || descriptor.name.clone();
    if descriptor.program_version.is_empty() {
        return Err(Misconfigured::MissingProgramVersion { component: name() });
    }
    let Some(component_descriptor::Kind::Upcaster(upcaster)) = &descriptor.kind else {
        return Err(Misconfigured::DescriptorNoKind { component: name() });
    };
    for described in [&descriptor.name, &upcaster.component] {
        if described != component.name {
            return Err(Misconfigured::UpcasterNotItsComponent {
                component: component.name.to_string(),
                described_component: described.clone(),
            });
        }
    }
    let routes = Routes::of(upcaster.rules.clone());
    routes.refusal(component).map_or(Ok(routes), Err)
}

/// What the kernel holds of a component's upcaster, shared by the catalog
/// and the handles its coordinator replaces it through.
pub(crate) type Shared = Arc<RwLock<Option<Held>>>;

/// `held`, read: never held across an await.
pub(crate) fn read(held: &Shared) -> RwLockReadGuard<'_, Option<Held>> {
    held.read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// `held`, written: never held across an await.
pub(crate) fn write(held: &Shared) -> RwLockWriteGuard<'_, Option<Held>> {
    held.write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A sidecar upcaster as its coordinator holds it (decision 14.155): what
/// it hands the sidecar's answer to `Describe` through, at start-up and on
/// every reconnect, and withdraws it through when its connection goes
/// down. Made by [`Registry::upcast_sidecar`](super::Registry::upcast_sidecar).
/// Cloning it is cheap; every clone reaches the same registration.
#[derive(Clone)]
pub struct UpcasterDescription {
    pub(crate) of: String,
    pub(crate) undescribed: UpcasterUndescribed,
    pub(crate) listed: super::catalog::ListedShared,
}

impl std::fmt::Debug for UpcasterDescription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpcasterDescription")
            .field("of", &self.of)
            .finish_non_exhaustive()
    }
}

impl UpcasterDescription {
    /// Hold `descriptor`, the sidecar's answer to `Describe`, checked
    /// against its component as registered: the payloads its rules take go
    /// to it from now on. Refused (the readiness keys of 14.155, logged),
    /// the sidecar counts as unreachable until a description passes, and
    /// the refusal is answered. The description is kept, and checked again
    /// when the component is described again.
    pub fn replace(&self, descriptor: ComponentDescriptor) -> Result<(), Misconfigured> {
        self.listed.redescribe_sidecar(&self.of, descriptor)
    }

    /// The sidecar's connection went down: nothing goes to it until it is
    /// described again ([`UpcasterDescription::replace`]).
    pub fn withdraw(&self) {
        self.listed.withdraw_sidecar(&self.of);
    }

    /// What says of it that it is not described yet.
    pub fn undescribed(&self) -> UpcasterUndescribed {
        self.undescribed.clone()
    }

    /// Told by its coordinator that it stays away, for `why`: an alert, once for one
    /// outage, which is over as a description passes. Of one that can be asked, nothing.
    pub fn stays_away(&self, why: &dyn coded_diagnostic::Diagnostic) {
        self.listed.sidecar_stays_away(&self.of, why);
    }

    /// Whether it can be asked to upcast now.
    pub fn readiness(&self) -> UpcasterReadiness {
        self.listed.upcaster_readiness()
    }
}

#[cfg(test)]
#[path = "upcast_rules.test.rs"]
mod tests;
