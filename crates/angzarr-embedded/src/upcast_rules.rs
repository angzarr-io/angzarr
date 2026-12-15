//! An upcaster's description and what the kernel does with it (decision
//! 14.155; docs/design/upcasting.md §8): each rule states the type it casts
//! from and the types it casts to; the kernel checks the rules against the
//! component's current types, sends its upcaster only the payloads a rule
//! takes, and holds each answer to the types the rules produce.
//!
//! - An in-process [`Upcaster`](super::Upcaster) describes itself from the
//!   rules registered with it ([`Upcaster::descriptor`](super::Upcaster::descriptor)),
//!   checked when it is registered, refused there for the first problem
//!   ([`Routes::refusal`]), and held from that moment. Its component
//!   described again ([`Description::replace`](super::Description::replace))
//!   is checked against its rules the same way, and refused for that
//!   problem, the old descriptor kept.
//! - A sidecar is described by its coordinator, which hands the kernel its
//!   answer to `ComponentService.Describe` at start-up and on every
//!   reconnect ([`UpcasterDescription::replace`]). Until it holds a checked
//!   description the sidecar counts as unreachable: nothing that may need
//!   upcasting is delivered, and a waiting caller is answered UNAVAILABLE
//!   `ANGZARR_REASON_UPCASTER_UNAVAILABLE` ([`UpcastError::Unavailable`]).
//!   Its description is checked again whenever the component is described
//!   again ([`Description::replace`](super::Description::replace)).
//!
//! The current types are an aggregate's events, commands and facts, and a
//! process manager's own events, as its registered descriptor lists them.

use std::collections::BTreeSet;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use angzarr_proto::v1::{component_descriptor, ComponentDescriptor, ComponentKind, UpcastRule};
use coded_diagnostic::Report;

use super::error::{UpcastError, UpcasterUndescribed};
use super::misconfigured::Misconfigured;

/// The rules an upcaster is described by, as the kernel routes by them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Routes {
    rules: Vec<UpcastRule>,
}

impl Routes {
    pub(crate) fn of(rules: Vec<UpcastRule>) -> Routes {
        Routes { rules }
    }

    /// The first rule taking the type `name`.
    fn rule(&self, name: &str) -> Option<&UpcastRule> {
        self.rules.iter().find(|rule| rule.from_type == name)
    }

    /// Whether a rule takes the type `name` (a full name): only such a
    /// payload is sent to the upcaster.
    pub(crate) fn takes(&self, name: &str) -> bool {
        self.rule(name).is_some()
    }

    /// The types `from`'s chain ends in: each type reached from it through
    /// the rules that no rule takes. An answer to a payload of `from` of any
    /// other type (`from` itself among them) is the upcaster's rule bug.
    pub(crate) fn ends(&self, from: &str) -> BTreeSet<String> {
        let mut ends = BTreeSet::new();
        let mut seen = BTreeSet::from([from.to_string()]);
        let mut next: Vec<&str> = self.rule(from).map_or(Vec::new(), to_types);
        while let Some(at) = next.pop() {
            match self.rule(at) {
                None => {
                    ends.insert(at.to_string());
                }
                Some(rule) if seen.insert(at.to_string()) => next.extend(to_types(rule)),
                Some(_) => {}
            }
        }
        ends
    }

    /// Every problem 14.155 refuses in these rules, for `component`, whose
    /// current types are `current` (full names), each once, in rule order:
    /// a rule taking a current type, two rules taking one type, and a chain
    /// not ending in current types (a rule producing nothing, a produced
    /// type neither current nor taken by a rule, a cycle).
    pub(crate) fn problems(
        &self,
        component: &str,
        current: &BTreeSet<String>,
    ) -> Vec<Misconfigured> {
        let mut problems = Vec::new();
        let mut push = |problem: Misconfigured| {
            if !problems.contains(&problem) {
                problems.push(problem);
            }
        };
        for (n, rule) in self.rules.iter().enumerate() {
            let from_type = rule.from_type.clone();
            if current.contains(&rule.from_type) {
                push(Misconfigured::UpcastFromCurrentType {
                    component: component.to_string(),
                    from_type: from_type.clone(),
                });
            }
            if self.rules[..n]
                .iter()
                .any(|r| r.from_type == rule.from_type)
            {
                push(Misconfigured::UpcastRuleDuplicate {
                    component: component.to_string(),
                    from_type: from_type.clone(),
                });
            }
            if let Some(to_type) = self.dead_end(rule, current) {
                push(Misconfigured::UpcastChainNotCurrent {
                    component: component.to_string(),
                    from_type,
                    to_type,
                });
            }
        }
        problems
    }

    /// The first of [`Routes::problems`] for `component`: what refuses
    /// these rules, an in-process upcaster's when it is registered and a
    /// sidecar's when it is described. `None` when they pass.
    pub(crate) fn refusal(&self, component: &Component<'_>) -> Option<Misconfigured> {
        (self.problems(component.name, component.current).into_iter()).next()
    }

    /// Where the chain from `start` does not end in `current`: the empty
    /// type for a rule producing nothing, a produced type neither current
    /// nor taken by a rule, or the type a cycle comes back to; a current
    /// type ends a chain. `None` when
    /// every chain from it ends in current types.
    fn dead_end(&self, start: &UpcastRule, current: &BTreeSet<String>) -> Option<String> {
        let mut path = vec![start.from_type.as_str()];
        self.walk(start, current, &mut path)
    }

    /// [`Routes::dead_end`] from `rule`, `path` the types passed to reach it.
    fn walk<'r>(
        &'r self,
        rule: &'r UpcastRule,
        current: &BTreeSet<String>,
        path: &mut Vec<&'r str>,
    ) -> Option<String> {
        if rule.to_types.is_empty() {
            return Some(String::new());
        }
        for to_type in to_types(rule) {
            // A current type ends its chain, whatever rule (refused
            // itself) takes it.
            if current.contains(to_type) {
                continue;
            }
            if path.contains(&to_type) {
                return Some(to_type.to_string());
            }
            let Some(next) = self.rule(to_type) else {
                return Some(to_type.to_string());
            };
            path.push(to_type);
            let found = self.walk(next, current, path);
            path.pop();
            if found.is_some() {
                return found;
            }
        }
        None
    }
}

/// `rule`'s produced types.
fn to_types(rule: &UpcastRule) -> Vec<&str> {
    rule.to_types.iter().map(String::as_str).collect()
}

/// What the kernel holds of an aggregate's upcaster.
#[derive(Clone, Debug)]
pub(crate) enum Held {
    /// An in-process upcaster: its rules, as registered, routed by at once.
    InProcess(Arc<Routes>),
    /// A sidecar: its last description, and what came of checking it
    /// (boxed: the descriptor is large).
    Sidecar(Box<Sidecar>),
}

/// A sidecar's description, as the kernel holds it.
#[derive(Clone, Debug, Default)]
pub(crate) struct Sidecar {
    /// The configured name its coordinator knows it by.
    pub(crate) name: String,
    /// Its last answer to `Describe`; `None` before one, and once its
    /// connection went down.
    pub(crate) descriptor: Option<ComponentDescriptor>,
    /// Its rules, once that answer is checked.
    pub(crate) routes: Option<Arc<Routes>>,
    /// Why that answer was refused.
    pub(crate) refusal: Option<Misconfigured>,
}

/// Whether an aggregate's upcaster sidecar can be asked to upcast (decision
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
    /// The rules to route `aggregate`'s payloads by; while a sidecar holds
    /// no checked description, [`UpcastError::Unavailable`], to retry.
    pub(crate) fn routes(&self, aggregate: &str) -> Result<Arc<Routes>, UpcastError> {
        let sidecar = match self {
            Held::InProcess(routes) => return Ok(Arc::clone(routes)),
            Held::Sidecar(sidecar) => sidecar,
        };
        match sidecar.as_ref() {
            Sidecar {
                routes: Some(routes),
                ..
            } => Ok(Arc::clone(routes)),
            Sidecar { refusal, .. } => Err(UpcastError::Unavailable {
                cause: match refusal {
                    Some(refusal) => Report::of(refusal),
                    None => Report::of(&UpcasterUndescribed {
                        aggregate: aggregate.to_string(),
                    }),
                },
            }),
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
    pub(crate) fn recheck(&mut self, aggregate: &str, component: &Component<'_>) {
        let Held::Sidecar(sidecar) = self else {
            return;
        };
        let Some(descriptor) = &sidecar.descriptor else {
            return;
        };
        match checked(descriptor, aggregate, component) {
            Ok(routes) => {
                sidecar.routes = Some(Arc::new(routes));
                sidecar.refusal = None;
            }
            Err(refusal) => {
                super::log::upcaster_refused(&sidecar.name, aggregate, &refusal);
                sidecar.routes = None;
                sidecar.refusal = Some(refusal);
            }
        }
    }
}

/// What a sidecar's description is checked against: its component as
/// registered.
pub(crate) struct Component<'c> {
    /// Its name (`ComponentDescriptor.name`).
    pub(crate) name: &'c str,
    /// Its current types, by full name.
    pub(crate) current: &'c BTreeSet<String>,
}

/// `descriptor`, a sidecar's answer to `Describe`, checked as 14.155
/// checks it for `aggregate`'s `component`, in order: a rules version; the
/// upcaster arm; an aggregate; its component's and aggregate's; then its
/// rules ([`Routes::problems`], the first refused). Its rules when it
/// passes.
pub(crate) fn checked(
    descriptor: &ComponentDescriptor,
    aggregate: &str,
    component: &Component<'_>,
) -> Result<Routes, Misconfigured> {
    let name = || descriptor.name.clone();
    if descriptor.rules_version.is_empty() {
        return Err(Misconfigured::MissingRulesVersion { component: name() });
    }
    let Some(component_descriptor::Kind::Upcaster(upcaster)) = &descriptor.kind else {
        return Err(Misconfigured::DescriptorNoKind { component: name() });
    };
    if upcaster.aggregate.is_empty() {
        return Err(Misconfigured::DescriptorNoAggregate {
            component: name(),
            kind: ComponentKind::Upcaster.as_str_name().to_string(),
        });
    }
    if descriptor.name != component.name || upcaster.aggregate != aggregate {
        return Err(Misconfigured::UpcasterNotItsComponent {
            component: component.name.to_string(),
            aggregate: aggregate.to_string(),
            described_component: descriptor.name.clone(),
            described_aggregate: upcaster.aggregate.clone(),
        });
    }
    let routes = Routes::of(upcaster.rules.clone());
    routes.refusal(component).map_or(Ok(routes), Err)
}

/// What the kernel holds of an aggregate's upcaster, shared by the catalog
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
    pub(crate) aggregate: String,
    pub(crate) listed: super::catalog::ListedShared,
}

impl std::fmt::Debug for UpcasterDescription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpcasterDescription")
            .field("aggregate", &self.aggregate)
            .finish_non_exhaustive()
    }
}

impl UpcasterDescription {
    /// The aggregate whose payloads it upcasts.
    pub fn aggregate(&self) -> &str {
        &self.aggregate
    }

    /// Hold `descriptor`, the sidecar's answer to `Describe`, checked
    /// against its component as registered: the payloads its rules take go
    /// to it from now on. Refused (the readiness keys of 14.155, logged),
    /// the sidecar counts as unreachable until a description passes, and
    /// the refusal is answered. The description is kept, and checked again
    /// when the component is described again.
    pub fn replace(&self, descriptor: ComponentDescriptor) -> Result<(), Misconfigured> {
        self.listed.redescribe_sidecar(&self.aggregate, descriptor)
    }

    /// The sidecar's connection went down: nothing goes to it until it is
    /// described again ([`UpcasterDescription::replace`]).
    pub fn withdraw(&self) {
        self.listed.withdraw_sidecar();
    }

    /// Whether it can be asked to upcast now.
    pub fn readiness(&self) -> UpcasterReadiness {
        self.listed.upcaster_readiness()
    }
}

#[cfg(test)]
#[path = "upcast_rules.test.rs"]
mod tests;
