//! The generator a scenario runs: the protos it declares, compiled, then
//! generated from (the descriptors) or linted (the declarations' rules and
//! warnings), and what came of it.

use angzarr_codegen::{
    CodegenError, Descriptor, Warning, adapters_with, descriptors, markup_domain_with, warnings,
};
use angzarr_proto::v1::ComponentDescriptor;
use prost::Message as _;

use crate::spec::protos::{Protos, compile, full, package};

/// The version every scenario's build is at.
pub const VERSION: &str = "1.4.2+build.7";

#[derive(Debug, Default, cucumber::World)]
pub struct Generator {
    pub protos: Protos,
    /// Each component by the name a scenario gives it, its anchor's full name.
    pub names: std::collections::BTreeMap<String, String>,
    /// What linting or generating came to.
    pub outcome: Option<Result<Generated, CodegenError>>,
    /// The build's version, if the scenario names one.
    pub version: Option<String>,
    /// The component declared last, by the name the scenario gave it.
    pub last_component: Option<String>,
    /// The input declared last, by its full name.
    pub last_input: Option<String>,
    /// What linting the protos warned of.
    pub warnings: Vec<Warning>,
    /// The Rust handler interfaces generated of the protos.
    pub layers: Option<Result<Layers, CodegenError>>,
    /// The message and field a scenario marked `(root)` last.
    pub marked: Option<(String, String)>,
    /// The input whose handler a scenario checked last, by short name.
    pub handler: Option<String>,
}

/// The Rust layers a scenario's protos generate: the domain layer of every
/// package (the handler interfaces, one trait per component), the adapters
/// (each handler's attribute and signature).
#[derive(Debug, Default)]
pub struct Layers {
    pub domain: String,
    pub adapters: String,
}

/// What generation made.
#[derive(Debug, Default)]
pub struct Generated {
    pub descriptors: Vec<Descriptor>,
}

/// `order-to-inventory` as `OrderToInventory`, the anchor message a
/// scenario's component name stands for; a name that is a message's
/// already is one.
pub fn anchor_of(name: &str) -> String {
    name.split('-')
        .map(|word| {
            let mut chars = word.chars();
            chars
                .next()
                .map(|c| c.to_ascii_uppercase().to_string() + chars.as_str())
                .unwrap_or_default()
        })
        .collect()
}

/// `OrderState` as `order-state`, `order-to-inventory` as itself: the
/// `component_name` a scenario's name stands for.
pub fn component_name_of(name: &str) -> String {
    let mut out = String::new();
    for (i, c) in name.chars().enumerate() {
        if c.is_ascii_uppercase() {
            if i > 0 {
                out.push('-');
            }
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

impl Generator {
    /// A component `name` of `kind` in the package of `aggregate`, declared
    /// by its anchor message, named as the scenario's name stands for. A
    /// process manager's anchor is its state, `<Name>State`, so that its
    /// generated interface is the name the scenario gives it (`Fulfillment`)
    /// and no domain type takes that name too.
    pub fn component(
        &mut self,
        name: &str,
        kind: &str,
        aggregate: &str,
    ) -> &mut crate::spec::protos::Component {
        let mut anchor = anchor_of(name);
        if kind == "PROCESS_MANAGER" && !anchor.ends_with("State") {
            anchor.push_str("State");
        }
        let full = format!("{}.{anchor}", package(aggregate));
        self.declare(name, &full, kind)
    }

    /// A component `name` of `kind` anchored on the message `full`.
    pub fn declare(
        &mut self,
        name: &str,
        full: &str,
        kind: &str,
    ) -> &mut crate::spec::protos::Component {
        self.names.insert(name.to_string(), full.to_string());
        self.last_component = Some(name.to_string());
        let component_name = component_name_of(name);
        let message = self.protos.message(full);
        message
            .component
            .get_or_insert_with(|| crate::spec::protos::Component {
                kind: kind.to_string(),
                component_name: Some(component_name),
                ..Default::default()
            })
    }

    /// The full name of the component a scenario names.
    pub fn named(&self, name: &str) -> String {
        self.names.get(name).cloned().unwrap_or_else(|| full(name))
    }

    /// The `ComponentOptions` of the component the scenario calls `name`.
    pub fn component_named(&mut self, name: &str) -> &mut crate::spec::protos::Component {
        let anchor = self.named(name);
        self.protos
            .message(&anchor)
            .component
            .as_mut()
            .expect("a component")
    }

    /// The input `name` (`order.ShipOrder`) for the component `component`.
    pub fn input(&mut self, name: &str, component: &str) -> &mut crate::spec::protos::Input {
        let component = self.named(component);
        self.last_input = Some(full(name));
        let message = self.protos.message(&full(name));
        message
            .input
            .get_or_insert_with(|| crate::spec::protos::Input {
                component,
                ..Default::default()
            })
    }

    /// The event `name` (`order.OrderPlaced`) consumed by `component`.
    /// Its owner is the aggregate or process manager of its package's
    /// aggregate, which folds it unless a scenario said otherwise: the
    /// scenarios that name only the consumer leave the folding implied.
    pub fn consumed(&mut self, event: &str, component: &str) {
        let event = full(event);
        let consumer = self.named(component);
        let folded = self.protos.messages.get(&event).is_some_and(|m| {
            m.events.iter().any(|(named, _)| {
                self.protos
                    .messages
                    .get(named)
                    .and_then(|c| c.component.as_ref())
                    .is_some_and(|c| c.kind == "AGGREGATE" || c.kind == "PROCESS_MANAGER")
            })
        });
        let event_package = event.rsplit_once('.').map(|(p, _)| p.to_string());
        let owner = self.protos.messages.iter().find_map(|(name, m)| {
            let c = m.component.as_ref()?;
            let owns = matches!(c.kind.as_str(), "AGGREGATE" | "PROCESS_MANAGER")
                && c.aggregate.as_deref().map(package) == event_package;
            owns.then(|| name.clone())
        });
        // With no owner in the scenario, the owner is outside the set: the
        // entry names its package's aggregate, as the override does.
        let outside = (!folded && owner.is_none())
            .then(|| event_package.clone())
            .flatten();
        let message = self.protos.message(&event);
        if !folded && let Some(owner) = owner {
            message.events.push((owner, None));
        }
        message.events.push((consumer, outside));
    }

    /// The aggregate of `event` (`order.OrderPlaced`), owned: the aggregate
    /// of its package's aggregate, declared here when the scenario declares
    /// none (the scenarios naming only a policy's events leave its source
    /// implied, as they leave its destination, [`Generator::sends`]).
    pub fn sourced(&mut self, event: &str) {
        self.implied_owner(&full(event), &["AGGREGATE", "PROCESS_MANAGER"]);
    }

    /// The component `name` sends `sends`. Its destination is the
    /// aggregate of its package's aggregate, declared here taking it as a
    /// command when the scenario declares no aggregate of that aggregate (the
    /// scenarios naming only the sender leave the destination implied).
    pub fn sends(&mut self, name: &str, sends: &str) {
        let sends = full(sends);
        if let Some(owner) = self.implied_owner(&sends, &["AGGREGATE"]) {
            self.input(&sends, &owner);
        }
        self.component_named(name).sends.push(sends);
    }

    /// The aggregate of the aggregate named by `message`'s package, declared
    /// (and its anchor answered) when no component of one of `kinds` owns
    /// that aggregate; the component last declared stays the last.
    fn implied_owner(&mut self, message: &str, kinds: &[&str]) -> Option<String> {
        let package_of = message
            .rsplit_once('.')
            .map(|(p, _)| p.to_string())
            .expect("a full name");
        let owned = self.protos.messages.values().any(|m| {
            m.component.as_ref().is_some_and(|c| {
                kinds.contains(&c.kind.as_str())
                    && c.aggregate.as_deref().map(package) == Some(package_of.clone())
            })
        });
        if owned {
            return None;
        }
        let owner = format!("{}State", anchor_of(&package_of));
        let last = self.last_component.clone();
        self.component(&owner, "AGGREGATE", &package_of).aggregate = Some(package_of.clone());
        self.last_component = last;
        Some(owner)
    }

    /// The protos compiled and generated from: the descriptors.
    pub fn generate(&mut self) {
        let files = self.protos.files();
        let set = compile(&files);
        let names: Vec<&str> = files.keys().map(String::as_str).collect();
        let version = self.version.clone().unwrap_or_else(|| VERSION.to_string());
        self.outcome =
            Some(descriptors(&set, &names, &version).map(|descriptors| Generated { descriptors }));
    }

    /// The protos compiled and linted as `angzarr lint app` lints them: the
    /// declarations' rules, an error refusing them, and their warnings
    /// ([`warnings`]).
    pub fn lint_protos(&mut self) {
        let files = self.protos.files();
        let set = compile(&files);
        // Linted: the scenario's files and the framework's it imports.
        let names: Vec<&str> = files
            .keys()
            .map(String::as_str)
            .chain(self.protos.imports.iter().map(String::as_str))
            .collect();
        let version = self.version.clone().unwrap_or_else(|| VERSION.to_string());
        let outcome = warnings(&set, &names).map(|found| {
            self.warnings = found;
            // The descriptors the build would make of them, none where
            // generation refuses what a lint only warns of.
            Generated {
                descriptors: descriptors(&set, &names, &version).unwrap_or_default(),
            }
        });
        self.outcome = Some(outcome);
    }

    /// The handler interfaces generated of the protos, as `angzarr-cli`
    /// scaffolds them.
    pub fn generate_interfaces(&mut self) {
        let files = self.protos.files();
        let set = compile(&files);
        let names: Vec<&str> = files.keys().map(String::as_str).collect();
        let packages: Vec<String> = files
            .keys()
            .map(|f| f.trim_end_matches(".proto").to_string())
            .collect();
        let wire: Vec<(&str, &str)> = packages
            .iter()
            .map(|p| (p.as_str(), "crate::wire"))
            .collect();
        // Each package's layer at a path of its own, so one layer may name
        // another's types (a policy's interface its source's events, its
        // refusal callback its source's facts), and the adapters read each
        // there.
        let layers: Vec<String> = packages
            .iter()
            .map(|p| format!("crate::domain::{}", p.replace('.', "_")))
            .collect();
        let domain_paths: Vec<(&str, &str)> = packages
            .iter()
            .zip(&layers)
            .map(|(p, path)| (p.as_str(), path.as_str()))
            .collect();
        let made = || -> Result<Layers, CodegenError> {
            let domain = markup_domain_with(&set, &names, &wire, &domain_paths)?
                .into_iter()
                .map(|g| g.source)
                .collect::<Vec<_>>()
                .join("\n");
            Ok(Layers {
                domain,
                adapters: adapters_with(&set, &names, &[], &domain_paths)?,
            })
        };
        self.layers = Some(made());
    }

    /// The interfaces generated, generating them if no step did; panics if
    /// generation refused.
    pub fn interfaces(&mut self) -> &Layers {
        if self.layers.is_none() {
            self.generate_interfaces();
        }
        match self.layers.as_ref().expect("generated") {
            Ok(layers) => layers,
            Err(error) => panic!("generation refused: {error:?}"),
        }
    }

    /// What generation made; panics if it refused.
    pub fn generated(&self) -> &Generated {
        match self.outcome.as_ref().expect("generated") {
            Ok(generated) => generated,
            Err(error) => panic!("generation refused: {error:?}"),
        }
    }

    /// Why generation refused; panics if it did not.
    pub fn refused(&self) -> &CodegenError {
        match self.outcome.as_ref().expect("linted") {
            Err(error) => error,
            Ok(_) => panic!("generation did not refuse"),
        }
    }

    /// The descriptor of the component the scenario declared last, decoded.
    pub fn descriptor(&self) -> ComponentDescriptor {
        let subject = self.named(&self.last_component.clone().expect("a component"));
        let all = &self.generated().descriptors;
        let found = all
            .iter()
            .find(|d| d.component == subject)
            .unwrap_or_else(|| panic!("no descriptor of {subject} in {all:?}"));
        ComponentDescriptor::decode(found.encoded.as_slice()).expect("an encoded descriptor")
    }
}
