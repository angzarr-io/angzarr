//! The generator a scenario runs: the protos it declares, compiled, then
//! generated from (the descriptors) or linted (the declarations' rules and
//! warnings), and what came of it.

use angzarr_codegen::{
    CodegenError, Descriptor, Warning, adapters_with, descriptors, markup_domain_with, warnings,
};
use angzarr_proto::v1::ComponentDescriptor;
use prost::Message as _;

use crate::spec::protos::{Component, DELETE, Input, Protos, compile, full, package, package_of};

/// The version every scenario's build is at.
pub const VERSION: &str = "1.4.2+build.7";

#[derive(Debug, Default, cucumber::World)]
pub struct Generator {
    pub protos: Protos,
    /// Each component by the name a scenario gives it, its marker's full name.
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
    /// The events that no command and no fact emits, the scenario says.
    pub unemitted: Vec<String>,
    /// The message and field a scenario marked last.
    pub marked: Option<(String, String)>,
    /// The input whose handler a scenario checked last, by short name.
    pub handler: Option<String>,
    /// The type of that handler's answer, where a scenario checked it by its
    /// aggregate.
    pub answer: Option<String>,
    /// What a scenario's author wrote no function for, in its words.
    pub unwritten: Option<String>,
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

/// `order-to-inventory` as `OrderToInventory`, the marker a
/// scenario's component name stands for; a name that is a message's
/// already is one.
pub fn marker_of(name: &str) -> String {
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

/// `OrderAggregate` as `order-aggregate`, `order-to-inventory` as itself: the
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
    /// by its marker, named as the scenario's name stands for.
    pub fn component(&mut self, name: &str, kind: &str, aggregate: &str) -> &mut Component {
        let full = format!("{}.{}", package(aggregate), marker_of(name));
        self.declare(name, &full, kind)
    }

    /// The aggregate component `name` owning `aggregate`, in its package.
    pub fn aggregate(&mut self, name: &str, aggregate: &str) -> &mut Component {
        let component = self.component(name, "AGGREGATE", aggregate);
        component.aggregate = Some(aggregate.to_string());
        component
    }

    /// A component `name` of `kind` whose marker is the message `full`.
    pub fn declare(&mut self, name: &str, full: &str, kind: &str) -> &mut Component {
        self.names.insert(name.to_string(), full.to_string());
        self.last_component = Some(name.to_string());
        let message = self.protos.message(full);
        message.component.get_or_insert_with(|| Component {
            kind: kind.to_string(),
            component_name: component_name_of(name.rsplit_once('.').map_or(name, |(_, n)| n)),
            ..Default::default()
        })
    }

    /// The full name of the component a scenario names.
    pub fn named(&self, name: &str) -> String {
        self.names.get(name).cloned().unwrap_or_else(|| full(name))
    }

    /// The component the scenario calls `name`.
    pub fn component_named(&mut self, name: &str) -> &mut Component {
        let marker = self.named(name);
        (self.protos.message(&marker).component.as_mut()).expect("a component")
    }

    /// The component declared last.
    pub fn last(&self) -> String {
        self.last_component.clone().expect("a component")
    }

    /// The command or fact `name` (`order.ShipOrder`), a command until the
    /// scenario says otherwise, which the component `component` takes.
    pub fn input(&mut self, name: &str, component: &str) -> &mut Input {
        let takes = &mut self.component_named(component).takes;
        if !takes.contains(&full(name)) {
            takes.push(full(name));
        }
        self.untaken(name)
    }

    /// The command or fact `name`, which nothing is said to take.
    pub fn untaken(&mut self, name: &str) -> &mut Input {
        self.last_input = Some(full(name));
        let message = self.protos.message(&full(name));
        message.input.get_or_insert_with(Input::default)
    }

    /// `component` emits the event `event`: a fact of its own, named after
    /// the event, does.
    pub fn emits(&mut self, component: &str, event: &str) {
        let marker = self.named(component);
        let event = full(event);
        let short = event.rsplit_once('.').expect("a full name").1;
        let fact = format!("{}.Record{short}", package_of(&marker));
        let last = self.last_input.clone();
        let input = self.input(&fact, component);
        input.fact = true;
        input.emits = vec![event];
        self.last_input = last;
    }

    /// What a scenario leaves implied, declared: the aggregate of a followed
    /// event that nothing emits, unless the scenario says that nothing does,
    /// and of a sent message that nothing declares, a command of it.
    fn settled(&mut self) {
        let words = |of: fn(&Component) -> &Vec<String>, protos: &Protos| -> Vec<String> {
            (protos.iter())
                .filter_map(|(_, m)| m.component.as_ref())
                .flat_map(|c| of(c).clone())
                .collect()
        };
        for event in words(|c| &c.follows, &self.protos) {
            if !self.emitted(&event) && !self.unemitted.contains(&event) {
                let owner = self.implied_owner(&event);
                self.emits(&owner, &event);
            }
        }
        for sent in words(|c| &c.sends, &self.protos) {
            let declared = self.emitted(&sent) || self.protos.get(&sent).is_some();
            if sent != DELETE && !declared {
                let owner = self.implied_owner(&sent);
                self.input(&sent, &owner);
            }
        }
    }

    /// Whether a command or a fact emits `event`.
    fn emitted(&self, event: &String) -> bool {
        (self.protos.iter())
            .filter_map(|(_, m)| m.input.as_ref())
            .any(|input| input.emits.contains(event))
    }

    /// The scenario's name of the aggregate named by `message`'s package,
    /// declared when no component owns it; the component last declared stays
    /// the last.
    fn implied_owner(&mut self, message: &str) -> String {
        let package_name = package_of(message).to_string();
        let owner = (self.protos.iter())
            .find(|(_, m)| {
                (m.component.as_ref())
                    .and_then(|c| c.aggregate.as_deref())
                    .is_some_and(|aggregate| package(aggregate) == package_name)
            })
            .map(|(full, _)| full.to_string());
        if let Some(owner) = owner {
            return owner;
        }
        let owner = format!("{}Aggregate", marker_of(&package_name));
        let last = self.last_component.clone();
        self.aggregate(&owner, &package_name);
        self.last_component = last;
        owner
    }

    /// The protos the scenario declares, compiled: the descriptor set, and
    /// the files generated.
    fn compiled(&mut self) -> (Vec<u8>, Vec<String>) {
        self.settled();
        let files = self.protos.files();
        let names = self.protos.generated(&files);
        (
            compile(&files),
            names.into_iter().map(str::to_string).collect(),
        )
    }

    /// The protos compiled and generated from: the descriptors.
    pub fn generate(&mut self) {
        let (set, names) = self.compiled();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let version = self.version.clone().unwrap_or_else(|| VERSION.to_string());
        self.outcome =
            Some(descriptors(&set, &names, &version).map(|descriptors| Generated { descriptors }));
    }

    /// The protos compiled and linted as `angzarr lint app` lints them: the
    /// declarations' rules, an error refusing them, and their warnings
    /// ([`warnings`]).
    pub fn lint_protos(&mut self) {
        let (set, names) = self.compiled();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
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
        let (set, names) = self.compiled();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let packages = self.protos.packages();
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
        let subject = self.named(&self.last());
        let all = &self.generated().descriptors;
        let found = all
            .iter()
            .find(|d| d.component == subject)
            .unwrap_or_else(|| panic!("no descriptor of {subject} in {all:?}"));
        ComponentDescriptor::decode(found.encoded.as_slice()).expect("an encoded descriptor")
    }
}
