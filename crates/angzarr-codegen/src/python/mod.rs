//! The Python scaffold: one component's uv project, served to angzarr-embedded
//! as a child process through angzarr-client-python's harness
//! (`angzarr.child`), or beside a coordinator in a pod. The component is an aggregate,
//! a policy, a reactor, or a projector over one or more source aggregates (decision 14.50).
//!
//! The project is split so that the user never edits a generated file and
//! a run never rewrites the user's (decision item S):
//!
//! - written once, the user's ([`Owner::User`]): `pyproject.toml`, the
//!   package's `__init__.py`, its `__main__.py` (the composition root: it
//!   builds the logic, its dependencies its constructor's arguments, and
//!   runs it with `_gen.main.run`), its `pod.py` (the same in a pod),
//!   `tests/__init__.py`, and the logic's
//!   first implementation (`default_<component>.py`, subclassing the generated interface,
//!   a stub of every method);
//! - rewritten on every run, the CLI's ([`Owner::Generated`]), each opening
//!   with the generated marker and all of it under the package's `_gen`
//!   (the one path every gate excludes): `domain.py` (the messages as
//!   frozen dataclasses and enums, no protobuf), `logic.py` (the interface:
//!   an `abc.ABC` of the required methods), `main.py` (the component's host, given
//!   the logic), `_log.py` (how it logs), `_version.py`, `_descriptor.py`, the packages'
//!   `__init__.py`, the dispatch, which converts the router binding's wire
//!   calls to calls on the logic, and protoc's message types.
//!
//! Inside `_gen` every import of the project's own is relative, and nothing
//! there imports a user module: the user's `__main__.py` hands `_gen` the
//! logic. Every generated file stands on angzarr-client-python's public API
//! only (`angzarr.router`'s dispatch tables,
//! `ComponentHost.add_<kind>`, `run_child`). A change to the harness or to
//! the scaffold touches only generated files.
//!
//! Every name in them is [`names`]'. One module per artefact: [`domain`] (`domain.py`), [`convert`] (the
//! wire converters), [`dispatch`], [`logic`] (the interface and its
//! implementation), [`project`] (`main.py`, `__main__.py`, `pod.py`, `pyproject.toml`,
//! `_descriptor.py`), [`complete`] (`--missing`), and
//! [`layout`], black's line layout they share.

mod app;
mod client;
mod complete;
mod convert;
mod dispatch;
mod domain;
mod imports;
mod layout;
mod logic;
mod names;
mod project;

use std::collections::BTreeSet;
use std::rc::Rc;

use prost_reflect::{EnumDescriptor, FieldDescriptor, Kind, MessageDescriptor};

use crate::common::{Arm, compensations, returnable, sent, snake};
use crate::error::{CodegenError, UseError};
use crate::model::{self, Component, ComponentKind, Input};
use crate::scaffold::{Owner, ScaffoldFile};
use dispatch::dispatch;
use domain::domain_py;
use logic::{implementation, interface};
use names::{file_module, folder};
use project::{Start, descriptor_py, main_py, proto_paths, pyproject, started};

pub use app::{python_app, python_app_modules, python_app_protos};
pub(crate) use complete::complete;
pub use project::{python_reroots, reroot_python};

/// The angzarr Python package (angzarr-client-python) the scaffold depends
/// on, pinned by commit: every project this CLI scaffolds gets this one.
pub const CLIENT_PYTHON_REV: &str = "f534555609ed8e121d65e381e0ed5f508ad4c4fe";
/// Where [`CLIENT_PYTHON_REV`] is fetched from.
pub const CLIENT_PYTHON_GIT: &str = "https://github.com/angzarr-io/angzarr-client-python";

/// The protobuf that a project takes, whose Python the library's own message types are.
const PROTOBUF: &str = ">=7.35.1,<8";
/// The releases of protoc whose message types [`PROTOBUF`] takes, as (major, minor). The
/// first is 3.20, before which protoc wrote another form of them; protobuf reads that form
/// at least until its version 8 (<https://protobuf.dev/support/cross-version-runtime-guarantee/>).
/// The end is the first release that writes for version 8.
pub const PYTHON_PROTOC: std::ops::Range<(u32, u32)> = (20, 0)..(38, 0);

/// The proto packages angzarr-client-python ships generated, imported from
/// `angzarr.proto` and never generated into a project: the four of
/// decision 14.64 (core, the component contract and both transports), the
/// scheduler's and sererr.
const FRAMEWORK_PACKAGES: &[&str] = &[
    "io.angzarr.v1",
    "io.angzarr.component.v1",
    SCHEDULER,
    "io.angzarr.transport.embedded.v1",
    "io.angzarr.transport.distributed.v1",
    "sererr.v1",
];
/// The package of the scheduler's messages, which the client ships: one of them, the fact
/// that tells a stream of its alarm, is an aggregate's own to answer.
const SCHEDULER: &str = "io.angzarr.scheduler.v1";
/// angzarr's own messages that a field may hold, plain types as any other's are:
/// a stream's address, with its root, and an event's place in its stream.
const HELD: [&str; 3] = [model::COVER, model::SEQUENCE, model::UUID];
/// Black's line width, which the generated Python is laid out to.
const WIDTH: usize = 88;
/// The header of every generated file: the generated marker
/// ([`crate::GENERATED_MARKER`]), which tools and the scaffold's own write
/// path read.
pub(crate) const GENERATED: &str = concat!(
    "# @generated by angzarr-cli ",
    env!("CARGO_PKG_VERSION"),
    ". DO NOT EDIT.\n"
);
/// Where the generated modules go, under the package: the one path every
/// gate of a project excludes.
const GEN: &str = "_gen";

/// One Python component's project.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct PythonApp {
    /// What the project serves: an aggregate (its aggregate's, e.g. `player`),
    /// or a component's name in an application (its `component_name`:
    /// `policy-table-player`, `projector-wallet-ledger`). The package is
    /// `angzarr_<aggregate>`, the distribution and its script
    /// `angzarr-<aggregate>`.
    pub aggregate: String,
    /// The build version the component reports as its program_version.
    pub program_version: String,
}

impl PythonApp {
    fn package(&self) -> String {
        format!("angzarr_{}", self.aggregate.replace('-', "_"))
    }

    fn script(&self) -> String {
        format!("angzarr-{}", self.aggregate.replace('_', "-"))
    }
}

/// What the classes of a project's plain types are made by: every input of the aggregates
/// that it has, which say what a type is to them, and which names two types have.
#[derive(Default)]
struct Types {
    /// A message that one of them is refused with has a diagnostic; an event that one emits
    /// is made from it.
    inputs: Vec<Input>,
    /// The classes' names that more than one type has.
    shared: BTreeSet<String>,
    /// The full names of the states that the aggregates declare.
    states: BTreeSet<String>,
}

impl Types {
    /// Those of a project of `component` alone.
    fn of(component: &Component) -> Rc<Types> {
        Rc::new(Types {
            inputs: component.inputs.clone(),
            shared: BTreeSet::new(),
            states: states([component]),
        })
    }

    /// Whether `field` holds one time, or one span, that its message always has: its proto
    /// does not say that it may be left out. A state is the exception, as it begins with
    /// nothing in it.
    fn always_there(&self, field: &FieldDescriptor) -> bool {
        matches!(field.kind(), Kind::Message(m) if is_time(&m))
            && !field.is_list()
            && field.containing_oneof().is_none()
            && !self.states.contains(field.parent_message().full_name())
    }

    /// `class` of the proto package `package`, whose name leads it where another type has
    /// that name too: `ShopV1Opened`.
    fn apart(&self, class: String, package: &str) -> String {
        match self.shared.contains(&class) {
            true => format!(
                "{}{class}",
                crate::common::upper_camel(&package.replace('.', "_"))
            ),
            false => class,
        }
    }
}

/// The full names of the states that `components` declare.
fn states<'a>(components: impl IntoIterator<Item = &'a Component>) -> BTreeSet<String> {
    let states = components.into_iter().filter_map(|c| c.state.as_ref());
    states.map(|state| state.full_name().to_string()).collect()
}

/// Where the modules of a component are in its project.
struct Place {
    /// Its package, from which the project's docs name its modules: `angzarr_player._gen`.
    package: String,
    /// Its own folder below `_gen`, in an application, where every part has one; else none.
    home: Option<String>,
    /// The author's module of its logic.
    logic: String,
    /// The command that adds to it the functions that it lacks.
    again: String,
}

/// The folder below `_gen` of the message types, in an application.
const PB: &str = "_pb";

impl Place {
    /// The module `name` of the component, by its parts under `_gen`.
    fn module(&self, name: &str) -> Vec<String> {
        let home = self.home.iter().cloned();
        home.chain([name.to_string()]).collect()
    }

    /// The module that protoc writes, `module`, by its parts under `_gen`.
    fn pb2(&self, module: &[String]) -> Vec<String> {
        let pb = self.home.iter().map(|_| PB.to_string());
        pb.chain(module.iter().cloned()).collect()
    }
}

/// One component as the Python scaffold emits it.
struct Unit {
    component: Component,
    place: Place,
    types: Rc<Types>,
    /// What it is, for the docs ([`served`]).
    served: String,
    /// Its name in an application: its `component_name`.
    name: String,
    /// What the handlers of a policy or a reactor answer beside alarms (decision
    /// 14.140): each command and fact its `sends` lists, of any aggregate, in the
    /// order it lists them.
    answers_with: Vec<MessageDescriptor>,
    /// Those of its facts that its answer to a refusal may be one of: what the
    /// aggregate it follows takes ([`compensations`]).
    compensations: Vec<MessageDescriptor>,
    /// Every command its outputs may carry, each once: what the dispatch
    /// sends in the command arm.
    commands: Vec<MessageDescriptor>,
    /// Every fact its outputs may carry, each once: what the dispatch sends
    /// in the fact arm (decision 14.69).
    sent_facts: Vec<MessageDescriptor>,
    /// A projector's source aggregates.
    sources: Vec<String>,
    /// The one refusal callback of a policy or a reactor, when a command it sends
    /// can refuse (decisions 14.89, 14.140); none otherwise.
    refusal: Option<RefusalPath>,
}

/// What an event handler's refusal callback is handed: the commands it
/// sends that can be refused, and the typed refusals they name, each once,
/// in the order of the commands. The callback takes the choice of these
/// commands and of these refusals (decision 14.95: typed only).
struct RefusalPath {
    /// The commands it sends that name a refusal: the ones whose refusal
    /// reaches it.
    refusable: Vec<MessageDescriptor>,
    /// The refusal messages those commands name, each once.
    refusals: Vec<MessageDescriptor>,
}

impl RefusalPath {
    /// The path of `refusable`, the inputs whose refusal reaches the
    /// callback; none when there is none.
    fn of<'a>(refusable: impl Iterator<Item = &'a Input>) -> Option<RefusalPath> {
        let mut path = RefusalPath {
            refusable: Vec::new(),
            refusals: Vec::new(),
        };
        for input in refusable {
            path.refusable.push(input.message.clone());
            for refusal in &input.refuses {
                if !path.refusals.contains(refusal) {
                    path.refusals.push(refusal.clone());
                }
            }
        }
        (!path.refusable.is_empty()).then_some(path)
    }
}

impl Unit {
    fn kind(&self) -> ComponentKind {
        self.component.kind
    }

    /// Whether the functions of a policy or a reactor answer with anything: a message or an
    /// alarm.
    fn has_outputs(&self) -> bool {
        !self.answers_with.is_empty() || self.has_alarms()
    }

    /// Whether a verdict is asked before each act: of a reactor, unless every act of
    /// it may be done again.
    fn is_judged(&self) -> bool {
        self.kind() == ComponentKind::Reactor && !self.component.idempotent
    }

    /// Whether it sets or cancels alarms.
    fn has_alarms(&self) -> bool {
        !self.component.alarms.is_empty()
    }

    /// Whether the author's logic keeps a state of its own: an aggregate's that records
    /// events, where its proto declares none.
    fn keeps_its_own(&self) -> bool {
        let component = &self.component;
        self.kind() == ComponentKind::Aggregate
            && component.state.is_none()
            && !component.events.is_empty()
    }
}

/// The project of `app.aggregate`: the component of that aggregate, or of that
/// name, declared in `files`, as the files listed in the module doc. Paths
/// are relative to the project root.
pub fn scaffold_python(
    descriptor_set: &[u8],
    files: &[&str],
    app: &PythonApp,
) -> Result<Vec<ScaffoldFile>, CodegenError> {
    let units = served_units(descriptor_set, files, app)?;
    let project = Project::new(app, &units);
    let mut out = project.files(descriptor_set, files)?;
    out.extend(units.iter().flat_map(|unit| project.unit_files(unit)));
    out.extend(project.package_markers());
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(crate::headed_files(out))
}

/// The protos whose message types `app`'s project holds: those that declare
/// its component or that they import, never angzarr's own.
pub fn python_protos(
    descriptor_set: &[u8],
    files: &[&str],
    app: &PythonApp,
) -> Result<Vec<String>, CodegenError> {
    let units = served_units(descriptor_set, files, app)?;
    Ok(proto_paths(&units).into_iter().collect())
}

/// Where protoc's modules go in `app`'s project, relative to its root.
pub fn python_modules(app: &PythonApp) -> String {
    format!("src/{}/{GEN}", app.package())
}

/// What `app`'s project serves, of the components declared in `files`.
fn served_units(
    descriptor_set: &[u8],
    files: &[&str],
    app: &PythonApp,
) -> Result<Vec<Unit>, CodegenError> {
    let pool = model::pool_components(descriptor_set)?;
    let components: Vec<Component> = model::components(descriptor_set, files)?
        .into_iter()
        .filter(|c| c.kind != ComponentKind::Ingester)
        .filter(|c| c.aggregate == app.aggregate || c.component_name == app.aggregate)
        .collect();
    // Its own name says which one it is; an aggregate's may be another component's.
    let named = |c: &Component| c.component_name == app.aggregate;
    let components = match components.iter().any(named) {
        true => components.into_iter().filter(named).collect(),
        false => components,
    };
    if components.is_empty() {
        return Err(UseError::PythonNoAggregate {
            aggregate: app.aggregate.clone(),
        }
        .into());
    }
    let units = components
        .into_iter()
        .map(|c| alone(c, &pool, app))
        .collect::<Result<Vec<_>, _>>()?;
    refuse_unwritten_types(&units)?;
    names::refuse(&units)?;
    Ok(units)
}

/// `component`, the one of the project `app`.
fn alone(component: Component, pool: &[Component], app: &PythonApp) -> Result<Unit, CodegenError> {
    let types = Types::of(&component);
    let place = Place {
        package: format!("{}.{GEN}", app.package()),
        home: None,
        logic: component.default_module(),
        again: "angzarr scaffold python --missing".to_string(),
    };
    let served = served(&component, &app.aggregate);
    unit(component, pool, (types, place, served))
}

/// Refuses what [`scaffold_python`] refuses of `app`, and writes nothing.
pub(crate) fn servable(
    descriptor_set: &[u8],
    files: &[&str],
    app: &PythonApp,
) -> Result<(), CodegenError> {
    served_units(descriptor_set, files, app).map(drop)
}

/// Refuses a field of the units' plain types whose own type is none of them
/// ([`reached`]) nor a time, and one that names such a type whole, as a state or an event:
/// one of google's or of angzarr's.
fn refuse_unwritten_types(units: &[Unit]) -> Result<(), UseError> {
    for unit in units {
        for root in roots(unit).iter().filter(|root| !is_plain(root)) {
            for message in naming(unit, root) {
                refuse_unwritten(&message, &|m| is_plain(m))?;
            }
        }
        for message in reached(unit).0 {
            refuse_unwritten(&message, &|m| is_plain(m) || is_time(m))?;
        }
    }
    Ok(())
}

/// Refuses the first field of `message` whose type has no form in Python: a message that
/// is not `written`, or a foreign enum.
fn refuse_unwritten(
    message: &MessageDescriptor,
    written: &dyn Fn(&MessageDescriptor) -> bool,
) -> Result<(), UseError> {
    for field in message.fields() {
        let type_name = match element_kind(&field) {
            Kind::Message(m) if !written(&m) => m.full_name().to_string(),
            Kind::Enum(e) if is_foreign(e.package_name()) => e.full_name().to_string(),
            _ => continue,
        };
        return Err(UseError::PythonTypeUnwritten {
            message: message.full_name().to_string(),
            field: field.name().to_string(),
            type_name,
        });
    }
    Ok(())
}

/// `_gen/_log.py`: how a component logs.
const LOG: &str = include_str!("log.py");

/// The project being written: its app, its units (the first the one it
/// is named for) and what every file of it shares.
struct Project<'a> {
    app: &'a PythonApp,
    units: &'a [Unit],
    /// What it serves, for the docs ([`served`]).
    served: String,
    /// Its package's directory, `src/<package>`.
    src: String,
    /// Its generated package's directory, `src/<package>/_gen`.
    gen_dir: String,
}

impl<'a> Project<'a> {
    fn new(app: &'a PythonApp, units: &'a [Unit]) -> Project<'a> {
        let src = format!("src/{}", app.package());
        Project {
            app,
            units,
            served: units[0].served.clone(),
            gen_dir: format!("{src}/{GEN}"),
            src,
        }
    }

    /// A file of the project, of `unit`'s component.
    fn file(&self, unit: &Unit, path: String, source: String, owner: Owner) -> ScaffoldFile {
        ScaffoldFile::new(
            unit.component.marker.full_name().to_string(),
            path,
            source,
            owner,
        )
    }

    /// The files of the project as a whole: its manifest, entry
    /// points and descriptor module; and the files an earlier scaffold
    /// wrote beside the user's, which this one writes under `_gen`
    /// ([`Owner::Obsolete`]).
    fn files(
        &self,
        descriptor_set: &[u8],
        files: &[&str],
    ) -> Result<Vec<ScaffoldFile>, CodegenError> {
        let (app, served, src, units) = (self.app, self.served.as_str(), &self.src, self.units);
        let gen_dir = &self.gen_dir;
        let file =
            |path: String, source: String, owner: Owner| self.file(&units[0], path, source, owner);
        let mut out = vec![
            file(
                "pyproject.toml".to_string(),
                pyproject(app, served, units),
                Owner::User,
            ),
            file(format!("{src}/__init__.py"), String::new(), Owner::User),
            file(
                format!("{src}/__main__.py"),
                started(app, served, units, Start::Child),
                Owner::User,
            ),
            file(
                format!("{src}/pod.py"),
                started(app, served, units, Start::Pod),
                Owner::User,
            ),
            file(
                format!("{gen_dir}/_version.py"),
                format!(
                    "{GENERATED}\"\"\"The build version {served} reports as its program_version.\"\"\"\n\n__version__ = {:?}\n",
                    app.program_version
                ),
                Owner::Generated,
            ),
            file(
                format!("{gen_dir}/main.py"),
                main_py(app, served, units),
                Owner::Generated,
            ),
            file(
                format!("{gen_dir}/_log.py"),
                format!("{GENERATED}{LOG}"),
                Owner::Generated,
            ),
            file(
                format!("{gen_dir}/_descriptor.py"),
                descriptor_py(&app.program_version, descriptor_set, files, &units[0])?,
                Owner::Generated,
            ),
            file("tests/__init__.py".to_string(), String::new(), Owner::User),
        ];
        // protoc's message types, written after these: each module's pb2 and
        // its stub.
        for proto in proto_paths(units) {
            let module = file_module(&proto).join("/");
            for ext in ["py", "pyi"] {
                out.push(file(
                    format!("{gen_dir}/{module}.{ext}"),
                    String::new(),
                    Owner::External,
                ));
            }
        }
        for moved in ["domain", "logic", "main", "_version", "_descriptor"] {
            out.push(file(
                format!("{src}/{moved}.py"),
                String::new(),
                Owner::Obsolete,
            ));
        }
        Ok(out)
    }

    /// A unit's own files: its logic interface and implementation, its
    /// plain types and its dispatch.
    fn unit_files(&self, unit: &Unit) -> Vec<ScaffoldFile> {
        let (src, gen_dir) = (&self.src, &self.gen_dir);
        let dispatches = dispatch_module(unit).join("/");
        let file =
            |path: String, source: String, owner: Owner| self.file(unit, path, source, owner);
        let module = &unit.place.logic;
        let implementation = file(
            format!("{src}/{module}.py"),
            implementation(unit),
            Owner::User,
        );
        vec![
            file(
                format!("{gen_dir}/logic.py"),
                interface(unit),
                Owner::Generated,
            ),
            implementation,
            file(
                format!("{gen_dir}/domain.py"),
                domain_py(unit),
                Owner::Generated,
            ),
            file(
                format!("{gen_dir}/{dispatches}.py"),
                dispatch(unit),
                Owner::Generated,
            ),
        ]
    }

    /// The `__init__.py` of every package the dispatches are in: `_gen` and
    /// each directory down to a unit's module, each once.
    fn package_markers(&self) -> Vec<ScaffoldFile> {
        let mut packages = BTreeSet::new();
        for unit in self.units {
            let mut path = GEN.to_string();
            packages.insert(path.clone());
            for part in folder(&unit.component.marker) {
                path = format!("{path}/{part}");
                packages.insert(path.clone());
            }
        }
        packages
            .into_iter()
            .map(|dir| {
                let path = format!("{}/{dir}/__init__.py", self.src);
                self.file(
                    &self.units[0],
                    path,
                    GENERATED.to_string(),
                    Owner::Generated,
                )
            })
            .collect()
    }
}

/// `component` with what its kind needs beside it, from the descriptor set's
/// `pool`: what a policy or a reactor sends, exactly its `sends` (decision 14.126), and,
/// when a command it sends can refuse, its refusal path; a projector's sources.
/// Refused: one that sends what the client has no output for.
fn unit(
    component: Component,
    pool: &[Component],
    (types, place, served): (Rc<Types>, Place, String),
) -> Result<Unit, CodegenError> {
    let delete = component.deletes().then_some(model::DELETE_STREAM);
    let unaddressed = component.shared.iter().map(MessageDescriptor::full_name);
    if let Some(sends) = unaddressed.chain(delete).next() {
        return Err(UseError::PythonUnsendable {
            component: component.marker.full_name().to_string(),
            sends: sends.to_string(),
        }
        .into());
    }
    let answers_with: Vec<MessageDescriptor> = sent(&component, pool)
        .filter(|(_, input)| !component.sets_alarm(input))
        .map(|(_, input)| input.message.clone())
        .collect();
    let of_arm = |arm: Arm| {
        let mut of_arm: Vec<MessageDescriptor> = Vec::new();
        for message in &answers_with {
            if arm_of(message, pool) == arm && !of_arm.contains(message) {
                of_arm.push(message.clone());
            }
        }
        of_arm
    };
    let sources = match component.kind {
        ComponentKind::Projector => component.sources.clone(),
        _ => Vec::new(),
    };
    Ok(Unit {
        name: component.component_name.clone(),
        compensations: compensations(&component, pool).cloned().collect(),
        refusal: RefusalPath::of(returnable(&component, pool)),
        commands: of_arm(Arm::Command),
        sent_facts: of_arm(Arm::Fact),
        answers_with,
        component,
        place,
        types,
        served,
        sources,
    })
}

/// The arm that `message`, an input of an aggregate of `pool`, is sent in.
fn arm_of(message: &MessageDescriptor, pool: &[Component]) -> Arm {
    (aggregate_inputs(pool))
        .find(|input| input.message == *message)
        .map_or(Arm::Command, Arm::of)
}

/// Every input of the aggregates of `pool`: what an event handler may send.
fn aggregate_inputs(pool: &[Component]) -> impl Iterator<Item = &Input> {
    (pool.iter())
        .filter(|c| c.kind == ComponentKind::Aggregate)
        .flat_map(|c| &c.inputs)
}

/// What `component` is, for the docs: `the player aggregate`, an aggregate by the name
/// `aggregate`; `the policy-table-player policy`.
fn served(component: &Component, aggregate: &str) -> String {
    let name = &component.component_name;
    match component.kind {
        ComponentKind::Aggregate => format!("the {aggregate} aggregate"),
        ComponentKind::Projector => format!("the {name} projector"),
        ComponentKind::Policy => format!("the {name} policy"),
        ComponentKind::Reactor => format!("the {name} reactor"),
        ComponentKind::Ingester => unreachable!("no project has an ingester"),
    }
}

/// `served` with its first letter upper-cased.
fn capital(served: &str) -> String {
    let mut chars = served.chars();
    chars
        .next()
        .map(|c| c.to_ascii_uppercase().to_string() + chars.as_str())
        .unwrap_or_default()
}

/// The module of `unit`'s dispatch, by its parts under `_gen`: in the folder of its own,
/// or beside its message types.
fn dispatch_module(unit: &Unit) -> Vec<String> {
    if unit.place.home.is_some() {
        return unit.place.module("dispatch");
    }
    let mut module = folder(&unit.component.marker);
    module.push(format!("{}_angzarr", snake(&unit.component.name)));
    module
}

/// Whether the client ships `message`'s pb2 module.
fn is_the_clients(message: &MessageDescriptor) -> bool {
    FRAMEWORK_PACKAGES.contains(&message.package_name())
}

/// The pb2 alias the dispatch imports a message's module as: `_t` for the client's
/// own types, `_s` for the scheduler's, and for any other its whole path, as two packages may each have a file of one name.
fn alias(message: &MessageDescriptor) -> String {
    if is_the_clients(message) {
        let scheduler = message.package_name() == SCHEDULER;
        return if scheduler { "_s" } else { "_t" }.to_string();
    }
    names::module_alias(&names::pb2_module(message))
}

/// The messages the plain types start from: an aggregate's state, inputs,
/// what they emit and refuse, and its events; the events a handler follows, the
/// commands and facts it sends and the refusals its callback is handed.
fn roots(unit: &Unit) -> Vec<MessageDescriptor> {
    let component = &unit.component;
    let mut roots: Vec<MessageDescriptor> = component.state.iter().cloned().collect();
    for input in &component.inputs {
        roots.push(input.message.clone());
        roots.extend(input.emits.iter().cloned());
        roots.extend(input.refuses.iter().cloned());
    }
    roots.extend(component.events.iter().cloned());
    roots.extend(unit.commands.iter().cloned());
    roots.extend(unit.sent_facts.iter().cloned());
    if let Some(path) = &unit.refusal {
        roots.extend(path.refusals.iter().cloned());
    }
    roots
}

/// The messages in which `unit`'s protos name `root`: the ones nested in its component
/// (`Keeps`) and in a command or fact that it takes or sends (`Emits`), at any depth,
/// that have a field of it.
fn naming(unit: &Unit, root: &MessageDescriptor) -> Vec<MessageDescriptor> {
    let of = |field: prost_reflect::FieldDescriptor| match element_kind(&field) {
        Kind::Message(m) => m.full_name() == root.full_name(),
        _ => false,
    };
    let inputs = unit.component.inputs.iter().map(|input| &input.message);
    let outer = std::iter::once(&unit.component.marker).chain(inputs);
    let mut within: Vec<_> = outer.chain(&unit.commands).cloned().collect();
    let mut naming = Vec::new();
    while let Some(message) = within.pop() {
        within.extend(message.child_messages());
        if message.fields().any(of) {
            naming.push(message);
        }
    }
    naming
}

/// A field's kind, a map's by its value.
fn element_kind(field: &prost_reflect::FieldDescriptor) -> Kind {
    match field.kind() {
        Kind::Message(entry) if entry.is_map_entry() => entry.map_entry_value_field().kind(),
        kind => kind,
    }
}

/// Whether `package` is angzarr's own or one of google's.
fn is_foreign(package: &str) -> bool {
    FRAMEWORK_PACKAGES.contains(&package) || package.starts_with("google.")
}

/// Whether `message` may be a plain type: any but a foreign one, the scheduler's, and
/// those of angzarr's that a field may hold ([`HELD`]).
fn is_plain(message: &MessageDescriptor) -> bool {
    !is_foreign(message.package_name())
        || message.package_name() == SCHEDULER
        || HELD.contains(&message.full_name())
}

/// Whether `message` is a time or a span, which Python has types of its own for.
fn is_time(message: &MessageDescriptor) -> bool {
    [model::TIMESTAMP, model::DURATION].contains(&message.full_name())
}

/// Every message and enum of the unit's plain types, every one its
/// [`roots`] reach, in the order they are reached, each once by its full
/// name (a policy's target commands are read from a pool of their own); each
/// message one that may be ([`is_plain`]).
fn reached(unit: &Unit) -> (Vec<MessageDescriptor>, Vec<EnumDescriptor>) {
    let mut messages: Vec<MessageDescriptor> = Vec::new();
    let mut enums: Vec<EnumDescriptor> = Vec::new();
    let mut queue = roots(unit);
    let mut i = 0;
    while i < queue.len() {
        let message = queue[i].clone();
        i += 1;
        if messages
            .iter()
            .any(|m| m.full_name() == message.full_name())
            || !is_plain(&message)
        {
            continue;
        }
        for field in message.fields() {
            match element_kind(&field) {
                Kind::Message(m) => queue.push(m),
                Kind::Enum(e)
                    if !is_foreign(e.package_name())
                        && !enums.iter().any(|known| known.full_name() == e.full_name()) =>
                {
                    enums.push(e)
                }
                _ => {}
            }
        }
        messages.push(message);
    }
    (messages, enums)
}
