//! An angzarr-embedded application's startup, generated from its protos
//! and its host config (`angzarr scaffold app`):
//!
//! - the user's, written once and never rewritten: `angzarr.yaml`, only where the
//!   application has one or needs one (a component in another language, or a setting
//!   that is said there, [`AppSeed`]), the host config, seeded from the [`AppSeed`] (which component runs in
//!   which language, what is exposed, the retry and store settings) and the
//!   user's to edit from then on; `Cargo.toml`, the crate's manifest, with
//!   angzarr-embedded pinned at [`ANGZARR_EMBEDDED_REV`] (an existing one
//!   judged against it for drift) and the `dev` and `test` profiles of
//!   this repository's root (the app's own crates at opt-level 0, its
//!   dependencies at 2, no debug info), the app's to change, and no
//!   `release` profile, the app's own choice; `src/lib.rs`, the application's parts,
//!   for its main, its tests and any other program of it (the generated code,
//!   included by `angzarr_embedded::include_generated!()`, and a module per in-process
//!   component's implementation); `src/main.rs` (an async `main` running
//!   the host with that library's `Components`, a value for each of the
//!   in-process components); and, beside a config, `src/driver.rs`, what the
//!   application does once it is up, which without one stands in `main` itself,
//!   between `angzarr_app::on_file(..).with(..).start()` and `stop()`;
//! - the CLI's, rewritten on every run from the protos, the host config
//!   and the manifest as they are on disk: `build.rs` (one call,
//!   `angzarr_build::generate()`), which writes the generated code every build.
//!
//! Every component is listed in the config, in-process policies and
//! projectors too, each by its name from the protos
//! ([`crate::component_names`]) and with its `kind`. The config is read
//! through angzarr-embedded-host-config, the schema angzarr-embedded-host
//! runs: stamped `schema_version`, read strictly, so an unknown key or
//! value, or a missing `kind`, is refused with the reader's error naming
//! its key path ([`AppError::Config`]).
//! [`lint_app`] checks it against the protos, and [`app`] refuses to
//! generate from one that has lints. Pure, as the rest of the crate:
//! descriptors and the config's text in, files out.

use std::fmt;
use std::path::Path;

use angzarr_embedded_host_config::angzarr_yaml::{self, Value};
use angzarr_embedded_host_config::{
    ComponentConfig, ComponentKindConfig as Kind, Expose, FILE_NAME, HostConfig, KEY, Language,
    Languages, Placement, Unplaced,
};
use angzarr_proto::v1::AngzarrReason;
use coded_diagnostic::{Arg, Diagnostic, Report, code};
use serde::Deserialize;

use crate::common::snake;
use crate::error::{AppError, CodegenError, text, texts};
use crate::model::{self, Component, ComponentKind};
use crate::scaffold::{Owner, ScaffoldFile, application};
use crate::warnings::Warning;

// What a scaffolded application calls and the pinned commits below do not have yet.
// A gate (scripts/scaffold-pins.sh) holds this to them: a call is listed in the commit
// that adds it, and the next change after that one is on main moves the pins and empties
// the list.
// not-at-the-pins: angzarr_scheduler::package
/// The angzarr-embedded commit a generated application's `Cargo.toml` pins
/// (its kernel, which re-exports the diagnostics, its markup and its host): the one this generator's output is
/// written against.
pub const ANGZARR_EMBEDDED_REV: &str = "f8085305fc7b13416be04cda1f11c0ca11d7fd47";
/// Where [`ANGZARR_EMBEDDED_REV`] is fetched from.
pub const ANGZARR_EMBEDDED_GIT: &str = "https://github.com/angzarr-io/angzarr";
/// Where angzarr-build is fetched from when a seed names no other source.
pub const ANGZARR_BUILD_GIT: &str = "https://github.com/angzarr-io/angzarr";
/// The angzarr-build commit a generated application's `Cargo.toml` pins for
/// its build script: a full hash of a commit already on this repository's
/// main (a test holds it to that), since a commit cannot name itself. A
/// change to what the generated build script calls moves it, in a later
/// commit, to a pushed commit that has the change; a release moves it to
/// the release's commit.
pub const ANGZARR_BUILD_REV: &str = "f8085305fc7b13416be04cda1f11c0ca11d7fd47";

/// From how far a command may reach an aggregate through the host's listener
/// (the host config's `expose`). An aggregate that says none is reached as far as the
/// host's port is, so where one is given another is kept back by `expose: none`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Exposure {
    /// `expose: loopback`: from this machine.
    Loopback,
    /// `expose: ip`: from the network.
    Ip,
}

/// The `retry` keys a seed sets; each unset one is left to the host's
/// default and not written.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct RetrySeed {
    /// `max_retries`.
    pub max_retries: Option<u32>,
    /// `max_race_runs`: the race re-run cap, the first run included; at
    /// least 1 (the host refuses 0 when it loads the config).
    pub max_race_runs: Option<std::num::NonZeroU32>,
}

/// What `angzarr scaffold app` writes a new host config and manifest from.
/// Used only when they do not exist: an existing `angzarr.yaml` or
/// `Cargo.toml` is the user's, and the generated files follow it, not the
/// seed.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct AppSeed {
    /// The application's name, for the prose and, made a crate name, its
    /// package's.
    pub name: String,
    /// The protos' include directories, as the build script names them; none where
    /// the application's protos are all those below its [`PROTO_DIR`], and its build
    /// script names neither.
    pub includes: Vec<String>,
    /// The language of each component not in Rust, by its name in the
    /// application (its `component_name`), an aggregate's
    /// also by its aggregate: a Python one is served by a child process, the
    /// project of `angzarr scaffold python` (`dir` and its
    /// `angzarr-<project>` entry point). Every other component is Rust, in
    /// process.
    pub languages: Vec<(String, String)>,
    /// The components exposed through the host's listener, by name, and
    /// how far; where there is any, every other aggregate is kept back.
    pub expose: Vec<(String, Exposure)>,
    /// The `retry` keys to write.
    pub retry: RetrySeed,
    /// `store.in_memory: true`, else the default SQLite file.
    pub in_memory: bool,
    /// The manifest's angzarr-build build-dependency, a TOML value (`{ path
    /// = ".." }`); `None` is [`ANGZARR_BUILD_GIT`] at [`ANGZARR_BUILD_REV`].
    pub angzarr_build: Option<String>,
    /// The library crate whose domain layer the application uses, written
    /// into the manifest (`[package.metadata.angzarr.domain]`); `None`, the
    /// application generates its own.
    pub domain: Option<DomainCrate>,
}

impl AppSeed {
    /// Whether the application needs an `angzarr.yaml`: a component in another language,
    /// one that is exposed, or a retry setting is said there. Any other is started by
    /// its `main` alone (ruling 637).
    fn needs_config(&self) -> bool {
        self.languages
            .iter()
            .any(|(_, language)| language != "rust")
            || !self.expose.is_empty()
            || self.retry != RetrySeed::default()
    }
}

/// A domain layer another crate generates, which an application uses
/// instead of generating its own: the manifest's
/// `[package.metadata.angzarr.domain]`, `crate` and `wire`. Its generated
/// code names `<path>::domain` as `crate::domain` and `wire` as `crate::wire`,
/// and has the adapters, descriptors and `Components` alone beside them. The crate must
/// be a dependency of the application, and generated from the same protos.
#[derive(Clone, PartialEq, Eq, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DomainCrate {
    /// The crate's path, as Rust names it (`examples_proto`): its `domain`
    /// module is the domain layer.
    #[serde(rename = "crate")]
    pub path: String,
    /// Its wire types' module (`examples_proto::v1`), as the application's
    /// `crate::wire`; `None`, the application has no `crate::wire`.
    pub wire: Option<String>,
}

/// The startup of the application declared in `files`, paths relative to
/// the crate root: `Cargo.toml`, `src/lib.rs` and `src/main.rs` (the user's) and `build.rs` (the
/// CLI's), and, where it has a host config or the seed needs one, `angzarr.yaml` and
/// `src/driver.rs` (the user's). `config` and
/// `manifest` are the host config and the manifest on disk, when there are
/// ones: the generated files are derived from them (the manifest's
/// [`DomainCrate`]), and the seed's are unused. Refused
/// ([`AppError::Refused`]) when the config, the seed's or the
/// user's, has lints ([`lint_app`]); a manifest that does not read, or
/// whose domain crate is malformed, is [`AppError::Manifest`], and a
/// domain crate's path that is no Rust path
/// [`AppError::DomainPath`]. `in_workspace`, the application lies in a Cargo workspace
/// ([`workspace_member`]), whose root alone has profiles: its manifest gets none, which
/// Cargo would not read.
pub fn app(
    descriptor_set: &[u8],
    files: &[&str],
    seed: &AppSeed,
    config: Option<&str>,
    manifest: Option<&str>,
    in_workspace: bool,
) -> Result<Vec<ScaffoldFile>, CodegenError> {
    let components = model::components(descriptor_set, files)?;
    are_there(&components, seed)?;
    in_python(descriptor_set, files, seed)?;
    let seeded = || crate::headed(FILE_NAME, seeded_config(&components, seed));
    let config_text = match config {
        Some(text) => Some(text.to_string()),
        None => seed.needs_config().then(seeded),
    };
    let host = config_text.as_deref().map(|text| linted(text, &components));
    let host = host.transpose()?;
    // The manifest as this CLI writes it: created when there is none, and
    // what an existing one's pins are judged against.
    let served: Vec<&Component> = in_this_process(&components, host.as_ref()).collect();
    let uses = Uses {
        alarms: sets_alarms(&served),
        googles: imports_googles(descriptor_set, files)?,
        profiles: !in_workspace,
    };
    let manifest_text = self::manifest(seed, &uses);
    let manifest_text = crate::headed("Cargo.toml", manifest_text);
    let domain = match manifest {
        Some(text) => manifest_domain(text)?,
        None => seed.domain.clone(),
    };
    if let Some(domain) = &domain {
        for path in std::iter::once(&domain.path).chain(&domain.wire) {
            if syn::parse_str::<syn::Path>(path).is_err() {
                return Err(AppError::DomainPath { path: path.clone() }.into());
            }
        }
    }
    let library = match manifest {
        Some(text) => library_name(text)?,
        None => None,
    };
    let library = library.unwrap_or_else(|| package_name(&seed.name));
    let library = library.replace('-', "_");
    let user = |path: &str, source: String| {
        ScaffoldFile::new(String::new(), path.to_string(), source, Owner::User)
    };
    let generated = |path: &str, source: String| {
        ScaffoldFile::new(String::new(), path.to_string(), source, Owner::Generated)
    };
    // The host config on disk, the user's, passes through as it is; what
    // is generated here carries the licence header.
    let mut files = vec![
        user("Cargo.toml", manifest_text),
        generated(
            "build.rs",
            crate::headed(".rs", build_script(files, seed, domain.as_ref())),
        ),
        user(
            "src/lib.rs",
            crate::headed(".rs", lib_rs(&seed.name, &served)),
        ),
        user(
            "src/main.rs",
            crate::headed(".rs", main_rs(seed, &library, &served, host.is_some())),
        ),
    ];
    if let Some(config) = config_text {
        files.push(user(FILE_NAME, config));
        files.push(user(
            "src/driver.rs",
            crate::headed(".rs", driver(&seed.name, &components, host.as_ref())),
        ));
    }
    Ok(files)
}

/// Refused: a language that `seed` gives to what none of `components` is called, whether
/// by its own name or by its aggregate's.
fn are_there(components: &[Component], seed: &AppSeed) -> Result<(), AppError> {
    let entries = listed_ones(components);
    let known = |name: &String| {
        let its = |entry: &(&Component, Kind)| entry.0.component_name == *name;
        entries.iter().any(its) || model::owner(components, name).is_some()
    };
    let mut names = seed.languages.iter().map(|(name, _)| name);
    let Some(name) = names.find(|name| !known(name)) else {
        return Ok(());
    };
    let known = entries
        .iter()
        .map(|(component, _)| component.component_name.as_str());
    Err(AppError::NoSuchComponent {
        name: name.clone(),
        known: known.collect::<Vec<_>>().join(", "),
    })
}

/// Refused: a component that `seed` has in Python and that no Python project can serve
/// ([`crate::scaffold_python`]), before a file of the application is written around it.
fn in_python(descriptor_set: &[u8], files: &[&str], seed: &AppSeed) -> Result<(), CodegenError> {
    let python = |(_, language): &&(String, String)| language == "python";
    for (name, _) in seed.languages.iter().filter(python) {
        let app = crate::PythonApp {
            aggregate: name.clone(),
            protos: crate::ProtoInput::Includes,
            program_version: String::new(),
        };
        crate::python::servable(descriptor_set, files, &app)?;
    }
    Ok(())
}

/// The host config `text`, refused where it has lints.
fn linted(text: &str, components: &[Component]) -> Result<HostConfig, AppError> {
    let host = read(FILE_NAME, text)?;
    let mut lints = lint(&host, components).into_iter();
    match lints.next() {
        None => Ok(host),
        Some(first) => Err(AppError::Refused {
            first,
            more: lints.collect(),
        }),
    }
}

/// The domain layer an application's manifest (`Cargo.toml`) names
/// ([`DomainCrate`]), if it names one: what `angzarr_build` reads to name it in the
/// application's generated code.
pub fn manifest_domain_crate(manifest: &str) -> Result<Option<DomainCrate>, CodegenError> {
    Ok(manifest_domain(manifest)?)
}

/// The manifest's `[package.metadata.angzarr.domain]`, if it has one.
fn manifest_domain(text: &str) -> Result<Option<DomainCrate>, AppError> {
    Ok(manifest_angzarr(text)?.and_then(|a| a.domain))
}

/// Whether a package at `path`, from the folder of `manifest`, is in that manifest's
/// workspace: one that it does not leave out by its `exclude`. `None`, it is the
/// manifest of no workspace, or does not read, and one further up may have it.
pub fn workspace_member(manifest: &str, path: &Path) -> Option<bool> {
    #[derive(Deserialize)]
    struct Manifest {
        workspace: Option<Workspace>,
    }
    #[derive(Deserialize)]
    struct Workspace {
        #[serde(default)]
        exclude: Vec<String>,
    }
    let workspace = manifest_as::<Manifest>(manifest).ok()?.workspace?;
    Some(
        !workspace
            .exclude
            .iter()
            .any(|left| path.starts_with(left.trim_start_matches("./"))),
    )
}

/// The dependencies of `fresh`, a manifest that this writes, that `mine`, the author's,
/// has none of the name of in the same table: their lines, each table's under its heading.
pub fn dependencies_lacked(fresh: &str, mine: &str) -> Result<Vec<String>, CodegenError> {
    let mine: toml::Table = manifest_as(mine)?;
    let mut lacked: Vec<String> = Vec::new();
    let mut table = "";
    let mut headed = false;
    for line in fresh.lines() {
        if let Some(heading) = line.strip_prefix('[') {
            (table, headed) = (heading.trim_end_matches(']'), false);
            continue;
        }
        let Some((name, _)) = line.split_once(" = ").filter(|_| !line.starts_with('#')) else {
            continue;
        };
        let has = |table: &toml::Value| table.get(name).is_some();
        if !table.ends_with("dependencies") || mine.get(table).is_some_and(has) {
            continue;
        }
        if !headed {
            lacked.push(format!("[{table}]"));
            headed = true;
        }
        lacked.push(line.to_string());
    }
    Ok(lacked)
}

/// The name of the library in the manifest `text`: its own, or else its package's.
fn library_name(text: &str) -> Result<Option<String>, AppError> {
    #[derive(Deserialize)]
    struct Manifest {
        package: Option<Named>,
        lib: Option<Named>,
    }
    #[derive(Deserialize)]
    struct Named {
        name: Option<String>,
    }
    let manifest: Manifest = manifest_as(text)?;
    let name = |named: Option<Named>| named.and_then(|named| named.name);
    Ok(name(manifest.lib).or_else(|| name(manifest.package)))
}

/// `text`, a manifest, read for what `T` has of it.
fn manifest_as<T: serde::de::DeserializeOwned>(text: &str) -> Result<T, AppError> {
    toml::from_str(text).map_err(|e| AppError::Manifest {
        ext_err_txt: e.message().to_string(),
    })
}

/// The manifest's `[package.metadata.angzarr]`: angzarr-build's own
/// configuration, if it has any.
#[derive(Deserialize)]
struct Angzarr {
    domain: Option<DomainCrate>,
}

/// `text`, a manifest, read for its [`Angzarr`].
fn manifest_angzarr(text: &str) -> Result<Option<Angzarr>, AppError> {
    #[derive(Deserialize)]
    struct Manifest {
        package: Option<Package>,
    }
    #[derive(Deserialize)]
    struct Package {
        metadata: Option<Metadata>,
    }
    #[derive(Deserialize)]
    struct Metadata {
        angzarr: Option<Angzarr>,
    }
    let manifest: Manifest = manifest_as(text)?;
    Ok(manifest
        .package
        .and_then(|p| p.metadata)
        .and_then(|m| m.angzarr))
}

/// The aggregates a host config serves from a child process: every
/// `kind: aggregate` component not in Rust, or given a `launch`, by name.
/// What a build leaves out of the adapters and `Components`.
pub fn remote_aggregates(config: &str) -> Result<Vec<String>, CodegenError> {
    Ok(read(FILE_NAME, config)?
        .components
        .iter()
        .filter(|c| c.kind == Kind::Aggregate && !in_process(c))
        .map(|c| c.name.clone())
        .collect())
}

/// What a host config serves from a child process besides its aggregates:
/// every policy, projector or upcaster not in Rust, or given a `launch`, by
/// name.
pub fn child_components(config: &str) -> Result<Vec<String>, CodegenError> {
    Ok(read(FILE_NAME, config)?
        .components
        .iter()
        .filter(|c| c.kind != Kind::Aggregate && !in_process(c))
        .map(|c| c.name.clone())
        .collect())
}

/// The components of `files` that their application runs in process, by name: every one
/// that its host config, if it has one, gives to no child process, listed or not. What a
/// build's `Components` holds, so that none is left out in silence.
pub fn in_process_components(
    config: Option<&str>,
    descriptor_set: &[u8],
    files: &[&str],
) -> Result<Vec<String>, CodegenError> {
    let components = model::components(descriptor_set, files)?;
    let config = config.map(|text| read(FILE_NAME, text)).transpose()?;
    let served = in_this_process(&components, config.as_ref());
    Ok(served.map(|c| c.component_name.clone()).collect())
}

/// Those of `components` that `config` gives to no child process.
fn in_this_process<'a>(
    components: &'a [Component],
    config: Option<&'a HostConfig>,
) -> impl Iterator<Item = &'a Component> {
    let children: Vec<&ComponentConfig> =
        (config.into_iter().flat_map(|config| &config.components))
            .filter(|c| !in_process(c))
            .collect();
    let elsewhere = move |c: &Component| {
        (children.iter())
            .any(|child| config_kind(c.kind) == Some(child.kind) && child.name == c.component_name)
    };
    let runs = application(components).into_iter();
    runs.filter(move |c| c.kind != ComponentKind::Ingester && !elsewhere(c))
}

/// What [`lint_app`] finds wrong with a host config against the protos,
/// each under the spec key a runtime's host answers for the same condition
/// at start (decision 14.157; reason-keys.md section 10), but the launch
/// lints, which keep this crate's codes. A `kind` is a `ComponentKind`'s
/// name (`COMPONENT_KIND_POLICY`) where the lint names it as its
/// `component_kind`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum AppLint {
    /// A component no component of the protos is: an `aggregate` no aggregate
    /// is named, a `policy` no policy is (`kind` its config kind).
    /// `ANGZARR_REASON_COMPONENT_NOT_DECLARED`.
    UnknownComponent { name: String, kind: String },
    /// Two components of one name, whatever their kinds.
    /// `ANGZARR_REASON_DUPLICATE_COMPONENT`.
    DuplicateComponent { name: String },
    /// A component of the protos (`kind`), by its name, which the config does not
    /// list, and has a word for: any but a reactor.
    /// `ANGZARR_REASON_REGISTERED_NOT_CONFIGURED`.
    Unlisted { component: String, kind: String },
    /// A policy the config lists whose source aggregate no component of the
    /// application owns: nothing would ever trigger it.
    /// `ANGZARR_REASON_INPUT_AGGREGATE_ABSENT`.
    PolicySourceAbsent { policy: String, aggregate: String },
    /// An `expose` on what is not an aggregate: a policy, projector or upcaster
    /// (`kind`). `ANGZARR_REASON_EXPOSED_NOT_AGGREGATE`.
    NotExposable { name: String, kind: String },
    /// A component in a language the host has no launch for, and no
    /// `launch`.
    UnknownLanguage { name: String, language: String },
    /// A `launch` with no program.
    EmptyLaunch { name: String },
}

/// Its code and args (decision 14.37), like every error here.
impl fmt::Display for AppLint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for AppLint {
    fn code(&self) -> &'static str {
        use AngzarrReason as K;
        let key = match self {
            AppLint::UnknownComponent { .. } => K::ComponentNotDeclared,
            AppLint::DuplicateComponent { .. } => K::DuplicateComponent,
            AppLint::Unlisted { .. } => K::RegisteredNotConfigured,
            AppLint::PolicySourceAbsent { .. } => K::InputAggregateAbsent,
            AppLint::NotExposable { .. } => K::ExposedNotAggregate,
            AppLint::UnknownLanguage { .. } => return code!("app-unknown-language"),
            AppLint::EmptyLaunch { .. } => return code!("app-empty-launch"),
        };
        key.as_str_name()
    }

    fn args(&self) -> Vec<(&'static str, Arg)> {
        use angzarr_proto::v1::reason_args as args;
        let named = |pairs: &[(&'static str, &str)]| -> Vec<(&'static str, Arg)> {
            pairs
                .iter()
                .map(|(name, value)| (*name, Arg::from(*value)))
                .collect()
        };
        match self {
            AppLint::UnknownComponent { name, .. } => named(&[(args::COMPONENT, name)]),
            AppLint::DuplicateComponent { name } => {
                named(&[(args::REGISTERED, name), (args::REFUSED, name)])
            }
            AppLint::Unlisted {
                component: name,
                kind,
            }
            | AppLint::NotExposable { name, kind } => {
                named(&[(args::COMPONENT, name), (args::COMPONENT_KIND, kind)])
            }
            AppLint::PolicySourceAbsent { policy, aggregate } => {
                named(&[(args::COMPONENT, policy), (args::AGGREGATE, aggregate)])
            }
            AppLint::EmptyLaunch { name } => texts![name],
            AppLint::UnknownLanguage { name, language } => texts![name, language],
        }
    }
}

/// One value of every lint, for the catalog test, each text field the name
/// of the arg it fills.
pub fn app_lint_samples() -> Vec<Box<dyn Diagnostic>> {
    vec![
        Box::new(AppLint::UnknownComponent {
            name: text("component"),
            kind: text("kind"),
        }),
        Box::new(AppLint::DuplicateComponent {
            name: text("registered"),
        }),
        Box::new(AppLint::Unlisted {
            component: text("component"),
            kind: text("component_kind"),
        }),
        Box::new(AppLint::PolicySourceAbsent {
            policy: text("component"),
            aggregate: text("aggregate"),
        }),
        Box::new(AppLint::NotExposable {
            name: text("component"),
            kind: text("component_kind"),
        }),
        Box::new(AppLint::UnknownLanguage {
            name: text("name"),
            language: text("language"),
        }),
        Box::new(AppLint::EmptyLaunch { name: text("name") }),
    ]
}

/// What `angzarr lint app` found: the config's lints, each a failure, and
/// the protos' declaration warnings, which leave its exit status as it is.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Linted {
    pub lints: Vec<AppLint>,
    pub warnings: Vec<Warning>,
}

/// The lints of `config`, a host config's YAML, against the components the
/// protos declare in `files`, in the config's order and then the protos',
/// and the protos' own warnings ([`crate::warnings`]). A config that does
/// not read as a host config is refused ([`AppError::Config`]), as are
/// declarations the contract forbids.
pub fn lint_app(
    path: &str,
    config: &str,
    descriptor_set: &[u8],
    files: &[&str],
) -> Result<Linted, CodegenError> {
    let components = model::components(descriptor_set, files)?;
    Ok(Linted {
        warnings: crate::warnings::warnings(descriptor_set, files)?,
        lints: lint(&read(path, config)?, &components),
    })
}

// ------------------------------------------------------------ the config

/// `text`, of the file `path`, read as angzarr-embedded-host reads its config: through the
/// schema's loader, strictly, the reader's error kept as the cause.
pub(crate) fn read(path: &str, text: &str) -> Result<HostConfig, AppError> {
    HostConfig::from_yaml(text, path).map_err(|e| AppError::Config {
        path: path.to_string(),
        cause: Report::of(&e),
    })
}

/// Where `component` runs, by the host's own table of built-in languages.
/// One the table lacks is the application's to load, when it starts: to
/// the generator, a child with no default launch.
fn placement(component: &ComponentConfig) -> Result<Placement, Unplaced> {
    let name = &component.language;
    match Languages::builtin().get(name) {
        Some(language) => language.placement(component),
        None => Language::child(name).placement(component),
    }
}

/// In the application's process.
fn in_process(component: &ComponentConfig) -> bool {
    placement(component) == Ok(Placement::InProcess)
}

/// `kind`'s `ComponentKind` name, a `component_kind` arg's value: a
/// config's `aggregate` is `COMPONENT_KIND_AGGREGATE`.
fn kind_name(kind: Kind) -> &'static str {
    use angzarr_proto::v1::ComponentKind as Proto;
    match kind {
        Kind::Aggregate => Proto::Aggregate,
        Kind::Policy => Proto::Policy,
        Kind::Projector => Proto::Projector,
        Kind::Reactor => Proto::Reactor,
        Kind::Upcaster => Proto::Upcaster,
    }
    .as_str_name()
}

/// The kind a component of the protos is listed as in a host config: none for
/// an ingester, which a host config has no kind for.
fn config_kind(kind: ComponentKind) -> Option<Kind> {
    match kind {
        ComponentKind::Aggregate => Some(Kind::Aggregate),
        ComponentKind::Policy => Some(Kind::Policy),
        ComponentKind::Projector => Some(Kind::Projector),
        ComponentKind::Reactor => Some(Kind::Reactor),
        ComponentKind::Ingester => None,
    }
}

/// The component of `components` a config entry of `kind` named `name`
/// lists: none for an upcaster, which no proto declares.
fn listed<'a>(components: &'a [Component], kind: Kind, name: &str) -> Option<&'a Component> {
    components
        .iter()
        .find(|c| config_kind(c.kind) == Some(kind) && c.component_name == name)
}

fn lint(config: &HostConfig, components: &[Component]) -> Vec<AppLint> {
    let mut lints = Vec::new();
    // The aggregates the application has: each listed aggregate's, by the
    // protos' component of its name, or its name.
    let aggregates: Vec<&str> = config
        .components
        .iter()
        .filter(|c| c.kind == Kind::Aggregate)
        .map(|c| {
            listed(components, Kind::Aggregate, &c.name)
                .map_or(c.name.as_str(), |d| d.aggregate.as_str())
        })
        .collect();
    for (i, listed) in config.components.iter().enumerate() {
        if config.components[..i].iter().any(|c| c.name == listed.name) {
            lints.push(AppLint::DuplicateComponent {
                name: listed.name.clone(),
            });
            continue;
        }
        let unknown = || AppLint::UnknownComponent {
            name: listed.name.clone(),
            kind: listed.kind.as_str().to_string(),
        };
        match listed.kind {
            Kind::Aggregate => {
                if self::listed(components, Kind::Aggregate, &listed.name).is_none() {
                    lints.push(unknown());
                }
            }
            // Another name may be one of the program's own (`with_name`); a misspelt
            // one leaves its policy unlisted.
            Kind::Policy => {
                let policy = self::listed(components, Kind::Policy, &listed.name);
                let sources = policy.into_iter().flat_map(|policy| &policy.sources);
                for source in sources.filter(|source| !aggregates.contains(&source.as_str())) {
                    lints.push(AppLint::PolicySourceAbsent {
                        policy: listed.name.clone(),
                        aggregate: source.clone(),
                    });
                }
            }
            // So may a projector's, a reactor's or an upcaster's, which may be written by
            // hand too.
            Kind::Projector | Kind::Reactor | Kind::Upcaster => {}
        }
        if listed.kind != Kind::Aggregate && listed.expose.unwrap_or_default() != Expose::None {
            lints.push(AppLint::NotExposable {
                name: listed.name.clone(),
                kind: kind_name(listed.kind).to_string(),
            });
        }
        match placement(listed) {
            Ok(_) => {}
            Err(Unplaced::EmptyLaunch) => lints.push(AppLint::EmptyLaunch {
                name: listed.name.clone(),
            }),
            Err(Unplaced::NoLaunch) => lints.push(AppLint::UnknownLanguage {
                name: listed.name.clone(),
                language: listed.language.clone(),
            }),
        }
    }
    // As at a start: a reactor may go unlisted.
    let runs = application(components).into_iter();
    for component in runs.filter(|c| c.kind != ComponentKind::Reactor) {
        let named =
            |c: &ComponentConfig, kind| c.kind == kind && c.name == component.component_name;
        let kind = config_kind(component.kind);
        if kind.is_some_and(|kind| !config.components.iter().any(|c| named(c, kind))) {
            lints.push(AppLint::Unlisted {
                component: component.component_name.clone(),
                kind: component.kind.component_kind().to_string(),
            });
        }
    }
    lints
}

// ----------------------------------------------------------- the seed

/// One component's entry in a seeded host config.
struct Entry {
    name: String,
    kind: Kind,
    language: String,
    /// A Python child's project: `dir` and `angzarr-<project>`.
    project: Option<String>,
}

impl Entry {
    /// `component`'s entry, of `kind`, in its seeded language: by its name, an aggregate's
    /// also by its aggregate; its Python project its aggregate's, else its name
    /// (as `scaffold python --component` names it).
    fn of(component: &Component, kind: Kind, seed: &AppSeed) -> Entry {
        let by = if kind == Kind::Aggregate {
            &component.aggregate
        } else {
            &component.component_name
        };
        let language = seed
            .languages
            .iter()
            .find(|(name, _)| name == &component.component_name || name == by)
            .map_or("rust", |(_, language)| language.as_str());
        Entry {
            name: component.component_name.clone(),
            kind,
            language: language.to_string(),
            project: (language == "python").then(|| by.clone()),
        }
    }

    /// An aggregate that the seed exposes and the protos lack, listed for the lint to
    /// name.
    fn unknown(name: &str) -> Entry {
        Entry {
            name: name.to_string(),
            kind: Kind::Aggregate,
            language: "rust".to_string(),
            project: None,
        }
    }

    /// The entry as the config's `component` item, exposed as the seed
    /// says.
    fn value(&self, seed: &AppSeed) -> Value {
        let mut fields = vec![
            pair("name", Value::scalar(&self.name)),
            pair("kind", Value::scalar(self.kind.as_str())),
            pair("language", Value::scalar(&self.language)),
        ];
        if let Some(project) = &self.project {
            fields.push(pair("dir", Value::scalar(project)));
            let entry = Value::scalar(format!("angzarr-{project}"));
            fields.push(pair("entry", Value::Seq(vec![entry])));
        }
        if let Some(how) = self.exposed(seed) {
            fields.push(pair("expose", Value::scalar(how.as_str())));
        }
        Value::Map(fields)
    }

    /// What it says of `expose`: how far the seed has it reached; of an aggregate that the
    /// seed leaves out while it names another, that it is not.
    fn exposed(&self, seed: &AppSeed) -> Option<Expose> {
        match seed.expose.iter().find(|(name, _)| *name == self.name) {
            Some((_, Exposure::Loopback)) => Some(Expose::Loopback),
            Some((_, Exposure::Ip)) => Some(Expose::Ip),
            None if self.kind == Kind::Aggregate && !seed.expose.is_empty() => Some(Expose::None),
            None => None,
        }
    }
}

/// The host config a seed makes for `components` ([`seeded_entries`]),
/// then `retry` with the keys seeded, and `store`; stamped at the current
/// version.
fn seeded_config(components: &[Component], seed: &AppSeed) -> String {
    let header = format!(
        "# The host config of {}: every component, its kind, the language it\n\
         # is written in and, for one served by a child process, how it is\n\
         # launched. Written once by `angzarr scaffold app` and yours from then\n\
         # on: each run rewrites build.rs alone. `main` gives each component\n\
         # that no child process serves, a reactor too, which needs no entry here;\n\
         # src/lib.rs and src/main.rs are written once and are yours. `angzarr lint app`\n\
         # checks it against the protos. Its shape is versioned by `{KEY}`.\n",
        seed.name
    );
    let entries = seeded_entries(components, seed)
        .iter()
        .map(|entry| entry.value(seed))
        .collect();
    let current = angzarr_embedded_host_config::CURRENT.to_string();
    let mut root = vec![
        pair(KEY, Value::scalar(&current)),
        pair("component", Value::Seq(entries)),
    ];
    let retry: Vec<(String, Value)> = [
        ("max_retries", seed.retry.max_retries),
        (
            "max_race_runs",
            seed.retry.max_race_runs.map(|runs| runs.get()),
        ),
    ]
    .into_iter()
    .filter_map(|(key, value)| value.map(|v| pair(key, Value::scalar(v.to_string()))))
    .collect();
    if !retry.is_empty() {
        root.push(pair("retry", Value::Map(retry)));
    }
    let store = if seed.in_memory {
        pair("in_memory", Value::scalar("true"))
    } else {
        pair("path", Value::scalar("angzarr.db"))
    };
    root.push(pair("store", Value::Map(vec![store])));
    // Collections of scalars nested three deep (a component's `entry`) are
    // written on one line.
    header + &angzarr_yaml::write(&Value::Map(root), 3)
}

/// A key and its value, as a map's field.
fn pair(key: &str, value: Value) -> (String, Value) {
    (key.to_string(), value)
}

/// The components of `components` that a seeded config lists, in its order: every
/// aggregate, policy and projector; no reactor, which may go unlisted, and no ingester,
/// which the config has no word for.
fn listed_ones(components: &[Component]) -> Vec<(&Component, Kind)> {
    let runs = application(components);
    let of = |kind| {
        let its = runs
            .iter()
            .filter(move |c| config_kind(c.kind) == Some(kind));
        its.map(move |c| (*c, kind)).collect::<Vec<_>>()
    };
    [Kind::Aggregate, Kind::Policy, Kind::Projector]
        .into_iter()
        .flat_map(of)
        .collect()
}

/// The entries a seed makes for `components`: each that is listed ([`listed_ones`]), in
/// Rust or in the language that the seed says; then each exposure naming nothing listed,
/// for the lint to name.
fn seeded_entries(components: &[Component], seed: &AppSeed) -> Vec<Entry> {
    let listed = listed_ones(components).into_iter();
    let mut entries: Vec<Entry> = listed.map(|(c, kind)| Entry::of(c, kind, seed)).collect();
    for (name, _) in &seed.expose {
        if !entries.iter().any(|e| &e.name == name) {
            entries.push(Entry::unknown(name));
        }
    }
    entries
}

/// `name` as a Cargo package name: ASCII letters and digits kept, lower
/// case, every other run of characters one `-`.
fn package_name(name: &str) -> String {
    let mut out = String::new();
    for c in name.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
        } else if !out.is_empty() && !out.ends_with('-') {
            out.push('-');
        }
    }
    out.trim_end_matches('-').to_string()
}

/// What only some applications have in their manifest.
struct Uses {
    /// The scheduler, where a component sets alarms.
    alarms: bool,
    /// prost's own types, where a message holds one of Google's, such as a time.
    googles: bool,
    /// Its own profiles, where it is in no workspace.
    profiles: bool,
}

/// Whether one of `files` imports Google's types.
fn imports_googles(descriptor_set: &[u8], files: &[&str]) -> Result<bool, CodegenError> {
    let read = crate::files_read(descriptor_set)?;
    let mut own = read
        .iter()
        .filter(|file| files.contains(&file.name.as_str()));
    Ok(own.any(|file| (file.imports.iter()).any(|name| name.starts_with("google/protobuf/"))))
}

/// The seed's manifest: angzarr-embedded's crates and angzarr-proto (the
/// wire types name io.angzarr.v1's messages as its) at
/// [`ANGZARR_EMBEDDED_REV`], prost and tokio, angzarr-build for the build
/// script, and, outside a workspace, [`PROFILES`]; and what else the application `uses`.
fn manifest(seed: &AppSeed, uses: &Uses) -> String {
    let embedded =
        format!("{{ git = \"{ANGZARR_EMBEDDED_GIT}\", rev = \"{ANGZARR_EMBEDDED_REV}\" }}");
    let tested = format!(
        "{{ git = \"{ANGZARR_EMBEDDED_GIT}\", rev = \"{ANGZARR_EMBEDDED_REV}\", \
         features = [\"test-support\"] }}"
    );
    let build = seed.angzarr_build.clone().unwrap_or_else(|| {
        format!("{{ git = \"{ANGZARR_BUILD_GIT}\", rev = \"{ANGZARR_BUILD_REV}\" }}")
    });
    let scheduler = match uses.alarms {
        true => format!(
            "# The alarms that a policy sets, and the clock that they go off by.\n\
             angzarr-scheduler = {embedded}\n"
        ),
        false => String::new(),
    };
    let googles = match uses.googles {
        true => {
            "# google.protobuf's types, which the wire types hold as prost's.\n\
                 prost-types = \"0.14\"\n"
        }
        false => "",
    };
    format!(
        "# The manifest of {name} on angzarr-embedded. Written once by `angzarr\n\
         # scaffold app` and yours from then on: add your logic's dependencies.\n\
         [package]\n\
         name = \"{package}\"\n\
         version = \"0.1.0\"\n\
         edition = \"2024\"\n\
         publish = false\n\
         {domain}\
         \n\
         [dependencies]\n\
         angzarr-app = {embedded}\n\
         angzarr-embedded = {embedded}\n\
         # The wire types name io.angzarr.v1's messages as this crate's.\n\
         angzarr-proto = {embedded}\n\
         {scheduler}\
         prost = \"0.14\"\n\
         {googles}\
         # The App is async, on the caller's runtime: tokio's.\n\
         tokio = {{ version = \"1\", features = [\"macros\", \"rt-multi-thread\"] }}\n\
         # The log of the application and of angzarr, which its main writes to stderr.\n\
         tracing-subscriber = {{ version = \"0.3\", default-features = false, features = [\"fmt\"] }}\n\
         \n\
         # For the tests of your logic: `angzarr_embedded::testing`.\n\
         [dev-dependencies]\n\
         angzarr-embedded = {tested}\n\
         \n\
         [build-dependencies]\n\
         angzarr-build = {build}\n\
         {profiles}",
        name = seed.name,
        package = package_name(&seed.name),
        domain = seed.domain.as_ref().map(domain_table).unwrap_or_default(),
        profiles = if uses.profiles { PROFILES } else { "" },
    )
}

/// A generated manifest's profiles: this repository's root `dev` and
/// `test` profiles, repeated (the owner's ruling), so a generated app builds
/// as fast as this workspace does; no `release` profile, the app's own.
const PROFILES: &str = "\n\
# Fast dev and test builds: the app's own crates at opt-level 0, every\n\
# dependency at opt-level 2, built once and reused, and no debug info.\n\
# These profiles are the app's: change them as it needs. Release is\n\
# left to the app.\n\
[profile.dev]\n\
opt-level = 0\n\
debug = 0\n\
strip = true\n\
incremental = true\n\
\n\
[profile.dev.package.\"*\"]\n\
opt-level = 2\n\
\n\
[profile.test]\n\
opt-level = 0\n\
debug = 0\n\
strip = true\n\
incremental = true\n\
\n\
[profile.test.package.\"*\"]\n\
opt-level = 2\n";

/// The manifest's table naming `domain`, a blank line before it.
fn domain_table(domain: &DomainCrate) -> String {
    let wire = domain
        .wire
        .as_ref()
        .map(|w| format!("wire = {w:?}\n"))
        .unwrap_or_default();
    format!(
        "\n# The domain layer is {path}'s (its `domain` module), not generated\n\
         # here: add {path} to [dependencies].\n\
         [package.metadata.angzarr.domain]\n\
         crate = {path:?}\n{wire}",
        path = domain.path
    )
}

/// The generated build script: `angzarr_build::generate()`, or, where the
/// application's protos are not all that `proto/` holds, the same by a builder that
/// names each and the directories that they are read from.
fn build_script(files: &[&str], seed: &AppSeed, domain: Option<&DomainCrate>) -> String {
    let doc = match domain {
        None => String::new(),
        Some(domain) => format!(
            "\n//! The wire types and the domain layer are {}'s (Cargo.toml's\n\
             //! [package.metadata.angzarr.domain]).",
            domain.path
        ),
    };
    let call = match seed.includes.is_empty() {
        true => "angzarr_build::generate()".to_string(),
        false => {
            let steps = (seed.includes.iter()).filter(|dir| *dir != PROTO_DIR);
            let steps = steps.map(|dir| format!("\n        .include({dir:?})"));
            let protos = (files.iter()).map(|file| format!("\n        .proto({file:?})"));
            let steps: String = steps.chain(protos).collect();
            format!("angzarr_build::Generation::new(){steps}\n        .generate()")
        }
    };
    format!(
        "// @generated by `angzarr scaffold app`. Do not edit: every run rewrites it.\n\
         \n\
         //! The application's generated code, made from its protos, and its angzarr.yaml\n\
         //! if it has one, at every build. A crate with a build script of its own makes this call from it\n\
         //! instead of running `angzarr scaffold app`, which would rewrite it.{doc}\n\
         \n\
         fn main() -> Result<(), angzarr_build::BuildError> {{\n    \
             {call}\n\
         }}\n"
    )
}

/// The directory of a crate's own protos, beside its Cargo.toml: what
/// `angzarr_build::generate()` reads.
pub const PROTO_DIR: &str = "proto";

/// How a command is sent to the first aggregate of `served`, in lines that start with
/// `doc`; nothing where there is none.
fn commands(served: &[&Component], doc: &str) -> String {
    (served.iter())
        .find(|c| c.kind == ComponentKind::Aggregate)
        .map(|c| {
            format!(
                "\n{doc} Its commands: `{}Client::new(app)`, then the function named after\n\
                 {doc} the command, a step for each of its fields, and `send(id)`.",
                c.name
            )
        })
        .unwrap_or_default()
}

/// The user's driver, which waits until its author has more for it.
fn driver(name: &str, components: &[Component], config: Option<&HostConfig>) -> String {
    let served: Vec<&Component> = in_this_process(components, config).collect();
    let commands = commands(&served, "//!");
    format!(
        "//! What {name} does once it is up: its parts do their work until Ctrl-C or SIGTERM\n\
         //! ends it. Written once by `angzarr scaffold app` and yours.{commands}\n\
         //! A stream is read by `app.read_stream(&root).await`.\n\
         \n\
         use angzarr_app::{{App, AppError}};\n\
         \n\
         pub async fn drive(app: &App) -> Result<(), AppError> {{\n    \
             let _ = app;\n    \
             app.terminated()?.await;\n    \
             Ok(())\n\
         }}\n"
    )
}

/// Whether one of `served` sets alarms, which go off by the scheduler alone.
fn sets_alarms(served: &[&Component]) -> bool {
    served.iter().any(|component| !component.alarms.is_empty())
}

/// The user's library, written once: the application's generated code, included by
/// `angzarr_embedded::include_generated!()`, and a module per implementation of a
/// component that is `served` in process (each that no child serves).
fn lib_rs(name: &str, served: &[&Component]) -> String {
    let modules = modules(served).into_iter();
    let modules: String = modules.map(|m| format!("pub mod {m};\n")).collect();
    let modules = match modules.is_empty() {
        true => modules,
        false => format!("\n{modules}"),
    };
    format!(
        "//! {name} on angzarr-embedded: its parts, which its program (main.rs) starts. A\n\
         //! second program of yours and a test in `tests` use them from here too. Written\n\
         //! once by `angzarr scaffold app` and yours from then on: add your modules here, and\n\
         //! give a new component to `Components` in main.rs too.\n\
         //! The generated layer (the wire types, the domain layer, the adapters and\n\
         //! `Components`, a value for each component) is one file that build.rs writes every\n\
         //! build.\n\
         \n\
         angzarr_embedded::include_generated!();\n\
         {modules}"
    )
}

/// The modules of the implementations of `served`, in order.
fn modules(served: &[&Component]) -> Vec<String> {
    let mut modules: Vec<String> = served.iter().map(|c| c.default_module()).collect();
    modules.sort_unstable();
    modules.dedup();
    modules
}

/// The line, or lines, that take `names` from the crate `library`, as rustfmt has them.
fn using(library: &str, names: &[String]) -> String {
    const WIDTH: usize = 100;
    let one = match names {
        [name] => format!("use {library}::{name};\n"),
        names => format!("use {library}::{{{}}};\n", names.join(", ")),
    };
    if one.trim_end().len() <= WIDTH {
        return one;
    }
    let mut lines = vec!["   ".to_string()];
    for name in names {
        let last = lines.last_mut().expect("it starts with one");
        match last.len() + name.len() + " ,".len() <= WIDTH {
            true => *last += &format!(" {name},"),
            false => lines.push(format!("    {name},")),
        }
    }
    format!("use {library}::{{\n{}\n}};\n", lines.join("\n"))
}

/// The user's main, written once: an async `main` that starts the components `served`
/// in process, which are `library`'s, by the host config that the application has where
/// it is `configured`, or without one.
fn main_rs(seed: &AppSeed, library: &str, served: &[&Component], configured: bool) -> String {
    let mut taken = vec!["Components".to_string()];
    taken.extend(modules(served));
    let taken = using(library, &taken);
    let given = served.iter().map(|c| {
        let field = snake(&c.name);
        // An aggregate's is its state, which gets fields; as the scaffold wrote any
        // other, it is a unit.
        let made = match c.kind {
            ComponentKind::Aggregate => "::default()",
            _ => "",
        };
        let value = format!("{}::{}{made}", c.default_module(), c.default_impl());
        format!("            {field}: {value},\n")
    });
    let given = match given.collect::<String>() {
        none if none.is_empty() => none,
        given => format!("\n{given}        "),
    };
    let package = match sets_alarms(served) {
        true => {
            "        // The alarms that a policy sets go off by it.\n        \
                 .with_package(angzarr_scheduler::package)\n"
        }
        false => "",
    };
    let on = match seed.in_memory && !configured {
        true => "angzarr_app::in_memory()",
        false => "angzarr_app::on_file(\"angzarr.yaml\")",
    };
    let what = match configured {
        true => {
            "the Rust components in this process, every other one\n\
             //! that angzarr.yaml lists in a child process of its own"
        }
        false => "one program in Rust",
    };
    let (does, call, driver, work) = match configured {
        true => (
            "[`driver`]",
            "driver::drive(&app)",
            "mod driver;\n\n",
            String::new(),
        ),
        false => ("[`work`]", "work(&app)", "", work(served)),
    };
    let facts = match sets_alarms(served) {
        true => "nothing refuses, such as that an\n/// alarm went off.",
        false => "nothing refuses.",
    };
    format!(
        "//! {name} on angzarr-embedded, {what}. Written once by `angzarr\n\
         //! scaffold app` and yours from then on. Its parts are the library's (lib.rs).\n\
         \n\
         {taken}\
         \n\
         {driver}\
         /// Starts the application, does its {does}, and stops it, however that ended. Each\n\
         /// of its settings is a variable's (the database's is `ANGZARR_STORE_PATH`), or\n\
         /// what angzarr.yaml says, if there is one, or the default. What else can be said of\n\
         /// a start is in angzarr_app's documentation.\n\
         ///\n\
         /// Where `ANGZARR_LISTEN` names a port, as `127.0.0.1:50051` does, a client in another\n\
         /// program reaches it there, and whoever runs it at that of `ANGZARR_MANAGEMENT_LISTEN`.\n\
         /// **Warning:** nothing there is encrypted, and nobody is asked who they are: whoever\n\
         /// reaches it sends commands, and facts too, which {facts}\n\
         ///\n\
         /// Its log goes to stderr: the warnings of angzarr, and a line of yours by `tracing`.\n\
         /// `ANGZARR_LOG` says from which level on: `error`, `warn`, `info` (the default), `debug`\n\
         /// or `trace`.\n\
         #[tokio::main]\n\
         async fn main() -> Result<(), angzarr_app::AppError> {{\n    \
             // The log, on stderr, from the level that ANGZARR_LOG names on.\n    \
             let least = std::env::var(\"ANGZARR_LOG\").unwrap_or_default();\n    \
             let least = if least.is_empty() {{ \"info\" }} else {{ &least }};\n    \
             let least: tracing_subscriber::filter::LevelFilter = least.parse()?;\n    \
             let log = tracing_subscriber::fmt().with_max_level(least);\n    \
             let log = log.without_time().with_ansi(false);\n    \
             log.with_writer(std::io::stderr).init();\n    \
             let app = {on}\n        \
                 .env(std::env::vars_os())\n        \
                 .with(Components {{{given}}})\n\
         {package}        \
                 .start()\n        \
                 .await?;\n    \
             let done = {call}.await;\n    \
             app.stop().await?;\n    \
             done\n\
         }}\n\
         {work}",
        name = seed.name
    )
}

/// What an application without a driver does, until its author has more for it: a function of its main. Its
/// components are `served`.
fn work(served: &[&Component]) -> String {
    let commands = commands(served, "///");
    format!(
        "\n\
         /// What the application does: its parts do their work until Ctrl-C or SIGTERM\n\
         /// ends it.{commands}\n\
         async fn work(app: &angzarr_app::App) -> Result<(), angzarr_app::AppError> {{\n    \
             let _ = app;\n    \
             app.terminated()?.await;\n    \
             Ok(())\n\
         }}\n"
    )
}
