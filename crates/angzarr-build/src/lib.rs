//! Helpers for `build.rs`: angzarr's settings for prost types ([`wire`]),
//! and the generated domain layer for generated components, each aggregate's
//! client in it ([`markup_domain`]), adapters ([`adapters`]), descriptors
//! ([`descriptors`]) and component registration ([`register`]), or a
//! wiring crate's policies and reactors alone ([`policies`]), written to `OUT_DIR`,
//! never into the source tree. And the one thing written into
//! the source tree, once, as the user's: the markup scaffold
//! ([`scaffold_into`], behind `angzarr scaffold rust`).
//!
//! The plain entry points read the build environment themselves (`OUT_DIR`,
//! `PROTOC`, `CARGO_PKG_VERSION`, `CARGO_MANIFEST_DIR`) and print what they
//! tell Cargo, so a calling build script needs none of it: a crate whose
//! lints forbid `std::env` in its own code (a pure core) has a build script
//! that is one call. Each `_into` is the host's seam: it takes all of that
//! from its caller ([`Out`], a rules version, a config's path) and returns
//! what it tells Cargo, reading no environment and printing nothing.
//!
//! Proto paths are import names, relative to one of the `includes` roots (as a
//! `.proto` file's own `import` names them), given as [`Includes`]: the
//! consumer's own roots, and where angzarr's protos come from
//! ([`AngzarrProtos`]), angzarr-proto's embedded copy or the consumer's own.
//! What runs protoc outside a build script (the scaffolds, [`lint_app`],
//! [`component_names_in`]) works in a directory the host gives, with the
//! protoc it names ([`Protoc`]); the crate reads no temporary directory of
//! its own.
//!
//! Every file this crate reads or writes goes through rust-support's
//! `file_system::Fs` (a dependency for that alone, with `os` for the host's
//! syscalls and file modes): a function given a path takes the filesystem
//! the path is on, and the entry points that write to `OUT_DIR` use the
//! real one, relative paths resolved against the process's working
//! directory. What opens files itself (protoc, prost-build, buf, uv, and
//! Cargo reading `rerun-if-changed`) is given where the filesystem puts
//! them on disk (`Fs::real_path`); generated source never names a path.

use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Command;

use coded_diagnostic::{Arg, Diagnostic, catalog, code};
use file_system::{Fs, Kind, Perms};
use os::Mode;

pub use angzarr_codegen::{
    ANGZARR_BUILD_GIT, ANGZARR_BUILD_REV, ANGZARR_EMBEDDED_REV, AppLint, AppSeed, DomainCrate,
    Existing, Exposure, Linted, Notes, PinDrift, ProtoInput, PythonApp, RetrySeed, Warning,
};

/// This crate's en-US messages: its package name, and its catalog, each id
/// under that name (written by the build, `coded_diagnostic::build`).
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// Where a build's proto imports come from: the consumer's own roots, and
/// angzarr's protos, declared apart so a call site says which copy of
/// angzarr's protos it reads. Proto paths are import names relative to a
/// root of `own` or to angzarr's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Includes<'a> {
    /// The consumer's own proto roots, searched first, in order.
    pub own: &'a [&'a str],
    /// Where `io/angzarr/v1/*` is imported from.
    pub angzarr: AngzarrProtos<'a>,
}

impl<'a> Includes<'a> {
    /// `own`, with angzarr's protos from angzarr-proto's embedded copy.
    pub const fn embedded(own: &'a [&'a str]) -> Self {
        Self {
            own,
            angzarr: AngzarrProtos::Embedded,
        }
    }

    /// `own`, with angzarr's protos from the consumer's vendored root.
    pub const fn vendored(own: &'a [&'a str], root: &'a str) -> Self {
        Self {
            own,
            angzarr: AngzarrProtos::Vendored(root),
        }
    }
}

/// How protoc runs for what reads the protos' descriptors outside a build
/// script (a scaffold, a lint, the component names): the imports it reads,
/// and the directory the host gives for its work. A fresh directory is made
/// in `scratch` for each run and removed after it; this crate picks no
/// directory of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Protoc<'a> {
    /// Where the protos' imports come from.
    pub includes: Includes<'a>,
    /// Where protoc's work goes, on the caller's filesystem.
    pub scratch: &'a Path,
    /// The protoc program run, as `std::process::Command` finds it.
    pub program: &'a Path,
}

/// Where an `_into` entry point's generation goes, and what it runs, as its
/// caller hands them: the filesystem and the directory it writes in
/// (`OUT_DIR` for a build script) and the protoc program it runs. The plain
/// entry points make it from a build script's environment.
#[derive(Clone, Copy)]
pub struct Out<'a> {
    /// The filesystem `dir`, and every proto read, are on.
    pub fs: &'a dyn Fs,
    /// The directory the generated files are written in; absolute.
    pub dir: &'a Path,
    /// The protoc program run, as `std::process::Command` finds it.
    pub protoc: &'a Path,
}

/// What an `_into` entry point tells Cargo, in order: each a line a build
/// script prints as it is (`cargo:rerun-if-changed=<path>` for each file
/// the generation read, `cargo:warning=<text>`), each once.
pub type Told = Vec<String>;

/// Runs `generate` as a build script does: on the real filesystem, into
/// `OUT_DIR`, with the protoc `PROTOC` names (prost-build's
/// `protoc_from_env`), printing what it tells Cargo, and that a change of
/// `PROTOC` reruns it.
fn in_build_script(
    generate: impl FnOnce(&Out<'_>) -> Result<Told, BuildError>,
) -> Result<(), BuildError> {
    let fs = host_fs()?;
    let dir = out_dir()?;
    let protoc = prost_build::protoc_from_env();
    let told = generate(&Out {
        fs: &fs,
        dir: &dir,
        protoc: &protoc,
    })?;
    for line in told {
        println!("{line}");
    }
    println!("cargo:rerun-if-env-changed=PROTOC");
    Ok(())
}

/// `lines` added to `told`, each not already there.
fn tell(told: &mut Told, lines: Told) {
    for line in lines {
        if !told.contains(&line) {
            told.push(line);
        }
    }
}

/// The source of the protos importable as `io/angzarr/v1/*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AngzarrProtos<'a> {
    /// angzarr-proto's embedded copy, written under `OUT_DIR` and added
    /// after the consumer's roots: every angzarr proto is importable.
    Embedded,
    /// The consumer's own copy, under this root (a directory holding
    /// `io/angzarr/v1/options.proto`, checked: a root without it is
    /// [`BuildError::NoVendoredOptions`]). No embedded copy is written, so
    /// the build has the one `options.proto`; only what the root holds of
    /// `io/angzarr/v1/*` is importable. Cargo reruns the build script when
    /// its `options.proto` changes.
    Vendored(&'a str),
}

/// The prost types of `protos`, by package (`<package>.rs` in `OUT_DIR`),
/// with angzarr's settings: `prost::Name` on every message, ordered maps,
/// and angzarr's own types taken from angzarr-proto; and `angzarr-wire.rs`,
/// their modules nested as their packages are ([`wire_into`]).
pub fn wire(protos: &[&str], includes: &Includes<'_>) -> Result<(), BuildError> {
    wire_with(protos, includes, &[])
}

/// [`wire`], each package `extern_paths` names (without a leading dot)
/// taken from the Rust path beside it, as angzarr's own are from
/// angzarr-proto: a package `protos` import whose types another crate
/// already holds is referenced there, never generated again. A package of
/// one of `protos` is refused ([`BuildError::ExternPackageListed`]).
pub fn wire_with(
    protos: &[&str],
    includes: &Includes<'_>,
    extern_paths: &[(&str, &str)],
) -> Result<(), BuildError> {
    in_build_script(|out| wire_with_into(out, protos, includes, extern_paths))
}

/// The domain layer of the generated components, by package
/// (`<package>.domain.rs` in `OUT_DIR`): the domain types, their wire
/// conversions and `DomainMessage` impls, and each component's command and
/// event enums with their `Payload` impls (see
/// `angzarr_codegen::markup_domain`). `wire` names each package's prost
/// types, which must be built with [`wire`]'s settings (bytes as
/// `Vec<u8>`, maps as `BTreeMap`): the layer refuses others where it is
/// compiled, with `angzarr-codegen-wire-bytes` or `angzarr-codegen-wire-map`.
pub fn markup_domain(
    protos: &[&str],
    includes: &Includes<'_>,
    wire: &[(&str, &str)],
) -> Result<(), BuildError> {
    in_build_script(|out| markup_domain_into(out, protos, includes, wire))
}

/// [`markup_domain`], into `out`.
pub fn markup_domain_into(
    out: &Out<'_>,
    protos: &[&str],
    includes: &Includes<'_>,
    wire: &[(&str, &str)],
) -> Result<Told, BuildError> {
    markup_domain_with_into(out, protos, includes, wire, &[])
}

/// [`markup_domain`] across packages: `domain` names the Rust path each
/// package's layer is included at (`<package>.domain.rs`), so a type of
/// another package is that package's domain type, never a copy. A package
/// whose types another holds is generated too, a package of types alone
/// included, and refused without a path here
/// (`angzarr-codegen-no-domain-path`).
///
/// A projector generated alone, in a crate of its own, reads the aggregates
/// of its sources from their own crates: its proto imports theirs, so
/// they are in the descriptor set but not in `protos`, references. Each
/// reference's package is named here at its crate's public domain layer
/// (`("orders.v1", "::orders::domain")`), and its prost types are taken
/// from that crate's public wire module by [`wire_with`]'s extern paths;
/// nothing of it is generated again. Nothing sends to a projector, so its
/// crate depends on the aggregates' and none depends on it.
pub fn markup_domain_with(
    protos: &[&str],
    includes: &Includes<'_>,
    wire: &[(&str, &str)],
    domain: &[(&str, &str)],
) -> Result<(), BuildError> {
    in_build_script(|out| markup_domain_with_into(out, protos, includes, wire, domain))
}

/// [`markup_domain_with`], into `out`.
pub fn markup_domain_with_into(
    out: &Out<'_>,
    protos: &[&str],
    includes: &Includes<'_>,
    wire: &[(&str, &str)],
    domain: &[(&str, &str)],
) -> Result<Told, BuildError> {
    let (bytes, told) = read_set(out, protos, includes)?;
    let generated = angzarr_codegen::markup_domain_with(&bytes, protos, wire, domain)
        .map_err(BuildError::Codegen)?;
    write_domain(out.fs, out.dir, generated)?;
    Ok(told)
}

/// The proto3 JSON of the prost types of `protos` (`angzarr-json.rs` in
/// `OUT_DIR`, see `angzarr_codegen::json`), for the wire crate to
/// `include!` in a module of its own: `wire` names each package's Rust
/// path, as [`markup_domain`]'s does. Opt-in: [`wire`] alone generates no
/// JSON. The wire crate depends on `serde`, and on `prost-types` and
/// `angzarr-proto` (the well-known types and angzarr's UUID).
pub fn json(
    protos: &[&str],
    includes: &Includes<'_>,
    wire: &[(&str, &str)],
) -> Result<(), BuildError> {
    in_build_script(|out| json_into(out, protos, includes, wire))
}

/// [`json`], into `out`.
pub fn json_into(
    out: &Out<'_>,
    protos: &[&str],
    includes: &Includes<'_>,
    wire: &[(&str, &str)],
) -> Result<Told, BuildError> {
    let (bytes, told) = read_set(out, protos, includes)?;
    let source = angzarr_codegen::json(&bytes, protos, wire).map_err(BuildError::Codegen)?;
    write(out.fs, &out.dir.join("angzarr-json.rs"), source)?;
    Ok(told)
}

/// The generated registration of every component in `protos`
/// (`angzarr-register.rs` in `OUT_DIR`), for the crate root to `include!`:
/// per component `register_<component>(registry, implementation)`, its
/// adapter over the implementation the host builds, and
/// `register(&mut Registry)`, every one over its first implementation;
/// each with its generated descriptor, at the crate's version.
pub fn register(
    protos: &[&str],
    includes: &Includes<'_>,
    remote: &[&str],
) -> Result<(), BuildError> {
    in_build_script(|out| register_into(out, protos, includes, remote, &rules_version()))
}

/// [`register`], into `out`, the `remote` aggregates (served by a child
/// process) left to the host, its descriptors at `rules_version`.
pub fn register_into(
    out: &Out<'_>,
    protos: &[&str],
    includes: &Includes<'_>,
    remote: &[&str],
    rules_version: &str,
) -> Result<Told, BuildError> {
    register_with_into(out, protos, includes, remote, rules_version, &[])
}

/// [`register`], each component's interface read in its package's domain
/// layer at the Rust path `domain` names for it, as [`adapters_with`]
/// reads them: the registration of an application whose layers
/// [`markup_domain_with`] placed.
pub fn register_with(
    protos: &[&str],
    includes: &Includes<'_>,
    remote: &[&str],
    domain: &[(&str, &str)],
) -> Result<(), BuildError> {
    in_build_script(|out| {
        register_with_into(out, protos, includes, remote, &rules_version(), domain)
    })
}

/// [`register_with`], into `out`, its descriptors at `rules_version`.
pub fn register_with_into(
    out: &Out<'_>,
    protos: &[&str],
    includes: &Includes<'_>,
    remote: &[&str],
    rules_version: &str,
    domain: &[(&str, &str)],
) -> Result<Told, BuildError> {
    let (bytes, told) = read_set(out, protos, includes)?;
    let source = angzarr_codegen::register_with(&bytes, protos, remote, rules_version, domain)
        .map_err(BuildError::Codegen)?;
    write(out.fs, &out.dir.join("angzarr-register.rs"), source)?;
    Ok(told)
}

/// The stand-in of every aggregate in `protos` served by a child process
/// (`angzarr-stand-ins.rs` in `OUT_DIR`, see `angzarr_codegen::stand_ins`):
/// its command set and its event set as a hand-written Rust policy names
/// them, generated from its proto, for the crate root to `include!`.
pub fn stand_ins(protos: &[&str], includes: &Includes<'_>) -> Result<(), BuildError> {
    in_build_script(|out| stand_ins_into(out, protos, includes))
}

/// [`stand_ins`], into `out`.
pub fn stand_ins_into(
    out: &Out<'_>,
    protos: &[&str],
    includes: &Includes<'_>,
) -> Result<Told, BuildError> {
    let (bytes, told) = read_set(out, protos, includes)?;
    let source = angzarr_codegen::stand_ins(&bytes, protos).map_err(BuildError::Codegen)?;
    write(out.fs, &out.dir.join("angzarr-stand-ins.rs"), source)?;
    Ok(told)
}

/// The generated adapters of every component in `protos`
/// (`angzarr-adapters.rs` in `OUT_DIR`), the module `adapters` with the
/// allowances it needs, for the crate root to `include!` (see
/// `angzarr_codegen::adapters`).
pub fn adapters(
    protos: &[&str],
    includes: &Includes<'_>,
    remote: &[&str],
) -> Result<(), BuildError> {
    in_build_script(|out| adapters_into(out, protos, includes, remote))
}

/// [`adapters`], into `out`.
pub fn adapters_into(
    out: &Out<'_>,
    protos: &[&str],
    includes: &Includes<'_>,
    remote: &[&str],
) -> Result<Told, BuildError> {
    adapters_with_into(out, protos, includes, remote, &[])
}

/// [`adapters`], each component's adapter reading its package's domain
/// layer at the Rust path `domain` names for it, as [`markup_domain_with`]
/// places them (see `angzarr_codegen::adapters_with`).
pub fn adapters_with(
    protos: &[&str],
    includes: &Includes<'_>,
    remote: &[&str],
    domain: &[(&str, &str)],
) -> Result<(), BuildError> {
    in_build_script(|out| adapters_with_into(out, protos, includes, remote, domain))
}

/// [`adapters_with`], into `out`.
pub fn adapters_with_into(
    out: &Out<'_>,
    protos: &[&str],
    includes: &Includes<'_>,
    remote: &[&str],
    domain: &[(&str, &str)],
) -> Result<Told, BuildError> {
    let (bytes, mut told) = read_set(out, protos, includes)?;
    // A policy or a reactor an end of which no component here owns is left out
    // (component-options.md §8): Cargo warns of each, never silently.
    for skipped in angzarr_codegen::skipped(&bytes, protos).map_err(BuildError::Codegen)? {
        let skipped = English(angzarr_codegen::EN_US.1, &skipped);
        told.push(format!("cargo:warning={skipped}"));
    }
    let source = angzarr_codegen::adapters_with(&bytes, protos, remote, domain)
        .map_err(BuildError::Codegen)?;
    write(out.fs, &out.dir.join("angzarr-adapters.rs"), source)?;
    Ok(told)
}

/// A wiring crate's whole generated layer (decision 14.153): the policies and
/// the reactors declared in `protos`, and nothing else, written to `OUT_DIR` as
/// `angzarr-policies.domain.rs` (the wiring layer, for `crate::domain`:
/// each one's interface, markers and refusal choices, and the layer's
/// handler context and `Bug`), `angzarr-adapters.rs` (each one's
/// adapter) and `angzarr-register.rs` (`register_<component>` and
/// `register`, each with its generated descriptor at the crate's version);
/// see `angzarr_codegen::policies`.
///
/// An application split into one crate per aggregate generates its
/// cross-aggregate policies and reactors here, in a crate depending on every
/// aggregate crate, none of which depends on another. `protos` holds both ends'
/// proto files and those of the policies and reactors; every aggregate they
/// declare is a reference, generated by its own crate, whose types are read at its
/// package's public domain layer, the Rust path `domain` names (`("approvals.v1",
/// "::approvals::domain")`). No wire path is needed: neither a policy nor a
/// reactor holds a domain type, so the wiring crate calls neither [`wire`] nor
/// [`wire_with`].
///
/// What an aggregate crate must give it: a `pub` domain layer for each
/// package (`pub mod domain { include!(..) }`), and nothing else. The policies'
/// and reactors' files must not be in an aggregate crate's own `protos`: there,
/// one whose other end that crate does not own is left out with a warning on
/// every build ([`adapters_with`]). And an aggregate's file that declares a policy
/// or a reactor of that crate's own must not be in `protos` here, which would
/// generate it a second time: the files that import it are enough.
///
/// It prints no warning: a policy or a reactor following an event that no aggregate of the
/// descriptor set emits fails the build
/// (`ANGZARR_REASON_EVENT_SOURCE_UNKNOWN`), as does an end's package with no path in `domain`
/// (`angzarr-codegen-no-domain-path`).
pub fn policies(
    protos: &[&str],
    includes: &Includes<'_>,
    domain: &[(&str, &str)],
) -> Result<(), BuildError> {
    in_build_script(|out| policies_into(out, protos, includes, domain, &rules_version()))
}

/// [`policies`], into `out`, its descriptors at `rules_version`.
pub fn policies_into(
    out: &Out<'_>,
    protos: &[&str],
    includes: &Includes<'_>,
    domain: &[(&str, &str)],
    rules_version: &str,
) -> Result<Told, BuildError> {
    let (bytes, told) = read_set(out, protos, includes)?;
    let layer = angzarr_codegen::policies(&bytes, protos, domain, rules_version)
        .map_err(BuildError::Codegen)?;
    write(
        out.fs,
        &out.dir.join("angzarr-policies.domain.rs"),
        layer.domain,
    )?;
    write(out.fs, &out.dir.join("angzarr-adapters.rs"), layer.adapters)?;
    write(out.fs, &out.dir.join("angzarr-register.rs"), layer.register)?;
    Ok(told)
}

/// A diagnostic in English where a build script shows it: its message in
/// the catalog `.0`, filled with its args ([`catalog::render`]).
struct English<'a>(&'static str, &'a dyn Diagnostic);

impl fmt::Display for English<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        catalog::render(self.0, self.1, f)
    }
}

/// Each component's generated `ComponentDescriptor` in `protos`
/// (`angzarr-descriptors.rs` in `OUT_DIR`, see
/// `angzarr_codegen::descriptors_rs`), the crate's version
/// (`CARGO_PKG_VERSION`) its rules version, the `remote` aggregates (served
/// by a child process) left to their process. Unversioned, the descriptors'
/// rules version is empty, which the coordinator refuses.
pub fn descriptors(
    protos: &[&str],
    includes: &Includes<'_>,
    remote: &[&str],
) -> Result<(), BuildError> {
    in_build_script(|out| descriptors_into(out, protos, includes, remote, &rules_version()))
}

/// The build's version: the crate's.
fn rules_version() -> String {
    std::env::var("CARGO_PKG_VERSION").unwrap_or_default()
}

/// [`descriptors`], into `out`, with `rules_version`.
pub fn descriptors_into(
    out: &Out<'_>,
    protos: &[&str],
    includes: &Includes<'_>,
    remote: &[&str],
    rules_version: &str,
) -> Result<Told, BuildError> {
    let (bytes, told) = read_set(out, protos, includes)?;
    let source = angzarr_codegen::descriptors_rs(&bytes, protos, remote, rules_version)
        .map_err(BuildError::Codegen)?;
    write(out.fs, &out.dir.join("angzarr-descriptors.rs"), source)?;
    Ok(told)
}

/// Every component of `protos` with its name in an application (see
/// `angzarr_codegen::component_names`): what a build script writes for
/// hand-written code and its config to name components as the generator
/// does. protoc works in `OUT_DIR`.
pub fn component_names(
    protos: &[&str],
    includes: &Includes<'_>,
) -> Result<Vec<angzarr_codegen::ComponentName>, BuildError> {
    let out = out_dir()?;
    let program = prost_build::protoc_from_env();
    let protoc = Protoc {
        includes: *includes,
        scratch: &out,
        program: &program,
    };
    component_names_in(&host_fs()?, protos, &protoc)
}

/// [`component_names`], protoc run as `protoc` says on `fs`.
pub fn component_names_in(
    fs: &dyn Fs,
    protos: &[&str],
    protoc: &Protoc<'_>,
) -> Result<Vec<angzarr_codegen::ComponentName>, BuildError> {
    let bytes = scaffold_descriptors(fs, protos, protoc)?;
    angzarr_codegen::component_names(&bytes, protos).map_err(BuildError::Codegen)
}

/// An angzarr-embedded application's whole generated layer, for the
/// build script `angzarr scaffold app` writes: from its host config
/// (`config`, relative to the crate) and its protos, the wire types, the
/// markup domain layer (each package's prost types at `crate::wire`), the
/// adapters, the components' descriptors and `register()`, which registers
/// the in-process components the config lists; an aggregate the config serves
/// from a child process is its command and event sets
/// (`CommandTarget`, `EventSource`). A host config lists no reactor: each that
/// the protos declare is left out, with a warning on every build. Cargo reruns
/// it when the config changes.
pub fn app(config: &str, protos: &[&str], includes: &Includes<'_>) -> Result<(), BuildError> {
    let config = manifest_dir().join(config);
    in_build_script(|out| app_into(out, &config, protos, includes, &rules_version()))
}

/// [`app`] over a domain crate's domain layer (the manifest's
/// [`DomainCrate`]): the adapters, the descriptors and `register()`, and
/// no wire types or domain layer of the application's own; the build
/// script `angzarr scaffold app` writes for an application whose manifest
/// names one.
pub fn app_without_domain(
    config: &str,
    protos: &[&str],
    includes: &Includes<'_>,
) -> Result<(), BuildError> {
    let config = manifest_dir().join(config);
    in_build_script(|out| app_without_domain_into(out, &config, protos, includes, &rules_version()))
}

/// The crate's directory, as Cargo gives it to the build script.
fn manifest_dir() -> PathBuf {
    std::env::var_os("CARGO_MANIFEST_DIR")
        .map(PathBuf::from)
        .unwrap_or_default()
}

/// [`app`], into `out`, the host config at `config`, its descriptors at
/// `rules_version`; what it tells Cargo names the config too.
pub fn app_into(
    out: &Out<'_>,
    config: &Path,
    protos: &[&str],
    includes: &Includes<'_>,
    rules_version: &str,
) -> Result<Told, BuildError> {
    app_layer_into(out, config, protos, includes, (rules_version, true))
}

/// [`app_without_domain`], into `out`, the host config at `config` and the
/// manifest beside it (its domain crate), its descriptors at
/// `rules_version`; what it tells Cargo names both.
pub fn app_without_domain_into(
    out: &Out<'_>,
    config: &Path,
    protos: &[&str],
    includes: &Includes<'_>,
    rules_version: &str,
) -> Result<Told, BuildError> {
    app_layer_into(out, config, protos, includes, (rules_version, false))
}

/// The application's layer into `out`, its descriptors at the rules
/// version; its own wire types and domain layer too when `domain`.
fn app_layer_into(
    out: &Out<'_>,
    config: &Path,
    protos: &[&str],
    includes: &Includes<'_>,
    (rules_version, domain): (&str, bool),
) -> Result<Told, BuildError> {
    let fs = out.fs;
    let mut told = vec![format!("cargo:rerun-if-changed={}", config.display())];
    let text = read_text(fs, config)?;
    let (bytes, read) = read_set(out, protos, includes)?;
    tell(&mut told, read);
    let names = angzarr_codegen::component_names(&bytes, protos).map_err(BuildError::Codegen)?;
    // The config names components; a remote aggregate's command and event
    // sets are by its stream aggregate, and a policy or projector a child
    // serves is left to it by its name.
    let mut remote: Vec<String> = angzarr_codegen::remote_aggregates(&text)
        .map_err(BuildError::Codegen)?
        .into_iter()
        .map(|name| {
            names
                .iter()
                .find(|c| c.name == name && !c.aggregate.is_empty())
                .map_or(name, |c| c.aggregate.clone())
        })
        .collect();
    remote.extend(angzarr_codegen::child_components(&text).map_err(BuildError::Codegen)?);
    let remote: Vec<&str> = remote.iter().map(String::as_str).collect();
    let listed = angzarr_codegen::in_process_components(&text).map_err(BuildError::Codegen)?;
    let listed: Vec<&str> = listed.iter().map(String::as_str).collect();
    if domain {
        let packages = packages(&names);
        let wire: Vec<(&str, &str)> = packages
            .iter()
            .map(|p| (p.as_str(), "crate::wire"))
            .collect();
        tell(&mut told, wire_into(out, protos, includes)?);
        tell(&mut told, markup_domain_into(out, protos, includes, &wire)?);
    }
    // A host config lists no reactor, so its adapter would name a first
    // implementation that the application has no module for.
    let mut left_out = remote.clone();
    for reactor in (names.iter()).filter(|c| c.kind == angzarr_codegen::NameKind::Reactor) {
        left_out.push(&reactor.name);
        let named = reactor_left_out(&reactor.component);
        let named = English(EN_US.1, &named);
        told.push(format!("cargo:warning={named}"));
    }
    tell(&mut told, adapters_into(out, protos, includes, &left_out)?);
    tell(
        &mut told,
        descriptors_into(out, protos, includes, &remote, rules_version)?,
    );
    let source = angzarr_codegen::register_only(&bytes, protos, &listed, rules_version)
        .map_err(BuildError::Codegen)?;
    write(fs, &out.dir.join("angzarr-register.rs"), source)?;
    let crate_domain = if domain {
        None
    } else {
        let manifest = config.parent().unwrap_or(Path::new("")).join("Cargo.toml");
        told.push(format!("cargo:rerun-if-changed={}", manifest.display()));
        let text = read_text(fs, &manifest)?;
        angzarr_codegen::manifest_domain_crate(&text).map_err(BuildError::Codegen)?
    };
    let own = if domain { packages(&names) } else { Vec::new() };
    let layer = angzarr_codegen::app_layer(&own, crate_domain.as_ref());
    write(fs, &out.dir.join("angzarr-app.rs"), layer)?;
    Ok(told)
}

/// What a build says of `reactor`, which an application of a host config leaves
/// out.
fn reactor_left_out(reactor: &str) -> coded_diagnostic::Report {
    coded_diagnostic::Report::new(code!("reactor-left-out")).arg("reactor", reactor)
}

/// The proto packages of `names`' components, each once, sorted.
fn packages(names: &[angzarr_codegen::ComponentName]) -> Vec<String> {
    let mut packages: Vec<String> = names
        .iter()
        .filter_map(|c| c.component.rsplit_once('.').map(|(p, _)| p.to_string()))
        .collect();
    packages.sort();
    packages.dedup();
    packages
}

/// The startup of an angzarr-embedded application (see
/// `angzarr_codegen::app`) under `root`, the crate root: `angzarr.yaml`,
/// `Cargo.toml`, `src/main.rs` and `src/driver.rs` written once from `seed`
/// and the user's from then on; `build.rs` the CLI's, rewritten from the
/// protos and the `angzarr.yaml` and `Cargo.toml` on disk on every run. With
/// a new `src/main.rs` comes the first implementation of each component it
/// declares a module for, as [`scaffold_into`] writes it, so the project
/// builds; an application that has its main is not given them again, since
/// one that its author deleted cannot be told from a new one. A config with
/// lints is refused and nothing is written.
pub fn app_scaffold_into(
    fs: &dyn Fs,
    root: &Path,
    protos: &[&str],
    protoc: &Protoc<'_>,
    seed: &AppSeed,
) -> Result<Vec<Scaffolded>, BuildError> {
    let on_disk = |name: &str| -> Result<Option<String>, BuildError> {
        let path = root.join(name);
        match exists(fs, &path)? {
            true => read_text(fs, &path).map(Some),
            false => Ok(None),
        }
    };
    let config = on_disk("angzarr.yaml")?;
    let manifest = on_disk("Cargo.toml")?;
    let bytes = scaffold_descriptors(fs, protos, protoc)?;
    let mut files =
        angzarr_codegen::app(&bytes, protos, seed, config.as_deref(), manifest.as_deref())
            .map_err(BuildError::Codegen)?;
    if !exists(fs, &root.join(MAIN))? {
        let first = implementations(&bytes, protos, &files).map_err(BuildError::Codegen)?;
        files.extend(first);
    }
    // The last written: until it is there, a run that was cut short is one
    // that the next run finishes, implementations included.
    files.sort_by_key(|file| file.path == MAIN);
    write_scaffold(fs, root, files, Existing::Keep)
}

/// An application's main, from its root.
const MAIN: &str = "src/main.rs";

/// The first implementation of each component that the host config among
/// `startup`, an application's startup files, runs in process: under `src`,
/// where the startup's main.rs declares its module.
fn implementations(
    descriptor_set: &[u8],
    protos: &[&str],
    startup: &[angzarr_codegen::ScaffoldFile],
) -> Result<Vec<angzarr_codegen::ScaffoldFile>, angzarr_codegen::CodegenError> {
    let mut in_process = Vec::new();
    for config in (startup.iter()).filter(|f| f.path == angzarr_codegen::HOST_CONFIG) {
        in_process.extend(angzarr_codegen::in_process_components(&config.source)?);
    }
    let names = angzarr_codegen::component_names(descriptor_set, protos)?;
    let listed = |component: &str| {
        (names.iter()).any(|n| n.component == component && in_process.contains(&n.name))
    };
    let mut files = angzarr_codegen::scaffold(descriptor_set, protos)?;
    files.retain(|file| listed(&file.component));
    for file in &mut files {
        file.path = format!("src/{}", file.path);
    }
    Ok(files)
}

/// The lints of the host config at `config` against the components
/// `protos` declare, and the protos' warnings (see
/// `angzarr_codegen::lint_app`).
pub fn lint_app(
    fs: &dyn Fs,
    config: &Path,
    protos: &[&str],
    protoc: &Protoc<'_>,
) -> Result<Linted, BuildError> {
    let text = read_text(fs, config)?;
    let bytes = scaffold_descriptors(fs, protos, protoc)?;
    angzarr_codegen::lint_app(&config.display().to_string(), &text, &bytes, protos)
        .map_err(BuildError::Codegen)
}

/// What [`scaffold_into`] did with one component's file.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Scaffolded {
    /// It was absent, and is written.
    Created(PathBuf),
    /// The user's, it existed and lacked stubs, which are added; with what
    /// it still lacks, has beyond, and pins otherwise.
    Completed { path: PathBuf, notes: Notes },
    /// It existed and is unchanged; a user's with what it lacks, has
    /// beyond, and pins otherwise.
    Kept { path: PathBuf, notes: Notes },
    /// A generated file (the CLI's, never the user's) that existed with
    /// other content, rewritten.
    Regenerated(PathBuf),
    /// A file an earlier scaffold wrote and this one does not: left for the
    /// user to delete.
    Obsolete(PathBuf),
    /// A generated file under a `_gen` that this run did not write: an
    /// orphan, deleted (item S Q9).
    Deleted(PathBuf),
}

/// The markup scaffold of every component in `protos`, one file each
/// under `src` (see `angzarr_codegen::scaffold`; every Rust method is
/// required, a policy's refusal callback too). An absent file is
/// written; an existing one is the user's, kept, or completed with
/// `Existing::Complete`. Every file is decided before any is written, so a
/// refusal writes none.
pub fn scaffold_into(
    fs: &dyn Fs,
    src: &Path,
    protos: &[&str],
    protoc: &Protoc<'_>,
    existing: Existing,
) -> Result<Vec<Scaffolded>, BuildError> {
    scaffold_with_into(fs, src, protos, protoc, existing, &LayerPaths::default())
}

/// Where a scaffolded implementation finds each package's generated
/// types, by package: its wire state at `wire`'s Rust path, its domain
/// layer at `domain`'s, as [`markup_domain_with`] places them. Empty, each
/// is the scaffold's default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LayerPaths<'a> {
    /// Each package's prost types.
    pub wire: &'a [(&'a str, &'a str)],
    /// Each package's domain layer.
    pub domain: &'a [(&'a str, &'a str)],
}

/// [`scaffold_into`], each component's implementation importing its
/// package's domain layer and holding its wire state where `layers` says
/// (see `angzarr_codegen::scaffold_with`).
pub fn scaffold_with_into(
    fs: &dyn Fs,
    src: &Path,
    protos: &[&str],
    protoc: &Protoc<'_>,
    existing: Existing,
    layers: &LayerPaths<'_>,
) -> Result<Vec<Scaffolded>, BuildError> {
    let bytes = scaffold_descriptors(fs, protos, protoc)?;
    let files = angzarr_codegen::scaffold_with(&bytes, protos, layers.wire, layers.domain)
        .map_err(BuildError::Codegen)?;
    write_scaffold(fs, src, files, existing)
}

/// The uv project of one Python aggregate (see
/// `angzarr_codegen::scaffold_python`) under `root`, as [`scaffold_into`]
/// writes a Rust scaffold: a user's file once, a generated file every time.
pub fn scaffold_python_into(
    fs: &dyn Fs,
    root: &Path,
    protos: &[&str],
    protoc: &Protoc<'_>,
    app: &PythonApp,
    existing: Existing,
) -> Result<Vec<Scaffolded>, BuildError> {
    let bytes = scaffold_descriptors(fs, protos, protoc)?;
    let files =
        angzarr_codegen::scaffold_python(&bytes, protos, app).map_err(BuildError::Codegen)?;
    write_scaffold(fs, root, files, existing)
}

/// protoc's descriptor set for a scaffold: `protos`, and every other proto
/// in their directories, so a component a scaffolded message names (a
/// policy, a projector) is found without being scaffolded.
fn scaffold_descriptors(
    fs: &dyn Fs,
    protos: &[&str],
    protoc: &Protoc<'_>,
) -> Result<Vec<u8>, BuildError> {
    let work = scratch_dir(fs, protoc.scratch)?;
    let own: Vec<PathBuf> = protoc.includes.own.iter().map(PathBuf::from).collect();
    let inputs = with_siblings(fs, protos, &own);
    let inputs: Vec<&str> = inputs.iter().map(String::as_str).collect();
    let bytes = protoc_set(fs, protoc.program, &work, &inputs, &protoc.includes);
    let _ = fs.remove_dir_all(&work);
    bytes
}

/// `protos`, then every other proto of their directories (under the first
/// include holding each), as import names: what protoc reads so a
/// component a message of `protos` names is declared.
fn with_siblings(fs: &dyn Fs, protos: &[&str], includes: &[PathBuf]) -> Vec<String> {
    let mut inputs: Vec<String> = protos.iter().map(|p| p.to_string()).collect();
    for proto in protos {
        let Some(include) = first_holding(fs, includes, proto) else {
            continue;
        };
        let dir = Path::new(proto).parent().unwrap_or(Path::new(""));
        let Ok(entries) = fs.read_dir(&include.join(dir)) else {
            continue;
        };
        let mut siblings: Vec<String> = entries
            .into_iter()
            .map(|e| e.name.to_string_lossy().to_string())
            .filter(|name| name.ends_with(".proto"))
            .map(|name| dir.join(name).to_string_lossy().replace('\\', "/"))
            .collect();
        siblings.sort();
        for sibling in siblings {
            if !inputs.contains(&sibling) {
                inputs.push(sibling);
            }
        }
    }
    inputs
}

/// Writes `files` under `root`: an absent file is created; an existing
/// user's file is kept, or completed with what it lacks
/// ([`angzarr_codegen::complete`]), and reported; an existing generated
/// file is rewritten when it differs, and only when it carries the
/// generated marker ([`angzarr_codegen::is_generated`]): one without it is
/// refused, so a hand edit is never overwritten. A file at a user's path
/// that carries the marker is an earlier CLI's generated file, and is
/// rewritten as the user's. An obsolete file is reported where it is. Every
/// file is decided before any is written, so a refusal writes none. Then
/// each `_gen` the files are under is swept ([`sweep`]).
fn write_scaffold(
    fs: &dyn Fs,
    root: &Path,
    files: Vec<angzarr_codegen::ScaffoldFile>,
    existing: Existing,
) -> Result<Vec<Scaffolded>, BuildError> {
    use angzarr_codegen::Owner;
    let mut writes = Vec::new();
    let mut done = Vec::new();
    let ours: Vec<PathBuf> = files
        .iter()
        .filter(|f| f.owner != Owner::Obsolete)
        .map(|f| root.join(&f.path))
        .collect();
    for file in files {
        let path = root.join(&file.path);
        let present = exists(fs, &path)?;
        match file.owner {
            Owner::External => continue,
            Owner::Obsolete if present => {
                done.push(Scaffolded::Obsolete(path));
                continue;
            }
            Owner::Obsolete => continue,
            Owner::User | Owner::Generated if !present => {
                writes.push((path.clone(), file.source));
                done.push(Scaffolded::Created(path));
                continue;
            }
            Owner::User | Owner::Generated => {}
        }
        let mine = read_text(fs, &path)?;
        let stale = angzarr_codegen::is_generated(&mine);
        if file.owner == Owner::Generated && mine == file.source {
            done.push(Scaffolded::Kept {
                path,
                notes: Notes::default(),
            });
        } else if file.owner == Owner::Generated && !stale {
            return Err(BuildError::GeneratedUnmarked {
                path: path.display().to_string(),
            });
        } else if stale {
            writes.push((path.clone(), file.source));
            done.push(Scaffolded::Regenerated(path));
        } else {
            let completion =
                angzarr_codegen::complete(&file, &mine, existing).map_err(BuildError::Codegen)?;
            let notes = completion.notes;
            match completion.completed {
                Some(completed) => {
                    writes.push((path.clone(), completed));
                    done.push(Scaffolded::Completed { path, notes });
                }
                None => done.push(Scaffolded::Kept { path, notes }),
            }
        }
    }
    for (path, source) in writes {
        if let Some(parent) = path.parent() {
            fs.create_dir_all(parent, Mode::DIR)
                .map_err(|e| io(parent, &e))?;
        }
        write(fs, &path, source)?;
    }
    for dir in gen_dirs(root, &ours) {
        sweep(fs, &dir, &ours, &mut done)?;
    }
    Ok(done)
}

/// The generated directory name ([`sweep`]): the one path every gate of a
/// project excludes.
const GEN: &str = "_gen";

/// Each `_gen` directory `files` are under (`root`-relative), once.
fn gen_dirs(root: &Path, files: &[PathBuf]) -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = Vec::new();
    for file in files {
        let Ok(relative) = file.strip_prefix(root) else {
            continue;
        };
        let mut dir = root.to_path_buf();
        for part in relative.components() {
            dir.push(part);
            if part.as_os_str() == GEN {
                if !dirs.contains(&dir) {
                    dirs.push(dir.clone());
                }
                break;
            }
        }
    }
    dirs
}

/// Deletes each file under `dir` that carries the generated marker and is
/// not one of `ours` (this run's): an orphan of a component, or a proto, no
/// longer scaffolded (item S Q9). A file without the marker is never
/// touched, nor is anything that is not text.
fn sweep(
    fs: &dyn Fs,
    dir: &Path,
    ours: &[PathBuf],
    done: &mut Vec<Scaffolded>,
) -> Result<(), BuildError> {
    let Ok(entries) = fs.read_dir(dir) else {
        return Ok(());
    };
    for entry in entries {
        let path = dir.join(&entry.name);
        if entry.kind == Kind::Dir {
            sweep(fs, &path, ours, done)?;
            continue;
        }
        let orphan = !ours.contains(&path)
            && fs
                .read_to_string(&path)
                .is_ok_and(|text| angzarr_codegen::is_generated(&text));
        if orphan {
            fs.remove_file(&path).map_err(|e| io(&path, &e))?;
            done.push(Scaffolded::Deleted(path));
        }
    }
    Ok(())
}

/// The message types of a scaffolded Python project: `buf generate` run in
/// `root` (its `buf.gen.yaml`), over what protoc reads of `protos` when they
/// are the run's own ([`ProtoInput::Includes`]), then every generated module
/// headed with the generated marker and its imports rerooted
/// (`angzarr_codegen::reroot_python`): angzarr's own under
/// `angzarr_client.proto`, the project's relative, within its `_gen`.
pub fn proto_gen_python(
    fs: &dyn Fs,
    root: &Path,
    protos: &[&str],
    protoc: &Protoc<'_>,
    app: &PythonApp,
) -> Result<(), BuildError> {
    match app.protos {
        ProtoInput::Git { .. } => buf_generate(fs, root, &[])?,
        ProtoInput::Includes => {
            let work = scratch_dir(fs, protoc.scratch)?;
            let generated = buf_generate_read(fs, root, protos, protoc, app, &work);
            let _ = fs.remove_dir_all(&work);
            generated?;
        }
    }
    let gen_dir = root
        .join("src")
        .join(format!("angzarr_{}", app.aggregate.replace('-', "_")))
        .join("_gen");
    let mut modules = Vec::new();
    collect_python(fs, &gen_dir, &mut modules)?;
    // The packages buf generated: the directories holding a `_pb2` module.
    let mut packages: Vec<String> = modules
        .iter()
        .filter(|m| {
            m.file_name()
                .is_some_and(|n| n.to_string_lossy().ends_with("_pb2.py"))
        })
        .filter_map(|m| m.parent()?.strip_prefix(&gen_dir).ok())
        .map(|dir| dir.to_string_lossy().replace(['/', '\\'], "."))
        .filter(|p| !p.is_empty())
        .collect();
    packages.sort();
    packages.dedup();
    let packages: Vec<&str> = packages.iter().map(String::as_str).collect();
    let rules = angzarr_codegen::python_reroots(&packages);
    for module in modules {
        let source = read_text(fs, &module)?;
        let package = module
            .parent()
            .and_then(|dir| dir.strip_prefix(&gen_dir).ok())
            .map(|dir| dir.to_string_lossy().replace(['/', '\\'], "."))
            .unwrap_or_default();
        let rerooted = angzarr_codegen::reroot_python(&source, &rules, &package);
        if rerooted != source {
            write(fs, &module, rerooted)?;
        }
    }
    Ok(())
}

/// `buf generate` in `root`, over the descriptor set, written in `work`, of
/// `protos` and every file they import: buf resolves no import itself, so it
/// needs no directory that holds them all.
fn buf_generate_read(
    fs: &dyn Fs,
    root: &Path,
    protos: &[&str],
    protoc: &Protoc<'_>,
    app: &PythonApp,
    work: &Path,
) -> Result<(), BuildError> {
    let bytes = scaffold_descriptors(fs, protos, protoc)?;
    let paths = angzarr_codegen::python_protos(&bytes, protos, app).map_err(BuildError::Codegen)?;
    // buf tells an image by its extension.
    let image = work.join("protos.binpb");
    write(fs, &image, bytes)?;
    let image = real(fs, &image)?.display().to_string();
    let mut args = vec![image.as_str()];
    for path in &paths {
        args.extend(["--path", path]);
    }
    buf_generate(fs, root, &args)
}

/// `buf generate` with `args`, in `root`.
fn buf_generate(fs: &dyn Fs, root: &Path, args: &[&str]) -> Result<(), BuildError> {
    let args: Vec<&str> = std::iter::once("generate")
        .chain(args.iter().copied())
        .collect();
    run(fs, root, "buf", &args, |ext_err_txt| BuildError::Buf {
        ext_err_txt,
    })
}

/// `uv lock` in `root`: the `uv.lock` angzarr-embedded's `uv run --locked`
/// needs.
pub fn lock_python(fs: &dyn Fs, root: &Path) -> Result<(), BuildError> {
    run(fs, root, "uv", &["lock"], |ext_err_txt| BuildError::Uv {
        ext_err_txt,
    })
}

/// Every `.py` and `.pyi` file under `dir`.
fn collect_python(fs: &dyn Fs, dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), BuildError> {
    let entries = fs.read_dir(dir).map_err(|e| io(dir, &e))?;
    for entry in entries {
        let path = dir.join(&entry.name);
        if entry.kind == Kind::Dir {
            collect_python(fs, &path, out)?;
        } else if path.extension().is_some_and(|e| e == "py" || e == "pyi") {
            out.push(path);
        }
    }
    Ok(())
}

/// `program args` in `dir` (where `fs` puts it on disk), its stderr the
/// failure's text, verbatim.
fn run(
    fs: &dyn Fs,
    dir: &Path,
    program: &str,
    args: &[&str],
    fail: impl Fn(String) -> BuildError,
) -> Result<(), BuildError> {
    let output = Command::new(program)
        .args(args)
        .current_dir(real(fs, dir)?)
        .output()
        // A missing `dir` is NotFound too.
        .map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound if fs.exists(dir).unwrap_or(false) => {
                BuildError::NotInstalled {
                    program: program.to_string(),
                }
            }
            _ => fail(e.to_string()),
        })?;
    if !output.status.success() {
        return Err(fail(
            String::from_utf8_lossy(&output.stderr).trim().to_string(),
        ));
    }
    Ok(())
}

/// A fresh directory for protoc's output, made in `parent` (the host's
/// [`Protoc::scratch`], made if absent), on `fs`.
fn scratch_dir(fs: &dyn Fs, parent: &Path) -> Result<PathBuf, BuildError> {
    fs.create_dir_all(parent, Mode::DIR)
        .map_err(|e| io(parent, &e))?;
    fs.make_temp_dir(parent, concat!(env!("CARGO_PKG_NAME"), "-"))
        .map_err(|e| io(parent, &e))
}

/// [`wire`], into `out`; and `angzarr-wire.rs`, the modules nesting them as
/// their packages do, so prost's `super::` paths resolve, with the
/// allowances prost's output needs (see `angzarr_codegen::wire_modules`),
/// for the crate root to `include!`.
pub fn wire_into(
    out: &Out<'_>,
    protos: &[&str],
    includes: &Includes<'_>,
) -> Result<Told, BuildError> {
    wire_with_into(out, protos, includes, &[])
}

/// [`wire_with`], into `out`, with `angzarr-wire.rs` as [`wire_into`]
/// writes it. A package of `extern_paths` that is also the package of one
/// of `protos` is refused before anything is generated: prost would
/// generate none of its types, and `angzarr-wire.rs` would still nest a
/// module for it.
pub fn wire_with_into(
    out: &Out<'_>,
    protos: &[&str],
    includes: &Includes<'_>,
    extern_paths: &[(&str, &str)],
) -> Result<Told, BuildError> {
    let fs = out.fs;
    let (bytes, told) = read_set(out, protos, includes)?;
    let roots = with_angzarr(fs, out.dir, includes)?.0;
    // prost reads the set protoc writes for `protos` alone, with their
    // source info (its doc comments), and runs no protoc of its own.
    let set = out.dir.join("prost.descriptors");
    protoc(fs, out.protoc, &set, protos, &roots, true)?;
    let prost = |e: std::io::Error| BuildError::Prost {
        ext_err_txt: e.to_string(),
    };
    let mut config = prost_build::Config::new();
    config
        .enable_type_names()
        .btree_map(["."])
        .extern_path(".io.angzarr.v1", "::angzarr_proto::v1")
        .skip_protoc_run()
        .file_descriptor_set_path(real(fs, &set)?)
        .out_dir(real(fs, out.dir)?);
    for (package, rust) in extern_paths {
        config.extern_path(format!(".{package}"), *rust);
    }
    let set = config
        .load_fds(protos, &reals(fs, &roots)?)
        .map_err(prost)?;
    if let Some(file) = set
        .file
        .iter()
        .find(|f| protos.contains(&f.name()) && extern_paths.iter().any(|(p, _)| *p == f.package()))
    {
        return Err(BuildError::ExternPackageListed {
            package: file.package().to_string(),
            proto: file.name().to_string(),
        });
    }
    config.compile_fds(set).map_err(prost)?;
    let modules = angzarr_codegen::wire_modules(&bytes, protos).map_err(BuildError::Codegen)?;
    write(fs, &out.dir.join("angzarr-wire.rs"), modules)?;
    Ok(told)
}

/// Each package's domain layer, as `<package>.domain.rs` in `out`.
fn write_domain(
    fs: &dyn Fs,
    out: &Path,
    generated: Vec<angzarr_codegen::Generated>,
) -> Result<(), BuildError> {
    for generated in generated {
        let path = out.join(format!("{}.domain.rs", generated.package));
        write(fs, &path, generated.source)?;
    }
    Ok(())
}

/// protoc's descriptor set for `protos` and every other proto of their
/// directories, and the Cargo directives that rerun the build when a file
/// it read changes: every file of the set, each import included
/// (`angzarr_codegen::files_read`), but what the build writes under `out`
/// itself (angzarr's embedded protos and the codegen options), which would
/// rerun it on every build.
fn read_set(
    out: &Out<'_>,
    protos: &[&str],
    includes: &Includes<'_>,
) -> Result<(Vec<u8>, Told), BuildError> {
    let fs = out.fs;
    let (includes, options) = with_angzarr(fs, out.dir, includes)?;
    let inputs = with_siblings(fs, protos, &includes);
    let inputs: Vec<&str> = inputs.iter().map(String::as_str).collect();
    let set = out.dir.join("angzarr.descriptors");
    let bytes = protoc(fs, out.protoc, &set, &inputs, &includes, false)?;
    let read = angzarr_codegen::files_read(&bytes).map_err(BuildError::Codegen)?;
    let kept: Vec<PathBuf> = (includes.into_iter())
        .filter(|include| !include.starts_with(out.dir))
        .collect();
    let directives = rerun_directives(fs, &read, &kept, options.as_deref())?;
    Ok((bytes, directives))
}

/// `program`'s descriptor set for `protos`, written under `work`.
fn protoc_set(
    fs: &dyn Fs,
    program: &Path,
    work: &Path,
    protos: &[&str],
    includes: &Includes<'_>,
) -> Result<Vec<u8>, BuildError> {
    let roots = with_angzarr(fs, work, includes)?.0;
    protoc(
        fs,
        program,
        &work.join("angzarr.descriptors"),
        protos,
        &roots,
        false,
    )
}

/// The descriptor set protoc (`program`) writes to `set` for `protos`
/// (`--include_imports`, so angzarr's options survive), with their source
/// info (comments) when `source_info`. protoc opens its files itself, so it
/// is given where `fs` puts `set` and `includes` on disk.
fn protoc(
    fs: &dyn Fs,
    program: &Path,
    set: &Path,
    protos: &[&str],
    includes: &[PathBuf],
    source_info: bool,
) -> Result<Vec<u8>, BuildError> {
    let output = Command::new(program)
        .arg("--include_imports")
        .args(source_info.then_some("--include_source_info"))
        .arg(format!("--descriptor_set_out={}", real(fs, set)?.display()))
        .args(
            reals(fs, includes)?
                .iter()
                .map(|i| format!("-I{}", i.display())),
        )
        .args(protos)
        .output()
        .map_err(|e| BuildError::Protoc {
            ext_err_txt: e.to_string(),
        })?;
    if !output.status.success() {
        return Err(BuildError::Protoc {
            ext_err_txt: String::from_utf8_lossy(&output.stderr).trim().to_string(),
        });
    }
    fs.read(set).map_err(|e| io(set, &e))
}

fn out_dir() -> Result<PathBuf, BuildError> {
    std::env::var_os("OUT_DIR")
        .map(PathBuf::from)
        .ok_or(BuildError::NoOutDir)
}

/// The import name of angzarr's options: the file that marks an include as
/// the consumer's own copy of angzarr's protos.
const OPTIONS_PROTO: &str = "io/angzarr/v1/options.proto";

/// `includes`' own roots, then angzarr's ([`AngzarrProtos`]), then the
/// codegen options (`angzarr_codegen::CODEGEN_PROTO`), written under `out`;
/// and the vendored copy of angzarr's options, when declared, checked once
/// here. An `out` that is not absolute is refused
/// ([`BuildError::OutDirNotAbsolute`]) before anything is written: every
/// generator reaches this first, and a relative one would write into the
/// working directory (Cargo's `OUT_DIR` is absolute). An own root holding angzarr's options is refused
/// ([`BuildError::OwnRootHoldsAngzarrOptions`]): protoc takes the first
/// match, so it would shadow the declared copy.
///
/// The embedded copy lives in `out/angzarr-proto`, with the codegen options.
/// Vendored, the codegen options sit alone in `out/angzarr-codegen`: nothing
/// an earlier embedded build left in `out` is on the include path.
fn with_angzarr(
    fs: &dyn Fs,
    out: &Path,
    includes: &Includes<'_>,
) -> Result<(Vec<PathBuf>, Option<PathBuf>), BuildError> {
    if !out.is_absolute() {
        return Err(BuildError::OutDirNotAbsolute {
            path: out.display().to_string(),
        });
    }
    for root in includes.own {
        if is_file(fs, &Path::new(root).join(OPTIONS_PROTO))? {
            return Err(BuildError::OwnRootHoldsAngzarrOptions {
                root: (*root).to_string(),
            });
        }
    }
    let (angzarr, options, dir) = match includes.angzarr {
        AngzarrProtos::Embedded => {
            let dir = out.join("angzarr-proto");
            for file in angzarr_proto::protos::FILES {
                write_creating(fs, &dir.join(file.path), file.contents)?;
            }
            (dir.clone(), None, dir)
        }
        AngzarrProtos::Vendored(root) => {
            let options = vendored_options(fs, root)?;
            (
                PathBuf::from(root),
                Some(options),
                out.join("angzarr-codegen"),
            )
        }
    };
    let (name, source) = angzarr_codegen::CODEGEN_PROTO;
    write_creating(fs, &dir.join(name), source)?;
    let mut roots: Vec<PathBuf> = includes.own.iter().map(PathBuf::from).collect();
    roots.push(angzarr);
    if options.is_some() {
        roots.push(dir);
    }
    Ok((roots, options))
}

/// The consumer's own copy of angzarr's options under `root`: the file
/// that makes `root` angzarr's proto root, or why it is not.
fn vendored_options(fs: &dyn Fs, root: &str) -> Result<PathBuf, BuildError> {
    let options = Path::new(root).join(OPTIONS_PROTO);
    if is_file(fs, &options)? {
        Ok(options)
    } else {
        Err(BuildError::NoVendoredOptions {
            root: root.to_string(),
        })
    }
}

/// Cargo reruns the build script when a file it read changes: the
/// consumer's copy of angzarr's options (embedded, they change with this
/// crate), and each proto of `read`, by import name, found under the first
/// of `includes` holding it, each once. A proto none holds is protoc's own
/// (`google/protobuf/*`), and changes with protoc, which a build script
/// names (`PROTOC`). As `cargo:` lines, each path where `fs` puts it on
/// disk: Cargo reads the file itself.
fn rerun_directives(
    fs: &dyn Fs,
    read: &[String],
    includes: &[PathBuf],
    options: Option<&Path>,
) -> Result<Vec<String>, BuildError> {
    let mut lines = Vec::new();
    if let Some(options) = options {
        lines.push(rerun_if_changed(fs, options)?);
    }
    for proto in read {
        if let Some(include) = first_holding(fs, includes, proto) {
            let line = rerun_if_changed(fs, &include.join(proto))?;
            if !lines.contains(&line) {
                lines.push(line);
            }
        }
    }
    Ok(lines)
}

/// Cargo's directive to rerun when the file at `path` (on `fs`) changes.
fn rerun_if_changed(fs: &dyn Fs, path: &Path) -> Result<String, BuildError> {
    Ok(format!(
        "cargo:rerun-if-changed={}",
        real(fs, path)?.display()
    ))
}

/// The first of `includes` holding `proto` on `fs`; an include that cannot
/// be looked in does not hold it.
fn first_holding<'a>(fs: &dyn Fs, includes: &'a [PathBuf], proto: &str) -> Option<&'a PathBuf> {
    includes
        .iter()
        .find(|include| fs.exists(&include.join(proto)).unwrap_or(false))
}

/// The real filesystem, a relative path resolved against the process's
/// working directory (a build script's is its crate's): what the entry
/// points that write to `OUT_DIR` work on.
fn host_fs() -> Result<file_system::Os, BuildError> {
    match std::env::current_dir() {
        Ok(cwd) => file_system::Os::new(os::host(), &cwd).map_err(|e| io(&cwd, &e)),
        Err(why) => Ok(file_system::Os::without_cwd(os::host(), why)),
    }
}

/// Where `fs` puts `path` on disk: for what opens it itself (protoc,
/// prost-build, buf, uv, Cargo), never for generated source.
fn real(fs: &dyn Fs, path: &Path) -> Result<PathBuf, BuildError> {
    fs.real_path(path).map_err(|e| io(path, &e))
}

/// [`real`] of each of `paths`.
fn reals(fs: &dyn Fs, paths: &[PathBuf]) -> Result<Vec<PathBuf>, BuildError> {
    paths.iter().map(|path| real(fs, path)).collect()
}

/// The text of the file at `path`; a link there to nothing is refused as one
/// ([`BuildError::DanglingLink`]).
fn read_text(fs: &dyn Fs, path: &Path) -> Result<String, BuildError> {
    fs.read_to_string(path).map_err(|e| {
        let absent = e.kind() == std::io::ErrorKind::NotFound;
        match fs.read_link(path) {
            Ok(target) if absent => BuildError::DanglingLink {
                path: path.display().to_string(),
                target: target.display().to_string(),
            },
            _ => io(path, &e),
        }
    })
}

/// Whether anything is at `path`; failing to find out is an error, never
/// "absent".
fn exists(fs: &dyn Fs, path: &Path) -> Result<bool, BuildError> {
    match fs.symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(io(path, &e)),
    }
}

/// Whether a file is at `path`: nothing there is not one.
fn is_file(fs: &dyn Fs, path: &Path) -> Result<bool, BuildError> {
    match fs.metadata(path) {
        Ok(meta) => Ok(meta.kind == Kind::File),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(io(path, &e)),
    }
}

/// `source` replacing the file at `path` whole (its directory must exist),
/// keeping an existing file's mode.
fn write(fs: &dyn Fs, path: &Path, source: impl AsRef<[u8]>) -> Result<(), BuildError> {
    fs.write_atomic(path, source.as_ref(), Perms::KeepOr(Mode::FILE))
        .map_err(|e| io(path, &e))
}

/// [`write`], its directory made first.
fn write_creating(fs: &dyn Fs, path: &Path, source: impl AsRef<[u8]>) -> Result<(), BuildError> {
    if let Some(parent) = path.parent() {
        fs.create_dir_all(parent, Mode::DIR)
            .map_err(|e| io(parent, &e))?;
    }
    write(fs, path, source)
}

fn io(path: &Path, error: &std::io::Error) -> BuildError {
    BuildError::Io {
        path: path.display().to_string(),
        ext_err_txt: error.to_string(),
    }
}

/// Why generation failed. A build script that returns it fails the build
/// with its English text (its `Debug`).
#[derive(Clone, PartialEq, Eq)]
pub enum BuildError {
    /// Not run by Cargo: `OUT_DIR` is unset.
    NoOutDir,
    /// The output directory is empty or relative: Cargo's `OUT_DIR` is absolute, and a relative one
    /// would write the generated files into the process's working directory.
    OutDirNotAbsolute { path: String },
    /// Reading or writing a file under `OUT_DIR`.
    Io { path: String, ext_err_txt: String },
    /// The file to read at `path` is a symbolic link to `target`, where
    /// nothing is. Left as it is.
    DanglingLink { path: String, target: String },
    /// protoc could not run, or refused the protos.
    Protoc { ext_err_txt: String },
    /// prost-build failed.
    Prost { ext_err_txt: String },
    /// `buf generate` could not run, or failed.
    Buf { ext_err_txt: String },
    /// `uv` could not run, or failed.
    Uv { ext_err_txt: String },
    /// `program`, a tool a Python project is made with (`buf`, `uv`), is not on
    /// `PATH`.
    NotInstalled { program: String },
    /// A generated file's path holds a file without the generated marker:
    /// edited by hand, or written by hand in its place. Never overwritten.
    GeneratedUnmarked { path: String },
    /// A vendored angzarr proto root ([`AngzarrProtos::Vendored`]) does not
    /// hold `io/angzarr/v1/options.proto`.
    NoVendoredOptions { root: String },
    /// One of a build's own proto roots holds `io/angzarr/v1/options.proto`:
    /// protoc takes the first match, so it would shadow the copy the build
    /// declares ([`AngzarrProtos`]).
    OwnRootHoldsAngzarrOptions { root: String },
    /// A package [`wire_with`] is told to take from another crate is the
    /// package of `proto`, one of the protos it generates: prost would
    /// generate none of its types, and its module would be empty.
    ExternPackageListed { package: String, proto: String },
    /// The generator refused the protos: answered as the refusal it wraps,
    /// its code (a spec key where the generator's is one, decision 14.157)
    /// and args.
    Codegen(angzarr_codegen::CodegenError),
}

/// Its code and args (decision 14.37); a build script shows it in English
/// (its `Debug`).
impl fmt::Display for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

/// A build script's `main` returning `Result<(), BuildError>` prints the
/// error with `Debug`, where a person reads it: its English, its message in
/// this crate's catalog ([`EN_US`]), the generator's refusal its own message
/// in the generator's ([`angzarr_codegen::EN_US`]), or under a spec key the
/// spec's ([`angzarr_proto::REASONS_EN_US`]).
impl fmt::Debug for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BuildError::Codegen(error) => fmt::Display::fmt(&English(catalog_of(error), error), f),
            _ => fmt::Display::fmt(&English(EN_US.1, self), f),
        }
    }
}

/// The catalog holding `refusal`'s message: the spec's for a spec key, else
/// the generator's.
fn catalog_of(refusal: &dyn Diagnostic) -> &'static str {
    match angzarr_proto::reason_key_args(refusal.code()) {
        Some(_) => angzarr_proto::REASONS_EN_US.1,
        None => angzarr_codegen::EN_US.1,
    }
}

impl std::error::Error for BuildError {}

impl Diagnostic for BuildError {
    fn code(&self) -> &str {
        match self {
            BuildError::NoOutDir => code!("no-out-dir"),
            BuildError::OutDirNotAbsolute { .. } => code!("out-dir-not-absolute"),
            BuildError::Io { .. } => code!("io"),
            BuildError::DanglingLink { .. } => code!("dangling-link"),
            BuildError::Protoc { .. } => code!("protoc"),
            BuildError::Prost { .. } => code!("prost"),
            BuildError::Buf { .. } => code!("buf"),
            BuildError::Uv { .. } => code!("uv"),
            BuildError::NotInstalled { .. } => code!("not-installed"),
            BuildError::GeneratedUnmarked { .. } => code!("generated-unmarked"),
            BuildError::NoVendoredOptions { .. } => code!("no-vendored-options"),
            BuildError::OwnRootHoldsAngzarrOptions { .. } => {
                code!("own-root-holds-angzarr-options")
            }
            BuildError::ExternPackageListed { .. } => code!("extern-package-listed"),
            BuildError::Codegen(error) => error.code(),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            BuildError::NoOutDir => Vec::new(),
            BuildError::Io { path, ext_err_txt } => vec![
                ("path", path.as_str().into()),
                ("ext_err_txt", ext_err_txt.as_str().into()),
            ],
            BuildError::DanglingLink { path, target } => vec![
                ("path", path.as_str().into()),
                ("target", target.as_str().into()),
            ],
            BuildError::Protoc { ext_err_txt }
            | BuildError::Prost { ext_err_txt }
            | BuildError::Buf { ext_err_txt }
            | BuildError::Uv { ext_err_txt } => {
                vec![("ext_err_txt", ext_err_txt.as_str().into())]
            }
            BuildError::OutDirNotAbsolute { path } | BuildError::GeneratedUnmarked { path } => {
                vec![("path", path.as_str().into())]
            }
            BuildError::NotInstalled { program } => vec![("program", program.as_str().into())],
            BuildError::NoVendoredOptions { root }
            | BuildError::OwnRootHoldsAngzarrOptions { root } => {
                vec![("root", root.as_str().into())]
            }
            BuildError::ExternPackageListed { package, proto } => vec![
                ("package", package.as_str().into()),
                ("proto", proto.as_str().into()),
            ],
            BuildError::Codegen(error) => error.args(),
        }
    }

    fn related(&self) -> Vec<&dyn Diagnostic> {
        match self {
            BuildError::Codegen(error) => error.related(),
            _ => Vec::new(),
        }
    }
}

/// One value of every error and warning this crate defines, for the catalog
/// test: a generator's refusal is the generator's (`angzarr_codegen`'s samples).
pub fn diagnostic_samples() -> Vec<Box<dyn Diagnostic>> {
    let mut samples: Vec<Box<dyn Diagnostic>> = error_samples()
        .into_iter()
        .map(|e| Box::new(e) as Box<dyn Diagnostic>)
        .collect();
    samples.push(Box::new(coded_diagnostic::Report::new(code!(
        "generated-unmarked-fix"
    ))));
    samples.push(Box::new(reactor_left_out("x")));
    samples
}

/// One of every [`BuildError`].
fn error_samples() -> Vec<BuildError> {
    let s = || "x".to_string();
    vec![
        BuildError::NoOutDir,
        BuildError::OutDirNotAbsolute { path: s() },
        BuildError::Io {
            path: s(),
            ext_err_txt: s(),
        },
        BuildError::DanglingLink {
            path: s(),
            target: s(),
        },
        BuildError::Protoc { ext_err_txt: s() },
        BuildError::Prost { ext_err_txt: s() },
        BuildError::Buf { ext_err_txt: s() },
        BuildError::Uv { ext_err_txt: s() },
        BuildError::NotInstalled { program: s() },
        BuildError::GeneratedUnmarked { path: s() },
        BuildError::NoVendoredOptions { root: s() },
        BuildError::OwnRootHoldsAngzarrOptions { root: s() },
        BuildError::ExternPackageListed {
            package: s(),
            proto: s(),
        },
    ]
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
