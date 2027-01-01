//! What a crate's `build.rs` calls to generate its code from its protos, into
//! `OUT_DIR` and never into the source tree: [`generate`], or [`Generation`] for another
//! layout than `proto/`. And the one thing written into the source tree, once, as the
//! user's: the scaffold ([`scaffold_into`], behind `angzarr scaffold components`).
//!
//! [`generate`] reads the build environment itself (`OUT_DIR`, `PROTOC` and Cargo's
//! variables) and prints what it tells Cargo, so a calling build script needs none of
//! it: a crate whose lints forbid `std::env` in its own code (a pure core) has a build
//! script that is one call. Each `_into` is the host's seam: it takes all of that from
//! its caller ([`Out`], [`Crate`]) and returns what it tells Cargo, reading no
//! environment and printing nothing.
//!
//! Proto paths are import names, relative to one of the `includes` roots (as a
//! `.proto` file's own `import` names them), given as [`Includes`]: the
//! consumer's own roots, and where angzarr's protos come from
//! ([`AngzarrProtos`]), angzarr-proto's embedded copy or the consumer's own.
//! What runs protoc outside a build script (the scaffolds, [`lint_app`]) works in a directory the host gives, with the
//! protoc it names ([`Protoc`]); the crate reads no temporary directory of
//! its own.
//!
//! Every file this crate reads or writes goes through rust-support's
//! `file_system::Fs` (a dependency for that alone, with `os` for the host's
//! syscalls and file modes): a function given a path takes the filesystem
//! the path is on, and the entry point that writes to `OUT_DIR` uses the
//! real one, relative paths resolved against the process's working
//! directory. What opens files itself (protoc, prost-build, uv, and
//! Cargo reading `rerun-if-changed`) is given where the filesystem puts
//! them on disk (`Fs::real_path`); generated source never names a path.

use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Command;

use angzarr_proto::v1::AngzarrReason;
use coded_diagnostic::{Arg, Diagnostic, catalog, code};
use file_system::{Fs, Kind, Perms, normalize_lexically};
use os::Mode;

mod completed;
mod generation;
mod python_app;
mod python_messages;

pub use generation::{Crate, Generation};
pub use python_app::{proto_names, python_app_into};
pub use python_messages::python_protoc_fits;

pub use angzarr_codegen::{
    ANGZARR_BUILD_GIT, ANGZARR_BUILD_REV, ANGZARR_EMBEDDED_REV, AppLint, AppSeed, DomainCrate,
    Existing, Exposure, Linted, Notes, Owner, PROTO_DIR, PinDrift, PythonApp, RetrySeed,
    ScaffoldFile,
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

/// Generates everything of the crate that a build script is of, from each `.proto` below
/// its `proto/`: `build.rs` is this one call, and the crate's root includes the result by
/// `angzarr_embedded::include_generated!()`.
///
/// The crate then has the modules `wire` (the Protobuf types, prost's), `domain` (the
/// messages, their clients and the interfaces that the business logic is written with)
/// and, where its protos declare components, `adapters`, `descriptors` and `Components`,
/// which hands the runtime each `crate::default_<component>::Default<Component>`. With
/// one package, `domain` is that package's; with several, each is below it as its name
/// is (`domain::shop::v1`), and so in `wire`.
///
/// - **An import of another crate's proto** is found by itself, and its types are that
///   crate's, where the crate is one of `[dependencies]`, calls this function too, and
///   has a `links` key in its `Cargo.toml` (any name that no other crate has, such as its
///   own). Cargo hands on nothing without one.
/// - **Protos of types alone** are a crate as any other: its users name its types.
/// - **Protos of policies and reactors alone**, between the aggregates of other crates,
///   have no types: `domain` holds their interfaces.
/// - **An application with an `angzarr.yaml`** beside its `Cargo.toml` has registered
///   what that lists in process, and an aggregate that a child process serves is only
///   named, as what a policy sends to. Cargo cannot watch for a file that is not there:
///   after adding one to a crate that was built, change `build.rs` too, or `touch` it.
///
/// Cargo runs the build script again when a proto is added, changed or removed.
/// [`Generation`] says what is otherwise in another layout.
pub fn generate() -> Result<(), BuildError> {
    Generation::new().generate()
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

/// A diagnostic in English where a build script shows it: its message in
/// the catalog `.0`, filled with its args ([`catalog::render`]).
struct English<'a>(&'static str, &'a dyn Diagnostic);

impl fmt::Display for English<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        catalog::render(self.0, self.1, f)
    }
}

/// The crate's directory, as Cargo gives it to the build script.
fn manifest_dir() -> PathBuf {
    std::env::var_os("CARGO_MANIFEST_DIR")
        .map(PathBuf::from)
        .unwrap_or_default()
}

/// What to do about `refused`, where the spec's message for it says no more than
/// what is wrong, or says it without the lines to write.
fn what_to_do(refused: &angzarr_codegen::CodegenError) -> Option<coded_diagnostic::Report> {
    use angzarr_codegen::{CodegenError, MarkupError};
    if let CodegenError::Markup(MarkupError::FactEventsUndeclared { type_name, .. }) = refused {
        return Some(fact_events(type_name));
    }
    let unmapped = AngzarrReason::WellKnownTypeUnmapped.as_str_name();
    (refused.code() == unmapped).then(wire_only)
}

/// The lines that say which events an aggregate records for `fact`.
fn fact_events(fact: &str) -> coded_diagnostic::Report {
    let name = fact.rsplit('.').next().unwrap_or(fact);
    let lines = format!(
        "\n  message {name} {{\n    message Emits {{\n      \
         // Each event that it records, such as\n      \
         // OrderCancelled order_cancelled = 1;\n    }}\n  }}"
    );
    coded_diagnostic::Report::new(code!("fact-events")).arg("lines", lines)
}

/// What to do with a message that holds what has no domain type.
fn wire_only() -> coded_diagnostic::Report {
    coded_diagnostic::Report::new(code!("no-domain-type"))
}

/// The startup of an angzarr-embedded application (see
/// `angzarr_codegen::app`) under `root`, the crate root: `Cargo.toml`, `src/lib.rs` and
/// `src/main.rs`, and `angzarr.yaml` and `src/driver.rs` where it needs a host config,
/// written once from `seed` and the user's from then on; `build.rs` the CLI's,
/// rewritten from the protos and the `angzarr.yaml` and `Cargo.toml` on disk on every
/// run. With
/// a new `src/main.rs` comes the first implementation of each component that `src/lib.rs`
/// declares a module for, as [`scaffold_into`] writes it, so the project
/// builds; an application that has its main is not given them again, since
/// one that its author deleted cannot be told from a new one; nor a library, where he keeps
/// it all in his main. A library or a manifest that is there before its main is kept, and the
/// lines that the new main needs of it are its [`Notes::lacks`]. In a Cargo workspace a new `Cargo.toml` has no profiles, which only
/// the workspace's root gives. Where `protos` are all
/// that the project's own `proto/` holds, the build script names none. A config with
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
    let manifest = on_disk(MANIFEST)?;
    let bytes = scaffold_descriptors(fs, protos, protoc)?;
    angzarr_codegen::prost_names(&bytes, protos).map_err(BuildError::Codegen)?;
    let mut seed = seed.clone();
    if seed.includes == [angzarr_codegen::PROTO_DIR] && generation::are_all(fs, root, protos) {
        seed.includes.clear();
    }
    let files = angzarr_codegen::app(
        &bytes,
        protos,
        &seed,
        config.as_deref(),
        manifest.as_deref(),
        in_workspace(fs, root),
    );
    let mut files = files.map_err(BuildError::Codegen)?;
    angzarr_codegen::rust_names(&bytes, protos).map_err(BuildError::Codegen)?;
    let library = on_disk(LIB)?;
    let mut lacks = Vec::new();
    if !exists(fs, &root.join(MAIN))? {
        files.extend(implementations(&bytes, protos, &files)?);
        lacks = lacked(&files, library.as_deref(), manifest.as_deref())?;
    } else if library.is_none() {
        files.retain(|file| file.path != LIB);
    }
    // The last written: until it is there, a run that was cut short is one
    // that the next run finishes, implementations included.
    files.sort_by_key(|file| file.path == MAIN);
    let mut done = write_scaffold(fs, root, files, Existing::Keep)?;
    for file in &mut done {
        if let Scaffolded::Kept { path, notes } = file
            && let Some(at) = lacks.iter().position(|(its, _)| *path == root.join(its))
        {
            notes.lacks = lacks.swap_remove(at).1;
        }
    }
    Ok(done)
}

/// What the author's `library` and `manifest`, those that there are, lack of the ones in
/// `files`, each by its path: the lines that a new main does not compile without.
fn lacked(
    files: &[angzarr_codegen::ScaffoldFile],
    library: Option<&str>,
    manifest: Option<&str>,
) -> Result<Vec<(&'static str, Vec<String>)>, BuildError> {
    let fresh = |path: &str| {
        let file = files.iter().find(|file| file.path == path);
        file.map_or("", |file| file.source.as_str())
    };
    let mut lacks = Vec::new();
    if let Some(mine) = library {
        lacks.push((LIB, lines_lacked(fresh(LIB), mine)));
    }
    if let Some(mine) = manifest {
        let lines = angzarr_codegen::dependencies_lacked(fresh(MANIFEST), mine);
        lacks.push((MANIFEST, lines.map_err(BuildError::Codegen)?));
    }
    Ok(lacks)
}

/// The lines of code of `fresh`, a scaffolded library, that the author's, `mine`, has not.
fn lines_lacked(fresh: &str, mine: &str) -> Vec<String> {
    let code = |line: &&str| !line.is_empty() && !line.starts_with("//");
    let has = |line: &str| mine.lines().any(|its| its.trim() == line);
    let lacked = fresh.lines().filter(code).filter(|line| !has(line));
    lacked.map(str::to_string).collect()
}

/// Whether the package at `root`, which need not be there yet, is in a Cargo workspace:
/// that of the first folder above it whose manifest has one. There
/// [`app_scaffold_into`] gives its manifest no profiles.
pub fn in_workspace(fs: &dyn Fs, root: &Path) -> bool {
    let there = root.ancestors().find_map(|dir| {
        let named = match dir.as_os_str().is_empty() {
            true => Path::new("."),
            false => dir,
        };
        let real = fs.canonicalize(named).ok()?;
        Some(real.join(root.strip_prefix(dir).ok()?))
    });
    let Some(root) = there else { return false };
    let member = |dir: &Path| {
        let manifest = fs.read_to_string(&dir.join("Cargo.toml")).ok()?;
        angzarr_codegen::workspace_member(&manifest, root.strip_prefix(dir).ok()?)
    };
    root.ancestors().skip(1).find_map(member).unwrap_or(false)
}

/// An application's main, from its root.
const MAIN: &str = "src/main.rs";
/// Its library, from its root.
const LIB: &str = "src/lib.rs";
/// Its manifest, from its root.
const MANIFEST: &str = "Cargo.toml";

/// The first implementation of each component that the application of `startup`, its
/// startup files, a host config among them or not, runs in process: under `src`,
/// where the startup's lib.rs declares its module.
fn implementations(
    descriptor_set: &[u8],
    protos: &[&str],
    startup: &[angzarr_codegen::ScaffoldFile],
) -> Result<Vec<angzarr_codegen::ScaffoldFile>, BuildError> {
    let codegen = BuildError::Codegen;
    let config = (startup.iter()).find(|f| f.path == angzarr_codegen::HOST_CONFIG);
    let config = config.map(|file| file.source.as_str());
    let in_process = angzarr_codegen::in_process_components(config, descriptor_set, protos);
    let in_process = in_process.map_err(codegen)?;
    let names = angzarr_codegen::component_names(descriptor_set, protos).map_err(codegen)?;
    let listed = |component: &str| {
        (names.iter()).any(|n| n.component == component && in_process.contains(&n.name))
    };
    let mut files = scaffold_files(descriptor_set, protos, &LayerPaths::default())?;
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
/// refusal writes none; what the build of these protos will refuse for its name is refused.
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
/// layer at `domain`'s. A package not named is where [`generate`] places it in a
/// crate that has the protos scaffolded and no others.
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
    angzarr_codegen::rust_names(&bytes, protos).map_err(BuildError::Codegen)?;
    let files = scaffold_files(&bytes, protos, layers)?;
    write_scaffold(fs, src, files, existing)
}

/// The first implementation of each component of `protos`, its types where `layers`
/// says, else where [`generate`] places them.
fn scaffold_files(
    descriptor_set: &[u8],
    protos: &[&str],
    layers: &LayerPaths<'_>,
) -> Result<Vec<angzarr_codegen::ScaffoldFile>, BuildError> {
    let (mut wire, mut domain) = generation::located_in_crate(descriptor_set, protos)?;
    let given = |paths: &[(&str, &str)]| -> Vec<(String, String)> {
        let owned = |(package, path): &(&str, &str)| (package.to_string(), path.to_string());
        paths.iter().map(owned).collect()
    };
    wire.extend(given(layers.wire));
    domain.extend(given(layers.domain));
    let (wire, domain) = (generation::paths(&wire), generation::paths(&domain));
    angzarr_codegen::scaffold_with(descriptor_set, protos, &wire, &domain)
        .map_err(BuildError::Codegen)
}

/// The uv project of one Python aggregate (see
/// `angzarr_codegen::scaffold_python`) under `root`, as [`scaffold_into`]
/// writes a Rust scaffold: a user's file once, a generated file every time; and its
/// message types. A protoc whose message types the project could not use is refused first
/// ([`python_protoc_fits`]).
pub fn scaffold_python_into(
    fs: &dyn Fs,
    root: &Path,
    protos: &[&str],
    protoc: &Protoc<'_>,
    app: &PythonApp,
    existing: Existing,
) -> Result<Vec<Scaffolded>, BuildError> {
    python_protoc_fits(fs, root, protoc.program)?;
    let bytes = scaffold_descriptors(fs, protos, protoc)?;
    let files =
        angzarr_codegen::scaffold_python(&bytes, protos, app).map_err(BuildError::Codegen)?;
    let paths = angzarr_codegen::python_protos(&bytes, protos, app).map_err(BuildError::Codegen)?;
    let done = write_scaffold(fs, root, files, existing)?;
    let gen_dir = root.join(angzarr_codegen::python_modules(app));
    python_messages::message_types(fs, &gen_dir, (&bytes, &paths), protoc)?;
    Ok(done)
}

/// protoc's descriptor set for a scaffold: `protos`, and every other proto
/// in their directories, so a component a scaffolded message names (a
/// policy, a projector) is found without being scaffolded.
fn scaffold_descriptors(
    fs: &dyn Fs,
    protos: &[&str],
    protoc: &Protoc<'_>,
) -> Result<Vec<u8>, BuildError> {
    let own: Vec<PathBuf> = protoc.includes.own.iter().map(PathBuf::from).collect();
    protos
        .iter()
        .try_for_each(|proto| is_import(fs, proto, &own))?;
    let work = scratch_dir(fs, protoc.scratch)?;
    let inputs = with_siblings(fs, protos, &own);
    let inputs: Vec<&str> = inputs.iter().map(String::as_str).collect();
    let bytes = protoc_set(fs, protoc.program, &work, &inputs, &protoc.includes);
    let _ = fs.remove_dir_all(&work);
    bytes.map_err(|error| proto_absent(fs, protos, &own, error))
}

/// Refuses `proto` where it is the path of a file in one of `includes`, and not the name by
/// which another would import it: protoc takes no path to there from elsewhere.
fn is_import(fs: &dyn Fs, proto: &str, includes: &[PathBuf]) -> Result<(), BuildError> {
    let path = Path::new(proto);
    let is_plain = path
        .components()
        .all(|part| matches!(part, std::path::Component::Normal(_)));
    if is_plain && first_holding(fs, includes, proto).is_some() {
        return Ok(());
    }
    let on_disk = |path: &Path| fs.real_path(path).map(|path| normalize_lexically(&path));
    let below = |include: &PathBuf| {
        let file = on_disk(path).ok()?;
        let name = file.strip_prefix(on_disk(include).ok()?).ok()?;
        Some(name.to_string_lossy().replace('\\', "/"))
    };
    match includes.iter().find_map(below) {
        Some(name) if fs.exists(path).unwrap_or(false) => Err(BuildError::ProtoByPath {
            proto: proto.to_string(),
            name,
        }),
        _ => Ok(()),
    }
}

/// protoc's failure, `error`, said of the first of `protos` that is in none of `includes`:
/// protoc's words for it say what it did with the
/// name, and not that the file is not there. Any other failure is as it is.
fn proto_absent(
    fs: &dyn Fs,
    protos: &[&str],
    includes: &[PathBuf],
    error: BuildError,
) -> BuildError {
    let BuildError::Protoc { ext_err_txt } = &error else {
        return error;
    };
    let absent = |proto: &&&str| first_holding(fs, includes, proto).is_none();
    match protos.iter().find(absent) {
        Some(proto) => BuildError::ProtoAbsent {
            proto: proto.to_string(),
            ext_err_txt: ext_err_txt.clone(),
        },
        None => error,
    }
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
            let completion = match path.extension().is_some_and(|ext| ext == "py") {
                true => {
                    let python = completed::by_uv(&real(fs, root)?);
                    completed::checked(python, (&file, &mine), completion)?
                }
                false => completion,
            };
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
/// longer scaffolded (item S Q9), and each folder that is then empty. A file without the marker is never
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
            remove_emptied(fs, &path)?;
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

/// Removes `dir` if there is nothing in it, or nothing but what Python compiled of what
/// was: a folder in `_gen` is a package, which a reader takes for a component.
fn remove_emptied(fs: &dyn Fs, dir: &Path) -> Result<(), BuildError> {
    let entries = fs.read_dir(dir).map_err(|e| io(dir, &e))?;
    match entries.iter().all(|entry| entry.name == "__pycache__") {
        true => fs.remove_dir_all(dir).map_err(|e| io(dir, &e)),
        false => Ok(()),
    }
}

/// `uv lock` in `root`: the `uv.lock` angzarr-embedded's `uv run --locked`
/// needs. A lock whose protobuf refuses the message types that the protoc `program` writes
/// is refused ([`python_protoc_fits`]): uv may be held to older releases.
pub fn lock_python(fs: &dyn Fs, root: &Path, program: &Path) -> Result<(), BuildError> {
    run(fs, root, "uv", &["lock"], |ext_err_txt| BuildError::Uv {
        ext_err_txt,
    })?;
    python_protoc_fits(fs, root, program)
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
/// prost-build, uv, Cargo), never for generated source.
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
    /// `proto`, which the caller names, is in none of the includes, and protoc failed on it.
    ProtoAbsent { proto: String, ext_err_txt: String },
    /// `proto` is the path of a file in an include, where others import it as `name`.
    ProtoByPath { proto: String, name: String },
    /// prost-build failed.
    Prost { ext_err_txt: String },
    /// `uv` could not run, or failed.
    Uv { ext_err_txt: String },
    /// `program`, a tool a Python project is made with (`protoc`, `uv`), is not on
    /// `PATH`.
    NotInstalled { program: String },
    /// The protoc that is there, of `version`, is none whose Python the library's protobuf
    /// takes ([`angzarr_codegen::PYTHON_PROTOC`]).
    ProtocUnfit { version: String },
    /// The protoc that is there, of `version`, is newer than the protobuf that the lock of
    /// the project at `path` has, `locked`, which so refuses what it writes.
    ProtocAheadOfLock {
        version: String,
        locked: String,
        path: String,
    },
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
    /// There is no `.proto` below `path`, or no such directory.
    NoProtos { path: String },
    /// `proto` names no package: another file, or crate, would have no name for its
    /// types.
    NoPackage { proto: String },
    /// The types of `package` are in two crates, `first` and `second`: which of them a
    /// message holds would be anyone's guess.
    PackageInTwoCrates {
        package: String,
        first: String,
        second: String,
    },
    /// `proto` is imported, and is neither one of the protos generated here nor one
    /// that a dependency hands out: nobody has its types.
    ProtoOfNobody { proto: String },
    /// A component that the build script names is none that the protos declare.
    NotDeclared { name: String },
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
            BuildError::Codegen(error) => {
                fmt::Display::fmt(&English(catalog_of(error), error), f)?;
                match what_to_do(error) {
                    Some(advice) => write!(f, ". {}", English(EN_US.1, &advice)),
                    None => Ok(()),
                }
            }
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

/// Where `program`, one that a Python project is made with, is to be had.
fn address_of(program: &str) -> &'static str {
    match program {
        "uv" => "https://docs.astral.sh/uv/getting-started/installation/",
        _ => "https://protobuf.dev/installation/",
    }
}

impl Diagnostic for BuildError {
    fn code(&self) -> &str {
        match self {
            BuildError::NoOutDir => code!("no-out-dir"),
            BuildError::OutDirNotAbsolute { .. } => code!("out-dir-not-absolute"),
            BuildError::Io { .. } => code!("io"),
            BuildError::DanglingLink { .. } => code!("dangling-link"),
            BuildError::Protoc { .. } => code!("protoc"),
            BuildError::ProtoAbsent { .. } => code!("proto-absent"),
            BuildError::ProtoByPath { .. } => code!("proto-by-path"),
            BuildError::Prost { .. } => code!("prost"),
            BuildError::Uv { .. } => code!("uv"),
            BuildError::NotInstalled { .. } => code!("not-installed"),
            BuildError::ProtocUnfit { .. } => code!("protoc-unfit"),
            BuildError::ProtocAheadOfLock { .. } => code!("protoc-ahead-of-lock"),
            BuildError::GeneratedUnmarked { .. } => code!("generated-unmarked"),
            BuildError::NoVendoredOptions { .. } => code!("no-vendored-options"),
            BuildError::OwnRootHoldsAngzarrOptions { .. } => {
                code!("own-root-holds-angzarr-options")
            }
            BuildError::NoProtos { .. } => code!("no-protos"),
            BuildError::NoPackage { .. } => code!("no-package"),
            BuildError::PackageInTwoCrates { .. } => code!("package-in-two-crates"),
            BuildError::ProtoOfNobody { .. } => code!("proto-of-nobody"),
            BuildError::NotDeclared { .. } => code!("not-declared"),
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
            BuildError::ProtoByPath { proto, name } => vec![
                ("proto", proto.as_str().into()),
                ("name", name.as_str().into()),
            ],
            BuildError::ProtoAbsent { proto, ext_err_txt } => vec![
                ("proto", proto.as_str().into()),
                ("ext_err_txt", ext_err_txt.as_str().into()),
            ],
            BuildError::Protoc { ext_err_txt }
            | BuildError::Prost { ext_err_txt }
            | BuildError::Uv { ext_err_txt } => {
                vec![("ext_err_txt", ext_err_txt.as_str().into())]
            }
            BuildError::OutDirNotAbsolute { path }
            | BuildError::GeneratedUnmarked { path }
            | BuildError::NoProtos { path } => vec![("path", path.as_str().into())],
            BuildError::NotInstalled { program } => vec![
                ("program", program.as_str().into()),
                ("url", address_of(program).into()),
            ],
            BuildError::ProtocUnfit { version } => python_messages::unfit_args(version),
            BuildError::ProtocAheadOfLock {
                version,
                locked,
                path,
            } => vec![
                ("version", version.as_str().into()),
                ("locked", locked.as_str().into()),
                ("path", path.as_str().into()),
            ],
            BuildError::NoVendoredOptions { root }
            | BuildError::OwnRootHoldsAngzarrOptions { root } => {
                vec![("root", root.as_str().into())]
            }
            BuildError::PackageInTwoCrates {
                package,
                first,
                second,
            } => vec![
                ("package", package.as_str().into()),
                ("first", first.as_str().into()),
                ("second", second.as_str().into()),
            ],
            BuildError::ProtoOfNobody { proto } | BuildError::NoPackage { proto } => {
                vec![("proto", proto.as_str().into())]
            }
            BuildError::NotDeclared { name } => vec![("name", name.as_str().into())],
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
    samples.push(Box::new(wire_only()));
    samples.push(Box::new(fact_events("x")));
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
        BuildError::ProtoByPath {
            proto: s(),
            name: s(),
        },
        BuildError::ProtoAbsent {
            proto: s(),
            ext_err_txt: s(),
        },
        BuildError::Prost { ext_err_txt: s() },
        BuildError::Uv { ext_err_txt: s() },
        BuildError::NotInstalled { program: s() },
        BuildError::ProtocUnfit { version: s() },
        BuildError::ProtocAheadOfLock {
            version: s(),
            locked: s(),
            path: s(),
        },
        BuildError::GeneratedUnmarked { path: s() },
        BuildError::NoVendoredOptions { root: s() },
        BuildError::OwnRootHoldsAngzarrOptions { root: s() },
        BuildError::NoProtos { path: s() },
        BuildError::NoPackage { proto: s() },
        BuildError::PackageInTwoCrates {
            package: s(),
            first: s(),
            second: s(),
        },
        BuildError::ProtoOfNobody { proto: s() },
        BuildError::NotDeclared { name: s() },
    ]
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
