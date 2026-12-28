//! What a crate generates from its protos ([`Generation`]): one file in `OUT_DIR`,
//! which the crate's root includes by `angzarr_embedded::include_generated!()`.
//!
//! A type is generated once, in the crate that has its proto. A crate hands out its
//! protos and the paths of their types to the crates that depend on it, by the
//! metadata of a Cargo `links` key; a build script reads what each dependency handed
//! out, so that an import finds its file, and a type its crate.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use angzarr_codegen::{ComponentName, FileRead, Generated, NameKind, Whole, module};
use file_system::{Fs, Kind};
use os::Mode;

use crate::{
    BuildError, English, Includes, OPTIONS_PROTO, Out, Told, first_holding, io, is_file, protoc,
    reactor_left_out, read_text, rerun_directives, rerun_if_changed, tell, with_angzarr,
    with_siblings, write, write_creating,
};

/// The file written: what `angzarr_embedded::include_generated!()` includes.
const GENERATED: &str = "angzarr.rs";

/// What a build script generates: by default everything of the crate, each `.proto`
/// below its `proto/` ([`crate::generate`]). For another layout, say what differs:
///
/// ```no_run
/// # fn main() -> Result<(), angzarr_build::BuildError> {
/// angzarr_build::Generation::new()
///     .include("../../protos")
///     .proto("shop/v1/shop.proto")
///     .package("words.v1", "::words")
///     .generate()
/// # }
/// ```
#[derive(Clone, Debug, Default)]
#[must_use = "nothing is generated until `generate` is called"]
pub struct Generation {
    protos: Vec<String>,
    includes: Vec<PathBuf>,
    packages: BTreeMap<String, String>,
    by_hand: Vec<String>,
    json: bool,
    wire_only: bool,
}

/// The crate that a build script is of, as Cargo tells it.
#[derive(Clone, Copy, Debug)]
pub struct Crate<'a> {
    /// Its directory (`CARGO_MANIFEST_DIR`); absolute.
    pub dir: &'a Path,
    /// Its name (`CARGO_PKG_NAME`).
    pub name: &'a str,
    /// Its version, its components' rules version (`CARGO_PKG_VERSION`).
    pub version: &'a str,
    /// Whether its manifest has a `links` key (`CARGO_MANIFEST_LINKS`), without which
    /// Cargo hands nothing on.
    pub links: bool,
    /// What its dependencies hand out: each `DEP_` variable.
    pub handed: &'a [(String, String)],
}

impl Generation {
    /// Every `.proto` below `proto/`, and nothing said otherwise.
    pub fn new() -> Generation {
        Generation::default()
    }

    /// Generates `proto`, by the name that another would import it by, and no other
    /// but those named so too: for a directory that holds other crates' as well.
    pub fn proto(mut self, proto: impl Into<String>) -> Generation {
        self.protos.push(proto.into());
        self
    }

    /// Finds protos in `dir` too, after `proto/`: a path from the crate's directory.
    /// Nothing in it is generated unless [`Generation::proto`] names it. One that holds
    /// `io/angzarr/v1/options.proto` is where angzarr's own are read, in place of the
    /// copy that angzarr-build brings.
    pub fn include(mut self, dir: impl Into<PathBuf>) -> Generation {
        self.includes.push(dir.into());
        self
    }

    /// Takes the types of the proto package `package` from the Rust path `at`, whose
    /// modules `wire` and `domain` hold them: for a crate that hands out nothing, to
    /// choose between two that do, or where `Cargo.toml` renames the dependency (or it
    /// names its library otherwise than itself), so that this crate calls it `::words`.
    pub fn package(mut self, package: impl Into<String>, at: impl Into<String>) -> Generation {
        self.packages.insert(package.into(), at.into());
        self
    }

    /// Leaves the component `name` (its `component_name`) to be written by hand on the
    /// runtime's own traits, and registered by its author: its types and its
    /// description are generated, its adapter and registration are not.
    pub fn by_hand(mut self, name: impl Into<String>) -> Generation {
        self.by_hand.push(name.into());
        self
    }

    /// Generates the messages' proto3 JSON too, in the module `json`. The crate then
    /// depends on `serde`.
    pub fn json(mut self) -> Generation {
        self.json = true;
        self
    }

    /// Generates the Protobuf types alone (and their JSON, where that is asked for):
    /// for messages that hold what has no domain type, such as `google.protobuf.Any`.
    /// It is so of the whole crate: beside an aggregate, such messages take a crate of
    /// their own.
    pub fn wire_only(mut self) -> Generation {
        self.wire_only = true;
        self
    }

    /// Generates, as a build script of the crate that Cargo runs it for.
    pub fn generate(self) -> Result<(), BuildError> {
        let var = |name: &str| std::env::var(name).unwrap_or_default();
        let (dir, name, version) = (
            crate::manifest_dir(),
            var("CARGO_PKG_NAME"),
            var("CARGO_PKG_VERSION"),
        );
        let handed: Vec<(String, String)> = std::env::vars_os()
            .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
            .filter(|(key, _)| key.starts_with("DEP_"))
            .collect();
        let of = Crate {
            dir: &dir,
            name: &name,
            version: &version,
            links: std::env::var_os("CARGO_MANIFEST_LINKS").is_some(),
            handed: &handed,
        };
        crate::in_build_script(|out| self.generate_into(out, &of))
    }

    /// [`Generation::generate`] into `out`, for the crate `of`.
    pub fn generate_into(&self, out: &Out<'_>, of: &Crate<'_>) -> Result<Told, BuildError> {
        let handed = Handed::of(of.handed);
        let read = Read::of(self, out, of, &handed)?;
        let app = App::of(out.fs, of.dir)?;
        let layout = Layout::of(self, (out.fs, of), &read, &handed, &app)?;
        let mut told = read.told.clone();
        tell(&mut told, app.told.clone());
        let whole = layout.whole(self, out, &read, &app, (of.version, &mut told))?;
        write(out.fs, &out.dir.join(GENERATED), whole.source())?;
        if of.links {
            tell(&mut told, layout.hand_out(out, of, &read)?);
        }
        Ok(told)
    }
}

/// `items` as the generator takes them.
fn strs(items: &[String]) -> Vec<&str> {
    items.iter().map(String::as_str).collect()
}

/// `pairs` as the generator takes them.
pub(crate) fn paths(pairs: &BTreeMap<String, String>) -> Vec<(&str, &str)> {
    pairs
        .iter()
        .map(|(p, r)| (p.as_str(), r.as_str()))
        .collect()
}

/// What a dependency hands out: its protos, in a directory that holds nothing else,
/// and where the types of each package of them are, and of each that they import.
struct Handed {
    dir: PathBuf,
    /// The protos of others that reading its own takes, whose types are not its.
    imports: PathBuf,
    /// Each package's wire types and domain layer, by their Rust paths; the second
    /// empty where it has none.
    packages: BTreeMap<String, (String, String)>,
    imported: BTreeMap<String, (String, String)>,
}

/// The metadata's keys, as this crate writes them; Cargo hands them to a dependent as
/// `DEP_<links>_<key>`.
const PROTOS: &str = "ANGZARR_PROTOS";
const PACKAGES: &str = "ANGZARR_PACKAGES";
const IMPORTS: &str = "ANGZARR_IMPORTS";
const IMPORTED: &str = "ANGZARR_IMPORTED";

impl Handed {
    /// What `vars`, a build script's `DEP_` variables, name.
    fn of(vars: &[(String, String)]) -> Vec<Handed> {
        let mut handed: Vec<Handed> = Vec::new();
        for (key, dir) in vars {
            let Some(links) = key.strip_suffix(PROTOS) else {
                continue;
            };
            let of = |key: &str| {
                let mut told = vars.iter();
                let told = told.find(|(k, _)| k.strip_suffix(key) == Some(links));
                told.map(|(_, value)| value.as_str()).unwrap_or_default()
            };
            handed.push(Handed {
                dir: PathBuf::from(dir),
                imports: PathBuf::from(of(IMPORTS)),
                packages: Handed::located(of(PACKAGES)),
                imported: Handed::located(of(IMPORTED)),
            });
        }
        handed.sort_by(|a, b| a.dir.cmp(&b.dir));
        handed
    }

    /// Each package that `told`, as [`Layout::told`] writes it, has the paths of.
    fn located(told: &str) -> BTreeMap<String, (String, String)> {
        let packages = told.split(',').filter_map(|package| {
            let mut parts = package.split('=').map(str::to_string);
            Some((parts.next()?, (parts.next()?, parts.next()?)))
        });
        packages.collect()
    }

    /// The crate that hands `package` out, as Rust names it.
    fn name(&self, package: &str) -> String {
        let wire = self.packages.get(package).map(|(wire, _)| wire.as_str());
        let name = wire.unwrap_or_default().trim_start_matches("::");
        name.split("::").next().unwrap_or_default().to_string()
    }
}

/// The protos that a generation read.
struct Read {
    /// Those that it generates, by their import names, sorted.
    protos: Vec<String>,
    /// The packages of those, sorted.
    own: Vec<String>,
    /// The files that they import themselves.
    imports: BTreeSet<String>,
    /// The descriptor set of those and every other proto beside one of them: a
    /// component stands in a file of its own, which nothing imports.
    bytes: Vec<u8>,
    /// Every file of that set but angzarr's and Google's.
    all: Vec<FileRead>,
    /// Where they were found: the crate's own directories, then its dependencies'.
    roots: Vec<PathBuf>,
    told: Told,
}

/// protoc's descriptor set of the protos generated and what they import, with their
/// comments, for prost.
const FOR_PROST: &str = "prost.descriptors";

/// Whether `proto` is angzarr's own or Google's, whose types angzarr-proto and
/// prost-types have.
fn known(proto: &str) -> bool {
    let brought = angzarr_proto::protos::FILES.iter().map(|file| file.path);
    let mut brought = brought.chain([angzarr_codegen::CODEGEN_PROTO.0]);
    let folders = ["io/angzarr/v1/", "google/protobuf/"];
    brought.any(|name| name == proto) || folders.iter().any(|folder| proto.starts_with(folder))
}

/// The directories that a generation finds protos in.
struct Roots {
    /// Each, in the order that they are looked in, angzarr's own last.
    dirs: Vec<PathBuf>,
    /// angzarr's options, where a directory of the crate's holds them.
    options: Option<PathBuf>,
}

impl Roots {
    /// Its `proto/`, what `generation` includes and what is `handed` to it. One of the
    /// crate's with angzarr's options is where angzarr's are read.
    fn of(
        generation: &Generation,
        out: &Out<'_>,
        of: &Crate<'_>,
        handed: &[Handed],
    ) -> Result<Roots, BuildError> {
        let fs = out.fs;
        let dir = of.dir.join(angzarr_codegen::PROTO_DIR);
        let there = crate::exists(fs, &dir)?;
        let includes = generation.includes.iter().map(|dir| of.dir.join(dir));
        let (mut own, mut angzarr) = (Vec::new(), None);
        for root in there.then_some(dir).into_iter().chain(includes) {
            match angzarr.is_none() && is_file(fs, &root.join(OPTIONS_PROTO))? {
                true => angzarr = Some(root.display().to_string()),
                false => own.push(root.display().to_string()),
            }
        }
        // Each crate's own before what others import, which is a copy of some crate's.
        own.extend(handed.iter().map(|h| h.dir.display().to_string()));
        own.extend(handed.iter().map(|h| h.imports.display().to_string()));
        let own = strs(&own);
        let includes = match &angzarr {
            Some(root) => Includes::vendored(&own, root),
            None => Includes::embedded(&own),
        };
        let (dirs, options) = with_angzarr(fs, out.dir, &includes)?;
        Ok(Roots { dirs, options })
    }

    /// protoc's descriptor set of `protos` and what they import, written to `set`, with
    /// their `comments` or without, and every file in it.
    fn read(
        &self,
        out: &Out<'_>,
        protos: &[String],
        (set, comments): (&str, bool),
    ) -> Result<(Vec<u8>, Vec<FileRead>), BuildError> {
        let set = out.dir.join(set);
        let bytes = protoc(
            out.fs,
            out.protoc,
            &set,
            &strs(protos),
            &self.dirs,
            comments,
        );
        let bytes = bytes.map_err(import_not_found)?;
        let files = angzarr_codegen::files_read(&bytes).map_err(BuildError::Codegen)?;
        Ok((bytes, files))
    }

    /// Cargo's word to run the build again when one of `files` changes, but for those
    /// that the build itself writes.
    fn rerun_on(&self, out: &Out<'_>, files: &[FileRead]) -> Result<Told, BuildError> {
        let files: Vec<String> = files.iter().map(|file| file.name.clone()).collect();
        let kept = self.dirs.iter().filter(|dir| !dir.starts_with(out.dir));
        let kept: Vec<PathBuf> = kept.cloned().collect();
        rerun_directives(out.fs, &files, &kept, self.options.as_deref())
    }
}

impl Read {
    fn of(
        generation: &Generation,
        out: &Out<'_>,
        of: &Crate<'_>,
        handed: &[Handed],
    ) -> Result<Read, BuildError> {
        let mut told = Told::new();
        let mut protos = generation.protos.clone();
        if protos.is_empty() {
            let dir = of.dir.join(angzarr_codegen::PROTO_DIR);
            protos = below(out.fs, &dir)?;
            // Cargo looks through a directory: a file added there, or removed, is a
            // change of it.
            told.push(rerun_if_changed(out.fs, &dir)?);
        }
        let roots = Roots::of(generation, out, of, handed)?;
        let (_, mut own) = roots.read(out, &protos, (FOR_PROST, true))?;
        own.retain(|file| protos.contains(&file.name));
        all_packaged(&own)?;
        let mut inputs = protos.clone();
        // A file beside one that is read may import from a directory not seen yet.
        let (bytes, all) = loop {
            let (bytes, files) = roots.read(out, &inputs, ("angzarr.descriptors", false))?;
            let all = files.iter().filter(|file| !known(&file.name));
            let names: Vec<&str> = all.clone().map(|file| file.name.as_str()).collect();
            let mut beside = with_siblings(out.fs, &names, &roots.dirs);
            beside.retain(|proto| !known(proto));
            if beside.len() == names.len() {
                tell(&mut told, roots.rerun_on(out, &files)?);
                break (bytes, all.cloned().collect());
            }
            inputs = beside;
        };
        let packages: BTreeSet<String> = own.iter().map(|file| file.package.clone()).collect();
        let imports = own.into_iter().flat_map(|file| file.imports);
        Ok(Read {
            protos,
            own: packages.into_iter().collect(),
            imports: imports.collect(),
            bytes,
            all,
            roots: roots.dirs,
            told,
        })
    }
}

/// protoc's failure to find an import, named by what it did not find; any other as
/// it is.
fn import_not_found(error: BuildError) -> BuildError {
    let BuildError::Protoc { ext_err_txt } = &error else {
        return error;
    };
    let missing = |line: &str| {
        line.trim()
            .strip_suffix(": File not found.")
            .map(str::to_string)
    };
    match ext_err_txt.lines().find_map(missing) {
        Some(proto) => BuildError::ProtoOfNobody { proto },
        None => error,
    }
}

/// Whether `protos` are all that the project at `root` has below its `proto/`: what
/// its build generates with none named.
pub(crate) fn are_all(fs: &dyn Fs, root: &Path, protos: &[&str]) -> bool {
    let mut named: Vec<String> = protos.iter().map(|proto| proto.to_string()).collect();
    named.sort();
    below(fs, &root.join(angzarr_codegen::PROTO_DIR)).is_ok_and(|all| all == named)
}

/// Every `.proto` below `dir`, by the name that it is imported by, sorted, angzarr's
/// and Google's left out. A linked directory is one as any other, but for a link back
/// to where it was come from.
fn below(fs: &dyn Fs, dir: &Path) -> Result<Vec<String>, BuildError> {
    let none = || BuildError::NoProtos {
        path: dir.display().to_string(),
    };
    if !crate::exists(fs, dir)? {
        return Err(none());
    }
    let mut protos = Vec::new();
    // Each with where it and those above it really are.
    let mut dirs = vec![(PathBuf::new(), vec![canonical(fs, dir)?])];
    while let Some((at, above)) = dirs.pop() {
        let entries = fs
            .read_dir(&dir.join(&at))
            .map_err(|e| io(&dir.join(&at), &e))?;
        for entry in entries {
            let path = at.join(&entry.name);
            let name = path.to_string_lossy().replace('\\', "/");
            if entry.kind == Kind::Dir || is_dir(fs, &dir.join(&path)) {
                let real = canonical(fs, &dir.join(&path))?;
                if !above.contains(&real) {
                    dirs.push((path, [&above[..], &[real]].concat()));
                }
            } else if name.ends_with(".proto") && !known(&name) {
                protos.push(name);
            }
        }
    }
    protos.sort();
    match protos.is_empty() {
        true => Err(none()),
        false => Ok(protos),
    }
}

/// Where `path` really is, its links followed.
fn canonical(fs: &dyn Fs, path: &Path) -> Result<PathBuf, BuildError> {
    fs.canonicalize(path).map_err(|e| io(path, &e))
}

/// Whether `path` leads to a directory; a link to nothing does not.
fn is_dir(fs: &dyn Fs, path: &Path) -> bool {
    fs.metadata(path).is_ok_and(|meta| meta.kind == Kind::Dir)
}

/// Refuses the first of `files` that names no package.
pub(crate) fn all_packaged(files: &[FileRead]) -> Result<(), BuildError> {
    let bare = files.iter().find(|file| file.package.is_empty());
    bare.map_or(Ok(()), |file| {
        Err(BuildError::NoPackage {
            proto: file.name.clone(),
        })
    })
}

/// What the application's `angzarr.yaml` says of its components, where the crate has
/// one: which run in this process, and which a child process serves; and its
/// manifest, of a domain layer that another crate has.
#[derive(Default)]
struct App {
    config: Option<Config>,
    domain: Option<angzarr_codegen::DomainCrate>,
    told: Told,
}

/// The components that a host config lists, by name.
struct Config {
    in_process: Vec<String>,
    aggregates_elsewhere: Vec<String>,
    others_elsewhere: Vec<String>,
}

impl App {
    fn of(fs: &dyn Fs, dir: &Path) -> Result<App, BuildError> {
        let config = dir.join(angzarr_codegen::HOST_CONFIG);
        if !crate::exists(fs, &config)? {
            return Ok(App::default());
        }
        let manifest = dir.join("Cargo.toml");
        let told = [&config, &manifest].map(|path| rerun_if_changed(fs, path));
        let text = read_text(fs, &config)?;
        let codegen = BuildError::Codegen;
        let domain = read_text(fs, &manifest)?;
        let domain = angzarr_codegen::manifest_domain_crate(&domain).map_err(codegen)?;
        Ok(App {
            config: Some(Config {
                in_process: angzarr_codegen::in_process_components(&text).map_err(codegen)?,
                aggregates_elsewhere: angzarr_codegen::remote_aggregates(&text).map_err(codegen)?,
                others_elsewhere: angzarr_codegen::child_components(&text).map_err(codegen)?,
            }),
            domain,
            told: told.into_iter().collect::<Result<_, _>>()?,
        })
    }

    /// Which of `components` this process has no adapter of, as the generator names
    /// them: an aggregate by its stream aggregate, any other by its name.
    fn elsewhere(&self, components: &[ComponentName]) -> Vec<String> {
        let Some(config) = &self.config else {
            return Vec::new();
        };
        let aggregates = config.aggregates_elsewhere.iter();
        aggregates
            .map(|name| stream_of(name, components))
            .chain(config.others_elsewhere.iter().cloned())
            .collect()
    }
}

/// The stream aggregate of the aggregate `name` of `components`; `name` itself, of
/// any other.
fn stream_of(name: &str, components: &[ComponentName]) -> String {
    let named = |c: &&ComponentName| c.name == name && !c.aggregate.is_empty();
    let found = components.iter().find(named);
    found.map_or(name.to_string(), |c| c.aggregate.clone())
}

/// Where everything stands: in this crate, and in those that it depends on.
struct Layout {
    components: Vec<ComponentName>,
    /// The crate has policies and reactors alone, which stand between other crates'
    /// aggregates: their one layer is at `crate::domain`.
    wiring: bool,
    /// The packages that this crate has a domain layer of.
    layers: Vec<String>,
    /// Each package's wire types and domain layer, by Rust path, this crate's own and
    /// those of others.
    wire: BTreeMap<String, String>,
    domain: BTreeMap<String, String>,
}

/// The Rust path of `package` in `root` (`crate::wire`), `alone` there or not.
fn path_in(root: &str, package: &str, alone: bool) -> String {
    let parts = std::iter::once(root.to_string()).chain(module(package, alone));
    parts.collect::<Vec<_>>().join("::")
}

impl Layout {
    fn of(
        generation: &Generation,
        at: (&dyn Fs, &Crate<'_>),
        read: &Read,
        handed: &[Handed],
        app: &App,
    ) -> Result<Layout, BuildError> {
        let protos = strs(&read.protos);
        let codegen = BuildError::Codegen;
        let mut components = Vec::new();
        if !generation.wire_only {
            components = angzarr_codegen::component_names(&read.bytes, &protos).map_err(codegen)?;
        }
        for name in &generation.by_hand {
            if !components.iter().any(|c| c.name == *name) {
                return Err(BuildError::NotDeclared { name: name.clone() });
            }
        }
        let wired = |c: &ComponentName| [NameKind::Policy, NameKind::Reactor].contains(&c.kind);
        let wiring = !components.is_empty() && components.iter().all(wired);
        let mut layers = Vec::new();
        if app.domain.is_none() && !generation.wire_only {
            layers = layers_of(&read.bytes, &protos, &read.own)?;
        }
        let (mut wire, mut domain) = elsewhere(generation, at, read, handed)?;
        let domain_alone = (layers.len() <= 1 && !wiring) || app.domain.is_some();
        let wire_alone = read.own.len() == 1 || app.domain.is_some();
        let (own_wire, own_domain) = located(&read.own, wire_alone, domain_alone);
        wire.extend(own_wire);
        domain.extend(own_domain);
        Ok(Layout {
            components,
            wiring,
            layers,
            wire,
            domain,
        })
    }

    /// The crate's one file; what the generator warns of is `told`.
    fn whole(
        &self,
        generation: &Generation,
        out: &Out<'_>,
        read: &Read,
        app: &App,
        (version, told): (&str, &mut Told),
    ) -> Result<Whole, BuildError> {
        let codegen = BuildError::Codegen;
        let (bytes, protos) = (&read.bytes, strs(&read.protos));
        let (wire, domain) = (paths(&self.wire), paths(&self.domain));
        let mut whole = Whole {
            files: read.protos.clone(),
            ..Whole::default()
        };
        if let Some(other) = &app.domain {
            let wire = other
                .wire
                .iter()
                .map(|wire| format!("pub use {wire} as wire;\n"));
            let named = std::iter::once(format!("pub use {}::domain;\n", other.path)).chain(wire);
            whole.root.push(named.collect());
        } else if self.has_types() {
            let own = |package: &str| read.own.iter().any(|own| own == package);
            let extern_types = wire.iter().filter(|(package, _)| !own(package));
            for (package, source) in wire_types(out, read, extern_types.copied())? {
                whole
                    .wire
                    .push((module(&package, read.own.len() == 1), source));
            }
            let alone = self.layers.len() == 1 && !self.wiring;
            let mut layers = Vec::new();
            if !self.layers.is_empty() {
                layers = angzarr_codegen::markup_domain_with(bytes, &protos, &wire, &domain)
                    .map_err(codegen)?;
            }
            layers.retain(|layer| self.layers.contains(&layer.package));
            let placed = |layer: Generated| (module(&layer.package, alone), layer.source);
            whole.domain.extend(layers.into_iter().map(placed));
        }
        if generation.json {
            let json = angzarr_codegen::json(bytes, &protos, &wire).map_err(codegen)?;
            whole.modules.push(("json".to_string(), json));
        }
        if self.components.is_empty() {
            return Ok(whole);
        }
        let by_hand: Vec<&str> = strs(&generation.by_hand);
        let elsewhere = app.elsewhere(&self.components);
        let descriptors =
            angzarr_codegen::descriptors_rs(bytes, &protos, &strs(&elsewhere), version);
        let descriptors = descriptors.map_err(codegen)?;
        whole.modules.push(("descriptors".to_string(), descriptors));
        if self.wiring {
            let layer = angzarr_codegen::policies(bytes, &protos, &domain, &by_hand, version);
            let layer = layer.map_err(codegen)?;
            whole.domain.push((Vec::new(), layer.domain));
            whole.root.extend([layer.adapters, layer.register]);
            return Ok(whole);
        }
        let mut registered: Vec<&str> = match &app.config {
            Some(config) => strs(&config.in_process),
            None => self.components.iter().map(|c| c.name.as_str()).collect(),
        };
        registered.retain(|name| !by_hand.contains(name));
        if registered.is_empty() && app.config.is_none() {
            return Ok(whole);
        }
        let mut left_out = elsewhere;
        left_out.extend(by_hand.iter().map(|name| stream_of(name, &self.components)));
        // A host config lists no reactor, so its adapter would name a first
        // implementation that the application has no module for.
        let reactors = self
            .components
            .iter()
            .filter(|c| c.kind == NameKind::Reactor);
        for reactor in reactors.filter(|_| app.config.is_some()) {
            left_out.push(reactor.name.clone());
            let named = reactor_left_out(&reactor.component);
            told.push(format!("cargo:warning={}", English(crate::EN_US.1, &named)));
        }
        // A policy or a reactor an end of which no component here owns is left out
        // (component-options.md section 8): Cargo warns of each, never silently.
        for skipped in angzarr_codegen::skipped(bytes, &protos).map_err(codegen)? {
            let skipped = English(angzarr_codegen::EN_US.1, &skipped);
            told.push(format!("cargo:warning={skipped}"));
        }
        let adapters = angzarr_codegen::adapters_with(bytes, &protos, &strs(&left_out), &domain);
        whole.root.push(adapters.map_err(codegen)?);
        let register =
            angzarr_codegen::register_only(bytes, &protos, &registered, version, &domain);
        whole.root.push(register.map_err(codegen)?);
        Ok(whole)
    }

    /// Whether the crate has types of its own: one of policies and reactors alone has
    /// none.
    fn has_types(&self) -> bool {
        !self.wiring || !self.layers.is_empty()
    }

    /// What the crates that depend on this one are told, as Cargo hands it to them:
    /// its protos and those that reading them takes, each copied to where nothing else
    /// is, and where the types of each are.
    fn hand_out(&self, out: &Out<'_>, of: &Crate<'_>, read: &Read) -> Result<Told, BuildError> {
        let own = out.dir.join("proto");
        let others = out.dir.join("imports");
        for dir in [&own, &others] {
            if crate::exists(out.fs, dir)? {
                out.fs.remove_dir_all(dir).map_err(|e| io(dir, &e))?;
            }
        }
        if !self.has_types() {
            return Ok(Told::new());
        }
        for file in &read.all {
            let proto = &file.name;
            let Some(root) = first_holding(out.fs, &read.roots, proto) else {
                continue;
            };
            let dir = if read.protos.contains(proto) {
                &own
            } else {
                &others
            };
            let text = read_text(out.fs, &root.join(proto))?;
            write_creating(out.fs, &dir.join(proto), text)?;
        }
        out.fs
            .create_dir_all(&others, Mode::DIR)
            .map_err(|e| io(&others, &e))?;
        let real = |dir: &Path| crate::real(out.fs, dir).map(|dir| dir.display().to_string());
        let (ours, theirs): (Vec<&String>, Vec<&String>) =
            (self.wire.keys()).partition(|package| read.own.contains(package));
        Ok(vec![
            format!("cargo::metadata={PROTOS}={}", real(&own)?),
            format!("cargo::metadata={PACKAGES}={}", self.told(of, &ours)),
            format!("cargo::metadata={IMPORTS}={}", real(&others)?),
            format!("cargo::metadata={IMPORTED}={}", self.told(of, &theirs)),
        ])
    }

    /// Where the types of each of `packages` are, as another crate names this one's:
    /// `<package>=<wire types>=<domain layer>`, the last empty where it has none.
    fn told(&self, of: &Crate<'_>, packages: &[&String]) -> String {
        let named = format!("::{}", of.name.replace('-', "_"));
        let seen = |path: Option<&String>| match path.map(|path| path.strip_prefix("crate")) {
            Some(Some(path)) => format!("{named}{path}"),
            Some(None) => path.cloned().unwrap_or_default(),
            None => String::new(),
        };
        let packages = packages.iter().map(|package| {
            let ours = self.wire[*package].starts_with("crate");
            let layer = !ours || self.layers.contains(package);
            let domain = self.domain.get(*package).filter(|_| layer);
            format!(
                "{package}={}={}",
                seen(self.wire.get(*package)),
                seen(domain)
            )
        });
        packages.collect::<Vec<_>>().join(",")
    }
}

/// The Rust paths by package, of wire types and of domain layers.
type Located = (BTreeMap<String, String>, BTreeMap<String, String>);

/// Where a crate's `own` packages are in it, `wire_alone` and `domain_alone` saying
/// whether a package has the module to itself.
fn located(own: &[String], wire_alone: bool, domain_alone: bool) -> Located {
    let paths = |root: &str, alone: bool| -> BTreeMap<String, String> {
        let path = |package: &String| (package.clone(), path_in(root, package, alone));
        own.iter().map(path).collect()
    };
    (
        paths("crate::wire", wire_alone),
        paths("crate::domain", domain_alone),
    )
}

/// Those of the packages `own` that a generation of `protos` has a domain layer of.
fn layers_of(
    descriptor_set: &[u8],
    protos: &[&str],
    own: &[String],
) -> Result<Vec<String>, BuildError> {
    let layers = angzarr_codegen::domain_packages(descriptor_set, protos);
    let mut layers = layers.map_err(BuildError::Codegen)?;
    layers.retain(|package| own.contains(package));
    Ok(layers)
}

/// Where a crate whose protos are `protos` has their types, for what is written
/// against them before the crate is built.
pub(crate) fn located_in_crate(
    descriptor_set: &[u8],
    protos: &[&str],
) -> Result<Located, BuildError> {
    let files = angzarr_codegen::files_read(descriptor_set).map_err(BuildError::Codegen)?;
    let own = files.into_iter();
    let own = own.filter(|file| protos.contains(&file.name.as_str()));
    let own: Vec<FileRead> = own.collect();
    all_packaged(&own)?;
    let own: BTreeSet<String> = own.into_iter().map(|file| file.package).collect();
    let own: Vec<String> = own.into_iter().collect();
    let layers = layers_of(descriptor_set, protos, &own)?;
    Ok(located(&own, own.len() == 1, layers.len() <= 1))
}

/// Where the types of each package that `read` found and does not generate are: where
/// the build script says, else in the one crate that hands it out. An import of
/// nobody's is refused; a file that only stands beside one is left to whoever names
/// its types.
fn elsewhere(
    generation: &Generation,
    (fs, of): (&dyn Fs, &Crate<'_>),
    read: &Read,
    handed: &[Handed],
) -> Result<Located, BuildError> {
    let (mut wire, mut domain) = Located::default();
    for (package, at) in &generation.packages {
        wire.insert(package.clone(), format!("{at}::wire"));
        domain.insert(package.clone(), format!("{at}::domain"));
    }
    let mut found: BTreeMap<&str, usize> = BTreeMap::new();
    let others = (read.all.iter()).filter(|file| !read.protos.contains(&file.name));
    for FileRead {
        name: file,
        package,
        ..
    } in others
    {
        let mut holders = (handed.iter().enumerate())
            .filter(|(_, h)| h.packages.contains_key(package))
            .filter(|(_, h)| fs.exists(&h.dir.join(file)).unwrap_or(false))
            .map(|(at, _)| at);
        let named = generation.packages.contains_key(package);
        let first = found
            .get(package.as_str())
            .copied()
            .or_else(|| holders.next());
        if read.own.contains(package) {
            // A file of a package of this crate's that it does not generate: its
            // package's in this crate's directories, another crate's in its own.
            if named || first.is_some() {
                return Err(BuildError::PackageInTwoCrates {
                    package: package.clone(),
                    first: of.name.to_string(),
                    second: first.map_or_else(
                        || generation.packages[package].clone(),
                        |at| handed[at].name(package),
                    ),
                });
            }
            continue;
        }
        if named {
            continue;
        }
        let Some(first) = first else {
            // Named by another's protos alone: nothing here says where it is, but for
            // the generator, which reads them.
            let imported = handed.iter().find_map(|h| h.imported.get(package));
            if read.imports.contains(file) {
                return Err(BuildError::ProtoOfNobody {
                    proto: file.clone(),
                });
            }
            if let Some(paths) = imported {
                locate((&mut wire, &mut domain), package, paths);
            }
            continue;
        };
        if let Some(second) = holders.find(|at| *at != first) {
            return Err(BuildError::PackageInTwoCrates {
                package: package.clone(),
                first: handed[first].name(package),
                second: handed[second].name(package),
            });
        }
        found.insert(package, first);
        locate(
            (&mut wire, &mut domain),
            package,
            &handed[first].packages[package],
        );
    }
    Ok((wire, domain))
}

/// `package` at `at`, its wire types' path and its domain layer's, the second empty
/// where it has none.
fn locate(
    (wire, domain): (&mut BTreeMap<String, String>, &mut BTreeMap<String, String>),
    package: &str,
    at: &(String, String),
) {
    wire.insert(package.to_string(), at.0.clone());
    if !at.1.is_empty() {
        domain.insert(package.to_string(), at.1.clone());
    }
}

/// prost's types of the packages that `read` generates, each package's source, with
/// angzarr's settings: `prost::Name` on every message and ordered maps. Those of each
/// package of `elsewhere`, and angzarr's own, are named where they are.
fn wire_types<'a>(
    out: &Out<'_>,
    read: &Read,
    elsewhere: impl Iterator<Item = (&'a str, &'a str)>,
) -> Result<Vec<(String, String)>, BuildError> {
    let prost = |e: std::io::Error| BuildError::Prost {
        ext_err_txt: e.to_string(),
    };
    let mut config = prost_build::Config::new();
    config
        .enable_type_names()
        .btree_map(["."])
        .extern_path(".io.angzarr.v1", "::angzarr_proto::v1")
        .skip_protoc_run()
        .file_descriptor_set_path(crate::real(out.fs, &out.dir.join(FOR_PROST))?);
    for (package, path) in elsewhere {
        config.extern_path(format!(".{package}"), path);
    }
    let none: [&str; 0] = [];
    let set = config.load_fds(&none, &none).map_err(prost)?;
    let files = set.file.into_iter();
    let files = files.map(|f| {
        (
            prost_build::Module::from_protobuf_package_name(f.package()),
            f,
        )
    });
    let mut sources = config.generate(files.collect()).map_err(prost)?;
    let own = read.own.iter().filter_map(|package| {
        let module = prost_build::Module::from_protobuf_package_name(package);
        Some((package.clone(), sources.remove(&module)?))
    });
    Ok(own.collect())
}
