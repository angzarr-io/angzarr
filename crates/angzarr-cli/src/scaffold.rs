//! `angzarr scaffold`: the files of a project that are its author's, written
//! once from the protos, and the few that are the generator's, rewritten on
//! every run (angzarr-build's scaffolds, which say what is written where).

use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};

use angzarr_build::{
    AppSeed, DomainCrate, Existing, Exposure, LayerPaths, Notes, PythonApp, RetrySeed, Scaffolded,
};
use angzarr_embedded_host::{angzarr_embedded_host_config::FILE_NAME as HOST_CONFIG, config};
use cli_support::Failure;
use coded_diagnostic::Diagnostic;
use file_system::{Fs, normalize_lexically};
use presentation::Typed;
use serde::Serialize;

use crate::args::{App, Components, Protos, Python};
use crate::error::CliError;
use crate::example;
use crate::output::{Answer, Shown, table};
use crate::run::{Carried, Imports, World};

/// What a scaffold did, one entry for each file.
#[derive(Serialize)]
pub(crate) struct Files {
    files: Vec<File>,
}

#[derive(Serialize)]
struct File {
    path: String,
    /// `created`, `completed`, `regenerated`, `kept`, `obsolete` (a file this
    /// generator no longer writes, its author's to delete) or `deleted` (a
    /// generated file of a component that is gone).
    action: &'static str,
    /// The functions that its author has yet to write; of a library or a manifest, the
    /// lines that he has yet to add.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    lacks: Vec<String>,
    /// The functions for messages that the protos no longer declare.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    obsolete: Vec<String>,
    /// The dependencies that its author pins at another commit than this
    /// program generates for.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    drift: Vec<Drift>,
}

#[derive(Serialize)]
struct Drift {
    dependency: String,
    pinned: String,
    generated_for: String,
}

impl Typed for Files {
    const TYPE: &'static str = "angzarr.cli.v1.Scaffolded";
}

/// A line for each file, and one below it for each thing to do there.
impl Shown for Files {
    fn text(&self, out: &mut dyn Write) -> io::Result<()> {
        let mut rows = Vec::new();
        for file in &self.files {
            rows.push(vec![file.action.to_string(), file.path.clone()]);
            let mut below = |what: String| rows.push(vec![String::new(), format!("  {what}")]);
            if !file.lacks.is_empty() {
                below(format!("lacks: {}", file.lacks.join(", ")));
            }
            if !file.obsolete.is_empty() {
                below(format!("no longer declared: {}", file.obsolete.join(", ")));
            }
            for drift in &file.drift {
                below(format!(
                    "{} is pinned at {}; this program generates for {}",
                    drift.dependency, drift.pinned, drift.generated_for
                ));
            }
        }
        table(out, &rows)
    }
}

impl Files {
    /// `done`, each file by its path as the line named the project.
    fn of(done: Vec<Scaffolded>) -> Answer<Files> {
        Answer::of(Files {
            files: done.into_iter().map(File::of).collect(),
        })
    }
}

impl File {
    fn of(done: Scaffolded) -> File {
        let (action, path, notes) = match done {
            Scaffolded::Created(path) => ("created", path, Notes::default()),
            Scaffolded::Completed { path, notes } => ("completed", path, notes),
            Scaffolded::Regenerated(path) => ("regenerated", path, Notes::default()),
            Scaffolded::Kept { path, notes } => ("kept", path, notes),
            Scaffolded::Obsolete(path) => ("obsolete", path, Notes::default()),
            Scaffolded::Deleted(path) => ("deleted", path, Notes::default()),
        };
        File {
            path: shown(&path),
            action,
            lacks: notes.lacks,
            obsolete: notes.obsolete,
            drift: (notes.drift.into_iter())
                .map(|drift| Drift {
                    dependency: drift.dependency,
                    pinned: drift.pinned,
                    generated_for: drift.cli,
                })
                .collect(),
        }
    }
}

/// `angzarr scaffold app`: an application on angzarr-embedded that builds, or one in
/// Python that `angzarr-app` starts.
pub(crate) fn app(args: &App, world: &World<'_>) -> Result<Answer<Files>, Failure> {
    let languages = Languages::of(&args.languages)?;
    match languages.whole {
        Whole::Rust => app_in_rust(args, &languages, world),
        Whole::Python => Ok(app_in_python(args, world)?),
    }
}

/// What the line `args` says of the application in `dir`, whose protos are found in
/// `includes`.
fn seed(
    args: &App,
    world: &World<'_>,
    (dir, includes): (&Path, &[String]),
    languages: &Languages,
) -> Result<AppSeed, CliError> {
    let includes = (includes.iter())
        .map(|include| seen_from(world.fs, dir, include))
        .collect::<Result<_, _>>()?;
    Ok(AppSeed {
        name: match &args.name {
            Some(name) => name.clone(),
            None => directory_name(world.fs, dir)?,
        },
        includes,
        languages: languages.parts.clone(),
        expose: read_all(&args.expose, exposure)?,
        retry: RetrySeed {
            max_retries: args.max_retries,
            max_race_runs: args.max_race_runs,
        },
        in_memory: args.in_memory,
        angzarr_build: None,
        domain: args.domain_crate.clone().map(|path| DomainCrate {
            path,
            wire: args.domain_wire.clone(),
        }),
    })
}

/// The application in Python: that of the line's protos, of those below its own `proto/`,
/// or, where it has a name and none of them, the example.
fn app_in_python(args: &App, world: &World<'_>) -> Result<Answer<Files>, CliError> {
    no_options(
        "Python",
        [
            ("--domain-crate", args.domain_crate.is_some()),
            ("--domain-wire", args.domain_wire.is_some()),
        ],
    )?;
    let is_proto = |said: &&String| said.ends_with(".proto");
    let (mut protos, names): (Vec<String>, Vec<String>) =
        args.of.iter().cloned().partition(|said| is_proto(&said));
    let dir = match names.as_slice() {
        [] => args.dir.clone(),
        [name] => args.dir.join(name),
        [first, second, ..] => {
            return Err(CliError::AppNamedTwice {
                first: first.clone(),
                second: second.clone(),
            });
        }
    };
    let its_own = dir.join(angzarr_build::PROTO_DIR).display().to_string();
    let mut includes = match args.includes.as_slice() {
        [] => vec![its_own],
        said => said.to_vec(),
    };
    if protos.is_empty() {
        protos = angzarr_build::proto_names(world.fs, &includes).map_err(CliError::Build)?;
    }
    let is_new = protos.is_empty();
    // A folder that was named and has none is a mistake, and no wish for the example.
    if is_new && !(args.includes.is_empty() && names.len() == 1) {
        let path = includes.join(", ");
        return Err(CliError::AppWithoutProtos { path });
    }
    if is_new {
        includes.clear();
    }
    let python = Languages {
        whole: Whole::Python,
        parts: Vec::new(),
    };
    let seed = seed(args, world, (&dir, &includes), &python)?;
    // The example's protos are protoc's to read before they are the application's: one that
    // came to nothing leaves none that the next run would take for the author's.
    let example = match is_new {
        true => Some(Carried::below(world.fs, &world.scratch, example::PROTOS)?),
        false => None,
    };
    if let Some(example) = &example {
        includes.push(example.include());
        protos.extend(example::PROTOS.iter().map(|(name, _)| name.to_string()));
    }
    let imports = Imports::of(world.fs, &world.scratch, &includes)?;
    let own = imports.own();
    let done = angzarr_build::python_app_into(
        world.fs,
        &dir,
        (&protos_of(&protos), &world.protoc(imports.includes(&own))),
        &seed,
        existing(args.missing),
        match is_new {
            true => example::begun,
            false => |files| files,
        },
    );
    let mut done = done.map_err(CliError::Build)?;
    // By name as ever, the deleted last, whichever was written first.
    done.sort_by_key(|done| {
        let gone = matches!(done, Scaffolded::Deleted(_));
        (gone, File::of(done.clone()).path)
    });
    angzarr_build::lock_python(world.fs, &dir, &world.protoc).map_err(CliError::Build)?;
    Ok(Answer {
        notes: without_effect(args, &done),
        ..Files::of(done)
    })
}

/// Refuses each of `options`, one that the line has said, as nothing of an application in
/// `language`.
fn no_options<const N: usize>(language: &str, options: [(&str, bool); N]) -> Result<(), CliError> {
    match options.iter().find(|(_, said)| *said) {
        None => Ok(()),
        Some((option, _)) => Err(CliError::OptionOfOther {
            option: option.to_string(),
            language: language.to_string(),
        }),
    }
}

/// The application in Rust, and a project beside it of each part in Python.
fn app_in_rust(
    args: &App,
    languages: &Languages,
    world: &World<'_>,
) -> Result<Answer<Files>, Failure> {
    no_options("Rust", [("--missing", args.missing)])?;
    if args.of.is_empty() || args.includes.is_empty() {
        return Err(CliError::ProtosUnsaid.into());
    }
    protoc_fits_parts(args, languages, world)?;
    let seed = seed(args, world, (&args.dir, &args.includes), languages)?;
    let imports = Imports::of(world.fs, &world.scratch, &args.includes)?;
    let own = imports.own();
    let done = angzarr_build::app_scaffold_into(
        world.fs,
        &args.dir,
        &protos_of(&args.of),
        &world.protoc(imports.includes(&own)),
        &seed,
    );
    let mut done = done.map_err(CliError::Build)?;
    let mut notes = without_effect(args, &done);
    notes.extend(kept_lacks(&args.dir, &done));
    notes.extend(profiles_left_out(&args.dir, world, &done));
    for project in python_parts(args, languages, world)? {
        done.extend(python_project(&project, world)?);
    }
    Ok(Answer {
        notes,
        ..Files::of(done)
    })
}

/// Refuses, before the application is written, a protoc that the parts which `languages` has
/// in Python could not use: each of those that are there already has a lock of its own.
fn protoc_fits_parts(args: &App, languages: &Languages, world: &World<'_>) -> Result<(), CliError> {
    if languages.in_python().next().is_none() {
        return Ok(());
    }
    let config = world.fs.exists(&args.dir.join(HOST_CONFIG));
    let there = match config.unwrap_or(false) {
        true => python_parts(args, languages, world)?,
        false => Vec::new(),
    };
    let parts = there.into_iter().map(|part| part.dir);
    for dir in std::iter::once(args.dir.clone()).chain(parts) {
        angzarr_build::python_protoc_fits(world.fs, &dir, &world.protoc)
            .map_err(CliError::Build)?;
    }
    Ok(())
}

/// The projects of the parts that `languages` has in Python, each beside the host config
/// that names it: one that the author's config has otherwise is none.
fn python_parts(
    args: &App,
    languages: &Languages,
    world: &World<'_>,
) -> Result<Vec<Python>, CliError> {
    let mut in_python = languages.in_python().peekable();
    if in_python.peek().is_none() {
        return Ok(Vec::new());
    }
    let config = config::read(world.fs, &args.dir.join(HOST_CONFIG)).map_err(CliError::Host)?;
    // The config's folders are read as where they are; the answer names them as the line does.
    let root = world.fs.canonicalize(&args.dir);
    let root = root.unwrap_or_else(|_| args.dir.clone());
    let of = |name: &str| {
        // By the component's name, or by its aggregate's, which the project has.
        let project = config.components.iter().find_map(|(listed, entry)| {
            let dir = entry.dir.as_ref()?;
            let project = dir.file_name()?.to_str()?;
            let its = entry.launch.is_some() && (listed == name || project == name);
            its.then(|| (dir, project.to_string()))
        });
        let (dir, project) = project?;
        Some(Python {
            protos: Protos {
                protos: args.of.clone(),
                includes: args.includes.clone(),
            },
            dir: dir
                .strip_prefix(&root)
                .map_or_else(|_| dir.clone(), |own| args.dir.join(own)),
            component: project,
            missing: false,
            no_lock: false,
        })
    };
    Ok(in_python.filter_map(of).collect())
}

/// A warning for the author's library and one for his manifest, in the project `dir`, of
/// the lines that it lacks and the new main needs.
fn kept_lacks(dir: &Path, done: &[Scaffolded]) -> Vec<Box<dyn Diagnostic>> {
    let main = shown(&dir.join("src/main.rs"));
    let lacks = |file: &Scaffolded| match file {
        Scaffolded::Kept { path, notes }
            if (path.ends_with("src/lib.rs") || path.ends_with("Cargo.toml"))
                && !notes.lacks.is_empty() =>
        {
            let lines = notes.lacks.join("\n");
            let warning = crate::error::kept_lacks(&shown(path), &main, &format!("\n{lines}"));
            Some(Box::new(warning) as Box<dyn Diagnostic>)
        }
        _ => None,
    };
    done.iter().filter_map(lacks).collect()
}

/// What the author is told of a manifest that `done` has new in the project `dir`, in a
/// Cargo workspace: where the profiles go that it was not given.
fn profiles_left_out(
    dir: &Path,
    world: &World<'_>,
    done: &[Scaffolded],
) -> Option<Box<dyn Diagnostic>> {
    let manifest = dir.join("Cargo.toml");
    let new = |file: &Scaffolded| matches!(file, Scaffolded::Created(path) if *path == manifest);
    (done.iter().any(new) && angzarr_build::in_workspace(world.fs, dir))
        .then(|| Box::new(crate::error::profiles_left_out(&shown(&manifest))) as _)
}

/// The options of `args` that are only ever written into a file that `done`
/// kept, a warning for each file.
fn without_effect(args: &App, done: &[Scaffolded]) -> Vec<Box<dyn Diagnostic>> {
    let config = [
        (
            "--lang",
            args.languages.iter().any(|said| said.contains('=')),
        ),
        ("--expose", !args.expose.is_empty()),
        ("--max-retries", args.max_retries.is_some()),
        ("--max-race-runs", args.max_race_runs.is_some()),
        ("--in-memory", args.in_memory),
    ];
    let manifest = [
        ("--name", args.name.is_some()),
        ("--domain-crate", args.domain_crate.is_some()),
        ("--domain-wire", args.domain_wire.is_some()),
    ];
    let kept = |file: &Scaffolded, name: &str| matches!(file, Scaffolded::Kept { path, .. } if path.ends_with(name));
    // Without a config, or with one that is only now written, `main` says it all.
    let configured = done.iter().any(|file| kept(file, "angzarr.yaml"));
    let mut warnings: Vec<Box<dyn Diagnostic>> = Vec::new();
    for file in done {
        let Scaffolded::Kept { path, .. } = file else {
            continue;
        };
        let written_into = match path.file_name().and_then(|name| name.to_str()) {
            Some("angzarr.yaml") => &config[..],
            Some("main.rs") if !configured => &config[..],
            Some("Cargo.toml") => &manifest[..],
            _ => &[],
        };
        let given = written_into.iter().filter(|(_, given)| *given);
        let options: Vec<&str> = given.map(|(option, _)| *option).collect();
        if !options.is_empty() {
            let warning = crate::error::without_effect(&options, &shown(path));
            warnings.push(Box::new(warning));
        }
    }
    warnings
}

/// `path` as the line named the project.
fn shown(path: &Path) -> String {
    path.strip_prefix(".").unwrap_or(path).display().to_string()
}

/// `angzarr scaffold components`: each component's first implementation.
pub(crate) fn components(args: &Components, world: &World<'_>) -> Result<Answer<Files>, Failure> {
    let languages = Languages::of(&args.languages)?;
    if languages.whole == Whole::Python {
        return Err(CliError::ComponentsNotInPython.into());
    }
    if let Some(part) = languages.parts.first() {
        return Err(CliError::LanguageOfPart {
            name: part.0.clone(),
        }
        .into());
    }
    let imports = Imports::of(world.fs, &world.scratch, &args.protos.includes)?;
    let own = imports.own();
    let packages = read_all(&args.packages, package)?;
    let below = |module: &str| -> Vec<(&str, String)> {
        (packages.iter())
            .map(|(package, krate)| (package.as_str(), format!("{krate}::{module}")))
            .collect()
    };
    let (wire, domain) = (below("wire"), below("domain"));
    let done = angzarr_build::scaffold_with_into(
        world.fs,
        &args.dir.join("src"),
        &protos_of(&args.protos.protos),
        &world.protoc(imports.includes(&own)),
        existing(args.missing),
        &LayerPaths {
            wire: &pairs(&wire),
            domain: &pairs(&domain),
        },
    );
    Ok(Files::of(done.map_err(CliError::Build)?))
}

/// `angzarr scaffold python`: a project that serves one component, its message
/// types written by protoc and its dependencies locked by uv.
pub(crate) fn python(args: &Python, world: &World<'_>) -> Result<Answer<Files>, Failure> {
    Ok(Files::of(python_project(args, world)?))
}

/// The project of `args`, written, generated and locked.
fn python_project(args: &Python, world: &World<'_>) -> Result<Vec<Scaffolded>, CliError> {
    let app = &PythonApp {
        aggregate: args.component.clone(),
    };
    let imports = Imports::of(world.fs, &world.scratch, &args.protos.includes)?;
    let own = imports.own();
    let protos = protos_of(&args.protos.protos);
    let protoc = &world.protoc(imports.includes(&own));
    let done = angzarr_build::scaffold_python_into(
        world.fs,
        &args.dir,
        &protos,
        protoc,
        app,
        existing(args.missing),
    )
    .map_err(CliError::Build)?;
    if !args.no_lock {
        angzarr_build::lock_python(world.fs, &args.dir, &world.protoc).map_err(CliError::Build)?;
    }
    Ok(done)
}

/// What a scaffold does with a file that is there: `--missing` completes it.
fn existing(missing: bool) -> Existing {
    match missing {
        true => Existing::Complete,
        false => Existing::Keep,
    }
}

/// Each of `values` as `read` reads it; the first that it refuses.
fn read_all<T>(
    values: &[String],
    read: fn(&str) -> Result<T, CliError>,
) -> Result<Vec<T>, CliError> {
    values.iter().map(|value| read(value)).collect()
}

/// `<name>=loopback` or `<name>=ip`.
fn exposure(value: &str) -> Result<(String, Exposure), CliError> {
    let how = match value.split_once('=') {
        Some((name, "loopback")) if !name.is_empty() => (name, Exposure::Loopback),
        Some((name, "ip")) if !name.is_empty() => (name, Exposure::Ip),
        _ => {
            return Err(CliError::ExposeMalformed {
                value: value.to_string(),
            });
        }
    };
    Ok((how.0.to_string(), how.1))
}

/// The languages that code is written in.
const RUST: &str = "rust";
const PYTHON: &str = "python";

/// What a whole application is written in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Whole {
    Rust,
    Python,
}

/// What each `--lang` of a line says.
#[derive(Debug, PartialEq, Eq)]
struct Languages {
    whole: Whole,
    /// Each part that has one said, by name, as a seed has them.
    parts: Vec<(String, String)>,
}

impl Languages {
    /// Refused: a line that does not say the application's language, says it twice, or
    /// says one that no code is written in, or a part's twice; and a part's in an application in Python.
    fn of(said: &[String]) -> Result<Languages, CliError> {
        let (mut whole, mut parts) = (None, Vec::<(String, String)>::new());
        for value in said {
            let (name, language) = match value.split_once('=') {
                Some((name, language)) if !name.is_empty() => (Some(name), language),
                _ => (None, value.as_str()),
            };
            if ![RUST, PYTHON].contains(&language) {
                return Err(CliError::LanguageUnknown {
                    value: value.clone(),
                });
            }
            match name {
                Some(name) if parts.iter().any(|(known, _)| known == name) => {
                    return Err(CliError::LanguageOfPartTwice {
                        name: name.to_string(),
                    });
                }
                Some(name) => parts.push((name.to_string(), language.to_string())),
                None if whole.replace(language).is_some() => {
                    return Err(CliError::LanguageTwice);
                }
                None => {}
            }
        }
        match whole {
            Some(PYTHON) => match parts.into_iter().next() {
                Some((name, _)) => Err(CliError::LanguageMixed { name }),
                None => Ok(Languages {
                    whole: Whole::Python,
                    parts: Vec::new(),
                }),
            },
            Some(_) => Ok(Languages {
                whole: Whole::Rust,
                parts,
            }),
            None => Err(CliError::LanguageUnsaid),
        }
    }

    /// The names of the parts that are in Python.
    fn in_python(&self) -> impl Iterator<Item = &str> {
        let python = |(_, language): &&(String, String)| language == PYTHON;
        self.parts
            .iter()
            .filter(python)
            .map(|(name, _)| name.as_str())
    }
}

/// `<package>=<crate>`.
fn package(value: &str) -> Result<(String, String), CliError> {
    match value.split_once('=') {
        Some((package, krate)) if !package.is_empty() && !krate.is_empty() => {
            Ok((package.to_string(), krate.to_string()))
        }
        _ => Err(CliError::PackageMalformed {
            value: value.to_string(),
        }),
    }
}

/// `named` as angzarr-build takes them.
fn pairs<'a>(named: &'a [(&'a str, String)]) -> Vec<(&'a str, &'a str)> {
    named
        .iter()
        .map(|(name, at)| (*name, at.as_str()))
        .collect()
}

/// The name of the directory `dir`; `application` for one that has none (a
/// root).
fn directory_name(fs: &dyn Fs, dir: &Path) -> Result<String, CliError> {
    let dir = absolute(fs, dir)?;
    let name = dir.file_name().map(|name| name.to_string_lossy());
    Ok(name.map_or_else(|| "application".to_string(), |name| name.into_owned()))
}

/// `include`, named from the working directory, as it is named from the
/// project at `root`, where the project's own build reads it: an absolute one
/// stays as it is. Both are where their links lead, as the build's `..` is.
fn seen_from(fs: &dyn Fs, root: &Path, include: &str) -> Result<String, CliError> {
    if Path::new(include).is_absolute() {
        return Ok(include.to_string());
    }
    let (from, to) = (linked(fs, root)?, linked(fs, Path::new(include))?);
    let (from, to): (Vec<_>, Vec<_>) = (from.components().collect(), to.components().collect());
    let shared = from.iter().zip(&to).take_while(|(a, b)| a == b).count();
    let up = from[shared..].iter().map(|_| Component::ParentDir);
    let parts: Vec<String> = (up.chain(to[shared..].iter().copied()))
        .map(|part| part.as_os_str().to_string_lossy().into_owned())
        .collect();
    Ok(match parts.is_empty() {
        true => ".".to_string(),
        false => parts.join("/"),
    })
}

/// Where the links of `path` lead, as far as it exists: a project's directory
/// may be yet to make.
fn linked(fs: &dyn Fs, path: &Path) -> Result<PathBuf, CliError> {
    let path = absolute(fs, path)?;
    for there in path.ancestors() {
        if let (Ok(real), Ok(rest)) = (fs.canonicalize(there), path.strip_prefix(there)) {
            return Ok(real.join(rest));
        }
    }
    Ok(path)
}

/// `path` from the root, `fs`'s working directory before a relative one.
fn absolute(fs: &dyn Fs, path: &Path) -> Result<PathBuf, CliError> {
    let cwd = fs.cwd().map_err(|error| CliError::WorkingDirectory {
        ext_err_txt: error.to_string(),
    });
    match path.is_absolute() {
        true => Ok(normalize_lexically(path)),
        false => Ok(normalize_lexically(&cwd?.join(path))),
    }
}

/// The protos `said` on a line as the libraries take them, each once.
pub(crate) fn protos_of(said: &[String]) -> Vec<&str> {
    let mut protos: Vec<&str> = Vec::new();
    for proto in said {
        if !protos.contains(&proto.as_str()) {
            protos.push(proto);
        }
    }
    protos
}

#[cfg(test)]
#[path = "scaffold.test.rs"]
mod tests;
