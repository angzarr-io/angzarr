//! `angzarr scaffold`: the files of a project that are its author's, written
//! once from the protos, and the few that are the generator's, rewritten on
//! every run (angzarr-build's scaffolds, which say what is written where).

use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};

use angzarr_build::{
    AppSeed, DomainCrate, Existing, Exposure, LayerPaths, Notes, ProtoInput, PythonApp, RetrySeed,
    Scaffolded,
};
use cli_support::Failure;
use coded_diagnostic::Diagnostic;
use file_system::{Fs, normalize_lexically};
use presentation::Typed;
use serde::Serialize;

use crate::args::{App, Python, Rust};
use crate::error::CliError;
use crate::output::{Answer, Shown, table};
use crate::run::{Imports, World};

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
    /// The functions that its author has yet to write.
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

/// `angzarr scaffold app`: an application on angzarr-embedded that builds.
pub(crate) fn app(args: &App, world: &World<'_>) -> Result<Answer<Files>, Failure> {
    let includes = (args.protos.includes.iter())
        .map(|include| seen_from(world.fs, &args.dir, include))
        .collect::<Result<_, _>>()?;
    let seed = AppSeed {
        name: match &args.name {
            Some(name) => name.clone(),
            None => directory_name(world.fs, &args.dir)?,
        },
        includes,
        languages: read_all(&args.languages, language)?,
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
    };
    let imports = Imports::of(world.fs, &world.scratch, &args.protos.includes)?;
    let own = imports.own();
    let done = angzarr_build::app_scaffold_into(
        world.fs,
        &args.dir,
        &strs(&args.protos.protos),
        &world.protoc(imports.includes(&own)),
        &seed,
    );
    let done = done.map_err(CliError::Build)?;
    let notes = without_effect(args, &done);
    Ok(Answer {
        notes,
        ..Files::of(done)
    })
}

/// The options of `args` that are only ever written into a file that `done`
/// kept, a warning for each file.
fn without_effect(args: &App, done: &[Scaffolded]) -> Vec<Box<dyn Diagnostic>> {
    let config = [
        ("--language", !args.languages.is_empty()),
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

/// `angzarr scaffold rust`: each component's first implementation.
pub(crate) fn rust(args: &Rust, world: &World<'_>) -> Result<Answer<Files>, Failure> {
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
        &args.src,
        &strs(&args.protos.protos),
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
/// types generated by buf and its dependencies locked by uv.
pub(crate) fn python(args: &Python, world: &World<'_>) -> Result<Answer<Files>, Failure> {
    let app = PythonApp {
        aggregate: args.component.clone(),
        protos: proto_input(args),
        program_version: args.program_version.clone(),
    };
    Ok(Files::of(python_project(args, &app, world)?))
}

/// The project of `app`, written, generated and locked.
fn python_project(
    args: &Python,
    app: &PythonApp,
    world: &World<'_>,
) -> Result<Vec<Scaffolded>, CliError> {
    let imports = Imports::of(world.fs, &world.scratch, &args.protos.includes)?;
    let own = imports.own();
    let protos = strs(&args.protos.protos);
    let done = angzarr_build::scaffold_python_into(
        world.fs,
        &args.dir,
        &protos,
        &world.protoc(imports.includes(&own)),
        app,
        existing(args.missing),
    )
    .map_err(CliError::Build)?;
    angzarr_build::proto_gen_python(
        world.fs,
        &args.dir,
        &protos,
        &world.protoc(imports.includes(&own)),
        app,
    )
    .map_err(CliError::Build)?;
    if !args.no_lock {
        angzarr_build::lock_python(world.fs, &args.dir).map_err(CliError::Build)?;
    }
    Ok(done)
}

/// Where buf reads the protos of `args`'s project: the repository given, else
/// this run's includes.
fn proto_input(args: &Python) -> ProtoInput {
    match (&args.proto_git, &args.proto_ref) {
        (Some(url), Some(rev)) => ProtoInput::Git {
            url: url.clone(),
            rev: rev.clone(),
        },
        _ => ProtoInput::Includes,
    }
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

/// `<name>=<language>`.
fn language(value: &str) -> Result<(String, String), CliError> {
    match value.split_once('=') {
        Some((name, language)) if !name.is_empty() && !language.is_empty() => {
            Ok((name.to_string(), language.to_string()))
        }
        _ => Err(CliError::LanguageMalformed {
            value: value.to_string(),
        }),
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

/// `values` as the libraries take them.
pub(crate) fn strs(values: &[String]) -> Vec<&str> {
    values.iter().map(String::as_str).collect()
}

#[cfg(test)]
#[path = "scaffold.test.rs"]
mod tests;
