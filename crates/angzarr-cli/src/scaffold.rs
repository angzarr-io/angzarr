//! `angzarr scaffold`: the files of a project that are its author's, written
//! once from the protos, and the few that are the generator's, rewritten on
//! every run (angzarr-build's scaffolds, which say what is written where).

use std::io::{self, Write};
use std::path::{Component, Path};

use angzarr_build::{
    AppSeed, BuildError, DomainCrate, Existing, Exposure, Includes, Notes, ProtoInput, PythonApp,
    RetrySeed, Scaffolded,
};
use cli_support::Failure;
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
            path: path
                .strip_prefix(".")
                .unwrap_or(&path)
                .display()
                .to_string(),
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
    // The build script it writes takes angzarr's protos from angzarr-build, so
    // an include that holds its own copy is refused here, not in that build.
    let includes = strs(&args.protos.includes);
    let done = angzarr_build::app_scaffold_into(
        world.fs,
        &args.dir,
        &strs(&args.protos.protos),
        &world.protoc(Includes::embedded(&includes)),
        &seed,
    );
    Ok(Files::of(done.map_err(CliError::Build)?))
}

/// `angzarr scaffold rust`: each component's first implementation.
pub(crate) fn rust(args: &Rust, world: &World<'_>) -> Result<Answer<Files>, Failure> {
    let imports = Imports::of(world.fs, &args.protos.includes);
    let done = angzarr_build::scaffold_into(
        world.fs,
        &args.src,
        &strs(&args.protos.protos),
        &world.protoc(imports.includes()),
        existing(args.missing),
    );
    Ok(Files::of(done.map_err(CliError::Build)?))
}

/// `angzarr scaffold python`: a project that serves one component, its message
/// types generated by buf and its dependencies locked by uv.
pub(crate) fn python(args: &Python, world: &World<'_>) -> Result<Answer<Files>, Failure> {
    let app = PythonApp {
        aggregate: args.component.clone(),
        protos: proto_input(args, world.fs)?,
        rules_version: args.rules_version.clone(),
    };
    Ok(Files::of(
        python_project(args, &app, world).map_err(CliError::Build)?,
    ))
}

/// The project of `app`, written, generated and locked.
fn python_project(
    args: &Python,
    app: &PythonApp,
    world: &World<'_>,
) -> Result<Vec<Scaffolded>, BuildError> {
    let imports = Imports::of(world.fs, &args.protos.includes);
    let done = angzarr_build::scaffold_python_into(
        world.fs,
        &args.dir,
        &strs(&args.protos.protos),
        &world.protoc(imports.includes()),
        app,
        existing(args.missing),
    )?;
    angzarr_build::proto_gen_python(world.fs, &args.dir, app)?;
    if !args.no_lock {
        angzarr_build::lock_python(world.fs, &args.dir)?;
    }
    Ok(done)
}

/// Where buf reads the protos of `args`'s project: the repository given, else
/// the first include, as the project sees it.
fn proto_input(args: &Python, fs: &dyn Fs) -> Result<ProtoInput, CliError> {
    if let (Some(url), Some(rev)) = (&args.proto_git, &args.proto_ref) {
        return Ok(ProtoInput::Git {
            url: url.clone(),
            rev: rev.clone(),
        });
    }
    let include = args.protos.includes.first().map_or(".", String::as_str);
    seen_from(fs, &args.dir, include).map(ProtoInput::Directory)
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

/// The name of the directory `dir`; `application` for one that has none (a
/// root).
fn directory_name(fs: &dyn Fs, dir: &Path) -> Result<String, CliError> {
    let dir = absolute(fs, dir)?;
    let name = dir.file_name().map(|name| name.to_string_lossy());
    Ok(name.map_or_else(|| "application".to_string(), |name| name.into_owned()))
}

/// `include`, named from the working directory, as it is named from the
/// project at `root`, where the project's own build reads it: an absolute one
/// stays as it is.
fn seen_from(fs: &dyn Fs, root: &Path, include: &str) -> Result<String, CliError> {
    if Path::new(include).is_absolute() {
        return Ok(include.to_string());
    }
    let (from, to) = (absolute(fs, root)?, absolute(fs, Path::new(include))?);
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

/// `path` from the root, `fs`'s working directory before a relative one.
fn absolute(fs: &dyn Fs, path: &Path) -> Result<std::path::PathBuf, CliError> {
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
