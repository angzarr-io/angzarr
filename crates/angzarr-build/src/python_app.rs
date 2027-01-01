//! An application in Python written to disk: `angzarr scaffold app --lang python`. What is
//! in it is angzarr-codegen's to say ([`angzarr_codegen::python_app`]); here protoc reads
//! its protos, its files are written, and buf writes its message types.

use std::path::{Path, PathBuf};

use angzarr_codegen::{
    AppSeed, HOST_CONFIG, PYTHON_EXAMPLE_PROTOS, ScaffoldFile, python_app, python_app_modules,
    python_app_protos, python_example,
};
use file_system::{Fs, Kind};

use crate::{
    BuildError, Existing, Includes, Protoc, Scaffolded, exists, generation, message_types,
    read_text, scaffold_descriptors, scratch_dir, write_creating, write_scaffold,
};

/// The application `seed` of every component in `protos`, under `root`: a file of its
/// author's is written once, a generated one every time, as [`crate::scaffold_into`] has
/// them, and then the message types, which takes `buf` and the network. A project that is
/// there keeps its package, whatever `seed` calls it.
///
/// A component that is new to the project is not in two files of the author's: what
/// `angzarr.yaml` and `__main__.py` lack is in their notes.
pub fn python_app_into(
    fs: &dyn Fs,
    root: &Path,
    (protos, protoc): (&[&str], &Protoc<'_>),
    seed: &AppSeed,
    (program_version, existing): (&str, Existing),
) -> Result<Vec<Scaffolded>, BuildError> {
    let seed = of_package(fs, root, seed)?;
    let config = root.join(HOST_CONFIG);
    let config = match exists(fs, &config)? {
        true => Some(read_text(fs, &config)?),
        false => None,
    };
    let bytes = scaffold_descriptors(fs, protos, protoc)?;
    let files = python_app(&bytes, protos, &seed, program_version, config.as_deref());
    let files = files.map_err(BuildError::Codegen)?;
    written(fs, root, (files, existing), (&bytes, protos, protoc), &seed)
}

/// As [`python_app_into`], the application `seed` of the example, one component of each
/// kind with its logic and its tests: its protos are written too, below `proto/`.
pub fn python_example_into(
    fs: &dyn Fs,
    root: &Path,
    protoc: &Protoc<'_>,
    seed: &AppSeed,
    program_version: &str,
) -> Result<Vec<Scaffolded>, BuildError> {
    let seed = of_package(fs, root, seed)?;
    let work = scratch_dir(fs, protoc.scratch)?;
    let done = example(fs, root, (&work, protoc), &seed, program_version);
    let _ = fs.remove_dir_all(&work);
    done
}

/// [`python_example_into`], protoc reading the example's protos in the directory `work`.
fn example(
    fs: &dyn Fs,
    root: &Path,
    (work, protoc): (&Path, &Protoc<'_>),
    seed: &AppSeed,
    program_version: &str,
) -> Result<Vec<Scaffolded>, BuildError> {
    for (name, text) in PYTHON_EXAMPLE_PROTOS {
        write_creating(fs, &work.join(name), text)?;
    }
    let here = work.display().to_string();
    let own: Vec<&str> = std::iter::once(here.as_str())
        .chain(protoc.includes.own.iter().copied())
        .collect();
    let protoc = &Protoc {
        includes: Includes {
            own: &own,
            ..protoc.includes
        },
        ..*protoc
    };
    let protos: Vec<&str> = PYTHON_EXAMPLE_PROTOS
        .iter()
        .map(|(name, _)| *name)
        .collect();
    let bytes = scaffold_descriptors(fs, &protos, protoc)?;
    let files = python_example(&bytes, seed, program_version).map_err(BuildError::Codegen)?;
    let of = (files, Existing::Keep);
    written(fs, root, of, (&bytes, &protos, protoc), seed)
}

/// Every proto below each of `includes`, by the name that another imports it by, but for
/// those of a folder with angzarr's own; none of one that has none, or is not there.
pub fn proto_names(fs: &dyn Fs, includes: &[String]) -> Result<Vec<String>, BuildError> {
    let mut names = Vec::new();
    for include in includes.iter().map(Path::new) {
        let angzarrs = include.join("io/angzarr/v1/options.proto");
        if exists(fs, &angzarrs)? {
            continue;
        }
        match generation::below(fs, include) {
            Ok(found) => names.extend(found),
            Err(BuildError::NoProtos { .. }) => {}
            Err(error) => return Err(error),
        }
    }
    names.sort();
    names.dedup();
    Ok(names)
}

/// `files` under `root`, and the message types of `protos`.
fn written(
    fs: &dyn Fs,
    root: &Path,
    (files, existing): (Vec<ScaffoldFile>, Existing),
    (bytes, protos, protoc): (&[u8], &[&str], &Protoc<'_>),
    seed: &AppSeed,
) -> Result<Vec<Scaffolded>, BuildError> {
    let lacks = lacks(fs, root, &files)?;
    let mut done = write_scaffold(fs, root, files, existing)?;
    for file in &mut done {
        if let Scaffolded::Kept { path, notes } = file {
            let its = lacks.iter().filter(|(at, _)| at == path);
            notes.lacks.extend(its.map(|(_, lack)| lack.clone()));
        }
    }
    let paths = python_app_protos(bytes, protos).map_err(BuildError::Codegen)?;
    let modules = root.join(python_app_modules(&seed.name));
    message_types(fs, root, &modules, (bytes, &paths), protoc)?;
    Ok(done)
}

/// The lines of `files` that the author's own, those under `root`, do not have: each
/// component's in `angzarr.yaml` and in `__main__.py`, by the file's path.
fn lacks(
    fs: &dyn Fs,
    root: &Path,
    files: &[ScaffoldFile],
) -> Result<Vec<(PathBuf, String)>, BuildError> {
    let mut lacks = Vec::new();
    for file in files {
        let (sign, line): (char, fn(&str, &str) -> String) = match file.path.as_str() {
            HOST_CONFIG => (':', angzarr_codegen::python_launch_line),
            path if path.ends_with("/__main__.py") => ('=', |_, line| line.trim().to_string()),
            _ => continue,
        };
        let path = root.join(&file.path);
        if !exists(fs, &path)? {
            continue;
        }
        let mine = read_text(fs, &path)?;
        let has = |key: &str| (mine.lines()).any(|line| key_of(line, sign) == Some(key));
        let keys = file.source.lines().filter(|line| line.starts_with("  "));
        let keys = keys.filter_map(|line| Some((key_of(line, sign)?, line)));
        // An entry of a component has a name of its own; the others are the same in all.
        let of_a_component = |key: &str| sign == '=' || key.contains('-');
        let lacked = keys.filter(|(key, _)| of_a_component(key) && !has(key));
        let package = package_of(files);
        lacks.extend(lacked.map(|(key, entry)| {
            let entry = if sign == '=' { entry } else { key };
            (path.clone(), line(package, entry))
        }));
    }
    Ok(lacks)
}

/// The package of the application of `files`.
fn package_of(files: &[ScaffoldFile]) -> &str {
    let paths = files.iter().map(|file| file.path.as_str());
    let mut names =
        paths.filter_map(|path| path.strip_prefix("src/")?.strip_suffix("/__main__.py"));
    names.next().unwrap_or_default()
}

/// What stands before the first `sign` of `line`, if that is one name.
fn key_of(line: &str, sign: char) -> Option<&str> {
    let (key, _) = line.trim_start().split_once(sign)?;
    let of_a_name = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
    (!key.is_empty() && key.chars().all(of_a_name)).then_some(key)
}

/// `seed` by the package of the project at `root`, where there is one: the folder of `src`
/// with an application's generated modules. A folder that was given another name since
/// has the same application in it.
fn of_package(fs: &dyn Fs, root: &Path, seed: &AppSeed) -> Result<AppSeed, BuildError> {
    let mut seed = seed.clone();
    let src = root.join("src");
    let folders = match exists(fs, &src)? {
        true => fs.read_dir(&src).map_err(|e| crate::io(&src, &e))?,
        false => Vec::new(),
    };
    for folder in folders.iter().filter(|entry| entry.kind == Kind::Dir) {
        if exists(fs, &src.join(&folder.name).join("_gen/_main.py"))? {
            seed.name = folder.name.to_string_lossy().into_owned();
        }
    }
    Ok(seed)
}

#[cfg(test)]
#[path = "python_app.test.rs"]
mod tests;
