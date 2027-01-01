//! The message classes of a project in Python, which protoc writes: whether the protoc that
//! is there writes ones that the project can use, and the classes themselves.

use std::path::{Path, PathBuf};
use std::process::Command;

use angzarr_codegen::PYTHON_PROTOC;
use coded_diagnostic::Arg;
use file_system::{Fs, Kind};

use crate::{
    BuildError, Protoc, address_of, exists, io, read_text, real, scratch_dir, write, write_creating,
};

/// A release of protoc: 21.12, which calls itself 3.21.12.
type Release = (u32, u32);

/// Refuses the protoc `program` whose message classes the project at `root` could not use:
/// one that is not there, one of a release that the library's protobuf does not take
/// ([`PYTHON_PROTOC`]), and one newer than the protobuf that the project's `uv.lock` has,
/// which refuses what a newer protoc writes. It writes nothing.
pub fn python_protoc_fits(fs: &dyn Fs, root: &Path, program: &Path) -> Result<(), BuildError> {
    let said = ran(Command::new(program).arg("--version"), program)?;
    let version = said.trim().trim_start_matches("libprotoc ").to_string();
    let release = match release(&version) {
        Some(release) if PYTHON_PROTOC.contains(&release) => release,
        _ => return Err(BuildError::ProtocUnfit { version }),
    };
    let lock = root.join("uv.lock");
    if !exists(fs, &lock)? {
        return Ok(());
    }
    match locked_protobuf(&read_text(fs, &lock)?) {
        Some((reads, locked)) if reads < release => Err(BuildError::ProtocAheadOfLock {
            version,
            locked,
            path: root.display().to_string(),
        }),
        _ => Ok(()),
    }
}

/// The release that `version`, protoc's own word for it, names: `3.21.12` is 21.12, the
/// leading 3 having been dropped after it.
fn release(version: &str) -> Option<Release> {
    let version = version.strip_prefix("3.").unwrap_or(version);
    let mut numbers = version.split(['.', '-']).map(str::parse);
    Some((numbers.next()?.ok()?, numbers.next()?.ok()?))
}

/// The release of protoc that the protobuf of the `uv.lock` `lock` came with, which is the
/// newest that it reads, and that protobuf's version: 7.35.1 is that of protoc 35.1.
fn locked_protobuf(lock: &str) -> Option<(Release, String)> {
    let mut lines = lock.lines();
    lines.find(|line| *line == "name = \"protobuf\"")?;
    let version = lines.next()?.strip_prefix("version = \"")?;
    let version = version.strip_suffix('"')?;
    let (_, came_with) = version.split_once('.')?;
    Some((release(came_with)?, version.to_string()))
}

/// The args of [`BuildError::ProtocUnfit`]: the version that is there, and the releases
/// that are good.
pub(crate) fn unfit_args(version: &str) -> Vec<(&str, Arg)> {
    vec![
        ("version", version.into()),
        ("first", format!("3.{}", PYTHON_PROTOC.start.0).into()),
        ("last", (PYTHON_PROTOC.end.0 - 1).to_string().into()),
        ("url", address_of("protoc").into()),
    ]
}

/// Writes the message classes of the protos `paths` of the descriptor set `bytes`, which
/// has every file that they import, into `gen_dir`: as protoc writes them, each headed
/// with the generated marker and its imports rerooted.
pub(crate) fn message_types(
    fs: &dyn Fs,
    gen_dir: &Path,
    (bytes, paths): (&[u8], &[String]),
    protoc: &Protoc<'_>,
) -> Result<(), BuildError> {
    let work = scratch_dir(fs, protoc.scratch)?;
    let written = written(fs, &work, (bytes, paths), protoc.program)
        .and_then(|out| rerooted(fs, &out, gen_dir));
    let _ = fs.remove_dir_all(&work);
    written
}

/// The folder in `work` that protoc has written the classes into.
fn written(
    fs: &dyn Fs,
    work: &Path,
    (bytes, paths): (&[u8], &[String]),
    program: &Path,
) -> Result<PathBuf, BuildError> {
    let (set, out) = (work.join("protos.binpb"), work.join("out"));
    write(fs, &set, bytes)?;
    fs.create_dir_all(&out, file_system::Mode::DIR)
        .map_err(|e| io(&out, &e))?;
    // protoc without a file to write is an error of its own.
    if paths.is_empty() {
        return Ok(out);
    }
    let (set, to) = (real(fs, &set)?, real(fs, &out)?);
    let mut protoc = Command::new(program);
    protoc
        .arg(format!("--descriptor_set_in={}", set.display()))
        .arg(format!("--python_out={}", to.display()))
        .arg(format!("--pyi_out={}", to.display()))
        .args(paths);
    ran(&mut protoc, program)?;
    Ok(out)
}

/// What `command`, which is the protoc `program`, said on its standard output.
fn ran(command: &mut Command, program: &Path) -> Result<String, BuildError> {
    let output = command.output().map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => BuildError::NotInstalled {
            program: program.display().to_string(),
        },
        _ => BuildError::Protoc {
            ext_err_txt: e.to_string(),
        },
    })?;
    match output.status.success() {
        true => Ok(String::from_utf8_lossy(&output.stdout).into_owned()),
        false => Err(BuildError::Protoc {
            ext_err_txt: String::from_utf8_lossy(&output.stderr).trim().to_string(),
        }),
    }
}

/// Each module that protoc wrote below `out`, at its place below `gen_dir`, headed and
/// rerooted.
fn rerooted(fs: &dyn Fs, out: &Path, gen_dir: &Path) -> Result<(), BuildError> {
    let mut modules = Vec::new();
    collect(fs, out, "", &mut modules)?;
    let packages: Vec<&str> = modules
        .iter()
        .map(|(package, _)| package.as_str())
        .collect();
    let rules = angzarr_codegen::python_reroots(&packages);
    for (package, path) in &modules {
        let source = angzarr_codegen::reroot_python(&read_text(fs, path)?, &rules, package);
        let below = path.strip_prefix(out).unwrap_or(path);
        write_creating(fs, &gen_dir.join(below), source)?;
    }
    Ok(())
}

/// Every file under `dir`, which is the package `package`, with the package it is in.
fn collect(
    fs: &dyn Fs,
    dir: &Path,
    package: &str,
    found: &mut Vec<(String, PathBuf)>,
) -> Result<(), BuildError> {
    for entry in fs.read_dir(dir).map_err(|e| io(dir, &e))? {
        let path = dir.join(&entry.name);
        if entry.kind != Kind::Dir {
            found.push((package.to_string(), path));
            continue;
        }
        let name = entry.name.to_string_lossy();
        let below = match package {
            "" => name.into_owned(),
            _ => format!("{package}.{name}"),
        };
        collect(fs, &path, &below, found)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "python_messages.test.rs"]
mod tests;
