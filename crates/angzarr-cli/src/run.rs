//! One run of the program: the line parsed, its command run with what `main`
//! gives it, and its end said.

use std::ffi::OsString;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use angzarr_build::{Includes, Protoc};
use angzarr_embedded_host::Probed;
use clap::Parser;
use cli_support::{Exit, Failure, Parsed, Said, Voice, parse_failure};
use file_system::{Fs, Mode, Perms};
use presentation::Format;

use crate::args::{Cli, Command, Lint, Scaffold};
use crate::error::{CliError, catalog};
use crate::output::{PROG, finish};
use crate::probe::Launching;
use crate::{lint, probe, scaffold};

/// What a command works with outside itself.
pub(crate) struct World<'a> {
    /// The filesystem of every file named on the line.
    pub(crate) fs: &'a dyn Fs,
    /// Where protoc's work goes.
    pub(crate) scratch: PathBuf,
    /// The protoc program.
    pub(crate) protoc: PathBuf,
    /// Launches a component's child and takes it through the child protocol.
    pub(crate) probe: &'a dyn Fn(Launching<'_>) -> Result<Probed, CliError>,
}

impl World<'_> {
    /// protoc over `includes`.
    pub(crate) fn protoc<'a>(&'a self, includes: Includes<'a>) -> Protoc<'a> {
        Protoc {
            includes,
            scratch: &self.scratch,
            program: &self.protoc,
        }
    }
}

/// The scheduler's proto, by its import name, and as this program carries it: angzarr's
/// core knows nothing of the scheduler, and a policy that sets an alarm imports it.
const SCHEDULER: (&str, &str) = (
    "io/angzarr/scheduler/v1/scheduler.proto",
    include_str!(concat!(env!("OUT_DIR"), "/scheduler.proto")),
);

/// Protos that this program has, in a directory of their own while the command runs.
pub(crate) struct Carried<'a> {
    fs: &'a dyn Fs,
    root: PathBuf,
}

impl<'a> Carried<'a> {
    /// `protos`, each by its import name and its text, below `scratch`.
    pub(crate) fn below(
        fs: &'a dyn Fs,
        scratch: &Path,
        protos: &[(&str, &str)],
    ) -> Result<Carried<'a>, CliError> {
        Carried::written(fs, scratch, protos).map_err(|error| CliError::Scratch {
            path: scratch.display().to_string(),
            ext_err_txt: error.to_string(),
        })
    }

    fn written(fs: &'a dyn Fs, scratch: &Path, protos: &[(&str, &str)]) -> io::Result<Carried<'a>> {
        fs.create_dir_all(scratch, Mode::DIR)?;
        let root = fs.make_temp_dir(scratch, concat!(env!("CARGO_PKG_NAME"), "-"))?;
        let carried = Carried { fs, root };
        for (name, text) in protos {
            let file = carried.root.join(name);
            fs.create_dir_all(file.parent().unwrap_or(&carried.root), Mode::DIR)?;
            fs.write_atomic(&file, text.as_bytes(), Perms::Exact(Mode::FILE))?;
        }
        Ok(carried)
    }

    /// The directory, an include.
    pub(crate) fn include(&self) -> String {
        self.root.display().to_string()
    }
}

impl Drop for Carried<'_> {
    fn drop(&mut self) {
        let _ = self.fs.remove_dir_all(&self.root);
    }
}

/// The includes of a line: where a command finds the protos and their imports.
pub(crate) struct Imports<'a> {
    own: Vec<String>,
    angzarr: Option<&'a str>,
    /// The scheduler's proto, where no include holds one.
    _carried: Option<Carried<'a>>,
}

impl<'a> Imports<'a> {
    /// `includes` as they are on `fs`: one that holds angzarr's own protos is
    /// where those are read from; with none, they are this program's. So is the
    /// scheduler's, written below `scratch`.
    pub(crate) fn of(
        fs: &'a dyn Fs,
        scratch: &Path,
        includes: &'a [String],
    ) -> Result<Imports<'a>, CliError> {
        let holds =
            |root: &str, name: &str| fs.exists(&Path::new(root).join(name)).unwrap_or(false);
        let angzarr = (includes.iter()).position(|root| holds(root, "io/angzarr/v1/options.proto"));
        let mut own: Vec<String> = (includes.iter().enumerate())
            .filter(|(at, _)| Some(*at) != angzarr)
            .map(|(_, root)| root.clone())
            .collect();
        let carried = match includes.iter().any(|root| holds(root, SCHEDULER.0)) {
            true => None,
            false => Some(Carried::below(fs, scratch, &[SCHEDULER])?),
        };
        own.extend(carried.iter().map(Carried::include));
        Ok(Imports {
            own,
            angzarr: angzarr.map(|at| includes[at].as_str()),
            _carried: carried,
        })
    }

    /// The roots besides the one that angzarr's own protos are read from.
    pub(crate) fn own(&self) -> Vec<&str> {
        self.own.iter().map(String::as_str).collect()
    }

    /// These, `own` among them, as angzarr-build takes them.
    pub(crate) fn includes<'b>(&'b self, own: &'b [&'b str]) -> Includes<'b> {
        match self.angzarr {
            Some(root) => Includes::vendored(own, root),
            None => Includes::embedded(own),
        }
    }
}

/// Runs `line`, the program's name first, with `world`: the answer to `out`,
/// written as text when that is a terminal (`tty`) and `--format` says
/// nothing, else as JSON, and what goes with it to `err`.
pub(crate) fn run(
    line: &[OsString],
    world: &World<'_>,
    tty: bool,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Exit {
    ran(line, world, tty, out, err).unwrap_or_else(|unwritten| {
        let failure = Failure::of(CliError::Unwritten {
            ext_err_txt: unwritten.to_string(),
        });
        if let Ok(catalog) = catalog() {
            let text = Voice::new(PROG, Format::Text, &catalog);
            // Where stderr is gone too, the exit alone tells.
            let _ = text.say(Said::Failure(&failure), err);
        }
        failure.exit
    })
}

/// [`run`], failing where its answer could not be written.
fn ran(
    line: &[OsString],
    world: &World<'_>,
    tty: bool,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> io::Result<Exit> {
    let catalog = catalog().map_err(io::Error::other)?;
    let parsed = Cli::try_parse_from(line);
    let format = match &parsed {
        Ok(cli) => Format::choose(false, cli.format, tty),
        Err(_) => Format::sniff(line, "--format", tty),
    };
    let voice = Voice::new(PROG, format, &catalog);
    let command = match parsed.map_err(|error| parse_failure(&error)) {
        Ok(cli) => cli.command,
        Err(Parsed::Answer(help)) => {
            write!(out, "{help}")?;
            return Ok(Exit::OK);
        }
        Err(Parsed::Usage(usage)) => {
            voice.say(Said::Usage(&usage), err)?;
            voice.close(out)?;
            return Ok(usage.exit());
        }
    };
    match command {
        Command::Scaffold(Scaffold::App(args)) => {
            finish(&voice, scaffold::app(&args, world), out, err)
        }
        Command::Scaffold(Scaffold::Components(args)) => {
            finish(&voice, scaffold::components(&args, world), out, err)
        }
        Command::Scaffold(Scaffold::Python(args)) => {
            finish(&voice, scaffold::python(&args, world), out, err)
        }
        Command::Lint(Lint::App(args)) => finish(&voice, lint::app(&args, world), out, err),
        Command::Probe(args) => {
            let probed = probe::run(&args, world, &catalog);
            finish(&voice, probed, out, err)
        }
    }
}

#[cfg(test)]
#[path = "run.test.rs"]
mod tests;
