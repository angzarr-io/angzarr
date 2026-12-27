//! One run of the program: the line parsed, its command run with what `main`
//! gives it, and its end said.

use std::ffi::OsString;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use angzarr_build::{Includes, Protoc};
use angzarr_embedded_host::Probed;
use clap::Parser;
use cli_support::{Exit, Failure, Parsed, Said, Voice, parse_failure};
use file_system::Fs;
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

/// The includes of a line: where a command finds the protos and their imports.
pub(crate) struct Imports<'a> {
    own: Vec<&'a str>,
    angzarr: Option<&'a str>,
}

impl<'a> Imports<'a> {
    /// `includes` as they are on `fs`: one that holds angzarr's own protos is
    /// where those are read from; with none, they are this program's.
    pub(crate) fn of(fs: &dyn Fs, includes: &'a [String]) -> Imports<'a> {
        let options = |root: &str| Path::new(root).join("io/angzarr/v1/options.proto");
        let mut own: Vec<&str> = includes.iter().map(String::as_str).collect();
        let holds = |root: &&str| fs.exists(&options(root)).unwrap_or(false);
        let angzarr = own.iter().position(holds).map(|at| own.remove(at));
        Imports { own, angzarr }
    }

    /// These, as angzarr-build takes them.
    pub(crate) fn includes(&'a self) -> Includes<'a> {
        match self.angzarr {
            Some(root) => Includes::vendored(&self.own, root),
            None => Includes::embedded(&self.own),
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
        Command::Scaffold(Scaffold::Rust(args)) => {
            finish(&voice, scaffold::rust(&args, world), out, err)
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
