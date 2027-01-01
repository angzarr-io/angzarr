//! The command line, as types: clap parses it into them, and writes the help
//! from their documentation.

use std::num::NonZeroU32;
use std::path::PathBuf;

use clap::builder::{PossibleValuesParser, TypedValueParser};
use clap::{Args, Parser, Subcommand};
use presentation::Format;

/// The version that a Python project reports of itself, unless another is said.
pub(crate) const PROGRAM_VERSION: &str = "0.1.0";

/// Starts an angzarr project, checks it, and probes its child processes.
#[derive(Debug, Parser)]
#[command(name = "angzarr", version)]
pub(crate) struct Cli {
    /// How the answer is written [default: text on a terminal, json
    /// elsewhere].
    #[arg(
        long,
        global = true,
        value_name = "FORMAT",
        value_parser = PossibleValuesParser::new(Format::names()).try_map(|name| name.parse::<Format>())
    )]
    pub(crate) format: Option<Format>,
    #[command(subcommand)]
    pub(crate) command: Command,
}

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Write the files of a project that are yours, once, from its protos.
    #[command(subcommand)]
    Scaffold(Scaffold),
    /// Check a project's files against its protos.
    #[command(subcommand)]
    Lint(Lint),
    /// Launch one component that a child process serves, and check that it
    /// keeps the child protocol.
    Probe(Probe),
}

#[derive(Debug, Subcommand)]
pub(crate) enum Scaffold {
    /// An application that builds: its manifest, main, components, and host
    /// config where it needs one. Run again, it rewrites build.rs alone, and what
    /// a part in Python has generated. With `--lang python` one in Python alone, which
    /// angzarr-app starts: `angzarr scaffold app shop --lang python`.
    App(App),
    /// The first implementation of each component, into a project that is there:
    /// for a component that was added. Name every proto of the project: with more
    /// than one package, they decide where its types are.
    Components(Components),
    /// A Python project (uv) that serves one component as a child process.
    Python(Python),
}

#[derive(Debug, Subcommand)]
pub(crate) enum Lint {
    /// The host config, against the components that the protos declare.
    App(LintApp),
}

/// The protos a command reads.
#[derive(Args, Clone, Debug)]
pub(crate) struct Protos {
    /// The protos that declare the components, named as another proto imports
    /// them.
    #[arg(required = true, value_name = "PROTO")]
    pub(crate) protos: Vec<String>,
    /// A directory where the protos and their imports are found. angzarr's own
    /// protos need none. Repeatable.
    #[arg(short = 'I', long = "include", value_name = "DIR", required = true)]
    pub(crate) includes: Vec<String>,
}

#[derive(Args, Debug)]
pub(crate) struct App {
    /// The `.proto` files that declare the components, as another would import them. In
    /// Python also, or instead, the name of a new folder for the application: without a
    /// `.proto` file it starts from an example, and one that is there already from all
    /// that are below its `proto/`.
    #[arg(value_name = "NAME|PROTO")]
    pub(crate) of: Vec<String>,
    /// A directory where the protos and their imports are found [default, in Python: the
    /// application's `proto/`]. angzarr's own protos need none. Repeatable.
    #[arg(short = 'I', long = "include", value_name = "DIR")]
    pub(crate) includes: Vec<String>,
    /// The application's directory, its root; with a NAME, where its folder goes.
    #[arg(long, value_name = "DIR", default_value = ".")]
    pub(crate) dir: PathBuf,
    /// The application's name [default: its directory's].
    #[arg(long)]
    pub(crate) name: Option<String>,
    /// In Python: add the functions that an existing file lacks, and change nothing else.
    #[arg(long)]
    pub(crate) missing: bool,
    /// The language of the application, required: `rust` or `python`. And, of one in Rust,
    /// by its name that of a component in another: `--lang rust --lang counter=python`. A
    /// python one is served by a child process, whose project is written beside the
    /// others, as `scaffold python` writes it. In an application in Python all are.
    #[arg(long = "lang", value_name = "[NAME=]LANGUAGE")]
    pub(crate) languages: Vec<String>,
    /// An aggregate's component that may be reached from outside, from this
    /// machine (`loopback`) or the network (`ip`), once the application has a port; every
    /// other is kept back. Without it all are reached. Repeatable.
    #[arg(long, value_name = "NAME=loopback|ip")]
    pub(crate) expose: Vec<String>,
    /// How often a client's command that failed in passing is tried again
    /// [default: the host's].
    #[arg(long, value_name = "N")]
    pub(crate) max_retries: Option<u32>,
    /// How often a command that lost a race is run, the first time included
    /// [default: the host's].
    #[arg(long, value_name = "N")]
    pub(crate) max_race_runs: Option<NonZeroU32>,
    /// Keep the events in memory, not in the SQLite file `angzarr.db`.
    #[arg(long)]
    pub(crate) in_memory: bool,
    /// A library crate that already generates these protos' domain layer, as
    /// Rust names it: the application uses its types.
    #[arg(long, value_name = "CRATE")]
    pub(crate) domain_crate: Option<String>,
    /// That crate's module of wire types, e.g. `examples_proto::v1`.
    #[arg(long, value_name = "PATH", requires = "domain_crate")]
    pub(crate) domain_wire: Option<String>,
}

#[derive(Args, Debug)]
pub(crate) struct Components {
    #[command(flatten)]
    pub(crate) protos: Protos,
    /// The language of the project, required: `rust`.
    #[arg(long = "lang", value_name = "LANGUAGE")]
    pub(crate) languages: Vec<String>,
    /// The project's directory, its crate's root: the files go into its `src`.
    #[arg(long, value_name = "DIR", default_value = ".")]
    pub(crate) dir: PathBuf,
    /// The crate that has the types of a proto package which these components
    /// follow or send to, as Rust names it, e.g. `shop.v1=::shop`. Repeatable.
    #[arg(long = "package", value_name = "PACKAGE=CRATE")]
    pub(crate) packages: Vec<String>,
    /// Add the functions that an existing file lacks, and change nothing else.
    #[arg(long)]
    pub(crate) missing: bool,
}

#[derive(Args, Debug)]
pub(crate) struct Python {
    #[command(flatten)]
    pub(crate) protos: Protos,
    /// What the project serves: an aggregate, or a component by its name, e.g.
    /// `player` or `policy-table-player`.
    #[arg(long, value_name = "NAME")]
    pub(crate) component: String,
    /// The project's directory.
    #[arg(long, value_name = "DIR", default_value = ".")]
    pub(crate) dir: PathBuf,
    /// The git repository that `buf generate` reads the protos from, under its
    /// `proto`, which must hold angzarr's own too [default: what the includes
    /// of each run hold].
    #[arg(long, value_name = "URL", requires = "proto_ref")]
    pub(crate) proto_git: Option<String>,
    /// The commit of --proto-git.
    #[arg(long, value_name = "REV", requires = "proto_git")]
    pub(crate) proto_ref: Option<String>,
    /// The version that the component reports of itself.
    #[arg(long, value_name = "VERSION", default_value = PROGRAM_VERSION)]
    pub(crate) program_version: String,
    /// Add the functions that an existing file lacks, and change nothing else.
    #[arg(long)]
    pub(crate) missing: bool,
    /// Skip `uv lock`, which otherwise ends every run.
    #[arg(long)]
    pub(crate) no_lock: bool,
}

#[derive(Args, Debug)]
pub(crate) struct LintApp {
    #[command(flatten)]
    pub(crate) protos: Protos,
    /// The host config.
    #[arg(long, value_name = "FILE", default_value = "angzarr.yaml")]
    pub(crate) config: PathBuf,
}

#[derive(Args, Debug)]
pub(crate) struct Probe {
    /// The component, by its name in the host config; its upcaster, by that and
    /// `-upcaster`.
    pub(crate) component: String,
    /// The host config.
    #[arg(long, value_name = "FILE", default_value = "angzarr.yaml")]
    pub(crate) config: PathBuf,
    /// The command an aggregate is handed, by its type URL.
    #[arg(long, value_name = "TYPE_URL", conflicts_with = "event")]
    pub(crate) command: Option<String>,
    /// The event a policy, a projector or a reactor is handed, by its type URL. A
    /// projector writes and a reactor acts for real.
    #[arg(long, value_name = "TYPE_URL")]
    pub(crate) event: Option<String>,
    /// The aggregate that the command or event is of [default: the one that the
    /// component says it owns, or the first that it takes events of].
    #[arg(long, value_name = "NAME")]
    pub(crate) aggregate: Option<String>,
    /// A file with the message, encoded [default: every field unset].
    #[arg(long, value_name = "FILE")]
    pub(crate) payload: Option<PathBuf>,
}

#[cfg(test)]
#[path = "args.test.rs"]
mod tests;
