//! `angzarr lint app`: the host config against the components that the protos
//! declare.

use std::io::{self, Write};

use cli_support::Failure;
use coded_diagnostic::Diagnostic;
use presentation::Typed;
use serde::Serialize;

use crate::args::LintApp;
use crate::error::CliError;
use crate::output::{Answer, Shown};
use crate::run::{Imports, World};
use crate::scaffold::protos_of;

/// What the lint found, in numbers: each problem is under the failure, each
/// warning a note.
#[derive(Serialize)]
pub(crate) struct Linted {
    config: String,
    /// What must be mended.
    problems: usize,
    /// What the protos declare that is unlikely to work, which fails nothing.
    warnings: usize,
}

impl Typed for Linted {
    const TYPE: &'static str = "angzarr.cli.v1.Linted";
}

impl Shown for Linted {
    fn text(&self, out: &mut dyn Write) -> io::Result<()> {
        let Linted {
            config,
            problems,
            warnings,
        } = self;
        writeln!(out, "{config}: {problems} problems, {warnings} warnings")
    }
}

/// The config that `args` names, checked against the protos.
pub(crate) fn app(args: &LintApp, world: &World<'_>) -> Result<Answer<Linted>, Failure> {
    let config = args.config.display().to_string();
    let imports = Imports::of(world.fs, &world.scratch, &args.protos.includes)?;
    let own = imports.own();
    let found = angzarr_build::lint_app(
        world.fs,
        &args.config,
        &protos_of(&args.protos.protos),
        &world.protoc(imports.includes(&own)),
    )
    .map_err(CliError::Build)?;
    let value = Linted {
        config: config.clone(),
        problems: found.lints.len(),
        warnings: found.warnings.len(),
    };
    let count = found.lints.len();
    let failure = (count > 0).then(|| {
        let lints = found.lints.into_iter();
        Failure::of(CliError::Lints { config, count })
            .with_refusals(lints.map(|lint| Box::new(lint) as Box<dyn Diagnostic>))
    });
    let warnings = found.warnings.into_iter();
    Ok(Answer {
        value,
        notes: warnings
            .map(|warning| Box::new(warning) as Box<dyn Diagnostic>)
            .collect(),
        failure,
    })
}
