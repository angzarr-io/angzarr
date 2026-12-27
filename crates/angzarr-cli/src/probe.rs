//! `angzarr probe <component>`: one component of the host config, launched as
//! the host launches its child and taken through the child protocol by
//! angzarr-embedded-host's [`probe`](angzarr_embedded_host::probe), and each
//! step's outcome shown. A step that failed fails the command.

use std::io::{self, Write};

use angzarr_embedded_host::{
    ComponentConfig, ComponentKindConfig, HostConfig, Input, Language, Languages, Outcome, Probed,
    Step, Supervision,
};
use cli_support::Failure;
use file_system::Fs;
use presentation::line::Line;
use presentation::{Catalog, Typed};
use serde::Serialize;

use crate::args::Probe;
use crate::error::CliError;
use crate::output::{Answer, PROG, Shown, table};
use crate::run::World;

/// What a probe is made with: the component, the languages it may be launched
/// by, the config's time limits, and what its child is handed.
pub(crate) struct Launching<'a> {
    pub(crate) component: &'a ComponentConfig,
    pub(crate) languages: Languages,
    pub(crate) supervision: &'a Supervision,
    pub(crate) input: Input,
}

/// The component that `args` names, probed.
pub(crate) fn run(
    args: &Probe,
    world: &World<'_>,
    catalog: &Catalog,
) -> Result<Answer<Report>, Failure> {
    let config =
        angzarr_embedded_host::config::read(world.fs, &args.config).map_err(CliError::Host)?;
    let component = listed(&config, args)?;
    let probed = (world.probe)(Launching {
        component,
        languages: languages(component),
        supervision: &config.supervision,
        input: input(args, component, world.fs)?,
    })?;
    let value = Report::of(&component.name, &probed, catalog);
    let step_that = |outcome: &str| value.steps.iter().find(|step| step.outcome == outcome);
    let short = step_that("failed").or_else(|| step_that("not-run"));
    let failure = short.filter(|_| !value.passed).map(|step| {
        Failure::of(CliError::ProbeFailed {
            component: component.name.clone(),
            step: step.step.to_string(),
        })
    });
    Ok(Answer {
        failure,
        ..Answer::of(value)
    })
}

/// The `component` entry that `args` names.
fn listed<'a>(config: &'a HostConfig, args: &Probe) -> Result<&'a ComponentConfig, CliError> {
    let mut components = config.components.iter();
    components
        .find(|component| component.name == args.component)
        .ok_or_else(|| CliError::ProbeNotListed {
            component: args.component.clone(),
            config: args.config.display().to_string(),
        })
}

/// What `component` is handed: the command or event that `args` names, of the
/// aggregate it names, else of one named as the component is. An upcaster is
/// handed nothing by the probe, so it needs none.
fn input(args: &Probe, component: &ComponentConfig, fs: &dyn Fs) -> Result<Input, CliError> {
    let payload = match &args.payload {
        Some(path) => fs.read(path).map_err(|e| CliError::PayloadUnreadable {
            path: path.display().to_string(),
            ext_err_txt: e.to_string(),
        })?,
        None => Vec::new(),
    };
    let aggregate = args.aggregate.as_deref().unwrap_or(&component.name);
    match (&args.command, &args.event) {
        (Some(command), _) => Ok(Input::command(aggregate, command, payload)),
        (None, Some(event)) => Ok(Input::event(aggregate, event, payload)),
        (None, None) if component.kind == ComponentKindConfig::Upcaster => {
            Ok(Input::event(aggregate, "", payload))
        }
        (None, None) => Err(CliError::ProbeNoInput {
            component: component.name.clone(),
            kind: component.kind.as_str().to_string(),
        }),
    }
}

/// The languages that `component` may be launched by: the built-in ones, and
/// its own, as a child that its `launch` starts. This program loads no
/// application, so it knows no other language's default launch.
fn languages(component: &ComponentConfig) -> Languages {
    let builtin = Languages::builtin();
    match builtin.get(&component.language) {
        Some(_) => builtin,
        None => builtin.with(Language::child(component.language.clone())),
    }
}

/// What the probe found: each step, in order.
#[derive(Serialize)]
pub(crate) struct Report {
    component: String,
    passed: bool,
    steps: Vec<StepShown>,
}

#[derive(Serialize)]
struct StepShown {
    step: &'static str,
    /// `passed`, `failed` or `not-run`.
    outcome: &'static str,
    /// Why it failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    failure: Option<Line>,
}

impl Typed for Report {
    const TYPE: &'static str = "angzarr.cli.v1.Probed";
}

impl Report {
    fn of(component: &str, probed: &Probed, catalog: &Catalog) -> Report {
        let shown = |(step, outcome): &(Step, Outcome)| {
            let (outcome, failure) = match outcome {
                Outcome::Passed => ("passed", None),
                Outcome::Failed(why) => ("failed", Some(catalog.line(PROG, why, &[]).seal())),
                Outcome::NotRun => ("not-run", None),
            };
            StepShown {
                step: step_name(*step),
                outcome,
                failure,
            }
        };
        Report {
            component: component.to_string(),
            passed: probed.passed(),
            steps: probed.steps.iter().map(shown).collect(),
        }
    }
}

/// A row for each step, a failed one's with why, and what goes with that.
impl Shown for Report {
    fn text(&self, out: &mut dyn Write) -> io::Result<()> {
        let rows: Vec<Vec<String>> = (self.steps.iter())
            .map(|step| {
                let why = step.failure.as_ref().map(|line| {
                    let beside = line.children.iter().map(|child| child.message.as_str());
                    let said: Vec<&str> = std::iter::once(line.message.as_str())
                        .chain(beside)
                        .collect();
                    said.join("; ")
                });
                vec![
                    step.step.to_string(),
                    step.outcome.to_string(),
                    why.unwrap_or_default(),
                ]
            })
            .collect();
        table(out, &rows)
    }
}

/// A step, as the child protocol's page and the report name it.
fn step_name(step: Step) -> &'static str {
    match step {
        Step::Launch => "launch",
        Step::Serving => "serving",
        Step::Describe => "describe",
        Step::Handle => "handle",
        Step::Shutdown => "shutdown",
    }
}

#[cfg(test)]
#[path = "probe.test.rs"]
mod tests;
