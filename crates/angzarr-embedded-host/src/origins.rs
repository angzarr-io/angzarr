//! Which environment variables an application's settings came from, for the errors that
//! come after its config was read: a file that cannot be opened, a program that is not
//! there. Whoever set a variable reads its name in such an error, and nobody reads what it
//! held, which may be a secret in the wrong place.

use std::path::Path;

use angzarr_embedded_host_config::angzarr_yaml::variables::{Given, Taken};
use coded_diagnostic::{Arg, Diagnostic, Report};
use file_system::Fs;

use crate::config::HostConfig;
use crate::error::HostError;

/// The settings of a config that variables gave ([`crate::config::WithVariables`]).
#[derive(Clone, Debug, Default)]
pub struct Origins {
    pub(crate) given: Vec<Given>,
}

/// Where a child runs, and how: what may be why it does not come up.
const RUNS: [&str; 6] = ["launch", "entry", "language", "dir", "inherit_env", "env."];

/// What decides what a component is, and whether it is in this program.
const IS: [&str; 4] = ["kind", "language", "launch", "upcasts"];

/// The settings that an error may be about: those of one component, those of the whole
/// config, and those whose value the error shows.
#[derive(Default)]
struct About<'a> {
    component: &'a str,
    of_it: &'a [&'a str],
    whole: &'a [&'a str],
    shown: &'a [&'a str],
}

impl Origins {
    /// Those of `taken`, by which `config`, its paths placed, was read on `fs`.
    pub(crate) fn of(taken: &Taken, config: &HostConfig, fs: &dyn Fs) -> Origins {
        let mut given: Vec<Given> = taken.set().cloned().collect();
        for one in &mut given {
            let became = placed(config, &one.key);
            one.held.extend(became.iter().flat_map(|path| {
                let real = fs.real_path(path).ok();
                [Some(path.to_path_buf()), real]
                    .into_iter()
                    .flatten()
                    .map(|path| path.display().to_string())
            }));
        }
        Origins { given }
    }

    /// The variables.
    pub(crate) fn variables(&self) -> impl Iterator<Item = &str> {
        self.given.iter().map(|given| given.variable.as_str())
    }

    /// `error`, by the variables that gave the settings which it may be about
    /// ([`HostError::ByVariable`]), and without what they held. As it is, where a file or a
    /// default gave them all.
    pub fn told(&self, error: HostError) -> HostError {
        let about = about(&error);
        let args = error.args();
        let given = self.given.iter().filter(|given| about.has(given, &args));
        let given: Vec<&Given> = given.collect();
        if given.is_empty() {
            return error;
        }
        let variables: Vec<&str> = given.iter().map(|given| given.variable.as_str()).collect();
        HostError::ByVariable {
            variables: variables.join(", "),
            cause: without(&error, &given),
        }
    }
}

/// The paths that `config` has at `key`, where a relative one was placed.
fn placed(config: &HostConfig, key: &str) -> Vec<std::path::PathBuf> {
    let one = |path: Option<&Path>| path.map(Path::to_path_buf).into_iter().collect();
    match key {
        "store.path" => return one(Some(&config.store.path)),
        "supervision.socket_dir" => return one(config.supervision.socket_dir.as_deref()),
        _ => {}
    }
    let of = |setting: &str| {
        let is = |name: &str| key == format!("component.{name}.{setting}");
        config.components.iter().find(|one| is(&one.name))
    };
    if let Some(component) = of("dir") {
        return one(component.dir.as_deref());
    }
    let program = of("launch").and_then(|component| component.launch.as_ref()?.first());
    one(program.map(Path::new))
}

/// What `error` may be about.
fn about(error: &HostError) -> About<'_> {
    let of = |component, of_it| About {
        component,
        of_it,
        ..About::default()
    };
    let runs = |component, whole| About {
        whole,
        ..of(component, &RUNS)
    };
    use HostError as E;
    match error {
        E::NotExposable { aggregate, .. } => of(aggregate, &["expose", "kind"]),
        E::UpcasterNoAggregate { aggregate } => of(aggregate, &["kind", "upcasts"]),
        E::NoLaunch { aggregate, .. } | E::EmptyLaunch { aggregate } => {
            of(aggregate, &["language", "launch"])
        }
        E::UnknownLanguage { component, .. } => of(component, &["language"]),
        E::Spawn { aggregate, .. } => runs(aggregate, &["supervision.socket_dir"]),
        E::Describe { aggregate, .. } | E::DescribeUnreached { aggregate, .. } => {
            runs(aggregate, &["supervision.call_timeout_ms"])
        }
        E::NotServing { component, .. } => runs(
            component,
            &["supervision.handshake_timeout_ms", "supervision.socket_dir"],
        ),
        E::ExitedEarly { component, .. }
        | E::Descriptor {
            aggregate: component,
            ..
        } => runs(component, &[]),
        E::KindMismatch { aggregate, .. }
        | E::DescriptorChanged { aggregate, .. }
        | E::NotRegistered { aggregate, .. }
        | E::NotListed { aggregate, .. } => of(aggregate, &IS),
        E::UpcastsUnregistered { component, .. } => of(component, &IS),
        E::SocketDirTooLong { .. } => About {
            whole: &["supervision.socket_dir"],
            ..About::default()
        },
        E::Store { .. } => About {
            whole: &["store.path", "store.in_memory"],
            ..About::default()
        },
        // The registry tells a component by what it is about, not by its entry.
        E::Register { .. } => About {
            shown: &["upcasts"],
            ..About::default()
        },
        // The host's own, which no setting of the config decides; or told already.
        E::DuplicateAggregate { .. }
        | E::ProbeStopped { .. }
        | E::ExitStatus { .. }
        | E::NotExited { .. }
        | E::ProbeInput { .. }
        | E::ProbeRefused { .. }
        | E::ConfigUnreadable { .. }
        | E::ConfigInvalid { .. }
        | E::ByVariable { .. }
        | E::NoRuntime
        | E::RuntimeGone => About::default(),
    }
}

impl About<'_> {
    /// Whether it is about the setting that is `given`, of an error with these `args`.
    fn has(&self, given: &Given, args: &[(&str, Arg)]) -> bool {
        let key = given.key.as_str();
        if self.whole.contains(&key) {
            return true;
        }
        let of_it = key.strip_prefix("component.").and_then(|rest| {
            let rest = rest.strip_prefix(self.component)?;
            rest.strip_prefix('.')
        });
        let is = |setting: &str, one: &str| match one.strip_suffix('.') {
            Some(_) => setting.starts_with(one),
            None => setting == one,
        };
        if of_it.is_some_and(|setting| self.of_it.iter().any(|one| is(setting, one))) {
            return true;
        }
        let shown = |held: &String| {
            args.iter()
                .any(|(_, arg)| matches!(arg, Arg::Str(text) if text == held))
        };
        let may = self
            .shown
            .iter()
            .any(|one| key.ends_with(&format!(".{one}")));
        may && given.held.iter().any(shown)
    }
}

/// `error`, each arg that shows what one of `given` held in the variable's name instead.
fn without(error: &dyn Diagnostic, given: &[&Given]) -> Report {
    let mut report = Report::new(error.code().to_string()).with_severity(error.severity());
    for (name, arg) in error.args() {
        report = report.arg(name.to_string(), hidden(arg, given));
    }
    let related = error.related().into_iter();
    related.fold(report, |report, beside| {
        report.with_related(&without(beside, given))
    })
}

fn hidden(arg: Arg, given: &[&Given]) -> Arg {
    let shows = |text: &str| {
        let shows = |held: &String| shows(text, held);
        given.iter().find(|given| given.held.iter().any(shows))
    };
    let shown = match &arg {
        Arg::Nested(cause) => return Arg::nested(&without(&**cause, given)),
        Arg::List(errors) => {
            let errors: Vec<Report> = errors.iter().map(|one| without(&**one, given)).collect();
            return Arg::list(&errors);
        }
        Arg::Int(number) => number_of(given, i128::from(*number)),
        Arg::Uint(number) => number_of(given, i128::from(*number)),
        Arg::Str(text) => shows(text).copied(),
    };
    match shown {
        Some(given) => Arg::from(format!("${}", given.variable)),
        None => arg,
    }
}

/// Which of `given` held `number`.
fn number_of<'a>(given: &[&'a Given], number: i128) -> Option<&'a Given> {
    let is = |held: &String| held.parse() == Ok(number);
    given
        .iter()
        .find(|given| given.held.iter().any(is))
        .copied()
}

/// Whether `text` shows what was `held`, or a part of the path that was.
fn shows(text: &str, held: &str) -> bool {
    let part = text.len() > 1 && text.contains('/') && held.contains(text);
    !held.is_empty() && (text.contains(held) || part)
}

#[cfg(test)]
#[path = "origins.test.rs"]
mod tests;
