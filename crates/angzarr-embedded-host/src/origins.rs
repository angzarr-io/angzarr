//! Which environment variables an application's settings came from, for the errors that
//! come after its config was read: a file that cannot be opened, a program that is not
//! there. Whoever set a variable reads its name in such an error, and nobody reads what it
//! held, which may be a secret in the wrong place.
//!
//! No text is searched for what a variable held: a value of `1` is in many that it has
//! nothing to do with. An error's argument that is made of a setting ([`About::made_of`])
//! is told by the variable, if one gave the setting, and every other stays as it is.

use std::collections::BTreeMap;
use std::path::Path;

use angzarr_embedded_host_config::angzarr_yaml::variables::{Given, Taken};
use angzarr_embedded_host_config::variables::{undecided, InProgram};
use angzarr_proto::v1::{reason_args as core_args, AngzarrReason};
use angzarr_proto_transport_embedded::v1::reason_args;
use coded_diagnostic::{Arg, Diagnostic, Report};

use crate::config::HostConfig;
use crate::error::HostError;

/// The settings of a config that variables gave ([`crate::config::WithVariables`]).
#[derive(Clone, Debug, Default)]
pub struct Origins {
    pub(crate) given: Vec<Given>,
    /// The aggregate's variables of which nobody knows yet whether they are one's.
    pub(crate) undecided: Vec<String>,
    /// The components of the config that upcast, and whose payloads.
    pub(crate) upcasts: BTreeMap<String, String>,
    /// Whether the store has no file.
    pub(crate) in_memory: bool,
}

/// Where a child runs, and how: what may be why it does not come up.
const RUNS: [&str; 6] = ["launch", "entry", "language", "dir", "inherit_env", "env."];

/// What decides what a component is, and whether it is in this program.
const IS: [&str; 4] = ["kind", "language", "launch", "upcasts"];

/// The setting that a path of a store's failure is made of: the file, one beside it, or
/// its folder.
const STORES: [(&str, &str); 3] = [
    ("store", "store.path"),
    ("path", "store.path"),
    ("backup", "store.path"),
];

/// What an error's kind, and its language, are made of.
const KIND: [(&str, &str); 1] = [(core_args::COMPONENT_KIND, "kind")];
const LANGUAGE: [(&str, &str); 1] = [(reason_args::LANGUAGE, "language")];

/// The settings that an error may be about: those of one component, and those of the
/// whole config.
#[derive(Default)]
struct About<'a> {
    component: &'a str,
    of_it: &'a [&'a str],
    whole: &'a [&'a str],
    /// The arguments, of the error or of a cause of it, that are made of a setting, each
    /// with that setting: one of `component`'s where it has no dot.
    made_of: &'a [(&'a str, &'a str)],
}

impl Origins {
    /// Those of `taken`, by which `config` was read, for a program of which its
    /// aggregates may not be known yet (`undecided`).
    pub(crate) fn of(taken: &Taken, config: &HostConfig, here: &InProgram) -> Origins {
        let components = config.components.iter();
        Origins {
            given: taken.set().cloned().collect(),
            undecided: undecided(taken, here),
            upcasts: components
                .filter_map(|one| Some((one.name.clone(), one.upcasts.clone()?)))
                .collect(),
            in_memory: config.store.in_memory,
        }
    }

    /// The variables.
    pub(crate) fn variables(&self) -> impl Iterator<Item = &str> {
        let given = self.given.iter().map(|given| &given.variable);
        given.chain(&self.undecided).map(String::as_str)
    }

    /// `error`, by the variables that gave the settings which it may be about
    /// ([`HostError::ByVariable`]), and without what they held. As it is, where a file or a
    /// default gave them all.
    pub fn told(&self, error: HostError) -> HostError {
        let about = self.about(&error);
        let given = self.given.iter().filter(|given| about.has(given));
        let given: Vec<&Given> = given.collect();
        if given.is_empty() {
            return error;
        }
        let variables: Vec<&str> = given.iter().map(|given| given.variable.as_str()).collect();
        let hides = Hides::of(&about, &given);
        let paths = hides.paths(&error);
        HostError::ByVariable {
            variables: variables.join(", "),
            cause: hides.without(&error, &paths),
        }
    }

    /// What `error` may be about.
    fn about<'a>(&'a self, error: &'a HostError) -> About<'a> {
        match error {
            HostError::Register { cause } => self.upcaster(cause),
            HostError::Store { .. } if self.in_memory => About {
                whole: &["store.in_memory"],
                ..About::default()
            },
            error => about(error),
        }
    }

    /// The upcaster that the registry refused by `cause`, which tells it by the aggregate
    /// that it is for and not by its entry.
    fn upcaster(&self, cause: &Report) -> About<'_> {
        let about_one = [
            AngzarrReason::UpcasterUnknownAggregate,
            AngzarrReason::UpcasterOtherAggregate,
        ];
        let is_one = about_one
            .iter()
            .any(|one| one.as_str_name() == cause.code());
        let args = cause.args();
        let its = args.iter().find(|(name, _)| *name == core_args::COMPONENT);
        let of = |aggregate: &String| matches!(its, Some((_, Arg::Str(its))) if its == aggregate);
        let mut entries = self.upcasts.iter().filter(|(_, of_it)| of(of_it));
        match entries.next() {
            Some((component, _)) if is_one => About {
                component,
                of_it: &["upcasts"],
                made_of: &[(core_args::COMPONENT, "upcasts")],
                ..About::default()
            },
            _ => About::default(),
        }
    }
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
    let with = |made_of, about| About { made_of, ..about };
    use HostError as E;
    match error {
        E::NotExposable { aggregate, .. } => with(&KIND, of(aggregate, &["expose", "kind"])),
        E::UpcasterNoAggregate { aggregate } => with(&KIND, of(aggregate, &["kind", "upcasts"])),
        E::NoLaunch { aggregate, .. } | E::EmptyLaunch { aggregate } => {
            with(&LANGUAGE, of(aggregate, &["language", "launch"]))
        }
        E::UnknownLanguage { component, .. } => with(&LANGUAGE, of(component, &["language"])),
        E::Spawn { aggregate, .. } => with(
            &[("program", "launch")],
            runs(aggregate, &["supervision.socket_dir"]),
        ),
        E::Describe { aggregate, .. } | E::DescribeUnreached { aggregate, .. } => {
            runs(aggregate, &["supervision.call_timeout_ms"])
        }
        E::NotServing { component, .. } => with(
            &[(reason_args::TIMEOUT_MS, "supervision.handshake_timeout_ms")],
            runs(
                component,
                &["supervision.handshake_timeout_ms", "supervision.socket_dir"],
            ),
        ),
        E::ExitedEarly { component, .. }
        | E::Descriptor {
            aggregate: component,
            ..
        } => runs(component, &[]),
        E::NotRegistered { aggregate, .. } => with(&KIND, of(aggregate, &IS)),
        // Its kind is the registered component's, and no setting.
        E::NotListed { aggregate, .. }
        | E::KindMismatch { aggregate, .. }
        | E::DescriptorChanged { aggregate, .. } => of(aggregate, &IS),
        E::UpcastsUnregistered { component, .. } => {
            with(&[(core_args::COMPONENT, "upcasts")], of(component, &IS))
        }
        E::SocketDirTooLong { .. } => About {
            whole: &["supervision.socket_dir"],
            made_of: &[(reason_args::SOCKET_DIR, "supervision.socket_dir")],
            ..About::default()
        },
        E::Store { .. } => About {
            whole: &["store.path", "store.in_memory"],
            made_of: &STORES,
            ..About::default()
        },
        // The host's own, which no setting of the config decides; or told already; or
        // `Origins::about`'s.
        E::DuplicateAggregate { .. }
        | E::ProbeStopped { .. }
        | E::ExitStatus { .. }
        | E::NotExited { .. }
        | E::ProbeInput { .. }
        | E::ProbeRefused { .. }
        | E::ConfigUnreadable { .. }
        | E::ConfigInvalid { .. }
        | E::ByVariable { .. }
        | E::Register { .. }
        | E::NoRuntime
        | E::RuntimeGone => About::default(),
    }
}

impl About<'_> {
    /// Whether it is about the setting that is `given`.
    fn has(&self, given: &Given) -> bool {
        let key = given.key.as_str();
        let is = |setting: &str, one: &str| match one.strip_suffix('.') {
            Some(_) => setting.starts_with(one),
            None => setting == one,
        };
        self.whole.contains(&key)
            || self
                .its(key)
                .is_some_and(|setting| self.of_it.iter().any(|one| is(setting, one)))
    }

    /// Which setting of its component `key` is, if it is one.
    fn its<'k>(&self, key: &'k str) -> Option<&'k str> {
        let rest = key.strip_prefix("component.")?;
        rest.strip_prefix(self.component)?.strip_prefix('.')
    }
}

/// The arguments of an error that are made of settings which variables gave, each with
/// the name of its variable.
struct Hides<'a>(Vec<(&'a str, &'a str)>);

impl<'a> Hides<'a> {
    fn of(about: &About<'a>, given: &[&'a Given]) -> Hides<'a> {
        let by = |setting: &str| {
            let is = |key: &str| key == setting || about.its(key) == Some(setting);
            given.iter().find(|given| is(&given.key))
        };
        let made_of = about.made_of.iter();
        let hides = made_of.filter_map(|(arg, setting)| Some((*arg, &*by(setting)?.variable)));
        Hides(hides.collect())
    }

    /// The variable that gave what the argument `name` is made of.
    fn by(&self, name: &str) -> Option<&'a str> {
        let mut hides = self.0.iter();
        hides.find(|(arg, _)| *arg == name).map(|(_, by)| *by)
    }

    /// The absolute paths that it hides, of `error` and all its causes, each with its
    /// variable: what a text from outside may repeat.
    fn paths(&self, error: &dyn Diagnostic) -> Vec<(String, &'a str)> {
        let of = |(name, arg): (&str, Arg)| match (arg, self.by(name)) {
            (Arg::Nested(cause), _) => self.paths(&*cause),
            (Arg::List(errors), _) => errors.iter().flat_map(|one| self.paths(&**one)).collect(),
            (Arg::Str(text), Some(by)) if is_path(&text) => vec![(text.to_string(), by)],
            _ => Vec::new(),
        };
        let own = error.args().into_iter().flat_map(of);
        let beside = error.related().into_iter();
        own.chain(beside.flat_map(|one| self.paths(one))).collect()
    }

    /// `error`, and each cause of it, with a variable's name for each argument that is
    /// made of what the variable held. A text from outside is told as it is, or, where it
    /// names one of the `paths`, not at all.
    fn without(&self, error: &dyn Diagnostic, paths: &[(String, &str)]) -> Report {
        let hidden = |name: &str, arg: Arg| {
            let by = match &arg {
                Arg::Nested(cause) => return Arg::nested(&self.without(&**cause, paths)),
                Arg::List(errors) => {
                    let errors = errors.iter().map(|one| self.without(&**one, paths));
                    return Arg::list(&errors.collect::<Vec<_>>());
                }
                Arg::Str(text) if name == core_args::EXT_ERR_TXT => {
                    let mut named = paths.iter();
                    named
                        .find(|(path, _)| text.contains(path.as_str()))
                        .map(|(_, by)| *by)
                }
                _ => self.by(name),
            };
            by.map_or(arg, |by| Arg::from(format!("${by}")))
        };
        let report = Report::new(error.code().to_string()).with_severity(error.severity());
        let args = error.args().into_iter();
        let report = args.fold(report, |report, (name, arg)| {
            report.arg(name.to_string(), hidden(name, arg))
        });
        let related = error.related().into_iter();
        related.fold(report, |report, beside| {
            report.with_related(&self.without(beside, paths))
        })
    }
}

/// Whether `text` is an absolute path, and of more than the root, which any path names.
fn is_path(text: &str) -> bool {
    let path = Path::new(text);
    path.is_absolute() && path.parent().is_some()
}

#[cfg(test)]
#[path = "origins.test.rs"]
mod tests;
