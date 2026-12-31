//! Which environment variables an application's settings came from, for the errors that
//! come after its config was read: a file that cannot be opened, a program that is not
//! there. Whoever set a variable reads its name in such an error, and nobody reads what it
//! held, which may be a secret in the wrong place.
//!
//! No text is searched for what a variable held: a value of `1` is in many that it has
//! nothing to do with. An error's argument that is made of a setting ([`About::made_of`])
//! is told by the variable, if one gave the setting.
//!
//! A path alone is searched for, as it was resolved: it is absolute then, so no other text
//! has it by chance. Any argument that has it goes whole, whatever its name and however
//! deep, so an error that is written later cannot show it either: the name of a copy
//! beside the file, or what the system says. Every other argument stays as it is.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use angzarr_embedded::Misconfigured;
use angzarr_embedded_host_config::angzarr_yaml::variables::{Given, Taken};
use angzarr_embedded_host_config::variables::{undecided, InProgram};
use angzarr_proto::v1::{reason_args as core_args, AngzarrReason};
use angzarr_proto_transport_embedded::v1::reason_args;
use coded_diagnostic::{Arg, Diagnostic, Report};
use file_system::Fs;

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
    /// The settings that are paths, by key, each as it was resolved, and so absolute.
    pub(crate) paths: BTreeMap<String, Vec<String>>,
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

/// What an upcaster's refusal tells it by: the aggregate, or the name that nobody has.
const UPCASTS_FOR: [(&str, &str); 2] = [
    (core_args::AGGREGATE, "upcasts"),
    (core_args::COMPONENT, "upcasts"),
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
    /// aggregates may not be known yet (`undecided`). The paths of `config` are placed, and
    /// `fs` says where that is.
    pub(crate) fn of(taken: &Taken, config: &HostConfig, here: &InProgram, fs: &dyn Fs) -> Origins {
        let components = config.components.iter();
        let resolved = |given: &Given| {
            let path = placed(config, &given.key)?;
            let real = fs.real_path(&path).ok();
            // Without a `.` on the way, too: whoever reads a path may leave it out.
            let tidy = real.iter().map(|real| real.components().collect());
            let tidy = tidy.collect::<Vec<PathBuf>>();
            let all = [path].into_iter().chain(real).chain(tidy);
            let all = all.map(|path| path.display().to_string());
            Some((
                given.key.clone(),
                all.filter(|path| is_path(path)).collect(),
            ))
        };
        Origins {
            given: taken.set().cloned().collect(),
            paths: taken.set().filter_map(resolved).collect(),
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
        let resolved = given.iter().flat_map(|given| {
            let paths = self.paths.get(&given.key).into_iter().flatten();
            paths.map(|path| (path.clone(), &*given.variable))
        });
        let paths: Vec<_> = resolved.chain(hides.paths(&error)).collect();
        HostError::ByVariable {
            variables: variables.join(", "),
            cause: hides.without(&error, &paths),
        }
    }

    /// What `error` may be about.
    fn about<'a>(&'a self, error: &'a HostError) -> About<'a> {
        match error {
            HostError::Register { cause } => {
                let no_handler = self.no_handler(cause);
                no_handler.unwrap_or_else(|| self.upcaster(cause))
            }
            HostError::Store { .. } if self.in_memory => About {
                whole: &["store.in_memory"],
                ..About::default()
            },
            error => about(error),
        }
    }

    /// The component that a variable gave a number of streams at once, and that `cause`
    /// says handles no events.
    fn no_handler(&self, cause: &Report) -> Option<About<'_>> {
        let given = self.given.iter().filter_map(|given| {
            let of_one = given.key.strip_prefix("component.")?;
            of_one.strip_suffix(".streams_at_once")
        });
        let refused = |component: &str| Misconfigured::HandlesNoEvents {
            component: component.to_string(),
        };
        let mut given = given.filter(|component| Report::of(&refused(component)) == *cause);
        Some(About {
            component: given.next()?,
            of_it: &["streams_at_once"],
            ..About::default()
        })
    }

    /// The upcaster that the registry refused by `cause`, which tells it by the name
    /// that it upcasts for and not by its entry.
    fn upcaster(&self, cause: &Report) -> About<'_> {
        let about_one = [
            AngzarrReason::UpcasterUnknownAggregate,
            AngzarrReason::UpcasterOtherAggregate,
        ];
        let is_one = about_one
            .iter()
            .any(|one| one.as_str_name() == cause.code());
        let args = cause.args();
        let names = |name: &str| UPCASTS_FOR.iter().any(|(arg, _)| *arg == name);
        let its = args.iter().find(|(name, _)| names(name));
        let of = |aggregate: &String| matches!(its, Some((_, Arg::Str(its))) if its == aggregate);
        let mut entries = self.upcasts.iter().filter(|(_, of_it)| of(of_it));
        match entries.next() {
            Some((component, _)) if is_one => About {
                component,
                of_it: &["upcasts"],
                made_of: &UPCASTS_FOR,
                ..About::default()
            },
            _ => About::default(),
        }
    }
}

/// The path that `config` has at `key`, if that is a setting of one.
fn placed(config: &HostConfig, key: &str) -> Option<PathBuf> {
    match key {
        "store.path" => return Some(config.store.path.clone()),
        "supervision.socket_dir" => return config.supervision.socket_dir.clone(),
        _ => {}
    }
    config.components.iter().find_map(|component| {
        let setting = key.strip_prefix("component.")?;
        let setting = setting.strip_prefix(&component.name)?;
        match setting {
            ".dir" => component.dir.clone(),
            // One that is looked for by its name is no path.
            ".launch" => {
                let program = component.launch.as_ref()?.first().map(PathBuf::from);
                program.filter(|program| program.is_absolute())
            }
            _ => None,
        }
    })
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
        | E::DescriptorChanged { aggregate, .. }
        | E::Rerouted {
            component: aggregate,
            ..
        } => of(aggregate, &IS),
        E::UpcastsUnregistered { component, .. } => {
            with(&[(core_args::COMPONENT, "upcasts")], of(component, &IS))
        }
        E::SocketDirTooLong { .. } => About {
            whole: &["supervision.socket_dir"],
            made_of: &[(reason_args::SOCKET_DIR, "supervision.socket_dir")],
            ..About::default()
        },
        E::Port { setting, .. } => match *setting {
            "listen" => About {
                whole: &["listen"],
                made_of: &[("address", "listen")],
                ..About::default()
            },
            _ => About {
                whole: &["management_listen"],
                made_of: &[("address", "management_listen")],
                ..About::default()
            },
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

/// The arguments of an error that are made of settings, each with the variable that gave
/// its setting, or none where the file or a default did.
struct Hides<'a>(Vec<(&'a str, Option<&'a str>)>);

impl<'a> Hides<'a> {
    fn of(about: &About<'a>, given: &[&'a Given]) -> Hides<'a> {
        let by = |setting: &str| {
            let is = |key: &str| key == setting || about.its(key) == Some(setting);
            let by = given.iter().find(|given| is(&given.key))?;
            Some(by.variable.as_str())
        };
        let made_of = about.made_of.iter();
        Hides(made_of.map(|(arg, setting)| (*arg, by(setting))).collect())
    }

    /// Whether the argument `name` is made of a setting, and the variable that gave that.
    fn by(&self, name: &str) -> Option<Option<&'a str>> {
        let mut made_of = self.0.iter();
        made_of.find(|(arg, _)| *arg == name).map(|(_, by)| *by)
    }

    /// The absolute paths that it hides, of `error` and all its causes, each with its
    /// variable: what a text from outside may repeat.
    fn paths(&self, error: &dyn Diagnostic) -> Vec<(String, &'a str)> {
        let of = |(name, arg): (&str, Arg)| match (arg, self.by(name)) {
            (Arg::Nested(cause), _) => self.paths(&*cause),
            (Arg::List(errors), _) => errors.iter().flat_map(|one| self.paths(&**one)).collect(),
            (Arg::Str(text), Some(Some(by))) if is_path(&text) => vec![(text.to_string(), by)],
            _ => Vec::new(),
        };
        let own = error.args().into_iter().flat_map(of);
        let beside = error.related().into_iter();
        own.chain(beside.flat_map(|one| self.paths(one))).collect()
    }

    /// `error`, and each cause of it, with a variable's name for each argument that is
    /// made of what the variable held, or that has one of the `paths` in it.
    fn without(&self, error: &dyn Diagnostic, paths: &[(String, &str)]) -> Report {
        let shown_in = |text: &str| {
            let mut paths = paths.iter();
            let shown = paths.find(|(path, _)| text.contains(path.as_str()));
            shown.map(|(_, by)| *by)
        };
        let hidden = |name: &str, arg: Arg| {
            let by = match (&arg, self.by(name)) {
                (Arg::Nested(cause), _) => return Arg::nested(&self.without(&**cause, paths)),
                (Arg::List(errors), _) => {
                    let errors = errors.iter().map(|one| self.without(&**one, paths));
                    return Arg::list(&errors.collect::<Vec<_>>());
                }
                (_, Some(by)) => by,
                (Arg::Str(text), None) => shown_in(text),
                (Arg::Int(_) | Arg::Uint(_), None) => None,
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
