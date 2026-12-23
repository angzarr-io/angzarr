//! Where a component runs: the languages a component may be written in
//! ([`Languages`]), and what each makes of a `component` entry
//! ([`Language::placement`]). The one table of it: the host places its
//! children by it, and the generator the components it registers.

use std::collections::BTreeMap;
use std::path::PathBuf;

use crate::ComponentConfig;

/// The built-in language whose components run in the application's own
/// process, as angzarr-embedded components: the host launches none of them
/// unless the config gives one a `launch`.
pub const IN_PROCESS_LANGUAGE: &str = "rust";

/// A language a component may be written in, as the host knows it: its
/// name (a `component` entry's `language`) and where a component in it runs
/// when the config gives no `launch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Language {
    name: String,
    runs: Runs,
}

/// Where a component of a [`Language`] with no `launch` runs.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Runs {
    /// In the application's process, registered by its `register`.
    InProcess,
    /// As a child, launched by this command (program first) followed by the
    /// component's `entry`; with none, every component needs its `launch`.
    Child(Option<Vec<String>>),
}

impl Language {
    /// A language whose components with no `launch` run in process,
    /// registered by the application's `register`.
    pub fn in_process(name: impl Into<String>) -> Language {
        Language {
            name: name.into(),
            runs: Runs::InProcess,
        }
    }

    /// A language whose components run as children, each launched by its
    /// own `launch` until [`Language::launched_by`] gives a default.
    pub fn child(name: impl Into<String>) -> Language {
        Language {
            name: name.into(),
            runs: Runs::Child(None),
        }
    }

    /// This language with `command` (program first) as its default launch,
    /// before a component's `entry`. A child language.
    pub fn launched_by<W: Into<String>>(self, command: impl IntoIterator<Item = W>) -> Language {
        Language {
            name: self.name,
            runs: Runs::Child(Some(command.into_iter().map(Into::into).collect())),
        }
    }

    /// Its name, as a `component` entry's `language` names it.
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// The languages the host knows: a closed set, the built-in ones
/// ([`Languages::builtin`]) and those the application loads before it
/// starts ([`Languages::with`]). A `component` entry whose `language` is
/// not among them is refused at start. Its default is the built-in ones.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Languages(BTreeMap<String, Language>);

impl Languages {
    /// The host's own: Rust ([`IN_PROCESS_LANGUAGE`]), in process, and
    /// Python, a child launched by `uv run --locked` (the component's
    /// project with exactly its lock file's dependencies).
    pub fn builtin() -> Languages {
        Languages(BTreeMap::new())
            .with(Language::in_process(IN_PROCESS_LANGUAGE))
            .with(Language::child("python").launched_by(["uv", "run", "--locked"]))
    }

    /// These and `language`, which replaces one of its name.
    pub fn with(mut self, language: Language) -> Languages {
        self.0.insert(language.name.clone(), language);
        self
    }

    /// The language named `name`, if loaded.
    pub fn get(&self, name: &str) -> Option<&Language> {
        self.0.get(name)
    }

    /// The loaded languages' names, in order.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(String::as_str)
    }
}

impl Default for Languages {
    fn default() -> Languages {
        Languages::builtin()
    }
}

/// Where a component runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Placement {
    /// In the application's process: main.rs registers it; the host does
    /// nothing with it.
    InProcess,
    /// In a child process the host launches.
    Remote(Launch),
}

/// Why a component has no [`Placement`]. Whoever asked names the component
/// in an error of its own: the host's at start, the generator's lint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unplaced {
    /// Its language has no default launch, and it gives none.
    NoLaunch,
    /// Its `launch` has no words.
    EmptyLaunch,
}

/// A child's resolved launch: what [`Language::placement`] makes of the
/// config.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Launch {
    pub program: String,
    pub args: Vec<String>,
    pub dir: Option<PathBuf>,
    /// The child's environment, beside `ANGZARR_SOCKET`.
    pub env: BTreeMap<String, String>,
    /// Whether the child also inherits the host process's environment
    /// (`env` set over it); when not, `env` is all of it.
    pub inherit_env: bool,
}

impl Language {
    /// Where `component`, written in this language, runs and, when
    /// remote, how it is launched: its `launch`, else, for an in-process
    /// language, in process, and for a child language its default followed
    /// by its `entry`. [`Unplaced`] when the launch is empty, or when none
    /// is given for a child language with no default.
    pub fn placement(&self, component: &ComponentConfig) -> Result<Placement, Unplaced> {
        let words: Vec<String> = match (&component.launch, &self.runs) {
            (Some(launch), _) => launch.clone(),
            (None, Runs::InProcess) => return Ok(Placement::InProcess),
            (None, Runs::Child(Some(default))) => default
                .iter()
                .cloned()
                .chain(component.entry.iter().cloned())
                .collect(),
            (None, Runs::Child(None)) => return Err(Unplaced::NoLaunch),
        };
        let mut words = words.into_iter();
        let Some(program) = words.next() else {
            return Err(Unplaced::EmptyLaunch);
        };
        Ok(Placement::Remote(Launch {
            program,
            args: words.collect(),
            dir: component.dir.clone(),
            env: component.env.clone(),
            inherit_env: component.inherit_env,
        }))
    }
}

#[cfg(test)]
#[path = "language.test.rs"]
mod tests;
