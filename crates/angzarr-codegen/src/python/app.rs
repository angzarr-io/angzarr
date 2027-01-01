//! A whole application in Python (`angzarr scaffold app --lang python`): one project, whose
//! one package has every component of the protos, each served by a process of its own that
//! `angzarr.yaml` launches.
//!
//! - **The author's**, written once: `__main__.py`, which says what each component is made
//!   with, a module for each one's logic, named after it, `pod.py`, `angzarr.yaml`, the
//!   manifest, the README and the tests.
//! - **The generator's**, under `_gen`, which the project imports below its own names: a
//!   folder for each component, and beside these what they share, each with an underscore
//!   before its name, which no component's folder has: the plain types (`_messages.py`, one
//!   class of each message for all), protoc's own (`_pb`), what serves a component
//!   (`_main.py`), how it logs
//!   (`_log.py`) and what every client is made of (`_client.py`).

use std::collections::BTreeSet;
use std::rc::Rc;

use prost_reflect::{EnumDescriptor, MessageDescriptor};

use crate::app::{
    AppLint, AppSeed, PROTO_DIR, linted, python_config, python_launch_line, sets_alarms,
};
use crate::common::snake;
use crate::error::{AppError, CodegenError, UseError};
use crate::model::{self, Component, ComponentKind};
use crate::scaffold::{Owner, ScaffoldFile, application};

use super::client::{CLIENT, client_py};
use super::dispatch::{dispatch, named};
use super::domain::{imported_py, messages_py};
use super::logic::{default_class, implementation, interface, logic_name};
use super::names::{self, class, enum_class, file_module};
use super::project::{add, descriptor_py, proto_paths};
use super::{
    CLIENT_PYTHON_GIT, CLIENT_PYTHON_REV, GEN, GENERATED, LOG, PB, Place, Types, Unit, reached,
    refuse_unwritten_types, unit,
};

/// The version of protoc's own Python that the message types are generated for.
const PROTOBUF: &str = ">=7.35.1,<8";

/// The project of the application `seed`, every component declared in `files`, whose
/// program version is `program_version`: the files listed in the module's doc, their paths
/// relative to its root. `config` is its `angzarr.yaml` where it has one, which is the
/// author's: one with lints is refused ([`crate::lint_app`]), as a new one is that `seed`
/// makes wrong.
pub fn python_app(
    descriptor_set: &[u8],
    files: &[&str],
    seed: &AppSeed,
    program_version: &str,
    config: Option<&str>,
) -> Result<Vec<ScaffoldFile>, CodegenError> {
    let said = [
        "{about}",
        "{try}",
        "{own}",
        "{data_said}",
        "{data_env}",
        "{written}",
    ];
    let nothing = said.map(|what| (what, ""));
    let of = (descriptor_set, files);
    project(of, seed, (program_version, config), &nothing)
}

/// What [`python_app`] answers, its author's files saying `said` of it, each by its place
/// in them.
pub(super) fn project(
    (descriptor_set, files): (&[u8], &[&str]),
    seed: &AppSeed,
    (program_version, config): (&str, Option<&str>),
    said: &[(&str, &str)],
) -> Result<Vec<ScaffoldFile>, CodegenError> {
    let app = App::of(descriptor_set, files, (&seed.name, &again(seed, files)))?;
    let components: Vec<&Component> = app.units.iter().map(|unit| &unit.component).collect();
    let all = model::components(descriptor_set, files)?;
    let fresh = python_config(&components, seed, &app.package);
    linted(config.unwrap_or(&fresh), &all).map_err(|error| unlisted(error, &app.package))?;
    let mut out = vec![ScaffoldFile::new(
        String::new(),
        crate::HOST_CONFIG.to_string(),
        fresh,
        Owner::User,
    )];
    out.extend(app.files(seed, sets_alarms(&components), said));
    for unit in &app.units {
        out.extend(app.part(unit));
        let descriptor = descriptor_py(program_version, descriptor_set, files, unit)?;
        out.push(app.generated(&unit.place.module("_descriptor").join("/"), descriptor));
    }
    out.push(app.generated(
        "_version",
        format!(
            "{GENERATED}\"\"\"The version that the application's components report.\"\"\"\n\n\
             __version__ = {program_version:?}\n"
        ),
    ));
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(crate::headed_files(out))
}

/// `error`, of an application of `package`: where its `angzarr.yaml` lacks components, the
/// lines to add.
fn unlisted(error: AppError, package: &str) -> CodegenError {
    let lines: String = match &error {
        AppError::Refused { first, more } => (std::iter::once(first).chain(more))
            .filter_map(|lint| match lint {
                AppLint::Unlisted { component, .. } => Some(component),
                _ => None,
            })
            .map(|name| format!("\n  {}", python_launch_line(package, name)))
            .collect(),
        _ => String::new(),
    };
    match lines.is_empty() {
        true => error.into(),
        false => UseError::PythonUnlisted { lines }.into(),
    }
}

/// The protos whose message types the project of the application of `files` holds, as
/// [`super::python_protos`] has them of one component's.
pub fn python_app_protos(
    descriptor_set: &[u8],
    files: &[&str],
) -> Result<Vec<String>, CodegenError> {
    let app = App::of(descriptor_set, files, ("application", ""))?;
    Ok(proto_paths(&app.units))
}

/// Where protoc's modules go in the project of the application `name`, relative to its root.
pub fn python_app_modules(name: &str) -> String {
    format!("src/{}/{GEN}/{PB}", package(name))
}

/// The package of the application `name`: its letters and digits in lower case, every other
/// run of characters one `_`. What a module of Python's or of a library that the project
/// has is called already, and what no module can be, has `app` beside it: `calendar_app`.
pub(super) fn package(name: &str) -> String {
    let mut package = String::new();
    for c in name.chars() {
        if c.is_ascii_alphanumeric() {
            package.push(c.to_ascii_lowercase());
        } else if !package.is_empty() && !package.ends_with('_') {
            package.push('_');
        }
    }
    let package = package.trim_end_matches('_');
    match package.chars().next() {
        None => "app".to_string(),
        Some('0'..='9') => format!("app_{package}"),
        Some(_) if names::is_a_word(package) || TAKEN.contains(&package) => {
            format!("{package}_app")
        }
        Some(_) => package.to_string(),
    }
}

/// The modules that are there without the project: Python's own, by
/// `sys.stdlib_module_names` of 3.11 to 3.15, and those of the libraries that it has.
const TAKEN: &[&str] = &[
    "abc",
    "aifc",
    "angzarr",
    "annotationlib",
    "antigravity",
    "argparse",
    "array",
    "ast",
    "asynchat",
    "asyncio",
    "asyncore",
    "atexit",
    "audioop",
    "base64",
    "bdb",
    "binascii",
    "bisect",
    "builtins",
    "bz2",
    "calendar",
    "cgi",
    "cgitb",
    "chunk",
    "cmath",
    "cmd",
    "code",
    "codecs",
    "codeop",
    "collections",
    "colorsys",
    "compileall",
    "compression",
    "concurrent",
    "configparser",
    "contextlib",
    "contextvars",
    "copy",
    "copyreg",
    "crypt",
    "cryptography",
    "csv",
    "ctypes",
    "curses",
    "dataclasses",
    "datetime",
    "dbm",
    "decimal",
    "difflib",
    "dis",
    "distutils",
    "doctest",
    "email",
    "encodings",
    "ensurepip",
    "enum",
    "errno",
    "faulthandler",
    "fcntl",
    "filecmp",
    "fileinput",
    "fluent",
    "fnmatch",
    "fractions",
    "ftplib",
    "functools",
    "gc",
    "genericpath",
    "getopt",
    "getpass",
    "gettext",
    "glob",
    "google",
    "graphlib",
    "grp",
    "grpc",
    "grpc_health",
    "gzip",
    "hashlib",
    "heapq",
    "hmac",
    "html",
    "http",
    "idlelib",
    "imaplib",
    "imghdr",
    "imp",
    "importlib",
    "inspect",
    "io",
    "ipaddress",
    "itertools",
    "json",
    "keyword",
    "lib2to3",
    "linecache",
    "locale",
    "logging",
    "lzma",
    "mailbox",
    "mailcap",
    "marshal",
    "math",
    "mimetypes",
    "mmap",
    "modulefinder",
    "msilib",
    "msvcrt",
    "multiprocessing",
    "netrc",
    "nis",
    "nntplib",
    "nt",
    "ntpath",
    "nturl2path",
    "numbers",
    "opcode",
    "operator",
    "optparse",
    "os",
    "ossaudiodev",
    "pathlib",
    "pdb",
    "pickle",
    "pickletools",
    "pip",
    "pipes",
    "pkgutil",
    "platform",
    "plistlib",
    "poplib",
    "posix",
    "posixpath",
    "pprint",
    "profile",
    "profiling",
    "pstats",
    "pty",
    "pwd",
    "py_compile",
    "pyclbr",
    "pydoc",
    "pydoc_data",
    "pyexpat",
    "pytest",
    "queue",
    "quopri",
    "random",
    "re",
    "readline",
    "reprlib",
    "resource",
    "rlcompleter",
    "runpy",
    "sched",
    "secrets",
    "select",
    "selectors",
    "shelve",
    "shlex",
    "shutil",
    "signal",
    "site",
    "smtpd",
    "smtplib",
    "sndhdr",
    "socket",
    "socketserver",
    "spwd",
    "sqlite3",
    "sre_compile",
    "sre_constants",
    "sre_parse",
    "ssl",
    "stat",
    "statistics",
    "string",
    "stringprep",
    "struct",
    "subprocess",
    "sunau",
    "symtable",
    "sys",
    "sysconfig",
    "syslog",
    "tabnanny",
    "tarfile",
    "telnetlib",
    "tempfile",
    "termios",
    "tests",
    "textwrap",
    "this",
    "threading",
    "time",
    "timeit",
    "tkinter",
    "token",
    "tokenize",
    "tomllib",
    "trace",
    "traceback",
    "tracemalloc",
    "tty",
    "turtle",
    "turtledemo",
    "types",
    "typing",
    "unicodedata",
    "unittest",
    "urllib",
    "uu",
    "uuid",
    "venv",
    "warnings",
    "wave",
    "weakref",
    "webbrowser",
    "winreg",
    "winsound",
    "wsgiref",
    "xdrlib",
    "xml",
    "xmlrpc",
    "zipapp",
    "zipfile",
    "zipimport",
    "zlib",
    "zoneinfo",
];

/// An application, as its project is written.
struct App {
    /// Its package, and the name that the manifest has, a `-` for each `_`.
    package: String,
    /// The command that writes it again, with what its author adds to his own.
    again: String,
    units: Vec<Unit>,
    types: Rc<Types>,
    messages: Vec<MessageDescriptor>,
    enums: Vec<EnumDescriptor>,
}

impl App {
    /// The application `name` of every component declared in `files`, which the command
    /// `again` writes again. Refused: what
    /// [`super::scaffold_python`] refuses of one of them, an ingester, and two of one name.
    fn of(
        descriptor_set: &[u8],
        files: &[&str],
        (name, again): (&str, &str),
    ) -> Result<App, CodegenError> {
        let pool = model::pool_components(descriptor_set)?;
        let all = model::components(descriptor_set, files)?;
        if let Some(ingester) = all.iter().find(|c| c.kind == ComponentKind::Ingester) {
            let component = ingester.marker.full_name().to_string();
            return Err(UseError::PythonIngester { component }.into());
        }
        let connected = application(&all).len();
        if connected == 0 {
            return Err(UseError::PythonNoComponent.into());
        }
        let package = package(name);
        let written = |types: &Rc<Types>| {
            // Each list of its own, as a component is no copy.
            let all = model::components(descriptor_set, files)?.into_iter();
            all.map(|component| part(component, &pool, (Rc::clone(types), &package, again)))
                .collect::<Result<Vec<Unit>, CodegenError>>()
        };
        let inputs = all.iter().flat_map(|c| &c.inputs).cloned().collect();
        let mut types = Types {
            inputs,
            shared: BTreeSet::new(),
        };
        let (messages, enums) = declared(&written(&Rc::new(Types::default()))?);
        types.shared = shared(&messages, &enums);
        let types = Rc::new(types);
        let units = written(&types)?;
        refuse_unwritten_types(&units)?;
        names::refuse(&units)?;
        names::refuse_parts(&units)?;
        names::refuse_declared(&types, &messages, &enums)?;
        Ok(App {
            package,
            again: again.to_string(),
            units,
            types,
            messages,
            enums,
        })
    }

    /// The author's file at `path`.
    fn users(&self, path: &str, source: String) -> ScaffoldFile {
        ScaffoldFile::new(String::new(), path.to_string(), source, Owner::User)
    }

    /// The generated module `path`, below `_gen`.
    fn generated(&self, path: &str, source: String) -> ScaffoldFile {
        let path = format!("src/{}/{GEN}/{path}.py", self.package);
        ScaffoldFile::new(String::new(), path, source, Owner::Generated)
    }

    /// The files of no one component of the application `seed`, its policies setting alarms
    /// or not, with what is `said` of it.
    fn files(&self, seed: &AppSeed, alarms: bool, said: &[(&str, &str)]) -> Vec<ScaffoldFile> {
        let package = &self.package;
        let source = |name: &str| format!("src/{package}/{name}.py");
        let marker = || GENERATED.to_string();
        let mut out = vec![
            self.users("pyproject.toml", self.pyproject()),
            self.users("README.md", self.about(&self.readme(seed, alarms), said)),
            self.users(".gitignore", self.about(GITIGNORE, said)),
            self.users("tests/conftest.py", self.about(CONFTEST, said)),
            self.users("tests/test_app.py", self.filled(TEST_APP)),
            self.users(&source("__init__"), String::new()),
            self.users(&source("__main__"), self.main()),
            self.users(&source("pod"), self.filled(POD)),
            self.generated("__init__", marker()),
            self.generated("_main", self.serving()),
            self.generated("_log", format!("{GENERATED}{LOG}")),
            self.generated("_client", format!("{GENERATED}{CLIENT}")),
            self.generated(
                "_messages",
                messages_py(&self.types, &self.messages, &self.enums),
            ),
            ScaffoldFile::new(
                String::new(),
                "buf.gen.yaml".to_string(),
                self.filled(&format!("{GENERATED}{BUF_GEN}")),
                Owner::Generated,
            ),
        ];
        // protoc's message types, written after these: each module and its stub.
        for proto in proto_paths(&self.units) {
            let module = file_module(&proto).join("/");
            out.extend(["py", "pyi"].map(|ext| {
                let path = format!("src/{package}/{GEN}/{PB}/{module}.{ext}");
                ScaffoldFile::new(String::new(), path, String::new(), Owner::External)
            }));
        }
        out
    }

    /// The modules of `unit`: its author's, and its own under `_gen`.
    fn part(&self, unit: &Unit) -> Vec<ScaffoldFile> {
        let marker = unit.component.marker.full_name().to_string();
        let module = |name: &str| unit.place.module(name).join("/");
        let logic = format!("src/{}/{}.py", self.package, unit.place.logic);
        let mut out = vec![
            ScaffoldFile::new(marker, logic, implementation(unit), Owner::User),
            self.generated(&module("__init__"), GENERATED.to_string()),
            self.generated(&module("domain"), imported_py(unit, ".._messages")),
            self.generated(&module("logic"), interface(unit)),
            self.generated(&module("dispatch"), dispatch(unit)),
        ];
        if unit.kind() == ComponentKind::Aggregate {
            out.push(self.generated(&module("client"), client_py(unit)));
        }
        out
    }

    /// `text` with what it has of this application: `{package}`, `{name}`, its
    /// `{PACKAGE}` in capitals.
    fn filled(&self, text: &str) -> String {
        fill(text, &self.package)
    }

    /// `text` with what is `said` of this application.
    fn about(&self, text: &str, said: &[(&str, &str)]) -> String {
        let with = |text: String, (place, what): &(&str, &str)| text.replace(place, what);
        self.filled(&said.iter().fold(text.to_string(), with))
    }

    fn pyproject(&self) -> String {
        let text = self.filled(PYPROJECT);
        text.replace("{git}", CLIENT_PYTHON_GIT)
            .replace("{rev}", CLIENT_PYTHON_REV)
            .replace("{protobuf}", PROTOBUF)
    }

    fn readme(&self, seed: &AppSeed, alarms: bool) -> String {
        let protos = match seed.includes.first() {
            Some(first) => first.as_str(),
            None => PROTO_DIR,
        };
        let parts = self.units.iter().map(|unit| {
            let Unit { name, place, .. } = unit;
            let kind = word(unit.kind());
            format!(
                "| `{name}` | {kind} | `src/{}/{}.py` |\n",
                self.package, place.logic
            )
        });
        let scheduler = if alarms { SCHEDULER_INSIDE } else { "" };
        self.filled(README)
            .replace("{protos}", protos)
            .replace("{again}", &self.again)
            .replace("{parts}", &parts.collect::<String>())
            .replace("{scheduler}", scheduler)
    }

    /// `__main__.py`: what each component is made with.
    fn main(&self) -> String {
        let mut units: Vec<&Unit> = self.units.iter().collect();
        units.sort_by(|a, b| a.place.logic.cmp(&b.place.logic));
        let imports = units.iter();
        let imports: String = imports
            .map(|u| format!("from .{} import {}\n", u.place.logic, default_class(u)))
            .collect();
        let parts: String = (self.units.iter())
            .map(|u| format!("    {}={},\n", u.place.logic, default_class(u)))
            .collect();
        (self.filled(MAIN))
            .replace("{imports}", &imports)
            .replace("{parts}", &parts)
    }

    /// `_gen/_main.py`: what serves the one component that the command line names.
    fn serving(&self) -> String {
        let (mut logics, mut fields, mut parts) = (String::new(), String::new(), String::new());
        for unit in &self.units {
            let (home, logic, name) = (&unit.place.logic, logic_name(unit), &unit.name);
            let (add, stem) = (add(unit.kind()), snake(&unit.component.name));
            let kind = match word(unit.kind()) {
                aggregate @ "aggregate" => format!("an {aggregate}"),
                other => format!("a {other}"),
            };
            logics.push_str(&format!(
                "    from .{home}.logic import {logic} as _{home}\n"
            ));
            fields.push_str(&format!(
                "    {home}: _Callable[[], _{home}]\n    \"\"\"``{name}``, {kind}.\"\"\"\n"
            ));
            let renamed = if named(unit.kind()) { "True" } else { "False" };
            parts.push_str(&format!(
                "    {name:?}: (\"{home}\", \"{add}\", \"new_{stem}_dispatch\", {renamed}),\n"
            ));
        }
        (self.filled(&format!("{GENERATED}{SERVING}")))
            .replace("{logics}", &logics)
            .replace("{fields}", &fields)
            .replace("{parts}", &parts)
    }
}

/// The command that writes the application `seed` of the protos `files` again. Protos below
/// its own folder it finds without a word; those elsewhere are named.
fn again(seed: &AppSeed, files: &[&str]) -> String {
    let mut line = "angzarr scaffold app --lang python --missing".to_string();
    if seed.includes.iter().all(|dir| dir == PROTO_DIR) {
        return line;
    }
    for word in seed
        .includes
        .iter()
        .flat_map(|dir| ["-I", dir])
        .chain(files.iter().copied())
    {
        line = line + " " + word;
    }
    line
}

/// The word for a component of `kind`.
fn word(kind: ComponentKind) -> &'static str {
    add(kind).trim_start_matches("add_")
}

/// `text` for the application of `package`.
pub(super) fn fill(text: &str, package: &str) -> String {
    text.replace("{package}", package)
        .replace("{name}", &package.replace('_', "-"))
        .replace("{PACKAGE}", &package.to_uppercase())
}

/// `component` as a part of the application of `package`.
fn part(
    component: Component,
    pool: &[Component],
    (types, package, again): (Rc<Types>, &str, &str),
) -> Result<Unit, CodegenError> {
    let module = names::part_module(&component);
    let place = Place {
        package: format!("{package}.{GEN}"),
        home: Some(module.clone()),
        logic: module,
        again: again.to_string(),
    };
    let served = super::served(&component, &component.aggregate);
    unit(component, pool, (types, place, served))
}

/// Every type that `units` reach, each once.
fn declared(units: &[Unit]) -> (Vec<MessageDescriptor>, Vec<EnumDescriptor>) {
    let (mut messages, mut enums) = (Vec::new(), Vec::new());
    for unit in units {
        let (its, of) = reached(unit);
        for message in its {
            if !names::has(&messages, &message) {
                messages.push(message);
            }
        }
        for e in of {
            if enums
                .iter()
                .all(|known: &EnumDescriptor| known.full_name() != e.full_name())
            {
                enums.push(e);
            }
        }
    }
    (messages, enums)
}

/// The names of classes that two of `messages` and `enums` have.
fn shared(messages: &[MessageDescriptor], enums: &[EnumDescriptor]) -> BTreeSet<String> {
    let mut known = BTreeSet::new();
    let messages = messages.iter().map(class);
    let names = messages.chain(enums.iter().map(enum_class));
    names.filter(|name| !known.insert(name.clone())).collect()
}

const BUF_GEN: &str = include_str!("app/buf.gen.yaml");
const CONFTEST: &str = include_str!("app/conftest.py");
const GITIGNORE: &str = include_str!("app/gitignore");
const MAIN: &str = include_str!("app/main.py");
const POD: &str = include_str!("app/pod.py");
const PYPROJECT: &str = include_str!("app/pyproject.toml");
const README: &str = include_str!("app/README.md");
const SERVING: &str = include_str!("app/serving.py");
const TEST_APP: &str = include_str!("app/test_app.py");

/// What the README says of the scheduler, in an application that sets alarms.
const SCHEDULER_INSIDE: &str = "\n`agg-scheduler` in `angzarr.yaml` is the clock that lets \
     the alarms go off. It is\ninside `angzarr-app`, so nothing launches it.\n";
