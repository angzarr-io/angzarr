//! The project's harness files: `_descriptor.py`, `main.py`,
//! `pyproject.toml` and `buf.gen.yaml`, and the rerooting of the generated
//! pb2 modules' imports.

use prost_reflect::FileDescriptor;

use crate::common::snake;
use crate::error::CodegenError;
use crate::model::ComponentKind;

use super::dispatch::named;
use super::layout::{head, wrap};
use super::logic::{default_class, logic_name};
use super::names::{argument, by_call, import_as, import_of, relative};
use super::{
    CLIENT_PYTHON_GIT, CLIENT_PYTHON_REV, FRAMEWORK_PACKAGES, GENERATED, ProtoInput, PythonApp,
    Unit, capital, dispatch_module, is_foreign, roots,
};

/// `_descriptor.py`: the unit's generated `ComponentDescriptor`, named by
/// its name in an application, `app.program_version` its program version, as
/// the bytes its child answers `Describe` with, unchanged.
pub(super) fn descriptor_py(
    program_version: &str,
    descriptor_set: &[u8],
    files: &[&str],
    unit: &Unit,
) -> Result<String, CodegenError> {
    let marker = unit.component.marker.full_name();
    let encoded = crate::descriptor::descriptors(descriptor_set, files, program_version)?
        .into_iter()
        .find(|d| d.component == marker)
        .map(|d| d.encoded)
        .unwrap_or_default();
    let hex: String = encoded.iter().map(|b| format!("{b:02x}")).collect();
    let lines: String = hex
        .as_bytes()
        .chunks(64)
        .map(|chunk| format!("        \"{}\"\n", String::from_utf8_lossy(chunk)))
        .collect();
    Ok(format!(
        "{GENERATED}\"\"\"{}'s ComponentDescriptor, generated from its protos.\n\n\
         Its program_version is ``_version``'s. The child answers ``Describe`` with it,\n\
         unchanged (decision 14.42).\n\
         \"\"\"\n\n\
         from __future__ import annotations\n\n\
         from angzarr.proto.io.angzarr.v1 import types_pb2 as _t\n\n\
         DESCRIPTOR = _t.ComponentDescriptor.FromString(\n    bytes.fromhex(\n{lines}    )\n)\n",
        capital(&unit.served),
    ))
}

/// `ComponentHost`'s registration of a kind: `add_<kind>`.
pub(super) fn add(kind: ComponentKind) -> &'static str {
    match kind {
        ComponentKind::Aggregate => "add_aggregate",
        ComponentKind::Projector => "add_projector",
        ComponentKind::Policy => "add_policy",
        ComponentKind::Reactor => "add_reactor",
        ComponentKind::Ingester => unreachable!("no project has an ingester"),
    }
}

/// The logic parameter of `_gen/main.py`'s functions for `logic`, an
/// interface's name: `player: Player`.
fn logic_param(logic: &str) -> String {
    format!("{}: {logic}", argument(logic))
}

/// Each distinct logic interface of `units`, in order.
fn logics(units: &[Unit]) -> Vec<String> {
    let mut logics: Vec<String> = Vec::new();
    for unit in units {
        let logic = logic_name(unit);
        if !logics.contains(&logic) {
            logics.push(logic);
        }
    }
    logics
}

/// `_named`, which a child that may be served under another name has.
const NAMED: &str = "\n\n\
def _named(name: str):\n    \
    \"\"\"The component's description, under ``name``.\"\"\"\n    \
    descriptor = type(DESCRIPTOR)()\n    \
    descriptor.CopyFrom(DESCRIPTOR)\n    \
    descriptor.name = name\n    \
    return descriptor\n";

/// `_gen/main.py`: the component's host, each unit's generated dispatch
/// registered over the logic it is handed, and what serves it: `run`, as the child of
/// an application, and `run_in_pod`, beside a coordinator. It
/// imports nothing of the user's: the user's `__main__.py` builds the logic
/// and hands it over.
pub(super) fn main_py(app: &PythonApp, served: &str, units: &[Unit]) -> String {
    let script = app.script();
    let mut imports = Vec::new();
    let mut stdlib = "";
    let mut chain = String::from("ComponentHost(program_version=__version__)");
    for unit in units {
        let component = &unit.component;
        let stem = snake(&component.name);
        let logic = argument(&logic_name(unit));
        let module = dispatch_module(unit);
        let line = import_of(&[], &module, &format!("new_{stem}_dispatch"));
        if by_call(&[], &module).is_some() {
            stdlib = "import importlib\n\n";
        }
        imports.push(line);
        let given = match named(component.kind) {
            true => format!("{logic}, name), _named(name)"),
            false => format!("{logic}), DESCRIPTOR"),
        };
        chain = format!(
            "{chain}.{}(\n        new_{stem}_dispatch({given}\n    )",
            add(component.kind)
        );
    }
    let logics = logics(units);
    imports.push("from ._descriptor import DESCRIPTOR\n".to_string());
    imports.push("from ._log import configure_logging\n".to_string());
    imports.push("from ._version import __version__\n".to_string());
    imports.push(format!("from .logic import {}\n", logics.join(", ")));
    // Each that is no statement of its own comes after those that are.
    imports.sort_by_key(|line| (!line.starts_with("from "), line.clone()));
    let mut params: Vec<String> = vec!["*".to_string()];
    params.extend(logics.iter().map(|l| logic_param(l)));
    let mut args: Vec<String> = logics.iter().map(|l| argument(l)).collect();
    let naming = units.iter().any(|unit| named(unit.component.kind));
    if naming {
        params.push("name: str = DESCRIPTOR.name".to_string());
        args.push("name".to_string());
    }
    let args: Vec<String> = args.iter().map(|arg| format!("{arg}={arg}")).collect();
    let logged = if naming { "name" } else { "DESCRIPTOR.name" };
    let naming = if naming { NAMED } else { "" };
    let names: Vec<&str> = units.iter().map(|u| u.component.name.as_str()).collect();
    let args = args.join(", ");
    format!(
        "{GENERATED}\"\"\"{script}: {served}, served to its application or in a pod.\n\n\
         An application launches it (``uv run --locked {script}``) on the Unix\n\
         socket ``ANGZARR_SOCKET`` names, checks its health until it is serving,\n\
         and calls its component's own service over gRPC. In a pod the coordinator\n\
         beside it does, on the same socket. The logic is the user's, handed over\n\
         by ``__main__.py`` or ``pod.py``.\n\"\"\"\n\n\
         from __future__ import annotations\n\n\
         {stdlib}from angzarr import ComponentHost\n\
         from angzarr.child import resolve_socket_path, run_child\n\n\
         {}{naming}\n\n\
         {}\n    \"\"\"The {} over the logic given, on a host that\n    \
         reports ``_version`` as its program_version.\"\"\"\n    return {chain}\n\n\n\
         {}\n    \"\"\"Serves the logic as the child of an application, until that is gone or\n    \
         ends it.\"\"\"\n    \
         configure_logging({logged})\n    run_child(host({args}))\n\n\n\
         {}\n    \"\"\"Serves the logic in a pod, until the signal that ends it.\"\"\"\n    \
         configure_logging({logged})\n    host({args}).run(f\"unix:{{resolve_socket_path()}}\")\n",
        imports.concat(),
        head(0, "def host", &params, "ComponentHost", ""),
        names.join(", "),
        head(0, "def run", &params, "None", ""),
        head(0, "def run_in_pod", &params, "None", ""),
    )
}

/// How a project is started: as the child of an application, which ends with it, or in a
/// pod, whose input nobody holds open, until its signal.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Start {
    Child,
    Pod,
}

/// `__main__.py` or `pod.py`, the user's composition roots, written once: each builds the
/// logic (its dependencies its constructor's arguments) and runs it; the project's scripts
/// start here.
pub(super) fn started(app: &PythonApp, served: &str, units: &[Unit], start: Start) -> String {
    let (script, how, run) = match start {
        Start::Child => (
            app.script(),
            "as the child process of its application",
            "run",
        ),
        Start::Pod => (
            pod_script(app),
            "in a pod, beside its coordinator, as ``__main__.py`` serves it to an \
             application",
            "run_in_pod",
        ),
    };
    let impls: Vec<String> = units
        .iter()
        .map(|u| format!("{}={}()", argument(&logic_name(u)), default_class(u)))
        .collect();
    let imports: String = units
        .iter()
        .map(|u| {
            let module = u.component.default_module();
            format!("from .{module} import {}\n", default_class(u))
        })
        .collect();
    let doc = wrap(&format!(
        "\"\"\"{script}: {served} {how}. Written once by \
         ``angzarr scaffold python`` and yours from then on: build the logic here, its \
         dependencies its constructor's arguments, and hand it to ``{run}``.",
    ));
    format!(
        "{doc}\n\"\"\"\n\n\
         from __future__ import annotations\n\n\
         from ._gen.main import {run}\n\
         {imports}\n\n\
         def main() -> None:\n    {run}({})\n\n\n\
         if __name__ == \"__main__\":\n    main()\n",
        impls.join(", "),
    )
}

/// The script that starts a project in a pod.
fn pod_script(app: &PythonApp) -> String {
    format!("{}-pod", app.script())
}

pub(super) fn pyproject(app: &PythonApp, served: &str, units: &[Unit]) -> String {
    let markers: Vec<&str> = units
        .iter()
        .map(|u| u.component.marker.full_name())
        .collect();
    format!(
        "# {Served} ({markers}), a process\n\
         # of its own that angzarr calls. Written once by `angzarr scaffold python` and\n\
         # yours from then on.\n\n\
         [project]\n\
         name = \"{script}\"\n\
         version = \"0.1.0\"\n\
         description = \"{Served}, served to angzarr\"\n\
         requires-python = \">=3.11\"\n\
         dependencies = [\"angzarr\", \"protobuf>=7.35.1,<8\"]\n\n\
         [project.scripts]\n\
         {script} = \"{package}.__main__:main\"\n\
         {pod_script} = \"{package}.pod:main\"\n\n\
         [dependency-groups]\n\
         dev = [\"pytest>=8,<9.2\", \"pytest-timeout>=2.3\"]\n\n\
         [tool.uv.sources]\n\
         # The angzarr Python package at the commit this angzarr CLI was built against.\n\
         angzarr = {{ git = \"{CLIENT_PYTHON_GIT}\", rev = \"{CLIENT_PYTHON_REV}\" }}\n\n\
         [build-system]\n\
         requires = [\"hatchling\"]\n\
         build-backend = \"hatchling.build\"\n\n\
         [tool.hatch.build.targets.wheel]\n\
         packages = [\"src/{package}\"]\n\n\
         [tool.pytest.ini_options]\n\
         pythonpath = [\"src\"]\n\
         testpaths = [\"tests\"]\n",
        Served = capital(served),
        markers = markers.join(", "),
        script = app.script(),
        pod_script = pod_script(app),
        package = app.package(),
    )
}

/// Every proto file declaring a unit's root, and every file those import
/// (a pb2 module imports each of its file's imports, used or not; a field's
/// type is always among them), angzarr's own and google's excepted.
pub(super) fn proto_files(units: &[Unit]) -> Vec<FileDescriptor> {
    let mut files: Vec<FileDescriptor> = Vec::new();
    let mut reached: Vec<_> = units
        .iter()
        .flat_map(roots)
        .map(|m| m.parent_file())
        .collect();
    while let Some(file) = reached.pop() {
        let known = files.iter().any(|known| known.name() == file.name());
        if !known && !is_foreign(file.package_name()) {
            reached.extend(file.dependencies());
            files.push(file);
        }
    }
    files.sort_by(|a, b| a.name().cmp(b.name()));
    files
}

/// The names of [`proto_files`], sorted.
pub(super) fn proto_paths(units: &[Unit]) -> Vec<String> {
    let files = proto_files(units);
    files.iter().map(|file| file.name().to_string()).collect()
}

pub(super) fn buf_gen(app: &PythonApp, served: &str, units: &[Unit]) -> String {
    let package = app.package();
    let inputs = match &app.protos {
        ProtoInput::Git { url, rev } => {
            let paths: String = (proto_paths(units).iter())
                .map(|p| format!("      - {p}\n"))
                .collect();
            format!(
                "inputs:\n  - git_repo: {url}\n    ref: {rev}\n    subdir: proto\n    paths:\n{paths}"
            )
        }
        ProtoInput::Includes => "\
             # Its input is the protos that `angzarr scaffold python` read, which hands\n\
             # them to buf: run that again after a change of them.\n"
            .to_string(),
    };
    format!(
        "{GENERATED}#\n\
         # {}'s message types (pb2 and pyi) into\n\
         # src/{package}/_gen: its protos and the ones they import, never\n\
         # angzarr's own (those are angzarr.proto's). The dispatch beside them\n\
         # is the angzarr CLI's, and so is the rerooting of their imports.\n\
         version: v2\n\
         {inputs}\
         plugins:\n\
         \x20 - remote: buf.build/protocolbuffers/python:v35.1\n    out: src/{package}/_gen\n\
         \x20 - remote: buf.build/protocolbuffers/pyi:v35.1\n    out: src/{package}/_gen\n",
        capital(served),
    )
}

/// The import rules for generated message types: angzarr's framework
/// packages from `angzarr.proto`, every other package's from the
/// project's `_gen`, relative: its target opens with `.` (`.shop.v1`), to
/// be taken from the importing module's own package ([`reroot_python`]). The package
/// of the modules in no folder is the empty one.
pub fn python_reroots(packages: &[&str]) -> Vec<(String, String)> {
    let mut rules: Vec<(String, String)> = FRAMEWORK_PACKAGES
        .iter()
        .map(|p| (p.to_string(), format!("angzarr.proto.{p}")))
        .collect();
    for package in packages {
        if !FRAMEWORK_PACKAGES.contains(package) {
            rules.push((package.to_string(), format!(".{package}")));
        }
    }
    rules
}

/// `source`, a generated pb2 or pyi module of the package `module` (dotted,
/// under the project's `_gen`), headed with the generated marker
/// ([`GENERATED`], once) and each import of a module under a rule's package
/// rerooted to the rule's target: `from io.angzarr.v1 import x` and
/// `import io.angzarr.v1.x` alike, absolute; a relative target (`.pkg`)
/// as `from` the importing module's package (`from ..pkg import x`), an
/// `import` of one as the `from` that binds the same name's module; and the call that
/// protoc imports a module by whose path holds a Python keyword.
/// Nothing else changes.
pub fn reroot_python(source: &str, rules: &[(String, String)], module: &str) -> String {
    // The longest package a line names wins: `io.angzarr.v1` is not `io`.
    let mut rules: Vec<&(String, String)> = rules.iter().collect();
    rules.sort_by_key(|(from, _)| std::cmp::Reverse(from.len()));
    let here: Vec<String> = parts(module).collect();
    let mut out = String::with_capacity(source.len() + GENERATED.len());
    if !crate::is_generated(source) {
        out.push_str(GENERATED);
    }
    for line in source.split_inclusive('\n') {
        let rewritten = rules.iter().find_map(|rule| reroot_line(line, rule, &here));
        out.push_str(rewritten.as_deref().unwrap_or(line));
    }
    out
}

/// `line` of a module of the package `here`, rerooted by the rule `(from, to)`; none
/// where it imports nothing of the rule's.
fn reroot_line(line: &str, (from, to): &(String, String), here: &[String]) -> Option<String> {
    if let Some((alias, call)) = line.split_once(" = importlib.import_module('") {
        let (module, _) = call.split_once('\'')?;
        let after = within(module, from)?;
        let Some(package) = to.strip_prefix('.') else {
            return Some(format!(
                "{alias} = importlib.import_module('{to}{after}')\n"
            ));
        };
        let module: Vec<String> = parts(package).chain(parts(after)).collect();
        return Some(import_as(here, &module, alias));
    }
    ["from ", "import "].into_iter().find_map(|keyword| {
        let after = within(line.strip_prefix(keyword)?, from)?;
        Some(match to.strip_prefix('.') {
            None => format!("{keyword}{to}{after}"),
            Some(package) => relative_line(keyword, package, after, here),
        })
    })
}

/// What `module`, a dotted path and what the line has after it, has after `package`; of
/// the empty one, a module of protoc's in no folder.
fn within<'a>(module: &'a str, package: &str) -> Option<&'a str> {
    if package.is_empty() {
        let path = module.split(' ').next()?.trim_end();
        return (path.ends_with("_pb2") && !path.contains('.')).then_some(module);
    }
    (module.strip_prefix(package)).filter(|after| after.starts_with([' ', '.']))
}

/// The parts of a dotted path.
fn parts(path: &str) -> impl Iterator<Item = String> + '_ {
    path.split('.')
        .filter(|p| !p.is_empty())
        .map(str::to_string)
}

/// One import line rerooted under `_gen`, relative to the package `here`:
/// `from <package><after>` (`after` the rest of the dotted path and the
/// line's tail) from `here`; `import <package>.<module><tail>` as `from
/// <its package> import <module><tail>`.
fn relative_line(keyword: &str, package: &str, after: &str, here: &[String]) -> String {
    let (path, tail) = after
        .find(' ')
        .map_or((after.trim_end(), &after[after.trim_end().len()..]), |at| {
            (&after[..at], &after[at..])
        });
    let mut parts: Vec<String> = parts(package).chain(parts(path)).collect();
    if keyword == "from " {
        parts.push(String::new());
        let (clause, _) = relative(here, &parts);
        return format!("from {clause}{tail}");
    }
    let (clause, leaf) = relative(here, &parts);
    format!("from {clause} import {leaf}{tail}")
}
