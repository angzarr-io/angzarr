//! The version that a component in Python reports: the one of its project.

use std::path::Path;
use std::process::Command;

use angzarr_codegen::{AppSeed, PythonApp, RetrySeed, ScaffoldFile, python_app, scaffold_python};
use test_dir::TestDir;

use crate::common::descriptors;
use crate::python_names::write;

const PARCEL: &[&str] = &["parcel/v1/parcel.proto"];

/// The application `post` of the parcel's protos.
fn whole() -> Vec<ScaffoldFile> {
    let seed = AppSeed {
        name: "post".to_string(),
        includes: Vec::new(),
        languages: Vec::new(),
        expose: Vec::new(),
        retry: RetrySeed::default(),
        in_memory: false,
        angzarr_build: None,
        domain: None,
    };
    python_app(&descriptors(PARCEL), PARCEL, &seed, None).unwrap()
}

/// The project of the parcel alone.
fn part() -> Vec<ScaffoldFile> {
    let app = PythonApp {
        aggregate: "parcel".to_string(),
    };
    scaffold_python(&descriptors(PARCEL), PARCEL, &app).unwrap()
}

/// Loads the description `sys.argv[1]` with a stand-in for the library, and says the version
/// that is in it and the one that the host is given.
const ASK: &str = "\
import importlib, sys, types
for name in ('angzarr', 'angzarr.proto', 'angzarr.proto.io', 'angzarr.proto.io.angzarr',
             'angzarr.proto.io.angzarr.v1', 'angzarr.proto.io.angzarr.v1.types_pb2'):
    sys.modules[name] = types.ModuleType(name)
class Described:
    FromString = staticmethod(lambda data: Described())
sys.modules['angzarr.proto.io.angzarr.v1'].types_pb2 = types.SimpleNamespace(
    ComponentDescriptor=Described)
package, _, _ = sys.argv[1].partition('.')
version = importlib.import_module(package + '._gen._version').__version__
described = importlib.import_module(sys.argv[1]).DESCRIPTOR
print(version, described.program_version)
";

/// What [`ASK`] says of `module`, with the folders `path` to import from; or the last line
/// of its error.
fn asked(module: &str, path: &[&Path]) -> String {
    let path = std::env::join_paths(path).unwrap();
    let mut python = Command::new("python3");
    let python = python
        .args(["-B", "-c", ASK, module])
        .env("PYTHONPATH", path);
    let said = python.output().unwrap();
    let text = match said.status.success() {
        true => said.stdout,
        false => said.stderr,
    };
    let text = String::from_utf8(text).unwrap();
    text.trim().lines().last().unwrap_or_default().to_string()
}

/// `name` installed in `site` at `version`, its package `package`.
fn installed(site: &Path, (name, package, version): (&str, &str, &str)) {
    let info = site.join(format!("{}-{version}.dist-info", name.replace('-', "_")));
    crate::common::create_dir_all(&info).unwrap();
    let metadata = format!("Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n");
    crate::common::write(info.join("METADATA"), metadata).unwrap();
    crate::common::write(info.join("RECORD"), format!("{package}/__init__.py,,\n")).unwrap();
}

/// `pyproject.toml` below `root`, `from` in it replaced by `to`.
fn changed(root: &Path, from: &str, to: &str) {
    let path = root.join("pyproject.toml");
    let text = crate::common::read_to_string(&path).unwrap();
    assert!(text.contains(from), "{text}");
    crate::common::write(&path, text.replacen(from, to, 1)).unwrap();
}

/// Why: a snapshot is used at the version that made it. The version was a constant of the
/// generator's, so a rule was mended, the project's version raised, and the state that the
/// old rule had made went on: a wrong event was recorded. What is installed may still say
/// the old version, until the project is installed again.
#[test]
fn a_component_reports_the_version_of_its_project() {
    for (project, package, module) in [
        (whole(), "post", "post._gen.parcel._descriptor"),
        (part(), "angzarr_parcel", "angzarr_parcel._gen._descriptor"),
    ] {
        let root = TestDir::new("angzarr-codegen-python-version");
        write(&root, &project);
        let (src, site) = (root.join("src"), root.join("site"));
        let name = package.replace('_', "-");
        installed(&site, (&name, package, "0.1.0"));
        changed(&root, "version = \"0.1.0\"", "version = \"0.2.0\"");
        assert_eq!(asked(module, &[&src, &site]), "0.2.0 0.2.0");

        // A version that the build works out is known where the project is installed.
        changed(&root, "version = \"0.2.0\"", "dynamic = [\"version\"]");
        installed(&site, (&name, package, "0.3.0"));
        std::fs::remove_dir_all(site.join(format!("{}-0.1.0.dist-info", package))).unwrap();
        assert_eq!(asked(module, &[&src, &site]), "0.3.0 0.3.0");
    }
}

/// Why: in an image the package is installed and its `pyproject.toml` is not there, or the
/// one that is beside it is somebody else's. Without either there is no version, and one
/// that is made up is the fault above again.
#[test]
fn an_installed_component_reports_the_version_it_was_installed_at() {
    let root = TestDir::new("angzarr-codegen-python-installed");
    write(&root.join("made"), &whole());
    let site = root.join("theirs/vendor");
    crate::common::create_dir_all(&site).unwrap();
    std::fs::rename(root.join("made/src/post"), site.join("post")).unwrap();
    let theirs = "[project]\nname = \"theirs\"\nversion = \"9.9.9\"\n";
    crate::common::write(root.join("theirs/pyproject.toml"), theirs).unwrap();
    let module = "post._gen.parcel._descriptor";
    let none = asked(module, &[&site]);
    assert!(none.contains("post has no version"), "{none}");
    installed(&site, ("the-post", "post", "1.4.0"));
    assert_eq!(asked(module, &[&site]), "1.4.0 1.4.0");
}

/// Why: a package may lie beside its `pyproject.toml`, without a folder `src`. What is
/// installed may be older there too, or not be there at all.
#[test]
fn a_package_beside_its_pyproject_reports_the_version_in_it() {
    let root = TestDir::new("angzarr-codegen-python-flat");
    write(&root, &whole());
    std::fs::rename(root.join("src/post"), root.join("post")).unwrap();
    let module = "post._gen.parcel._descriptor";
    assert_eq!(asked(module, &[&root]), "0.1.0 0.1.0");
}

/// Why: a `pyproject.toml` may be there for its tools alone. The component ended in
/// `KeyError: 'project'`, which says nothing of what to write.
#[test]
fn a_project_that_says_no_version_is_told_where_to_write_it() {
    for (from, to) in [("[project]", "[tool.other]"), ("version = \"0.1.0\"", "")] {
        let root = TestDir::new("angzarr-codegen-python-unversioned");
        write(&root, &whole());
        changed(&root, from, to);
        let said = asked("post._gen.parcel._descriptor", &[&root.join("src")]);
        let sentence = "RuntimeError: post has no version: give it one under [project] in its \
                        pyproject.toml, or install it";
        assert_eq!(said, sentence);
    }
}
