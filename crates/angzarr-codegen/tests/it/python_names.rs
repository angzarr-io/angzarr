//! Every Python project that the generator writes is code: each of its modules
//! compiles, uses no name that nothing defines and defines none twice, as
//! `tests/python_check/names.py` reads them; and is imported, starts, and converts a
//! value of each of its types to the wire and back, as `tests/python_check/run.py` runs
//! it. Both with what python3 has itself.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Output;

use angzarr_codegen::{
    CodegenError, NameKind, Owner, ProtoInput, PythonApp, ScaffoldFile, UseError, component_names,
    python_protos, python_reroots, reroot_python, scaffold_python,
};
use coded_diagnostic::Diagnostic;
use test_dir::TestDir;

use crate::common::{self, BLACKJACK, descriptors};

/// The answer of `checker` on the modules below `root`.
fn checked(checker: &str, root: &Path) -> Output {
    let checkers = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/python_check");
    let mut run = std::process::Command::new("python3");
    let run = run.arg("-I").arg(checkers.join(checker)).arg(root);
    run.output().expect("python3 on PATH")
}

/// The checker's words on the modules below `root`; none, there is nothing wrong.
fn said(root: &Path) -> Vec<String> {
    told("names.py", root)
}

/// The words of `checker` on the modules below `root`.
fn told(checker: &str, root: &Path) -> Vec<String> {
    let out = checked(checker, root);
    assert!(
        out.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let said = String::from_utf8_lossy(&out.stdout);
    let said: Vec<String> = said
        .lines()
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect();
    assert_eq!(out.status.success(), said.is_empty(), "{said:?}");
    said
}

/// `files`, what the generator writes itself of them, below `root`.
fn write(root: &Path, files: &[ScaffoldFile]) {
    let written = |f: &&ScaffoldFile| matches!(f.owner, Owner::User | Owner::Generated);
    for file in files.iter().filter(written) {
        let path = root.join(&file.path);
        common::create_dir_all(path.parent().unwrap()).unwrap();
        common::write(path, &file.source).unwrap();
    }
}

/// The message types of `files`' project `app`, `project`, below `root`, as protoc writes
/// them and `angzarr scaffold python` reroots them: exactly those that the project says
/// it has.
fn write_message_types(
    root: &Path,
    set: &[u8],
    files: &[&str],
    app: &PythonApp,
    project: &[ScaffoldFile],
) {
    let gen_dir = root.join(format!(
        "src/angzarr_{}/_gen",
        app.aggregate.replace('-', "_")
    ));
    let out = gen_dir.display();
    let protos = python_protos(set, files, app).unwrap();
    let protos: Vec<&str> = protos.iter().map(String::as_str).collect();
    let (py, pyi) = (format!("--python_out={out}"), format!("--pyi_out={out}"));
    common::protoc(&[], &protos, &[&py, &pyi]);
    let external = project.iter().filter(|f| f.owner == Owner::External);
    let external: BTreeSet<_> = external.map(|f| root.join(&f.path)).collect();
    let mut written = BTreeSet::new();
    let mut folders = vec![gen_dir.clone()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            if path.is_dir() {
                folders.push(path);
            } else if name.contains("_pb2.") {
                written.insert(path);
            }
        }
    }
    assert_eq!(
        external, written,
        "what the project says it has, and protoc's"
    );
    let package = |module: &Path| {
        let dir = module.parent().unwrap().strip_prefix(&gen_dir).unwrap();
        dir.display().to_string().replace('/', ".")
    };
    let packages: BTreeSet<String> = written.iter().map(|m| package(m)).collect();
    let packages: Vec<&str> = packages.iter().map(String::as_str).collect();
    let rules = python_reroots(&packages);
    for module in &written {
        let source = common::read_to_string(module).unwrap();
        common::write(module, reroot_python(&source, &rules, &package(module))).unwrap();
    }
}

/// The fixtures that are for what the generator refuses of any language.
const APART: &[&str] = &["bad"];

/// The fixtures' protos, each folder's as one set, but where they are no one
/// application's, each file by itself.
fn sets() -> Vec<Vec<String>> {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mut sets = std::collections::BTreeMap::<String, Vec<String>>::new();
    let mut folders = vec![fixtures.clone()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                folders.push(path);
            } else if path.extension().is_some_and(|ext| ext == "proto") {
                let name = path.strip_prefix(&fixtures).unwrap().display().to_string();
                let top = name.split_once('/').map_or("", |(top, _)| top).to_string();
                sets.entry(top).or_default().push(name);
            }
        }
    }
    sets.retain(|top, _| !APART.contains(&top.as_str()));
    let whole = |set: &Vec<String>| {
        let files: Vec<&str> = set.iter().map(String::as_str).collect();
        component_names(&descriptors(&files), &files).is_ok()
    };
    let (mut sets, alone): (Vec<_>, Vec<_>) = sets
        .into_values()
        .map(|mut set| {
            set.sort();
            set
        })
        .partition(whole);
    sets.extend(alone.into_iter().flatten().map(|file| vec![file]));
    sets.push(BLACKJACK.iter().map(|file| file.to_string()).collect());
    sets
}

/// Why: `angzarr scaffold python` answered "done" over 48 undefined names, and no test
/// saw it: the goldens said what was written, and nobody had read it as Python. So each
/// component of each fixture that a Python project can serve is written and read, or is
/// refused, by name here and for its reason.
#[test]
fn every_python_project_that_is_written_defines_each_name_that_it_uses() {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-python-names"));
    let mut refused = Vec::new();
    let mut written = 0;
    for (at, set) in sets().into_iter().enumerate() {
        let files: Vec<&str> = set.iter().map(String::as_str).collect();
        let bytes = descriptors(&files);
        let names = match component_names(&bytes, &files) {
            Ok(names) => names,
            Err(error) => {
                refused.push(format!("{}: {}", set[0], error.code()));
                continue;
            }
        };
        let served = |kind| ![NameKind::Reactor, NameKind::Ingester].contains(&kind);
        for component in names.into_iter().filter(|c| served(c.kind)) {
            let app = PythonApp {
                aggregate: component.name,
                protos: ProtoInput::Includes,
                program_version: "0.1.0".to_string(),
            };
            match scaffold_python(&bytes, &files, &app) {
                Ok(project) => {
                    written += 1;
                    let root = dir.join(format!("{at}-{}", app.aggregate));
                    write(&root, &project);
                    write_message_types(&root, &bytes, &files, &app, &project);
                }
                Err(error) => refused.push(format!("{}: {}", component.component, error.code())),
            }
        }
    }
    let wrong = [told("names.py", &dir), told("run.py", &dir)].concat();
    assert_eq!(wrong, Vec::<String>::new());
    refused.sort();
    assert_eq!(refused, REFUSED);
    assert!(written > 40, "{written}");
}

/// The text of a proto `package`: an aggregate `box`, whose state is a `BoxState`, and
/// `declared`.
fn boxed(package: &str, declared: &str) -> String {
    format!(
        "syntax = \"proto3\"; package {package}; import \"io/angzarr/v1/options.proto\";\n\
         message Box {{ option (io.angzarr.v1.component) = \
         {{component_name: \"box\" aggregate: {{aggregate: \"box\"}}}};\n\
         message Takes {{ Put put = 1; }} message Keeps {{ BoxState box = 1; }} }}\n\
         message Put {{ option (io.angzarr.v1.command) = {{}}; }}\n{declared}\n"
    )
}

/// The refusal of the Python project of the aggregate `box` of `sources`.
fn refusal(sources: &[(&str, &str)]) -> CodegenError {
    let files: Vec<&str> = sources.iter().map(|(file, _)| *file).collect();
    let app = PythonApp {
        aggregate: "box".to_string(),
        protos: ProtoInput::Includes,
        program_version: "0.1.0".to_string(),
    };
    scaffold_python(&common::descriptors_of(sources, &files), &files, &app).unwrap_err()
}

/// Why: a name that is none in Python made a project that no Python could read, or took
/// the place of what protobuf's own classes have under it, over an exit of 0. No
/// convention says what else to call it, so the author is told of it.
#[test]
fn a_name_that_python_has_none_for_is_refused() {
    let unusable = |file: &str, declared: &str, at: &str, name: &str| {
        let error = CodegenError::Use(UseError::PythonNameUnusable {
            declared: at.to_string(),
            name: name.to_string(),
        });
        assert_eq!(refusal(&[(file, &boxed("p.v1", declared))]), error);
    };
    let state = "message BoxState {}";
    let field = |name: &str| format!("message BoxState {{ int32 {name} = 1; }}");
    unusable("p/v1/2fa.proto", state, "p/v1/2fa.proto", "2fa_pb2");
    unusable("p/a+b/box.proto", state, "p/a+b/box.proto", "a+b");
    unusable("p/box.proto", &field("_x"), "p.v1.BoxState._x", "_x");
    unusable(
        "p/box.proto",
        &field("HasField"),
        "p.v1.BoxState.HasField",
        "HasField",
    );
    let held = |name: &str| format!("message BoxState {{ {name} held = 1; }} message {name} {{}}");
    unusable("p/box.proto", &held("_Held"), "p.v1._Held", "_Held");
    unusable(
        "p/box.proto",
        "message BoxState { DESCRIPTOR.Held held = 1; } message DESCRIPTOR { message Held {} }",
        "p.v1.DESCRIPTOR.Held",
        "DESCRIPTOR",
    );
    let holds = |value: &str| {
        format!(
            "message BoxState {{ Kind kind = 1; }} enum Kind {{ KIND_UNSPECIFIED = 0; {value} = 1; }}"
        )
    };
    unusable("p/box.proto", &holds("_2"), "p.v1._2", "_2");
    unusable(
        "p/box.proto",
        &holds("KIND_DESCRIPTOR"),
        "p.v1.KIND_DESCRIPTOR",
        "DESCRIPTOR",
    );
}

/// Why: protoc writes a public import of a module whose path holds a Python word as a
/// line that is no Python, whatever imports it: the project would never start.
#[test]
fn a_public_import_through_a_folder_named_as_a_python_word_is_refused() {
    let held = "syntax = \"proto3\"; package import.v1; message Held {}";
    let own = boxed("p.v1", "message BoxState { .import.v1.Held held = 1; }").replace(
        "import \"io",
        "import public \"import/v1/held.proto\"; import \"io",
    );
    let error = refusal(&[("p/box.proto", &own), ("import/v1/held.proto", held)]);
    let unusable = UseError::PythonNameUnusable {
        declared: "import/v1/held.proto".to_string(),
        name: "import".to_string(),
    };
    assert_eq!(error, CodegenError::Use(unusable));
}

/// Why: where two things would have one name in Python the second replaced the first in
/// silence: a field, an enum's value, a method, a module. Nothing says which of them
/// keeps it, so the author does.
#[test]
fn two_things_of_one_name_in_python_are_refused() {
    let taken = |sources: &[(&str, &str)], name: &str, first: &str, second: &str| {
        let error = UseError::PythonNameTaken {
            name: name.to_string(),
            first: first.to_string(),
            second: second.to_string(),
        };
        assert_eq!(refusal(sources), CodegenError::Use(error));
    };
    let one = |declared: &str, name: &str, first: &str, second: &str| {
        let source = boxed("p.v1", declared);
        taken(&[("p/box.proto", &source)], name, first, second);
    };
    // protoc refuses the two in proto3, for the one name that they would have in JSON.
    let state = "syntax = \"proto2\"; package p.v1; \
         message BoxState { optional int32 from = 1; optional int32 from_ = 2 [json_name = \"other\"]; }";
    let own = boxed("p.v1", "").replace("import \"io", "import \"p/state.proto\"; import \"io");
    taken(
        &[("p/box.proto", &own), ("p/state.proto", state)],
        "from_",
        "p.v1.BoxState.from",
        "p.v1.BoxState.from_",
    );
    one(
        "message BoxState { Lang lang = 1; } enum Lang { option allow_alias = true; LANG_UNSPECIFIED = 0; X = 1; LANG_X = 1; }",
        "X",
        "p.v1.LANG_X",
        "p.v1.X",
    );
    one(
        "message BoxState { list a = 1; list_ b = 2; } message list {} enum list_ { L = 0; }",
        "list_",
        "p.v1.list",
        "p.v1.list_",
    );
    // The interface that the logic implements, and the class that does.
    let state = boxed("p.v1", "message DefaultBox {}").replace("BoxState", "DefaultBox");
    taken(
        &[("p/box.proto", &state)],
        "DefaultBox",
        "p.v1.Box",
        "p.v1.DefaultBox",
    );
    let methods = boxed("p.v1", "message BoxState {}")
        .replace("Put put = 1;", "Raise a = 1; Raise_ b = 2;")
        .replace("message Put {", "message Raise {")
        + "message Raise_ { option (io.angzarr.v1.command) = {}; }";
    taken(
        &[("p/box.proto", &methods)],
        "raise_",
        "p.v1.Raise",
        "p.v1.Raise_",
    );
    let state = boxed("p.v1", "message BoxState {}");
    taken(
        &[("domain/box.proto", &state)],
        "domain",
        "_gen/domain.py",
        "domain/box.proto",
    );
    let held = "syntax = \"proto3\"; package q; message Held {}";
    let state = boxed("p.v1", "message BoxState { q.Held held = 1; }")
        .replace("import \"io", "import \"my-box.proto\"; import \"io");
    taken(
        &[("my_box.proto", &state), ("my-box.proto", held)],
        "my_box_pb2",
        "my-box.proto",
        "my_box.proto",
    );
}

/// Why: what the reading does not see, no test above sees. A module with one of each
/// fault is told of each, and a sound one of none.
#[test]
fn the_reading_finds_each_fault_and_no_other() {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-python-faults"));
    let modules = [
        (
            "sound.py",
            "import enum\n\n\nclass Card(enum.Enum):\n    ACE = 1\n\n    def next(self) -> Card:\n        return Card.ACE\n",
        ),
        ("broken.py", "def f(:\n"),
        (
            "absent.py",
            "import importlib\nimport sound_pb2 as _p\nfrom .away import x\nfrom . import gone\n\n_s = importlib.import_module(\".sound\", __package__)\n_i = importlib.import_module(\".in.it\", __package__)\n_q = importlib.import_module('in.it_pb2')\n_t = _s.Tree\n",
        ),
        ("sound_pb2.py", "DESCRIPTOR = 1\n"),
        ("sound_pb2.pyi", "class Card: ...\n"),
        (
            "stubbed.py",
            "from . import sound_pb2 as _p\nfrom . import other_pb2\n\n_t = _p.Card, _p.Suit\n",
        ),
        ("arguments.py", "def f(a, a): ...\n"),
        (
            "faults.py",
            "from . import sound as _s\nfrom .sound import Card, Deck\nfrom . import broken as Card\n\n\ndef f(hand: Hand) -> _s.Suit:\n    return [ten(card) for card in hand] + [_s.Card, broken]\n",
        ),
    ];
    for (name, source) in modules {
        common::write(dir.join(name), source).unwrap();
    }
    assert_eq!(
        said(&dir),
        [
            "absent.py: no such module: away",
            "absent.py: no such module: gone",
            "absent.py: no such module: in.it_pb2",
            "absent.py: no such module: it",
            "absent.py: no such module: sound_pb2",
            "absent.py: undefined in sound.py: Tree",
            "arguments.py: line 1: duplicate argument 'a' in function definition",
            "broken.py: line 1: invalid syntax",
            "faults.py: defined twice: Card",
            "faults.py: undefined in sound.py: Deck",
            "faults.py: undefined in sound.py: Suit",
            "faults.py: undefined: Hand",
            "faults.py: undefined: broken",
            "faults.py: undefined: ten",
            "stubbed.py: no such module: other_pb2",
            "stubbed.py: undefined in sound_pb2.pyi: Suit",
        ]
    );
}

/// Why: the goldens are what a reader takes for the generator's Python. They are read as
/// it is.
#[test]
fn every_golden_python_project_defines_each_name_that_it_uses() {
    let golden = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/python");
    assert!(golden.is_dir());
    assert_eq!(said(&golden), Vec::<String>::new());
}

/// Each component of the fixtures, or file of them, that is refused, and its code.
const REFUSED: &[&str] = &[
    "handled.v1.OrderJournalPolicy: angzarr-codegen-python-unsendable",
    "homeless/wallet/v1/purse.proto: ANGZARR_REASON_OUTSIDE_AGGREGATE_PACKAGE",
    "homeless/wallet/v1/wallet.proto: ANGZARR_REASON_OUTSIDE_AGGREGATE_PACKAGE",
    "homonym/ledger/v1/ledger.proto: ANGZARR_REASON_GENERATED_NAME_TAKEN",
    "multi/v1/multi.proto: ANGZARR_REASON_TWO_INPUT_AGGREGATES",
    "offer.v1.Offer: angzarr-codegen-python-type-unwritten",
    "offer.v1.OfferDeadline: angzarr-codegen-python-type-unwritten",
    "pytypes.v1.Bell: angzarr-codegen-python-type-unwritten",
    "pytypes.v1.Clock: angzarr-codegen-python-type-unwritten",
    "pytypes.v1.Grill: angzarr-codegen-python-type-unwritten",
    "pytypes.v1.Kettle: angzarr-codegen-python-type-unwritten",
    "pytypes.v1.Oven: angzarr-codegen-python-type-unwritten",
    "pytypes.v1.Rack: angzarr-codegen-python-name-taken",
    "pytypes.v1.Shelf: angzarr-codegen-python-type-unwritten",
    "shapes.order.v1.Order: angzarr-codegen-python-type-unwritten",
    "shop.v1.Cart: angzarr-codegen-python-type-unwritten",
    "wiring/orphan/v1/orphan.proto: ANGZARR_REASON_EVENT_SOURCE_UNKNOWN",
];
