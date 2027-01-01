//! A project started, checked and built: `angzarr scaffold` and `angzarr
//! lint`, as a user runs them, in a directory of the test's.

use std::path::Path;
use std::process::Command;

use file_system::Fs as _;
use test_dir::TestDir;

use crate::starts::starts_and_stops;
use crate::{angzarr, disk, ended, value};

const PROTOS: &[&str] = &[
    "buyin/v1/wallet.proto",
    "buyin/v1/buy_in.proto",
    "buyin/v1/policies.proto",
];

/// A directory with the buy-in fixture's protos under `protos`.
fn workspace() -> TestDir {
    let dir = TestDir::new("angzarr-cli-project");
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../angzarr-codegen/tests/fixtures");
    for proto in PROTOS {
        let text = disk::read(&fixtures.join(proto));
        disk::write(&dir.path().join("protos").join(proto), &text);
    }
    dir
}

/// `line` then the fixture's protos, run in `dir`.
fn over_protos(dir: &Path, line: &str) -> Command {
    let line: Vec<&str> = line.split(' ').chain(PROTOS.iter().copied()).collect();
    angzarr(dir, &line)
}

fn scaffolded(dir: &Path, more: &str) {
    let line = format!("scaffold app --lang rust -I protos --dir shop{more}");
    let (exit, _, err) = ended(with_tools(dir, &mut over_protos(dir, &line)));
    assert_eq!(exit, Some(0), "{err}");
}

/// `command` with a stand-in for uv, which notes that it ran, and where, and runs Python
/// where it is asked to.
fn with_tools<'a>(dir: &Path, command: &'a mut Command) -> &'a mut Command {
    let bin = dir.join("bin");
    // `uv run --quiet --no-project --python >=3.11 python ARGS` is Python.
    let uv = "case \"$1\" in\n\
              run) shift 6; exec python3 \"$@\" ;;\n\
              *) echo \"$@\" >>uv.ran ;;\n\
              esac";
    disk::write_script(&bin.join("uv"), uv);
    let path = std::env::var_os("PATH").unwrap();
    let path = std::iter::once(bin).chain(std::env::split_paths(&path));
    command.env("PATH", std::env::join_paths(path).unwrap())
}

/// What an application asks for that only a config can say, so that it has one.
const CONFIGURED: &str = " --max-retries 7";

/// Why (ruling 637): the first thing a user does is a project from protos alone. In
/// Rust alone it is started by its `main`, and has no config to understand.
#[test]
fn an_application_from_protos_alone_has_no_config() {
    let dir = workspace();
    scaffolded(dir.path(), "");
    let there = |path: &str| dir.path().join("shop").join(path).exists();
    assert!(there("Cargo.toml") && there("build.rs"));
    assert!(there("src/lib.rs") && there("src/main.rs"));
    assert!(!there("angzarr.yaml") && !there("src/driver.rs"));
}

/// Why: somebody whose policy sets an alarm has their own proto and nothing else. The
/// scheduler's, which it imports, is found without an include that names it, by the
/// scaffold and by the lint, and the application's build script names no place for it:
/// its dependency on angzarr-scheduler brings it.
#[test]
fn a_policy_that_sets_alarms_needs_no_include_for_the_schedulers_proto() {
    let dir = TestDir::new("angzarr-cli-alarms");
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../angzarr-codegen/tests/fixtures");
    let proto = "offer/v1/offer.proto";
    let text = disk::read(&fixtures.join(proto));
    disk::write(&dir.path().join("protos").join(proto), &text);
    let ran = |line: &str| {
        let line: Vec<&str> = line.split(' ').chain([proto]).collect();
        let (exit, _, err) = ended(&mut angzarr(dir.path(), &line));
        assert_eq!((exit, err.as_str()), (Some(0), ""));
    };
    ran("scaffold app --lang rust -I protos --dir offers --max-retries 7");
    let lib = disk::read(&dir.path().join("offers/src/lib.rs"));
    assert!(lib.contains("default_offer_deadline"), "{lib}");
    let build = disk::read(&dir.path().join("offers/build.rs"));
    assert!(!build.contains("scheduler"), "{build}");
    ran("lint app -I protos --config offers/angzarr.yaml");
}

/// Its config agrees with the protos.
#[test]
fn a_scaffolded_application_passes_the_lint() {
    let dir = workspace();
    scaffolded(dir.path(), CONFIGURED);
    let lint = "lint app -I protos --config shop/angzarr.yaml";
    let (exit, out, err) = ended(&mut over_protos(dir.path(), lint));
    assert_eq!(exit, Some(0), "{err}");
    assert_eq!(value(&out)["problems"], 0);
}

/// What the line says of the application is in its config, and its build
/// script finds the protos from the project's own directory.
#[test]
fn a_scaffolded_application_is_as_its_line_describes_it() {
    let dir = workspace();
    let more = " --name till --expose wallet=loopback --lang buyin=python \
                --max-retries 7 --max-race-runs 9 --in-memory";
    scaffolded(dir.path(), more);
    let config = disk::read(&dir.path().join("shop/angzarr.yaml"));
    for line in [
        "expose: loopback",
        "launch: [uv, run, --locked, angzarr-buyin]",
        "max_retries: 7",
        "max_race_runs: 9",
        "in_memory: true",
    ] {
        assert!(config.contains(line), "{line}\n{config}");
    }
    let manifest = disk::read(&dir.path().join("shop/Cargo.toml"));
    assert!(manifest.contains("name = \"till\""), "{manifest}");
    let build = disk::read(&dir.path().join("shop/build.rs"));
    assert!(build.contains("\"../protos\""), "{build}");
}

/// A component renamed or dropped in the protos is found before the
/// application starts, each problem named, and a script sees a finding.
#[test]
fn a_config_that_no_longer_fits_its_protos_is_a_finding() {
    let dir = workspace();
    scaffolded(dir.path(), CONFIGURED);
    let config = dir.path().join("shop/angzarr.yaml");
    let text = disk::read(&config).replace("  wallet:", "  purse:");
    disk::write(&config, &text);
    let lint = "--format text lint app -I protos --config shop/angzarr.yaml";
    let (exit, _, err) = ended(&mut over_protos(dir.path(), lint));
    assert_eq!(exit, Some(49), "{err}");
    assert!(err.contains("\"wallet\""), "{err}");
}

/// What is wrong with a config that does not load is said in words, of the file
/// that was named: a message without it leaves its reader to guess.
#[test]
fn a_config_that_does_not_load_is_said_with_what_is_wrong_in_it() {
    let dir = workspace();
    disk::write(
        &dir.path().join("junk.yaml"),
        "schema_version: 7\nbogus: 1\n",
    );
    let lint = over_protos(
        dir.path(),
        "--format text lint app -I protos --config junk.yaml",
    );
    let probe = angzarr(
        dir.path(),
        &["--format=text", "probe", "a", "--config", "junk.yaml"],
    );
    for mut command in [lint, probe] {
        let (exit, _, err) = ended(&mut command);
        assert_eq!(exit, Some(32), "{err}");
        assert!(err.contains("junk.yaml") && err.contains("bogus"), "{err}");
    }
}

/// A line that asks for what the protos do not have is the line's mistake, so
/// it ends as any refused line does: a script does not try it again.
#[test]
fn a_line_that_the_protos_contradict_is_refused() {
    let dir = workspace();
    let app = "scaffold app --lang rust --format text -I protos --dir shop";
    let python = "scaffold python --format text -I protos --dir wallet --no-lock --component";
    for line in [
        format!("{app} --expose nobody=ip"),
        format!("{app} --expose policy-table-buyin=ip"),
        format!("{app} --lang nobody=python"),
        format!("{python} nobody"),
        format!("{python} ../../x"),
    ] {
        let (exit, _, err) = ended(&mut over_protos(dir.path(), &line));
        assert_eq!(exit, Some(48), "{line}: {err}");
    }
}

/// A rerun keeps the author's files, so an option that is only written into one
/// of them changes nothing: said, or its author believes it took.
#[test]
fn a_rerun_says_which_options_had_no_effect() {
    let dir = workspace();
    scaffolded(dir.path(), CONFIGURED);
    let line = "scaffold app --lang rust --format text -I protos --dir shop";
    let (_, _, err) = ended(&mut over_protos(dir.path(), line));
    assert_eq!(err, "", "nothing was asked for in vain");
    let more = format!("{line} --in-memory --expose wallet=ip --name other");
    let (exit, _, err) = ended(&mut over_protos(dir.path(), &more));
    assert_eq!(exit, Some(0), "{err}");
    let said: Vec<&str> = err.lines().filter(|l| l.contains("warning")).collect();
    assert_eq!(said.len(), 2, "{err}");
    let config = "shop/angzarr.yaml is kept as it is, so --expose, --in-memory had no effect";
    assert!(said[1].contains(config), "{err}");
    let manifest = "shop/Cargo.toml is kept as it is, so --name had no effect";
    assert!(said[0].contains(manifest), "{err}");
}

/// Why: an application that its `main` starts has these options there, or, once it is
/// asked for one, gets a config that its `main` does not read. Its author is told that
/// `main` is as it was.
#[test]
fn a_rerun_without_a_config_says_that_main_is_as_it_was() {
    let dir = workspace();
    scaffolded(dir.path(), "");
    let line = "scaffold app --lang rust --format text -I protos --dir shop --in-memory --expose wallet=ip";
    let (exit, _, err) = ended(&mut over_protos(dir.path(), line));
    assert_eq!(exit, Some(0), "{err}");
    let kept = "shop/src/main.rs is kept as it is, so --expose, --in-memory had no effect";
    assert!(err.contains(kept), "{err}");
}

/// Why: a library that was there is its author's, and the new main takes from it what it
/// does not have. He is told which lines to add, or he meets the compiler's errors.
#[test]
fn a_library_that_was_there_gets_a_warning_with_the_lines_to_add() {
    let dir = workspace();
    disk::write(&dir.path().join("shop/src/lib.rs"), "//! Mine.\n");
    let line = "scaffold app --lang rust --format text -I protos --dir shop";
    let (exit, _, err) = ended(&mut over_protos(dir.path(), line));
    assert_eq!(exit, Some(0), "{err}");
    let lines = "shop/src/lib.rs is kept as it is, and shop/src/main.rs does not compile \
                 until it has:\nangzarr_embedded::include_generated!();\npub mod default_";
    assert!(err.contains(lines), "{err}");
}

/// Why: the same of a manifest that was there, which has no dependency of angzarr's.
#[test]
fn a_manifest_that_was_there_gets_a_warning_with_the_dependencies_to_add() {
    let dir = workspace();
    let mine = "[package]\nname = \"shop\"\n\n[dependencies]\n";
    disk::write(&dir.path().join("shop/Cargo.toml"), mine);
    let line = "scaffold app --lang rust --format text -I protos --dir shop";
    let (exit, _, err) = ended(&mut over_protos(dir.path(), line));
    assert_eq!(exit, Some(0), "{err}");
    let lines = "shop/Cargo.toml is kept as it is, and shop/src/main.rs does not compile \
                 until it has:\n[dependencies]\nangzarr-app = {";
    assert!(err.contains(lines), "{err}");
}

/// protoc's own words reach the user: which proto, and what is wrong with it.
#[test]
fn a_proto_that_is_not_there_fails_with_protocs_words() {
    let dir = workspace();
    let line = [
        "scaffold",
        "app",
        "--lang=rust",
        "-I",
        "protos",
        "--format=text",
        "no.proto",
    ];
    let (exit, _, err) = ended(&mut angzarr(dir.path(), &line));
    assert_eq!(exit, Some(32), "{err}");
    assert!(err.contains("no.proto"), "{err}");
}

/// The protoc of `PROTOC` is the one run, as a build script runs it.
#[test]
fn protoc_is_the_one_the_environment_names() {
    let dir = workspace();
    let protoc = dir.path().join("protoc");
    disk::write_script(&protoc, "echo this one >&2; exit 1");
    let mut scaffold = over_protos(
        dir.path(),
        "--format text scaffold app --lang rust -I protos --dir shop",
    );
    let (exit, _, err) = ended(scaffold.env("PROTOC", &protoc));
    assert_eq!(exit, Some(32), "{err}");
    assert!(err.contains("this one"), "{err}");
}

/// A component that the protos gained later is `scaffold components`'s to write, and
/// an author's file is completed only when that is asked for.
#[test]
fn a_component_gained_later_is_scaffolded_into_the_sources() {
    let dir = workspace();
    let action = |line: &str| {
        let (exit, out, err) = ended(&mut over_protos(dir.path(), line));
        assert_eq!(exit, Some(0), "{err}");
        let files = value(&out)["files"].clone();
        let of_wallet = |file: &&serde_json::Value| file["path"] == "src/default_wallet.rs";
        let found = files.as_array().unwrap().iter().find(of_wallet).cloned();
        found.unwrap()["action"].as_str().unwrap().to_string()
    };
    assert_eq!(
        action("scaffold components --lang rust -I protos"),
        "created"
    );
    assert_eq!(action("scaffold components --lang rust -I protos"), "kept");
    let wallet = dir.path().join("src/default_wallet.rs");
    let text = disk::read(&wallet);
    let (before, last) = text.rsplit_once("\n    fn ").unwrap();
    disk::write(&wallet, &format!("{}}}\n", before));
    assert!(!last.is_empty());
    assert_eq!(action("scaffold components --lang rust -I protos"), "kept");
    assert_eq!(
        action("scaffold components --lang rust --missing -I protos"),
        "completed"
    );
    let name = last.split('(').next().unwrap();
    assert!(
        disk::read(&wallet).contains(&format!("fn {name}(")),
        "{name}"
    );
}

/// A handler often follows another crate's events. Its file names their types where
/// that crate has them, which no proto says: its author does, and is asked to where he
/// does not. A file that names what is not there would be found out at the build only.
#[test]
fn a_handler_of_another_crates_events_names_their_types_there() {
    let dir = workspace();
    let of = |name: &str, kind: &str, sends: &str| {
        let text = format!(
            r#"syntax = "proto3";
            package tell.v1;
            import "io/angzarr/v1/options.proto";
            import "shop/v1/shop.proto";
            message {name} {{
              option (io.angzarr.v1.component) = {{ component_name: "{kind}" {kind}: {{}} }};
              message Follows {{ shop.v1.Placed placed = 1; }}
              {sends}
            }}"#
        );
        disk::write(
            &dir.path().join(format!("tell/tell/v1/{kind}.proto")),
            &text,
        );
    };
    disk::write(
        &dir.path().join("shop/shop/v1/shop.proto"),
        r#"syntax = "proto3";
        package shop.v1;
        import "io/angzarr/v1/options.proto";
        message Order {
          option (io.angzarr.v1.component) = {
            component_name: "order" aggregate: {aggregate: "order"}
          };
          message Takes { Place place = 1; }
        }
        message Place {
          option (io.angzarr.v1.command) = {};
          message Emits { Placed placed = 1; }
        }
        message Placed { string what = 1; }"#,
    );
    of("Board", "projector", "");
    of(
        "Again",
        "policy",
        "message Sends { shop.v1.Place place = 1; }",
    );
    for (kind, file) in [
        ("projector", "default_board.rs"),
        ("policy", "default_again.rs"),
    ] {
        let scaffold = |more: &[&str]| {
            let line = [
                "scaffold",
                "components",
                "--lang=rust",
                "-I",
                "tell",
                "-I",
                "shop",
            ];
            let mut line = angzarr(dir.path(), &[&line, more].concat());
            ended(line.arg(format!("tell/v1/{kind}.proto")))
        };
        let (exit, out, err) = scaffold(&[]);
        assert_eq!(exit, Some(48), "{kind}: {err}");
        assert!(out.contains("--package shop.v1="), "{kind}: {out}");
        assert!(!dir.path().join("src").join(file).exists(), "{kind}");
        let (exit, _, err) = scaffold(&["--package", "shop.v1=::shop"]);
        assert_eq!(exit, Some(0), "{kind}: {err}");
        let text = disk::read(&dir.path().join("src").join(file));
        assert!(text.contains("::shop::domain::Placed"), "{kind}: {text}");
    }
}

/// Why (ruling 916): the message types take protoc alone, no other program and no service on
/// the network: here there is nothing else on the `PATH` but uv, which locks the project
/// unless that is declined.
#[test]
fn a_python_project_takes_protoc_and_uv_and_nothing_else() {
    let dir = workspace();
    let path = std::env::var_os("PATH").unwrap();
    let mut protoc = std::env::split_paths(&path).map(|at| at.join("protoc"));
    let protoc = protoc.find(|at| at.exists()).unwrap();
    let run = |more: &str| {
        let line = format!("scaffold python -I protos --component wallet --dir wallet{more}");
        let mut command = over_protos(dir.path(), &line);
        let command = with_tools(dir.path(), &mut command);
        let (exit, _, err) = ended(command.env("PATH", dir.path().join("bin")));
        assert_eq!(exit, Some(0), "{err}");
    };
    std::fs::create_dir(dir.path().join("bin")).unwrap();
    std::os::unix::fs::symlink(protoc, dir.path().join("bin/protoc")).unwrap();
    let project = dir.path().join("wallet");
    run(" --no-lock");
    let messages = disk::read(&project.join("src/angzarr_wallet/_gen/buyin/v1/wallet_pb2.py"));
    assert!(messages.contains("from angzarr.proto."), "{messages}");
    let locked = |project: &Path| file_system::Fs::exists(&disk::real(), &project.join("uv.ran"));
    assert!(!locked(&project).unwrap());
    run("");
    assert_eq!(disk::read(&project.join("uv.ran")), "lock\n");
}

/// Why: an application half written by a protoc whose Python the project cannot use would
/// fail far from its cause, and one in Rust would stand without its part in Python. A part
/// that is there already has a lock of its own, which may be older than protoc.
#[test]
fn a_protoc_that_does_not_fit_leaves_nothing_written() {
    let dir = workspace();
    let protoc = dir.path().join("protoc");
    let says = |version: &str| {
        let case = format!("--version) echo libprotoc {version}; exit ;;");
        disk::write_script(
            &protoc,
            &format!("case \"$1\" in {case} esac\nexec protoc \"$@\""),
        );
    };
    let run = |line: &str| {
        let mut command = over_protos(dir.path(), line);
        let (exit, _, err) = ended(with_tools(dir.path(), &mut command).env("PROTOC", &protoc));
        (exit == Some(0), err)
    };
    let in_rust = "--format text scaffold app --lang rust --lang wallet=python -I protos --dir new";
    says("3.12.4");
    for line in [
        in_rust,
        "--format text scaffold app --lang python -I protos --dir new",
        "--format text scaffold python --component wallet -I protos --dir new",
    ] {
        let (_, err) = run(line);
        assert!(
            err.contains("protoc 3.12.4 ") && err.contains("3.20 to 37"),
            "{err}"
        );
        assert!(!dir.path().join("new").exists(), "{line}");
    }
    says("37.1");
    assert!(run(in_rust).0);
    let lock = "[[package]]\nname = \"protobuf\"\nversion = \"7.35.1\"\n";
    disk::write(&dir.path().join("new/wallet/uv.lock"), lock);
    std::fs::remove_file(dir.path().join("new/Cargo.toml")).unwrap();
    let (_, err) = run(in_rust);
    assert!(err.contains("uv lock --upgrade-package protobuf"), "{err}");
    assert!(!dir.path().join("new/Cargo.toml").exists());
}

/// Why: uv may be held to older releases, and locks a protobuf that refuses what this protoc
/// has just written: the project would end with 0, and never start.
#[test]
fn a_first_lock_that_is_older_than_protoc_is_told() {
    let dir = workspace();
    let protoc = dir.path().join("protoc");
    let says = "case \"$1\" in --version) echo libprotoc 37.1; exit ;; esac\nexec protoc \"$@\"";
    disk::write_script(&protoc, says);
    for line in [
        "--format text scaffold app --lang python -I protos --dir whole",
        "--format text scaffold python --component wallet -I protos --dir part",
    ] {
        let mut command = over_protos(dir.path(), line);
        let command = with_tools(dir.path(), &mut command).env("PROTOC", &protoc);
        let lock = "printf 'name = \"protobuf\"\\nversion = \"7.37.0\"\\n' >uv.lock";
        disk::write_script(&dir.path().join("bin/uv"), lock);
        let (exit, _, err) = ended(command);
        assert_eq!(exit, Some(32), "{line}: {err}");
        assert!(err.contains("uv lock --upgrade-package protobuf"), "{err}");
    }
}

/// Why: two patterns of the shell name one file twice. Its components were refused, each as
/// beside itself; and once read, the file is named once in what is written.
#[test]
fn a_proto_that_is_named_twice_is_taken_once() {
    let (once, twice) = (workspace(), workspace());
    scaffolded(once.path(), "");
    scaffolded(twice.path(), &format!(" {}", PROTOS.join(" ")));
    let build = |dir: &TestDir| disk::read(&dir.path().join("shop/build.rs"));
    assert_eq!(build(&twice), build(&once));
    let python = format!(
        "scaffold app --lang python -I protos --dir whole {}",
        PROTOS[0]
    );
    let mut python = over_protos(twice.path(), &python);
    let (exit, _, err) = ended(with_tools(twice.path(), &mut python));
    assert_eq!(exit, Some(0), "{err}");
}

/// Why (ruling 805): one line writes an application with a part in Python whole: the
/// config that launches the part, and beside it the project that is launched. It is found
/// by the component's name or its aggregate's, and an author's logic is left alone.
#[test]
fn an_application_with_a_part_in_python_is_written_with_its_project() {
    let dir = workspace();
    scaffolded(dir.path(), " --lang wallet=python");
    let config = disk::read(&dir.path().join("shop/angzarr.yaml"));
    assert!(config.contains("dir: wallet"), "{config}");
    let project = dir.path().join("shop/wallet");
    assert!(project.join("pyproject.toml").exists());
    assert_eq!(disk::read(&project.join("uv.ran")), "lock\n");
    let logic = project.join("src/angzarr_wallet/default_wallet.py");
    let mine = format!("{}\n# mine\n", disk::read(&logic));
    disk::write(&logic, &mine);
    scaffolded(dir.path(), " --lang wallet=python");
    assert_eq!(disk::read(&logic), mine);
}

/// Why: a null has no form in Python. The author is told so, by the field, and finds
/// no half of a project, whichever command he wrote it by.
#[test]
fn a_part_that_python_cannot_have_is_refused_before_anything_is_written() {
    let dir = TestDir::new("angzarr-cli-python-types");
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../angzarr-codegen/tests/fixtures");
    let include = fixtures.display().to_string();
    for command in [
        "scaffold python --component grill",
        "scaffold app --lang rust --lang grill=python",
    ] {
        let line = command
            .split(' ')
            .chain(["--format", "text", "--dir", "made", "-I"]);
        let line: Vec<&str> = line
            .chain([&*include, "pytypes/v1/unwritten.proto"])
            .collect();
        let (exit, _, err) = ended(&mut angzarr(dir.path(), &line));
        assert_eq!(exit, Some(48), "{err}");
        let told = "the field nothing of pytypes.v1.Seared is a google.protobuf.NullValue";
        assert!(err.contains(told), "{err}");
        assert!(!dir.path().join("made").exists(), "{command}");
    }
}

/// Why: Cargo reads a workspace's profiles at its root alone, so an application there gets
/// none, and builds slowly for a reason that nothing says. The answer that writes its
/// manifest does, once, with what to put where; one on its own has them, and is told
/// nothing.
#[test]
fn an_application_in_a_workspace_is_told_of_the_profiles_that_it_did_not_get() {
    let dir = workspace();
    let run = || {
        let mut command = over_protos(
            dir.path(),
            "scaffold app --lang rust --format text -I protos --dir shop",
        );
        let (exit, _, err) = ended(&mut command);
        assert_eq!(exit, Some(0), "{err}");
        err
    };
    let told = "the workspace's Cargo.toml: [profile.dev] with debug = 0 and strip = true, and \
                [profile.dev.package.\"*\"] with opt-level = 2";
    let alone = run();
    assert!(!alone.contains("[profile"), "{alone}");
    disk::real()
        .remove_dir_all(&dir.path().join("shop"))
        .unwrap();
    let root = "[workspace]\nmembers = [\"shop\"]\n";
    disk::write(&dir.path().join("Cargo.toml"), root);
    let within = run();
    assert_eq!(within.matches(told).count(), 1, "{within}");
    let again = run();
    assert!(!again.contains("[profile"), "{again}");
}

/// Why: the config is the author's, who moves a project where he wants it: a second one
/// at the first place would be launched by nothing, and edited by somebody for nothing.
#[test]
fn a_python_project_that_was_moved_is_written_where_the_config_has_it() {
    let dir = workspace();
    scaffolded(dir.path(), " --lang wallet=python");
    let config = dir.path().join("shop/angzarr.yaml");
    let moved = disk::read(&config).replace("dir: wallet", "dir: parts/wallet");
    disk::write(&config, &moved);
    let first = dir.path().join("shop/wallet");
    disk::real().remove_dir_all(&first).unwrap();
    scaffolded(dir.path(), " --lang wallet=python");
    assert!(dir.path().join("shop/parts/wallet/pyproject.toml").exists());
    assert!(!dir.path().join("shop/wallet").exists());
}

/// Why: a name alone is the first line that a Python author runs, in a folder of nothing:
/// it has to answer a whole application, in a folder of that name. Run again in there, as
/// its README says, after a change of a message, it finds the protos itself, writes what is
/// generated, and leaves alone what is his; a component that he adds is told of where his
/// own files lack it. A folder that was given another name since has the same application.
#[test]
fn a_name_alone_starts_an_application_in_python_which_follows_its_protos_from_then_on() {
    let dir = TestDir::new("angzarr-cli-python-app");
    let ran = |at: &str, line: &str| {
        let line: Vec<&str> = line.split(' ').collect();
        let mut command = angzarr(&dir.path().join(at), &line);
        let (exit, out, err) = ended(with_tools(dir.path(), &mut command));
        assert_eq!(exit, Some(0), "{err}");
        out
    };
    ran("", "scaffold app shop --lang python");
    let read = |path: &str| disk::read(&dir.path().join(path));
    assert!(read("shop/angzarr.yaml").contains("-m, shop, agg-order]"));
    for module in ["order", "order_deadline", "order_list", "order_receipt"] {
        let logic = read(&format!("shop/src/shop/{module}.py"));
        assert!(!logic.contains("NotImplementedError"), "{module}");
        let first = "# Written once by angzarr; yours from then on.\n# Generated by angzarr-cli;";
        assert!(logic.starts_with(first), "{logic}");
    }
    let readme = read("shop/README.md");
    let begins = "application in Python. It is an example to start from: the\norders of a shop";
    for piece in [
        begins,
        "stops it\n\nThen, in a second",
        "## Put your own in",
    ] {
        assert!(readme.contains(piece), "{piece}: {readme}");
    }
    assert!(read("shop/.gitignore").ends_with("angzarr.db*\norders.db*\nreceipts.txt\n"));
    assert_eq!(read("shop/uv.ran"), "lock\n");
    assert!(read("shop/src/shop/_gen/_pb/shop/v1/order_pb2.py").contains("PlaceOrder"));

    let proto = dir.path().join("shop/proto/shop/v1/order.proto");
    let gift = "message OrderGift {\n  option (io.angzarr.v1.component) = {\n    \
                component_name: \"reactor-order-gift\"\n    reactor: {}\n  };\n  \
                message Follows {\n    OrderPaid order_paid = 1;\n  }\n}\n";
    let changed = disk::read(&proto).replace(
        "    PayOrder pay_order = 2;\n",
        "    PayOrder pay_order = 2;\n    DropOrder drop_order = 4;\n",
    ) + "\nmessage DropOrder {\n  option (io.angzarr.v1.command) = {};\n}\n"
        + gift;
    disk::write(&proto, &changed);
    let (shop, store) = (dir.path().join("shop"), dir.path().join("store"));
    disk::real().rename(&shop, &store).unwrap();
    let out = ran(
        "store",
        "scaffold app --lang python --missing --format text",
    );
    let logic = read("store/src/shop/order.py");
    assert!(
        logic.contains("def drop_order(") && logic.contains("A_DAY"),
        "{logic}"
    );
    assert!(read("store/src/shop/order_gift.py").contains("class DefaultOrderGift"));
    let entry =
        "reactor-order-gift: {launch: [uv, run, --locked, python, -m, shop, reactor-order-gift]}";
    assert!(out.contains(&format!("lacks: {entry}")), "{out}");
    assert!(out.contains("lacks: order_gift=DefaultOrderGift,"), "{out}");
    assert!(!dir.path().join("store/src/store").exists());
}

/// Every file below `dir` but what the stand-ins for the tools wrote, with its text.
fn files_of(dir: &Path) -> Vec<(String, String)> {
    let mut found = Vec::new();
    let mut folders = vec![dir.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            let name = path.strip_prefix(dir).unwrap().display().to_string();
            match path.is_dir() {
                true => folders.push(path),
                false if name.ends_with(".ran") => {}
                false => found.push((name, disk::read(&path))),
            }
        }
    }
    found.sort();
    found
}

/// A protoc that runs `script` once it is asked for `moment`, and until then is the one on
/// the `PATH`.
fn protoc_until(moment: &str, script: &str) -> String {
    format!("case \"$*\" in *{moment}*) {script} ;; esac\nexec protoc \"$@\"")
}

/// Why: a machine goes down and a terminal is closed while the example is written. Where
/// its proto was there already, the next run took it for the author's and wrote him empty
/// functions, without a word. Until the example is whole the same command finishes it,
/// wherever it was stopped; and one that protoc fails leaves nothing.
#[test]
fn an_example_that_was_stopped_is_finished_by_the_same_command() {
    let dir = TestDir::new("angzarr-cli-python-stopped");
    let line = ["scaffold", "app", "shop", "--lang", "python"];
    let run = |at: &str, protoc: Option<(&str, &str)>| {
        let at = dir.path().join(at);
        std::fs::create_dir_all(at.join("tmp")).unwrap();
        let mut command = angzarr(&at, &line);
        with_tools(&at, &mut command).env("TMPDIR", at.join("tmp"));
        if let Some((moment, script)) = protoc {
            let program = at.join("protoc");
            disk::write_script(&program, &protoc_until(moment, script));
            command.env("PROTOC", program);
        }
        ended(&mut command).0
    };
    assert_eq!(run("whole", None), Some(0));
    let whole = files_of(&dir.path().join("whole/shop"));
    let stop = "kill -9 $PPID";
    // Before the generator has its files, and after it, in the midst of them too.
    for (at, moment, gone) in [
        ("first", "--version", &[][..]),
        ("before", "--descriptor_set_out", &[]),
        ("after", "--python_out", &[]),
        (
            "midst",
            "--python_out",
            &[
                "proto/shop/v1/order.proto",
                "src/shop/order.py",
                "src/shop/_gen/order/logic.py",
            ],
        ),
    ] {
        assert_eq!(run(at, Some((moment, stop))), None, "{at}");
        let shop = dir.path().join(at).join("shop");
        for file in gone {
            std::fs::remove_file(shop.join(file)).unwrap();
        }
        let left = if shop.exists() {
            files_of(&shop)
        } else {
            Vec::new()
        };

        for (name, text) in &left {
            let empty = name.starts_with("src/shop/order") && text.contains("NotImplementedError");
            assert!(!empty, "{at}: {name}");
        }
        assert_eq!(run(at, None), Some(0), "{at}");
        assert_eq!(files_of(&shop), whole, "{at}");
    }
    assert_eq!(
        run("none", Some(("--descriptor_set_out", "exit 1"))),
        Some(32)
    );
    assert!(!dir.path().join("none/shop").exists());
}

/// Why: whoever has a file where the example would have one wrote it, and it is not to be
/// taken from him, nor added to, whether the example comes to something or not.
#[test]
fn a_file_that_was_there_is_not_the_examples() {
    let dir = TestDir::new("angzarr-cli-python-mine");
    let (readme, test) = (
        dir.path().join("shop/README.md"),
        dir.path().join("shop/tests/test_order.py"),
    );
    disk::write(&readme, "mine\n");
    disk::write(&test, "mine\n");
    let line = ["scaffold", "app", "shop", "--lang", "python"];
    let fails = dir.path().join("fails");
    disk::write_script(&fails, "exit 1");
    for protoc in [Some(&fails), None] {
        let mut command = angzarr(dir.path(), &line);
        let command = with_tools(dir.path(), &mut command);
        if let Some(protoc) = protoc {
            command.env("PROTOC", protoc);
        }
        let (exit, _, err) = ended(command);
        assert_eq!(exit == Some(0), protoc.is_none(), "{err}");
        assert_eq!(
            (disk::read(&readme), disk::read(&test)),
            ("mine\n".into(), "mine\n".into())
        );
        let src = dir.path().join("shop/src");
        assert_eq!(src.exists(), protoc.is_none());
    }
}

/// Why: the example is the first code of angzarr's that a Python author reads and runs; one
/// that is not code, or that says a name which is not there, is the last one. It is read
/// and put together here, as what the generator writes is; it runs weekly.
#[test]
fn the_example_is_code_of_the_names_that_it_has() {
    let dir = TestDir::new("angzarr-cli-python-example");
    let line = ["scaffold", "app", "my-shop", "--lang", "python"];
    let (exit, _, err) = ended(with_tools(dir.path(), &mut angzarr(dir.path(), &line)));
    assert_eq!(exit, Some(0), "{err}");
    std::fs::remove_dir_all(dir.path().join("bin")).unwrap();
    let checks = Path::new(env!("CARGO_MANIFEST_DIR")).join("../angzarr-codegen/tests");
    for check in ["python_check/names.py", "python_check/run.py"] {
        let mut python = Command::new("python3");
        let python = python.arg("-I").arg(checks.join(check)).arg(dir.path());
        let (exit, wrong, err) = ended(python);
        assert_eq!((exit, (wrong + &err).trim()), (Some(0), ""), "{check}");
    }
}

/// Why: whoever says where his protos are has his own application written, without the name
/// of each, and never the example beside them; a folder without any is a slip in its name.
#[test]
fn a_folder_of_protos_is_an_application_of_these() {
    let dir = workspace();
    let run = |line: &str| {
        let line: Vec<&str> = line.split(' ').collect();
        ended(with_tools(dir.path(), &mut angzarr(dir.path(), &line)))
    };
    let (exit, _, err) = run("scaffold app till --lang python -I protos");
    assert_eq!(exit, Some(0), "{err}");
    let read = |path: &str| disk::read(&dir.path().join("till").join(path));
    let config = read("angzarr.yaml");
    assert!(
        config.contains("till, wallet]") && !config.contains("order"),
        "{config}"
    );
    let again = format!("--missing -I ../protos {}", sorted(PROTOS).join(" "));
    assert!(read("README.md").contains(&again), "{}", read("README.md"));
    assert!(!dir.path().join("till/proto").exists());
    std::fs::create_dir(dir.path().join("empty")).unwrap();
    for none in ["proto", "empty"] {
        let (exit, _, err) = run(&format!(
            "--format text scaffold app shop --lang python -I {none}"
        ));
        assert_eq!(exit, Some(48), "{err}");
        let told = format!("{none} has no .proto file");
        assert!(err.contains(&told) && !err.contains("build.rs"), "{err}");
        assert!(!dir.path().join("shop").exists());
    }
}

fn sorted<'a>(names: &[&'a str]) -> Vec<&'a str> {
    let mut names = names.to_vec();
    names.sort_unstable();
    names
}

/// Why: the example's folders are gone from `_gen` with it. One that stays, empty or with
/// what Python compiled, is a package that reads as a component still there.
#[test]
fn nothing_of_the_example_stays_once_it_is_replaced() {
    let dir = workspace();
    let run = |line: &str| {
        let line: Vec<&str> = line.split(' ').collect();
        let (exit, _, err) = ended(with_tools(dir.path(), &mut angzarr(dir.path(), &line)));
        assert_eq!(exit, Some(0), "{err}");
    };
    run("scaffold app shop --lang python");
    let shop = dir.path().join("shop");
    disk::write(&shop.join("src/shop/_gen/order/__pycache__/x.pyc"), "x");
    for gone in ["angzarr.yaml", "src/shop/__main__.py"] {
        std::fs::remove_file(shop.join(gone)).unwrap();
    }
    run("scaffold app --lang python --dir shop -I protos");
    let folders = std::fs::read_dir(shop.join("src/shop/_gen")).unwrap();
    let folders = folders.map(|entry| entry.unwrap().file_name().into_string().unwrap());
    let left: Vec<String> = folders.filter(|name| name.starts_with("order")).collect();
    assert!(left.is_empty(), "{left:?}");
    assert!(shop.join("src/shop/_gen/wallet/domain.py").exists());
}

/// Why: a program that is not there is told by where to get it: an author who starts with
/// Python has heard of neither.
#[test]
fn a_program_that_is_not_there_is_told_with_its_address() {
    let dir = workspace();
    let tools = dir.path().join("tools");
    std::fs::create_dir(&tools).unwrap();
    let path = std::env::var_os("PATH").unwrap();
    let mut protoc = std::env::split_paths(&path).map(|at| at.join("protoc"));
    let protoc = protoc.find(|at| at.exists()).unwrap();
    std::os::unix::fs::symlink(protoc, tools.join("protoc")).unwrap();
    let told = |address: &str| {
        let line = [
            "--format", "text", "scaffold", "app", "shop", "--lang", "python",
        ];
        let mut command = angzarr(dir.path(), &line);
        let (_, _, err) = ended(command.env("PATH", &tools));
        assert!(err.contains(address), "{err}");
    };
    told("https://docs.astral.sh/uv/");
    std::fs::remove_file(tools.join("protoc")).unwrap();
    told("https://protobuf.dev/installation/");
}

/// Why: a folder without a proto has no application to write anew, and a line that names
/// none does not ask for the example: it would write one into the author's home.
#[test]
fn a_python_application_without_a_proto_or_a_name_is_refused() {
    let dir = TestDir::new("angzarr-cli-python-nothing");
    let line = ["scaffold", "app", "--lang", "python", "--format", "text"];
    let (exit, _, err) = ended(&mut angzarr(dir.path(), &line));
    assert_eq!(exit, Some(48), "{err}");
    assert!(
        err.contains("angzarr scaffold app shop --lang python"),
        "{err}"
    );
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

/// Why (ruling 805): a line without a language is told what to say, in the words that it
/// is to be said in; and a name that no part has, which there are.
#[test]
fn what_is_said_wrong_of_a_language_is_told_with_what_to_say() {
    let dir = workspace();
    let list = "say --lang python or --lang rust, and with rust --lang <name>=python for each \
                component in Python";
    let from = "--format text -I protos";
    for (line, told) in [
        (format!("scaffold app {from}"), list),
        (format!("scaffold components {from}"), list),
        (format!("scaffold app --lang go {from}"), list),
        (
            format!("scaffold app --lang python --lang wallet=rust {from}"),
            "\"wallet\"",
        ),
        (
            format!("scaffold app --lang python --domain-crate words {from}"),
            "--domain-crate",
        ),
        (
            format!("scaffold app --lang rust --missing {from}"),
            "--missing",
        ),
        (
            format!("scaffold components --lang python {from}"),
            "`scaffold app --lang python`",
        ),
        ("scaffold app --lang rust --format text".to_string(), "-I"),
        (
            format!("scaffold app --lang python {from} shop store"),
            "shop and store",
        ),
        (
            format!("scaffold app --lang rust --lang nobody=python {from}"),
            "wallet",
        ),
        (
            format!("scaffold app --lang rust --lang nobody=rust {from}"),
            "wallet",
        ),
    ] {
        let (exit, _, err) = ended(&mut over_protos(dir.path(), &line));
        assert_eq!(exit, Some(48), "{line}: {err}");
        assert!(err.contains(told), "{line}: {err}");
    }
    assert!(
        !dir.path().join("Cargo.toml").exists(),
        "nothing is written"
    );
}

/// angzarr's own protos come from this program's copy, or from an include of their own beside
/// the author's, as the help says.
#[test]
fn a_python_project_takes_angzarrs_protos_from_either_place() {
    let dir = workspace();
    let spec = angzarr_project::proto_dir();
    let spec = format!(" -I {}", spec.display());
    for (project, more) in [("alone", ""), ("beside", spec.as_str())] {
        let line =
            format!("scaffold python -I protos{more} --component wallet --dir {project} --no-lock");
        let (exit, _, err) = ended(&mut over_protos(dir.path(), &line));
        assert_eq!(exit, Some(0), "{project}: {err}");
        let messages = format!("{project}/src/angzarr_wallet/_gen/buyin/v1/wallet_pb2.py");
        let messages = disk::read(&dir.path().join(messages));
        assert!(messages.contains("angzarr.proto"), "{messages}");
    }
}

/// What the command starts is an application that builds and runs, with the angzarr it
/// pins: a user's first `cargo build`, and the start after it. Weekly: it compiles angzarr's crates
/// from their pinned commit.
#[test]
#[ignore = "builds an application at angzarr's pinned commit: slow, and needs github.com"]
fn a_scaffolded_application_builds_and_runs() {
    let dir = workspace();
    scaffolded(dir.path(), "");
    let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/local-apps");
    let mut build = Command::new(env!("CARGO"));
    build
        .args(["build", "--quiet"])
        .current_dir(dir.path().join("shop"))
        .env("CARGO_TARGET_DIR", target);
    let (exit, _, err) = ended(&mut build);
    assert_eq!(exit, Some(0), "{err}");
    starts_and_stops(&dir.path().join("shop"), "shop");
}

/// Why: the first thing that an author in Python does is `angzarr scaffold app shop --lang
/// python` and then the tests that it wrote. They start the application whole, send it
/// commands by the generated client, and read what its projector and its reactor made of
/// them, and what the clock did: each part of it is tested alone elsewhere.
#[test]
#[ignore = "needs uv and the network, and builds angzarr-app"]
fn the_python_application_that_the_scaffold_writes_passes_its_own_tests() {
    let dir = TestDir::new("angzarr-cli-python-shop");
    let line = ["scaffold", "app", "shop", "--lang", "python"];
    let (exit, _, err) = ended(&mut angzarr(dir.path(), &line));
    assert_eq!(exit, Some(0), "{err}");
    let mut build = Command::new(env!("CARGO"));
    let build = build
        .args(["build", "--quiet", "--package", "angzarr-app-program"])
        .current_dir(env!("CARGO_MANIFEST_DIR"));
    let (exit, _, err) = ended(build);
    assert_eq!(exit, Some(0), "{err}");
    let here = Path::new(env!("CARGO_BIN_EXE_angzarr")).parent().unwrap();
    let path = std::env::var_os("PATH").unwrap();
    let all = std::iter::once(here.to_path_buf()).chain(std::env::split_paths(&path));
    let mut tests = Command::new("uv");
    let tests = tests
        .args(["run", "--locked", "pytest"])
        .current_dir(dir.path().join("shop"))
        .env("PATH", std::env::join_paths(all).unwrap())
        .env_remove("VIRTUAL_ENV");
    let (_, told, err) = ended(tests);
    assert!(told.contains("13 passed"), "{told}{err}");

    // As the README has a release made, its version is the one that is reported.
    for (line, says) in [
        ("version --bump minor", "0.2.0"),
        ("run --locked python -c", "0.2.0"),
    ] {
        let mut uv = Command::new("uv");
        uv.args(line.split(' '));
        if line.ends_with("-c") {
            uv.arg(
                "from shop._gen.order._descriptor import DESCRIPTOR as d; print(d.program_version)",
            );
        }
        let uv = uv
            .current_dir(dir.path().join("shop"))
            .env_remove("VIRTUAL_ENV");
        let (_, told, err) = ended(uv);
        assert!(told.contains(says), "{line}: {told}{err}");
    }
}
