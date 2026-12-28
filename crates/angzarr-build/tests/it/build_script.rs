//! `angzarr_build::generate`, as a build script calls it: with Cargo's environment, and
//! what it prints read by Cargo. Each test runs in a process of its own (`alone`), as
//! that environment is the process's.

use std::path::Path;
use std::process::Command;

use angzarr_build::{BuildError, Generation};

use crate::alone::alone;
use crate::disk;
use crate::project::{Project, order};

/// Set in the process whose output is read.
const CHILD: &str = "ANGZARR_BUILD_SCRIPT_CHILD";

/// A crate `shop` of one aggregate.
fn shop() -> Project {
    let project = Project::new();
    let order = order("", "");
    project.proto("shop", "shop/v1/shop.proto", "shop.v1", &order);
    disk::create_dir_all(project.path("out")).unwrap();
    project
}

/// The environment that Cargo runs the build script of `project`'s shop in.
fn environment(project: &Project) -> Vec<(&'static str, String)> {
    vec![
        ("OUT_DIR", project.path("out").display().to_string()),
        (
            "CARGO_MANIFEST_DIR",
            project.path("shop").display().to_string(),
        ),
        ("CARGO_PKG_NAME", "shop".to_string()),
        ("CARGO_PKG_VERSION", "4.5.6".to_string()),
        ("CARGO_MANIFEST_LINKS", "shop".to_string()),
    ]
}

/// This test binary run for the test `name` alone, as a build script in `environment`:
/// each line that it printed for Cargo.
fn printed(name: &str, environment: Vec<(&str, String)>) -> Vec<String> {
    let ran = Command::new(std::env::current_exe().unwrap())
        .args([name, "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD, "1")
        .envs(environment)
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&ran.stdout);
    let err = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success(), "{out}{err}");
    let told = out
        .lines()
        .filter_map(|line| Some(&line[line.find("cargo:")?..]));
    told.map(str::to_string).collect()
}

/// Why: the call takes no argument, so all that it needs is Cargo's to say, and all
/// that Cargo needs is printed: when to run it again, protoc's own path included, and
/// what the crates that depend on this one are told.
#[test]
fn the_call_generates_the_crate_that_cargo_runs_it_for() {
    if std::env::var_os(CHILD).is_some() {
        return angzarr_build::generate().unwrap();
    }
    let project = shop();
    let told = printed(
        "build_script::the_call_generates_the_crate_that_cargo_runs_it_for",
        environment(&project),
    );
    let source = disk::read_to_string(project.path("out/angzarr.rs")).unwrap();
    assert!(source.contains("pub fn register_order<"), "{source}");
    assert!(source.contains("4.5.6"), "{source}");
    let rerun = project.path("shop/proto").display().to_string();
    let protos = project.path("out/proto").display().to_string();
    for line in [
        format!("cargo:rerun-if-changed={rerun}"),
        "cargo:rerun-if-env-changed=PROTOC".to_string(),
        format!("cargo::metadata=ANGZARR_PROTOS={protos}"),
        "cargo::metadata=ANGZARR_PACKAGES=shop.v1=::shop::wire=::shop::domain".to_string(),
    ] {
        assert!(told.contains(&line), "{line}: {told:?}");
    }
}

/// Why: Cargo refuses the metadata of a crate with no `links` key, and the crate would
/// not build for something that it never asked for.
#[test]
fn a_crate_without_a_links_key_hands_nothing_on() {
    if std::env::var_os(CHILD).is_some() {
        return angzarr_build::generate().unwrap();
    }
    let project = shop();
    let mut environment = environment(&project);
    environment.retain(|(key, _)| *key != "CARGO_MANIFEST_LINKS");
    let name = "build_script::a_crate_without_a_links_key_hands_nothing_on";
    let told = printed(name, environment);
    assert!(!told.is_empty());
    assert!(
        told.iter().all(|line| !line.contains("metadata")),
        "{told:?}"
    );
}

/// Why: a host that drives the generation itself hands it all that it uses. One that
/// read `PROTOC` or the crate's version, or printed for Cargo, would run another
/// protoc than the host's, name another version, and talk to a Cargo that is not there.
#[test]
fn the_seam_reads_no_environment_and_prints_nothing() {
    if std::env::var_os(CHILD).is_some() {
        let made = shop().generate("shop", &[]);
        assert!(made.source.contains("1.2.3"), "{}", made.source);
        assert!(!made.source.contains("9.9.9"), "{}", made.source);
        return;
    }
    let misleading = vec![
        ("PROTOC", "/nonexistent/protoc".to_string()),
        ("CARGO_PKG_VERSION", "9.9.9".to_string()),
    ];
    let name = "build_script::the_seam_reads_no_environment_and_prints_nothing";
    assert_eq!(printed(name, misleading), [""; 0]);
}

/// Why: an empty or a relative `OUT_DIR` puts the generated file wherever the process
/// happens to run, a test's crate for one.
#[test]
fn an_out_dir_that_is_not_absolute_is_refused_and_nothing_is_written() {
    let name = "::an_out_dir_that_is_not_absolute_is_refused_and_nothing_is_written";
    alone(&format!("{}{name}", module_path!()), || {
        let project = shop();
        for (key, value) in environment(&project) {
            // SAFETY: this process runs this test alone; nothing else reads the
            // environment.
            unsafe { std::env::set_var(key, value) };
        }
        for value in ["", "out/relative"] {
            // SAFETY: as above.
            unsafe { std::env::set_var("OUT_DIR", value) };
            let path = value.to_string();
            let refused = Generation::new().generate();
            assert_eq!(refused, Err(BuildError::OutDirNotAbsolute { path }));
            let here = Path::new(env!("CARGO_MANIFEST_DIR"));
            assert!(!disk::exists(here.join(value).join("angzarr.rs")));
        }
    });
}
