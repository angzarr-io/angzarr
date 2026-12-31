//! The file side of `angzarr scaffold app`: the host config, main.rs, the
//! driver and each in-process component's first implementation written once
//! and never overwritten, build.rs rewritten every run from the protos and
//! the host config on disk, a refused config writing nothing;
//! and what the build of such an application generates.

use std::path::{Path, PathBuf};

use angzarr_build::{
    AppSeed, BuildError, DomainCrate, Includes, Protoc, RetrySeed, Scaffolded, app_scaffold_into,
    lint_app,
};
use angzarr_codegen::{AppError, AppLint, CodegenError, Exposure};
use coded_diagnostic::Diagnostic;

use test_dir::TestDir;

use crate::project::Project;

/// The real filesystem the tests' paths are on, a relative one resolved
/// against the crate's directory (Cargo's working directory for a test).
fn real_fs() -> file_system::Os {
    file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap()
}

const BUYIN: &[&str] = &[
    "buyin/v1/wallet.proto",
    "buyin/v1/buy_in.proto",
    "buyin/v1/policies.proto",
];
const SHOP: &[&str] = &["shop/v1/shop.proto"];
const APP_FILES: &[&str] = &[
    "Cargo.toml",
    "angzarr.yaml",
    "build.rs",
    "src/driver.rs",
    "src/lib.rs",
    "src/main.rs",
];

fn fixtures() -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../angzarr-codegen/tests/fixtures")
        .display()
        .to_string()
}

/// A fresh, empty directory.
fn empty_dir() -> TestDir {
    TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-app-test"))
}

/// A fresh directory for protoc's work, the host's to give.
fn scratch() -> TestDir {
    TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-app-scratch"))
}

fn seed() -> AppSeed {
    AppSeed {
        name: "buyin".to_string(),
        includes: vec!["proto".to_string()],
        languages: Vec::new(),
        expose: Vec::new(),
        retry: RetrySeed::default(),
        in_memory: true,
        angzarr_build: None,
        domain: None,
    }
}

/// [`seed`], of an application that needs a host config: it says how often a race is run
/// again.
fn configured() -> AppSeed {
    AppSeed {
        retry: RetrySeed {
            max_retries: Some(3),
            max_race_runs: None,
        },
        ..seed()
    }
}

fn scaffold(root: &Path, protos: &[&str], seed: &AppSeed) -> Vec<Scaffolded> {
    app_scaffold_into(
        &real_fs(),
        root,
        protos,
        &Protoc {
            includes: Includes::embedded(&[&fixtures()]),
            scratch: &scratch(),
            program: Path::new("protoc"),
        },
        seed,
    )
    .unwrap()
}

/// Each file's action, by its path under `root`, sorted by path.
fn actions(root: &Path, done: &[Scaffolded]) -> Vec<(String, &'static str)> {
    let mut out: Vec<(String, &'static str)> = done
        .iter()
        .map(|d| {
            let (path, action) = match d {
                Scaffolded::Created(p) => (p, "created"),
                Scaffolded::Completed { path, .. } => (path, "completed"),
                Scaffolded::Regenerated(p) => (p, "regenerated"),
                Scaffolded::Kept { path, .. } => (path, "kept"),
                Scaffolded::Obsolete(p) => (p, "obsolete"),
                Scaffolded::Deleted(p) => (p, "deleted"),
            };
            let rel = path.strip_prefix(root).unwrap_or(path);
            (rel.display().to_string(), action)
        })
        .collect();
    out.sort();
    out
}

fn all(action: &'static str) -> Vec<(String, &'static str)> {
    APP_FILES.iter().map(|p| (p.to_string(), action)).collect()
}

fn read(root: &Path, path: &str) -> String {
    crate::disk::read_to_string(root.join(path)).unwrap_or_else(|e| panic!("{path}: {e}"))
}

/// The implementations a run wrote, by file name under `src`.
fn implementations(root: &Path, done: &[Scaffolded]) -> Vec<String> {
    actions(root, done)
        .into_iter()
        .filter_map(|(path, _)| path.strip_prefix("src/default_").map(str::to_string))
        .collect()
}

/// One run writes a project that builds: lib.rs declares a module for each
/// in-process component, and main.rs its driver, so a run that left their files to a second command
/// would leave a project that does not compile.
#[test]
fn scaffolding_an_app_writes_its_startup_and_each_module_it_declares() {
    let root = empty_dir();
    let done = actions(&root, &scaffold(&root, BUYIN, &configured()));
    assert!(done.iter().all(|(_, action)| *action == "created"));
    for path in APP_FILES {
        assert!(done.iter().any(|(written, _)| written == path), "{path}");
    }
    let sources = read(&root, "src/lib.rs") + &read(&root, "src/main.rs");
    let declared: Vec<String> = sources
        .lines()
        .filter_map(|line| line.trim_start_matches("pub ").strip_prefix("mod "))
        .filter_map(|line| line.strip_suffix(';'))
        .map(|module| format!("src/{module}.rs"))
        .collect();
    assert!(declared.len() > 2, "{sources}");
    for path in &declared {
        assert!(done.iter().any(|(written, _)| written == path), "{path}");
    }
    let sources = done.iter().filter(|(path, _)| path.starts_with("src/"));
    assert_eq!(
        sources.count(),
        declared.len() + 2,
        "lib.rs, main.rs and their modules"
    );
}

/// A run that stops part way (a full disk, a kill) is finished by the next
/// one, wherever it stopped: a lib.rs that declares a module with no file is a
/// project that neither compiles nor can be repaired by the command.
#[test]
fn a_run_cut_short_after_any_file_is_finished_by_the_next() {
    let root = empty_dir();
    // In the order they were written.
    let written: Vec<PathBuf> = (scaffold(&root, BUYIN, &configured()).into_iter())
        .map(|done| match done {
            Scaffolded::Created(path) => path,
            other => panic!("{other:?}"),
        })
        .collect();
    for done in 0..written.len() {
        for lost in &written[done..] {
            crate::disk::remove_file(lost).unwrap();
        }
        scaffold(&root, BUYIN, &configured());
        for path in &written {
            let there = crate::disk::exists(path);
            assert!(there, "{path:?}, a run cut short at {:?}", written[done]);
        }
    }
}

/// A link of the author's that points nowhere is not an absent file: written
/// over, the link they made would be gone and its target still missing.
#[test]
fn a_dangling_link_at_a_file_of_the_authors_is_refused_and_left() {
    let root = empty_dir();
    let link = root.join("angzarr.yaml");
    std::os::unix::fs::symlink("elsewhere/angzarr.yaml", &link).unwrap();
    let refused = app_scaffold_into(
        &real_fs(),
        &root,
        SHOP,
        &Protoc {
            includes: Includes::embedded(&[&fixtures()]),
            scratch: &scratch(),
            program: Path::new("protoc"),
        },
        &configured(),
    );
    let Err(BuildError::DanglingLink { path, target }) = &refused else {
        panic!("{refused:?}");
    };
    assert_eq!(path, &link.display().to_string());
    assert_eq!(target, "elsewhere/angzarr.yaml");
    assert!(file_system::Fs::read_link(&real_fs(), &link).is_ok());
    assert!(!crate::disk::exists(root.join("Cargo.toml")));
}

/// A component that a child process serves has no module in lib.rs, so no
/// Rust file is written for it: it would be a file nothing compiles.
#[test]
fn scaffolding_an_app_writes_no_implementation_of_a_childs_component() {
    let root = empty_dir();
    let remote = AppSeed {
        languages: vec![("wallet".to_string(), "python".to_string())],
        ..configured()
    };
    let written = implementations(&root, &scaffold(&root, BUYIN, &remote));
    assert!(written.contains(&"buy_in.rs".to_string()), "{written:?}");
    assert!(!written.contains(&"wallet.rs".to_string()), "{written:?}");
}

/// A first implementation is the user's to rename or delete: a run over an
/// application that has its main.rs does not bring it back, which nothing
/// would compile.
#[test]
fn rescaffolding_an_app_does_not_bring_back_an_implementation_its_author_deleted() {
    let root = empty_dir();
    scaffold(&root, BUYIN, &configured());
    crate::disk::remove_file(root.join("src/default_wallet.rs")).unwrap();
    let done = scaffold(&root, BUYIN, &configured());
    assert_eq!(implementations(&root, &done), Vec::<String>::new());
    assert!(!crate::disk::exists(root.join("src/default_wallet.rs")));
}

/// Why: an application whose author keeps it all in main.rs has no library, and wants
/// none: a run would add one that repeats his types, and that he then has to delete at
/// each run.
#[test]
fn rescaffolding_an_app_that_has_its_main_adds_no_library() {
    let root = empty_dir();
    scaffold(&root, SHOP, &seed());
    crate::disk::remove_file(root.join("src/lib.rs")).unwrap();
    let done = actions(&root, &scaffold(&root, SHOP, &seed()));
    let kept = ["Cargo.toml", "build.rs", "src/main.rs"];
    assert_eq!(done, kept.map(|path| (path.to_string(), "kept")));
    assert!(!crate::disk::exists(root.join("src/lib.rs")));
}

#[test]
fn rescaffolding_an_app_unchanged_keeps_every_file_byte_for_byte() {
    let root = empty_dir();
    scaffold(&root, SHOP, &configured());
    let before: Vec<String> = APP_FILES.iter().map(|p| read(&root, p)).collect();
    assert_eq!(
        actions(&root, &scaffold(&root, SHOP, &configured())),
        all("kept")
    );
    let after: Vec<String> = APP_FILES.iter().map(|p| read(&root, p)).collect();
    assert_eq!(before, after);
}

#[test]
fn rescaffolding_never_overwrites_the_users_files_and_rewrites_the_clis_build_script() {
    let root = empty_dir();
    scaffold(&root, SHOP, &configured());
    let config = read(&root, "angzarr.yaml").replace("max_retries: 3", "max_retries: 9");
    assert!(config.contains("max_retries: 9"), "{config}");
    let driver = "// mine\npub async fn drive(_: &angzarr_app::App) -> Result<(), Box<dyn std::error::Error>> { Ok(()) }\n";
    let main = format!("{}\nmod mine;\n", read(&root, "src/main.rs"));
    let lib = format!("{}\npub mod mine;\n", read(&root, "src/lib.rs"));
    crate::disk::write(root.join("angzarr.yaml"), &config).unwrap();
    crate::disk::write(root.join("src/driver.rs"), driver).unwrap();
    crate::disk::write(root.join("src/main.rs"), &main).unwrap();
    crate::disk::write(root.join("src/lib.rs"), &lib).unwrap();
    let build = read(&root, "build.rs");
    crate::disk::write(root.join("build.rs"), format!("{build}// edited\n")).unwrap();

    // A different seed changes nothing of a config that exists.
    let other = AppSeed {
        in_memory: false,
        retry: RetrySeed {
            max_retries: Some(1),
            max_race_runs: Some(std::num::NonZeroU32::MIN),
        },
        ..configured()
    };
    assert_eq!(
        actions(&root, &scaffold(&root, SHOP, &other)),
        [
            ("Cargo.toml".to_string(), "kept"),
            ("angzarr.yaml".to_string(), "kept"),
            ("build.rs".to_string(), "regenerated"),
            ("src/driver.rs".to_string(), "kept"),
            ("src/lib.rs".to_string(), "kept"),
            ("src/main.rs".to_string(), "kept"),
        ]
    );
    assert_eq!(read(&root, "src/lib.rs"), lib);
    assert_eq!(read(&root, "angzarr.yaml"), config);
    assert_eq!(read(&root, "src/driver.rs"), driver);
    assert_eq!(read(&root, "src/main.rs"), main);
    assert_eq!(read(&root, "build.rs"), build);
}

/// The build script is the CLI's: one without the generated marker (written
/// by hand in its place) is refused, never overwritten (item S, H1).
#[test]
fn a_build_script_without_the_marker_is_refused() {
    let root = empty_dir();
    scaffold(&root, SHOP, &configured());
    crate::disk::write(root.join("build.rs"), "// mine\nfn main() {}\n").unwrap();
    let refused = app_scaffold_into(
        &real_fs(),
        &root,
        SHOP,
        &Protoc {
            includes: Includes::embedded(&[&fixtures()]),
            scratch: &scratch(),
            program: Path::new("protoc"),
        },
        &configured(),
    );
    assert!(
        matches!(&refused, Err(BuildError::GeneratedUnmarked { path }) if path.ends_with("build.rs")),
        "{refused:?}"
    );
    assert_eq!(read(&root, "build.rs"), "// mine\nfn main() {}\n");
}

/// The application's library and its main are the user's, written once, the library
/// with a module per in-process component's implementation (item S Q7): an edit to
/// the config is followed by the build's generated layer, never by a rewrite of
/// either.
#[test]
fn the_library_is_written_once_with_the_in_process_implementations() {
    let root = empty_dir();
    scaffold(&root, BUYIN, &configured());
    let main = read(&root, "src/main.rs");
    let lib = read(&root, "src/lib.rs");
    for module in ["pub mod default_buy_in;", "pub mod default_wallet;"] {
        assert!(lib.contains(module), "{module}:\n{lib}");
    }
    assert!(
        lib.contains("angzarr_embedded::include_generated!();"),
        "{lib}"
    );
    let config = read(&root, "angzarr.yaml").replace(
        "  - name: buyin\n    kind: aggregate\n    language: rust\n",
        "  - name: buyin\n    kind: aggregate\n    language: python\n    \
         entry: [angzarr-buyin]\n",
    );
    assert_ne!(config, read(&root, "angzarr.yaml"));
    crate::disk::write(root.join("angzarr.yaml"), &config).unwrap();
    scaffold(&root, BUYIN, &configured());
    assert_eq!(read(&root, "src/main.rs"), main);
    assert_eq!(read(&root, "src/lib.rs"), lib);
}

/// A manifest is the user's: its pins that are not this CLI's are
/// reported, and it is never edited (item S Q8).
#[test]
fn a_manifests_drifted_pin_is_reported_and_the_manifest_kept() {
    let root = empty_dir();
    scaffold(&root, SHOP, &configured());
    let rev = angzarr_build::ANGZARR_EMBEDDED_REV;
    let manifest = read(&root, "Cargo.toml").replace(rev, "0123abcd");
    crate::disk::write(root.join("Cargo.toml"), &manifest).unwrap();
    let done = scaffold(&root, SHOP, &configured());
    let drift = done
        .iter()
        .find_map(|d| match d {
            Scaffolded::Kept { path, notes } if path.ends_with("Cargo.toml") => {
                Some(notes.drift.clone())
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("{done:?}"));
    assert!(
        drift
            .iter()
            .any(|d| d.dependency == "angzarr-embedded" && d.pinned == "0123abcd" && d.cli == rev),
        "{drift:?}"
    );
    assert_eq!(read(&root, "Cargo.toml"), manifest);
}

#[test]
fn a_config_with_lints_is_refused_and_nothing_is_written() {
    let root = empty_dir();
    let dealer = AppSeed {
        expose: vec![("dealer".to_string(), Exposure::Ip)],
        ..configured()
    };
    let refused = app_scaffold_into(
        &real_fs(),
        &root,
        BUYIN,
        &Protoc {
            includes: Includes::embedded(&[&fixtures()]),
            scratch: &scratch(),
            program: Path::new("protoc"),
        },
        &dealer,
    );
    assert!(
        matches!(
            &refused,
            Err(BuildError::Codegen(CodegenError::App(AppError::Refused { more, .. }))) if more.is_empty()
        ),
        "{refused:?}"
    );
    assert_eq!(crate::disk::entries(&root).unwrap().len(), 0);
}

/// A host config of the wallet, in this process, and the buy-in, in a child.
const WALLET_HERE: &str = "schema_version: 7
component:
  - name: wallet
    kind: aggregate
    language: rust
  - name: buyin
    kind: aggregate
    language: python
";

/// An application of `protos`, its host config `config` and its manifest `manifest`.
fn application(protos: &[&str], config: &str, manifest: &str) -> Project {
    let project = Project::new();
    project.fixtures("app", protos);
    project.put("app/angzarr.yaml", config);
    project.put("app/Cargo.toml", manifest);
    project
}

/// Why: an application's host config says what runs in it, and the build reads it from
/// beside the manifest, unasked. An aggregate that a child serves is only named, as
/// what a policy sends to: an adapter would name an implementation that is not here.
#[test]
fn a_host_config_says_what_is_registered_and_what_a_child_serves() {
    let project = application(BUYIN, WALLET_HERE, "[package]\nname = \"app\"\n");
    let made = project.generate("app", &[]);
    for named in [
        "pub struct Hold ",
        "`buyin.v1.BuyIn`, served by a child process",
        "`buyin.v1.Wallet`, delegating to",
        "pub wallet: crate::default_wallet::DefaultWallet",
        "pub table: crate::default_table::DefaultTable",
    ] {
        assert!(made.source.contains(named), "{named}: {}", made.source);
    }
    let child = "buy_in: crate::";
    assert!(!made.source.contains(child), "{}", made.source);
    for read in ["app/angzarr.yaml", "app/Cargo.toml"] {
        assert!(made.reruns_on(&project.path(read)), "{:?}", made.told);
    }
}

/// Why: an application may take its types from a crate that its manifest names, whoever
/// generates that crate; generated here too, they would be others.
#[test]
fn an_application_over_a_domain_crate_has_no_types_of_its_own() {
    let manifest = "[package]\nname = \"app\"\n\n[package.metadata.angzarr.domain]\n\
                    crate = \"buyin_proto\"\nwire = \"buyin_proto::v1\"\n";
    let project = application(BUYIN, WALLET_HERE, manifest);
    let made = project.generate("app", &[]).source;
    for named in [
        "\npub use buyin_proto::domain;\n",
        "\npub use buyin_proto::v1 as wire;\n",
        "impl<I: crate::domain::Wallet> ::angzarr_embedded::Register",
    ] {
        assert!(made.contains(named), "{named}: {made}");
    }
    assert!(!made.contains("pub struct Hold "), "{made}");
    let without = manifest.replace("wire = \"buyin_proto::v1\"\n", "");
    let project = application(BUYIN, WALLET_HERE, &without);
    let made = project.generate("app", &[]).source;
    assert!(!made.contains(" as wire;"), "{made}");
}

/// Why: a proto that the author adds is generated at the next build, not when he runs
/// the scaffold again: the build script of the common layout names none. Where
/// `proto/` holds others too, it names them.
#[test]
fn the_build_script_names_protos_where_the_directory_has_others() {
    let project = Project::new();
    project.fixtures("app", SHOP);
    let root = project.path("app");
    scaffold(&root, SHOP, &configured());
    let build = read(&root, "build.rs");
    assert!(build.contains("angzarr_build::generate()"), "{build}");
    project.fixtures("app", BUYIN);
    scaffold(&root, SHOP, &configured());
    let build = read(&root, "build.rs");
    assert!(build.contains(".proto(\"shop/v1/shop.proto\")"), "{build}");
}

#[test]
fn rescaffolding_follows_the_domain_crate_the_manifest_on_disk_names() {
    let root = empty_dir();
    scaffold(&root, SHOP, &configured());
    let manifest = read(&root, "Cargo.toml").replace(
        "\n[dependencies]\n",
        "\n[package.metadata.angzarr.domain]\ncrate = \"shop_proto\"\n\n[dependencies]\n",
    );
    crate::disk::write(root.join("Cargo.toml"), &manifest).unwrap();
    let done = scaffold(&root, SHOP, &configured());
    assert_eq!(
        actions(&root, &done),
        [
            ("Cargo.toml".to_string(), "kept"),
            ("angzarr.yaml".to_string(), "kept"),
            ("build.rs".to_string(), "regenerated"),
            ("src/driver.rs".to_string(), "kept"),
            ("src/lib.rs".to_string(), "kept"),
            ("src/main.rs".to_string(), "kept"),
        ]
    );
    assert!(read(&root, "build.rs").contains("are shop_proto's"));
    assert_eq!(read(&root, "Cargo.toml"), manifest);
    // A seed's domain crate does not rewrite the user's manifest.
    let over = AppSeed {
        domain: Some(DomainCrate {
            path: "other".to_string(),
            wire: None,
        }),
        ..configured()
    };
    scaffold(&root, SHOP, &over);
    assert!(!read(&root, "build.rs").contains("other"));
}

#[test]
fn a_config_that_cannot_be_read_is_an_error_not_a_new_config() {
    let root = empty_dir();
    crate::disk::create_dir_all(root.join("angzarr.yaml")).unwrap();
    let refused = app_scaffold_into(
        &real_fs(),
        &root,
        SHOP,
        &Protoc {
            includes: Includes::embedded(&[&fixtures()]),
            scratch: &scratch(),
            program: Path::new("protoc"),
        },
        &configured(),
    );
    assert!(matches!(refused, Err(BuildError::Io { .. })), "{refused:?}");
}

/// `lint_app` reads the host config at a path and lints it against the
/// components of the protos.
#[test]
fn lint_app_reads_the_config_file_and_reports_its_lints() {
    let root = empty_dir();
    let config = root.join("angzarr.yaml");
    crate::disk::write(
        &config,
        "schema_version: 7\ncomponent:\n  - name: ghost\n    kind: aggregate\n    language: rust\n",
    )
    .unwrap();
    let linted = lint_app(
        &real_fs(),
        &config,
        SHOP,
        &Protoc {
            includes: Includes::embedded(&[&fixtures()]),
            scratch: &scratch(),
            program: Path::new("protoc"),
        },
    )
    .unwrap();
    assert_eq!(
        linted.lints,
        [
            AppLint::UnknownComponent {
                name: "ghost".to_string(),
                kind: "aggregate".to_string()
            },
            AppLint::Unlisted {
                component: "carts".to_string(),
                kind: "COMPONENT_KIND_AGGREGATE".to_string(),
            },
        ]
    );
    assert!(matches!(
        lint_app(
            &real_fs(),
            &root.join("absent.yaml"),
            SHOP,
            &Protoc {
                includes: Includes::embedded(&[&fixtures()]),
                scratch: &scratch(),
                program: Path::new("protoc"),
            }
        ),
        Err(BuildError::Io { .. })
    ));
}

/// A config that does not load is named as the caller named it, and what is
/// wrong with it is said beside it: a directory may hold several.
#[test]
fn a_config_that_does_not_load_is_named_by_its_path_with_its_cause() {
    let root = empty_dir();
    let config = root.join("other.yaml");
    crate::disk::write(&config, "schema_version: 7\nbogus: 1\n").unwrap();
    let refused = lint_app(
        &real_fs(),
        &config,
        SHOP,
        &Protoc {
            includes: Includes::embedded(&[&fixtures()]),
            scratch: &scratch(),
            program: Path::new("protoc"),
        },
    )
    .expect_err("an unknown key");
    let said = format!("{refused}");
    assert!(said.contains(&config.display().to_string()), "{said}");
    let causes = refused.related();
    let [cause] = causes[..] else {
        panic!("{causes:?}");
    };
    assert!(cause.to_string().contains("bogus"), "{cause}");
}

/// An application of two aggregates and two reactors, whose host config lists the
/// first aggregate alone.
fn booking() -> crate::project::Made {
    let config = "schema_version: 7
component:
  - name: order
    kind: aggregate
    language: rust
";
    let protos = &["booking/v1/booking.proto"];
    application(protos, config, "[package]\nname = \"app\"\n").generate("app", &[])
}

/// Why: a component that is declared and that nothing runs is one that its author
/// waits for in vain. Whatever no child serves is a field of `Components`, listed or
/// not, so `main` does not build without it, and a start with one that angzarr.yaml
/// does not list is refused, but for a reactor, which that file need not list.
#[test]
fn an_application_of_a_host_config_gives_every_component_that_no_child_serves() {
    let made = booking();
    for (field, name) in [
        ("order", "Order"),
        ("stock", "Stock"),
        ("shipment_booker", "ShipmentBooker"),
        ("parcel_labeller", "ParcelLabeller"),
    ] {
        let given = format!("pub {field}: crate::default_{field}::Default{name},");
        assert!(made.source.contains(&given), "{given}: {}", made.source);
    }
    assert_eq!(made.warnings(), Vec::<&str>::new());
}

/// Why: a reactor need not be listed in angzarr.yaml, and could be left out of the new
/// application without a word. Its first implementation and its place in `main` are
/// written like any other's.
#[test]
fn a_scaffolded_application_has_its_reactors() {
    let root = empty_dir();
    let done = scaffold(&root, &["booking/v1/booking.proto"], &configured());
    let written = implementations(&root, &done);
    let all = [
        "order.rs",
        "parcel_labeller.rs",
        "shipment_booker.rs",
        "stock.rs",
    ];
    assert_eq!(written, all);
    let lib = read(&root, "src/lib.rs");
    let main = read(&root, "src/main.rs");
    for reactor in ["shipment_booker", "parcel_labeller"] {
        assert!(
            lib.contains(&format!("pub mod default_{reactor};")),
            "{lib}"
        );
        assert!(
            main.contains(&format!("{reactor}: default_{reactor}::")),
            "{main}"
        );
    }
}

/// Why (ruling 637): an application in Rust alone needs no host config. It is written
/// whole, each component's first implementation with it, and a second run leaves it as
/// it is and adds none.
#[test]
fn an_application_in_rust_alone_is_written_without_a_config() {
    let root = empty_dir();
    let done = actions(&root, &scaffold(&root, SHOP, &seed()));
    let files = [
        "Cargo.toml",
        "build.rs",
        "src/default_cart.rs",
        "src/lib.rs",
        "src/main.rs",
    ];
    assert_eq!(done, files.map(|path| (path.to_string(), "created")));
    let again = actions(&root, &scaffold(&root, SHOP, &seed()));
    let kept = ["Cargo.toml", "build.rs", "src/lib.rs", "src/main.rs"];
    assert_eq!(again, kept.map(|path| (path.to_string(), "kept")));
}

/// Why: Cargo reads the profiles of a workspace's root alone, and warns at every build of
/// those that a member has. So a new application inside a workspace gets none, however
/// deep it lies; one that the workspace leaves out, or that lies below a package that is
/// no workspace, is a root of its own and gets them.
#[test]
fn an_application_inside_a_workspace_gets_no_profiles() {
    let profiled = |above: &str, at: &str| {
        let root = empty_dir();
        crate::disk::write(root.join("Cargo.toml"), above).unwrap();
        scaffold(&root.join(at), SHOP, &seed());
        read(&root, &format!("{at}/Cargo.toml")).contains("[profile.")
    };
    let workspace = "[workspace]\nmembers = [\"games/*\"]\nexclude = [\"apart\", \"./aside\"]\n";
    assert!(!profiled(workspace, "shop"));
    assert!(!profiled(workspace, "games/rust/shop"));
    assert!(profiled(workspace, "apart/shop"));
    assert!(profiled(workspace, "aside/shop"));
    assert!(profiled("[package]\nname = \"above\"\n", "shop"));
}

/// Why: a crate that begins as a library (`cargo new --lib`), or whose programs are in
/// `src/bin`, keeps its lib.rs, and gets a main that takes from it what only the
/// scaffold's has. The lines that it lacks are told, or the main does not compile and
/// nobody says why; not those that are there, nor in a later run, where the main is the
/// author's too and may do without them.
#[test]
fn a_library_that_was_there_is_told_the_lines_that_the_new_main_needs() {
    let root = empty_dir();
    let mine = "//! Mine.\n\npub mod rules;\n// pub mod default_cart;\n";
    let lacks = |root: &Path| {
        let done = scaffold(root, SHOP, &seed());
        let kept = done.into_iter().find_map(|done| match done {
            Scaffolded::Kept { path, notes } if path.ends_with("src/lib.rs") => Some(notes),
            _ => None,
        });
        kept.expect("it is the author's").lacks
    };
    crate::disk::create_dir_all(root.join("src")).unwrap();
    crate::disk::write(root.join("src/lib.rs"), mine).unwrap();
    let both = [
        "angzarr_embedded::include_generated!();",
        "pub mod default_cart;",
    ];
    assert_eq!(lacks(&root), both);
    assert_eq!(read(&root, "src/lib.rs"), mine);
    assert_eq!(lacks(&root), Vec::<String>::new());

    crate::disk::remove_file(root.join("src/main.rs")).unwrap();
    let mine = format!("{mine}{}\n", both[0]);
    crate::disk::write(root.join("src/lib.rs"), mine).unwrap();
    assert_eq!(lacks(&root), both[1..]);
}

/// Why: the manifest that `cargo new` wrote is the author's too, and has nothing of
/// angzarr. What the new main, the generated code and build.rs need and it lacks is told,
/// each line below the heading of its table; not what he has in a form of his own, nor
/// in a later run, whose main may do without.
#[test]
fn a_manifest_that_was_there_is_told_the_dependencies_that_it_lacks() {
    let root = empty_dir();
    let mine = "[package]\nname = \"shop\"\n\n[dependencies]\n\
                prost.workspace = true\ntokio = \"1\"\n\n\
                [dependencies.angzarr-embedded]\npath = \"../angzarr\"\n";
    crate::disk::write(root.join("Cargo.toml"), mine).unwrap();
    let lacks = |root: &Path| {
        let done = scaffold(root, SHOP, &seed());
        let kept = done.into_iter().find_map(|done| match done {
            Scaffolded::Kept { path, notes } if path.ends_with("Cargo.toml") => Some(notes),
            _ => None,
        });
        kept.expect("it is the author's").lacks
    };
    let told = lacks(&root);
    let names: Vec<&str> = (told.iter())
        .map(|line| line.split(" = ").next().unwrap())
        .collect();
    let expected = [
        "[dependencies]",
        "angzarr-app",
        "angzarr-proto",
        "prost-types",
        "tracing-subscriber",
        "[dev-dependencies]",
        "angzarr-embedded",
        "[build-dependencies]",
        "angzarr-build",
    ];
    assert_eq!(names, expected, "{told:?}");
    assert!(told[6].contains("test-support"), "{told:?}");
    assert_eq!(read(&root, "Cargo.toml"), mine);
    assert_eq!(lacks(&root), Vec::<String>::new());
}

/// Why: whose domain layer an application uses is said in its manifest, whether it has
/// a host config or not. Passed over, it would have types of its own beside the crate's.
#[test]
fn an_application_without_a_config_uses_the_domain_crate_of_its_manifest() {
    let manifest = "[package]\nname = \"app\"\n\n[package.metadata.angzarr.domain]\n\
                    crate = \"buyin_proto\"\n";
    let project = Project::new();
    project.fixtures("app", BUYIN);
    project.put("app/Cargo.toml", manifest);
    let made = project.generate("app", &[]);
    let named = "\npub use buyin_proto::domain;\n";
    assert!(made.source.contains(named), "{}", made.source);
    assert!(!made.source.contains("pub struct Hold "), "{}", made.source);
    assert!(
        made.reruns_on(&project.path("app/Cargo.toml")),
        "{:?}",
        made.told
    );
}
