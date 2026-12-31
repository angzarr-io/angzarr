//! An angzarr-embedded application's startup, generated (`angzarr
//! scaffold app`): the host config and the driver the user's, written
//! once; build.rs and main.rs the CLI's, derived from the protos and the
//! host config on disk. Pinned by golden files (`tests/golden/app`), and
//! the host config's lints against the protos.
//!
//! The host config is `angzarr.yaml`, read through
//! angzarr-embedded-host-config, the schema angzarr-embedded-host runs:
//! stamped `schema_version`, `kind` required on every component, every
//! component listed by its name from the protos, unknown keys refused at
//! their key path.

use crate::common;

use angzarr_codegen::{
    ANGZARR_BUILD_GIT, ANGZARR_BUILD_REV, ANGZARR_EMBEDDED_GIT, ANGZARR_EMBEDDED_REV, AppError,
    AppLint, AppSeed, CodegenError, DomainCrate, Exposure, Owner, RetrySeed, ScaffoldFile,
    UseError, app, child_components, in_process_components, lint_app, remote_aggregates,
};
use coded_diagnostic::Diagnostic;
use common::*;

const GOLDEN: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden/app");

/// The blackjack example: its aggregates and the policies between them.
const BLACKJACK: &[&str] = &[
    "io/angzarr/examples/v1/table.proto",
    "io/angzarr/examples/v1/player.proto",
    "io/angzarr/examples/v1/policies.proto",
    "io/angzarr/examples/v1/wallet.proto",
    "io/angzarr/examples/v1/buy_in.proto",
];
/// The example's table, player and policies alone, what a config listing no
/// other component of it is judged against.
const TABLE_AND_PLAYER: &[&str] = &[BLACKJACK[0], BLACKJACK[1], BLACKJACK[2]];
const SHOP: &[&str] = &["shop/v1/shop.proto"];
const BARE: &[&str] = &["bare/v1/bare.proto"];

fn seed(name: &str) -> AppSeed {
    AppSeed {
        name: name.to_string(),
        includes: Vec::new(),
        languages: Vec::new(),
        expose: Vec::new(),
        retry: RetrySeed::default(),
        in_memory: false,
        angzarr_build: None,
        domain: None,
    }
}

/// [`seed`], of an application whose races are run again as often as its config says.
fn configured(name: &str) -> AppSeed {
    AppSeed {
        retry: RetrySeed {
            max_retries: Some(3),
            max_race_runs: None,
        },
        ..seed(name)
    }
}

/// What blackjack's e2e and examples-rust's `remote_player` hand-write:
/// the player a Python child, every other component in process, the store in
/// memory.
fn blackjack() -> AppSeed {
    AppSeed {
        languages: vec![("player".to_string(), "python".to_string())],
        in_memory: true,
        ..seed("blackjack")
    }
}

fn file<'a>(files: &'a [ScaffoldFile], path: &str) -> &'a ScaffoldFile {
    files
        .iter()
        .find(|f| f.path == path)
        .unwrap_or_else(|| panic!("no {path} among {:?}", paths(files)))
}

fn paths(files: &[ScaffoldFile]) -> Vec<&str> {
    let mut paths: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();
    paths.sort_unstable();
    paths
}

fn golden(app: &str, path: &str) -> String {
    crate::common::read_to_string(format!("{GOLDEN}/{app}/{path}")).unwrap()
}

/// The files of an application with a host config, and of one without.
const CONFIGURED: &[&str] = &[
    "Cargo.toml",
    "angzarr.yaml",
    "build.rs",
    "src/driver.rs",
    "src/lib.rs",
    "src/main.rs",
];
const ON_FILE: &[&str] = &["Cargo.toml", "build.rs", "src/lib.rs", "src/main.rs"];

/// Every file of `files`, which are those at `expected`, is `app`'s golden (rewritten
/// under `ANGZARR_BLESS`), and owned as the split says: the host config, the
/// manifest, lib.rs, main.rs and the driver the user's, build.rs the CLI's (item S
/// Q7).
fn assert_golden(app: &str, files: &[ScaffoldFile], expected: &[&str]) {
    assert_eq!(paths(files), expected);
    for f in files {
        let owner = match f.path.as_str() {
            "build.rs" => Owner::Generated,
            _ => Owner::User,
        };
        assert_eq!(f.owner, owner, "{}", f.path);
        if std::env::var_os("ANGZARR_BLESS").is_some() {
            let path = format!("{GOLDEN}/{app}/{}", f.path);
            crate::common::create_dir_all(std::path::Path::new(&path).parent().unwrap()).unwrap();
            crate::common::write(&path, &f.source).unwrap();
            continue;
        }
        assert_eq!(f.source, golden(app, &f.path), "{}", f.path);
    }
}

/// Why (ruling 637): an application written in Rust alone has nothing to say that
/// `main` does not say. It is a manifest, a build script and a `main`, and no
/// angzarr.yaml.
#[test]
fn an_application_in_rust_alone_is_started_by_its_main_and_has_no_config() {
    let files = app(&descriptors(SHOP), SHOP, &seed("shop"), None, None, false).unwrap();
    assert_golden("shop", &files, ON_FILE);
    let memory = AppSeed {
        in_memory: true,
        ..seed("shop")
    };
    let files = app(&descriptors(SHOP), SHOP, &memory, None, None, false).unwrap();
    let main = &file(&files, "src/main.rs").source;
    assert!(main.contains("angzarr_app::in_memory()\n"), "{main}");
    assert!(!main.contains("on_file"), "{main}");
}

/// Why (ruling 787): the file that an author writes his first command in names the one form
/// that a command is sent in, by the generated client, and no book that he fills in himself.
#[test]
fn a_driver_and_a_main_name_the_client_that_a_command_is_sent_by() {
    let to = "`CartClient::new(app)`, then the function named after\n{doc} the command, \
              a step for each of its fields, and `send(id)`.";
    let sources = [
        (seed("shop"), "src/main.rs", "///"),
        (configured("shop"), "src/driver.rs", "//!"),
    ];
    for (seed, path, doc) in sources {
        let files = app(&descriptors(SHOP), SHOP, &seed, None, None, false).unwrap();
        let source = &file(&files, path).source;
        assert!(source.contains(&to.replace("{doc}", doc)), "{source}");
        assert!(!source.contains("handle(book)"), "{source}");
    }
}

/// Why: what only angzarr.yaml can say needs one: a component in another language, one
/// that is reached from outside, how often a race is run again. So does an application
/// that has one already.
#[test]
fn an_application_that_needs_a_config_or_has_one_gets_the_form_with_it() {
    let python = AppSeed {
        languages: vec![("bare".to_string(), "python".to_string())],
        ..seed("bare")
    };
    let files = app(&descriptors(BARE), BARE, &python, None, None, false).unwrap();
    assert_eq!(paths(&files), CONFIGURED);
    let seeds = [
        AppSeed {
            expose: vec![("carts".to_string(), Exposure::Loopback)],
            ..seed("shop")
        },
        configured("shop"),
    ];
    let mut config = String::new();
    for seeded in seeds {
        let files = app(&descriptors(SHOP), SHOP, &seeded, None, None, false).unwrap();
        assert_eq!(paths(&files), CONFIGURED, "{seeded:?}");
        config = file(&files, "angzarr.yaml").source.clone();
    }
    let there = app(
        &descriptors(SHOP),
        SHOP,
        &seed("shop"),
        Some(&config),
        None,
        false,
    );
    assert_eq!(paths(&there.unwrap()), CONFIGURED);
}

#[test]
fn the_mixed_blackjack_app_is_its_golden_rust_table_python_player_and_policies() {
    let files = app(
        &descriptors(BLACKJACK),
        BLACKJACK,
        &blackjack(),
        None,
        None,
        false,
    )
    .unwrap();
    assert_golden("blackjack", &files, CONFIGURED);
}

/// examples-rust's layout: the domain layer is a library crate's
/// (examples-proto), so the app generates none of its own.
fn examples_proto() -> DomainCrate {
    DomainCrate {
        path: "examples_proto".to_string(),
        wire: Some("examples_proto::v1".to_string()),
    }
}

#[test]
fn an_app_over_a_domain_crate_reuses_its_domain_layer_and_generates_none() {
    let seeded = AppSeed {
        domain: Some(examples_proto()),
        ..blackjack()
    };
    let files = app(
        &descriptors(BLACKJACK),
        BLACKJACK,
        &seeded,
        None,
        None,
        false,
    )
    .unwrap();
    assert_golden("blackjack-domain-crate", &files, CONFIGURED);
    let lib = &file(&files, "src/lib.rs").source;
    assert!(
        lib.contains("angzarr_embedded::include_generated!();"),
        "{lib}"
    );
    let manifest = &file(&files, "Cargo.toml").source;
    assert!(
        manifest.contains(
            "\n[package.metadata.angzarr.domain]\ncrate = \"examples_proto\"\nwire = \"examples_proto::v1\"\n"
        ),
        "{manifest}"
    );
}

/// Why: an app's wire types name io.angzarr.v1's messages (a `UUID` root
/// field, say) as angzarr-proto's, so a generated app whose protos use them
/// builds only when it depends on that crate directly (R9 found it in
/// surface-app). Every generated manifest depends on it, at the rev of the
/// angzarr-embedded crates it already takes, so it is never a second copy.
#[test]
fn a_generated_manifest_depends_on_angzarr_proto_at_the_embedded_rev() {
    let files = app(&descriptors(SHOP), SHOP, &seed("shop"), None, None, false).unwrap();
    let manifest = &file(&files, "Cargo.toml").source;
    let line = format!(
        "\nangzarr-proto = {{ git = \"{ANGZARR_EMBEDDED_GIT}\", rev = \"{ANGZARR_EMBEDDED_REV}\" }}\n"
    );
    assert!(manifest.contains(&line), "{manifest}");
}

/// The owner's ruling: a generated app is a workspace of its own, which
/// reads none of this repository's profiles, so its manifest carries the
/// same `dev` and `test` profiles as the root `Cargo.toml` (its own crate
/// unoptimised, every dependency at opt-level 2, built once and reused),
/// and no `release` profile, which is the app's own choice. Guards a
/// generated manifest that drifts from the root's profiles or sets release.
#[test]
fn a_generated_manifest_carries_the_roots_dev_and_test_profiles_and_no_release() {
    let files = app(&descriptors(SHOP), SHOP, &seed("shop"), None, None, false).unwrap();
    let manifest: toml::Table = file(&files, "Cargo.toml").source.parse().unwrap();
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../../Cargo.toml");
    let root: toml::Table = crate::common::read_to_string(root)
        .unwrap()
        .parse()
        .unwrap();
    let profiles = |table: &toml::Table| table.get("profile").and_then(|p| p.as_table()).cloned();
    let (generated, root) = (
        profiles(&manifest).expect("profiles"),
        profiles(&root).unwrap(),
    );
    for name in ["dev", "test"] {
        assert_eq!(generated.get(name), root.get(name), "the {name} profile");
    }
    let dependencies = |profile: &str| generated[profile]["package"]["*"]["opt-level"].clone();
    assert_eq!(dependencies("dev"), toml::Value::Integer(2));
    assert_eq!(dependencies("test"), toml::Value::Integer(2));
    assert!(
        !generated.contains_key("release"),
        "release is the app's own"
    );
}

#[test]
fn a_domain_crate_with_no_wire_path_is_named_without_one() {
    let seeded = AppSeed {
        domain: Some(DomainCrate {
            wire: None,
            ..examples_proto()
        }),
        ..blackjack()
    };
    let files = app(
        &descriptors(BLACKJACK),
        BLACKJACK,
        &seeded,
        None,
        None,
        false,
    )
    .unwrap();
    let manifest = &file(&files, "Cargo.toml").source;
    assert!(
        manifest.contains("\n[package.metadata.angzarr.domain]\ncrate = \"examples_proto\"\n\n"),
        "{manifest}"
    );
}

/// Why: an author adds a proto to `proto/` and the next build has it: the build script
/// of the common layout is one call that names nothing. Protos kept elsewhere, or among
/// others, are named, with the directories they are in.
#[test]
fn a_build_script_names_protos_only_where_they_are_not_all_that_proto_holds() {
    let set = descriptors(SHOP);
    let build = |includes: &[&str]| {
        let seeded = AppSeed {
            includes: includes.iter().map(|i| i.to_string()).collect(),
            ..seed("shop")
        };
        let files = app(&set, SHOP, &seeded, None, None, false).unwrap();
        file(&files, "build.rs").source.clone()
    };
    let body = "{\n    angzarr_build::generate()\n}\n";
    assert!(build(&[]).ends_with(body), "{}", build(&[]));
    let named = build(&["proto", "../protos"]);
    let body = "{\n    angzarr_build::Generation::new()\n        .include(\"../protos\")\n        \
                .proto(\"shop/v1/shop.proto\")\n        .generate()\n}\n";
    assert!(named.ends_with(body), "{named}");
}

#[test]
fn the_manifest_on_disk_names_the_domain_crate_not_the_seed() {
    let set = descriptors(BLACKJACK);
    let seeded = AppSeed {
        domain: Some(examples_proto()),
        ..blackjack()
    };
    let over = app(&set, BLACKJACK, &seeded, None, None, false).unwrap();
    let manifest = file(&over, "Cargo.toml").source.clone();
    // The user's manifest names the crate: the seed (none) is unused.
    let files = app(&set, BLACKJACK, &blackjack(), None, Some(&manifest), false).unwrap();
    // The manifest as this CLI would write it from the seed, which an
    // existing one's pins are judged against; the one on disk is kept.
    assert_eq!(
        file(&files, "Cargo.toml").source,
        file(
            &app(&set, BLACKJACK, &blackjack(), None, None, false).unwrap(),
            "Cargo.toml"
        )
        .source
    );
    assert_eq!(
        file(&files, "build.rs").source,
        file(&over, "build.rs").source
    );
    // And a manifest naming none generates the layer, whatever the seed.
    let plain = app(&set, BLACKJACK, &blackjack(), None, None, false).unwrap();
    let mine = file(&plain, "Cargo.toml").source.clone();
    let files = app(&set, BLACKJACK, &seeded, None, Some(&mine), false).unwrap();
    assert_eq!(
        file(&files, "build.rs").source,
        file(&plain, "build.rs").source
    );
}

#[test]
fn a_domain_crate_that_is_no_rust_path_or_a_manifest_that_does_not_read_is_refused() {
    let set = descriptors(BLACKJACK);
    for (path, wire) in [("examples-proto", None), ("examples_proto", Some("v1 x"))] {
        let seeded = AppSeed {
            domain: Some(DomainCrate {
                path: path.to_string(),
                wire: wire.map(str::to_string),
            }),
            ..blackjack()
        };
        let bad = wire.unwrap_or(path).to_string();
        assert_eq!(
            app(&set, BLACKJACK, &seeded, None, None, false),
            Err(CodegenError::App(AppError::DomainPath { path: bad }))
        );
    }
    for manifest in [
        "[package\n",
        "[package]\nname = \"x\"\n[package.metadata.angzarr.domain]\nwire = \"x\"\n",
        "[package]\nname = \"x\"\n[package.metadata.angzarr.domain]\ncrate = \"x\"\nwires = \"x\"\n",
    ] {
        let error = app(&set, BLACKJACK, &blackjack(), None, Some(manifest), false).unwrap_err();
        assert!(
            matches!(error, CodegenError::App(AppError::Manifest { .. })),
            "{manifest}"
        );
        // toml's text, verbatim, under the arg for a third party's text.
        let names: Vec<&str> = error.args().into_iter().map(|(name, _)| name).collect();
        assert_eq!(names, ["ext_err_txt"], "{manifest}");
    }
}

/// The config, its comments and blank lines dropped.
fn settings(toml: &str) -> Vec<&str> {
    toml.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .collect()
}

#[test]
fn the_generated_blackjack_config_is_the_one_its_e2e_hand_writes() {
    let files = app(
        &descriptors(BLACKJACK),
        BLACKJACK,
        &blackjack(),
        None,
        None,
        false,
    )
    .unwrap();
    // What the e2e hand-wrote, with every component listed, each with its
    // kind (the owner's config rulings): the player a Python child, the
    // rest in process.
    let hand = "schema_version: 7\
                \ncomponent:\
                \n  - name: table\
                \n    kind: aggregate\
                \n    language: rust\
                \n  - name: player\
                \n    kind: aggregate\
                \n    language: python\
                \n    dir: player\
                \n    entry: [angzarr-player]\
                \n  - name: wallet\
                \n    kind: aggregate\
                \n    language: rust\
                \n  - name: buy-in\
                \n    kind: aggregate\
                \n    language: rust\
                \n  - name: policy-table-wallet\
                \n    kind: policy\
                \n    language: rust\
                \n  - name: policy-table-player\
                \n    kind: policy\
                \n    language: rust\
                \n  - name: policy-player-table\
                \n    kind: policy\
                \n    language: rust\
                \n  - name: policy-table-buy-in\
                \n    kind: policy\
                \n    language: rust\
                \n  - name: policy-wallet-buy-in\
                \n    kind: policy\
                \n    language: rust\
                \n  - name: policy-buy-in-wallet\
                \n    kind: policy\
                \n    language: rust\
                \n  - name: policy-buy-in-table\
                \n    kind: policy\
                \n    language: rust\
                \nstore:\
                \n  in_memory: true\
                \n";
    assert_eq!(
        settings(&file(&files, "angzarr.yaml").source),
        settings(hand)
    );
    // examples-rust's remote_player: the same components, its `dir` an
    // environment variable's and its handshake a slow first `uv` run's. It
    // is a version-1 file, which reads as the current version: its stamp is
    // not a setting the generated one must share.
    let remote_player = "component:\
                         \n  - name: table\
                         \n    kind: aggregate\
                         \n    language: rust\
                         \n  - name: player\
                         \n    kind: aggregate\
                         \n    language: python\
                         \n    entry: [angzarr-player]\
                         \n";
    let generated = settings(&file(&files, "angzarr.yaml").source);
    for line in settings(remote_player) {
        assert!(generated.contains(&line), "{line}: {generated:?}");
    }
}

/// IoC audit F26: the seeded config's header tells the truth about which
/// files a run rewrites: build.rs alone, never main.rs, which is the
/// user's (as its owner says) and which a host may replace with its own
/// startup; main.rs says how.
#[test]
fn the_seeded_header_names_build_rs_alone_as_rewritten_and_main_says_how_to_replace_it() {
    let files = app(
        &descriptors(SHOP),
        SHOP,
        &configured("shop"),
        None,
        None,
        false,
    )
    .unwrap();
    let config = &file(&files, "angzarr.yaml").source;
    let header: String = config
        .lines()
        .take_while(|line| line.starts_with('#'))
        .map(|line| line.trim_start_matches('#').trim())
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        header.contains("each run rewrites build.rs alone"),
        "{header}"
    );
    assert!(
        header.contains("src/lib.rs and src/main.rs are written once and are yours"),
        "{header}"
    );
    assert!(!header.contains("regenerates"), "{header}");
    assert_eq!(file(&files, "src/main.rs").owner, Owner::User);
    assert_eq!(file(&files, "build.rs").owner, Owner::Generated);
    let lib = &file(&files, "src/lib.rs").source;
    let header: Vec<&str> = lib
        .lines()
        .map(|line| line.trim_start_matches("//! "))
        .collect();
    let header = header.join(" ");
    assert!(
        header.contains("give a new component to `Components` in main.rs too"),
        "{header}"
    );
}

/// Why (ruling 767): the library reads no environment, so an application hears its
/// variables only where its main hands them over; and by `vars_os`, as `vars` panics on
/// one that is not in UTF-8.
#[test]
fn every_generated_main_hands_the_environment_over() {
    let rust = || seed("shop");
    let memory = || AppSeed {
        in_memory: true,
        ..rust()
    };
    for (protos, seed, on) in [
        (BLACKJACK, blackjack(), "on_file(\"angzarr.yaml\")"),
        (SHOP, rust(), "on_file(\"angzarr.yaml\")"),
        (SHOP, memory(), "in_memory()"),
    ] {
        let files = app(&descriptors(protos), protos, &seed, None, None, false).unwrap();
        let main = &file(&files, "src/main.rs").source;
        let given = format!("angzarr_app::{on}\n        .env(std::env::vars_os())\n");
        assert!(main.contains(&given), "{main}");
    }
}

/// The generated main shuts the application down once its driver
/// returns, whether the driver succeeded or not, and awaits it: the
/// store is closed then, its write-ahead log checkpointed,
/// and the children stopped in order. A main that only drops the App
/// leaves the WAL unmerged and the store's close unawaited.
#[test]
fn the_generated_main_shuts_the_application_down_after_its_driver() {
    let files = app(
        &descriptors(BLACKJACK),
        BLACKJACK,
        &blackjack(),
        None,
        None,
        false,
    )
    .unwrap();
    let main = &file(&files, "src/main.rs").source;
    let driven = main.find("let done = driver::drive(&app).await;");
    let stopped = main.find("app.stop().await?;");
    let answered = main.find("    done\n}");
    assert!(
        driven.is_some() && driven < stopped && stopped < answered,
        "driven, then shut down, then answered:\n{main}"
    );
}

/// The generated main's own code, from its first function on, is the
/// buy-in app's `src/main.rs` to the letter, but for the components listed: that app is a member of this
/// workspace, compiled and run by its tests, so a change of the host's
/// interface that the template does not follow breaks the build here, not
/// an application's first one. (The generated application itself is built
/// only at a commit already on main, by an ignored test.)
#[test]
fn the_generated_main_is_code_this_workspace_compiles_and_runs() {
    let of = |main: &str| {
        let from = main.find("/// Starts the application").expect("its main");
        let main = main[from..].lines();
        // `field: default_field::DefaultField,`, and `::default()` where it has a state.
        let component = |line: &&str| line.contains(": default_") && line.ends_with(',');
        let kept: Vec<&str> = main.filter(|line| !component(line)).collect();
        kept.join("\n")
    };
    let files = app(
        &descriptors(BLACKJACK),
        BLACKJACK,
        &blackjack(),
        None,
        None,
        false,
    )
    .unwrap();
    let generated = of(&file(&files, "src/main.rs").source);
    let compiled = of(include_str!("../../../angzarr-build-buyin-app/src/main.rs"));
    assert_eq!(generated, compiled);
}

/// Why: the same for the form without a config, whose compiled and run copy is the
/// buy-in app's `src/on_file.rs`, all of it but what its `work` does.
#[test]
fn the_generated_main_without_a_config_is_code_this_workspace_compiles_and_runs() {
    const BUYIN: &[&str] = &[
        "buyin/v1/wallet.proto",
        "buyin/v1/buy_in.proto",
        "buyin/v1/policies.proto",
    ];
    // What the author's driver does in its `work`, and the lines between.
    let its = ["mod driver;", "driver::", "let _ = app;", "terminated()"];
    let of = |main: &str| {
        let from = main.find("\nuse ").expect("what it takes of the library");
        let main = main[from..].lines();
        let kept =
            main.filter(|line| !line.is_empty() && !its.iter().any(|one| line.contains(one)));
        kept.collect::<Vec<_>>().join("\n")
    };
    let seed = seed("angzarr-build-buyin-app");
    let files = app(&descriptors(BUYIN), BUYIN, &seed, None, None, false).unwrap();
    let generated = of(&file(&files, "src/main.rs").source);
    let compiled = include_str!("../../../angzarr-build-buyin-app/src/on_file.rs");
    assert_eq!(generated, of(compiled));
}

/// Why: a second program of the application's, and a test of the whole of it, reach its
/// types and its components only by a library. So those stand in `lib.rs`, and `main.rs`
/// takes them from there, by the name that Cargo gives the library, which is the
/// package's in the manifest that is there.
#[test]
fn the_types_and_the_components_are_a_librarys_which_the_main_uses() {
    let used = |seed: &AppSeed, manifest: Option<&str>| {
        let files = app(&descriptors(SHOP), SHOP, seed, None, manifest, false).unwrap();
        let lib = &file(&files, "src/lib.rs").source;
        let has = "angzarr_embedded::include_generated!();\n\npub mod default_cart;\n";
        assert!(lib.contains(has), "{lib}");
        let main = file(&files, "src/main.rs").source.clone();
        assert!(!main.contains("include_generated"), "{main}");
        assert!(!main.contains("pub mod"), "{main}");
        let line = main.lines().find(|line| line.starts_with("use "));
        line.expect("what it takes of the library").to_string()
    };
    let of = |library: &str| format!("use {library}::{{Components, default_cart}};");
    assert_eq!(used(&seed("Corner Shop"), None), of("corner_shop"));
    let mine = "[package]\nname = \"my-shop\"\n";
    assert_eq!(used(&seed("shop"), Some(mine)), of("my_shop"));
    let named = format!("{mine}\n[lib]\nname = \"till\"\n");
    assert_eq!(used(&seed("shop"), Some(&named)), of("till"));
}

/// Why: a part that no Python project can serve was found out only once the application
/// was written around it. The cart's state holds a time, which has no form in Python yet.
#[test]
fn a_seed_with_a_part_in_python_that_cannot_be_written_is_refused() {
    let seeded = AppSeed {
        languages: vec![("carts".to_string(), "python".to_string())],
        ..seed("shop")
    };
    let refused = app(&descriptors(SHOP), SHOP, &seeded, None, None, false);
    let unwritten = UseError::PythonTypeUnwritten {
        message: "shop.v1.CartState".to_string(),
        field: "opened_at".to_string(),
        type_name: "google.protobuf.Timestamp".to_string(),
    };
    assert_eq!(refused, Err(CodegenError::Use(unwritten)));
}

/// Why: where every component is a child process's, the program still starts them.
#[test]
fn a_main_without_a_component_of_its_own_takes_only_components() {
    let seeded = AppSeed {
        languages: vec![("bare".to_string(), "python".to_string())],
        ..seed("shop")
    };
    let files = app(&descriptors(BARE), BARE, &seeded, None, None, false).unwrap();
    let main = &file(&files, "src/main.rs").source;
    assert!(
        main.contains("\nuse shop::Components;\n\nmod driver;\n"),
        "{main}"
    );
}

/// Why: Cargo reads the profiles of a workspace's root alone, and warns of a member's.
/// What is in the workspace is all below it but what it leaves out, in the forms that
/// Cargo takes; a manifest without one leaves the question to those further up.
#[test]
fn a_member_of_a_workspace_has_no_profiles() {
    let files = app(&descriptors(SHOP), SHOP, &seed("shop"), None, None, true).unwrap();
    let manifest = &file(&files, "Cargo.toml").source;
    assert!(!manifest.contains("profile"), "{manifest}");
    let workspace = "[workspace]\nexclude = [\"apart\", \"./aside\"]\n";
    for (manifest, path, member) in [
        (workspace, "shop", Some(true)),
        (workspace, "apart/shop", Some(false)),
        (workspace, "aside", Some(false)),
        ("[workspace]\n", "shop", Some(true)),
        ("[package]\nname = \"above\"\n", "shop", None),
        ("no manifest", "shop", None),
    ] {
        let found = angzarr_codegen::workspace_member(manifest, std::path::Path::new(path));
        assert_eq!(found, member, "{path} below {manifest}");
    }
}

/// Why: a manifest that is its author's is told the dependencies that it lacks, each line
/// under the heading of its table; one that has them all, whichever way they are written,
/// is told nothing.
#[test]
fn a_manifest_is_told_the_dependencies_that_it_lacks_by_their_tables() {
    let fresh = "[package]\nname = \"a\"\n\n[dependencies]\n# Why.\nb = \"1\"\nc = \"1\"\n\n\
                 [build-dependencies]\nb = \"2\"\n[profile.dev]\ndebug = 0\n";
    let lacked = |mine: &str| angzarr_codegen::dependencies_lacked(fresh, mine).unwrap();
    assert_eq!(lacked(fresh), Vec::<String>::new());
    let all = ["[dependencies]", "b = \"1\"", "c = \"1\""];
    let build = ["[build-dependencies]", "b = \"2\""];
    assert_eq!(
        lacked("[package]\nname = \"z\"\n"),
        [&all[..], &build].concat()
    );
    let own = "[dependencies.b]\npath = \"b\"\n[dependencies.c]\nworkspace = true\n";
    assert_eq!(lacked(own), build);
    assert!(angzarr_codegen::dependencies_lacked(fresh, "no manifest").is_err());
}

#[test]
fn the_library_declares_only_the_in_process_components_implementations() {
    let files = app(
        &descriptors(BLACKJACK),
        BLACKJACK,
        &blackjack(),
        None,
        None,
        false,
    )
    .unwrap();
    let lib = &file(&files, "src/lib.rs").source;
    for module in [
        "pub mod default_table_aggregate;",
        "pub mod default_table_player_policy;",
        "pub mod default_player_table_policy;",
    ] {
        assert!(lib.contains(module), "{module}:\n{lib}");
    }
    // The player is the Python child's.
    let absent = "pub mod default_player_aggregate";
    assert!(!lib.contains(absent), "{absent}:\n{lib}");
}

#[test]
fn expose_and_the_retry_settings_seeded_are_emitted_and_the_unseeded_are_not() {
    let seeded = AppSeed {
        expose: vec![("table".to_string(), Exposure::Loopback)],
        retry: RetrySeed {
            max_retries: Some(5),
            max_race_runs: std::num::NonZeroU32::new(4),
        },
        ..blackjack()
    };
    let files = app(
        &descriptors(BLACKJACK),
        BLACKJACK,
        &seeded,
        None,
        None,
        false,
    )
    .unwrap();
    let config = &file(&files, "angzarr.yaml").source;
    assert!(
        config.contains(
            "  - name: table\n    kind: aggregate\n    language: rust\n    expose: loopback\n"
        ),
        "{config}"
    );
    assert!(
        config.contains("\nretry:\n  max_retries: 5\n  max_race_runs: 4\n"),
        "{config}"
    );
    let ip = AppSeed {
        expose: vec![("table".to_string(), Exposure::Ip)],
        ..blackjack()
    };
    let files = app(&descriptors(BLACKJACK), BLACKJACK, &ip, None, None, false).unwrap();
    let config = &file(&files, "angzarr.yaml").source;
    assert!(config.contains("    expose: ip\n"), "{config}");
    assert!(
        !config.contains("retry:"),
        "no retry key seeded, no table: the host's defaults: {config}"
    );

    let plain = app(
        &descriptors(BLACKJACK),
        BLACKJACK,
        &blackjack(),
        None,
        None,
        false,
    )
    .unwrap();
    let config = &file(&plain, "angzarr.yaml").source;
    assert!(
        !config.contains("expose") && !config.contains("retry:"),
        "{config}"
    );
}

#[test]
fn an_existing_config_is_the_input_the_generated_files_follow_not_the_seed() {
    // The user moved the table to a Go child of their own and kept the
    // player in Rust; the seed still says the player is Python.
    let mine = "schema_version: 7\
                \ncomponent:\
                \n  - name: table\
                \n    kind: aggregate\
                \n    language: go\
                \n    launch: [./bin/table]\
                \n  - name: player\
                \n    kind: aggregate\
                \n    language: rust\
                \n  - name: policy-table-player\
                \n    kind: policy\
                \n    language: rust\
                \n  - name: policy-player-table\
                \n    kind: policy\
                \n    language: rust\
                \n";
    let files = app(
        &descriptors(BLACKJACK),
        TABLE_AND_PLAYER,
        &blackjack(),
        Some(mine),
        None,
        false,
    )
    .unwrap();
    let config = file(&files, "angzarr.yaml");
    assert_eq!(config.owner, Owner::User);
    assert_eq!(config.source, mine, "the config on disk is passed through");
    let lib = &file(&files, "src/lib.rs").source;
    assert!(lib.contains("pub mod default_player_aggregate;"), "{lib}");
    assert!(!lib.contains("pub mod default_table_aggregate;"), "{lib}");
}

#[test]
fn generating_twice_from_the_same_inputs_is_byte_identical() {
    let set = descriptors(BLACKJACK);
    let first = app(&set, BLACKJACK, &blackjack(), None, None, false).unwrap();
    let config = file(&first, "angzarr.yaml").source.clone();
    let second = app(&set, BLACKJACK, &blackjack(), Some(&config), None, false).unwrap();
    assert!(!first.is_empty());
    assert_eq!(first, second);
}

#[test]
fn a_seed_naming_a_component_the_protos_lack_is_refused() {
    let seeded = AppSeed {
        languages: vec![("dealer".to_string(), "python".to_string())],
        ..blackjack()
    };
    assert_eq!(
        app(
            &descriptors(BLACKJACK),
            BLACKJACK,
            &seeded,
            None,
            None,
            false
        ),
        Err(CodegenError::App(AppError::NoSuchComponent {
            name: "dealer".to_string(),
            known: "table, player, wallet, buy-in, policy-table-wallet, policy-table-player, \
                    policy-player-table, policy-table-buy-in, policy-wallet-buy-in, \
                    policy-buy-in-wallet, policy-buy-in-table"
                .to_string(),
        }))
    );
}

#[test]
fn an_existing_config_with_lints_is_refused() {
    let mine = "schema_version: 7\
                \ncomponent:\
                \n  - name: dealer\
                \n    kind: aggregate\
                \n    language: rust\
                \n";
    let refused = app(
        &descriptors(BLACKJACK),
        BLACKJACK,
        &blackjack(),
        Some(mine),
        None,
        false,
    );
    assert!(
        matches!(&refused, Err(CodegenError::App(AppError::Refused { .. }))),
        "{refused:?}"
    );
}

fn lints(config: &str, files: &[&str]) -> Vec<AppLint> {
    lint_app("angzarr.yaml", config, &descriptors(BLACKJACK), files)
        .unwrap()
        .lints
}

#[test]
fn the_generated_configs_have_no_lints() {
    let set = descriptors(SHOP);
    let shop = app(&set, SHOP, &configured("shop"), None, None, false).unwrap();
    let shop = &file(&shop, "angzarr.yaml").source;
    let linted = lint_app("angzarr.yaml", shop, &set, SHOP).unwrap();
    assert_eq!(linted.lints, []);
    assert_eq!(lints(&golden("blackjack", "angzarr.yaml"), BLACKJACK), []);
}

/// The lint of a component that the config does not list.
fn unlisted(component: &str, kind: &str) -> AppLint {
    AppLint::Unlisted {
        component: component.to_string(),
        kind: format!("COMPONENT_KIND_{kind}"),
    }
}

/// Why: a component left out of the config, of whatever kind, is refused when the
/// application starts; its author is told before.
#[test]
fn lint_app_flags_an_unknown_component_a_duplicate_and_every_unlisted_one() {
    let config = "schema_version: 7\
                  \ncomponent:\
                  \n  - name: table\
                  \n    kind: aggregate\
                  \n    language: rust\
                  \n  - name: table\
                  \n    kind: aggregate\
                  \n    language: rust\
                  \n  - name: dealer\
                  \n    kind: aggregate\
                  \n    language: rust\
                  \n";
    assert_eq!(
        lints(config, TABLE_AND_PLAYER),
        [
            AppLint::DuplicateComponent {
                name: "table".to_string()
            },
            AppLint::UnknownComponent {
                name: "dealer".to_string(),
                kind: "aggregate".to_string(),
            },
            unlisted("player", "AGGREGATE"),
            unlisted("policy-table-player", "POLICY"),
            unlisted("policy-player-table", "POLICY"),
        ]
    );
}

/// Why: a policy that is given once more under a name of its own (`with_name`) needs an
/// entry of its own, which the start demands. A misspelt name is still found: the policy
/// that it was meant for is not listed.
#[test]
fn lint_app_takes_a_policy_under_a_name_of_its_own() {
    let config = "schema_version: 7\
                  \ncomponent:\
                  \n  - name: table\
                  \n    kind: aggregate\
                  \n    language: rust\
                  \n  - name: player\
                  \n    kind: aggregate\
                  \n    language: python\
                  \n  - name: policy-table-player-far\
                  \n    kind: policy\
                  \n    language: python\
                  \n  - name: policy-table-player\
                  \n    kind: policy\
                  \n    language: rust\
                  \n  - name: policy-player-table\
                  \n    kind: policy\
                  \n    language: rust\
                  \n";
    assert_eq!(lints(config, TABLE_AND_PLAYER), []);
    let misspelt = config.replace("table-player\n", "tabel-player\n");
    assert_eq!(
        lints(&misspelt, TABLE_AND_PLAYER),
        [unlisted("policy-table-player", "POLICY")]
    );
}

#[test]
fn lint_app_flags_a_policy_whose_source_aggregate_is_not_in_the_app() {
    // The table alone, and the player-to-table policy listed: it reads the
    // player, which nothing of the application owns. Unlisted, it is no part of
    // the application, and no lint.
    let config = "schema_version: 7\
                  \ncomponent:\
                  \n  - name: table\
                  \n    kind: aggregate\
                  \n    language: rust\
                  \n  - name: policy-player-table\
                  \n    kind: policy\
                  \n    language: rust\
                  \n";
    let files = [BLACKJACK[0], BLACKJACK[2]];
    assert_eq!(
        lints(config, &files),
        [AppLint::PolicySourceAbsent {
            policy: "policy-player-table".to_string(),
            aggregate: "player".to_string(),
        }]
    );
    let table = "schema_version: 7\
                 \ncomponent:\
                 \n  - name: table\
                 \n    kind: aggregate\
                 \n    language: rust\
                 \n";
    assert_eq!(lints(table, &files), []);
}

#[test]
fn lint_app_flags_a_remote_policy_whose_source_aggregate_is_not_in_the_app() {
    // A Python child serving the player-to-table policy, by its name from
    // the protos, beside the table alone.
    let config = "schema_version: 7\
                  \ncomponent:\
                  \n  - name: table\
                  \n    kind: aggregate\
                  \n    language: rust\
                  \n  - name: policy-player-table\
                  \n    kind: policy\
                  \n    language: python\
                  \n    entry: [-m, player_table.serve]\
                  \n";
    let files = [BLACKJACK[0], BLACKJACK[2]];
    assert_eq!(
        lints(config, &files),
        [AppLint::PolicySourceAbsent {
            policy: "policy-player-table".to_string(),
            aggregate: "player".to_string(),
        }]
    );
}

#[test]
fn lint_app_flags_a_policys_target_that_is_not_in_the_app_as_unlisted() {
    let files = &BLACKJACK[..4];
    let set = descriptors(BLACKJACK);
    let base = "schema_version: 7\
                \ncomponent:\
                \n  - name: table\
                \n    kind: aggregate\
                \n    language: rust\
                \n  - name: player\
                \n    kind: aggregate\
                \n    language: python\
                \n  - name: policy-table-wallet\
                \n    kind: policy\
                \n    language: rust\
                \n  - name: policy-table-player\
                \n    kind: policy\
                \n    language: rust\
                \n  - name: policy-player-table\
                \n    kind: policy\
                \n    language: rust\
                \n";
    assert_eq!(
        lint_app("angzarr.yaml", base, &set, files).unwrap().lints,
        [AppLint::Unlisted {
            component: "wallet".to_string(),
            kind: "COMPONENT_KIND_AGGREGATE".to_string(),
        },]
    );
    // The wallet declared remote, a child of its own: no lint.
    let remote = format!(
        "{base}  - name: wallet\n    kind: aggregate\n    language: go\n    launch: [./bin/wallet]\n"
    );
    assert_eq!(
        lint_app("angzarr.yaml", &remote, &set, files)
            .unwrap()
            .lints,
        []
    );
}

#[test]
fn lint_app_flags_exposing_anything_but_an_aggregate() {
    let config = "schema_version: 7\
                  \ncomponent:\
                  \n  - name: table\
                  \n    kind: aggregate\
                  \n    language: rust\
                  \n    expose: ip\
                  \n  - name: player\
                  \n    kind: aggregate\
                  \n    language: python\
                  \n  - name: policy-table-player\
                  \n    kind: policy\
                  \n    language: python\
                  \n    expose: loopback\
                  \n  - name: policy-player-table\
                  \n    kind: policy\
                  \n    language: rust\
                  \n  - name: table-view\
                  \n    kind: projector\
                  \n    language: python\
                  \n    expose: ip\
                  \n  - name: table-mail\
                  \n    kind: reactor\
                  \n    language: python\
                  \n    expose: ip\
                  \n";
    assert_eq!(
        lints(config, TABLE_AND_PLAYER),
        [
            AppLint::NotExposable {
                name: "policy-table-player".to_string(),
                kind: "COMPONENT_KIND_POLICY".to_string(),
            },
            AppLint::NotExposable {
                name: "table-view".to_string(),
                kind: "COMPONENT_KIND_PROJECTOR".to_string(),
            },
            AppLint::NotExposable {
                name: "table-mail".to_string(),
                kind: "COMPONENT_KIND_REACTOR".to_string(),
            },
        ],
        "an exposed aggregate is fine; the rest is not checked against the protos"
    );
}

#[test]
fn lint_app_flags_a_language_with_no_launch_and_an_empty_launch() {
    let config = "schema_version: 7\
                  \ncomponent:\
                  \n  - name: table\
                  \n    kind: aggregate\
                  \n    language: rust\
                  \n  - name: player\
                  \n    kind: aggregate\
                  \n    language: cobol\
                  \n  - name: policy-table-player\
                  \n    kind: policy\
                  \n    language: rust\
                  \n  - name: policy-player-table\
                  \n    kind: policy\
                  \n    language: rust\
                  \n";
    assert_eq!(
        lints(config, TABLE_AND_PLAYER),
        [AppLint::UnknownLanguage {
            name: "player".to_string(),
            language: "cobol".to_string(),
        }]
    );
    let empty = "schema_version: 7\
                 \ncomponent:\
                 \n  - name: table\
                 \n    kind: aggregate\
                 \n    language: rust\
                 \n  - name: player\
                 \n    kind: aggregate\
                 \n    language: python\
                 \n    launch: []\
                 \n  - name: policy-table-player\
                 \n    kind: policy\
                 \n    language: rust\
                 \n  - name: policy-player-table\
                 \n    kind: policy\
                 \n    language: rust\
                 \n";
    assert_eq!(
        lints(empty, TABLE_AND_PLAYER),
        [AppLint::EmptyLaunch {
            name: "player".to_string()
        }]
    );
}

#[test]
fn lint_app_refuses_what_is_not_the_hosts_config() {
    // Each refused at its key path, the reader's own error kept as the
    // cause.
    for (config, key_path) in [
        // An unknown key, of a component and of a table.
        (
            "schema_version: 7\
             \ncomponent:\
             \n  - name: player\
             \n    kind: aggregate\
             \n    language: python\
             \n    lanuch: [x]\
             \n",
            "component[0].lanuch",
        ),
        (
            "schema_version: 7\
             \nretry:\
             \n  max_race_runz: 0\
             \n",
            "retry.max_race_runz",
        ),
        // A value outside a closed set.
        (
            "schema_version: 7\
             \ncomponent:\
             \n  - name: table\
             \n    kind: saga\
             \n    language: rust\
             \n",
            "component[0].kind",
        ),
        (
            "schema_version: 7\
             \ncomponent:\
             \n  - name: table\
             \n    kind: aggregate\
             \n    language: rust\
             \n    expose: world\
             \n",
            "component[0].expose",
        ),
        (
            "schema_version: 7\
             \nretry:\
             \n  max_race_runs: 0\
             \n",
            "retry.max_race_runs",
        ),
        // A component with no kind (the owner's ruling: kind is required).
        (
            "schema_version: 7\
             \ncomponent:\
             \n  - name: table\
             \n    language: rust\
             \n",
            "component[0].kind",
        ),
        // A key of the wrong type.
        (
            "schema_version: 7\
             \nstore:\
             \n  in_memory: yes\
             \n",
            "store.in_memory",
        ),
        (
            "schema_version: 7\
             \nsupervision:\
             \n  call_timeout_ms: -1\
             \n",
            "supervision.call_timeout_ms",
        ),
    ] {
        let refused = lint_app("angzarr.yaml", config, &descriptors(BLACKJACK), BLACKJACK);
        assert!(
            matches!(&refused, Err(e @ CodegenError::App(AppError::Config { .. }))
                if e.to_string().contains(&format!("problem.key_path={key_path} "))),
            "{config}: {refused:?}"
        );
    }
    // The old TOML is not the host's config, and neither is a file of a
    // newer version.
    for config in [
        "[[component]]\nname = \"table\"\nkind = \"aggregate\"\nlanguage = \"rust\"\n",
        "schema_version: 8\n",
    ] {
        assert!(
            matches!(
                lint_app("angzarr.yaml", config, &descriptors(BLACKJACK), BLACKJACK),
                Err(CodegenError::App(AppError::Config { .. }))
            ),
            "{config}"
        );
    }
}

/// A config with no stamp is read as the current version, so it lints as the
/// stamped one does; one of an older version does not load, so the lint
/// refuses it as `angzarr run` would.
#[test]
fn an_unstamped_config_lints_as_the_current_one_and_an_older_is_refused() {
    let stamped = golden("blackjack", "angzarr.yaml");
    assert!(stamped.contains("\nschema_version: 7\n"), "{stamped}");
    let unstamped = stamped.replace("\nschema_version: 7\n", "\n");
    assert_eq!(lints(&unstamped, BLACKJACK), []);
    let older = stamped.replace("\nschema_version: 7\n", "\nschema_version: 6\n");
    assert!(matches!(
        lint_app("angzarr.yaml", &older, &descriptors(BLACKJACK), BLACKJACK),
        Err(CodegenError::App(AppError::Config { .. }))
    ));
}

#[test]
fn remote_aggregates_are_the_aggregates_not_in_rust_or_given_a_launch() {
    let config = "schema_version: 7\
                  \ncomponent:\
                  \n  - name: table\
                  \n    kind: aggregate\
                  \n    language: rust\
                  \n  - name: player\
                  \n    kind: aggregate\
                  \n    language: python\
                  \n  - name: dealer\
                  \n    kind: aggregate\
                  \n    language: rust\
                  \n    launch: [./dealer]\
                  \n  - name: table-view\
                  \n    kind: projector\
                  \n    language: python\
                  \n";
    assert_eq!(
        remote_aggregates(config).unwrap(),
        ["player".to_string(), "dealer".to_string()]
    );
}

/// What a child process serves besides an aggregate: every policy, projector
/// or upcaster not in Rust, or given a `launch`, by name.
#[test]
fn child_components_are_the_others_not_in_rust_or_given_a_launch() {
    let config = "schema_version: 7\
                  \ncomponent:\
                  \n  - name: player\
                  \n    kind: aggregate\
                  \n    language: python\
                  \n  - name: policy-table-player\
                  \n    kind: policy\
                  \n    language: python\
                  \n  - name: policy-player-table\
                  \n    kind: policy\
                  \n    language: rust\
                  \n  - name: table-view\
                  \n    kind: projector\
                  \n    language: rust\
                  \n    launch: [./view]\
                  \n";
    assert_eq!(
        child_components(config).unwrap(),
        ["policy-table-player".to_string(), "table-view".to_string()]
    );
}

/// Why: whoever is given to no child runs here, whether the config lists it or not, so
/// that a build leaves none out in silence.
#[test]
fn in_process_components_are_all_that_no_child_serves() {
    let config = "schema_version: 7\
                  \ncomponent:\
                  \n  - name: table\
                  \n    kind: aggregate\
                  \n    language: rust\
                  \n    launch: [./table]\
                  \n  - name: policy-table-player\
                  \n    kind: policy\
                  \n    language: python\
                  \n";
    let set = descriptors(BLACKJACK);
    assert_eq!(
        in_process_components(Some(config), &set, TABLE_AND_PLAYER).unwrap(),
        ["player".to_string(), "policy-player-table".to_string()]
    );
}

#[test]
fn a_projector_of_a_child_processs_aggregate_is_listed() {
    const WITH_LEDGER: &[&str] = &[
        "io/angzarr/examples/v1/table.proto",
        "io/angzarr/examples/v1/wallet.proto",
        "io/angzarr/examples/v1/ledger.proto",
        "io/angzarr/examples/v1/player.proto",
    ];
    let set = descriptors(WITH_LEDGER);
    let listed = |name: &str, files: &[&str], seed: &AppSeed| {
        let generated = app(&set, files, seed, None, None, false).unwrap();
        file(&generated, "angzarr.yaml")
            .source
            .contains(&format!("- name: {name}\n    kind: projector\n"))
    };
    // The ledger is two projectors, each of one aggregate's events.
    for name in ["projector-wallet-ledger", "projector-table-ledger"] {
        assert!(listed(name, WITH_LEDGER, &configured("ledger")), "{name}");
    }
    // A Python aggregate that is not one of its sources leaves it listed.
    let player = AppSeed {
        languages: vec![("player".to_string(), "python".to_string())],
        ..configured("ledger")
    };
    assert!(listed("projector-wallet-ledger", WITH_LEDGER, &player));
    // The wallet a Python child: the host records its events, so the
    // projector of it runs in process all the same.
    let python = AppSeed {
        languages: vec![("wallet".to_string(), "python".to_string())],
        ..configured("ledger")
    };
    assert!(listed("projector-wallet-ledger", WITH_LEDGER, &python));
    // A projector of one source, in an application of its one aggregate.
    const LONE: &[&str] = &["lone/v1/lone.proto"];
    let files = app(
        &descriptors(LONE),
        LONE,
        &configured("lone"),
        None,
        None,
        false,
    )
    .unwrap();
    assert!(
        file(&files, "angzarr.yaml")
            .source
            .contains("- name: projector-slot-view\n    kind: projector\n"),
        "{}",
        file(&files, "angzarr.yaml").source
    );
}

/// Why: a projector is generated wherever its aggregates are, and what is generated is
/// listed; the build says which of its events come from nobody here.
#[test]
fn a_projector_is_listed_wherever_its_aggregates_are() {
    const DUO: &[&str] = &[
        "duo/v1/left.proto",
        "duo/v1/right.proto",
        "duo/v1/view.proto",
    ];
    let set = descriptors(DUO);
    let listed = |name: &str, files: &[&str]| {
        let generated = app(&set, files, &configured("duo"), None, None, false).unwrap();
        file(&generated, "angzarr.yaml")
            .source
            .contains(&format!("- name: {name}\n    kind: projector\n"))
    };
    assert!(listed("projector-duo-view", DUO));
    assert!(listed("projector-duo-view", &[DUO[0], DUO[2]]));
}

#[test]
fn an_exposure_opens_its_component_alone_and_one_naming_none_is_a_lint() {
    let seeded = AppSeed {
        expose: vec![("table".to_string(), Exposure::Ip)],
        ..blackjack()
    };
    let files = app(
        &descriptors(BLACKJACK),
        BLACKJACK,
        &seeded,
        None,
        None,
        false,
    )
    .unwrap();
    let config = &file(&files, "angzarr.yaml").source;
    // An entry that says nothing is reached as far as the port is, so whoever names one
    // component means the others to be kept back, and only that says so.
    assert_eq!(config.matches("expose: ip").count(), 1, "{config}");
    let aggregates = config.matches("kind: aggregate").count();
    assert_eq!(config.matches("expose: none").count(), aggregates - 1);
    assert_eq!(config.matches("expose: ").count(), aggregates, "{config}");
    let nowhere = AppSeed {
        expose: vec![("nowhere".to_string(), Exposure::Ip)],
        ..blackjack()
    };
    assert_eq!(
        app(
            &descriptors(BLACKJACK),
            BLACKJACK,
            &nowhere,
            None,
            None,
            false
        ),
        Err(CodegenError::App(AppError::Refused {
            first: AppLint::UnknownComponent {
                name: "nowhere".to_string(),
                kind: "aggregate".to_string(),
            },
            more: Vec::new(),
        }))
    );
}

#[test]
fn the_manifests_package_is_the_apps_name_as_a_crate_name() {
    for (name, package) in [
        ("shop", "shop"),
        ("  My Shop!!  App ", "my-shop-app"),
        ("-x", "x"),
    ] {
        let files = app(&descriptors(SHOP), SHOP, &seed(name), None, None, false).unwrap();
        let manifest = &file(&files, "Cargo.toml").source;
        assert!(
            manifest.contains(&format!("\nname = \"{package}\"\n")),
            "{name}: {manifest}"
        );
    }
}

fn language(name: &str, language: &str) -> (String, String) {
    (name.to_string(), language.to_string())
}

/// `config`'s entry for `name`, from its `- name:` to the next entry or
/// mapping.
fn entry<'a>(config: &'a str, name: &str) -> &'a str {
    let at = config
        .find(&format!("  - name: {name}\n"))
        .unwrap_or_else(|| panic!("no {name}:\n{config}"));
    let rest = &config[at..];
    let end = rest[1..]
        .find("\n  - ")
        .map(|i| i + 1)
        .or_else(|| rest.find("\n\n"))
        .or_else(|| rest.find("\nstore:"))
        .unwrap_or(rest.len());
    &rest[..end]
}

/// Every kind takes its language from the seed, by its name in the
/// application: a Python one is a child, its `dir` and entry point the
/// project `angzarr scaffold python` writes for that name.
#[test]
fn a_seed_puts_each_component_it_names_in_its_language() {
    let seeded = AppSeed {
        languages: vec![
            language("player", "python"),
            language("policy-table-player", "python"),
        ],
        ..blackjack()
    };
    let files = app(
        &descriptors(BLACKJACK),
        BLACKJACK,
        &seeded,
        None,
        None,
        false,
    )
    .unwrap();
    let config = &file(&files, "angzarr.yaml").source;
    assert_eq!(
        entry(config, "policy-table-player"),
        "  - name: policy-table-player\n    kind: policy\n    language: python\n    \
         dir: policy-table-player\n    entry: [angzarr-policy-table-player]"
    );
    assert_eq!(
        entry(config, "policy-player-table"),
        "  - name: policy-player-table\n    kind: policy\n    language: rust"
    );
    // The Python policy is the child's: no module of it in lib.rs.
    let lib = &file(&files, "src/lib.rs").source;
    assert!(!lib.contains("default_table_player_policy"), "{lib}");
    assert!(
        lib.contains("pub mod default_player_table_policy;"),
        "{lib}"
    );
}

#[test]
fn a_seed_puts_a_projector_in_its_language() {
    const WITH_LEDGER: &[&str] = &[
        "io/angzarr/examples/v1/table.proto",
        "io/angzarr/examples/v1/wallet.proto",
        "io/angzarr/examples/v1/ledger.proto",
    ];
    let seeded = AppSeed {
        languages: vec![language("projector-wallet-ledger", "python")],
        ..configured("ledger")
    };
    let files = app(
        &descriptors(WITH_LEDGER),
        WITH_LEDGER,
        &seeded,
        None,
        None,
        false,
    )
    .unwrap();
    assert_eq!(
        entry(
            &file(&files, "angzarr.yaml").source,
            "projector-wallet-ledger"
        ),
        "  - name: projector-wallet-ledger\n    kind: projector\n    language: python\n    \
         dir: projector-wallet-ledger\n    entry: [angzarr-projector-wallet-ledger]"
    );
}

/// An aggregate is named by its name in the application or by its aggregate; its
/// Python project is its aggregate's, as `scaffold python --aggregate` names it.
#[test]
fn a_seed_names_an_aggregate_by_its_component_name_or_its_aggregate() {
    const THING: &[&str] = &["bad/v1/component_name_ok.proto"];
    for name in ["a1-b", "things"] {
        let seeded = AppSeed {
            languages: vec![language(name, "python")],
            ..seed("things")
        };
        let files = app(&descriptors(THING), THING, &seeded, None, None, false).unwrap();
        assert_eq!(
            entry(&file(&files, "angzarr.yaml").source, "a1-b"),
            "  - name: a1-b
    kind: aggregate
    language: python
    \
             dir: things
    entry: [angzarr-things]",
            "{name}"
        );
    }
}

/// A language the host has no launch for is written as given, and the
/// lint refuses it: a `launch` is the user's to add.
#[test]
fn a_seed_in_a_language_with_no_launch_is_refused() {
    let seeded = AppSeed {
        languages: vec![language("policy-table-player", "go")],
        ..blackjack()
    };
    assert_eq!(
        app(
            &descriptors(BLACKJACK),
            BLACKJACK,
            &seeded,
            None,
            None,
            false
        ),
        Err(CodegenError::App(AppError::Refused {
            first: AppLint::UnknownLanguage {
                name: "policy-table-player".to_string(),
                language: "go".to_string(),
            },
            more: Vec::new(),
        }))
    );
}

/// A manifest names its domain crate in `[package.metadata.angzarr.domain]`,
/// what a build reads; one naming none has none.
#[test]
fn a_manifests_domain_crate_is_read_from_its_metadata() {
    let manifest = "[package]\nname = \"x\"\n\n[package.metadata.angzarr.domain]\n\
                    crate = \"shop_proto\"\nwire = \"shop_proto::v1\"\n";
    assert_eq!(
        angzarr_codegen::manifest_domain_crate(manifest).unwrap(),
        Some(DomainCrate {
            path: "shop_proto".to_string(),
            wire: Some("shop_proto::v1".to_string()),
        })
    );
    assert_eq!(
        angzarr_codegen::manifest_domain_crate("[package]\nname = \"x\"\n").unwrap(),
        None
    );
}

/// The host config an application's root holds is `angzarr.yaml`: what the
/// CLI writes and lints.
#[test]
fn the_host_config_is_angzarr_yaml() {
    assert_eq!(angzarr_codegen::HOST_CONFIG, "angzarr.yaml");
}

/// The manifest's build-dependency names the angzarr-build repository, at
/// the pinned commit: not the CLI's repository, which no longer holds it.
#[test]
fn the_default_manifest_pins_angzarr_build_in_its_own_repository() {
    assert_eq!(ANGZARR_BUILD_GIT, "https://github.com/angzarr-io/angzarr");
    let files = app(&descriptors(SHOP), SHOP, &seed("shop"), None, None, false).unwrap();
    let manifest = &file(&files, "Cargo.toml").source;
    let expected = format!(
        "\n[build-dependencies]\nangzarr-build = {{ git = \"{ANGZARR_BUILD_GIT}\", rev = \"{ANGZARR_BUILD_REV}\" }}\n"
    );
    assert!(manifest.contains(&expected), "{manifest}");
}

/// A pin is a full commit hash, never a branch or an abbreviation.
#[test]
fn the_angzarr_build_pin_is_a_full_commit_hash() {
    assert_eq!(ANGZARR_BUILD_REV.len(), 40, "{ANGZARR_BUILD_REV}");
    assert!(
        ANGZARR_BUILD_REV
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "{ANGZARR_BUILD_REV}"
    );
}

/// The pinned commit is in this repository's history, so a generated
/// application can fetch it. Needs the full history (a shallow clone cannot
/// say), so it is ignored and run by `just test-ignored`.
#[test]
#[ignore = "needs the repository's full history; `just test-ignored`"]
fn the_angzarr_build_pin_is_an_ancestor_of_this_checkout() {
    let status = std::process::Command::new("git")
        .args(["merge-base", "--is-ancestor", ANGZARR_BUILD_REV, "HEAD"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .status()
        .expect("git runs");
    assert!(
        status.success(),
        "{ANGZARR_BUILD_REV} is not an ancestor of HEAD: pin a commit that is pushed to main"
    );
}
