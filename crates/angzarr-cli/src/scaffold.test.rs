//! What a scaffold's arguments say, and how its files are shown.

use angzarr_build::Includes;
use angzarr_build::PinDrift;
use file_system::Rooted;
use os::Mode;

use super::*;

/// An exposure other than the two would silently leave an aggregate closed,
/// or open it wider than was asked.
#[test]
fn an_exposure_is_a_component_and_how_far_it_is_reached() {
    let named = |name: &str, how| Ok((name.to_string(), how));
    assert_eq!(
        exposure("wallet=loopback"),
        named("wallet", Exposure::Loopback)
    );
    assert_eq!(exposure("wallet=ip"), named("wallet", Exposure::Ip));
    for value in ["wallet", "wallet=", "wallet=world", "=ip", "=loopback"] {
        let refused = CliError::ExposeMalformed {
            value: value.to_string(),
        };
        assert_eq!(exposure(value), Err(refused));
    }
}

/// A crate that is not named would be written into the file as no path at all.
#[test]
fn a_package_is_named_with_the_crate_that_has_it() {
    let shop = ("shop.v1".to_string(), "::shop".to_string());
    assert_eq!(package("shop.v1=::shop"), Ok(shop));
    for value in ["shop.v1", "shop.v1=", "=::shop"] {
        let refused = CliError::PackageMalformed {
            value: value.to_string(),
        };
        assert_eq!(package(value), Err(refused));
    }
}

/// Why (ruling 805): the language is said on the line and never guessed, once for the
/// project and by its name for a part that differs. Each slip is told as what it is.
#[test]
fn the_language_is_said_once_and_by_name_for_a_part_that_differs() {
    let said = |line: &str| {
        let said: Vec<String> = line.split_whitespace().map(String::from).collect();
        Languages::of(&said).map(|languages| languages.parts)
    };
    let parts = |parts: &[(&str, &str)]| {
        let owned = parts
            .iter()
            .map(|(name, it)| (name.to_string(), it.to_string()));
        Ok(owned.collect::<Vec<_>>())
    };
    assert_eq!(said("rust"), Ok(Vec::new()));
    assert_eq!(said("rust counter=python"), parts(&[("counter", "python")]));
    // One in the project's own language too: a name that no part has is found by it.
    let both = [("counter", "python"), ("game", "rust")];
    assert_eq!(said("counter=python rust game=rust"), parts(&both));
    assert_eq!(said(""), Err(CliError::LanguageUnsaid));
    assert_eq!(said("counter=python"), Err(CliError::LanguageUnsaid));
    assert_eq!(said("rust rust"), Err(CliError::LanguageTwice));
    assert_eq!(said("python"), Ok(Vec::new()));
    // Nothing in an application in Python starts a component that is compiled.
    let mixed = CliError::LanguageMixed {
        name: "game".to_string(),
    };
    assert_eq!(said("python game=rust"), Err(mixed));
    // One of the two would be dropped, and nobody told which.
    let twice = CliError::LanguageOfPartTwice {
        name: "counter".to_string(),
    };
    for line in [
        "rust counter=python counter=rust",
        "counter=rust rust counter=rust",
    ] {
        assert_eq!(said(line), Err(twice.clone()));
    }
    for value in ["go", "Rust", "counter=go", "counter=", "=python"] {
        let unknown = CliError::LanguageUnknown {
            value: value.to_string(),
        };
        assert_eq!(said(&format!("rust {value}")), Err(unknown));
    }
}

/// A build script runs in its own project, so an include written as the
/// command's reader named it would be looked for in the wrong place.
#[test]
fn an_include_is_named_from_the_project_that_reads_it() {
    let fs = Rooted::temp().unwrap();
    let seen = |root: &str, include: &str| seen_from(&fs, Path::new(root), include).unwrap();
    assert_eq!(seen("shop", "protos"), "../protos");
    assert_eq!(seen("apps/shop", "./protos/v1"), "../../protos/v1");
    assert_eq!(seen("shop", "shop/protos"), "protos");
    assert_eq!(seen("shop", "shop"), ".");
    assert_eq!(seen(".", "protos"), "protos");
    assert_eq!(seen("shop", "/protos"), "/protos");
}

/// A project reached through a link is where the link leads, which is where its
/// `..` is taken from: a name put together from the words alone leads nowhere.
#[test]
fn an_include_of_a_project_behind_a_link_is_named_from_where_it_is() {
    let fs = Rooted::temp().unwrap();
    let deep = Path::new("/deep/a/b");
    fs.create_dir_all(deep, Mode::DIR).unwrap();
    fs.create_dir_all(Path::new("/protos"), Mode::DIR).unwrap();
    fs.symlink_dir(deep, Path::new("/link")).unwrap();
    let seen = |root: &str| seen_from(&fs, Path::new(root), "protos").unwrap();
    assert_eq!(seen("link"), "../../../protos");
    assert_eq!(seen("link/new/app"), "../../../../../protos");
}

/// The project is named after its directory, as cargo names one, also when
/// that is given as `.`.
#[test]
fn a_projects_name_is_its_directorys() {
    let fs = Rooted::temp().unwrap();
    let name = |dir: &str| directory_name(&fs, Path::new(dir)).unwrap();
    assert_eq!(name("/apps/shop"), "shop");
    assert_eq!(name("/apps/shop/."), "shop");
    assert_eq!(name("/"), "application");
}

/// buf is handed what the project was scaffolded from, unless a repository is
/// named.
#[test]
fn a_python_projects_protos_are_the_repository_named_or_the_includes() {
    let mut args = Python {
        protos: crate::args::Protos {
            protos: vec!["p.proto".to_string()],
            includes: vec!["protos".to_string(), "more".to_string()],
        },
        component: "player".to_string(),
        dir: PathBuf::from("player"),
        proto_git: None,
        proto_ref: None,
        program_version: "1".to_string(),
        missing: false,
        no_lock: true,
    };
    assert_eq!(proto_input(&args), ProtoInput::Includes);
    args.proto_git = Some("https://example.org/protos".to_string());
    args.proto_ref = Some("abc".to_string());
    let git = ProtoInput::Git {
        url: "https://example.org/protos".to_string(),
        rev: "abc".to_string(),
    };
    assert_eq!(proto_input(&args), git);
}

/// An include that holds angzarr's own protos is where they are read from:
/// protoc refuses two copies.
#[test]
fn angzarrs_protos_are_the_includes_copy_where_one_has_it() {
    let fs = Rooted::temp().unwrap();
    let includes = ["/mine".to_string(), "/spec".to_string()];
    let scratch = Path::new("/scratch");
    // The last is the scheduler's proto, which this program carries.
    let imports = Imports::of(&fs, scratch, &includes).unwrap();
    let own = imports.own();
    assert_eq!(own[..2], ["/mine", "/spec"]);
    assert_eq!(imports.includes(&own), Includes::embedded(&own));
    drop(imports);
    let dir = Path::new("/spec/io/angzarr/v1");
    fs.create_dir_all(dir, Mode::DIR).unwrap();
    let perms = file_system::Perms::Exact(Mode::FILE);
    fs.write_atomic(&dir.join("options.proto"), b"", perms)
        .unwrap();
    let imports = Imports::of(&fs, scratch, &includes).unwrap();
    let own = imports.own();
    assert_eq!((own[0], own.len()), ("/mine", 2));
    assert_eq!(imports.includes(&own), Includes::vendored(&own, "/spec"));
}

/// Why: a policy that sets an alarm imports the scheduler's proto, and its author has no
/// copy: this program's is there while the command runs, and not a moment longer. An
/// author's own copy is the one read: protoc refuses two.
#[test]
fn the_schedulers_proto_is_there_while_a_command_runs() {
    let fs = Rooted::temp().unwrap();
    let (scratch, proto) = (
        Path::new("/scratch"),
        "io/angzarr/scheduler/v1/scheduler.proto",
    );
    let mine = ["/mine".to_string()];
    let imports = Imports::of(&fs, scratch, &mine).unwrap();
    let carried = Path::new(imports.own()[1]).join(proto);
    assert!(fs.exists(&carried).unwrap());
    drop(imports);
    assert!(!fs.exists(&carried).unwrap());
    let theirs = Path::new("/mine").join(proto);
    fs.create_dir_all(theirs.parent().unwrap(), Mode::DIR)
        .unwrap();
    let perms = file_system::Perms::Exact(Mode::FILE);
    fs.write_atomic(&theirs, b"", perms).unwrap();
    let imports = Imports::of(&fs, scratch, &mine).unwrap();
    assert_eq!(imports.own(), ["/mine"]);
}

/// A run over a project tells its author what is theirs to do, under the file
/// to do it in.
#[test]
fn each_file_is_shown_with_what_is_to_do_in_it() {
    let kept = Scaffolded::Kept {
        path: PathBuf::from("./src/default_player.rs"),
        notes: Notes {
            lacks: vec!["add".to_string(), "drop".to_string()],
            obsolete: vec!["hold".to_string()],
            drift: vec![PinDrift {
                dependency: "angzarr".to_string(),
                pinned: "abc".to_string(),
                cli: "def".to_string(),
            }],
        },
    };
    let done = vec![
        Scaffolded::Created(PathBuf::from("build.rs")),
        Scaffolded::Regenerated(PathBuf::from("a")),
        Scaffolded::Completed {
            path: PathBuf::from("b"),
            notes: Notes::default(),
        },
        Scaffolded::Obsolete(PathBuf::from("c")),
        Scaffolded::Deleted(PathBuf::from("d")),
        kept,
    ];
    let mut out = Vec::new();
    Files::of(done).value.text(&mut out).unwrap();
    let expected = "\
created      build.rs
regenerated  a
completed    b
obsolete     c
deleted      d
kept         src/default_player.rs
               lacks: add, drop
               no longer declared: hold
               angzarr is pinned at abc; this program generates for def
";
    assert_eq!(String::from_utf8(out).unwrap(), expected);
}
