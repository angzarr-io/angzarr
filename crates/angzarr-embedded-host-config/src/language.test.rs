use super::*;
use crate::{ComponentKindConfig, Expose};

fn aggregate(name: &str, language: &str) -> ComponentConfig {
    ComponentConfig {
        name: name.to_string(),
        language: language.to_string(),
        kind: ComponentKindConfig::Aggregate,
        upcasts: None,
        launch: None,
        entry: Vec::new(),
        dir: None,
        env: BTreeMap::new(),
        inherit_env: true,
        expose: Expose::None,
        on_handler_failure: None,
        park_bound: None,
    }
}

fn strings(words: &[&str]) -> Vec<String> {
    words.iter().map(|w| w.to_string()).collect()
}

/// `component`'s placement in its language, as the built-in languages
/// define it.
fn placed(component: &ComponentConfig) -> Result<Placement, Unplaced> {
    let languages = Languages::builtin();
    let language = languages
        .get(&component.language)
        .expect("a built-in language");
    language.placement(component)
}

/// Two languages are built in: Rust, in process, and Python,
/// a child launched by `uv run --locked`.
#[test]
fn the_built_in_languages_are_rust_in_process_and_python_by_uv() {
    let languages = Languages::builtin();
    assert_eq!(languages.names().collect::<Vec<_>>(), ["python", "rust"]);
    assert_eq!(
        languages.get(IN_PROCESS_LANGUAGE),
        Some(&Language::in_process("rust"))
    );
    assert_eq!(
        languages.get("python"),
        Some(&Language::child("python").launched_by(["uv", "run", "--locked"]))
    );
    assert_eq!(languages.get("go"), None);
    assert_eq!(Languages::default(), languages);
    assert_eq!(Language::child("go").launched_by(["./go"]).name(), "go");
    assert_eq!(Language::in_process("rust").name(), "rust");
}

#[test]
fn python_defaults_to_uv_run_locked_then_its_entry() {
    let mut player = aggregate("player", "python");
    player.entry = strings(&["-m", "player.serve"]);
    player.dir = Some(PathBuf::from("aggregates/player"));
    player.env = BTreeMap::from([("K".to_string(), "v".to_string())]);
    player.inherit_env = false;
    assert_eq!(
        placed(&player),
        Ok(Placement::Remote(Launch {
            program: "uv".to_string(),
            args: strings(&["run", "--locked", "-m", "player.serve"]),
            dir: Some(PathBuf::from("aggregates/player")),
            env: BTreeMap::from([("K".to_string(), "v".to_string())]),
            inherit_env: false,
        }))
    );
}

/// `launch` replaces the default and the entry entirely.
#[test]
fn a_configured_launch_overrides_the_default() {
    let mut player = aggregate("player", "python");
    player.entry = strings(&["-m", "player.serve"]);
    player.launch = Some(strings(&["python3", "serve.py", "--fast"]));
    assert_eq!(
        placed(&player),
        Ok(Placement::Remote(Launch {
            program: "python3".to_string(),
            args: strings(&["serve.py", "--fast"]),
            dir: None,
            env: BTreeMap::new(),
            inherit_env: true,
        }))
    );
}

#[test]
fn a_rust_aggregate_without_a_launch_is_in_process() {
    assert_eq!(
        placed(&aggregate("table", "rust")),
        Ok(Placement::InProcess)
    );
}

/// A Rust aggregate may be remote too: a `launch` makes it a child.
#[test]
fn a_rust_aggregate_with_a_launch_is_remote() {
    let mut table = aggregate("table", "rust");
    table.launch = Some(strings(&["./target/release/table-server"]));
    assert_eq!(
        placed(&table),
        Ok(Placement::Remote(Launch {
            program: "./target/release/table-server".to_string(),
            args: Vec::new(),
            dir: None,
            env: BTreeMap::new(),
            inherit_env: true,
        }))
    );
}

/// A language the application loads with no default launch needs the
/// component's `launch`, and without one it has no placement:
/// none is guessed at.
#[test]
fn a_loaded_language_with_no_default_needs_a_launch() {
    let go = Language::child("go");
    assert_eq!(
        go.placement(&aggregate("dealer", "go")),
        Err(Unplaced::NoLaunch)
    );
    let mut dealer = aggregate("dealer", "go");
    dealer.launch = Some(strings(&["./bin/dealer"]));
    assert!(matches!(go.placement(&dealer), Ok(Placement::Remote(_))));
}

/// A loaded language's default launch, then the component's entry.
#[test]
fn a_loaded_language_launches_by_its_default() {
    let node = Language::child("node").launched_by(["node"]);
    let mut dealer = aggregate("dealer", "node");
    dealer.entry = strings(&["dealer.js"]);
    assert_eq!(
        node.placement(&dealer),
        Ok(Placement::Remote(Launch {
            program: "node".to_string(),
            args: strings(&["dealer.js"]),
            dir: None,
            env: BTreeMap::new(),
            inherit_env: true,
        }))
    );
}

/// A language loaded is one more, in name order; one loaded again under a
/// built-in's name replaces it.
#[test]
fn a_loaded_language_joins_the_built_in_ones_or_replaces_its_namesake() {
    let loaded = Languages::builtin().with(Language::child("go"));
    assert_eq!(loaded.names().collect::<Vec<_>>(), ["go", "python", "rust"]);
    let replaced = Languages::builtin().with(Language::child("python").launched_by(["python3"]));
    assert_eq!(
        replaced.get("python"),
        Some(&Language::child("python").launched_by(["python3"]))
    );
}

/// A `launch` with no words names no program, whatever the language.
#[test]
fn an_empty_launch_is_no_placement() {
    for language in ["python", "rust"] {
        let mut player = aggregate("player", language);
        player.launch = Some(Vec::new());
        assert_eq!(placed(&player), Err(Unplaced::EmptyLaunch), "{language}");
    }
}
