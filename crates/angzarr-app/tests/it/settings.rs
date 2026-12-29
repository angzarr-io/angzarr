//! What an application's settings are read from: the environment that its `main` hands
//! over, the file, the defaults. The rule is PLATFORM-CONFIG-001 (configuration.feature).

use std::sync::Arc;

use angzarr_app::{App, Starting, in_memory, on_file};
use angzarr_embedded::testing::ManualTime;
use angzarr_embedded_host::{Exposure, HostError, Reach};
use test_dir::TestDir;

use crate::{balance, components, deposit, started};

fn folder() -> TestDir {
    TestDir::new("angzarr-app-settings")
}

/// An application whose angzarr.yaml in `folder` says `text`; `None`, there is none.
fn with_file(folder: &TestDir, text: Option<&str>) -> Starting {
    let file = folder.join("angzarr.yaml");
    if let Some(text) = text {
        std::fs::write(&file, text).unwrap();
    }
    on_file(file)
}

/// The databases in `folder`.
fn databases(folder: &TestDir) -> Vec<String> {
    let names = std::fs::read_dir(folder.path()).unwrap();
    let names = names.map(|entry| entry.unwrap().file_name().into_string().unwrap());
    let mut names: Vec<_> = names.filter(|name| name.ends_with(".db")).collect();
    names.sort();
    names
}

/// Why: the whole of the ruling. The same program finds its database by the variable,
/// else by the file, else beside where the file would be.
#[tokio::test]
async fn a_variable_goes_before_the_file_and_the_file_before_the_default() {
    let says = Some("store:\n  path: file.db\n");
    for (file, variable, kept_in) in [
        (says, Some("variable.db"), "variable.db"),
        (says, Some(""), "file.db"),
        (says, None, "file.db"),
        (None, Some("variable.db"), "variable.db"),
        (None, None, "angzarr.db"),
    ] {
        let folder = folder();
        let given = variable.map(|held| ("ANGZARR_STORE_PATH", held));
        let app = started(with_file(&folder, file).env(given)).await;
        deposit(&app, 1, 500).await.unwrap();
        app.stop().await.unwrap();
        assert_eq!(databases(&folder), [kept_in]);
    }
}

/// Why: a setting of one component must reach it with no angzarr.yaml, and so with no list
/// of the components.
#[tokio::test]
async fn a_components_setting_reaches_it_without_a_file() {
    let app = in_memory().env([
        ("ANGZARR_COMPONENT_WALLET_EXPOSE", "ip"),
        ("ANGZARR_STORE_SNAPSHOTS_EVERY", "1"),
    ]);
    let app: App = started(app).await;
    deposit(&app, 1, 500).await.unwrap();
    assert_eq!(balance(&app).await, 500);
    let exposed = [
        ("wallet", Reach::Ip),
        ("table", Reach::None),
        ("buyin", Reach::None),
    ];
    assert_eq!(app.exposure(), &Exposure::new(exposed));
    app.stop().await.unwrap();
}

/// Why: what is wrong must be read in one line where `main` returns it: which variable,
/// and what it takes, but not a password that was put in it. Nothing is made by then.
#[tokio::test]
async fn a_variable_that_its_setting_does_not_take_is_named_and_nothing_is_made() {
    let folder = folder();
    let app = with_file(&folder, None).env([("ANGZARR_RETRY_MAX_RETRIES", "hunter2")]);
    let Err(refused) = app.with(components()).start().await else {
        panic!("it started");
    };
    let told = format!("{refused:?}");
    assert!(told.contains("ANGZARR_RETRY_MAX_RETRIES"), "{told}");
    assert!(told.contains("integer-from-0"), "{told}");
    assert!(!told.contains("hunter2") && !refused.to_string().contains("hunter2"));
    assert_eq!(databases(&folder), [""; 0]);
}

/// Why: a file that lists its components says which there are, so that one left out by
/// mistake is told at the start; without a list, those of `main` are what there is.
#[tokio::test]
async fn a_component_that_the_files_list_lacks_is_missed_and_without_a_list_none_is() {
    let folder = folder();
    let list = "component:\n  - {name: wallet, kind: aggregate, language: rust}\n";
    let refused = with_file(&folder, Some(list)).with(components()).start();
    assert!(matches!(
        refused.await.err(),
        Some(HostError::NotListed { .. })
    ));
    let without = with_file(&folder, Some("retry:\n  max_retries: 1\n"));
    started(without).await.stop().await.unwrap();
}

/// Why: what `main` says in Rust was written for this program, and must not be undone by a
/// file or a variable that was set for another reason.
#[tokio::test]
async fn what_main_says_goes_before_the_environment() {
    let app = in_memory().env([("ANGZARR_RETRY_SUSPEND_AFTER", "3")]);
    let app = app.settings(|app| app.suspend_after(0));
    let refused = app.with(components()).start().await.err();
    let told = format!("{:?}", refused.expect("a limit of zero"));
    assert!(told.contains("suspend_after"), "{told}");
}

/// Why: the environment of a program holds what its shell has, in any bytes; none of it
/// may stop an application that has nothing to do with it.
#[tokio::test]
async fn the_programs_own_environment_can_be_handed_over() {
    let time = Arc::new(ManualTime::default());
    let app = in_memory().time(time).env(std::env::vars_os());
    started(app).await.stop().await.unwrap();
}

/// Why: a component in another language is launched from the same line in `main`, from the
/// folder of the file. What the application was told by a variable it does not hear, or a
/// child that is such an application too would open this one's database.
#[cfg(unix)]
#[tokio::test]
async fn a_child_is_launched_and_does_not_inherit_the_settings() {
    let variable = "ANGZARR_COMPONENT_PLAYER_ENV_TOKEN";
    if std::env::var_os(variable).is_none() {
        // A child inherits this program's own environment: once more, with one more in it.
        let me = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "settings::a_child_is_launched_and_does_not_inherit_the_settings",
            ])
            .env(variable, "seven")
            .output()
            .unwrap();
        let told = String::from_utf8_lossy(&me.stdout);
        assert!(me.status.success() && told.contains("1 passed"), "{told}");
        return;
    }
    let folder = folder();
    let text = "component:\n  - name: player\n    kind: aggregate\n    language: python\n    \
                launch: [sh, -c, 'env > seen']\n    dir: .\n";
    let app = with_file(&folder, Some(text)).env(std::env::vars_os());
    let refused = app.start().await.err();
    assert!(
        matches!(refused, Some(HostError::NotServing { .. })),
        "{refused:?}"
    );
    let seen = std::fs::read_to_string(folder.join("seen")).expect("it was launched there");
    assert!(seen.lines().any(|line| line == "TOKEN=seven"), "{seen}");
    assert!(!seen.contains(variable), "{seen}");
    assert_eq!(databases(&folder), [""; 0]);
}
