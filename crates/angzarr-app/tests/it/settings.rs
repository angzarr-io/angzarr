//! What an application's settings are read from: the environment that its `main` hands
//! over, the file, the defaults. The rule is PLATFORM-CONFIG-001 (configuration.feature).

use std::sync::Arc;

use angzarr_app::{App, Starting, in_memory, on_file};
use angzarr_embedded::angzarr_ports::{EventStore as _, SnapshotStore as _, StreamRef};
use angzarr_embedded::angzarr_proto::v1::{
    AggregateDescriptor, CommandDescriptor, ComponentDescriptor, StateDescriptor,
    component_descriptor,
};
use angzarr_embedded::angzarr_router::cpb::{
    CommandHandlerService, HandleCall, HandleResponse, RecordCall, RecordResponse,
};
use angzarr_embedded::testing::{Logged, ManualTime};
use angzarr_embedded::{BoxFuture, CodedError, Deadline, Misconfigured, Registry, log};
use angzarr_embedded_host::angzarr_embedded_host_config::variables::settings;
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
        ("ANGZARR_COMPONENTS_WALLET_EXPOSE", "ip"),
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
    let list = "components:\n  wallet: {}\n";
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
    let variable = "ANGZARR_COMPONENTS_PLAYER_ENV_TOKEN";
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
    let text = "components:\n  player:\n    launch: [sh, -c, 'env > seen']\n    dir: .\n";
    let app = with_file(&folder, Some(text)).env(std::env::vars_os());
    let refused = app.start().await.err();
    let told = format!("{:?}", refused.expect("it ends before it serves"));
    assert!(told.contains("ended (status 0)"), "{told}");
    assert!(told.contains(variable) && !told.contains("seven"), "{told}");
    let seen = std::fs::read_to_string(folder.join("seen")).expect("it was launched there");
    assert!(seen.lines().any(|line| line == "TOKEN=seven"), "{seen}");
    assert!(!seen.contains(variable), "{seen}");
    assert_eq!(databases(&folder), [""; 0]);
}

/// What a file lists: the components of the program's.
const OWN: &str = "components:\n  wallet: {}\n  table: {}\n  buyin: {}\n  \
     policy-table-buyin: {}\n  policy-wallet-buyin: {}\n  policy-buyin-wallet: {}\n  \
     policy-wallet-table: {}\n";

/// Those, and a child that ends at once.
fn listed() -> String {
    format!("{OWN}  player: {{launch: [sh, -c, 'exit 3']}}\n")
}

/// Why the application of `text`, with `given` before it, does not start: as `main` prints
/// it, and as a log has it.
async fn refused(text: Option<&str>, given: &[(&str, &str)]) -> Option<String> {
    let folder = folder();
    let app = with_file(&folder, text).env(given.iter().copied());
    match app.with(components()).start().await {
        Ok(app) => {
            app.stop().await.expect("it stops");
            None
        }
        Err(refused) => Some(format!("{refused:?}\n{refused}")),
    }
}

/// Why: a setting is often found wrong only when it is used: a file cannot be opened, a
/// program is not there. Whoever set the variable must then read its name too, and what it
/// held must not be in a log, in whatever error it comes.
#[cfg(unix)]
#[tokio::test]
async fn a_variable_that_is_found_wrong_when_it_is_used_is_named_and_not_shown() {
    let long = format!("/tmp/{}", "secret".repeat(20));
    for (variable, held, why) in [
        (
            "ANGZARR_STORE_PATH",
            "no/secret/x.db",
            "could not be opened",
        ),
        (
            "ANGZARR_STORE_PATH",
            "../secret/./x.db",
            "could not be opened",
        ),
        ("ANGZARR_SUPERVISION_SOCKET_DIR", long.as_str(), "too long"),
        (
            "ANGZARR_COMPONENTS_PLAYER_LAUNCH",
            "[no-secret]",
            "could not start",
        ),
        (
            "ANGZARR_COMPONENTS_PLAYER_LAUNCH",
            "[./secret/run]",
            "could not start",
        ),
        ("ANGZARR_COMPONENTS_PLAYER_LAUNCH", "[]", "no program"),
        (
            "ANGZARR_COMPONENTS_PLAYER_DIR",
            "secret/dir",
            "is not a folder",
        ),
        (
            "ANGZARR_COMPONENTS_WALLET_UPCASTER_LAUNCH",
            "[./secret/up]",
            "could not start",
        ),
        (
            "ANGZARR_COMPONENTS_WALLET_LAUNCH",
            "[secret]",
            "do not register it",
        ),
        (
            "ANGZARR_COMPONENTS_WALLET_STREAMS_AT_ONCE",
            "20",
            "handles no events",
        ),
        (
            "ANGZARR_COMPONENTS_WALLET_STREAMS_AT_ONCE",
            "0",
            "integer-from-1",
        ),
        (
            "ANGZARR_COMPONENTS_WALLET_HANDLE_FROM",
            "2027-01-01T00:00:00Z",
            "no policy and no reactor",
        ),
        (
            "ANGZARR_COMPONENTS_WALLET_HANDLE_FROM",
            "secret",
            "date-and-time",
        ),
    ] {
        let with_child = listed();
        let text = match variable.contains("PLAYER") || variable.contains("SUPERVISION") {
            true => Some(&*with_child),
            false if variable.contains("WALLET") => Some(OWN),
            false => None,
        };
        let told = refused(text, &[(variable, held)]).await.expect(variable);
        assert!(told.contains(variable), "{variable}={held}: {told}");
        assert!(told.contains(why), "{variable}={held}: {told}");
        assert!(!told.contains("secret"), "{variable}={held}: {told}");
    }
    let told = refused(Some("store: {path: no/such/x.db}\n"), &[]).await;
    let told = told.expect("no such folder");
    assert!(told.contains("no/such/x.db"), "the file's is shown: {told}");
}

/// Why: a setting that is added later must not bring the fault back. Each that the schema
/// has is given values that its use may not take: where the start then fails otherwise
/// than without the variable, it names it, and never shows what it held.
#[cfg(unix)]
#[tokio::test]
async fn whichever_setting_stops_the_start_its_variable_is_named_and_never_shown() {
    let listed = listed();
    let listed = Some(&*listed);
    let without = refused(listed, &[]).await;
    let ends = without.as_ref().expect("the child ends at once");
    assert!(ends.contains("player"), "{ends}");
    let long = format!("[/{}]", "xyzzy/".repeat(400));
    let mut named = 0;
    for setting in settings().expect("named").listed() {
        let values = match setting.takes.as_str() {
            "text" => vec!["xyzzy", "no/xyzzy/such", &long[1..long.len() - 1]],
            "list" => vec!["[]", "[xyzzy]", "[no/xyzzy, a]", &long],
            "date-and-time" => vec!["2027-01-01T00:00:00Z", "2027-01-01", "xyzzy"],
            "number" => vec!["-73519", "0", "73519.5", ".nan", ".inf", "xyzzy"],
            words if words.contains(',') => words.split(',').chain(["xyzzy"]).collect(),
            _ => vec![
                "0",
                "73519",
                "18446744073709551615",
                "99999999999999999999",
                "-73519",
            ],
        };
        let more = if setting.key.ends_with(".env") {
            "_KEY"
        } else {
            ""
        };
        for name in ["WALLET", "PLAYER"] {
            let variable = setting.variable.replace("<NAME>", name) + more;
            for held in &values {
                let told = refused(listed, &[(&variable, held)]).await;
                if told == without {
                    continue;
                }
                let told = told.unwrap_or_else(|| panic!("{variable}={held}: it started"));
                assert!(told.contains(&variable), "{variable}={held}: {told}");
                let shown = held.len() > 4 && told.contains(held);
                let known = setting.takes.contains(held);
                assert!(known || !shown, "{variable}={held}: {told}");
                assert!(!told.contains("xyzzy"), "{variable}={held}: {told}");
                named += 1;
            }
        }
    }
    assert!(named > 100, "{named}");
}

/// An aggregate, `wallet`, whose component has another name, and which nobody calls.
fn agg_wallet(registry: &mut Registry) -> Result<(), Misconfigured> {
    let aggregate = AggregateDescriptor {
        aggregate: "wallet".to_string(),
        state: Some(StateDescriptor {
            type_name: "test.wallet.v1.State".to_string(),
        }),
        commands: vec![CommandDescriptor {
            type_name: "test.wallet.v1.Open".to_string(),
            emits: vec!["test.wallet.v1.Opened".to_string()],
            ..CommandDescriptor::default()
        }],
        ..AggregateDescriptor::default()
    };
    let described = ComponentDescriptor {
        name: "agg-wallet".to_string(),
        program_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(aggregate)),
    };
    let called = registry.command_handler("wallet", NotCalled, described);
    called.map(|_| ())
}

struct NotCalled;

impl CommandHandlerService for NotCalled {
    fn handle<'a>(
        &'a self,
        _: &'a HandleCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        unreachable!("nobody calls it")
    }

    fn record<'a>(
        &'a self,
        _: &'a RecordCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        unreachable!("nobody calls it")
    }
}

/// Why: a component's name need not be that of its aggregate, and the setting is the
/// aggregate's. Set by the right name it must not be called unknown; by the other it does
/// nothing, so whoever set it must be told.
#[tokio::test]
async fn an_aggregates_setting_goes_by_the_aggregates_name_not_its_components() {
    let list = "components:\n  agg-wallet: {}\n";
    let own = "store: {snapshots: {aggregate: {agg-wallet: {every: 9}}}}\n";
    for (text, variable, told) in [
        (list.to_string(), "WALLET", false),
        (list.to_string(), "AGG_WALLET", true),
        (format!("{list}{own}"), "AGG_WALLET", true),
        (String::new(), "WALLET", false),
        (String::new(), "AGG_WALLET", true),
    ] {
        let folder = folder();
        let variable = format!("ANGZARR_STORE_SNAPSHOTS_AGGREGATE_{variable}_EVERY");
        let app = with_file(&folder, Some(&text)).env([(variable.as_str(), "7")]);
        let logged = Logged::new();
        let app = logged.during(app.with(agg_wallet).start()).await;
        app.expect("it starts").stop().await.unwrap();
        let lines = logged.of(log::CONFIG);
        let names: Vec<_> = lines
            .iter()
            .filter_map(|line| line.field("variables"))
            .collect();
        assert_eq!(names.len(), usize::from(told), "{variable}: {names:?}");
        assert!(
            names.iter().all(|names| names.contains(&variable)),
            "{names:?}"
        );
    }
}

/// Why: a name that is not warned of must have its effect, and one that the file lists
/// must have it as one that it does not.
#[tokio::test]
async fn an_aggregate_is_snapshotted_as_often_as_its_variable_says() {
    let listed = include_str!("../../../angzarr-build-buyin-app/angzarr.yaml");
    let cases = [None, Some(listed)].map(|text| [(text, "1"), (text, "50")]);
    for (text, every) in cases.into_iter().flatten() {
        let folder = folder();
        let given = [("ANGZARR_STORE_SNAPSHOTS_AGGREGATE_WALLET_EVERY", every)];
        let app = started(with_file(&folder, text).env(given)).await;
        deposit(&app, 1, 500).await.unwrap();
        let covers = app.store().covers("wallet").await.unwrap();
        let stream = StreamRef::try_from(&covers[0]).unwrap();
        let snapshot = app.store().read_snapshot(stream).await.unwrap();
        assert_eq!(snapshot.is_some(), every == "1", "every {every}");
        app.stop().await.unwrap();
    }
}

/// Why: a name that nobody has does nothing, so it is told in a warning, whatever it
/// holds, and must not stop the application because its file has a list; one that an
/// aggregate has does, whichever way the aggregates are known.
#[tokio::test]
async fn a_variable_of_no_aggregate_is_only_warned_of_with_a_list_and_without() {
    let of = |name: &str| format!("ANGZARR_STORE_SNAPSHOTS_AGGREGATE_{name}_EVERY");
    let listed = include_str!("../../../angzarr-build-buyin-app/angzarr.yaml");
    for text in [None, Some(listed)] {
        let nobodys = refused(text, &[(&of("NOBODY"), "hunter2")]).await;
        assert_eq!(nobodys, None, "{text:?}");
        let told = refused(text, &[(&of("WALLET"), "hunter2")]).await;
        let told = told.expect("an aggregate's");
        assert!(
            told.contains(&of("WALLET")) && !told.contains("hunter2"),
            "{told}"
        );
    }
}

/// Why: whoever names a component cannot know every name that would make two of all the
/// settings alike. Two that are the same in all are told at once; two that meet in one only
/// when it is set, since until then nothing is in doubt.
#[tokio::test]
async fn two_components_that_meet_in_one_variable_start_until_it_is_set() {
    let two = |one: &str, other: &str| {
        let entry = |name: &str| format!("  {name}: {{launch: [no-such]}}\n");
        format!("components:\n{}{}", entry(one), entry(other))
    };
    let refused = async |text: String, given: &[(&str, &str)]| {
        refused(Some(&text), given).await.expect("no such program")
    };
    let alike = "would be that of two settings";
    let told = refused(two("player", "player-inherit"), &[]).await;
    assert!(!told.contains(alike), "{told}");
    let meets = ("ANGZARR_COMPONENTS_PLAYER_ENV_DIR", "x");
    let told = refused(two("player", "player-env"), &[]).await;
    assert!(!told.contains(alike), "{told}");
    let told = refused(two("player", "player-env"), &[meets]).await;
    let both = ["components.player.env.DIR", "components.player-env.dir"];
    for part in [alike, meets.0, both[0], both[1]] {
        assert!(told.contains(part), "{part}: {told}");
    }
    let told = refused(two("gift-card", "gift_card"), &[]).await;
    assert!(told.contains(alike), "{told}");
}
