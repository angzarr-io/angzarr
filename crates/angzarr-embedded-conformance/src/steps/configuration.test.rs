//! configuration.feature: what an application's settings are read from (C-2540 to
//! C-2543), on an application that angzarr-app starts, in a folder of its own.

use std::sync::Arc;

use angzarr_app::App;
use angzarr_embedded::v1::ComponentKind;
use angzarr_embedded::{log, Registry};
use angzarr_embedded_host::{HostConfig, HostError, TokioSpawn, TokioTime};
use file_system::Os;
use test_dir::TestDir;
use tokio::runtime::Runtime;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::child::{Child, ORDER};
use crate::tests::hosted::runtime;
use crate::tests::world::Coordinator;

/// The variable of the database's place.
const DATABASE: &str = "ANGZARR_STORE_PATH";

/// An application and what its settings are read from.
#[derive(Default)]
pub(crate) struct Configured {
    file: Option<String>,
    variables: Vec<(String, String)>,
    folder: Option<TestDir>,
    started: Option<(Runtime, Result<App, HostError>)>,
}

impl Configured {
    /// Why it did not start, as an application's `main` prints it.
    fn refused(&self) -> String {
        match &self.started.as_ref().expect("its platform started it").1 {
            Ok(_) => panic!("it started"),
            Err(refused) => format!("{refused:?}"),
        }
    }

    /// The databases in its folder.
    fn databases(&self) -> Vec<String> {
        let folder = self.folder.as_ref().expect("its folder");
        let entries = std::fs::read_dir(folder.path()).expect("read");
        let names = entries.map(|entry| entry.expect("read").file_name());
        let names = names.map(|name| name.into_string().expect("UTF-8"));
        names.filter(|name| name.ends_with(".db")).collect()
    }
}

/// `w`'s components in an application, started with its file and its environment.
fn start(w: &mut Coordinator) {
    let registry = w.registry();
    let folder = TestDir::new("angzarr-conformance-settings");
    let file = folder.join("angzarr.yaml");
    let given = &mut w.apps.configured;
    if let Some(text) = &given.file {
        std::fs::write(&file, text).expect("written");
    }
    let app = angzarr_app::on_file(file)
        .env(given.variables.clone())
        .with(|to: &mut Registry| {
            *to = registry;
            Ok(())
        });
    let runtime = runtime(2, Some(&w.logged.dispatch()));
    let start = w.logged.during(app.start());
    let started = runtime.block_on(start);
    given.folder = Some(folder);
    given.started = Some((runtime, started));
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an application whose file of settings (?:is not there|names the database "([\w.]+)")$"#,
        |w, c| {
            // Declared before it is registered, as what it is sent later.
            w.aggregate("order").business.sent("CreateOrder");
            w.apps.configured.file = match c.text(0) {
                "" => None,
                database => Some(format!("store:\n  path: {database}\n")),
            };
            done()
        },
    ),
    given(
        r#"^an application with the components "([\w-]+)" and "([\w-]+)"$"#,
        |w, c| {
            w.aggregate(c.text(0));
            w.aggregate(c.text(1));
            done()
        },
    ),
    given(
        r#"^an environment that (?:sets nothing|leaves the variable of the database empty|sets the variable of the database to "([\w.]+)")$"#,
        |w, c| {
            let variables = &mut w.apps.configured.variables;
            match c.text(0) {
                "" => variables.push((DATABASE.to_string(), String::new())),
                database => variables.push((DATABASE.to_string(), database.to_string())),
            }
            done()
        },
    ),
    given(
        r#"^an environment that sets (ANGZARR_\w+) to "([^"]+)"$"#,
        |w, c| {
            let variable = (c.arg(0), c.arg(1));
            w.apps.configured.variables.push(variable);
            done()
        },
    ),
    given(
        r"^an environment that sets (ANGZARR_\w+) and (ANGZARR_\w+), which name no setting$",
        |w, c| {
            for at in [0, 1] {
                let variable = (c.arg(at), "tcp://10.0.0.1:80".to_string());
                w.apps.configured.variables.push(variable);
            }
            done()
        },
    ),
    when(
        r"^its platform starts it, handing it the file and the environment$",
        |w, _| {
            start(w);
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" accepts a CreateOrder command$"#,
        |w, c| {
            let cover = w.cover("order", c.text(0));
            let command = w.command(&cover, "CreateOrder");
            let (runtime, app) = w.apps.configured.started.as_ref().expect("started");
            let app = app.as_ref().expect("it starts");
            let recorded = runtime.block_on(async {
                app.handle(command).await.expect("accepted");
                let recorded = app.events(&cover).await.expect("read");
                app.stop().await.expect("it stops");
                recorded
            });
            assert_eq!(recorded.len(), 1);
            done()
        },
    ),
    then(
        r#"^the event is in the database "([\w.]+)", and in no other$"#,
        |w, c| {
            assert_eq!(w.apps.configured.databases(), [c.text(0)]);
            done()
        },
    ),
    then(
        r"^the start fails, and the platform is told (ANGZARR_\w+) and what it may be, but not what it was$",
        |w, c| {
            let told = w.apps.configured.refused();
            assert!(told.contains(c.text(0)), "{told}");
            let takes = ["integer-from-0", "true,false"];
            assert!(takes.iter().any(|takes| told.contains(takes)), "{told}");
            for (_, held) in &w.apps.configured.variables {
                assert!(!told.contains(held.as_str()), "{told}");
            }
            done()
        },
    ),
    then(r"^no database was made$", |w, _| {
        assert_eq!(w.apps.configured.databases(), [""; 0]);
        done()
    }),
    then(
        r"^it starts, and one warning names both variables, and not what they hold$",
        |w, _| {
            let (runtime, app) = w.apps.configured.started.as_ref().expect("started");
            let app = app.as_ref().expect("it starts");
            runtime.block_on(app.stop()).expect("it stops");
            let told = w.logged.of(log::CONFIG);
            let [warning] = &told[..] else {
                panic!("one warning: {told:?}");
            };
            assert_eq!(warning.level, tracing::Level::WARN);
            let names = warning.field("variables").expect("named");
            for (variable, held) in &w.apps.configured.variables {
                assert!(names.contains(variable.as_str()), "{names}");
                assert!(!format!("{warning:?}").contains(held.as_str()));
            }
            done()
        },
    ),
    then(
        r"^the start fails, and the platform is told both components, and the name that both would have$",
        |w, _| {
            let told = w.apps.configured.refused();
            for part in ["gift-card", "gift_card", "ANGZARR_COMPONENTS_GIFT_CARD_"] {
                assert!(told.contains(part), "{part}: {told}");
            }
            done()
        },
    ),
];

/// Set, in the process that the test below starts, to the folder that both work in.
const STOPPED_TWICE: &str = "ANGZARR_CONFORMANCE_STOPPED_TWICE";

/// What a child does that is not told to end by its input's end: it goes on, whatever the
/// program in it does, and tells the test its process, which its group is named by.
const GOES_ON: &str = r#"echo $$ >&9; "$@"; while :; do sleep 0.1; done"#;

/// Why: whoever presses Ctrl-C twice wants all of it over. A program that ends at once
/// closes its children's input, and one that does not heed that would live on, holding its
/// socket and whatever port it opened, and nobody would know whose it is.
#[test]
fn a_program_that_is_told_twice_leaves_no_child_behind() {
    if let Some(folder) = std::env::var_os(STOPPED_TWICE) {
        return is_told_twice(folder.as_ref());
    }
    let folder = TestDir::new("angzarr-conformance-twice");
    // Every process that the program starts has the other end of `told`, open at 9: it ends
    // once none is left, also of those that nobody knows of.
    let mut program = std::process::Command::new("sh")
        .args(["-c", r#"exec 9>&1 >/dev/null; exec "$@""#, "sh"])
        .arg(std::env::current_exe().expect("this binary"))
        .args([
            "--exact",
            "tests::configuration::a_program_that_is_told_twice_leaves_no_child_behind",
            "--nocapture",
        ])
        .env(STOPPED_TWICE, folder.path())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("it runs");
    let told = std::io::BufReader::new(program.stdout.take().expect("piped"));
    let (tells, groups) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut lines = std::io::BufRead::lines(told);
        while let Some(Ok(group)) = lines.next() {
            let _ = tells.send(group);
        }
    });
    let ended = program.wait().expect("it ends");
    let mut started = Vec::new();
    let left = loop {
        match groups.recv_timeout(std::time::Duration::from_secs(20)) {
            Ok(group) => started.push(group),
            Err(why) => break why == std::sync::mpsc::RecvTimeoutError::Timeout,
        }
    };
    if left {
        for group in &started {
            sent("-KILL", &format!("-{group}"));
        }
    }
    assert_eq!(ended.code(), Some(130));
    assert!(!started.is_empty(), "the child was started");
    assert!(!left, "a child lives on, of {started:?}");
}

/// Whether `kill` could send `signal` to `whom`.
fn sent(signal: &str, whom: &str) -> bool {
    let mut kill = std::process::Command::new("kill");
    let kill = kill.args([signal, "--", whom]);
    let kill = kill.stderr(std::process::Stdio::null());
    kill.status().expect("it runs").success()
}

/// An application with a child, told to stop, and again while its `main` has not ended.
fn is_told_twice(folder: &std::path::Path) {
    let child = Child::new(folder, ComponentKind::Aggregate, ORDER);
    let mut components = Child::entries(&[child]);
    let component = &mut components[0].1;
    let mut launch: Vec<String> = ["sh", "-c", GOES_ON, "sh"].map(String::from).to_vec();
    launch.extend(component.launch.take().expect("its launch"));
    component.launch = Some(launch);
    component.inherit_env = Some(true);
    let mut config = HostConfig {
        components,
        ..HostConfig::default()
    };
    config.store.in_memory = true;
    let files = Os::new(os::host(), folder).expect("an absolute folder");
    runtime(2, None).block_on(async {
        let (spawn, time) = (Arc::new(TokioSpawn::current()), TokioTime::new());
        let nothing = |_: &mut Registry| Ok(());
        let app = angzarr_app::run_with(config, "/tmp", Arc::new(files), spawn, time, nothing);
        let app = app.await.expect("it starts");
        let terminated = app.terminated().expect("it hears them");
        let own = std::process::id().to_string();
        assert!(sent("-TERM", &own));
        terminated.await;
        assert!(sent("-TERM", &own));
        std::future::pending::<()>().await;
    });
}
