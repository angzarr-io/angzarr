//! configuration.feature: what an application's settings are read from (C-2540 to
//! C-2543), on an application that angzarr-app starts, in a folder of its own.

use angzarr_app::App;
use angzarr_embedded::{log, Registry};
use angzarr_embedded_host::HostError;
use test_dir::TestDir;
use tokio::runtime::Runtime;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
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
            for part in ["gift-card", "gift_card", "ANGZARR_COMPONENT_GIFT_CARD_"] {
                assert!(told.contains(part), "{part}: {told}");
            }
            done()
        },
    ),
];
