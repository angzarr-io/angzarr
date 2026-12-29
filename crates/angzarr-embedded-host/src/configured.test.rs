use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::{Answer, Registry};
use angzarr_proto::time::SignedDuration;
use test_dir::TestDir;

use super::*;
use crate::app::tests::{
    fixtures, kernel, nothing, player, player_config, run_config, sit_down, written,
};
use crate::fake_child::{mode, noted, SOCKETS};

/// `register` is called with the remote aggregates already registered, and
/// what it registers is the kernel's too.
#[tokio::test(flavor = "multi_thread")]
async fn run_calls_register_for_the_in_process_aggregates() {
    let mut config = player_config();
    config.store.in_memory = true;
    let app = run_config(&config, |registry: &mut Registry| {
        assert_eq!(
            registry
                .command_handler("player", NoHandler, fixtures::descriptor("player"))
                .err(),
            Some(Misconfigured::DuplicateComponent {
                component: "player".to_string(),
            }),
            "the remote aggregate is registered before register runs"
        );
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(
        app.registry().catalog().aggregates().collect::<Vec<_>>(),
        ["player"],
        "the app's registry is the one run filled"
    );
    drop(app);
}

/// The SQLite store is at the config's path: what one run wrote, the next
/// reads, and the next command reaches the child with it.
#[tokio::test(flavor = "multi_thread")]
async fn the_store_is_the_configured_sqlite_file() {
    let dir = TestDir::new("angzarr-host-app");
    let mut config = player_config();
    config.store.path = dir.join("app.db");
    config.store.in_memory = false;
    let app = run_config(&config, nothing).await.unwrap();
    app.handle(sit_down(1)).await.unwrap();
    drop(app);
    assert!(crate::disk::exists(dir.join("app.db")));
    let app = run_config(&config, nothing).await.unwrap();
    app.handle(sit_down(2)).await.unwrap();
    let events: Vec<_> = app
        .events(&player())
        .await
        .unwrap()
        .into_iter()
        .map(|p| angzarr_embedded::angzarr_router::page_event(&p).cloned())
        .collect();
    assert_eq!(events, [Some(noted(0)), Some(noted(1))]);
    drop(app);
}

/// Why: the host is in control: every file an application touches is on the
/// one filesystem it is given, so a host, or a test, sees and replaces each.
/// Here a re-rooted one, whose paths are nowhere on the real disk: the
/// config is read there, SQLite opens the store and the child serves on its
/// socket where it places them, the socket's file is removed there, and the
/// backup before a migration is made there, beside the store. Guards a
/// filesystem of the crate's own at any of them.
#[tokio::test(flavor = "multi_thread")]
async fn every_file_the_app_touches_is_on_the_filesystem_the_host_gives() {
    use crate::fake_child::{launch, AGGREGATE_ENV, MODE_ENV, NAME_ENV};
    use angzarr_store_sqlite::connect::Backup;
    use file_system::{Call, Fs, Perms, Recording, Rooted};
    use os::Mode;
    let rooted = Arc::new(Rooted::temp().unwrap());
    let fs = Arc::new(Recording::over(Arc::clone(&rooted) as Arc<dyn Fs>));
    let given = || Arc::clone(&fs) as Arc<dyn Fs>;
    let (dir, sockets) = (Path::new("/angzarr-app"), Path::new("/angzarr-run"));
    for made in [dir, sockets] {
        rooted.create_dir_all(made, Mode::DIR).unwrap();
    }
    let (config, store) = (dir.join("angzarr.yaml"), dir.join("app.db"));
    let body = crate::config::stamped(&format!(
        "component:\n  - name: PlayerAggregate\n    kind: aggregate\n    language: python\n    \
         launch: {:?}\n    env:\n      {MODE_ENV}: {:?}\n      {NAME_ENV}: PlayerAggregate\n      \
         {AGGREGATE_ENV}: player\nstore:\n  path: {}\n",
        launch(),
        mode::SERVE,
        store.display(),
    ));
    rooted
        .write_atomic(&config, body.as_bytes(), Perms::Exact(Mode::FILE))
        .unwrap();

    let app = run(
        &config,
        sockets,
        given(),
        crate::counted::current(),
        crate::TokioTime::new(),
        nothing,
    )
    .await
    .expect("the app runs on the filesystem it is given");
    assert!(rooted.exists(&store).unwrap(), "its store there");
    let found = rooted.read_dir(sockets).unwrap();
    assert_eq!(found.len(), 1, "its child's socket there: {found:?}");
    let socket = sockets.join(&found[0].name);
    let answer = app.handle(sit_down(1)).await;
    assert!(matches!(answer, Ok(Answer::Accepted(_))), "{answer:?}");
    app.shutdown(std::time::Duration::ZERO).await;
    assert_eq!(rooted.read_dir(sockets).unwrap().len(), 0, "and removed");
    let removed = Call::RemoveFile(socket);
    assert_eq!(fs.calls(), [removed.clone(), removed]);

    // The backup of an older store: on that filesystem, beside the store, and
    // named by the time that the application runs on.
    let time: Arc<dyn Time> = Arc::new(crate::TokioTime::new());
    let settings = store_settings(&store, given(), Arc::clone(&time));
    let backer = settings.backer.expect("a store is backed up");
    assert!(Arc::ptr_eq(&backer.fs, &given()), "the given one");
    assert!(Arc::ptr_eq(&backer.time, &time), "the given one");
    assert_eq!(settings.backups, Backup::Into(dir.to_path_buf()));

    for path in [dir, sockets] {
        assert!(!crate::disk::exists(path), "nothing on the real disk");
    }
}

/// An application opens the database beside its config, not in the directory
/// it was started from (ruling 632): the working directory here is the
/// crate's, and it is an operator's or a service manager's to choose.
#[tokio::test(flavor = "multi_thread")]
async fn a_relative_store_path_is_opened_in_the_configs_folder() {
    let dir = TestDir::new("angzarr-host-app");
    let path = written(&dir, "store:\n  path: beside-its-config.db\n");
    let app = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        crate::counted::current(),
        crate::TokioTime::new(),
        nothing,
    )
    .await
    .unwrap();
    app.shutdown(std::time::Duration::ZERO).await;
    assert!(crate::disk::exists(dir.join("beside-its-config.db")));
}

/// A kernel of the app's settings retries a step's retryable failure as the
/// config's `retry` says, and suspends a handler at its `suspend_after`, the
/// defaults (the kernel's) when it is left out: retrying is on with no config.
#[tokio::test(flavor = "multi_thread")]
async fn the_kernel_follows_the_configs_retry_setting() {
    use angzarr_embedded::OnRetryable;
    let dir = TestDir::new("angzarr-host-app");
    let path = written(&dir, "store:\n  in_memory: true\n");
    let app = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        crate::counted::current(),
        crate::TokioTime::new(),
        nothing,
    )
    .await
    .unwrap();
    assert_eq!(kernel(&app).retryable(), OnRetryable::default());
    assert_eq!(kernel(&app).settings().suspended_after().get(), 128);
    drop(app);
    let path = written(
        &dir,
        "store:\n  in_memory: true\nretry:\n  max_retries: 5\n  max_race_runs: 4\n  \
         initial_backoff_ms: 50\n  multiplier: 3.0\n  max_backoff_ms: 1000\n  jitter: 0.5\n  \
         suspend_after: 3\n",
    );
    let app = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        crate::counted::current(),
        crate::TokioTime::new(),
        nothing,
    )
    .await
    .unwrap();
    assert_eq!(
        kernel(&app).retryable(),
        OnRetryable {
            max_retries: 5,
            max_race_runs: std::num::NonZeroU32::new(4).unwrap(),
            backoff: angzarr_embedded::Backoff {
                initial: SignedDuration::from_millis(50),
                multiplier: 3.0,
                max: SignedDuration::from_millis(1_000),
                jitter: 0.5,
            },
        }
    );
    assert_eq!(kernel(&app).settings().suspended_after().get(), 3);
    drop(app);
}

/// A kernel of the app's settings stores snapshots as the config's
/// `store.snapshots` says: by the kernel's default when it is left out.
#[tokio::test(flavor = "multi_thread")]
async fn the_kernel_follows_the_configs_snapshot_setting() {
    use angzarr_embedded::SnapshotPolicy;
    use std::num::NonZeroU64;
    let dir = TestDir::new("angzarr-host-app");
    let path = written(&dir, "store:\n  in_memory: true\n");
    let app = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        crate::counted::current(),
        crate::TokioTime::new(),
        nothing,
    )
    .await
    .unwrap();
    assert_eq!(kernel(&app).snapshots(), &SnapshotPolicy::default());
    drop(app);
    let path = written(
        &dir,
        "store:\n  in_memory: true\n  snapshots:\n    every: 3\n    aggregate:\n      \
         table:\n        every: 7\n",
    );
    let app = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        crate::counted::current(),
        crate::TokioTime::new(),
        nothing,
    )
    .await
    .unwrap();
    let n = |events: u64| NonZeroU64::new(events).unwrap();
    assert_eq!(
        kernel(&app).snapshots(),
        &SnapshotPolicy::every(n(3)).aggregate("table", n(7))
    );
    drop(app);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_config_is_unreadable() {
    let dir = TestDir::new("angzarr-host-app");
    let path = dir.join("angzarr.yaml");
    assert_eq!(
        run(
            &path,
            SOCKETS,
            crate::disk::given(),
            crate::counted::current(),
            crate::TokioTime::new(),
            nothing
        )
        .await
        .err(),
        Some(HostError::ConfigUnreadable {
            path: path.display().to_string(),
            kind: "NotFound".to_string(),
            ext_err_txt: std::io::Error::from_raw_os_error(libc::ENOENT).to_string(),
        })
    );
}

/// A config that does not load is invalid, its cause the reader's error:
/// an unknown key at its key path, YAML the reader does not take (the old
/// TOML among it) and a file of a newer version.
#[tokio::test(flavor = "multi_thread")]
async fn an_invalid_config_is_refused_where_it_goes_wrong() {
    let dir = TestDir::new("angzarr-host-app");
    let path = written(&dir, "store:\n  in_memory: true\n  lanuch: 1\n");
    let refused = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        crate::counted::current(),
        crate::TokioTime::new(),
        nothing,
    )
    .await
    .err();
    assert!(
        matches!(
            &refused,
            Some(HostError::ConfigInvalid { path: at, cause })
                if *at == path.display().to_string()
                    && cause.to_string().starts_with("angzarr-yaml-load-failed-at ")
                    && cause.to_string().contains("problem.key_path=store.lanuch")
        ),
        "{refused:?}"
    );
    for text in ["[[aggregate]\n", "schema_version: 8\n"] {
        crate::disk::write(&path, text).unwrap();
        assert!(
            matches!(
                run(
                    &path,
                    SOCKETS,
                    crate::disk::given(),
                    crate::counted::current(),
                    crate::TokioTime::new(),
                    nothing
                )
                .await
                .err(),
                Some(HostError::ConfigInvalid { .. })
            ),
            "{text:?}"
        );
    }
}

/// A config in hand runs as the same config read from its file does.
#[tokio::test(flavor = "multi_thread")]
async fn a_config_in_hand_runs_as_its_file_does() {
    let dir = TestDir::new("angzarr-host-app");
    let body = "store:\n  in_memory: true\nretry:\n  max_retries: 7\n";
    let path = written(&dir, body);
    let text = crate::disk::read_to_string(&path).unwrap();
    let config = crate::config::parse(&text, "angzarr.yaml").unwrap();
    let from_file = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        crate::counted::current(),
        crate::TokioTime::new(),
        nothing,
    )
    .await
    .unwrap();
    let in_hand = run_config(&config, nothing).await.unwrap();
    assert_eq!(kernel(&in_hand).retryable().max_retries, 7);
    assert_eq!(kernel(&in_hand).retryable(), kernel(&from_file).retryable());
}

/// A component in a language the application did not load is refused
/// before anything starts, with its key path and the languages loaded; the
/// application that loads the language runs (owner ruling:
/// `language` is a closed set, populated by the languages loaded).
#[tokio::test(flavor = "multi_thread")]
async fn a_language_not_loaded_is_refused_and_one_loaded_runs() {
    use crate::config::{Language, Languages};
    let dir = TestDir::new("angzarr-host-app");
    let path = written(
        &dir,
        "component:\n  - name: table\n    kind: aggregate\n    language: rustacean\n\
         store:\n  in_memory: true\n",
    );
    let refused = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        crate::counted::current(),
        crate::TokioTime::new(),
        nothing,
    )
    .await
    .err();
    assert_eq!(
        refused,
        Some(HostError::UnknownLanguage {
            component: "table".to_string(),
            language: "rustacean".to_string(),
            loaded: "python,rust".to_string(),
        })
    );
    let languages = Languages::builtin().with(Language::in_process("rustacean"));
    let app = run_with_languages(
        &path,
        SOCKETS,
        languages,
        crate::disk::given(),
        crate::counted::current(),
        crate::TokioTime::new(),
        |registry: &mut Registry| {
            registry.command_handler("table", NoHandler, fixtures::descriptor("table"))?;
            Ok(())
        },
    )
    .await;
    assert!(app.is_ok(), "{:?}", app.err());
}

/// Why: the owner's ruling: `run` is the generated main's one
/// call, and every task it runs is the host's. The config's read, which
/// blocks, is handed to the host's spawner, counted, never to a blocking
/// pool or a thread of angzarr's; so are the watch of its store's write lock
/// (the wedge bound, decision 14.164), which its SQLite store has, and the
/// tests of its store's medium while it refuses writes (decision 14.200).
/// An
/// application of in-process components only runs nothing else off its
/// caller.
#[tokio::test(flavor = "multi_thread")]
async fn run_hands_its_config_read_to_the_hosts_spawner() {
    let dir = TestDir::new("angzarr-host-app");
    let path = written(
        &dir,
        "component:\n  - name: table\n    kind: aggregate\n    language: rust\n\
         store:\n  in_memory: true\n",
    );
    let counting = crate::counted::Counting::on(tokio::runtime::Handle::current());
    let app = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        counting.clone(),
        crate::TokioTime::new(),
        |registry: &mut Registry| {
            registry.command_handler("table", NoHandler, fixtures::descriptor("table"))?;
            Ok(())
        },
    )
    .await;
    assert!(app.is_ok(), "{:?}", app.err());
    assert_eq!(
        counting.spawned(),
        3,
        "the config's read, the wedge bound's watch, and the medium's tests"
    );
}

/// A store that cannot be opened fails the run, its cause the kernel's
/// store error; the children started are stopped.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_cannot_open_fails_the_run() {
    let dir = TestDir::new("angzarr-host-app");
    let mut config = player_config();
    config.store.path = dir.join("no/such/dir/app.db");
    config.store.in_memory = false;
    let failed = run_config(&config, nothing).await.err();
    assert!(
        matches!(&failed, Some(HostError::Store { store, .. }) if store.ends_with("app.db")),
        "{failed:?}"
    );
}

/// A handler registering nothing useful: only its name is asked for.
struct NoHandler;

impl angzarr_embedded::angzarr_router::cpb::CommandHandlerService for NoHandler {
    fn handle<'a>(
        &'a self,
        _: &'a angzarr_embedded::angzarr_router::cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<
        'a,
        Result<
            angzarr_embedded::angzarr_router::cpb::HandleResponse,
            angzarr_embedded::angzarr_router::error::CodedError,
        >,
    > {
        Box::pin(async move { unreachable!("never registered") })
    }

    fn record<'a>(
        &'a self,
        _: &'a angzarr_embedded::angzarr_router::cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<
        'a,
        Result<
            angzarr_embedded::angzarr_router::cpb::RecordResponse,
            angzarr_embedded::angzarr_router::error::CodedError,
        >,
    > {
        Box::pin(async move { unreachable!("never registered") })
    }
}

/// Who may reach a component from outside, as its config says.
mod exposure {
    use angzarr_coordinator::Reach;
    use angzarr_embedded::angzarr_router::cpb::CommandHandlerService;
    use angzarr_embedded::angzarr_router::cpb::{
        handle_response, Accepted, HandleCall, HandleResponse, RecordCall, RecordResponse,
    };
    use angzarr_embedded::angzarr_router::error::CodedError;
    use angzarr_embedded::angzarr_router::send::BoxFuture;
    use angzarr_embedded::angzarr_router::Deadline;

    use super::fixtures::*;
    use super::*;
    use crate::config::{ComponentConfig, Expose};

    /// An in-process component's entry, exposed `expose`.
    fn in_process(name: &str, expose: Expose) -> ComponentConfig {
        ComponentConfig {
            name: name.to_string(),
            language: "rust".to_string(),
            kind: crate::config::ComponentKindConfig::Aggregate,
            upcasts: None,
            launch: None,
            entry: Vec::new(),
            dir: None,
            env: Default::default(),
            inherit_env: false,
            expose,
        }
    }

    /// An aggregate answering every input with no events; its kind is its
    /// descriptor's.
    struct Quiet;

    impl CommandHandlerService for Quiet {
        fn handle<'a>(
            &'a self,
            _: &'a HandleCall,
            _deadline: Deadline,
        ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
            Box::pin(async move {
                Ok(HandleResponse {
                    answer: Some(handle_response::Answer::Accepted(Accepted::default())),
                    rules_version: VERSION.to_string(),
                    serialization: None,
                })
            })
        }

        fn record<'a>(
            &'a self,
            req: &'a RecordCall,
            _deadline: Deadline,
        ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
            Box::pin(async move { no_facts(req) })
        }
    }

    /// `quiet`, exposed `expose`.
    async fn quiet(expose: Expose) -> Result<RunApp, HostError> {
        let mut config = HostConfig {
            components: vec![in_process("quiet", expose)],
            ..HostConfig::default()
        };
        config.store.in_memory = true;
        run_config(&config, move |registry: &mut Registry| {
            registry.command_handler("quiet", Quiet, descriptor("quiet"))?;
            Ok(())
        })
        .await
    }

    /// Why: every edge in front of the App asks its exposure, so it must be
    /// the config's: each component as far as its entry's `expose`.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_apps_exposure_is_the_configs() {
        for (expose, reach) in [
            (Expose::None, Reach::None),
            (Expose::Loopback, Reach::Loopback),
            (Expose::Ip, Reach::Ip),
        ] {
            let app = quiet(expose).await.unwrap();
            assert_eq!(app.exposure(), &Exposure::new([("quiet", reach)]));
        }
    }

    /// The components of the tests below, each with the aggregate it owns: one
    /// has another aggregate's name, one is named as its own.
    const OWNERS: [(&str, &str); 3] = [("right", "left"), ("agg-right", "right"), ("own", "own")];

    /// The exposure of the application of [`OWNERS`], each exposed as `as_far`
    /// says, in process or each a child.
    async fn of_owners(as_far: [Expose; 3], children: bool) -> Exposure {
        let entry = |((name, owns), expose): ((&str, &str), Expose)| match children {
            true => ComponentConfig {
                expose,
                ..crate::fake_child::aggregate(owns, name, mode::SERVE)
            },
            false => in_process(name, expose),
        };
        let mut config =
            crate::fake_child::config(OWNERS.into_iter().zip(as_far).map(entry).collect());
        config.store.in_memory = true;
        let register = |registry: &mut Registry| {
            let ours = OWNERS.iter().filter(|_| !children);
            for (name, owns) in ours {
                let mut owner = descriptor(owns);
                owner.name = name.to_string();
                registry.command_handler(owns, Quiet, owner)?;
            }
            Ok(())
        };
        let app = run_config(&config, register).await.expect("the app runs");
        let exposure = app.exposure().clone();
        app.shutdown(std::time::Duration::ZERO).await;
        exposure
    }

    /// Why: an entry names its component, and a caller asks for an aggregate.
    /// One that has another component's name would be opened to the network by
    /// that component's entry, and the one it says to open would be hidden.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_entry_exposes_the_aggregate_that_its_component_owns() {
        let all = [
            (Expose::None, Reach::None),
            (Expose::Loopback, Reach::Loopback),
            (Expose::Ip, Reach::Ip),
        ];
        for (left, to_left) in all {
            for (right, to_right) in all {
                let owned = [("left", to_left), ("right", to_right), ("own", to_left)];
                for children in [false, true] {
                    assert_eq!(
                        of_owners([left, right, left], children).await,
                        Exposure::new(owned),
                        "children: {children}"
                    );
                }
            }
        }
    }

    /// Why: where it is not known what a component owns, nothing may be reached
    /// by its name: an entry whose component no host has described yet.
    #[tokio::test]
    async fn an_entry_whose_component_is_not_known_exposes_nothing() {
        let child = ComponentConfig {
            expose: Expose::Ip,
            ..crate::fake_child::aggregate("player", "player", mode::SERVE)
        };
        let config = crate::fake_child::config(vec![child]);
        let languages = Languages::builtin();
        let configured = App::from_config(&config, &languages, Host::none(), nothing);
        assert_eq!(configured.await.unwrap().exposure, Exposure::default());
    }
}

/// Every component is listed (owner ruling): an in-process
/// component's entry names what the application's `register`
/// registers, and `run` holds the two to each other, by name and kind. A
/// listed one nobody registered is refused, and so is one registered and
/// listed nowhere; the children started are stopped.
mod listing {
    use crate::described::Described as _;
    use angzarr_embedded::angzarr_router::cpb::{self, ProjectorService};
    use angzarr_embedded::angzarr_router::cpb::{ProjectRequest, ProjectResponse};
    use angzarr_embedded::angzarr_router::error::CodedError;
    use angzarr_embedded::angzarr_router::policy::PolicyDispatch;
    use angzarr_embedded::angzarr_router::send::BoxFuture;
    use angzarr_embedded::angzarr_router::Deadline;

    use super::fixtures::*;
    use super::*;
    use crate::config::{ComponentConfig, ComponentKindConfig, Expose};

    /// A policy from "left" to "right" that answers nothing: what a listing
    /// test registers, its one event giving it its source.
    fn idle_policy(name: &str) -> PolicyDispatch {
        PolicyDispatch::new(name).on_event("left", MET.trim_start_matches('/'), |_, _| Ok(vec![]))
    }

    /// An in-process `component` entry of `kind`.
    fn listed(name: &str, kind: ComponentKindConfig) -> ComponentConfig {
        ComponentConfig {
            name: name.to_string(),
            language: "rust".to_string(),
            kind,
            upcasts: None,
            launch: None,
            entry: Vec::new(),
            dir: None,
            env: Default::default(),
            inherit_env: false,
            expose: Expose::None,
        }
    }

    /// A projector that projects nothing.
    struct Still;

    impl ProjectorService for Still {
        fn project<'a>(
            &'a self,
            _: &'a ProjectRequest,
            _deadline: Deadline,
        ) -> BoxFuture<'a, Result<ProjectResponse, CodedError>> {
            Box::pin(async move { Ok(ProjectResponse::default()) })
        }
    }

    impl crate::described::Named for Still {
        fn name(&self) -> &str {
            "left-view"
        }
    }

    /// What `register` registers: each of `left` and `right` as an aggregate,
    /// `left-right` as a policy, `left-view` as a projector, as `with`
    /// says.
    #[derive(Clone, Copy, Default)]
    struct With {
        right: bool,
        policy: bool,
        projector: bool,
    }

    /// `components` and an in-memory store, run with `left` registered
    /// and what `with` adds.
    async fn ran(components: Vec<ComponentConfig>, with: With) -> Result<RunApp, HostError> {
        let mut config = HostConfig {
            components,
            ..HostConfig::default()
        };
        config.store.in_memory = true;
        run_config(&config, move |registry: &mut Registry| {
            let rendezvous = || Meeting(std::sync::Arc::new(Rendezvous::of(1)));
            registry.command_handler("left", rendezvous(), descriptor("left"))?;
            if with.right {
                registry.command_handler("right", rendezvous(), descriptor("right"))?;
            }
            if with.policy {
                registry.dispatch_policy(idle_policy("left-right"))?;
            }
            if with.projector {
                registry.handler_projector(&["left"], Still)?;
            }
            Ok(())
        })
        .await
    }

    /// Every kind listed and registered in process runs.
    #[tokio::test(flavor = "multi_thread")]
    async fn every_listed_in_process_component_registered_runs() {
        let mut upcaster = listed("left-upcaster", ComponentKindConfig::Upcaster);
        upcaster.upcasts = Some("left".to_string());
        let app = ran(
            vec![
                listed("left", ComponentKindConfig::Aggregate),
                listed("right", ComponentKindConfig::Aggregate),
                listed("left-right", ComponentKindConfig::Policy),
                listed("left-view", ComponentKindConfig::Projector),
                upcaster,
            ],
            With {
                right: true,
                policy: true,
                projector: true,
            },
        )
        .await;
        assert!(app.is_ok(), "{:?}", app.err());
    }

    /// Why (component-options.md, component_name): an entry names a component by
    /// its one name, as `angzarr scaffold app` writes it, also where that is not
    /// the aggregate it owns. The aggregate's own name lists no component.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_aggregates_component_is_listed_by_its_own_name() {
        let run = async |name: &str| {
            let mut config = HostConfig {
                components: vec![listed(name, ComponentKindConfig::Aggregate)],
                ..HostConfig::default()
            };
            config.store.in_memory = true;
            let register = |registry: &mut Registry| {
                let mut owner = descriptor("left");
                owner.name = "agg-left".to_string();
                let meeting = Meeting(std::sync::Arc::new(Rendezvous::of(1)));
                registry.command_handler("left", meeting, owner).map(drop)
            };
            run_config(&config, register).await.map(drop)
        };
        assert_eq!(run("agg-left").await, Ok(()));
        assert_eq!(
            run("left").await,
            Err(HostError::NotRegistered {
                aggregate: "left".to_string(),
                kind: "COMPONENT_KIND_AGGREGATE".to_string(),
            })
        );
    }

    /// A listed in-process component nobody registered, of each kind, is
    /// refused by its name and kind.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_listed_component_nobody_registered_is_refused() {
        let left = || listed("left", ComponentKindConfig::Aggregate);
        for (component, kind) in [
            (
                listed("right", ComponentKindConfig::Aggregate),
                "COMPONENT_KIND_AGGREGATE",
            ),
            (
                listed("left-right", ComponentKindConfig::Policy),
                "COMPONENT_KIND_POLICY",
            ),
            (
                listed("left-view", ComponentKindConfig::Projector),
                "COMPONENT_KIND_PROJECTOR",
            ),
            (
                listed("left-mail", ComponentKindConfig::Reactor),
                "COMPONENT_KIND_REACTOR",
            ),
        ] {
            let name = component.name.clone();
            assert_eq!(
                ran(vec![left(), component], With::default()).await.err(),
                Some(HostError::NotRegistered {
                    aggregate: name,
                    kind: kind.to_string(),
                }),
                "{kind}"
            );
        }
    }

    /// A reactor registered in process is what an entry of its name and kind lists.
    ///
    /// Why: a host that knew no such name would refuse the application that lists it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reactor_registered_in_process_is_listed_by_its_kind() {
        struct Mails;
        impl cpb::ReactorService for Mails {
            fn react<'a>(
                &'a self,
                _: &'a cpb::ReactorTrigger,
                _: Deadline,
            ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
                unreachable!("nothing happens")
            }
        }
        let mut config = HostConfig {
            components: vec![
                listed("left", ComponentKindConfig::Aggregate),
                listed("left-mail", ComponentKindConfig::Reactor),
            ],
            ..HostConfig::default()
        };
        config.store.in_memory = true;
        let register = |registry: &mut Registry| {
            let meeting = Meeting(std::sync::Arc::new(Rendezvous::of(1)));
            registry.command_handler("left", meeting, descriptor("left"))?;
            let reactor = angzarr_embedded::v1::ComponentDescriptor {
                name: "left-mail".to_string(),
                rules_version: "1.0.0".to_string(),
                kind: Some(angzarr_embedded::v1::component_descriptor::Kind::Reactor(
                    angzarr_embedded::v1::ReactorDescriptor {
                        input_aggregates: vec!["left".to_string()],
                        ..Default::default()
                    },
                )),
            };
            registry.reactor(reactor, Mails).map(drop)
        };
        assert_eq!(run_config(&config, register).await.map(drop), Ok(()));
    }

    /// An in-process upcaster's aggregate is one registered here; one naming
    /// an aggregate nobody registered is refused, and one naming none is
    /// refused as an upcaster with no aggregate.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_in_process_upcaster_names_a_registered_aggregate() {
        let left = || listed("left", ComponentKindConfig::Aggregate);
        let mut nowhere = listed("upcaster", ComponentKindConfig::Upcaster);
        nowhere.upcasts = Some("nowhere".to_string());
        assert_eq!(
            ran(vec![left(), nowhere], With::default()).await.err(),
            Some(HostError::UpcastsUnregistered {
                component: "upcaster".to_string(),
                aggregate: "nowhere".to_string(),
            })
        );
        let none = listed("upcaster", ComponentKindConfig::Upcaster);
        assert_eq!(
            ran(vec![left(), none], With::default()).await.err(),
            Some(HostError::UpcasterNoAggregate {
                aggregate: "upcaster".to_string(),
            })
        );
    }

    /// A component registered in process that no `component` entry lists,
    /// of each kind, is refused by its name and kind.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_registered_component_listed_nowhere_is_refused() {
        assert_eq!(
            ran(Vec::new(), With::default()).await.err(),
            Some(HostError::NotListed {
                aggregate: "left".to_string(),
                kind: "COMPONENT_KIND_AGGREGATE".to_string(),
            })
        );
        let aggregates = || {
            vec![
                listed("left", ComponentKindConfig::Aggregate),
                listed("right", ComponentKindConfig::Aggregate),
            ]
        };
        assert_eq!(
            ran(
                aggregates(),
                With {
                    right: true,
                    policy: true,
                    ..With::default()
                }
            )
            .await
            .err(),
            Some(HostError::NotListed {
                aggregate: "left-right".to_string(),
                kind: "COMPONENT_KIND_POLICY".to_string(),
            })
        );
        assert_eq!(
            ran(
                aggregates(),
                With {
                    right: true,
                    projector: true,
                    ..With::default()
                }
            )
            .await
            .err(),
            Some(HostError::NotListed {
                aggregate: "left-view".to_string(),
                kind: "COMPONENT_KIND_PROJECTOR".to_string(),
            })
        );
    }

    /// A policy whose name is listed as an aggregate's is not that aggregate:
    /// names are held to their kind.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_listing_of_another_kind_does_not_list_a_component() {
        let mut config = HostConfig {
            components: vec![
                listed("left", ComponentKindConfig::Aggregate),
                listed("right", ComponentKindConfig::Aggregate),
            ],
            ..HostConfig::default()
        };
        config.store.in_memory = true;
        let refused = run_config(&config, |registry: &mut Registry| {
            registry.command_handler(
                "left",
                Meeting(std::sync::Arc::new(Rendezvous::of(1))),
                descriptor("left"),
            )?;
            registry.dispatch_policy(idle_policy("right"))?;
            Ok(())
        })
        .await
        .err();
        assert_eq!(
            refused,
            Some(HostError::NotRegistered {
                aggregate: "right".to_string(),
                kind: "COMPONENT_KIND_AGGREGATE".to_string(),
            })
        );
    }

    /// A component listed as one kind and registered as another is both:
    /// refused as the listed kind nobody registered.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_component_registered_as_another_kind_is_refused() {
        assert_eq!(
            ran(
                vec![listed("left", ComponentKindConfig::Policy)],
                With::default()
            )
            .await
            .err(),
            Some(HostError::NotRegistered {
                aggregate: "left".to_string(),
                kind: "COMPONENT_KIND_POLICY".to_string(),
            })
        );
    }
}

/// A host that owns its store, from its config; and the store `run` opens.
mod hosted {
    use angzarr_ports::memory::MemoryStore;

    use super::*;

    /// `body` stamped at the current version, read as a config.
    fn configured(body: &str) -> HostConfig {
        crate::config::parse(&crate::config::stamped(body), "angzarr.yaml").unwrap()
    }

    /// F4: a host that brings its own store keeps the config's checks: an
    /// in-process component listed and not registered is refused, as
    /// `run_with` refuses it, and the config's kernel settings are the
    /// App's.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_host_bringing_its_own_store_keeps_the_configs_checks() {
        let listed =
            configured("component:\n  - name: table\n    kind: aggregate\n    language: rust\n");
        let host = Host::start(
            listed.clone(),
            SOCKETS,
            crate::disk::given(),
            crate::TokioTime::new(),
        )
        .await
        .unwrap();
        let refused = App::from_config(&listed, &Languages::builtin(), host, nothing).await;
        assert_eq!(
            refused.err().map(|e| e.to_string()),
            Some(
                HostError::NotRegistered {
                    aggregate: "table".to_string(),
                    kind: "COMPONENT_KIND_AGGREGATE".to_string(),
                }
                .to_string()
            )
        );
        let retrying = configured("retry:\n  max_retries: 5\n");
        let host = Host::start(
            retrying.clone(),
            SOCKETS,
            crate::disk::given(),
            crate::TokioTime::new(),
        )
        .await
        .unwrap();
        let app = App::from_config(&retrying, &Languages::builtin(), host, nothing)
            .await
            .expect("the config holds")
            .stores(Arc::new(MemoryStore::new()), crate::TokioTime::new())
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        assert_eq!(kernel(&app).retryable().max_retries, 5);
    }

    /// Decision 14.164 (the owner's ruling): readiness names
    /// a wedged store, so `run`'s one store is named by the file the
    /// config gives it, which an operator can find.
    #[tokio::test(flavor = "multi_thread")]
    async fn runs_store_is_named_by_its_file() {
        use crate::stores::Stores as _;
        let dir = TestDir::new("angzarr-host-app");
        let mut config = player_config();
        config.store.path = dir.join("named.db");
        config.store.in_memory = false;
        let app = run_config(&config, nothing).await.unwrap();
        assert_eq!(
            app.stores().named(&()),
            dir.join("named.db").display().to_string()
        );
        app.shutdown(std::time::Duration::ZERO).await;
    }

    /// F18: `run`'s SQLite store is closed by the shutdown, not dropped:
    /// once it returns, the file is whole on its own, its write-ahead log
    /// checkpointed and gone, for a host that goes on to back it up.
    #[tokio::test(flavor = "multi_thread")]
    async fn shutdown_closes_runs_sqlite_store() {
        let dir = TestDir::new("angzarr-host-app");
        let mut config = player_config();
        config.store.path = dir.join("app.db");
        config.store.in_memory = false;
        config.store.in_memory = false;
        let app = run_config(&config, nothing).await.unwrap();
        app.handle(sit_down(1)).await.unwrap();
        assert!(
            crate::disk::exists(dir.join("app.db-wal")),
            "the store writes ahead"
        );
        let shutdown = app.shutdown(std::time::Duration::ZERO).await;
        assert_eq!(shutdown.stores, Ok(()));
        assert!(
            !crate::disk::exists(dir.join("app.db-wal")),
            "the log is checkpointed"
        );
    }
}
