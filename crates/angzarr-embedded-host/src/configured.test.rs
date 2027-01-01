use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::{Answer, Registry};
use angzarr_proto::time::SignedDuration;
use std::num::NonZeroU16;
use std::path::Path;
use std::sync::Arc;
use test_dir::TestDir;

use super::*;
use crate::app::tests::{
    fixtures, kernel, nothing, player_config, run_config, sit_down, written, SqliteApp,
};
use crate::fake_child::{mode, SOCKETS};

/// `body` stamped at the current version, read as a config.
fn of(body: &str) -> HostConfig {
    crate::config::parse(&crate::config::stamped(body), "angzarr.yaml").unwrap()
}

/// The config at `path`, as an application that is given a spawner reads it.
async fn read(path: &Path) -> Result<HostConfig, HostError> {
    let path = path.to_path_buf();
    crate::config::read_on(&*crate::counted::current(), crate::disk::given(), path).await
}

/// `register` is called with the remote aggregates already registered, and
/// what it registers is the kernel's too.
#[tokio::test(flavor = "multi_thread")]
async fn register_is_called_for_the_in_process_aggregates() {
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
        "the app's registry is the one filled so"
    );
    drop(app);
}

/// A kernel of the app's settings retries a step's retryable failure as the
/// config's `retry` says, suspends a handler at its `suspend_after`, and gives up an event at
/// its `dead_letter_after_crashes`, the defaults (the kernel's) when it is left out: retrying is on with no config.
#[tokio::test(flavor = "multi_thread")]
async fn the_kernel_follows_the_configs_retry_setting() {
    use angzarr_embedded::OnRetryable;
    let body = "store:\n  in_memory: true\n";
    let app = run_config(&of(body), nothing).await.unwrap();
    assert_eq!(kernel(&app).retryable(), OnRetryable::default());
    assert_eq!(kernel(&app).settings().suspended_after().get(), 128);
    let crashes = |app: &App<_>| {
        kernel(app)
            .settings()
            .crashes()
            .map_or(0, |crashes| crashes.get())
    };
    assert_eq!(crashes(&app), 16);
    drop(app);
    let body = "store:\n  in_memory: true\nretry:\n  max_retries: 5\n  max_race_runs: 4\n  \
         initial_backoff_ms: 50\n  multiplier: 3.0\n  max_backoff_ms: 1000\n  jitter: 0.5\n  \
         suspend_after: 3\n  dead_letter_after_crashes: 5\n";
    let app = run_config(&of(body), nothing).await.unwrap();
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
    assert_eq!(crashes(&app), 5);
    drop(app);
}

/// A kernel of the app's settings stores snapshots as the config's
/// `store.snapshots` says: by the kernel's default when it is left out.
#[tokio::test(flavor = "multi_thread")]
async fn the_kernel_follows_the_configs_snapshot_setting() {
    use angzarr_embedded::SnapshotPolicy;
    use std::num::NonZeroU64;
    let body = "store:\n  in_memory: true\n";
    let app = run_config(&of(body), nothing).await.unwrap();
    assert_eq!(kernel(&app).snapshots(), &SnapshotPolicy::default());
    drop(app);
    let body = "store:\n  in_memory: true\n  snapshots:\n    every: 3\n    aggregate:\n      \
         table:\n        every: 7\n";
    let app = run_config(&of(body), nothing).await.unwrap();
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
        read(&path).await.err(),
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
    let refused = read(&path).await.err();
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
                read(&path).await.err(),
                Some(HostError::ConfigInvalid { .. })
            ),
            "{text:?}"
        );
    }
}

/// Why: the host is in control: a child's socket is on the filesystem it is given, here a
/// re-rooted one whose paths are nowhere on the real disk, and is removed there. Guards a
/// filesystem of the crate's own.
#[tokio::test(flavor = "multi_thread")]
async fn a_childs_socket_is_on_the_filesystem_the_host_gives() {
    use file_system::{Call, Fs, Recording, Rooted};
    let rooted = Arc::new(Rooted::temp().unwrap());
    let fs = Arc::new(Recording::over(Arc::clone(&rooted) as Arc<dyn Fs>));
    let sockets = Path::new("/angzarr-run");
    rooted.create_dir_all(sockets, os::Mode::DIR).unwrap();
    let (config, time) = (player_config(), crate::TokioTime::new());
    let given = Arc::clone(&fs) as Arc<dyn Fs>;
    let host = Host::launcher(config.clone(), sockets, given, time.clone());
    let host = host.spawn_on(crate::counted::current());
    let host = host.start().await.expect("the child serves");
    let configured = Configured::of(&config, &Languages::builtin(), host, nothing).await;
    let store = Arc::new(angzarr_ports::memory::MemoryStore::new());
    let app = configured.expect("sound").stores(store, time);
    let app = app.spawn_on(crate::counted::current()).start().await;
    let app = app.expect("the app starts");
    let found = rooted.read_dir(sockets).unwrap();
    assert_eq!(found.len(), 1, "its child's socket there: {found:?}");
    let socket = sockets.join(&found[0].name);
    let answer = app.handle(sit_down(1)).await;
    assert!(matches!(answer, Ok(Answer::Accepted(_))), "{answer:?}");
    app.shutdown(std::time::Duration::ZERO).await;
    assert_eq!(rooted.read_dir(sockets).unwrap().len(), 0, "and removed");
    let removed = Call::RemoveFile(socket);
    assert_eq!(fs.calls(), [removed.clone(), removed]);
    assert!(!crate::disk::exists(sockets), "nothing on the real disk");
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
            expose: Some(expose),
            streams_at_once: None,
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
                    program_version: VERSION.to_string(),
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
    async fn quiet(expose: Expose) -> Result<SqliteApp, HostError> {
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

    /// Why: the address of the port says already from how far the application is reached,
    /// and somebody who names one and nothing more wants his client answered. Without a
    /// port nothing is reached by default, and what an entry says holds with one too.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_entry_that_says_nothing_is_reached_as_far_as_the_port_is() {
        let port = "127.0.0.1:50051".parse().ok();
        for (listen, expose, reach) in [
            (None, None, Reach::None),
            (port, None, Reach::Ip),
            (port, Some(Expose::None), Reach::None),
            (port, Some(Expose::Loopback), Reach::Loopback),
        ] {
            let quiet = in_process("quiet", Expose::None);
            let mut config = HostConfig {
                listen,
                components: vec![ComponentConfig { expose, ..quiet }],
                ..HostConfig::default()
            };
            config.store.in_memory = true;
            let register = |registry: &mut Registry| {
                registry.command_handler("quiet", Quiet, descriptor("quiet"))?;
                Ok(())
            };
            let app = run_config(&config, register).await.unwrap();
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
                expose: Some(expose),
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
            expose: Some(Expose::Ip),
            ..crate::fake_child::aggregate("player", "player", mode::SERVE)
        };
        let config = crate::fake_child::config(vec![child]);
        let languages = Languages::builtin();
        let configured = Configured::of(&config, &languages, Host::none(), nothing);
        assert_eq!(configured.await.unwrap().exposure, Exposure::default());
    }
}

/// Every component is listed (owner ruling): an in-process
/// component's entry names what the application's `register`
/// registers, and [`Configured::of`] holds the two to each other, by name and kind. A
/// listed one nobody registered is refused, and so is one registered and
/// listed nowhere; the children started are stopped.
mod listing {
    use crate::described::Described as _;
    use angzarr_embedded::angzarr_router::cpb::{self, ProjectorService};
    use angzarr_embedded::angzarr_router::cpb::{EventCall, ProjectResponse};
    use angzarr_embedded::angzarr_router::error::CodedError;
    use angzarr_embedded::angzarr_router::policy::PolicyDispatch;
    use angzarr_embedded::angzarr_router::send::BoxFuture;
    use angzarr_embedded::angzarr_router::Deadline;

    use super::fixtures::*;
    use super::*;
    use crate::config::{ComponentConfig, ComponentKindConfig};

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
            expose: None,
            streams_at_once: None,
        }
    }

    /// A projector that projects nothing.
    struct Still;

    impl ProjectorService for Still {
        fn project<'a>(
            &'a self,
            _: &'a EventCall,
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
    async fn ran(components: Vec<ComponentConfig>, with: With) -> Result<SqliteApp, HostError> {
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

    /// Why (BUS-FEED-008): whoever writes how many streams a handler works on at once must
    /// get that many, and one who writes it for a component that handles no events is
    /// told, not left to believe it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_handler_works_on_the_streams_at_once_of_its_entry_and_no_other_component_has_any() {
        let ran_with = async |kind: ComponentKindConfig, streams: u16| {
            let kinds = [
                ("left", ComponentKindConfig::Aggregate),
                ("left-view", ComponentKindConfig::Projector),
                ("left-upcaster", ComponentKindConfig::Upcaster),
            ];
            let entries = kinds.map(|(name, of)| ComponentConfig {
                upcasts: (of == ComponentKindConfig::Upcaster).then(|| "left".to_string()),
                streams_at_once: NonZeroU16::new(streams).filter(|_| of == kind),
                ..listed(name, of)
            });
            let with = With {
                projector: true,
                ..With::default()
            };
            ran(entries.to_vec(), with).await
        };
        let app = ran_with(ComponentKindConfig::Projector, 20).await;
        let of = |app: SqliteApp| kernel(&app).settings().streams_at_once("left-view");
        assert_eq!(of(app.expect("it starts")).get(), 20);
        let app = ran_with(ComponentKindConfig::Projector, 0).await;
        assert_eq!(of(app.expect("it starts")).get(), 8, "unless said");
        for (kind, component) in [
            (ComponentKindConfig::Aggregate, "left"),
            (ComponentKindConfig::Upcaster, "left-upcaster"),
        ] {
            let component = component.to_string();
            let cause = Report::of(&Misconfigured::HandlesNoEvents { component });
            let refused = ran_with(kind, 20).await.err();
            assert_eq!(refused, Some(HostError::Register { cause }));
        }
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
                program_version: "1.0.0".to_string(),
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

/// A host that owns its store, from its config.
mod hosted {
    use angzarr_ports::memory::MemoryStore;

    use super::*;

    /// F4: a host that brings its own store keeps the config's checks: an
    /// in-process component listed and not registered is refused, and the
    /// config's kernel settings are the App's.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_host_bringing_its_own_store_keeps_the_configs_checks() {
        let listed = of("component:\n  - name: table\n    kind: aggregate\n    language: rust\n");
        let host = Host::start(
            listed.clone(),
            SOCKETS,
            crate::disk::given(),
            crate::TokioTime::new(),
        )
        .await
        .unwrap();
        let refused = Configured::of(&listed, &Languages::builtin(), host, nothing).await;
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
        let retrying = of("retry:\n  max_retries: 5\n");
        let host = Host::start(
            retrying.clone(),
            SOCKETS,
            crate::disk::given(),
            crate::TokioTime::new(),
        )
        .await
        .unwrap();
        let app = Configured::of(&retrying, &Languages::builtin(), host, nothing)
            .await
            .expect("the config holds")
            .stores(Arc::new(MemoryStore::new()), crate::TokioTime::new())
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        assert_eq!(kernel(&app).retryable().max_retries, 5);
    }
}
