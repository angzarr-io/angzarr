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
use crate::fake_child::{in_program, mode, sockets, Entry};

/// `body` stamped at the current version, read as a config.
fn of(body: &str) -> HostConfig {
    crate::config::parse(&crate::config::stamped(body), "angzarr.yaml").unwrap()
}

/// The config at `path`, as an application that is given a spawner reads it.
async fn read(path: &Path) -> Result<HostConfig, HostError> {
    let path = path.to_path_buf();
    crate::config::read_on(&*crate::counted::current(), crate::disk::given(), path).await
}

/// Why: a component that is in the program and launched too would answer twice for one
/// name, and its author is told which of the two to take out; what is not refused is the
/// kernel's registry.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_both_in_the_program_and_launched_is_refused() {
    let mut config = player_config();
    config.store.in_memory = true;
    let twice = |registry: &mut Registry| {
        assert_eq!(registry.catalog().aggregates().count(), 0);
        let descriptor = fixtures::descriptor("player");
        registry.command_handler("player", NoHandler, descriptor)?;
        Ok(())
    };
    let refused = run_config(&config, twice).await.err();
    let duplicate = Misconfigured::DuplicateComponent {
        component: "player".to_string(),
    };
    // Its entry has another name than what the program registers, so only the aggregate,
    // which the child says that it owns, is there twice.
    assert_eq!(
        refused,
        Some(HostError::Register {
            cause: Report::of(&duplicate),
        })
    );
    let app = run_config(&config, nothing).await.unwrap();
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
    let private = os::Mode::from_bits(0o700);
    rooted.create_dir_all(sockets, private).unwrap();
    let (config, time) = (player_config(), crate::TokioTime::new());
    let given = Arc::clone(&fs) as Arc<dyn Fs>;
    let host = Host::launcher(config.clone(), sockets, given, time.clone());
    let host = host.spawn_on(crate::counted::current());
    let host = host.start().await.expect("the child serves");
    let configured = Configured::of(&config, host, nothing).await;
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
    use crate::config::Expose;

    /// The entry of a component in the program, exposed `expose`.
    fn in_process(name: &str, expose: impl Into<Option<Expose>>) -> Entry {
        let (name, mut entry) = in_program(name);
        entry.expose = expose.into();
        (name, entry)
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
            let mut config = HostConfig {
                listen,
                components: vec![in_process("quiet", expose)],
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
            true => {
                let (name, mut entry) = crate::fake_child::aggregate(owns, name, mode::SERVE);
                entry.expose = Some(expose);
                (name, entry)
            }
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
        let (name, mut child) = crate::fake_child::aggregate("player", "player", mode::SERVE);
        child.expose = Some(Expose::Ip);
        let config = crate::fake_child::config(vec![(name, child)]);
        let configured = Configured::of(&config, Host::none(), nothing);
        assert_eq!(configured.await.unwrap().exposure, Exposure::default());
    }

    /// Why: only an aggregate is served to callers from outside, so an `expose` on anything
    /// else opens nothing, and whoever wrote it believes that it does: the application does
    /// not start, whether the component is in the program or a child, which says what it is
    /// only once it is asked.
    #[tokio::test(flavor = "multi_thread")]
    async fn exposing_anything_but_an_aggregate_is_refused() {
        use crate::described::Described as _;
        use crate::fake_child::{aggregate, kind, with, INPUT_ENV, KIND_ENV};
        let env = [(KIND_ENV, kind::POLICY), (INPUT_ENV, "left")];
        let child = with(aggregate("left-right", "left-right", mode::SERVE), &env);
        for (name, mut entry) in [in_program("left-right"), child] {
            entry.expose = Some(Expose::Loopback);
            let in_process = entry.launch.is_none();
            let config = crate::fake_child::config(vec![in_program("left"), (name, entry)]);
            let register = move |registry: &mut Registry| {
                registry.command_handler("left", Quiet, descriptor("left"))?;
                if in_process {
                    registry.dispatch_policy(super::listing::idle_policy("left-right"))?;
                }
                Ok(())
            };
            let refused = HostError::NotExposable {
                aggregate: "left-right".to_string(),
                kind: "COMPONENT_KIND_POLICY".to_string(),
            };
            assert_eq!(run_config(&config, register).await.err(), Some(refused));
        }
    }
}

/// An entry without a `launch` names what the program contains, and
/// [`Configured::of`] and the start hold the two to each other, by name. A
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

    /// A policy from "left" to "right" that answers nothing: what a listing
    /// test registers, its one event giving it its source.
    pub(super) fn idle_policy(name: &str) -> PolicyDispatch {
        PolicyDispatch::new(name).on_event("left", MET.trim_start_matches('/'), |_, _| Ok(vec![]))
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
    async fn ran(components: Vec<Entry>, with: With) -> Result<SqliteApp, HostError> {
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
        let names = ["left", "right", "left-right", "left-view"];
        let app = ran(
            names.map(in_program).to_vec(),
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
        let ran_with = async |of: &str, streams: u16| {
            let entries = ["left", "left-view"].map(|name| {
                let (name, mut entry) = in_program(name);
                entry.streams_at_once = NonZeroU16::new(streams).filter(|_| of == name);
                (name, entry)
            });
            let with = With {
                projector: true,
                ..With::default()
            };
            ran(entries.to_vec(), with).await
        };
        let of = |app: SqliteApp| kernel(&app).settings().streams_at_once("left-view");
        let app = ran_with("left-view", 20).await;
        assert_eq!(of(app.expect("it starts")).get(), 20);
        let app = ran_with("left-view", 0).await;
        assert_eq!(of(app.expect("it starts")).get(), 8, "unless said");
        let component = "left".to_string();
        let cause = Report::of(&Misconfigured::HandlesNoEvents { component });
        let refused = ran_with("left", 20).await.err();
        assert_eq!(refused, Some(HostError::Register { cause }));
    }

    /// Why: a policy that is added to an application with a history must begin where its
    /// entry says, and not send every old command; whoever writes that for what has no
    /// start time is told, not left to believe it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_policy_handles_from_the_date_of_its_entry_and_no_projector_or_aggregate_does() {
        let from: Timestamp = "2027-01-01T00:00:00Z".parse().unwrap();
        let entries = |of: &str| {
            let entries = ["left", "right", "left-right", "left-view"].map(|name| {
                let (name, mut entry) = in_program(name);
                entry.handle_from = Some(from).filter(|_| of == name);
                (name, entry)
            });
            entries.to_vec()
        };
        let with = With {
            right: true,
            policy: true,
            projector: true,
        };
        let app = ran(entries("left-right"), with).await;
        assert!(app.is_ok(), "{:?}", app.err());
        let config = crate::fake_child::config(vec![entries("left-right").remove(2)]);
        let configured = Configured::of(&config, Host::none(), nothing).await;
        let store = Arc::new(angzarr_ports::memory::MemoryStore::new());
        let builder = configured
            .expect("its entry is fit")
            .stores(store, crate::TokioTime::new());
        let given: Vec<_> = builder.start_times.into_iter().collect();
        assert_eq!(given, [("left-right".to_string(), from)]);
        for component in ["left", "left-view"] {
            let refused = ran(entries(component), with).await.err();
            let component = component.to_string();
            let cause = Report::of(&Misconfigured::NoStartTime { component });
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
                components: vec![in_program(name)],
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
            Err(HostError::NotListed {
                aggregate: "agg-left".to_string(),
                kind: "COMPONENT_KIND_AGGREGATE".to_string(),
            })
        );
    }

    /// Why: an entry that names nothing is a component that its author believes to run.
    /// Whoever would launch it has to say so, and a name that is misspelt is found here.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_listed_component_nobody_registered_is_refused() {
        let components = vec![in_program("left"), in_program("right")];
        assert_eq!(
            ran(components, With::default()).await.err(),
            Some(HostError::NotRegistered {
                aggregate: "right".to_string(),
            })
        );
    }

    /// Why: a package's components are there once the store is, and may be listed as any
    /// other (`agg-scheduler: {}`): what is not there is known only at the start.
    #[tokio::test]
    async fn what_a_package_brings_may_be_listed() {
        let config = crate::fake_child::config(vec![in_program("left")]);
        for brought in [true, false] {
            let configured = Configured::of(&config, Host::none(), nothing).await;
            let mut configured = configured.expect("nothing is known to be missing");
            if brought {
                let meeting = Meeting(std::sync::Arc::new(Rendezvous::of(1)));
                let left = descriptor("left");
                let registry = configured.registry();
                registry.command_handler("left", meeting, left).unwrap();
            }
            let store = Arc::new(angzarr_ports::memory::MemoryStore::new());
            let app = configured.stores(store, crate::TokioTime::new());
            let started = app.spawn_on(crate::counted::current()).start().await;
            let missing = HostError::NotRegistered {
                aggregate: "left".to_string(),
            };
            assert_eq!(started.err(), (!brought).then_some(missing));
        }
    }

    /// Why: what is wrong with the list is known before a child is started or a store is
    /// opened, once the program has registered what it contains. With a package that is
    /// still to come an entry may be its, but an `expose` does nothing on that either.
    #[test]
    fn what_the_program_contains_is_held_to_the_list_before_anything_starts() {
        let mut registry = Registry::new();
        let meeting = Meeting(std::sync::Arc::new(Rendezvous::of(1)));
        registry
            .command_handler("left", meeting, descriptor("left"))
            .unwrap();
        let exposed = |(name, mut entry): Entry| {
            entry.expose = Some(Expose::Ip);
            (name, entry)
        };
        let child = crate::fake_child::aggregate("right", "right", mode::SERVE);
        let left = || in_program("left");
        let nowhere = HostError::NotRegistered {
            aggregate: "reactor-typo".to_string(),
        };
        let unreached = HostError::ExposedByPackage {
            aggregate: "agg-scheduler".to_string(),
        };
        let typo = in_program("reactor-typo");
        let brought = in_program("agg-scheduler");
        for (components, with_packages, told) in [
            (vec![exposed(left()), child], false, None),
            (vec![left(), typo.clone()], false, Some(nowhere)),
            (vec![left(), typo], true, None),
            (vec![left(), brought.clone()], true, None),
            (vec![left(), exposed(brought)], true, Some(unreached)),
        ] {
            let config = crate::fake_child::config(components);
            let held = crate::contained(&config, &registry, with_packages);
            assert_eq!(held.err(), told);
        }
        let none = crate::fake_child::config(vec![]);
        let unlisted = crate::contained(&none, &registry, true).err();
        assert!(matches!(unlisted, Some(HostError::NotListed { .. })));
    }

    /// Why: two of one component, or two upcasters of one, is a move out of the program that
    /// was half made. It is told before a child runs, with what to take out.
    #[test]
    fn what_is_in_the_program_and_launched_too_is_told_with_the_remedy() {
        use angzarr_embedded::Upcaster;
        let (old, new) = ("test.left.v0.Meet", "test.left.v1.Meet");
        let launched = || crate::fake_child::aggregate("left", "left", mode::SERVE);
        let upcast = || {
            let (name, mut entry) = in_program("left");
            entry.upcaster = Some(crate::config::Launch {
                command: crate::fake_child::launch(),
                dir: None,
                env: Default::default(),
                inherit_env: true,
            });
            (name, entry)
        };
        let twice = |upcaster| HostError::LaunchedToo {
            aggregate: "left".to_string(),
            upcaster,
        };
        for (entry, compiled, told) in [
            (launched(), None, Some(twice(false))),
            (upcast(), Some(vec![(old, new)]), Some(twice(true))),
            // One without a rule upcasts nothing.
            (upcast(), Some(vec![]), None),
            (upcast(), None, None),
        ] {
            let mut registry = Registry::new();
            let meeting = Meeting(std::sync::Arc::new(Rendezvous::of(1)));
            (registry.command_handler("left", meeting, descriptor("left"))).unwrap();
            if let Some(rules) = compiled {
                let none = Upcaster::new("left-upcaster", "left");
                let upcaster = rules.into_iter().fold(none, |all, (old, new)| {
                    all.on_event(old, new, |any| Ok(any.clone()))
                });
                registry.upcast_with("left", upcaster).unwrap();
            }
            let config = crate::fake_child::config(vec![entry]);
            assert_eq!(crate::contained(&config, &registry, false).err(), told);
        }
        for (upcaster, takes) in [
            (false, "take out the `launch`"),
            (true, "take out the `upcaster:`"),
        ] {
            let told = format!("{:?}", twice(upcaster));
            assert!(
                told.contains("`components.left`") && told.contains(takes),
                "{told}"
            );
        }
    }

    /// Why: which aggregate a launched component owns is known once it runs, so an upcaster
    /// that the program has for it, beside the one of its entry, is found then, and never
    /// given up in silence.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_launched_components_two_upcasters_are_refused() {
        use angzarr_embedded::Upcaster;
        let mut config = player_config();
        config.store.in_memory = true;
        config.components[0].1.upcaster = Some(crate::config::Launch {
            command: crate::fake_child::launch(),
            dir: None,
            env: [
                (crate::fake_child::MODE_ENV, mode::SERVE),
                (
                    crate::fake_child::KIND_ENV,
                    crate::fake_child::kind::UPCASTER,
                ),
            ]
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .into(),
            inherit_env: false,
        });
        let register = |registry: &mut Registry| {
            let upcaster = Upcaster::new("own", "player").on_event(
                "test.player.v1.Noted",
                "test.player.v1.NotedAgain",
                |any| Ok(any.clone()),
            );
            registry.upcast_with("player", upcaster).map(drop)
        };
        let twice = HostError::LaunchedToo {
            aggregate: "PlayerAggregate".to_string(),
            upcaster: true,
        };
        assert_eq!(run_config(&config, register).await.err(), Some(twice));
    }

    /// A reactor registered in process is what an entry of its name lists.
    ///
    /// Why: a host that knew no such name would refuse the application that lists it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reactor_registered_in_process_may_be_listed() {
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
            components: vec![in_program("left"), in_program("left-mail")],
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

    /// Why: an upcaster that is launched for a component in the program is registered after
    /// that; and one of a component that is nowhere would wait for ever, so its application
    /// does not start.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_upcaster_is_launched_beside_a_component_in_the_program() {
        use crate::config::Launch;
        use crate::fake_child::{launch, KIND_ENV, MODE_ENV, NAME_ENV};
        let env = [
            (MODE_ENV, mode::SERVE),
            (KIND_ENV, crate::fake_child::kind::UPCASTER),
            (NAME_ENV, "left"),
        ];
        let with_upcaster = |name| {
            let (name, mut entry) = in_program(name);
            entry.upcaster = Some(Launch {
                command: launch(),
                dir: None,
                env: env.map(|(k, v)| (k.to_string(), v.to_string())).into(),
                inherit_env: false,
            });
            (name, entry)
        };
        let app = ran(vec![with_upcaster("left")], With::default()).await;
        let app = app.expect("it runs");
        assert!(app
            .registry()
            .catalog()
            .upcaster_readiness("left")
            .is_some());
        app.shutdown(std::time::Duration::ZERO).await;
        let nowhere = vec![in_program("left"), with_upcaster("nowhere")];
        let refused = ran(nowhere, With::default()).await.err().unwrap();
        let key = "ANGZARR_REASON_UPCASTER_UNKNOWN_AGGREGATE";
        assert_eq!(coded_diagnostic::Diagnostic::code(&refused), key);
    }

    /// A component registered in process that no entry lists,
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
        let aggregates = || vec![in_program("left"), in_program("right")];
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
        let listed = of("components: {table: {}}\n");
        let host = Host::start(
            listed.clone(),
            sockets(),
            crate::disk::given(),
            crate::TokioTime::new(),
        )
        .await
        .unwrap();
        let app = Configured::of(&listed, host, nothing).await.unwrap();
        let app = app.stores(Arc::new(MemoryStore::new()), crate::TokioTime::new());
        let refused = app.spawn_on(crate::counted::current()).start().await;
        let missing = HostError::NotRegistered {
            aggregate: "table".to_string(),
        };
        assert_eq!(refused.err(), Some(missing));
        let retrying = of("retry:\n  max_retries: 5\n");
        let host = Host::start(
            retrying.clone(),
            sockets(),
            crate::disk::given(),
            crate::TokioTime::new(),
        )
        .await
        .unwrap();
        let app = Configured::of(&retrying, host, nothing)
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
