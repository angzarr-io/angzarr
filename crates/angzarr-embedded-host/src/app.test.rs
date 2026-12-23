use std::path::{Path, PathBuf};

use angzarr_embedded::v1::{command_page, ClientProvenance, CommandBook, CommandPage, Cover, Uuid};
use angzarr_embedded::{
    Answer, Any, Handled, KernelError, Misconfigured, Registry, Sampled, StoreError, Timestamp,
    UpcastError, Upcaster,
};
use coded_diagnostic::Report;

use super::*;
use crate::config::HostConfig;
use crate::fake_child::{aggregate, config, mode, noted, SOCKETS};
use test_dir::TestDir;

/// `body` stamped at the current version, written as `angzarr.yaml` into
/// `dir`.
fn written(dir: &Path, body: &str) -> PathBuf {
    let path = dir.join(crate::config::FILE_NAME);
    crate::disk::write(&path, crate::config::stamped(body)).unwrap();
    path
}

/// [`run_with`] on `config`, in the built-in languages.
async fn run_config(
    config: &HostConfig,
    register: impl FnOnce(&mut Registry) -> Result<(), Misconfigured>,
) -> Result<RunApp, HostError> {
    run_with(
        config.clone(),
        SOCKETS,
        Languages::builtin(),
        crate::disk::given(),
        crate::counted::current(),
        register,
    )
    .await
}

/// A player aggregate served by the fake child.
fn player_config() -> HostConfig {
    config(vec![aggregate("player", "PlayerAggregate", mode::SERVE)])
}

fn player() -> Cover {
    Cover {
        aggregate: "player".to_string(),
        root: Some(Uuid::from_bytes([0x0a; 16])),
        edition: None,
    }
}

fn sit_down(n: u8) -> CommandBook {
    CommandBook {
        cover: Some(player()),
        page: Some(CommandPage {
            payload: Some(Any {
                type_url: "/test.player.v1.SitDown".to_string(),
                value: Default::default(),
            }),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            command_id: Some(Uuid::from_bytes([n; 16])),
            ..CommandPage::default()
        }),
    }
}

fn sampled(n: u8) -> Sampled {
    Sampled {
        now: Timestamp {
            seconds: i64::from(n),
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x70 | n; 16]),
    }
}

fn nothing(_: &mut Registry) -> Result<(), Misconfigured> {
    Ok(())
}

/// Why: the default store path, `angzarr.db`, is relative to the working
/// directory, which for a test is the crate's own: a test that ran the
/// fixture's config as it is would create, or migrate in place, a store in
/// the source tree. The fixture keeps its store in memory, and a test that
/// wants a file names one under its own `TestDir`.
#[test]
fn the_fixtures_config_keeps_its_store_out_of_the_crates_directory() {
    let config = player_config();
    assert!(config.store.in_memory, "{:?}", config.store.path);
}

/// The whole application from its config: a command for the remote aggregate
/// goes through the kernel and its event is in the store.
#[tokio::test(flavor = "multi_thread")]
async fn run_handles_a_command_for_a_remote_aggregate() {
    let mut config = player_config();
    config.store.in_memory = true;
    let app = run_config(&config, nothing).await.expect("the app runs");
    assert!(matches!(
        app.handle(sit_down(1), &sampled(1)).await,
        Ok(Answer::Accepted(Handled::Applied(_)))
    ));
    let events: Vec<_> = app
        .events(&player())
        .await
        .unwrap()
        .into_iter()
        .map(|p| angzarr_embedded::angzarr_router::page_event(&p).cloned())
        .collect();
    assert_eq!(events, [Some(noted(0))]);
    assert_eq!(
        app.shutdown().await.children,
        vec![("player".to_string(), ChildExit::Exited(Some(0)))]
    );
}

/// The application's purge is the kernel's: a purge the host makes removes
/// the stream's events and appends its tombstone, which its readers are
/// then handed as any event, so no embedder purges on the store behind the
/// kernel's back.
#[cfg(feature = "purge")]
#[tokio::test(flavor = "multi_thread")]
async fn purge_removes_the_streams_events_and_leaves_its_tombstone() {
    let mut config = player_config();
    config.store.in_memory = true;
    let app = run_config(&config, nothing).await.expect("the app runs");
    app.handle(sit_down(1), &sampled(1)).await.unwrap();
    let head = app.events(&player()).await.unwrap().len() as u64;

    let removed = app.purge(&player(), head, &sampled(2)).await.unwrap();
    assert_eq!(removed, head);
    let pages = app.events(&player()).await.unwrap();
    assert!(angzarr_ports::tombstone::is(pages.last().unwrap()));
    app.shutdown().await;
}

/// The stream an aggregate's upcaster covers is read through it, as every other
/// reader of the stream reads it: what the store holds is the old shape, and
/// `events` answers the shape the aggregate's rules make of it.
#[tokio::test(flavor = "multi_thread")]
async fn events_are_read_through_the_aggregates_upcaster() {
    let mut config = player_config();
    config.store.in_memory = true;
    let app = run_config(&config, |registry: &mut Registry| {
        registry.upcast_with(
            "player",
            Upcaster::new("player-upcaster", "player").on_event(
                "test.player.v1.Noted",
                &["test.player.v1.NotedAgain"],
                |old| {
                    Ok(Any {
                        type_url: "/test.player.v1.NotedAgain".to_string(),
                        value: old.value.clone(),
                    })
                },
            ),
        )?;
        Ok(())
    })
    .await
    .expect("the app runs");
    app.handle(sit_down(1), &sampled(1)).await.unwrap();
    let read: Vec<_> = app
        .events(&player())
        .await
        .unwrap()
        .into_iter()
        .map(|p| angzarr_embedded::angzarr_router::page_event(&p).cloned())
        .collect();
    assert_eq!(
        read,
        [Some(Any {
            type_url: "/test.player.v1.NotedAgain".to_string(),
            ..noted(0)
        })]
    );
    app.shutdown().await;
}

/// A read from a sequence on (a catch-up resuming from its watermark)
/// starts AT `from`: the pages before it are never read nor upcast, so a
/// resumed reader of a long stream pays for what it is handed, not for the
/// stream's whole history. The upcaster counts what it is handed: three
/// events read from 2 upcast one, read whole three.
#[tokio::test(flavor = "multi_thread")]
async fn events_from_a_sequence_upcast_only_the_pages_from_it() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let upcast = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&upcast);
    let mut config = player_config();
    config.store.in_memory = true;
    let app = run_config(&config, move |registry: &mut Registry| {
        registry.upcast_with(
            "player",
            Upcaster::new("player-upcaster", "player").on_event(
                "test.player.v1.Noted",
                &["test.player.v1.NotedAgain"],
                move |old| {
                    counted.fetch_add(1, Ordering::SeqCst);
                    Ok(Any {
                        type_url: "/test.player.v1.NotedAgain".to_string(),
                        value: old.value.clone(),
                    })
                },
            ),
        )?;
        Ok(())
    })
    .await
    .expect("the app runs");
    for n in 1..=3 {
        app.handle(sit_down(n), &sampled(n)).await.unwrap();
    }
    let upcast_by = |before: usize| upcast.load(Ordering::SeqCst) - before;

    let before = upcast.load(Ordering::SeqCst);
    let read = app.events_from(&player(), 2).await.unwrap();
    assert_eq!(upcast_by(before), 1, "only the page from 2 is upcast");
    let sequences: Vec<u64> = read.iter().map(EventPage::plain_sequence).collect();
    assert_eq!(sequences, [2]);
    assert_eq!(
        angzarr_embedded::angzarr_router::page_event(&read[0]).map(|a| a.type_url.as_str()),
        Some("/test.player.v1.NotedAgain")
    );

    let before = upcast.load(Ordering::SeqCst);
    let whole = app.events(&player()).await.unwrap();
    assert_eq!(upcast_by(before), 3, "a whole read upcasts every page");
    assert_eq!(whole[2..], read[..]);

    let before = upcast.load(Ordering::SeqCst);
    assert_eq!(app.events_from(&player(), 3).await.unwrap(), []);
    assert_eq!(upcast_by(before), 0, "past the head: nothing read");
    app.shutdown().await;
}

/// A rule that fails on a stored event is a refused read, named for its
/// stream, never the event skipped or handed on as it was stored.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_whose_rule_fails_is_a_refused_read() {
    let mut config = player_config();
    config.store.in_memory = true;
    let app = run_config(&config, |registry: &mut Registry| {
        registry.upcast_with(
            "player",
            Upcaster::new("player-upcaster", "player").on_event(
                "test.player.v1.Noted",
                &["test.player.v1.NotedAgain"],
                |_| Err(UpcastError::AnswerKeys),
            ),
        )?;
        Ok(())
    })
    .await
    .expect("the app runs");
    app.handle(sit_down(1), &sampled(1)).await.unwrap();
    assert!(matches!(
        app.events(&player()).await,
        Err(KernelError::Upcast {
            error: UpcastError::AnswerKeys,
            ..
        })
    ));
    app.shutdown().await;
}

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
    app.handle(sit_down(1), &sampled(1)).await.unwrap();
    drop(app);
    assert!(crate::disk::exists(dir.join("app.db")));
    let app = run_config(&config, nothing).await.unwrap();
    app.handle(sit_down(2), &sampled(2)).await.unwrap();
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
        "component:\n  - name: player\n    kind: aggregate\n    language: python\n    \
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
        nothing,
    )
    .await
    .expect("the app runs on the filesystem it is given");
    assert!(rooted.exists(&store).unwrap(), "its store there");
    let found = rooted.read_dir(sockets).unwrap();
    assert_eq!(found.len(), 1, "its child's socket there: {found:?}");
    let socket = sockets.join(&found[0].name);
    let answer = app.handle(sit_down(1), &sampled(1)).await;
    assert!(matches!(answer, Ok(Answer::Accepted(_))), "{answer:?}");
    app.shutdown().await;
    assert_eq!(rooted.read_dir(sockets).unwrap().len(), 0, "and removed");
    let removed = Call::RemoveFile(socket);
    assert_eq!(fs.calls(), [removed.clone(), removed]);

    // The backup of an older store: on that filesystem, beside the store.
    let settings = store_settings(&store, given());
    let backer = settings.backer.expect("a store is backed up");
    assert!(Arc::ptr_eq(&backer.fs, &given()), "the given one");
    assert_eq!(settings.backups, Backup::Into(dir.to_path_buf()));

    for path in [dir, sockets] {
        assert!(!crate::disk::exists(path), "nothing on the real disk");
    }
}

/// The kernel the app hands out does with an event handler's failure what
/// the config's `handlers` mapping says (decision 14.163), its defaults
/// (PARK, a bound of 100) when it is left out: a host's config is where
/// an operator chooses the setting.
#[tokio::test(flavor = "multi_thread")]
async fn the_kernel_follows_the_configs_failure_setting() {
    use angzarr_embedded::OnHandlerFailure;
    let dir = TestDir::new("angzarr-host-app");
    let path = written(&dir, "store:\n  in_memory: true\n");
    let app = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        crate::counted::current(),
        nothing,
    )
    .await
    .unwrap();
    let setting = app.kernel().failure_setting("any");
    assert_eq!(setting.mode, OnHandlerFailure::Park);
    assert_eq!(setting.park_bound.get(), 100);
    drop(app);
    let body =
        "store:\n  in_memory: true\nhandlers:\n  on_handler_failure: halt\n  park_bound: 3\n";
    let path = written(&dir, body);
    let app = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        crate::counted::current(),
        nothing,
    )
    .await
    .unwrap();
    let setting = app.kernel().failure_setting("any");
    assert_eq!(setting.mode, OnHandlerFailure::Halt);
    assert_eq!(setting.park_bound.get(), 3);
    drop(app);
}

/// The kernel the app hands out retries a step's retryable failure as the
/// config's `retry` says, its defaults (the kernel's) when it is left
/// out: retrying is on with no config.
#[tokio::test(flavor = "multi_thread")]
async fn the_kernel_follows_the_configs_retry_setting() {
    use angzarr_embedded::OnRetryable;
    use std::time::Duration;
    let dir = TestDir::new("angzarr-host-app");
    let path = written(&dir, "store:\n  in_memory: true\n");
    let app = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        crate::counted::current(),
        nothing,
    )
    .await
    .unwrap();
    assert_eq!(app.kernel().retryable(), OnRetryable::default());
    drop(app);
    let path = written(
        &dir,
        "store:\n  in_memory: true\nretry:\n  max_retries: 5\n  max_race_runs: 4\n  \
         initial_backoff_ms: 50\n  multiplier: 3.0\n  max_backoff_ms: 1000\n  jitter: 0.5\n",
    );
    let app = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        crate::counted::current(),
        nothing,
    )
    .await
    .unwrap();
    assert_eq!(
        app.kernel().retryable(),
        OnRetryable {
            max_retries: 5,
            max_race_runs: std::num::NonZeroU32::new(4).unwrap(),
            backoff: angzarr_embedded::Backoff {
                initial: Duration::from_millis(50),
                multiplier: 3.0,
                max: Duration::from_millis(1_000),
                jitter: 0.5,
            },
        }
    );
    drop(app);
}

/// The kernel the app hands out stores snapshots as the config's
/// `store.snapshots` says: one at every write when it is left out.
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
        nothing,
    )
    .await
    .unwrap();
    assert_eq!(app.kernel().snapshots(), &SnapshotPolicy::default());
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
        nothing,
    )
    .await
    .unwrap();
    let n = |events: u64| NonZeroU64::new(events).unwrap();
    assert_eq!(
        app.kernel().snapshots(),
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
    use angzarr_embedded::OnHandlerFailure;
    let dir = TestDir::new("angzarr-host-app");
    let body = "store:\n  in_memory: true\nhandlers:\n  on_handler_failure: skip\n";
    let path = written(&dir, body);
    let text = crate::disk::read_to_string(&path).unwrap();
    let config = crate::config::parse(&text, "angzarr.yaml").unwrap();
    let from_file = run(
        &path,
        SOCKETS,
        crate::disk::given(),
        crate::counted::current(),
        nothing,
    )
    .await
    .unwrap();
    let in_hand = run_config(&config, nothing).await.unwrap();
    let mode = |app: &App<_>| app.kernel().failure_setting("any").mode;
    assert_eq!(mode(&in_hand), OnHandlerFailure::Skip);
    assert_eq!(mode(&in_hand), mode(&from_file));
    assert_eq!(in_hand.kernel().retryable(), from_file.kernel().retryable());
}

/// A component in a language the application did not load is refused
/// before anything starts, with its key path and the languages loaded; the
/// application that loads the language runs (owner ruling, 2026-10-31:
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
        |registry: &mut Registry| {
            registry.command_handler("table", NoHandler, fixtures::descriptor("table"))?;
            Ok(())
        },
    )
    .await;
    assert!(app.is_ok(), "{:?}", app.err());
}

/// Why: the owner's ruling (2026-12-12): the host supplies the spawner and
/// angzarr starts no runtime, thread or task of its own, so there is no
/// default to fall back on. An application built without one is refused
/// at start, keyed, never left to run on an executor it was not given;
/// the stores its set opened are closed again (and its host's children
/// stopped) first.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_without_a_spawner_is_refused_when_built() {
    let stores = crate::stores::tests::Opening::default();
    let refused = App::builder(stores.clone(), Registry::new())
        .start()
        .await
        .err();
    assert_eq!(
        refused,
        Some(HostError::Register {
            cause: coded_diagnostic::Report::of(&Misconfigured::NoSpawner)
        })
    );
    assert_eq!(stores.closes(), 1, "its stores closed again");
}

/// Why: the owner's ruling (2026-12-12): `run` is the generated main's one
/// call, and every task it runs is the host's. The config's read, which
/// blocks, is handed to the host's spawner, counted, never to a blocking
/// pool or a thread of angzarr's; so is the watch of its store's write lock
/// (the wedge bound, decision 14.164), which its SQLite store has. An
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
        |registry: &mut Registry| {
            registry.command_handler("table", NoHandler, fixtures::descriptor("table"))?;
            Ok(())
        },
    )
    .await;
    assert!(app.is_ok(), "{:?}", app.err());
    assert_eq!(
        counting.spawned(),
        2,
        "the config's read, and the wedge bound's watch"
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
        matches!(&failed, Some(HostError::Store { cause }) if cause != &Report::new("")),
        "{failed:?}"
    );
}

/// A handler registering nothing useful: only its name is asked for.
struct NoHandler;

impl angzarr_embedded::angzarr_router::router::CommandHandler for NoHandler {
    fn name(&self) -> &str {
        "none"
    }

    fn command_types(&self) -> Vec<String> {
        Vec::new()
    }

    async fn handle(
        &self,
        _: &angzarr_embedded::angzarr_router::cpb::HandleRequest,
    ) -> Result<
        angzarr_embedded::angzarr_router::cpb::HandleResponse,
        angzarr_embedded::angzarr_router::error::CodedError,
    > {
        unreachable!("never registered")
    }

    async fn record(
        &self,
        _: &angzarr_embedded::angzarr_router::cpb::RecordRequest,
    ) -> Result<
        angzarr_embedded::angzarr_router::cpb::RecordResponse,
        angzarr_embedded::angzarr_router::error::CodedError,
    > {
        unreachable!("never registered")
    }
}

/// The application ends an edition as the kernel does (decision 14.129):
/// every stream forked in it gets its `EditionEnded`, and main is never
/// written, so an embedder ends one without reaching behind the kernel to
/// the store.
#[tokio::test(flavor = "multi_thread")]
async fn ending_an_edition_ends_its_forked_streams_and_leaves_main() {
    use angzarr_embedded::angzarr_ports::{StreamRef, Write};
    let mut config = player_config();
    config.store.in_memory = true;
    let app = run_config(&config, nothing).await.expect("the app runs");
    app.handle(sit_down(1), &sampled(1)).await.unwrap();
    let forked = Cover {
        edition: Some("what-if".to_string()),
        ..player()
    };
    let fork = EventPage {
        sequence: Some(angzarr_embedded::v1::Sequence::at(1)),
        body: Some(angzarr_embedded::v1::event_page::Body::MetaEvent(
            angzarr_embedded::v1::MetaEvent {
                kind: Some(angzarr_embedded::v1::meta_event::Kind::Created(
                    angzarr_embedded::v1::EditionCreated { parent: None },
                )),
            },
        )),
        meta: None,
    };
    let stream = StreamRef::try_from(&forked).unwrap();
    let store = app.stores().store(&()).await.unwrap();
    let write = Write::append("player", stream, 1, std::slice::from_ref(&fork));
    store.write(write).await.unwrap();

    assert_eq!(app.end_edition("what-if", &sampled(2)).await.unwrap(), 1);
    let last = app.events(&forked).await.unwrap().pop().unwrap();
    assert!(matches!(
        last.body,
        Some(angzarr_embedded::v1::event_page::Body::MetaEvent(
            angzarr_embedded::v1::MetaEvent {
                kind: Some(angzarr_embedded::v1::meta_event::Kind::Ended(_))
            }
        ))
    ));
    assert_eq!(app.events(&player()).await.unwrap().len(), 1, "main");
    app.shutdown().await;
}

/// The App is shared by every task that sends it commands, and by the
/// host's listener: `Send + Sync`, and `'static`.
#[test]
fn the_app_is_shareable() {
    fn shareable<T: Send + Sync + 'static>() {}
    shareable::<App>();
}

/// In-process aggregates for the concurrency and exposure tests,
/// hand-written as the router's `CommandHandler`, and the books they take.
mod fixtures {
    use std::sync::{Condvar, Mutex};
    use std::time::Duration;

    use angzarr_embedded::angzarr_router::cpb::{
        handle_response, Accepted, HandleRequest, HandleResponse, RecordRequest, RecordResponse,
    };
    use angzarr_embedded::angzarr_router::error::CodedError;
    use angzarr_embedded::angzarr_router::router::CommandHandler;
    use angzarr_embedded::v1::{
        command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
        CommandPage, ComponentDescriptor, ComponentKind, Cover, ProcessManagerDescriptor,
        StateDescriptor, Uuid,
    };
    use angzarr_embedded::Any;

    /// How long a dispatch waits for what a test is forcing: past it, the
    /// test fails rather than hangs.
    pub const WITHIN: Duration = Duration::from_secs(300);

    pub fn any(type_url: &str) -> Any {
        Any {
            type_url: type_url.to_string(),
            value: Default::default(),
        }
    }

    pub fn cover(aggregate: &str, root: u8) -> Cover {
        Cover {
            aggregate: aggregate.to_string(),
            root: Some(Uuid::from_bytes([root; 16])),
            edition: None,
        }
    }

    /// Command `n`, of type `type_url`, to `aggregate`'s stream `root`.
    pub fn book(aggregate: &str, root: u8, n: u8, type_url: &str) -> CommandBook {
        CommandBook {
            cover: Some(cover(aggregate, root)),
            page: Some(CommandPage {
                payload: Some(any(type_url)),
                provenance: Some(command_page::Provenance::Client(ClientProvenance {
                    handling: None,
                })),
                command_id: Some(Uuid::from_bytes([n; 16])),
                ..CommandPage::default()
            }),
        }
    }

    /// The build version every fixture aggregate is described at and
    /// answers with.
    pub const VERSION: &str = "1.0.0";

    /// An aggregate's descriptor, as angzarr-build generates it.
    pub fn descriptor(name: &str) -> ComponentDescriptor {
        descriptor_of(name, ComponentKind::Aggregate, &[])
    }

    /// An aggregate's descriptor of `kind` (an aggregate, or a process manager
    /// started by `starting`), as angzarr-build generates it.
    pub fn descriptor_of(
        name: &str,
        kind: ComponentKind,
        starting: &[&str],
    ) -> ComponentDescriptor {
        let state = Some(StateDescriptor {
            type_name: format!("test.{name}.v1.State"),
        });
        let aggregate = name.to_string();
        let kind = match kind {
            ComponentKind::ProcessManager => {
                component_descriptor::Kind::ProcessManager(ProcessManagerDescriptor {
                    aggregate,
                    state,
                    starting_types: starting.iter().map(|t| t.to_string()).collect(),
                    ..ProcessManagerDescriptor::default()
                })
            }
            _ => component_descriptor::Kind::Aggregate(AggregateDescriptor {
                aggregate,
                state,
                commands: vec![angzarr_embedded::v1::CommandDescriptor {
                    type_name: "test.meet.v1.Meet".to_string(),
                    emits: [MET, ALONE]
                        .iter()
                        .map(|e| e.trim_start_matches('/').to_string())
                        .collect(),
                    ..Default::default()
                }],
                ..AggregateDescriptor::default()
            }),
        };
        ComponentDescriptor {
            name: name.to_string(),
            rules_version: VERSION.to_string(),
            kind: Some(kind),
        }
    }

    /// One event, `type_url`.
    fn decided(type_url: &str, rules_version: &str) -> HandleResponse {
        HandleResponse {
            answer: Some(handle_response::Answer::Accepted(Accepted {
                events: vec![any(type_url)],
                state: None,
                outputs: Vec::new(),
            })),
            rules_version: rules_version.to_string(),
        }
    }

    /// A fixture aggregate takes no facts.
    pub fn no_facts(_: &RecordRequest) -> Result<RecordResponse, CodedError> {
        unreachable!("the fixture aggregates take no facts")
    }

    pub const MET: &str = "/test.meet.v1.Met";
    pub const ALONE: &str = "/test.meet.v1.Alone";

    /// Where `parties` dispatches meet: each waits, up to [`WITHIN`], for
    /// all of them to be inside their handlers at once.
    pub struct Rendezvous {
        inside: Mutex<usize>,
        all: Condvar,
        parties: usize,
    }

    impl Rendezvous {
        pub fn of(parties: usize) -> Rendezvous {
            Rendezvous {
                inside: Mutex::new(0),
                all: Condvar::new(),
                parties,
            }
        }

        /// Whether every party arrived within [`WITHIN`].
        fn meet(&self) -> bool {
            let mut inside = self.inside.lock().unwrap();
            *inside += 1;
            self.all.notify_all();
            let (inside, waited) = self
                .all
                .wait_timeout_while(inside, WITHIN, |n| *n < self.parties)
                .unwrap();
            drop(inside);
            !waited.timed_out()
        }
    }

    /// An aggregate whose every command waits at the rendezvous: it
    /// decides [`MET`] when every party arrived while it waited, [`ALONE`]
    /// when it waited out [`WITHIN`] alone.
    pub struct Meeting(pub std::sync::Arc<Rendezvous>);

    impl CommandHandler for Meeting {
        fn name(&self) -> &str {
            "Meeting"
        }

        fn command_types(&self) -> Vec<String> {
            vec!["test.meet.v1.Meet".to_string()]
        }

        async fn handle(&self, _: &HandleRequest) -> Result<HandleResponse, CodedError> {
            let met = self.0.meet();
            Ok(decided(if met { MET } else { ALONE }, VERSION))
        }

        async fn record(&self, req: &RecordRequest) -> Result<RecordResponse, CodedError> {
            no_facts(req)
        }
    }
}

/// The App's async API, shared (red, design-by-test, 2026-10-30): commands
/// for different streams run at once, forced by handlers that can only
/// finish together. One stream's commands race optimistically, as the
/// kernel's tests show (`src/concurrency.test.rs` in angzarr-embedded).
mod concurrency {
    use std::sync::Arc;

    use super::fixtures::*;
    use super::*;

    /// A config listing the in-process aggregates `aggregates`, and an
    /// in-memory store.
    fn in_memory(dir: &Path, aggregates: &[&str]) -> PathBuf {
        let mut text = String::from("component:\n");
        for aggregate in aggregates {
            text.push_str(&format!(
                "  - name: {aggregate}\n    kind: aggregate\n    language: rust\n"
            ));
        }
        text.push_str("store:\n  in_memory: true\n");
        written(dir, &text)
    }

    /// The payloads of `cover`'s stream.
    async fn payloads(app: &App, cover: &Cover) -> Vec<String> {
        app.events(cover)
            .await
            .unwrap()
            .into_iter()
            .map(|p| {
                angzarr_embedded::angzarr_router::page_event(&p)
                    .map(|a| a.type_url.clone())
                    .unwrap_or_default()
            })
            .collect()
    }

    /// Two aggregates, two aggregates: a command to each, sent from two tasks
    /// at once. Their handlers can finish only once both are inside at
    /// the same time, so both deciding [`MET`] is the overlap; a host that
    /// handled one after the other would leave the first [`ALONE`].
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_aggregates_handle_commands_concurrently() {
        let dir = TestDir::new("angzarr-host-app");
        let rendezvous = Arc::new(Rendezvous::of(2));
        let meeting = rendezvous.clone();
        let app = run(
            in_memory(&dir, &["left", "right"]),
            SOCKETS,
            crate::disk::given(),
            crate::counted::current(),
            move |registry: &mut Registry| {
                for aggregate in ["left", "right"] {
                    registry.command_handler(
                        aggregate,
                        Meeting(meeting.clone()),
                        descriptor(aggregate),
                    )?;
                }
                Ok(())
            },
        )
        .await
        .expect("the app runs");
        let app = Arc::new(app);
        let send = |aggregate: &'static str, n: u8| {
            let app = app.clone();
            tokio::spawn(async move {
                app.handle(book(aggregate, 1, n, "/test.meet.v1.Meet"), &sampled(n))
                    .await
            })
        };
        let (left, right) = (send("left", 1), send("right", 2));
        let (left, right) = (left.await.unwrap(), right.await.unwrap());
        assert!(
            matches!(left, Ok(Answer::Accepted(Handled::Applied(_)))),
            "{:?}",
            left.err()
        );
        assert!(
            matches!(right, Ok(Answer::Accepted(Handled::Applied(_)))),
            "{:?}",
            right.err()
        );
        assert_eq!(payloads(&app, &fixtures::cover("left", 1)).await, [MET]);
        assert_eq!(payloads(&app, &fixtures::cover("right", 1)).await, [MET]);
    }

    /// Two streams of ONE aggregate are as independent as two aggregates'
    /// streams: nothing orders streams against each other, an aggregate's
    /// included.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_streams_of_one_aggregate_handle_commands_concurrently() {
        let dir = TestDir::new("angzarr-host-app");
        let rendezvous = Arc::new(Rendezvous::of(2));
        let meeting = rendezvous.clone();
        let app = run(
            in_memory(&dir, &["left"]),
            SOCKETS,
            crate::disk::given(),
            crate::counted::current(),
            move |registry: &mut Registry| {
                registry.command_handler("left", Meeting(meeting), descriptor("left"))?;
                Ok(())
            },
        )
        .await
        .expect("the app runs");
        let app = Arc::new(app);
        let send = |root: u8| {
            let app = app.clone();
            tokio::spawn(async move {
                app.handle(
                    book("left", root, root, "/test.meet.v1.Meet"),
                    &sampled(root),
                )
                .await
            })
        };
        let (one, two) = (send(1), send(2));
        let (one, two) = (one.await.unwrap(), two.await.unwrap());
        assert!(
            matches!(one, Ok(Answer::Accepted(Handled::Applied(_)))),
            "{:?}",
            one.err()
        );
        assert!(
            matches!(two, Ok(Answer::Accepted(Handled::Applied(_)))),
            "{:?}",
            two.err()
        );
        assert_eq!(payloads(&app, &fixtures::cover("left", 1)).await, [MET]);
        assert_eq!(payloads(&app, &fixtures::cover("left", 2)).await, [MET]);
    }
}

/// The exposure seam (red, design-by-test, 2026-10-30): what the host's
/// listener calls for each request, [`App::serve`]. An aggregate is served
/// only to an arrival its `component` entry's `expose` admits; the answer is
/// `CommandHandlerCoordinatorService.Handle`'s.
mod exposure {
    use angzarr_embedded::v1::DeliveryOutcome;
    use angzarr_embedded::{KernelError, Malformed};

    use super::fixtures::*;
    use super::*;
    use crate::config::{ComponentConfig, Expose};
    use crate::exposure::Arrival;

    /// An in-process (Rust) aggregate's `component` entry, exposed `expose`.
    fn aggregate(name: &str, expose: Expose) -> ComponentConfig {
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
            on_handler_failure: None,
            park_bound: None,
        }
    }

    /// `hidden` (exposed none), `local` (loopback) and `open` (ip), all
    /// in-process; each answers a command with one `Gated` event.
    async fn app() -> RunApp {
        let mut config = HostConfig {
            components: vec![
                aggregate("hidden", Expose::None),
                aggregate("local", Expose::Loopback),
                aggregate("open", Expose::Ip),
            ],
            ..HostConfig::default()
        };
        config.store.in_memory = true;
        run_config(&config, |registry: &mut Registry| {
            for aggregate in ["hidden", "local", "open"] {
                registry.command_handler(
                    aggregate,
                    Meeting(std::sync::Arc::new(Rendezvous::of(1))),
                    descriptor(aggregate),
                )?;
            }
            Ok(())
        })
        .await
        .expect("the app runs")
    }

    fn meet(aggregate: &str) -> CommandBook {
        book(aggregate, 1, 1, "/test.meet.v1.Meet")
    }

    /// The kernel's refusal of `aggregate` as unknown: what a caller gets for
    /// an aggregate that is not registered, and for one not exposed to it.
    fn unknown(aggregate: &str) -> Failure<std::convert::Infallible> {
        Failure::Kernel(KernelError::Malformed(Malformed::UnknownAggregate {
            aggregate: aggregate.to_string(),
        }))
    }

    /// A request is served when its aggregate is exposed to where it arrived
    /// from: loopback reaches `"loopback"` and `"ip"`, the network only
    /// `"ip"`. The answer is the stream's events, APPLIED.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_exposed_aggregate_is_served_to_the_arrivals_its_exposure_admits() {
        let app = app().await;
        for (aggregate, arrived) in [
            ("local", Arrival::Loopback),
            ("open", Arrival::Loopback),
            ("open", Arrival::Ip),
        ] {
            let mut book = meet(aggregate);
            if arrived == Arrival::Ip {
                book.cover = Some(fixtures::cover(aggregate, 2));
            }
            let response = app
                .serve(book.clone(), arrived, &sampled(1))
                .await
                .unwrap_or_else(|e| panic!("{aggregate} from {arrived:?}: {e:?}"));
            let Answered::Accepted { events, delivery } = response else {
                panic!("{aggregate} from {arrived:?}: accepted, not {response:?}");
            };
            let events = events.expect("the stream's events");
            assert_eq!(events.cover, book.cover, "{aggregate} from {arrived:?}");
            let payloads: Vec<_> = events
                .pages
                .iter()
                .map(|p| {
                    angzarr_embedded::angzarr_router::page_event(p)
                        .map(|a| a.type_url.clone())
                        .unwrap_or_default()
                })
                .collect();
            assert_eq!(payloads, [MET], "{aggregate} from {arrived:?}");
            assert_eq!(
                delivery,
                DeliveryOutcome::Applied,
                "{aggregate} from {arrived:?}"
            );
        }
    }

    /// Each component exposed to the listener is listed with its exposure
    /// as configured, and one exposed none is not listed (none, as a name
    /// never configured is): what a server in front of the App
    /// (angzarr-embedded-serve) serves each aggregate at.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_exposure_is_each_components_as_configured() {
        let app = app().await;
        let exposure = app.exposure();
        assert_eq!(
            exposure
                .iter()
                .map(|(n, e)| (n.as_str(), *e))
                .collect::<Vec<_>>(),
            [("local", Expose::Loopback), ("open", Expose::Ip)]
        );
    }

    /// A request for an aggregate not exposed to where it arrived from is
    /// refused exactly as an unknown aggregate is: the caller cannot tell a
    /// hidden aggregate from a missing one (the owner's ruling, 2026-10-30).
    /// The real reason goes back beside the answer, for the listener's own
    /// log: the host writes to no terminal. It reaches no handler: nothing
    /// is written.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_aggregate_not_exposed_to_the_arrival_is_refused_as_unknown() {
        let app = app().await;
        for (aggregate, arrived, expose) in [
            ("hidden", Arrival::Loopback, Expose::None),
            ("hidden", Arrival::Ip, Expose::None),
            ("local", Arrival::Ip, Expose::Loopback),
        ] {
            assert_eq!(
                app.serve(meet(aggregate), arrived, &sampled(1)).await.err(),
                Some(Unserved::Hidden {
                    answer: unknown(aggregate),
                    hidden: NotExposed {
                        aggregate: aggregate.to_string(),
                        arrival: arrived,
                        expose,
                    },
                }),
                "{aggregate} from {arrived:?}"
            );
            assert!(
                app.events(&fixtures::cover(aggregate, 1))
                    .await
                    .unwrap()
                    .is_empty(),
                "{aggregate}: nothing written"
            );
        }
    }

    /// An aggregate that is not registered at all is refused as the kernel
    /// refuses it for a local caller: the unknown aggregate, whatever the
    /// arrival.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_unknown_aggregate_is_the_kernels_unknown_aggregate() {
        let app = app().await;
        for arrived in [Arrival::Loopback, Arrival::Ip] {
            let unserved = app.serve(meet("nowhere"), arrived, &sampled(1)).await.err();
            assert_eq!(
                unserved.as_ref().map(Unserved::answer),
                Some(&unknown("nowhere")),
                "from {arrived:?}"
            );
            assert_eq!(
                unserved.as_ref().and_then(Unserved::hidden),
                Some(&NotExposed {
                    aggregate: "nowhere".to_string(),
                    arrival: arrived,
                    expose: Expose::None,
                }),
                "the reason, for the listener's own log"
            );
        }
    }
}

/// What the exposure seam answers beyond the owner's cases: an exposed
/// process manager is refused at run, and a decision with no events is
/// answered with the addressed stream, empty.
mod exposure_edges {
    use angzarr_embedded::angzarr_router::cpb::{
        handle_response, Accepted, HandleRequest, HandleResponse, RecordRequest, RecordResponse,
    };
    use angzarr_embedded::angzarr_router::error::CodedError;
    use angzarr_embedded::angzarr_router::router::CommandHandler;
    use angzarr_embedded::v1::{ComponentKind, DeliveryOutcome, EventBook};

    use super::fixtures::*;
    use super::*;
    use crate::config::{ComponentConfig, Expose};
    use crate::exposure::Arrival;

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
            on_handler_failure: None,
            park_bound: None,
        }
    }

    /// An aggregate answering every input with no events; its kind is its
    /// descriptor's.
    struct Quiet;

    impl CommandHandler for Quiet {
        fn name(&self) -> &str {
            "Quiet"
        }

        fn command_types(&self) -> Vec<String> {
            vec!["test.meet.v1.Meet".to_string()]
        }

        async fn handle(&self, _: &HandleRequest) -> Result<HandleResponse, CodedError> {
            Ok(HandleResponse {
                answer: Some(handle_response::Answer::Accepted(Accepted::default())),
                rules_version: VERSION.to_string(),
            })
        }

        async fn record(&self, req: &RecordRequest) -> Result<RecordResponse, CodedError> {
            no_facts(req)
        }
    }

    /// `quiet`, registered as `kind`, its component (named as decision
    /// 14.50 names it by default) exposed `expose`.
    async fn quiet(kind: ComponentKind, expose: Expose) -> Result<RunApp, HostError> {
        let name = match kind {
            ComponentKind::ProcessManager => "pmg-quiet",
            _ => "quiet",
        };
        quiet_as(name, kind, expose).await
    }

    /// `quiet`, registered as `kind`, listed as component `name`, exposed
    /// `expose`.
    async fn quiet_as(
        name: &str,
        kind: ComponentKind,
        expose: Expose,
    ) -> Result<RunApp, HostError> {
        let mut config = HostConfig {
            components: vec![in_process(name, expose)],
            ..HostConfig::default()
        };
        config.store.in_memory = true;
        run_config(&config, move |registry: &mut Registry| {
            let mut described = descriptor_of("quiet", kind, &["test.meet.v1.Met"]);
            match &mut described.kind {
                Some(angzarr_embedded::v1::component_descriptor::Kind::ProcessManager(pm)) => {
                    pm.input_aggregates = vec!["meeting".to_string()];
                    registry.described_process_manager(described, QuietManager)?;
                }
                _ => {
                    registry.command_handler("quiet", Quiet, described)?;
                }
            }
            Ok(())
        })
        .await
    }

    /// A process manager answering every event with nothing.
    struct QuietManager;

    impl angzarr_embedded::angzarr_router::router::ProcessManagerHandler for QuietManager {
        fn name(&self) -> &str {
            "QuietManager"
        }

        async fn record(
            &self,
            _: &angzarr_embedded::angzarr_router::cpb::RecordRequest,
        ) -> Result<angzarr_embedded::angzarr_router::cpb::RecordResponse, CodedError> {
            Ok(Default::default())
        }
    }

    /// Only an aggregate is served through the listener: an aggregate exposed
    /// but registered as a process manager is refused at run, by its
    /// descriptor's kind; one not exposed runs.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_exposed_process_manager_is_refused_at_run() {
        assert_eq!(
            quiet(ComponentKind::ProcessManager, Expose::Loopback)
                .await
                .err(),
            Some(HostError::NotExposable {
                aggregate: "pmg-quiet".to_string(),
                kind: "COMPONENT_KIND_PROCESS_MANAGER".to_string(),
            })
        );
        let hidden = quiet(ComponentKind::ProcessManager, Expose::None).await;
        assert!(hidden.is_ok(), "{:?}", hidden.err());
        let aggregate = quiet(ComponentKind::Aggregate, Expose::Loopback).await;
        assert!(aggregate.is_ok(), "{:?}", aggregate.err());
    }

    /// An in-process process manager's `component` entry names it by its
    /// component name (decision 14.50: `pmg-` and its aggregate), not by its
    /// aggregate: listed by its aggregate it is refused as listed and not
    /// registered.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_process_manager_is_listed_by_its_component_name() {
        let named = quiet_as("pmg-quiet", ComponentKind::ProcessManager, Expose::None).await;
        assert!(named.is_ok(), "{:?}", named.err());
        assert_eq!(
            quiet_as("quiet", ComponentKind::ProcessManager, Expose::None)
                .await
                .err(),
            Some(HostError::NotRegistered {
                aggregate: "quiet".to_string(),
                kind: "COMPONENT_KIND_AGGREGATE".to_string(),
            })
        );
        assert_eq!(
            quiet_as("pmg-quiet", ComponentKind::Aggregate, Expose::None)
                .await
                .err(),
            Some(HostError::NotRegistered {
                aggregate: "pmg-quiet".to_string(),
                kind: "COMPONENT_KIND_AGGREGATE".to_string(),
            })
        );
    }

    /// A decision with no events is answered APPLIED, with the addressed
    /// stream's book, empty.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_decision_with_no_events_answers_the_addressed_stream_empty() {
        let app = quiet(ComponentKind::Aggregate, Expose::Ip)
            .await
            .expect("the app runs");
        let book = book("quiet", 1, 1, "/test.meet.v1.Meet");
        let response = app
            .serve(book.clone(), Arrival::Ip, &sampled(1))
            .await
            .expect("served");
        assert_eq!(
            response,
            Answered::Accepted {
                events: Some(EventBook {
                    cover: book.cover,
                    ..EventBook::default()
                }),
                delivery: DeliveryOutcome::Applied,
            }
        );
    }
}

/// Every component is listed (owner ruling, 2026-10-31): an in-process
/// component's entry names what the application's `register`
/// registers, and `run` holds the two to each other, by name and kind. A
/// listed one nobody registered is refused, and so is one registered and
/// listed nowhere; the children started are stopped.
mod listing {
    use crate::described::Described as _;
    use angzarr_embedded::angzarr_router::cpb::{ProjectRequest, ProjectResponse};
    use angzarr_embedded::angzarr_router::error::CodedError;
    use angzarr_embedded::angzarr_router::policy::PolicyDispatch;
    use angzarr_embedded::angzarr_router::router::ProjectorHandler;

    use super::fixtures::*;
    use super::*;
    use crate::config::{ComponentConfig, ComponentKindConfig, Expose};

    /// A policy from "left" to "right" that answers nothing: what a listing
    /// test registers, its one event giving it its source.
    fn idle_policy(name: &str) -> PolicyDispatch {
        PolicyDispatch::new(name, "right")
            .on_event("left", MET.trim_start_matches('/'), |_, _| Ok(vec![]))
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
            on_handler_failure: None,
            park_bound: None,
        }
    }

    /// A projector that projects nothing.
    struct Still;

    impl ProjectorHandler for Still {
        fn name(&self) -> &str {
            "left-view"
        }

        async fn dispatch(&self, _: &ProjectRequest) -> Result<ProjectResponse, CodedError> {
            Ok(ProjectResponse::default())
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

    /// A policy whose name a listed aggregate has is listed nowhere as a
    /// policy: names are held to their kind.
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
            for aggregate in ["left", "right"] {
                registry.command_handler(
                    aggregate,
                    Meeting(std::sync::Arc::new(Rendezvous::of(1))),
                    descriptor(aggregate),
                )?;
            }
            registry.dispatch_policy(idle_policy("right"))?;
            Ok(())
        })
        .await
        .err();
        assert_eq!(
            refused,
            Some(HostError::NotListed {
                aggregate: "right".to_string(),
                kind: "COMPONENT_KIND_POLICY".to_string(),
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

/// A4: the application resumes, at start, the policy work owed when it
/// last stopped. The crash is forced, not waited for: a first process
/// commits `left`'s event and stops before its policy step runs (its
/// registry has no policy); the next starts with the policy registered and,
/// before any command, has run the step `left`'s event owes into `right`.
mod resume {
    use crate::described::Described as _;
    use angzarr_embedded::angzarr_router::policy::PolicyDispatch;
    use angzarr_embedded::{EventStore, MemoryDeadLetters, StreamRef};

    use super::fixtures::*;
    use super::*;
    use crate::config::{ComponentConfig, ComponentKindConfig, Expose};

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
            on_handler_failure: None,
            park_bound: None,
        }
    }

    /// `left` as an aggregate whose every command decides [`MET`].
    fn left(registry: &mut Registry) {
        registry
            .command_handler(
                "left",
                Meeting(std::sync::Arc::new(Rendezvous::of(1))),
                descriptor("left"),
            )
            .unwrap();
    }

    /// `left-right`: every [`MET`] of `left` sends a Meet to `right`'s
    /// stream of the same root.
    fn left_right() -> PolicyDispatch {
        PolicyDispatch::new("left-right", "right")
            .sending(["test.meet.v1.Meet"])
            .on_event("left", MET.trim_start_matches('/'), |_, source| {
                Ok(vec![angzarr_embedded::angzarr_router::policy::command(
                    source.cover.and_then(|c| c.root.clone()),
                    any("/test.meet.v1.Meet"),
                )])
            })
    }

    /// Why: a start's cost must not grow with the store (decision
    /// 14.166), so policy work a crash left owed is not run at start: it
    /// waits, and a catch-up the host triggers in process runs it.
    #[tokio::test(flavor = "multi_thread")]
    async fn policy_work_owed_at_a_crash_waits_for_a_catch_up() {
        let dir = TestDir::new("angzarr-host-app");
        let db = dir.join("app.db");

        // The first process: `left`'s event committed, its step never run.
        {
            let store = angzarr_store_sqlite::connect::to_write(&db, &Default::default())
                .await
                .map(SqliteStore::over)
                .unwrap();
            let mut registry = Registry::new();
            left(&mut registry);
            let log = MemoryDeadLetters::new();
            Kernel::new(&registry)
                .log_with(&log)
                .handle_any(
                    &store,
                    book("left", 1, 1, "/test.meet.v1.Meet"),
                    &sampled(1),
                )
                .await
                .expect("left's event committed");
            let right_cover = cover("right", 1);
            let right = StreamRef::try_from(&right_cover).unwrap();
            assert!(
                store.read(right, 0, None).await.unwrap().pages.is_empty(),
                "the step is owed"
            );
        }

        let mut config = HostConfig {
            components: vec![
                listed("left", ComponentKindConfig::Aggregate),
                listed("right", ComponentKindConfig::Aggregate),
                listed("left-right", ComponentKindConfig::Policy),
            ],
            ..HostConfig::default()
        };
        config.store.path = db.clone();
        let app = run_config(&config, |registry: &mut Registry| {
            left(registry);
            registry.command_handler(
                "right",
                Meeting(std::sync::Arc::new(Rendezvous::of(1))),
                descriptor("right"),
            )?;
            registry.dispatch_policy(left_right())?;
            Ok(())
        })
        .await
        .expect("the app runs");
        let right = async || -> Vec<_> {
            (app.events(&cover("right", 1)).await.unwrap().into_iter())
                .map(|p| angzarr_embedded::angzarr_router::page_event(&p).cloned())
                .collect()
        };
        assert_eq!(right().await, [], "a start runs no owed step");
        let behind = angzarr_proto_transport_distributed::v1::catch_up_request::Scope::Behind(
            angzarr_proto_transport_distributed::v1::CatchUpBehind { aggregate: None },
        );
        let caught = app.catch_up(&(), "left-right", behind, &sampled(2)).await;
        let outcomes: Vec<_> = caught.unwrap().iter().map(|c| c.outcome()).collect();
        assert_eq!(
            outcomes,
            [angzarr_proto_transport_distributed::v1::CatchUpOutcome::CaughtUp]
        );
        assert_eq!(right().await, [Some(any(MET))], "run once caught up");
        drop(app);
    }
}

/// D1 (owner Q5, review K6): an [`App`] from its parts, on any store or a
/// store per key, its dead letters kept by the store and answered, its
/// projectors run on every call, and its stores resumed at start.
mod parts {
    use crate::described::Described as _;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use angzarr_embedded::angzarr_ports::memory::MemoryStore;
    use angzarr_embedded::angzarr_router::error::CodedError;
    use angzarr_embedded::angzarr_router::policy::PolicyDispatch;
    use angzarr_embedded::{DeadLetterStore, MemoryDeadLetters, ProjectorHandler, StreamRef};

    use super::fixtures::*;
    use super::*;
    use crate::stores::Stores;

    /// `name` as an aggregate whose every command decides [`MET`].
    fn meeting(registry: &mut Registry, name: &str) {
        registry
            .command_handler(name, Meeting(Arc::new(Rendezvous::of(1))), descriptor(name))
            .unwrap();
    }

    fn meet(aggregate: &str, n: u8) -> CommandBook {
        book(aggregate, 1, n, "/test.meet.v1.Meet")
    }

    /// The payloads of `cover`'s stream in `store`.
    async fn payloads(store: &MemoryStore, cover: &Cover) -> Vec<String> {
        let stream = StreamRef::try_from(cover).unwrap();
        store
            .read(stream, 0, None)
            .await
            .unwrap()
            .pages
            .into_iter()
            .map(|p| {
                angzarr_embedded::angzarr_router::page_event(&p)
                    .map(|a| a.type_url.clone())
                    .unwrap_or_default()
            })
            .collect()
    }

    /// A time standing at one instant, drawing one value.
    struct Standing;

    impl angzarr_embedded::Time for Standing {
        fn sleep(
            &self,
            _after: std::time::Duration,
        ) -> angzarr_embedded::angzarr_ports::BoxFuture<'_, ()> {
            Box::pin(std::future::ready(()))
        }

        fn now(&self) -> angzarr_embedded::UnixTime {
            angzarr_embedded::UnixTime::from_since_epoch(std::time::Duration::from_millis(
                1_700_000_000_123,
            ))
        }

        fn draw(&self) -> f64 {
            0.375
        }
    }

    /// Why: what the App samples for itself (a resume at start) and what it
    /// hands a caller that holds no sample is its host's time, never the
    /// wall clock or randomness of its own: a host on a time it controls
    /// (a test's, a replay's) sees its own now, and an id minted from its
    /// own draws.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_app_samples_its_hosts_time() {
        let app = App::builder(Arc::new(MemoryStore::new()), Registry::new())
            .spawn_on(crate::counted::current())
            .time_with(Arc::new(Standing))
            .start()
            .await
            .expect("the app starts");
        assert_eq!(app.sample(), Sampled::at(&Standing));
        assert_eq!(
            app.sample().now,
            angzarr_embedded::Timestamp {
                seconds: 1_700_000_000,
                nanos: 123_000_000
            }
        );
    }

    /// An app from its parts runs on the store it is given, a MemoryStore
    /// here: no SQLite, no config.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_app_from_parts_runs_on_the_store_it_is_given() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        let app = App::builder(Arc::new(MemoryStore::new()), registry)
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        let handled = app.handle(meet("left", 1), &sampled(1)).await;
        assert!(
            matches!(handled, Ok(Answer::Accepted(Handled::Applied(_)))),
            "{:?}",
            handled.err()
        );
        assert_eq!(payloads(app.store(), &cover("left", 1)).await, [MET]);
        assert!(app.resumed().is_empty());
    }

    /// An aggregate answering every command with [`MET`] and its state, the
    /// state its descriptor registers.
    struct Stated;

    impl angzarr_embedded::angzarr_router::router::CommandHandler for Stated {
        fn name(&self) -> &str {
            "stated"
        }

        fn command_types(&self) -> Vec<String> {
            Vec::new()
        }

        async fn handle(
            &self,
            _: &angzarr_embedded::angzarr_router::cpb::HandleRequest,
        ) -> Result<angzarr_embedded::angzarr_router::cpb::HandleResponse, CodedError> {
            use angzarr_embedded::angzarr_router::cpb;
            Ok(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![any(MET)],
                    state: Some(any("/test.stated.v1.State")),
                    outputs: Vec::new(),
                })),
                rules_version: VERSION.to_string(),
            })
        }

        async fn record(
            &self,
            req: &angzarr_embedded::angzarr_router::cpb::RecordRequest,
        ) -> Result<angzarr_embedded::angzarr_router::cpb::RecordResponse, CodedError> {
            no_facts(req)
        }
    }

    /// The app's kernel stores the snapshots its aggregates offer as the
    /// policy it is given says: here every second event of `stated`.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_app_stores_snapshots_as_its_snapshot_policy_says() {
        let mut registry = Registry::new();
        registry
            .command_handler("stated", Stated, descriptor("stated"))
            .unwrap();
        let every_second = std::num::NonZeroU64::new(2).unwrap();
        let app = App::builder(Arc::new(MemoryStore::new()), registry)
            .spawn_on(crate::counted::current())
            .snapshot_policy(angzarr_embedded::SnapshotPolicy::every(every_second))
            .start()
            .await
            .expect("the app starts");
        let stream = cover("stated", 1);
        let mut stored = Vec::new();
        for n in 1..=3 {
            app.handle(meet("stated", n), &sampled(n)).await.unwrap();
            let snapshot = angzarr_embedded::angzarr_ports::SnapshotStore::read_snapshot(
                app.store(),
                StreamRef::try_from(&stream).unwrap(),
            )
            .await
            .unwrap();
            stored.push(snapshot.map(|s| s.plain_sequence()));
        }
        assert_eq!(stored, [None, Some(1), Some(1)]);
    }

    /// The app's kernels keep each stream's latest state in the cache the
    /// host budgets, whatever the snapshot policy stores, and each store's
    /// streams apart: one cover stepped in two stores is two states held
    /// (decision 14.166). Guards a cache the App never hands its kernels,
    /// and one shared across stores by cover.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_apps_kernels_keep_each_stores_states_in_its_cache() {
        let mut registry = Registry::new();
        registry
            .command_handler("stated", Stated, descriptor("stated"))
            .unwrap();
        let rarely = std::num::NonZeroU64::new(1000).unwrap();
        let app = App::builder(Projects::default(), registry)
            .spawn_on(crate::counted::current())
            .snapshot_policy(angzarr_embedded::SnapshotPolicy::every(rarely))
            .state_cache(64 * 1024)
            .start()
            .await
            .expect("the app starts");
        let cache = app.state_cache().expect("a cache").clone();
        assert_eq!(cache.held(), 0, "never warmed");
        for key in ["a", "b"] {
            let (key, at) = (key.to_string(), sampled(1));
            app.handle_in(&key, meet("stated", 1), &at).await.unwrap();
        }
        assert_eq!(cache.held(), 2, "{cache:?}");
        assert!(cache.used() <= cache.budget(), "{cache:?}");
    }

    /// One MemoryStore per project, opened by name.
    #[derive(Default)]
    struct Projects(Mutex<BTreeMap<String, Arc<MemoryStore>>>);

    impl Stores for Projects {
        type Key = String;
        type Store = Arc<MemoryStore>;

        async fn store(&self, key: &String) -> Result<Arc<MemoryStore>, StoreError> {
            let mut held = self.0.lock().unwrap();
            Ok(Arc::clone(held.entry(key.clone()).or_default()))
        }

        fn named(&self, key: &String) -> String {
            key.clone()
        }

        fn at_start(&self) -> Vec<String> {
            self.0.lock().unwrap().keys().cloned().collect()
        }
    }

    /// An app over a store per project handles each call in the store its
    /// key names, and no other.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_app_keyed_by_project_handles_each_call_in_its_projects_store() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        let app = App::builder(Projects::default(), registry)
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        let (a, b) = ("a".to_string(), "b".to_string());
        app.handle_in(&a, meet("left", 1), &sampled(1))
            .await
            .expect("a's command");
        let in_a = app.stores().store(&a).await.unwrap();
        let in_b = app.stores().store(&b).await.unwrap();
        assert_eq!(payloads(&in_a, &cover("left", 1)).await, [MET]);
        assert!(
            payloads(&in_b, &cover("left", 1)).await.is_empty(),
            "b's untouched"
        );
        assert_eq!(app.events_in(&a, &cover("left", 1)).await.unwrap().len(), 1);
        assert!(app
            .events_in(&b, &cover("left", 1))
            .await
            .unwrap()
            .is_empty());
    }

    /// `left-right`, a policy of `left` whose every answer is a bug.
    fn buggy() -> PolicyDispatch {
        PolicyDispatch::new("left-right", "right").on_event(
            "left",
            MET.trim_start_matches('/'),
            |_, _| Err(CodedError::bug("toy-left-right-broken", []).into()),
        )
    }

    /// The store keeps a policy's dead letter (it is a DeadLetterStore),
    /// and the log the application supplied gets its line; the call is
    /// answered its own decision, a reaction's failure never the caller's
    /// (decision 14.171).
    #[tokio::test(flavor = "multi_thread")]
    async fn the_store_keeps_a_policys_dead_letter_and_the_call_answers_its_decision() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        registry.dispatch_policy(buggy()).unwrap();
        let log = Arc::new(MemoryDeadLetters::new());
        let app = App::builder(Arc::new(MemoryStore::new()), registry)
            .spawn_on(crate::counted::current())
            .dead_letter_log(log.clone())
            .start()
            .await
            .expect("the app starts");
        let answer = app.handle(meet("left", 1), &sampled(1)).await;
        assert!(answer.is_ok(), "the policy's bug is not the caller's");
        let left = cover("left", 1);
        let kept = app
            .store()
            .dead_letters(StreamRef::try_from(&left).unwrap())
            .await
            .unwrap();
        assert_eq!(kept.len(), 1, "kept");
        assert_eq!(log.lines().len(), 1, "and logged");
    }

    /// The conditions `readiness` reports.
    fn conditions(
        readiness: &angzarr_embedded::v1::ComponentReadiness,
    ) -> Vec<angzarr_embedded::v1::ReadinessCondition> {
        readiness.conditions().collect()
    }

    /// Why: a host reads each component's readiness from the App (decision
    /// 14.159): a policy that dead-lettered its trigger reports DEGRADED
    /// with its letter counted from the store, never BEHIND (it runs in
    /// its trigger's chain); the aggregate the letter is about reports
    /// nothing; a name no component has, no readiness. Removing the
    /// letter uncounts it, and a host waiting for the change is woken by
    /// the removal, not by polling. The trigger's work stays owed (an App
    /// with no bus drives it; decisions 14.165 and 14.171), so the policy
    /// stays DEGRADED, its stream held, until the work is handed.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_components_readiness_counts_its_kept_letters_and_wakes_at_their_removal() {
        use angzarr_embedded::v1::{ComponentKind, ReadinessCondition};
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        registry.dispatch_policy(buggy()).unwrap();
        let app = App::builder(Arc::new(MemoryStore::new()), registry)
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        let answer = app.handle(meet("left", 1), &sampled(1)).await;
        assert!(answer.is_ok(), "the policy's bug is not the caller's");
        let left = cover("left", 1);
        let stream = StreamRef::try_from(&left).unwrap();
        let letters = app.store().dead_letters(stream).await.unwrap();
        let degraded = app
            .readiness("left-right")
            .await
            .unwrap()
            .expect("a policy");
        assert_eq!(degraded.component_kind(), ComponentKind::Policy);
        assert_eq!(conditions(&degraded), [ReadinessCondition::Degraded]);
        assert_eq!(degraded.unreplayed_letters, 1);
        let left = app.readiness("left").await.unwrap().expect("an aggregate");
        assert_eq!((conditions(&left), left.unreplayed_letters), (vec![], 0));
        assert_eq!(app.readiness("nowhere").await, Ok(None));
        let keys: Vec<_> = letters.iter().map(|l| l.key().unwrap()).collect();
        let mut changed = std::pin::pin!(app.readiness_change("left-right", &degraded));
        let waiting = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(changed.as_mut(), cx).is_pending())
        });
        assert!(waiting.await, "unchanged: it waits");
        let removed = app.store().remove_dead_letters(&keys).await;
        assert_eq!(removed, Ok(1));
        let cleared = changed.await.unwrap().expect("a policy");
        assert_eq!(
            (conditions(&cleared), cleared.unreplayed_letters),
            (vec![ReadinessCondition::Degraded], 0)
        );
        assert_eq!(cleared.held_streams, [cover("left", 1)], "still owed");
    }

    /// Why: a handler run sync inline that holds a stream at a failure
    /// (its position kept at the trigger it dead-lettered, its work owed:
    /// decision 14.171, the setting ignored) reports it as its error
    /// (decision 14.161): DEGRADED once, the stream among its held streams,
    /// never BEHIND, its letter count the letter alone.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_inline_policy_holding_a_stream_at_its_failure_reports_it_degraded() {
        use angzarr_embedded::v1::ReadinessCondition;
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        registry.dispatch_policy(buggy()).unwrap();
        let app = App::builder(Arc::new(MemoryStore::new()), registry)
            .spawn_on(crate::counted::current())
            .on_handler_failure(angzarr_embedded::OnHandlerFailure::Park)
            .start()
            .await
            .expect("the app starts");
        let answer = app.handle(meet("left", 1), &sampled(1)).await;
        assert!(answer.is_ok(), "the policy's bug is not the caller's");
        let held = app
            .readiness("left-right")
            .await
            .unwrap()
            .expect("a policy");
        assert_eq!(conditions(&held), [ReadinessCondition::Degraded]);
        assert_eq!(held.held_streams, [cover("left", 1)]);
        assert_eq!(held.unreplayed_letters, 1, "the letter alone");
    }

    /// A projector whose view is away: every book it is handed is a
    /// retryable failure.
    struct Away;

    impl ProjectorHandler for Away {
        fn name(&self) -> &str {
            "left-view"
        }

        async fn dispatch(
            &self,
            _: &angzarr_embedded::angzarr_router::cpb::ProjectRequest,
        ) -> Result<angzarr_embedded::angzarr_router::cpb::ProjectResponse, CodedError> {
            let away = angzarr_embedded::angzarr_router::error::RetryableStatus::Unavailable;
            Err(CodedError::retryable_bug(away, "toy-view-away", []))
        }
    }

    /// Why: a host waiting on a projector's readiness must be woken by a
    /// hold a triggered catch-up leaves, never left waiting on a stream no
    /// event of arrives on. Here the event is stored by another writer, the
    /// wait armed, and the catch-up (a served bus's semantics, its retry
    /// budget zero with retrying off) gives the retryable failure up at
    /// once, its letter parking the stream.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_host_waiting_on_readiness_is_woken_by_a_catch_ups_hold() {
        use angzarr_embedded::v1::ReadinessCondition;
        let store = MemoryStore::new();
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        registry.handler_projector(&["left"], Away).unwrap();
        let app = App::builder(Arc::new(store.clone()), registry)
            .spawn_on(crate::counted::current())
            .on_retryable(angzarr_embedded::OnRetryable {
                max_retries: 0,
                ..angzarr_embedded::OnRetryable::default()
            })
            .start()
            .await
            .expect("the app starts");
        let mut writer = Registry::new();
        meeting(&mut writer, "left");
        let writer = App::builder(Arc::new(store), writer)
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the writer starts");
        writer.handle(meet("left", 1), &sampled(1)).await.unwrap();
        let ready = app
            .readiness("left-view")
            .await
            .unwrap()
            .expect("a projector");
        assert_eq!(conditions(&ready), []);

        let mut changed = std::pin::pin!(app.readiness_change("left-view", &ready));
        let waiting = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(changed.as_mut(), cx).is_pending())
        });
        assert!(waiting.await, "unchanged: it waits");
        let behind = angzarr_proto_transport_distributed::v1::catch_up_request::Scope::Behind(
            angzarr_proto_transport_distributed::v1::CatchUpBehind { aggregate: None },
        );
        let caught = app.catch_up(&(), "left-view", behind, &sampled(2)).await;
        let outcomes: Vec<_> = caught.unwrap().iter().map(|c| c.outcome()).collect();
        assert_eq!(
            outcomes,
            [angzarr_proto_transport_distributed::v1::CatchUpOutcome::Held],
            "transient"
        );
        let woken = tokio::time::timeout(std::time::Duration::from_secs(5), changed).await;
        let held = woken
            .expect("woken by the hold")
            .unwrap()
            .expect("a projector");
        assert_eq!(conditions(&held), [ReadinessCondition::Degraded]);
        assert_eq!(held.held_streams, [cover("left", 1)]);
        assert_eq!(held.unreplayed_letters, 1, "given up at the budget");
    }

    /// Once `name` is current on `app`'s served bus: its feed is read
    /// from before what is committed next.
    async fn current(app: &App<Arc<MemoryStore>>, name: &str) {
        let standing = app.standing().expect("it serves a bus");
        let waited = tokio::time::timeout(std::time::Duration::from_secs(20), standing.wait(name));
        waited.await.expect("current in time");
    }

    /// `name`'s readiness once its served bus has held a stream of it:
    /// woken by each change, never polled.
    async fn served_change(
        app: &App<Arc<MemoryStore>>,
        name: &str,
    ) -> angzarr_embedded::v1::ComponentReadiness {
        let held = async {
            let mut now = app.readiness(name).await.unwrap().expect("a component");
            while now.held_streams.is_empty() {
                let changed = app.readiness_change(name, &now).await.unwrap();
                now = changed.expect("a component");
            }
            now
        };
        let held = tokio::time::timeout(std::time::Duration::from_secs(20), held);
        held.await.expect("in time")
    }

    /// Why: a handler its failure setting halts reports HALTED (decision
    /// 14.163), beside the DEGRADED its held stream reports: under HALT
    /// its first failure halts it, and a host watching readiness must see
    /// that the handler handles no stream, not just the one held. Its halt
    /// follows its letters: PARK within its bound is not HALTED. A setting
    /// is followed where the bus is served (decision 14.171: sync inline
    /// ignores it).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_served_policy_its_setting_halts_reports_halted() {
        use angzarr_embedded::v1::ReadinessCondition;
        use angzarr_embedded::OnHandlerFailure;
        for (setting, expected) in [
            (
                OnHandlerFailure::Halt,
                vec![ReadinessCondition::Degraded, ReadinessCondition::Halted],
            ),
            (OnHandlerFailure::Park, vec![ReadinessCondition::Degraded]),
        ] {
            let mut registry = Registry::new();
            meeting(&mut registry, "left");
            registry.dispatch_policy(buggy()).unwrap();
            let app = App::builder(Arc::new(MemoryStore::new()), registry)
                .spawn_on(crate::counted::current())
                .on_handler_failure(setting)
                .bus_from_store(std::time::Duration::from_millis(10))
                .start()
                .await
                .expect("the app starts");
            current(&app, "left-right").await;
            let answer = app.handle(meet("left", 1), &sampled(1)).await;
            assert!(answer.is_ok(), "the policy's bug is not the caller's");
            let ready = served_change(&app, "left-right").await;
            let mut found = conditions(&ready);
            found.sort_by_key(|c| *c as i32);
            assert_eq!(found, expected, "{setting:?}");
            assert_eq!(ready.held_streams, [cover("left", 1)], "{setting:?}");
        }
    }

    /// Why: a served handler's readiness is read from two places, the
    /// store (its park marks: whether its failure setting halts it) and
    /// its bus (the streams it holds), and the bus holds a stream only
    /// once the failure's park mark has landed. A read that pairs a
    /// park-marks answer from before the park with a hold from after it
    /// reports a HALT handler DEGRADED, its stream held, and not HALTED:
    /// a state that never was, which a host watching readiness acts on.
    /// Forced: the readiness's park-marks read answers only once the bus
    /// holds the stream. Whatever it answers, a held stream is HALTED.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_served_readiness_never_pairs_a_hold_with_park_marks_read_before_it() {
        use angzarr_embedded::angzarr_ports::faulty::FaultyStore;
        use angzarr_embedded::v1::ReadinessCondition;
        use angzarr_embedded::OnHandlerFailure;
        let store = Arc::new(FaultyStore::new(MemoryStore::new()));
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        registry.dispatch_policy(buggy()).unwrap();
        let app = App::builder(store.clone(), registry)
            .spawn_on(crate::counted::current())
            .on_handler_failure(OnHandlerFailure::Halt)
            .bus_from_store(std::time::Duration::from_millis(10))
            .start()
            .await
            .expect("the app starts");
        let standing = app.standing().expect("it serves a bus");
        standing.wait("left-right").await;
        let (read, was_read) = tokio::sync::oneshot::channel();
        let held = Arc::new(tokio::sync::Notify::new());
        let answers = held.clone();
        store.after_park_marks(async move {
            read.send(()).expect("the test waits for the read");
            answers.notified().await;
        });
        let reading = app.readiness("left-right");
        let failing = async {
            was_read.await.expect("the readiness read the park marks");
            let answer = app.handle(meet("left", 1), &sampled(1)).await;
            assert!(answer.is_ok(), "the policy's bug is not the caller's");
            loop {
                let changed = standing.changed();
                if !standing.held("left-right").is_empty() {
                    break;
                }
                changed.await;
            }
            held.notify_one();
        };
        let (ready, ()) = tokio::join!(reading, failing);
        let ready = ready.unwrap().expect("a component");
        let halted = conditions(&ready).contains(&ReadinessCondition::Halted);
        let holds = !ready.held_streams.is_empty();
        assert_eq!((holds, halted), (true, true), "{ready:?}");
    }

    /// C-1195, decision 14.164 (`health.md` §1 and §7): a halted handler
    /// never drains the runtime, since one handler in trouble must not
    /// stop every command; and since no probe shows its halt, the gauge of
    /// halted handlers counts it. Guards a halt that sets a runtime
    /// condition, and one that only its log shows. Halted by its setting,
    /// which a served bus follows (decision 14.171).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_halted_handler_is_gauged_and_never_drains_the_runtime() {
        use angzarr_embedded::OnHandlerFailure;
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        registry.dispatch_policy(buggy()).unwrap();
        let metrics = Arc::new(angzarr_embedded::angzarr_ports::metrics::Recorder::new());
        let app = App::builder(Arc::new(MemoryStore::new()), registry)
            .spawn_on(crate::counted::current())
            .metrics(metrics.clone())
            .on_handler_failure(OnHandlerFailure::Halt)
            .bus_from_store(std::time::Duration::from_millis(10))
            .start()
            .await
            .expect("the app starts");
        current(&app, "left-right").await;
        let answer = app.handle(meet("left", 1), &sampled(1)).await;
        assert!(answer.is_ok(), "the policy's bug is not the caller's");
        let _halted = served_change(&app, "left-right").await;
        assert_eq!(metrics.halted("left-right"), Some(true));
        app.handle(meet("left", 2), &sampled(2))
            .await
            .expect("the command is answered, the halted policy handed nothing");
        assert!(app.runtime_conditions().statuses().readiness);
        assert_eq!(
            app.runtime_readiness().conditions,
            Vec::<i32>::new(),
            "no runtime condition for a halted handler"
        );
    }

    /// Counts the books it is handed.
    #[derive(Clone, Default)]
    struct Counted(Arc<Mutex<usize>>);

    impl ProjectorHandler for Counted {
        fn name(&self) -> &str {
            "counted"
        }

        async fn dispatch(
            &self,
            _: &angzarr_embedded::angzarr_router::cpb::ProjectRequest,
        ) -> Result<angzarr_embedded::angzarr_router::cpb::ProjectResponse, CodedError> {
            *self.0.lock().unwrap() += 1;
            Ok(Default::default())
        }
    }

    /// The registry's projectors run on every call's recorded chain.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_projectors_run_on_every_call() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        let counted = Counted::default();
        registry
            .handler_projector(&["left"], counted.clone())
            .unwrap();
        let app = App::builder(Arc::new(MemoryStore::new()), registry)
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        for n in 1..=2 {
            app.handle(meet("left", n), &sampled(n)).await.unwrap();
        }
        assert_eq!(*counted.0.lock().unwrap(), 2, "each call's step");
    }

    /// Why: a purge's tombstone is the notice a read model drops the
    /// stream's rows on. Its readers are fed by the bus, so an App serving
    /// none must drive it after the purge, as after any call: a purge that
    /// only wrote it would leave the projector holding what was purged
    /// until the stream's next event.
    #[cfg(feature = "purge")]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_purges_tombstone_is_handed_to_the_registrys_projectors() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        let counted = Counted::default();
        registry
            .handler_projector(&["left"], counted.clone())
            .unwrap();
        let app = App::builder(Arc::new(MemoryStore::new()), registry)
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        app.handle(meet("left", 1), &sampled(1)).await.unwrap();
        assert_eq!(*counted.0.lock().unwrap(), 1, "the call's event");
        let removed = app.purge(&cover("left", 1), 1, &sampled(2)).await;
        assert_eq!(removed.ok(), Some(1));
        assert_eq!(*counted.0.lock().unwrap(), 2, "then the tombstone");
    }

    /// SIMPLE for a command (angzarr's `HandleSync`, decision 14.121): the
    /// App handles it as `handle` does and answers once each named
    /// projector has projected its events, one projection per name; a
    /// name listed twice is waited for once, and naming none is refused
    /// before anything runs (decision 14.107).
    #[tokio::test(flavor = "multi_thread")]
    async fn handle_sync_answers_the_named_projectors_projections() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        let counted = Counted::default();
        registry
            .handler_projector(&["left"], counted.clone())
            .unwrap();
        let app = App::builder(Arc::new(MemoryStore::new()), registry)
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        let named = ["counted".to_string(), "counted".to_string()];
        let answer = app.handle_sync(meet("left", 1), &named, &sampled(1)).await;
        let synced = match answer.expect("handled") {
            angzarr_embedded::Answer::Accepted(synced) => synced,
            refused => panic!("accepted: {refused:?}"),
        };
        let projectors: Vec<_> = (synced.projections.iter())
            .map(|p| p.projector.as_str())
            .collect();
        assert_eq!(projectors, ["counted"]);
        assert_eq!(synced.handled.books().len(), 1, "left's event");
        assert_eq!(*counted.0.lock().unwrap(), 1, "projected once");

        let none = app.handle_sync(meet("left", 2), &[], &sampled(2)).await;
        assert!(
            matches!(
                none,
                Err(Failure::Kernel(
                    angzarr_embedded::KernelError::SyncNoProjectors
                ))
            ),
            "{none:?}"
        );
        assert!(app.events(&cover("left", 2)).await.unwrap().is_empty());
    }

    /// At start, no store the resolver names is caught up (decision
    /// 14.166): the policy work each owes waits, and the host catches a
    /// handler up in each store by its key, a step's failure answered as
    /// that stream's outcome. The crash is forced: each store's `left`
    /// event is committed by a kernel with no policy.
    #[tokio::test(flavor = "multi_thread")]
    async fn each_stores_owed_work_waits_for_a_catch_up_by_its_key() {
        let projects = Projects::default();
        for (key, root) in [("ok", 1), ("broken", 2)] {
            let store = projects.store(&key.to_string()).await.unwrap();
            let mut registry = Registry::new();
            meeting(&mut registry, "left");
            let log = MemoryDeadLetters::new();
            Kernel::new(&registry)
                .log_with(&log)
                .handle_any(
                    &*store,
                    book("left", root, 1, "/test.meet.v1.Meet"),
                    &sampled(1),
                )
                .await
                .expect("left's event committed, its step owed");
        }
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        meeting(&mut registry, "right");
        // Root 2's step is a bug; root 1's sends right a Meet.
        registry
            .dispatch_policy(
                PolicyDispatch::new("left-right", "right")
                    .sending(["test.meet.v1.Meet"])
                    .on_event("left", MET.trim_start_matches('/'), |_, source| {
                        let root = source.cover.and_then(|c| c.root.clone());
                        if root == cover("left", 2).root {
                            return Err(CodedError::bug("toy-left-right-broken", []).into());
                        }
                        Ok(vec![angzarr_embedded::angzarr_router::policy::command(
                            cover("right", 1).root,
                            any("/test.meet.v1.Meet"),
                        )])
                    }),
            )
            .unwrap();
        let app = App::builder(projects, registry)
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        let right = async |key: &str| {
            let events = app.events_in(&key.to_string(), &cover("right", 1)).await;
            events.unwrap().len()
        };
        assert_eq!((right("ok").await, right("broken").await), (0, 0), "waits");
        assert!(app.resumed().is_empty(), "{:?}", app.resumed());
        let mut answered = Vec::new();
        for key in ["ok", "broken"] {
            let behind = angzarr_proto_transport_distributed::v1::catch_up_request::Scope::Behind(
                angzarr_proto_transport_distributed::v1::CatchUpBehind { aggregate: None },
            );
            let (key_of, at) = (key.to_string(), sampled(2));
            let caught = app.catch_up(&key_of, "left-right", behind, &at).await;
            let caught = caught.expect("answered");
            answered.extend(caught.iter().map(|c| (key, c.outcome(), c.dead_lettered)));
        }
        use angzarr_proto_transport_distributed::v1::CatchUpOutcome::{CaughtUp, Held};
        // The bug parks the stream (PARK, the default): its letter is
        // written but the catch-up did not move past it, so it is not
        // counted in `dead_lettered` (StreamCatchUp's), it is the
        // receiver's unreplayed letter.
        assert_eq!(answered, [("ok", CaughtUp, 0), ("broken", Held, 0)]);
        let parked = app.readiness_in(&"broken".to_string(), "left-right").await;
        let parked = parked.unwrap().expect("a policy");
        assert_eq!(parked.unreplayed_letters, 1, "the bug's letter");
        assert_eq!(right("ok").await, 1, "caught up");
    }

    /// A projector keeping its own position (decision 14.172), holding
    /// every stream it is asked of at sequence 0, its view written
    /// elsewhere.
    struct HoldsFirst;

    impl ProjectorHandler for HoldsFirst {
        fn name(&self) -> &str {
            "left-view"
        }

        async fn dispatch(
            &self,
            _: &angzarr_embedded::angzarr_router::cpb::ProjectRequest,
        ) -> Result<angzarr_embedded::angzarr_router::cpb::ProjectResponse, CodedError> {
            Ok(angzarr_embedded::angzarr_router::cpb::ProjectResponse::default())
        }

        fn keeper(&self) -> Option<&dyn angzarr_embedded::angzarr_router::router::PositionKeeper> {
            Some(self)
        }
    }

    impl angzarr_embedded::angzarr_router::router::PositionKeeper for HoldsFirst {
        fn positions<'a>(
            &'a self,
            req: &'a angzarr_embedded::angzarr_router::cpb::PositionsRequest,
        ) -> angzarr_embedded::angzarr_router::send::BoxFuture<
            'a,
            Result<angzarr_embedded::angzarr_router::cpb::PositionsResponse, CodedError>,
        > {
            use angzarr_embedded::angzarr_router::cpb;
            let positions = (req.streams.iter())
                .map(|stream| cpb::StreamPosition {
                    stream: Some(stream.clone()),
                    sequence: Some(angzarr_embedded::v1::Sequence::at(0)),
                })
                .collect();
            Box::pin(std::future::ready(Ok(cpb::PositionsResponse { positions })))
        }

        fn list_positions<'a>(
            &'a self,
            _: &'a angzarr_embedded::angzarr_router::cpb::ListPositionsRequest,
        ) -> angzarr_embedded::angzarr_router::send::BoxFuture<
            'a,
            Result<angzarr_embedded::angzarr_router::cpb::ListPositionsResponse, CodedError>,
        > {
            Box::pin(std::future::ready(Ok(Default::default())))
        }

        fn clear<'a>(
            &'a self,
            _: &'a angzarr_embedded::angzarr_router::cpb::ClearRequest,
        ) -> angzarr_embedded::angzarr_router::send::BoxFuture<
            'a,
            Result<angzarr_embedded::angzarr_router::cpb::ClearResponse, CodedError>,
        > {
            Box::pin(std::future::ready(Ok(Default::default())))
        }

        fn advance<'a>(
            &'a self,
            _: &'a angzarr_embedded::angzarr_router::cpb::AdvanceRequest,
        ) -> angzarr_embedded::angzarr_router::send::BoxFuture<
            'a,
            Result<angzarr_embedded::angzarr_router::cpb::AdvanceResponse, CodedError>,
        > {
            Box::pin(std::future::ready(Ok(Default::default())))
        }
    }

    /// Why (C-1281; decision 14.172): a replay a self-positioned projector
    /// applied before a crash lost its record left its letter parking the
    /// stream, unreplayed, and the projector DEGRADED for good, since only
    /// the replay call recorded a replay. The App's readiness read asks
    /// the projector where it is first, and settles the letter APPLIED:
    /// the projector is no longer DEGRADED by it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_readiness_read_settles_a_replay_a_crash_left_unrecorded() {
        use angzarr_embedded::angzarr_ports::contract::dead_letter;
        use angzarr_embedded::angzarr_ports::{
            DeadLetterAt, EventStore as _, Park, ReplayOutcome, Write,
        };
        use angzarr_embedded::v1::ComponentKind;
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        registry.handler_projector(&["left"], HoldsFirst).unwrap();
        let app = App::builder(Arc::new(MemoryStore::new()), registry)
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        app.handle(meet("left", 1), &sampled(1)).await.unwrap();
        let left = cover("left", 1);
        let stream = StreamRef::try_from(&left).unwrap();
        let mut letter = dead_letter(stream, DeadLetterAt::Sequence(0), "left-view", 1);
        letter.letter.source_component_kind = ComponentKind::Projector.into();
        let parks = [Park { stream, letter: 0 }];
        let crashed = Write {
            dead_letters: std::slice::from_ref(&letter),
            parks: &parks,
            ..Write::by("left-view")
        };
        app.store().write(crashed).await.expect("the letter parks");

        let ready = app
            .readiness("left-view")
            .await
            .unwrap()
            .expect("a projector");
        assert_eq!(conditions(&ready), [], "{ready:?}");
        assert_eq!(ready.unreplayed_letters, 0);
        let kept = app.store().kept_letters(None, 10).await.unwrap();
        let outcomes: Vec<_> = kept[0].replays.iter().map(|r| r.outcome).collect();
        assert_eq!(outcomes, [ReplayOutcome::Applied]);
        assert_eq!(kept[0].parks, None, "the park released");
    }
}

/// The App built as a host that owns its runtime, store, output and
/// ports builds it (ctxloom's daemon): from its config through
/// [`App::from_config`], its store its own, each kernel seam given.
mod hosted {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use angzarr_embedded::angzarr_ports::metrics::Recorder;
    use angzarr_embedded::v1::Cover;
    use angzarr_embedded::Publishes;
    use angzarr_ports::memory::MemoryStore;
    use test_dir::TestFile;

    use super::*;
    use crate::fake_child;
    use crate::output::{ChildOutput, Route, Stream};

    /// `body` stamped at the current version, read as a config.
    fn configured(body: &str) -> HostConfig {
        crate::config::parse(&crate::config::stamped(body), "angzarr.yaml").unwrap()
    }

    /// A [`Publishes`] that keeps each stream it was handed, in order.
    #[derive(Default)]
    struct Published(Mutex<Vec<Cover>>);

    impl Publishes for Published {
        fn publish_committed<'a>(
            &'a self,
            stream: &'a Cover,
            _pages: &'a [angzarr_embedded::angzarr_bus::Page],
        ) -> angzarr_embedded::angzarr_ports::BoxFuture<
            'a,
            Result<(), Box<dyn angzarr_embedded::PublishFailure + 'a>>,
        > {
            self.0.lock().unwrap().push(stream.clone());
            Box::pin(async { Ok(()) })
        }
    }

    /// Children whose output goes nowhere.
    struct Silent;

    impl ChildOutput for Silent {
        fn route(&self, _component: &str, _stream: Stream) -> Route {
            Route::Discard
        }
    }

    /// F4: a host that brings its own store keeps the config's checks: an
    /// in-process component listed and not registered is refused, as
    /// `run_with` refuses it, and the config's kernel settings are the
    /// App's.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_host_bringing_its_own_store_keeps_the_configs_checks() {
        let listed =
            configured("component:\n  - name: table\n    kind: aggregate\n    language: rust\n");
        let host = Host::start(listed.clone(), SOCKETS, crate::disk::given())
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
        let host = Host::start(retrying.clone(), SOCKETS, crate::disk::given())
            .await
            .unwrap();
        let app = App::from_config(&retrying, &Languages::builtin(), host, nothing)
            .await
            .expect("the config holds")
            .stores(Arc::new(MemoryStore::new()))
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        assert_eq!(app.kernel().retryable().max_retries, 5);
    }

    /// F12: every kernel seam reaches the App's kernel: a command's
    /// committed events are published to the host's bus, measured through
    /// the host's metrics (not the global meter), and a SIMPLE call's
    /// deadline is the host's.
    #[tokio::test(flavor = "multi_thread")]
    async fn every_kernel_seam_reaches_the_apps_kernel() {
        let config = player_config();
        let host = Host::start(config.clone(), SOCKETS, crate::disk::given())
            .await
            .unwrap();
        let published = Arc::new(Published::default());
        let metrics = Arc::new(Recorder::new());
        let app = App::from_config(&config, &Languages::builtin(), host, nothing)
            .await
            .unwrap()
            .stores(Arc::new(MemoryStore::new()))
            .spawn_on(crate::counted::current())
            .publish_to(published.clone())
            .metrics(metrics.clone())
            .sync_within(Some(Duration::from_secs(7)))
            .window_cap(3)
            .start()
            .await
            .expect("the app starts");
        assert!(matches!(
            app.handle(sit_down(1), &sampled(1)).await,
            Ok(Answer::Accepted(_))
        ));
        assert_eq!(*published.0.lock().unwrap(), [player()]);
        assert_eq!(metrics.depths("player"), [0]);
        assert_eq!(app.kernel().sync_deadline(), Some(Duration::from_secs(7)));
        assert_eq!(app.kernel().window_capped_at(), 3, "the window cap");
        app.shutdown().await;
    }

    /// The process's threads named `name`.
    fn threads_named(name: &str) -> usize {
        crate::disk::entries("/proc/self/task")
            .unwrap()
            .into_iter()
            .filter_map(|task| crate::disk::read_to_string(task.join("comm")).ok())
            .filter(|comm| comm.trim() == name)
            .count()
    }

    /// How many threads the host's one-worker runtime, named `name`, has
    /// once an App whose business code `may_block` has handled a command
    /// on a task of it.
    fn threads_after_a_command(name: &'static str, may_block: bool) -> usize {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name(name)
            .enable_all()
            .build()
            .unwrap();
        let config = player_config();
        let app = runtime.block_on(async {
            let host = Host::launcher(config.clone(), SOCKETS, crate::disk::given())
                .output(Arc::new(Silent))
                .start()
                .await
                .unwrap();
            App::from_config(&config, &Languages::builtin(), host, nothing)
                .await
                .unwrap()
                .stores(Arc::new(MemoryStore::new()))
                .spawn_on(crate::counted::current())
                .business_may_block(may_block)
                .start()
                .await
                .expect("the app starts")
        });
        let app = Arc::new(app);
        let handling = app.clone();
        let answered = runtime
            .block_on(runtime.spawn(async move { handling.handle(sit_down(1), &sampled(1)).await }))
            .unwrap();
        assert!(matches!(answered, Ok(Answer::Accepted(_))), "{answered:?}");
        let threads = threads_named(name);
        let app = Arc::into_inner(app).expect("the app is ours again");
        runtime.block_on(app.shutdown());
        threads
    }

    /// F11: an application whose business code never blocks says so, and
    /// its calls are polled as any future is: the host's runtime keeps its
    /// one worker, where business code that may block has each poll hand
    /// the worker on (`block_in_place`), which takes the runtime a thread
    /// more.
    #[test]
    fn business_code_that_never_blocks_takes_no_thread() {
        assert_eq!(threads_after_a_command("never-blocks", false), 1);
        assert!(threads_after_a_command("may-block", true) > 1);
    }

    /// F18: the App stops in order, each step awaited: its children first,
    /// then its store, closed (not dropped) once every child has exited.
    #[tokio::test(flavor = "multi_thread")]
    async fn shutdown_stops_the_children_then_closes_the_store() {
        let mark = TestFile::new("angzarr-app-shutdown", "eof");
        let mut player = aggregate("player", "PlayerAggregate", mode::SERVE);
        player.env.insert(
            fake_child::EOF_MARK_ENV.to_string(),
            mark.display().to_string(),
        );
        let config = config(vec![player]);
        let host = Host::start(config.clone(), SOCKETS, crate::disk::given())
            .await
            .unwrap();
        let child_gone_first = Arc::new(AtomicBool::new(false));
        let (gone, eof) = (child_gone_first.clone(), mark.to_path_buf());
        let stores = crate::stores::tests::Opening::on_close(move || {
            gone.store(crate::disk::exists(&eof), Ordering::SeqCst);
        });
        let app = App::from_config(&config, &Languages::builtin(), host, nothing)
            .await
            .unwrap()
            .stores(stores.clone())
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        let shutdown = app.shutdown().await;
        assert_eq!(
            shutdown.children,
            [("player".to_string(), ChildExit::Exited(Some(0)))]
        );
        assert_eq!(shutdown.stores, Ok(()));
        assert_eq!(stores.closes(), 1, "the store was closed");
        assert!(
            child_gone_first.load(Ordering::SeqCst),
            "the child had exited before the store closed"
        );
    }

    /// Decision 14.164 (the owner's ruling of 2026-12-16): readiness names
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
        app.shutdown().await;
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
        app.handle(sit_down(1), &sampled(1)).await.unwrap();
        assert!(
            crate::disk::exists(dir.join("app.db-wal")),
            "the store writes ahead"
        );
        let shutdown = app.shutdown().await;
        assert_eq!(shutdown.stores, Ok(()));
        assert!(
            !crate::disk::exists(dir.join("app.db-wal")),
            "the log is checkpointed"
        );
    }
}

/// The wedge bound (decision 14.164; `health.md` §4): a write of the App's
/// holding the store's write lock past `wedged_write_factor` lock waits
/// takes liveness down, judged on the host's timer.
mod wedge {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use angzarr_embedded::angzarr_ports::memory::MemoryStore;
    use angzarr_embedded::angzarr_ports::{
        BoxFuture, Head, ListStreams, LockHeld, Position, PositionKey, PositionStore, Processed,
        Slice, SnapshotStore, Uuid, Write, WriteLockHook, Written,
    };
    use angzarr_embedded::v1::{Cover, EventPage, RuntimeCondition, Snapshot};
    use angzarr_embedded::Registry;

    use super::fixtures::*;
    use super::*;

    /// A store in memory with a write lock: a lock wait of one second, and
    /// each hooked write held, the lock told taken, until the test lets
    /// it go.
    /// What a [`Locked`] store names itself.
    const LOCKED: &str = "locked.db";

    #[derive(Clone, Default)]
    struct Locked {
        store: MemoryStore,
        reached: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    impl EventStore for Locked {
        async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
            self.store.write(write).await
        }

        async fn write_hooked(
            &self,
            write: Write<'_>,
            hook: &dyn WriteLockHook,
        ) -> Result<Written, StoreError> {
            let _held = LockHeld::taken(Some(hook));
            self.reached.notify_one();
            self.release.notified().await;
            self.store.write(write).await
        }

        fn lock_wait(&self) -> Option<Duration> {
            Some(Duration::from_secs(1))
        }

        fn name(&self) -> &str {
            LOCKED
        }

        async fn read(
            &self,
            stream: StreamRef<'_>,
            from: u64,
            to: Option<u64>,
        ) -> Result<Slice, StoreError> {
            self.store.read(stream, from, to).await
        }

        async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
            self.store.head(stream).await
        }

        async fn find_command(
            &self,
            stream: StreamRef<'_>,
            command_id: Uuid,
        ) -> Result<Vec<EventPage>, StoreError> {
            self.store.find_command(stream, command_id).await
        }

        async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
            self.store.covers(aggregate).await
        }
    }

    impl SnapshotStore for Locked {
        async fn read_snapshot(
            &self,
            stream: StreamRef<'_>,
        ) -> Result<Option<Snapshot>, StoreError> {
            self.store.read_snapshot(stream).await
        }

        async fn read_reactor_state(
            &self,
            key: PositionKey<'_>,
        ) -> Result<angzarr_ports::ReactorState, StoreError> {
            self.store.read_reactor_state(key).await
        }
    }

    impl PositionStore for Locked {
        async fn position(&self, key: PositionKey<'_>) -> Result<Position, StoreError> {
            self.store.position(key).await
        }

        async fn waiting(
            &self,
            handler: &str,
        ) -> Result<Vec<(Cover, Position, Vec<angzarr_embedded::LetterId>)>, StoreError> {
            self.store.waiting(handler).await
        }
    }

    impl Processed for Locked {
        async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
            self.store.processed(handler).await
        }
    }

    impl ListStreams for Locked {
        async fn list_streams(
            &self,
            aggregate: Option<&str>,
        ) -> Result<Vec<(Cover, u64)>, StoreError> {
            self.store.list_streams(aggregate).await
        }
    }

    impl angzarr_embedded::Outbox for Locked {
        async fn pending(
            &self,
            limit: usize,
        ) -> Result<Vec<angzarr_embedded::OutboxEntry>, StoreError> {
            angzarr_embedded::Outbox::pending(&self.store, limit).await
        }

        async fn clear(
            &self,
            owner: &str,
            ids: &[angzarr_embedded::angzarr_ports::Uuid],
        ) -> Result<u64, StoreError> {
            angzarr_embedded::Outbox::clear(&self.store, owner, ids).await
        }
    }

    impl angzarr_embedded::angzarr_ports::Changes for Locked {
        async fn changes_cursor(
            &self,
        ) -> Result<angzarr_embedded::angzarr_ports::ChangeCursor, StoreError> {
            self.store.changes_cursor().await
        }

        async fn changed_since(
            &self,
            since: &angzarr_embedded::angzarr_ports::ChangeCursor,
            limit: usize,
        ) -> Result<angzarr_embedded::angzarr_ports::Changed, StoreError> {
            self.store.changed_since(since, limit).await
        }
    }

    impl angzarr_embedded::angzarr_ports::FeedCursors for Locked {
        async fn feed_cursor(
            &self,
            key: &str,
        ) -> Result<Option<angzarr_embedded::angzarr_ports::ChangeCursor>, StoreError> {
            self.store.feed_cursor(key).await
        }

        async fn keep_feed_cursor(
            &self,
            key: &str,
            cursor: &angzarr_embedded::angzarr_ports::ChangeCursor,
        ) -> Result<(), StoreError> {
            self.store.keep_feed_cursor(key, cursor).await
        }
    }

    /// The host's timer, each wait recorded and held until the test lets
    /// it go.
    #[derive(Clone, Default)]
    struct Held {
        waits: Arc<Mutex<Vec<Duration>>>,
        go: Arc<tokio::sync::Notify>,
    }

    impl Time for Held {
        fn sleep(&self, backoff: Duration) -> BoxFuture<'_, ()> {
            self.waits.lock().unwrap().push(backoff);
            Box::pin(self.go.notified())
        }

        fn now(&self) -> angzarr_embedded::UnixTime {
            angzarr_embedded::UnixTime::EPOCH
        }

        fn draw(&self) -> f64 {
            0.25
        }
    }

    /// Polled until `done` holds, within a test's patience.
    async fn until(mut done: impl FnMut() -> bool) {
        let patience = std::time::Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(std::time::Instant::now() < patience, "never came");
            tokio::task::yield_now().await;
        }
    }

    /// C-1185's liveness and decision 14.164 (`health.md` §4): a write of
    /// the App's holding the store's write lock for the wedge bound
    /// (`wedged_write_factor` lock waits, here 4 of one second) sets
    /// WRITER_WEDGED, liveness NOT_SERVING, so a supervisor restarts it;
    /// once the write ends, the condition clears. Forced: the store holds
    /// the write, and the test lets each of the watch's waits pass. The
    /// watch asks for no wait before a write holds the lock.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_write_holding_the_lock_past_the_bound_takes_liveness_down_until_it_ends() {
        let store = Locked::default();
        let held = Held::default();
        let mut registry = Registry::new();
        parts_meeting(&mut registry);
        let app = Arc::new(
            App::builder(Arc::new(store.clone()), registry)
                .spawn_on(crate::counted::current())
                .time_with(Arc::new(held.clone()))
                .wedged_write_factor(4)
                .start()
                .await
                .expect("the app starts"),
        );
        let handling = {
            let app = Arc::clone(&app);
            tokio::spawn(async move {
                app.handle(book("left", 1, 1, "/test.meet.v1.Meet"), &super::sampled(1))
                    .await
            })
        };
        store.reached.notified().await;
        until(|| held.waits.lock().unwrap().len() == 1).await;
        held.go.notify_one();
        until(|| held.waits.lock().unwrap().len() == 2).await;
        let conditions = app.runtime_conditions();
        assert!(conditions.statuses().liveness, "held under a bound");
        held.go.notify_one();
        until(|| conditions.holds(RuntimeCondition::WriterWedged)).await;
        assert!(!conditions.statuses().liveness);
        assert_eq!(
            wedged_stores(&app.runtime_readiness()),
            [LOCKED],
            "the one store, handed over as an Arc, named by its own name"
        );
        assert_eq!(
            held.waits.lock().unwrap()[..2],
            [Duration::from_secs(4), Duration::from_secs(4)],
            "the bound: four lock waits"
        );
        store.release.notify_one();
        handling.await.unwrap().expect("the write lands");
        assert!(!conditions.holds(RuntimeCondition::WriterWedged));
        assert!(conditions.statuses().liveness);
    }

    /// The stores WRITER_WEDGED's failure in `readiness` names.
    fn wedged_stores(readiness: &angzarr_embedded::v1::RuntimeReadiness) -> Vec<String> {
        let failure = (readiness.failures.iter())
            .find(|f| f.condition == RuntimeCondition::WriterWedged as i32)
            .and_then(|f| f.cause.clone())
            .expect("WRITER_WEDGED carries its store");
        assert_eq!(failure.code, "angzarr-embedded-writer-wedged");
        (failure.typed_args.iter())
            .filter(|arg| arg.name == "store")
            .filter_map(|arg| match &arg.value {
                Some(angzarr_embedded::v1::diagnostic_arg::Value::Text(t)) => Some(t.clone()),
                _ => None,
            })
            .collect()
    }

    /// A [`Locked`] store per tenant, each opened on its first call: none
    /// resumed at start, so none open when the App starts.
    #[derive(Default)]
    struct LockedTenants(Mutex<std::collections::BTreeMap<String, Locked>>);

    impl crate::Stores for LockedTenants {
        type Key = String;
        type Store = Locked;

        async fn store(&self, key: &String) -> Result<Locked, StoreError> {
            Ok(self
                .0
                .lock()
                .unwrap()
                .entry(key.clone())
                .or_default()
                .clone())
        }

        fn at_start(&self) -> Vec<String> {
            Vec::new()
        }

        fn named(&self, key: &String) -> String {
            format!("tenant {key}")
        }
    }

    /// The owner's ruling of 2026-12-16 (decision 14.164): every store has
    /// its own wedge watch from the moment it opens, a store opened lazily
    /// on its first call included, and readiness names the store wedged.
    /// No store is open at start here, so a watch begun only at start would
    /// watch nothing: a write held in tenant b's store, opened by that call,
    /// still sets WRITER_WEDGED, its failure naming tenant b, with tenant
    /// a's store open beside it; it clears when the write ends.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_opened_on_first_use_is_watched_and_named_when_wedged() {
        let held = Held::default();
        let mut registry = Registry::new();
        parts_meeting(&mut registry);
        let app = Arc::new(
            App::builder(LockedTenants::default(), registry)
                .spawn_on(crate::counted::current())
                .time_with(Arc::new(held.clone()))
                .wedged_write_factor(4)
                .start()
                .await
                .expect("the app starts"),
        );
        let (a, b) = ("a".to_string(), "b".to_string());
        let in_b = app.stores().store(&b).await.unwrap();
        app.events_in(&a, &cover("left", 1))
            .await
            .expect("a opened");
        let handling = {
            let app = Arc::clone(&app);
            tokio::spawn(async move {
                app.handle_in(
                    &b,
                    book("left", 1, 1, "/test.meet.v1.Meet"),
                    &super::sampled(1),
                )
                .await
            })
        };
        in_b.reached.notified().await;
        let conditions = app.runtime_conditions();
        while !conditions.holds(RuntimeCondition::WriterWedged) {
            until(|| !held.waits.lock().unwrap().is_empty()).await;
            held.waits.lock().unwrap().clear();
            held.go.notify_one();
            tokio::task::yield_now().await;
        }
        assert_eq!(wedged_stores(&app.runtime_readiness()), ["tenant b"]);
        in_b.release.notify_one();
        handling.await.unwrap().expect("the write lands");
        assert!(!conditions.holds(RuntimeCondition::WriterWedged));
    }

    /// C-1188, decision 14.164 (`health.md` §4): the failed write is the
    /// probe. A command whose write the store's medium refuses is answered
    /// as it failed and its write kept; the runtime reports UNWRITABLE.
    /// Once the medium has room, the retried write (on the host's timer)
    /// commits, UNWRITABLE clears and readiness serves again, and the
    /// caller's resend of that command is answered as a duplicate: it
    /// landed once.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_write_kept_and_retried_clears_unwritable_and_dedupes_the_resend() {
        use angzarr_embedded::angzarr_ports::faulty::{Fault, FaultyStore};
        use angzarr_embedded::angzarr_ports::Cause;
        use angzarr_embedded::v1::DeliveryOutcome;
        let store = Arc::new(FaultyStore::new(MemoryStore::new()));
        let full = StoreError::unwritable(Cause::new("x-disk-full", []));
        store.fail([Fault::Error(full)]);
        let held = Held::default();
        let mut registry = Registry::new();
        parts_meeting(&mut registry);
        let app = App::builder(Arc::clone(&store), registry)
            .spawn_on(crate::counted::current())
            .time_with(Arc::new(held.clone()))
            .on_retryable(angzarr_embedded::OnRetryable {
                max_retries: 0,
                ..angzarr_embedded::OnRetryable::default()
            })
            .start()
            .await
            .expect("the app starts");
        let command = || book("left", 1, 1, "/test.meet.v1.Meet");
        app.handle(command(), &super::sampled(1))
            .await
            .expect_err("the medium refused its write");
        let conditions = app.runtime_conditions();
        assert!(conditions.holds(RuntimeCondition::Unwritable));
        until(|| held.waits.lock().unwrap().len() == 1).await;
        assert_eq!(
            held.waits.lock().unwrap()[0],
            Duration::from_millis(900),
            "gRPC's backoff: 1 s, less a tenth (a draw of 0.25 of 0.2, either side)"
        );
        held.go.notify_one();
        until(|| !conditions.holds(RuntimeCondition::Unwritable)).await;
        assert!(conditions.statuses().readiness);
        let resent = app
            .handle(command(), &super::sampled(2))
            .await
            .expect("the resend is answered");
        match resent {
            angzarr_embedded::Answer::Accepted(handled) => {
                assert_eq!(handled.delivery(), DeliveryOutcome::Duplicate);
            }
            refused => panic!("{refused:?}"),
        }
    }

    /// `left` registered as the fixtures' meeting aggregate.
    fn parts_meeting(registry: &mut Registry) {
        registry
            .command_handler(
                "left",
                Meeting(Arc::new(Rendezvous::of(1))),
                descriptor("left"),
            )
            .unwrap();
    }
}

/// What a host's report callback stored by `builder` is told of a
/// subscription not started, `unstarted`, and the events it logged.
async fn told_unstarted(
    builder: &AppBuilder<Arc<angzarr_embedded::angzarr_ports::memory::MemoryStore>>,
    unstarted: &angzarr_embedded::angzarr_bus::Unstarted,
) -> Vec<angzarr_embedded::testing::LoggedEvent> {
    let logged = angzarr_embedded::testing::Logged::new();
    let report = angzarr_embedded::angzarr_bus::Report::Unstarted(unstarted);
    let told = async { (builder.seams.serve_report)(&crate::bus::Report::Served(&report)) };
    logged.during(told).await;
    logged.of(angzarr_embedded::log::BUS)
}

/// Why (silent-error audit F1): a subscription the bus cannot start (its
/// marks unread, or its restart cursor one the change feed no longer
/// keeps, its start's catch-up skipped) stalls its handler's chain, and
/// the bus reports it only to the host's report callback, which a host
/// that gave none leaves told nothing. Each is logged at error under the
/// bus's target whatever the callback, naming the subscription and the
/// reason.
#[tokio::test]
async fn a_subscription_not_started_is_logged_at_error_with_no_report_callback() {
    use angzarr_embedded::angzarr_bus::Unstarted;
    let builder = App::builder(
        Arc::new(angzarr_embedded::angzarr_ports::memory::MemoryStore::new()),
        Registry::new(),
    );
    let unread = Unstarted::MarksUnread {
        subscription: "projector-table-seen".to_string(),
        ext_err_txt: "unreadable".to_string(),
    };
    let overflowed = Unstarted::CursorOverflowed {
        subscription: "policy-table-seating".to_string(),
    };
    for (unstarted, subscription) in [
        (&unread, "projector-table-seen"),
        (&overflowed, "policy-table-seating"),
    ] {
        let logged = told_unstarted(&builder, unstarted).await;
        assert_eq!(logged.len(), 1, "{logged:?}");
        assert_eq!(logged[0].level.to_string(), "ERROR");
        assert_eq!(logged[0].field("subscription"), Some(subscription));
        assert_eq!(
            logged[0].field("reason"),
            Some(coded_diagnostic::Diagnostic::code(unstarted))
        );
    }
}

/// Why (silent-error audit F1): a host's own report callback replaces
/// none of the log: it is told the report, and the report is logged too.
#[tokio::test]
async fn a_hosts_report_callback_is_told_and_the_unstarted_is_still_logged() {
    use angzarr_embedded::angzarr_bus::Unstarted;
    let told = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&told);
    let builder = App::builder(
        Arc::new(angzarr_embedded::angzarr_ports::memory::MemoryStore::new()),
        Registry::new(),
    )
    .on_serve_report(move |_| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });
    let overflowed = Unstarted::CursorOverflowed {
        subscription: "policy-table-seating".to_string(),
    };
    let logged = told_unstarted(&builder, &overflowed).await;
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(told.load(std::sync::atomic::Ordering::SeqCst), 1);
}
