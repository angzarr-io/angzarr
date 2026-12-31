use angzarr_embedded::testing::to_end;
use angzarr_embedded::Settings;
use angzarr_proto::time::{SignedDuration, WireTime};
#[cfg(feature = "delete")]
use angzarr_proto_transport_distributed::v1::delete_stream_response::Outcome;
use std::path::{Path, PathBuf};

use angzarr_embedded::v1::{command_page, ClientProvenance, CommandBook, CommandPage, Cover, Uuid};
use angzarr_embedded::{
    Answer, Any, Handled, KernelError, Misconfigured, Registry, StoreError, Timestamp, UpcastError,
    Upcaster,
};

use super::*;
use crate::config::{HostConfig, Languages};
use crate::error::HostError;
use crate::fake_child::{aggregate, config, mode, noted, SOCKETS};
use crate::Configured;
use angzarr_store_sqlite::{connect, SqliteStore};
use coded_diagnostic::Report;
use test_dir::TestDir;

/// `body` stamped at the current version, written as `angzarr.yaml` into
/// `dir`.
pub(crate) fn written(dir: &Path, body: &str) -> PathBuf {
    let path = dir.join(crate::config::FILE_NAME);
    crate::disk::write(&path, crate::config::stamped(body)).unwrap();
    path
}

/// An application on a SQLite store, as an application of angzarr-app is.
pub(crate) type SqliteApp = App<Arc<SqliteStore>>;

/// The application of `config`, in the built-in languages, on a SQLite store at the
/// path that it names, or in memory.
pub(crate) async fn run_config(
    config: &HostConfig,
    register: impl FnOnce(&mut Registry) -> Result<(), Misconfigured>,
) -> Result<SqliteApp, HostError> {
    let (time, spawn) = (crate::TokioTime::new(), crate::counted::current());
    let host = Host::launcher(config.clone(), SOCKETS, crate::disk::given(), time.clone());
    let host = host.spawn_on(spawn.clone()).start().await?;
    let configured = Configured::of(config, &Languages::builtin(), host, register).await?;
    let settings = Default::default();
    let opened = match config.store.in_memory {
        true => connect::in_memory(&settings).await,
        false => connect::to_write(&config.store.path, &settings).await,
    };
    let store = Arc::new(SqliteStore::over(opened.expect("the store opens")));
    configured.stores(store, time).spawn_on(spawn).start().await
}

/// A player aggregate served by the fake child.
pub(crate) fn player_config() -> HostConfig {
    config(vec![aggregate("player", "PlayerAggregate", mode::SERVE)])
}

pub(crate) fn player() -> Cover {
    Cover {
        aggregate: "player".to_string(),
        root: Some(Uuid::from_bytes([0x0a; 16])),
        edition: None,
    }
}

pub(crate) fn sit_down(n: u8) -> CommandBook {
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

/// A kernel of `app`'s settings, as a host builds one: what the settings an
/// App was given come to.
pub(crate) fn kernel<R: crate::Stores>(app: &App<R>) -> angzarr_embedded::Kernel {
    angzarr_embedded::Kernel::new(Arc::clone(&app.opening.settings))
}

pub(crate) fn nothing(_: &mut Registry) -> Result<(), Misconfigured> {
    Ok(())
}

/// Why: the default store path, `angzarr.db`, of a config parsed from text is
/// the working directory's, which for a test is the crate's own: a test that ran the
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
        app.handle(sit_down(1)).await,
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
        app.shutdown(std::time::Duration::ZERO).await.children,
        vec![("PlayerAggregate".to_string(), ChildExit::Exited(Some(0)))]
    );
}

/// A person's request for `stream` to go.
fn goes(stream: Cover) -> DeleteStreamRequest {
    DeleteStreamRequest {
        stream: Some(stream),
        request_id: Some(Uuid::from_bytes([0x70; 16])),
        ..DeleteStreamRequest::default()
    }
}

/// The application's delete is the kernel's: a delete the host makes removes
/// the stream's events and appends its tombstone, which its readers are
/// then handed as any event, so no embedder deletes on the store behind the
/// kernel's back.
#[cfg(feature = "delete")]
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_removes_the_streams_events_and_leaves_its_tombstone() {
    let mut config = player_config();
    config.store.in_memory = true;
    let app = run_config(&config, nothing).await.expect("the app runs");
    app.handle(sit_down(1)).await.unwrap();
    let answer = app.delete_stream(&goes(player())).await.unwrap();
    assert!(matches!(answer.outcome, Some(Outcome::Deleted(_))));
    let pages = app.events(&player()).await.unwrap();
    assert!(matches!(&pages[..], [mark] if angzarr_ports::tombstone::is(mark)));
    app.shutdown(std::time::Duration::ZERO).await;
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
                "test.player.v1.NotedAgain",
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
    app.handle(sit_down(1)).await.unwrap();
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
    app.shutdown(std::time::Duration::ZERO).await;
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
                "test.player.v1.NotedAgain",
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
        app.handle(sit_down(n)).await.unwrap();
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
    app.shutdown(std::time::Duration::ZERO).await;
}

/// A rule that fails on a stored event is a refused read, named for its
/// stream and the event's sequence (C-2254), never the event skipped or handed on as it was stored.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_whose_rule_fails_is_a_refused_read() {
    let mut config = player_config();
    config.store.in_memory = true;
    let app = run_config(&config, |registry: &mut Registry| {
        registry.upcast_with(
            "player",
            Upcaster::new("player-upcaster", "player").on_event(
                "test.player.v1.Noted",
                "test.player.v1.NotedAgain",
                |_| Err(UpcastError::AnswerKeys),
            ),
        )?;
        Ok(())
    })
    .await
    .expect("the app runs");
    app.handle(sit_down(1)).await.unwrap();
    use angzarr_embedded::coded_diagnostic::Diagnostic as _;
    let refused = app.events(&player()).await.expect_err("the rule's failure");
    let shown = refused.to_string();
    assert!(shown.contains(" sequence=0 "), "{shown}");
    let KernelError::Upcast {
        error: UpcastError::OfEvent { sequence: 0, error },
        ..
    } = refused
    else {
        panic!("the event's: {shown}")
    };
    let UpcastError::Rule { source, error } = *error else {
        panic!("the rule's failure: {shown}")
    };
    assert_eq!(source, "test.player.v1.Noted");
    assert_eq!(error.code(), "angzarr-embedded-upcast-answer-keys");
    app.shutdown(std::time::Duration::ZERO).await;
}

/// The player's application, its upcaster registered by `register`.
async fn upcast_through(
    register: impl FnOnce(&mut Registry) -> Result<(), Misconfigured>,
) -> SqliteApp {
    let mut config = player_config();
    config.store.in_memory = true;
    (run_config(&config, register).await).expect("the app runs")
}

/// Why: a reader outside the kernel (a gRPC read) is handed what the App
/// answers here: a stored older shape as the current one, its sequence and
/// meta kept; a failing rule the upcaster's bug, INTERNAL under its own
/// code, so the reader stops rather than skip the event; and an upcaster
/// that cannot be reached (here a sidecar never described) UNAVAILABLE under
/// the spec's key, to retry, never the stored shape in its place.
#[tokio::test(flavor = "multi_thread")]
async fn a_readers_pages_are_upcast_or_refused_as_the_kernels_are() {
    const NOTED: &str = "test.player.v1.Noted";
    const AGAIN: &str = "test.player.v1.NotedAgain";
    let ruled = |rule: fn(&Any) -> Result<Any, UpcastError>| {
        upcast_through(move |registry: &mut Registry| {
            let upcaster = Upcaster::new("player-upcaster", "player");
            registry.upcast_with("player", upcaster.on_event(NOTED, AGAIN, rule))?;
            Ok(())
        })
    };
    let stored = |sequence, type_name: &str| EventPage {
        sequence: Some(angzarr_embedded::v1::Sequence::at(sequence)),
        body: Some(angzarr_embedded::v1::event_page::Body::Event(Any {
            type_url: format!("/{type_name}"),
            value: vec![7].into(),
        })),
        meta: Some(angzarr_embedded::v1::EventMeta {
            program_version: format!("player-{sequence}"),
            ..Default::default()
        }),
        serialization: None,
    };
    let pages = vec![stored(4, AGAIN), stored(5, NOTED)];

    let app = ruled(|old| {
        Ok(Any {
            type_url: format!("/{AGAIN}"),
            value: old.value.clone(),
        })
    })
    .await;
    let read = app.upcast_pages("player", pages.clone()).await;
    assert_eq!(read, Ok(vec![stored(4, AGAIN), stored(5, AGAIN)]));
    app.shutdown(std::time::Duration::ZERO).await;

    let app = ruled(|_| {
        Err(UpcastError::Rule {
            source: NOTED.to_string(),
            error: Report::new("player-unnotable"),
        })
    })
    .await;
    let refused = app.upcast_pages("player", pages.clone()).await;
    let refused = refused.expect_err("the rule fails");
    assert_eq!(
        refused.code,
        angzarr_embedded::angzarr_router::error::Code::Internal
    );
    assert_eq!(refused.key, "angzarr-embedded-upcast-rule");
    assert_eq!(refused.args["sequence"], "5");
    app.shutdown(std::time::Duration::ZERO).await;

    let app = upcast_through(|registry: &mut Registry| {
        let sidecar = Upcaster::new("player-upcaster", "player");
        registry.upcast_sidecar("player", "player-upcaster", sidecar)?;
        Ok(())
    })
    .await;
    let refused = app.upcast_pages("player", pages).await;
    let refused = refused.expect_err("never described");
    assert_eq!(refused.key, "ANGZARR_REASON_UPCASTER_UNAVAILABLE");
    assert_eq!(refused.args["aggregate"], "player");
    app.shutdown(std::time::Duration::ZERO).await;
}

/// Why (C-2562): an upcaster of the host's own may compute long over an old history. On
/// one processor nothing else of the program would run meanwhile, its health checks
/// among it, whether a client reads the stream or the application does.
#[test]
fn a_read_whose_upcaster_blocks_holds_up_nothing_else() {
    use std::sync::mpsc;
    const SAFETY_NET: std::time::Duration = std::time::Duration::from_secs(20);
    const NOTED: &str = "test.player.v1.Noted";
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (tell, asked) = mpsc::channel();
    let (go_on, may) = mpsc::channel::<()>();
    let may = std::sync::Mutex::new(may);
    let app = runtime.block_on(upcast_through(move |registry: &mut Registry| {
        let upcaster = Upcaster::new("player-upcaster", "player");
        let blocks = move |old: &Any| {
            tell.send(()).unwrap();
            let _ = may.lock().unwrap().recv_timeout(SAFETY_NET);
            Ok(old.clone())
        };
        let upcaster = upcaster.on_event(NOTED, "test.player.v1.NotedAgain", blocks);
        registry.upcast_with("player", upcaster)?;
        Ok(())
    }));
    let app = Arc::new(app);
    runtime.block_on(app.handle(sit_down(1))).unwrap();
    let old = EventPage {
        body: Some(angzarr_embedded::v1::event_page::Body::Event(noted(0))),
        ..EventPage::default()
    };
    for by_a_client in [true, false] {
        let (app, old) = (Arc::clone(&app), old.clone());
        let read = runtime.spawn(async move {
            match by_a_client {
                true => drop(app.upcast_pages("player", vec![old]).await),
                false => drop(app.events(&player()).await),
            }
        });
        asked
            .recv_timeout(SAFETY_NET)
            .expect("the upcaster is asked");
        let (answers, answered) = mpsc::channel();
        runtime.spawn(async move { answers.send(()) });
        let goes_on = answered.recv_timeout(std::time::Duration::from_secs(2));
        go_on.send(()).unwrap();
        runtime.block_on(read).unwrap();
        assert_eq!(goes_on, Ok(()), "by a client: {by_a_client}");
    }
    let app = Arc::into_inner(app).expect("the app is ours again");
    runtime.block_on(app.shutdown(std::time::Duration::ZERO));
}

/// Why: the owner's ruling: the host supplies the spawner and
/// angzarr starts no runtime, thread or task of its own, so there is no
/// default to fall back on. An application built without one is refused
/// at start, keyed, never left to run on an executor it was not given;
/// the stores its set opened are closed again (and its host's children
/// stopped) first.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_without_a_spawner_is_refused_when_built() {
    let stores = crate::stores::tests::Opening::default();
    let refused = App::builder(stores.clone(), Registry::new(), crate::TokioTime::new())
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

/// A read of a stream that names an edition is refused as an input to it is
/// (C-2291): no edition is known, and an empty answer would say there is one
/// with nothing in it.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_that_names_an_edition_is_refused() {
    let mut config = player_config();
    config.store.in_memory = true;
    let app = run_config(&config, nothing).await.expect("the app runs");
    let edition = "what-if".to_string();
    let stream = Cover {
        edition: Some(edition.clone()),
        ..player()
    };
    let unknown = angzarr_embedded::Malformed::UnknownEdition { edition };
    assert_eq!(
        app.events(&stream).await,
        Err(KernelError::Malformed(unknown))
    );
    app.shutdown(std::time::Duration::ZERO).await;
}

/// A delete that names an edition is refused, whether this build can delete or
/// not: nothing of a trial is there to remove, and "deleted" would say it is
/// gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_that_names_an_edition_is_refused() {
    let mut config = player_config();
    config.store.in_memory = true;
    let app = run_config(&config, nothing).await.expect("the app runs");
    let stream = Cover {
        edition: Some("what-if".to_string()),
        ..player()
    };
    let refused = app.delete_stream(&goes(stream)).await;
    let refused = refused.expect_err("nothing of a trial is there");
    assert_eq!(refused.key, "angzarr-embedded-malformed-unknown-edition");
    app.shutdown(std::time::Duration::ZERO).await;
}

/// The App is shared by every task that sends it commands, and by the
/// host's listener: `Send + Sync`, and `'static`.
#[test]
fn the_app_is_shareable() {
    fn shareable<T: Send + Sync + 'static>() {}
    shareable::<SqliteApp>();
}

/// In-process aggregates for the concurrency and exposure tests,
/// hand-written `CommandHandlerService`s, and the books they take.
pub(crate) mod fixtures {
    use std::sync::{Condvar, Mutex};
    use std::time::Duration;

    use angzarr_embedded::angzarr_router::cpb::CommandHandlerService;
    use angzarr_embedded::angzarr_router::cpb::{
        handle_response, Accepted, HandleCall, HandleResponse, RecordCall, RecordResponse,
    };
    use angzarr_embedded::angzarr_router::error::CodedError;
    use angzarr_embedded::angzarr_router::send::BoxFuture;
    use angzarr_embedded::angzarr_router::Deadline;
    use angzarr_embedded::v1::{
        command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
        CommandPage, ComponentDescriptor, Cover, StateDescriptor, Uuid,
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
        let kind = component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: name.to_string(),
            state: Some(StateDescriptor {
                type_name: format!("test.{name}.v1.State"),
            }),
            // The tests' own command, and one of its aggregate's alone,
            // which a policy's output names it by.
            commands: [
                "test.meet.v1.Meet".to_string(),
                format!("test.{name}.v1.Meet"),
            ]
            .map(|type_name| angzarr_embedded::v1::CommandDescriptor {
                type_name,
                emits: [MET, ALONE]
                    .iter()
                    .map(|e| e.trim_start_matches('/').to_string())
                    .collect(),
                ..Default::default()
            })
            .to_vec(),
            ..AggregateDescriptor::default()
        });
        ComponentDescriptor {
            name: name.to_string(),
            program_version: VERSION.to_string(),
            kind: Some(kind),
        }
    }

    /// One event, `type_url`.
    pub fn decided(type_url: &str, program_version: &str) -> HandleResponse {
        HandleResponse {
            answer: Some(handle_response::Answer::Accepted(Accepted {
                events: vec![any(type_url)],
                state: None,
            })),
            program_version: program_version.to_string(),
            serialization: None,
        }
    }

    /// A fixture aggregate takes no facts.
    pub fn no_facts(_: &RecordCall) -> Result<RecordResponse, CodedError> {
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

    impl CommandHandlerService for Meeting {
        fn handle<'a>(
            &'a self,
            _: &'a HandleCall,
            _deadline: Deadline,
        ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
            Box::pin(async move {
                let met = self.0.meet();
                Ok(decided(if met { MET } else { ALONE }, VERSION))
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
}

/// The App's async API, shared: commands
/// for different streams run at once, forced by handlers that can only
/// finish together. One stream's commands race optimistically, as the
/// kernel's tests show (`src/concurrency.test.rs` in angzarr-embedded).
mod concurrency {
    use std::sync::Arc;

    use super::fixtures::*;
    use super::*;

    /// A config listing the in-process aggregates `aggregates`, and an
    /// in-memory store.
    fn in_memory(aggregates: &[&str]) -> HostConfig {
        let mut text = String::from("component:\n");
        for aggregate in aggregates {
            text.push_str(&format!(
                "  - name: {aggregate}\n    kind: aggregate\n    language: rust\n"
            ));
        }
        text.push_str("store:\n  in_memory: true\n");
        crate::config::parse(&crate::config::stamped(&text), "angzarr.yaml").unwrap()
    }

    /// The payloads of `cover`'s stream.
    async fn payloads(app: &SqliteApp, cover: &Cover) -> Vec<String> {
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
        let rendezvous = Arc::new(Rendezvous::of(2));
        let meeting = rendezvous.clone();
        let app = run_config(
            &in_memory(&["left", "right"]),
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
                app.handle(book(aggregate, 1, n, "/test.meet.v1.Meet"))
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
        let rendezvous = Arc::new(Rendezvous::of(2));
        let meeting = rendezvous.clone();
        let app = run_config(&in_memory(&["left"]), move |registry: &mut Registry| {
            registry.command_handler("left", Meeting(meeting), descriptor("left"))?;
            Ok(())
        })
        .await
        .expect("the app runs");
        let app = Arc::new(app);
        let send = |root: u8| {
            let app = app.clone();
            tokio::spawn(async move {
                app.handle(book("left", root, root, "/test.meet.v1.Meet"))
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

/// A4: the policy work owed when the application last stopped. The crash is
/// forced, not waited for: a first process commits `left`'s event and stops
/// before its policy step runs (its registry has no policy); the next starts
/// with the policy registered.
mod owed_at_a_crash {
    use crate::described::Described as _;
    use angzarr_embedded::angzarr_router::policy::PolicyDispatch;
    use angzarr_embedded::{EventStore, StreamRef};

    use super::fixtures::*;
    use super::*;
    use crate::config::{ComponentConfig, ComponentKindConfig};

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
        PolicyDispatch::new("left-right")
            .sending(["test.right.v1.Meet"])
            .on_event("left", MET.trim_start_matches('/'), |_, source| {
                Ok(vec![angzarr_embedded::angzarr_router::policy::command(
                    source.cover.and_then(|c| c.root.clone()),
                    any("/test.right.v1.Meet"),
                )])
            })
    }

    /// Why: a start's cost must not grow with the store (decision
    /// 14.166), so a policy added after an event was recorded, for which nothing
    /// was saved, is not handed it at a start: it waits, and a catch-up the host
    /// triggers in process runs it.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_was_recorded_before_a_policy_was_added_waits_for_a_catch_up() {
        let dir = TestDir::new("angzarr-host-app");
        let db = dir.join("app.db");

        // The first process: `left`'s event committed, with no policy there.
        {
            let store = angzarr_store_sqlite::connect::to_write(&db, &Default::default())
                .await
                .map(SqliteStore::over)
                .unwrap();
            let mut registry = Registry::new();
            left(&mut registry);
            let registry = Arc::new(registry);
            Kernel::new(Settings::new(registry.clone()))
                .handle_any(
                    &store,
                    book("left", 1, 1, "/test.meet.v1.Meet"),
                    Timestamp::default(),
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
        let caught = to_end(app.catch_up("left-right", behind)).await;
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
/// store per key, its dead letters kept by the store and answered,
/// and its projectors run on every call.
mod parts {
    use crate::described::Described as _;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use angzarr_embedded::angzarr_ports::memory::MemoryStore;
    use angzarr_embedded::angzarr_router::error::CodedError;
    use angzarr_embedded::angzarr_router::policy::PolicyDispatch;
    use angzarr_embedded::{DeadLetterStore, StreamRef};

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
            Box::pin(std::future::pending())
        }

        fn now(&self) -> angzarr_embedded::Timestamp {
            angzarr_embedded::Timestamp::constant(1_700_000_000, 123_000_000)
        }

        fn steady(&self) -> Duration {
            Duration::ZERO
        }

        fn draw(&self) -> f64 {
            0.375
        }
    }

    /// Why: what a call records is dated by its host's time, never by the
    /// wall clock: a host on a time it controls (a test's, a replay's) sees
    /// its own now on every event.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_app_records_at_its_hosts_time() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        let app = App::builder(Arc::new(MemoryStore::new()), registry, Standing)
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        app.handle(meet("left", 1)).await.expect("handled");
        let events = app.events(&cover("left", 1)).await.expect("read");
        let meta = events[0].meta.as_ref().expect("meta");
        let now = Timestamp::constant(1_700_000_000, 123_000_000);
        assert_eq!(meta.recorded_at, Some(WireTime::of(now)));
    }

    /// An app from its parts runs on the store it is given, a MemoryStore
    /// here: no SQLite, no config.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_app_from_parts_runs_on_the_store_it_is_given() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        let app = App::builder(
            Arc::new(MemoryStore::new()),
            registry,
            crate::TokioTime::new(),
        )
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the app starts");
        let handled = app.handle(meet("left", 1)).await;
        assert!(
            matches!(handled, Ok(Answer::Accepted(Handled::Applied(_)))),
            "{:?}",
            handled.err()
        );
        assert_eq!(payloads(app.store(), &cover("left", 1)).await, [MET]);
    }

    /// An aggregate answering every command with [`MET`] and its state, the
    /// state its descriptor registers.
    struct Stated;

    impl angzarr_embedded::angzarr_router::cpb::CommandHandlerService for Stated {
        fn handle<'a>(
            &'a self,
            _: &'a angzarr_embedded::angzarr_router::cpb::HandleCall,
            _deadline: angzarr_embedded::angzarr_router::Deadline,
        ) -> angzarr_embedded::angzarr_router::send::BoxFuture<
            'a,
            Result<angzarr_embedded::angzarr_router::cpb::HandleResponse, CodedError>,
        > {
            Box::pin(async move {
                use angzarr_embedded::angzarr_router::cpb;
                Ok(cpb::HandleResponse {
                    answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                        events: vec![any(MET)],
                        state: Some(any("/test.stated.v1.State")),
                    })),
                    program_version: VERSION.to_string(),
                    serialization: None,
                })
            })
        }

        fn record<'a>(
            &'a self,
            req: &'a angzarr_embedded::angzarr_router::cpb::RecordCall,
            _deadline: angzarr_embedded::angzarr_router::Deadline,
        ) -> angzarr_embedded::angzarr_router::send::BoxFuture<
            'a,
            Result<angzarr_embedded::angzarr_router::cpb::RecordResponse, CodedError>,
        > {
            Box::pin(async move { no_facts(req) })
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
        let app = App::builder(
            Arc::new(MemoryStore::new()),
            registry,
            crate::TokioTime::new(),
        )
        .spawn_on(crate::counted::current())
        .snapshot_policy(angzarr_embedded::SnapshotPolicy::every(every_second))
        .start()
        .await
        .expect("the app starts");
        let stream = cover("stated", 1);
        let mut stored = Vec::new();
        for n in 1..=3 {
            app.handle(meet("stated", n)).await.unwrap();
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
        let app = App::builder(Projects::default(), registry, crate::TokioTime::new())
            .spawn_on(crate::counted::current())
            .snapshot_policy(angzarr_embedded::SnapshotPolicy::every(rarely))
            .state_cache(64 * 1024)
            .start()
            .await
            .expect("the app starts");
        let cache = app.state_cache().expect("a cache").clone();
        assert_eq!(cache.held(), 0, "never warmed");
        for key in ["a", "b"] {
            let key = key.to_string();
            app.handle_in(&key, meet("stated", 1)).await.unwrap();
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
        let app = App::builder(Projects::default(), registry, crate::TokioTime::new())
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        let (a, b) = ("a".to_string(), "b".to_string());
        app.handle_in(&a, meet("left", 1))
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

    /// [`Projects`], each open asked of it counted, its first refused.
    #[derive(Default)]
    struct RefusedOnce {
        projects: Projects,
        asked: std::sync::atomic::AtomicUsize,
    }

    impl Stores for RefusedOnce {
        type Key = String;
        type Store = Arc<MemoryStore>;

        async fn store(&self, key: &String) -> Result<Arc<MemoryStore>, StoreError> {
            match self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 => Err(StoreError::MigrationsPending { pending: 1 }),
                _ => self.projects.store(key).await,
            }
        }

        fn named(&self, key: &String) -> String {
            key.clone()
        }

        fn at_start(&self) -> Vec<String> {
            Vec::new()
        }
    }

    /// Why: opening a store costs a connection and starts the tasks that
    /// run beside it, so a store opened per call, or twice by calls that
    /// race for it, would grow both with traffic; and an open refused once
    /// (its migrations pending) must not refuse the store for good.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_is_opened_once_whatever_is_called_and_again_only_if_refused() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        let spawner = crate::counted::Counting::on(tokio::runtime::Handle::current());
        let app = App::builder(RefusedOnce::default(), registry, crate::TokioTime::new())
            // A call with a limit is a task of its own.
            .logic_without_limit()
            .spawn_on(spawner.clone())
            .start()
            .await
            .expect("the app starts");
        let asked = || (app.stores().asked).load(std::sync::atomic::Ordering::SeqCst);
        let key = "a".to_string();
        let refused = app.handle_in(&key, meet("left", 1)).await;
        assert!(refused.is_err(), "the open was refused");
        assert_eq!((asked(), spawner.spawned()), (1, 0), "nothing beside it");

        let (one, two) = tokio::join!(
            app.handle_in(&key, meet("left", 1)),
            app.handle_in(&key, meet("left", 2)),
        );
        one.expect("opened now");
        two.expect("the same store");
        app.events_in(&key, &cover("left", 1)).await.unwrap();

        assert_eq!(asked(), 2, "one open for every call since");
        assert_eq!(spawner.spawned(), 1, "one task: its medium's tests");
    }

    /// `left-right`, a policy of `left` whose every answer is a bug.
    fn buggy() -> PolicyDispatch {
        PolicyDispatch::new("left-right").on_event("left", MET.trim_start_matches('/'), |_, _| {
            Err(CodedError::bug("toy-left-right-broken", []).into())
        })
    }

    /// The store keeps a policy's dead letter; the call is
    /// answered its own decision, a reaction's failure never the caller's
    /// (decision 14.171).
    #[tokio::test(flavor = "multi_thread")]
    async fn the_store_keeps_a_policys_dead_letter_and_the_call_answers_its_decision() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        registry.dispatch_policy(buggy()).unwrap();
        let app = App::builder(
            Arc::new(MemoryStore::new()),
            registry,
            crate::TokioTime::new(),
        )
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the app starts");
        let answer = app.handle(meet("left", 1)).await;
        assert!(answer.is_ok(), "the policy's bug is not the caller's");
        app.quiet().await;
        let left = cover("left", 1);
        let kept = app
            .store()
            .letters(None, Some(StreamRef::try_from(&left).unwrap()), None, 10)
            .await
            .unwrap();
        assert_eq!(kept.len(), 1, "kept");
    }

    /// Decision 14.164 (`health.md` §1): a handler stopped at an event
    /// never drains the runtime, since one handler in trouble must not
    /// stop every command. Guards a letter that sets a runtime condition.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stopped_handler_never_drains_the_runtime() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        registry.dispatch_policy(buggy()).unwrap();
        let app = App::builder(
            Arc::new(MemoryStore::new()),
            registry,
            crate::TokioTime::new(),
        )
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the app starts");
        let answer = app.handle(meet("left", 1)).await;
        assert!(answer.is_ok(), "the policy's bug is not the caller's");
        app.quiet().await;
        app.handle(meet("left", 2))
            .await
            .expect("the command is answered");
        app.quiet().await;
        assert!(app.runtime_conditions().statuses().readiness);
        assert_eq!(
            app.runtime_readiness().conditions,
            Vec::<i32>::new(),
            "no runtime condition for a stopped handler"
        );
    }

    /// Counts the books it is handed.
    #[derive(Clone, Default)]
    struct Counted(Arc<Mutex<usize>>);

    impl angzarr_embedded::angzarr_router::cpb::ProjectorService for Counted {
        fn project<'a>(
            &'a self,
            _: &'a angzarr_embedded::angzarr_router::cpb::EventCall,
            _deadline: angzarr_embedded::angzarr_router::Deadline,
        ) -> angzarr_embedded::angzarr_router::send::BoxFuture<
            'a,
            Result<angzarr_embedded::angzarr_router::cpb::ProjectResponse, CodedError>,
        > {
            Box::pin(async move {
                *self.0.lock().unwrap() += 1;
                Ok(Default::default())
            })
        }
    }

    impl crate::described::Named for Counted {
        fn name(&self) -> &str {
            "counted"
        }
    }

    /// The registry's projectors are handed what every call records.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_projectors_run_on_every_call() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        let counted = Counted::default();
        registry
            .handler_projector(&["left"], counted.clone())
            .unwrap();
        let app = App::builder(
            Arc::new(MemoryStore::new()),
            registry,
            crate::TokioTime::new(),
        )
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the app starts");
        for n in 1..=2 {
            app.handle(meet("left", n)).await.unwrap();
        }
        app.quiet().await;
        assert_eq!(*counted.0.lock().unwrap(), 2, "each call's step");
    }

    /// Why: a delete's tombstone is the notice a read model drops the
    /// stream's rows on. Its readers hear of it as of any commit: a delete
    /// they did not hear of would leave the projector holding what was deleted
    /// until the stream's next event.
    #[cfg(feature = "delete")]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_deletes_tombstone_is_handed_to_the_registrys_projectors() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        let counted = Counted::default();
        registry
            .handler_projector(&["left"], counted.clone())
            .unwrap();
        let app = App::builder(
            Arc::new(MemoryStore::new()),
            registry,
            crate::TokioTime::new(),
        )
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the app starts");
        app.handle(meet("left", 1)).await.unwrap();
        app.quiet().await;
        assert_eq!(*counted.0.lock().unwrap(), 1, "the call's event");
        let deleted = app.delete_stream(&super::goes(cover("left", 1))).await;
        deleted.expect("deleted");
        app.quiet().await;
        assert_eq!(*counted.0.lock().unwrap(), 2, "then the tombstone");
    }

    /// B17 (BUS-RUN-005, proposed). Why: a store that is opened at its first use, a
    /// tenant's, was cut off by the same crash as those that a start opens. Looked at
    /// only at the start, what it owes would wait for each stream's next event.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_store_opened_after_the_start_is_asked_what_a_crash_left_as_it_opens() {
        use crate::Stores as _;
        use angzarr_embedded::angzarr_ports::{EventStore as _, Hearer, StreamRef, Write};
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        let counted = Counted::default();
        (registry.handler_projector(&["left"], counted.clone())).unwrap();
        let stores = crate::stores::tests::Opening::starting_with(&["a"]);
        let app = App::builder(stores.clone(), registry, crate::TokioTime::new())
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        let ([first, later], stream) = (["a", "b"].map(str::to_string), cover("left", 1));
        app.handle_in(&first, meet("left", 1)).await.unwrap();
        app.quiet().await;
        assert_eq!(*counted.0.lock().unwrap(), 1);

        // What a program that ended left in the other's store.
        let event = app.events_in(&first, &stream).await.expect("read");
        let at = StreamRef::try_from(&stream).expect("a stream");
        let counted_hears = [Hearer {
            name: "counted",
            aggregate: "left",
        }];
        let write = Write::append("left", at, 0, &event);
        let store = stores.store(&later).await.expect("opened");
        let write = angzarr_ports::contract::heard(write, &counted_hears);
        store.write(write).await.expect("saved");

        for _ in 0..2 {
            let read = app.events_in(&later, &stream).await.expect("read");
            assert_eq!(read.len(), 1);
            app.quiet().await;
            assert_eq!(*counted.0.lock().unwrap(), 2, "as it opens, once");
        }
    }

    /// SIMPLE for a command (angzarr's `HandleSync`, decision 14.121): the
    /// App handles it as `handle` does and answers once each named
    /// projector has projected its events, one result per name; a
    /// name listed twice is waited for once, and naming none is refused
    /// before anything runs (decision 14.107).
    #[tokio::test(flavor = "multi_thread")]
    async fn handle_sync_answers_the_named_projectors_results() {
        let mut registry = Registry::new();
        meeting(&mut registry, "left");
        let counted = Counted::default();
        registry
            .handler_projector(&["left"], counted.clone())
            .unwrap();
        let app = App::builder(
            Arc::new(MemoryStore::new()),
            registry,
            crate::TokioTime::new(),
        )
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the app starts");
        let named = ["counted".to_string(), "counted".to_string()];
        let answer = app.handle_sync(meet("left", 1), &named).await;
        let synced = match answer.expect("handled") {
            angzarr_embedded::Answer::Accepted(synced) => synced,
            refused => panic!("accepted: {refused:?}"),
        };
        let projectors: Vec<_> = (synced.results.iter())
            .map(|result| result.handler.as_str())
            .collect();
        assert_eq!(projectors, ["counted"]);
        assert_eq!(synced.handled.books().len(), 1, "left's event");
        assert_eq!(*counted.0.lock().unwrap(), 1, "projected once");

        let none = app.handle_sync(meet("left", 2), &[]).await;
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
    /// 14.166): what was recorded before the policy was added waits, and the
    /// host catches a handler up in each store by its key, a step's failure
    /// answered as that stream's outcome. Each store's `left` event is
    /// committed by a kernel with no policy.
    #[tokio::test(flavor = "multi_thread")]
    async fn each_stores_owed_work_waits_for_a_catch_up_by_its_key() {
        let projects = Projects::default();
        for (key, root) in [("ok", 1), ("broken", 2)] {
            let store = projects.store(&key.to_string()).await.unwrap();
            let mut registry = Registry::new();
            meeting(&mut registry, "left");
            let registry = Arc::new(registry);
            Kernel::new(Settings::new(registry.clone()))
                .handle_any(
                    &*store,
                    book("left", root, 1, "/test.meet.v1.Meet"),
                    Timestamp::default(),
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
                PolicyDispatch::new("left-right")
                    .sending(["test.right.v1.Meet"])
                    .on_event("left", MET.trim_start_matches('/'), |_, source| {
                        let root = source.cover.and_then(|c| c.root.clone());
                        if root == cover("left", 2).root {
                            return Err(CodedError::bug("toy-left-right-broken", []).into());
                        }
                        Ok(vec![angzarr_embedded::angzarr_router::policy::command(
                            cover("right", 1).root,
                            any("/test.right.v1.Meet"),
                        )])
                    }),
            )
            .unwrap();
        let app = App::builder(projects, registry, crate::TokioTime::new())
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        let right = async |key: &str| {
            let events = app.events_in(&key.to_string(), &cover("right", 1)).await;
            events.unwrap().len()
        };
        assert_eq!((right("ok").await, right("broken").await), (0, 0), "waits");
        let mut answered = Vec::new();
        for key in ["ok", "broken"] {
            let behind = angzarr_proto_transport_distributed::v1::catch_up_request::Scope::Behind(
                angzarr_proto_transport_distributed::v1::CatchUpBehind { aggregate: None },
            );
            let key_of = key.to_string();
            let caught = to_end(app.catch_up_in(&key_of, "left-right", behind)).await;
            let caught = caught.expect("answered");
            answered.extend(caught.iter().map(|c| (key, c.outcome())));
        }
        use angzarr_proto_transport_distributed::v1::CatchUpOutcome::{CaughtUp, Failed};
        assert_eq!(answered, [("ok", CaughtUp), ("broken", Failed)]);
        assert_eq!(right("ok").await, 1, "caught up");
    }
}

/// The App built as a host that owns its runtime, store, output and
/// ports builds it (ctxloom's daemon): from its config through
/// [`Configured::of`], its store its own, each kernel seam given.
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

    /// A [`Publishes`] that keeps each stream it was handed, in order.
    #[derive(Default)]
    struct Published(Mutex<Vec<Cover>>);

    impl Publishes for Published {
        fn publish_committed<'a>(
            &'a self,
            stream: &'a Cover,
            _pages: &'a [angzarr_embedded::v1::EventPage],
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

    /// F12: every kernel seam reaches the App's kernel: a command's
    /// committed events are published to the host's bus, measured through
    /// the host's metrics (not the global meter), and a SIMPLE call's
    /// deadline is the host's.
    #[tokio::test(flavor = "multi_thread")]
    async fn every_kernel_seam_reaches_the_apps_kernel() {
        let config = player_config();
        let host = Host::start(
            config.clone(),
            SOCKETS,
            crate::disk::given(),
            crate::TokioTime::new(),
        )
        .await
        .unwrap();
        let published = Arc::new(Published::default());
        let metrics = Arc::new(Recorder::new());
        let app = Configured::of(&config, &Languages::builtin(), host, nothing)
            .await
            .unwrap()
            .stores(Arc::new(MemoryStore::new()), crate::TokioTime::new())
            .spawn_on(crate::counted::current())
            .publish_to(published.clone())
            .metrics(metrics.clone())
            .sync_within(Duration::from_secs(7))
            .window_cap(3)
            .start()
            .await
            .expect("the app starts");
        assert!(matches!(
            app.handle(sit_down(1)).await,
            Ok(Answer::Accepted(_))
        ));
        app.quiet().await;
        assert_eq!(*published.0.lock().unwrap(), [player()]);
        assert_eq!(metrics.depths("player"), [0]);
        assert_eq!(
            kernel(&app).sync_deadline(),
            Some(SignedDuration::from_secs(7))
        );
        assert_eq!(kernel(&app).window_capped_at(), 3, "the window cap");
        app.shutdown(std::time::Duration::ZERO).await;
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
            let host = Host::launcher(
                config.clone(),
                SOCKETS,
                crate::disk::given(),
                crate::TokioTime::new(),
            )
            .output(Arc::new(Silent))
            .start()
            .await
            .unwrap();
            Configured::of(&config, &Languages::builtin(), host, nothing)
                .await
                .unwrap()
                .stores(Arc::new(MemoryStore::new()), crate::TokioTime::new())
                .spawn_on(crate::counted::current())
                .business_may_block(may_block)
                .start()
                .await
                .expect("the app starts")
        });
        let app = Arc::new(app);
        let handling = app.clone();
        let answered = runtime
            .block_on(runtime.spawn(async move { handling.handle(sit_down(1)).await }))
            .unwrap();
        assert!(matches!(answered, Ok(Answer::Accepted(_))), "{answered:?}");
        let threads = threads_named(name);
        let app = Arc::into_inner(app).expect("the app is ours again");
        runtime.block_on(app.shutdown(std::time::Duration::ZERO));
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
        let host = Host::start(
            config.clone(),
            SOCKETS,
            crate::disk::given(),
            crate::TokioTime::new(),
        )
        .await
        .unwrap();
        let child_gone_first = Arc::new(AtomicBool::new(false));
        let (gone, eof) = (child_gone_first.clone(), mark.to_path_buf());
        let stores = crate::stores::tests::Opening::on_close(move || {
            gone.store(crate::disk::exists(&eof), Ordering::SeqCst);
        });
        let app = Configured::of(&config, &Languages::builtin(), host, nothing)
            .await
            .unwrap()
            .stores(stores.clone(), crate::TokioTime::new())
            .spawn_on(crate::counted::current())
            .start()
            .await
            .expect("the app starts");
        let shutdown = app.shutdown(std::time::Duration::ZERO).await;
        assert_eq!(
            shutdown.children,
            [("PlayerAggregate".to_string(), ChildExit::Exited(Some(0)))]
        );
        assert_eq!(shutdown.stores, Ok(()));
        assert_eq!(stores.closes(), 1, "the store was closed");
        assert!(
            child_gone_first.load(Ordering::SeqCst),
            "the child had exited before the store closed"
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
        BoxFuture, Head, ListStreams, LockHeld, PositionKey, PositionStore, Processed, Slice,
        SnapshotStore, Standing, Uuid, Write, WriteLockHook, Written,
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

    impl angzarr_ports::DeadLetterStore for Locked {
        async fn letters(
            &self,
            handler: Option<&str>,
            stream: Option<StreamRef<'_>>,
            after: Option<angzarr_ports::LetterId>,
            limit: usize,
        ) -> Result<Vec<angzarr_ports::Letter>, StoreError> {
            self.store.letters(handler, stream, after, limit).await
        }

        async fn letters_given_again(
            &self,
            handler: Option<&str>,
            stream: Option<StreamRef<'_>>,
            after: Option<angzarr_ports::LetterId>,
            limit: usize,
        ) -> Result<Vec<angzarr_ports::Letter>, StoreError> {
            let given = (self.store).letters_given_again(handler, stream, after, limit);
            given.await
        }

        async fn give_again(
            &self,
            id: angzarr_ports::LetterId,
            at: angzarr_ports::Timestamp,
        ) -> Result<bool, StoreError> {
            self.store.give_again(id, at).await
        }

        async fn discard(
            &self,
            id: angzarr_ports::LetterId,
            forgets: bool,
        ) -> Result<bool, StoreError> {
            self.store.discard(id, forgets).await
        }
    }

    impl angzarr_ports::Delete for Locked {
        async fn delete(
            &self,
            stream: StreamRef<'_>,
            expected: u64,
            meta: &angzarr_proto::v1::EventMeta,
            hearers: &[angzarr_embedded::angzarr_ports::Hearer<'_>],
        ) -> Result<u64, StoreError> {
            self.store.delete(stream, expected, meta, hearers).await
        }
    }

    impl angzarr_ports::buffer::Buffer for Locked {
        async fn take_in(
            &self,
            taking: angzarr_ports::buffer::TakeIn<'_>,
            ids: angzarr_ports::buffer::Ids,
        ) -> Result<angzarr_ports::buffer::TakenIn, StoreError> {
            self.store.take_in(taking, ids).await
        }

        async fn feed_place(&self, line: StreamRef<'_>) -> Result<Option<Vec<u8>>, StoreError> {
            self.store.feed_place(line).await
        }

        async fn buffered_facts(
            &self,
            line: StreamRef<'_>,
            from: u64,
            to: Option<u64>,
        ) -> Result<angzarr_ports::buffer::LineFacts, StoreError> {
            self.store.buffered_facts(line, from, to).await
        }

        async fn open_lines(
            &self,
            ingester: &str,
            after: Option<StreamRef<'_>>,
            limit: usize,
        ) -> Result<Vec<(Cover, u64)>, StoreError> {
            self.store.open_lines(ingester, after, limit).await
        }

        async fn buffer_backlog(
            &self,
            ingesters: &[&str],
        ) -> Result<Vec<angzarr_ports::Backlog>, StoreError> {
            self.store.buffer_backlog(ingesters).await
        }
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

        fn lock_wait(&self) -> Option<SignedDuration> {
            Some(SignedDuration::from_secs(1))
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

        async fn probe(&self) -> Result<(), StoreError> {
            self.store.probe().await
        }

        async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
            self.store.covers(aggregate).await
        }

        async fn open_streams(
            &self,
            hearer: &str,
            after: Option<StreamRef<'_>>,
            limit: usize,
        ) -> Result<Vec<(Cover, u64)>, StoreError> {
            self.store.open_streams(hearer, after, limit).await
        }

        async fn waiting(
            &self,
            stream: StreamRef<'_>,
            hearer: &str,
            from: u64,
            limit: usize,
        ) -> Result<Vec<u64>, StoreError> {
            self.store.waiting(stream, hearer, from, limit).await
        }

        async fn backlog(
            &self,
            hearers: &[&str],
        ) -> Result<Vec<angzarr_embedded::angzarr_ports::Backlog>, StoreError> {
            self.store.backlog(hearers).await
        }
    }

    impl SnapshotStore for Locked {
        async fn read_snapshot(
            &self,
            stream: StreamRef<'_>,
        ) -> Result<Option<Snapshot>, StoreError> {
            self.store.read_snapshot(stream).await
        }
    }

    impl angzarr_ports::Store for Locked {
        fn runtime_store(&self) -> &impl angzarr_ports::RuntimeStore {
            self.store.runtime_store()
        }
    }

    impl PositionStore for Locked {
        async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
            self.store.position(key).await
        }

        async fn start(
            &self,
            start: angzarr_ports::Start<'_>,
        ) -> Result<angzarr_ports::Begun, StoreError> {
            self.store.start(start).await
        }

        async fn note_compensation(
            &self,
            key: PositionKey<'_>,
            position: u64,
        ) -> Result<(), StoreError> {
            self.store.note_compensation(key, position).await
        }

        async fn standing(&self, key: PositionKey<'_>) -> Result<Standing, StoreError> {
            self.store.standing(key).await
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

    impl angzarr_embedded::CommitNotify for Locked {
        fn next_commit(&self) -> angzarr_embedded::angzarr_ports::CommitWait {
            self.store.next_commit()
        }

        fn follow(&self) -> angzarr_embedded::angzarr_ports::Follower {
            self.store.follow()
        }
    }

    /// The host's timer, each wait recorded and held until the test lets
    /// it go.
    #[derive(Clone, Default)]
    struct Held {
        waits: Arc<Mutex<Vec<Duration>>>,
        go: Arc<tokio::sync::Notify>,
    }

    impl angzarr_embedded::Time for Held {
        fn sleep(&self, backoff: Duration) -> BoxFuture<'_, ()> {
            self.waits.lock().unwrap().push(backoff);
            Box::pin(self.go.notified())
        }

        fn now(&self) -> angzarr_embedded::Timestamp {
            angzarr_embedded::Timestamp::UNIX_EPOCH
        }

        fn steady(&self) -> Duration {
            Duration::ZERO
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
            App::builder(Arc::new(store.clone()), registry, held.clone())
                // The waits counted are the store's alone.
                .logic_without_limit()
                .spawn_on(crate::counted::current())
                .wedged_write_factor(4)
                .start()
                .await
                .expect("the app starts"),
        );
        let handling = {
            let app = Arc::clone(&app);
            tokio::spawn(async move { app.handle(book("left", 1, 1, "/test.meet.v1.Meet")).await })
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
    /// is open when the App starts.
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

    /// The owner's ruling (decision 14.164): every store has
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
            App::builder(LockedTenants::default(), registry, held.clone())
                // The waits counted are the store's alone.
                .logic_without_limit()
                .spawn_on(crate::counted::current())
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
                app.handle_in(&b, book("left", 1, 1, "/test.meet.v1.Meet"))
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

    /// C-1188, decision 14.200 (`health.md` §4): a command whose write the
    /// store's medium refuses is answered as it failed, and the App keeps
    /// nothing of it. The runtime reports UNWRITABLE and tests the medium
    /// on the host's time; once a test write lands UNWRITABLE clears and
    /// readiness serves again, with no call made, and the caller's resend
    /// is accepted as the first of its command: a write made again by the
    /// App as well would answer it a duplicate.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_write_is_not_kept_and_a_probe_clears_unwritable_for_the_resend() {
        use angzarr_embedded::angzarr_ports::faulty::FaultyStore;
        use angzarr_embedded::angzarr_ports::Cause;
        use angzarr_embedded::v1::DeliveryOutcome;
        let store = Arc::new(FaultyStore::new(MemoryStore::new()));
        let held = Held::default();
        let mut registry = Registry::new();
        parts_meeting(&mut registry);
        let app = App::builder(Arc::clone(&store), registry, held.clone())
            // The waits counted are the store's alone.
            .logic_without_limit()
            .spawn_on(crate::counted::current())
            .on_retryable(angzarr_embedded::OnRetryable {
                max_retries: 0,
                ..angzarr_embedded::OnRetryable::default()
            })
            .start()
            .await
            .expect("the app starts");
        store.refuse_writes(Some(StoreError::unwritable(Cause::new("x-disk-full", []))));
        let command = || book("left", 1, 1, "/test.meet.v1.Meet");
        app.handle(command())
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
        store.refuse_writes(None);
        held.go.notify_one();
        until(|| !conditions.holds(RuntimeCondition::Unwritable)).await;
        assert!(conditions.statuses().readiness);
        assert_eq!(store.probes(), 1);
        let resent = app.handle(command()).await.expect("the resend is answered");
        match resent {
            angzarr_embedded::Answer::Accepted(handled) => {
                assert_eq!(handled.delivery(), DeliveryOutcome::Applied);
            }
            refused => panic!("{refused:?}"),
        }
        app.shutdown(std::time::Duration::ZERO).await;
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
