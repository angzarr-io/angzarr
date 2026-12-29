use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use angzarr_embedded::{BoxFuture, Registry};
use angzarr_embedded_host::config::{Language, stamped};
use angzarr_embedded_host::file_system::{Os, Perms, Rooted};
use angzarr_embedded_host::{TokioSpawn, TokioTime, os};
use test_dir::TestDir;

use super::*;

/// Where no child of these tests serves.
const SOCKETS: &str = "/tmp";

/// The operating system's filesystem.
fn disk() -> Arc<dyn Fs> {
    Arc::new(Os::new(os::host(), &std::env::current_dir().unwrap()).unwrap())
}

fn nothing(_: &mut Registry) -> Result<(), angzarr_embedded::Misconfigured> {
    Ok(())
}

/// `body` stamped at the current version, written as a config into `dir`.
fn written(dir: &TestDir, body: &str) -> PathBuf {
    let path = dir.join("angzarr.yaml");
    std::fs::write(&path, stamped(body)).unwrap();
    path
}

/// The application of the config at `path`, which has no component of its own.
async fn ran(path: &Path) -> Result<App, HostError> {
    let spawn = Arc::new(TokioSpawn::current());
    run(path, SOCKETS, disk(), spawn, TokioTime::new(), nothing).await
}

/// Why: the host is in control: every file an application touches is on the one
/// filesystem it is given, so a host, or a test, sees and replaces each. Here a re-rooted
/// one, whose paths are nowhere on the real disk: the config is read there, SQLite opens
/// the store where it places it, and the backup before a migration is made there, beside
/// the store. Guards a filesystem of the crate's own at any of them.
#[tokio::test]
async fn every_file_it_touches_is_on_the_filesystem_the_host_gives() {
    let rooted = Arc::new(Rooted::temp().unwrap());
    let given = || Arc::clone(&rooted) as Arc<dyn Fs>;
    let dir = Path::new("/angzarr-app");
    rooted.create_dir_all(dir, os::Mode::DIR).unwrap();
    let (config, store) = (dir.join("angzarr.yaml"), dir.join("app.db"));
    let body = stamped(&format!("store:\n  path: {}\n", store.display()));
    let whole = Perms::Exact(os::Mode::FILE);
    rooted
        .write_atomic(&config, body.as_bytes(), whole)
        .unwrap();

    let spawn = Arc::new(TokioSpawn::current());
    let app = run(&config, SOCKETS, given(), spawn, TokioTime::new(), nothing).await;
    let app = app.expect("it runs on the filesystem it is given");
    assert!(rooted.exists(&store).unwrap(), "its store there");
    app.stop().await.expect("closed");

    // The backup of an older store, named by the time that the application runs on.
    let (fs, time) = (given(), Arc::new(TokioTime::new()) as Arc<dyn Time>);
    let settings = store_settings(&store, Arc::clone(&fs), Arc::clone(&time));
    let backer = settings.backer.expect("a store is backed up");
    assert!(Arc::ptr_eq(&backer.fs, &fs), "the given one");
    assert!(Arc::ptr_eq(&backer.time, &time), "the given one");
    assert_eq!(settings.backups, Backup::Into(dir.to_path_buf()));
    assert!(!dir.exists(), "nothing on the real disk");
}

/// An application opens the database beside its config, not in the directory it was started
/// from (ruling 632): the working directory here is the crate's, and it is an operator's
/// or a service manager's to choose. And (decision 14.164) readiness names a wedged store,
/// so the store has the name of the file, which an operator can find.
#[tokio::test]
async fn a_relative_store_path_is_opened_in_the_configs_folder_and_is_the_stores_name() {
    let dir = TestDir::new("angzarr-app-run");
    let app = ran(&written(&dir, "store:\n  path: beside.db\n")).await;
    let app = app.expect("it runs");
    use angzarr_embedded_host::Stores as _;
    let name = app.stores().named(&());
    assert_eq!(name, dir.join("beside.db").display().to_string());
    assert!(dir.join("beside.db").exists());
    app.stop().await.expect("closed");
}

/// F18: the store is closed by the shutdown, not dropped: once it returns, the file is
/// whole on its own, its write-ahead log checkpointed and gone, for a host that goes on to
/// back it up.
///
/// Why: the application that this one hands out stands before the core's own `shutdown`,
/// which leaves whoever opened the store to close it. Reached instead, it would leave the
/// file open without a word.
#[tokio::test]
async fn a_shutdown_closes_the_store() {
    let dir = TestDir::new("angzarr-app-run");
    let app = ran(&written(&dir, "store:\n  path: app.db\n")).await;
    let app = app.expect("it runs");
    assert!(dir.join("app.db-wal").exists(), "the store writes ahead");
    let stopped = app.shutdown(Duration::ZERO).await;
    assert_eq!(stopped.stores, Ok(()));
    assert!(!dir.join("app.db-wal").exists(), "checkpointed");
}

/// A config in hand runs as the same config read from its file does.
#[tokio::test]
async fn a_config_in_hand_runs_as_its_file_does() {
    let dir = TestDir::new("angzarr-app-run");
    let path = written(&dir, "store:\n  path: app.db\n");
    ran(&path).await.expect("it runs").stop().await.unwrap();
    let store = dir.join("app.db");
    std::fs::remove_file(&store).expect("its store");

    let in_hand = config::read(&*disk(), &path).expect("sound");
    let spawn = Arc::new(TokioSpawn::current());
    let (languages, time) = (Languages::builtin(), TokioTime::new());
    let in_hand = run_with(in_hand, SOCKETS, languages, disk(), spawn, time, nothing).await;
    assert!(store.exists(), "the same");
    in_hand.expect("it runs").stop().await.unwrap();
}

/// A component in a language the application did not load is refused before anything
/// starts, with its key path and the languages loaded; the application that loads the
/// language goes on, here to a component that nobody registered (owner ruling: `language`
/// is a closed set, populated by the languages loaded).
#[tokio::test]
async fn a_language_not_loaded_is_refused_and_one_loaded_is_known() {
    let dir = TestDir::new("angzarr-app-run");
    let body = "component:\n  - name: table\n    kind: aggregate\n    language: rustacean\n\
                store:\n  in_memory: true\n";
    let path = written(&dir, body);
    let unknown = HostError::UnknownLanguage {
        component: "table".to_string(),
        language: "rustacean".to_string(),
        loaded: "python,rust".to_string(),
    };
    assert_eq!(ran(&path).await.err(), Some(unknown));
    let languages = Languages::builtin().with(Language::in_process("rustacean"));
    let (spawn, time) = (Arc::new(TokioSpawn::current()), TokioTime::new());
    let known = run_with_languages(&path, SOCKETS, languages, disk(), spawn, time, nothing);
    let known = known.await.err();
    assert!(
        matches!(known, Some(HostError::NotRegistered { .. })),
        "{known:?}"
    );
}

/// The runtime's own tasks, counted.
struct Counted(TokioSpawn, AtomicUsize);

impl Spawn for Counted {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.spawn(task);
    }
}

/// Why: the owner's ruling: `run` is the generated main's one call, and every task it runs
/// is the host's. The config's read, which blocks, is handed to the host's spawner,
/// counted, never to a blocking pool or a thread of angzarr's; so are the watch of its
/// store's write lock (the wedge bound, decision 14.164) and the tests of its store's
/// medium while it refuses writes (decision 14.200). An application without a component
/// runs nothing else off its caller.
#[tokio::test]
async fn every_task_is_handed_to_the_hosts_spawner() {
    let dir = TestDir::new("angzarr-app-run");
    let path = written(&dir, "store:\n  in_memory: true\n");
    let spawn = Arc::new(Counted(TokioSpawn::current(), AtomicUsize::new(0)));
    let given = Arc::clone(&spawn) as Arc<dyn Spawn>;
    let app = run(&path, SOCKETS, disk(), given, TokioTime::new(), nothing).await;
    let _app = app.expect("it runs");
    assert_eq!(
        spawn.1.load(Ordering::SeqCst),
        3,
        "the config's read, the wedge bound's watch, and the medium's tests"
    );
}

/// A store that cannot be opened fails the run, by the file's name.
#[tokio::test]
async fn a_store_that_cannot_open_fails_the_run() {
    let dir = TestDir::new("angzarr-app-run");
    let failed = ran(&written(&dir, "store:\n  path: no/such/dir/app.db\n")).await;
    let failed = failed.err();
    assert!(
        matches!(&failed, Some(HostError::Store { store, .. }) if store.ends_with("app.db")),
        "{failed:?}"
    );
}
