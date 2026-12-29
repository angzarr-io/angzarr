//! Each choice that the crate makes for an application, and what replaces it.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use angzarr_app::{in_memory, on_file};
use angzarr_embedded::testing::ManualTime;
use angzarr_embedded::{BoxFuture, Spawn, Time as _};
use angzarr_embedded_host::{AppBuilder, TokioSpawn};
use angzarr_store_sqlite::SqliteStore;
use angzarr_store_sqlite::connect::{Migrate, Settings};
use test_dir::TestDir;

use crate::{alice, components, deposit, started};

const MINUTE: Duration = Duration::from_secs(60);

/// Why (ruling 630): nobody has to say how long a call may take, and none waits for ever;
/// who says it says it once. The one time measures both limits, and stamps what is
/// recorded.
#[tokio::test]
async fn a_call_has_30_seconds_and_a_stop_10_unless_the_application_says_otherwise() {
    let time = Arc::new(ManualTime::default());
    let app = |time: &Arc<ManualTime>| {
        let app = in_memory().time(Arc::clone(time));
        // Its own limit is 30 seconds too, and would be asked for as well.
        app.settings(|app| app.logic_without_limit())
    };
    let usual = started(app(&time)).await;
    deposit(&usual, 1, 500).await.unwrap();
    assert!(time.asked().contains(&Duration::from_secs(30)));
    assert!(!time.asked().contains(&Duration::from_secs(10)));
    usual.stop().await.unwrap();
    assert!(time.asked().contains(&Duration::from_secs(10)));

    let time = Arc::new(ManualTime::default());
    let said = app(&time).calls_within(MINUTE).stop_within(2 * MINUTE);
    let said = started(said).await;
    deposit(&said, 1, 500).await.unwrap();
    assert!(time.asked().contains(&MINUTE));
    assert!(!time.asked().contains(&Duration::from_secs(30)));
    let events = said.read_stream(&alice()).await.unwrap();
    assert_eq!(events[0].recorded_at(), time.now());
    said.stop().await.unwrap();
    assert!(time.asked().contains(&(2 * MINUTE)));
    assert!(!time.asked().contains(&Duration::from_secs(10)));
}

/// The runtime's own tasks, counted.
struct Counted(TokioSpawn, AtomicUsize);

impl Spawn for Counted {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.spawn(task);
    }
}

/// Why: a host with an executor of its own must see every task of the application's on
/// it; one that went elsewhere would outlive its shutdown.
#[tokio::test]
async fn an_applications_tasks_run_where_its_host_says() {
    let spawn = Arc::new(Counted(TokioSpawn::current(), AtomicUsize::new(0)));
    let app = started(in_memory().spawn_on(spawn.clone())).await;
    assert!(spawn.1.load(Ordering::SeqCst) > 0);
    app.stop().await.unwrap();
}

/// Why: what the crate has no word for is still one call away, and two such calls are
/// both heard: the second must not undo the first.
#[tokio::test]
async fn every_other_setting_is_the_apps_own() {
    let heard = Arc::new(AtomicUsize::new(0));
    let (first, second) = (Arc::clone(&heard), Arc::clone(&heard));
    let app = in_memory()
        .settings(move |app| {
            first.fetch_add(1, Ordering::SeqCst);
            app.logic_without_limit()
        })
        .settings(move |app| {
            second.fetch_add(1, Ordering::SeqCst);
            app.max_hops(0)
        });
    let refused = app.with(components()).start().await;
    let refused = refused.err().expect("a limit of zero").to_string();
    assert!(refused.contains("max_hops"), "{refused}");
    assert_eq!(heard.load(Ordering::SeqCst), 2);
}

/// Why: a count is said as a plain number, and zero of it would let nothing through: it
/// is refused at the start, in a sentence that names the setting. Said again, the last
/// number is what counts.
#[tokio::test]
async fn a_count_of_zero_is_refused_by_the_name_of_its_setting() {
    type Set = fn(AppBuilder<Arc<SqliteStore>>, u8) -> AppBuilder<Arc<SqliteStore>>;
    let settings: [(&str, Set); 3] = [
        ("calls_at_once", |app, n| app.calls_at_once(n.into())),
        ("max_hops", |app, n| app.max_hops(n.into())),
        ("suspend_after", |app, n| app.suspend_after(n.into())),
    ];
    for (name, set) in settings {
        let refused = in_memory().settings(move |app| set(app, 0)).start().await;
        let told = format!("{:?}", refused.err().expect("a limit of zero"));
        let sentence = format!("the limit {name} is zero, which would let nothing through");
        assert!(told.contains(&sentence), "{told}");
        let app = in_memory().settings(move |app| set(set(app, 0), 20));
        started(app).await.stop().await.unwrap();
    }
}

/// Why: a host that migrates its file itself must be able to say so; the settings of the
/// store are its, whole.
#[tokio::test]
async fn the_store_is_opened_as_its_settings_say() {
    let folder = TestDir::new("angzarr-app-store");
    let settings = Settings {
        migrate: Migrate::Refuse,
        ..Settings::default()
    };
    let app = on_file(folder.join("angzarr.yaml")).store(settings);
    let refused = app.with(components()).start().await;
    let refused = refused
        .err()
        .expect("a new file has every migration pending");
    assert!(
        refused.to_string().contains("STORE_UPDATE_NEEDED"),
        "{refused}"
    );
}
