//! An application that keeps each of its aggregates in a store of its own, when one
//! of them cannot be written (C-1187): an [`App`] over two SQLite files, its stores
//! named by the aggregate whose they are.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::testing::FaultyStore;
use angzarr_embedded::v1::{Cover, RuntimeCondition};
use angzarr_embedded::StoreError;
use angzarr_embedded_host::{App, Stores, TokioSpawn, TokioTime};
use angzarr_store_sqlite::SqliteStore;
use test_dir::TestDir;
use tokio::runtime::Runtime;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::health::trouble;
use crate::tests::hosted;
use crate::tests::store_alerts::alerts;
use crate::tests::world::Coordinator;

type Store = FaultyStore<SqliteStore>;

/// The store of each aggregate, by the aggregate's name.
#[derive(Clone)]
struct Each(Vec<(String, Arc<Store>)>);

impl Each {
    fn of(&self, aggregate: &str) -> Arc<Store> {
        let mut stores = self.0.iter();
        let (_, store) = stores.find(|(of, _)| of == aggregate).expect("its store");
        Arc::clone(store)
    }
}

impl Stores for Each {
    type Key = String;
    type Store = Arc<Store>;

    async fn store(&self, key: &String) -> Result<Arc<Store>, StoreError> {
        Ok(self.of(key))
    }

    fn named(&self, key: &String) -> String {
        key.clone()
    }

    fn at_start(&self) -> Vec<String> {
        self.0.iter().map(|(of, _)| of.clone()).collect()
    }
}

/// The application, what it runs on, and its files.
pub(crate) struct StoreEach {
    app: App<Each>,
    stores: Each,
    runtime: Runtime,
    _dir: TestDir,
}

impl StoreEach {
    /// Of `aggregates`, started.
    fn started(w: &mut Coordinator, aggregates: &[&str]) -> StoreEach {
        for aggregate in aggregates {
            w.business(aggregate);
        }
        // Made before the start, which it knows every message from.
        let sent = aggregates.iter().map(|of| (*of, "RecordNoted"));
        sent.for_each(|(of, command)| w.business(of).sent(command));
        let registry = w.registry();
        let runtime = hosted::runtime(2, Some(&w.listener()));
        let dir = TestDir::new("angzarr-conformance-store-each");
        let stores = aggregates.iter().map(|aggregate| {
            let file = dir.path().join(format!("{aggregate}.db"));
            let opened = runtime.block_on(hosted::outside_on(&file));
            (aggregate.to_string(), Arc::new(FaultyStore::new(opened)))
        });
        let stores = Each(stores.collect());
        let builder = App::builder(stores.clone(), registry, TokioTime::new());
        let spawn = Arc::new(TokioSpawn::new(runtime.handle().clone()));
        let app = runtime.block_on(builder.spawn_on(spawn).start());
        StoreEach {
            app: app.expect("the App starts"),
            stores,
            runtime,
            _dir: dir,
        }
    }

    /// How many events of `stream` a client is given.
    fn read(&self, stream: &Cover) -> usize {
        let read = self.app.events_in(&stream.aggregate, stream);
        self.runtime.block_on(read).expect("it is read").len()
    }
}

/// The scenario's application.
fn app(w: &Coordinator) -> &StoreEach {
    w.apps.store_each.as_ref().expect("it has started")
}

/// A command that records an event on `stream`, sent by a client, and its answer
/// kept.
fn records(w: &mut Coordinator, stream: &Cover) {
    let command = w.command(stream, "RecordNoted");
    let logged = w.logged.clone();
    let StoreEach { app, runtime, .. } = app(w);
    let call = app.handle_in(&stream.aggregate, command.clone());
    let answer = runtime.block_on(logged.during(call));
    w.handled.push((command.into(), answer));
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a started application that keeps "(\w+)" in one store and "(\w+)" in another, each SQLite$"#,
        |w, c| {
            let started = StoreEach::started(w, &[c.text(0), c.text(1)]);
            w.apps.store_each = Some(started);
            // An event there is to read.
            let order = w.cover("order", "order-1");
            records(w, &order);
            assert_eq!(w.answer().delivery(), Some("APPLIED"));
            done()
        },
    ),
    given(r#"^the disk of the store of "(\w+)" is full$"#, |w, c| {
        let store = app(w).stores.of(c.text(0));
        store.refuse_writes(Some(trouble("is full")));
        done()
    }),
    when(
        r#"^a client sends a command that records an event on order "([\w-]+)"$"#,
        |w, c| {
            let order = w.cover("order", c.text(0));
            records(w, &order);
            done()
        },
    ),
    then(
        r"^it is answered UNAVAILABLE with reason (\w+), and nothing is recorded$",
        |w, c| {
            let answer = w.answer();
            assert_eq!(answer.reason(), Some(c.text(0)));
            let unavailable = angzarr_embedded::angzarr_router::error::Code::Unavailable;
            assert_eq!(answer.status(), Some(unavailable));
            assert_eq!(app(w).read(&w.cover("order", "order-1")), 1, "as before");
            done()
        },
    ),
    then(
        r"^an alert is raised, and the application reports that store as unwritable$",
        |w, _| {
            let alerts = alerts(w);
            assert!(!alerts.is_empty(), "no alert is raised");
            assert!(alerts.iter().all(|alert| alert.store == "order"));
            let readiness = app(w).app.runtime_readiness();
            let reported = readiness.failures.iter();
            let reported: Vec<_> = reported
                .map(|failure| (failure.condition(), &*failure.store))
                .collect();
            assert_eq!(reported, [(RuntimeCondition::Unwritable, "order")]);
            done()
        },
    ),
    then(
        r#"^the application is ready and asks for no restart, and a command to payment "([\w-]+)" is accepted$"#,
        |w, c| {
            let statuses = app(w).app.runtime_conditions().statuses();
            assert!(statuses.readiness && statuses.liveness, "{statuses:?}");
            let payment = w.cover("payment", c.text(0));
            records(w, &payment);
            assert_eq!(w.answer().delivery(), Some("APPLIED"));
            done()
        },
    ),
    then(r#"^order "([\w-]+)" can still be read$"#, |w, c| {
        assert_eq!(app(w).read(&w.cover("order", c.text(0))), 1);
        let StoreEach { app, runtime, .. } = app(w);
        runtime.block_on(app.shutdown(Duration::ZERO));
        done()
    }),
];
