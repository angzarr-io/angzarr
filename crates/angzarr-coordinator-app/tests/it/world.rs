//! The shop, distributed: its four programs, a coordinator beside each with a database
//! of its own, and one broker.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use angzarr_store_postgres::sqlx::{self, Connection as _, PgConnection};
use test_dir::TestDir;

use crate::callers::{Callers, fed, given};
use crate::program::{COORDINATOR, Lines, Program, free, health, until};

/// The shop's components: each its name, and its program's.
const COMPONENTS: [(&str, &str); 4] = [
    ("order", "agg-order"),
    ("stock", "agg-stock"),
    ("policy-order-stock", "policy-order-stock"),
    (
        "projector-stock-reservations",
        "projector-stock-reservations",
    ),
];

/// The broker, which a test can stop and start where it was.
pub enum Broker {
    Nats {
        at: SocketAddr,
        store: TestDir,
        server: Option<Program>,
    },
    RabbitMq,
}

impl Broker {
    pub fn nats() -> Broker {
        let mut nats = Broker::Nats {
            at: free(),
            store: TestDir::new("coordinator-nats"),
            server: None,
        };
        nats.start();
        nats
    }

    fn url(&self) -> String {
        match self {
            Broker::Nats { at, .. } => format!("nats://{at}"),
            Broker::RabbitMq => {
                format!("amqp://guest:guest@127.0.0.1:{}", given("RABBITMQ_PORT"))
            }
        }
    }

    pub fn start(&mut self) {
        match self {
            Broker::RabbitMq => engine(&["start"]),
            Broker::Nats { at, store, server } => {
                let mut command = Command::new(given("NATS_SERVER"));
                command.args(["-js", "-a", "127.0.0.1", "-p", &at.port().to_string()]);
                command.arg("-sd").arg(store.path());
                *server = Some(Program::started(&mut command, &Lines::default()));
            }
        }
    }

    /// Gone at once, as at a crash.
    pub fn kill(&mut self) {
        match self {
            Broker::RabbitMq => engine(&["kill", "--signal", "KILL"]),
            Broker::Nats { server, .. } => *server = None,
        }
    }
}

/// The address of a database made here, empty.
pub async fn database(name: &str) -> String {
    let port = given("POSTGRES_PORT");
    let server = format!("postgres://postgres:postgres@127.0.0.1:{port}");
    let mut admin = PgConnection::connect(&format!("{server}/postgres")).await;
    let admin = admin.as_mut().expect("Postgres answers");
    let create = sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}"));
    sqlx::query(create).execute(admin).await.expect("made");
    format!("{server}/{name}")
}

/// The container engine asked for `what` of RabbitMQ's container.
fn engine(what: &[&str]) {
    let asked = Command::new(given("RABBITMQ_ENGINE"))
        .args(what)
        .arg(given("RABBITMQ_CONTAINER"))
        .status();
    assert!(asked.expect("the engine runs").success(), "{what:?}");
}

/// A component's program and the coordinator beside it, as a pod has them.
struct Pair {
    process: Program,
    coordinator: Program,
}

/// Where a component's two ports are, and its database.
struct Place {
    ordinary: SocketAddr,
    management: SocketAddr,
    database: String,
}

pub struct World {
    dir: TestDir,
    pub broker: Broker,
    places: BTreeMap<&'static str, Place>,
    pairs: BTreeMap<&'static str, Pair>,
    /// What the projector wrote, in all its runs.
    pub written: Lines,
    /// Who orders, and brings stock.
    pub callers: Callers,
}

impl World {
    /// The shop over `broker`, open: each coordinator ready, each handler fed.
    pub async fn open(name: &str, broker: Broker) -> World {
        let mut places = BTreeMap::new();
        for (component, _) in COMPONENTS {
            let place = Place {
                ordinary: free(),
                management: free(),
                database: database(&format!("{name}_{}", component.replace('-', "_"))).await,
            };
            places.insert(component, place);
        }
        let (orders, stock) = (places["order"].ordinary, places["stock"].ordinary);
        let mut world = World {
            dir: TestDir::new("coordinator-shop"),
            broker,
            places,
            pairs: BTreeMap::new(),
            written: Lines::default(),
            callers: Callers::at(orders, stock),
        };
        for (component, _) in COMPONENTS {
            let mut migrate = world.coordinator(component);
            let mut migrate = Program::started(migrate.arg("migrate"), &Lines::default());
            assert!(migrate.ended().await.success(), "{component} is migrated");
            world.start(component);
        }
        for (component, _) in COMPONENTS {
            world.works(component).await;
        }
        world
    }

    /// The program of `component`'s coordinator, told where all is.
    fn coordinator(&self, component: &str) -> Command {
        let place = &self.places[component];
        let mut command = Command::new(COORDINATOR);
        command
            .env("ANGZARR_SOCKET", self.socket(component))
            .env("ANGZARR_STORE_URL", &place.database)
            .env("ANGZARR_EVENT_BUS_URL", self.broker.url())
            .env("ANGZARR_EVENT_BUS_NAME", "shop")
            .env("ANGZARR_LISTEN", place.ordinary.to_string())
            .env("ANGZARR_MANAGEMENT_LISTEN", place.management.to_string())
            // Nobody waits here: a port that is anyone's.
            .env("ANGZARR_DRAINED_LISTEN", "127.0.0.1:0");
        for aggregate in ["order", "stock"] {
            let own = aggregate.to_ascii_uppercase();
            let address = format!("http://{}", self.places[aggregate].ordinary);
            command.env(format!("ANGZARR_COORDINATOR_ADDRESS_{own}"), address);
        }
        command
    }

    /// The socket between `component`'s two programs.
    fn socket(&self, component: &str) -> PathBuf {
        self.dir.path().join(component).join("c.sock")
    }

    /// `component`'s pod started: its coordinator first, as a sidecar is.
    pub fn start(&mut self, component: &'static str) {
        let coordinator = Program::started(&mut self.coordinator(component), &Lines::default());
        let (_, program) = (COMPONENTS.iter().find(|(name, _)| *name == component)).expect("one");
        let mut command = Command::new(PathBuf::from(given("PROGRAMS")).join(program));
        command.env("ANGZARR_SOCKET", self.socket(component));
        let written = match component {
            "projector-stock-reservations" => self.written.clone(),
            _ => Lines::default(),
        };
        let process = Program::started(&mut command, &written);
        let pair = Pair {
            process,
            coordinator,
        };
        self.pairs.insert(component, pair);
    }

    /// Both of `component`'s programs gone at once, as at a machine's end.
    pub fn kill(&mut self, component: &str) {
        self.pairs.remove(component).expect("it runs");
    }

    /// `component`'s coordinator told by its hook that its pod is to end.
    pub fn draining(&self, component: &str) -> Program {
        let mut drain = self.coordinator(component);
        drain.args(["drain", &self.pairs[component].coordinator.id().to_string()]);
        Program::started(&mut drain, &Lines::default())
    }

    /// `component`'s pod told to stop, as Kubernetes does: its coordinator drained by
    /// its hook, then the business process ended, and the sidecar last.
    pub async fn stop(&mut self, component: &str) {
        let drained = self.draining(component).ended().await;
        assert!(drained.success(), "{component} is drained");
        let pair = self.pairs.remove(component).expect("it runs");
        assert!(
            pair.process.terminated().await.success(),
            "{component}'s process"
        );
        assert!(pair.coordinator.terminated().await.success(), "{component}");
    }

    /// Waits until `component`'s coordinator is ready, and its handler, if it is one,
    /// is fed.
    pub async fn works(&self, component: &str) {
        let at = self.places[component].management;
        let ready = async || health(at, "angzarr-readiness").await.filter(|ready| *ready);
        until(&format!("{component} is ready"), ready).await;
        if self
            .places
            .keys()
            .any(|name| *name == component && !["order", "stock"].contains(name))
        {
            until(&format!("{component} is fed"), async || {
                fed(at, component).await
            })
            .await;
        }
    }

    /// The projector's lines of `item`, each its quantity, in order of quantity, once
    /// there are `count`; and nothing more comes.
    pub async fn reserved(&self, item: &str, count: usize) -> Vec<u32> {
        let read = || -> Vec<u32> {
            let of = format!(" of {item}");
            let lines = self.written.all();
            let quantities = lines.iter().filter_map(|line| {
                line.strip_prefix("reserved ")?
                    .strip_suffix(&of)?
                    .parse()
                    .ok()
            });
            quantities.collect()
        };
        let what = format!("{count} reservations of {item}");
        until(&what, async || (read().len() >= count).then_some(())).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let mut read = read();
        read.sort_unstable();
        read
    }

    /// Everything stopped, in order.
    pub async fn close(mut self) {
        for (component, _) in COMPONENTS {
            self.stop(component).await;
        }
    }
}
