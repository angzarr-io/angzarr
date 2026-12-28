//! The shop, distributed: its four programs, a coordinator beside each with a database
//! of its own, and one broker.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use angzarr_component_serve::Component;
use angzarr_component_serve_app::domain::{AggregateRoot as _, OrderClient, OrderRoot, StockClient};
use angzarr_embedded::angzarr_ports::EventRead as _;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::GetComponentReadinessRequest;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::readiness_admin_service_client::ReadinessAdminServiceClient;
use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::v1::{Cover, ReadinessCondition, Uuid};
use angzarr_embedded::{Misconfigured, Registry, StreamRef, type_name};
use angzarr_embedded_host::{RemoteCoordinator, TokioTime};
use angzarr_store_postgres::sqlx::{self, Connection as _, PgConnection};
use angzarr_store_remote::RemoteStore;
use test_dir::TestDir;
use tonic::transport::Channel;

use crate::program::{COORDINATOR, Lines, Program, channel, free, health, until};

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

/// What the recipe tells the tests.
pub fn given(name: &str) -> String {
    let name = format!("ANGZARR_TEST_{name}");
    std::env::var(&name).unwrap_or_else(|_| panic!("{name}: run by `just test-coordinator`"))
}

/// The broker, which a test can stop and start where it was.
pub enum Broker {
    Nats {
        at: SocketAddr,
        store: TestDir,
        server: Option<Program>,
        /// The user and the password that it demands.
        login: Option<[&'static str; 2]>,
    },
    RabbitMq,
}

impl Broker {
    pub fn nats() -> Broker {
        Broker::nats_for(None)
    }

    /// NATS that lets nobody in but with the user and password of `login`.
    pub fn nats_for(login: Option<[&'static str; 2]>) -> Broker {
        let mut nats = Broker::Nats {
            at: free(),
            store: TestDir::new("coordinator-nats"),
            server: None,
            login,
        };
        nats.start();
        nats
    }

    /// Its address, with the login that it demands, if any.
    pub fn url(&self) -> String {
        match self {
            Broker::Nats {
                at,
                login: Some([user, password]),
                ..
            } => {
                let coded = [('%', "%25"), ('/', "%2F"), ('@', "%40")];
                let password = (coded.iter()).fold(password.to_string(), |password, (c, code)| {
                    password.replace(*c, code)
                });
                format!("nats://{user}:{password}@{at}")
            }
            Broker::Nats { at, .. } => format!("nats://{at}"),
            Broker::RabbitMq => {
                format!("amqp://guest:guest@127.0.0.1:{}", given("RABBITMQ_PORT"))
            }
        }
    }

    pub fn start(&mut self) {
        match self {
            Broker::RabbitMq => engine(&["start"]),
            Broker::Nats {
                at,
                store,
                server,
                login,
            } => {
                let mut command = Command::new(given("NATS_SERVER"));
                command.args(["-js", "-a", "127.0.0.1", "-p", &at.port().to_string()]);
                command.arg("-sd").arg(store.path());
                if let Some([user, password]) = login {
                    command.args(["--user", user, "--pass", password]);
                }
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
    /// None where a test stands in for it.
    process: Option<Program>,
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
    /// What the coordinators are told besides, from their next start on.
    pub settings: Vec<(&'static str, String)>,
    customers: Customers,
    stock: Channel,
}

/// Who orders.
#[derive(Clone)]
pub struct Customers(Channel);

fn id(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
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
            settings: Vec::new(),
            customers: Customers(channel(orders)),
            stock: channel(stock),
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
            .env("ANGZARR_MANAGEMENT_LISTEN", place.management.to_string());
        for aggregate in ["order", "stock"] {
            let own = aggregate.to_ascii_uppercase();
            let address = format!("http://{}", self.places[aggregate].ordinary);
            command.env(format!("ANGZARR_COORDINATOR_ADDRESS_{own}"), address);
        }
        command.envs(self.settings.clone());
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
            process: Some(process),
            coordinator,
        };
        self.pairs.insert(component, pair);
    }

    /// Both of `component`'s programs gone at once, as at a machine's end.
    pub fn kill(&mut self, component: &str) {
        self.pairs.remove(component).expect("it runs");
    }

    /// `component`'s pod told to stop, as Kubernetes does: its coordinator drained by
    /// its hook, then the business process ended, and the sidecar last.
    pub async fn stop(&mut self, component: &str) {
        assert!(
            self.drain(component).ended().await.success(),
            "{component} is drained"
        );
        let pair = self.pairs.remove(component).expect("it runs");
        if let Some(process) = pair.process {
            assert!(
                process.terminated().await.success(),
                "{component}'s process"
            );
        }
        assert!(pair.coordinator.terminated().await.success(), "{component}");
    }

    /// `drain`, asked of `component`'s coordinator.
    pub fn drain(&self, component: &str) -> Program {
        let mut drain = self.coordinator(component);
        let coordinator = self.pairs[component].coordinator.id().to_string();
        Program::started(drain.args(["drain", &coordinator]), &Lines::default())
    }

    /// `component`'s business process gone, and in its place, at its socket, what
    /// `register` registers, in this process.
    pub fn stand_in(
        &mut self,
        component: &str,
        register: impl FnOnce(&mut Registry) -> Result<(), Misconfigured>,
    ) {
        self.pairs.get_mut(component).expect("it runs").process = None;
        let served = Component::registered(register).expect("one component");
        let served = served.serve(Some(self.socket(component).into()), std::future::pending());
        tokio::spawn(async move { served.await.expect("served") });
    }

    /// How `component`'s coordinator ends by itself.
    pub async fn ended(&mut self, component: &str) -> std::process::ExitStatus {
        let pair = self.pairs.get_mut(component).expect("it runs");
        pair.coordinator.ended().await
    }

    /// `component`'s coordinator alone started anew, on the settings of now, what it
    /// says going to `lines`.
    pub async fn restart_coordinator(&mut self, component: &str, lines: &Lines) {
        let mut pair = self.pairs.remove(component).expect("it runs");
        if pair.coordinator.runs() {
            assert!(pair.coordinator.terminated().await.success(), "{component}");
        }
        pair.coordinator = Program::started(&mut self.coordinator(component), lines);
        let (component, _) = COMPONENTS
            .iter()
            .find(|(name, _)| *name == component)
            .expect("one");
        self.pairs.insert(component, pair);
        self.works(component).await;
    }

    /// Where `component`'s coordinator answers for its health.
    pub fn management(&self, component: &str) -> SocketAddr {
        self.places[component].management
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

    /// The stock receives `quantity` of `item`.
    pub async fn receives(&self, item: &str, quantity: u32) {
        let received = until("stock is received", async || {
            let stock = StockClient::new(sent_over("stock", &self.stock));
            let call = stock.receive_stock().item(item).quantity(quantity);
            call.send(id(255), ANSWERED).await.ok()
        });
        received.await;
    }

    pub fn customers(&self) -> Customers {
        self.customers.clone()
    }

    pub async fn orders(&self, n: u8, item: &str, quantity: u32) {
        self.customers.orders(n, item, quantity).await;
    }

    /// The names of order `n`'s events; none while its coordinator is away.
    pub async fn events(&self, n: u8) -> Option<Vec<String>> {
        let cover = Cover {
            aggregate: "order".to_string(),
            root: Some(id(n)),
            edition: None,
        };
        let stream = StreamRef::try_from(&cover).expect("a stream");
        let store = RemoteStore::new(self.customers.0.clone());
        let read = store.read(stream, 0, None).await.ok()?;
        let events = read.pages.iter().filter_map(page_event);
        Some(
            events
                .map(|event| type_name(&event.type_url).to_string())
                .collect(),
        )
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

impl Customers {
    /// Order `n`, of `quantity` of `item`, sent under one id until it is accepted.
    pub async fn orders(&self, n: u8, item: &str, quantity: u32) {
        let accepted = until("an order is accepted", async || {
            let orders = OrderClient::new(sent_over("order", &self.0));
            let call = orders.place_order(OrderRoot::of(id(n)));
            let sent = call.item(item).quantity(quantity).send(id(n), ANSWERED);
            sent.await.ok()
        });
        accepted.await;
    }
}

/// How long one try of a call is waited for.
const ANSWERED: Duration = Duration::from_secs(5);

fn sent_over(aggregate: &str, channel: &Channel) -> RemoteCoordinator<Channel> {
    let client = CommandHandlerCoordinatorServiceClient::new(channel.clone());
    RemoteCoordinator::new(aggregate, client, Arc::new(TokioTime::new()))
}

/// Whether the coordinator at `at` has its broker's feed for `component`.
async fn fed(at: SocketAddr, component: &str) -> Option<()> {
    let request = GetComponentReadinessRequest {
        component: component.to_string(),
    };
    let mut admin = ReadinessAdminServiceClient::new(channel(at));
    let stands = admin.get_component_readiness(request).await.ok()?;
    let away = i32::from(ReadinessCondition::Disconnected);
    (!stands.into_inner().conditions.contains(&away)).then_some(())
}
