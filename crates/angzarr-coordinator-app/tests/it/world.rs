//! The shop, distributed: its programs, a coordinator beside each with a database of its
//! own, and one broker; and further pods, a second copy of one among them.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use angzarr_component_serve::Component;
use angzarr_embedded::Register;
use angzarr_store_postgres::sqlx::{self, Connection as _, PgConnection};
use test_dir::TestDir;

use crate::COORDINATOR;
use crate::callers::{Callers, fed, given};
use crate::ports::free;
use crate::program::{Lines, Program, health, until};

/// The components of every test's shop: each its name, and its program's.
const COMPONENTS: [(&str, &str); 4] = [
    ("order", "agg-order"),
    ("stock", "agg-stock"),
    ("policy-order-stock", "policy-order-stock"),
    (
        "projector-stock-reservations",
        "projector-stock-reservations",
    ),
];

/// The ingester, which no test's shop has from the start.
pub const PAYMENTS: &str = "ingester-bank-payments";

/// Whether the coordinators here can run `component`: the policy declares deletes, which
/// the ordinary program makes none of (ruling 762).
fn runs(component: &str) -> bool {
    cfg!(feature = "delete") || component != "policy-order-stock"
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

/// The address of the database at `at` by the PgBouncer that lends so (`way`).
pub fn through(way: &str, at: &str) -> String {
    let (direct, pooled) = (
        given("POSTGRES_PORT"),
        given(&format!("PGBOUNCER_{way}_PORT")),
    );
    at.replace(&format!(":{direct}/"), &format!(":{pooled}/"))
}

/// The program `name` of the shop.
pub fn program(name: &str) -> Command {
    Command::new(PathBuf::from(given("PROGRAMS")).join(name))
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

/// Where a pod's ports are, and its database; the component that it is of, with its
/// program, and what that is told besides.
struct Place {
    component: &'static str,
    program: &'static str,
    told: Vec<(&'static str, String)>,
    ordinary: SocketAddr,
    management: SocketAddr,
    drained: SocketAddr,
    database: String,
    /// The component's, in a database of all of them.
    schema: Option<String>,
}

pub struct World {
    dir: TestDir,
    /// The application's, on its broker too: another for each test.
    name: String,
    pub broker: Broker,
    places: BTreeMap<&'static str, Place>,
    pairs: BTreeMap<&'static str, Pair>,
    /// What the projector wrote, in all its runs.
    pub written: Lines,
    /// What both programs of the ingester's pods wrote, in all their runs.
    pub ingester: Lines,
    /// What the coordinators are told besides, from their next start on.
    pub settings: Vec<(&'static str, String)>,
    /// Who orders, and brings stock.
    pub callers: Callers,
}

impl World {
    /// The shop over `broker`, open: each coordinator ready that can be, each handler fed.
    pub async fn open(name: &str, broker: Broker) -> World {
        World::open_in(name, broker, None).await
    }

    /// The same, each component in a schema of its own in the one database at `shared`.
    pub async fn open_in(name: &str, broker: Broker, shared: Option<String>) -> World {
        let mut places = BTreeMap::new();
        for (component, program) in COMPONENTS {
            let database = match &shared {
                Some(shared) => shared.clone(),
                None => database(&format!("{name}_{}", component.replace('-', "_"))).await,
            };
            let place = Place {
                component,
                program,
                told: Vec::new(),
                ordinary: free(),
                management: free(),
                drained: free(),
                database,
                schema: shared.as_ref().map(|_| component.to_string()),
            };
            places.insert(component, place);
        }
        let (orders, stock) = (places["order"].ordinary, places["stock"].ordinary);
        let mut world = World {
            dir: TestDir::new("coordinator-shop"),
            name: name.to_string(),
            broker,
            places,
            pairs: BTreeMap::new(),
            written: Lines::default(),
            ingester: Lines::default(),
            settings: Vec::new(),
            callers: Callers::at(orders, stock),
        };
        for (component, _) in COMPONENTS {
            world.migrated(component).await;
            world.start(component);
        }
        for (component, _) in COMPONENTS.iter().filter(|(component, _)| runs(component)) {
            world.works(component).await;
        }
        world
    }

    /// One more pod, `pod`, of `component`, whose program is `told` this
    /// besides, open: the first of the component has its program's name and a database
    /// made, and another is a copy of that one, on its database.
    pub async fn adds(
        &mut self,
        pod: &'static str,
        component: &'static str,
        told: Vec<(&'static str, String)>,
    ) {
        self.placed(pod, component, told).await;
        self.start(pod);
        match component {
            PAYMENTS => self.stands(pod).await,
            _ => self.works(pod).await,
        }
    }

    /// The first pod of `component`, open, with what `register` registers in its program's
    /// place from the start: what the component missed is brought to it as soon as its
    /// coordinator is fed, and the program would end with that in its hands.
    pub async fn adds_standing_in(&mut self, component: &'static str, register: impl Register) {
        self.placed(component, component, Vec::new()).await;
        let coordinator = Program::started(&mut self.coordinator(component), &Lines::default());
        let pair = Pair {
            process: None,
            coordinator,
        };
        self.pairs.insert(component, pair);
        self.stand_in(component, register);
        self.works(component).await;
    }

    /// The place of a new pod, `pod`, of `component`, its database there.
    async fn placed(
        &mut self,
        pod: &'static str,
        component: &'static str,
        told: Vec<(&'static str, String)>,
    ) {
        let mut copies = self.places.values();
        let copy = copies.find(|place| place.component == component);
        let program = copy.map_or(component, |copy| copy.program);
        let schema = copy.and_then(|copy| copy.schema.clone());
        let database = match copy {
            Some(copy) => Ok(copy.database.clone()),
            None => Err(format!("{}_{}", self.name, component.replace('-', "_"))),
        };
        let (is_first, database) = match database {
            Ok(of_the_first) => (false, of_the_first),
            Err(name) => (true, self::database(&name).await),
        };
        let place = Place {
            component,
            program,
            told,
            ordinary: free(),
            management: free(),
            drained: free(),
            database,
            schema,
        };
        self.places.insert(pod, place);
        if is_first {
            self.migrated(pod).await;
        }
    }

    /// Waits until the ingester's pod `pod` is ready, kept running: its program may be there
    /// before its coordinator's socket, and ends then.
    pub async fn stands(&mut self, pod: &'static str) {
        until(&format!("{pod} is ready"), async || {
            self.tended(pod);
            let at = self.places[pod].management;
            health(at, "angzarr-readiness").await.filter(|ready| *ready)
        })
        .await;
    }

    /// `pod`'s database brought to the coordinator's migrations.
    async fn migrated(&self, pod: &str) {
        let mut migrate = self.coordinator(pod);
        let mut migrate = Program::started(migrate.arg("migrate"), &Lines::default());
        assert!(migrate.ended().await.success(), "{pod} is migrated");
    }

    /// The program of `component`'s coordinator, told where all is.
    fn coordinator(&self, component: &str) -> Command {
        let place = &self.places[component];
        let mut command = Command::new(COORDINATOR);
        command
            .env("ANGZARR_SOCKET", self.socket(component))
            .env("ANGZARR_COORDINATOR_SOCKET", self.intake(component))
            .env("ANGZARR_STORE_URL", &place.database)
            .env("ANGZARR_LISTEN", place.ordinary.to_string())
            .env("ANGZARR_MANAGEMENT_LISTEN", place.management.to_string())
            .env("ANGZARR_DRAINED_LISTEN", place.drained.to_string())
            .envs((place.schema.iter()).map(|schema| ("ANGZARR_STORE_SCHEMA", schema)));
        // The ingester has none, and needs none.
        if place.component != PAYMENTS {
            command
                .env("ANGZARR_EVENT_BUS_URL", self.broker.url())
                .env("ANGZARR_EVENT_BUS_NAME", &self.name);
        }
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

    /// The socket at which `component`'s coordinator has an ingester's program hand in.
    pub fn intake(&self, component: &str) -> PathBuf {
        self.dir.path().join(component).join("in").join("c.sock")
    }

    /// `component`'s pod started: its coordinator first, as a sidecar is.
    pub fn start(&mut self, component: &'static str) {
        let said = match self.places[component].component {
            PAYMENTS => self.ingester.clone(),
            _ => Lines::default(),
        };
        let coordinator = Program::started(&mut self.coordinator(component), &said);
        let process = self.process_started(component);
        let pair = Pair {
            process: Some(process),
            coordinator,
        };
        self.pairs.insert(component, pair);
    }

    /// `component`'s business process, started.
    fn process_started(&self, component: &str) -> Program {
        let place = &self.places[component];
        let mut command = program(place.program);
        command
            .env("ANGZARR_SOCKET", self.socket(component))
            .env("ANGZARR_COORDINATOR_SOCKET", self.intake(component))
            .envs(place.told.clone());
        let written = match place.component {
            "projector-stock-reservations" => self.written.clone(),
            PAYMENTS => self.ingester.clone(),
            _ => Lines::default(),
        };
        Program::started(&mut command, &written)
    }

    /// What of `component`'s pod has ended, started again, as Kubernetes does.
    pub fn tended(&mut self, component: &'static str) {
        let coordinator = &mut self.pairs.get_mut(component).expect("a pod").coordinator;
        if !coordinator.runs() {
            let anew = Program::started(&mut self.coordinator(component), &self.ingester);
            self.pairs.get_mut(component).expect("a pod").coordinator = anew;
        }
        let process = &mut self.pairs.get_mut(component).expect("a pod").process;
        if !process.as_mut().is_some_and(Program::runs) {
            let anew = self.process_started(component);
            self.pairs.get_mut(component).expect("a pod").process = Some(anew);
        }
    }

    /// `component`'s coordinator, which runs.
    pub fn coordinates(&self, component: &str) -> &Program {
        &self.pairs[component].coordinator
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

    /// `component`'s coordinator told by its hook that its pod is to end.
    pub fn drain(&self, component: &str) -> Program {
        let mut drain = self.coordinator(component);
        let coordinator = self.pairs[component].coordinator.id().to_string();
        Program::started(drain.args(["drain", &coordinator]), &Lines::default())
    }

    /// How `component`'s coordinator ends that is told to stop, with nothing before it.
    pub async fn terminate(&mut self, component: &str) -> std::process::ExitStatus {
        let pair = self.pairs.remove(component).expect("it runs");
        pair.coordinator.terminated().await
    }

    /// `component`'s business process gone, and nothing in its place.
    pub fn loses(&mut self, component: &str) {
        self.pairs.get_mut(component).expect("it runs").process = None;
    }

    /// `component`'s business process gone, and in its place, at its socket, what
    /// `register` registers, in this process.
    pub fn stand_in(&mut self, component: &str, register: impl Register) {
        self.loses(component);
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
    /// says going to `lines`, and working.
    pub async fn restart_coordinator(&mut self, component: &str, lines: &Lines) {
        self.replace_coordinator(component, lines).await;
        self.works(component).await;
    }

    /// The same, whether it works or not.
    pub async fn replace_coordinator(&mut self, component: &str, lines: &Lines) {
        let mut pair = self.pairs.remove(component).expect("it runs");
        if pair.coordinator.runs() {
            assert!(pair.coordinator.terminated().await.success(), "{component}");
        }
        pair.coordinator = Program::started(&mut self.coordinator(component), lines);
        let (component, _) = self.places.get_key_value(component).expect("a pod");
        self.pairs.insert(component, pair);
    }

    /// `component`'s own program, which runs.
    pub fn process(&self, component: &str) -> &Program {
        self.pairs[component].process.as_ref().expect("it runs")
    }

    /// `program` of the shop started, serving at `socket`.
    pub fn program(&self, program: &str, socket: &Path) -> Program {
        let mut command = Command::new(PathBuf::from(given("PROGRAMS")).join(program));
        command.env("ANGZARR_SOCKET", socket);
        Program::started(&mut command, &Lines::default())
    }

    /// A socket of the test's own, `name`d.
    pub fn socket_of(&self, name: &str) -> PathBuf {
        self.dir.path().join(name).join("c.sock")
    }

    /// The address of `component`'s database.
    pub fn database(&self, component: &str) -> String {
        self.places[component].database.clone()
    }

    /// Where `component`'s coordinator answers for its health.
    pub fn management(&self, component: &str) -> SocketAddr {
        self.places[component].management
    }

    /// Where `component`'s coordinator takes commands.
    pub fn calls(&self, component: &str) -> SocketAddr {
        self.places[component].ordinary
    }

    /// Every port of `component`'s pod.
    pub fn ports(&self, component: &str) -> [SocketAddr; 3] {
        let place = &self.places[component];
        [place.ordinary, place.management, place.drained]
    }

    /// Waits until `component`'s coordinator is ready, and its handler, if it is one,
    /// is fed.
    pub async fn works(&self, component: &str) {
        let place = &self.places[component];
        let (at, handler) = (place.management, place.component);
        let ready = async || health(at, "angzarr-readiness").await.filter(|ready| *ready);
        until(&format!("{component} is ready"), ready).await;
        if !["order", "stock"].contains(&handler) {
            until(&format!("{component} is fed"), async || {
                fed(at, handler).await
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
        let shop = COMPONENTS.map(|(component, _)| component);
        let added = self.pairs.keys().filter(|pod| !shop.contains(pod));
        for pod in added.copied().collect::<Vec<_>>() {
            self.stop(pod).await;
        }
        for (component, _) in COMPONENTS {
            self.stop(component).await;
        }
    }
}
