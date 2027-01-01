//! What a coordinator does with a business process that takes its time, comes back as
//! something else, or stands behind a broker with a door: the projector of the shop, in
//! this process, which handles nothing until it is let go.

use std::process::{Command, ExitStatus};
use std::time::{Duration, Instant};

use angzarr_component_serve_app::domain::shop::v1::{
    Bug, ProjectionContext, Reservations, StockReserved,
};
use angzarr_component_serve_app::{adapters, default_reservations::DefaultReservations};
use angzarr_embedded::v1::component_descriptor::Kind;
use angzarr_embedded::{Logic, Misconfigured, Registry};
use futures_util::StreamExt as _;
use lapin::options::ExchangeDeclareOptions;
use tokio::io::AsyncReadExt as _;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

use crate::alone::elsewhere;
use crate::callers::{dead_letters, given};
use crate::ports::free;
use crate::program::{Lines, Program, health, until};
use crate::world::{Broker, World};

const PROJECTOR: &str = "projector-stock-reservations";

/// A projector that says what it begins, and ends it once it is let go.
struct Held {
    begun: mpsc::UnboundedSender<u32>,
    free: watch::Receiver<bool>,
}

impl Reservations for Held {
    async fn stock_reserved(
        &mut self,
        event: &StockReserved,
        _: &ProjectionContext,
    ) -> Result<(), Bug> {
        self.begun.send(event.quantity).expect("the test runs");
        let mut free = self.free.clone();
        free.wait_for(|free| *free).await.expect("the test runs");
        Ok(())
    }
}

/// The shop called `name`, over NATS, as of [`held_over`].
async fn held(name: &str) -> (World, mpsc::UnboundedReceiver<u32>, watch::Sender<bool>) {
    held_over(name, Broker::nats()).await
}

/// The shop called `name`, over `broker`, with a [`Held`] for its projector: what that
/// begins, and what lets it go.
async fn held_over(
    name: &str,
    broker: Broker,
) -> (World, mpsc::UnboundedReceiver<u32>, watch::Sender<bool>) {
    let mut world = World::open(name, broker).await;
    let (begun, begins) = mpsc::unbounded_channel();
    let (go, free) = watch::channel(false);
    world.stand_in(PROJECTOR, adapters::Reservations(Held { begun, free }));
    world.callers.receives("lamp", 1000).await;
    (world, begins, go)
}

/// Why: the business process is kept for as long as `drain` runs, and ends then. A drain
/// that did not wait, or a stop that did not finish what is under way, would take the
/// process from an event in the middle of its work.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_lasts_until_what_is_under_way_is_done() {
    let (world, mut begins, go) = held("drained").await;
    world.callers.orders(1, "lamp", 3).await;
    assert_eq!(begins.recv().await, Some(3));
    let mut drain = world.drain(PROJECTOR);
    let at = world.management(PROJECTOR);
    let away = async || (health(at, "angzarr-readiness").await == Some(false)).then_some(());
    until("it is out of service", away).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(drain.runs(), "it has not waited");
    assert_eq!(health(at, "angzarr-liveness").await, Some(true));
    go.send(true).expect("held");
    assert!(drain.ended().await.success());
    assert_eq!(health(at, "angzarr-liveness").await, None);
    begins.try_recv().expect_err("it was done once");
}

/// Why: under load there is always one more event. A pod that is to end, and takes it, ends
/// only when its time is up, in the midst of one; and what it had in hand must not wait at
/// the broker for over a minute with the next pod idle. It finishes the one that it is
/// at, and the next pod has all the others at once.
async fn a_drain_leaves_the_rest_to_the_next_pod(name: &str, broker: Broker) {
    const ORDERS: u32 = 40;
    let (mut world, mut begins, go) = held_over(name, broker).await;
    for n in 1..=ORDERS / 2 {
        world.callers.orders(n, "lamp", n).await;
    }
    let first = begins.recv().await.expect("it is at one");
    let mut drain = world.drain(PROJECTOR);
    for n in ORDERS / 2 + 1..=ORDERS {
        world.callers.orders(n, "lamp", n).await;
    }
    assert!(drain.runs(), "it is at one still");
    go.send(true).expect("held");
    let asked = Instant::now();
    assert!(drain.ended().await.success());
    assert!(asked.elapsed() < Duration::from_secs(5), "it took more");
    begins.try_recv().expect_err("it took more");

    let ended = Instant::now();
    world
        .restart_coordinator(PROJECTOR, &Lines::default())
        .await;
    let mut all = vec![first];
    while all.len() < ORDERS as usize {
        let next = tokio::time::timeout(Duration::from_secs(20), begins.recv()).await;
        all.push(next.expect("it waits at the broker").expect("it runs"));
    }
    println!("the next pod had them all after {:?}", ended.elapsed());
    all.sort_unstable();
    assert_eq!(all, (1..=ORDERS).collect::<Vec<_>>(), "each once");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drain_leaves_the_rest_to_the_next_pod_over_nats() {
    a_drain_leaves_the_rest_to_the_next_pod("leaves_nats", Broker::nats()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drain_leaves_the_rest_to_the_next_pod_over_rabbitmq() {
    a_drain_leaves_the_rest_to_the_next_pod("leaves_rabbitmq", Broker::RabbitMq).await;
}

/// Why: whoever ends a pod may not wait for its hook. An aggregate that is told to stop
/// while it is still called after a drain has ended well, and is not to be reported as a
/// crash.
#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_told_to_stop_in_the_midst_of_its_drain_ends_well() {
    let mut world = World::open("midst", Broker::nats()).await;
    let mut drain = world.drain("order");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(drain.runs(), "it is still called");
    assert!(world.terminate("order").await.success());
    assert!(drain.ended().await.success(), "nor does its hook wait on");
}

/// A projector that crashes on each event, after it has said that it was given it.
struct Crashes(mpsc::UnboundedSender<u32>);

impl Reservations for Crashes {
    async fn stock_reserved(
        &mut self,
        event: &StockReserved,
        _: &ProjectionContext,
    ) -> Result<(), Bug> {
        self.0.send(event.quantity).expect("the test runs");
        panic!("the test's own: a projector that crashes");
    }
}

/// Why (BUS-STUCK-002): whoever finds out that sixteen crashes are too many, or too few,
/// for his program sets the number at its pod, which reads no angzarr.yaml.
async fn an_event_is_given_up_after_the_crashes_that_are_set(name: &str, broker: Broker) {
    let mut world = World::open(name, broker).await;
    let (given, mut is_given) = mpsc::unbounded_channel();
    world.stand_in(PROJECTOR, adapters::Reservations(Crashes(given)));
    world.settings = vec![("ANGZARR_DEAD_LETTER_AFTER_CRASHES", "2".to_string())];
    world
        .restart_coordinator(PROJECTOR, &Lines::default())
        .await;
    world.callers.receives("lamp", 5).await;
    world.callers.orders(1, "lamp", 3).await;
    let given_up =
        async || (dead_letters(world.management(PROJECTOR), PROJECTOR).await == 1).then_some(());
    until("it is a dead letter", given_up).await;
    let times = std::iter::from_fn(|| is_given.try_recv().ok());
    assert_eq!(times.collect::<Vec<_>>(), [3, 3]);
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_event_is_given_up_after_the_crashes_that_are_set_over_nats() {
    an_event_is_given_up_after_the_crashes_that_are_set("crashes_nats", Broker::nats()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_event_is_given_up_after_the_crashes_that_are_set_over_rabbitmq() {
    an_event_is_given_up_after_the_crashes_that_are_set("crashes_rabbitmq", Broker::RabbitMq).await;
}

/// Why: a business process that hangs on one event would hang its coordinator's work on
/// that stream for ever, so it is given up after the time that the operator sets. That
/// time is his: a process that he gives a minute and a half must not be cut off after
/// the usual half minute.
#[tokio::test(flavor = "multi_thread")]
async fn a_process_has_the_time_that_is_set_and_no_more() {
    let (mut world, mut begins, go) = held("timed").await;
    world.settings = vec![("ANGZARR_LOGIC_WITHIN", "500ms".to_string())];
    world
        .restart_coordinator(PROJECTOR, &Lines::default())
        .await;
    world.callers.orders(1, "lamp", 3).await;
    assert_eq!(begins.recv().await, Some(3));
    let again = tokio::time::timeout(Duration::from_secs(20), begins.recv()).await;
    assert_eq!(again.expect("given up, and tried again"), Some(3));
    go.send(true).expect("held");

    world.settings = vec![("ANGZARR_LOGIC_WITHIN", "90s".to_string())];
    world
        .restart_coordinator(PROJECTOR, &Lines::default())
        .await;
    while begins.try_recv().is_ok() {}
    go.send(false).expect("held");
    world.callers.orders(2, "lamp", 4).await;
    assert_eq!(begins.recv().await, Some(4));
    let cut = tokio::time::timeout(Duration::from_secs(33), begins.recv()).await;
    cut.expect_err("it was cut off, and begun again");
    go.send(true).expect("held");
}

/// The projector of the shop, which follows the orders too.
fn follows_more(registry: &mut Registry) -> Result<(), Misconfigured> {
    let mut usual = Registry::new();
    usual.with(adapters::Reservations(DefaultReservations))?;
    let mut descriptor = usual.descriptors()[0].clone();
    let Some(Kind::Projector(projector)) = &mut descriptor.kind else {
        panic!("a projector");
    };
    projector.input_aggregates.push("order".to_string());
    let Some(Logic::Projector(logic)) = usual.logic() else {
        panic!("a projector");
    };
    registry.described_projector(descriptor, logic).map(drop)
}

/// Why: a new release of a handler may follow another aggregate. Its coordinator, which
/// has not restarted with it, would never bring it those events, and nobody would know:
/// it ends, says why, and its next start takes the handler as it is now.
#[tokio::test(flavor = "multi_thread")]
async fn a_handler_that_follows_more_than_before_has_its_coordinator_start_anew() {
    let mut world = World::open("follows", Broker::nats()).await;
    let lines = Lines::default();
    world.restart_coordinator(PROJECTOR, &lines).await;
    world.stand_in(PROJECTOR, follows_more);
    assert_eq!(world.ended(PROJECTOR).await.code(), Some(1));
    let said = async || (lines.all().into_iter()).find(|said| said.starts_with("angzarr-c"));
    let said = until("it says why", said).await;
    assert!(said.contains(PROJECTOR), "{said}");
    world.restart_coordinator(PROJECTOR, &lines).await;
}

/// Why: a broker in a company demands a login, and it stands in the address. Its
/// password may hold what an address has a meaning for.
#[tokio::test(flavor = "multi_thread")]
async fn nats_is_reached_with_the_login_of_its_address() {
    let login = ["angzarr", "se/cr@t+%"];
    let world = World::open("login", Broker::nats_for(Some(login))).await;
    world.callers.receives("lamp", 5).await;
    world.callers.orders(1, "lamp", 3).await;
    assert_eq!(world.reserved("lamp", 1).await, [3]);
}

/// Why: with the wrong password no event ever leaves, while commands are accepted and
/// all seems well. The log has to say so in words, of either broker, and without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_login_is_told_in_words() {
    let nats = Broker::nats_for(Some(["angzarr", "right"]));
    let nats = nats.url().replace("right", "marker");
    let rabbitmq = Broker::RabbitMq.url().replace(":guest@", ":marker@");
    for url in [nats, rabbitmq] {
        let lines = Lines::default();
        let mut command = elsewhere(&[("ANGZARR_EVENT_BUS_URL", &url)]);
        let _program = Program::started(&mut command, &lines);
        let told = "refuses the user or the password in ANGZARR_EVENT_BUS_URL";
        let said = async || (lines.all().into_iter()).find(|said| said.contains(told));
        let said = until("it says that it is refused", said).await;
        assert!(said.starts_with("ERROR"), "{said}");
        let all = lines.all().join("\n");
        assert!(!all.contains("marker"), "{all}");
    }
}

/// Why: two applications on one broker are kept apart by the name that each is given.
/// Were it not used, each would be brought the other's events.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_is_the_exchange_of_its_application() {
    let url = Broker::RabbitMq.url();
    let told = [
        ("ANGZARR_EVENT_BUS_URL", url.as_str()),
        ("ANGZARR_EVENT_BUS_NAME", "another-shop"),
    ];
    let _program = Program::started(&mut elsewhere(&told), &Lines::default());
    let there = async || {
        let connection = lapin::Connection::connect(&url, Default::default())
            .await
            .ok()?;
        let channel = connection.create_channel().await.ok()?;
        let options = ExchangeDeclareOptions {
            passive: true,
            ..Default::default()
        };
        let direct = lapin::ExchangeKind::Direct;
        let name = "another-shop".into();
        let there = channel.exchange_declare(name, direct, options, Default::default());
        there.await.ok()
    };
    until("the exchange is there", there).await;
}

/// A server of NATS without a store of its own, which has every question about one
/// answered by `behind`, a place for unanswered messages said to be `taken`.
async fn before(behind: &Broker, taken: usize) -> (Program, String) {
    let at = free();
    let mut server = Command::new(given("NATS_SERVER"));
    server.args(["-a", "127.0.0.1", "-p", &at.port().to_string()]);
    let server = Program::started(&mut server, &Lines::default());
    let url = format!("nats://{at}");
    let there = until("NATS is there", async || {
        async_nats::connect(&url).await.ok()
    });
    let front = there.await;
    let behind = async_nats::connect(behind.url()).await.expect("there");
    let mut asked = front.subscribe("$JS.API.>").await.expect("subscribed");
    front.flush().await.expect("subscribed");
    tokio::spawn(async move {
        while let Some(question) = asked.next().await {
            let Some(reply) = question.reply else {
                continue;
            };
            // Messages asked for never come from here.
            let answer = behind.request(question.subject, question.payload).await;
            let Ok(answer) = answer else { continue };
            let answer = String::from_utf8_lossy(&answer.payload).into_owned();
            let full = format!("\"num_ack_pending\":{taken}");
            let answer = answer.replace("\"num_ack_pending\":0", &full);
            front.publish(reply, answer.into()).await.expect("answered");
        }
    });
    (server, url)
}

/// Why: a handler whose place for unanswered messages is full is brought nothing more,
/// of any stream, and nothing else says so.
#[tokio::test(flavor = "multi_thread")]
async fn a_place_that_fills_up_is_told_of() {
    let mut world = World::open("window", Broker::nats()).await;
    let (_server, url) = before(&world.broker, 60_000).await;
    world.settings = vec![("ANGZARR_EVENT_BUS_URL", url)];
    let lines = Lines::default();
    world.restart_coordinator(PROJECTOR, &lines).await;
    let told = async || (lines.all().into_iter()).find(|line| line.contains("unanswered=60000"));
    let told = until("it is told", told).await;
    assert!(
        told.starts_with("ERROR") && told.contains(PROJECTOR),
        "{told}"
    );
}

/// The database at `url`, reached through this process until it `is_silent`: whatever is
/// sent then arrives, which `asked` is told, and nothing comes back. Its address here.
async fn falls_silent(
    url: &str,
    is_silent: watch::Receiver<bool>,
    asked: mpsc::UnboundedSender<()>,
) -> String {
    let (login, place) = url.rsplit_once('@').expect("a login");
    let (server, database) = place.split_once('/').expect("a database");
    let listens = TcpListener::bind("127.0.0.1:0").await.expect("bound");
    let at = listens.local_addr().expect("an address");
    let server = server.to_string();
    tokio::spawn(async move {
        while let Ok((caller, _)) = listens.accept().await {
            let behind = TcpStream::connect(&server)
                .await
                .expect("Postgres is there");
            tokio::spawn(passes(caller, behind, is_silent.clone(), asked.clone()));
        }
    });
    format!("{login}@{at}/{database}?sslmode=disable")
}

/// What `caller` and `server` say, passed to each other until it `is_silent`.
async fn passes(
    mut caller: TcpStream,
    mut server: TcpStream,
    mut is_silent: watch::Receiver<bool>,
    asked: mpsc::UnboundedSender<()>,
) {
    tokio::select! {
        biased;
        silent = is_silent.wait_for(|silent| *silent) => drop(silent.expect("the test runs")),
        _ = tokio::io::copy_bidirectional(&mut caller, &mut server) => return,
    }
    let mut said = [0; 4096];
    while caller.read(&mut said).await.is_ok_and(|read| read > 0) {
        let _ = asked.send(());
    }
}

/// The shop called `name` with a [`Held`] projector, `component`'s coordinator on a
/// database that falls silent once it is told to, and what it is asked from then on.
struct Silenced {
    world: World,
    begins: mpsc::UnboundedReceiver<u32>,
    go: watch::Sender<bool>,
    silent: watch::Sender<bool>,
    asked: mpsc::UnboundedReceiver<()>,
}

async fn silenced(name: &str, component: &str) -> Silenced {
    let (mut world, begins, go) = held(name).await;
    let (silent, is_silent) = watch::channel(false);
    let (asks, asked) = mpsc::unbounded_channel();
    let store = falls_silent(&world.database(component), is_silent, asks).await;
    world.settings = vec![
        ("ANGZARR_STORE_URL", store),
        ("ANGZARR_STOP_WITHIN", format!("{}s", WITHIN.as_secs())),
    ];
    (world.restart_coordinator(component, &Lines::default())).await;
    Silenced {
        world,
        begins,
        go,
        silent,
        asked,
    }
}

/// How long a stop may take for what is under way.
const WITHIN: Duration = Duration::from_secs(2);

/// That a stop that `began` then ended well, and in its time: a second more for each of
/// what it lets go of. The store itself waits a minute for an answer.
fn in_time(ended: ExitStatus, began: Instant) {
    let took = began.elapsed();
    assert!(ended.success(), "{ended}");
    assert!(took < WITHIN + Duration::from_secs(5), "{took:?}");
}

/// Why: a machine that is gone without a word leaves a command, and the lock of its
/// stream, without an answer for a minute, and Kubernetes gives a pod half of that. The
/// stop must not wait for the store's own patience.
#[tokio::test(flavor = "multi_thread")]
async fn a_command_that_a_silent_database_leaves_open_holds_up_no_stop() {
    let mut at = silenced("silent_order", "order").await;
    at.world.callers.orders(1, "lamp", 1).await;
    at.silent.send_replace(true);
    let callers = at.world.callers.clone();
    let _ordered = tokio::spawn(async move { callers.adds(2, "lamp", 2).await });
    at.asked.recv().await.expect("the command asks");
    let began = Instant::now();
    in_time(at.world.terminate("order").await, began);
}

/// Why: the same of a handler, whose step is done and not recorded. The database falls
/// silent before the stop begins, or while it waits for that step to end.
#[tokio::test(flavor = "multi_thread")]
async fn a_step_that_a_silent_database_leaves_open_holds_up_no_stop() {
    for (name, is_before) in [("silent_before", true), ("silent_after", false)] {
        let mut at = silenced(name, PROJECTOR).await;
        at.world.callers.orders(1, "lamp", 3).await;
        assert_eq!(at.begins.recv().await, Some(3));
        if is_before {
            at.silent.send_replace(true);
            at.go.send_replace(true);
            at.asked.recv().await.expect("the step is recorded");
        }
        let health_at = at.world.management(PROJECTOR);
        let began = Instant::now();
        let falls = async {
            let away = async || {
                let ready = health(health_at, "angzarr-readiness").await;
                (ready != Some(true)).then_some(())
            };
            until("the stop has begun", away).await;
            at.silent.send_replace(true);
            at.go.send_replace(true);
        };
        let (ended, ()) = tokio::join!(at.world.terminate(PROJECTOR), falls);
        in_time(ended, began);
    }
}
