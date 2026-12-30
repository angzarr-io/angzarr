//! The first slice: the shop's pods in Kubernetes, made by the chart, over the
//! broker that `just deploy::slice-test` names. What `shop` shows of the programs is
//! shown here of their pods: that Kubernetes and the chart start them, end them and
//! replace them so that nothing is lost.
//!
//! Why: whoever runs angzarr puts his application into Kubernetes with the chart, and
//! machines die there, brokers stop and releases are made while customers order. The
//! business must see none of it.
//!
//! Each step is a test of its own, one after another on one shop, and prints a line that
//! says what it showed: orders and items are its own, so that any can be run alone.
//!
//! Two fields of a pod can be lost with every step passed, the coordinator's readiness and
//! its startup probe: without them a pod is called too early, and its callers are told to
//! send again. That the chart has them, `just deploy::chart` holds, by its kept copies.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use angzarr_component_serve_app::bank::Bank;
use angzarr_embedded::Time as _;
use angzarr_embedded_host::TokioTime;

use crate::callers::{Callers, dead_letters, fed, given, id, of_long_ago};
use crate::program::{Lines, Program, until};

const PLACED: &str = "shop.v1.OrderPlaced";
const SHORT: &str = "shop.v1.OrderShort";
const PAID: &str = "shop.v1.OrderPaid";
const POLICY: &str = "policy-order-stock";
const PROJECTOR: &str = "projector-stock-reservations";
const REACTOR: &str = "reactor-order-receipt";
const INGESTER: &str = "ingester-bank-payments";
const SCHEDULER: &str = "agg-scheduler";

/// `kubectl` in the shop's namespace, or in that of the servers.
fn kubectl(namespace: &str, arguments: &[&str]) -> String {
    let asked = Command::new("kubectl")
        .args(["--namespace", namespace])
        .args(arguments)
        .stderr(Stdio::inherit())
        .output()
        .expect("kubectl runs");
    assert!(asked.status.success(), "kubectl {arguments:?}");
    String::from_utf8(asked.stdout).expect("text")
}

/// The pods of `app` that are not told to end, each once its containers run.
fn pods(namespace: &str, app: &str) -> BTreeSet<String> {
    let of = format!("app.kubernetes.io/name={app}");
    let what = "jsonpath={range .items[*]}{.metadata.name} {.metadata.deletionTimestamp} \
                {.status.containerStatuses[0].state.running.startedAt}{\"\\n\"}{end}";
    let listed = kubectl(namespace, &["get", "pods", "--selector", &of, "-o", what]);
    let running = listed.lines().filter_map(|line| {
        let mut parts = line.split(' ');
        let name = parts.next()?;
        let (ending, started) = (parts.next()?, parts.next()?);
        (ending.is_empty() && !started.is_empty()).then(|| name.to_string())
    });
    running.collect()
}

/// Every program of `app`'s pods ended by SIGKILL, on their node: they are told nothing,
/// and their containers are started anew.
fn killed(app: &str) {
    kill(&[app]);
}

/// The same, `of` a component, or of one pod of it, named after it, or of one container,
/// named after that; of all its pods where the pod's name is empty.
fn kill(of: &[&str]) {
    on_the_node("kill", of);
}

/// `command` of the cluster's script, `kill` or `hang`, done to the programs `of` that.
fn on_the_node(command: &str, of: &[&str]) {
    let script = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/deploy-cluster.sh"
    );
    let done = Command::new(script)
        .args([&given("ENGINE"), command])
        .args(of)
        .status();
    assert!(done.expect("the script runs").success(), "{command} {of:?}");
}

/// How often the containers of `app` were started again.
fn restarts(app: &str) -> u32 {
    let of = format!("app.kubernetes.io/name={app}");
    let what = "jsonpath={.items[*].status.initContainerStatuses[*].restartCount} \
                {.items[*].status.containerStatuses[*].restartCount}";
    let listed = kubectl("shop", &["get", "pods", "--selector", &of, "-o", what]);
    let counts = listed.split_whitespace();
    counts
        .map(|count| count.parse::<u32>().expect("a count"))
        .sum()
}

/// `resource`, of `app`, brought to `copies`, and no pod left if that is none.
async fn scaled(namespace: &str, resource: &str, copies: u8) {
    let copies = copies.to_string();
    kubectl(namespace, &["scale", resource, "--replicas", &copies]);
    if copies != "0" {
        kubectl(
            namespace,
            &["rollout", "status", resource, "--timeout", "90s"],
        );
        return;
    }
    let app = resource.split('/').next_back().expect("a name");
    let of = format!("app.kubernetes.io/name={app}");
    until(&format!("{app} is gone"), async || {
        let left = kubectl(namespace, &["get", "pods", "--selector", &of, "-o", "name"]);
        left.trim().is_empty().then_some(())
    })
    .await;
}

/// What the projector's pods write, each followed from its first line on.
struct Written {
    lines: Lines,
    over: Arc<AtomicBool>,
}

impl Written {
    fn followed() -> Written {
        let written = Written {
            lines: Lines::default(),
            over: Arc::default(),
        };
        let (lines, over) = (written.lines.clone(), Arc::clone(&written.over));
        std::thread::spawn(move || {
            let mut followed = BTreeMap::new();
            while !over.load(Ordering::Relaxed) {
                for pod in pods("shop", PROJECTOR) {
                    (followed.entry(pod)).or_insert_with_key(|pod| following(pod, &lines));
                }
                std::thread::sleep(Duration::from_millis(300));
            }
        });
        written
    }

    /// The quantities of `item` in the order they were written, a line that a second
    /// copy of the projector wrote too, or one copy twice, counted once.
    fn of(&self, item: &str) -> Vec<u32> {
        let of = format!(" of {item}");
        let mut lines = self.lines.all();
        // Each begins with its time, on the one node's clock.
        lines.sort();
        let mut seen = BTreeSet::new();
        let quantities = lines.iter().filter_map(|line| {
            let (_, said) = line.split_once(" reserved ")?;
            said.strip_suffix(&of)?.parse().ok()
        });
        quantities
            .filter(|quantity| seen.insert(*quantity))
            .collect()
    }
}

impl Drop for Written {
    fn drop(&mut self) {
        self.over.store(true, Ordering::Relaxed);
    }
}

/// How long the shop's pods take to end that are told to while this is watched.
struct Endings {
    ending: std::thread::JoinHandle<BTreeMap<String, Duration>>,
    over: Arc<AtomicBool>,
}

impl Endings {
    fn watched() -> Endings {
        let over = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&over);
        let ending = std::thread::spawn(move || {
            let (mut told, mut took) = (BTreeMap::new(), BTreeMap::new());
            loop {
                let ending = Endings::now();
                if seen.load(Ordering::Relaxed) && ending.is_empty() {
                    return took;
                }
                for pod in ending {
                    let since = *told.entry(pod.clone()).or_insert_with(Instant::now);
                    took.insert(pod, since.elapsed());
                }
                std::thread::sleep(Duration::from_millis(300));
            }
        });
        Endings { ending, over }
    }

    /// The pods that are told to end and are still there.
    fn now() -> Vec<String> {
        let what = "jsonpath={range .items[?(@.metadata.deletionTimestamp)]}\
                    {.metadata.name}{\"\\n\"}{end}";
        let listed = kubectl("shop", &["get", "pods", "-o", what]);
        listed.lines().map(str::to_string).collect()
    }

    /// The time of each, once the last has ended.
    async fn all(self) -> BTreeMap<String, Duration> {
        self.over.store(true, Ordering::Relaxed);
        let ended = tokio::task::spawn_blocking(|| self.ending.join());
        ended.await.expect("ran").expect("watched")
    }
}

fn following(pod: &str, lines: &Lines) -> Program {
    let mut logs = Command::new("kubectl");
    logs.args(["--namespace", "shop", "logs", "--follow", "--timestamps"]);
    logs.args(["--container", "component", pod]);
    Program::started(&mut logs, lines)
}

struct Cluster {
    broker: String,
    callers: Callers,
    policy: SocketAddr,
    projector: SocketAddr,
    reactor: SocketAddr,
    ingester: SocketAddr,
    bank: Bank,
    written: Written,
    began: Instant,
}

impl Cluster {
    /// The shop, with new pods for `these` of its components. Kubernetes waits before it
    /// starts a program that ended before, twice as long each time, to five minutes: a
    /// step that ends programs begins with pods in which none has.
    async fn with_new(these: &[&str]) -> Cluster {
        for component in these {
            let pod = format!("deployment/{component}");
            kubectl("shop", &["rollout", "restart", &pod]);
            kubectl("shop", &["rollout", "status", &pod, "--timeout", "90s"]);
        }
        // Kubernetes calls that over while the old pods still end.
        let ended = async || Endings::now().is_empty().then_some(());
        until("the old pods are gone", ended).await;
        Cluster::open().await
    }

    async fn open() -> Cluster {
        let at = |name| given(name).parse().expect("an address");
        let cluster = Cluster {
            broker: given("BUS"),
            callers: Callers::at(at("ORDER_CALLS"), at("STOCK_CALLS")),
            policy: at("POLICY_MANAGEMENT"),
            projector: at("PROJECTOR_MANAGEMENT"),
            reactor: at("REACTOR_MANAGEMENT"),
            ingester: at("INGESTER_MANAGEMENT"),
            bank: Bank::at(given("BANK")),
            written: Written::followed(),
            began: Instant::now(),
        };
        // What is published before a handler has its queue is not brought to it.
        let handlers = [
            (cluster.policy, POLICY),
            (cluster.projector, PROJECTOR),
            (cluster.reactor, REACTOR),
        ];
        for (at, component) in handlers {
            until("a handler is fed", async || fed(at, component).await).await;
        }
        cluster
    }

    /// Says what a step showed, and how long it took.
    fn shown(&self, what: &str) {
        let took = self.began.elapsed().as_secs_f32();
        println!("step ({}, {took:.1}s): {what}", self.broker);
    }

    /// The broker's own servers, stopped or started.
    async fn broker_scaled(&self, copies: u8) {
        scaled("default", &format!("statefulset/{}", self.broker), copies).await;
    }

    /// Waits until exactly `wanted` of `item` are reserved, each once, in whatever
    /// order, and the projector has shown them in that of the stock's stream.
    async fn reserved(&self, item: &str, wanted: &[u32]) {
        let all = async || {
            let reserved = self.callers.reservations(item).await?;
            (reserved.len() >= wanted.len()).then_some(())
        };
        until(&format!("{} of {item} reserved", wanted.len()), all).await;
        let shown = async || (self.written.of(item).len() >= wanted.len()).then_some(());
        until(&format!("{} of {item} shown", wanted.len()), shown).await;
        // Time for one too many.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let stream = self.callers.reservations(item).await.expect("read");
        assert_eq!(
            self.written.of(item),
            stream,
            "{item} in its stream's order"
        );
        let (mut stream, mut wanted) = (stream, wanted.to_vec());
        stream.sort_unstable();
        wanted.sort_unstable();
        assert_eq!(stream, wanted, "{item}, each once");
    }

    /// The bank says that order `n` was paid, by a payment of the order's own number.
    async fn is_paid(&self, n: u32) {
        let (payment, order) = (format!("c-{n}"), id(n));
        let paid = self.bank.is_paid(&payment, &order, n);
        paid.await.expect("the bank is told");
    }

    /// Waits until each of `orders`, of which nothing else is recorded, is paid, once.
    async fn each_is_paid_once(&self, orders: impl IntoIterator<Item = u32>) {
        for n in orders {
            let recorded = async || {
                let events = self.callers.events(n).await;
                events.filter(|events| !events.is_empty())
            };
            let recorded = until(&format!("order {n} is paid"), recorded).await;
            assert_eq!(recorded, [PAID], "order {n}");
        }
    }

    /// No handler has given an event up, nor has the broker.
    async fn no_dead_letter(&self) {
        assert_eq!(dead_letters(self.policy, POLICY).await, 0);
        assert_eq!(dead_letters(self.projector, PROJECTOR).await, 0);
        assert_eq!(dead_letters(self.reactor, REACTOR).await, 0);
        assert_eq!(dead_letters(self.ingester, INGESTER).await, 0);
        if self.broker == "rabbitmq" {
            let list = "exec rabbitmq-0 -- rabbitmqctl --quiet list_queues name messages";
            let list: Vec<&str> = list.split(' ').collect();
            let queues = kubectl("default", &list);
            let mut dead = queues.lines().filter(|line| line.contains("dead-letters"));
            let is_empty = |line: &str| line.split_whitespace().next_back() == Some("0");
            assert!(dead.all(is_empty), "{queues}");
        }
    }
}

/// Why (rulings 755, 762): the shop's policy declares deletes, so the shop is installed
/// with the coordinator that makes them. The policy's answer, a delete, removes the stream
/// of another pod, and the projector's pod hears of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_stock_is_deleted_for_the_policy_of_another_pod() {
    let cluster = Cluster::open().await;
    cluster.callers.receives("kettle", 5).await;
    cluster.callers.recalls(7000, "kettle").await;
    let deleted = async || {
        let all = cluster.callers.all_of("kettle").await?;
        (all == ["io.angzarr.v1.StreamDeleted"]).then_some(())
    };
    until("the policy's delete is done", deleted).await;
    let shown = async || {
        let lines = cluster.written.lines.all();
        (lines.iter().any(|line| line.ends_with("deleted a stock"))).then_some(())
    };
    until("the projector is told", shown).await;
    cluster.no_dead_letter().await;
    cluster.shown("a stock is deleted for the policy of another pod, and the projector's hears");
}

/// The alarms that are set, as the scheduler's own database has them.
fn alarms_set() -> usize {
    let count = "SELECT count(*) FROM \"projector-scheduler-list\"";
    let asked = [
        &["exec", "postgres-0", "--", "psql", "--username", "postgres"][..],
        &["--dbname", SCHEDULER, "--tuples-only", "--command", count],
    ];
    let count = kubectl("default", &asked.concat());
    count.trim().parse().expect("a count")
}

/// Why (rulings 760, 758): an order is to be paid in time. The alarm is set by one pod,
/// kept by a second and comes back to a third, and the one that keeps it dies while it
/// waits: the order lapses all the same, not before its time, and once.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_goes_off_whose_scheduler_was_killed() {
    let cluster = Cluster::with_new(&[SCHEDULER]).await;
    let time = TokioTime::new();
    let pay_by = time.now() + Duration::from_secs(15);
    cluster.callers.is_to_pay_by(8000, pay_by).await;
    until("the alarm is set", async || {
        (alarms_set() == 1).then_some(())
    })
    .await;
    killed(SCHEDULER);
    assert!(
        time.now() < pay_by,
        "the kill came too late to show anything"
    );
    let awaited = "shop.v1.PaymentAwaited";
    let events = async || cluster.callers.events(8000).await;
    until("the order lapses", async || {
        (events().await?.len() > 1).then_some(())
    })
    .await;
    let late = time.now().duration_since(pay_by);
    assert!(late.is_positive(), "too early: {late:#}");
    until("the alarm is off the list", async || {
        (alarms_set() == 0).then_some(())
    })
    .await;
    // Time for one too many.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        events().await.expect("read"),
        [awaited, "shop.v1.OrderLapsed"]
    );
    cluster.no_dead_letter().await;
    cluster.shown(&format!(
        "an alarm set by the policy's pod, its scheduler killed while it waited, and the \
         order lapsed once, {:.1}s after its time",
        late.as_secs_f64()
    ));
}

/// The node drained of `app`'s pods, as before work on its machine: it is closed, and they
/// are told to end. It is open again at once, as another node would be all the time, so
/// that the next pod starts while the last still ends.
async fn drained(app: &str) {
    let node = kubectl("shop", &["get", "nodes", "-o", "name"]);
    let node = node.trim().trim_start_matches("node/").to_string();
    let there = pods("shop", app);
    let of = format!("--pod-selector=app.kubernetes.io/name={app}");
    let drains = Command::new("kubectl")
        .args(["drain", &node, &of, "--ignore-daemonsets"])
        .spawn();
    let mut drains = drains.expect("kubectl runs");
    until(&format!("{app} is told to end"), async || {
        pods("shop", app).is_disjoint(&there).then_some(())
    })
    .await;
    kubectl("shop", &["uncordon", &node]);
    let ended = tokio::task::spawn_blocking(move || drains.wait()).await;
    assert!(
        ended.expect("ran").expect("waited for").success(),
        "drained"
    );
}

/// Why (788): a node is drained while an aggregate is away whose alarms have gone off. The
/// scheduler's pod there cannot tell it and ends, and beside it the next one stands
/// already. These orders record nothing more by themselves, so what the old pod leaves is
/// told by the pod that stands, or by nobody. Nobody restarts anything here.
#[tokio::test(flavor = "multi_thread")]
async fn alarms_whose_target_is_away_as_their_node_is_drained_all_go_off() {
    const ORDERS: std::ops::Range<u32> = 8100..8120;
    let cluster = Cluster::with_new(&[SCHEDULER]).await;
    let time = TokioTime::new();
    let pay_by = time.now() + Duration::from_secs(30);
    for n in ORDERS {
        cluster.callers.is_to_pay_by(n, pay_by).await;
    }
    until("the alarms are set", async || {
        (alarms_set() == ORDERS.len()).then_some(())
    })
    .await;
    scaled("shop", "deployment/agg-order", 0).await;
    assert!(
        time.now() < pay_by,
        "the orders went too late to show anything"
    );
    until("the alarms went off", async || {
        (alarms_set() == 0).then_some(())
    })
    .await;
    drained(SCHEDULER).await;
    scaled("shop", "deployment/agg-order", 1).await;
    for n in ORDERS {
        let lapsed = async || {
            let events = cluster.callers.events(n).await?;
            (events.len() > 1).then_some(())
        };
        until(&format!("order {n} lapses"), lapsed).await;
    }
    // Time for the look of a pod that stands to come round once more.
    tokio::time::sleep(Duration::from_secs(25)).await;
    for n in ORDERS {
        let events = async || cluster.callers.events(n).await;
        let events = until("the order is read", events).await;
        assert_eq!(
            events,
            ["shop.v1.PaymentAwaited", "shop.v1.OrderLapsed"],
            "order {n}, once"
        );
    }
    cluster.no_dead_letter().await;
    cluster.shown(&format!(
        "{} alarms that went off while their orders were away, and the scheduler's node \
         drained then: each order lapsed once, and nobody restarted anything",
        ORDERS.len()
    ));
}

/// What the printer said so far: how often it began each receipt, by its text; and how
/// many it was asked about that it had printed, which are those of a copy that died, or
/// was replaced, before it heard that they were.
fn receipts() -> (BTreeMap<String, usize>, usize) {
    let log = kubectl("default", &["logs", "deployment/printer"]);
    let (mut begun, mut known) = (BTreeMap::new(), BTreeSet::new());
    for line in log.lines() {
        let mut words = line.splitn(3, ' ');
        match (words.next(), words.next(), words.next()) {
            (Some("begins"), Some(_), Some(receipt)) => {
                *begun.entry(receipt.to_string()).or_default() += 1;
            }
            (Some("asked"), Some(number), Some("yes")) => drop(known.insert(number.to_string())),
            _ => {}
        }
    }
    (begun, known.len())
}

/// Why (HANDLER-ACT-001, HANDLER-ACT-002): what is done outside cannot be taken back. Two
/// pods share the receipts, and one dies with the printer at work on some of its own:
/// each customer has his receipt, and none has two.
#[tokio::test(flavor = "multi_thread")]
async fn a_reactor_killed_as_it_acts_repeats_none() {
    let cluster = Cluster::open().await;
    cluster.callers.receives("rug", 1_000_000).await;
    let pods = pods("shop", REACTOR);
    assert_eq!(pods.len(), 2, "two copies");
    let (_, known) = receipts();
    // A receipt takes the printer two seconds, so some are in print all the while.
    let pod = pods.first().expect("one").clone();
    let mut killing = None;
    let mut wanted = BTreeSet::new();
    let mut n = 6000;
    while killing
        .as_ref()
        .is_none_or(|kill: &tokio::task::JoinHandle<()>| !kill.is_finished())
    {
        cluster.callers.orders(n, "rug", n).await;
        wanted.insert(format!("{n} of rug"));
        n += 1;
        if n == 6020 {
            let pod = pod.clone();
            killing = Some(tokio::task::spawn_blocking(move || kill(&[REACTOR, &pod])));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    killing.expect("begun").await.expect("killed");
    let died = Instant::now();
    // The other copy waits until the dead one's acts can be over: 70 s.
    let all = async || {
        let (begun, now) = receipts();
        (now > known && wanted.iter().all(|receipt| begun.contains_key(receipt))).then_some(now)
    };
    let mut now = None;
    while now.is_none() && died.elapsed() < Duration::from_secs(240) {
        now = all().await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let now = now.expect("every receipt is printed, and the dead copy's were asked about");
    let took = died.elapsed().as_secs();
    let (begun, _) = receipts();
    let twice: Vec<_> = begun.iter().filter(|(_, times)| **times > 1).collect();
    assert!(twice.is_empty(), "printed again: {twice:?}");
    cluster.no_dead_letter().await;
    cluster.shown(&format!(
        "one of two pods of the reactor killed among {} orders with receipts in print: {} of \
         its receipts asked about by a copy after it, within {took}s, and of all {} receipts \
         of this test none lost and 0 printed twice",
        wanted.len(),
        now - known,
        begun.len(),
    ));
}

/// Why (747, C-1297, C-1298): a payment that is lost or booked twice is money. The bank does
/// not answer for a while, both programs of the ingester's pod are killed, the orders' pod is
/// away, and at last the bank says all of it again.
#[tokio::test(flavor = "multi_thread")]
async fn each_payment_is_recorded_once_whatever_is_away() {
    let cluster = Cluster::with_new(&[INGESTER]).await;
    let pays = async |orders: std::ops::RangeInclusive<u32>| {
        for n in orders {
            cluster.is_paid(n).await;
        }
    };
    pays(9001..=9010).await;
    cluster.each_is_paid_once(9001..=9010).await;
    cluster.bank.is_closed(true).await.expect("told");
    pays(9011..=9020).await;
    // Its program stays, and asks again until that is back.
    until("the ingester's program finds the bank closed", async || {
        let log = kubectl("shop", &["logs", &format!("deployment/{INGESTER}")]);
        (log.contains("the bank does not answer")).then_some(())
    })
    .await;
    cluster.bank.is_closed(false).await.expect("told");
    cluster.each_is_paid_once(9011..=9020).await;
    assert_eq!(restarts(INGESTER), 0, "nothing of its pod has ended");

    scaled("shop", "deployment/agg-order", 0).await;
    pays(9021..=9030).await;
    killed(INGESTER);
    pays(9031..=9040).await;
    scaled("shop", "deployment/agg-order", 1).await;
    cluster.each_is_paid_once(9021..=9040).await;

    pays(9001..=9041).await;
    // The last on the statement, so all before it were read again.
    cluster.each_is_paid_once([9041]).await;
    cluster.each_is_paid_once(9001..=9040).await;
    cluster.no_dead_letter().await;
    cluster.shown(&format!(
        "41 payments of a bank's statement, the bank closed for a while, the ingester's pod \
         killed, the orders' away, and 40 of them said twice: each recorded once; the \
         ingester's programs started anew {} times",
        restarts(INGESTER),
    ));
}

/// What the broker holds for applications: its streams, or its queues.
fn names(broker: &str) -> Vec<String> {
    if broker == "nats" {
        let at = "/api/v1/namespaces/default/pods/nats-0:8222/proxy/jsz?streams=true";
        let said = kubectl("default", &["get", "--raw", at]);
        // Its account has a name in this too, NATS's own for the only one.
        let names = said.lines().filter_map(|line| {
            let name = line.trim().strip_prefix("\"name\": \"")?;
            name.split('"').next().filter(|name| *name != "$G")
        });
        // A stream is called so in capitals.
        return names.map(str::to_lowercase).collect();
    }
    let list = ["exec", "rabbitmq-0", "--", "rabbitmqctl", "--quiet"];
    let of = ["list_queues", "name", "--no-table-headers"];
    let queues = kubectl("default", &[&list[..], &of[..]].concat());
    queues.lines().map(str::to_string).collect()
}

/// Why (ruling 775): two installations of one release name share a broker, and neither may
/// take the other's events. All that the broker holds for this one says the namespace too.
#[tokio::test(flavor = "multi_thread")]
async fn all_on_the_broker_is_named_after_the_namespace_and_the_release() {
    let cluster = Cluster::open().await;
    let names = names(&cluster.broker);
    let ours = |name: &String| name.split('.').next() == Some("shop_shop");
    assert!(!names.is_empty() && names.iter().all(ours), "{names:?}");
    cluster.shown(&format!("on the broker: {names:?}"));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_order_is_reserved() {
    let cluster = Cluster::open().await;
    cluster.callers.receives("lamp", 5).await;
    cluster.callers.orders(1, "lamp", 3).await;
    cluster.reserved("lamp", &[3]).await;
    cluster.shown("3 of 5 lamps ordered, and the projector shows them reserved");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_short_order_is_told() {
    let cluster = Cluster::open().await;
    cluster.callers.receives("lantern", 2).await;
    cluster.callers.orders(2, "lantern", 4).await;
    let told = async || (cluster.callers.events(2).await).filter(|events| events.len() > 1);
    assert_eq!(until("the order is told", told).await, [PLACED, SHORT]);
    cluster.reserved("lantern", &[]).await;
    cluster
        .shown("4 lanterns ordered where 2 are: the stock refuses, and the order's stream says so");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_policy_handles_each_order_once() {
    let cluster = Cluster::with_new(&[POLICY]).await;
    cluster.callers.receives("chair", 1000).await;
    for n in 11..=30 {
        cluster.callers.orders(n, "chair", n).await;
        if n == 20 {
            killed(POLICY);
        }
    }
    let wanted: Vec<u32> = (11..=30).collect();
    cluster.reserved("chair", &wanted).await;
    let again = async || (restarts(POLICY) >= 3).then_some(());
    until("all three of its programs are started anew", again).await;
    cluster.no_dead_letter().await;
    cluster.shown(
        "the policy's pod killed among 20 orders, and started anew: each order reserved once",
    );
}

/// Why: a machine that dies, or runs out of memory, tells no program to finish. An order
/// that the shop has accepted is accepted, whatever ends then. The broker is stopped so
/// that some are stored and not published at that moment for certain: with it there, the
/// moment is so short that a kill among 400 orders missed it.
#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_killed_among_orders_loses_none() {
    let cluster = Cluster::with_new(&["agg-order"]).await;
    cluster.callers.receives("desk", 1_000_000).await;
    let wanted: Vec<u32> = (5001..=5060).collect();
    for n in &wanted {
        match n {
            5021 => cluster.broker_scaled(0).await,
            5041 => {
                killed("agg-order");
                cluster.broker_scaled(1).await;
            }
            _ => {}
        }
        cluster.callers.orders(*n, "desk", *n).await;
    }
    cluster.reserved("desk", &wanted).await;
    assert!(
        restarts("agg-order") >= 3,
        "all three of its programs were killed"
    );
    cluster.no_dead_letter().await;
    cluster.shown(
        "the orders' pod killed among 60 orders, 20 of them not published yet, and started \
         anew: each reserved once",
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_order_waits_for_the_broker() {
    let cluster = Cluster::open().await;
    cluster.callers.receives("table", 1000).await;
    cluster.broker_scaled(0).await;
    cluster.callers.orders(31, "table", 7).await;
    assert_eq!(cluster.callers.events(31).await.expect("read"), [PLACED]);
    tokio::time::sleep(Duration::from_secs(3)).await;
    let early = cluster.callers.reservations("table").await.expect("read");
    assert!(early.is_empty(), "reserved without the broker");
    cluster.broker_scaled(1).await;
    cluster.reserved("table", &[7]).await;
    cluster.no_dead_letter().await;
    cluster.shown("an order accepted while the broker was stopped, and reserved once it was back");
}

/// `helm upgrade`, which replaces every pod; whether it went well.
fn released() -> bool {
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/deploy-shop.sh");
    let release = Command::new(script).arg("upgrade").status();
    release.expect("the script runs").success()
}

/// Beside each order `n` of the release a payment is said for the order of this and `n`.
const PAID_IN_RELEASE: u32 = 1_000_000;

#[tokio::test(flavor = "multi_thread")]
async fn a_release_under_load_loses_nothing() {
    let cluster = Cluster::open().await;
    const ITEMS: [&str; 4] = ["sofa", "bench", "stool", "shelf"];
    let components = [
        "agg-order",
        "agg-stock",
        POLICY,
        PROJECTOR,
        REACTOR,
        INGESTER,
    ];
    let running = || components.map(|component| pods("shop", component));
    let before = running();
    for item in ITEMS {
        cluster.callers.receives(item, 10_000_000).await;
    }
    let endings = Endings::watched();
    let release = tokio::task::spawn_blocking(released);
    // Orders before, all through, and after it.
    let mut ordered: BTreeMap<&str, Vec<u32>> = BTreeMap::new();
    let (mut n, mut after, mut longest) = (100, 0, Duration::ZERO);
    while after < 20 {
        let item = ITEMS[n as usize % ITEMS.len()];
        let asked = Instant::now();
        cluster.callers.orders(n, item, n).await;
        longest = longest.max(asked.elapsed());
        cluster.is_paid(PAID_IN_RELEASE + n).await;
        ordered.entry(item).or_default().push(n);
        n += 1;
        after += u32::from(release.is_finished());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(release.await.expect("ran"), "the release went well");
    let over = Instant::now();
    for (item, wanted) in &ordered {
        cluster.reserved(item, wanted).await;
        for n in wanted {
            // The connection kept to an old pod may end in the moment of a read, which is then
            // lost with it, and asked again.
            let read = async || cluster.callers.events(*n).await;
            assert_eq!(until("the order is read", read).await, [PLACED], "{n}");
        }
    }
    let caught_up = over.elapsed();
    // Both copies of the ingester read the statement for a moment. The one that is second is
    // started again, which Kubernetes takes its time for.
    let paid = PAID_IN_RELEASE + 100..PAID_IN_RELEASE + n;
    cluster.each_is_paid_once(paid).await;
    for (before, after) in before.iter().zip(running()) {
        assert!(
            before.is_disjoint(&after),
            "replaced: {before:?}, {after:?}"
        );
    }
    cluster.no_dead_letter().await;
    // Less than either broker takes to give up a copy, or holds back what one gave back.
    assert!(caught_up < Duration::from_secs(20), "{caught_up:?}");
    // A call that goes to a pod that is gone is not refused: it waits for a minute.
    assert!(longest < Duration::from_secs(10), "one took {longest:?}");
    let endings = endings.all().await;
    let ended = *endings.values().max().expect("the old pods were watched");
    // One whose coordinator is not told to drain has its program wait for that until the
    // time that Kubernetes gives it is up, and is then killed: 50 s here.
    assert!(ended < Duration::from_secs(20), "{endings:?}");
    let (count, longest) = (n - 100, longest.as_millis());
    let caught_up = caught_up.as_secs();
    cluster.shown(&format!(
        "every pod replaced by a release under {count} orders, none of which waited longer \
         than {longest} ms: all reserved within {caught_up}s of it, each once, every stream \
         shown in its order, as many payments each recorded once, no dead letter, and each old pod gone within {}s",
        ended.as_secs(),
    ));
}

/// How many alerts of an event that waits the policy's coordinator has given.
fn alerts() -> usize {
    let container = ["--container", "coordinator"];
    let log = ["logs", "deployment/policy-order-stock"];
    let log = kubectl("shop", &[&log[..], &container[..]].concat());
    let is_alert = |line: &&str| line.starts_with("ERROR") && line.contains("outcome=\"held\"");
    log.lines().filter(is_alert).count()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_order_waits_for_the_stock() {
    let cluster = Cluster::with_new(&[POLICY]).await;
    cluster.callers.receives("clock", 1000).await;
    scaled("shop", "deployment/agg-stock", 0).await;
    let (away, earlier) = (Instant::now(), alerts());
    cluster.callers.orders(50, "clock", 9).await;
    // One more alert than before says that the quick tries are spent.
    let alerted = async || (alerts() > earlier).then_some(());
    until("the policy's coordinator alerts", alerted).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let away = away.elapsed().as_secs();
    cluster.no_dead_letter().await;
    assert_eq!(cluster.callers.events(50).await.expect("read"), [PLACED]);
    // What waits is the broker's, or it would be lost with the policy's memory of it. Over
    // RabbitMQ this would take the queue's one delay, over a minute.
    let and_killed = cluster.broker == "nats";
    if and_killed {
        killed(POLICY);
    }
    scaled("shop", "deployment/agg-stock", 1).await;
    cluster.reserved("clock", &[9]).await;
    cluster.no_dead_letter().await;
    cluster.shown(&format!(
        "an order whose stock was away for {away}s, past the quick tries{}: it waited, was \
         reserved once the stock was back, no dead letter",
        match and_killed {
            true => ", and whose policy's pod was killed meanwhile",
            false => "",
        }
    ));
}

/// `statement` asked of the order's database: its one answer.
fn order_database(statement: &str) -> String {
    let psql = ["exec", "postgres-0", "--", "psql", "--username", "postgres"];
    let asked = [&psql[..], &["--dbname", "agg-order", "--tuples-only"]].concat();
    let asked = [
        &asked[..],
        &["--no-align", "--quiet", "--command", statement],
    ]
    .concat();
    kubectl("default", &asked).trim().to_string()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The first event of order `n` as it would have been stored in the old form.
fn stored_long_ago(n: u32) {
    let at = format!("root = '\\x{}'", hex(&id(n).value));
    let page = order_database(&format!(
        "SELECT encode(page, 'hex') FROM events WHERE {at} AND sequence = 0"
    ));
    let bytes = (0..page.len()).step_by(2);
    let page: Vec<u8> = bytes
        .map(|at| u8::from_str_radix(&page[at..at + 2], 16).expect("hex"))
        .collect();
    let old = hex(&of_long_ago(&page));
    order_database(&format!(
        "UPDATE events SET page = '\\x{old}' WHERE {at} AND sequence = 0"
    ));
    order_database(&format!("DELETE FROM snapshots WHERE {at}"));
}

/// Whether the order's pod is ready, and whether its coordinator's container is.
fn readiness() -> (bool, bool) {
    let of = "app.kubernetes.io/name=agg-order";
    let what = "jsonpath={.items[*].status.conditions[?(@.type==\"Ready\")].status} \
                {.items[*].status.initContainerStatuses[?(@.name==\"coordinator\")].ready}";
    let read = kubectl("shop", &["get", "pods", "--selector", of, "-o", what]);
    let (pod, coordinator) = read.trim().split_once(' ').expect("one pod");
    (pod == "True", coordinator == "true")
}

/// Why: an upcaster is a program like any other, and ends. The coordinator could go on
/// without it; Kubernetes takes no pod for ready of which a container does not run, and
/// sends it no orders. Whoever runs one copy must know that, and that it passes by itself
/// with no order lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_pod_whose_upcaster_was_killed_is_ready_once_it_is_back() {
    let cluster = Cluster::with_new(&["agg-order"]).await;
    cluster.callers.receives("vase", 1000).await;
    cluster.callers.orders(60, "vase", 1).await;
    stored_long_ago(60);
    // Its programs know the order as it was.
    killed("agg-order");
    let read = async || cluster.callers.events(60).await;
    assert_eq!(until("the old order is read", read).await, [PLACED]);
    // Kubernetes starts a program at once the first time, which may be too quick to be
    // seen, and later the next one: again, then.
    let mut kills = 0;
    let unready = loop {
        assert!(kills < 5, "the pod was ready all the time");
        kill(&["agg-order", "", "upcaster"]);
        kills += 1;
        let began = Instant::now();
        let seen = async || {
            let (pod, coordinator) = readiness();
            (!pod && coordinator).then_some(true)
        };
        let seen = tokio::time::timeout(Duration::from_secs(4), until("unready", seen)).await;
        if seen.is_ok() {
            break began;
        }
        until("the pod is ready", async || readiness().0.then_some(())).await;
    };
    cluster.callers.orders(61, "vase", 2).await;
    until("the pod is ready", async || readiness().0.then_some(())).await;
    let unready = unready.elapsed().as_secs();
    let read = async || cluster.callers.events(60).await;
    assert_eq!(until("the old order is read", read).await, [PLACED]);
    cluster.reserved("vase", &[1, 2]).await;
    cluster.no_dead_letter().await;
    cluster.shown(&format!(
        "the orders' upcaster killed, the {kills}. time: the pod was not ready for {unready}s \
         though its coordinator was, then ready by itself; an order given meanwhile was \
         accepted, and one of an old form read"
    ));
}

/// How often `container` of the order's pod was started again.
fn restarts_of(container: &str) -> u32 {
    let list = match container {
        "component" => "containerStatuses",
        _ => "initContainerStatuses",
    };
    let what =
        format!("jsonpath={{.items[*].status.{list}[?(@.name==\"{container}\")].restartCount}}");
    let of = "app.kubernetes.io/name=agg-order";
    let read = kubectl("shop", &["get", "pods", "--selector", of, "-o", &what]);
    read.trim().parse().expect("a count of one pod")
}

/// Why (C-2561): a program that hangs keeps its connection, so Kubernetes, which sees only
/// that it runs, would leave it so for ever. It restarts the one that hangs, soon, and
/// neither the coordinator nor the other program.
// @spec C-2560, C-2561, C-2563
#[tokio::test(flavor = "multi_thread")]
async fn a_program_that_hangs_is_restarted() {
    let cluster = Cluster::with_new(&["agg-order"]).await;
    cluster.callers.receives("mat", 1000).await;
    let all = || ["component", "upcaster", "coordinator"].map(restarts_of);
    let mut took = Vec::new();
    for (n, hung) in [(70, 0), (71, 1)] {
        let before = all();
        on_the_node("hang", &["agg-order", "", ["component", "upcaster"][hung]]);
        let began = Instant::now();
        let again =
            async || (restarts_of(["component", "upcaster"][hung]) > before[hung]).then_some(());
        until("the program that hangs is started anew", again).await;
        took.push(began.elapsed().as_secs());
        until("the pod is ready", async || readiness().0.then_some(())).await;
        cluster.callers.orders(n, "mat", n).await;
        let mut wanted = before;
        wanted[hung] += 1;
        assert_eq!(all(), wanted, "it alone");
    }
    cluster.reserved("mat", &[70, 71]).await;
    cluster.no_dead_letter().await;
    cluster.shown(&format!(
        "the orders' program held still, then its upcaster: Kubernetes started each anew, \
         and nothing beside it, after {took:?}s, and the orders that followed were reserved"
    ));
}
