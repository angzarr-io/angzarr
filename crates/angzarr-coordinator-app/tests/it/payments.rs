//! The shop's ingester in a pod of its own: its program reads the bank's statement and
//! hands each payment to the coordinator beside it, over their socket, which records it on
//! its order, in another pod. What ends here is a real process, and each is started again as
//! Kubernetes does.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use angzarr_component_serve::coordinator;
use angzarr_component_serve_app::bank::Bank;
use angzarr_component_serve_app::descriptors;
use angzarr_component_serve_app::domain::shop::v1::{
    AggregateRoot as _, BankPaymentsClient, OrderRoot,
};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::dead_letter_queue_service_client::DeadLetterQueueServiceClient;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::ingest_service_client::IngestServiceClient;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::readiness_admin_service_client::ReadinessAdminServiceClient;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::replayed_dead_letter::Outcome;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::stream_admin_service_client::StreamAdminServiceClient;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::suspension_admin_service_client::SuspensionAdminServiceClient;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    DiscardDeadLetterRequest, EndStreamRequest, GetComponentReadinessRequest, IngestRequest,
    ListDeadLettersRequest, PositionRequest, ReplayDeadLettersRequest, ResumeSuspensionRequest,
    replay_dead_letters_request,
};
use angzarr_embedded::angzarr_router::cpb::{self, CommandHandlerService};
use angzarr_embedded::v1::{
    AngzarrDeadLetter, DeleteStreamRequest, DeliveryOutcome, ReadinessCondition,
};
use angzarr_embedded::{
    BoxFuture, CodedError, Deadline, GeneratedDescriptors as _, Misconfigured, Registry, pack,
};
use angzarr_proto_status::from_status;
use tokio::net::{TcpListener, TcpStream};
use tonic::Code;

use crate::callers::{id, order};
use crate::ports::free;
use crate::program::{Lines, Program, channel, until};
use crate::world::{Broker, PAYMENTS, World, program};

const PAID: &str = "shop.v1.OrderPaid";
const ENDED: &str = "io.angzarr.v1.StreamEnded";

/// A second copy of the ingester's pod.
const ANOTHER: &str = "ingester-bank-payments-b";

/// The shop with its ingester, and the bank that this one reads.
struct Shop {
    world: World,
    bank: Bank,
    at: SocketAddr,
    _runs: Program,
}

/// The bank's program, which is asked at `at`, where nothing is paid yet.
pub async fn bank(at: SocketAddr) -> (Program, Bank) {
    let mut command = program("bank");
    let command = command.env("BANK_LISTEN", at.to_string());
    let runs = Program::started(command, &Lines::default());
    let bank = Bank::at(at.to_string());
    until("the bank opens", async || bank.after(None).await.ok()).await;
    (runs, bank)
}

impl Shop {
    async fn open(name: &str) -> Shop {
        // Both builds are tested with one database server beneath them.
        let build = if cfg!(feature = "delete") { "d" } else { "o" };
        let at = free();
        let (runs, bank) = bank(at).await;
        let world = World::open(&format!("{name}_{build}"), Broker::nats()).await;
        let mut shop = Shop {
            world,
            bank,
            at,
            _runs: runs,
        };
        shop.adds(PAYMENTS).await;
        shop
    }

    /// The ingester's pod `pod`.
    async fn adds(&mut self, pod: &'static str) {
        let told = vec![("BANK", self.at.to_string())];
        self.world.adds(pod, PAYMENTS, told).await;
    }

    /// The bank says that order `n` was paid, by a payment of the order's own number.
    async fn is_paid(&self, n: u32) {
        self.is_paid_by(&format!("t-{n}"), n).await;
    }

    async fn is_paid_by(&self, payment: &str, n: u32) {
        let order = id(n);
        let paid = self.bank.is_paid(payment, &order, n);
        paid.await.expect("the bank is told");
    }

    /// How often `line` was written in the ingester's pods.
    fn wrote(&self, line: &str) -> usize {
        let lines = self.world.ingester.all();
        lines.iter().filter(|written| *written == line).count()
    }

    /// Waits until the ingester's program was told that payment `n` is saved.
    async fn has_taken(&mut self, n: u32) {
        let taken = format!("taken t-{n}");
        until(&taken.clone(), async || {
            self.world.tended(PAYMENTS);
            (self.wrote(&taken) > 0).then_some(())
        })
        .await;
    }

    /// Waits until order `n` has events, the pods of the ingester kept running: their names.
    async fn recorded(&mut self, n: u32) -> Vec<String> {
        until(&format!("order {n} is paid"), async || {
            self.world.tended(PAYMENTS);
            let events = self.world.callers.events(n).await;
            events.filter(|events| !events.is_empty())
        })
        .await
    }

    /// Nothing more comes for any of `orders`: each has been paid, and once.
    async fn each_is_paid_once(&mut self, orders: impl IntoIterator<Item = u32>) {
        let mut found = BTreeMap::new();
        for n in orders {
            found.insert(n, self.recorded(n).await);
        }
        for (n, recorded) in found {
            assert_eq!(recorded, [PAID], "order {n}");
            let again = self.world.callers.events(n).await;
            assert_eq!(again.expect("read"), [PAID], "order {n}, a moment later");
        }
    }
}

/// C-2519: the ingester's own program hands in, over the socket that its coordinator has for
/// it; whoever reaches the pod's ports finds nothing there to hand in to. No broker is given
/// to the pod, and none runs; nor does one that is given and away hold it up.
///
/// Why: whoever could call could move the feed past payments that nobody then ever reads.
/// And a shop whose broker is away must still hear what was paid.
// @spec C-2519
#[tokio::test(flavor = "multi_thread")]
async fn only_its_own_program_hands_in_and_no_broker_is_needed() {
    let mut shop = Shop::open("payments_own").await;
    shop.world.broker.kill();
    shop.is_paid(1).await;
    assert_eq!(shop.recorded(1).await, [PAID]);
    let given = ("ANGZARR_EVENT_BUS_URL", shop.world.broker.url());
    shop.world.settings.push(given);
    shop.world.kill(PAYMENTS);
    shop.world.start(PAYMENTS);
    shop.world.stands(PAYMENTS).await;
    shop.is_paid(2).await;
    assert_eq!(shop.recorded(2).await, [PAID]);

    let [ordinary, management, drained] = shop.world.ports(PAYMENTS);
    for at in [ordinary, management, drained] {
        let mut elsewhere = IngestServiceClient::new(channel(at));
        let asked = elsewhere.position(PositionRequest::default()).await;
        let asked = asked.map(drop).expect_err("it is not there").code();
        let handed = elsewhere.ingest(IngestRequest::default()).await;
        let handed = handed.map(drop).expect_err("it is not there").code();
        if at != drained {
            assert_eq!([asked, handed], [Code::Unimplemented; 2], "{at}");
        }
    }
    assert!(shop.world.intake(PAYMENTS).exists());
    assert!(
        !shop.world.intake("order").exists(),
        "an aggregate has none"
    );
    shop.world.broker.start();
    shop.world.close().await;
}

/// A way to `broker`: where it begins, and how many connections go through it.
async fn way_to(broker: SocketAddr) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bound");
    let at = listener.local_addr().expect("bound");
    let open = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&open);
    tokio::spawn(async move {
        while let Ok((mut from, _)) = listener.accept().await {
            let open = Arc::clone(&counted);
            tokio::spawn(async move {
                let mut to = TcpStream::connect(broker).await.expect("the broker runs");
                open.fetch_add(1, Ordering::Relaxed);
                let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
                open.fetch_sub(1, Ordering::Relaxed);
            });
        }
    });
    (at, open)
}

/// Why: the chart gives every coordinator the broker's address. One of an ingester's that
/// kept the connection would alert whenever the broker is away, which is nothing to it.
#[tokio::test(flavor = "multi_thread")]
async fn an_ingesters_coordinator_lets_go_of_the_broker_that_it_is_given() {
    let mut shop = Shop::open("payments_lets_go").await;
    let broker = shop.world.broker.url();
    let broker = broker.trim_start_matches("nats://").parse();
    let (at, open) = way_to(broker.expect("an address")).await;
    let has = async |count: usize| {
        until(&format!("{count} connections"), async || {
            (open.load(Ordering::Relaxed) == count).then_some(())
        })
        .await;
    };
    let given = ("ANGZARR_EVENT_BUS_URL", format!("nats://{at}"));
    shop.world.settings.push(given);
    shop.world.loses(PAYMENTS);
    let lines = Lines::default();
    shop.world.replace_coordinator(PAYMENTS, &lines).await;
    // Nobody has said yet what it is beside.
    has(1).await;
    shop.world.stands(PAYMENTS).await;
    has(0).await;
    shop.world.close().await;
}

/// Why: that a program is an ingester's is known only once it is there. A coordinator that
/// was given no broker, as that of an ingester may be, or no socket, must then say what it
/// lacks, and not run as if it had it.
#[tokio::test(flavor = "multi_thread")]
async fn a_coordinator_that_lacks_what_its_component_needs_says_which_and_ends() {
    let mut shop = Shop::open("payments_lacks").await;
    let broker = shop.world.broker.url();
    for (component, settings, said) in [
        (
            "order",
            vec![("ANGZARR_EVENT_BUS_URL", String::new())],
            "ANGZARR_EVENT_BUS_URL is missing, or no address of a broker",
        ),
        (
            PAYMENTS,
            vec![
                ("ANGZARR_EVENT_BUS_URL", broker),
                ("ANGZARR_COORDINATOR_SOCKET", String::new()),
            ],
            "ANGZARR_COORDINATOR_SOCKET is \"\"",
        ),
    ] {
        shop.world.settings = settings;
        let lines = Lines::default();
        shop.world.replace_coordinator(component, &lines).await;
        until(
            &format!("{component}'s coordinator says {said}"),
            async || {
                let lines = lines.all();
                (lines.iter().any(|line| line.contains(said))).then_some(())
            },
        )
        .await;
        shop.world.kill(component);
        shop.world.settings.clear();
        shop.world.start(component);
        match component {
            PAYMENTS => shop.world.stands(component).await,
            _ => shop.world.works(component).await,
        }
    }
    shop.world.close().await;
}

/// Why (747, C-1297, C-1298): a payment that is lost or booked twice is money. Each of the two
/// programs dies at any moment, the order's pod is away for a while, and a bank sends a day
/// again; the shop must see none of it.
#[tokio::test(flavor = "multi_thread")]
async fn each_payment_is_recorded_once_whatever_dies() {
    let mut shop = Shop::open("payments_dies").await;
    for n in 1..=60 {
        shop.is_paid(n).await;
        match n {
            10 | 30 => shop.world.process(PAYMENTS).signalled(libc::SIGKILL),
            20 | 40 => shop.world.coordinates(PAYMENTS).signalled(libc::SIGKILL),
            _ => {}
        }
        shop.world.tended(PAYMENTS);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    shop.each_is_paid_once(1..=60).await;

    shop.world.kill("order");
    for n in 61..=70 {
        shop.is_paid(n).await;
    }
    shop.has_taken(70).await;
    shop.world.start("order");
    shop.each_is_paid_once(61..=70).await;

    for n in 1..=70 {
        shop.is_paid(n).await;
    }
    until("the bank's day is read again", async || {
        shop.world.tended(PAYMENTS);
        (shop.wrote("known t-70") > 0).then_some(())
    })
    .await;
    shop.each_is_paid_once(1..=70).await;
    shop.world.close().await;
}

/// Why (C-2514, C-2513): in a release two pods of the ingester stand at once. What the old
/// one had confirmed and not sent, no bank says again; the new one runs already, so its start
/// cannot find it. And both read one statement.
#[tokio::test(flavor = "multi_thread")]
async fn two_copies_for_a_moment_lose_nothing_and_book_nothing_twice() {
    let mut shop = Shop::open("payments_two").await;
    shop.adds(ANOTHER).await;
    let mut n = 0;
    until("one copy is told that the other was first", async || {
        n += 1;
        shop.is_paid(n).await;
        shop.world.tended(PAYMENTS);
        shop.world.tended(ANOTHER);
        let lines = shop.world.ingester.all();
        let moved = |line: &String| line.contains("ANGZARR_REASON_POSITION_MOVED");
        (n >= 20 && lines.iter().any(moved)).then_some(())
    })
    .await;
    shop.each_is_paid_once(1..=n).await;

    // The new one stands, and does not read.
    shop.world.loses(ANOTHER);
    shop.world.kill("order");
    for n in 101..=103 {
        shop.is_paid(n).await;
    }
    shop.has_taken(103).await;
    shop.world.kill(PAYMENTS);
    shop.world.start("order");
    for n in 101..=103 {
        let recorded = until("the copy that stands sends it", async || {
            let events = shop.world.callers.events(n).await;
            events.filter(|events| !events.is_empty())
        });
        assert_eq!(recorded.await, [PAID], "order {n}");
    }
    shop.world.start(PAYMENTS);
    shop.world.stands(PAYMENTS).await;
    shop.world.close().await;
}

/// Why: a pod is told to stop at every release. What its program hands in after that must not
/// be confirmed, what it handed in before must not be forgotten without a word, and the next
/// pod goes on with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_pod_that_is_told_to_stop_confirms_nothing_more_and_says_what_it_leaves() {
    let mut shop = Shop::open("payments_stop").await;
    let brief = ("ANGZARR_STOP_WITHIN", "2s".to_string());
    shop.world.settings.push(brief);
    shop.world.kill(PAYMENTS);
    shop.world.start(PAYMENTS);
    shop.world.stands(PAYMENTS).await;
    shop.world.kill("order");
    shop.is_paid(1).await;
    shop.has_taken(1).await;

    let before = shop.world.ingester.all().len();
    let mut drain = shop.world.drain(PAYMENTS);
    assert!(drain.ended().await.success(), "drained");
    let left = async || {
        let lines = shop.world.ingester.all().into_iter();
        let mut left = lines.filter(|line| line.contains("events that wait yet"));
        left.next()
    };
    let left = until("it says that it left something", left).await;
    assert!(left.trim_start().starts_with("WARN"), "{left}");
    shop.is_paid(2).await;
    let told = async || {
        let lines = shop.world.ingester.all().into_iter().skip(before);
        let mut told = lines.filter(|line| line.starts_with("Error: "));
        told.next()
    };
    let told = until("its program is told", told).await;
    assert!(told.contains("Unavailable"), "{told}");
    assert_eq!(shop.wrote("taken t-2"), 0, "nothing of it was saved");
    let refused = BankPaymentsClient::new(own_program(&shop.world, PAYMENTS));
    let refused = refused.record_paid(OrderRoot::of(id(3))).cents(3);
    refused.send("t-3").await.expect_err("it has stopped");

    shop.world.kill(PAYMENTS);
    shop.world.start(PAYMENTS);
    shop.world.start("order");
    shop.each_is_paid_once(1..=2).await;
    shop.world.close().await;
}

/// The coordinator of `pod` as its own program reaches it.
fn own_program(
    world: &World,
    pod: &str,
) -> impl angzarr_embedded::angzarr_proto_transport_distributed::v1::IngestService + Clone + use<> {
    coordinator(Some(world.intake(pod).into())).expect("a path")
}

/// The version that an order's rules have which declares none.
const RULES: &str = "0.0.0";

/// An order's logic that fails, until it is mended; then it records each payment.
struct Fails {
    mended: Arc<AtomicBool>,
}

impl CommandHandlerService for Fails {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        unreachable!("it is sent facts alone")
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        let answer = match self.mended.load(Ordering::Relaxed) {
            false => Err(CodedError::from_diagnostic(
                angzarr_embedded::angzarr_router::error::Code::Internal,
                &angzarr_embedded::DiagnosticToWire::to_wire(&Misconfigured::UnknownComponent {
                    component: "a bug of the order's".to_string(),
                }),
            )),
            true => Ok(cpb::RecordResponse {
                accepted: Some(cpb::Accepted {
                    events: vec![pack(
                        &angzarr_component_serve_app::wire::shop::v1::OrderPaid { cents: 1 },
                    )],
                    state: None,
                }),
                rules_version: RULES.to_string(),
                ..Default::default()
            }),
        };
        Box::pin(std::future::ready(answer))
    }
}

/// Order 1's logic has a bug: its payment is a dead letter of the ingester's, for which the
/// statement waits, and which is not to be thrown out. Mended, it is put back and all goes
/// on. A payment for an order that has ended is a dead letter that nothing waits for: it is
/// thrown out, and the bank may say it again for another order. And 128 orders that fail
/// suspend the ingester, until it is resumed.
///
/// Why (748 to 753): what cannot be recorded is money that somebody has to look for, on the
/// port where he looks for every other component's.
#[tokio::test(flavor = "multi_thread")]
async fn an_operator_finds_what_could_not_be_recorded_as_any_handlers() {
    let mut shop = Shop::open("payments_letters").await;
    let queue = Queue(shop.world.management(PAYMENTS));
    let mended = Arc::new(AtomicBool::new(false));
    shop.world.stand_in("order", failing(&mended));
    shop.is_paid(1).await;
    shop.is_paid(2).await;
    let letter = queue.one().await;
    shop.has_taken(2).await;
    let kept = queue.thrown_out(&letter).await.expect_err("the only copy");
    assert_eq!(kept.key, "ANGZARR_REASON_DEAD_LETTER_ONLY_COPY");
    assert_eq!(shop.world.callers.events(2).await.expect("read"), [""; 0]);
    mended.store(true, Ordering::Relaxed);
    queue.put_back(&letter).await;
    shop.each_is_paid_once(1..=2).await;

    ends(shop.world.management("order"), 2).await;
    shop.is_paid_by("t-of-2", 2).await;
    shop.is_paid(3).await;
    shop.each_is_paid_once([3]).await;
    let letter = queue.one().await;
    queue.thrown_out(&letter).await.expect("thrown out");
    assert_eq!(queue.all().await, []);
    shop.is_paid_by("t-of-2", 4).await;
    shop.each_is_paid_once([4]).await;
    let events = shop.world.callers.events(2).await;
    assert_eq!(events.expect("read"), [PAID, ENDED]);

    mended.store(false, Ordering::Relaxed);
    a_suspension_is_lifted(&mut shop, &mended).await;
    shop.world.close().await;
}

/// The three steps that an operator is told to take for a payment that no release will ever
/// let into its order, which has events: the order's stream is ended or deleted, the dead letter
/// is put back, which fails once more, and then it is thrown out. Before it is put back
/// it is not to be thrown out, though its stream is over; and afterwards the statement goes on with the payments that waited behind it.
///
/// Why: the reason that angzarr gives for refusing the throw-out says so, and so does
/// `/operations/` of the website. It is money, and each step is one that cannot be undone:
/// an operator who took them and still had a statement that stands would be lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_payment_that_no_release_lets_in_is_given_up_in_three_steps() {
    let mut shop = Shop::open("payments_given_up").await;
    let queue = Queue(shop.world.management(PAYMENTS));
    let (management, mended) = (shop.world.management("order"), Arc::default());
    shop.world.stand_in("order", failing(&mended));
    for (n, over, reason) in OVER {
        let behind = n + 1;
        mended.store(true, Ordering::Relaxed);
        shop.is_paid_by(&format!("earlier-{n}"), n).await;
        assert_eq!(shop.recorded(n).await, [PAID]);
        mended.store(false, Ordering::Relaxed);
        shop.is_paid(n).await;
        shop.is_paid(behind).await;
        shop.has_taken(behind).await;
        let letter = queue.one().await;

        match over {
            ENDED => ends(management, n).await,
            _ => deletes(management, n).await,
        }
        // The order's logic would take it now: that its stream is over is what stops it.
        mended.store(true, Ordering::Relaxed);
        let early = queue.thrown_out(&letter).await.expect_err("one step early");
        assert_eq!(early.key, "ANGZARR_REASON_DEAD_LETTER_ONLY_COPY");
        let waits = shop.world.callers.events(behind).await;
        assert_eq!(waits.expect("read"), [""; 0]);

        let Some(Outcome::FailedAgain(failed)) = queue.put_back(&letter).await else {
            panic!("its stream is over");
        };
        let why = format!("{failed:?}");
        assert!(why.contains(reason), "{why}");
        shop.each_is_paid_once([behind]).await;
        queue.thrown_out(&letter).await.expect("thrown out");
        assert_eq!(queue.all().await, []);
        let events = shop.world.callers.events(n).await.expect("read");
        assert_eq!(events.last().map(String::as_str), Some(over));
        assert_eq!(
            events.iter().filter(|event| *event == PAID).count(),
            usize::from(over == ENDED)
        );
    }
    shop.world.close().await;
}

/// The order's logic, which fails until `mended`.
fn failing(
    mended: &Arc<AtomicBool>,
) -> impl FnOnce(&mut Registry) -> Result<(), Misconfigured> + Send + 'static {
    let fails = Fails {
        mended: Arc::clone(mended),
    };
    |registry| {
        let order = descriptors::DESCRIPTORS.descriptor("order")?;
        registry.command_handler("order", fails, order)?;
        Ok(())
    }
}

/// The orders whose streams an operator has over, and what each ends with: the ordinary
/// program deletes nothing.
#[cfg(not(feature = "delete"))]
const OVER: [(u32, &str, &str); 1] = [(1, ENDED, "ANGZARR_REASON_STREAM_ENDED")];
#[cfg(feature = "delete")]
const OVER: [(u32, &str, &str); 2] = [
    (1, ENDED, "ANGZARR_REASON_STREAM_ENDED"),
    (
        11,
        "io.angzarr.v1.StreamDeleted",
        "ANGZARR_REASON_STREAM_DELETED",
    ),
];

/// The stream of order `n` deleted by an operator of the order's coordinator, `at` its port.
async fn deletes(at: SocketAddr, n: u32) {
    let request = DeleteStreamRequest {
        stream: Some(order(n)),
        request_id: Some(id(1_000_000 + n)),
        ..Default::default()
    };
    let deleted = StreamAdminServiceClient::new(channel(at))
        .delete_stream(request)
        .await;
    deleted.expect("deleted");
}

/// 128 orders whose payments cannot be recorded suspend the ingester whole, which takes in
/// all the same; mended and resumed, it sends what waited.
async fn a_suspension_is_lifted(shop: &mut Shop, mended: &AtomicBool) {
    let at = shop.world.management(PAYMENTS);
    let calls = BankPaymentsClient::new(own_program(&shop.world, PAYMENTS));
    for n in 1001..=1128 {
        let paid = calls.record_paid(OrderRoot::of(id(n))).cents(n);
        let taken = paid.send(&format!("w-{n}")).await.expect("taken in");
        assert_eq!(taken, DeliveryOutcome::Applied);
    }
    let suspended = async || {
        let request = GetComponentReadinessRequest {
            component: PAYMENTS.to_string(),
        };
        let mut readiness = ReadinessAdminServiceClient::new(channel(at));
        let stands = readiness.get_component_readiness(request).await;
        let stands = stands.expect("answered").into_inner().conditions;
        stands.contains(&ReadinessCondition::Suspended.into())
    };
    until("it is suspended", async || suspended().await.then_some(())).await;
    shop.is_paid(5).await;
    shop.has_taken(5).await;
    mended.store(true, Ordering::Relaxed);
    let whole = ResumeSuspensionRequest {
        component: PAYMENTS.to_string(),
        ..Default::default()
    };
    let mut suspensions = SuspensionAdminServiceClient::new(channel(at));
    let resumed = suspensions.resume_suspension(whole).await;
    resumed.expect("lifted");
    assert!(!suspended().await, "it goes on");
    shop.each_is_paid_once([5]).await;
}

/// The stream of order `n` ended by an operator of the order's coordinator, `at` its port.
async fn ends(at: SocketAddr, n: u32) {
    let end = EndStreamRequest {
        stream: Some(order(n)),
        request_id: Some(id(1_000_000 + n)),
        ..Default::default()
    };
    let ended = StreamAdminServiceClient::new(channel(at))
        .end_stream(end)
        .await;
    ended.expect("ended");
}

/// The ingester's dead letters, on its coordinator's management port.
struct Queue(SocketAddr);

impl Queue {
    async fn all(&self) -> Vec<AngzarrDeadLetter> {
        let its = ListDeadLettersRequest {
            handler: PAYMENTS.to_string(),
            ..Default::default()
        };
        let mut queue = DeadLetterQueueServiceClient::new(channel(self.0));
        let listed = queue.list_dead_letters(its).await;
        listed.expect("listed").into_inner().dead_letters
    }

    /// The only one, once there is one.
    async fn one(&self) -> AngzarrDeadLetter {
        let mut all = until("a dead letter", async || {
            Some(self.all().await).filter(|all| !all.is_empty())
        })
        .await;
        assert_eq!(all.len(), 1, "{all:?}");
        all.remove(0)
    }

    async fn thrown_out(&self, letter: &AngzarrDeadLetter) -> Result<(), CodedError> {
        let which = DiscardDeadLetterRequest { id: letter.id };
        let mut queue = DeadLetterQueueServiceClient::new(channel(self.0));
        let thrown_out = queue.discard_dead_letter(which).await;
        thrown_out.map(drop).map_err(|status| from_status(&status))
    }

    /// Put back, and what came of it.
    async fn put_back(&self, letter: &AngzarrDeadLetter) -> Option<Outcome> {
        let which = Some(replay_dead_letters_request::Which::Id(letter.id));
        let mut queue = DeadLetterQueueServiceClient::new(channel(self.0));
        let tried = queue.replay_dead_letters(ReplayDeadLettersRequest { which });
        let mut tried = tried.await.expect("begun").into_inner();
        let mut outcome = None;
        while let Some(told) = tried.message().await.expect("tried") {
            outcome = told.outcome;
        }
        outcome
    }
}
