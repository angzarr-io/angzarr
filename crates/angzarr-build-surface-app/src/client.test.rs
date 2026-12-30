//! The clients that the generator writes for the aggregates here, as an
//! application calls them: the same code to an application of this program and to
//! one of another, which is served over loopback gRPC as an embedded application
//! is. What compiles is tests/it/client.rs's; what a call hands on is
//! angzarr-embedded's.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_coordinator::{
    Allowlist, Arrival, BodyKind, Credential, Gate, Principal, Unauthenticated,
};
use angzarr_coordinator_grpc::{BoundEndpoint, Listener, Running, Server};
use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    Accepted, AcceptedSync, CommandResult, CommandSyncResult, HandleSyncRequest, RecordSyncRequest, command_result,
};
use angzarr_embedded::markup::{AggregateRoot as _, decode_message, type_url_of};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::diagnostic_arg::Value;
use angzarr_embedded::v1::handler_result::Outcome;
use angzarr_embedded::v1::{EventBook, command_page, Sequence, CommandBook, Cover, DeliveryOutcome, HandlerResult, ReferenceBook, Uuid};
use angzarr_embedded::{
    CodedError, CommandHandlerCoordinatorService, Deadline,
    KernelError, Recovery, Registry, Remote, SendOptions, Time, Timestamp,
};
use angzarr_embedded_host::{App, Exposure, Reach, RemoteCoordinator, TokioSpawn, TokioTime};
use angzarr_proto::v1::AngzarrReason::HandlerUnavailable;
use angzarr_embedded_serve::{ServedApp, edge, reads, serve};
use hyper_util::rt::TokioIo;
use tokio::sync::watch;
use tonic::transport::{Channel, Endpoint, Uri};

use crate::default_balances::{BalancePort, DefaultBalances};
use crate::domain::surface::alarms::v1::RecordAlarm;
use crate::domain::surface::v1::*;

/// Longer than any call here takes.
const LIMIT: Duration = Duration::from_secs(3600);

type Application = App<Arc<MemoryStore>>;

fn id(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

fn cover(aggregate: &str, root: Uuid) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root),
        edition: None,
    }
}

// ------------------------------------------------ the programs called

/// A time on which nothing passes, until it hurries: then a call's limit
/// ([`LIMIT`]) is over as soon as it is asked for.
#[derive(Default)]
struct Hurried(AtomicBool);

impl Time for Hurried {
    fn sleep(&self, span: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        match self.0.load(Ordering::SeqCst) && span == LIMIT {
            true => Box::pin(std::future::ready(())),
            false => Box::pin(std::future::pending()),
        }
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }
}

/// `registry` in an application, its aggregates reached from this machine.
async fn application(registry: Registry, time: Arc<dyn Time>) -> Arc<Application> {
    let reached = ["wallet", "market", "stock"].map(|aggregate| (aggregate, Reach::Loopback));
    let app = App::builder(Arc::new(MemoryStore::new()), registry, time)
        .spawn_on(Arc::new(TokioSpawn::current()))
        .exposed(Exposure::new(reached))
        .start();
    Arc::new(app.await.expect("the application starts"))
}

/// The wallet, its projector and the market.
fn shop() -> Registry {
    shop_writing_to(&BalancePort::default())
}

/// The shop, whose projector writes to `port`.
fn shop_writing_to(port: &BalancePort) -> Registry {
    let mut registry = Registry::new();
    let r = &mut registry;
    r.with(crate::adapters::Wallet(
        crate::default_wallet::DefaultWallet::default(),
    ))
    .unwrap();
    r.with(crate::adapters::Balances(DefaultBalances::writing_to(port)))
        .unwrap();
    r.with(crate::adapters::Market(
        crate::default_market::DefaultMarket,
    ))
    .unwrap();
    registry
}

/// A gate that lets a caller on this machine send what is sent here.
struct Everyone;

impl Gate for Everyone {
    type Identity = ();

    fn identify<'a>(
        &'a self,
        _: Arrival,
        _: Option<&'a Credential>,
    ) -> BoxFuture<'a, Result<Principal<()>, Unauthenticated>> {
        let commands = [
            type_url_of::<Open>(),
            type_url_of::<Hold>(),
            type_url_of::<Note>(),
            type_url_of::<Restock>(),
        ];
        let facts = [
            type_url_of::<Gift>(),
            type_url_of::<RecordSale>(),
            type_url_of::<RecordAlarm>(),
        ];
        let allowed = commands.iter().fold(Allowlist::none(), |allowed, url| {
            allowed.send(BodyKind::Command, url)
        });
        let allowed = facts
            .iter()
            .fold(allowed, |allowed, url| allowed.send(BodyKind::Fact, url));
        Box::pin(async move { Ok(Principal::new((), allowed)) })
    }

    fn owns(&self, _: &(), _: &Cover) -> bool {
        true
    }
}

/// `app` served on loopback, and a channel to it.
async fn served(app: &Arc<Application>) -> (Running, Channel) {
    let spawn = Arc::new(TokioSpawn::current());
    let time = Arc::new(TokioTime::new());
    let read = reads(MemoryStore::new(), app.exposure().clone(), app);
    let commands = ServedApp::new(Arc::clone(app));
    let edge = edge(commands, read, Everyone, spawn.clone(), time.clone());
    let listener = Listener::tcp("127.0.0.1:0".parse().unwrap()).declare(Arrival::Loopback);
    let server = Server::builder(spawn, time).listen(listener);
    let running = serve(server, edge).bind().await.expect("bound");
    let [BoundEndpoint::Tcp { addr, .. }] = running.bound().endpoints() else {
        panic!("one address")
    };
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).expect("an address");
    let channel = endpoint.connect().await.expect("connected");
    (running, channel)
}

/// `channel`'s coordinator of `aggregate`, waited for on `time`.
fn coordinator(
    aggregate: &str,
    channel: Channel,
    time: Arc<dyn Time>,
) -> RemoteCoordinator<Channel> {
    let client = CommandHandlerCoordinatorServiceClient::new(channel);
    RemoteCoordinator::new(aggregate, client, time)
}

/// A program that is not there: nothing can be connected to.
fn away() -> Channel {
    let nobody = tower::service_fn(|_: Uri| {
        let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
        std::future::ready(Err::<TokioIo<tokio::io::DuplexStream>, _>(refused))
    });
    Endpoint::from_static("http://away.invalid").connect_with_connector_lazy(nobody)
}

/// How a program is reached.
#[derive(Clone, Copy, Debug)]
enum Reached {
    Here,
    Elsewhere,
}

/// An application of the shop, and what calls it.
struct Program {
    app: Arc<Application>,
    calls: Arc<Calls>,
    /// Where the shop's projector writes.
    port: BalancePort,
    /// What each call's limit is measured on.
    time: Arc<Hurried>,
    _served: Option<Running>,
}

impl Program {
    async fn reached(by: Reached) -> Program {
        let time = Arc::<Hurried>::default();
        let port = BalancePort::default();
        let shop = shop_writing_to(&port);
        let (app, calls, served) = match by {
            Reached::Here => {
                let app = application(shop, time.clone()).await;
                (app.clone(), Calls::to(app), None)
            }
            Reached::Elsewhere => {
                let app = application(shop, Arc::new(TokioTime::new())).await;
                let (running, channel) = served(&app).await;
                let calls = Calls::to(coordinator("wallet", channel, time.clone()));
                (app, calls, Some(running))
            }
        };
        Program {
            app,
            calls,
            port,
            time,
            _served: served,
        }
    }

    /// Its limit an hour, said once for every call.
    fn client(&self) -> angzarr_embedded::markup::Client {
        angzarr_embedded::markup::Client::new(Arc::clone(&self.calls)).within(LIMIT)
    }

    fn wallet(&self) -> WalletClient {
        WalletClient::new(self.client())
    }

    fn market(&self) -> MarketClient {
        MarketClient::new(self.client())
    }

    /// How many events the wallet at `root` has.
    async fn recorded(&self, root: Uuid) -> usize {
        let stream = cover("wallet", root);
        self.app.events(&stream).await.expect("read").len()
    }

    /// The wallet at `root` opened with 100.
    async fn opened(&self, root: Uuid) -> WalletClient {
        let wallet = self.wallet();
        let call = wallet.open(WalletRoot::of(root.clone())).bonus(100);
        let opened = call.send(id(200)).await.expect("an answer");
        assert!(opened.accepted().is_some());
        wallet
    }
}

/// A coordinator as it is called: how often, and answered how often.
struct Calls {
    to: Box<dyn CommandHandlerCoordinatorService>,
    asked: Mutex<usize>,
    answered: watch::Sender<usize>,
}

impl Calls {
    fn to(to: impl CommandHandlerCoordinatorService + 'static) -> Arc<Calls> {
        Arc::new(Calls {
            to: Box::new(to),
            asked: Mutex::default(),
            answered: watch::Sender::default(),
        })
    }

    fn asked(&self) -> usize {
        *self.asked.lock().unwrap()
    }

    /// Once `times` calls have been answered, whatever the answer.
    async fn answered(&self, times: usize) {
        let mut answered = self.answered.subscribe();
        answered.wait_for(|n| *n >= times).await.expect("called");
    }

    fn call<'a, T: 'a>(
        &'a self,
        call: BoxFuture<'a, Result<T, CodedError>>,
    ) -> BoxFuture<'a, Result<T, CodedError>> {
        *self.asked.lock().unwrap() += 1;
        Box::pin(async move {
            let answer = call.await;
            self.answered.send_modify(|n| *n += 1);
            answer
        })
    }
}

impl CommandHandlerCoordinatorService for Calls {
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        self.call(self.to.handle(book, deadline))
    }

    fn handle_sync<'a>(
        &'a self,
        request: &'a HandleSyncRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        self.call(self.to.handle_sync(request, deadline))
    }

    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        self.call(self.to.record(book, deadline))
    }

    fn record_sync<'a>(
        &'a self,
        request: &'a RecordSyncRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        self.call(self.to.record_sync(request, deadline))
    }
}

/// `story` of an application of this program, then of one of another: the same
/// code, and the same answers (test 10).
async fn of_both<T>(story: impl AsyncFn(Program) -> T) {
    for by in [Reached::Here, Reached::Elsewhere] {
        println!("{by:?}");
        story(Program::reached(by).await).await;
    }
}

/// The status, key and args of `error`.
fn told(error: &KernelError) -> (String, Vec<(String, String)>) {
    let KernelError::Router(error) = error else {
        panic!("a call's failure: {error:?}")
    };
    (error.key.clone(), error.args.clone().into_iter().collect())
}

// ------------------------------------------------------------ the calls

/// Why (tests 1, 2 and 3): the caller acts on what the aggregate decided: on its
/// events and its refusals as the types it declares, and on the same command
/// sent twice as on one.
#[tokio::test]
async fn a_command_is_accepted_once_or_refused_by_type() {
    of_both(async |program: Program| {
        let wallet = program.opened(id(1)).await;
        for delivery in [DeliveryOutcome::Applied, DeliveryOutcome::Duplicate] {
            let hold = wallet.hold().wallet(id(1)).cents(30);
            let HoldAnswer::Accepted(accepted) = hold.send(id(2)).await.unwrap() else {
                panic!("it has 100")
            };
            assert_eq!(
                accepted.events().unwrap(),
                [WalletEvent::Held(Held { cents: 30 })]
            );
            assert_eq!(accepted.delivery(), delivery);
        }
        let hold = wallet.hold().wallet(id(1)).cents(80);
        match hold.send(id(3)).await.unwrap() {
            HoldAnswer::Refused(HoldRefuses::InsufficientFunds(why)) => assert_eq!(why.short, 10),
            other => panic!("it has 70: {other:?}"),
        }
        let closed = wallet.hold().wallet(id(9)).cents(1);
        let refused = closed.send(id(4)).await.unwrap();
        assert_eq!(refused.refused(), Some(&HoldRefuses::from(WalletClosed {})));
        assert_eq!(
            program.recorded(id(1)).await,
            3,
            "opened, its bonus and one hold"
        );
    })
    .await;
}

/// Why (the owner's "struct there too"): a whole message and a built one are one way of
/// sending. The same id sent in the other form is a repeat, a refusal is typed alike, and
/// options hold for both.
#[tokio::test]
async fn a_whole_message_is_the_one_that_is_built() {
    of_both(async |program: Program| {
        let wallet = program.opened(id(1)).await;
        let (built, whole) = (DeliveryOutcome::Applied, DeliveryOutcome::Duplicate);
        let hold = |cents| Hold {
            wallet: id(1),
            cents,
        };
        let first = wallet.hold().wallet(id(1)).cents(30).send(id(2)).await;
        let again = wallet.send(hold(30), id(2)).await;
        for (answer, delivery) in [(first, built), (again, whole)] {
            let answer = answer.unwrap();
            let accepted = answer.accepted().expect("it has 100");
            assert_eq!(accepted.delivery(), delivery);
        }
        let refused = wallet.send(hold(80), id(3)).await.unwrap();
        let short = HoldRefuses::from(InsufficientFunds { short: 10 });
        assert_eq!(refused.refused(), Some(&short));
        let stale = SendOptions::new(id(4)).expected_sequence(1);
        let (key, _) = told(&wallet.send_with(hold(1), stale).await.unwrap_err());
        assert_eq!(key, "ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH");

        let root = || WalletRoot::of(id(1));
        let first = wallet.gift(root()).cents(5).send("gift-1").await;
        let options = SendOptions::new("gift-1").wait_for(["projector-balances"]);
        let again = wallet
            .send_to_with(root(), Gift { cents: 5 }, options)
            .await;
        let other = wallet.send_to(root(), Gift { cents: 5 }, "gift-2").await;
        for (gifted, delivery) in [(first, built), (again, whole), (other, built)] {
            assert_eq!(gifted.unwrap().delivery(), delivery);
        }

        let market = program.market();
        let sale = || RecordSale {
            market: "north".to_string(),
            day: "monday".to_string(),
            till: 7,
            cents: 5,
        };
        for delivery in [built, whole] {
            let sold = market.send(sale(), None).await;
            assert_eq!(sold.unwrap().delivery(), delivery, "known by its parts");
        }
        let nowhere = Hold {
            wallet: Uuid::default(),
            cents: 1,
        };
        let (key, _) = told(&wallet.send(nowhere, id(5)).await.unwrap_err());
        assert_eq!(key, "ANGZARR_REASON_ROOT_FIELD_EMPTY");
    })
    .await;
}

/// Why (tests 4 and 7): a fact is recorded once by its sender's name for it, or,
/// where its author marked the parts of its id, by those: whatever it says
/// besides, a till that reports a day twice sold it once.
#[tokio::test]
async fn a_fact_is_recorded_once() {
    of_both(async |program: Program| {
        let wallet = program.wallet();
        for delivery in [DeliveryOutcome::Applied, DeliveryOutcome::Duplicate] {
            let gift = wallet.gift(WalletRoot::of(id(1))).cents(5);
            let accepted = gift.send("gift-1").await.unwrap();
            assert!(matches!(
                &accepted.events().unwrap()[..],
                [WalletEvent::Deposited(Deposited { cents: 5, .. })]
            ));
            assert_eq!(accepted.delivery(), delivery);
        }
        let market = program.market();
        let sale = |till: u32, cents| {
            let sale = market.record_sale().market("north").day("monday");
            sale.till(till).cents(cents).send(None)
        };
        for (till, cents, delivery, recorded) in [
            (7, 5, DeliveryOutcome::Applied, 5),
            (7, 6, DeliveryOutcome::Duplicate, 5),
            (8, 6, DeliveryOutcome::Applied, 6),
        ] {
            let accepted = sale(till, cents).await.unwrap();
            assert_eq!(
                accepted.events().unwrap(),
                [MarketEvent::SaleRecorded(SaleRecorded { cents: recorded })]
            );
            assert_eq!(accepted.delivery(), delivery);
        }
    })
    .await;
}

/// Why (test 5): a caller that decided on what it read says so, and is told if
/// that has gone by, or not, where the command commutes with what has happened.
/// One that says nothing is not held to anything.
#[tokio::test]
async fn a_sequence_gone_by_is_answered_as_the_command_declares() {
    of_both(async |program: Program| {
        let wallet = program.opened(id(1)).await;
        let hold = || wallet.hold().wallet(id(1)).cents(1);
        let on = |n, head| {
            SendOptions::new(id(n))
                .within(LIMIT)
                .expected_sequence(head)
        };
        let stale = hold().send_with(on(2, 1)).await;
        let (key, _) = told(&stale.unwrap_err());
        assert_eq!(key, "ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH");
        assert!(hold().send(id(3)).await.unwrap().accepted().is_some());

        let note = || wallet.note(WalletRoot::of(id(1)));
        for (n, head) in [(4, 3), (5, 3)] {
            let noted = note().send_with(on(n, head)).await;
            assert!(noted.unwrap().accepted().is_some(), "notes commute");
        }
    })
    .await;
}

/// Why (test 6): a caller that shows what a projector wrote waits for it, and is
/// told what each handler did, or why it cannot be.
#[tokio::test]
async fn the_handlers_named_are_waited_for() {
    of_both(async |program: Program| {
        let wallet = program.opened(id(1)).await;
        let gift = || wallet.gift(WalletRoot::of(id(1))).cents(5);
        let waiting = SendOptions::new("one")
            .within(LIMIT)
            .wait_for(["projector-balances"]);
        let gifted = gift().send_with(waiting).await.unwrap();
        let hold = wallet.hold().wallet(id(1)).cents(5);
        let waiting = SendOptions::new(id(2))
            .within(LIMIT)
            .wait_for(["projector-balances"]);
        let held = hold
            .send_with(waiting)
            .await
            .unwrap()
            .accepted()
            .expect("it has 105");
        for results in [gifted.results(), held.results()] {
            let [result] = results else {
                panic!("one was named: {results:?}")
            };
            assert_eq!(result.handler, "projector-balances");
            assert!(!matches!(result.outcome, None | Some(Outcome::Failed(_))));
        }
        let nobody = SendOptions::new("two")
            .within(LIMIT)
            .wait_for(["projector-of-none"]);
        let nobody = gift().send_with(nobody).await;
        let (key, args) = told(&nobody.unwrap_err());
        assert_eq!(key, "ANGZARR_REASON_SYNC_HANDLER_NOT_SUBSCRIBED");
        assert!(
            args.iter().any(|(_, value)| value == "projector-of-none"),
            "{args:?}"
        );
    })
    .await;
}

/// Why (test 6, C-0811): what was recorded was recorded, whatever a handler made
/// of it: its caller has the events, and beside them, as that handler's own
/// result, that it failed and by what. The others' are theirs.
#[tokio::test]
async fn a_handler_that_fails_is_told_of_beside_what_was_recorded() {
    of_both(async |program: Program| {
        program.port.fail.store(true, Ordering::SeqCst);
        let wallet = program.opened(id(1)).await;
        let gift = wallet.gift(WalletRoot::of(id(1))).cents(5);
        let waiting = SendOptions::new("one")
            .within(LIMIT)
            .wait_for(["projector-balances"]);
        let gifted = gift.send_with(waiting).await.expect("recorded");
        let deposited = gifted.events().unwrap();
        assert!(matches!(
            &deposited[..],
            [WalletEvent::Deposited(Deposited { cents: 5, .. })]
        ));

        let hold = wallet.hold().wallet(id(1)).cents(5);
        let waiting = SendOptions::new(id(2))
            .within(LIMIT)
            .wait_for(["projector-balances"]);
        let held = hold
            .send_with(waiting)
            .await
            .expect("recorded")
            .accepted()
            .expect("accepted");
        assert_eq!(
            held.events().unwrap(),
            [WalletEvent::Held(Held { cents: 5 })]
        );

        for results in [gifted.results(), held.results()] {
            let [HandlerResult { handler, outcome }] = results else {
                panic!("one was named: {results:?}")
            };
            assert_eq!(handler, "projector-balances");
            let Some(Outcome::Failed(why)) = outcome else {
                panic!("its port is down: {outcome:?}")
            };
            assert_eq!(why.code, "ANGZARR_REASON_SYNC_HANDLER_FAILED");
            let by = why.typed_args.iter().find(|arg| arg.name == "cause.cause");
            let own = Value::Text("surface-balances-down".to_string());
            assert_eq!(by.and_then(|arg| arg.value.clone()), Some(own), "{why:?}");
        }
    })
    .await;
}

/// Why (test 7): a field that is not there is the caller's mistake, named before
/// anything is sent. What may be left out is left out.
#[tokio::test]
async fn a_field_that_must_be_there_is_named_and_nothing_is_sent() {
    of_both(async |program: Program| {
        let market = program.market();
        let short = market.restock(MarketRoot::of(id(1))).call("a");
        let missing = short.send(id(1)).await.unwrap_err();
        let (key, args) = told(&missing);
        assert_eq!(key, "angzarr-embedded-wire-missing");
        let named = [
            ("field", "expected_sequence"),
            ("message", "surface.v1.Restock"),
        ];
        assert_eq!(
            args,
            named.map(|(name, value)| (name.to_string(), value.to_string()))
        );
        assert_eq!(missing.recovery(), Recovery::Business);
        assert_eq!(program.calls.asked(), 0);

        let restock = market.restock(MarketRoot::of(id(1))).call("a");
        let restock = restock.expected_sequence(1).correlation_id("c").wait_for(2);
        let accepted = restock.note("n".to_string()).send(id(1)).await;
        let restocked = Restocked {
            call: "a".to_string(),
            note: Some("n".to_string()),
            ..Restocked::default()
        };
        let restocked = [MarketEvent::Restocked(restocked)];
        assert_eq!(accepted.unwrap().events().unwrap(), restocked);
    })
    .await;
}

/// A coordinator that keeps the command it is given, and answers that nothing was
/// recorded.
#[derive(Default)]
struct Keeping(Mutex<Vec<CommandBook>>);

impl CommandHandlerCoordinatorService for Keeping {
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        self.0.lock().unwrap().push(book.clone());
        Box::pin(std::future::ready(Ok(CommandResult::default())))
    }

    fn handle_sync<'a>(
        &'a self,
        request: &'a HandleSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        assert_eq!(request.handlers, ["projector-shelves"]);
        let book = request.command.clone().expect("a command");
        self.0.lock().unwrap().push(book);
        Box::pin(std::future::ready(Ok(CommandSyncResult::default())))
    }

    fn record<'a>(
        &'a self,
        _: &'a ReferenceBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        unreachable!("a restocking is a command")
    }

    fn record_sync<'a>(
        &'a self,
        _: &'a RecordSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        unreachable!("a restocking is a command")
    }
}

/// Why (rulings 533, 534): what a message says is its author's, and what is said
/// about its sending angzarr's. A message with fields of the same names says its
/// own, sent either way, and neither is ever taken for the other.
#[tokio::test]
async fn a_field_is_never_taken_for_what_is_said_about_the_sending() {
    let keeping = Arc::<Keeping>::default();
    let market = MarketClient::new(Arc::clone(&keeping));
    let restock = || {
        let restock = market.restock(MarketRoot::of(id(1))).call("a");
        restock.expected_sequence(1).correlation_id("c").wait_for(2)
    };
    restock().send(id(1)).await.unwrap();
    let options = SendOptions::new(id(1))
        .within(LIMIT)
        .expected_sequence(7)
        .correlation_id(id(9))
        .wait_for(["projector-shelves"]);
    restock().send_with(options).await.unwrap();

    let sent = keeping.0.lock().unwrap().clone();
    let said = sent.into_iter().map(|book| {
        let page = book.page.expect("a page");
        let payload = page.payload.expect("a payload");
        let message = decode_message::<Restock>(&payload).expect("reads");
        let message = message.expect("a restocking");
        let own = (
            message.expected_sequence,
            message.correlation_id.clone(),
            message.wait_for,
        );
        assert_eq!(own, (1, "c".to_string(), 2));
        let Some(command_page::Provenance::Client(client)) = page.provenance else {
            panic!("a client's")
        };
        let expected = client
            .handling
            .and_then(|handling| handling.expected_sequence);
        (expected, page.correlation_id)
    });
    let said: Vec<_> = said.collect();
    let about = (Some(Sequence::at(7)), Some(id(9)));
    assert_eq!(said, [(None, None), about]);
}

/// Why (test 11, C-2145): an empty name would put every such message on one
/// stream.
#[tokio::test]
async fn an_empty_field_that_names_the_stream_is_refused_before_anything_is_sent() {
    of_both(async |program: Program| {
        let sale = program.market().record_sale().market("").day("monday");
        let sale = sale.till(1).cents(1).send(None).await.unwrap_err();
        let hold = program.wallet().hold().wallet(Uuid::default()).cents(1);
        let hold = hold.send(id(1)).await.unwrap_err();
        for (error, message, field) in [
            (sale, "surface.v1.RecordSale", "market"),
            (hold, "surface.v1.Hold", "wallet"),
        ] {
            let (key, args) = told(&error);
            assert_eq!(key, "ANGZARR_REASON_ROOT_FIELD_EMPTY");
            let named = [("field", field), ("message", message)];
            assert_eq!(
                args,
                named.map(|(name, value)| (name.to_string(), value.to_string()))
            );
        }
        assert_eq!(program.calls.asked(), 0);
    })
    .await;
}

/// Why (test 8): a call that is not answered may have been done. Its caller is
/// told so in time, and sends it again under the same id: it is done once.
#[tokio::test]
async fn a_call_past_its_limit_is_sent_again_safely() {
    of_both(async |program: Program| {
        let wallet = program.opened(id(1)).await;
        let hold = || wallet.hold().wallet(id(1)).cents(30);
        let before = program.calls.asked();
        program.time.0.store(true, Ordering::SeqCst);
        let silent = hold().send(id(2)).await.unwrap_err();
        program.time.0.store(false, Ordering::SeqCst);
        assert_eq!(told(&silent).0, "ANGZARR_REASON_DEADLINE_PASSED");
        assert_eq!(silent.recovery(), Recovery::Retry);
        assert_eq!(
            program.calls.asked(),
            before + 1,
            "nothing is sent again by itself"
        );

        let again = hold().send(id(2)).await.unwrap();
        assert!(again.accepted().is_some());
        assert_eq!(
            program.recorded(id(1)).await,
            3,
            "opened, its bonus and one hold"
        );
    })
    .await;
}

/// Why (test 8): as for one that is silent, of a program that is away.
#[tokio::test]
async fn a_program_that_is_away_is_told_of_once() {
    let calls = Calls::to(coordinator("wallet", away(), Arc::<Hurried>::default()));
    let wallet = WalletClient::new(Arc::clone(&calls));
    let command = wallet.hold().wallet(id(1)).cents(1).send(id(1)).await;
    let gift = wallet.gift(WalletRoot::of(id(1))).cents(1);
    let fact = gift.send("gift-1").await;
    for error in [command.unwrap_err(), fact.unwrap_err()] {
        assert_eq!(told(&error).0, "ANGZARR_REASON_HANDLER_UNAVAILABLE");
        assert_eq!(error.recovery(), Recovery::Retry);
    }
    assert_eq!(calls.asked(), 2);
}

/// The coordinator of another program whose first answer is lost on its way: what
/// it was asked was done.
struct Losing {
    there: Arc<Application>,
    asked: Mutex<Vec<ReferenceBook>>,
}

impl CommandHandlerCoordinatorService for Losing {
    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        let mut asked = self.asked.lock().unwrap();
        asked.push(book.clone());
        let lost = asked.len() == 1;
        Box::pin(async move {
            let there = &*self.there;
            let answer = CommandHandlerCoordinatorService::record(there, book, deadline).await;
            match lost {
                true => Err(CodedError::spec(HandlerUnavailable, [])),
                false => answer,
            }
        })
    }

    fn handle<'a>(
        &'a self,
        _: &'a CommandBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        unreachable!("a sale is a fact")
    }

    fn handle_sync<'a>(
        &'a self,
        _: &'a HandleSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        unreachable!("a sale is a fact")
    }

    fn record_sync<'a>(
        &'a self,
        _: &'a RecordSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        unreachable!("nobody is waited for")
    }
}

/// Why (tests 4 and 12): a fact that is known by its marked parts is sent to its
/// aggregate the same way wherever that is, through the application of this program
/// too: its sender makes its id of them, and it is taken there as it came. Sent again by the application, whose answer was lost, or by its caller,
/// it is recorded once.
#[tokio::test(start_paused = true)]
async fn a_fact_known_by_its_parts_goes_through_an_application_to_another() {
    let time: Arc<dyn Time> = Arc::new(TokioTime::new());
    let there = application(shop(), time.clone()).await;
    let losing = Arc::new(Losing {
        there: Arc::clone(&there),
        asked: Mutex::default(),
    });
    let mut registry = Registry::new();
    registry
        .remote("market", Remote::new(Arc::clone(&losing)))
        .unwrap();
    let here = application(registry, time).await;
    let market = MarketClient::new(here);
    let sale = |till: u32, cents| {
        let sale = market.record_sale().market("north").day("monday");
        sale.till(till).cents(cents).send(None)
    };
    for (till, cents, recorded) in [(7, 5, 5), (7, 6, 5), (8, 6, 6)] {
        let accepted = sale(till, cents).await.expect("recorded there");
        assert_eq!(
            accepted.events().unwrap(),
            [MarketEvent::SaleRecorded(SaleRecorded { cents: recorded })]
        );
    }
    let asked = losing.asked.lock().unwrap().clone();
    assert_eq!(asked.len(), 4, "the first was sent again");
    assert_eq!(asked[0], asked[1]);
    for book in &asked {
        let page = book.page.as_ref().expect("a page");
        assert!(page.fact_id.is_some(), "its sender made it");
    }
    let stream = asked[0].cover.as_ref().expect("a cover");
    let events = there.events(stream).await.expect("read");
    assert_eq!(events.len(), 2, "one for each till");
}

/// The coordinator of another program, whose answer to everything is `0`.
struct Short(Accepted);

impl CommandHandlerCoordinatorService for Short {
    fn handle<'a>(
        &'a self,
        _: &'a CommandBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        let answer = Some(command_result::Answer::Accepted(self.0.clone()));
        Box::pin(std::future::ready(Ok(CommandResult {
            answer,
            serialization: None,
        })))
    }

    fn record<'a>(
        &'a self,
        _: &'a ReferenceBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        Box::pin(std::future::ready(Ok(self.0.clone())))
    }

    fn handle_sync<'a>(
        &'a self,
        _: &'a HandleSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        unreachable!("an application waits for its own handlers alone")
    }

    fn record_sync<'a>(
        &'a self,
        _: &'a RecordSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        unreachable!("an application waits for its own handlers alone")
    }
}

/// Why (ruling 533): an application that hands a message on hands the answer back
/// as it came. Events that the transport left out are not told as none, however
/// many applications are between; and none recorded is no error. No handler of
/// another program's aggregate runs here, so none can be waited for through one.
#[tokio::test]
async fn events_left_out_on_the_way_to_an_application_are_told_by_it() {
    for delivery in [DeliveryOutcome::Applied, DeliveryOutcome::Duplicate] {
        for events in [None, Some(EventBook::default())] {
            let left_out = events.is_none();
            let mut answer = Accepted {
                events,
                ..Accepted::default()
            };
            answer.set_delivery(delivery);
            let mut registry = Registry::new();
            let there = Remote::new(Short(answer));
            registry.remote("wallet", there).unwrap();
            let next = application(registry, Arc::<Hurried>::default()).await;
            let mut registry = Registry::new();
            registry.remote("wallet", Remote::new(next)).unwrap();
            let here = application(registry, Arc::<Hurried>::default()).await;
            let wallet = WalletClient::new(here);

            let note = || wallet.note(WalletRoot::of(id(1)));
            let gift = || wallet.gift(WalletRoot::of(id(1))).cents(5);
            let noted = note().send(id(2)).await.unwrap();
            let noted = noted.accepted().expect("accepted");
            let gifted = gift().send("gift-1").await.unwrap();
            for accepted in [noted, gifted] {
                assert_eq!(accepted.delivery(), delivery);
                let stream = Box::new(cover("wallet", id(1)));
                let told = match left_out {
                    true => Err(KernelError::EventsNotSentBack { stream }),
                    false => Ok(Vec::new()),
                };
                assert_eq!(accepted.events(), told, "{delivery:?}");
            }

            let waiting = SendOptions::new(id(3))
                .within(LIMIT)
                .wait_for(["projector-balances"]);
            let noted = note().send_with(waiting).await.map(drop);
            let waiting = SendOptions::new("gift-2")
                .within(LIMIT)
                .wait_for(["projector-balances"]);
            let gifted = gift().send_with(waiting).await.map(drop);
            for refused in [noted, gifted] {
                let (key, _) = told(&refused.unwrap_err());
                assert_eq!(key, "ANGZARR_REASON_SYNC_HANDLER_NOT_SUBSCRIBED");
            }
        }
    }
}

// ------------------------------------------------ the generated policies

/// The buy-in, whose policy holds its stake on a wallet of `wallet`, and the
/// order, whose policy raises an alarm on a stock of `stock`.
async fn table(wallet: Remote, stock: Remote, time: Arc<dyn Time>) -> Arc<Application> {
    let mut registry = Registry::new();
    let r = &mut registry;
    r.with(crate::adapters::BuyIn(
        crate::default_buy_in::DefaultBuyIn::default(),
    ))
    .unwrap();
    r.with(crate::adapters::Order(crate::default_order::DefaultOrder))
        .unwrap();
    r.with(crate::adapters::Pot(
        crate::default_pot::DefaultPot::default(),
    ))
    .unwrap();
    let policy = crate::default_buy_in_wallet_policy::DefaultBuyInWalletPolicy;
    r.with(crate::adapters::BuyInWalletPolicy(policy)).unwrap();
    r.with(crate::adapters::AlarmPolicy(
        crate::default_alarm_policy::DefaultAlarmPolicy,
    ))
    .unwrap();
    r.remote("wallet", wallet).unwrap();
    r.remote("stock", stock).unwrap();
    application(registry, time).await
}

/// A buy-in at `root` started on `table`, for `cents` of the wallet at 1.
async fn started(table: &Arc<Application>, root: u8, cents: i64) {
    let buy_in = BuyInClient::new(Arc::clone(table));
    let start = buy_in.start_buy_in(BuyInRoot::of(id(root)));
    let start = start.wallet(id(1).value.to_vec()).cents(cents);
    let started = start.send(id(root)).await.unwrap();
    assert!(started.accepted().is_some());
}

/// The events of the buy-in at `root`, once it has `length`.
async fn buy_in(table: &Application, root: u8, length: usize) -> Vec<String> {
    let stream = cover("buyin", id(root));
    loop {
        let pages = table.events(&stream).await.expect("read");
        if pages.len() >= length {
            let events = pages.iter().filter_map(angzarr_router::stream_event);
            return events.map(|event| event.type_url.clone()).collect();
        }
        tokio::task::yield_now().await;
    }
}

/// Why (test 12): a policy sends to an aggregate of another program as to one
/// here: its command is decided there, a refusal comes back to it and is made the
/// fact it answers with, and a fact is recorded there.
#[tokio::test]
async fn a_generated_policy_sends_to_another_program() {
    let mut registry = shop();
    registry
        .with(crate::adapters::Stock(
            crate::default_stock::DefaultStock::default(),
        ))
        .unwrap();
    let there = application(registry, Arc::new(TokioTime::new())).await;
    let (_running, channel) = served(&there).await;
    let time: Arc<dyn Time> = Arc::new(TokioTime::new());
    let [wallet, stock] = ["wallet", "stock"]
        .map(|aggregate| Calls::to(coordinator(aggregate, channel.clone(), time.clone())));
    let of = |calls: &Arc<Calls>| Remote::new(Arc::clone(calls));
    let table = table(of(&wallet), of(&stock), time.clone()).await;
    let opened = WalletClient::new(Arc::clone(&there)).open(WalletRoot::of(id(1)));
    opened.bonus(100).send(id(1)).await.unwrap();

    started(&table, 10, 60).await;
    wallet.answered(1).await;
    let events = there.events(&cover("wallet", id(1))).await.unwrap();
    let held = angzarr_router::stream_event(&events[2]).expect("an event");
    assert_eq!(held.type_url, type_url_of::<Held>());

    started(&table, 11, 60).await;
    let failed = [type_url_of::<BuyInStarted>(), type_url_of::<BuyInFailed>()];
    assert_eq!(buy_in(&table, 11, 2).await, failed, "40 are left");
    assert_eq!(buy_in(&table, 10, 1).await, failed[..1]);

    let order = OrderClient::new(Arc::clone(&table)).place_order(OrderRoot::of(id(20)));
    order.address("here").send(id(20)).await.unwrap();
    stock.answered(1).await;
    let alarmed = there.events(&cover("stock", id(20))).await.unwrap();
    assert_eq!(alarmed.len(), 1);
}

/// A coordinator that is not there at its first call, silent at its second, and
/// answers from then on.
struct Returning {
    away: RemoteCoordinator<Channel>,
    there: Arc<Application>,
    calls: Mutex<Vec<Option<Uuid>>>,
}

impl CommandHandlerCoordinatorService for Returning {
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        let mut calls = self.calls.lock().unwrap();
        calls.push(book.page.as_ref().and_then(|page| page.command_id.clone()));
        match calls.len() {
            1 => self.away.handle(book, deadline),
            2 => Box::pin(std::future::pending()),
            _ => CommandHandlerCoordinatorService::handle(&*self.there, book, deadline),
        }
    }

    fn handle_sync<'a>(
        &'a self,
        _: &'a HandleSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        unreachable!("a policy waits for nobody")
    }

    fn record<'a>(
        &'a self,
        _: &'a ReferenceBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        unreachable!("a hold is a command")
    }

    fn record_sync<'a>(
        &'a self,
        _: &'a RecordSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        unreachable!("a policy waits for nobody")
    }
}

/// Why (test 12): what a policy sends to a program that is away, or does not
/// answer in time, is sent again, by its own application and under the same id,
/// until it is answered: done once, and nothing is given up.
#[tokio::test(start_paused = true)]
async fn what_a_generated_policy_sends_outlasts_the_other_program() {
    let time: Arc<dyn Time> = Arc::new(TokioTime::new());
    let there = application(shop(), time.clone()).await;
    let opened = WalletClient::new(Arc::clone(&there)).open(WalletRoot::of(id(1)));
    opened.bonus(100).send(id(1)).await.unwrap();
    let returning = Arc::new(Returning {
        away: coordinator("wallet", away(), time.clone()),
        there: Arc::clone(&there),
        calls: Mutex::default(),
    });
    let wallet = Calls::to(Arc::clone(&returning));
    let limited = Remote::new(Arc::clone(&wallet)).limit(Duration::from_secs(5));
    let nobody = Remote::new(coordinator("stock", away(), time.clone()));
    let table = table(limited, nobody, time).await;

    started(&table, 10, 60).await;
    wallet.answered(2).await;
    let calls = returning.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 3);
    assert!(
        calls[0].is_some() && calls.iter().all(|id| *id == calls[0]),
        "{calls:?}"
    );
    let held = there.events(&cover("wallet", id(1))).await.unwrap();
    assert_eq!(held.len(), 3, "opened, its bonus and one hold");
}
