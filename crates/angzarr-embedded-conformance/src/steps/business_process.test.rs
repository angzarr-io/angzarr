//! business_process.feature: business logic in a process of its own, given each
//! thing in a call of its own.
//!
//! The application is an [`App`] over a SQLite file, and its host's; the logic
//! runs in its children, real processes ([`Child`]). A call breaks off at the
//! moment that the child is told to break it off at, never when time says so;
//! time is the machine's, and every wait here is for something to happen, and
//! fails the scenario after [`SAFETY_NET`](crate::tests::hosted::SAFETY_NET).

use std::collections::BTreeSet;
use std::future::Future;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_coordinator::coded_diagnostic::{Arg, Diagnostic as _};
use angzarr_embedded::angzarr_bus::{self as bus, Failed, Outcome};
use angzarr_embedded::angzarr_ports::metrics::{Measure, Recorder, LOAD};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    command_result, CommandHandlerCoordinatorService,
};
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::log::HANDLER;
use angzarr_embedded::testing::{Logged, LoggedEvent};
use angzarr_embedded::v1::{
    event_page, CommandBook, Cover, EventBook, EventPage, FactOrigin, ReferenceBook,
    RuntimeCondition, Sequence, Uuid,
};
use angzarr_embedded::{
    Any, Backoff, CommandBookExt as _, DeadLetterStore as _, EventStore as _, Letter, OnRetryable,
    PositionKey, PositionStore as _, ReferenceBookExt as _, Registry, SignedDuration, Why, Write,
};
use angzarr_embedded_host::angzarr_embedded_host_config::{
    ComponentKindConfig, HostConfig, StoreConfig, Supervision,
};
use angzarr_embedded_host::remote::causes;
use angzarr_embedded_host::report::Report;
use angzarr_embedded_host::{App, Host, TokioSpawn, TokioTime};
use angzarr_store_sqlite::{connect, SqliteStore};
use test_dir::TestDir;
use tokio::runtime::Runtime;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::child::{self, Breaks, Child, Given, When, ORDER};
use crate::tests::hosted::{comes_within, runtime, until, SAFETY_NET};
use crate::tests::policy::locked;
use crate::tests::world::{sref, Coordinator};

/// What is read to decide the command that records an event: the snapshot and the history
/// of its order.
const FOR_THE_COMMAND: usize = 2;
const UPCASTER: &str = "OrderUpcaster";
/// How many tries the platform gives a handler.
const THREE: u32 = 3;
/// How much each of five events holds, so that all are more than a gRPC message
/// may be by itself, four megabytes.
const LARGE: usize = 3 << 19;

/// An application whose business logic runs in child processes.
pub(crate) struct Children {
    app: App<Arc<SqliteStore>>,
    children: Vec<Child>,
    /// Each failure of a handler that the host was told of.
    failed: Told<Failed>,
    /// Each handler that the host was told is suspended.
    suspended: Told<String>,
    /// What the application logs.
    logged: Logged,
    /// What it measures.
    metrics: Arc<Recorder>,
    /// How often a stream had been read when the last When began.
    read: usize,
    /// How much each child had been given when the last When began.
    since: Vec<usize>,
    /// The message that a client sent, to be sent again.
    sent: Option<Message>,
    /// How the client was answered.
    answered: Option<Result<EventBook, CodedError>>,
    /// The messages that several clients sent at once, and how each was answered.
    at_once: Vec<Message>,
    answers: Vec<Result<EventBook, CodedError>>,
    /// How many messages were made: each its own id.
    made: u8,
    /// How many events the order held before the message.
    held: usize,
    runtime: Runtime,
    _dir: TestDir,
}

/// A client's message.
#[derive(Clone)]
enum Message {
    Command(CommandBook),
    Fact(ReferenceBook),
}

impl Drop for Children {
    fn drop(&mut self) {
        // Its children end with it, and are waited for.
        let app = &self.app;
        self.runtime.block_on(async {
            app.shutdown(Duration::from_secs(5)).await;
            app.host().shutdown().await;
        });
    }
}

impl Children {
    /// The order aggregate, and `others` beside it, each in a child, every one
    /// tried as often as a platform that sets `tries` has it.
    fn run(others: &[(ComponentKindConfig, &str)], tries: u32) -> Children {
        Children::measured(others, tries, &Default::default(), |_| {})
    }

    /// The same, measured by `metrics`, each child `set` before it starts.
    pub(crate) fn measured(
        others: &[(ComponentKindConfig, &str)],
        tries: u32,
        metrics: &Arc<Recorder>,
        set: impl Fn(&Child),
    ) -> Children {
        let dir = TestDir::new("angzarr-conformance-children");
        let order = [(ComponentKindConfig::Aggregate, ORDER)];
        let children: Vec<Child> = (order.iter().chain(others))
            .map(|(kind, name)| Child::new(dir.path(), *kind, name))
            .collect();
        children.iter().for_each(set);
        let logged = Logged::new();
        let runtime = runtime(2, Some(&logged.dispatch()));
        let (failed, suspended) = Default::default();
        let told = (Arc::clone(&failed), Arc::clone(&suspended));
        let app = runtime.block_on(started(&dir, &children, (tries, metrics), told));
        Children {
            app,
            since: vec![0; children.len()],
            children,
            failed,
            suspended,
            logged,
            metrics: metrics.clone(),
            read: 0,
            sent: None,
            answered: None,
            at_once: Vec::new(),
            answers: Vec::new(),
            made: 0,
            held: 0,
            runtime,
            _dir: dir,
        }
    }

    /// What the host logged of its children, each line's level and reason.
    pub(crate) fn of_children(&self) -> Vec<(String, Option<String>)> {
        let lines = self.logged.of(angzarr_embedded::log::CHILD).into_iter();
        let of = |line: LoggedEvent| {
            assert_eq!(line.field("component"), Some(ORDER), "{line:?}");
            let reason = line.field(angzarr_embedded::log::REASON);
            (line.level.to_string(), reason.map(str::to_string))
        };
        lines.map(of).collect()
    }

    /// How many processes of `name`'s the host has seen end.
    fn ended(&self, name: &str) -> usize {
        let lines = self.logged.of(angzarr_embedded::log::CHILD).into_iter();
        let ended = |line: &LoggedEvent| {
            line.field("component") == Some(name)
                && line.level.to_string() == "INFO"
                && line.field(angzarr_embedded::log::REASON).is_some()
        };
        lines.filter(ended).count()
    }

    /// The handler `name`'s process ended with nothing open there, none comes up in its
    /// place, and the host knows. Before that, an event would still be given to the
    /// process that ends, and its call would break off, which is a try.
    fn loses(&self, name: &str) {
        self.loses_by(name, |child| {
            child.is_stopped();
            None
        });
    }

    /// The same, its process ended by `stopped`, or by what that started and answers.
    fn loses_by(&self, name: &str, stopped: fn(&Child) -> Option<std::process::Child>) {
        let (child, before) = (self.child(name), self.ended(name));
        child.stays_away();
        let mut killing = stopped(child);
        until("its host knows", || {
            let killed = killing.as_mut().map(|killing| killing.try_wait());
            if let Some(Some(killed)) = killed.map(|killed| killed.expect("asked")) {
                assert!(
                    killed.success(),
                    "{name}'s process was not killed: {killed}"
                );
            }
            self.ended(name) > before
        });
        if let Some(mut killing) = killing {
            assert!(killing.wait().expect("it ran").success());
        }
    }

    fn child(&self, name: &str) -> &Child {
        let child = self.children.iter().find(|child| child.name == name);
        child.expect("one of its components")
    }

    /// What `name` was given since the last When began.
    fn given(&self, name: &str) -> Vec<Given> {
        let at = self.children.iter().position(|child| child.name == name);
        let at = at.expect("one of its components");
        self.children[at].given().split_off(self.since[at])
    }

    /// What a step does begins here.
    fn begins(&mut self) {
        self.since = (self.children.iter())
            .map(|child| child.given().len())
            .collect();
        self.read = self.reads();
    }

    /// How often a stream's events or snapshot were read from the store.
    fn reads(&self) -> usize {
        let read = |one: &&Measure| matches!(one, Measure::StoreTook { operation, .. } if operation == LOAD);
        self.metrics.measures().iter().filter(read).count()
    }

    /// `stream`'s next `count` events are recorded by somebody else, so nothing here is
    /// told of them.
    fn misses(&self, stream: &Cover, count: u64) {
        let (at, head) = (sref(stream), self.events(stream) as u64);
        let page = |sequence| EventPage {
            sequence: Some(Sequence::at(sequence)),
            body: Some(event_page::Body::Event(any("OrderPlaced", Vec::new()))),
            ..EventPage::default()
        };
        let pages: Vec<EventPage> = (head..head + count).map(page).collect();
        let write = Write::append(at.aggregate, at, head, &pages);
        self.block_on(self.app.store().write(write))
            .expect("recorded");
    }

    fn command(&mut self, stream: &Cover, name: &str, payload: Vec<u8>) -> Message {
        self.made += 1;
        let book = CommandBook::command(stream.clone(), any(name, payload));
        Message::Command(book.with_id(Uuid::from_bytes([self.made; 16])))
    }

    fn message(&mut self, stream: &Cover, name: &str) -> Message {
        if name != child::FACT {
            return self.command(stream, name, Vec::new());
        }
        let origin = FactOrigin {
            external_id: "shipment-7".to_string(),
            ..FactOrigin::default()
        };
        let payload = any(name, Vec::new());
        Message::Fact(ReferenceBook::fact(stream.clone(), payload, origin))
    }

    /// `message` as a client sends it, and how he is answered.
    fn sends(&self, message: &Message) -> Result<EventBook, CodedError> {
        let door: &dyn CommandHandlerCoordinatorService = &self.app;
        let accepted = self.block_on(async {
            match message {
                Message::Fact(book) => door.record(book, Deadline::NONE).await,
                Message::Command(book) => {
                    let result = door.handle(book, Deadline::NONE).await?;
                    match result.answer {
                        Some(command_result::Answer::Accepted(accepted)) => Ok(accepted),
                        other => panic!("nothing refuses it: {other:?}"),
                    }
                }
            }
        });
        accepted.map(|accepted| accepted.events.unwrap_or_default())
    }

    /// The order's `name`, sent, and accepted.
    fn records(&mut self, stream: &Cover, name: &str, payload: Vec<u8>) {
        let message = self.command(stream, name, payload);
        self.sends(&message).expect("accepted");
    }

    /// The last message sent again, until its logic can be reached.
    fn sends_again(&mut self) {
        let message = self.sent.clone().expect("a message");
        let mut answered = None;
        until("the logic is back", || {
            let answer = self.sends(&message);
            let away = matches!(&answer, Err(error) if error.code == Code::Unavailable);
            answered = Some(answer);
            !away
        });
        self.answered = answered;
    }

    fn block_on<T>(&self, work: impl Future<Output = T>) -> T {
        self.runtime.block_on(work)
    }

    /// What a platform is told of it.
    pub(crate) fn health(&self) -> crate::tests::stops::Health {
        self.block_on(crate::tests::stops::health_of(
            self.app.runtime_conditions(),
        ))
    }

    /// The last failure that the client was answered.
    fn failure(&self) -> &CodedError {
        match self.answered.as_ref().expect("a client was answered") {
            Err(error) => error,
            Ok(events) => panic!("it was accepted: {events:?}"),
        }
    }

    fn events(&self, stream: &Cover) -> usize {
        let events = self.app.events(stream);
        self.block_on(events).expect("the store answers").len()
    }

    fn position(&self, handler: &str, stream: &Cover) -> u64 {
        let key = PositionKey {
            handler,
            stream: sref(stream),
        };
        let position = self.block_on(self.app.store().position(key));
        position.expect("the store answers")
    }

    fn letters(&self) -> Vec<Letter> {
        let letters = self.app.store().letters(None, None, None, usize::MAX);
        self.block_on(letters).expect("the store answers")
    }

    /// The sequence of each event that the handler was given since the last When began.
    fn sequences_given(&self) -> Vec<u64> {
        sequences(&self.given(self.handler()))
    }

    /// The one whose process the scenario ends: its upcaster, or its handler.
    fn ends(&self) -> &Child {
        self.children.last().expect("one beside the order's")
    }

    /// The handler's name.
    fn handler(&self) -> &str {
        &self.children[1].name
    }

    /// How many tries of `stream`'s events were told of whose call broke off, an
    /// upcaster's cause being told within its own.
    fn tries(&self, stream: &Cover) -> usize {
        let broke_off = |failed: &&Failed| failed.cause.to_string().contains(causes::BROKEN_OFF);
        let tried = |failed: &&Failed| failed.outcome == Outcome::Tried;
        let failed = locked(&self.failed);
        let of = failed.iter().filter(|failed| failed.stream == *stream);
        of.filter(tried).filter(broke_off).count()
    }

    /// What there is to see of the calls that ended: what the process was given, how
    /// each call that failed ended, and what was logged of it.
    fn seen(&self) -> String {
        let given = self.ends().given();
        let failed: Vec<_> = locked(&self.failed)
            .iter()
            .map(|one| {
                (
                    child::hex(one.stream.root.as_ref()),
                    one.outcome,
                    one.cause.to_string(),
                )
            })
            .collect();
        let logged = self.logged.of(HANDLER);
        format!("given: {given:?}\nfailed: {failed:?}\nlogged: {logged:?}")
    }

    /// How many failures say that logic gave no answer, for `cause`.
    fn unanswered(&self, cause: &str) -> usize {
        let named = |failed: &&Failed| {
            let mut args = failed.cause.args().into_iter();
            args.any(|(_, arg)| matches!(arg, Arg::Str(text) if text == cause))
        };
        locked(&self.failed).iter().filter(named).count()
    }
}

fn any(name: &str, value: Vec<u8>) -> Any {
    Any {
        type_url: format!("type.googleapis.com/{}", child::message(name)),
        value: value.into(),
    }
}

/// What the host was told, in order.
type Told<T> = Arc<Mutex<Vec<T>>>;

/// The App of `children`, over a file in `dir`: nothing waits long.
async fn started(
    dir: &TestDir,
    children: &[Child],
    (tries, metrics): (u32, &Arc<Recorder>),
    (failed, suspended): (Told<Failed>, Told<String>),
) -> App<Arc<SqliteStore>> {
    let ms = |ms| NonZeroU64::new(ms).expect("not zero");
    let config = HostConfig {
        components: children.iter().map(Child::component).collect(),
        supervision: Supervision {
            handshake_timeout_ms: ms(20_000),
            initial_backoff_ms: ms(20),
            max_backoff_ms: ms(40),
            // Of a child that says it is not well.
            unhealthy_grace_ms: 1,
            unhealthy_restart_limit: 1,
            ..Supervision::default()
        },
        store: StoreConfig::default(),
        retry: Default::default(),
    };
    let files = Arc::new(crate::tests::fs());
    // A socket's path is short, whatever `$TMPDIR` is.
    let host = Host::launcher(config, "/tmp", files, TokioTime::new()).metrics(metrics.clone());
    let host = host.start().await;
    let host = host.expect("its children start");
    let mut registry = Registry::new();
    host.register(&mut registry).expect("registered");
    let file = dir.path().join("angzarr.db");
    let connections = connect::to_write(&file, &Default::default()).await;
    let store = SqliteStore::over(connections.expect("the file opens"));
    let short = Backoff {
        initial: SignedDuration::from_millis(20),
        multiplier: 1.0,
        max: SignedDuration::from_millis(20),
        jitter: 0.0,
    };
    App::builder(Arc::new(store), registry, TokioTime::new())
        .host(host)
        .spawn_on(Arc::new(TokioSpawn::current()))
        .metrics(metrics.clone())
        .retry_on(short)
        .suspend_after(THREE)
        .on_retryable(OnRetryable {
            max_retries: tries - 1,
            backoff: short,
            ..OnRetryable::default()
        })
        .on_serve_report(move |report: &Report<'_>| {
            let Report::Served { report, .. } = report;
            match report {
                bus::Report::Failed(one) => locked(&failed).push((*one).clone()),
                bus::Report::Suspended { subscription } => {
                    locked(&suspended).push((*subscription).to_string());
                }
                bus::Report::Disconnected { .. } => {}
                bus::Report::Released { .. } => {}
            }
        })
        .start()
        .await
        .expect("it starts")
}

/// Waits until `count` comes to `expected`, and holds it to that: one that went past it
/// between two looks is told of as what it is.
fn comes_to(what: &str, expected: usize, mut count: impl FnMut() -> usize) {
    until(what, || count() >= expected);
    assert_eq!(count(), expected, "{what}");
}

/// The process of its handler ended, and none comes up in its place: the first event of
/// `order` is recorded then.
pub(crate) fn loses_its_handler(w: &mut Coordinator, order: &str) {
    let first = w.cover("order", "order-of-before");
    let stream = w.cover("order", order);
    let children = children(w);
    children.records(&first, "PlaceOrder", Vec::new());
    let handler = children.handler().to_string();
    until("it is up", || children.position(&handler, &first) == 1);
    children.loses(&handler);
    children.records(&stream, "PlaceOrder", Vec::new());
}

/// The scenario's application, [`Children::run`]: its logic, or its upcaster, in
/// children, as the row says. The feature's parser puts no value in the place of
/// a header of two words.
fn runs(w: &mut Coordinator, others: &[(ComponentKindConfig, &str)], tries: u32) {
    let place = ["logic runs", "upcaster runs"].map(|header| w.row.get(header));
    let place = place.into_iter().flatten().next().expect("a place");
    assert_eq!(place, "in a child process", "nothing here runs elsewhere");
    w.children = Some(Box::new(Children::run(others, tries)));
}

fn children(w: &mut Coordinator) -> &mut Children {
    w.children.as_mut().expect("its logic runs in children")
}

fn order_1(w: &Coordinator) -> Cover {
    w.cover("order", "order-1")
}

/// The sequence of each event in `given`.
fn sequences(given: &[Given]) -> Vec<u64> {
    given.iter().filter_map(|part| part.sequence).collect()
}

/// `order` holds events at sequences 0 to `last`, each `name`'s of the logic
/// itself.
pub(crate) fn holds(w: &mut Coordinator, order: &str, last: u64, (name, size): (&str, usize)) {
    let stream = w.cover("order", order);
    let children = children(w);
    for _ in 0..=last {
        children.records(&stream, name, vec![0; size]);
    }
}

/// A client sends order "order-1" the message `name`, and `child` breaks its call
/// off at `moment`.
fn breaks_off(w: &mut Coordinator, name: &str, (child, moment): (&str, When)) {
    let stream = order_1(w);
    let children = children(w);
    children.held = children.events(&stream);
    let message = children.message(&stream, name);
    children.begins();
    children.child(child).breaks(&Breaks::once(moment));
    children.answered = Some(children.sends(&message));
    children.sent = Some(message);
}

/// The order's upcaster runs in a child, `others` beside it, every one tried as often as a
/// platform that sets `tries` has it, and was asked once.
fn has_an_upcaster(w: &mut Coordinator, others: &[(ComponentKindConfig, &str)], tries: u32) {
    let upcaster = [(ComponentKindConfig::Upcaster, UPCASTER)];
    let beside = [others, &upcaster].concat();
    w.children = Some(Box::new(Children::run(&beside, tries)));
    holds(w, "order-of-before", 1, ("PlaceOrderOfOld", 0));
}

/// The upcaster's process ended, none comes up in its place, and its coordinator knows.
fn loses_its_upcaster(children: &mut Children) {
    children.ends().stays_away();
    children.ends().is_stopped();
    is_known_to_be_away(children);
}

/// The upcaster's process ends in its next call, the event that it is asked for given to
/// it, none comes up in its place, and its coordinator knows.
fn loses_its_upcaster_in_a_call(children: &mut Children) {
    children.ends().stays_away();
    children.ends().breaks(&Breaks::once(When::Everything));
    is_known_to_be_away(children);
}

/// Its coordinator knows that the upcaster is away, and what a step does begins here.
fn is_known_to_be_away(children: &mut Children) {
    let unavailable = RuntimeCondition::UpcasterUnavailable;
    until("it is known to be away", || {
        children.app.runtime_conditions().holds(unavailable)
    });
    children.begins();
}

/// One alert says that the upcaster is away, however often it was found so.
fn one_alert_of_its_upcaster(children: &Children) {
    let alerts = || {
        let lines = children.logged.of(angzarr_embedded::log::UPCASTER);
        (lines
            .iter()
            .filter(|line| line.level.to_string() == "ERROR"))
        .count()
    };
    until("an alert", || alerts() > 0);
    assert_eq!(alerts(), 1);
}

/// The client's command was accepted, and its event recorded.
pub(crate) fn is_accepted(w: &mut Coordinator) {
    let answered = children(w).answered.take().expect("answered");
    assert_eq!(answered.expect("accepted").pages.len(), 1);
}

/// The client was answered UNAVAILABLE, `code`, with `reason`, which `tells` him
/// that he may send the same again.
pub(crate) fn is_answered(w: &mut Coordinator, (code, reason): (&str, &str), tells: &str) {
    let failure = children(w).failure();
    assert_eq!((failure.code, &*failure.key), (Code::Unavailable, reason));
    assert_eq!(code, "UNAVAILABLE");
    assert_eq!(
        tells,
        ", which tells it that sending the same again may help"
    );
    assert!(angzarr_embedded_host::remote::is_retryable(failure));
}

/// Each of `orders` records OrderPlaced, and the process that is given them ends while
/// both are open.
pub(crate) fn each_places(w: &mut Coordinator, orders: [&str; 2]) {
    end_together(w, orders.map(str::to_string).to_vec(), "PlaceOrder");
}

/// Order `n`.
fn order(n: usize) -> String {
    format!("order-{n}")
}

/// The root of `order`, in hex.
fn root_of(w: &Coordinator, order: &str) -> String {
    child::hex(w.cover("order", order).root.as_ref())
}

/// Each of `orders` records its `name`, which holds its root.
fn all_record(w: &mut Coordinator, orders: &[String], name: &str) {
    for order in orders {
        let stream = w.cover("order", order);
        let root = stream.root.clone().unwrap_or_default().value.to_vec();
        children(w).records(&stream, name, root);
    }
}

/// Each of `orders` records its `name`, and the process that is given them ends once
/// all of them are open.
fn end_together(w: &mut Coordinator, orders: Vec<String>, name: &str) {
    children(w).ends().gathers(orders.len(), true);
    all_record(w, &orders, name);
    let children = children(w);
    until("all are open", || !children.ends().is_gathering());
}

/// The five orders of the scenarios of several events.
fn five() -> Vec<String> {
    (1..=5).map(order).collect()
}

/// The process ends each time it is given an event of `of`, a root in hex, or any.
fn ends_each_time(w: &mut Coordinator, of: Option<String>) {
    children(w).ends().breaks(&Breaks {
        when: When::Everything,
        of,
        each: true,
    });
}

/// What was given after the process ended with several events open, once nothing is
/// owed any more: to the processes that came after it.
fn given_after(children: &Children) -> Vec<Given> {
    children.block_on(children.app.quiet());
    let mut given = children.ends().given();
    let first = given.first().expect("it was given something").by;
    given.retain(|one| one.by != first);
    given
}

/// `orders` are handled, and no try of theirs failed.
fn are_handled(w: &mut Coordinator, orders: &[String]) {
    for order in orders {
        let handler = children(w).handler().to_string();
        is_handled(w, &handler, order);
        let stream = w.cover("order", order);
        assert_eq!(children(w).tries(&stream), 0, "{order}");
    }
}

/// The process of `child` is stopped from outside while the events of `orders` are
/// open there, and stays away.
fn stopped_from_outside(w: &mut Coordinator, orders: &[String]) {
    children(w).ends().gathers(usize::MAX, false);
    all_record(w, orders, "PlaceOrder");
    let children = children(w);
    let child = children.ends();
    comes_to("all are open", orders.len(), || child.given().len());
    child.stays_away();
    child.is_stopped();
    until("it is away", || {
        children.unanswered(causes::NOT_RUNNING) > 0
    });
    child.gathers_no_more();
}

/// Order "order-1" comes back from the DLQ by `what`, while two other orders are at
/// their events. It is not given to the logic before they are done.
fn comes_back(w: &mut Coordinator, what: &str) {
    children(w).begins();
    children(w).ends().gathers(usize::MAX, false);
    all_record(w, &[order(2), order(3)], "PlaceOrder");
    let (stream, of) = (order_1(w), root_of(w, "order-1"));
    let children = children(w);
    let handler = children.handler().to_string();
    comes_to("the others are open", 2, || children.given(&handler).len());
    if what.starts_with("order") {
        children.records(&stream, "PlaceOrder", Vec::new());
        waits(children, &of);
        return;
    }
    children.block_on(async {
        let asked = Some(Which::Handler(handler));
        let mut asked = children.app.put_back(asked).await.expect("asked");
        tokio::join!(asked.next(), async {
            tokio::task::block_in_place(|| waits(children, &of));
        });
    });
}

/// The event of the order rooted at `of` waits while others are open, and they are
/// done then.
fn waits(children: &Children, of: &str) {
    let child = children.ends();
    let given = || children.given(&child.name).iter().any(|one| one.of == of);
    assert!(!comes_within(Duration::from_millis(100), given));
    child.gathers_no_more();
}

/// Five clients' commands to an order each, sent at once: how each is answered.
fn sent_at_once(children: &Children, messages: &[Message]) -> Vec<Result<EventBook, CodedError>> {
    std::thread::scope(|scope| {
        let sent: Vec<_> = (messages.iter())
            .map(|message| {
                scope.spawn(|| {
                    // What is waited for here is logged by this thread.
                    let dispatch = children.logged.dispatch();
                    tracing::dispatcher::with_default(&dispatch, || children.sends(message))
                })
            })
            .collect();
        let answers = sent.into_iter().map(|one| one.join().expect("answered"));
        answers.collect()
    })
}

/// `handler` handles the first event of `order`.
pub(crate) fn is_handled(w: &mut Coordinator, handler: &str, order: &str) {
    let stream = w.cover("order", order);
    let children = children(w);
    until("the order is handled", || {
        children.position(handler, &stream) == 1
    });
}

/// The one dead letter there is.
fn letter(children: &Children) -> Letter {
    let mut letters = children.letters();
    assert_eq!(letters.len(), 1, "{letters:?}");
    letters.remove(0)
}

/// The one dead letter holds the first event of order "order-1" with `reason`,
/// counting three failures, and an alert was raised.
fn given_up(w: &mut Coordinator, reason: &str) {
    let stream = order_1(w);
    let children = children(w);
    until("its dead letter", || !children.letters().is_empty());
    let letter = letter(children);
    assert_eq!(letter.stream, stream);
    assert_eq!(letter.event.plain_sequence(), 0);
    assert_eq!(letter.failures, THREE);
    match &letter.latest.why {
        Why::Reasons(why) => {
            let codes: Vec<_> = why.items.iter().map(|one| one.code.as_str()).collect();
            assert_eq!(codes, [reason]);
        }
        Why::Transport(why) => assert!(names(why, reason), "{why:?}"),
    }
    comes_to("an alert", 1, || {
        let failed = locked(&children.failed);
        let given_up = |failed: &&Failed| failed.outcome == Outcome::DeadLettered { behind: false };
        failed.iter().filter(given_up).count()
    });
}

/// Whether `why`, packed, names `reason`.
fn names(why: &Any, reason: &str) -> bool {
    let reason = reason.as_bytes();
    why.value.windows(reason.len()).any(|part| part == reason)
}

/// Of `given`, the event of order "order-1" three times, to a process each and with
/// nothing else open there.
fn alone_three_times(given: &[Given], of: impl Fn(&Given) -> bool) {
    let given: Vec<_> = given.iter().filter(|one| of(one)).collect();
    assert!(given.iter().all(|one| one.open == 1), "{given:?}");
    let by: Vec<u32> = given.iter().map(|one| one.by).collect();
    let each: BTreeSet<_> = by.iter().collect();
    assert_eq!((by.len(), each.len()), (3, 3), "{given:?}");
}

const HANDLERS: [(&str, ComponentKindConfig); 3] = [
    ("projector", ComponentKindConfig::Projector),
    ("policy", ComponentKindConfig::Policy),
    ("reactor", ComponentKindConfig::Reactor),
];

/// The `kind` `name`, its logic and the order's each in a child, set to three
/// tries.
fn handler(w: &mut Coordinator, kind: &str, name: &str) {
    let of_kind = HANDLERS.iter().find(|(one, _)| *one == kind);
    let (_, kind) = of_kind.expect("a handler");
    runs(w, &[(*kind, name)], THREE);
}

/// The `kind` `name`, its logic in a child, has handled order "order-1" up to sequence 4.
fn has_handled_to_4(w: &mut Coordinator, kind: &str, name: &str) {
    handler(w, kind, name);
    holds(w, "order-1", 4, ("PlaceOrder", 0));
    let stream = order_1(w);
    let children = children(w);
    until("it has handled them", || {
        children.position(name, &stream) == 5
    });
}

/// The event at sequence 7 comes, those at 5 and 6 missed; the one at `held` is not
/// answered yet, and is there.
fn comes_at_7(w: &mut Coordinator, held: u64) {
    let stream = order_1(w);
    let children = children(w);
    children.misses(&stream, 2);
    children.begins();
    children.ends().holds(held);
    children.records(&stream, "PlaceOrder", Vec::new());
    until("the event is there", || {
        children.sequences_given().last() == Some(&held)
    });
    // The one before it is handled.
    assert_eq!(children.position(children.handler(), &stream), held);
}

/// Whether all of `given` came in one call.
fn in_one_call(given: &[Given]) -> bool {
    let calls = given.iter().map(|one| (one.by, one.call));
    calls.collect::<BTreeSet<_>>().len() == 1
}

pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-0681
    given(
        r#"^the "order" upcaster cannot be reached, and order "order-2" holds only events of current types$"#,
        |w, _| {
            has_an_upcaster(w, &[], 1);
            holds(w, "order-1", 0, ("PlaceOrderOfOld", 0));
            holds(w, "order-2", 0, ("PlaceOrder", 0));
            loses_its_upcaster(children(w));
            done()
        },
    ),
    when(
        r#"^a client sends an AddItem command to order "order-1", and another to order "order-2"$"#,
        |w, _| {
            let streams = ["order-1", "order-2"].map(|order| w.cover("order", order));
            let children = children(w);
            let messages = streams.map(|stream| children.message(&stream, "AddItem"));
            children.answers = messages.iter().map(|sent| children.sends(sent)).collect();
            let [first, _] = messages;
            children.sent = Some(first);
            done()
        },
    ),
    then(
        r"^the first is answered UNAVAILABLE with reason (\w+), and the second is accepted$",
        |w, c| {
            let [Err(first), Ok(second)] = &children(w).answers[..] else {
                panic!("{:?}", children(w).answers);
            };
            assert_eq!((first.code, &*first.key), (Code::Unavailable, c.text(0)));
            assert_eq!(second.pages.len(), 1);
            done()
        },
    ),
    then(
        r#"^the "order" coordinator is ready, and an alert is raised$"#,
        |w, _| {
            let children = children(w);
            assert!(children.app.runtime_conditions().statuses().readiness);
            one_alert_of_its_upcaster(children);
            done()
        },
    ),
    then(
        r"^once the upcaster can be reached, the first command is accepted when it is sent again$",
        |w, _| {
            children(w).ends().can_be_reached();
            children(w).sends_again();
            is_accepted(w);
            done()
        },
    ),
    // C-1198
    given(
        r"^a coordinator whose configured upcaster sidecar cannot be reached$",
        |w, _| {
            has_an_upcaster(w, &[], 1);
            loses_its_upcaster(children(w));
            done()
        },
    ),
    // C-2305
    given(
        r#"^a projector "(\w+)" of aggregate "order", whose upcaster runs <upcaster runs> and cannot be reached$"#,
        |w, c| {
            // The row of a process that a pod runs beside its coordinator is parked.
            w.holds_for("upcaster runs", "in a child process");
            // An upcaster that ends while it is asked costs its event a try.
            let projector = (ComponentKindConfig::Projector, c.text(0));
            has_an_upcaster(w, &[projector], THREE);
            done()
        },
    ),
    given(
        r#"^"(\w+)" has yet to handle an event of order "order-1" in an old form, and after it one in the current form$"#,
        |w, c| {
            let before = w.cover("order", "order-of-before");
            let stream = order_1(w);
            {
                // Both are recorded while the upcaster is there: the second needs the
                // first in its new form.
                let children = children(w);
                until("it is up", || children.position(c.text(0), &before) == 2);
                children.loses(c.text(0));
            }
            holds(w, "order-1", 0, ("PlaceOrderOfOld", 0));
            holds(w, "order-1", 0, ("PlaceOrder", 0));
            let children = children(w);
            // The projector's coordinator asks it for order "order-1" all the while, its
            // logic being away. So the upcaster may end with that call open, and here it
            // does each time.
            loses_its_upcaster_in_a_call(children);
            comes_to("that was one try", 1, || children.tries(&stream));
            children.child(c.text(0)).can_be_reached();
            done()
        },
    ),
    when(
        r#"^order "order-2", all of whose events are in the current form, records an event$"#,
        |w, _| {
            holds(w, "order-2", 0, ("PlaceOrder", 0));
            done()
        },
    ),
    then(
        r#"^"(\w+)" projects the event of order "order-2", and is handed nothing of order "order-1"$"#,
        |w, c| {
            let [first, second] = ["order-1", "order-2"].map(|order| w.cover("order", order));
            let children = children(w);
            until("it is projected", || {
                children.position(c.text(0), &second) == 1
            });
            assert_eq!(children.position(c.text(0), &first), 0);
            let of = child::hex(first.root.as_ref());
            assert!(children.given(c.text(0)).iter().all(|one| one.of != of));
            done()
        },
    ),
    then(
        r"^an alert is raised, and no dead letter is written$",
        |w, _| {
            let children = children(w);
            one_alert_of_its_upcaster(children);
            assert_eq!(children.letters(), []);
            done()
        },
    ),
    then(
        r#"^once the upcaster is back, "(\w+)" projects both events of order "order-1", in that order, with no later event needed$"#,
        |w, c| {
            let first = order_1(w);
            let children = children(w);
            children.ends().can_be_reached();
            until("both are projected", || {
                children.position(c.text(0), &first) == 2
            });
            let of = child::hex(first.root.as_ref());
            let mut given = children.given(c.text(0));
            given.retain(|one| one.of == of);
            assert_eq!(sequences(&given), [0, 1]);
            assert!(given.iter().all(|one| one.name == child::NEW), "{given:?}");
            // However long the upcaster was away.
            assert_eq!(children.tries(&first), 1, "{}", children.seen());
            done()
        },
    ),
    // C-2360
    given(
        r#"^the aggregate "order",(?: its business logic)? running <logic runs>$"#,
        |w, _| {
            runs(w, &[], 1);
            done()
        },
    ),
    given(
        r#"^the upcaster of "order", all of these being of old forms,, running <logic runs>$"#,
        |w, _| {
            let upcaster = (ComponentKindConfig::Upcaster, UPCASTER);
            runs(w, &[upcaster], 1);
            done()
        },
    ),
    given(
        r#"^the events of order "order-1" are together larger than any single message may be$"#,
        |w, _| {
            let old = children(w).children.len() > 1;
            let event = if old { "PlaceOrderOfOld" } else { "AddItem" };
            holds(w, "order-1", 4, (event, LARGE));
            done()
        },
    ),
    when(
        r#"^order "order-1" is sent an AddItem command(?:, which needs them in their new form)?$"#,
        |w, _| {
            let stream = order_1(w);
            let children = children(w);
            children.begins();
            let message = children.message(&stream, "AddItem");
            children.answered = Some(children.sends(&message));
            done()
        },
    ),
    then(
        r#"^(the aggregate "order"|the upcaster of "order", all of these being of old forms,) is given every one of these events, each once, in sequence order$"#,
        |w, c| {
            let upcaster = c.text(0).starts_with("the upcaster");
            let given = children(w).given(if upcaster { UPCASTER } else { ORDER });
            assert_eq!(sequences(&given), [0, 1, 2, 3, 4]);
            let events = given.iter().filter(|part| part.sequence.is_some());
            let whole: usize = events.map(|part| part.length).sum();
            assert_eq!(whole, 5 * LARGE, "each of them whole");
            done()
        },
    ),
    // C-2361
    given(
        r#"^the business logic of "order", running <logic runs>$"#,
        |w, _| {
            // A client's message is tried once: whatever fails, he hears of.
            runs(w, &[], 1);
            done()
        },
    ),
    when(
        r#"^a client sends order "order-1" an? (\w+) (?:command|fact), and the call to the logic breaks off (.+)$"#,
        |w, c| {
            let moment = match c.text(1) {
                "after it was given the events at sequences 0 to 2" => When::Given(3),
                "after it was given everything, before it answered" => When::Everything,
                "after its answer had begun to arrive, before it was whole" => When::Begun,
                other => panic!("no moment of a call: {other}"),
            };
            breaks_off(w, c.text(0), (ORDER, moment));
            done()
        },
    ),
    then(r#"^order "order-1" holds nothing new$"#, |w, _| {
        let stream = order_1(w);
        let children = children(w);
        assert_eq!(children.events(&stream), children.held);
        done()
    }),
    then(
        r"^if the logic had not been given the message itself, it decided nothing$",
        |w, _| {
            // It answers its message, the last that it is given: with none of it
            // written down, there was nothing to decide.
            let given = children(w).given(ORDER);
            let message = given.iter().find(|part| part.sequence.is_none());
            match given.len() {
                3 => assert_eq!(message, None),
                _ => assert_eq!(sequences(&given), [0, 1, 2, 3, 4]),
            }
            done()
        },
    ),
    when(
        r"^the logic can be reached, and the client sends the same again$",
        |w, _| {
            children(w).sends_again();
            done()
        },
    ),
    then(r"^it is accepted, and recorded once$", |w, _| {
        let stream = order_1(w);
        let children = children(w);
        let answered = children.answered.take().expect("answered");
        let recorded = answered.expect("accepted").pages;
        let sequence = recorded.iter().map(|page| page.plain_sequence());
        assert_eq!(sequence.collect::<Vec<_>>(), [children.held as u64]);
        assert_eq!(children.events(&stream), children.held + 1);
        done()
    }),
    // C-2574
    when(
        r#"^order "order-1" is sent an AddItem command, and the call breaks off once the whole answer is there$"#,
        |w, _| {
            breaks_off(w, "AddItem", (ORDER, When::Answered(1)));
            done()
        },
    ),
    then(
        r"^the command is accepted, and its events recorded once$",
        |w, _| {
            is_accepted(w);
            let stream = order_1(w);
            let children = children(w);
            assert_eq!(children.events(&stream), children.held + 1);
            done()
        },
    ),
    then(r"^its logic is not given it again$", |w, _| {
        let given = children(w).given(ORDER);
        let messages = given.iter().filter(|part| part.sequence.is_none());
        assert_eq!(messages.count(), 1, "{given:?}");
        done()
    }),
    // C-2362
    given(
        r#"^the (projector|policy|reactor) "(\w+)" of aggregate "order", its business logic running <logic runs>(?:, set to three tries)?(?:, and started again whenever it ends|, its platform setting three)?$"#,
        |w, c| {
            handler(w, c.text(0), c.text(1));
            done()
        },
    ),
    when(
        r#"^order "order-1" records OrderPlaced, and the call that gives it to the (?:projector|policy|reactor) "(\w+)", the only one open, breaks off before it is answered$"#,
        |w, c| {
            let stream = order_1(w);
            let children = children(w);
            let child = children.child(c.text(0));
            child.breaks(&Breaks::once(When::Everything));
            child.stays_away();
            children.records(&stream, "PlaceOrder", Vec::new());
            comes_to("it is given the event", 1, || {
                children.given(c.text(0)).len()
            });
            done()
        },
    ),
    then(
        r#"^that counts as one failed try, and the position of the (?:projector|policy|reactor) "(\w+)" does not pass the event$"#,
        |w, c| {
            let stream = order_1(w);
            let children = children(w);
            comes_to("a try counts", 1, || {
                children.unanswered(causes::BROKEN_OFF)
            });
            assert_eq!(children.position(c.text(0), &stream), 0);
            done()
        },
    ),
    then(
        r"^however long the logic then stays away, no further try is counted and no dead letter is written$",
        |w, _| {
            // Far more tries than the three that it is set to.
            let children = children(w);
            until("it is found away again and again", || {
                children.unanswered(causes::NOT_RUNNING) >= 10
            });
            assert_eq!(children.unanswered(causes::BROKEN_OFF), 1);
            assert_eq!(children.letters(), []);
            done()
        },
    ),
    when(r"^the logic can be reached$", |w, _| {
        let children = children(w);
        children.children[1].can_be_reached();
        done()
    }),
    then(
        r"^it is given the event again, with no later event of the order needed$",
        |w, _| {
            let children = children(w);
            let name = children.children[1].name.clone();
            comes_to("it is given again", 2, || children.given(&name).len());
            assert_eq!(sequences(&children.given(&name)), [0, 0]);
            done()
        },
    ),
    then(
        r"^it is asked for its verdict on the event, and acts only if that says so, with no later event of the order needed$",
        |w, _| {
            let children = children(w);
            let reactor = children.children[1].clone();
            until("it acts", || !reactor.acts().is_empty());
            children.block_on(children.app.quiet());
            let asked = reactor.asked();
            // Its first try ended its process before it acted.
            assert_eq!(asked.len(), 2, "before each try: {asked:?}");
            assert_eq!(reactor.acts(), asked[1..], "once, on the event asked about");
            done()
        },
    ),
    then(
        r#"^the position of the (?:projector|policy|reactor) "(\w+)" is past the event$"#,
        |w, c| {
            let stream = order_1(w);
            let children = children(w);
            until("it is past the event", || {
                children.position(c.text(0), &stream) == 1
            });
            assert_eq!(children.letters(), []);
            done()
        },
    ),
    // C-2378
    given(
        r#"^its process ends each time it is given the OrderPlaced event of (order "order-1"|all five orders)$"#,
        |w, c| {
            let one = c
                .text(0)
                .starts_with("order")
                .then(|| root_of(w, "order-1"));
            ends_each_time(w, one);
            done()
        },
    ),
    then(
        r#"^the (?:projector|policy|reactor) "\w+" is given the event of order "order-1" alone three times, each once its logic is back, and then no more$"#,
        |w, _| {
            let of = root_of(w, "order-1");
            let children = children(w);
            until("its tries are over", || !children.letters().is_empty());
            alone_three_times(&given_after(children), |one| one.of == of);
            done()
        },
    ),
    then(
        r"^one dead letter holds that event with the reason, counting three failures, and an alert is raised$",
        |w, _| {
            given_up(w, "ANGZARR_REASON_HANDLER_UNAVAILABLE");
            done()
        },
    ),
    then(
        r#"^the (?:projector|policy|reactor) "\w+" handles the OrderPlaced event of order "order-2", with no failure counted for it$"#,
        |w, _| {
            are_handled(w, &[order(2)]);
            done()
        },
    ),
    // C-2363
    given(
        r#"^the "order" upcaster, running <upcaster runs>, and order "order-1" that holds events of old forms at sequences 0 to 4$"#,
        |w, _| {
            let upcaster = (ComponentKindConfig::Upcaster, UPCASTER);
            runs(w, &[upcaster], 1);
            holds(w, "order-1", 4, ("PlaceOrderOfOld", 0));
            done()
        },
    ),
    when(
        r#"^a client sends order "order-1" an AddItem command, and the upcaster's call breaks off after it translated the first three$"#,
        |w, _| {
            breaks_off(w, "AddItem", (UPCASTER, When::Answered(3)));
            done()
        },
    ),
    then(
        r"^business logic is given nothing, and the client is answered UNAVAILABLE with reason (\w+)$",
        |w, c| {
            let children = children(w);
            assert_eq!(children.given(ORDER), []);
            let failure = children.failure();
            assert_eq!(
                (failure.code, &*failure.key),
                (Code::Unavailable, c.text(0))
            );
            done()
        },
    ),
    when(
        r"^the upcaster can be reached, and the client sends the command again$",
        |w, _| {
            let children = children(w);
            children.begins();
            children.sends_again();
            done()
        },
    ),
    then(
        r"^business logic is given all five in their new form, and the command is accepted$",
        |w, _| {
            let children = children(w);
            assert_eq!(sequences(&children.given(UPCASTER)), [0, 1, 2, 3, 4]);
            let given = children.given(ORDER);
            assert_eq!(sequences(&given), [0, 1, 2, 3, 4]);
            let events = given.iter().filter(|part| part.sequence.is_some());
            assert!({ events }.all(|part| part.name == child::NEW), "{given:?}");
            let answered = children.answered.take().expect("answered");
            assert_eq!(answered.expect("accepted").pages.len(), 1);
            done()
        },
    ),
    // C-2382
    given(
        r#"^the projector "(\w+)" of aggregate "order", set to three tries, whose upcaster, running <upcaster runs>, is started again whenever it ends$"#,
        |w, c| {
            let upcaster = (ComponentKindConfig::Upcaster, UPCASTER);
            let projector = (ComponentKindConfig::Projector, c.text(0));
            runs(w, &[projector, upcaster], THREE);
            done()
        },
    ),
    given(
        r#"^the upcaster's process ends each time it is given the old form of the OrderPlaced event of order "order-1"$"#,
        |w, _| {
            let of = root_of(w, "order-1");
            ends_each_time(w, Some(of));
            done()
        },
    ),
    when(
        r#"^order "order-1" has that event to be handled$"#,
        |w, _| {
            all_record(w, &[order(1)], "PlaceOrderOfOld");
            done()
        },
    ),
    then(
        r"^the upcaster is given it three times, each once it is back, and then no more$",
        |w, _| {
            let children = children(w);
            until("its tries are over", || !children.letters().is_empty());
            children.block_on(children.app.quiet());
            alone_three_times(&children.given(UPCASTER), |one| one.name == child::OLD);
            done()
        },
    ),
    then(
        r"^one dead letter holds the event with reason (\w+), counting three failures, and an alert is raised$",
        |w, c| {
            given_up(w, c.text(0));
            done()
        },
    ),
    // C-2439
    when(
        r#"^orders "order-1" to "order-5" each record OrderPlaced, and the process ends while all five events are open$"#,
        |w, _| {
            end_together(w, five(), "PlaceOrder");
            done()
        },
    ),
    then(
        r"^that counts as a try of none of them, and an alert names all five$",
        |w, _| {
            let named: Vec<String> = five().iter().map(|order| root_of(w, order)).collect();
            let children = children(w);
            let names = |line: &LoggedEvent| {
                let streams = line.field("stream").unwrap_or_default().replace('-', "");
                line.level.to_string() == "ERROR"
                    && named.iter().all(|stream| streams.contains(stream))
            };
            let named_all = || {
                children
                    .logged
                    .of(HANDLER)
                    .iter()
                    .filter(|line| names(line))
                    .count()
                    == 1
            };
            let told = comes_within(SAFETY_NET, named_all);
            assert!(told, "one alert names all five:\n{}", children.seen());
            done()
        },
    ),
    then(
        r"^each of the five is given again while nothing else is open$",
        |w, _| {
            let roots: BTreeSet<String> = five().iter().map(|order| root_of(w, order)).collect();
            let given = given_after(children(w));
            assert!(given.iter().all(|one| one.open == 1), "{given:?}");
            let again: BTreeSet<String> = given.into_iter().map(|one| one.of).collect();
            assert_eq!(again, roots);
            done()
        },
    ),
    then(
        r#"^the events of orders "order-2" to "order-5" are handled, with no failure counted$"#,
        |w, _| {
            are_handled(w, &five()[1..]);
            done()
        },
    ),
    then(
        r#"^the event of order "order-1" is on the DLQ after it ended the process three times alone(?:, counting three failures)?$"#,
        |w, _| {
            let of = root_of(w, "order-1");
            let children = children(w);
            until("its dead letter", || !children.letters().is_empty());
            let letter = letter(children);
            assert_eq!(letter.failures, THREE);
            assert_eq!(child::hex(letter.stream.root.as_ref()), of);
            alone_three_times(&given_after(children), |one| one.of == of);
            done()
        },
    ),
    // C-2440
    given(
        r#"^the (projector|policy|reactor) "(\w+)" of aggregate "order", its business logic running <logic runs>, whose process ended while the events of five orders were open$"#,
        |w, c| {
            handler(w, c.text(0), c.text(1));
            let of = root_of(w, "order-1");
            ends_each_time(w, Some(of));
            children(w).ends().stays_away();
            end_together(w, five(), "PlaceOrder");
            done()
        },
    ),
    given(r"^these five are being given again one by one$", |w, _| {
        let children = children(w);
        until("its logic is awaited", || {
            children.unanswered(causes::NOT_RUNNING) > 0
        });
        done()
    }),
    when(r#"^order "order-9" records an event$"#, |w, _| {
        all_record(w, &[order(9)], "PlaceOrder");
        children(w).ends().can_be_reached();
        done()
    }),
    then(
        r#"^the (?:projector|policy|reactor) "\w+" is not given it before each of the five was handled or is on the DLQ$"#,
        |w, _| {
            let handler = children(w).handler().to_string();
            is_handled(w, &handler, "order-9");
            let nine = root_of(w, "order-9");
            let given = given_after(children(w));
            let (last, before) = given.split_last().expect("it was given them");
            assert_eq!(last.of, nine, "{given:?}");
            assert!(before.iter().all(|one| one.of != nine && one.open == 1));
            are_handled(w, &five()[1..]);
            assert_eq!(letter(children(w)).failures, THREE);
            done()
        },
    ),
    then(
        r#"^after that it is given the events of several orders at once again, order "order-9" among them$"#,
        |w, _| {
            // None is answered before all three are open.
            children(w).ends().gathers(3, false);
            all_record(w, &[order(9), order(10), order(11)], "PlaceOrder");
            are_handled(w, &[order(10), order(11)]);
            let stream = w.cover("order", "order-9");
            let children = children(w);
            until("its next event is handled", || {
                children.position(children.handler(), &stream) == 2
            });
            done()
        },
    ),
    // C-2441
    given(
        r"^its process ended while the events of five orders were open, since it (was stopped from outside|can handle any of them, but not two of them at the same time)$",
        |w, c| {
            if c.text(0).starts_with("was") {
                stopped_from_outside(w, &five());
                return done();
            }
            children(w).ends().does_one_only();
            children(w).ends().stays_away();
            end_together(w, five(), "PlaceOrder");
            done()
        },
    ),
    when(r"^the logic is back$", |w, _| {
        children(w).ends().can_be_reached();
        done()
    }),
    then(
        r#"^"\w+" handles all five, no failure is counted for any of them, and no dead letter is written$"#,
        |w, _| {
            are_handled(w, &five());
            assert_eq!(children(w).letters(), []);
            done()
        },
    ),
    // C-2442
    when(
        r#"^its process is stopped from outside while the OrderPlaced event of order "order-1" is the only thing open, and is started again$"#,
        |w, _| {
            stopped_from_outside(w, &[order(1)]);
            children(w).ends().can_be_reached();
            done()
        },
    ),
    then(
        r#"^that counted as one failed try, and "(\w+)" handles the event, with no dead letter written$"#,
        |w, c| {
            is_handled(w, c.text(0), "order-1");
            let stream = order_1(w);
            assert_eq!(children(w).tries(&stream), 1);
            assert_eq!(children(w).letters(), []);
            done()
        },
    ),
    // C-2443
    given(
        r#"^the (projector) "(\w+)" of aggregate "order", its business logic running <logic runs>, and the OrderPlaced event of order "order-1" on the DLQ since it ended the process each time$"#,
        |w, c| {
            handler(w, c.text(0), c.text(1));
            let of = root_of(w, "order-1");
            ends_each_time(w, Some(of));
            all_record(w, &[order(1)], "PlaceOrder");
            let children = children(w);
            until("its dead letter", || !children.letters().is_empty());
            done()
        },
    ),
    when(
        r"^<what brings it back>, while events of other orders are being handled$",
        |w, _| {
            let what = w.row.get("what brings it back").cloned();
            comes_back(w, &what.expect("a row's"));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is given that event while nothing else is open$"#,
        |w, c| {
            let of = root_of(w, "order-1");
            let children = children(w);
            comes_to("three more tries", 2 * THREE as usize, || {
                children.letters()[0].failures as usize
            });
            alone_three_times(&children.given(c.text(0)), |one| one.of == of);
            done()
        },
    ),
    then(
        r"^if it ends the process again, no other event loses a try$",
        |w, _| {
            are_handled(w, &[order(2), order(3)]);
            done()
        },
    ),
    // C-2444
    then(r#"^"\w+" is not suspended by that crash$"#, |w, _| {
        // What suspends it is three dead letters, each of three tries alone.
        let children = children(w);
        if !locked(&children.suspended).is_empty() {
            assert_eq!(children.letters().len(), THREE as usize);
        }
        done()
    }),
    then(
        r"^once each of the five was given alone, it is not suspended, and handled the other four$",
        |w, _| {
            are_handled(w, &five()[1..]);
            let children = children(w);
            until("its dead letter", || !children.letters().is_empty());
            assert_eq!(letter(children).failures, THREE);
            assert!(locked(&children.suspended).is_empty());
            done()
        },
    ),
    then(
        r"^once each of the five was given alone, it was suspended when the third of them was on the DLQ$",
        |w, _| {
            let children = children(w);
            until("it is suspended", || {
                !locked(&children.suspended).is_empty()
            });
            let given = given_after(children);
            assert!(given.iter().all(|one| one.open == 1), "{given:?}");
            let failures = children.letters().into_iter().map(|one| one.failures);
            assert_eq!(failures.collect::<Vec<_>>(), [THREE; 3]);
            assert_eq!(*locked(&children.suspended), [children.handler()]);
            done()
        },
    ),
    // C-2446
    when(
        r"^five clients each send an AddItem command to an order of their own, and the process ends while all five are open$",
        |w, _| {
            let streams: Vec<Cover> = five().iter().map(|one| w.cover("order", one)).collect();
            let children = children(w);
            let made = streams.iter().map(|one| children.message(one, "AddItem"));
            let messages: Vec<Message> = made.collect();
            children.ends().gathers(messages.len(), true);
            children.answers = sent_at_once(children, &messages);
            children.at_once = messages;
            done()
        },
    ),
    then(
        r"^each client is answered UNAVAILABLE with reason (\w+), nothing is recorded, and an alert is raised$",
        |w, c| {
            let streams: Vec<Cover> = five().iter().map(|one| w.cover("order", one)).collect();
            let children = children(w);
            assert_eq!(children.answers.len(), 5);
            for answer in &children.answers {
                let error = answer.as_ref().expect_err("the process ended");
                assert_eq!((error.code, &*error.key), (Code::Unavailable, c.text(0)));
            }
            assert!(streams.iter().all(|stream| children.events(stream) == 0));
            let alerts = children.logged.of(HANDLER);
            assert!(alerts.iter().any(|line| line.level.to_string() == "ERROR"));
            done()
        },
    ),
    when(
        r"^the logic is back, and each client sends the same again$",
        |w, _| {
            // Somebody else's command says when it is.
            let stream = w.cover("order", "order-6");
            let children = children(w);
            children.sent = Some(children.message(&stream, "AddItem"));
            children.sends_again();
            // None is answered before all five are open.
            children.ends().gathers(5, false);
            children.answers = sent_at_once(children, &children.at_once);
            done()
        },
    ),
    then(
        r"^all five are decided, and none had to wait for another$",
        |w, _| {
            let children = children(w);
            assert_eq!(children.answers.len(), 5);
            for answer in &children.answers {
                assert_eq!(answer.as_ref().expect("accepted").pages.len(), 1);
            }
            done()
        },
    ),
    // C-2447
    when(
        r#"^it ends while old events of orders "order-1" to "order-5" are open there$"#,
        |w, _| {
            end_together(w, five(), "PlaceOrderOfOld");
            done()
        },
    ),
    // C-2571
    given(
        r#"^the (projector|policy) "(\w+)" of aggregate "order", its business logic running <logic runs>, has handled order "order-1" up to sequence 4$"#,
        |w, c| {
            has_handled_to_4(w, c.text(0), c.text(1));
            done()
        },
    ),
    when(
        r#"^the event at sequence 7 of order "order-1" comes$"#,
        |w, _| {
            comes_at_7(w, 6);
            done()
        },
    ),
    then(
        r"^its logic is given the events at sequences 5, 6 and 7 in one call, each only when the one before it is handled$",
        |w, _| {
            let stream = order_1(w);
            let children = children(w);
            assert_eq!(children.sequences_given(), [5, 6]);
            children.ends().holds_no_more();
            let handler = children.handler();
            until("all are handled", || {
                children.position(handler, &stream) == 8
            });
            assert_eq!(children.sequences_given(), [5, 6, 7]);
            assert!(in_one_call(&children.given(handler)));
            assert!(children.reads() - children.read > FOR_THE_COMMAND);
            done()
        },
    ),
    when(
        r#"^the event at sequence 8 of order "order-1" comes next$"#,
        |w, _| {
            let stream = order_1(w);
            let children = children(w);
            children.begins();
            children.records(&stream, "PlaceOrder", Vec::new());
            let handler = children.handler();
            until("it is handled", || children.position(handler, &stream) == 9);
            done()
        },
    ),
    then(
        r"^its logic is given that event alone in a call, and no event is read from the store$",
        |w, _| {
            let children = children(w);
            assert_eq!(children.sequences_given(), [8]);
            let all = children.ends().given();
            let [.., before, last] = &all[..] else {
                panic!("it was given several: {all:?}");
            };
            assert_ne!(before.call, last.call);
            assert_eq!(children.reads() - children.read, FOR_THE_COMMAND);
            done()
        },
    ),
    // C-2572
    given(
        r#"^the (projector|policy) "(\w+)" of aggregate "order", its business logic running <logic runs>, is given the events of order "order-1" at sequences 5, 6 and 7 in one call(?:, and nothing else is open there)?$"#,
        |w, c| {
            has_handled_to_4(w, c.text(0), c.text(1));
            comes_at_7(w, 5);
            done()
        },
    ),
    when(
        r"^the call breaks off after 5 was handled, before 6 was answered$",
        |w, _| {
            let child = children(w).ends();
            child.breaks(&Breaks::once(When::Everything));
            child.stays_away();
            child.holds_no_more();
            done()
        },
    ),
    then(
        r"^that is one failed try of the event at sequence 6, and the event at sequence 5 is not given again$",
        |w, _| {
            let stream = order_1(w);
            let children = children(w);
            comes_to("a try counts", 1, || children.tries(&stream));
            let tried: Vec<_> = locked(&children.failed)
                .iter()
                .filter(|failed| failed.outcome == Outcome::Tried)
                .map(|failed| failed.sequence)
                .collect();
            assert_eq!(tried, [Some(6)]);
            assert_eq!(children.position(children.handler(), &stream), 6);
            assert_eq!(children.sequences_given(), [5, 6]);
            done()
        },
    ),
    then(
        r"^once the logic can be reached it is given the events at sequences 6 and 7, in one call$",
        |w, _| {
            let stream = order_1(w);
            let children = children(w);
            children.ends().can_be_reached();
            let handler = children.handler();
            until("all are handled", || {
                children.position(handler, &stream) == 8
            });
            assert_eq!(children.sequences_given(), [5, 6, 6, 7]);
            let given = children.given(handler);
            assert!(in_one_call(&given[..2]) && in_one_call(&given[2..]));
            assert_eq!(children.tries(&stream), 1);
            done()
        },
    ),
    // C-2573
    when(
        r"^its logic handles the event at sequence 5, and fails permanently on the one at sequence 6$",
        |w, _| {
            let child = children(w).ends();
            child.fails(6);
            child.holds_no_more();
            done()
        },
    ),
    then(
        r"^one dead letter holds the event at sequence 6, and names no other$",
        |w, _| {
            let stream = order_1(w);
            let children = children(w);
            until("its dead letter", || !children.letters().is_empty());
            let letter = letter(children);
            assert_eq!(letter.stream, stream);
            assert_eq!(letter.event.plain_sequence(), 6);
            done()
        },
    ),
    then(
        r#"^the position of the (?:projector|policy) "(\w+)" is past sequence 5, and it is not given the event at sequence 7$"#,
        |w, c| {
            let stream = order_1(w);
            let children = children(w);
            children.block_on(children.app.quiet());
            assert_eq!(children.position(c.text(0), &stream), 6);
            assert_eq!(children.sequences_given(), [5, 6]);
            done()
        },
    ),
    when(r#"^order "order-1" records its next event$"#, |w, _| {
        let stream = order_1(w);
        let children = children(w);
        children.begins();
        children.ends().fails_no_more();
        children.records(&stream, "PlaceOrder", Vec::new());
        done()
    }),
    then(
        r#"^the (?:projector|policy) "(\w+)" is given the event at sequence 6 first$"#,
        |w, c| {
            let stream = order_1(w);
            let children = children(w);
            until("all are handled", || {
                children.position(c.text(0), &stream) == 9
            });
            assert_eq!(children.sequences_given(), [6, 7, 8]);
            assert_eq!(children.letters(), []);
            done()
        },
    ),
];

/// Why (BUS-AWAY-001): an upcaster that is stopped while it is asked for an event was asked
/// once, and one that is away afterwards not at all. Were its absence counted too, each
/// restart of an upcaster would leave a dead letter of an event with nothing wrong.
#[test]
fn an_upcaster_that_is_stopped_in_a_call_and_stays_away_costs_one_try() {
    let beside = [
        (ComponentKindConfig::Projector, PROJECTOR),
        (ComponentKindConfig::Upcaster, UPCASTER),
    ];
    let mut children = Children::run(&beside, THREE);
    let stream = an_order(1);
    children.ends().gathers(usize::MAX, false);
    children.records(&stream, "PlaceOrderOfOld", Vec::new());
    until("the upcaster has the event", || {
        !children.ends().given().is_empty()
    });
    children.ends().stays_away();
    children.ends().is_stopped();
    // Far more tries than the three that the projector is set to.
    until("the upcaster is found away again and again", || {
        let failed = locked(&children.failed);
        let held = |failed: &&Failed| matches!(failed.outcome, Outcome::Held { .. });
        failed.iter().filter(held).count() >= 10
    });
    assert_eq!(children.tries(&stream), 1, "{}", children.seen());
    assert_eq!(children.letters(), []);
    children.ends().gathers_no_more();
    children.ends().can_be_reached();
    until("the event is handled", || {
        children.position(PROJECTOR, &stream) == 1
    });
    assert_eq!(children.tries(&stream), 1);
}

/// Order `n`'s stream.
fn an_order(n: u8) -> Cover {
    Cover {
        aggregate: "order".to_string(),
        root: Some(Uuid::from_bytes([n; 16])),
        edition: None,
    }
}

/// The projector of the tests here.
const PROJECTOR: &str = "OrderSummary";

/// The projector and the upcaster that it needs, each of them up.
fn a_projector_and_its_upcaster() -> Children {
    let beside = [
        (ComponentKindConfig::Projector, PROJECTOR),
        (ComponentKindConfig::Upcaster, UPCASTER),
    ];
    let mut children = Children::run(&beside, THREE);
    let before = an_order(2);
    children.records(&before, "PlaceOrderOfOld", Vec::new());
    until("it is up", || children.position(PROJECTOR, &before) == 1);
    children
}

/// Why (PLATFORM-CALL-002, BUS-AWAY-001): a projector's process that ends with an event's
/// call open, and then its upcaster's that ends with a call for the same event open, are two
/// programs that ended, each by what may be the event's doing: two tries, and neither
/// absence one more. A scenario that means to cost an event the upcaster's try alone has
/// its projector gone, and known to be, before the event comes ([`Children::loses`]).
#[test]
fn a_projector_and_then_its_upcaster_that_end_in_a_call_cost_a_try_each() {
    let mut children = a_projector_and_its_upcaster();
    let stream = an_order(1);
    let projector = children.child(PROJECTOR);
    projector.stays_away();
    projector.breaks(&Breaks::once(When::Everything));
    children.records(&stream, "PlaceOrderOfOld", Vec::new());
    comes_to("the projector's", 1, || children.tries(&stream));
    loses_its_upcaster_in_a_call(&mut children);
    comes_to("the upcaster's", 2, || children.tries(&stream));
    assert_eq!(children.letters(), []);
    children.child(PROJECTOR).can_be_reached();
    children.ends().can_be_reached();
    until("the event is handled", || {
        children.position(PROJECTOR, &stream) == 1
    });
    assert_eq!(children.tries(&stream), 2, "{}", children.seen());
}

/// Why: a scenario that has an event wait for a handler counts its tries from none. The
/// process that was told to end is still given the event unless its end is waited for, and
/// here it ends half a second later, so that it would be each time.
#[test]
fn an_event_that_comes_once_its_projector_is_lost_costs_no_try() {
    let mut children = a_projector_and_its_upcaster();
    let stream = an_order(1);
    children.loses_by(PROJECTOR, |child| Some(child.is_stopped_slowly()));
    children.records(&stream, "PlaceOrder", Vec::new());
    until("it is found away", || {
        children.unanswered(causes::NOT_RUNNING) >= 10
    });
    assert_eq!(children.tries(&stream), 0, "{}", children.seen());
}
