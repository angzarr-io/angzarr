//! Business logic in a process of its own, as an application's child is: this
//! very test binary, run again by an [`App`]'s host as
//! `<test binary> --exact tests::child::entry --nocapture`, with [`SHARED`]
//! naming the files that it shares with the scenario; [`entry`] is a no-op in every
//! other run.
//!
//! It serves one component of [`KIND`], and writes each part of what it is given
//! to [`LOG`] as it comes ([`Given`]), before anything else. A
//! scenario has it break a call off by [`BREAKS`] ([`Breaks`]), and keeps it away
//! by [`AWAY`]: as long as that file is there, it ends as soon as it is started.
//! By [`GATHERS`] a call that was given everything waits until so many were, and
//! by [`ONE_ONLY`] the process ends as soon as two were. It answers no event at the
//! sequence of [`HOLDS`], and fails for good on one at that of [`FAILS`], as long as
//! those are there.
//!
//! An aggregate answers each command and fact with the one event of its type
//! ([`TAKES`]), the message's bytes its own; a projector and a policy make
//! nothing of an event; a reactor writes down each act that it did ([`ACTS`]), and
//! says by that whether it did an event's; an upcaster brings an old form to its new one
//! ([`RULES`]), its bytes kept.
//!
//! [`App`]: angzarr_embedded_host::App

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use angzarr_embedded::angzarr_ports::runtime_readiness::{LIVENESS_SERVICE, READINESS_SERVICE};
use angzarr_embedded::angzarr_proto::payload::Value;
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::v1::{
    self as pb, component_descriptor::Kind, event_page, ComponentKind, EventPage,
};
use angzarr_embedded::Any;
use angzarr_embedded_host::angzarr_embedded_host_config::{ComponentConfig, Launch};
use angzarr_proto_component::calls::EventPart;
use angzarr_proto_component::v1::command_handler_service_server as commands;
use angzarr_proto_component::v1::component_service_server as component;
use angzarr_proto_component::v1::policy_service_server as policy;
use angzarr_proto_component::v1::projector_service_server as projector;
use angzarr_proto_component::v1::reactor_service_server as reactor;
use angzarr_proto_component::v1::upcaster_service_server as upcaster;
use angzarr_proto_component::v1::DescribeRequest;
use tokio::net::{UnixListener, UnixStream};
use tonic::codegen::tokio_stream::{self, Stream, StreamExt as _};
use tonic::codegen::{http, Body, Bytes};
use tonic::{Request, Response, Status, Streaming};

use file_system::{Fs as _, Open, Perms};
use os::Mode;

use crate::tests::fs;

/// What the paths of the files begin with that the child shares with its
/// scenario.
const SHARED: &str = "ANGZARR_CONFORMANCE_CHILD";
/// The name that it describes itself by.
const NAME: &str = "ANGZARR_CONFORMANCE_NAME";
/// What it is.
const KIND: &str = "ANGZARR_CONFORMANCE_KIND";

/// The name of the order's own component.
pub(crate) const ORDER: &str = "Order";

/// Its file of what it was given, a line for each part.
const LOG: &str = "given";
/// A reactor's files of what it was asked its verdict on, and of its acts: a line
/// for each, the stream's root and the event's sequence.
const ASKED: &str = "asked";
const ACTS: &str = "acts";
/// Its file of how its calls break off.
const BREAKS: &str = "breaks";
/// Its file that is there while the logic is to stay away.
const AWAY: &str = "away";

/// Its file of how many calls are to be open before any is answered, and whether the
/// process ends then. It is gone once they were, unless it is so [`EACH_TIME`].
const GATHERS: &str = "gathers";
const EACH_TIME: &str = "each";
/// Its file of how it answers of its liveness from the moment that it is up.
const HEALTH: &str = "health";
/// Its file of the sequence of the event that it does not answer yet.
const HOLDS: &str = "holds";
/// Its file of the sequence of the event that it fails on for good.
const FAILS: &str = "fails";
/// Its file that is there if it can do one thing at a time alone.
const ONE_ONLY: &str = "one-only";

/// Each message that the order takes, and the event that it records of it. The
/// last is of a release that wrote old forms.
const TAKES: [(&str, &str); 4] = [
    ("AddItem", "orders.v1.ItemAdded"),
    ("PlaceOrder", "orders.v1.OrderPlaced"),
    ("RecordShipmentDispatch", "orders.v1.ShipmentDispatched"),
    ("PlaceOrderOfOld", OLD),
];
/// The one that is a fact.
pub(crate) const FACT: &str = "RecordShipmentDispatch";
/// The old form of an event, and its new one.
pub(crate) const OLD: &str = "orders.v0.OrderPlaced";
pub(crate) const NEW: &str = "orders.v1.OrderPlaced";

/// The full name of the message `name`.
pub(crate) fn message(name: &str) -> String {
    format!("orders.v1.{name}")
}

/// How a component's calls break off.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Breaks {
    pub(crate) when: When,
    /// Of this stream alone, its root in hex, where one is named.
    pub(crate) of: Option<String>,
    /// Every time, or the next time alone.
    pub(crate) each: bool,
}

/// The moment of a call that breaks off.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum When {
    /// The process ends once it was given so many parts.
    Given(usize),
    /// The process ends once it was given everything, before it answers.
    Everything,
    /// Its answers come, so many of them, and then nothing, and the call is over
    /// without the word that says that it is: nothing here can end the process
    /// between the two and be sure that the answers left it.
    Answered(usize),
    /// A part of its answer comes, and the call is over so.
    Begun,
}

impl Breaks {
    /// The next call alone, `when`.
    pub(crate) fn once(when: When) -> Breaks {
        Breaks {
            when,
            of: None,
            each: false,
        }
    }

    fn written(&self) -> String {
        let (when, count) = match self.when {
            When::Given(parts) => ("given", parts),
            When::Everything => ("everything", 0),
            When::Answered(answers) => ("answered", answers),
            When::Begun => ("begun", 0),
        };
        let of = self.of.as_deref().unwrap_or("-");
        format!("{when} {count} {of} {}", self.each)
    }

    fn read(text: &str) -> Breaks {
        let fields: Vec<&str> = text.split(' ').collect();
        let [when, count, of, each] = fields[..] else {
            panic!("no way to break off: {text}");
        };
        let count = count.parse().expect("a count");
        Breaks {
            when: match when {
                "given" => When::Given(count),
                "everything" => When::Everything,
                "begun" => When::Begun,
                _ => When::Answered(count),
            },
            of: Some(of).filter(|of| *of != "-").map(str::to_string),
            each: each == "true",
        }
    }
}

/// One part of what a child was given, as it wrote it down.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Given {
    /// The process that was given it.
    pub(crate) by: u32,
    /// Which of its calls, from 0. All that one stream brings is one call.
    pub(crate) call: usize,
    /// The event's sequence; none for a message.
    pub(crate) sequence: Option<u64>,
    /// Its stream's root in hex, where its call names one with it.
    pub(crate) of: String,
    /// The type's full name.
    pub(crate) name: String,
    /// How long its payload is.
    pub(crate) length: usize,
    /// How many calls were open there, its own among them.
    pub(crate) open: usize,
}

/// What a scenario has of a child: the files between the two.
#[derive(Clone)]
pub(crate) struct Child {
    shared: PathBuf,
    kind: ComponentKind,
    pub(crate) name: String,
}

impl Child {
    /// The component `name`, a `kind`, whose files are made in `dir`.
    pub(crate) fn new(dir: &Path, kind: ComponentKind, name: &str) -> Child {
        Child {
            shared: dir.join(name),
            kind,
            name: name.to_string(),
        }
    }

    /// How its process is started.
    fn launch(&self) -> Launch {
        let binary = std::env::current_exe().expect("this binary");
        let launch = [
            &*binary.to_string_lossy(),
            "--exact",
            "tests::child::entry",
            "--nocapture",
        ];
        // An upcaster belongs to its aggregate's component, and names that alone.
        let describes = match self.kind {
            ComponentKind::Upcaster => ORDER,
            _ => &self.name,
        };
        let env = [
            (SHARED, &*self.shared.to_string_lossy()),
            (NAME, describes),
            (KIND, self.kind.as_str_name()),
        ];
        let env = env.map(|(name, value)| (name.to_string(), value.to_string()));
        Launch {
            command: launch.map(str::to_string).to_vec(),
            dir: None,
            env: BTreeMap::from(env),
            inherit_env: false,
        }
    }

    /// The entries of `children` in an application's configuration, the upcaster in that
    /// of the [`ORDER`].
    pub(crate) fn entries(children: &[Child]) -> Vec<(String, ComponentConfig)> {
        let is = |child: &&Child| child.kind == ComponentKind::Upcaster;
        let upcaster = children.iter().find(is).map(Child::launch);
        let entry = |child: &Child| {
            let launch = child.launch();
            let entry = ComponentConfig {
                launch: Some(launch.command),
                env: launch.env,
                inherit_env: Some(false),
                upcaster: upcaster.clone().filter(|_| child.name == ORDER),
                ..ComponentConfig::default()
            };
            (child.name.clone(), entry)
        };
        children
            .iter()
            .filter(|child| !is(child))
            .map(entry)
            .collect()
    }

    /// Its calls break off so from here on.
    pub(crate) fn breaks(&self, breaks: &Breaks) {
        writes(&self.file(BREAKS), &breaks.written());
    }

    /// Its logic stays away once its process ends, until it can be reached again.
    pub(crate) fn stays_away(&self) {
        writes(&self.file(AWAY), "");
    }

    pub(crate) fn can_be_reached(&self) {
        fs().remove_file(&self.file(AWAY)).expect("removed");
    }

    /// No call is answered before `open` of them are, and if it `ends` then, none is.
    pub(crate) fn gathers(&self, open: usize, ends: bool) {
        writes(&self.file(GATHERS), &format!("{open} {ends}"));
    }

    /// No call is answered before `open` of them are, and then the process ends, each time.
    pub(crate) fn gathers_each_time(&self, open: usize) {
        writes(&self.file(GATHERS), &format!("{open} {EACH_TIME}"));
    }

    /// Each of its processes says of itself that it is not well, or, `silent`, not how it
    /// is, once it is up.
    pub(crate) fn is_unwell(&self, silent: bool) {
        writes(&self.file(HEALTH), &silent.to_string());
    }

    /// Whether the calls that were to be open together are still waited for.
    pub(crate) fn is_gathering(&self) -> bool {
        fs().exists(&self.file(GATHERS)).expect("it says")
    }

    /// Whatever is open is answered.
    pub(crate) fn gathers_no_more(&self) {
        fs().remove_file(&self.file(GATHERS)).expect("removed");
    }

    /// The event at `sequence` is not answered before it `holds_no_more`.
    pub(crate) fn holds(&self, sequence: u64) {
        writes(&self.file(HOLDS), &sequence.to_string());
    }

    pub(crate) fn holds_no_more(&self) {
        fs().remove_file(&self.file(HOLDS)).expect("removed");
    }

    /// It fails for good on the event at `sequence`, until it `fails_no_more`.
    pub(crate) fn fails(&self, sequence: u64) {
        writes(&self.file(FAILS), &sequence.to_string());
    }

    pub(crate) fn fails_no_more(&self) {
        fs().remove_file(&self.file(FAILS)).expect("removed");
    }

    /// Its process ends whenever two calls are open.
    pub(crate) fn does_one_only(&self) {
        writes(&self.file(ONE_ONLY), "");
    }

    /// Its process, which was given something, is ended from outside.
    pub(crate) fn is_stopped(&self) {
        let by = self.given().last().expect("it was given something").by;
        let killed = std::process::Command::new("kill")
            .args(["-9", &by.to_string()])
            .status();
        assert!(killed.expect("it runs").success());
    }

    /// As [`Child::is_stopped`], but the process does nothing from now on and is gone only
    /// after a while, as one is that ends on a busy machine: what kills it then.
    pub(crate) fn is_stopped_slowly(&self) -> std::process::Child {
        let by = self.given().last().expect("it was given something").by;
        let frozen = std::process::Command::new("kill")
            .args(["-STOP", &by.to_string()])
            .status();
        assert!(frozen.expect("it runs").success());
        let killing = std::process::Command::new("sh")
            .args(["-c", &format!("sleep 0.5; kill -9 {by}")])
            .spawn();
        killing.expect("it runs")
    }

    fn file(&self, name: &str) -> PathBuf {
        self.shared.with_extension(name)
    }

    /// Everything that it was given, as it came.
    pub(crate) fn given(&self) -> Vec<Given> {
        lines(&self.file(LOG)).iter().map(read).collect()
    }
}

impl Child {
    /// What it was asked its verdict on.
    pub(crate) fn asked(&self) -> Vec<String> {
        lines(&self.file(ASKED))
    }

    /// What it acted on.
    pub(crate) fn acts(&self) -> Vec<String> {
        lines(&self.file(ACTS))
    }
}

fn lines(path: &Path) -> Vec<String> {
    let text = fs().read_to_string(path).unwrap_or_default();
    // A line that is being written is none yet.
    let whole = text.rfind('\n').map_or("", |end| &text[..end]);
    whole.lines().map(str::to_string).collect()
}

fn read(line: &String) -> Given {
    let fields: Vec<&str> = line.split(' ').collect();
    let [by, call, sequence, of, name, length, open] = fields[..] else {
        panic!("no part of a call: {line}");
    };
    Given {
        by: by.parse().expect("a process"),
        call: call.parse().expect("a call"),
        sequence: sequence.parse().ok(),
        of: of.to_string(),
        name: name.to_string(),
        length: length.parse().expect("a length"),
        open: open.parse().expect("a count"),
    }
}

/// `root`, in hex.
pub(crate) fn hex(root: Option<&pb::Uuid>) -> String {
    let bytes = root.map(|root| root.value.to_vec()).unwrap_or_default();
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

// ---------------------------------------------------------------- the process

/// `text`, all that the file `path` holds from here on.
fn writes(path: &Path, text: &str) {
    let written = fs().write_atomic(path, text.as_bytes(), Perms::Exact(Mode::FILE));
    written.expect("written");
}

/// Appends `line` to its file `name`.
fn appends(name: &str, line: &str) {
    let file = fs().open(&shared(name), Open::Append(Mode::FILE));
    let written = file.and_then(|mut file| file.write_all(format!("{line}\n").as_bytes()));
    written.expect("written");
}

/// Its file `name`.
fn shared(name: &str) -> PathBuf {
    PathBuf::from(std::env::var(SHARED).expect("a child")).with_extension(name)
}

/// How many calls are open.
static OPEN: AtomicUsize = AtomicUsize::new(0);

/// How many of them were given everything. A call is open here once its headers came,
/// when the coordinator may have sent nothing of it yet: ended then, it is one that
/// never reached the logic.
static WHOLE: AtomicUsize = AtomicUsize::new(0);

/// Held while a call looks whether it waits, and by the one that ends the process,
/// so that no other goes on and is answered meanwhile.
static LOOKS: Mutex<()> = Mutex::new(());

/// One call to it, and how it breaks off, if it is to.
struct Call {
    number: usize,
    breaks: Option<Breaks>,
    parts: usize,
    /// Whether it is counted in [`WHOLE`].
    whole: bool,
}

/// The number of the next call to it.
fn next_call() -> usize {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    CALLS.fetch_add(1, Ordering::SeqCst)
}

/// Whether its file `name` names `sequence`.
fn names(name: &str, sequence: Option<u64>) -> bool {
    let named = fs().read_to_string(&shared(name)).ok();
    sequence.is_some_and(|sequence| named == Some(sequence.to_string()))
}

impl Call {
    /// A part of call `number` that is open from here on: all of it, or, of several
    /// events, one.
    fn begins(number: usize) -> Call {
        OPEN.fetch_add(1, Ordering::SeqCst);
        let breaks = fs().read_to_string(&shared(BREAKS)).ok();
        Call {
            number,
            breaks: breaks.map(|text| Breaks::read(&text)),
            parts: 0,
            whole: false,
        }
    }

    /// It was given `payload`, the event at `sequence` if it is one, of the stream
    /// rooted at `of`.
    fn given(&mut self, sequence: Option<u64>, of: &str, payload: &Any) {
        let (by, call) = (std::process::id(), self.number);
        let sequence = sequence.map_or("-".to_string(), |at| at.to_string());
        let name = name_of(payload);
        let length = payload.value.len();
        let open = OPEN.load(Ordering::SeqCst);
        let line = format!("{by} {call} {sequence} {of} {name} {length} {open}");
        appends(LOG, &line);
        self.parts += 1;
        let breaks = self.breaks.take();
        self.breaks = breaks.filter(|breaks| breaks.of.as_deref().is_none_or(|one| one == of));
        if self.breaks_off(When::Given(self.parts)) {
            std::process::exit(7);
        }
    }

    /// It was given everything: `answer`, and, where the call is to break off
    /// within it, only so many of its messages.
    fn answers<T>(mut self, mut answer: Vec<T>) -> Response<Vec<T>> {
        if self.breaks_off(When::Everything) {
            std::process::exit(7);
        }
        let when = self.breaks.as_ref().map(|breaks| breaks.when);
        let unclosed = match when {
            Some(When::Answered(begun)) => {
                answer.truncate(begun);
                Unclosed::Whole
            }
            Some(When::Begun) => Unclosed::Begun,
            _ => return Response::new(answer),
        };
        when.map(|when| self.breaks_off(when));
        let mut response = Response::new(answer);
        response.extensions_mut().insert(unclosed);
        response
    }

    /// Whether it breaks off `now`, which it then has done, if it was to once.
    fn breaks_off(&mut self, now: When) -> bool {
        let breaks = self.breaks.take_if(|breaks| breaks.when == now);
        if breaks.as_ref().is_some_and(|breaks| !breaks.each) {
            fs().remove_file(&shared(BREAKS)).expect("removed");
        }
        breaks.is_some()
    }
}

impl Call {
    /// It was given everything. Resolves once as many calls were as are to be
    /// ([`GATHERS`]), which ends the process if it is said to.
    async fn gathered(&mut self) {
        self.whole = true;
        WHOLE.fetch_add(1, Ordering::SeqCst);
        while !goes_on() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// Whether a call that was given everything is to wait no longer.
fn goes_on() -> bool {
    let _looks = LOOKS.lock().unwrap_or_else(PoisonError::into_inner);
    let whole = WHOLE.load(Ordering::SeqCst);
    let Ok(text) = fs().read_to_string(&shared(GATHERS)) else {
        if whole > 1 && fs().exists(&shared(ONE_ONLY)).expect("it says") {
            std::process::exit(7);
        }
        return true;
    };
    let (many, ends) = text.split_once(' ').expect("a count, and whether it ends");
    if whole < many.parse().expect("a count") {
        return false;
    }
    if ends != EACH_TIME {
        let _ = fs().remove_file(&shared(GATHERS));
    }
    if ends != "false" {
        // Time for any other to be answered, if it could be.
        tokio::task::block_in_place(|| std::thread::sleep(Duration::from_millis(20)));
        std::process::exit(7);
    }
    true
}

impl Drop for Call {
    fn drop(&mut self) {
        OPEN.fetch_sub(1, Ordering::SeqCst);
        WHOLE.fetch_sub(self.whole.into(), Ordering::SeqCst);
    }
}

fn name_of(payload: &Any) -> &str {
    payload.type_url.rsplit('/').next().unwrap_or_default()
}

fn any(name: &str, value: Value) -> Any {
    Any {
        type_url: format!("type.googleapis.com/{name}"),
        value,
    }
}

/// The event of `page`, and where it is.
fn event_of(page: EventPage) -> (Option<u64>, Any) {
    let sequence = page.sequence.map(|at| at.sequence);
    match page.body {
        Some(event_page::Body::Event(event)) => (sequence, event),
        _ => (sequence, Any::default()),
    }
}

/// The child's entry: a no-op unless this run is one.
#[test]
fn entry() {
    if std::env::var_os(SHARED).is_none() {
        return;
    }
    if fs().exists(&shared(AWAY)).expect("it says") {
        std::process::exit(3);
    }
    std::thread::spawn(|| {
        let _ = std::io::copy(&mut std::io::stdin(), &mut std::io::sink());
        std::process::exit(0);
    });
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    runtime.block_on(serves());
}

/// Its services on the socket that its host names, until it ends.
async fn serves() {
    let socket = std::env::var("ANGZARR_SOCKET").expect("its host names a socket");
    let _ = fs().remove_file(Path::new(&socket));
    let connections = Connections(UnixListener::bind(&socket).expect("it listens"));
    let (reporter, health) = tonic_health::server::health_reporter();
    let _ = REPORTER.set(reporter.clone());
    for service in [LIVENESS_SERVICE, READINESS_SERVICE] {
        let serving = tonic_health::ServingStatus::Serving;
        reporter.set_service_status(service, serving).await;
    }
    let mut server = tonic::transport::Server::builder()
        .layer(tower::util::MapResponseLayer::new(unclosed))
        .add_service(health)
        .add_service(component::ComponentServiceServer::new(Logic));
    server = match kind() {
        ComponentKind::Aggregate => {
            server.add_service(commands::CommandHandlerServiceServer::new(Logic))
        }
        ComponentKind::Policy => server.add_service(policy::PolicyServiceServer::new(Logic)),
        ComponentKind::Projector => {
            server.add_service(projector::ProjectorServiceServer::new(Logic))
        }
        ComponentKind::Reactor => server.add_service(reactor::ReactorServiceServer::new(Logic)),
        ComponentKind::Upcaster => server.add_service(upcaster::UpcasterServiceServer::new(Logic)),
        other => panic!("no child is one: {other:?}"),
    };
    let served = server.serve_with_incoming(connections).await;
    served.expect("it serves until it ends");
}

fn kind() -> ComponentKind {
    let kind = std::env::var(KIND).expect("a kind");
    ComponentKind::from_str_name(&kind).expect("one of them")
}

/// The connections to its socket.
struct Connections(UnixListener);

impl Stream for Connections {
    type Item = std::io::Result<UnixStream>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0
            .poll_accept(cx)
            .map(|accepted| Some(accepted.map(|(connection, _)| connection)))
    }
}

/// Marks an answer whose call is over without the status that closes it.
#[derive(Clone, Copy)]
enum Unclosed {
    /// Its messages are whole.
    Whole,
    /// Only a part of the first one comes.
    Begun,
}

/// `response`, its closing status withheld where it is marked [`Unclosed`].
fn unclosed(response: http::Response<tonic::body::Body>) -> http::Response<tonic::body::Body> {
    match response.extensions().get::<Unclosed>() {
        Some(&how) => response.map(|body| tonic::body::Body::new(Withheld(body, how))),
        None => response,
    }
}

struct Withheld(tonic::body::Body, Unclosed);

impl Body for Withheld {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, Status>>> {
        let frame = std::task::ready!(Pin::new(&mut self.0).poll_frame(cx));
        let closes = matches!(&frame, Some(Ok(frame)) if frame.is_trailers());
        let part = |frame: http_body::Frame<Bytes>| match self.1 {
            Unclosed::Whole => frame,
            Unclosed::Begun => frame.map_data(|data| data.slice(..data.len() - 1)),
        };
        Poll::Ready(frame.filter(|_| !closes).map(|frame| frame.map(part)))
    }
}

/// What the process says of its health.
static REPORTER: std::sync::OnceLock<tonic_health::server::HealthReporter> =
    std::sync::OnceLock::new();

/// The last that its host asks of a process before it is up: from here on it says of its
/// liveness what its scenario has it say ([`HEALTH`]).
async fn is_up() {
    let Ok(silent) = fs().read_to_string(&shared(HEALTH)) else {
        return;
    };
    let reporter = REPORTER.get().expect("it serves");
    if silent == "true" {
        return reporter
            .clone()
            .clear_service_status(LIVENESS_SERVICE)
            .await;
    }
    let unwell = tonic_health::ServingStatus::NotServing;
    reporter.set_service_status(LIVENESS_SERVICE, unwell).await;
}

/// The business logic of whatever it is.
struct Logic;

const PROGRAM_VERSION: &str = "1";

/// The aggregate's decision on `payload`: the event that it takes it as.
fn decided(payload: &Any) -> cpb::Accepted {
    let takes = TAKES
        .iter()
        .find(|(taken, _)| message(taken) == name_of(payload));
    let (_, event) = takes.expect("a message of the order's");
    cpb::Accepted {
        events: vec![any(event, payload.value.clone())],
        state: None,
    }
}

/// Everything of `parts`, each written down as it comes; `of` says what it is.
async fn everything<T>(
    mut parts: Streaming<T>,
    mut of: impl FnMut(T) -> (Option<u64>, String, Any),
) -> Result<(Call, Vec<(Option<u64>, Any)>), Status> {
    let mut call = Call::begins(next_call());
    let mut given = Vec::new();
    while let Some(part) = parts.message().await? {
        let (sequence, root, payload) = of(part);
        call.given(sequence, &root, &payload);
        given.push((sequence, payload));
    }
    call.gathered().await;
    Ok((call, given))
}

/// Its only answer.
fn only<T>(answers: Response<Vec<T>>) -> Response<T> {
    answers.map(|mut answers| answers.pop().expect("one answer"))
}

/// The stream that `event` says it is of: an upcaster is told of none, so an old form
/// that a scenario tells apart holds its stream's root.
fn marked(event: &Any) -> String {
    match event.value.len() {
        16 => hex(Some(&pb::Uuid {
            value: event.value.clone().into(),
        })),
        _ => none(),
    }
}

fn none() -> String {
    "-".to_string()
}

#[tonic::async_trait]
impl commands::CommandHandlerService for Logic {
    async fn handle(
        &self,
        request: Request<Streaming<cpb::HandleRequest>>,
    ) -> Result<Response<cpb::HandleResponse>, Status> {
        use cpb::handle_request::Part;
        let part = |part: cpb::HandleRequest| match part.part.expect("a part") {
            Part::Event(page) | Part::Window(page) => {
                let (sequence, event) = event_of(page);
                (sequence, none(), event)
            }
            Part::Snapshot(_) => (None, none(), Any::default()),
            Part::Command(given) => {
                let book = given.command.expect("a command");
                let page = book.page.expect("a page");
                let root = hex(book.cover.unwrap_or_default().root.as_ref());
                (None, root, page.payload.expect("a payload"))
            }
        };
        let (call, given) = everything(request.into_inner(), part).await?;
        let (_, command) = given.last().expect("a command");
        Ok(only(call.answers(vec![cpb::HandleResponse {
            answer: Some(cpb::handle_response::Answer::Accepted(decided(command))),
            program_version: PROGRAM_VERSION.to_string(),
            serialization: None,
        }])))
    }

    async fn record(
        &self,
        request: Request<Streaming<cpb::RecordRequest>>,
    ) -> Result<Response<cpb::RecordResponse>, Status> {
        use cpb::record_request::Part;
        let part = |part: cpb::RecordRequest| match part.part.expect("a part") {
            Part::Event(page) => {
                let (sequence, event) = event_of(page);
                (sequence, none(), event)
            }
            Part::Snapshot(_) => (None, none(), Any::default()),
            Part::Fact(given) => {
                let book = given.fact.expect("a fact");
                let page = book.page.expect("a page");
                let root = hex(book.cover.unwrap_or_default().root.as_ref());
                (None, root, page.payload.expect("a payload"))
            }
        };
        let (call, given) = everything(request.into_inner(), part).await?;
        let (_, fact) = given.last().expect("a fact");
        Ok(only(call.answers(vec![cpb::RecordResponse {
            accepted: Some(decided(fact)),
            program_version: PROGRAM_VERSION.to_string(),
            serialization: None,
        }])))
    }
}

/// The answers to the events of one stream, each asked for once the last is given.
type Events<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// Each event of `sent`, all of them one call, answered by `answer` with its sequence.
fn each<P>(
    sent: Streaming<P>,
    answer: fn(Option<pb::Sequence>) -> P::Answer,
) -> Response<Events<P::Answer>>
where
    P: EventPart + Send + 'static,
    P::Answer: Send + 'static,
{
    let (number, mut cover) = (next_call(), None);
    let events = sent.filter_map(move |part| match part {
        Ok(part) => part.taken(&mut cover).expect("in its place").map(Ok),
        Err(over) => Some(Err(over)),
    });
    let answers = events.then(move |event| async move {
        let event: cpb::EventCall = event?;
        let mut call = Call::begins(number);
        let root = hex(event.cover.root.as_ref());
        let (sequence, payload) = event_of(event.event.clone());
        call.given(sequence, &root, &payload);
        while names(HOLDS, sequence) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        call.gathered().await;
        if names(FAILS, sequence) {
            return Err(Status::failed_precondition("it does not take this event"));
        }
        drop(call.answers(vec![()]));
        Ok(answer(event.event.sequence))
    });
    Response::new(Box::pin(answers))
}

#[tonic::async_trait]
impl projector::ProjectorService for Logic {
    type ProjectStream = Events<cpb::ProjectResponse>;

    async fn project(
        &self,
        request: Request<Streaming<cpb::ProjectRequest>>,
    ) -> Result<Response<Self::ProjectStream>, Status> {
        Ok(each(request.into_inner(), |sequence| {
            cpb::ProjectResponse {
                sequence,
                ..Default::default()
            }
        }))
    }
}

#[tonic::async_trait]
impl policy::PolicyService for Logic {
    type ReactStream = Events<cpb::ReactResponse>;

    async fn react(
        &self,
        request: Request<Streaming<cpb::ReactRequest>>,
    ) -> Result<Response<Self::ReactStream>, Status> {
        Ok(each(request.into_inner(), |sequence| cpb::ReactResponse {
            sequence,
            ..Default::default()
        }))
    }

    async fn handle_refusal(
        &self,
        _: Request<Streaming<pb::RefusedCommand>>,
    ) -> Result<Response<cpb::HandleRefusalResponse>, Status> {
        Err(Status::internal("it sends nothing that could be refused"))
    }
}

/// The one event of `book`: its sequence, its stream's root and itself.
fn one_event(book: Option<pb::EventBook>) -> (Option<u64>, String, Any) {
    let mut book = book.expect("a book");
    let page = book.pages.pop().expect("an event");
    let root = hex(book.cover.unwrap_or_default().root.as_ref());
    let (sequence, event) = event_of(page);
    (sequence, root, event)
}

/// What the event of `trigger` is known by in [`ASKED`] and [`ACTS`].
fn act_of(trigger: Option<&pb::EventBook>) -> String {
    let (sequence, root, _) = one_event(trigger.cloned());
    format!("{root} {}", sequence.expect("a sequence"))
}

#[tonic::async_trait]
impl reactor::ReactorService for Logic {
    async fn verdict(
        &self,
        request: Request<Streaming<cpb::VerdictRequest>>,
    ) -> Result<Response<cpb::VerdictResponse>, Status> {
        use cpb::verdict_request::Cause;
        let request = request.into_inner().message().await?.expect("a request");
        let Some(Cause::Trigger(asked)) = request.cause else {
            return Err(Status::internal("it sends nothing that could be refused"));
        };
        let act = act_of(asked.trigger.as_ref());
        appends(ASKED, &act);
        let verdict = match lines(&shared(ACTS)).contains(&act) {
            true => cpb::ReactorVerdict::Skip,
            false => cpb::ReactorVerdict::Deliver,
        };
        Ok(Response::new(cpb::VerdictResponse {
            verdict: verdict.into(),
            ..Default::default()
        }))
    }

    async fn react(
        &self,
        request: Request<Streaming<cpb::ReactorTrigger>>,
    ) -> Result<Response<cpb::ReactorResponse>, Status> {
        let mut act = String::new();
        let event = |request: cpb::ReactorTrigger| {
            act = act_of(request.trigger.as_ref());
            one_event(request.trigger)
        };
        let (call, _) = everything(request.into_inner(), event).await?;
        // A process that ends here has not acted.
        let answer = call.answers(vec![cpb::ReactorResponse::default()]);
        appends(ACTS, &act);
        Ok(only(answer))
    }

    async fn handle_refusal(
        &self,
        _: Request<Streaming<cpb::ReactorRefusal>>,
    ) -> Result<Response<cpb::HandleRefusalResponse>, Status> {
        Err(Status::internal("it sends nothing that could be refused"))
    }
}

type Upcast = tokio_stream::Iter<std::vec::IntoIter<Result<cpb::UpcastResponse, Status>>>;

#[tonic::async_trait]
impl upcaster::UpcasterService for Logic {
    type UpcastStream = Upcast;

    async fn upcast(
        &self,
        request: Request<Streaming<cpb::UpcastRequest>>,
    ) -> Result<Response<Upcast>, Status> {
        use cpb::upcast_request::Input;
        let input = |request: cpb::UpcastRequest| match request.input.expect("an input") {
            Input::Event(page) => {
                let (sequence, event) = event_of(page);
                (sequence, marked(&event), event)
            }
            Input::LonePayload(payload) => (None, none(), payload),
        };
        let (call, given) = everything(request.into_inner(), input).await?;
        let answers = given.into_iter().map(|(sequence, payload)| {
            assert_eq!(name_of(&payload), OLD, "only old forms are sent");
            let sequence = sequence.expect("an event's place");
            Ok(cpb::UpcastResponse {
                key: Some(cpb::upcast_response::Key::Sequence(pb::Sequence::at(
                    sequence,
                ))),
                payload: Some(any(NEW, payload.value)),
                serialization: None,
            })
        });
        Ok(call.answers(answers.collect()).map(tokio_stream::iter))
    }
}

#[tonic::async_trait]
impl component::ComponentService for Logic {
    async fn describe(
        &self,
        _: Request<DescribeRequest>,
    ) -> Result<Response<pb::ComponentDescriptor>, Status> {
        is_up().await;
        let name = std::env::var(NAME).expect("a name");
        let input_aggregates = vec!["order".to_string()];
        let kind = match kind() {
            ComponentKind::Aggregate => Kind::Aggregate(order()),
            ComponentKind::Projector => {
                Kind::Projector(pb::ProjectorDescriptor { input_aggregates })
            }
            ComponentKind::Policy => Kind::Policy(pb::PolicyDescriptor {
                input_aggregates,
                sends: Vec::new(),
                shared_facts: Vec::new(),
            }),
            ComponentKind::Reactor => Kind::Reactor(pb::ReactorDescriptor {
                input_aggregates,
                ..Default::default()
            }),
            ComponentKind::Upcaster => Kind::Upcaster(pb::UpcasterDescriptor {
                component: name.clone(),
                rules: vec![pb::UpcastRule {
                    from_type: OLD.to_string(),
                    to_type: NEW.to_string(),
                }],
            }),
            other => panic!("no child is one: {other:?}"),
        };
        Ok(Response::new(pb::ComponentDescriptor {
            name,
            program_version: PROGRAM_VERSION.to_string(),
            kind: Some(kind),
        }))
    }
}

fn order() -> pb::AggregateDescriptor {
    let takes = |facts: bool| {
        let of_kind = move |(taken, _): &&(&str, &str)| (*taken == FACT) == facts;
        TAKES.iter().filter(of_kind)
    };
    let commands = takes(false).map(|(command, event)| pb::CommandDescriptor {
        type_name: message(command),
        emits: vec![event.to_string()],
        ..Default::default()
    });
    let facts = takes(true).map(|(fact, event)| pb::FactDescriptor {
        type_name: message(fact),
        emits: vec![event.to_string()],
    });
    let events = TAKES.iter().filter(|(_, event)| *event != OLD);
    pb::AggregateDescriptor {
        aggregate: "order".to_string(),
        state: Some(pb::StateDescriptor {
            type_name: "orders.v1.Order".to_string(),
        }),
        commands: commands.collect(),
        facts: facts.collect(),
        events: events
            .map(|(_, event)| pb::EventDescriptor {
                type_name: event.to_string(),
                ..Default::default()
            })
            .collect(),
    }
}
