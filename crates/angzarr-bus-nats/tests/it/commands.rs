//! The command bus over a real nats-server: what a caller is told, whatever
//! becomes of its question or its answer, and what a receiver takes. Whole
//! applications over it are angzarr-embedded-conformance's (C-2300 to C-2304).
//!
//! Nothing here waits for time to pass: a call that is given no deadline waits
//! for ever, so whatever a test is told, it was told.

use angzarr_proto::time::TimeLimit;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;
use std::time::Duration;

use angzarr_bus_nats::{
    command_subject, CommandReceiver, CommandSender, NatsError, NatsTransport, Settings,
};
use angzarr_ports::time::Inert;
use angzarr_ports::trace::{brought, taken, TraceContext};
use angzarr_ports::BoxFuture;
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{
    command_page, event_page, handler_result, AlreadyHandled, CommandBook, CommandPage, Cover,
    DeliveryOutcome, Diagnostic, EventBook, EventPage, FactPage, HandlerAnswer, HandlerResult,
    ReferenceBook, SentMessage, Sequence,
};
use angzarr_proto::{payload, Any, CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::{
    command_result, command_sync_result, Accepted, AcceptedSync, CommandHandlerCoordinatorService,
    CommandResult, CommandSyncResult, HandleSyncRequest, RecordSyncRequest,
};
use async_nats::connection::State;
use async_nats::{Client, ConnectOptions};
use futures_util::{FutureExt as _, StreamExt as _};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch, Semaphore};
use tokio::task::{AbortHandle, JoinHandle};

use crate::server::NatsServer;
use crate::world::{soon, stream_of, World};

const DESK: &str = "desk";
const UNAVAILABLE: &str = "ANGZARR_REASON_HANDLER_UNAVAILABLE";
/// The server's limit for one message, where a test sets it.
const LIMIT: usize = 4096;

/// What the coordinator does with the messages of one root, in place of
/// accepting them with one event.
enum Does {
    Answers(command_result::Answer),
    Fails(CodedError),
    /// Accepts, once a permit is there.
    Waits(Arc<Semaphore>),
    /// The same, and this is what is recorded.
    WaitsToRecord(Arc<Semaphore>, Any),
    Panics,
    /// Accepts, and its handlers made this of it.
    Results(Vec<HandlerResult>),
}

/// A coordinator: it keeps the root of every message it was given.
struct Desk {
    given: watch::Sender<Vec<u8>>,
    /// The time that each command came with.
    left: Mutex<Vec<Option<Duration>>>,
    /// The trace that each command came in.
    traces: Mutex<Vec<Option<TraceContext>>>,
    does: Mutex<HashMap<u8, Does>>,
}

/// What is recorded of `payload` on `stream`.
fn recorded(stream: &Cover, payload: Any) -> Accepted {
    Accepted {
        events: Some(EventBook {
            cover: Some(stream.clone()),
            pages: vec![EventPage {
                sequence: Some(Sequence::at(3)),
                meta: None,
                body: Some(event_page::Body::Event(payload)),
                serialization: None,
            }],
            next_sequence: Some(Sequence::at(4)),
            snapshot: None,
        }),
        delivery: DeliveryOutcome::Applied.into(),
    }
}

fn any(type_url: &str, value: Vec<u8>) -> Any {
    Any {
        type_url: type_url.to_string(),
        value: value.into(),
    }
}

/// A message whose encoder has a fault.
fn unwritable() -> Any {
    payload::made("/desk.Broken".to_string(), (), |()| {
        panic!("the encoder's fault")
    })
}

impl Desk {
    fn new() -> Arc<Desk> {
        Arc::new(Desk {
            given: watch::channel(Vec::new()).0,
            left: Mutex::default(),
            traces: Mutex::default(),
            does: Mutex::default(),
        })
    }

    fn on(&self, root: u8, does: Does) {
        let mut all = self.does.lock().unwrap_or_else(PoisonError::into_inner);
        all.insert(root, does);
    }

    fn given(&self) -> Vec<u8> {
        self.given.borrow().clone()
    }

    async fn is_given(&self, many: usize) {
        let mut given = self.given.subscribe();
        let came = soon(given.wait_for(|given| given.len() >= many)).await;
        drop(came.expect("the desk is there"));
    }

    async fn decides(&self, cover: Option<&Cover>) -> Result<command_result::Answer, CodedError> {
        let stream = cover.expect("a stream");
        let root = stream.root.as_ref().expect("a root").value[0];
        self.given.send_modify(|given| given.push(root));
        let mut event = any("/desk.Noted", vec![root]);
        let waits = {
            let does = self.does.lock().unwrap_or_else(PoisonError::into_inner);
            match does.get(&root) {
                None | Some(Does::Results(_)) => None,
                Some(Does::Answers(answer)) => return Ok(answer.clone()),
                Some(Does::Fails(error)) => return Err(error.clone()),
                Some(Does::Panics) => panic!("the desk's fault"),
                Some(Does::Waits(gate)) => Some(Arc::clone(gate)),
                Some(Does::WaitsToRecord(gate, instead)) => {
                    event = instead.clone();
                    Some(Arc::clone(gate))
                }
            }
        };
        if let Some(gate) = waits {
            gate.acquire().await.expect("a permit").forget();
        }
        let accepted = recorded(stream, event);
        Ok(command_result::Answer::Accepted(accepted))
    }

    /// What the handlers named made of what was recorded for `cover`.
    fn results(&self, cover: Option<&Cover>, handlers: &[String]) -> Vec<HandlerResult> {
        let root = cover.and_then(|cover| cover.root.as_ref());
        let root = root.expect("a root").value[0];
        let does = self.does.lock().unwrap_or_else(PoisonError::into_inner);
        match does.get(&root) {
            Some(Does::Results(results)) => results.clone(),
            _ => handlers.iter().map(|handler| result(handler)).collect(),
        }
    }

    async fn records(&self, cover: Option<&Cover>) -> Result<Accepted, CodedError> {
        match self.decides(cover).await? {
            command_result::Answer::Accepted(accepted) => Ok(accepted),
            command_result::Answer::Refused(_) => unreachable!("a fact is never refused"),
        }
    }
}

/// `accepted`, as one that was waited for: its handlers' names in the results.
fn synced(accepted: Accepted, handlers: &[String]) -> AcceptedSync {
    waited_for(
        accepted,
        handlers.iter().map(|handler| result(handler)).collect(),
    )
}

fn waited_for(accepted: Accepted, results: Vec<HandlerResult>) -> AcceptedSync {
    AcceptedSync {
        events: accepted.events,
        delivery: accepted.delivery,
        results,
    }
}

fn result(handler: &str) -> HandlerResult {
    HandlerResult {
        handler: handler.to_string(),
        ..Default::default()
    }
}

impl CommandHandlerCoordinatorService for Desk {
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        let mut left = self.left.lock().unwrap_or_else(PoisonError::into_inner);
        left.push(deadline.span().map(|span| TimeLimit::from(span).into()));
        Box::pin(async move {
            let trace = taken().map(|trace| (*trace).clone());
            (self.traces.lock().expect("the desk")).push(trace);
            let answer = Some(self.decides(book.cover.as_ref()).await?);
            Ok(CommandResult {
                answer,
                serialization: None,
            })
        })
    }

    fn handle_sync<'a>(
        &'a self,
        request: &'a HandleSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        Box::pin(async move {
            let book = request.command.as_ref().expect("a command");
            let answer = match self.decides(book.cover.as_ref()).await? {
                command_result::Answer::Accepted(accepted) => {
                    let results = self.results(book.cover.as_ref(), &request.handlers);
                    command_sync_result::Answer::Accepted(waited_for(accepted, results))
                }
                command_result::Answer::Refused(why) => command_sync_result::Answer::Refused(why),
            };
            Ok(CommandSyncResult {
                answer: Some(answer),
                serialization: None,
            })
        })
    }

    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        Box::pin(self.records(book.cover.as_ref()))
    }

    fn record_sync<'a>(
        &'a self,
        request: &'a RecordSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        Box::pin(async move {
            let book = request.fact.as_ref().expect("a fact");
            let accepted = self.records(book.cover.as_ref()).await?;
            let results = self.results(book.cover.as_ref(), &request.handlers);
            Ok(waited_for(accepted, results))
        })
    }
}

fn desk(root: u8) -> Cover {
    stream_of(DESK, root)
}

fn command_of(root: u8, payload: Any) -> CommandBook {
    CommandBook {
        cover: Some(desk(root)),
        page: Some(CommandPage {
            payload: Some(payload),
            command_id: Some(angzarr_proto::v1::Uuid::from_bytes([root; 16])),
            provenance: Some(command_page::Provenance::Client(Default::default())),
            ..CommandPage::default()
        }),
    }
}

fn command(root: u8) -> CommandBook {
    command_of(root, any("/desk.Note", vec![root]))
}

fn fact(root: u8) -> ReferenceBook {
    ReferenceBook {
        cover: Some(desk(root)),
        page: Some(FactPage {
            payload: Some(any("/desk.Record", vec![root])),
            ..FactPage::default()
        }),
    }
}

/// A receiver that serves until it is stopped.
struct Serving {
    stop: oneshot::Sender<()>,
    ended: JoinHandle<()>,
}

impl Serving {
    fn of(commands: angzarr_bus_nats::Commands) -> Serving {
        let (stop, stopped) = oneshot::channel::<()>();
        let ended = tokio::spawn(commands.serve(async {
            let _asked = stopped.await;
        }));
        Serving { stop, ended }
    }
}

/// A connection to `server`, as anyone.
async fn client(server: &NatsServer) -> Client {
    let connected = async_nats::connect(server.url()).await;
    connected.expect("connected")
}

fn sender(client: &Client) -> CommandSender {
    CommandSender::new(client.clone(), Arc::new(Inert))
}

/// Everything `client` sent before this reached the server, and everything the
/// server had sent it by then has come.
async fn round_trip(client: &Client) {
    let inbox = client.new_inbox();
    let mut echo = client.subscribe(inbox.clone()).await.expect("subscribed");
    client.publish(inbox, "".into()).await.expect("published");
    soon(echo.next()).await.expect("connected");
}

/// `desk` serving every stream of its aggregate, and the server knows.
async fn served(client: &Client, desk: &Arc<Desk>) -> Serving {
    let receiver = CommandReceiver::new(client.clone(), Arc::clone(desk));
    let commands = receiver.aggregate(DESK).await.expect("it listens");
    round_trip(client).await;
    Serving::of(commands)
}

async fn handled(
    sender: &CommandSender,
    book: &CommandBook,
) -> Result<command_result::Answer, CodedError> {
    let answer = soon(sender.handle(book, Deadline::NONE)).await?.answer;
    Ok(answer.expect("accepted or refused"))
}

/// What the command for `root` came to, which was accepted.
async fn accepted(sender: &CommandSender, root: u8) -> Accepted {
    match handled(sender, &command(root)).await {
        Ok(command_result::Answer::Accepted(accepted)) => accepted,
        other => panic!("accepted: {other:?}"),
    }
}

type Begun<'a, T> = Pin<Box<dyn std::future::Future<Output = T> + 'a>>;

/// `call`, asked: its question is on its way before anything sent after this.
async fn begun<'a, T>(call: impl std::future::Future<Output = T> + 'a) -> Begun<'a, T> {
    let mut call: Begun<'a, T> = Box::pin(call);
    std::future::poll_fn(|cx| {
        assert!(call.as_mut().poll(cx).is_pending(), "it waits");
        Poll::Ready(())
    })
    .await;
    call
}

fn arg<'a>(error: &'a CodedError, name: &str) -> &'a str {
    let named = error.args.get(name);
    named.unwrap_or_else(|| panic!("{name}: {error:?}"))
}

/// Why (C-2300): a caller must not have to know which way its message goes. All
/// four calls of the service arrive as they were sent, and each answer comes
/// back whole.
#[tokio::test]
async fn each_call_of_the_service_is_answered_as_its_coordinator_answered() {
    let server = NatsServer::start();
    let (here, there) = (client(&server).await, client(&server).await);
    let service = Desk::new();
    let _serving = served(&there, &service).await;
    let sender = sender(&here);
    let named = vec!["projector-desk".to_string()];
    let expected = |root| recorded(&desk(root), any("/desk.Noted", vec![root]));

    assert_eq!(accepted(&sender, 1).await, expected(1));
    let recorded = soon(sender.record(&fact(2), Deadline::NONE)).await;
    assert_eq!(recorded, Ok(expected(2)));
    let request = HandleSyncRequest {
        command: Some(command(3)),
        handlers: named.clone(),
    };
    let answered = soon(sender.handle_sync(&request, Deadline::NONE)).await;
    let answer = command_sync_result::Answer::Accepted(synced(expected(3), &named));
    assert_eq!(answered.expect("answered").answer, Some(answer));
    let request = RecordSyncRequest {
        fact: Some(fact(4)),
        handlers: named.clone(),
    };
    let answered = soon(sender.record_sync(&request, Deadline::NONE)).await;
    assert_eq!(answered, Ok(synced(expected(4), &named)));
    assert_eq!(service.given(), [1, 2, 3, 4]);
}

/// Why (C-2300): a refusal is an answer, and its sender decides on what it
/// says; an error's status decides whether its caller tries again. Neither may
/// lose anything on the way.
#[tokio::test]
async fn a_refusal_and_an_error_come_back_whole() {
    let server = NatsServer::start();
    let (here, there) = (client(&server).await, client(&server).await);
    let service = Desk::new();
    let refusal = command_result::Answer::Refused(any("/desk.Closed", b"at noon".to_vec()));
    let args = [("stream".to_string(), "desk/2".to_string())];
    let error = CodedError::new(Code::Aborted, "desk-moved", args).with_errors([CodedError::new(
        Code::Aborted,
        "desk-first",
        [],
    )]);
    service.on(1, Does::Answers(refusal.clone()));
    service.on(2, Does::Fails(error.clone()));
    let _serving = served(&there, &service).await;
    let sender = sender(&here);

    assert_eq!(handled(&sender, &command(1)).await, Ok(refusal));
    assert_eq!(handled(&sender, &command(2)).await, Err(error));
}

/// Why (C-2300): the sender must hear at once that nobody listens, by the error
/// of a coordinator that is away, which is tried again. Another stream's
/// receiver, or another aggregate's, is nobody.
#[tokio::test]
async fn a_message_that_nobody_listens_for_fails_at_once_as_a_coordinator_that_is_away() {
    let server = NatsServer::start();
    let client = client(&server).await;
    let service = Desk::new();
    let receiver = CommandReceiver::new(client.clone(), Arc::clone(&service));
    let one = receiver.stream(&desk(2)).await.expect("it listens");
    let other = receiver.aggregate("desks").await.expect("it listens");
    let _serving = [Serving::of(one), Serving::of(other)];
    round_trip(&client).await;

    let error = handled(&sender(&client), &command(1)).await.unwrap_err();
    assert_eq!((error.code, &*error.key), (Code::Unavailable, UNAVAILABLE));
    assert_eq!(arg(&error, "aggregate"), DESK);
    assert_eq!(arg(&error, "cause"), "transport");
    assert_eq!(service.given(), [0; 0]);
}

/// Why (C-2301): a server is restarted. While it is away a call fails at once:
/// the client would keep the question to send it later, and its caller would
/// wait out its limit to learn what is known. Once the server is back both sides
/// go on by themselves.
#[tokio::test]
async fn a_server_that_is_away_fails_a_call_at_once_and_one_that_is_back_is_gone_on_with() {
    let mut world = World::new(Settings::default()).await;
    let service = Desk::new();
    let serving = served(&world.client, &service).await;
    let sender = sender(&world.client);
    accepted(&sender, 1).await;

    world.server_dies().await;
    let error = handled(&sender, &command(1)).await.unwrap_err();
    assert_eq!((error.code, &*error.key), (Code::Unavailable, UNAVAILABLE));
    assert_eq!(service.given(), [1]);

    world.server_returns().await;
    round_trip(&world.client).await;
    accepted(&sender, 2).await;
    assert!(!serving.ended.is_finished());
}

/// Why (C-2300): a command that the server does not take can never arrive. It is
/// not sent, and its error says how large it is and how large it may be, for
/// whoever raises the limit; trying again would not help, so its status does not
/// say so.
#[tokio::test]
async fn a_message_larger_than_the_server_takes_is_not_sent() {
    let server = NatsServer::set_to(&format!("max_payload: {LIMIT}\n"));
    let client = client(&server).await;
    let service = Desk::new();
    let _serving = served(&client, &service).await;
    let sender = sender(&client);
    let large = command_of(1, any("/desk.Note", vec![1; LIMIT]));

    let error = handled(&sender, &large).await.unwrap_err();
    assert_eq!(error.code, Code::OutOfRange);
    assert_eq!(error.key, "angzarr-bus-nats-too-large");
    let size = prost::Message::encoded_len(&large).to_string();
    assert_eq!(arg(&error, "size"), size);
    assert_eq!(arg(&error, "limit"), LIMIT.to_string());
    accepted(&sender, 2).await;
    assert_eq!(service.given(), [2]);
}

/// Why (C-2300): what is recorded stands. A sender whose answer does not fit
/// must be told that, or it sends again and again what was done long ago. The
/// events are left out as absent, which no coordinator answers with, so nobody
/// reads that nothing was recorded.
#[tokio::test]
async fn an_answer_larger_than_the_server_takes_comes_without_its_events() {
    let server = NatsServer::set_to(&format!("max_payload: {LIMIT}\n"));
    let client = client(&server).await;
    let service = Desk::new();
    let large = recorded(&desk(1), any("/desk.Noted", vec![1; LIMIT]));
    let short = Accepted {
        events: None,
        ..large.clone()
    };
    service.on(1, Does::Answers(command_result::Answer::Accepted(large)));
    let _serving = served(&client, &service).await;
    let sender = sender(&client);
    let named = vec!["projector-desk".to_string()];

    assert_eq!(accepted(&sender, 1).await, short);
    let recorded = soon(sender.record(&fact(1), Deadline::NONE)).await;
    assert_eq!(recorded, Ok(short.clone()));
    let request = HandleSyncRequest {
        command: Some(command(1)),
        handlers: named.clone(),
    };
    let answered = soon(sender.handle_sync(&request, Deadline::NONE)).await;
    let answer = command_sync_result::Answer::Accepted(synced(short.clone(), &named));
    assert_eq!(answered.expect("answered").answer, Some(answer));
    let request = RecordSyncRequest {
        fact: Some(fact(1)),
        handlers: named.clone(),
    };
    let answered = soon(sender.record_sync(&request, Deadline::NONE)).await;
    assert_eq!(answered, Ok(synced(short, &named)));
}

/// What is told of a command of `root` whose handlers were waited for, and of a
/// fact.
async fn told_of(sender: &CommandSender, root: u8) -> AcceptedSync {
    let request = HandleSyncRequest {
        command: Some(command(root)),
        handlers: Vec::new(),
    };
    let answered = soon(sender.handle_sync(&request, Deadline::NONE)).await;
    let accepted = match answered.expect("it is recorded").answer {
        Some(command_sync_result::Answer::Accepted(accepted)) => accepted,
        other => panic!("accepted: {other:?}"),
    };
    let request = RecordSyncRequest {
        fact: Some(fact(root)),
        handlers: Vec::new(),
    };
    let recorded = soon(sender.record_sync(&request, Deadline::NONE)).await;
    assert_eq!(recorded, Ok(accepted.clone()), "a fact as a command");
    accepted
}

/// Why (C-2300): what handlers made of a command can be larger than all that was
/// recorded. An error in its place would say that a recorded command failed for
/// good. Who handled it and how that went is what its sender waited for, so that
/// stays while it fits.
#[tokio::test]
async fn a_recorded_call_is_answered_as_accepted_however_large_its_handlers_results() {
    let server = NatsServer::set_to(&format!("max_payload: {LIMIT}\n"));
    let client = client(&server).await;
    let service = Desk::new();
    let made = |handler: &str, outcome| HandlerResult {
        outcome: Some(outcome),
        ..result(handler)
    };
    let answered = |sent, already_done| {
        handler_result::Outcome::Answered(HandlerAnswer { sent, already_done })
    };
    let handled_before = handler_result::Outcome::AlreadyHandled(AlreadyHandled::default());
    let failed = |args: &[(&str, String)]| {
        let args = args
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()));
        handler_result::Outcome::Failed(Diagnostic::with_text_args("desk-lamp", args))
    };
    let sent = SentMessage {
        payload: Some(any("/desk.Rung", vec![1; LIMIT])),
        ..SentMessage::default()
    };
    let results = |sent, args: &[(&str, String)]| {
        vec![
            made("reactor-desk", answered(sent, true)),
            made("projector-lamp", handled_before.clone()),
            made("projector-door", failed(args)),
        ]
    };
    let whole = results(vec![sent], &[("why", "it is dark".to_string())]);
    service.on(1, Does::Results(whole));
    let many = (0..LIMIT).map(|n| result(&format!("projector-{n}")));
    service.on(2, Does::Results(many.collect()));
    let _serving = served(&client, &service).await;
    let sender = sender(&client);

    let short = Accepted {
        events: None,
        ..recorded(&desk(1), Any::default())
    };
    let told = told_of(&sender, 1).await;
    assert_eq!(told, waited_for(short.clone(), results(Vec::new(), &[])));
    let told = told_of(&sender, 2).await;
    assert_eq!(told, waited_for(short, Vec::new()));
    assert_eq!(service.given(), [1, 1, 2, 2]);
}

/// Why: a refusal recorded nothing, so there is nothing to say in its place. Its
/// sender is told why it is not told, not left to wait, and not that its command
/// was never sent. This one is too large by its headers alone: the size named is
/// the one that the server would have counted.
#[tokio::test]
async fn a_refusal_larger_than_the_server_takes_is_an_error_that_says_so() {
    let server = NatsServer::set_to(&format!("max_payload: {LIMIT}\n"));
    let client = client(&server).await;
    let service = Desk::new();
    let refused = |bytes| command_result::Answer::Refused(any("/desk.Closed", vec![1; bytes]));
    let size = |answer| {
        let answer = Some(answer);
        prost::Message::encoded_len(&CommandResult {
            answer,
            serialization: None,
        })
    };
    let bytes = (0..LIMIT).find(|bytes| size(refused(*bytes)) == LIMIT);
    service.on(
        1,
        Does::Answers(refused(bytes.expect("as large as the limit"))),
    );
    let _serving = served(&client, &service).await;

    let error = handled(&sender(&client), &command(1)).await.unwrap_err();
    assert_eq!(error.code, Code::OutOfRange);
    assert_eq!(error.key, "angzarr-bus-nats-answer-too-large");
    assert_eq!(arg(&error, "answer_limit"), LIMIT.to_string());
    let size: usize = arg(&error, "answer_size").parse().expect("a number");
    assert!(size > LIMIT, "{size}");
}

/// Why: an error says whether its caller may try again. One that is itself too
/// large must still say that, and must never be silence, which its caller would
/// wait out.
#[tokio::test]
async fn an_error_larger_than_the_server_takes_keeps_its_status() {
    for limit in [LIMIT, 256] {
        let server = NatsServer::set_to(&format!("max_payload: {limit}\n"));
        let client = client(&server).await;
        let service = Desk::new();
        let args = [("why".to_string(), "x".repeat(50_000))];
        let error = CodedError::new(Code::Aborted, "desk-moved", args);
        service.on(1, Does::Fails(error));
        let _serving = served(&client, &service).await;
        let small = CommandBook {
            page: None,
            ..command(1)
        };
        let error = handled(&sender(&client), &small).await.unwrap_err();
        assert_eq!(error.code, Code::Aborted, "{error:?}");
        if limit == LIMIT {
            assert_eq!(error.key, "angzarr-bus-nats-answer-too-large");
        }
    }
}

/// Why: the server closes the connection of a client whose line is too long for
/// it, and every call on that connection with it, again at each try. A name that
/// makes one is its sender's mistake, told to it alone. The longest name that is
/// sent must be taken by the server.
#[tokio::test]
async fn a_name_too_long_for_the_server_is_refused_and_not_sent() {
    let server = NatsServer::start();
    let client = client(&server).await;
    let service = Desk::new();
    let _serving = served(&client, &service).await;
    let sender = sender(&client);
    let named = |length| {
        let mut book = command(1);
        let cover = book.cover.as_mut().expect("a stream");
        cover.edition = Some("e".repeat(length));
        book
    };
    let mut sent = 0;
    let error = loop {
        // The first is short, and each is longer by one until one is refused.
        match handled(&sender, &named(3600 + sent)).await {
            Ok(_) => sent += 1,
            Err(error) => break error,
        }
        assert!(sent < 1000, "one is refused");
    };
    assert!(sent > 0);
    assert_eq!(error.code, Code::InvalidArgument);
    assert_eq!(error.key, "angzarr-bus-nats-subject-too-long");
    assert_eq!(service.given().len(), sent);
    let connects = client.statistics().connects.load(Ordering::SeqCst);
    assert_eq!(connects, 1, "the connection was never cut");

    let receiver = CommandReceiver::new(client.clone(), Arc::clone(&service));
    let long = named(5000).cover.expect("a stream");
    let refused = receiver.stream(&long).await.err();
    assert!(
        matches!(refused, Some(NatsError::Listen { .. })),
        "{refused:?}"
    );
    let refused = receiver.aggregate(&"a".repeat(5000)).await.err();
    assert!(
        matches!(refused, Some(NatsError::Listen { .. })),
        "{refused:?}"
    );
}

/// Why: a prefix that is no subject's never works. Its sender told that the
/// coordinator is away would try for ever.
#[tokio::test]
async fn a_prefix_that_no_subject_has_is_an_error_that_is_not_tried_again() {
    let server = NatsServer::start();
    let sender = sender(&client(&server).await).prefix("a b");
    let error = handled(&sender, &command(1)).await.unwrap_err();
    assert_eq!(error.code, Code::Internal);
    assert_eq!(error.key, "angzarr-bus-nats-bad-subject");
}

/// Why: a coordinator that does not know when its caller gives up goes on for
/// nobody, and keeps its place among those under way. It is told what a gRPC
/// call tells it, and nothing where there is no deadline.
#[tokio::test]
async fn the_time_that_a_caller_has_left_comes_with_its_question() {
    let server = NatsServer::start();
    let client = client(&server).await;
    let service = Desk::new();
    let _serving = served(&client, &service).await;
    let sender = sender(&client);
    accepted(&sender, 1).await;
    let left = Duration::from_secs(90);
    // The sender's time passes at once: only the question is of interest.
    let _given_up = soon(sender.handle(&command(2), Deadline::within(left))).await;
    service.is_given(2).await;
    assert_eq!(*service.left.lock().expect("the desk"), [None, Some(left)]);
}

/// Why (MANAGE-TRACE-001, C-2403): a command that crosses NATS stands in its sender's
/// trace, as over gRPC; one that brings none, or what nobody can read, is handled as any
/// other.
#[tokio::test]
async fn the_trace_that_a_caller_stands_in_comes_with_its_question() {
    let server = NatsServer::start();
    let client = client(&server).await;
    let service = Desk::new();
    let _serving = served(&client, &service).await;
    let sender = sender(&client);
    let trace = |traceparent: &str| TraceContext {
        traceparent: traceparent.to_string(),
        tracestate: "a=b".to_string(),
    };
    let whole = trace("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
    let broken = trace("two\r\nlines: of a header");
    for trace in [Some(whole.clone()), Some(broken), None] {
        brought(trace.map(Arc::new), Box::pin(accepted(&sender, 1))).await;
    }
    let traces = service.traces.lock().expect("the desk").clone();
    assert_eq!(traces, [Some(whole), None, None]);
}

/// Why: a receiver may publish where its senders may not. A message whose reply
/// subject is on the command bus would have it put its answer to another stream
/// as a question.
#[tokio::test]
async fn an_answer_is_never_published_on_the_command_bus() {
    let server = NatsServer::start();
    let (one, there) = (client(&server).await, client(&server).await);
    let service = Desk::new();
    let _serving = served(&there, &service).await;
    let elsewhere = "angzarr-commands.~run._.~08.Handle";
    let mut run = one.subscribe(elsewhere).await.expect("subscribed");
    let subject = format!("angzarr-commands.~desk._.~{}.Handle", "01".repeat(16));
    let body = prost::Message::encode_to_vec(&command(1));
    let sent = one
        .publish_with_reply(subject, elsewhere, body.into())
        .await;
    sent.expect("published");
    // Answered after it, by the same receiver.
    accepted(&sender(&one), 2).await;
    round_trip(&one).await;
    assert!(run.next().now_or_never().is_none());
}

/// Why (C-2303): the streams of a program share one receiver, and one slow
/// decision must not stop them all. Yet a program that is sent more than it can
/// do must not begin all of it: at the limit the next waits its turn.
#[tokio::test]
async fn a_call_that_takes_long_holds_up_no_other_until_as_many_are_under_way_as_may_be() {
    let server = NatsServer::start();
    let client = client(&server).await;
    let service = Desk::new();
    let gate = Arc::new(Semaphore::new(0));
    service.on(1, Does::Waits(Arc::clone(&gate)));
    let two = NonZeroUsize::new(2).expect("two");
    let receiver = CommandReceiver::new(client.clone(), Arc::clone(&service)).at_once(two);
    let _serving = Serving::of(receiver.aggregate(DESK).await.expect("it listens"));
    round_trip(&client).await;
    let sender = sender(&client);
    let books = [command(1), command(1), command(3)];

    let first = begun(handled(&sender, &books[0])).await;
    service.is_given(1).await;
    accepted(&sender, 2).await;
    let second = begun(handled(&sender, &books[1])).await;
    service.is_given(3).await;
    let third = begun(handled(&sender, &books[2])).await;
    // The third has come to the program, and what the receiver does with it in
    // the time of a round trip it does not do later.
    round_trip(&client).await;
    round_trip(&client).await;
    assert_eq!(service.given(), [1, 2, 1], "two are under way");

    gate.add_permits(2);
    for call in [first, second, third] {
        call.await.expect("answered");
    }
    assert_eq!(service.given(), [1, 2, 1, 3]);
}

/// Why (C-2304): a release stops a program with calls under way. Whoever sent
/// them must hear what became of them before it ends, and what came too late for
/// it must go elsewhere: its sender is told that the component has stopped, and
/// one that asks later, that nobody listens. Neither waits out its limit.
#[tokio::test]
async fn a_stop_answers_what_is_under_way_and_takes_no_more() {
    let server = NatsServer::start();
    let client = client(&server).await;
    let service = Desk::new();
    let gate = Arc::new(Semaphore::new(0));
    service.on(1, Does::Waits(Arc::clone(&gate)));
    let receiver = CommandReceiver::new(client.clone(), Arc::clone(&service))
        .at_once(NonZeroUsize::new(1).expect("one"));
    let serving = Serving::of(receiver.aggregate(DESK).await.expect("it listens"));
    round_trip(&client).await;
    let sender = sender(&client);
    let books = [command(1), command(2)];
    let under_way = begun(handled(&sender, &books[0])).await;
    service.is_given(1).await;
    let late = begun(handled(&sender, &books[1])).await;
    round_trip(&client).await;

    serving.stop.send(()).expect("it serves");
    let error = soon(late).await.unwrap_err();
    assert_eq!(error.code, Code::Unavailable);
    assert_eq!(error.key, "ANGZARR_REASON_COMPONENT_STOPPED");
    assert_eq!(arg(&error, "component"), DESK);
    let later = handled(&sender, &books[1]).await.unwrap_err();
    assert_eq!(later.key, UNAVAILABLE);
    assert!(!serving.ended.is_finished(), "it has a call under way");

    gate.add_permits(1);
    let answer = soon(under_way).await.expect("answered");
    assert!(matches!(answer, command_result::Answer::Accepted(_)));
    soon(serving.ended).await.expect("it ends");
    assert_eq!(service.given(), [1]);
}

/// The server reached over a line that can be held, each way, and cut for good.
struct Line {
    url: String,
    /// Whether what the server sends comes.
    flows: watch::Sender<bool>,
    /// Whether what the client sends is taken.
    taken: watch::Sender<bool>,
    pumps: AbortHandle,
}

/// What comes `from`, on `to`, while `open`.
async fn pump(mut from: impl AsyncRead + Unpin, mut to: impl AsyncWrite + Unpin, open: Open) {
    let mut open = open;
    let mut bytes = [0; 4096];
    loop {
        let _open = open.wait_for(|open| *open).await.map(drop);
        let Ok(read @ 1..) = from.read(&mut bytes).await else {
            return;
        };
        let _open = open.wait_for(|open| *open).await.map(drop);
        if to.write_all(&bytes[..read]).await.is_err() {
            return;
        }
    }
}

type Open = watch::Receiver<bool>;

impl Line {
    async fn to(server: &NatsServer) -> Line {
        let door = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let url = format!("nats://{}", door.local_addr().expect("bound"));
        let to = server.url().trim_start_matches("nats://").to_string();
        let ((flows, flowing), (taken, taking)) = (watch::channel(true), watch::channel(true));
        let pumps = tokio::spawn(async move {
            let (client, _) = door.accept().await.expect("accepted");
            drop(door);
            let server = TcpStream::connect(to).await.expect("connected");
            let (from_client, to_client) = client.into_split();
            let (from_server, to_server) = server.into_split();
            tokio::join!(
                pump(from_client, to_server, taking),
                pump(from_server, to_client, flowing)
            );
        });
        Line {
            url,
            flows,
            taken,
            pumps: pumps.abort_handle(),
        }
    }

    /// The connection is lost, and no other can be made.
    fn cut(&self) {
        self.pumps.abort();
    }
}

/// Nobody listens for the stream of `root` any more, as the server of `client`
/// has it.
async fn unheard(client: &Client, root: u8) {
    let root = format!("{root:02x}").repeat(16);
    let subject = format!("angzarr-commands.~desk._.~{root}.Handle");
    let nobody = async {
        loop {
            let asked = async_nats::Request::new().timeout(None);
            let mut asked = Box::pin(client.send_request(subject.clone(), asked));
            tokio::select! {
                answer = &mut asked => match answer {
                    Err(_) => return,
                    Ok(_) => continue,
                },
                () = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        }
    };
    soon(nobody).await;
}

/// Why (C-2304): what the server had given this program when it heard that it
/// listens no more is on its way still, and is given to nobody else. Were it
/// dropped, its sender would wait out its limit at every release.
#[tokio::test]
async fn a_stop_loses_no_message_that_is_on_its_way() {
    let server = NatsServer::start();
    let line = Line::to(&server).await;
    let here = client(&server).await;
    let there = async_nats::connect(&line.url).await.expect("connected");
    let service = Desk::new();
    let serving = served(&there, &service).await;
    let sender = sender(&here);
    let books = [command(1), command(2)];

    line.flows.send_replace(false);
    let mut late = Vec::new();
    for book in &books {
        late.push(begun(handled(&sender, book)).await);
    }
    // The server has routed them, and then hears of the stop.
    round_trip(&here).await;
    serving.stop.send(()).expect("it serves");
    unheard(&here, 3).await;
    // The client of the program that stops goes on with other work.
    for _ in 0..3 {
        there.flush().await.expect("its server is there");
    }
    line.flows.send_replace(true);
    for call in late {
        let error = soon(call).await.unwrap_err();
        assert_eq!(error.key, "ANGZARR_REASON_COMPONENT_STOPPED");
    }
    soon(serving.ended).await.expect("it ends");
    assert_eq!(service.given(), [0; 0]);
}

/// Why (C-2301): a program is stopped while the server is away, with a call under
/// way that keeps it. When the server is back, the client would listen again for
/// a program that takes nothing: a command would vanish that another could take,
/// or whose sender could be told.
#[tokio::test]
async fn a_program_stopped_while_the_server_is_away_does_not_listen_when_it_is_back() {
    let mut world = World::new(Settings::default()).await;
    let service = Desk::new();
    let gate = Arc::new(Semaphore::new(0));
    service.on(1, Does::Waits(Arc::clone(&gate)));
    let serving = served(&world.client, &service).await;
    let sender = sender(&world.client);
    let book = command(1);
    let under_way = begun(handled(&sender, &book)).await;
    service.is_given(1).await;
    world.server_dies().await;
    serving.stop.send(()).expect("it serves");
    world.server_returns().await;
    round_trip(&world.client).await;

    let error = handled(&sender, &command(2)).await.unwrap_err();
    assert_eq!(error.key, UNAVAILABLE);
    assert!(!serving.ended.is_finished(), "it has a call under way");
    gate.add_permits(1);
    soon(under_way).await.expect("answered");
    soon(serving.ended).await.expect("it ends");
    assert_eq!(service.given(), [1]);
}

/// Why: a program ends while the server is away. There is nobody to answer and
/// nothing to wait for: an end that waited for the server would keep the program
/// from stopping.
#[tokio::test]
async fn a_stop_ends_while_the_server_is_away() {
    let mut world = World::new(Settings::default()).await;
    let serving = served(&world.client, &Desk::new()).await;
    world.server_dies().await;
    serving.stop.send(()).expect("it serves");
    soon(serving.ended).await.expect("it ends");
}

/// Why: NATS goes down while a program stops, as when a computer shuts down. What
/// tells the stop that nothing more can come is then lost, and comes no more when
/// NATS is back. A stop that waited for it kept the program until it was killed,
/// its store not closed.
#[tokio::test]
async fn a_stop_ends_though_the_connection_is_lost_while_it_listens_for_the_last() {
    let server = NatsServer::start();
    let line = Line::to(&server).await;
    let there = async_nats::connect(&line.url).await.expect("connected");
    let serving = served(&there, &Desk::new()).await;

    line.flows.send_replace(false);
    serving.stop.send(()).expect("it serves");
    // The server has heard of the stop, and what it says to that is on the line.
    unheard(&client(&server).await, 1).await;
    line.cut();
    // From here on time passes as soon as nothing else happens.
    tokio::time::pause();
    soon(serving.ended).await.expect("it ends");
}

/// Why: a server that hangs, or a network that swallows what it is given, takes
/// nothing and says nothing, and the connection still counts as up. The answers
/// under way fill it and cannot leave: a program that waited for that would not
/// stop either.
#[tokio::test]
async fn a_stop_ends_though_the_server_takes_nothing_more() {
    const CALLS: u8 = 24;
    let server = NatsServer::start();
    let line = Line::to(&server).await;
    let here = client(&server).await;
    let there = async_nats::connect(&line.url).await.expect("connected");
    let service = Desk::new();
    let gate = Arc::new(Semaphore::new(0));
    let large = any("/desk.Large", vec![0; 1000 * 1000]);
    for root in 1..=CALLS {
        service.on(root, Does::WaitsToRecord(Arc::clone(&gate), large.clone()));
    }
    let serving = served(&there, &service).await;
    let sender = sender(&here);
    let books: Vec<_> = (1..=CALLS).map(command).collect();
    let mut under_way = Vec::new();
    for book in &books {
        under_way.push(begun(handled(&sender, book)).await);
    }
    service.is_given(CALLS.into()).await;

    line.taken.send_replace(false);
    gate.add_permits(CALLS.into());
    serving.stop.send(()).expect("it serves");
    tokio::time::pause();
    soon(serving.ended).await.expect("it ends");
    assert_eq!(there.connection_state(), State::Connected);
}

/// Why: a program whose permissions leave out its own inbox can never hear that
/// nothing more can come. It must stop all the same, and answer what it has
/// accepted.
#[tokio::test]
async fn a_stop_ends_where_the_server_forbids_it_to_hear_the_last() {
    let settings = r#"authorization { users: [
      { user: desk, password: d, permissions: {
        subscribe: ["angzarr-commands.~desk.> angzarr"] } }
      { user: one, password: o } ] }"#;
    let server = NatsServer::set_to(settings);
    let connect = |user: &'static str, password: &str| {
        let options = ConnectOptions::with_user_and_password(user.into(), password.into());
        let url = server.url().to_string();
        async move { options.connect(url).await.expect("connected") }
    };
    let (there, one) = (connect("desk", "d").await, connect("one", "o").await);
    let service = Desk::new();
    let gate = Arc::new(Semaphore::new(0));
    service.on(1, Does::Waits(Arc::clone(&gate)));
    let receiver = CommandReceiver::new(there.clone(), Arc::clone(&service));
    let serving = Serving::of(receiver.aggregate(DESK).await.expect("it listens"));
    there.flush().await.expect("its server is there");
    let sender = sender(&one);
    let heard = async {
        while handled(&sender, &command(2)).await.is_err() {
            tokio::task::yield_now().await;
        }
    };
    soon(heard).await;
    let book = command(1);
    let under_way = begun(handled(&sender, &book)).await;
    service.is_given(2).await;

    serving.stop.send(()).expect("it serves");
    unheard(&one, 1).await;
    gate.add_permits(1);
    let answer = soon(under_way).await.expect("answered");
    assert!(matches!(answer, command_result::Answer::Accepted(_)));
    tokio::time::pause();
    soon(serving.ended).await.expect("it ends");
}

/// Why (C-2302): each run of an agent is one stream, held by one program, over
/// one connection. A program must be given its own streams' commands and never
/// another's, or two stores hold one stream.
#[tokio::test]
async fn a_receiver_of_some_streams_is_given_theirs_alone() {
    let server = NatsServer::start();
    let (one, other) = (client(&server).await, client(&server).await);
    let (first, second) = (Desk::new(), Desk::new());
    let receiver = CommandReceiver::new(one.clone(), Arc::clone(&first));
    let mut serving = Vec::new();
    for root in [1, 2] {
        let commands = receiver.stream(&desk(root)).await.expect("it listens");
        serving.push(Serving::of(commands));
    }
    let receiver = CommandReceiver::new(other.clone(), Arc::clone(&second));
    serving.push(Serving::of(
        receiver.stream(&desk(3)).await.expect("it listens"),
    ));
    round_trip(&one).await;
    round_trip(&other).await;
    let sender = sender(&one);
    for root in [3, 2, 1] {
        accepted(&sender, root).await;
    }
    assert_eq!(first.given(), [2, 1]);
    assert_eq!(second.given(), [3]);
}

/// Why: during a restart the old program and the new one listen together. Were
/// both given a command, both would decide it.
#[tokio::test]
async fn of_two_receivers_of_one_aggregate_one_is_given_each_command() {
    let server = NatsServer::start();
    let (one, other) = (client(&server).await, client(&server).await);
    let service = Desk::new();
    let _serving = [served(&one, &service).await, served(&other, &service).await];
    let sender = sender(&one);
    for root in 1..=20 {
        accepted(&sender, root).await;
    }
    round_trip(&one).await;
    round_trip(&other).await;
    assert_eq!(service.given(), (1..=20).collect::<Vec<u8>>());
}

/// Why: NATS's permissions say who may command which stream, by the subject
/// alone. A message that names another stream than its subject would go round
/// them, so it is refused, and nobody is given it.
#[tokio::test]
async fn a_message_that_names_another_stream_than_its_subject_is_given_to_nobody() {
    let server = NatsServer::start();
    let client = client(&server).await;
    let service = Desk::new();
    let _serving = served(&client, &service).await;
    let subject = format!("angzarr-commands.~desk._.~{}.Handle", "01".repeat(16));
    let body = prost::Message::encode_to_vec(&command(2));

    let answer = soon(client.request(subject.clone(), body.into())).await;
    let answer = answer.expect("answered");
    let headers = answer.headers.expect("a status");
    let status = headers.get("grpc-status").expect("a status");
    let refused = i32::from(tonic::Code::InvalidArgument).to_string();
    assert_eq!(status.as_str(), refused);
    assert_eq!(service.given(), [0; 0]);
}

/// Why: what is no message of the service, from a fault or a newer release, is
/// answered as a gRPC server answers it, and harms nobody else.
#[tokio::test]
async fn what_the_receiver_cannot_read_is_answered_and_it_goes_on() {
    let server = NatsServer::start();
    let client = client(&server).await;
    let service = Desk::new();
    let _serving = served(&client, &service).await;
    let root = "01".repeat(16);
    for (call, body, code) in [
        ("Handle", &b"\xff\xff"[..], tonic::Code::Internal),
        ("Forget", &b""[..], tonic::Code::Unimplemented),
    ] {
        let subject = format!("angzarr-commands.~desk._.~{root}.{call}");
        let answer = soon(client.request(subject, body.into())).await;
        let headers = answer.expect("answered").headers.expect("a status");
        let status = headers.get("grpc-status").expect("a status");
        assert_eq!(status.as_str(), i32::from(code).to_string(), "{call}");
    }
    accepted(&sender(&client), 1).await;
}

/// Why: an application's stream that covers the command bus's subjects, or
/// anybody else who listens there, answers in the receiver's place. Taken for an
/// answer, that would say "accepted" of a command nobody decided.
#[tokio::test]
async fn an_answer_that_is_no_receivers_is_an_error() {
    let server = NatsServer::start();
    let client = client(&server).await;
    let settings = Settings {
        prefix: "angzarr-commands".to_string(),
        ..Settings::default()
    };
    let transport = NatsTransport::new(client.clone(), settings);
    transport.ensure_stream().await.expect("the stream");

    let error = handled(&sender(&client), &command(1)).await.unwrap_err();
    assert_eq!(error.code, Code::Internal);
    assert_eq!(error.key, "angzarr-bus-nats-stranger");
    let subject = format!("angzarr-commands.~desk._.~{}.Handle", "01".repeat(16));
    assert_eq!(arg(&error, "subject"), subject);
}

/// Why (ruling 511): the command bus carries and does not store. The event
/// stream of the same server, as it is by default, takes none of its messages.
#[tokio::test]
async fn nothing_of_a_command_is_kept_on_the_server() {
    let world = World::new(Settings::default()).await;
    let _serving = served(&world.client, &Desk::new()).await;
    accepted(&sender(&world.client), 1).await;
    let mut streams = world.operator().streams();
    let mut names = Vec::new();
    while let Some(stream) = streams.next().await {
        let stream = stream.expect("listed");
        assert_eq!(stream.state.messages, 0);
        names.push(stream.config.name);
    }
    assert_eq!(names, ["ANGZARR"]);
}

/// Why: an encoder is an application's code. Its fault is the crash of its call,
/// told to its caller, whichever side it is on: were it met in the connection's
/// own task, every call on the connection would end with it.
#[tokio::test]
async fn an_encoder_that_panics_is_the_crash_of_its_own_call() {
    let server = NatsServer::start();
    let client = client(&server).await;
    let service = Desk::new();
    let gate = Arc::new(Semaphore::new(0));
    service.on(1, Does::Waits(Arc::clone(&gate)));
    let refusal = command_result::Answer::Refused(unwritable());
    service.on(2, Does::Answers(refusal));
    service.on(3, Does::Panics);
    let _serving = served(&client, &service).await;
    let sender = sender(&client);
    let book = command(1);
    let other = begun(handled(&sender, &book)).await;
    service.is_given(1).await;

    let crash = CodedError::panicked();
    let unsent = command_of(4, unwritable());
    assert_eq!(handled(&sender, &unsent).await, Err(crash.clone()));
    for root in [2, 3] {
        let answered = handled(&sender, &command(root)).await;
        assert_eq!(answered, Err(crash.clone()), "{root}");
    }
    assert_eq!(service.given(), [1, 2, 3]);
    gate.add_permits(1);
    soon(other).await.expect("answered");
}

/// Why (C-2300): an answer that never comes ends with its caller's deadline, on
/// the host's time and no clock of the client's. This time passes as soon as it
/// is waited for, so only a deadline that is kept there ends the call.
#[tokio::test]
async fn an_answer_that_never_comes_ends_with_its_callers_deadline() {
    let server = NatsServer::start();
    let client = client(&server).await;
    let service = Desk::new();
    service.on(1, Does::Waits(Arc::new(Semaphore::new(0))));
    let _serving = served(&client, &service).await;
    let deadline = Deadline::within(Duration::from_secs(3600));
    let answered = soon(sender(&client).handle(&command(1), deadline)).await;
    let error = answered.expect_err("given up");
    assert_eq!(error.key, "ANGZARR_REASON_DEADLINE_PASSED");
}

/// Why: whoever may publish on a subject commands its stream, and angzarr has
/// no gate there: the server's permissions are the only one. These are the ones
/// that the crate names, and no wider: with them the runner of one stream asks
/// the desk and is asked, cannot listen for another runner's stream, and stops.
#[tokio::test]
async fn the_permissions_that_the_crate_names_are_enough() {
    let run = |root: u8| {
        format!(
            "angzarr-commands.~run._.~{}.*",
            format!("{root:02x}").repeat(16)
        )
    };
    let settings = format!(
        r#"authorization {{ users: [
          {{ user: daemon, password: d, permissions: {{
            publish: ["angzarr-commands.~run.>", "_INBOX_daemon.>"]
            subscribe: ["angzarr-commands.~desk.> angzarr", "_INBOX_daemon.>"]
            allow_responses: true }} }}
          {{ user: runner, password: r, permissions: {{
            publish: ["angzarr-commands.~desk._.~{seat}.*", "_INBOX_runner.>"]
            subscribe: ["{own} angzarr", "_INBOX_runner.>"]
            allow_responses: true }} }}
        ] }}"#,
        seat = "01".repeat(16),
        own = run(7),
    );
    let server = NatsServer::set_to(&settings);
    let connect = |user: &'static str, password: &str| {
        let options = ConnectOptions::with_user_and_password(user.into(), password.into())
            .custom_inbox_prefix(format!("_INBOX_{user}"));
        let url = server.url().to_string();
        async move { options.connect(url).await.expect("connected") }
    };
    let (daemon, runner) = (connect("daemon", "d").await, connect("runner", "r").await);
    let (seats, runs) = (Desk::new(), Desk::new());
    let of_runs = |root| stream_of("run", root);
    let receiver = CommandReceiver::new(daemon.clone(), Arc::clone(&seats));
    let of_seats = Serving::of(receiver.aggregate(DESK).await.expect("it listens"));
    let receiver = CommandReceiver::new(runner.clone(), Arc::clone(&runs));
    let own = Serving::of(receiver.stream(&of_runs(7)).await.expect("it listens"));
    // Its server refuses it, which the client is not told here.
    let _others = Serving::of(receiver.stream(&of_runs(8)).await.expect("it asks"));

    let wish = |root| CommandBook {
        cover: Some(of_runs(root)),
        ..command(root)
    };
    let (daemon, runner) = (sender(&daemon), sender(&runner));
    // Neither may ask itself, to know that the server has heard it listen.
    let heard = async {
        while handled(&runner, &command(1)).await.is_err() {
            tokio::task::yield_now().await;
        }
    };
    soon(heard).await;
    handled(&daemon, &wish(7)).await.expect("the run's own");
    let error = handled(&daemon, &wish(8)).await.unwrap_err();
    assert_eq!(error.key, UNAVAILABLE, "nobody listens");
    assert_eq!((seats.given(), runs.given()), (vec![1], vec![7]));
    // A stop hears from its server that nothing more can come.
    for serving in [of_seats, own] {
        serving.stop.send(()).expect("it serves");
        soon(serving.ended).await.expect("it ends");
    }
}

/// Why (ruling 532): a host writes `command_subject`'s answer into its server's
/// permissions as that function's docs show. With just those a receiver of one
/// stream and its sender must get every call through, answered, and a stop to its
/// end; and neither may reach another stream, or the subject says too much.
#[tokio::test]
async fn the_subject_of_a_stream_is_all_that_its_receiver_and_its_sender_need() {
    let subject = command_subject("angzarr-commands", &desk(7));
    let server = NatsServer::set_to(&format!(
        r#"authorization {{ users: [
          {{ user: runner, password: runner, permissions: {{
            subscribe: ["{subject} angzarr", "_INBOX_runner.>"]
            publish: ["_INBOX_daemon.>", "_INBOX_runner.>"] }} }}
          {{ user: daemon, password: daemon, permissions: {{
            publish: ["{subject}"]
            subscribe: ["_INBOX_daemon.>"] }} }}
          {{ user: anyone, password: anyone }}
        ] }}"#
    ));
    let connect = async |user: &'static str| {
        let (refused, refusals) = mpsc::unbounded_channel();
        let options = ConnectOptions::with_user_and_password(user.into(), user.into())
            .custom_inbox_prefix(format!("_INBOX_{user}"))
            .event_callback(move |event| {
                if let async_nats::Event::ServerError(error) = event {
                    let _heard = refused.send(error.to_string());
                }
                std::future::ready(())
            });
        let client = options.connect(server.url()).await.expect("connected");
        (client, refusals)
    };
    let (runner, mut runner_refused) = connect("runner").await;
    let (daemon, mut daemon_refused) = connect("daemon").await;
    let (anyone, _) = connect("anyone").await;
    let (own, others) = (Desk::new(), Desk::new());

    let receiver = CommandReceiver::new(runner.clone(), Arc::clone(&own));
    let _refused = receiver.stream(&desk(8)).await.expect("it asks");
    let why = soon(runner_refused.recv()).await.expect("connected");
    assert!(why.contains("Subscription to"), "{why}");
    let serving = Serving::of(receiver.stream(&desk(7)).await.expect("it listens"));
    round_trip(&runner).await;
    let anyones = sender(&anyone);
    let error = handled(&anyones, &command(8)).await.unwrap_err();
    assert_eq!(error.key, UNAVAILABLE, "the runner does not hear of it");

    let there = CommandReceiver::new(anyone.clone(), Arc::clone(&others));
    let _others = Serving::of(there.stream(&desk(8)).await.expect("it listens"));
    round_trip(&anyone).await;
    let sender = sender(&daemon);
    let refused = begun(async { sender.handle(&command(8), Deadline::NONE).await }).await;
    let why = soon(daemon_refused.recv()).await.expect("connected");
    assert!(why.contains("Publish to"), "{why}");
    drop(refused);
    accepted(&anyones, 8).await;
    assert_eq!(others.given(), [8], "anyone's, and not the daemon's");

    accepted(&sender, 7).await;
    let recorded = soon(sender.record(&fact(7), Deadline::NONE)).await;
    recorded.expect("recorded");
    let request = HandleSyncRequest {
        command: Some(command(7)),
        handlers: Vec::new(),
    };
    let answered = soon(sender.handle_sync(&request, Deadline::NONE)).await;
    answered.expect("answered");
    let request = RecordSyncRequest {
        fact: Some(fact(7)),
        handlers: Vec::new(),
    };
    let answered = soon(sender.record_sync(&request, Deadline::NONE)).await;
    answered.expect("recorded");
    assert_eq!(own.given(), [7; 4]);
    serving.stop.send(()).expect("it serves");
    soon(serving.ended).await.expect("it ends");
    assert!(
        daemon_refused.try_recv().is_err(),
        "nothing else was forbidden"
    );
    assert!(
        runner_refused.try_recv().is_err(),
        "nothing else was forbidden"
    );
}

/// Why: a sender names where its answer goes, and `allow_responses` lets
/// the receiver publish there even where it is denied to. A receiver that may
/// publish on its senders' inboxes in place of that answers them, and nobody who
/// may only command a stream writes on the event bus through it.
#[tokio::test]
async fn a_receiver_that_may_publish_on_inboxes_alone_answers_nowhere_else() {
    let settings = r#"authorization { users: [
      { user: desk, password: d, permissions: {
        publish: ["_INBOX.>"] } }
      { user: one, password: o } ] }"#;
    let server = NatsServer::set_to(settings);
    let connect = |user: &'static str, password: &str| {
        let options = ConnectOptions::with_user_and_password(user.into(), password.into());
        let url = server.url().to_string();
        async move { options.connect(url).await.expect("connected") }
    };
    let (there, one) = (connect("desk", "d").await, connect("one", "o").await);
    let service = Desk::new();
    let _serving = served(&there, &service).await;
    let mut events = one.subscribe("angzarr.>").await.expect("subscribed");
    let subject = format!("angzarr-commands.~desk._.~{}.Handle", "01".repeat(16));
    let body = prost::Message::encode_to_vec(&command(1));
    let sent = one.publish_with_reply(subject, "angzarr.~run._.~08", body.into());
    sent.await.expect("published");
    // Answered after it, by the same receiver.
    accepted(&sender(&one), 2).await;
    round_trip(&one).await;
    assert_eq!(service.given(), [1, 2]);
    assert!(events.next().now_or_never().is_none());
}
