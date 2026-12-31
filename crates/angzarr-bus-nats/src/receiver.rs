//! [`CommandReceiver`]: the answering end of the command bus.

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use angzarr_ports::trace::brought;
use angzarr_proto::google::rpc::Code;
use angzarr_proto::unreachable::Logic;
use angzarr_proto::v1::{AngzarrReason, CommandBook, Cover, ReferenceBook};
use angzarr_proto::{CodedError, Deadline};
use angzarr_proto_status::{call, from_status, to_status};
use angzarr_proto_transport_distributed::v1::{
    command_handler_coordinator_service_calls as calls, CommandHandlerCoordinatorService,
    HandleSyncRequest, RecordSyncRequest,
};
use async_nats::client::PublishErrorKind;
use async_nats::connection::State;
use async_nats::{HeaderMap, Message, Request, Subscriber};
use futures_util::future::{select, Either};
use futures_util::stream::FuturesUnordered;
use futures_util::StreamExt as _;
use prost::Message as _;
use tonic::Status;

use crate::commands::{size, Question, Reply, PREFIX, STATUS, TIMEOUT};
use crate::error::CallError;
use crate::{subject, trace, NatsError};

/// The queue group of every receiver: the server gives each message to one of
/// those that listen for its stream.
const QUEUE: &str = "angzarr";

/// After how many messages the server is to stop, so that it stops at once and
/// the client does not: async-nats forgets a subscription, and what is on its way
/// for it, as soon as it asks for its end, unless it is to end after some
/// message. nats-server reads a number of more than nine digits as none, which is
/// the end now (`parseSize`, `processUnsub`). Were it to read the number as it is,
/// it would stop when [`CommandReceiver::stop`] unsubscribes, and what was on its
/// way then would be lost.
const NO_MORE: u64 = u64::MAX;

/// How long a stop waits, each time, for something of its own to go to the server
/// and back: what the server is sent is lost with the connection, a server that
/// hangs takes nothing, and one whose permissions forbid it says nothing here. As
/// long as Akka gives a phase of its coordinated shutdown, and Dapr the requests
/// under way when it stops: well inside what a program is commonly given to stop,
/// 10 seconds or more.
///
/// The client times it, on the runtime's clock: a safeguard on a real connection,
/// as archlint-time.toml has them.
const ROUND_TRIP: Duration = Duration::from_secs(5);

/// The service whose calls the command bus carries.
const SERVICE: &str = "io.angzarr.transport.distributed.v1.CommandHandlerCoordinatorService";

/// How many calls one [`Commands`] has under way, unless its host says.
const AT_ONCE: NonZeroUsize = match NonZeroUsize::new(64) {
    Some(calls) => calls,
    None => NonZeroUsize::MIN,
};

/// What takes the commands and facts of this process's aggregates from the
/// [command bus](crate#the-command-bus), hands each to their coordinator and
/// answers its sender.
#[derive(Clone)]
pub struct CommandReceiver {
    client: async_nats::Client,
    coordinator: Arc<dyn CommandHandlerCoordinatorService>,
    prefix: String,
    at_once: NonZeroUsize,
}

impl CommandReceiver {
    /// Listening over `client`, the host's, for `coordinator`: the application
    /// itself (`Arc<App>`), or a gRPC client of a coordinator elsewhere.
    ///
    /// Every call is polled by whoever runs [`Commands::serve`], so a
    /// coordinator that blocks its thread holds up the others. An `App` does
    /// not: its calls run on tasks of its host's.
    pub fn new(
        client: async_nats::Client,
        coordinator: impl CommandHandlerCoordinatorService + 'static,
    ) -> CommandReceiver {
        CommandReceiver {
            client,
            coordinator: Arc::new(coordinator),
            prefix: PREFIX.to_string(),
            at_once: AT_ONCE,
        }
    }

    /// On subjects under `prefix`, `angzarr-commands` unless said: one token or
    /// several, which no JetStream stream may cover.
    pub fn prefix(mut self, prefix: impl Into<String>) -> CommandReceiver {
        self.prefix = prefix.into();
        self
    }

    /// Each [`Commands`] has up to `calls` under way, 64 unless said. At that
    /// many the next waits in the client, which keeps as many messages as its
    /// host lets it (`ConnectOptions::subscription_capacity`), and drops what
    /// comes beyond: its sender hears nothing, and sends it again.
    pub fn at_once(mut self, calls: NonZeroUsize) -> CommandReceiver {
        self.at_once = calls;
        self
    }

    /// Listens for every stream of `aggregate`.
    ///
    /// # Errors
    ///
    /// [`NatsError::Listen`]: `prefix` is no subject's, the aggregate's name makes
    /// a subject longer than a server takes, or the client is closed. That the
    /// server forbids it is no error here, for the client is told later, and tells
    /// its host (`async_nats::Event::ServerError`): what is returned then hears
    /// nothing.
    pub async fn aggregate(&self, aggregate: &str) -> Result<Commands, NatsError> {
        let subject = subject::of_aggregate(&self.prefix, aggregate);
        self.listen(subject.clone(), subject).await
    }

    /// Listens for `stream` alone. A program that holds several listens for each,
    /// over one client.
    ///
    /// # Errors
    ///
    /// As [`CommandReceiver::aggregate`].
    pub async fn stream(&self, stream: &Cover) -> Result<Commands, NatsError> {
        let longest = subject::of_call(&self.prefix, stream, calls::HANDLE_SYNC);
        let subject = subject::command_subject(&self.prefix, stream);
        self.listen(subject, longest).await
    }

    /// Listens for `subject`, on which a question's subject is `longest` or more.
    async fn listen(&self, subject: String, longest: String) -> Result<Commands, NatsError> {
        if let Err(error) = subject::taken(longest) {
            return Err(NatsError::Listen {
                subject,
                ext_err_txt: error.to_string(),
            });
        }
        let listening = self.client.queue_subscribe(subject.clone(), QUEUE.into());
        match listening.await {
            Ok(messages) => Ok(Commands {
                receiver: self.clone(),
                messages,
            }),
            Err(error) => Err(NatsError::Listen {
                subject,
                ext_err_txt: error.to_string(),
            }),
        }
    }

    /// `message` handed to the coordinator, and its sender answered.
    async fn take(&self, message: Message) {
        let call = message.subject.rsplit('.').next().unwrap_or_default();
        match call {
            call if is::<CommandBook>(call) => self.put::<CommandBook>(&message).await,
            call if is::<HandleSyncRequest>(call) => self.put::<HandleSyncRequest>(&message).await,
            call if is::<ReferenceBook>(call) => self.put::<ReferenceBook>(&message).await,
            call if is::<RecordSyncRequest>(call) => self.put::<RecordSyncRequest>(&message).await,
            unknown => {
                let error = CodedError::missing(&format!("{SERVICE}/{unknown}"));
                self.fail(&message, &to_status(&error)).await;
            }
        }
    }

    async fn put<Q: Question>(&self, message: &Message) {
        // The answer is encoded in here too: an encoder that panics is the crash
        // of this call, not of the receiver.
        let answered = call::answered(async {
            let question = self.question::<Q>(message)?;
            let answer = question.put(&*self.coordinator, left(message));
            let answer = brought(trace::of(message).map(Arc::new), answer).await?;
            let whole = answer.encode_to_vec();
            Ok((answer, whole))
        });
        let (answer, whole) = match answered.await {
            Ok(answered) => answered.into_inner(),
            Err(status) => return self.fail(message, &status).await,
        };
        let Err(size) = self.answer(message, tonic::Code::Ok, whole).await else {
            return;
        };
        for shorter in answer.shorter() {
            let shorter = shorter.encode_to_vec();
            if let Ok(()) = self.answer(message, tonic::Code::Ok, shorter).await {
                return;
            }
        }
        self.too_large(message, Code::OutOfRange, size).await;
    }

    /// What `message` asks. One of another stream than its subject's went round
    /// the server's permissions, which are the subject's.
    fn question<Q: Question>(&self, message: &Message) -> Result<Q, CodedError> {
        // As a gRPC server answers a message that does not decode.
        let question = Q::decode(message.payload.clone())
            .map_err(|error| from_status(&Status::internal(error.to_string())))?;
        let stream = question.cover().cloned().unwrap_or_default();
        match subject::of_call(&self.prefix, &stream, Q::CALL) == message.subject.as_str() {
            true => Ok(question),
            false => {
                let error = NatsError::Misaddressed {
                    subject: message.subject.to_string(),
                };
                Err(error.coded(Code::InvalidArgument))
            }
        }
    }

    async fn fail(&self, message: &Message, status: &Status) {
        let details = status.details().to_vec();
        if let Err(size) = self.answer(message, status.code(), details).await {
            let code = Code::try_from(i32::from(status.code())).unwrap_or(Code::Internal);
            self.too_large(message, code, size).await;
        }
    }

    /// `message`'s sender is told, under `code`, that its answer has `size` bytes.
    async fn too_large(&self, message: &Message, code: Code, size: usize) {
        let error = CallError::AnswerTooLarge {
            subject: message.subject.to_string(),
            size,
            limit: self.client.max_payload(),
        };
        let status = to_status(&error.coded(code));
        let told = self.answer(message, status.code(), status.details().to_vec());
        if told.await.is_err() {
            // The status alone, which says whether to try again.
            let _small = self.answer(message, status.code(), Vec::new()).await;
        }
    }

    /// `message`'s sender is answered `body` under `code`.
    ///
    /// # Errors
    ///
    /// The answer's size, which is larger than the server takes.
    async fn answer(
        &self,
        message: &Message,
        code: tonic::Code,
        body: Vec<u8>,
    ) -> Result<(), usize> {
        // Nobody waits, or it is no sender of ours: an answer among the questions
        // would be put to another stream, by this process's permissions.
        let ours = |reply: &&async_nats::Subject| !subject::is_under(&self.prefix, reply);
        let Some(reply) = message.reply.as_ref().filter(ours).cloned() else {
            return Ok(());
        };
        let mut headers = HeaderMap::new();
        headers.insert(STATUS, i32::from(code).to_string());
        let size = size(&headers, &body);
        let sent = self
            .client
            .publish_with_headers(reply, headers, body.into());
        // Any other failure is of a client that is closed: the sender's limit
        // ends its wait.
        match sent.await {
            Err(error) if error.kind() == PublishErrorKind::MaxPayloadExceeded => Err(size),
            _ => Ok(()),
        }
    }

    /// Listens no more, and tells whoever's message is among `messages`, or on
    /// its way to them, that it came too late.
    async fn stop(&self, mut messages: Subscriber) {
        // While the server is away it is told nothing, and nothing is on its way:
        // the client does not ask for these messages again once it is back.
        if self.is_up() {
            self.last(&mut messages).await;
        }
        if messages.unsubscribe().await.is_ok() {
            while let Some(message) = messages.next().await {
                self.turn_away(message).await;
            }
        }
    }

    /// Asks the server for no more of `messages`, and waits until all that it had
    /// sent by then has come: for one [`round_trip`](Self::round_trip).
    async fn last(&self, messages: &mut Subscriber) {
        let _asked = messages.unsubscribe_after(NO_MORE).await;
        let mut back = pin!(self.round_trip());
        while let Either::Right((Some(message), _)) = select(&mut back, messages.next()).await {
            self.turn_away(message).await;
        }
    }

    /// Something that this client sends has gone to the server and back, or
    /// [`ROUND_TRIP`] is over.
    async fn round_trip(&self) {
        let inbox = self.client.new_inbox();
        let echo = Request::new()
            .inbox(inbox.clone())
            .timeout(Some(ROUND_TRIP));
        let _back = self.client.send_request(inbox, echo).await;
    }

    /// The answers have left the process, as far as that can be had within a
    /// [`round_trip`](Self::round_trip).
    async fn flush(&self) {
        if self.is_up() {
            select(pin!(self.client.flush()), pin!(self.round_trip())).await;
        }
    }

    fn is_up(&self) -> bool {
        self.client.connection_state() == State::Connected
    }

    /// `message` came too late for this process: its sender is told, to send it
    /// again.
    async fn turn_away(&self, message: Message) {
        let stream = message.subject.rsplit_once('.');
        let stream = stream.and_then(|(stream, _)| subject::stream(&self.prefix, stream));
        let aggregate = stream.unwrap_or_default().aggregate;
        let (arg, name) = Logic::Aggregate(&aggregate).arg();
        let whose = (arg.to_string(), name.to_string());
        let stopped = CodedError::spec(AngzarrReason::ComponentStopped, [whose]);
        self.fail(&message, &to_status(&stopped)).await;
    }
}

/// The time that the caller of `message` has left, as the gRPC server reads it.
fn left(message: &Message) -> Deadline {
    let left = message.headers.as_ref();
    let left = left.and_then(|headers| headers.get(TIMEOUT));
    left.and_then(|left| call::timeout(left.as_str()))
        .map_or(Deadline::NONE, Deadline::within)
}

/// Whether `call` is the name of `Q`'s.
fn is<Q: Question>(call: &str) -> bool {
    call == subject::call(Q::CALL)
}

/// The commands and facts of one aggregate, or of one stream, as they come from
/// the command bus. The server knows that this process listens before it is
/// given anything that this client sends from now on. Dropped, it listens no
/// more.
pub struct Commands {
    receiver: CommandReceiver,
    messages: Subscriber,
}

impl Commands {
    /// Hands each message to the coordinator and answers its sender, until
    /// `stop` ends: then it listens no more, answers the calls that it has under
    /// way, and tells whoever's message came too late that the component has
    /// stopped. It ends once every answer is on its way.
    ///
    /// It is the host's to run, on a task of its own: nothing is taken but while
    /// it is polled. It ends before `stop` only where the client is closed for
    /// good.
    ///
    /// **How long a stop takes**: as long as the calls under way, for which it has
    /// no limit of its own (a host whose stop has one drops it), and what the
    /// server takes. That is a moment: a message of its own goes to the server and
    /// back, behind which nothing more can come, and then its answers leave.
    /// Neither is waited for longer than 5 seconds, so 10 at most: the connection
    /// may be lost at that moment, the server hang, or its permissions forbid that
    /// message ([the receiver's](crate#the-command-bus)). Whoever's message was on
    /// its way then waits out its own limit. While the server is known to be away
    /// neither is waited for.
    ///
    /// Stop it before the application: a call that comes after `App::shutdown`
    /// is only told so.
    pub async fn serve(self, stop: impl Future<Output = ()>) {
        let Commands {
            receiver,
            mut messages,
        } = self;
        let receiver = &receiver;
        let mut stop = pin!(stop);
        let mut calls = FuturesUnordered::new();
        loop {
            let next = std::future::poll_fn(|cx| {
                while let Poll::Ready(Some(())) = calls.poll_next_unpin(cx) {}
                if stop.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(None);
                }
                match calls.len() < receiver.at_once.get() {
                    true => messages.poll_next_unpin(cx),
                    false => Poll::Pending,
                }
            });
            match next.await {
                Some(message) => calls.push(receiver.take(message)),
                None => break,
            }
        }
        futures_util::future::join(calls.collect::<()>(), receiver.stop(messages)).await;
        receiver.flush().await;
    }
}
