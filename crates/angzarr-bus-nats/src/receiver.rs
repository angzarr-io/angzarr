//! [`CommandReceiver`]: the answering end of the command bus.

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{reason_args, AngzarrReason, CommandBook, Cover, ReferenceBook};
use angzarr_proto::CodedError;
use angzarr_proto_status::{call, from_status, to_status};
use angzarr_proto_transport_distributed::v1::{
    CommandHandlerCoordinatorService, HandleSyncRequest, RecordSyncRequest,
};
use async_nats::client::PublishErrorKind;
use async_nats::connection::State;
use async_nats::{HeaderMap, Message, Subscriber};
use futures_util::stream::FuturesUnordered;
use futures_util::StreamExt as _;
use prost::Message as _;
use tonic::Status;

use crate::commands::{Question, Reply, PREFIX, STATUS};
use crate::sender::too_large;
use crate::{subject, NatsError};

/// The queue group of every receiver: the server gives each message to one of
/// those that listen for its stream.
const QUEUE: &str = "angzarr";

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
    /// [`NatsError::Listen`]: `prefix` is no subject's, or the client is closed.
    pub async fn aggregate(&self, aggregate: &str) -> Result<Commands, NatsError> {
        self.listen(subject::of_aggregate(&self.prefix, aggregate))
            .await
    }

    /// Listens for `stream` alone. A program that holds several listens for each,
    /// over one client.
    ///
    /// # Errors
    ///
    /// As [`CommandReceiver::aggregate`].
    pub async fn stream(&self, stream: &Cover) -> Result<Commands, NatsError> {
        self.listen(subject::of_calls(&self.prefix, stream)).await
    }

    async fn listen(&self, subject: String) -> Result<Commands, NatsError> {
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
            let answer = question.put(&*self.coordinator).await?;
            let whole = answer.encode_to_vec();
            Ok((answer, whole))
        });
        let (answer, whole) = match answered.await {
            Ok(answered) => answered.into_inner(),
            Err(status) => return self.fail(message, &status).await,
        };
        let size = whole.len();
        if self.answer(message, tonic::Code::Ok, whole).await {
            return;
        }
        if let Some(short) = answer.without_events() {
            let short = short.encode_to_vec();
            if self.answer(message, tonic::Code::Ok, short).await {
                return;
            }
        }
        let status = too_large(&self.client, &message.subject, size);
        self.fail(message, &status).await;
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
        let _small = self.answer(message, status.code(), details).await;
    }

    /// `message`'s sender is answered `body` under `code`, unless that is too
    /// large for the server: false.
    async fn answer(&self, message: &Message, code: tonic::Code, body: Vec<u8>) -> bool {
        // Nobody waits.
        let Some(reply) = message.reply.clone() else {
            return true;
        };
        let mut headers = HeaderMap::new();
        headers.insert(STATUS, i32::from(code).to_string());
        let sent = self
            .client
            .publish_with_headers(reply, headers, body.into());
        // Any other failure is of a client that is closed: the sender's limit
        // ends its wait.
        !matches!(sent.await, Err(error) if error.kind() == PublishErrorKind::MaxPayloadExceeded)
    }

    /// `message` came too late for this process: its sender is told, to send it
    /// again.
    async fn turn_away(&self, message: Message) {
        let stream = message.subject.rsplit_once('.');
        let stream = stream.and_then(|(stream, _)| subject::stream(&self.prefix, stream));
        let aggregate = stream.unwrap_or_default().aggregate;
        let component = (reason_args::COMPONENT.to_string(), aggregate);
        let stopped = CodedError::spec(AngzarrReason::ComponentStopped, [component]);
        self.fail(&message, &to_status(&stopped)).await;
    }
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
    /// it is polled. It has no limit of its own: a host whose stop has one drops
    /// it. It ends before `stop` only where the client is closed for good.
    ///
    /// Stop it before the application: a call that comes after `App::shutdown`
    /// is only told so.
    pub async fn serve(mut self, stop: impl Future<Output = ()>) {
        let receiver = &self.receiver;
        let mut stop = pin!(stop);
        let mut calls = FuturesUnordered::new();
        loop {
            let next = std::future::poll_fn(|cx| {
                while let Poll::Ready(Some(())) = calls.poll_next_unpin(cx) {}
                if stop.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(None);
                }
                match calls.len() < receiver.at_once.get() {
                    true => self.messages.poll_next_unpin(cx),
                    false => Poll::Pending,
                }
            });
            match next.await {
                Some(message) => calls.push(receiver.take(message)),
                None => break,
            }
        }
        let is_up = || receiver.client.connection_state() == State::Connected;
        let late = async {
            // Without its server there is nobody to tell.
            if is_up() && self.messages.drain().await.is_ok() {
                while let Some(message) = self.messages.next().await {
                    receiver.turn_away(message).await;
                }
            }
        };
        futures_util::future::join(calls.collect::<()>(), late).await;
        if is_up() {
            // The answers leave the process before it ends.
            let _flushed = receiver.client.flush().await;
        }
    }
}
