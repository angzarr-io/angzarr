//! What a generated ingester is made of: the feeds that its author reads
//! ([`Feeds`], [`Feed`]), the facts that it hands in ([`Fact`], [`Facts`]), and whom
//! it hands them to ([`IngestClient`]). Only the ingester's marker, which says the
//! facts it may hand in, is generated.
//!
//! Its author reads the source and turns each record into a fact:
//!
//! ```ignore
//! let mut feed = feeds.feed("account-1").await?; // angzarr knows where it stands
//! let mut lines = bank.lines_after(feed.position()).await?;
//! while let Some(line) = lines.next().await? {
//!     let fact = RecordPaymentSettled { amount: line.amount }
//!         .to(PaymentRoot::natural(&line.payment)?)
//!         .id(&line.id);
//!     feed.hand_in(fact, line.offset).await?; // Ok: recorded, position saved
//! }
//! ```
//!
//! It calls whatever serves [`IngestService`]: the ingester's coordinator, by tonic's
//! client or in this process. It opens no connection and never tries again by itself.

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{MaybeSend, MaybeSync, TimeLimit};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{Cover, FactOrigin, ReferenceBook, Uuid};
use angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::{
    FeedCursor, IngestRequest, IngestService, PositionRequest,
};
use coded_diagnostic::{code, Arg, Diagnostic};

use super::book::ReferenceBookExt as _;
use super::check::Malformed;
use super::client::unsent;
use super::error::KernelError;
use super::markup::{marked_fact_id, pack_message, AnswerUnwritten, DomainMessage};
use super::outputs::{AggregateRoot, RootError, Rooted, Sends, SharedFact, Unrooted};
use super::unwritten::Unwritten;
use super::wire::WireError;
use super::DiagnosticToWire as _;

/// How long a call may take that nobody said otherwise of.
const WITHIN: Duration = Duration::from_secs(30);

/// Whom an ingester hands its facts to, and how long each call may take.
#[derive(Clone)]
pub struct IngestClient {
    calls: Arc<dyn IngestService>,
    limit: TimeLimit,
}

impl IngestClient {
    /// The client of the coordinator that answers `calls`.
    pub fn new(calls: impl IngestService + 'static) -> IngestClient {
        IngestClient {
            calls: Arc::new(calls),
            limit: WITHIN.into(),
        }
    }

    /// The same client, each of its calls given up after `limit`: 30 seconds until
    /// given.
    pub fn within(self, limit: impl Into<TimeLimit>) -> IngestClient {
        let limit = limit.into();
        IngestClient { limit, ..self }
    }

    async fn ingest(&self, request: IngestRequest) -> Result<(), KernelError> {
        let taken = self.calls.ingest(&request, Deadline::within(self.limit));
        taken.await.map(drop).map_err(KernelError::Router)
    }
}

/// A generated ingester's adapter, as what runs it calls it: its author's `drain`,
/// handing in to `coordinator`.
pub trait Ingester: MaybeSend + MaybeSync {
    /// Reads the source until it ends, or fails. Whoever runs it begins it again
    /// after a failure, and it asks anew where each feed stands.
    fn drain(&self, coordinator: IngestClient) -> BoxFuture<'_, Result<(), IngestError>>;
}

/// Why an ingester stopped reading: any error, as `?` hands it on, angzarr's, its
/// source's or its author's own. It prints as that error does.
pub struct IngestError(Box<dyn std::error::Error + Send + Sync>);

impl IngestError {
    /// The error that stopped it.
    pub fn cause(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        &*self.0
    }
}

impl<E: Into<Box<dyn std::error::Error + Send + Sync>>> From<E> for IngestError {
    fn from(error: E) -> IngestError {
        IngestError(error.into())
    }
}

/// What a `drain` that has the marker [`unwritten!`](crate::unwritten) fails with.
impl Unwritten for IngestError {
    fn unwritten(at: &'static str) -> IngestError {
        IngestError::from(AnswerUnwritten { at })
    }
}

impl std::fmt::Debug for IngestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, f)
    }
}

impl std::fmt::Display for IngestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

/// What an ingester is handed to hand its facts in by. `M` is its generated marker
/// ([`Sends`]): a fact that its `sends` does not list does not compile.
pub struct Feeds<M> {
    client: IngestClient,
    declared: PhantomData<fn() -> M>,
}

impl<M> Clone for Feeds<M> {
    fn clone(&self) -> Feeds<M> {
        Feeds::from(self.client.clone())
    }
}

impl<M> From<IngestClient> for Feeds<M> {
    fn from(client: IngestClient) -> Feeds<M> {
        Feeds {
            client,
            declared: PhantomData,
        }
    }
}

impl<M> Feeds<M> {
    /// The feed that the source calls `name`, where it stands now: asked before
    /// anything of it is read. `P` is what the source counts its places by
    /// ([`FeedPosition`]). A position that is no `P` fails, for a feed is never begun
    /// anew by mistake.
    pub async fn feed<P: FeedPosition>(&self, name: &str) -> Result<Feed<M, P>, KernelError> {
        if name.is_empty() {
            let missing = WireError::Missing {
                message: "PositionRequest",
                field: "feed",
            };
            return Err(unsent(&missing.to_wire()));
        }
        let request = PositionRequest {
            feed: name.to_string(),
        };
        let deadline = Deadline::within(self.client.limit);
        let asked = self.client.calls.position(&request, deadline).await;
        let held = asked.map_err(KernelError::Router)?.position;
        let position = held.as_ref().map(|held| {
            P::read(&held.cursor).ok_or_else(|| {
                let unreadable = UnreadablePosition {
                    feed: name.to_string(),
                };
                KernelError::Router(CodedError::from_diagnostic(
                    Code::FailedPrecondition,
                    &unreadable.to_wire(),
                ))
            })
        });
        Ok(Feed {
            client: self.client.clone(),
            name: name.to_string(),
            position: position.transpose()?,
            held,
            declared: PhantomData,
        })
    }

    /// `fact` of a source that keeps its own place, as a webhook's sender or a queue
    /// does. Once it is `Ok` the fact is saved, and the source may forget it; after an
    /// error nothing says so, and the source keeps it.
    pub async fn hand_in<C: DomainMessage>(&self, fact: Fact<C>) -> Result<(), KernelError>
    where
        M: Sends<C>,
    {
        self.hand_in_all(Facts::new().and(fact)).await
    }

    /// [`Feeds::hand_in`] of several at once: all of them are saved, or none.
    pub async fn hand_in_all(&self, facts: Facts<M>) -> Result<(), KernelError> {
        let request = IngestRequest {
            facts: facts.books?,
            ..IngestRequest::default()
        };
        self.client.ingest(request).await
    }
}

/// One feed of a source whose place angzarr keeps, a `P`.
pub struct Feed<M, P> {
    client: IngestClient,
    name: String,
    position: Option<P>,
    /// `position`, as its coordinator has it.
    held: Option<FeedCursor>,
    declared: PhantomData<fn() -> M>,
}

impl<M, P: FeedPosition> Feed<M, P> {
    /// Where it stands: the place after the last fact that was handed in, or `None`
    /// where nothing of it ever was.
    pub fn position(&self) -> Option<P> {
        self.position.clone()
    }

    /// `fact`, after which the feed stands at `at`. Both are saved once it is `Ok`.
    ///
    /// After an error the ingester stops reading, and begins again where the feed
    /// stands: `ANGZARR_REASON_POSITION_MOVED` says that another copy of it was first.
    pub async fn hand_in<C: DomainMessage>(
        &mut self,
        fact: Fact<C>,
        at: P,
    ) -> Result<(), KernelError>
    where
        M: Sends<C>,
    {
        self.hand_in_all(Facts::new().and(fact), at).await
    }

    /// [`Feed::hand_in`] of several at once, in the feed's order: all of them are
    /// saved with the place, or nothing is.
    pub async fn hand_in_all(&mut self, facts: Facts<M>, at: P) -> Result<(), KernelError> {
        let through = FeedCursor {
            cursor: at.write().into(),
        };
        let request = IngestRequest {
            feed: self.name.clone(),
            facts: facts.books?,
            held: self.held.clone(),
            through: Some(through.clone()),
        };
        self.client.ingest(request).await?;
        self.held = Some(through);
        self.position = Some(at);
        Ok(())
    }

    /// The feed stands at `at`: what lies before it held nothing of interest.
    pub async fn skip_to(&mut self, at: P) -> Result<(), KernelError> {
        self.hand_in_all(Facts::new(), at).await
    }
}

/// A place in a feed, as its source counts it: a number, or a text or bytes that only
/// the source reads.
pub trait FeedPosition: Clone + MaybeSend + MaybeSync {
    /// The place as angzarr keeps it.
    fn write(&self) -> Vec<u8>;

    /// The place that angzarr kept as `kept`; none where it is no such place.
    fn read(kept: &[u8]) -> Option<Self>;
}

/// Kept as text, which an operator can read.
macro_rules! kept_as_text {
    ($($number:ty),*) => {$(
        impl FeedPosition for $number {
            fn write(&self) -> Vec<u8> {
                self.to_string().into_bytes()
            }

            fn read(kept: &[u8]) -> Option<Self> {
                std::str::from_utf8(kept).ok()?.parse().ok()
            }
        }
    )*};
}
kept_as_text!(u64, i64, String);

impl FeedPosition for Vec<u8> {
    fn write(&self) -> Vec<u8> {
        self.clone()
    }

    fn read(kept: &[u8]) -> Option<Self> {
        Some(kept.to_vec())
    }
}

/// The place kept for a feed is none of the type that the ingester reads it as.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct UnreadablePosition {
    pub(crate) feed: String,
}

impl std::fmt::Display for UnreadablePosition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for UnreadablePosition {
    fn code(&self) -> &str {
        code!("feed-position-unreadable")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("feed", self.feed.as_str().into())]
    }
}

/// One fact to hand in: its message, its stream and its record's id.
#[derive(Clone, PartialEq, Debug)]
#[must_use = "a fact does nothing until it is handed in"]
pub struct Fact<C> {
    message: C,
    stream: Result<Cover, RootError>,
    id: Option<String>,
}

impl<C: DomainMessage> Fact<C> {
    /// `message`, of the stream that its `(root)` field names.
    pub fn of(message: C) -> Fact<C>
    where
        C: Rooted,
    {
        let stream = message.root().map(|root| Cover {
            aggregate: C::AGGREGATE.to_string(),
            root: Some(root),
            edition: None,
        });
        Fact {
            message,
            stream,
            id: None,
        }
    }

    /// `message`, of the stream at `root`.
    fn at(message: C, root: &impl AggregateRoot) -> Fact<C> {
        Fact {
            message,
            stream: Ok(root.stream()),
            id: None,
        }
    }

    /// Known by `id`, the source's own for the record: a record that comes twice is
    /// recorded once. It is unique among all that is sent to the stream; a source whose
    /// ids may meet another's puts a prefix before them. A fact whose type marks the
    /// parts of its id needs none.
    pub fn id(self, id: impl Into<String>) -> Fact<C> {
        let id = Some(id.into());
        Fact { id, ..self }
    }

    /// The fact that `book` holds; none where it holds none of type `C`.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn read(book: &ReferenceBook) -> Option<Fact<C>> {
        use angzarr_proto::v1::fact_page::Provenance;
        let page = book.page.as_ref()?;
        let message = super::markup::decode_message::<C>(page.payload.as_ref()?);
        let id = match &page.provenance {
            Some(Provenance::External(origin)) => origin.external_id.clone(),
            _ => String::new(),
        };
        Some(Fact {
            message: Arc::unwrap_or_clone(message.ok()??),
            stream: Ok(book.cover.clone()?),
            id: Some(id).filter(|id| !id.is_empty()),
        })
    }

    /// Its book. Refused here, as its coordinator would: one of no stream, and one that
    /// nothing identifies.
    fn book(self) -> Result<ReferenceBook, KernelError> {
        let stream = (self.stream).map_err(|error| KernelError::Router(error.coded()))?;
        let marked: Option<Uuid> = match self.id {
            None => marked_fact_id(&stream, &self.message),
            Some(_) => None,
        };
        let external_id = self.id.unwrap_or_default();
        if external_id.is_empty() && marked.is_none() {
            return Err(unsent(&Malformed::EmptyExternalId.to_wire()));
        }
        let origin = FactOrigin {
            external_id,
            ..FactOrigin::default()
        };
        let mut book = ReferenceBook::fact(stream, pack_message(self.message), origin);
        if let Some(page) = &mut book.page {
            page.fact_id = marked;
        }
        Ok(book)
    }
}

/// A message as a fact to hand in: `message.to(root).id("pi_1")`, or
/// `message.id("pi_1")` where its `(root)` field names its stream.
pub trait IntoFact: DomainMessage {
    /// This, of the stream at `root`, a root of its aggregate.
    fn to(self, root: Self::Root) -> Fact<Self>
    where
        Self: Unrooted,
    {
        Fact::at(self, &root)
    }

    /// This, which any aggregate may take, of the stream at `root`.
    fn to_any(self, root: impl AggregateRoot) -> Fact<Self>
    where
        Self: SharedFact,
    {
        Fact::at(self, &root)
    }

    /// This, of the stream that its `(root)` field names, known by `id`
    /// ([`Fact::id`]).
    fn id(self, id: impl Into<String>) -> Fact<Self>
    where
        Self: Rooted,
    {
        Fact::of(self).id(id)
    }
}

impl<C: DomainMessage> IntoFact for C {}

/// Several facts to hand in at once, in order, of any types that `M` lists.
#[must_use = "facts do nothing until they are handed in"]
pub struct Facts<M> {
    /// Their books, or why the first that has none has none.
    books: Result<Vec<ReferenceBook>, KernelError>,
    declared: PhantomData<fn() -> M>,
}

impl<M> Default for Facts<M> {
    fn default() -> Facts<M> {
        Facts {
            books: Ok(Vec::new()),
            declared: PhantomData,
        }
    }
}

impl<M> Facts<M> {
    /// None.
    pub fn new() -> Facts<M> {
        Facts::default()
    }

    /// These, and then `fact`.
    pub fn and<C: DomainMessage>(self, fact: Fact<C>) -> Facts<M>
    where
        M: Sends<C>,
    {
        let books = self.books.and_then(|mut books| {
            books.push(fact.book()?);
            Ok(books)
        });
        Facts { books, ..self }
    }
}

#[cfg(test)]
#[path = "ingest.test.rs"]
mod tests;
