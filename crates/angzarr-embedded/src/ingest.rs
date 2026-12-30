//! What a generated client of an ingester is made of (angzarr-codegen's
//! `<Ingester>Client`): whom it hands facts to ([`IngestClient`]), a feed of a source
//! that is read by position ([`Feed`]), and one fact on its way ([`HandIn`]). Only the
//! client, a function for each fact that the ingester's `sends` lists, is generated; a
//! fact's call, a step for each of its fields, is the one that its aggregate's client has.
//!
//! The author's program calls it, whatever its form:
//!
//! ```ignore
//! let bank = BankFeedClient::new(calls);
//! let mut statement = bank.feed("statement").await?; // angzarr knows where it stands
//! let mut lines = source.lines_after(statement.position()).await?;
//! while let Some((number, line)) = lines.next().await? {
//!     let paid = statement.at(number).record_paid(line.order).cents(line.cents);
//!     paid.send(&line.id).await?; // Ok: the bank may forget it
//! }
//! ```
//!
//! It calls whatever serves [`IngestService`]: the ingester's coordinator, by tonic's
//! client or in this process. It opens no connection and never sends again by itself.

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{MaybeSend, MaybeSync, TimeLimit};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{Cover, DeliveryOutcome, ReferenceBook};
use angzarr_proto::{CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::{
    FeedCursor, IngestRequest, IngestResponse, IngestService, PositionRequest,
};
use coded_diagnostic::{code, Arg, Diagnostic};

use super::check::Malformed;
use super::client::{fact_book, stream_named_by, unsent, FactName};
use super::error::KernelError;
use super::markup::DomainMessage;
use super::outputs::{AggregateRoot, Rooted};
use super::wire::WireError;
use super::DiagnosticToWire as _;

/// How long a call may take that nobody said otherwise of.
const WITHIN: Duration = Duration::from_secs(30);

/// Whom a generated client of an ingester hands its facts to, and how long each call may
/// take.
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
    /// given. Whoever answers the calls gives them up. What was handed in may be saved all
    /// the same: send it again with the same id.
    pub fn within(self, limit: impl Into<TimeLimit>) -> IngestClient {
        let limit = limit.into();
        IngestClient { limit, ..self }
    }

    /// The feed that the source calls `name`, where it stands now: asked before
    /// anything of it is read. `P` is what the source counts its places by
    /// ([`FeedPosition`]). A position that is no `P` fails, for a feed is never begun
    /// anew by mistake. `C` is the generated client.
    pub async fn feed<C: IngesterClient, P: FeedPosition>(
        &self,
        name: &str,
    ) -> Result<Feed<C, P>, KernelError> {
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
        let deadline = Deadline::within(self.limit);
        let asked = self.calls.position(&request, deadline).await;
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
        let stands = Stands {
            name: name.to_string(),
            position: position.transpose()?,
            held,
        };
        Ok(Feed {
            client: self.clone(),
            stands,
            of: PhantomData,
        })
    }

    /// A fact of a source that keeps its own place, as a webhook's sender or a queue
    /// does, for no stream yet.
    pub fn hand_in(&self) -> HandIn<'static> {
        HandIn {
            client: self.clone(),
            stream: Cover::default(),
            place: None,
        }
    }
}

/// A generated client of an ingester, `BankFeedClient`.
pub trait IngesterClient {
    /// What it hands in a fact by that moves a feed: the same functions, once.
    type At<'f>: From<HandIn<'f>>;
}

/// One feed of a source whose place angzarr keeps, a `P`, read by one task. `C` is the
/// ingester's generated client.
///
/// Two tasks, or two copies of the program, that asked for the same feed each have it as
/// it stood then. The first to hand in is taken. The other fails with
/// `ANGZARR_REASON_POSITION_MOVED`, and nothing of its call is saved.
///
/// After an error, ask for the feed again: a call that was given up may have been saved,
/// and only the coordinator knows where the feed stands.
pub struct Feed<C, P> {
    client: IngestClient,
    stands: Stands<P>,
    of: PhantomData<fn() -> C>,
}

/// Where a feed stands.
struct Stands<P> {
    name: String,
    position: Option<P>,
    /// `position`, as its coordinator has it.
    held: Option<FeedCursor>,
}

impl<C: IngesterClient, P: FeedPosition> Feed<C, P> {
    /// Where it stands: the place after the last fact that was handed in, or `None`
    /// where nothing of it ever was.
    pub fn position(&self) -> Option<P> {
        self.stands.position.clone()
    }

    /// Hands in one fact, after which the feed stands at `place`. Both are saved, or
    /// neither.
    pub fn at(&mut self, place: P) -> C::At<'_> {
        HandIn {
            client: self.client.clone(),
            stream: Cover::default(),
            place: Some(Box::new(self.stands.on(place))),
        }
        .into()
    }

    /// The feed stands at `place`: what lies before it held nothing of interest.
    pub async fn skip_to(&mut self, place: P) -> Result<(), KernelError> {
        let place = Box::new(self.stands.on(place));
        let [] = self.client.save([], Some(place)).await?;
        Ok(())
    }
}

/// A place that a feed moves on to once it is saved.
trait Place: MaybeSend + MaybeSync {
    /// The call that saves `facts` with it.
    fn with(&self, facts: Vec<ReferenceBook>) -> IngestRequest;

    /// It is saved: the feed stands there.
    fn saved(self: Box<Self>);
}

/// `place`, of the feed that `stands` before it.
struct Onward<'f, P> {
    stands: &'f mut Stands<P>,
    place: P,
}

impl<P: FeedPosition> Stands<P> {
    fn on(&mut self, place: P) -> Onward<'_, P> {
        Onward {
            stands: self,
            place,
        }
    }
}

impl<P: FeedPosition> Onward<'_, P> {
    fn cursor(&self) -> FeedCursor {
        FeedCursor {
            cursor: self.place.write().into(),
        }
    }
}

impl<P: FeedPosition> Place for Onward<'_, P> {
    fn with(&self, facts: Vec<ReferenceBook>) -> IngestRequest {
        IngestRequest {
            feed: self.stands.name.clone(),
            facts,
            held: self.stands.held.clone(),
            through: Some(self.cursor()),
        }
    }

    fn saved(self: Box<Self>) {
        self.stands.held = Some(self.cursor());
        self.stands.position = Some(self.place);
    }
}

impl IngestClient {
    /// `facts` handed in, with `place` where they are of a feed: all of it is saved, or
    /// nothing. Whether each was taken in, or was known.
    async fn save<const N: usize>(
        &self,
        facts: [ReferenceBook; N],
        place: Option<Box<dyn Place + '_>>,
    ) -> Result<[DeliveryOutcome; N], KernelError> {
        let facts = facts.to_vec();
        let request = match &place {
            Some(place) => place.with(facts),
            None => IngestRequest {
                facts,
                ..IngestRequest::default()
            },
        };
        let taken = self.calls.ingest(&request, Deadline::within(self.limit));
        let outcomes = told(&taken.await.map_err(KernelError::Router)?)?;
        if let Some(place) = place {
            place.saved();
        }
        Ok(outcomes)
    }
}

/// What `answer` says of each of the `N` facts that were handed in. One that says it of
/// fewer or of more, or says neither of the two of one, confirms nothing.
fn told<const N: usize>(answer: &IngestResponse) -> Result<[DeliveryOutcome; N], KernelError> {
    let said = answer
        .outcomes()
        .filter(|one| *one != DeliveryOutcome::Unspecified);
    let outcomes: Vec<DeliveryOutcome> = said.collect();
    let told = <[DeliveryOutcome; N]>::try_from(outcomes);
    told.map_err(|outcomes| {
        let untold = OutcomesUntold {
            facts: N,
            outcomes: outcomes.len(),
        };
        KernelError::Router(CodedError::from_diagnostic(
            Code::Internal,
            &untold.to_wire(),
        ))
    })
}

/// One fact on its way to an ingester's coordinator: to which stream, and, of a feed,
/// the place that is saved with it.
#[must_use = "a fact is not handed in until it is sent"]
pub struct HandIn<'f> {
    client: IngestClient,
    stream: Cover,
    place: Option<Box<dyn Place + 'f>>,
}

impl HandIn<'_> {
    /// This, to the stream at `root`.
    pub fn to<R: AggregateRoot>(self, root: R) -> Self {
        let stream = root.stream();
        HandIn { stream, ..self }
    }

    /// This, to the stream that `message` names; an empty field names none,
    /// `ANGZARR_REASON_ROOT_FIELD_EMPTY`.
    pub fn naming<M: Rooted>(self, message: &M) -> Result<Self, KernelError> {
        let stream = stream_named_by(message)?;
        Ok(HandIn { stream, ..self })
    }

    /// The fact `message`, known by `id`, or without one by the parts of it that its
    /// type marks. Refused here, while the source still has the record, if the id is
    /// empty, or there is none and those parts are all empty.
    ///
    /// APPLIED, it is saved; DUPLICATE, the ingester has taken in one with
    /// this id before, whatever its type and whichever stream it names now, and only the
    /// place is saved.
    pub async fn fact<M: DomainMessage>(
        self,
        message: M,
        id: impl Into<FactName>,
    ) -> Result<DeliveryOutcome, KernelError> {
        let id = id.into();
        let is_named = id.is_given();
        let book = fact_book(&self.stream, message, id)?;
        let marked = book.page.as_ref().and_then(|page| page.fact_id.as_ref());
        if !is_named && marked.is_none() {
            return Err(unsent(&Malformed::EmptyExternalId.to_wire()));
        }
        let [outcome] = self.client.save([book], self.place).await?;
        Ok(outcome)
    }
}

/// A generated `<Ingester>Client`, and one fact that its `sends` lists.
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not list `{FactT}` in its `sends`",
    label = "not declared in its `sends`",
    note = "add `{FactT}` to its `sends` in its .proto"
)]
pub trait HandsIn<FactT> {
    /// What it is known by: its sender's name for it, a `String`, or a
    /// [`FactName`] where its type marks the parts of its id.
    type Id: Into<FactName>;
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

/// The coordinator did not say of each fact whether it took it in.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct OutcomesUntold {
    pub(crate) facts: usize,
    pub(crate) outcomes: usize,
}

impl std::fmt::Display for OutcomesUntold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for OutcomesUntold {
    fn code(&self) -> &str {
        code!("ingest-outcomes-untold")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![
            ("facts", self.facts.into()),
            ("outcomes", self.outcomes.into()),
        ]
    }
}

#[cfg(test)]
#[path = "ingest.test.rs"]
mod tests;
