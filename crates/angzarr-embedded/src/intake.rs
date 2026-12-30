use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_proto::v1::{reason_args, AngzarrReason, DeliveryOutcome, ReferenceBook};
use angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::{
    FeedCursor, IngestRequest, IngestResponse, IngestService, PositionRequest, PositionResponse,
};

use crate::ingest::{Fact, FeedPosition, Feeds, IngestClient};
use crate::markup::DomainMessage;

/// An ingester's coordinator for its author's own tests: it takes in what the ingester
/// hands in, and keeps where each feed stands, in memory. Nothing is sent on.
///
/// ```
/// use angzarr_embedded::testing::Intake;
///
/// let intake = Intake::new().standing_at("account-1", 41_u64);
/// // `ingester.drain(intake.feeds()).await?` reads on after 41, and then
/// // `intake.facts()` is what it handed in.
/// assert_eq!(intake.position("account-1"), Some(41_u64));
/// ```
///
/// A clone of it is the same coordinator.
#[derive(Clone, Default)]
pub struct Intake(Arc<Mutex<Taken>>);

/// What an [`Intake`] took in.
#[derive(Default)]
struct Taken {
    positions: BTreeMap<String, FeedCursor>,
    facts: Vec<ReferenceBook>,
    away: bool,
}

impl Intake {
    /// One that nothing was handed in to yet.
    pub fn new() -> Intake {
        Intake::default()
    }

    /// The same, `feed` standing at `position`. Said while an ingester reads, another
    /// copy of it was first: what it hands in next fails with
    /// `ANGZARR_REASON_POSITION_MOVED`.
    pub fn standing_at(self, feed: &str, position: impl FeedPosition) -> Intake {
        let cursor = FeedCursor {
            cursor: position.write().into(),
        };
        self.taken().positions.insert(feed.to_string(), cursor);
        self
    }

    /// Whether it is away from now on: a coordinator that cannot be reached, or whose
    /// store takes nothing more. Each call then fails UNAVAILABLE, and nothing is taken
    /// in.
    pub fn away(&self, away: bool) {
        self.taken().away = away;
    }

    /// What an ingester's `drain` is given.
    pub fn feeds<M>(&self) -> Feeds<M> {
        Feeds::from(IngestClient::new(self.clone()))
    }

    /// The facts that it took in, in order.
    ///
    /// # Panics
    ///
    /// On one of another type than `C`.
    pub fn facts<C: DomainMessage>(&self) -> Vec<Fact<C>> {
        let fact = |book: &ReferenceBook| {
            Fact::read(book).unwrap_or_else(|| panic!("a fact of another type: {book:?}"))
        };
        self.taken().facts.iter().map(fact).collect()
    }

    /// Where `feed` stands; none where nothing of it was taken in.
    ///
    /// # Panics
    ///
    /// On a place that is no `P`.
    pub fn position<P: FeedPosition + Debug>(&self, feed: &str) -> Option<P> {
        let taken = self.taken();
        let kept = taken.positions.get(feed)?;
        let read = P::read(&kept.cursor);
        Some(read.unwrap_or_else(|| panic!("another kind of place: {kept:?}")))
    }

    fn taken(&self) -> MutexGuard<'_, Taken> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Taken {
    fn is_there(&self) -> Result<(), CodedError> {
        match self.away {
            true => Err(crate::spec_coded(
                AngzarrReason::StoreUnavailable,
                [(reason_args::CAUSE.to_string(), "intake-away".to_string())],
            )),
            false => Ok(()),
        }
    }

    /// Takes in what `request` holds, with the place of its feed, or nothing.
    fn take(&mut self, request: &IngestRequest) -> Result<(), CodedError> {
        self.is_there()?;
        let stands = self.positions.get(&request.feed);
        if stands != request.held.as_ref() {
            let place = |cursor: Option<&FeedCursor>| {
                cursor.map_or(String::new(), |c| String::from_utf8_lossy(&c.cursor).into())
            };
            let args = [
                (reason_args::COMPONENT, "intake".to_string()),
                (reason_args::STREAM, request.feed.clone()),
                (reason_args::EXPECTED, place(request.held.as_ref())),
                (reason_args::ACTUAL, place(stands)),
            ];
            let args = args.map(|(name, value)| (name.to_string(), value));
            return Err(crate::spec_coded(AngzarrReason::PositionMoved, args));
        }
        self.facts.extend(request.facts.iter().cloned());
        if let Some(through) = &request.through {
            let feed = request.feed.clone();
            self.positions.insert(feed, through.clone());
        }
        Ok(())
    }
}

impl IngestService for Intake {
    fn position<'a>(
        &'a self,
        request: &'a PositionRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<PositionResponse, CodedError>> {
        Box::pin(async move {
            let taken = self.taken();
            taken.is_there()?;
            Ok(PositionResponse {
                position: taken.positions.get(&request.feed).cloned(),
            })
        })
    }

    fn ingest<'a>(
        &'a self,
        request: &'a IngestRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<IngestResponse, CodedError>> {
        // It forgets nothing and knows nothing: each fact is new to it.
        let taken = |()| IngestResponse {
            outcomes: vec![DeliveryOutcome::Applied.into(); request.facts.len()],
        };
        Box::pin(async move { self.taken().take(request).map(taken) })
    }
}
