use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_proto::ids::external_fact_id;
use angzarr_proto::v1::fact_page::Provenance;
use angzarr_proto::v1::{
    reason_args, AngzarrReason, Cover, DeliveryOutcome, FactPage, ReferenceBook, Uuid,
};
use angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::{
    FeedCursor, IngestRequest, IngestResponse, IngestService, PositionRequest, PositionResponse,
};

use crate::ingest::FeedPosition;
use crate::markup::{decode_message, DomainMessage};

/// An ingester's coordinator for its author's own tests, which its generated client is
/// made over: it takes in what is handed in, and keeps where each feed stands, in memory.
/// Nothing is sent on. It knows a fact by its type and its id: one that it has taken in
/// already is answered DUPLICATE, whichever stream it names, and not taken in again.
///
/// ```
/// use angzarr_embedded::testing::Intake;
///
/// let intake = Intake::new().standing_at("account-1", 41_u64);
/// // A program given `BankFeedClient::new(intake.clone())` reads on after 41, and then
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
    /// The type and the id of each of `facts`.
    known: BTreeSet<(String, Vec<u8>)>,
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

    /// The facts that it took in, in order.
    ///
    /// # Panics
    ///
    /// On one of another type than `C`.
    pub fn facts<C: DomainMessage + Clone>(&self) -> Vec<TakenIn<C>> {
        let fact = |book: &ReferenceBook| {
            TakenIn::read(book).unwrap_or_else(|| panic!("a fact of another type: {book:?}"))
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

/// One fact that an [`Intake`] took in.
#[derive(Clone, PartialEq, Debug)]
pub struct TakenIn<C> {
    /// Its record's own id; none where the fact is known by the parts of it that its type
    /// marks.
    pub id: Option<String>,
    /// The stream that it is for: an aggregate's root names it (`root.stream()`).
    pub stream: Cover,
    pub fact: C,
}

impl<C: DomainMessage + Clone> TakenIn<C> {
    fn read(book: &ReferenceBook) -> Option<TakenIn<C>> {
        let page = book.page.as_ref()?;
        let fact = decode_message::<C>(page.payload.as_ref()?).ok()??;
        let id = match &page.provenance {
            Some(Provenance::External(origin)) => origin.external_id.clone(),
            _ => String::new(),
        };
        Some(TakenIn {
            id: Some(id).filter(|id| !id.is_empty()),
            stream: book.cover.clone()?,
            fact: Arc::unwrap_or_clone(fact),
        })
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

    /// Takes in what `request` holds that it does not know yet, with the place of its
    /// feed, or nothing.
    fn take(&mut self, request: &IngestRequest) -> Result<IngestResponse, CodedError> {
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
        let outcomes = request.facts.iter().map(|fact| self.take_one(fact).into());
        let outcomes = outcomes.collect();
        if let Some(through) = &request.through {
            let feed = request.feed.clone();
            self.positions.insert(feed, through.clone());
        }
        Ok(IngestResponse { outcomes })
    }

    fn take_one(&mut self, fact: &ReferenceBook) -> DeliveryOutcome {
        let known = fact.page.as_ref().and_then(known_by);
        if known.is_some_and(|known| !self.known.insert(known)) {
            return DeliveryOutcome::Duplicate;
        }
        self.facts.push(fact.clone());
        DeliveryOutcome::Applied
    }
}

/// The type and the id that the fact of `page` is known by.
fn known_by(page: &FactPage) -> Option<(String, Vec<u8>)> {
    let said = match &page.provenance {
        Some(Provenance::External(origin)) => Some(external_fact_id(&origin.external_id)),
        _ => None,
    };
    let id: Uuid = page.fact_id.clone().or(said)?;
    Some((page.payload.as_ref()?.type_url.clone(), id.value.to_vec()))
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
        Box::pin(async move { self.taken().take(request) })
    }
}
