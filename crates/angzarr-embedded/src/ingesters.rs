//! What an ingester's program hands in, taken in (angzarr-project's `ingesters.md` §2 to §4):
//! [`Kernel::ingester`] answers its program's [`IngestService`].
//!
//! Each call is one write in the ingester's store: its facts, the place in their feed and
//! the ids that they are known by. Once it is answered, the source may forget the record. The
//! ingester's sending ([`EventHandlers`](crate::EventHandlers)) is told of the facts, and
//! nobody waits for it.
//!
//! What cannot be sent is refused here, with nothing saved, while the source still has the
//! record: a type that the ingester does not declare, and what no aggregate would take from
//! anybody ([`check`]).

use std::sync::Arc;

use angzarr_coordinator_base::Refusal as _;
use angzarr_ports::buffer::{fact_page, feed_line, target_line, Buffer, Ids};
use angzarr_ports::buffer::{Line, Place, TakeIn, TakenIn};
use angzarr_ports::{Store, StoreError, StreamRef, Timestamp, Touched};
use angzarr_proto::ids::UuidError;
use angzarr_proto::v1::{fact_page::Provenance, reason_args as args, EventMeta, EventPage};
use angzarr_proto::v1::{AngzarrReason, Cover, DeliveryOutcome, ReferenceBook};
use angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::{
    FeedCursor, IngestRequest, IngestResponse, IngestService, PositionRequest, PositionResponse,
};
use angzarr_router::error::Code;

use super::check::{check, Input, Malformed};
use super::error::{on_write, KernelError};
use super::event_handler::coded;
use super::handle::Kernel;
use super::misconfigured::Misconfigured;
use super::payload::type_name;
use super::route::{spec_coded, verdict};
use super::wire::WireError;
use super::{DiagnosticToWire as _, WireTime};

/// The calls of one ingester's program, answered by its coordinator in this process. A clone
/// is the same coordinator.
#[derive(Clone)]
pub struct IngesterCalls(Arc<dyn IngestService>);

impl IngesterCalls {
    /// `calls` as an ingester's coordinator: a host's, which hands them on to
    /// [`Kernel::ingester`]'s.
    pub fn new(calls: impl IngestService + 'static) -> IngesterCalls {
        IngesterCalls(Arc::new(calls))
    }
}

impl IngestService for IngesterCalls {
    fn position<'a>(
        &'a self,
        request: &'a PositionRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<PositionResponse, CodedError>> {
        self.0.position(request, deadline)
    }

    fn ingest<'a>(
        &'a self,
        request: &'a IngestRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<IngestResponse, CodedError>> {
        self.0.ingest(request, deadline)
    }
}

impl Kernel {
    /// What the program of the ingester registered as `name` hands its facts in to, taken in
    /// by `store`. They are sent on by the handlers that this kernel started over it
    /// ([`EventHandlers::start`](crate::EventHandlers::start)); what is taken in before that
    /// waits for the start.
    ///
    /// # Errors
    ///
    /// [`Misconfigured::UnknownComponent`] where no ingester is registered so.
    pub fn ingester<S>(&self, store: &Arc<S>, name: &str) -> Result<IngesterCalls, Misconfigured>
    where
        S: Store + Buffer + 'static,
    {
        let sends = self.registry().catalog().sends_of(name);
        let sends = sends.ok_or_else(|| Misconfigured::UnknownComponent {
            component: name.to_string(),
        })?;
        Ok(IngesterCalls::new(TakesIn {
            kernel: self.clone(),
            store: Arc::clone(store),
            name: name.to_string(),
            sends,
        }))
    }
}

/// One ingester, taking in.
struct TakesIn<S> {
    kernel: Kernel,
    store: Arc<S>,
    name: String,
    sends: Vec<String>,
}

/// The facts of one line of a call, and which of the call's they are.
struct Lined {
    cover: Cover,
    facts: Vec<EventPage>,
    nth: Vec<usize>,
}

impl<S: Store + Buffer + 'static> TakesIn<S> {
    /// `book`, the fact as it is to be sent: its aggregate the one here that takes its type,
    /// unless the one that it names does, and the ingester its origin.
    ///
    /// # Errors
    ///
    /// The ingester does not declare it, or no aggregate would take it.
    fn checked(&self, mut book: ReferenceBook) -> Result<ReferenceBook, CodedError> {
        let catalog = self.kernel.registry().catalog();
        let payload = book.page.as_ref().and_then(|page| page.payload.as_ref());
        let fact_type = payload.map_or("", |payload| type_name(&payload.type_url));
        let declared = angzarr_coordinator_base::rules::output(&self.name, &self.sends, fact_type);
        declared.map_err(verdict)?;
        if let Some(cover) = &mut book.cover {
            if cover.aggregate.is_empty() || !catalog.takes_fact(&cover.aggregate, fact_type) {
                if let Some(taker) = catalog.taker(fact_type) {
                    cover.aggregate = taker;
                }
            }
        }
        match book.page.as_mut().and_then(|page| page.provenance.as_mut()) {
            Some(Provenance::External(origin)) => origin.description.clone_from(&self.name),
            _ => return Err(malformed(Malformed::NoProvenance)),
        }
        let checked = check(book, catalog).map_err(malformed)?;
        match checked.identify().to_input() {
            Input::Fact(book) => Ok(book),
            Input::Command(_) => Err(malformed(Malformed::NoPage)),
        }
    }

    /// `fact`, of `feed`, as the buffer keeps it from `now` on.
    fn page(&self, feed: &str, fact: ReferenceBook, now: Timestamp) -> EventPage {
        let correlation_id = (fact.page.as_ref()).and_then(|page| page.correlation_id.clone());
        let meta = EventMeta {
            correlation_id,
            recorded_at: Some(WireTime::of(now)),
            ..EventMeta::default()
        };
        fact_page(feed, fact, meta)
    }

    /// The lines that `request`'s facts are for, each one's facts in their order: the feed's
    /// own, though none is for it, or one for each target stream.
    fn lines(&self, request: &IngestRequest, now: Timestamp) -> Result<Vec<Lined>, CodedError> {
        let mut lines: Vec<Lined> = Vec::new();
        if !request.feed.is_empty() {
            lines.push(Lined::new(self.feed(&request.feed)?));
        }
        for (nth, book) in request.facts.iter().enumerate() {
            let fact = self.checked(book.clone())?;
            let cover = match &request.feed[..] {
                "" => self.unplaced(&fact)?,
                _ => lines[0].cover.clone(),
            };
            let page = self.page(&request.feed, fact, now);
            let at = lines.iter().position(|line| line.cover == cover);
            let at = at.unwrap_or_else(|| {
                lines.push(Lined::new(cover));
                lines.len() - 1
            });
            lines[at].facts.push(page);
            lines[at].nth.push(nth);
        }
        Ok(lines)
    }

    /// The line of the feed `feed`.
    fn feed(&self, feed: &str) -> Result<Cover, CodedError> {
        feed_line(&self.name, feed).map_err(no_line)
    }

    /// The line of `fact`, which is of no feed.
    fn unplaced(&self, fact: &ReferenceBook) -> Result<Cover, CodedError> {
        let target = fact.cover.clone().unwrap_or_default();
        let stream = StreamRef::try_from(&target).map_err(|error| error.coded())?;
        target_line(&self.name, stream).map_err(no_line)
    }

    /// `request` taken in, or nothing of it.
    async fn takes(&self, request: &IngestRequest) -> Result<IngestResponse, CodedError> {
        if request.feed.is_empty() && request.facts.is_empty() {
            return Ok(IngestResponse::default());
        }
        let now = self.kernel.time().now();
        let lines = self.lines(request, now)?;
        let refs = lines.iter().map(Lined::line);
        let refs: Vec<Line<'_>> = refs
            .collect::<Result<_, StoreError>>()
            .map_err(|e| e.coded())?;
        let taking = match (&request.feed[..], &refs[..]) {
            ("", lines) => TakeIn::Unplaced(lines),
            (_, [line, ..]) => {
                let Some(through) = &request.through else {
                    return Err(missing("IngestRequest", "through"));
                };
                let place = Place {
                    held: request.held.as_ref().map(|held| &held.cursor[..]),
                    through: &through.cursor,
                };
                TakeIn::Feed(*line, place)
            }
            (_, []) => return Ok(IngestResponse::default()),
        };
        let kept = self.kernel.settings().ingested_ids_kept();
        let ids = Ids {
            at: now,
            forget_before: kept.and_then(|kept| now.checked_sub(kept).ok()),
        };
        match self.store.take_in(taking, ids).await {
            Ok(TakenIn::Saved { touched, outcomes }) => {
                touched.into_iter().for_each(|line| self.told(line));
                Ok(answer(&lines, &outcomes, request.facts.len()))
            }
            Ok(TakenIn::Moved { stands }) => Err(self.moved(request, stands)),
            Err(error) => Err(self.untaken(&lines, error)),
        }
    }

    /// The ingester's sending told of what a line has got.
    fn told(&self, line: Touched) {
        if let Some(runs) = self.kernel.memory().on_tasks(&self.name) {
            runs.told(line);
        }
    }

    /// Why nothing was taken in for `lines`, as far as anybody can say. Where it was all the
    /// same, the sending's next look finds it ([`Handler::is_looked_after`]).
    ///
    /// [`Handler::is_looked_after`]: angzarr_bus::event_hub::Handler::is_looked_after
    fn untaken(&self, lines: &[Lined], error: StoreError) -> CodedError {
        let none = Cover::default();
        let of = lines.first().map_or(&none, |line| &line.cover);
        coded(&on_write(&self.name, of, error))
    }

    /// Another copy was first at `request`'s feed, which `stands` there.
    fn moved(&self, request: &IngestRequest, stands: Option<Vec<u8>>) -> CodedError {
        let text = |place: Option<&[u8]>| {
            place.map_or(String::new(), |place| String::from_utf8_lossy(place).into())
        };
        let held = request.held.as_ref().map(|held| &held.cursor[..]);
        let named = [
            (args::COMPONENT, self.name.clone()),
            (args::STREAM, request.feed.clone()),
            (args::EXPECTED, text(held)),
            (args::ACTUAL, text(stands.as_deref())),
        ];
        let named = named.map(|(name, value)| (name.to_string(), value));
        spec_coded(AngzarrReason::PositionMoved, named)
    }
}

impl Lined {
    fn new(cover: Cover) -> Lined {
        Lined {
            cover,
            facts: Vec::new(),
            nth: Vec::new(),
        }
    }

    fn line(&self) -> Result<Line<'_>, StoreError> {
        Ok(Line {
            stream: StreamRef::try_from(&self.cover)?,
            facts: &self.facts,
        })
    }
}

/// What the call is answered for its `count` facts, `outcomes` being theirs line by line.
fn answer(lines: &[Lined], outcomes: &[DeliveryOutcome], count: usize) -> IngestResponse {
    let mut answered = vec![DeliveryOutcome::Applied.into(); count];
    let nth = lines.iter().flat_map(|line| &line.nth);
    for (nth, outcome) in nth.zip(outcomes) {
        answered[*nth] = (*outcome).into();
    }
    IngestResponse { outcomes: answered }
}

/// The call is refused for `malformed`, one of its facts.
fn malformed(malformed: Malformed) -> CodedError {
    coded(&KernelError::Malformed(malformed))
}

/// No line can be named so: the ingester's name has the separator in it.
fn no_line(error: UuidError) -> CodedError {
    malformed(Malformed::BadCause(error))
}

/// `message` lacks `field`.
fn missing(message: &'static str, field: &'static str) -> CodedError {
    let missing = WireError::Missing { message, field };
    CodedError::from_diagnostic(Code::InvalidArgument, &missing.to_wire())
}

impl<S: Store + Buffer + 'static> IngestService for TakesIn<S> {
    // @spec INGEST-FEED-001
    fn position<'a>(
        &'a self,
        request: &'a PositionRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<PositionResponse, CodedError>> {
        Box::pin(async move {
            if request.feed.is_empty() {
                return Err(missing("PositionRequest", "feed"));
            }
            let line = self.feed(&request.feed)?;
            let line = StreamRef::try_from(&line).map_err(|error| error.coded())?;
            let place = self.store.feed_place(line).await;
            let place = place.map_err(|error| error.coded())?;
            Ok(PositionResponse {
                position: place.map(|cursor| FeedCursor {
                    cursor: cursor.into(),
                }),
            })
        })
    }

    // @spec INGEST-TAKE-001
    fn ingest<'a>(
        &'a self,
        request: &'a IngestRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<IngestResponse, CodedError>> {
        Box::pin(self.takes(request))
    }
}
