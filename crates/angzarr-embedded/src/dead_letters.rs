//! What an operator asks of the [dead letters] (dead-letters.md, sections 6 and
//! 7), over the messages of `DeadLetterQueueService`.
//!
//! [`list_dead_letters`] answers them by pages, as the store has them.
//!
//! [`Kernel::put_back`] has the handler of each dead letter it is asked for given
//! that event, through the running handler
//! ([`EventHandlers`](crate::EventHandlers)). Once it is handled, what the stream
//! recorded since follows, in order and to the stream's end (C-1159), as the bus's
//! ordinary work: no part of the call, which answers before it, and cut off by a stop
//! like any other. One of those that fails is a dead letter of its own. The call
//! answers a [`PutBack`], which tells of
//! each dead letter as its event ends ([`PutBack::next`]): handled, failed again and
//! why, or suspended. What became of it is read from the store: the handler's
//! position is past the event, or the dead letter is still there. One whose event
//! was deleted meanwhile is told as failed again, for a dead letter that is not
//! found. So is one that somebody threw out meanwhile. An ingester's fact that is gone
//! without this try having handled it may have been recorded by another copy, or lost, and
//! nothing says which: that is told as failed again too. It writes nothing of its own: the
//! handler's own step moves the
//! position, and takes the dead letter off with it.
//!
//! One whose handler went on past its event ([`Letter::behind`]) has that event given
//! alone: nothing waits behind it, and what followed is not given again. It is off the
//! queue once its event is handled.
//!
//! The dead letters are those kept as the call begins, in the order they were first
//! kept: one that a stream has only since is not put back. A caller that
//! leaves, dropping the [`PutBack`], has no further dead letter put back; the event in
//! hand is finished, and what waits behind it follows. It is an operator's act: one line of the log says what it came
//! to ([`crate::log::ACTS`]).
//!
//! [`Kernel::discard_dead_letter`] throws one out, whatever it says and holds up:
//! nothing else changes and nothing is handed on, so a stream that waited at its event
//! waits there still, and the next turn there starts with that event. Not so an ingester's,
//! which is the only copy of its fact. While its feed waits at it, it stays, unless the caller
//! says `lose_only_copy`. Of a source without a feed nobody need say so. Where it goes, the
//! ingester goes on past it, and what waits behind it is sent; the feed's place stays as it is.
//! One line of the log warns of each fact lost so ([`crate::log::FACT`]).
//! With the dead letter the ingester forgets the fact's id, and at no other end of it. A
//! running ingester does so in the stream's turn: a fact that is on its way to its aggregate
//! once more is waited for, and one that is recorded then is not thrown out. Another
//! copy's try is not seen. It takes two writes. Cut off between them it is an error, and the
//! ingester is past the fact; what waits behind that is sent once the dead letter is thrown out
//! again or put back, or at the look for what waits.
//!
//! [`Kernel::put_back_by_age`] is a host's timer doing the same with one dead letter,
//! and no operator's act.
//!
//! [dead letters]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#dead-letter-queue

use std::collections::VecDeque;
use std::num::NonZeroU32;
use std::ops::Deref;

use angzarr_bus::event_hub::{StreamKey, Turned};
use angzarr_coordinator_base::Refusal;
use angzarr_proto::v1::{
    dead_letter_failure::Why, reason_args as args, AngzarrReason, ComponentKind, Cover,
    DeadLetterFailure, DiagnosticList, ReferenceBook, RejectedFact,
};
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_proto_transport_distributed::v1::replayed_dead_letter::Outcome;
use angzarr_proto_transport_distributed::v1::{
    DiscardDeadLetterRequest, Handled, ListDeadLettersRequest, ListDeadLettersResponse,
    ReplayedDeadLetter, Suspended,
};

use crate::error::cover_text;
use crate::event_handler::Answered;
use crate::event_handlers::Runs;
use crate::handle::catch_up::{ended, stopped};
use crate::log;
use crate::payload::type_name;
use crate::route::spec_coded;
use crate::trace_steps;
use crate::{
    CodedError, DeadLetterStore, EventStore, Kernel, Letter, LetterId, Store, StoreError,
    StreamRef, WireTime,
};
use angzarr_ports::buffer::fact_of;
use angzarr_ports::trace::Untraced;
use angzarr_ports::{FailedEvent, Mark, Pending, Touched, Write};
use tracing::Instrument as _;

/// How many dead letters a page holds unless fewer are asked for, and at most: each
/// holds its event whole.
const PAGE: usize = 100;

/// Why a store's call failed, as any call answers it.
fn unavailable(error: StoreError) -> CodedError {
    error.coded()
}

/// The request's `field` is missing or malformed.
fn invalid(field: &str) -> CodedError {
    let field = (args::FIELD.to_string(), field.to_string());
    spec_coded(AngzarrReason::DeadLetterQueryInvalid, [field])
}

/// The stream that the request names, of no edition
/// ([`Cover::unknown_edition`]).
fn named(stream: &Cover) -> Result<StreamRef<'_>, CodedError> {
    if stream.aggregate.is_empty() {
        return Err(invalid("stream"));
    }
    if stream.unknown_edition().is_some() {
        return Err(invalid("stream.edition"));
    }
    StreamRef::try_from(stream).map_err(|_| invalid("stream"))
}

/// The page of `store`'s dead letters that `request` asks for, by id: of one
/// handler, of one stream, of both, or all.
///
/// # Errors
///
/// `ANGZARR_REASON_DEAD_LETTER_QUERY_INVALID` for a stream, a page size or a
/// page token that cannot be, else the store's.
pub async fn list_dead_letters(
    store: &impl DeadLetterStore,
    request: &ListDeadLettersRequest,
) -> Result<ListDeadLettersResponse, CodedError> {
    let handler = Some(&*request.handler).filter(|handler| !handler.is_empty());
    let stream = request.stream.as_ref().map(named).transpose()?;
    let size = usize::try_from(request.page_size).map_err(|_| invalid("page_size"))?;
    let size = match size {
        0 => PAGE,
        size => size.min(PAGE),
    };
    let after = match &*request.page_token {
        "" => None,
        token => Some(LetterId(token.parse().map_err(|_| invalid("page_token"))?)),
    };
    // One more than the page: whether there is another.
    let letters = store.letters(handler, stream, after, size + 1).await;
    let mut letters = letters.map_err(unavailable)?;
    let more = letters.len() > size;
    letters.truncate(size);
    let last = letters.last().filter(|_| more);
    Ok(ListDeadLettersResponse {
        next_page_token: last.map(|last| last.id.0.to_string()).unwrap_or_default(),
        dead_letters: letters.into_iter().map(Into::into).collect(),
    })
}

/// One dead letter without its event: where that is, and whose.
pub(crate) struct Named {
    /// Its handler went on past the event as it was named.
    behind: bool,
    id: LetterId,
    handler: String,
    kind: ComponentKind,
    pub(crate) stream: Cover,
    sequence: u64,
}

impl From<Letter> for Named {
    fn from(letter: Letter) -> Named {
        Named {
            id: letter.id,
            behind: letter.behind,
            sequence: letter.event.plain_sequence(),
            handler: letter.handler,
            kind: letter.handler_kind,
            stream: letter.stream,
        }
    }
}

/// The dead letters of `store` that `which` names, by id.
async fn all_named(
    store: &impl DeadLetterStore,
    which: Option<&Which>,
) -> Result<VecDeque<Named>, CodedError> {
    let (handler, stream) = match which {
        Some(Which::Id(id)) => return Ok([one_named(store, *id).await?].into()),
        Some(Which::Handler(handler)) if !handler.is_empty() => (Some(&**handler), None),
        Some(Which::Stream(stream)) => (None, Some(named(stream)?)),
        _ => return Err(invalid("which")),
    };
    every(store, handler, stream).await.map_err(unavailable)
}

/// Every dead letter of `store`, of `handler` and on `stream` where they are given, by id.
pub(crate) async fn every(
    store: &impl DeadLetterStore,
    handler: Option<&str>,
    stream: Option<StreamRef<'_>>,
) -> Result<VecDeque<Named>, StoreError> {
    // By pages, so that no more than one page's events are held.
    let mut all = VecDeque::new();
    loop {
        let after = all.back().map(|last: &Named| last.id);
        let letters = store.letters(handler, stream, after, PAGE).await?;
        if letters.is_empty() {
            return Ok(all);
        }
        all.extend(letters.into_iter().map(Named::from));
    }
}

/// No dead letter is `id`.
fn not_found(id: impl ToString) -> CodedError {
    let id = (args::ID.to_string(), id.to_string());
    spec_coded(AngzarrReason::DeadLetterNotFound, [id])
}

/// The dead letter `id`.
async fn one_named(store: &impl DeadLetterStore, id: i64) -> Result<Named, CodedError> {
    let found = match u64::try_from(id) {
        Ok(at) => kept(store, LetterId(at)).await?,
        Err(_) => None,
    };
    found.map(Named::from).ok_or_else(|| not_found(id))
}

/// The dead letter `id`, if `store` has it.
async fn kept(store: &impl DeadLetterStore, id: LetterId) -> Result<Option<Letter>, CodedError> {
    let Some(before) = id.0.checked_sub(1) else {
        return Ok(None);
    };
    let found = store.letters(None, None, Some(LetterId(before)), 1).await;
    let found = found.map_err(unavailable)?.pop();
    Ok(found.filter(|letter| letter.id == id))
}

/// What a person is told of an ingester's fact, and never what it says.
pub(crate) struct FactNamed {
    /// Empty: of a source that keeps its own place.
    pub(crate) feed: String,
    pub(crate) of_type: String,
    pub(crate) stream: String,
    pub(crate) id: String,
}

impl From<RejectedFact> for FactNamed {
    fn from(RejectedFact { feed, fact }: RejectedFact) -> FactNamed {
        let ReferenceBook { cover, page } = fact.unwrap_or_default();
        let page = page.unwrap_or_default();
        let payload = page.payload.unwrap_or_default();
        FactNamed {
            feed,
            of_type: type_name(&payload.type_url).to_string(),
            stream: cover.as_ref().map(cover_text).unwrap_or_default(),
            id: (page.fact_id.as_ref()).map_or_else(String::new, ToString::to_string),
        }
    }
}

/// The fact that `letter` has, nameless where it cannot be read.
fn fact_named(letter: &Letter) -> FactNamed {
    fact_of(&letter.event).unwrap_or_default().into()
}

/// `letter`, an ingester's whose feed waits at it, cannot go unless its fact may be lost.
fn only_copy(letter: Letter) -> CodedError {
    let fact = fact_named(&letter);
    let args = [
        (args::ID, letter.id.0.to_string()),
        (args::COMPONENT, letter.handler),
        (args::FACT_TYPE, fact.of_type),
        (args::STREAM, fact.stream),
        (args::FACT_ID, fact.id),
    ];
    let args = args.map(|(name, value)| (name.to_string(), value));
    spec_coded(AngzarrReason::DeadLetterOnlyCopy, args)
}

/// Whether `letter` holds an ingester at its fact, whose only copy it is.
fn holds_a_fact(letter: &Letter) -> bool {
    letter.handler_kind == ComponentKind::Ingester && !letter.behind
}

/// The ingester of `letter` past its fact, which its dead letter still has: false where
/// another act was first.
async fn gone_past<S>(store: &S, letter: &Letter) -> Result<bool, StoreError>
where
    S: Store,
{
    let at = letter.event.plain_sequence();
    let line = StreamRef::try_from(&letter.stream)?;
    let mark = Mark {
        stream: line,
        expected: at,
        next: at + 1,
    };
    let failure = FailedEvent {
        stream: line,
        position: at,
        behind: true,
        handler_kind: letter.handler_kind,
        event: &letter.event,
        tries: NonZeroU32::MIN,
        first: &letter.first,
        latest: &letter.latest,
        counts: None,
        passes: false,
    };
    let write = Write {
        pending: Pending::Buffer,
        failure: Some(failure),
        ..Write::marks(&letter.handler, std::slice::from_ref(&mark))
    };
    match store.write(write).await {
        Ok(_) => Ok(true),
        Err(error) if matches!(error.first(), StoreError::PositionMoved { .. }) => Ok(false),
        Err(error) => Err(error),
    }
}

/// `letter` gone from `store`, and what is known of an ingester's fact in it, which is lost,
/// and the log says so: false where another act was first.
pub(crate) async fn given_up<S>(store: &S, letter: &Letter) -> Result<bool, CodedError>
where
    S: Store + DeadLetterStore,
{
    // First past it and then gone, two writes: cut off between them, the dead letter is there
    // still, to be thrown out again or put back, and holds nothing.
    if holds_a_fact(letter) && !gone_past(store, letter).await.map_err(unavailable)? {
        // Recorded, or thrown out by another; or that one was cut off, and it is there.
        let left = kept(store, letter.id).await?;
        if left.is_none_or(|left| holds_a_fact(&left)) {
            return Ok(false);
        }
    }
    let gone = store.discard(letter.id, true).await.map_err(unavailable)?;
    if gone && letter.handler_kind == ComponentKind::Ingester {
        log::only_copy_lost(&letter.handler, &fact_named(letter));
    }
    Ok(gone)
}

/// An ingester that `runs`, past a fact whose dead letter is there still, goes on with what
/// waits on `stream`: the throw-out that had it go past was cut off, and told nobody.
fn goes_on(runs: &dyn Runs, stream: &Cover) {
    runs.told(Touched::at(stream.clone(), 0));
}

/// The first dead letter of `handler` on `stream` that `is_it`, if `store` has one.
pub(crate) async fn on(
    store: &impl DeadLetterStore,
    (handler, stream): (&str, StreamRef<'_>),
    is_it: impl Fn(&Letter) -> bool,
) -> Result<Option<Letter>, StoreError> {
    let mut after = None;
    loop {
        let letters = (store.letters(Some(handler), Some(stream), after, PAGE)).await?;
        let is_last = letters.len() < PAGE;
        after = letters.last().map(|last| last.id);
        let found = letters.into_iter().find(|letter| is_it(letter));
        if found.is_some() || is_last {
            return Ok(found);
        }
    }
}

/// What the log says a call to put back `which` was asked for.
fn asked_for(which: Option<&Which>) -> String {
    match which {
        None => "nothing".to_string(),
        Some(Which::Id(id)) => format!("dead letter {id}"),
        Some(Which::Handler(handler)) => format!("every one of {handler}"),
        Some(Which::Stream(stream)) => format!("every one on {}", cover_text(stream)),
    }
}

impl Kernel {
    /// The dead letters of `store` that `which` names, put back (see the
    /// module). Every refusal is answered here, before anything is handed.
    ///
    /// # Errors
    ///
    /// `ANGZARR_REASON_DEAD_LETTER_QUERY_INVALID` where nothing is named,
    /// `ANGZARR_REASON_DEAD_LETTER_NOT_FOUND` for an id that no dead letter has,
    /// else the store's.
    pub async fn put_back<P>(
        &self,
        store: P,
        which: Option<Which>,
    ) -> Result<PutBack<P>, CodedError>
    where
        P: Deref,
        P::Target: Store + DeadLetterStore + Sized,
    {
        let mut act = log::Act::asked(
            &**self.settings().traced_by(),
            log::PUT_BACK,
            asked_for(which.as_ref()),
        );
        match all_named(&*store, which.as_ref()).await {
            Ok(letters) => {
                act.of(letters.len());
                Ok(PutBack {
                    trying: Trying {
                        kernel: self.clone(),
                        store,
                    },
                    letters,
                    act,
                })
            }
            Err(refused) => {
                act.failed(&refused.key);
                Err(refused)
            }
        }
    }

    /// The dead letter of `store` that `request` names thrown out (see the module). An
    /// operator's act.
    ///
    /// # Errors
    ///
    /// `ANGZARR_REASON_DEAD_LETTER_NOT_FOUND` where there is none;
    /// `ANGZARR_REASON_DEAD_LETTER_ONLY_COPY` of an ingester's whose feed waits at it,
    /// unless `request` says `lose_only_copy`; else the store's.
    // @spec INGEST-STUCK-001
    pub async fn discard_dead_letter<S>(
        &self,
        store: &S,
        request: &DiscardDeadLetterRequest,
    ) -> Result<(), CodedError>
    where
        S: Store + DeadLetterStore,
    {
        let id = request.id;
        let asked = asked_for(Some(&Which::Id(id)));
        let mut act = log::Act::asked(&**self.settings().traced_by(), log::THROW_OUT, asked);
        let thrown_out = match u64::try_from(id) {
            Ok(at) => self.thrown_out(store, LetterId(at), request).await,
            Err(_) => Ok(false),
        };
        let refused = match thrown_out {
            Ok(true) => {
                act.one("gone");
                return Ok(());
            }
            Ok(false) => not_found(id),
            Err(refused) => refused,
        };
        act.failed(&refused.key);
        Err(refused)
    }

    /// The dead letter `id` of `store` gone, if that has it, as `request` asks.
    async fn thrown_out<S>(
        &self,
        store: &S,
        id: LetterId,
        request: &DiscardDeadLetterRequest,
    ) -> Result<bool, CodedError>
    where
        S: Store + DeadLetterStore,
    {
        let Some(letter) = kept(store, id).await? else {
            return Ok(false);
        };
        let feed_waits = || fact_of(&letter.event).is_none_or(|fact| !fact.feed.is_empty());
        if holds_a_fact(&letter) && !request.lose_only_copy && feed_waits() {
            return Err(only_copy(letter));
        }
        let runs = match letter.handler_kind {
            ComponentKind::Ingester => self.memory().on_tasks(&letter.handler),
            _ => None,
        };
        let Some(runs) = runs else {
            return given_up(store, &letter).await;
        };
        if letter.behind {
            goes_on(&*runs, &letter.stream);
        }
        let stream = StreamKey::try_from(&letter.stream).map_err(unavailable)?;
        let sequence = letter.event.plain_sequence();
        let asks = self.memory().gives_up(letter);
        // The handler does it in the stream's turn, so no try of the fact is under way.
        loop {
            let Some(asked) = runs.put_back(&stream, sequence) else {
                return given_up(store, asks.letter()).await;
            };
            let called = asked.await;
            if let Some(done) = asks.done() {
                return done;
            }
            // Its turn was past the fact, or it was answered by the one before.
            let turned = ended(called?.turned)?;
            if kept(store, id).await?.is_none() {
                return Ok(false);
            }
            if matches!(turned, Turned::Unread) {
                return given_up(store, asks.letter()).await;
            }
        }
    }

    /// The dead letter `id` of `store` put back because it is old enough, and what
    /// became of it: for a host's timer, where [`Kernel::put_back`] is an operator's
    /// act. The log says so in one line ([`crate::log::BUS`]), and nothing of one
    /// that was not handed out: its handler is suspended or runs no more, or what it
    /// needs is away.
    ///
    /// # Errors
    ///
    /// `ANGZARR_REASON_DEAD_LETTER_NOT_FOUND` where it is there no more, else as of
    /// [`PutBack::next`].
    pub async fn put_back_by_age<S>(&self, store: &S, id: LetterId) -> Result<Outcome, CodedError>
    where
        S: Store + DeadLetterStore,
    {
        let id = i64::try_from(id.0).unwrap_or(i64::MAX);
        let letter = one_named(store, id).await?;
        let trying = Trying {
            kernel: self.clone(),
            store,
        };
        // Nobody asked: a trace begins here.
        let traces = &**self.settings().traced_by();
        let of = (&*letter.handler, &letter.stream);
        let step = trace_steps::apart(traces, log::PUT_BACK, of, None);
        let outcome = trying.tried(&letter).instrument(step).await?;
        if let Some(outcome) = handed_out(&outcome) {
            log::put_back_by_age(&letter.handler, &letter.stream, letter.sequence, outcome);
        }
        Ok(outcome)
    }
}

/// How the log names what became of an event that was handed out; none, it was not.
fn handed_out(outcome: &Outcome) -> Option<&'static str> {
    match outcome {
        Outcome::Handled(_) => Some("handled"),
        Outcome::Suspended(_) => None,
        Outcome::FailedAgain(failure) => {
            let nobody = [
                AngzarrReason::DeadLetterReceiverUnknown,
                AngzarrReason::DeadLetterNotFound,
            ];
            let reasons = match &failure.why {
                Some(Why::Reasons(reasons)) => &reasons.items[..],
                _ => &[],
            };
            let is_nobodys = |one: &str| nobody.iter().any(|none| none.as_str_name() == one);
            let handed = !reasons.iter().any(|reason| is_nobodys(&reason.code));
            handed.then_some("failed_again")
        }
    }
}

/// A call to put back `which`, refused before a kernel was asked, `cause` the
/// store's that could not be opened: logged as every act is.
pub fn put_back_unopened(which: Option<&Which>, cause: StoreError) -> CodedError {
    let refused = unavailable(cause);
    log::Act::asked(&Untraced, log::PUT_BACK, asked_for(which)).failed(&refused.key);
    refused
}

/// [`put_back_unopened`], of a call to throw out dead letter `id`.
pub fn discard_unopened(id: i64, cause: StoreError) -> CodedError {
    let refused = unavailable(cause);
    let asked = asked_for(Some(&Which::Id(id)));
    log::Act::asked(&Untraced, log::THROW_OUT, asked).failed(&refused.key);
    refused
}

/// Dead letters being put back ([`Kernel::put_back`]), one by one. No task runs
/// it: a dead letter is put back while [`PutBack::next`] is polled. Dropped, no
/// further dead letter is; the event in hand is finished, and its stream goes on.
#[must_use = "a dead letter is put back only while `next` is polled"]
pub struct PutBack<P> {
    trying: Trying<P>,
    /// What is left, the first the one in hand.
    letters: VecDeque<Named>,
    act: log::Act,
}

impl<P> PutBack<P>
where
    P: Deref,
    P::Target: Store + DeadLetterStore + Sized,
{
    /// What became of the next dead letter, once its event has ended; none, once each
    /// has. An error is the call's, and ends it: what the handler needs is away, or
    /// its process stops or has stopped.
    pub async fn next(&mut self) -> Option<Result<ReplayedDeadLetter, CodedError>> {
        let Some(letter) = self.letters.front() else {
            self.act.end();
            return None;
        };
        let id = letter.id.0;
        let tried = self.trying.tried(letter).instrument(self.act.step());
        let outcome = match tried.await {
            Ok(outcome) => outcome,
            Err(error) => return Some(Err(self.ends(error))),
        };
        self.letters.pop_front();
        self.act.one(match outcome {
            Outcome::Handled(_) => "handled",
            Outcome::FailedAgain(_) => "failed_again",
            Outcome::Suspended(_) => "suspended",
        });
        Some(Ok(ReplayedDeadLetter {
            id: i64::try_from(id).unwrap_or(i64::MAX),
            outcome: Some(outcome),
        }))
    }

    /// The call ends for `error`.
    fn ends(&mut self, error: CodedError) -> CodedError {
        self.act.failed(&error.key);
        self.letters.clear();
        error
    }
}

/// Whether the event of `letter`, which is gone, was handled, its handler past it: `answer`
/// is what the try answered, if that is what moved it. Moved by another, an ingester may
/// have had the fact thrown out, and a handler that was past the event already has had no
/// more than its dead letter taken away: who asks is not told that it was handled, though
/// it may have been.
fn is_handled(letter: &Named, answer: Option<&Answered>) -> bool {
    match answer {
        Some(Answered::NotHandled) => false,
        Some(_) => true,
        None => !letter.behind && letter.kind != ComponentKind::Ingester,
    }
}

/// A handler given a dead letter's event, and what became of it.
struct Trying<P> {
    kernel: Kernel,
    store: P,
}

impl<P> Trying<P>
where
    P: Deref,
    P::Target: Store + DeadLetterStore + Sized,
{
    /// `letter`'s handler given the event: what became of it.
    async fn tried(&self, letter: &Named) -> Result<Outcome, CodedError> {
        let name = &letter.handler;
        let Some(runs) = self.kernel.memory().on_tasks(name) else {
            return match self.kernel.handler_named(name) {
                Ok(()) => Err(stopped(name)),
                Err(_) => Ok(self.unknown(letter)),
            };
        };
        let stream = StreamKey::try_from(&letter.stream).map_err(unavailable)?;
        if letter.behind && letter.kind == ComponentKind::Ingester {
            goes_on(&*runs, &letter.stream);
        }
        let past = letter.sequence + 1;
        let turned = loop {
            let Some(asked) = runs.put_back(&stream, letter.sequence) else {
                return Err(stopped(name));
            };
            let called = asked.await?;
            let answer = called.answer;
            match ended(called.turned)? {
                Turned::To { next } if next >= past => {
                    let turned = Turned::To { next };
                    return match kept(&*self.store, letter.id).await? {
                        Some(behind) if behind.behind => {
                            Ok(self.stood(letter, &turned, Some(behind)))
                        }
                        // It went with its event, or another act was before this one.
                        None if !is_handled(letter, answer.as_ref()) => Ok(self.gone(letter)),
                        _ => self.passed(letter, &stream, next).await,
                    };
                }
                Turned::To { .. } => {}
                turned => break turned,
            }
        };
        // A dead letter that is gone by the write that moved the position finds it
        // moved.
        let kept = kept(&*self.store, letter.id).await?;
        let mut port = self.kernel.port(&*self.store);
        let position = port.position(name, &letter.stream).await;
        // It may have been left behind since it was named.
        let behind = letter.behind || kept.as_ref().is_some_and(|kept| kept.behind);
        let position = position.map_err(unavailable)?;
        if position < past || behind {
            return Ok(self.stood(letter, &turned, kept));
        }
        // Another try or act may have come between the two reads.
        match self::kept(&*self.store, letter.id).await? {
            None if is_handled(letter, None) => self.passed(letter, &stream, position).await,
            kept => Ok(self.stood(letter, &turned, kept)),
        }
    }

    /// What became of `letter`, `kept` or not, its handler not past its event
    /// once a turn ended so, or gone on without having handled it.
    fn stood(&self, letter: &Named, turned: &Turned, kept: Option<Letter>) -> Outcome {
        match (kept, turned) {
            // It went with its event, which was deleted meanwhile.
            (None, _) => self.gone(letter),
            (Some(_), Turned::Paused) => Outcome::Suspended(Suspended {}),
            (Some(_), Turned::Unread) => self.unknown(letter),
            (Some(kept), _) => Outcome::FailedAgain(kept.latest.into()),
        }
    }

    /// What became of `letter`, its handler at `reached`, past its event: it
    /// was handled, unless it was deleted and the handler given the delete.
    async fn passed(
        &self,
        letter: &Named,
        stream: &StreamKey,
        reached: u64,
    ) -> Result<Outcome, CodedError> {
        let past = letter.sequence + 1;
        // A delete takes every event before its own.
        let deleted = !self.has(stream, letter.sequence, past).await?
            && self.has(stream, past, reached).await?;
        Ok(match deleted {
            true => self.gone(letter),
            false => Outcome::Handled(Handled {}),
        })
    }

    /// Whether `stream` has an event from `from` on, before `to`.
    async fn has(&self, stream: &StreamKey, from: u64, to: u64) -> Result<bool, CodedError> {
        let read = EventStore::read(&*self.store, stream.at(), from, Some(to)).await;
        Ok(!read.map_err(unavailable)?.pages.is_empty())
    }

    /// The store has no such dead letter as `letter` any more, and its event was
    /// not handled.
    fn gone(&self, letter: &Named) -> Outcome {
        self.failed(&not_found(letter.id.0))
    }

    /// No running handler takes `letter`'s event.
    fn unknown(&self, letter: &Named) -> Outcome {
        let kind = letter.kind.as_str_name().to_string();
        let args = [
            (args::COMPONENT.to_string(), letter.handler.clone()),
            (args::COMPONENT_KIND.to_string(), kind),
        ];
        self.failed(&spec_coded(AngzarrReason::DeadLetterReceiverUnknown, args))
    }

    /// It failed again, now, for `error`.
    fn failed(&self, error: &CodedError) -> Outcome {
        Outcome::FailedAgain(DeadLetterFailure {
            at: Some(WireTime::of(self.kernel.time().now())),
            why: Some(Why::Reasons(DiagnosticList {
                items: vec![error.diagnostic()],
            })),
        })
    }
}

#[cfg(test)]
#[path = "dead_letters.test.rs"]
mod tests;
