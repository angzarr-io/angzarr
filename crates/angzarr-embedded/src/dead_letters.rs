//! What an operator asks of the [dead letters] (dead-letters.md, sections 6 and
//! 7), over the messages of `DeadLetterQueueService`.
//!
//! [`list_dead_letters`] answers them by pages, as the store has them.
//!
//! [`Kernel::put_back`] has the event of each dead letter that it is asked for given to its
//! handler again, once that is saved ([`DeadLetterStore::give_again`]), and answers then: it
//! waits for no try. From there on the event is work like any other. Handled, it is gone, and
//! what the stream recorded since follows, in order and to the stream's end (C-1159); failed,
//! it is a new dead letter; and cut off by a stop, it is given again at the next start
//! ([`super::given_again`]). A dead letter whose handler runs nowhere or is suspended stays
//! as it is, and the answer says why, once for each handler. It is an operator's act: one
//! line of the log says what it came to ([`crate::log::ACTS`]).
//!
//! One whose handler went on past its event ([`Letter::behind`]) has that event given
//! alone: nothing waits behind it, and what followed is not given again.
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
//! [dead letters]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#dead-letter-queue

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use angzarr_bus::event_hub::{StreamKey, Turned};
use angzarr_coordinator_base::Refusal;
use angzarr_proto::v1::{reason_args as args, AngzarrReason, ComponentKind, Cover};
use angzarr_proto::v1::{FeedFact, ReferenceBook};
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_proto_transport_distributed::v1::{
    DiscardDeadLetterRequest, ListDeadLettersRequest, ListDeadLettersResponse,
    ReplayDeadLettersResponse,
};

use crate::error::cover_text;
use crate::event_handlers::Runs;
use crate::given_again::{begun, GivenAgain};
use crate::handle::catch_up::{ended, stopped};
use crate::log;
use crate::payload::type_name;
use crate::route::spec_coded;
use crate::{
    suspension, CodedError, DeadLetterStore, Kernel, Letter, LetterId, Store, StoreError, StreamRef,
};
use angzarr_ports::buffer::fact_of;
use angzarr_ports::trace::Untraced;
use angzarr_ports::{FailedEvent, Mark, Pending, Touched, Write};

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
    /// Its handler went on past the event.
    pub(crate) behind: bool,
    pub(crate) id: LetterId,
    pub(crate) handler: String,
    kind: ComponentKind,
    pub(crate) stream: Cover,
    pub(crate) sequence: u64,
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

/// Which of the dead letters that a store has are read.
#[derive(Clone, Copy)]
pub(crate) enum Kept {
    /// Those that rest: what is on the queue.
    Resting,
    /// Those whose events are given again.
    GivenAgain,
}

impl Kept {
    /// A page of them, as [`DeadLetterStore::letters`].
    pub(crate) async fn page(
        self,
        store: &impl DeadLetterStore,
        (handler, stream): (Option<&str>, Option<StreamRef<'_>>),
        after: Option<LetterId>,
    ) -> Result<Vec<Letter>, StoreError> {
        match self {
            Kept::Resting => store.letters(handler, stream, after, PAGE).await,
            Kept::GivenAgain => (store.letters_given_again(handler, stream, after, PAGE)).await,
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
    let resting = every(store, Kept::Resting, (handler, stream)).await;
    resting.map_err(unavailable)
}

/// Every dead letter of `store` that is `kept` so, `of` a handler and on a stream where they
/// are given, by id.
pub(crate) async fn every(
    store: &impl DeadLetterStore,
    kept: Kept,
    of: (Option<&str>, Option<StreamRef<'_>>),
) -> Result<VecDeque<Named>, StoreError> {
    // By pages, so that no more than one page's events are held.
    let mut all = VecDeque::new();
    loop {
        let after = all.back().map(|last: &Named| last.id);
        let letters = kept.page(store, of, after).await?;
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

/// The dead letter `id`, if `store` has it and it rests.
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

impl From<FeedFact> for FactNamed {
    fn from(FeedFact { feed, fact }: FeedFact) -> FactNamed {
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
        failure: &letter.failure,
        counts: None,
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
    // It has been thrown out, or its event is given again.
    if kept(store, letter.id).await?.is_none() {
        return Ok(false);
    }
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

/// The first dead letter of `handler` on `stream` that `is_it`, if `store` has one: of those
/// that rest, and then of those given again.
pub(crate) async fn on(
    store: &impl DeadLetterStore,
    (handler, stream): (&str, StreamRef<'_>),
    is_it: impl Fn(&Letter) -> bool,
) -> Result<Option<Letter>, StoreError> {
    let of = (Some(handler), Some(stream));
    for kept in [Kept::Resting, Kept::GivenAgain] {
        let mut after = None;
        loop {
            let letters = kept.page(store, of, after).await?;
            let is_last = letters.len() < PAGE;
            after = letters.last().map(|last| last.id);
            let found = letters.into_iter().find(|letter| is_it(letter));
            if found.is_some() {
                return Ok(found);
            }
            if is_last {
                break;
            }
        }
    }
    Ok(None)
}

/// Why the dead letters of a handler stay as they are.
fn not_put_back(letter: &Named, reason: AngzarrReason) -> CodedError {
    let component = (args::COMPONENT.to_string(), letter.handler.clone());
    let kind = letter.kind.as_str_name().to_string();
    let kind = (args::COMPONENT_KIND.to_string(), kind);
    let kind = (reason == AngzarrReason::DeadLetterReceiverUnknown).then_some(kind);
    spec_coded(reason, [component].into_iter().chain(kind))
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
    /// The dead letters of `store` that `which` names, put back (see the module): the ids of
    /// those that were, and why others were not, once for each handler.
    ///
    /// # Errors
    ///
    /// `ANGZARR_REASON_DEAD_LETTER_QUERY_INVALID` where nothing is named,
    /// `ANGZARR_REASON_DEAD_LETTER_NOT_FOUND` for an id that no dead letter has,
    /// `ANGZARR_REASON_COMPONENT_STOPPED` where a handler stops or has stopped, else the
    /// store's. What was put back before it is.
    pub async fn put_back<S>(
        &self,
        store: &S,
        which: Option<Which>,
    ) -> Result<ReplayDeadLettersResponse, CodedError>
    where
        S: Store + DeadLetterStore,
    {
        let traces = &**self.settings().traced_by();
        let mut act = log::Act::asked(traces, log::PUT_BACK, asked_for(which.as_ref()));
        let answer = self.all_put_back(store, which.as_ref(), &mut act).await;
        match &answer {
            Ok(_) => act.end(),
            Err(refused) => act.failed(&refused.key),
        }
        answer
    }

    async fn all_put_back<S>(
        &self,
        store: &S,
        which: Option<&Which>,
        act: &mut log::Act,
    ) -> Result<ReplayDeadLettersResponse, CodedError>
    where
        S: Store + DeadLetterStore,
    {
        let letters = all_named(store, which).await?;
        act.of(letters.len());
        let (mut put_back, mut left) = (Vec::new(), BTreeMap::new());
        for letter in letters {
            let runs = match self.receiver(store, &letter).await? {
                Ok(runs) => runs,
                Err(why) => {
                    let why = || not_put_back(&letter, why).diagnostic();
                    left.entry(letter.handler.clone()).or_insert_with(why);
                    act.one("not_put_back");
                    continue;
                }
            };
            let given = store.give_again(letter.id, self.time().now()).await;
            let id = i64::try_from(letter.id.0).unwrap_or(i64::MAX);
            if given.map_err(unavailable)? {
                self.hand(&*runs, letter, act).await?;
                put_back.push(id);
                act.one("put_back");
            } else if let Some(Which::Id(id)) = which {
                return Err(not_found(id));
            }
        }
        Ok(ReplayDeadLettersResponse {
            put_back,
            not_put_back: left.into_values().collect(),
        })
    }

    /// What gives `letter`'s handler its event, or why nothing does.
    async fn receiver<S: Store>(
        &self,
        store: &S,
        letter: &Named,
    ) -> Result<Result<Arc<dyn Runs>, AngzarrReason>, CodedError> {
        let (name, aggregate) = (&*letter.handler, &letter.stream.aggregate);
        if self.handler_named(name).is_err() {
            return Ok(Err(AngzarrReason::DeadLetterReceiverUnknown));
        }
        // An ingester's is on a line of its own, which no aggregate has.
        let is_followed = letter.kind == ComponentKind::Ingester
            || self.registry().sources_of(name).contains(aggregate);
        if !is_followed {
            return Ok(Err(AngzarrReason::DeadLetterReceiverUnknown));
        }
        let runs = self.memory().on_tasks(name).ok_or_else(|| stopped(name))?;
        let stream = StreamRef::try_from(&letter.stream).map_err(unavailable)?;
        let is_suspended = suspension::holds(store, name, stream).await;
        Ok(match is_suspended.map_err(unavailable)? {
            true => Err(AngzarrReason::DeadLetterHandlerSuspended),
            false => Ok(runs),
        })
    }

    /// `letter`'s event, given again as its store says, asked of what `runs` its handler, in
    /// the trace of `act`. Once a stop is under way the next start gives it.
    async fn hand(&self, runs: &dyn Runs, letter: Named, act: &log::Act) -> Result<(), CodedError> {
        let stream = StreamKey::try_from(&letter.stream).map_err(unavailable)?;
        if letter.behind && letter.kind == ComponentKind::Ingester {
            goes_on(runs, &letter.stream);
        }
        let asked = act
            .step()
            .in_scope(|| runs.put_back(&stream, letter.sequence));
        if let Some(asked) = asked {
            let asked = begun(asked).await;
            if !letter.behind {
                // It is that stream's work from here on: a try that is not to be made yet
                // answers the call, and the stream waits for the next.
                runs.told(Touched::at(letter.stream.clone(), letter.sequence + 1));
            }
            self.memory().give(GivenAgain { letter, asked });
        }
        Ok(())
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

#[cfg(test)]
#[path = "dead_letters.test.rs"]
mod tests;
