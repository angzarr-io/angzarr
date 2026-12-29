//! The section `hub`: whole hubs over the driver. Each [`Copy`] is a process of its own,
//! its tasks run by the check and gone with it; all of them share one store, which has
//! the events, the handler's positions and its dead letters.

use std::collections::HashSet;
use std::convert::Infallible;
use std::future::{poll_fn, Future};
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    Backoff, BoxFuture, DeadLetterStore as _, EventStore as _, FailedEvent, LetterFailure,
    PositionKey, PositionStore as _, SignedDuration, Spawn, StoreError, Why, Write,
};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{ComponentKind, Cover, Diagnostic, EventPage};
use angzarr_proto::CodedError;

use super::{event, ledger, soon, stream_of, Broker, AGGREGATE, LONG, NEWER, SHARED_OUT};
use crate::event_hub::{
    positions_of, start, Answer, Book, Brought, Events, Feed, Handled, Handler, Hub, Notice, Parts,
    Prefetch, StreamKey, Unreadable,
};
use crate::Scope;

/// How long a stream that is held waits, where a check sees it go on.
const SHORT: SignedDuration = SignedDuration::from_secs(1);

/// The handler's name.
const HANDLER: &str = "projector-ledger-noted";

pub(super) fn locked<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What a copy does with its books.
#[derive(Clone, Copy, PartialEq)]
enum Does {
    Handles,
    /// It is at the book until it is told something else.
    Waits,
    /// It gives the first event up, a dead letter kept.
    Fails,
}

/// Streams that are held, whatever the copy does with others: an event of the first is
/// always given up, and the second is suspended.
const STOPPED: u8 = 101;
const SUSPENDED: u8 = 102;

/// Whether `stream` is the ledger of `root`.
fn is(stream: &StreamKey, root: u8) -> bool {
    *stream.cover() == ledger(root)
}

/// What a copy did, and is to do.
struct Told {
    store: Arc<MemoryStore>,
    does: Mutex<Does>,
    books: Mutex<Vec<Vec<u64>>>,
    paused: AtomicBool,
    /// How often it was looked whether it is suspended.
    looked: AtomicU32,
    /// How many messages it was brought, and how many of them it answered done.
    brought: AtomicU32,
    done: AtomicU32,
    /// It was handed an event that is not as the store has it.
    hollow: AtomicBool,
    /// The streams that it was brought an event of.
    streams: Mutex<HashSet<StreamKey>>,
}

impl Told {
    fn books(&self) -> Vec<Vec<u64>> {
        locked(&self.books).clone()
    }

    fn does(&self, does: Does) {
        *locked(&self.does) = does;
    }

    /// `write` made, over the position as it was read, or the work is dropped.
    async fn landed(&self, write: Write<'_>, how: Handled) -> Handled {
        match self.store.write(write).await {
            Ok(_) => how,
            Err(StoreError::PositionMoved { .. }) => Handled::Moved,
            Err(error) => panic!("a store in memory: {error}"),
        }
    }

    async fn gives_up(&self, book: &Book) -> Handled {
        let position = book.pages[0].plain_sequence();
        let failed = LetterFailure {
            at: Default::default(),
            why: Why::from(Diagnostic {
                code: FAILURE.to_string(),
                ..Diagnostic::default()
            }),
        };
        let failure = FailedEvent {
            stream: book.stream.at(),
            position,
            handler_kind: ComponentKind::Projector,
            event: &book.pages[0],
            tries: NonZeroU32::MIN,
            first: &failed,
            latest: &failed,
            counts: None,
            passes: false,
            behind: false,
        };
        let marks = [book.mark(position).expect("nothing is deleted")];
        let write = Write {
            failure: Some(failure),
            ..Write::marks(HANDLER, &marks)
        };
        self.landed(write, Handled::Stopped(failure_of(FAILURE)))
            .await
    }
}

const FAILURE: &str = "bad-event";

pub(super) fn failure_of(code: &str) -> CodedError {
    CodedError::new(Code::Unavailable, code, [])
}

/// The handler, as one copy runs it.
struct Noted {
    told: Arc<Told>,
    scope: Scope,
}

impl Handler for Noted {
    type Answer = ();

    fn wants(&self, stream: &Cover) -> bool {
        self.scope.aggregates().contains(&stream.aggregate)
    }

    fn takes_books(&self) -> bool {
        false
    }

    fn paused<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        self.told.looked.fetch_add(1, Ordering::SeqCst);
        let paused = self.told.paused.load(Ordering::SeqCst) || is(stream, SUSPENDED);
        Box::pin(std::future::ready(Ok(paused)))
    }

    fn handle(&self, book: Book) -> BoxFuture<'_, Handled> {
        let told = &self.told;
        Box::pin(async move {
            assert!(book.may_be_again(), "another copy may have had it");
            let whole = |page: &EventPage| *page == event(page.plain_sequence());
            let hollow = !book.pages.iter().all(whole);
            told.hollow.fetch_or(hollow, Ordering::SeqCst);
            let sequences = book.pages.iter().map(EventPage::plain_sequence);
            locked(&told.books).push(sequences.collect());
            // The check polls every task whenever it runs.
            let does = poll_fn(|_| match *locked(&told.does) {
                Does::Waits => Poll::Pending,
                does => Poll::Ready(does),
            });
            if does.await == Does::Fails || is(&book.stream, STOPPED) {
                return told.gives_up(&book).await;
            }
            let next = book.next();
            let marks = [book.mark(next).expect("nothing is deleted")];
            let handled = Handled::To { next, answer: () };
            told.landed(Write::marks(HANDLER, &marks), handled).await
        })
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        failure_of(error.code())
    }
}

/// The feed under test, its messages and answers counted.
struct Counted<F> {
    feed: F,
    told: Arc<Told>,
}

impl<F: Feed> Feed for Counted<F> {
    type Ticket = F::Ticket;
    type Error = F::Error;

    async fn next(&self) -> Result<Brought<F::Ticket>, F::Error> {
        let brought = self.feed.next().await?;
        self.told.brought.fetch_add(1, Ordering::SeqCst);
        let ticket = match &brought {
            Brought::Notice(Notice { ticket, stream, .. }) => {
                locked(&self.told.streams).insert(stream.clone());
                ticket.as_ref()
            }
            Brought::Unreadable(Unreadable { ticket, .. }) => Some(ticket),
        };
        assert!(ticket.is_some(), "a broker expects an answer");
        Ok(brought)
    }

    async fn answer(&self, ticket: F::Ticket, answer: Answer) -> Result<(), F::Error> {
        if answer == Answer::Done {
            self.told.done.fetch_add(1, Ordering::SeqCst);
        }
        self.feed.answer(ticket, answer).await
    }

    async fn leave(&self) -> Result<(), F::Error> {
        self.feed.leave().await
    }

    async fn keep(&self) -> Result<Infallible, F::Error> {
        self.feed.keep().await
    }
}

/// A process's tasks, run by the check.
#[derive(Default)]
pub(super) struct Tasks(Mutex<Vec<BoxFuture<'static, ()>>>);

impl Spawn for Tasks {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        locked(&self.0).push(task);
    }
}

impl Tasks {
    /// Each is polled once, those that they start among them.
    pub(super) fn poll(&self, cx: &mut Context<'_>) {
        let mut waiting = Vec::new();
        loop {
            let tasks = std::mem::take(&mut *locked(&self.0));
            if tasks.is_empty() {
                break;
            }
            let polled = tasks.into_iter();
            waiting.extend(polled.filter_map(|mut task| {
                let runs = task.as_mut().poll(cx).is_pending();
                runs.then_some(task)
            }));
        }
        *locked(&self.0) = waiting;
    }
}

/// One copy of the handler. Dropped, its process has ended where it was.
struct Copy {
    told: Arc<Told>,
    tasks: Arc<Tasks>,
    _hub: Hub<Noted>,
}

/// The store and the broker, and the copies on them.
struct World<B> {
    broker: B,
    store: Arc<MemoryStore>,
    head: u64,
    /// How long a stream that is held waits for its next try.
    delay: SignedDuration,
}

impl<B: Broker> World<B> {
    async fn new(mut broker: B, delay: SignedDuration) -> World<B> {
        broker.made(delay).await;
        World {
            broker,
            store: Arc::new(MemoryStore::new()),
            head: 0,
            delay,
        }
    }

    /// One more copy, its feed attached, which `does` that with its books.
    async fn copy(&self, does: Does) -> Copy {
        self.reading(Scope::aggregate(AGGREGATE), does).await
    }

    /// The same, of a release that reads `scope`.
    async fn reading(&self, scope: Scope, does: Does) -> Copy {
        self.holding(Prefetch::default(), scope, does).await
    }

    /// The same, which holds at most `prefetch` messages.
    async fn holding(&self, prefetch: Prefetch, scope: Scope, does: Does) -> Copy {
        let store = &self.store;
        let told = Arc::new(Told {
            store: Arc::clone(store),
            does: Mutex::new(does),
            books: Mutex::default(),
            paused: AtomicBool::default(),
            looked: AtomicU32::default(),
            brought: AtomicU32::default(),
            done: AtomicU32::default(),
            hollow: AtomicBool::default(),
            streams: Mutex::default(),
        });
        let parts = Parts {
            handler: Arc::new(Noted {
                told: Arc::clone(&told),
                scope: scope.clone(),
            }),
            positions: positions_of(Arc::clone(store), HANDLER),
            events: Arc::new(Events::new(Arc::clone(store))),
            instances: NonZeroUsize::MIN,
            retry: Backoff {
                initial: self.delay,
                multiplier: 1.0,
                max: self.delay,
                jitter: 0.0,
            },
        };
        let tasks = Arc::new(Tasks::default());
        let hub = start(HANDLER, parts, &*tasks, self.broker.time());
        let attached = hub.attach(Counted {
            feed: self.broker.copy(&scope, prefetch).await,
            told: Arc::clone(&told),
        });
        tasks.spawn(Box::pin(async move {
            attached.await.expect("the feed is sound");
        }));
        Copy {
            told,
            tasks,
            _hub: hub,
        }
    }

    /// The first event of the ledger of `root`, committed, and put on the broker as often
    /// as `times` says.
    async fn begin(&self, root: u8, times: usize) {
        let stream = StreamKey::try_from(&ledger(root)).expect("a stream");
        let pages = [event(0)];
        let write = Write::append(AGGREGATE, stream.at(), 0, &pages);
        self.store.write(write).await.expect("committed");
        for _ in 0..times {
            self.broker.publish(&ledger(root), &pages[0]).await;
        }
    }

    /// The stream's next event, committed.
    async fn commit(&mut self) -> EventPage {
        let page = event(self.head);
        let stream = StreamKey::try_from(&ledger(1)).expect("a stream");
        let pages = [page.clone()];
        let write = Write::append(AGGREGATE, stream.at(), self.head, &pages);
        self.store.write(write).await.expect("committed");
        self.head += 1;
        page
    }

    /// The same, and put on the broker.
    async fn publish(&mut self) {
        let page = self.commit().await;
        self.broker.publish(&ledger(1), &page).await;
    }

    /// `copies` run until `holds`: `what`.
    async fn until(&self, what: &str, copies: &[&Copy], mut holds: impl FnMut() -> bool) {
        let run = poll_fn(|cx| {
            copies.iter().for_each(|copy| copy.tasks.poll(cx));
            match holds() {
                true => Poll::Ready(()),
                false => Poll::Pending,
            }
        });
        soon(&self.broker, what, run).await;
    }

    fn position(&self) -> u64 {
        self.position_on(&ledger(1))
    }

    fn position_on(&self, stream: &Cover) -> u64 {
        let stream = StreamKey::try_from(stream).expect("a stream");
        let key = PositionKey {
            handler: HANDLER,
            stream: stream.at(),
        };
        in_memory(self.store.position(key)).expect("read")
    }

    fn has_a_letter(&self) -> bool {
        let letters = in_memory(self.store.letters(Some(HANDLER), None, None, 1));
        !letters.expect("read").is_empty()
    }

    /// Two copies: the first is at an event, and the other was brought a later one.
    /// Which copy is given an event is the broker's choice, so there are as many events
    /// as it takes.
    async fn two_at_one_event(&mut self) -> [Copy; 2] {
        let copies = [self.copy(Does::Waits).await, self.copy(Does::Waits).await];
        self.publish().await;
        let brought = |copy: &Copy| copy.told.brought.load(Ordering::SeqCst);
        let each = [&copies[0], &copies[1]];
        self.until("the first event", &each, || {
            each.iter().any(|copy| !copy.told.books().is_empty())
        })
        .await;
        while each.iter().any(|copy| brought(copy) == 0) {
            assert!(self.head < SHARED_OUT, "one copy has all");
            self.publish().await;
            let all = || {
                each.iter()
                    .map(|copy| u64::from(brought(copy)))
                    .sum::<u64>()
            };
            self.until("each event", &each, || all() == self.head).await;
        }
        self.until("both are at it", &each, || {
            each.iter().all(|copy| !copy.told.books().is_empty())
        })
        .await;
        assert_eq!(each.map(|copy| copy.told.books()), [[[0]], [[0]]]);
        copies
    }
}

/// The output of a future of the store in memory, which waits for nothing.
fn in_memory<T>(future: impl Future<Output = T>) -> T {
    let polled = pin!(future).poll(&mut Context::from_waker(std::task::Waker::noop()));
    match polled {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("a store in memory waits for nothing"),
    }
}

/// Why (BUS-FEED-003, C-1476, C-1510): an event that failed for good is a dead letter,
/// and is not handled. The broker brings it again, and that is all it takes for it to
/// be handled once what was wrong is mended: no later event, and no person.
pub async fn an_event_that_failed_is_handled_when_the_broker_brings_it_again(broker: impl Broker) {
    let mut world = World::new(broker, SHORT).await;
    let copy = world.copy(Does::Fails).await;
    world.publish().await;
    world
        .until("its dead letter", &[&copy], || world.has_a_letter())
        .await;
    copy.told.does(Does::Handles);
    let what = "the event, brought again and handled";
    world.until(what, &[&copy], || world.position() == 1).await;
    assert!(!world.has_a_letter());
    let done = || copy.told.done.load(Ordering::SeqCst) == 1;
    world.until("done, at last", &[&copy], done).await;
}

/// Why (C-1476): the broker keeps the events of a suspended stream, and brings them
/// once it goes on, with no later event.
pub async fn a_suspended_streams_event_is_handled_once_it_goes_on(broker: impl Broker) {
    let mut world = World::new(broker, SHORT).await;
    let copy = world.copy(Does::Handles).await;
    copy.told.paused.store(true, Ordering::SeqCst);
    world.publish().await;
    let looked = || copy.told.looked.load(Ordering::SeqCst) > 0;
    world.until("it is found suspended", &[&copy], looked).await;
    assert_eq!(copy.told.done.load(Ordering::SeqCst), 0);
    copy.told.paused.store(false, Ordering::SeqCst);
    let what = "the event, brought again";
    world.until(what, &[&copy], || world.position() == 1).await;
}

/// Why (rulings 633, 634): three streams are held, each for a reason of its own and with
/// more events than a copy may hold: one is stopped, one is suspended, and one misses an
/// event that the store does not have yet. If what is held kept its places, or came
/// back before what is new, a stream with nothing wrong would wait for as long as they
/// do. They are held for an hour: each message is taken once, and then the other's.
pub async fn streams_that_are_held_leave_room_for_another(broker: impl Broker) {
    const MISSING: u8 = 103;
    const EACH: u64 = 300;
    let mut world = World::new(broker, LONG).await;
    let stopped = StreamKey::try_from(&ledger(STOPPED)).expect("a stream");
    let pages: Vec<EventPage> = (0..=EACH).map(event).collect();
    let write = Write::append(AGGREGATE, stopped.at(), 0, &pages);
    world.store.write(write).await.expect("committed");
    for root in [MISSING, STOPPED, SUSPENDED] {
        for page in &pages[1..] {
            world.broker.publish(&ledger(root), page).await;
        }
    }
    world.publish().await;
    let copy = world.copy(Does::Handles).await;
    let what = "the event of the stream that is not held";
    world.until(what, &[&copy], || world.position() == 1).await;
    let brought = u64::from(copy.told.brought.load(Ordering::SeqCst));
    assert!(brought <= 3 * EACH + 1, "again, and too soon: {brought}");
}

/// Why (BUS-FEED-003): one event may be on the broker twice, as where its publisher did
/// not hear that the first was taken. Both are brought while the handler is at the event,
/// and each is answered: one that is not keeps its place in the prefetch for as long as its
/// copy lives, and enough of them leave no room for anything. So the copy can be brought as
/// many again as it may hold.
pub async fn each_message_of_an_event_that_came_doubled_is_answered(broker: impl Broker) {
    const PREFETCH: u8 = 3;
    let world = World::new(broker, LONG).await;
    let prefetch = NonZeroUsize::new(PREFETCH.into()).expect("three");
    let scope = Scope::aggregate(AGGREGATE);
    let copy = world.holding(Prefetch(prefetch), scope, Does::Waits).await;
    world.begin(1, 2).await;
    world.begin(2, 1).await;
    let seen = |root| {
        let stream = StreamKey::try_from(&ledger(root)).expect("a stream");
        locked(&copy.told.streams).contains(&stream)
    };
    let what = "both of the one, and the other after them";
    world.until(what, &[&copy], || seen(2)).await;
    copy.told.does(Does::Handles);
    let handled = || [1, 2].map(|root| world.position_on(&ledger(root))) == [1, 1];
    world.until("each handled", &[&copy], handled).await;

    copy.told.does(Does::Waits);
    let others = 3..3 + PREFETCH;
    for root in others.clone() {
        world.begin(root, 1).await;
    }
    let all = || others.clone().all(seen);
    world.until("as many as it may hold", &[&copy], all).await;
}

/// Why (ruling 608): an event that is too large for the broker, or that its publisher cannot
/// translate, is put there without its content ([`EventPage::announced`]). Its handler is
/// given the whole event all the same, from the store, in its place in the stream.
pub async fn an_event_that_is_announced_is_handled_as_the_store_has_it(broker: impl Broker) {
    let mut world = World::new(broker, SHORT).await;
    let copy = world.copy(Does::Handles).await;
    world.publish().await;
    let page = world.commit().await;
    world.broker.publish(&ledger(1), &page.announced()).await;
    let what = "the event that was announced, handled";
    world.until(what, &[&copy], || world.position() == 2).await;
    let hollow = copy.told.hollow.load(Ordering::SeqCst);
    assert!(!hollow, "the event as the store has it");
    world.publish().await;
    let done = || copy.told.done.load(Ordering::SeqCst) == 3;
    world.until("each done", &[&copy], done).await;
    assert_eq!(copy.told.books(), [[0], [1], [2]]);
}

/// Why (C-1483): a copy that the broker damaged is no failure of its event. Nothing is
/// handed for it and no letter kept; the next event of the stream has the first read
/// from the store, whole. The damaged copy is then done when it comes again.
pub async fn a_damaged_copy_fails_nothing_and_its_event_comes_with_the_next(broker: impl Broker) {
    let mut world = World::new(broker, SHORT).await;
    let copy = world.copy(Does::Handles).await;
    world.commit().await;
    world.broker.publish_damaged(&ledger(1), 0).await;
    let brought = || copy.told.brought.load(Ordering::SeqCst) > 1;
    let what = "the damaged copy, and again";
    world.until(what, &[&copy], brought).await;
    assert_eq!(copy.told.books(), Vec::<Vec<u64>>::new());
    assert!(!world.has_a_letter());

    world.publish().await;
    let done = || copy.told.done.load(Ordering::SeqCst) == 2;
    world.until("both, done", &[&copy], done).await;
    assert_eq!(copy.told.books(), [[0], [1]]);
}

/// Why (BUS-ORDER-004, C-2365): the broker shares one stream's events out, and one copy
/// is at the first while another is brought a later one. That one handles the first
/// itself, in order; what the slow copy then has is dropped, for the position is past
/// it, and all of it is done.
pub async fn a_copy_given_a_later_event_first_handles_the_one_another_is_at(broker: impl Broker) {
    let mut world = World::new(broker, SHORT).await;
    let [slow, other] = world.two_at_one_event().await;
    let head = world.head;
    other.told.does(Does::Handles);
    let both = [&slow, &other];
    let what = "every event, by the other";
    world.until(what, &both, || world.position() == head).await;
    let in_order: Vec<Vec<u64>> = (0..head).map(|sequence| vec![sequence]).collect();
    assert_eq!(other.told.books(), in_order);

    slow.told.does(Does::Handles);
    let done = |copy: &Copy| u64::from(copy.told.done.load(Ordering::SeqCst));
    let what = "each message, done";
    let all = || done(&slow) + done(&other) >= head;
    world.until(what, &both, all).await;
    assert_eq!(world.position(), head, "nothing older was saved over it");
    assert_eq!(slow.told.books(), [[0]], "it goes on past them");
}

/// Why (BUS-ORDER-004, C-2368): the event failed for good in the slow copy, after
/// another had handled it. A dead letter would stop a stream that nothing is wrong with.
pub async fn an_event_that_failed_in_one_copy_and_was_handled_by_another_leaves_no_letter(
    broker: impl Broker,
) {
    let mut world = World::new(broker, SHORT).await;
    let [slow, other] = world.two_at_one_event().await;
    let head = world.head;
    other.told.does(Does::Handles);
    let both = [&slow, &other];
    let what = "every event, by the other";
    world.until(what, &both, || world.position() == head).await;

    slow.told.does(Does::Fails);
    let done = |copy: &Copy| u64::from(copy.told.done.load(Ordering::SeqCst));
    let what = "each message, done";
    let all = || done(&slow) + done(&other) >= head;
    world.until(what, &both, all).await;
    assert!(!world.has_a_letter());
    assert_eq!(world.position(), head);
}

/// Why (C-2369): a copy ends in the middle of an event. The broker gives it to another,
/// with nobody to say that the first is gone and no later event of the stream.
pub async fn what_a_copy_had_not_finished_when_it_ended_is_handled_by_another(broker: impl Broker) {
    let mut world = World::new(broker, SHORT).await;
    let one = world.copy(Does::Waits).await;
    world.publish().await;
    let at_it = || !one.told.books().is_empty();
    world.until("it is at the event", &[&one], at_it).await;
    drop(one);

    let other = world.copy(Does::Handles).await;
    let what = "the event that the ended copy was at";
    world.until(what, &[&other], || world.position() == 1).await;
    assert_eq!(other.told.books(), [[0]]);
}

/// Why (BUS-FEED-003, ruling 461): in a rolling release the new copy reads one aggregate
/// more, and the consumer that both share has its events. The old one is brought some
/// of them too, and is the first to be: it leaves them to the new one, or they would be
/// handled by nobody.
pub async fn what_an_older_copy_does_not_read_is_handled_by_a_newer_one(broker: impl Broker) {
    const STREAMS: u8 = 20;
    let world = World::new(broker, SHORT).await;
    let older = world.copy(Does::Handles).await;
    let scope = Scope::of(AGGREGATE, &[NEWER]);
    let newer = world.reading(scope, Does::Handles).await;
    for root in 1..=STREAMS {
        let stream = stream_of(NEWER, root);
        let key = StreamKey::try_from(&stream).expect("a stream");
        let pages = [event(0)];
        let write = Write::append(NEWER, key.at(), 0, &pages);
        world.store.write(write).await.expect("committed");
        world.broker.publish(&stream, &event(0)).await;
    }
    let both = [&older, &newer];
    let brought = || older.told.brought.load(Ordering::SeqCst) > 0;
    world
        .until("the older is brought some", &both, brought)
        .await;
    let all = || (1..=STREAMS).all(|root| world.position_on(&stream_of(NEWER, root)) == 1);
    world.until("each of them, handled", &both, all).await;
    assert_eq!(older.told.books(), Vec::<Vec<u64>>::new());
}
