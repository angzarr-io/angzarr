//! The section `saves`: a hub told of what the saves in a store answer, on that store.

use std::future::{poll_fn, Future};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::{Arc, Mutex};

use angzarr_ports::outbox::WAITING_PAGE;
use angzarr_ports::time::Inert;
use angzarr_ports::{
    Append, Backoff, BoxFuture, EventStore, Hearer, PositionStore, SignedDuration, StoreError,
    Touched, Write,
};
use angzarr_proto::v1::{Cover, EventPage};
use angzarr_proto::CodedError;

use super::hub::{failure_of, locked, Tasks};
use super::{event, ledger, AGGREGATE};
use crate::event_hub::{
    positions_of, start, Book, Events, Handled, Handler, Hub, Parts, Positions, StreamKey,
};

/// The handler's name.
const HANDLER: &str = "projector-ledger-saved";

/// Keeps what it is handed, one event at a time.
struct Keeps {
    positions: Arc<dyn Positions>,
    handed: Mutex<Vec<(Cover, u64)>>,
}

impl Handler for Keeps {
    type Answer = ();

    fn wants(&self, _: &Cover) -> bool {
        true
    }

    fn takes_books(&self) -> bool {
        false
    }

    fn paused<'a>(&'a self, _: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        Box::pin(std::future::ready(Ok(false)))
    }

    fn handle(&self, book: Book) -> BoxFuture<'_, Handled> {
        Box::pin(async move {
            let each = book.pages.iter().map(EventPage::plain_sequence);
            let each = each.map(|sequence| (book.stream.cover().clone(), sequence));
            locked(&self.handed).extend(each);
            let next = book.next();
            let mark = book.mark(next).expect("nothing is deleted");
            let saved = self.positions.save(&[mark]).await;
            saved.expect("the position is saved");
            Handled::To { next, answer: () }
        })
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        failure_of(error.code())
    }
}

/// A program with one handler beside its store.
struct Program<S> {
    store: Arc<S>,
    keeps: Arc<Keeps>,
    tasks: Tasks,
    hub: Hub<Keeps>,
}

impl<S: EventStore + PositionStore + 'static> Program<S> {
    fn over(store: S) -> Program<S> {
        let store = Arc::new(store);
        let positions = positions_of(Arc::clone(&store), HANDLER);
        let keeps = Arc::new(Keeps {
            positions: Arc::clone(&positions),
            handed: Mutex::default(),
        });
        let delay = SignedDuration::from_secs(1);
        let parts = Parts {
            handler: Arc::clone(&keeps),
            positions,
            events: Arc::new(Events::new(Arc::clone(&store))),
            instances: NonZeroUsize::MIN,
            retry: Backoff {
                initial: delay,
                multiplier: 1.0,
                max: delay,
                jitter: 0.0,
            },
        };
        let tasks = Tasks::default();
        let hub = start(HANDLER, parts, &tasks, Arc::new(Inert));
        Program {
            store,
            keeps,
            tasks,
            hub,
        }
    }

    /// `count` events saved on `stream` for the handler: which of its events the save
    /// answers, and what the handler is told of them.
    async fn saves(&self, stream: &Cover, count: u64) -> (Vec<u64>, Touched) {
        let at = StreamKey::try_from(stream).expect("a stream");
        let head = self.store.head(at.at()).await.expect("read").next_sequence;
        let pages: Vec<EventPage> = (head..head + count).map(event).collect();
        let hearers = [Hearer {
            name: HANDLER,
            aggregate: AGGREGATE,
        }];
        let write = Write {
            events: Some(Append {
                stream: at.at(),
                expected: head,
                pages: &pages,
                snapshot: None,
                hearers: &hearers,
            }),
            ..Write::by(AGGREGATE)
        };
        let written = self.store.write(write).await.expect("saved");
        let [waiting] = &written.waiting[..] else {
            panic!("one hearer: {:?}", written.waiting);
        };
        let told = waiting.told(&Touched::wrote(stream.clone(), &pages));
        (waiting.events.clone(), told)
    }

    /// Everything done that the handler was told of.
    async fn rests(&self) {
        let mut quiet = pin!(self.hub.quiet());
        poll_fn(|cx| {
            self.tasks.poll(cx);
            quiet.as_mut().poll(cx).map(drop)
        })
        .await;
    }

    /// The sequences that the handler was handed of `stream`, in order.
    fn handed(&self, stream: &Cover) -> Vec<u64> {
        let handed = locked(&self.keeps.handed);
        let of = handed.iter().filter(|(of, _)| of == stream);
        of.map(|(_, sequence)| *sequence).collect()
    }

    /// The handler had the events below `head` of `stream`, each once and in order, and
    /// nothing waits for it.
    async fn had_all(&self, stream: &Cover, head: u64) {
        assert_eq!(self.handed(stream), (0..head).collect::<Vec<_>>());
        let at = StreamKey::try_from(stream).expect("a stream");
        let left = self.store.waiting(at.at(), HANDLER, 0, 1).await;
        assert_eq!(left.expect("read"), [], "nothing waits");
    }
}

/// Why (ruling 737): behind an outage more waits than a save answers. Its own event is not
/// in the answer then; handed after what is, it would pass over all between, and these
/// were lost for good.
pub async fn what_waits_behind_a_full_page_comes_before_the_event_just_saved(
    store: impl EventStore + PositionStore + 'static,
) {
    let (program, stream) = (Program::over(store), ledger(1));
    program.rests().await;
    let page = WAITING_PAGE as u64;
    // Nobody had the answer.
    program.saves(&stream, page + 6).await;
    let (answered, told) = program.saves(&stream, 1).await;
    assert_eq!(answered, (0..page).collect::<Vec<_>>(), "a full page");
    assert!(told.pages.is_empty(), "it does not name the event");
    program.hub.told(told);
    program.rests().await;
    program.had_all(&stream, page + 7).await;
}

/// Why (ruling 737): two calls save on one stream, and the answer of the second is heard
/// first, while the handler works on it or after. What the first says then is no news.
pub async fn saves_heard_of_in_the_wrong_order_are_handed_once_and_in_order(
    store: impl EventStore + PositionStore + 'static,
) {
    let program = Program::over(store);
    program.rests().await;
    for (root, together) in [(1, true), (2, false)] {
        let stream = ledger(root);
        let (_, first) = program.saves(&stream, 1).await;
        let (answered, second) = program.saves(&stream, 1).await;
        assert_eq!(answered, [0, 1], "the first is not handled yet");
        program.hub.told(second.clone());
        if !together {
            program.rests().await;
        }
        program.hub.told(first);
        program.hub.told(second);
        program.rests().await;
        program.had_all(&stream, 2).await;
    }
}
