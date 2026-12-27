//! The subscription's pure parts: the cover it follows and its default policy;
//! and what it sends and holds for a subscriber, its served half run step by
//! step.

use angzarr_proto::time::{SignedDuration, TimeLimit};
use std::time::Duration;

use angzarr_coordinator::{Exposure, Reach};
use angzarr_ports::{BoxFuture, CommitSignal};
use angzarr_proto::payload;
use angzarr_proto::v1::{event_page, EventPage, Sequence, Uuid as WireUuid};

use super::*;

fn cover() -> Cover {
    Cover {
        aggregate: "counter".to_string(),
        root: Some(WireUuid {
            value: vec![1; 16].into(),
        }),
        edition: None,
    }
}

fn book(sequences: &[u64]) -> EventBook {
    EventBook {
        cover: Some(cover()),
        pages: sequences
            .iter()
            .map(|&sequence| EventPage {
                sequence: Some(Sequence::at(sequence)),
                ..EventPage::default()
            })
            .collect(),
        next_sequence: Some(Sequence::at(
            sequences.last().map_or(0, |last| last.saturating_add(1)),
        )),
        ..EventBook::default()
    }
}

fn sequences(book: &EventBook) -> Vec<u64> {
    book.pages.iter().map(EventPage::plain_sequence).collect()
}

// ------------------------------------------------------------- the cover

/// Why: a subscription names one stream: an aggregate, a root of 16 bytes,
/// and no edition (C-2291); each lack is the reads engine's own
/// refusal, so it is keyed as GetEvents keys it.
#[test]
fn a_followed_cover_is_one_whole_stream() {
    assert_eq!(followed_cover(Some(cover())), Ok(cover()));
    assert_eq!(followed_cover(None), Err(Invalid::NoAggregate));
    let no_aggregate = Cover {
        aggregate: String::new(),
        ..cover()
    };
    assert_eq!(
        followed_cover(Some(no_aggregate)),
        Err(Invalid::NoAggregate)
    );
    let no_root = Cover {
        root: None,
        ..cover()
    };
    assert_eq!(followed_cover(Some(no_root)), Err(Invalid::BadRoot));
    let short_root = Cover {
        root: Some(WireUuid {
            value: vec![1; 15].into(),
        }),
        ..cover()
    };
    assert_eq!(followed_cover(Some(short_root)), Err(Invalid::BadRoot));
    let edition = Cover {
        edition: Some("what-if".to_string()),
        ..cover()
    };
    let unknown = Invalid::UnknownEdition {
        edition: "what-if".to_string(),
    };
    assert_eq!(followed_cover(Some(edition)), Err(unknown));
}

// ------------------------------------------------------------ the policy

/// Why: an embedder that names no policy gets the documented one.
#[test]
fn the_default_policy_is_the_documented_one() {
    assert_eq!(Follow::default(), Follow::DEFAULT);
    assert_eq!(Follow::DEFAULT.revalidate, SignedDuration::from_secs(2));
    assert_eq!(Follow::DEFAULT.buffer.get(), 16);
    assert_eq!(Follow::DEFAULT.patience, SignedDuration::from_secs(30));
}

// ---------------------------------------------------------- the time

/// The host's time on tokio's timer.
fn tokio_time() -> crate::on_tokio::OnTokio {
    crate::on_tokio::OnTokio::new()
}

/// `books` sent, each once there is room, until one finds none in time.
async fn send(subscriber: &Subscriber, books: Vec<EventBook>) -> Result<(), Ending> {
    for book in books {
        subscriber.room().await?.send(Ok(book));
    }
    Ok(())
}

/// Whether the subscriber was dropped as too slow.
fn too_slow(sent: &Result<(), Ending>) -> bool {
    matches!(sent, Err(Ending::Told(why)) if why.code() == tonic::Code::ResourceExhausted)
}

/// The host's time whose every wait is already over.
struct Elapsed;

impl Time for Elapsed {
    fn sleep(&self, _after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn now(&self) -> angzarr_ports::Timestamp {
        angzarr_ports::Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// Why: a library waits only on its host's time. A subscriber's patience
/// runs out on the host's timer: on a host whose patience has passed, a
/// subscriber whose buffer is full is too slow at once, however long the
/// patience.
#[tokio::test]
async fn a_subscribers_patience_runs_out_on_the_hosts_time() {
    let (subscriber, _rx) =
        Subscriber::channel(held(1, Duration::from_secs(3600)), Arc::new(Elapsed));
    let sent = tokio::time::timeout(
        Duration::from_secs(300),
        send(&subscriber, vec![book(&[0]), book(&[1])]),
    )
    .await;
    assert!(too_slow(&sent.expect("in time")));
}

// ------------------------------------------------------ the aggregate target

fn order(root: u8) -> Cover {
    Cover {
        aggregate: "order".to_string(),
        root: Some(WireUuid {
            value: vec![root; 16].into(),
        }),
        edition: None,
    }
}

/// A subscription to every stream of the orders.
fn every_order() -> SubscribeRequest {
    SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
            aggregate: "order".to_string(),
        })),
    }
}

/// A commit that wrote `written` on `stream`, its events dropped on the way.
fn wrote(stream: Cover, written: std::ops::Range<u64>) -> Touched {
    Touched {
        stream,
        from: written.start,
        head: written.end,
        pages: Vec::new(),
    }
}

// ----------------------------------------------------- a slow subscriber

fn held(buffer: usize, patience: Duration) -> Follow {
    Follow {
        buffer: NonZeroUsize::new(buffer).unwrap(),
        patience: TimeLimit::from(patience).into(),
        ..Follow::DEFAULT
    }
}

/// Why: a subscriber that stops reading must not hold the server (C-0956;
/// the owner's principle, the system over one subscriber): once its
/// buffer is full and stays full for the follow's patience it is dropped,
/// and what it was sent before is still its own, in order, then the
/// drop's status as the stream's last item. The stall is forced: nothing
/// reads the receiver.
#[tokio::test]
async fn a_subscriber_whose_buffer_stays_full_is_dropped_too_slow_after_what_it_holds() {
    let (subscriber, mut rx) =
        Subscriber::channel(held(2, Duration::from_millis(1)), Arc::new(tokio_time()));
    let sent = send(&subscriber, vec![book(&[0]), book(&[1]), book(&[2])]).await;
    assert!(too_slow(&sent), "{sent:?}");
    subscriber.end(status_of(&TooSlow));
    let first = rx.recv().await.expect("held").expect("a book");
    let second = rx.recv().await.expect("held").expect("a book");
    assert_eq!((sequences(&first), sequences(&second)), (vec![0], vec![1]));
    let last = rx
        .recv()
        .await
        .expect("the last item")
        .expect_err("a status");
    assert_eq!(last.code(), tonic::Code::ResourceExhausted);
    assert_eq!(
        Some(angzarr_proto_status::from_status(&last).key),
        Some("DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW".to_string())
    );
    assert!(rx.recv().await.is_none(), "nothing after the drop");
}

/// Why: backpressure, not a drop, while the subscriber keeps taking: a
/// buffer of one, three books, and a reader taking each in turn.
#[tokio::test]
async fn a_subscriber_that_takes_within_its_patience_is_sent_everything() {
    let (subscriber, mut rx) =
        Subscriber::channel(held(1, Duration::from_secs(3600)), Arc::new(tokio_time()));
    let reader = tokio::spawn(async move {
        let mut got = Vec::new();
        while let Some(Ok(book)) = rx.recv().await {
            got.extend(sequences(&book));
        }
        got
    });
    let sent = send(&subscriber, vec![book(&[0]), book(&[1]), book(&[2])]).await;
    sent.expect("taken");
    drop(subscriber);
    assert_eq!(reader.await.unwrap(), vec![0, 1, 2]);
}

/// Why: a subscriber that left is no slow one: its sends end at once.
#[tokio::test]
async fn a_subscriber_that_left_is_gone() {
    let (subscriber, rx) =
        Subscriber::channel(held(1, Duration::from_secs(3600)), Arc::new(tokio_time()));
    drop(rx);
    let sent = send(&subscriber, vec![book(&[0])]).await;
    assert!(matches!(sent, Err(Ending::Gone)), "{sent:?}");
}

/// Why: the stream's last item (a revocation, a failed read, the drop)
/// has its slot held back, so it is delivered even onto a full buffer and
/// never waits on the subscriber.
#[tokio::test]
async fn the_last_item_gets_through_a_full_buffer() {
    let (subscriber, mut rx) =
        Subscriber::channel(held(1, Duration::from_millis(1)), Arc::new(tokio_time()));
    send(&subscriber, vec![book(&[0])]).await.expect("room");
    subscriber.end(Status::unavailable("ended"));
    assert!(rx.recv().await.expect("held").is_ok());
    let last = rx
        .recv()
        .await
        .expect("the last item")
        .expect_err("a status");
    assert_eq!(last.code(), tonic::Code::Unavailable);
}

/// Why: the drop is the spec's key under the status its option declares
/// (RESOURCE_EXHAUSTED), so a client knows it was slow and not refused.
#[test]
fn too_slow_is_resource_exhausted_under_the_distributed_key() {
    let coded = TooSlow.coded();
    assert_eq!(
        coded.code,
        angzarr_coordinator_base::Code::ResourceExhausted
    );
    assert_eq!(coded.key, "DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW");
    assert!(coded.args.is_empty());
}

// ------------------------------------------- what is held for a subscriber

/// A read half over pages held in memory, one stream per cover, each
/// stream's pages sequenced from 0: each read answered as one book of what
/// it selects, at the stream's head, and counted.
struct Paged {
    streams: Vec<(Cover, Vec<EventPage>)>,
    exposure: Exposure,
    commits: CommitSignal,
    /// The books handed out holding a page.
    books: std::sync::atomic::AtomicUsize,
    /// The events it reads cannot be upcast.
    untranslatable: bool,
}

impl Paged {
    /// `streams`, each cover with its number of pages.
    fn new(streams: Vec<(Cover, u64)>) -> Paged {
        let streams = streams
            .into_iter()
            .map(|(cover, pages)| (cover, book(&(0..pages).collect::<Vec<_>>()).pages))
            .collect();
        Paged {
            streams,
            exposure: Exposure::new([("order", Reach::Ip)]),
            commits: CommitSignal::new(),
            books: std::sync::atomic::AtomicUsize::new(0),
            untranslatable: false,
        }
    }

    fn books(&self) -> usize {
        self.books.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl angzarr_coordinator::Served for Paged {
    fn exposure(&self) -> &Exposure {
        &self.exposure
    }
}

impl Queries for Paged {
    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        let stream = self.streams.iter().find(|(cover, _)| *cover == query.cover);
        let held = stream.map_or(&[][..], |(_, pages)| pages.as_slice());
        let pages: Vec<EventPage> = (held.iter())
            .filter(|page| query.select.keeps(page))
            .cloned()
            .collect();
        if !pages.is_empty() {
            self.books.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        if self.untranslatable && !pages.is_empty() {
            let failure = CodedError::new(
                angzarr_coordinator_base::Code::Internal,
                "test-no-upcaster",
                [],
            );
            return Box::pin(async move { Err(ReadError::Upcast(failure)) });
        }
        let read = EventBook {
            cover: Some(query.cover.clone()),
            pages,
            next_sequence: Some(Sequence::at(held.len() as u64)),
            ..EventBook::default()
        };
        Box::pin(async move { Ok(vec![read]) })
    }

    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>> {
        let covers = (self.streams.iter())
            .map(|(cover, held)| (cover.clone(), held.len() as u64))
            .filter(|(cover, _)| aggregate.is_none_or(|a| a == cover.aggregate))
            .collect();
        Box::pin(async move { Ok(covers) })
    }
}

impl Follows for Paged {
    fn follow(&self) -> Follower {
        self.commits.follow()
    }

    fn written<'a>(
        &'a self,
        stream: &'a Cover,
        pages: Vec<EventPage>,
        head: u64,
    ) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        let written = EventBook {
            cover: Some(stream.clone()),
            pages,
            next_sequence: Some(Sequence::at(head)),
            ..EventBook::default()
        };
        Box::pin(async move { Ok(vec![written]) })
    }
}

/// The host's spawner as a test holds it: each task kept for the test to
/// poll, so what a subscription's served half has done by any point is
/// what the test let it do.
#[derive(Default)]
struct Held(std::sync::Mutex<Vec<BoxFuture<'static, ()>>>);

impl angzarr_ports::Spawn for Held {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.0.lock().unwrap().push(task);
    }
}

/// The one served half `held` was handed.
fn served_half(held: &Held) -> BoxFuture<'static, ()> {
    let mut tasks = held.0.lock().unwrap();
    assert_eq!(tasks.len(), 1, "one subscription, one task");
    tasks.pop().unwrap()
}

/// `task` run as far as it goes without the test: until it waits.
fn run_until_it_waits(task: &mut BoxFuture<'static, ()>) {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(task.as_mut().poll(&mut cx).is_pending(), "it follows on");
}

/// The next book the subscriber's stream holds, if it holds one now, past
/// the answer that it is connected.
fn taken(stream: &mut super::Answers) -> Option<EventBook> {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    while let std::task::Poll::Ready(Some(answer)) = stream.as_mut().poll_next(&mut cx) {
        if let Some(subscribe_response::What::Events(book)) = answer.expect("an answer").what {
            return Some(book);
        }
    }
    None
}

/// A buffer of one book, and patience that never runs out in a test.
fn one_held() -> Follow {
    held(1, Duration::from_secs(3600))
}

/// The host's time as a test's own hand moves it: a wait ends when the test
/// lets as long pass.
#[derive(Default)]
struct ByHand(std::sync::Mutex<Vec<(Duration, tokio::sync::oneshot::Sender<()>)>>);

impl ByHand {
    /// `span` passes: every wait begun that is no longer than it is over.
    fn pass(&self, span: Duration) {
        let mut waits = self.0.lock().unwrap();
        let begun = std::mem::take(&mut *waits);
        let (over, left): (Vec<_>, Vec<_>) =
            begun.into_iter().partition(|(after, _)| *after <= span);
        *waits = left;
        for (_, over) in over {
            let _ = over.send(());
        }
    }
}

impl Time for ByHand {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        let (over, passed) = tokio::sync::oneshot::channel();
        self.0.lock().unwrap().push((after, over));
        Box::pin(async move {
            if passed.await.is_err() {
                std::future::pending::<()>().await;
            }
        })
    }

    fn now(&self) -> angzarr_ports::Timestamp {
        angzarr_ports::Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// A gate of one caller, who owns every stream until it is revoked, or until
/// they are taken away.
#[derive(Clone, Default)]
struct Revocable(
    Arc<std::sync::atomic::AtomicBool>,
    Arc<std::sync::atomic::AtomicBool>,
);

impl Gate for Revocable {
    type Identity = ();

    fn identify<'a>(
        &'a self,
        arrival: angzarr_coordinator::Arrival,
        credential: Option<&'a angzarr_coordinator::Credential>,
    ) -> BoxFuture<'a, Result<angzarr_coordinator::Principal<()>, Unauthenticated>> {
        angzarr_coordinator::Trusted.identify(arrival, credential)
    }

    fn owns(&self, _identity: &(), _cover: &Cover) -> bool {
        !self.1.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn still_valid<'a>(&'a self, _identity: &'a ()) -> BoxFuture<'a, bool> {
        let good = !self.0.load(std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move { good })
    }
}

/// `request`'s subscription over `reads`, one book held for its subscriber,
/// its caller judged by `gate`, on time that stands still until the test
/// moves it: its edge, what it is sent, and its served half.
async fn subscribed<G: Gate<Identity = ()> + 'static>(
    reads: Paged,
    gate: G,
    request: SubscribeRequest,
) -> Subscribed<G> {
    let (held, time) = (Arc::new(Held::default()), Arc::new(ByHand::default()));
    let commits = reads.commits.clone();
    let coordinator = angzarr_coordinator::Coordinator::new((), reads, gate);
    let edge = Edge::new(Arc::new(coordinator), held.clone(), time.clone()).with_follow(one_held());
    let subscribed = edge.subscribe(Request::new(request)).await;
    let stream = subscribed.expect("subscribed").into_inner();
    let task = served_half(&held);
    Subscribed {
        edge,
        time,
        commits,
        stream,
        task,
    }
}

struct Subscribed<G: Gate> {
    edge: Edge<(), Paged, G>,
    time: Arc<ByHand>,
    commits: CommitSignal,
    stream: super::Answers,
    task: BoxFuture<'static, ()>,
}

impl<G: Gate> Subscribed<G> {
    /// How many reads found an event.
    fn books(&self) -> usize {
        self.edge.coordinator.reads().books()
    }

    /// The books the subscriber takes, one at a time, the served half run
    /// between takes until it waits; at each take, how many books were read
    /// and not yet taken.
    fn takes_all(&mut self) -> (Vec<EventBook>, Vec<usize>) {
        let (mut books, mut ahead) = (Vec::new(), Vec::new());
        loop {
            run_until_it_waits(&mut self.task);
            ahead.push(self.books() - books.len());
            match taken(&mut self.stream) {
                Some(book) => books.push(book),
                None => return (books, ahead),
            }
        }
    }
}

/// Why: the server holds a bounded number of books unsent for each subscriber
/// (queries-and-subscriptions.md, section 5). What one commit wrote can be
/// long, an import's say: it is read a window at a time into the subscriber's
/// buffer, each read made only once the last is in it. Read whole first, one
/// slow subscriber would hold it all in memory, and a few exhaust it. Counted,
/// not timed: the served half is run only as far as the test lets it.
#[tokio::test]
async fn a_long_commit_holds_a_subscriber_its_buffer_and_one_read() {
    let (before, head) = (7, 7 + 3 * 1000 + 5);
    let reads = Paged::new(vec![(order(1), head)]);
    let mut subscriber = subscribed(reads, angzarr_coordinator::Trusted, every_order()).await;
    subscriber.commits.wrote(&[wrote(order(1), before..head)]);
    let (books, ahead) = subscriber.takes_all();
    assert!(
        ahead.iter().all(|&ahead| ahead <= 2),
        "the buffer's one book and one read: {ahead:?}"
    );
    let sequences: Vec<u64> = books.iter().flat_map(sequences).collect();
    assert_eq!(
        sequences,
        (before..head).collect::<Vec<_>>(),
        "every page, once, in order"
    );
}

/// Why: the same of a commit to many streams, an import:
/// they are read one by one.
#[tokio::test]
async fn a_commit_to_many_streams_holds_a_subscriber_its_buffer_and_one_read() {
    let streams: Vec<(Cover, u64)> = (1..=40).map(|root| (order(root), 5)).collect();
    let written: Vec<Touched> = (streams.iter())
        .map(|(stream, head)| wrote(stream.clone(), 3..*head))
        .collect();
    let mut subscriber = subscribed(
        Paged::new(streams),
        angzarr_coordinator::Trusted,
        every_order(),
    )
    .await;
    subscriber.commits.wrote(&written);
    let (books, ahead) = subscriber.takes_all();
    assert!(
        ahead.iter().all(|&ahead| ahead <= 2),
        "the buffer's one book and one read: {ahead:?}"
    );
    assert_eq!(books.len(), 40, "one book per stream");
    for book in &books {
        assert_eq!(sequences(book), [3, 4]);
    }
}

/// Why: a subscriber is often behind: commits land while a book waits for
/// room. The store tells of them as one, and they are sent whole, each event
/// once: from the head alone, all but the last would be lost to it.
#[tokio::test]
async fn what_commits_while_a_subscriber_is_busy_is_sent_whole_and_once() {
    let reads = Paged::new(vec![(order(1), 9)]);
    let mut subscriber = subscribed(reads, angzarr_coordinator::Trusted, every_order()).await;
    for sequence in 3..9 {
        subscriber
            .commits
            .wrote(&[wrote(order(1), sequence..sequence + 1)]);
        run_until_it_waits(&mut subscriber.task);
    }
    let (books, _) = subscriber.takes_all();
    let sent: Vec<u64> = books.iter().flat_map(sequences).collect();
    assert_eq!(sent, [3, 4, 5, 6, 7, 8]);
}

/// Why (ruling 442): events that the store had no room for are missing among those
/// it told of. They alone are read, and what is sent is whole and in order: a
/// subscriber skips no event and is sent none twice.
#[tokio::test]
async fn the_events_dropped_on_the_way_are_read_and_no_others() {
    let mut commit = wrote(order(1), 2..9);
    for kept in [3..5, 7..8] {
        let kept = book(&kept.collect::<Vec<_>>());
        commit
            .pages
            .extend(Touched::wrote(order(1), &kept.pages).pages);
    }
    let reads = Paged::new(vec![(order(1), 12)]);
    let mut subscriber = subscribed(reads, angzarr_coordinator::Trusted, every_order()).await;
    subscriber.commits.wrote(&[commit]);
    let mut sent = Vec::new();
    loop {
        run_until_it_waits(&mut subscriber.task);
        match taken(&mut subscriber.stream) {
            Some(book) => sent.push(sequences(&book)),
            None => break,
        }
    }
    assert_eq!(sent, [vec![2], vec![3, 4], vec![5, 6], vec![7], vec![8]]);
    assert_eq!(subscriber.books(), 3, "2, then 5 and 6, then 8");
}

/// Why: a subscriber is sent a new event from the store's word of it, with no
/// read, though what the store tells of is the object that its handler made: the
/// call's answer is what encodes it.
#[tokio::test]
async fn an_event_told_of_as_an_object_is_sent_without_a_read() {
    let mut commit = book(&[3]);
    let event = payload::made("/shop.v1.Paid".to_string(), 7_u8, None, |cents| {
        vec![*cents].into()
    });
    commit.pages[0].body = Some(event_page::Body::Event(event));
    let reads = Paged::new(vec![(order(1), 9)]);
    let mut subscriber = subscribed(reads, angzarr_coordinator::Trusted, every_order()).await;
    let told = Touched::wrote(order(1), &commit.pages);
    subscriber.commits.wrote(&[told]);
    run_until_it_waits(&mut subscriber.task);
    let sent = taken(&mut subscriber.stream).expect("a book");
    assert_eq!(sent.pages, commit.pages);
    assert_eq!(subscriber.books(), 0, "read");
}

/// Why: each subscriber has room for the events that wait for it, and is told by
/// every commit of its store. Were those of the streams it did not ask for kept
/// too, a busy neighbour would have the store read for every event of its own.
#[tokio::test]
async fn the_events_of_streams_nobody_asked_for_take_no_room() {
    let reads = Paged::new(vec![(order(1), 9)]);
    let mut subscriber = subscribed(reads, angzarr_coordinator::Trusted, every_order()).await;
    let mut large = book(&[0]);
    large.pages[0].body = Some(angzarr_proto::v1::event_page::Body::Event(
        angzarr_proto::Any {
            type_url: "/t.Large".to_string(),
            value: vec![0; 1 << 19].into(),
        },
    ));
    for root in 1..=3 {
        let stream = Cover {
            aggregate: "stock".to_string(),
            ..order(root)
        };
        subscriber
            .commits
            .wrote(&[Touched::wrote(stream, &large.pages)]);
    }
    large.pages[0].sequence = Some(Sequence::at(8));
    subscriber
        .commits
        .wrote(&[Touched::wrote(order(1), &large.pages)]);
    run_until_it_waits(&mut subscriber.task);
    let sent = taken(&mut subscriber.stream).expect("its own");
    assert_eq!(sequences(&sent), [8]);
    assert_eq!(subscriber.books(), 0, "with no read");
}

/// Why: a commit whose caller left is told of as a stream to look at. One that
/// failed wrote no event, so a subscriber is sent none: what was there before is
/// a query's to answer.
#[tokio::test]
async fn a_stream_to_be_looked_at_with_no_event_written_sends_nothing() {
    let reads = Paged::new(vec![(order(1), 9)]);
    let mut subscriber = subscribed(reads, angzarr_coordinator::Trusted, every_order()).await;
    subscriber.commits.wrote(&[Touched::at(order(1), 9)]);
    assert_eq!(subscriber.takes_all().0, []);
    assert_eq!(subscriber.books(), 0, "nor is what was there read");
}

/// Why: a commit whose caller left may have landed all the same, however much it
/// wrote. A subscriber that is sent nothing of it handles it only once the
/// stream's next event shows it the gap.
#[tokio::test]
async fn what_a_stream_to_be_looked_at_has_is_sent() {
    let head = 9 + WINDOW + 1;
    let reads = Paged::new(vec![(order(1), head)]);
    let mut subscriber = subscribed(reads, angzarr_coordinator::Trusted, every_order()).await;
    subscriber.commits.wrote(&[Touched::at(order(1), 9)]);
    let sent: Vec<u64> = (subscriber.takes_all().0.iter())
        .flat_map(sequences)
        .collect();
    assert_eq!(sent, (9..head).collect::<Vec<_>>());
}

/// Why (ruling 81): the event found by a look may be one that cannot be upcast. The
/// subscriber is told of a head that the stream has: one past it would have its
/// handler take events that never were for lost.
#[tokio::test]
async fn an_event_found_by_a_look_that_cannot_be_upcast_claims_no_other() {
    let mut reads = Paged::new(vec![(order(1), 10)]);
    reads.untranslatable = true;
    let mut subscriber = subscribed(reads, angzarr_coordinator::Trusted, every_order()).await;
    subscriber.commits.wrote(&[Touched::at(order(1), 9)]);
    let told = EventBook {
        cover: Some(order(1)),
        next_sequence: Some(Sequence::at(10)),
        ..EventBook::default()
    };
    assert_eq!(subscriber.takes_all().0, [told]);
}

/// Why: what one commit wrote may be long, and a caller takes it as slowly as
/// it likes. Revoked meanwhile, it is cut within the policy's time, and the
/// rest is not read for it.
#[tokio::test]
async fn a_caller_revoked_during_a_long_commit_is_cut() {
    let head = 5 * WINDOW;
    let gate = Revocable::default();
    let reads = Paged::new(vec![(order(1), head)]);
    let mut subscriber = subscribed(reads, gate.clone(), every_order()).await;
    subscriber.commits.wrote(&[wrote(order(1), 0..head)]);
    run_until_it_waits(&mut subscriber.task);
    gate.0.store(true, std::sync::atomic::Ordering::SeqCst);
    subscriber
        .time
        .pass(TimeLimit::from(Follow::DEFAULT.revalidate).into());

    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let ran = subscriber.task.as_mut().poll(&mut cx);
    assert!(ran.is_ready(), "it ends there");
    let mut sent = 0;
    let ended = loop {
        match subscriber.stream.as_mut().poll_next(&mut cx) {
            std::task::Poll::Ready(Some(Ok(answer))) => {
                if let Some(subscribe_response::What::Events(book)) = answer.what {
                    sent += book.pages.len() as u64;
                }
            }
            std::task::Poll::Ready(Some(Err(status))) => break Some(status.code()),
            _ => break None,
        }
    };
    assert_eq!(ended, Some(tonic::Code::Unauthenticated), "after {sent}");
    assert_eq!(sent, WINDOW, "what it was sent already");
}

/// Why: a book that is read waits for room in its subscriber's buffer, as long
/// as the subscriber takes. The caller is judged when there is room, not before
/// the wait: what it has lost meanwhile is not sent. Given back, it is sent
/// what commits from then on.
#[tokio::test]
async fn a_book_that_waited_for_room_is_judged_when_there_is_some() {
    let gate = Revocable::default();
    let reads = Paged::new(vec![(order(1), 3 * WINDOW)]);
    let mut subscriber = subscribed(reads, gate.clone(), every_order()).await;
    let last = 3 * WINDOW - 1;
    subscriber.commits.wrote(&[wrote(order(1), 0..last)]);
    run_until_it_waits(&mut subscriber.task);
    assert_eq!(subscriber.books(), 2, "one waits for room");
    gate.1.store(true, std::sync::atomic::Ordering::SeqCst);
    let first = taken(&mut subscriber.stream).expect("read while it was its own");
    assert_eq!(first.pages.len() as u64, WINDOW);
    run_until_it_waits(&mut subscriber.task);
    assert_eq!(
        taken(&mut subscriber.stream),
        None,
        "taken away as it waited"
    );

    gate.1.store(false, std::sync::atomic::Ordering::SeqCst);
    subscriber.commits.wrote(&[wrote(order(1), last..last + 1)]);
    run_until_it_waits(&mut subscriber.task);
    let next = taken(&mut subscriber.stream).expect("given back");
    assert_eq!(sequences(&next), [last]);
}
