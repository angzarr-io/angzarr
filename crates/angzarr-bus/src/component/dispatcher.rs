//! The dispatcher: the one task that owns what waits ([`Lanes`]). It waits
//! for a call, a notice, an instance and the end of a hold, and gives each
//! free instance the next thing to do.

use std::future::Future;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use angzarr_ports::{BoxFuture, CommitSignal, Follower, Time, UnixTime};
use angzarr_proto::v1::Cover;
use futures_channel::mpsc::{UnboundedReceiver, UnboundedSender};
use futures_channel::oneshot;

use super::instance::{Given, Note};
use super::lanes::{Lanes, Work};
use super::local::{Message, Waiting};
use super::Stopped;

/// The host's clock as the holds are measured on: it never goes back, and it
/// is at least where a sleep that has ended says it is. So a wall clock set
/// back while a hold sleeps does not start the hold again.
struct Clock {
    time: Arc<dyn Time>,
    latest: UnixTime,
}

impl Clock {
    fn now(&mut self) -> UnixTime {
        self.reached(self.time.now());
        self.latest
    }

    fn reached(&mut self, at: UnixTime) {
        self.latest = self.latest.max(at);
    }

    /// Sleeps from now until `at`.
    fn sleep_until(&mut self, at: UnixTime) -> BoxFuture<'static, ()> {
        let left = at.duration_since(self.now());
        let time = Arc::clone(&self.time);
        Box::pin(async move { time.sleep(left).await })
    }
}

pub(super) struct Dispatcher<Req, Resp> {
    lanes: Lanes<Waiting<Req, Resp>>,
    inbox: UnboundedReceiver<Message<Req, Resp>>,
    /// No more calls come: the component stops.
    closed: bool,
    notes: UnboundedReceiver<Note>,
    events: Follower,
    /// Where each instance is given its work, by place; emptied to end them.
    instances: Vec<UnboundedSender<Given<Req, Resp>>>,
    /// The stream each instance has, by place.
    has: Vec<Option<Cover>>,
    /// The places of the instances with nothing to do.
    free: Vec<usize>,
    /// How many instances are not over.
    alive: usize,
    clock: Clock,
    /// The sleep until the first hold ends.
    timer: Option<(UnixTime, BoxFuture<'static, ()>)>,
    lost: Arc<AtomicUsize>,
}

/// Tells how the component ended, however the dispatcher's task does: dropped
/// by the executor included.
struct Ending<Req, Resp> {
    dispatcher: Dispatcher<Req, Resp>,
    end: Option<oneshot::Sender<Stopped>>,
    dropped: bool,
}

impl<Req, Resp> Ending<Req, Resp> {
    /// Run until no instance is left, which a stop comes to once nothing is
    /// accepted and unanswered.
    async fn run(mut self) {
        while self.dispatcher.alive > 0 {
            self.dispatcher.give();
            std::future::poll_fn(|cx| self.dispatcher.heard(cx)).await;
        }
        self.dropped = false;
    }
}

impl<Req, Resp> Drop for Ending<Req, Resp> {
    fn drop(&mut self) {
        let dispatcher = &mut self.dispatcher;
        if self.dropped {
            dispatcher.lost.fetch_add(1, Ordering::AcqRel);
        }
        // What was told of and not heard yet is owed as well.
        dispatcher.told(&mut Context::from_waker(Waker::noop()));
        let stopped = Stopped {
            unhandled: dispatcher.lanes.unhandled(),
            lost: dispatcher.lost.load(Ordering::Acquire),
            events: CommitSignal::new().follow(),
        };
        if let Some(end) = self.end.take() {
            // Refused only when nobody waits for the stop.
            let _ = end.send(stopped);
        }
    }
}

impl<Req, Resp> Dispatcher<Req, Resp> {
    pub(super) fn new(
        inbox: UnboundedReceiver<Message<Req, Resp>>,
        notes: UnboundedReceiver<Note>,
        events: Follower,
        instances: Vec<UnboundedSender<Given<Req, Resp>>>,
        time: Arc<dyn Time>,
        lost: Arc<AtomicUsize>,
    ) -> Self {
        let count = instances.len();
        Dispatcher {
            lanes: Lanes::new(),
            inbox,
            closed: false,
            notes,
            events,
            instances,
            has: vec![None; count],
            // Taken from the end: the first place first.
            free: (0..count).rev().collect(),
            alive: count,
            clock: Clock {
                time,
                latest: UnixTime::EPOCH,
            },
            timer: None,
            lost,
        }
    }

    /// The dispatcher's task, which tells `end` how the component ended. The
    /// guard is made here, not at the first poll, so a task dropped unpolled
    /// tells it too.
    pub(super) fn run(self, end: oneshot::Sender<Stopped>) -> impl Future<Output = ()> {
        let ending = Ending {
            dispatcher: self,
            end: Some(end),
            dropped: true,
        };
        ending.run()
    }

    /// Give each free instance what is next, while there is something; and
    /// end the instances once a stop has nothing left for them.
    fn give(&mut self) {
        let now = self.clock.now();
        while let Some(place) = self.free.pop() {
            let Some(work) = self.lanes.next(now) else {
                self.free.push(place);
                break;
            };
            self.give_to(place, work);
        }
        if self.closed && self.free.len() == self.alive {
            self.instances.clear();
        }
    }

    fn give_to(&mut self, place: usize, work: Work<Waiting<Req, Resp>>) {
        let (stream, given) = match work {
            Work::Book(behind) => (behind.stream.clone(), Work::Book(behind)),
            Work::Call { stream, call } => {
                let call = call.start();
                (stream.clone(), Work::Call { stream, call })
            }
        };
        self.has[place] = Some(stream);
        // Refused only by an instance that is over, whose note of it, on its
        // way, puts the stream back.
        let _ = self.instances[place].unbounded_send(given);
    }

    /// Take in everything there is to hear; ready once there was something.
    fn heard(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let mut heard = false;
        while let Some(Some(note)) = received(&mut self.notes, cx) {
            self.noted(note);
            heard = true;
        }
        while !self.closed {
            let Some(message) = received(&mut self.inbox, cx) else {
                break;
            };
            match message {
                Some(message) => self.asked(message),
                None => self.close(),
            }
            heard = true;
        }
        heard |= self.told(cx);
        if heard || self.woken(cx) {
            return Poll::Ready(());
        }
        Poll::Pending
    }

    /// Take in the streams told of; whether there were any.
    fn told(&mut self, cx: &mut Context<'_>) -> bool {
        let Poll::Ready(touched) = pin!(self.events.next()).poll(cx) else {
            return false;
        };
        touched.into_iter().for_each(|one| self.lanes.notice(one));
        true
    }

    fn noted(&mut self, note: Note) {
        match note {
            Note::Free { place, how } => {
                self.free.push(place);
                let Some(stream) = self.has[place].take() else {
                    return;
                };
                let now = self.clock.now();
                match how {
                    Some(how) => self.lanes.finished(&stream, how, now),
                    None => self.lanes.abandoned(&stream),
                }
            }
            Note::Over { place, dropped } => self.over(place, dropped),
        }
    }

    fn over(&mut self, place: usize, dropped: bool) {
        self.alive -= 1;
        self.free.retain(|free| *free != place);
        if let Some(stream) = self.has[place].take() {
            self.lanes.abandoned(&stream);
        }
        if dropped {
            self.lost.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn asked(&mut self, message: Message<Req, Resp>) {
        match message {
            Message::Call { stream, waiting } => self.lanes.call(stream, waiting),
            Message::Left { stream } => self.lanes.withdraw(&stream, Waiting::left),
        }
    }

    fn close(&mut self) {
        self.closed = true;
        self.lanes.close();
    }

    /// Whether the first hold has ended; if not, `cx` is woken when it does.
    fn woken(&mut self, cx: &mut Context<'_>) -> bool {
        let Some(at) = self.lanes.wake_at() else {
            self.timer = None;
            return false;
        };
        let (at, sleep) = match self.timer.take() {
            Some((armed, sleep)) if armed == at => (at, sleep),
            _ => (at, self.clock.sleep_until(at)),
        };
        let (_, sleep) = self.timer.insert((at, sleep));
        let woken = Pin::new(sleep).poll(cx).is_ready();
        if woken {
            self.timer = None;
            self.clock.reached(at);
        }
        woken
    }
}

/// What `channel` holds next: none, nothing yet (`cx` is woken when there
/// is); an empty some, it is closed and drained.
fn received<T>(channel: &mut UnboundedReceiver<T>, cx: &mut Context<'_>) -> Option<Option<T>> {
    match pin!(channel.recv()).poll(cx) {
        Poll::Ready(received) => Some(received.ok()),
        Poll::Pending => None,
    }
}
