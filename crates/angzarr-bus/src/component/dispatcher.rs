//! The dispatcher: the one task that owns what waits ([`Lanes`]). It waits
//! for a call, a notice, an instance and the end of a hold, and gives each
//! free instance the next thing to do.

use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use angzarr_ports::{Follower, Time, Touched};
use angzarr_proto::v1::{AngzarrReason, Cover};
use futures_channel::mpsc::{UnboundedReceiver, UnboundedSender};
use futures_channel::oneshot;

use super::holds::Holds;
use super::instance::{Call, Given, Note};
use super::lanes::{Lanes, Work};
use super::local::{refusal, Message};
use super::rounds::{More, Rounds};
use super::{Outcome, Step, Stopped};

/// What a component's calls are, as its dispatcher has them.
type CallOf<S> = Call<<S as Step>::Request, <S as Step>::Response>;

/// What the dispatcher of a component is sent.
type MessageOf<S> = Message<<S as Step>::Request, <S as Step>::Response>;

/// What a component's instance is given.
type GivenOf<S> = Given<<S as Step>::Request, <S as Step>::Response>;

pub(super) struct Dispatcher<S: Step> {
    component: String,
    step: Arc<S>,
    lanes: Lanes<CallOf<S>>,
    rounds: Rounds,
    holds: Holds,
    /// How many calls may wait.
    waiting: usize,
    inbox: UnboundedReceiver<MessageOf<S>>,
    /// No more calls come: the component stops.
    closed: bool,
    notes: UnboundedReceiver<Note>,
    /// The notes taken from there, not yet acted on.
    noted: Vec<Note>,
    events: Follower,
    /// Where each instance is given its work, by place; emptied to end them.
    instances: Vec<UnboundedSender<GivenOf<S>>>,
    /// The stream each instance has, by place.
    has: Vec<Option<Cover>>,
    /// The places of the instances with nothing to do.
    free: Vec<usize>,
    /// How many instances are not over.
    alive: usize,
    lost: Arc<AtomicUsize>,
    /// Who waits for it to owe nothing.
    asking: Vec<oneshot::Sender<u64>>,
}

/// Tells how the component ended, however the dispatcher's task does: dropped
/// by the executor included.
struct Ending<S: Step> {
    /// The dispatcher, and who is told; none once they were.
    open: Option<(Dispatcher<S>, oneshot::Sender<Stopped>)>,
    dropped: bool,
}

impl<S: Step> Ending<S> {
    /// Run until no instance is left, which a stop comes to once nothing is
    /// accepted and unanswered.
    async fn run(mut self) {
        if let Some((dispatcher, _)) = &mut self.open {
            while dispatcher.alive > 0 {
                dispatcher.give();
                std::future::poll_fn(|cx| dispatcher.heard(cx)).await;
            }
        }
        self.dropped = false;
    }
}

impl<S: Step> Drop for Ending<S> {
    fn drop(&mut self) {
        let Some((dispatcher, end)) = self.open.take() else {
            return;
        };
        if self.dropped {
            dispatcher.lost.fetch_add(1, Ordering::AcqRel);
        }
        // Refused only when nobody waits for the stop.
        let _ = end.send(dispatcher.stopped());
    }
}

/// What a dispatcher is made of, beside its channels.
pub(super) struct Parts<S> {
    pub(super) component: String,
    pub(super) step: Arc<S>,
    pub(super) waiting: usize,
    pub(super) events: Follower,
    pub(super) time: Arc<dyn Time>,
    pub(super) lost: Arc<AtomicUsize>,
}

impl<S: Step> Dispatcher<S> {
    pub(super) fn new(
        parts: Parts<S>,
        inbox: UnboundedReceiver<MessageOf<S>>,
        notes: UnboundedReceiver<Note>,
        instances: Vec<UnboundedSender<GivenOf<S>>>,
    ) -> Self {
        let count = instances.len();
        Dispatcher {
            component: parts.component,
            step: parts.step,
            lanes: Lanes::new(),
            rounds: Rounds::default(),
            holds: Holds::new(parts.time),
            waiting: parts.waiting,
            inbox,
            closed: false,
            notes,
            noted: Vec::new(),
            events: parts.events,
            instances,
            has: vec![None; count],
            // Taken from the end: the first place first.
            free: (0..count).rev().collect(),
            alive: count,
            lost: parts.lost,
            asking: Vec::new(),
        }
    }

    /// The dispatcher's task, which tells `end` how the component ended. The
    /// guard is made here, not at the first poll, so a task dropped unpolled
    /// tells it too.
    pub(super) fn run(self, end: oneshot::Sender<Stopped>) -> impl Future<Output = ()> {
        let ending = Ending {
            open: Some((self, end)),
            dropped: true,
        };
        ending.run()
    }

    /// How it ended. What it was sent and told of and has not heard is owed
    /// as well; a call it was sent is answered by being dropped.
    fn stopped(mut self) -> Stopped {
        let cx = &mut Context::from_waker(Waker::noop());
        self.inbox.close();
        loop {
            match received(&mut self.inbox, cx) {
                Some(Some(Message::Told(touched))) => {
                    self.notice(touched);
                }
                Some(Some(_)) => {}
                Some(None) => break,
                // Another thread is within its send, which was let in before
                // the close: a few instructions from being here.
                None => std::thread::yield_now(),
            }
        }
        self.told(cx);
        Stopped {
            unhandled: self.lanes.unhandled(),
            lost: self.lost.load(Ordering::Acquire),
        }
    }

    /// Give each free instance what is next, while there is something; and
    /// end the instances once a stop has nothing left for them.
    fn give(&mut self) {
        while let Some(place) = self.free.pop() {
            let Some(work) = self.lanes.next() else {
                self.free.push(place);
                break;
            };
            self.give_to(place, work);
        }
        if self.lanes.is_empty() && !self.rounds.open {
            let turns = self.lanes.turns();
            for ask in self.asking.drain(..) {
                // Refused only when who asked has left.
                let _ = ask.send(turns);
            }
        }
        if self.closed && self.free.len() == self.alive {
            self.instances.clear();
        }
    }

    fn give_to(&mut self, place: usize, given: GivenOf<S>) {
        let stream = match &given {
            Work::Book(behind) | Work::Call { behind, .. } => &behind.stream,
        };
        self.has[place] = Some(stream.clone());
        // Refused only by an instance that is over, whose note of it, on its
        // way, puts the stream back.
        let _ = self.instances[place].unbounded_send(given);
    }

    /// Take in everything there is to hear; ready once there was something. The
    /// instances' notes are taken first and acted on last: whatever was asked or
    /// told while a step ran is then known when the step's end is. But an instance
    /// that is over is given nothing from here on.
    fn heard(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        while let Some(Some(note)) = received(&mut self.notes, cx) {
            if let Note::Over { place, .. } = note {
                self.free.retain(|free| *free != place);
            }
            self.noted.push(note);
        }
        let mut heard = !self.noted.is_empty();
        while !self.closed {
            let Some(message) = received(&mut self.inbox, cx) else {
                break;
            };
            match message {
                Some(message) => self.asked(message, cx),
                None => self.close(),
            }
            heard = true;
        }
        heard |= self.told(cx);
        for note in std::mem::take(&mut self.noted) {
            self.ended(note);
        }
        for stream in self.holds.over(cx) {
            self.lanes.over(&stream);
            heard = true;
        }
        if heard {
            return Poll::Ready(());
        }
        Poll::Pending
    }

    /// Take in the streams told of; whether there were any.
    fn told(&mut self, cx: &mut Context<'_>) -> bool {
        let Poll::Ready(touched) = pin!(self.events.next()).poll(cx) else {
            return false;
        };
        for one in touched {
            self.notice(one);
        }
        true
    }

    /// Take in one stream told of, if the component wants it: whether it does. One that panics
    /// when asked is told: nothing is lost, and its step is where a panic is
    /// kept.
    fn notice(&mut self, touched: Touched) -> bool {
        let wants = || self.step.wants(&touched.stream);
        let wants = catch_unwind(AssertUnwindSafe(wants)).unwrap_or(true);
        if wants {
            self.step.told(&touched);
            self.rounds.told(&touched.stream);
            self.lanes.notice(touched);
        }
        wants
    }

    /// Take in the `streams` of a round, those that the component wants. One that waits
    /// here already, for a turn or for its hold to end, is not the round's.
    fn round(&mut self, streams: Vec<Touched>, done: oneshot::Sender<More>) {
        let of_it = streams.into_iter().filter_map(|touched| {
            let stream = touched.stream.clone();
            let waited = self.lanes.has(&stream);
            (self.notice(touched) && !waited).then_some(stream)
        });
        let of_it = of_it.collect();
        self.rounds.begin(of_it, done);
    }

    fn ended(&mut self, note: Note) {
        match note {
            Note::Free { place, how } => {
                self.free.push(place);
                let Some(stream) = self.has[place].take() else {
                    return;
                };
                match how {
                    Some(how) => self.finished(stream, how),
                    None => self.lanes.abandoned(&stream),
                }
            }
            Note::Over { place, dropped } => self.over(place, dropped),
        }
    }

    fn finished(&mut self, stream: Cover, how: Outcome) {
        let mut how = self.rounds.had_turn(&stream, how);
        if let Outcome::Stopped { let_go, error } = &how {
            let step = &self.step;
            self.lanes.sift(&stream, |call| {
                let Some(answer) = step.stopped(&call.request, let_go, error) else {
                    return Some(call);
                };
                // Refused only when the caller has left.
                let _ = call.reply.send(Ok(answer));
                None
            });
            if step.awaited(&stream, let_go) {
                how = Outcome::Parked;
            }
        }
        self.lanes.finished(&stream, how.clone());
        match how {
            Outcome::Held { after, .. } => self.holds.hold(stream, after),
            Outcome::At { .. } | Outcome::Parked | Outcome::Stopped { .. } => {
                self.holds.end(&stream);
            }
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

    fn asked(&mut self, message: MessageOf<S>, cx: &mut Context<'_>) {
        match message {
            Message::Call { stream, call } => self.called(stream, call, cx),
            Message::Left { stream } => self.lanes.withdraw(&stream, Call::left),
            Message::Told(touched) => {
                self.notice(touched);
            }
            Message::Round { streams, done } => self.round(streams, done),
            Message::Open(open) => self.rounds.open = open,
            Message::Quiet(ask) => self.asking.push(ask),
        }
    }

    /// Take `call` if it can start at once or there is room for it to wait;
    /// else answer it busy. A call that will start on an instance which is free by a
    /// note not acted on yet needs no room, this one or any before it. What came
    /// before it is given out first, so an instance still free then has nothing else
    /// to do. The commits of the moment are taken in after that and before the call:
    /// one that committed and then calls has its call find the events, and no book of
    /// them before it.
    fn called(&mut self, stream: Cover, call: CallOf<S>, cx: &mut Context<'_>) {
        self.give();
        self.told(cx);
        let starts = !self.free.is_empty() && !self.lanes.is_taken(&stream);
        let starting = self.lanes.starting(&stream, &self.having_ended());
        if starts || self.lanes.waiting() < self.waiting.saturating_add(starting) {
            let owes = self.step.owes(&call.request);
            self.lanes.call(stream, owes, call);
            self.give();
        } else {
            let busy = refusal(&self.component, AngzarrReason::ComponentBusy);
            // Refused only when the caller has left.
            let _ = call.reply.send(Err(busy));
        }
    }

    /// The stream of each instance that is free by a note not acted on yet.
    fn having_ended(&self) -> Vec<&Cover> {
        let ended = self.noted.iter().filter_map(|note| match note {
            Note::Free { place, .. } => self.has[*place].as_ref(),
            Note::Over { .. } => None,
        });
        ended.collect()
    }

    fn close(&mut self) {
        self.closed = true;
        self.asking.clear();
        self.rounds.close();
        self.lanes.close();
    }
}

/// What `channel` holds next: none, nothing yet (`cx` is woken when there
/// is); an empty some, it is closed and drained.
pub(super) fn received<T>(
    channel: &mut UnboundedReceiver<T>,
    cx: &mut Context<'_>,
) -> Option<Option<T>> {
    match pin!(channel.recv()).poll(cx) {
        Poll::Ready(received) => Some(received.ok()),
        Poll::Pending => None,
    }
}
