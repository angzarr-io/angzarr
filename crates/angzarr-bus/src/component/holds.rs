//! [`Holds`]: how long each held stream still waits, each on a sleep of its
//! own, made when it was held. A sleep is what passed, so a wall clock set
//! back moves none of them, and no hold is measured again because another
//! began or ended.

use std::collections::HashMap;
use std::sync::Arc;
use std::task::{Context, Wake, Waker};

use angzarr_ports::{BoxFuture, SignedDuration, Time, TimeLimit};
use angzarr_proto::v1::Cover;
use futures_channel::mpsc::{self, UnboundedReceiver, UnboundedSender};

use super::dispatcher::received;

/// Wakes the dispatcher for one stream's sleep, naming it, so that a wake
/// polls that sleep and not every other.
struct Ring {
    stream: Cover,
    bell: UnboundedSender<Cover>,
}

impl Wake for Ring {
    fn wake(self: Arc<Self>) {
        // Refused only once the dispatcher is gone, and the sleeps with it.
        let _ = self.bell.unbounded_send(self.stream.clone());
    }
}

/// A held stream's sleep, and the waker it is polled with.
struct Sleep {
    sleep: BoxFuture<'static, ()>,
    ring: Waker,
}

pub(super) struct Holds {
    time: Arc<dyn Time>,
    sleeps: HashMap<Cover, Sleep>,
    bell: UnboundedSender<Cover>,
    rung: UnboundedReceiver<Cover>,
}

impl Holds {
    pub(super) fn new(time: Arc<dyn Time>) -> Holds {
        let (bell, rung) = mpsc::unbounded();
        Holds {
            time,
            sleeps: HashMap::new(),
            bell,
            rung,
        }
    }

    /// Hold `stream` for `after`, in place of any hold it had.
    pub(super) fn hold(&mut self, stream: Cover, after: SignedDuration) {
        let time = Arc::clone(&self.time);
        let ring = Waker::from(Arc::new(Ring {
            stream: stream.clone(),
            bell: self.bell.clone(),
        }));
        // Its first poll, which starts the sleep, is `over`'s, this turn.
        ring.wake_by_ref();
        let sleep = Box::pin(async move { time.sleep(TimeLimit::from(after).into()).await });
        self.sleeps.insert(stream, Sleep { sleep, ring });
    }

    /// Nothing holds `stream` any more.
    pub(super) fn end(&mut self, stream: &Cover) {
        self.sleeps.remove(stream);
    }

    /// The streams whose hold is over; `cx` is woken when there are more.
    pub(super) fn over(&mut self, cx: &mut Context<'_>) -> Vec<Cover> {
        // All the rings first: a sleep that wakes itself as it is polled
        // rings for the next turn, not for ever in this one.
        let mut rung = Vec::new();
        while let Some(Some(stream)) = received(&mut self.rung, cx) {
            rung.push(stream);
        }
        rung.retain(|stream| self.is_over(stream));
        rung
    }

    /// Whether the hold on `stream` is over, and then it is forgotten. A
    /// ring of a sleep that is gone finds none, or the next one, not over.
    fn is_over(&mut self, stream: &Cover) -> bool {
        let Some(Sleep { sleep, ring }) = self.sleeps.get_mut(stream) else {
            return false;
        };
        let over = sleep.as_mut().poll(&mut Context::from_waker(ring));
        if over.is_ready() {
            self.sleeps.remove(stream);
        }
        over.is_ready()
    }
}

#[cfg(test)]
#[path = "holds.test.rs"]
mod tests;
