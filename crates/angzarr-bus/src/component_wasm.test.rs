//! A component whose step is not `Send`, checked by building: compiled into
//! the wasm32 library (`just wasm` builds this crate beneath
//! angzarr-embedded), not under `cfg(test)`, so a bound a browser's handles
//! cannot meet breaks that build.
//!
//! Why: in a browser, business code holds the page's handles, which are
//! neither `Send` nor `Sync`. Were a component's step, its requests, the
//! host's spawner or its time to need either there, no browser component
//! could run on tasks, and there is no other way of running one.

use std::cell::Cell;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::Arc;

use angzarr_ports::{BoxFuture, CommitSignal, Spawn, Time, Touched};
use angzarr_proto::v1::Cover;

use super::{start, Answered, Asked, Behind, Deadline, Limits, Outcome, Step};

/// A page's handle, as business code holds one.
struct Page {
    clicks: Rc<Cell<u32>>,
}

impl Step for Page {
    type Request = Rc<u32>;
    type Response = Rc<u32>;

    fn wants(&self, _: &Cover) -> bool {
        true
    }

    fn hand(&self, behind: Behind) -> BoxFuture<'_, Outcome> {
        let clicks = Rc::clone(&self.clicks);
        Box::pin(async move {
            clicks.set(clicks.get() + 1);
            Outcome::At {
                next: behind.head,
                more: false,
            }
        })
    }

    fn call(&self, asked: Asked<Rc<u32>>) -> BoxFuture<'_, Answered<Rc<u32>>> {
        let clicks = Rc::clone(&self.clicks);
        Box::pin(async move {
            clicks.set(clicks.get() + *asked.request);
            Answered {
                answer: Ok(asked.request),
                outcome: None,
            }
        })
    }
}

/// Started on a browser's spawner and time, called, and stopped.
const _: fn(&dyn Spawn, Arc<dyn Time>) = |spawn, time| {
    let page = Page {
        clicks: Rc::default(),
    };
    let limits = Limits {
        instances: NonZeroUsize::MIN,
        waiting: 1,
    };
    let events = CommitSignal::new().follow();
    let running = start("page", Arc::new(page), events, limits, spawn, time);
    let client = running.client();
    let notices = running.notices();
    spawn.spawn(Box::pin(async move {
        let _ = client
            .call(Cover::default(), Rc::new(1), Deadline::NONE)
            .await;
        let stream = Cover::default();
        let _ = notices.tell(Touched { stream, head: 1 });
        let _ = running.stop().await;
    }));
};
