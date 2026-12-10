//! A marked-up projector's one instance on the projector port
//! ([`Projected`]): taken out while a dispatch runs it, it must always come
//! back, and a dispatch waiting for it must sleep until it does.

use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use angzarr_router::router::ProjectorHandler as _;

use super::{AsyncProjector, Projected, Projecting, ProjectionContext, TypeName};
use crate::toys::AccountEvent;
use crate::v1::{event_page, EventBook, EventPage};
use crate::Payload as _;

/// A projector whose handler waits until its gate is open, counting what
/// it projected.
struct Gated {
    open: Arc<AtomicBool>,
    projected: Arc<AtomicUsize>,
}

impl AsyncProjector for Gated {
    const NAME: &'static str = "gated";
    const SOURCES: &'static [&'static str] = &["account"];
    const PROJECTS: &'static [TypeName] = &[];

    fn project<'a>(
        &'a mut self,
        _: &'a prost_types::Any,
        _: &'a ProjectionContext,
    ) -> Option<Projecting<'a>> {
        let (open, projected) = (self.open.clone(), self.projected.clone());
        Some(Box::pin(std::future::poll_fn(move |_| {
            if !open.load(Ordering::SeqCst) {
                return Poll::Pending;
            }
            projected.fetch_add(1, Ordering::SeqCst);
            Poll::Ready(Ok(()))
        })))
    }
}

/// A waker counting its wakes.
#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// A [`Gated`] projector on the port, its gate, and its count.
fn gated() -> (Projected<Gated>, Arc<AtomicBool>, Arc<AtomicUsize>) {
    let (open, projected) = (Arc::default(), Arc::default());
    let projector = Gated {
        open: Arc::clone(&open),
        projected: Arc::clone(&projected),
    };
    (Projected::new(projector), open, projected)
}

/// One account event, as a dispatch hands it.
fn request() -> crate::angzarr_router::cpb::ProjectRequest {
    crate::angzarr_router::cpb::ProjectRequest {
        events: Some(EventBook {
            cover: Some(crate::toys::cover("account", 1)),
            pages: vec![EventPage {
                sequence: Some(crate::v1::Sequence::at(0)),
                body: Some(event_page::Body::Event(AccountEvent::Opened.to_any())),
                meta: None,
            }],
            ..EventBook::default()
        }),
    }
}

/// A dispatch dropped while its projector runs (a SIMPLE call's deadline,
/// a caller that stopped waiting, a panic caught around it) must give the
/// one instance back: else every later dispatch waits for it forever.
#[test]
fn a_dispatch_dropped_mid_run_gives_the_instance_back() {
    let (handler, open, projected) = gated();
    let request = request();
    let noop = &mut Context::from_waker(Waker::noop());
    {
        let first = pin!(handler.dispatch(&request));
        assert!(first.poll(noop).is_pending(), "the gate is shut");
    }
    open.store(true, Ordering::SeqCst);
    let second = pin!(handler.dispatch(&request));
    let ran = second.poll(noop);
    assert!(
        matches!(ran, Poll::Ready(Ok(_))),
        "the next dispatch runs on the instance given back: {ran:?}"
    );
    assert_eq!(projected.load(Ordering::SeqCst), 1);
}

/// A dispatch waiting for the instance another runs sleeps: it is not
/// woken until the instance is back, so it never spins the executor, and
/// it is woken then.
#[test]
fn a_dispatch_waiting_for_the_instance_sleeps_until_it_is_back() {
    let (handler, open, projected) = gated();
    let request = request();
    let noop = &mut Context::from_waker(Waker::noop());
    let mut first = pin!(handler.dispatch(&request));
    assert!(first.as_mut().poll(noop).is_pending(), "the gate is shut");
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut second = pin!(handler.dispatch(&request));
    assert!(second
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    assert_eq!(wakes.0.load(Ordering::SeqCst), 0, "asleep, not spinning");

    open.store(true, Ordering::SeqCst);
    assert!(matches!(first.as_mut().poll(noop), Poll::Ready(Ok(_))));
    assert!(
        wakes.0.load(Ordering::SeqCst) > 0,
        "woken once the instance is back"
    );
    assert!(matches!(
        second.as_mut().poll(&mut Context::from_waker(&waker)),
        Poll::Ready(Ok(_))
    ));
    assert_eq!(projected.load(Ordering::SeqCst), 2);
}
