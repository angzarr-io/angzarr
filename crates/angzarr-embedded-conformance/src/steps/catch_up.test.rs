//! catch_up.feature: a catch-up projector joins without gap or duplicate.
//! angzarr-embedded's catch-up projector (`CatchUp`) has one path for both
//! halves: it reads its sources from the store past its positions, and is
//! stepped again for what commits after (`CatchUp::follow` steps it on each
//! commit), so the events it is handed live are read as its catch-up's
//! are, from its positions, marked only after it answers. A live event a
//! broker delivers again is the bus's: a projector served on the kernel's
//! bus (`angzarr_embedded::Bus`) over a transport that redelivers it.

use std::future::{poll_fn, Future as _};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{
    Body, Bus, Credit, Delivery, Feed, Following, Opening, OrderingKey, PullTransport, Pumped,
    Report, Scope, Settle, Subscription,
};
use angzarr_embedded::angzarr_router::router::DynProjectorHandler;
use angzarr_embedded::v1::{EventBook, EventPage};
use angzarr_embedded::{Host, StoreError};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::processed::catches_up;
use crate::tests::world::Coordinator;

/// Every book the projector `name` was handed, in order.
fn books(w: &Coordinator, name: &str) -> Vec<EventBook> {
    let projected = w.projectors.get(name).expect("the projector");
    projected.books.lock().unwrap().clone()
}

/// `name`, caught up, then `events` more committed to order `order`, then
/// stepped again, as its follow steps it on that commit.
async fn caught_up_then_live(w: &mut Coordinator, name: &str, order: &str, events: usize) {
    w.begin();
    catches_up(w, name.to_string()).await;
    let cover = w.cover("order", order);
    w.write(&cover, &vec!["Happened"; events]);
    catches_up(w, name.to_string()).await;
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    when(
        r#"^the coordinator starts "(\w+)" while order "([\w-]+)" commits the events at sequences (\d+) and (\d+)$"#,
        |w, c| {
            Box::pin(async move {
                starts_while_committing(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await
            })
        },
    ),
    given(r#"^"(\w+)" has processed nothing$"#, |w, c| {
        processed_nothing(w, c.arg(0));
        done()
    }),
    when(
        r"^the coordinator delivers the stored events at sequences 0 to (\d+) and then a live event at sequence (\d+)$",
        |w, c| Box::pin(async move { stored_then_live(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r#"^"(\w+)" is handed the events at sequences (\d+) to (\d+) of order "([\w-]+)", each exactly once, in sequence order$"#,
        |w, c| {
            handed_once_each(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(r"^it is handed no event below sequence (\d+)$", |w, c| {
        none_below(w, c.arg(0));
        done()
    }),
    then(
        r#"^every delivery "(\w+)" receives is a book of one stream's events, with the same fields filled, whichever path it came by$"#,
        |w, c| {
            same_shape(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^the bus delivers the event at sequence (\d+) of order "([\w-]+)" again$"#,
        |w, c| Box::pin(async move { delivers_again(w, c.arg(0), c.arg(1)).await }),
    ),
    then(r#"^"(\w+)" is not handed it$"#, |w, c| {
        not_handed_it(w, c.arg(0));
        done()
    }),
];

async fn starts_while_committing(w: &mut Coordinator, name: String, order: String, a: u64, b: u64) {
    let head = w.pages(&w.cover("order", &order)).len() as u64;
    assert_eq!((a, b), (head, head + 1), "the next two sequences");
    caught_up_then_live(w, &name, &order, 2).await;
}

fn processed_nothing(w: &mut Coordinator, name: String) {
    assert!(books(w, &name).is_empty());
}

async fn stored_then_live(w: &mut Coordinator, last: u64, live: u64) {
    assert_eq!(live, last + 1);
    let name = w.projectors.keys().next().expect("a projector").clone();
    let order = "0192a6b0-0000-7000-8000-000000000090";
    caught_up_then_live(w, &name, order, 1).await;
}

fn handed_once_each(w: &mut Coordinator, name: String, first: u64, last: u64, order: String) {
    let cover = w.cover("order", &order);
    let sequences: Vec<u64> = (books(w, &name).iter())
        .filter(|book| book.cover.as_ref() == Some(&cover))
        .flat_map(|book| book.pages.iter().map(EventPage::plain_sequence))
        .collect();
    assert_eq!(sequences, (first..=last).collect::<Vec<_>>());
}

fn none_below(w: &mut Coordinator, below: u64) {
    for name in w.projectors.keys().cloned().collect::<Vec<_>>() {
        let low: Vec<u64> = (books(w, &name).iter())
            .flat_map(|book| book.pages.iter().map(EventPage::plain_sequence))
            .filter(|sequence| *sequence < below)
            .collect();
        assert_eq!(low, [], "{name}");
    }
}

/// Which of a page's fields are filled.
fn filled(page: &EventPage) -> (bool, bool, bool) {
    (
        page.sequence.is_some(),
        page.body.is_some(),
        page.meta.is_some(),
    )
}

fn same_shape(w: &mut Coordinator, name: String) {
    let books = books(w, &name);
    assert!(books.len() >= 2, "a stored run and a live one: {books:?}");
    let shapes: Vec<_> = (books.iter())
        .flat_map(|book| book.pages.iter().map(filled))
        .collect();
    assert!(shapes.windows(2).all(|p| p[0] == p[1]), "{shapes:?}");
    for book in &books {
        assert!(book.cover.is_some(), "{book:?}");
        assert_eq!(book.cover, books[0].cover, "one stream's events");
    }
}

/// A broker redelivering one event of a stream, by reference, once: what
/// a live delivery the handler's position already passed looks like at the
/// handover. Every settlement it is given is kept; then it waits for
/// nothing more, as a broker with nothing to deliver does. Its clones
/// share it.
#[derive(Clone, Default)]
pub(crate) struct Again(Arc<Redelivery>);

#[derive(Default)]
pub(crate) struct Redelivery {
    delivery: Mutex<Option<Delivery>>,
    settled: Mutex<Vec<Settle>>,
}

impl Again {
    pub(crate) fn of(delivery: Delivery) -> Again {
        let again = Again::default();
        *again.0.delivery.lock().unwrap() = Some(delivery);
        again
    }

    pub(crate) fn settled(&self) -> Vec<Settle> {
        self.0.settled.lock().unwrap().clone()
    }
}

/// [`Again`]'s one feed.
pub(crate) struct AgainFeed<'t>(&'t Again);

impl PullTransport for Again {
    type Token = ();
    type Error = StoreError;
    type Feed<'t> = AgainFeed<'t>;

    async fn open<'t>(&'t self, _: Opening<'_>) -> Result<AgainFeed<'t>, StoreError> {
        Ok(AgainFeed(self))
    }
}

impl Feed for AgainFeed<'_> {
    type Token = ();
    type Error = StoreError;

    async fn next(&self) -> Result<((), Box<Delivery>), StoreError> {
        let taken = self.0 .0.delivery.lock().unwrap().take();
        match taken {
            Some(delivery) => Ok(((), Box::new(delivery))),
            None => std::future::pending().await,
        }
    }

    async fn settle(&self, _: (), settle: Settle) -> Result<(), StoreError> {
        self.0 .0.settled.lock().unwrap().push(settle);
        Ok(())
    }

    async fn close(self) -> Result<(), StoreError> {
        Ok(())
    }
}

/// How often the bus polls: never, here, since its transport is [`Again`].
pub(crate) const EVERY: Duration = Duration::from_millis(1);

/// `bus` served until `again` has settled its delivery, then stopped.
pub(crate) async fn served_until_settled<B: Bus>(bus: &mut B, again: &Again) {
    let (handle, stop) = angzarr_embedded::angzarr_bus::stop();
    let mut serving = pin!(bus.serve(stop, |_: &Report<'_>| {}));
    let mut fired = false;
    let served = poll_fn(|cx| {
        if let Poll::Ready(served) = serving.as_mut().poll(cx) {
            return Poll::Ready(served);
        }
        if !fired && !again.settled().is_empty() {
            fired = true;
            handle.fire();
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    })
    .await;
    assert!(served.is_ok(), "the bus served");
}

async fn delivers_again(w: &mut Coordinator, sequence: u64, order: String) {
    w.begin();
    let stream = w.cover("order", &order);
    let again = Again::of(Delivery {
        key: OrderingKey::of(&stream),
        stream,
        sequence,
        attempt: None,
        body: Body::Reference,
    });
    let (name, projected) = w.projectors.iter().next().expect("a projector");
    let projector: Box<dyn DynProjectorHandler> = Box::new(projected.recording(name));
    let registry = w.registry();
    let kernel = w.kernel(&registry);
    let clock = angzarr_embedded::Timestamp::default;
    let host = Host::new(
        &w.store,
        &kernel,
        &clock,
        &w.waits,
        EVERY,
        Following::FullScan,
    );
    let mut bus = angzarr_embedded::Bus::over(Pumped::new(again.clone()), host);
    let credit = Credit::new(NonZeroUsize::MIN);
    let subscription = Subscription::projector(Scope::aggregate("order"), credit, projector);
    bus.subscribe(subscription)
        .expect("the projector subscribes");
    served_until_settled(&mut bus, &again).await;
    assert_eq!(again.settled().len(), 1, "the bus settled the delivery");
}

fn not_handed_it(w: &mut Coordinator, name: String) {
    if let Some(nothing) = crate::tests::pm_events::manager_handed_nothing(w, &name) {
        assert!(nothing, "{name} is handed nothing");
        return;
    }
    assert_eq!(books(w, &name), [], "{name} is handed nothing");
}
