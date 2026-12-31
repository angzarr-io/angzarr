//! An application reads its aggregates' states, and decides from them,
//! through the App alone.

use std::sync::Arc;

use angzarr_embedded::markup::{pack_message, AggregateRoot};
use angzarr_embedded::testing::block_on_ready;
use angzarr_embedded::v1::Uuid;
use angzarr_embedded::{
    Aggregate as _, Answer, Failure, Kernel, KernelError, Settings, State as _,
};
use angzarr_ports::memory::MemoryStore;

use crate::app::door_tests::{of_the_store, stopped_for};
use crate::stores::tests::Opening;
use crate::tally::{add, adding, registry, stream, Added, Tally, TallyCommand, TallyEvent, NOW};
use crate::App;

/// The command id `n`.
fn id(n: u128) -> Uuid {
    Uuid::from_bytes(n.to_be_bytes())
}

/// An App of the tally over a new store, `adds` made to it: each a root, a
/// command id and how many ones.
async fn counting(adds: &[(u128, u128, u32)]) -> App<Arc<MemoryStore>> {
    let app = App::builder(
        Arc::new(MemoryStore::new()),
        registry(),
        crate::TokioTime::new(),
    )
    .spawn_on(crate::counted::current())
    .start()
    .await
    .expect("it starts");
    for (root, id, times) in adds {
        let added = app.handle(add(*root, *id, *times)).await;
        added.expect("handled");
    }
    app
}

/// WHY: a caller that shows or checks a stream's state before it acts needs
/// the state as a command would find it, and the head it holds at. A stream
/// nobody wrote to is a fresh state, never a failure.
#[tokio::test]
async fn a_stream_is_loaded_as_it_stands_with_its_head() {
    let app = counting(&[(1, 1, 2), (1, 2, 1)]).await;
    let (loaded, head) = app.load::<Tally>(&stream(1)).await.expect("loaded");
    assert_eq!((loaded.state().n, head), (3, 3));
    let (fresh, head) = app.load::<Tally>(&stream(2)).await.expect("loaded");
    assert_eq!((fresh.state().n, head), (0, 0), "nobody wrote to it");
}

/// A tally's root, as it is generated.
struct TallyRoot(Uuid);

impl AggregateRoot for TallyRoot {
    type Event = TallyEvent;

    const AGGREGATE: &'static str = crate::tally::AGGREGATE;

    fn of(uuid: Uuid) -> Self {
        TallyRoot(uuid)
    }

    fn uuid(&self) -> &Uuid {
        &self.0
    }
}

/// WHY: an author who shows a stream's history had to take pages apart, and to
/// decode each by hand. Named by its root, it is read as its aggregate's own
/// events, each with its place; one that nobody wrote to has none.
#[tokio::test]
async fn a_stream_is_read_as_its_aggregates_own_events() {
    let app = counting(&[(1, 1, 2), (1, 2, 1), (2, 3, 1)]).await;
    let root = |n| TallyRoot(stream(n).root.expect("a root"));
    let events = app.read_stream(&root(1)).await.expect("read");
    let read: Vec<_> = (events.iter())
        .map(|event| (event.sequence(), event.command_id().clone()))
        .collect();
    assert_eq!(read, [(0, id(1)), (1, id(1)), (2, id(2))]);
    let TallyEvent::Added(Added { n, .. }) = events[0].event();
    assert_eq!(*n, 1);
    assert!(app.read_stream(&root(9)).await.expect("read").is_empty());
}

/// WHY: a history with an event left out is a wrong history, and nobody would
/// know. So an event that the aggregate's type does not read fails the reading,
/// as a standard error, which `?` takes on in any function that an author writes.
#[tokio::test]
async fn an_event_that_cannot_be_read_fails_the_reading() {
    let app = counting(&[(1, 1, 1)]).await;
    let mut pages = app.events(&stream(1)).await.expect("read");
    pages[0].body = Some(angzarr_embedded::v1::event_page::Body::Event(pack_message(
        adding(1, 1, 1),
    )));
    let read = || -> Result<usize, Box<dyn std::error::Error>> {
        Ok(angzarr_embedded::decode_events::<TallyEvent>(&stream(1), &pages)?.len())
    };
    let refused = read().expect_err("a command is no event");
    let refused = refused.downcast_ref::<KernelError>();
    assert!(
        matches!(refused, Some(KernelError::Unreadable { .. })),
        "{refused:?}"
    );
}

/// WHY: after a delete a stream's history starts with angzarr's own mark, which is no
/// event of the aggregate's: taken for one, a deleted stream could never be read again.
#[tokio::test]
async fn a_deleted_stream_is_read_from_after_its_delete() {
    let app = counting(&[(1, 1, 2)]).await;
    let mut pages = app.events(&stream(1)).await.expect("read");
    pages[0] = angzarr_ports::tombstone::page(0, Default::default());
    let events = angzarr_embedded::decode_events::<TallyEvent>(&stream(1), &pages);
    let read: Vec<_> = (events.expect("read").iter())
        .map(|event| event.sequence())
        .collect();
    assert_eq!(read, [1]);
}

/// WHY: a command made from a state must be decided on that state. One the
/// stream moved past is shaped again from what it is now: sent as first
/// shaped, it would double a count that is no longer there.
#[tokio::test]
async fn a_command_is_shaped_again_from_a_stream_that_moved() {
    let app = counting(&[(1, 1, 2)]).await;
    let store = app.store().clone();
    let elsewhere = Kernel::new(Settings::new(registry()));
    let mut seen = Vec::new();
    let double = |state: &Tally| {
        seen.push(state.n);
        if seen.len() == 1 {
            let one = elsewhere.handle_any(&store, add(1, 9, 1), NOW);
            block_on_ready(one).expect("another writer's");
        }
        (Some(TallyCommand::Add(adding(1, state.n, 1))), state.n)
    };
    let (answer, shaped) = (app.handle_shaped::<Tally, _, _>(&stream(1), id(8), double))
        .await
        .expect("handled");
    assert!(matches!(answer, Some(Answer::Accepted(_))), "{answer:?}");
    assert_eq!((seen.as_slice(), shaped), ([2, 3].as_slice(), 3));
    let (loaded, _) = app.load::<Tally>(&stream(1)).await.unwrap();
    assert_eq!(loaded.state().n, 6);
}

/// WHY: a caller that finds nothing to do sends nothing, and still has what
/// it learnt from the state.
#[tokio::test]
async fn a_shape_that_makes_no_command_sends_none() {
    let app = counting(&[(1, 1, 2)]).await;
    let none = |state: &Tally| (None::<TallyCommand>, state.n);
    let (answer, seen) = (app.handle_shaped::<Tally, _, _>(&stream(1), id(8), none))
        .await
        .expect("nothing to refuse");
    assert!(answer.is_none(), "{answer:?}");
    assert_eq!(seen, 2);
    let events = app.events(&stream(1)).await.unwrap();
    assert_eq!(events.len(), 2, "nothing was sent");
}

/// WHY: a store that crossed a schema is held to what it folded to before,
/// stream by stream: one left out would hide the damage.
#[tokio::test]
async fn every_stream_is_folded_with_its_head_and_state() {
    let app = counting(&[(1, 1, 2), (2, 2, 1)]).await;
    let digest = app.fold_digest::<Tally>().await.expect("folded");
    let folded: Vec<_> = (digest.into_iter())
        .map(|one| (one.cover, one.head, one.state))
        .collect();
    let count = |n| {
        Tally { n }
            .snapshot()
            .map(|count| angzarr_embedded::pack(&count))
    };
    assert_eq!(folded, [(stream(1), 2, count(2)), (stream(2), 1, count(1))]);
}

/// WHY: a state read once the application has stopped is about its aggregate, and
/// says so: never about the store that is not opened for it.
#[tokio::test]
async fn a_state_not_read_for_a_stop_names_its_aggregate() {
    let app = App::builder(Opening::default(), registry(), crate::TokioTime::new())
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("it starts");
    app.shutdown(std::time::Duration::ZERO).await;
    let (key, asked) = (&"b".to_string(), stream(1));
    let tally = [("name", Tally::NAME), ("aggregate", Tally::NAME)];
    let loaded = app.load_in::<Tally>(key, &asked).await;
    stopped_for(of_the_store(loaded), &tally);
    let none = |state: &Tally| (None::<TallyCommand>, state.n);
    let shaped = app.handle_shaped_in::<Tally, _, _>(key, &asked, id(8), none);
    match shaped.await.map(drop) {
        Err(Failure::Kernel(failure)) => stopped_for(of_the_store::<()>(Err(failure)), &tally),
        other => panic!("{other:?}"),
    }
    let folded = app.fold_digest_in::<Tally>(key).await;
    stopped_for(of_the_store(folded), &tally);
}
