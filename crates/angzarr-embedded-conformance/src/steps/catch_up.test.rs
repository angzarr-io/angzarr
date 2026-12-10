//! catch_up.feature: a catch-up projector joins without gap or duplicate.
//! angzarr-embedded's catch-up projector (`CatchUp`) has one path for both
//! halves: it reads its sources from the store past its positions, and is
//! stepped again for what commits after (`CatchUp::follow` steps it on each
//! commit), so the events it is handed live are read as its catch-up's
//! are, from its positions, marked only after it answers.

use cucumber::{given, then, when};

use angzarr_embedded::v1::{EventBook, EventPage};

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

#[when(
    regex = r#"^the coordinator starts "(\w+)" while order "([\w-]+)" commits the events at sequences (\d+) and (\d+)$"#
)]
async fn starts_while_committing(w: &mut Coordinator, name: String, order: String, a: u64, b: u64) {
    let head = w.pages(&w.cover("order", &order)).len() as u64;
    assert_eq!((a, b), (head, head + 1), "the next two sequences");
    caught_up_then_live(w, &name, &order, 2).await;
}

#[given(regex = r#"^"(\w+)" has processed nothing$"#)]
fn processed_nothing(w: &mut Coordinator, name: String) {
    assert!(books(w, &name).is_empty());
}

#[when(
    regex = r"^the coordinator delivers the stored events at sequences 0 to (\d+) and then a live event at sequence (\d+)$"
)]
async fn stored_then_live(w: &mut Coordinator, last: u64, live: u64) {
    assert_eq!(live, last + 1);
    let name = w.projectors.keys().next().expect("a projector").clone();
    let order = "0192a6b0-0000-7000-8000-000000000090";
    caught_up_then_live(w, &name, order, 1).await;
}

#[then(
    regex = r#"^"(\w+)" is handed the events at sequences (\d+) to (\d+) of order "([\w-]+)", each exactly once, in sequence order$"#
)]
fn handed_once_each(w: &mut Coordinator, name: String, first: u64, last: u64, order: String) {
    let cover = w.cover("order", &order);
    let sequences: Vec<u64> = (books(w, &name).iter())
        .filter(|book| book.cover.as_ref() == Some(&cover))
        .flat_map(|book| book.pages.iter().map(EventPage::plain_sequence))
        .collect();
    assert_eq!(sequences, (first..=last).collect::<Vec<_>>());
}

#[then(regex = r"^it is handed no event below sequence (\d+)$")]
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

#[then(
    regex = r#"^every delivery "(\w+)" receives is a book of one stream's events, with the same fields filled, whichever path it came by$"#
)]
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
