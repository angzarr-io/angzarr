use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::{event_page, Cover, EventMeta, EventPage, ReferenceBook};
use angzarr_proto::Any;

use super::{fact_of, fact_page, feed_line, target_line};
use crate::StreamRef;

fn root(line: &Cover) -> String {
    let root = line.root.as_ref().expect("a root");
    Uuid::try_from(root).expect("sixteen bytes").to_string()
}

/// Why (angzarr-project's `ingesters.md` §3): a line is found again by its name alone, in
/// every version and in a store that was brought into another. A root derived in another way
/// would have each feed begin again. The roots here were made outside this code, as the page
/// says.
#[test]
fn a_line_has_the_root_that_the_page_derives() {
    let feed = feed_line("ledger-feed", "orders").expect("a line");
    assert_eq!(feed.aggregate, "ledger-feed");
    assert_eq!(feed.edition, None);
    assert_eq!(root(&feed), "1040a6a1-4cd1-5e3f-a934-91908ff9028b");
    let target = StreamRef::main("account", Uuid::from_bytes([1; 16]));
    let of_target = target_line("ledger-feed", target).expect("a line");
    assert_eq!(root(&of_target), "6048f1c2-361d-5803-8e67-ab119d352a23");
}

/// Why: a feed's name is the author's, and may be what a line of no feed is named by. Two
/// lines on one root would take each other's numbers.
#[test]
fn a_feed_and_a_target_have_two_lines_whatever_the_feed_is_named() {
    let target = StreamRef::main("account", Uuid::from_bytes([1; 16]));
    let named = format!("stream:account:{}", target.root);
    let feed = feed_line("ledger-feed", &named).expect("a line");
    assert_ne!(feed, target_line("ledger-feed", target).expect("a line"));
}

/// Why: what an ingester sends is read back from its own buffer alone. A page that holds
/// anything else is damage, and is not taken for an empty fact.
#[test]
fn a_fact_is_read_from_the_page_that_was_made_of_it_and_from_no_other() {
    let fact = ReferenceBook {
        cover: Some(feed_line("ledger-feed", "orders").expect("a line")),
        ..ReferenceBook::default()
    };
    let page = fact_page("orders", fact.clone(), EventMeta::default());
    let kept = fact_of(&page).expect("it is one");
    assert_eq!((kept.feed.as_str(), kept.fact), ("orders", Some(fact)));
    assert_eq!(fact_of(&EventPage::default()), None);
    let Some(event_page::Body::Event(event)) = page.body else {
        panic!("a fact is kept as an event's body is");
    };
    let holding = |event| EventPage {
        body: Some(event_page::Body::Event(event)),
        ..EventPage::default()
    };
    let another = Any {
        type_url: "type.googleapis.com/shop.v1.Sold".to_string(),
        ..event.clone()
    };
    assert_eq!(fact_of(&holding(another)), None);
    let broken = Any {
        value: vec![0xff].into(),
        ..event
    };
    assert_eq!(fact_of(&holding(broken)), None);
}
