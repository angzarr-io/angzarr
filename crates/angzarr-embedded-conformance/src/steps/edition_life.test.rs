//! An edition's life as main sees it (decision 14.129): an edition ends
//! by an `EditionEnded` on each of its streams, which the event handlers
//! following them are handed, and its whole life, forked, written to and
//! ended, leaves every part of main as it was. A "following" projector is
//! a catch-up one, caught up after each step; main's parts are read from
//! the store and the projector's record, before and after.

use std::collections::BTreeMap;

use angzarr_embedded::angzarr_ports::{is_ended, Outbox as _, Processed as _};
use angzarr_embedded::testing::block_on_ready;
use angzarr_embedded::v1::{Cover, EventPage};
use cucumber::{given, then, when};
use prost::Message as _;

use crate::tests::editions::in_edition;
use crate::tests::policies::{reaction, reacts, Header};
use crate::tests::policy::Root;
use crate::tests::processed::{catches_up, Projected};
use crate::tests::world::Coordinator;

/// The policy an edition's life runs through: `player`'s PlayerReady
/// seats the player at table "t-1".
const SEATING: &str = "Seating";
/// The projector following both domains through an edition's life.
const BOARD: &str = "Board";

/// Main's parts, each as its bytes: what "byte-for-byte" compares.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct MainParts {
    by_part: BTreeMap<&'static str, Vec<Vec<u8>>>,
}

/// The parts the scenario names, by their name in it.
const PARTS: [&str; 4] = [
    "streams",
    "policy outbox entries",
    "policy and projector positions",
    "projections",
];

/// Every page of main's `covers`, encoded.
fn streams(w: &Coordinator, covers: &[Cover]) -> Vec<Vec<u8>> {
    (covers.iter())
        .flat_map(|cover| w.pages(cover))
        .map(|page| page.encode_to_vec())
        .collect()
}

/// Every outbox entry main's processing wrote: its id, origin and
/// message, encoded.
fn outbox(w: &Coordinator) -> Vec<Vec<u8>> {
    let pending = block_on_ready(w.store.pending(usize::MAX)).expect("the in-memory outbox");
    (pending.into_iter())
        .filter(|entry| entry.edition.is_none())
        .map(|entry| {
            let mut bytes = entry.id.to_string().into_bytes();
            bytes.extend(entry.origin.as_bytes());
            bytes.extend(entry.message.encode_to_vec());
            bytes
        })
        .collect()
}

/// Every position the policy and the projector hold on a main stream.
fn positions(w: &Coordinator) -> Vec<Vec<u8>> {
    [SEATING, BOARD]
        .iter()
        .flat_map(|handler| block_on_ready(w.store.processed(handler)).expect("the record"))
        .filter(|(cover, _)| cover.edition.is_none())
        .map(|(cover, next)| {
            let mut bytes = cover.encode_to_vec();
            bytes.extend(next.to_be_bytes());
            bytes
        })
        .collect()
}

/// What the projector projected of main: every page of a main stream it
/// was handed, encoded.
fn projections(w: &Coordinator) -> Vec<Vec<u8>> {
    let books = w.projectors[BOARD].books.lock().unwrap().clone();
    (books.into_iter())
        .filter(|book| book.cover.as_ref().is_some_and(|c| c.edition.is_none()))
        .flat_map(|book| book.pages)
        .map(|page| page.encode_to_vec())
        .collect()
}

/// Main's parts as they are now, the projector caught up first.
async fn main_parts(w: &mut Coordinator, covers: &[Cover]) -> MainParts {
    catches_up(w, BOARD.to_string()).await;
    let by_part = BTreeMap::from([
        (PARTS[0], streams(w, covers)),
        (PARTS[1], outbox(w)),
        (PARTS[2], positions(w)),
        (PARTS[3], projections(w)),
    ]);
    MainParts { by_part }
}

/// The streams the life is about, on main.
fn players_table(w: &Coordinator) -> Vec<Cover> {
    vec![w.cover("player", "p-1"), w.cover("table", "t-1")]
}

#[given(regex = r#"^a projector "(\w+)" following "([\w-]+)" events$"#)]
fn following(w: &mut Coordinator, name: String, domain: String) {
    w.domain(&domain);
    let projected = Projected {
        domains: vec![domain],
        ..Projected::default()
    };
    w.projectors.insert(name, projected);
}

#[then(
    regex = r#"^"(\w+)" is handed the EditionEnded of "([\w-]+)" "([\w-]+)" in edition "([\w-]+)", in the page's meta_event arm$"#
)]
async fn handed_ended(
    w: &mut Coordinator,
    name: String,
    domain: String,
    root: String,
    edition: String,
) {
    catches_up(w, name.clone()).await;
    let cover = in_edition(&w.cover(&domain, &root), Some(&edition));
    let books = w.projectors[&name].books.lock().unwrap().clone();
    let ended: Vec<&EventPage> = (books.iter())
        .filter(|book| book.cover.as_ref() == Some(&cover))
        .flat_map(|book| &book.pages)
        .filter(|page| is_ended(page))
        .collect();
    assert_eq!(ended.len(), 1, "{books:?}");
}

#[then("no aggregate is handed it")]
fn no_aggregate_handed(w: &mut Coordinator) {
    for domain in w.domains.keys().cloned().collect::<Vec<_>>() {
        for delivered in w.business(&domain).delivered() {
            let pages = delivered.history().map_or(&[][..], |h| &h.pages[..]);
            assert!(!pages.iter().any(is_ended), "{domain}: {delivered:?}");
        }
    }
}

/// The life's actors and main's history, as a running system has them:
/// the policy seating a ready player, the projector following both
/// domains, and the player made ready, then seated, on main.
async fn main_lived(w: &mut Coordinator) {
    let header = Header {
        name: SEATING.to_string(),
        input: "player".to_string(),
        output: "table".to_string(),
    };
    let seat = reaction(
        "PlayerReady",
        "table",
        "SeatPlayer",
        Root::Named("t-1".to_string()),
    );
    reacts(w, &header, seat);
    let projected = Projected {
        domains: vec!["player".to_string(), "table".to_string()],
        ..Projected::default()
    };
    w.projectors.insert(BOARD.to_string(), projected);
    let player = w.cover("player", "p-1");
    w.record(&player, "PlayerReady", None).await;
}

#[given(regex = r#"^a snapshot of main's (.+) for "player" "p-1" and "table" "t-1"$"#)]
async fn snapshot(w: &mut Coordinator, part: String) {
    assert!(PARTS.contains(&part.as_str()), "a part of main: {part}");
    main_lived(w).await;
    let covers = players_table(w);
    let parts = main_parts(w, &covers).await;
    assert!(
        !parts.by_part[PARTS[0]].is_empty() && !parts.by_part[PARTS[2]].is_empty(),
        "main has lived: {parts:?}"
    );
    w.main_parts = Some(parts);
}

#[when(
    regex = r#"^ForkStream forks "([\w-]+)" "([\w-]+)" and "([\w-]+)" "([\w-]+)" into edition "([\w-]+)"$"#
)]
fn forks_both(
    w: &mut Coordinator,
    d1: String,
    r1: String,
    d2: String,
    r2: String,
    edition: String,
) {
    w.begin();
    for (domain, root) in [(d1, r1), (d2, r2)] {
        let cover = in_edition(&w.cover(&domain, &root), Some(&edition));
        w.fork(&cover);
    }
}

#[when(
    regex = r#"^"player" "p-1" records PlayerReady in edition "([\w-]+)", and "table" "t-1" handles its SeatPlayer there$"#
)]
async fn lives_in_edition(w: &mut Coordinator, edition: String) {
    let player = in_edition(&w.cover("player", "p-1"), Some(&edition));
    w.record(&player, "PlayerReady", None).await;
    let table = in_edition(&w.cover("table", "t-1"), Some(&edition));
    let seated = w
        .business("table")
        .delivered()
        .iter()
        .any(|delivered| delivered.cover().as_ref() == Some(&table));
    assert!(seated, "the table handled its SeatPlayer in the edition");
}

#[then(regex = r"^main's (.+) are byte-for-byte unchanged$")]
async fn main_unchanged(w: &mut Coordinator, part: String) {
    let before = w.main_parts.clone().expect("a snapshot of main");
    let covers = players_table(w);
    let after = main_parts(w, &covers).await;
    assert_eq!(
        after.by_part[part.as_str()],
        before.by_part[part.as_str()],
        "{part}"
    );
}
