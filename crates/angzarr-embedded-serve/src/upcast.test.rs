//! [`AppUpcast`]: the table application's upcasters as the read engine's
//! port, driven as angzarr-reads drives it (angzarr-coordinator-base's
//! `upcast_pages`), and as a lone payload's driver would (`upcast_input`).

use angzarr_coordinator::angzarr_coordinator_base::{
    upcast_input, upcast_pages, Code, Input, Key, Upcast, UpcastError, Upcasted,
};
use angzarr_embedded::angzarr_router::cpb::{UpcastRequest, UpcastResponse};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::coded_diagnostic::{Diagnostic as _, Report};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{
    event_page, meta_event, Cover, EditionCreated, EventMeta, EventPage, MetaEvent, Sequence,
};
use angzarr_embedded::{pack, Any, UpcastPort, Upcaster};
use angzarr_embedded_host::OneStore;

use super::AppUpcast;
use crate::served::tests::{app_on, table_registry};

const AGGREGATE: &str = "table";
const SEATED_V1: &str = "test.table.v1.SeatedV1";
const SEATED: &str = "test.table.v1.Seated";
const GREETED: &str = "test.table.v1.Greeted";
const ARRIVED: &str = "test.table.v1.Arrived";

type TableUpcast = AppUpcast<OneStore<MemoryStore>>;

fn any(type_name: &str) -> Any {
    Any {
        type_url: format!("type.googleapis.com/{type_name}"),
        value: vec![7].into(),
    }
}

/// `payload` stored at `sequence`, with meta of its own.
fn stored(sequence: u64, payload: Any) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(payload)),
        meta: Some(EventMeta {
            rules_version: format!("table-{sequence}"),
            ..EventMeta::default()
        }),
    }
}

/// The event `type_name` stored at `sequence`.
fn event(sequence: u64, type_name: &str) -> EventPage {
    stored(sequence, any(type_name))
}

/// A framework meta-event at `sequence`.
fn created(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(EditionCreated { parent: None })),
        })),
        meta: None,
    }
}

/// `SeatedV1` to `Seated`, the payload's bytes kept.
fn seated(old: &Any) -> Result<Any, angzarr_embedded::UpcastError> {
    Ok(Any {
        type_url: old.type_url.replace(SEATED_V1, SEATED),
        value: old.value.clone(),
    })
}

/// A retired shape whose rule splits it: any message will do, and a
/// `Cover` is one this crate already has.
fn retired() -> Any {
    pack(&Cover::default())
}

/// The retired shape's parts, `Seated` then `Greeted` (decision 14.123).
fn halves(_retired: Cover) -> Result<Vec<Any>, Report> {
    Ok(vec![any(SEATED), any(GREETED)])
}

/// The table application, its payloads upcast in process by `upcaster`,
/// as the read half's port.
async fn upcast_by(upcaster: Upcaster) -> TableUpcast {
    let mut registry = table_registry();
    registry
        .upcast_with(AGGREGATE, upcaster)
        .expect("the upcaster registers");
    AppUpcast::new(app_on(MemoryStore::new(), registry).await)
}

fn table_upcaster() -> Upcaster {
    Upcaster::new("table-upcaster", AGGREGATE)
}

/// The table's upcaster bringing `SeatedV1` to `Seated`.
async fn seated_from_v1() -> TableUpcast {
    upcast_by(table_upcaster().on_event(SEATED_V1, &[SEATED], seated)).await
}

/// The table's upcaster splitting the retired shape in two.
async fn splitting() -> TableUpcast {
    upcast_by(table_upcaster().split::<Cover>(&[SEATED, GREETED], halves)).await
}

/// Why: a stored older shape must reach a remote reader in its current
/// shape (upcasting.md §2, C-0585): through the port, a `SeatedV1` page
/// comes out `Seated` in its place, with its sequence and meta, while a
/// current event and a meta-event come out as stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_page_of_an_old_shape_is_answered_in_its_current_one() {
    let port = seated_from_v1().await;
    let pages = [created(0), event(1, SEATED_V1), event(2, ARRIVED)];
    let read = upcast_pages(&port, AGGREGATE, &pages).await;
    let expected = [created(0), event(1, SEATED), event(2, ARRIVED)];
    assert_eq!(read.expect("upcast"), expected);
}

/// Why: the port answers by each page's sequence, never by position
/// (decision 14.96): every event keyed by its own page's sequence, and a
/// meta-event, which has no payload to upcast, not answered at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn each_event_is_answered_under_its_own_sequence() {
    let port = seated_from_v1().await;
    let pages = [event(4, ARRIVED), created(5), event(6, SEATED_V1)];
    let answered = port.upcast(AGGREGATE, Input::Pages(&pages)).await;
    let expected = [(4, ARRIVED), (6, SEATED)].map(|(at, type_name)| Upcasted {
        key: Key::Sequence(Sequence::at(at)),
        payload: any(type_name),
    });
    assert_eq!(answered.expect("answered"), expected);
}

/// Why: a split stored event reaches a reader as its parts, each its own
/// identity (decision 14.123): keyed (n, 0) with the count, then (n, 1),
/// and spliced by the driver into consecutive pages, each with the stored
/// event's meta.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_split_is_answered_as_its_parts() {
    let port = splitting().await;
    let pages = [stored(3, retired())];
    let read = upcast_pages(&port, AGGREGATE, &pages).await;
    let part = |sub, sub_count, type_name| EventPage {
        sequence: Some(Sequence {
            sequence: 3,
            sub,
            sub_count,
        }),
        ..event(3, type_name)
    };
    let expected = [part(0, Some(2), SEATED), part(1, None, GREETED)];
    assert_eq!(read.expect("upcast"), expected);
}

/// Why: the trait's other input, a command's or fact's lone payload, goes
/// through the same rules and is answered keyed no sequence, as the
/// driver requires; one no rule takes comes back as sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_lone_payload_is_upcast_and_keyed_no_sequence() {
    let port = seated_from_v1().await;
    let upcast = upcast_input(&port, AGGREGATE, &any(SEATED_V1)).await;
    assert_eq!(upcast.expect("upcast"), any(SEATED));
    let answered = port.upcast(AGGREGATE, Input::Lone(&any(ARRIVED))).await;
    let expected = [Upcasted {
        key: Key::NoSequence,
        payload: any(ARRIVED),
    }];
    assert_eq!(answered.expect("answered"), expected);
}

/// Why: a lone payload has no sequence to split under (decision 14.97):
/// its parts are answered as several, which the driver refuses as the
/// rule's bug rather than hand one part on as the payload.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_split_lone_payload_is_the_rules_bug() {
    let port = splitting().await;
    let refused = upcast_input(&port, AGGREGATE, &retired()).await;
    let coded = refused.expect_err("refused");
    assert_eq!(
        (coded.code, coded.key.as_str()),
        (Code::Internal, "angzarr-coordinator-base-upcast-rule")
    );
}

/// A sidecar's port, never described: the kernel counts it unreachable
/// and never calls it.
struct Undescribed;

impl UpcastPort for Undescribed {
    fn upcast<'a>(
        &'a self,
        _request: &'a UpcastRequest,
    ) -> BoxFuture<'a, Result<UpcastResponse, angzarr_embedded::UpcastError>> {
        panic!("an undescribed sidecar is never asked")
    }
}

/// Why: an upcaster that cannot be reached is transient: the reader is
/// answered unavailable, to retry, with the kernel's cause, and is never
/// handed the stored shape in its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn an_unreachable_upcaster_is_unavailable() {
    let mut registry = table_registry();
    registry
        .upcast_sidecar(AGGREGATE, "table-upcaster", Undescribed)
        .expect("the sidecar registers");
    let port = AppUpcast::new(app_on(MemoryStore::new(), registry).await);
    let pages = [event(0, SEATED_V1)];
    let answered = port.upcast(AGGREGATE, Input::Pages(&pages)).await;
    let Err(UpcastError::Unavailable { cause }) = answered else {
        panic!("{answered:?}")
    };
    assert_eq!(cause.code(), "angzarr-embedded-upcaster-undescribed");
}

/// Why: a rule that fails is the upcaster's bug, not a retry: answered
/// INTERNAL under the kernel's own code for it, as the command path
/// answers it, so a reader stops rather than skip the event.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_failing_rule_is_internal_under_its_own_code() {
    let failing = table_upcaster().on_event(SEATED_V1, &[SEATED], |_| {
        Err(angzarr_embedded::UpcastError::Rule {
            source: SEATED_V1.to_string(),
            error: Report::new("table-unseatable"),
        })
    });
    let port = upcast_by(failing).await;
    let pages = [event(0, SEATED_V1)];
    let refused = upcast_pages(&port, AGGREGATE, &pages).await;
    let coded = refused.expect_err("refused");
    assert_eq!(
        (coded.code, coded.key.as_str()),
        (Code::Internal, "angzarr-embedded-upcast-rule")
    );
}
