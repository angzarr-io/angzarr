//! store_transfer.feature's imports that are refused (C-1816), by
//! angzarr-store-transfer, into the store of the scenario's App.

use angzarr_embedded::angzarr_ports::angzarr_proto::Any;
use angzarr_embedded::angzarr_ports::coded_diagnostic::{Arg, Diagnostic as _};
use angzarr_embedded::angzarr_ports::{EventStore, ListStreams, StreamRef, Uuid, Write};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{event_page, EventPage, Sequence};
use angzarr_store_transfer::{descriptor_pool, export, import};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// An import of a scenario's: what is imported, where to, and its refusal.
#[derive(Default)]
pub(crate) struct Transfer {
    export: Vec<u8>,
    before: Vec<EventPage>,
    refused: Option<(String, String)>,
}

/// The stream that both stores speak of.
const ORDER: StreamRef<'static> = StreamRef::main("order", Uuid::from_u128(1));

/// An event of [`ORDER`], of a type that the export's own descriptors name.
fn page(sequence: u64) -> EventPage {
    let event = Any {
        type_url: "/io.angzarr.v1.FactOrigin".to_string(),
        value: Default::default(),
    };
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(event)),
        ..EventPage::default()
    }
}

/// `pages`, written to `store`.
async fn holds(store: &impl EventStore, pages: &[EventPage]) {
    let write = Write::append("order", ORDER, 0, pages);
    store.write(write).await.expect("written");
}

/// What `store` holds of [`ORDER`].
async fn held(store: &impl EventStore) -> Vec<EventPage> {
    store.read(ORDER, 0, None).await.expect("read").pages
}

/// The export of a store of two events, as `named`.
async fn exported(named: &str) -> Vec<u8> {
    let source = MemoryStore::new();
    holds(&source, &[page(0), page(1)]).await;
    let pool = descriptor_pool(&[]).expect("angzarr's own descriptors");
    let mut whole = Vec::new();
    export(&source, &pool, &mut whole).await.expect("exported");
    match named {
        "a whole export" => whole,
        // In the middle of a line, as a copy that was interrupted leaves it.
        "an export that was cut short" => whole[..whole.len() - 20].to_vec(),
        _ => {
            let text = String::from_utf8(whole).expect("JSON");
            let (header, rest) = text.split_once('\n').expect("a header");
            let (before, _) = header.split_once("\"schema_version\":").expect("it");
            format!("{before}\"schema_version\":1}}}}\n{rest}").into_bytes()
        }
    }
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r"^(a whole export|an export that was cut short|an export from before the first release), and (a store that holds a single event|an empty store), SQLite$",
        |w, c| {
            let (named, target) = (c.arg::<String>(0), c.arg::<String>(1));
            Box::pin(async move {
                let export = exported(&named).await;
                let before = w.hosted().outside(|store| async move {
                    if target != "an empty store" {
                        holds(store, &[page(0)]).await;
                    }
                    held(store).await
                });
                w.apps.transfer = Transfer {
                    export,
                    before,
                    refused: None,
                };
            })
        },
    ),
    when(r"^it is imported into that store$", |w, _| {
        let export = std::mem::take(&mut w.apps.transfer.export);
        let pool = descriptor_pool(&[]).expect("angzarr's own descriptors");
        let landed = (w.hosted()).outside(|store| import(store, &pool, export.as_slice()));
        let refused = landed.expect_err("refused");
        let check = (refused.args().into_iter()).find(|(name, _)| *name == "check");
        let Some((_, Arg::Str(check))) = check else {
            panic!("it names what refused it: {refused}");
        };
        w.apps.transfer.refused = Some((refused.code().to_string(), check));
        done()
    }),
    then(
        r#"^the import is refused with reason (\w+), arg check "([\w-]+)"$"#,
        |w, c| {
            assert_eq!(w.apps.transfer.refused, Some((c.arg(0), c.arg(1))));
            done()
        },
    ),
    then(
        r"^the store holds what it held before, and nothing else$",
        |w, _| {
            let before = w.apps.transfer.before.clone();
            let hosted = w.hosted();
            assert_eq!(hosted.outside(held), before);
            let streams = hosted.outside(|store| store.list_streams(None));
            let streams = streams.expect("read");
            assert_eq!(streams.len(), usize::from(!before.is_empty()));
            done()
        },
    ),
];
