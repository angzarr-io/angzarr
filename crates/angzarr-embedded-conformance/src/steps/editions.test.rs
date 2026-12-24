//! What nothing being written means: no aggregate's stream holds an event or
//! an edition's end that the givens did not write.

use angzarr_embedded::v1::{event_page, meta_event, Cover, MetaEvent};

use crate::tests::bind::{done, then, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// `cover` in `edition` (`None`: main).
pub(crate) fn in_edition(cover: &Cover, edition: Option<&str>) -> Cover {
    Cover {
        edition: edition.map(str::to_string),
        ..cover.clone()
    }
}

/// Whether `page` is an aggregate event (not a meta-event).
fn is_event(page: &angzarr_embedded::v1::EventPage) -> bool {
    matches!(page.body, Some(event_page::Body::Event(_)))
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[then(
    r#"^nothing is written(?: in edition "([\w-]+)")?$"#,
    |w, c| {
        nothing_written(w, c.arg(0));
        done()
    },
)];

fn nothing_written(w: &mut Coordinator, _edition: String) {
    for aggregate in w.aggregates.keys().cloned().collect::<Vec<_>>() {
        for cover in w.store_covers(&aggregate) {
            let own: Vec<_> = (w.persisted(&cover).into_iter())
                .filter(|page| is_event(page) || is_ended(page))
                .collect();
            assert!(own.is_empty(), "{cover:?}: {own:?}");
        }
    }
}

/// Whether `page` holds an `EditionEnded` in its meta-event arm.
fn is_ended(page: &angzarr_embedded::v1::EventPage) -> bool {
    matches!(
        &page.body,
        Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Ended(_))
        }))
    )
}
