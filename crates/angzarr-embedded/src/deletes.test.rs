//! A stream's delete, through the kernel: what the mark says, and what is left.

use std::sync::Arc;

use crate::toys::prelude::*;
use crate::toys::{at, cover, opened, registry, sref};
use crate::{Failure, Kernel, KernelError, Malformed, Settings};

/// The account 1 with its two events, and a kernel over `settings`' of them.
fn kept(settings: impl FnOnce(Settings) -> Settings) -> (MemoryStore, Kernel) {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    (store, Kernel::new(settings(Settings::new(registry))))
}

/// Why (editions are parked, ruling 440): nothing is there of a trial, and
/// "0 removed" would say that it is gone. In every build.
#[test]
fn a_purge_of_a_stream_of_an_edition_is_refused() {
    let (store, kernel) = kept(|settings| settings);
    let edition = "what-if".to_string();
    let stream = crate::v1::Cover {
        edition: Some(edition.clone()),
        ..cover("account", 1)
    };
    let purged = kernel.purge(&store, sref(&stream), 0, &at(40)).ready();
    let unknown = Malformed::UnknownEdition { edition };
    assert_eq!(
        purged,
        Err(Failure::Kernel(KernelError::Malformed(unknown)))
    );
}

#[cfg(feature = "purge")]
mod deleted {
    use super::*;
    use crate::v1::{event_meta::Causation, EventMeta, RequestCause};

    /// Why (C-2280): whoever finds a stream gone asks who had it deleted, and
    /// when. The application's own purge is a request of its own: the mark names
    /// it as its cause, carries it as its correlation, and names no version of
    /// the business logic, which decided nothing.
    #[test]
    fn the_mark_says_what_the_delete_was_asked_by_and_when() {
        let (store, kernel) = kept(|settings| settings);
        let stream = cover("account", 1);
        let sampled = at(40);
        let purged = kernel.purge(&store, sref(&stream), 2, &sampled).ready();
        assert_eq!(purged, Ok(2));
        let request = || Some(sampled.command_id.clone());
        let meta = EventMeta {
            causation: Some(Causation::Request(RequestCause {
                request_id: request(),
            })),
            correlation_id: request(),
            recorded_at: Some(sampled.now),
            rules_version: String::new(),
        };
        let mark = angzarr_ports::tombstone::page(2, meta);
        assert_eq!(pages(&store, &stream), [mark]);
    }

    /// Why (EventMeta.recorded_at): a stream's times never go back, whatever the
    /// clock of the one who deletes it reads.
    #[test]
    fn the_mark_is_recorded_no_earlier_than_the_event_before_it() {
        let (store, kernel) = kept(|settings| settings);
        let stream = cover("account", 1);
        let times = || {
            let last = pages(&store, &stream).pop().expect("an event");
            last.meta.expect("meta").recorded_at
        };
        let last = times();
        let purged = kernel.purge(&store, sref(&stream), 2, &at(-5)).ready();
        assert_eq!(purged, Ok(2));
        assert_eq!(times(), last);
    }

    /// Why (the bus's "Deletes"): a state kept in memory is made of the events
    /// that were to go, and a broker's readers are told of the delete as of any
    /// event.
    #[test]
    fn what_memory_kept_of_the_stream_goes_and_the_mark_is_published() {
        let cache = crate::StateCache::new(64 * 1024);
        let published = Arc::new(Published::default());
        let (store, kernel) = kept(|settings| {
            let settings = settings.state_cache(cache.clone());
            settings.publish_to(published.clone())
        });
        let stream = cover("account", 1);
        let state = angzarr_ports::contract::snapshot(1, "v2");
        cache.put(&stream, &state);
        let purged = kernel.purge(&store, sref(&stream), 2, &at(40)).ready();
        assert_eq!(purged, Ok(2));
        assert_eq!(cache.held(), 0);
        assert_eq!(
            *published.0.lock().unwrap(),
            [(stream, pages(&store, &cover("account", 1)))]
        );
    }

    /// A broker that keeps what it is given.
    #[derive(Default)]
    struct Published(std::sync::Mutex<Vec<(crate::v1::Cover, Vec<crate::v1::EventPage>)>>);

    impl angzarr_bus::Publish for Published {
        type Error = crate::toys::BrokerDown;

        fn publish<'a>(
            &'a self,
            stream: &'a crate::v1::Cover,
            pages: &'a [angzarr_ports::Page],
        ) -> impl std::future::Future<Output = Result<(), Self::Error>> + angzarr_ports::MaybeSend + 'a
        {
            let pages = pages
                .iter()
                .map(|page| page.encoded(&angzarr_ports::Opaque));
            let pages: Result<Vec<_>, _> = pages.collect();
            let published = (stream.clone(), pages.expect("encoded"));
            self.0.lock().unwrap().push(published);
            std::future::ready(Ok(()))
        }
    }
}
