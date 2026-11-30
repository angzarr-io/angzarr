//! A shared remote projector (`Arc<T>`) is the projector it shares.

use std::sync::{Arc, Mutex};

use angzarr_proto::v1::EventBook;

use super::RemoteProjector;

#[derive(Default)]
struct Tap {
    seen: Mutex<Vec<u64>>,
}

impl RemoteProjector for Tap {
    fn name(&self) -> &str {
        "tap"
    }

    fn publish(&self, book: &EventBook) {
        self.seen.lock().unwrap().push(book.next_sequence);
    }
}

/// Why: the registry takes the projector by value, and the writer keeps the
/// hub it serves: the shared handle must answer the name and pass each book
/// to the one projector.
#[test]
fn a_shared_projector_names_and_publishes_as_the_projector_does() {
    let shared = Arc::new(Tap::default());
    assert_eq!(RemoteProjector::name(&shared), "tap");
    let book = EventBook {
        next_sequence: 7,
        ..EventBook::default()
    };
    RemoteProjector::publish(&shared, &book);
    assert_eq!(*shared.seen.lock().unwrap(), [7]);
}
