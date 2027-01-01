//! What the kernel makes of the time that its host gives it.

use std::sync::Arc;
use std::time::Duration;

use crate::toys::prelude::*;
use crate::toys::{command, cover, deletes, registry, Account, AccountCmd, Edit as _};
use crate::{BoxFuture, Kernel, Payload as _, Settings, Time, Timestamp, WireTime};

/// A host's clock that reads nanoseconds, as the system's does.
struct Fine;

/// What [`Fine`] reads.
const FINE: i64 = 40_123_456_789;

impl Time for Fine {
    fn sleep(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn now(&self) -> Timestamp {
        Timestamp::from_nanosecond(FINE.into()).expect("in range")
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// Why: an aggregate in Rust notes the time of its event, a policy in Python hands it
/// on, and Python's times have no nanoseconds: the alarm of a deadline came back with
/// another time than was noted, and was taken for an old one, without a word. So no
/// event is recorded at a time that one of the languages cannot hold, whether the
/// kernel read the host's clock or the host's call said when it is.
#[test]
fn what_is_recorded_has_whole_microseconds() {
    let registry = Arc::new(registry());
    let kernel = Kernel::new(Settings::new(registry).time_with(Arc::new(Fine)));
    let (store, stream) = (MemoryStore::new(), cover("account", 1));
    let times = || -> Vec<_> {
        let pages = pages(&store, &stream).into_iter();
        pages
            .map(|page| page.meta.expect("meta").recorded_at)
            .collect()
    };
    let whole = Timestamp::from_microsecond(FINE / 1_000).expect("in range");
    let whole = Some(WireTime::of(whole));

    let open = command(stream.clone(), AccountCmd::Open.into_any()).id(1);
    let handled = kernel.handle::<Account, _>(&store, open, Fine.now());
    handled.ready().expect("opened");
    assert_eq!(times(), [whole], "when the caller said that it is");

    deletes(&kernel, &store, &stream, 1).ready();
    assert_eq!(times(), [whole], "when the kernel read that it is");
}
