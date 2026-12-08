//! The subscriber's half of a REMOTE PROJECTOR: a projector registered with
//! the writer's kernel whose fold runs here, in another process.
//! `docs/design/remote-tail.md`
//! is the design and `tests/` is the contract it must meet.
//!
//! The writer pushes each committed book at its projector step, down a
//! gRPC stream, within this subscriber's credit
//! (`RemoteProjectorService.Follow`); it never waits for a subscriber. This
//! crate is what the subscriber runs:
//!
//! - `RemoteProjectorTransport`: angzarr-bus's push `Transport` over
//!   `Follow`, opened at the subscriber's marks (`Opening::marks`, which
//!   the bus reads from the subscription's tracker, wherever it keeps
//!   them). The bus (`Hub`) on top of it is unchanged: its gap recovery and
//!   catch-up read the writer's store through `RemoteStore`'s `EventRead`
//!   (`GetEvents`, `ListStreams`), and it de-duplicates by stream sequence.
//! - `RemoteStore`: `EventRead` over `EventQueryService.GetEvents` and
//!   `ListStreams`, behind the writer's bearer gate. It writes nothing.

mod remote;
mod transport;

pub use remote::{Bearer, RemoteStore};
pub use transport::RemoteProjectorTransport;
