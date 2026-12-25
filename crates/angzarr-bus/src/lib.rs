//! What runs angzarr's components on tasks, and what hands events to its
//! event handlers, in one process or several.
//!
//! - [`component`] runs one component on tasks of its own, on the host's
//!   [`Spawn`](angzarr_ports::Spawn), reached by the streams written and by
//!   calls through a [`LocalClient`](component::LocalClient).
//! - [`event_hub`] decides what one event handler gets, in what order, and
//!   what waits: told by the store's commits and by any
//!   [`Feed`](event_hub::Feed), it hands each stream from the handler's
//!   position on, the events as they came and only the missing ones read, holds
//!   one that has to wait, and answers a feed's message once nothing of it can
//!   be lost.
//! - [`Publish`] puts committed events on a broker, for the feeds of other
//!   processes; [`event_hub::Publisher`] does so from the store, as a handler
//!   of the hub.
//! - [`Report`] is what a handler's host is told of its failures, [`Lost`]
//!   which failures are a store lost for good, and [`stop`] the signal that
//!   ends an attachment.
//!
//! The handlers are the implementation's: the generated `ProjectorService`
//! and `PolicyService` depend on this workspace, so nothing here names them.

pub mod component;
pub mod event_hub;

mod decode;
mod lost;
mod publish;
mod report;
mod retry;
mod scope;
mod stop;

pub use decode::DecodeOnce;
pub use lost::Lost;
pub use publish::Publish;
pub use report::{Failed, Fault, Outcome, Report};
pub(crate) use retry::RetryPolicy;
pub use scope::Scope;
pub use stop::{stop, Fired, Stop, StopHandle};

/// The host's time, which the hub waits on and draws its jitter from, and
/// the backoff curve its retries wait on.
pub use angzarr_ports::{Backoff, Time};
// The page a broker carries, and the codec a byte transport turns it into
// bytes and back with: a transport's crate names them here.
pub use angzarr_ports::{Codec, CodecError, Message, Opaque, Page, PageBody};
/// The diagnostic crate a failure's cause is.
pub use coded_diagnostic;

/// This crate's en-US messages, its name first: what an edge's catalog
/// embeds to render its diagnostics.
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);
