//! The pipeline's rules, runtime-free (pipeline.md): what a coordinator
//! judges an input and its answer by, stated once so every runtime judges
//! alike. angzarr-embedded's kernel judges by them; the distributed
//! coordinators are to. Pure: no store, no transport, no async; each rule
//! judges plain inputs (type names, sequences, a conflict mode) or a
//! component's declarations behind [`Declarations`].
//!
//! - [`judge`]: a command's expected sequence against its stream's head
//!   ([optimistic concurrency]),
//!   under its command's [`ConflictMode`](angzarr_proto::v1::ConflictMode)
//!   and the window cap, else its [`mismatch`]; [`commuting`]: a stale COMMUTATIVE command's
//!   answered events against its window ([conflict detection]).
//! - [`DEFAULT_WINDOW_CAP`] and [`DEFAULT_RACE_RUNS`]: the caps a runtime
//!   judges by unless told otherwise.
//! - [`Declarations`]: what a component's descriptor declares; [`refusal`],
//!   [`events`] and [`output`]: an answer against them (a typed refusal, the
//!   events recorded, a policy's output).
//! - [`hops`]: a handler's message against the limit of its chain, which is
//!   [`DEFAULT_MAX_HOPS`] unless told otherwise ([hop count]).
//!
//! A rule's failure is a [`Verdict`]: the spec's reason key and its args,
//! which the runtime answers as its own error under that key. The keys and
//! their messages are the spec's, so no rule adds to this crate's catalog.
//!
//! [optimistic concurrency]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#optimistic-concurrency
//! [hop count]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#hop-count
//! [conflict detection]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#conflict-detection

mod caps;
mod conflict;
mod declared;
mod hops;
mod verdict;

#[cfg(test)]
#[path = "rules/support.test.rs"]
mod support;

pub use caps::{DEFAULT_RACE_RUNS, DEFAULT_WINDOW_CAP};
pub use conflict::{commuting, distinct, judge, mismatch};
pub use declared::{events, output, refusal, Declarations};
pub use hops::{hops, DEFAULT_MAX_HOPS};
pub use verdict::Verdict;
