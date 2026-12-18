# angzarr-embedded

A small, deterministic event-sourcing engine on angzarr's wire types:
angzarr's **in-app runtime**, run inside your application's process (embedded
in your application, not on a microcontroller). For the distributed system,
see angzarr core, <https://github.com/angzarr-io/angzarr>. No clock and nothing specific to any application.
Its dependencies are rust-support's coded-diagnostic (for its errors, re-exported
as `angzarr_embedded::coded_diagnostic`), angzarr's wire
types (angzarr-proto, with prost and prost-types), which the kernel,
`angzarr_embedded`, operates on directly, angzarr-ports, angzarr-router,
angzarr-bus and `tracing`; angzarr-proto's build reads the spec from the
`angzarr-project` git package and runs `protoc`.
Each is re-exported at the root (`angzarr_embedded::angzarr_proto`,
`angzarr_ports`, `coded_diagnostic`, `angzarr_router`, `angzarr_bus`), and the shared
SQLite store too (`angzarr_embedded::angzarr_store_sqlite`) with the
`sqlite` feature, off by default, so an application pins none of them
itself.

The kernel also hosts angzarr core's bus (`Bus`, on a `Host`: the store, the
kernel, the host's `Time` and an optional push): it serves the registry's
projectors, policies and process managers from the store, over its own transport or any other
(`Bus::over`), held to angzarr-bus's conformance suite
(angzarr-project's `docs/design/bus-interface.md`).

## The model

- A **aggregate** declares its state, commands, facts, events, rejections and
  rules: **decide** turns a command into events (or a rejection, a
  `Diagnostic` with a stable code and named args), **ingest** turns a fact
  into events, and **apply** folds an event into the state. No state is
  ever stored: every state is a fold of a stream, resumed from a snapshot
  at most.
- A **process manager** handles events only, from one aggregate or
  several: it answers its own events, folded into its own state on its own
  stream, and the commands and facts it sends; a refusal of one it sent
  comes back to its one refusal callback (`ProcessManager`). Its rollback,
  each step paired in code with its undo, is `markup::Compensation`'s.
- A stream is angzarr's: a `Cover` (aggregate, edition, root), its events
  `EventPage`s with angzarr's `EventMeta`, which the kernel stamps.
- A **policy** carries one aggregate's events into another's commands.
- A **projector** builds a read model from committed events, one stream's
  book at a time: ONE port (angzarr-router's `ProjectorHandler`), run
  inline on each commit or caught up from the store (`CatchUp`), its
  positions per stream, held in memory or stored.
- angzarr-codegen's adapters implement the kernel traits for each
  component declared in its proto, over `markup`'s public functions.

One input (a command, `Kernel::handle`, or a fact, `Kernel::record`),
end to end, in angzarr's normative order: validate (`check`, its
provenance included), identify, load then deduplicate (by input id, on
the stream's events), judge a client command's expected sequence by its
conflict mode (STRICT: anything but the head is ABORTED
`ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`, a status, never a refusal;
AGGREGATE_HANDLES and COMMUTATIVE: decided at the head with the window,
up to the window cap), decode (upcast by type URL) and decide or ingest.
A command is answered accepted or refused with one of its declared
refusals; a fact is answered accepted, or its failure, and is never
dead-lettered.
See `docs/embedded/design/audit.md`.
