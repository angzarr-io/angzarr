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

The registry's projectors, policies and reactors run on
tasks of their own (`EventHandlers`), each on angzarr-bus's hub, told of a
stream by every commit and reading it from the store.

## Starting an application

An `App` (angzarr-embedded-host) is given its store, its components and its
time. angzarr has no clock and no timer of its own, so there is no default; on
tokio and the system's clock the time is `TokioTime::new()`:

```rust
let app = App::builder(store, registry, TokioTime::new())
    .spawn_on(Arc::new(TokioSpawn::current()))
    .start()
    .await?;
```

A host on another runtime, or with a clock of its own, implements `Time`
(angzarr-ports), four short methods, as its documentation shows. A time that
something else uses too is given as a clone or an `Arc`.

## The model

- A **aggregate** declares its state, commands, facts, events, rejections and
  rules: **decide** turns a command into events (or a rejection, a
  `Diagnostic` with a stable code and named args), **ingest** turns a fact
  into events, and **apply** folds an event into the state. No state is
  ever stored: every state is a fold of a stream, resumed from a snapshot
  at most.
- A stream is angzarr's: a `Cover` (aggregate, edition, root), its events
  `EventPage`s with angzarr's `EventMeta`, which the kernel stamps.
- A **policy** carries one aggregate's events into commands and facts for
  any stream, its own trigger's included; a command of its own that is
  refused comes back to its refusal callback.
- A **projector** builds a read model from committed events, one stream's
  book at a time: ONE port (the generated `ProjectorService`), run
  apart from the call that commits, its positions per stream, in the
  store or its own.
- angzarr-codegen's adapters implement the kernel traits for each
  component declared in its proto, over `markup`'s public functions.

One input (a command, `Kernel::handle`, or a fact, `Kernel::record`),
end to end, in angzarr's normative order: validate (`check`, its
provenance included), identify, load then deduplicate (by input id, on
the stream's events), judge a client's expected sequence by its
command's conflict mode (STRICT: anything but the head is ABORTED
`ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`, a status, never a refusal;
AGGREGATE_HANDLES and COMMUTATIVE: decided at the head with the window,
up to the window cap), decode (upcast by type URL) and decide or ingest.
A command is answered accepted or refused with one of its declared
refusals; a fact is answered accepted, or its failure, and is never
dead-lettered.
See `docs/embedded/design/audit.md`.
