# angzarr-embedded

A small, deterministic event-sourcing engine on angzarr's wire types:
angzarr inside your application's process. It has no clock, and nothing specific
to any application. Its dependencies are rust-support's coded-diagnostic (for its errors, re-exported
as `angzarr_embedded::coded_diagnostic`), angzarr's wire
types (angzarr-proto, with prost and prost-types), which the kernel,
`angzarr_embedded`, operates on directly, angzarr-ports, angzarr-router,
angzarr-coordinator-base, angzarr-bus and `tracing`; angzarr-proto's build reads the spec from the
`angzarr-project` git package and runs `protoc`.
Each is re-exported at the root (`angzarr_embedded::angzarr_proto`,
`angzarr_ports`, `coded_diagnostic`, `angzarr_router`, `angzarr_bus`), so an application
pins none of them itself. It names no store: whoever has one, as angzarr-app has
angzarr-store-sqlite, hands it in.

The registry's projectors, policies and reactors run on
tasks of their own (`EventHandlers`), each on angzarr-bus's hub, told of a
stream by every commit, its events with it. The store is read only where events
are missing between.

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

## An ingester

An **ingester** brings what an outside source tells, a bank's feed or a webhook, in as
facts. Its program is the application's own, in whatever form: angzarr calls nothing of
it. So the host registers its descriptor alone, before the start, and makes the generated
client of it over the running application:

```rust
use angzarr_embedded::GeneratedDescriptors as _;

registry.described_ingester(descriptors::DESCRIPTORS.descriptor("bank-feed")?)?;
// App::builder(store, registry, time) as above, and then:
let app = Arc::new(app);
let bank = BankFeedClient::new(app.ingester("bank-feed")?);
bank.record_paid(order).cents(100).send("nl:1").await?; // Ok: it is saved
```

An id names one fact among all that the ingester hands in; what else to know of it is said
at the generated `send`. In its author's tests `testing::Intake` stands for the
application. In a pod of its own the program makes the same client over
`angzarr_component_serve::coordinator`.

## The model

- An **aggregate** declares its state, commands, facts, events, rejections and
  rules: **decide** turns a command into events (or a rejection, a
  `Diagnostic` with a stable code and named args) or a fact into events, and **apply** folds an event into the state. A state
  is always a fold of a stream, resumed from a snapshot at most.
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
up to the window cap), decode (upcast by type URL) and decide.
A command is answered accepted or refused with one of its declared
refusals; a fact is answered accepted, or its failure, and is never
dead-lettered.
See `docs/embedded/design/audit.md`.
