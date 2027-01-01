# The kernel: how one message is handled, and why

The kernel is `crates/angzarr-embedded`: it takes a command or a fact, asks the
business logic, and writes the events. This page gives the reasons behind its
design. What a function does and takes is in the crate's documentation, module
by module; what angzarr promises is in [the design pages](../../high-level-design.md),
first of all [Aggregates](../../intent/aggregates/aggregates-design.md).

The main reason for event sourcing here is **auditability**: each change says
when it was made, in which workflow, why (which command or fact, and what caused
that), and under which program version. Who made it is a security question, answered by a
log of the application's own, kept by the command's id: no event names a person.

## Layering

- **angzarr's wire types are the kernel's types.** It works on `v1::Cover`,
  `CommandBook`, `ReferenceBook`, `EventPage`, `EventMeta`, `Snapshot` and `Uuid`
  as the protos generate them. There is no parallel stream key, event id,
  metadata or UUID type, and so no mapping layer: a mapping is a second home for
  every value, and a place for the two to disagree. The price is a dependency on
  prost. The kernel's own types are what no message says, because they are
  execution: `Checked`, `Identified`, `Envelope`, `Stream`, `Registry`, `Kernel`.
- **The kernel does no input or output of its own**: no connection, clock, timer
  or random source. The store, the time (`Time`) and the executor (`Spawn`) are
  the host's. Without a time it runs on `Inert`, which waits for nothing, so a
  kernel with no host behaves the same on every target and in every run.
- **Business dispatch is angzarr-router's**, written once for every runtime:
  handlers, the fold, typed refusals. The kernel keeps the check, the ids,
  upcasting, deduplication, conflict modes, the check of declared refusals,
  snapshots, a policy's outputs, reads, writes and positions.
- **It is the in-process runtime.** Where it does otherwise than the
  specification's coordinators, the scenario that shows it has a tag with the
  reason: `crates/angzarr-embedded-conformance/src/tags.test.rs`. That is the one
  record. A difference found is a tag there, never a list here.
- **It builds for `wasm32-unknown-unknown`**, angzarr-proto included
  (`just wasm`).

## The pipeline

One message, in the specification's order (`docs/design/pipeline.md`). Each
step's result is all that the next step takes, so the order cannot be skipped or
changed:

```text
Input -check-> Checked -identify-> Identified -load, then deduplicate-> Duplicate { events }   (answered as it was)
                                                                    \-> Novel -judge the expected sequence, decide-> events, one write
```

1. **Check** (`check`): the book's form alone, with no knowledge of the
   business. It asks the `Catalog` whether the aggregate is registered. What
   comes out holds the required parts outside their `Option`s, so nothing after it
   unwraps one.
2. **Identify** (`Checked::identify`): the message's id, its correlation and its
   cause.
3. **Load, then deduplicate**: the snapshot and the events after it, then the
   lookup of the id among the stream's events.
4. **Judge the expected sequence** of a client's command, by the command's
   conflict mode.
5. **Decide**: the aggregate's `CommandHandlerService` is asked. The kernel checks
   the answer, stamps the events and writes them.

Why in this order:

- **The check comes before deduplication**, so a malformed copy of a command that
  was applied is still malformed.
- **The load comes before the lookup.** Under read-committed isolation, a lookup
  that ran first could miss an original that commits before the load, and the
  copy would append after the original's events with no conflict: applied twice.
  With the load first, such a commit is either found by the lookup, or makes this
  write fail on its expected sequence.
- **Deduplication comes before the expected sequence**, so a copy of an applied
  command is answered as the first was, although the stream has moved since.
- **Decoding comes after both**, so an unknown type is refused only where the
  command is new and current.

A reaction, what a policy or a reactor sends, is an ordinary message with
produced provenance. It takes the same steps, so an event handled again after a
crash changes nothing twice.

## Ids and deduplication

| What arrives | Its id | Its correlation |
|---|---|---|
| a client's command | as sent; without one it is refused | as sent, else the command's id |
| an outside system's fact | derived from its external id, or from the fields that its type marks as parts of its id (`ids::external_fact_id`, `ids::marked_fact_id`) | as sent, else the fact's id |
| what an event handler sends | derived from the event, the handler's name and the output's place (`ids::reaction_id`) | the event's |

"Was it applied already?" means: does the stream hold events whose cause has this
id? The id is written with the events, so the record of having applied a message
is atomic with its effects. There is no table of commands, no claim and no
expiry. The costs are accepted:

- **A decision that produced no events leaves nothing to find.** A copy of it is
  decided again, on the stream as it is then.
- **An id used for another command goes unnoticed**: it is answered with the first
  command's events. Payloads are not compared; a client makes a new id for each
  new command.

A handler's derived id names no version of its program. Events handled again
therefore find what the first run wrote, even where the handler would decide
otherwise now. **Repairs are new commands**, whose events follow the wrong ones:
history is never rewritten.

## Two writers

Calls to one stream are not queued. Two that run at once both load and both
decide; the store takes the first write and refuses the second
(`StoreError::Conflict`). A write to another stream is never a conflict.

The one that lost is loaded and decided again on the new state, up to
`OnRetryable::max_race_runs` runs, the first included, with a pause between them.
A command that names an expected sequence is judged again by its conflict mode:

- **STRICT**, the default: the stream has moved, so it is answered ABORTED
  `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`, and its handler is not asked again.
- **AGGREGATE_HANDLES**: the handler is given the window, the events from the
  expected sequence to the head, and settles it.
- **COMMUTATIVE**: decided on the current state, and accepted only where each
  event of the window is declared to commute with each event of the answer.

In every mode an expected sequence ahead of the head, or a window longer than
`Settings::window_cap` (1000 events), is the mismatch. A command that lost each of
its runs is answered ABORTED `ANGZARR_REASON_RETRY_CAP_EXHAUSTED`. Nothing of it
is kept: whoever sent it has it.

**Two processes on one store** take no lease. Both do the work, and the store
decides whose result stands: each append is conditional on the length that was
loaded, each position on the position that was read. Both may send a handler's outputs; the ids are derived, so the target
answers the second as it did the first. Each refusal for this is logged
(`angzarr_embedded::log::CONTENTION`).

## One write for each step

A step is one atomic write (`EventStore::write`): one stream's events at the
length that was loaded, with its snapshot when one is due; or an event handler's
position; or the dead letter of the event that it failed
on. Nothing is held open between a step's reads and its write, and there is no
unit of work over several streams.

A command's answer waits for its own step and for the projectors that it names,
nothing else. Policies, reactors and projectors run apart from the call
(`EventHandlers`), and their failures are never the caller's. What they do with an
event, in what order, and what a failure leaves behind is in
[Event handlers](../../intent/handlers/handlers-design.md) and
[The bus](../../intent/bus/bus-design.md).

## What an event says

The kernel stamps each event's `EventMeta`; business logic answers payloads only.

| Field | What it holds |
|---|---|
| `causation` | the direct cause: the command or the fact, its id and its provenance as sent. For a reaction the provenance names the event that set it off, so the store holds the whole chain |
| `correlation_id` | the message's; never unset |
| `recorded_at` | the instant of the call, in whole microseconds, never earlier than the stream's last event (whose time may be finer, if it was recorded so), so a read "as of" a time is a prefix |
| `program_version` | the version of the build that decided, in full |

- **Business time belongs in the payload**: a deadline, a draw's instant. The
  instant that an event is recorded at does not: `apply` reads it from the event's
  metadata, when it decides as when it replays.
- **A program version is the build's**, never a label chosen by hand: a crate's
  version, or what a child's descriptor says. An answer under another version than
  the registered one is the component's bug. Replay never reads it; it only decides
  which snapshots may be used, so a change of the program needs no migration.

## Upcasting

A payload's type is its version. The kernel brings each stored event and each
incoming message to its current type before anything is decided by it, through the
aggregate's one upcaster, in this process or beside it. Stored pages are never
rewritten. Only a payload whose type a rule takes is sent to an upcaster; the
others pass with no call. The upcaster's rules are held to the aggregate's current
types when it is described: one whose chain does not end in them is refused.

## Failures

A refusal is an answer, never an error: `Answer::Refused`, with one of the typed
refusals that its command declares. One that is not declared is the handler's bug.
Everything else is a failure, classed by its gRPC status alone, in one place
(`angzarr_coordinator_base::class`):

| Status | Class | What becomes of it |
|---|---|---|
| FAILED_PRECONDITION, INVALID_ARGUMENT, NOT_FOUND, ALREADY_EXISTS, OUT_OF_RANGE, PERMISSION_DENIED | the sender's | answered, never tried again |
| ABORTED | read again and decide again | answered at once to a caller. A handler never answers it: from one it is a bug |
| INTERNAL, UNKNOWN, DATA_LOSS | a bug | answered, or the event's dead letter, at once; an alert |
| UNIMPLEMENTED | a bug: no code is written for it | as INTERNAL |
| every other, UNAVAILABLE among them | may pass | tried again |

Trying again is always safe: it begins at the lookup.

- **A client's command or fact** that may pass is tried three times in all, 100 ms and then
  200 ms apart, each wait moved by up to a fifth at random (`OnRetryable`). Then the client
  is answered with the last failure, and nothing of its message is kept.
- **An event** that may pass is tried until it is handled, after 1 s first and then ever more
  slowly, at most every 10 minutes (`PAUSES`). Its handler's position stays before it. A crash
  over it is counted, and the 16th makes it a dead letter, or the number that
  `retry.dead_letter_after_crashes` says. After a message to a stream that is over the handler
  moves on ([Bus, *When it fails*](../../intent/bus/bus-design.md#when-it-fails)).

Logic that runs too long is given up as well: 30 seconds in an application
(`AppBuilder::logic_within`), no limit in a kernel that is given none.

Every error is a code with named arguments, never English
(`coded_diagnostic::Diagnostic`). A condition that the specification names has the
specification's key as its code.

## Snapshots and the state cache

A state offers itself with every answer (`State::snapshot`), and the kernel stores
one when the stream has gained enough events since the last, 100 unless the
application says otherwise (`SnapshotPolicy`). It is in the write of its events, so
it can never claim events that did not land. One too large for the store is left
out, and logged.

A stored snapshot is used only if its type and its program version are the registered
ones and it lies below the stream's head. Otherwise the stream is read from its
first event: a snapshot is an optimisation, never data, and none is ever migrated.

A host may give a memory budget for the latest states (`StateCache`). The events
after a cached state are always read from the store, so what another process wrote
is never missed.

## Kept open

Hash chaining is not built, and nothing here prevents it: stored pages are never
rewritten, upcasting happens on read, and the metadata is deterministic.
