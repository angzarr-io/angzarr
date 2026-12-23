# The audited kernel on angzarr's proto types: design

Status: **implemented** in `crates/angzarr-embedded/src/`, pinned by the tests
beside it (`*.test.rs`). It is angzarr-embedded's one kernel.

The wire contract is angzarr's protos on angzarr-project's spec line
(the `angzarr-project` package the root `Cargo.toml` pins): a command is a
`CommandBook`, a cover and ONE `CommandPage` (its payload, its id, its
correlation and its provenance: a client's, with an optional `Handling`, or
`Produced` by an event handler); a fact is a `ReferenceBook`, a cover and
ONE `FactPage` (its payload, its derived `fact_id`, its correlation and its
provenance: an outside system's `FactOrigin`, or `Produced`);
`EventMeta.causation` is the event's direct cause, a command
(`CommandCause`) or a fact (`FactCause`), each with its input's id and
provenance, so no event is caused by another event; one id per input,
deduplication on the events, no actor; a state is described by its
message's full name (`StateDescriptor.type_name`); a policy's output reaches
its destination as an ordinary input with produced provenance (decision
14.119); and the record in angzarr's `docs/design/audit-meta/`
(`decision-log.md`, `idempotency.md`). Where the
kernel and the coordinator contract part is recorded as tags, not here: see
[Where angzarr-embedded and angzarr part](#where-angzarr-embedded-and-angzarr-part).

**Causation is the direct cause** (angzarr decisions 13.1 and 13.3). An
event's `EventMeta.causation` names what produced it: its command
(`CommandCause`, a policy's included) or its fact (`FactCause`), each
with the input's id and its provenance as sent (without `Handling`, which
is never persisted). A policy's output names its trigger in its produced
provenance (`Produced.causation`, with the sending component and the
causation depth), which its events' cause copies: the store holds the
whole causation chain (decision 14.127). There is no re-run switch: a policy command's id never names a rules
version, so a re-run deduplicates, and repairs are new commands (decision
13.4; see [Re-runs](#re-runs)).

## Why

People choose event sourcing for different reasons; here the main reason is
**auditability**. Every change should answer when it was made, in which
workflow, why (which command, and what caused it), and under which rules.
Replay should reproduce exactly what was seen at the time. Who made it is a
security question, answered by a separate security log, not by the events.
An architectural review of the root kernel found gaps in exactly those
places:

| ID | Finding | Resolution here |
|---|---|---|
| A1 | `Envelope` holds only seq, cause and event: no when, no why. Consumers put metadata in the payload (hatpick's `Stamp`). | Every event carries angzarr's `EventMeta`, stamped by the kernel. Business code emits payloads only. [Metadata](#metadata) |
| A2 | `cause` is only within a stream; there is no correlation id. | Every event names its direct cause, its command or fact; a reaction names its trigger as its own causation; correlation is always set and kept through every policy step. [Identification](#step-2-identification), [Metadata](#metadata) |
| A3 | `Header.rules` is a free string replay never checks. | The rules version is the build's full version: registered, checked against every answer, stamped per event, and read only to choose which snapshots to offer. [Rules versions](#rules-versions) |
| A5 | `Header.schema` is unused; there is no upcasting. | A payload's type URL is its version. Old types are upcast by type URL, strictly, events at read and (discouraged) commands before decode. [Dispatch](#step-5-dispatch-through-angzarr-router) |
| A6 | Events emitted before a rejection stay in the `Stream`. | Decide is pure and stages its events; a rejection leaves nothing. |
| B1 | The old kernel's policy was a stateless saga with an undocumented target-contiguity invariant, its backlog replaying the source once per target. | One `Policy` trait and one registration list; every step committed on its own, with the policy's position on its source, and resumed by position. [Policies](#policies-and-the-chain) |
| B2 | `Projection::on` gets no stream identity or position. | A projector is handed one stream's book at a time: the cover, each page with its sequence and metadata, the stream's length. [Projectors](#projectors) |
| B6 | The store port is synchronous, whole-stream, `u64`-keyed; `read -> Option` hides I/O failure. | angzarr-ports' async ports over opaque pages keyed by stream, one atomic `write` per step with its positions, `read`, `find_command`, continuity checks; `StoreError` separates conflict, caller bug, unreadable and unavailable. [The store port](#the-store-port) |
| B8 | Kernel faults are folded into business rejections. | `Failure` keeps the rejection apart from malformed input, kernel faults and failures down the chain, each classified for recovery. [Errors](#errors-and-recovery) |

## Layering

```mermaid
flowchart TB
  subgraph angzarr-project
    P["io.angzarr.v1 protos<br/>(Cover, CommandBook, Handling, EventPage,<br/>EventMeta, EventRef, Snapshot, StateDescriptor, ReferenceBook)"]
  end
  AP["angzarr-proto<br/>(prost types, prost::Name, ids)"]
  P --> AP
  subgraph angzarr-embedded
    K["angzarr_embedded<br/>(kernel: check, coordinator, chain, upcaster, registry)"]
  end
  AP --> K
  subgraph hatpick
    E["hatpick-events<br/>(aggregates; prost payloads, versioned packages)"]
    S["hatpick-server<br/>(a Store over Postgres, Kernel::handle)"]
    E --> S
  end
  K --> E
  K --> S
```

- **angzarr owns the wire contract.** angzarr-embedded defines no wire schema of its
  own for the kernel's events: its types are angzarr-proto's.
- **angzarr-embedded operates on the proto types directly.** The kernel depends on
  angzarr-proto and handles `v1::Cover`, `CommandBook`, `ReferenceBook`,
  `EventPage`, `EventMeta`, `EventRef`, `Snapshot`, `Uuid`,
  `StateDescriptor` and `AngzarrDeadLetter` as generated. There is no
  parallel stream key, event id, book, metadata, provenance, origin or UUID
  type, and so no mapping layer. Dependency-freeness was given up for this,
  deliberately: a mapping layer is a second home for every value, and every
  second home is a place for the two to disagree.
- **The kernel is one crate.** Beside the pipeline it holds the `Payload`
  trait, `pack`, `type_name` and `Decoder`; the `Upcaster` (the in-process
  `UpcasterService`), for events and commands; the `Catalog`, the mirror of the
  `ComponentDescriptor`s registered, beside the `Registry`'s handlers; and
  the golden replay fixtures. The store port is opaque. The id helpers are
  angzarr-proto's own (`angzarr_proto::ids`, re-exported as
  `angzarr_embedded::ids`).
- **angzarr-embedded is the in-process runtime**, embedded in hatpick's server. Each
  step of a chain is one atomic write: one stream's events with the step's
  policy positions.
  hatpick calls angzarr-embedded directly, in process; a caller outside the
  process reaches the kernel only through angzarr-embedded-serve's
  coordinator edges, behind the application's `Gate`.
- **angzarr-embedded is not angzarr.** They share the protos, some code and their
  intents. Where the execution models differ, angzarr-embedded's choice is deliberate,
  and tagged on the contract scenario that shows it
  ([Where angzarr-embedded and angzarr part](#where-angzarr-embedded-and-angzarr-part)).
- **Storage is opaque**: the encoded page as written and the metadata as
  typed columns. Typed views are projections; in hatpick they are replayed
  on read.

## Design constraints

- **angzarr-embedded does no I/O** and keeps no infrastructure. Its failures
  say whether to retry (`Recovery`), and a retry is always safe (it starts
  at the deduplication lookup). The kernel retries a step's retryable
  failure itself, capped, then dead-letters it
  ([retrying](#retrying-capped-then-dead-lettered)); its timer and the
  jitter's randomness are the host's (`Time`), injected.
- **Pure and deterministic.** No clock, no randomness, no I/O and no
  hash-map iteration in the kernel (maps keyed by `Cover` are lookup only,
  since prost types have no ordering). The application samples the instant
  and mints the UUIDv7 a client's command without an id is given
  (`Sampled { now, command_id }`). UUIDv5 derivations are angzarr-proto's.
- **The kernel stays synchronous.** The only async parts are the async store
  port and the handler over it, with native `impl Future` in traits.
- **MSRV 1.96** (rust-support's coded-diagnostic and tidemark). **angzarr-embedded builds for
  `wasm32-unknown-unknown`**, angzarr-proto included; `just wasm` checks it.
- **Must not preclude hash chaining** (deferred). Stored pages are never
  rewritten; upcasting happens on read; metadata is deterministic; no
  personal data is in an event.

## The pipeline

One input, end to end, in angzarr's normative order
(docs/design/pipeline.md). Each step's output type is the next step's only
input, so the order cannot be skipped or reordered:

```text
Input ─check──▶ Checked ─identify──▶ Identified ─load, deduplicate (admit)──▶ Deduplicated
                                                         ├─ Duplicate { events }            (answer: DUPLICATE)
                                                         └─ Novel ─judge the expected sequence──▶ Contextual
                                                                     ─decide (router)──▶ stamped pages
```

1. **Validate** (`check`): business-blind, everything at once.
2. **Identify** (`Checked::identify`): the input's id, correlation,
   causation.
3. **Load, then admit** (`deduplicate`): the snapshot and events are
   loaded **first**, and an input to an edition stream not forked there is
   refused (`ANGZARR_REASON_EDITION_NOT_FORKED`); then the command id is
   looked up (`find_command`) and the kernel admits the input (decision
   14.42; the router admits nothing): deduplication by the events found
   (they are the answer), a process manager's start rule (below).
4. **Judge the expected sequence** (`load`): a command's expected
   sequence, when its client or the event handler that sent it names one, by
   its conflict mode (decisions 14.122 and 14.196):
   STRICT answers anything but the head ABORTED
   `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH` before business code;
   AGGREGATE_HANDLES and COMMUTATIVE read the window.
5. **Decide** (`decide`): a `HandleRequest` through the aggregate's router
   (its `CommandHandler`, `Handle`), whose handler decides a command, or a
   `RecordRequest` (`Record`), whose handler records a fact; the kernel
   checks the answer (a declared refusal, commuting pairs) and stamps the
   events it answers.

Steps 3 to 5 are the kernel's own (`pub(crate)`): the chain runs them, and
`Kernel::handle` (a command) and `Kernel::record` (a fact) are the entries.

**The load comes before the lookup**, so a concurrent commit of the same
command cannot slip between them (see *Races* below). **Deduplication
comes before the sequence check**, so a retry of an applied command whose
expected sequence is no longer the head is answered DUPLICATE, never
aborted. **Validation comes before deduplication**, so a malformed retry of
an applied command is still malformed. **Decoding comes after both**, so an
unknown command type is refused only for a command that is new and current.

## Step 1: one check

```rust
pub enum Input { Command(CommandBook), Fact(ReferenceBook) }
pub fn check(input: impl Into<Input>, catalog: &Catalog) -> Result<Checked, Malformed>;

impl Checked {
    pub fn cover(&self) -> &Cover;            pub fn aggregate(&self) -> &str;
    pub fn root(&self) -> &Uuid;              // present, 16 bytes
    pub fn edition(&self) -> Option<&str>;    // None: main; never Some("")
    pub fn body(&self) -> &Body;              // Command { payload, from: Client | Produced, expected_sequence } | Fact { payload, from: External | Produced }
    pub fn payload(&self) -> &Any;
    pub fn command_id(&self) -> Option<&Uuid>;       // the input's id as sent, 16 bytes if set
    pub fn correlation_id(&self) -> Option<&Uuid>;
    pub fn expected_sequence(&self) -> Option<u64>;  // a command's: a client's Handling, an event handler's output
    pub fn is_reaction(&self) -> bool;               // produced provenance
    pub fn identify(self, sampled: &Sampled) -> Identified;
}
```

`check` is **the one place an input is checked**, a command or a fact. It
takes the book apart once; what it returns holds the required parts
outside their prost `Option`s, so nothing downstream unwraps one. The
accessors that stay `Option` are the sender's genuine choices. `Body`
carries each arm's provenance: a fact's origin or producer is never
optional, and the expected sequence lives in the command's arm, so a fact
cannot name one: the proto has no place for it. A client states its own in
its Handling; one on the page itself, a produced command's place, is
malformed (`malformed-misplaced-expected-sequence`).

**Aggregate-blind.** `check` knows no aggregate's types. It asks the `Catalog`
only whether `cover.aggregate` is registered (here or remote) and whether it
is a process manager.

**Malformed**, in the order tried (the first that applies is the answer):
no cover; an unregistered aggregate; no root; a root that is not 16 bytes; a
set empty edition; no page; no provenance (a page with no provenance arm
is INVALID_ARGUMENT); no payload; a set id or correlation that is not 16
bytes; a produced input whose cause cannot derive an id (`BadCause`: no
cause, no stream or sequence, an empty edition or component); a produced
input without its id (`ProducedWithoutId`); an empty `external_id`; an
external fact whose `fact_id` is set to anything but its derivation
(`FactIdNotDerived`). **An empty `Handling` is unset**: the same as none.

**A reaction is an ordinary input.** The kernel's chain builds its
policies' outputs and refusal facts as `CommandBook`s and `ReferenceBook`s
with produced provenance (the trigger, the policy, the depth) and checks
them through the same `check` as a client's input. Who may claim
`produced` is the deployment's to enforce; angzarr-embedded needs no
authentication for it, since no one outside the process can send one.

## Step 2: identification

```rust
pub struct Sampled { pub now: Timestamp, pub command_id: Uuid }   // the application's v7

impl Identified {
    pub fn command_id(&self) -> &Uuid;            // the input's id: never absent
    pub fn correlation_id(&self) -> &Uuid;        // never absent
    pub fn produced(&self) -> Option<&Produced>;  // a reaction's provenance
    pub fn causation(&self) -> Option<&EventRef>; // a reaction's trigger
    pub fn component(&self) -> Option<&str>;      // a reaction's policy
    pub fn depth(&self) -> u32;                   // a reaction's causation depth
    pub fn arm(&self) -> Arm;                     // Command | Fact
    pub fn to_input(&self) -> Input;              // ids filled: the input as handled
    pub fn to_command(&self) -> Option<CommandBook>;  // a command's, for its dead letter
    // and the Checked accessors
}
```

| Kind | id | `correlation_id` | provenance |
|---|---|---|---|
| a client's command | as sent, else `Sampled::command_id` (a UUIDv7 the application minted) | as sent, else the command id (a process manager's root) | client, its `Handling` |
| an outside system's fact | `ids::external_fact_id(external_id)` (UUIDv5; a sent one must equal it) | as sent, else `ids::external_fact_correlation` (a process manager's root) | external, its `FactOrigin` |
| a reaction (command or fact) | `ids::reaction_id(trigger, component, index)` (UUIDv5), stamped by the chain | the trigger's | produced: the trigger's `EventRef`, the component, the trigger's depth + 1 |

`component` is the policy's component name, its descriptor's; `index` is the output's place among those
the trigger set off for that policy. A refusal fact's id is the refused
command's. Its events' causation copies the input's id and provenance.
Identification is infallible: the check
refused everything that could make it fail. Text forms of ids exist only
at display and input (`Display`/`FromStr` on `v1::Uuid`).

## Step 3: deduplication

**By `command_id`, on the events.** There is no key store, no claim, no
fingerprint and no commands table. "Already applied?" means "the addressed
stream holds events whose causation's `command_id` is this one":
`EventStore::find_command(stream, command_id)`, over a non-unique index on
(stream, command_id). On a hit the answer is `Handled::Duplicate` with those
events, in sequence order (angzarr's DUPLICATE), and nothing below runs.
Because the id is written with the events, the record of having applied a
command is atomic with its effects, with nothing else to keep consistent.
(KurrentDB deduplicates appends by event id the same way, and Equinox keeps
processed ids in the stream.)

**Accepted costs** (the first two are angzarr's decision 12.2, the same in
both runtimes; the third is angzarr-embedded's own, since a stream can be
purged where its store opts in (the `purge` feature, [the store port](#the-store-port))):

- **A decision that produced no events leaves nothing to find**, so a
  redelivery of it is decided again, against the stream as it is then
  (Equinox-style), and answered APPLIED. Pinned by
  `a_zero_event_decision_is_decided_again`.
- **A command id reused for a different command goes undetected**: it is
  answered DUPLICATE with the first command's events. Payloads are not
  fingerprinted; a client mints a new id for every new command.
- **Deduplication lasts as long as the stream.** There is no expiry or
  retention window, but a `purge` build with a store that opts in can purge a stream (see
  [the store port](#the-store-port)), and a purge deletes its command
  ids with its events. A command redelivered after its stream is purged
  finds nothing, so it is decided again against the stream as it is then;
  a creating command re-creates the stream, from sequence 0. An
  application that purges bounds this by purging only streams quiet for
  longer than any redelivery it expects to see. Pinned by
  `a_creating_command_redelivered_after_a_purge_creates_its_stream_again`.

Rejections leave nothing, so a rejected command's retry runs again. Each
reaction takes step 3 too (cheap, and uniform): a step run again after a
crash finds its own events and writes only its position, so a chain never
applies one command twice.

**Races.** Two deliveries of one command race on the append's sequence
check: one commits; the other's commit fails `StoreError::Conflict`
(`Recovery::Retry`). Run again with the same command id in a fresh unit of
work, it starts at step 3 and finds the winner's events. **This needs the
load before the lookup**, under READ COMMITTED: had the lookup run first, the
original could commit between it and the load, and the retry, finding
nothing and loading the new head, would append after the original's events
with no conflict: applied twice. Loading first, a commit after the load is
either seen by the lookup or makes this delivery's append fail its expected
head. Pinned by `a_retry_racing_its_original_commit_is_never_applied_twice`
(a store that lets a commit land after the first read).

**Same-stream concurrency is optimistic** (decision 14.45). Two inputs
to one stream at once both load and both decide; the store takes the
first write and refuses the second (`StoreError::Conflict`). Nothing
orders or locks streams: ordering is per stream only, and a write to
another stream is never a conflict. The loser is loaded and decided again
on the new head, for an outside caller as for a policy's step, under the
race re-run cap (`OnRetryable::max_race_runs`, a `NonZeroU32`: at least one
run, default 10, the first included; decision 14.84), with the retry
policy's backoff and jitter between runs, whatever `max_retries` says; its
handler runs once per run. There is no mode that hands a lost race back
unrun.

- **No expected sequence** (or a fact, or a reaction): the re-run decides
  on the current state, and commits if it wins.
- **A STRICT expected sequence**: the re-run's step 4 finds the head moved
  past it, and the command goes back to its caller ABORTED
  `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`, `actual` the new head; its
  handler is not run again: the caller decided against a version that is
  gone.
- **AGGREGATE_HANDLES**: the re-run hands the handler the widened window.
- **COMMUTATIVE**: the re-run decides at the new head and checks its pairs
  against the widened window again.

At the cap the kernel gives up, `KernelError::RetryCapExhausted` (args
`stream`, `attempts`, how many times business code ran, and `cap`), and
nothing is persisted: a caller waiting is answered ABORTED
`ANGZARR_REASON_RETRY_CAP_EXHAUSTED`, a transient race it re-reads and
resends, and its input is not dead-lettered (the caller holds it); a
policy's command is dead-lettered, and its position moves past its
trigger, the failure its destination's (decision 14.163); a policy's fact is never dead-lettered (decision
14.120): the step fails and the policy's position holds its trigger, so
the fact is sent again.

Pinned by `src/concurrency.test.rs`, which forces the race with a barrier
only the two first dispatches pass; by `src/races.test.rs`, whose
business code lands the other write through the store while it decides;
and by the injected conflicts of `an_outside_callers_lost_race_*`.

## Step 4: the expected sequence

```rust
pub(crate) struct Contextual {          // what the HandleRequest is built from
    command: Identified,
    current: Any,                       // the input's payload, upcast
    snapshot: Option<Snapshot>,
    pages: Vec<EventPage>,              // after the snapshot, to the head
    head: u64,
    last_recorded_at: Option<Timestamp>,
    conflict: ConflictMode,             // the command's, as its descriptor declares it
    window: Vec<EventPage>,             // from the expected sequence to the head, upcast
}
```

The **in-process coordinator** is the chain's steps 3 and 4, over the
store, business-blind like angzarr's: they see covers, pages and the
registry. There is no service and nothing is sent.

**The load.** The newest snapshot, if usable (its state's type is the
registered state's and its rules version compatible with the registered
one, [Snapshots](#snapshots); otherwise it is not offered and the stream
is replayed from 0, never migrated), then the events after it to the head.

**The conflict modes** (decision 14.122; angzarr's `pipeline.md` §5). A
command with no expected sequence and a fact are decided on the current
state. A command that names one, a client's (`Handling.expected_sequence`)
or an event handler's (`CommandPage.expected_sequence`, copied from its
output; decision 14.196), is judged by its conflict mode, the one its aggregate's descriptor
declares for its type (`CommandDescriptor.conflict`, from
`Aggregate::commands`; a command not listed is STRICT). Every answer here is
a status, never a refusal: ABORTED, the caller re-reads and decides
again. An event handler is told one thing whatever the mode, a
non-commuting window included: `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`,
which its refusal callback is handed as `RefusedCommand.moved`; the command
is neither sent again with that number nor dead-lettered.

- **STRICT** (unset): anything but the head is
  `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH` (args `expected`, `actual`),
  before anything is decoded and before business code.
- **AGGREGATE_HANDLES**: decided once at the head, on the head's state,
  the handler handed the window (`HandleRequest.window`: the stream's
  events from the expected sequence to the head, their event arm only,
  upcast; empty at the head), which it resolves.
- **COMMUTATIVE**: decided once at the head, handed no window; accepted
  only when every pair of a window event's type and an answered event's
  type is declared commuting (`EventDescriptor.commutes_with`, a
  declaration on either event of the pair counting for both, from
  `Aggregate::events`); otherwise
  `ANGZARR_REASON_CONFLICT_NOT_COMMUTATIVE` (args `window_event_types`,
  `command_event_types`, each type once, in order) and nothing is
  written.

In every mode an expected sequence ahead of the head, or a window longer
than the kernel's window cap (`Settings::window_cap`, `DEFAULT_WINDOW_CAP`
1000 events), is the mismatch. Nothing is folded to the expected
sequence. The window is taken from the loaded history when it holds it,
and read from the store when a snapshot starts past it.

**The `State` trait** is what angzarr's generator and the markup emit for
an aggregate's or a process manager's state, over its anchor, the
component's event-sourced state (angzarr's
`docs/design/component-options.md` §1):

```rust
pub trait State: Default + Clone + Send + 'static {
    type Anchor: prost::Message + prost::Name + Default;   // the state it registers
    fn snapshot(&self) -> Option<Self::Anchor> { None }     // offered with every answer
    fn restore(&mut self, anchor: Self::Anchor) -> Result<(), Report> {
        Err(/* NotSnapshotted */)                           // onto a fresh instance
    }
}
```

The state type a component registers is the state its proto declares
(decision 14.170): `Registry::register::<D>` lists it in the catalog by the
descriptor it is handed, the one its proto generates, as angzarr's
`registry.register::<D>()` fills `ComponentDescriptor.state`. A component
declaring a state is snapshotted, its state implementing both methods; one
declaring none registers no state type and is never snapshotted or cached,
a state it answers dropped, and a state keeping the defaults offers none
and restores none: either way its streams are always replayed, a snapshot
an earlier build stored ignored. The state is a domain type and the anchor the prost message: a
snapshot that decodes but is not a valid state (`restore` refuses it) is
not offered, and the stream is replayed (`Stream::resume`, handed one
directly, reports it unreadable, `PayloadError::Invalid`). A state that is itself
a prost message is its own anchor. A generated aggregate implements
`markup::Snapshots` (the same two methods over its declared state's domain type),
and the markup writes its `State`; the test fixtures write it by hand
(`src/toys.test.rs`).

## Step 5: dispatch through angzarr-router

```rust
pub trait Aggregate: Sized + 'static {
    type State: State;
    type Command: Payload + Send + 'static;
    type Fact: Payload + Send + 'static;           // Infallible: none
    type Event: Payload + Clone + Send + Sync + 'static;
    type Rejection: Diagnostic + Send + Sync + 'static;  // what its handlers refuse with
    const NAME: &'static str;                      // the Cover.aggregate; the registry key
    // The event, and where it sits: its cover, sequence and whole EventMeta
    // (for the decision's own event, the event_meta it will be stamped with).
    fn apply(state: &mut Self::State, event: &Self::Event, page: &PageContext<'_>);
}

impl Registry {
    pub fn aggregate<D: Aggregate<State = D> + Routed>(&mut self, descriptor: ComponentDescriptor,
        factory: impl Fn() -> D + Send + Sync + 'static) -> Result<&mut Self, Misconfigured>;  // generated
    pub fn register<D: Aggregate>(&mut self, descriptor: ComponentDescriptor, upcaster: Upcaster,
        handlers: impl FnOnce(AggregateDispatch<D::State>) -> AggregateDispatch<D::State>)
        -> Result<&mut Self, Misconfigured>;  // written by hand
    pub fn command_handler(&mut self, aggregate: &str, handler: impl CommandHandlerService + 'static,
        descriptor: ComponentDescriptor) -> Result<&mut Self, Misconfigured>;
    pub fn remote(&mut self, aggregate: &str, coordinator: impl CommandHandlerCoordinatorService + 'static)
        -> Result<&mut Self, Misconfigured>;
    pub fn catalog(&self) -> &Catalog;                         // what is registered, read-only
}
```

**The registry is two things.** Its `Catalog` is what is registered: every
component listed by its `ComponentDescriptor` (generated for a Rust
component, answered to `Describe` by a child, held to the same rules
either way: its kind, an aggregate's state and rules version, a process
manager's starting types, a policy's input aggregates, a
projector's input aggregates), with what its payloads are upcast through; the
business-blind steps (`check`, the coordinator's snapshot choice and start
rule) and a `CatchUp` read only it. The `Registry` holds the catalog and
the handler behind each entry: an aggregate's `CommandHandlerService` (and a typed
aggregate's factory and upcaster), a policy's `PolicyService`, a projector's
`ProjectorService`, a remote aggregate's `CommandHandlerCoordinatorService`,
each the trait generated from its service in the spec, one interface
whether it answers in process or over gRPC. Every registration
answers `Result<_, Misconfigured>`, the same way for every kind; a refused
one lists and keeps nothing, and none panics. One validator decides it
(decision 14.65): `validate_descriptor` holds every descriptor, a Rust
registration's and a child's alike (the host calls it on every Describe),
to 14.42's rules (a rules version, a state type, an input aggregate), and the catalog adds its own (a name registered
twice, an upcaster for another aggregate or none, a remote source). A
reader's position is keyed by its name, so a policy, a projector and a
process manager share one name space: a reader of a name any reader holds,
of whatever kind, inline or on the application's bus, is refused
(`ANGZARR_REASON_DUPLICATE_COMPONENT`), since two readers of one name would
share one position, each skipping what the other handled. Only the readers
one registry and its bus hold are checked: a `CatchUp` built outside them,
another registry's kernel and another process are not seen. Each
refusal is a spec key, verbatim (the descriptor rules' `ANGZARR_REASON_*`
readiness keys, `ANGZARR_REASON_DUPLICATE_COMPONENT`).

The kernel awaits each dispatch (the generated service traits
answer futures, each call with a `Deadline`; the kernel sets none). Business code stays
synchronous: an in-process handler answers at once, a remote child's call
is awaited.

**The routing seam.** An aggregate is handled here, by the pipeline above
over the kernel's store, through its handler (in this process or a
child's); or it is remote, a
`CommandHandlerCoordinatorService`, a coordinator elsewhere that owns the aggregate's streams:
a command goes to its `handle` and a fact to its `record`, a client's or
a reaction's alike, each with its provenance. An aggregate is one or the other, never both
(`Misconfigured::DuplicateComponent`). An input for a remote aggregate, the
application's or a policy's step, is checked and identified here, its
command id fixed before it leaves so a retry is deduplicated there, then
handed to that coordinator; nothing of its stream is loaded or written here.
**Remote stays remote** (owner rulings, 2026-10-30): a correlation its
sender left unset is forwarded unset, so the remote coordinator applies its
own defaults (a process manager's root, decision 14.31); and a policy,
projector or process manager here whose source is a remote aggregate is
refused at registration, in either order (`Misconfigured::RemoteSource`),
since that aggregate's events are never here. Its answer (`Answered`: accepted, with its events and
its `DeliveryOutcome`, or refused, with the typed refusal) comes back as a
local aggregate's: its events (in the chain's books, not among the steps
written here), DUPLICATE, a refusal, or a failure by its status's class.
A policy's position is written here as ever. Only
the seam is the kernel's: a transport behind the port is the composition
root's.

**Business dispatch is angzarr-router's**, implemented once for every
runtime: handlers, the fold and typed refusals. The kernel keeps the check,
identification, upcasting, admission, the conflict modes, the declared
refusal check, snapshots, a policy's output checks, the store reads and writes, positions, resume and
the edition-not-forked refusal.

**An aggregate is a router table.** `Registry::register` builds angzarr-router's
`AggregateDispatch` over `D::State`: it folds each event, upcast by the kernel
before it is handed over, through `D::apply`, and answers its
descriptor's rules version with every decision, with the state's codec
(`with_state_codec`: a delivered starting state restored onto a fresh
state, and the state every answer carries, as `State::snapshot` offers it:
an answer whose state offers none carries none). The aggregate's
handlers are registered on it: a generated adapter's `markup::Routed`
registers them; a hand-written aggregate registers its own
(`on_command`, whose handler answers an `Emit` or a refusal, and
`on_fact`, whose handler answers the router's `Result<FactEmit, Bug>`: a
fact is never refused, its one failure a classified bug).
`Registry::command_handler` registers any
`CommandHandler` (an `AggregateDispatch` built by hand, or a handler in another
process behind one) with its `ComponentDescriptor`. `Kernel::handle_any`
handles books for such an aggregate.

**Where a descriptor comes from** (decision 14.42: no component carries
one; they are generated; ruling R9: the proto is the only declaration).
Every component is registered with its generated descriptor, and nothing
its Rust says is read: its kind, rules version (its crate's
`CARGO_PKG_VERSION`, which angzarr-build writes into it), commands' and
facts' emits, refusals, conflict modes and roots, a process manager's
starting types, a policy's sources, target and sends, a projector's
sources. The generated `register()` holds each component's descriptor and
registers it by it (`Registry::aggregate` for an aggregate or a process
manager, by the descriptor's kind; `Registry::policy`;
`Registry::projector`); a component written by hand is registered by the
descriptor its proto generates, from the `angzarr-descriptors.rs`
angzarr-build generates, or, for a child, the one it answers `Describe`
with (angzarr-embedded-host). The kernel does not read
`angzarr-descriptors.rs` itself: that would make angzarr-build (angzarr-cli's)
a dependency of the kernel and of its tests, and the markup already holds
every fact the descriptor has.

**The kernel upcasts every incoming payload** (decision 14.39) before it
decides anything by its type (a process manager's start rule) and before
dispatch, through the aggregate's one upcaster: an in-process `Upcaster`
(`Registry::upcast_with`, or the one a typed aggregate is registered with),
or an upcaster sidecar (`Registry::upcast_sidecar`), both the generated
`UpcasterService`, asked and its answer checked by angzarr-coordinator-base. An
upcaster describes its rules (decision 14.155): an in-process one by the
rules registered with it, a sidecar by its answer to `Describe`, which its
coordinator gives it on every connection
(`UpcasterDescription::replace`, withdrawn while it is down). The
description is held to the component's current types (its descriptor's
events, commands and facts) each time either is described: a refused one,
or none yet, leaves the sidecar unreachable (`UpcastError::Unavailable`,
`Catalog::upcaster_readiness`), the refusal logged on `log::UPCASTER`.
Only a payload whose type a rule takes is sent; every other page passes
as stored and every other input as sent, with no call, and an answer of a
type the sent type's chain does not end in is the rule's bug
(`UpcastError::AnswerType`). A lone payload goes as one
`UpcastRequest` and comes back as one answer with no sequence; a stream's
routed pages go as one request and come back keyed by sequence, each page's
exactly once, or split into parts (n, 0), (n, 1), ... with the count on
(n, 0) (decision 14.123; `Upcaster::split`), the parts taking the stored
event's place in one book with its meta (a meta-event page is kept as it
is and never sent): any other keys are the rule's bug
(`UpcastError::AnswerKeys`), and a split of a lone payload too
(`UpcastError::LoneSplit`, the upcaster's own failure, which reaches the
kernel in `UpcastError::Rule`). A policy is handed a split's parts in one
book, each output's trigger the part it names, and a position passes the
stored event once, after all its parts. The router is handed
the current type only. A payload whose upcast fails is
`KernelError::Upcast`, reported after the sequence check. The stored
events it hands on go through the same port: a load's for the router, as
one request, and each event a policy reads; the router upcasts nothing.

**Dispatch.** The kernel hands the router a `HandleRequest`: the input
(its payload upcast, its ids), the history (the usable snapshot and the
events after it, upcast, its next sequence the head), the instant the
input is accepted at (`recorded_at`) and a reaction's causation. An
unknown command type is the router's ANGZARR_REASON_UNKNOWN_COMMAND_TYPE,
an unknown fact type ANGZARR_REASON_NO_FACT_HANDLER: the router's own
errors on malformed input, INTERNAL, bugs. The kernel answers both with
`type_url` the type as sent and `upcast_type_url` the type the router was
handed (the same when no rule applied). The answer (`HandleResponse`) is
the events, the state and the rules version; an answer reporting another
rules version than the registered one (`KernelError::RulesVersionMismatch`)
or a state of another type than the registered state
(`KernelError::StateTypeMismatch`) is the handler's bug: nothing kept,
dead-lettered.

**Four classes of error, by gRPC status** (decision 14.37 and the owner's
rulings of 2026-10-29), decided by the kernel itself in one place
(`angzarr_embedded::class`, decision 14.42; the router answers a status and a key and
never classifies). A status means there is no business answer (decision
14.124): a refusal is never a status, but the refused arm of the answer.

| Class | Statuses | What the kernel does |
|---|---|---|
| fatal, the caller's | FAILED_PRECONDITION, INVALID_ARGUMENT, NOT_FOUND, ALREADY_EXISTS, OUT_OF_RANGE, PERMISSION_DENIED | `KernelError::Router`, `Recovery::Business`: to the caller; with no caller left (a policy's command), dead-lettered; never retried |
| immediate return | ABORTED: the coordinator's `EXPECTED_SEQUENCE_MISMATCH`, `CONFLICT_NOT_COMMUTATIVE` and `RETRY_CAP_EXHAUSTED` | back to an outside caller at once, to re-read and decide again (`Recovery::Retry`), never dead-lettered; an event handler's command whose expected sequence was refused, to its refusal callback. A handler never answers ABORTED (the owner's ruling Q1): one that does has a bug, taken as INTERNAL `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR` with its own code as the cause, and dead-lettered at once. A race lost at the write is run again for any caller, under its cap (*Same-stream concurrency*) |
| bug, fatal | INTERNAL, UNKNOWN, DATA_LOSS (a remote child's UNAUTHENTICATED arrives INTERNAL) | `KernelError::Router`, `Recovery::Bug`, dead-lettered at once |
| bug, retryable | every other status (UNAVAILABLE, DEADLINE_EXCEEDED and RESOURCE_EXHAUSTED, a handler's in process or a remote child's as it picked them; UNIMPLEMENTED, but for a call the component had to answer, taken as INTERNAL and named; a remote child's CANCELLED, and a call that failed on the way, arrive UNAVAILABLE) | retried under the capped backoff, then dead-lettered; `Recovery::Retry` |

**A refusal is typed, and an answer** (decisions 14.95 and 14.124). A
command refuses only with a typed refusal object its `(command).refuses`
lists, the refused arm of its answer: `Kernel::handle` answers
`Answer::Accepted(Handled)` or `Answer::Refused(Rejected)`, and the call's
`Failure` is for everything that is not a business answer. A refusal
carries no status, is keyed by its object's full type name, and is never
retried. The kernel checks it against the command's declared refusals
(`CommandDescriptor.refuses`, from `Aggregate::commands`; the markup's
`markup::refusing` and `markup::unrefusing` build the entries): a refusal
not declared, a command not listed included, is the handler's bug,
INTERNAL `ANGZARR_REASON_UNDECLARED_REFUSAL` (args `command_type`,
`refusal_type`), dead-lettered as a bug. A caller reads a refusal from
`Rejected`: the object (`refusal_object`, or decoded, `refusal::<T>()`),
its report (`report`); and, from a handler the kernel dispatched in this
process, the refusal as its handler made it (`rejection::<R>()`), matched
as a value, never by its code. The kernel keeps that for the dispatch
being polled alone, so concurrent dispatches never see each other's. A
failure under a status is not a refusal: it is `KernelError::Router`,
keeping its code, status and args.

A generated command handler or continuation step fails with
`markup::Failed`, one variant per class:

- `Failed::Rejected`: a typed refusal, the answer's refused arm. A
  command that lists no refusal cannot refuse: its `Err` is
  `Failed<Unrefusable>`.
- `Failed::Bug` (bug, fatal; `Failed::bug(&broke)`): angzarr-router's
  `CodedError::bug`, INTERNAL ANGZARR_REASON_UNHANDLED_HANDLER_ERROR,
  dead-lettered at once.
- `Failed::RetryableBug` (bug, retryable;
  `Failed::retryable_bug(status, &down)`): angzarr-router's
  `CodedError::retryable_bug`, ANGZARR_REASON_UNHANDLED_HANDLER_ERROR under the
  `markup::RetryableStatus` the handler picks, its cause as a fatal bug's;
  retried under the cap ([below](#retrying-capped-then-dead-lettered)),
  then dead-lettered with its `retry_count`.

The retryable statuses are not interchangeable. UNAVAILABLE
(`RetryableStatus::Unavailable`) means resend: the dependency is down for
now. DEADLINE_EXCEEDED (`DeadlineExceeded`) means resend only if the call
is idempotent, since the work may have happened; a command is, by its
`command_id`, which the kernel deduplicates on, so the kernel resends it.
RESOURCE_EXHAUSTED (`ResourceExhausted`) means wait longer before
resending: a quota or a capacity limit was hit. Each goes out exactly as
the handler picked it.
A handler fails deliberately as a bug with angzarr-router's
`CodedError::bug`, which answers ANGZARR_REASON_UNHANDLED_HANDLER_ERROR with the
handler's own code and args as its cause (`cause=<code>`,
`cause.<arg>=<value>`); the router catches a handler's panic, its cause
ANGZARR_REASON_HANDLER_PANICKED, and an error without a code of its own is
ANGZARR_REASON_UNHANDLED_HANDLER_ERROR too. Every key the router answers is
forwarded under itself, verbatim, with the router's args
(`KernelError::Router`), its English the spec's catalog (decision 14.60); a
handler's own code is forwarded the same way, its English the
application's. A remote handler that cannot be reached
(`ANGZARR_REASON_HANDLER_UNAVAILABLE`, UNAVAILABLE) is
`KernelError::HandlerUnavailable`, a retryable bug. The kernel's limits
travel under the spec's keys where the spec has one (decision 14.49). A
chain of reactions has no depth limit (rule A21): each output carries its
causation depth, and cycles are the generator's static check. A
decision with continuation steps runs as many steps as it takes: there is
no step limit.

**What a handler reads.** The router's `CommandContext`: the stream, the
input's arm and its provenance (a client command's `Handling`, a fact's
origin, or a reaction's `Produced`), its id and correlation, an
AGGREGATE_HANDLES command's window, and the instant the
input was accepted at, its `recorded_at` (`max(Sampled::now, the stream's
last)`): the kernel stamps it on the `HandleRequest`, the events are
recorded at it, and a generated handler's `Context` reads it there.

**Facts** are recorded, never refused (`Kernel::record`, a
`RecordRequest` through the handler's `Record`): a fact handler returns
its events, and its failure is a status, never a refusal (decision 14.72;
a refusal reaching a fact is INTERNAL
`ANGZARR_REASON_UNDECLARED_REFUSAL`). A fact is never dead-lettered
(decision 14.120): a client's sender is answered the failure (its
handler's bug, a retryable failure at its retries, a race at its cap,
ABORTED `ANGZARR_REASON_RETRY_CAP_EXHAUSTED`) and retries; a policy's
fact that fails holds the policy's position at its trigger, whatever
its failure setting, so it is sent again. Two exceptions: a policy's
fact its destination refuses as the policy's bad output (INVALID_ARGUMENT
as malformed, or `ANGZARR_REASON_NO_FACT_HANDLER`, no type it takes) is
the policy's bug, its trigger dead-lettered as rejected_events with the
destination's reason and its position following its failure setting
(decision 14.163; a relayed entry's outbox entry cleared), the fact itself
in no letter (C-1068, C-1076); and a policy's fact refused
because its stream's edition ended (`ANGZARR_REASON_EDITION_ENDED`) is
skipped and the policy moves on.

**Business output is payloads only.** The kernel builds the pages: their
sequences and their `EventMeta` (angzarr-router's `CommandContext::event_meta`,
of the router's context of the `HandleRequest` it handed the handler:
the one builder, which the markup and the router's own decide path also fold
a decision's own events with, so an applier reads at decide time the
metadata replay hands it).

## Metadata

Every event carries angzarr's `EventMeta`, the same in both runtimes:

| Field | angzarr-embedded stamps |
|---|---|
| `causation` | the event's direct cause, its deduplication key: `command { command_id, provenance }`, the producing command's id and its provenance (client, or produced), or `fact { fact_id, provenance }`, the producing fact's derived id and its provenance (its `FactOrigin`, or produced) |
| `correlation_id` | the producing input's; never unset |
| `recorded_at` | `max(Sampled::now, the stream's last recorded_at)`: non-decreasing per stream, one instant per chain, so as-of-time reads are prefixes |
| `rules_version` | the version the answer reports, in full, which must be the registered one (an answer reporting another is refused, `KernelError::RulesVersionMismatch`, with nothing kept) |

**A reaction's trigger is in its provenance**: a reaction names its
trigger in `Produced.causation`, and its events' cause copies that
provenance, so the store holds the whole chain (decision 14.127). Readers
find a reaction's events by correlation and group them by the input's id.

**No actor**, anywhere: who did it belongs in the deployment's separate
security log, written by the application with the command id, so erasing
or rotating personal data never touches an event. **No base sequence**: the
events of one command are grouped by `command_id`, and the version decided
against is the first one's sequence. Business time (a deadline, a draw's
instant) belongs in the payload, where `apply` sees it. The instant an
event is recorded at needs no copy there: `apply` reads it in its page's
metadata, for the decision's own events as at replay.

A decoded event is an `Envelope<E>`: a checked `EventPage`, its metadata's
required fields outside their `Option`s (`causation()`, the generated
`v1::event_meta::Causation`; `command_id()`, its id on either arm;
`fact()`, a fact's origin; `correlation_id()`, `recorded_at()`,
`rules_version()`), its payload decoded. A stored page whose meta lacks
one is `ReplayError::IncompleteMeta`. A page holding a meta-event (an
edition's creation) is the stream's, never an aggregate event: it is counted
in the stream's length and folded by no aggregate.

## Process managers

A process manager is an aggregate (angzarr decision 14.31). Its inputs are
commands, which policies send it, and facts (timeouts, webhooks, refusal
facts); it never subscribes to another aggregate's events. So
angzarr-embedded needs nothing of its own for one: its inputs take the five
steps like any aggregate's, its events name the command or the fact as their
cause, and its deduplication is `find_command`'s, by command id and fact
id. Its start rule is the kernel's: for a stream with no instance, an
input whose type name after upcasting is not one of its descriptor's
`starting_types` is refused FAILED_PRECONDITION
`ANGZARR_REASON_PM_NO_INSTANCE` (naming the stream and the type), and
never delivered (decisions 14.41 and 14.42), a remote process manager's as
an in-process one's: a client's command is answered so, and a fact, which
is never refused, fails so too, dead-lettered (C-0593), as is a reaction
so refused. Its root is the one its input names, whatever the input's
correlation (decision 14.36): one instance may take inputs of several
correlations, its events carrying each input's; a correlation left unset
is given the root.

## Rules versions

A rules version is the full version of the build that decides
(`"1.4.2+build.7"`), never a label chosen by hand: an in-process Rust
aggregate's is its crate's `CARGO_PKG_VERSION`, the value angzarr-build
writes into its descriptor, and a child's is its
descriptor's. The aggregate is registered at it; a child restarted on a new
build is described again and registered at its new version before it gets
work (C-0563). Every answer reports it, and an answer reporting another
version than the registered one is a handler bug: refused, nothing kept,
dead-lettered (C-0558). The kernel stamps it in full on every event and
snapshot, and reads it only to choose which snapshots to offer
([Snapshots](#snapshots)); replay never reads it. A rules change therefore
never needs a snapshot migration: the next load replays.

## Policies and the chain

```rust
pub trait Policy: Send + Sync + 'static {
    type Sources: EventSources;          // one EventSource (an Aggregate, or a child-hosted aggregate's
                                         // name and events) or a tuple of them; its input aggregates
                                         // are those of the events it names
    type Target: CommandTarget;          // an Aggregate, or a remote aggregate's name and commands
    fn on_event(&self, event: &Any, ctx: &PolicyContext)
        -> Result<Option<Commands<Self::Target>>, Bug>;   // a bug, or a retryable one (Bug::retryable)
    fn on_refused(&self, refused: &Refused) -> Result<Any, Bug>      // its ONE HandleRefusal callback
        { /* ANGZARR_REASON_NO_REFUSAL_HANDLER: a bug */ }
}
registry.policy(descriptor, ListToDrawSystems)?;             // ONE list, in registration order;
                                                              // its name and sends are its generated descriptor's
let kernel = Kernel::new(Settings::new(registry));            // Settings::log_with(log) and the rest
kernel.handle::<List, _>(&store, book, &sampled).await?;     // -> Answer: Accepted(Handled) | Refused(Rejected)
kernel.resume(&store, &sampled).await?;                      // -> Recorded
```

- **One policy trait, one list.** A hand-written policy implements
  `Policy`; a generated adapter implements the same trait. Every policy is registered
  in the registry's one list, and for each event of a source, every policy
  of that source runs in the order registered.
- **React once per trigger.** The kernel calls a policy once per triggering
  event (the router's `ReactRequest`), and the policy answers its outputs
  (`ReactResponse.outputs`): each a root and a body, a command for a type
  its target decides, which it may refuse, or a fact for a type it ingests,
  which it records and never refuses (angzarr decision 14.69;
  `Commands::to`, `Commands::fact`).
- **A policy's outputs are the kernel's to check and address** (decision
  14.42; `check_outputs`). Every output names its root, 16 bytes
  (`ANGZARR_REASON_POLICY_COMMAND_NO_ROOT`, naming the destination aggregate
  and the type); has a body (a body-less output is the policy's bug); and
  goes to the trigger's own stream only as its sender may send it one
  (`ANGZARR_REASON_POLICY_TARGETS_ITS_TRIGGER`): a policy's reaction nothing,
  its refusal callback a fact, a reactor and a process manager anything
  (decision 14.184);
  an output for an aggregate the kernel cannot route is
  `ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE`. The kernel addresses each
  to the aggregate whose declaration takes its type, or the one its Cover
  names for a type declared nowhere here (decision 14.187), at its root, in the
  trigger's edition whatever its Cover names, and builds its input, a
  `CommandBook` or a `ReferenceBook` with produced provenance (decision
  14.119): its payload, its derived id (`ids::reaction_id`), the
  trigger's correlation, and the trigger, the policy and the trigger's
  depth + 1 as its provenance. One failure refuses the
  whole answer as the policy's bug: nothing is delivered, the trigger is
  dead-lettered (`rejected_events`) and the position stays.
- **Every step is committed on its own.** Atomicity covers ONE handling
  step, never a chain: a step is one atomic write to the store (see *The
  store port*), one stream's events at the length the step loaded, with
  the step's positions. The command's write comes first; then each policy
  of its aggregate runs on those events, each of its outputs a step of its
  own in its target, the policy's position on the source written with the
  trigger's last target's step (or alone, when no step writes it). A step
  that writes events sets off its stream's policies in turn: the chain
  settles stream by stream in the order written, and the call waits for it.
- **A failing step keeps every write before it.** Nothing is rolled back.
  The call fails with the path to the step (`Failure::Downstream`, a boxed
  `Downstream { path, error, dead_letters }`, the path a list of
  `Step { stream, cause }`). Every output of
  a policy's or a process manager's step is a step of its own, sent
  whatever came of those before it; of their failures, a store failure is
  answered whatever failed before it, else the first (owner's ruling
  "store wins everywhere", 2026-12-12). So is a store failure keeping the
  dead letters a step raised, over the step's own failure: a lost letter
  is never hidden behind the failure it records. A policy's own
  error and a handler's bug on its command are dead-lettered and move its
  position past it, unless the kernel says to stay
  ([below](#a-policys-bug-and-its-position)). A policy's fact is never
  dead-lettered: whatever else fails it, its position holds the trigger
  and the call fails, so `resume` sends it again (decision 14.120); a fact
  its destination refuses as the policy's bad output is the policy's bug,
  its trigger dead-lettered and its position following its failure
  setting, and a fact refused because its edition ended is skipped. Any other bug (a malformed
  reaction) writes nothing more: the
  position stays where the last committed step put it, and `resume` runs
  the step again. A store failure at a step's target that a retry may
  mend is run again under `OnRetryable`, and a policy's command still
  failing at the cap is dead-lettered with its retries, its position
  moving past it, the failure its destination's (decision 14.163). With retrying off,
  for a policy's fact, for a store failure no retry mends, and for one in
  the policy's own reads and writes (its position, its source, its mark),
  the position stays and `resume` runs the step again.
- **A refusal is Translated into a fact** (decision 14.89). A command its
  target refuses with a typed refusal reaches its policy's ONE HandleRefusal
  callback (`Policy::on_refused`, handed core's `RefusedCommand`: the
  trigger, the refused `CommandBook` as sent and the typed refusal;
  `Refused` in Rust). The fact it answers (`ReactResponse.fact`, a
  payload) goes to the stream of the triggering event as a step of its
  own, a `ReferenceBook` whose `fact_id` and correlation are the refused
  command's and whose produced provenance names the trigger and the
  policy. A policy that does not translate answers a
  bug (`ANGZARR_REASON_NO_REFUSAL_HANDLER`), and the request its callback
  was handed (the trigger's book, the refused command and the refusal) is
  dead-lettered whole, `rejected_refusal` (decision 14.151). The target recorded nothing. A reaction
  the framework refuses (its edition stream not forked, a process manager
  with no instance) is dead-lettered and never translated.
- **Resumed by position.** A policy's position on a source stream is the
  next sequence it has yet to handle, in angzarr-ports' `PositionStore`:
  its record of what it processed (`Processed`), which a purge never
  touches. A purged stream stays listed and keeps its sequences (its
  tombstone is no event a policy is called for; its position moves past
  it), so nothing is forgotten (`Kernel::forget_gone` is gone; decision
  14.68 is superseded). `Kernel::resume` runs, for
  every stream of every policy's source, each policy on each event from its
  position on: after a crash, after a failed step, or for a policy new to an
  aggregate with history. A command owes steps for its own events only: a
  fresh command runs its policies on its events, moving each position past
  them and past any history before them, and a retried command answered
  DUPLICATE settles what its own events still owe, so a client's retry
  after a crash finishes the chain. A step run again is deduplicated by its
  derived command id, and a step found applied settles its own stream as
  its first run would have, so the chain goes on past it (its events
  landed before a crash, or before a write whose answer failed). So a
  policy new to an aggregate with history runs over it
  only through `resume` before the stream's next command. The host's `run`
  calls `resume` once at start, before it hands back its `App`, so what a
  crash left owed is run first.
- **No depth limit** (rule A21): a chain may legitimately revisit a
  stream, and runs as deep as its business code takes it; each output's
  provenance carries its causation depth. Cycles are the generator's
  static check (a warning: a game loop is a legitimate cycle).
- **Targeting from the event**: `on_event` receives the event with its
  trigger and correlation, so a policy may forward only some events.
- **A policy's error is a bug.** Policies should not fail for business
  reasons: they react to events the application's own aggregates created, so
  an `Err` is a bug. `on_event`'s error (a generated policy's handler's, or
  a marked event that does not decode) and `on_refused`'s (its HandleRefusal
  callback's) fail the step as `StepError::PolicyFailed`, a defect
  (`Recovery::Bug`), never a business `Rejected`: the step is dead-lettered
  as a handler's bug, the error's code and args its `cause`, never English.
  A translated fact its source fails to record is never dead-lettered:
  the step fails and the policy's position holds the trigger, so it is
  translated and sent again (decision 14.120), but for one its source
  refuses as the policy's bad output (an empty payload, no type it takes:
  the policy's bug, its trigger dead-lettered, C-1076) and one refused
  because its stream's edition ended, which is skipped.
- <a id="a-policys-bug-and-its-position"></a>**An event handler's failure
  and its position** are a setting (decision 14.163), each handler's own:
  `Settings::on_handler_failure(OnHandlerFailure)` and
  `Settings::park_bound(NonZeroU32)` the application's, which every policy
  and process manager follows but one `Settings::handler_failures`
  (`HandlerFailures`, a `FailureSetting` by component name) gives its own.
  A step that fails as the handler's own (its error,
  `StepError::PolicyFailed`; an answer the checks refuse; its refusal
  callback's failure; an output its destination refuses as the sender's,
  a caller-class status, `ANGZARR_REASON_UNKNOWN_COMMAND_TYPE`,
  `ANGZARR_REASON_NO_FACT_HANDLER` or `ANGZARR_REASON_NOT_ITS_STREAM`) is
  dead-lettered under every setting. Under `OnHandlerFailure::Skip` its
  position moves past the trigger, the letter the record to replay. Under
  `OnHandlerFailure::Park` (the default) the position stays at the trigger
  and the letter there parks the stream: nothing hands the handler that
  stream again while the letter stands, and its other streams run on.
  While more streams are parked than the park bound (100 by default)
  the handler is halted: it is handed no stream. Under
  `OnHandlerFailure::Halt` it is halted while any stream is parked. A
  park is read from the park marks (`EventStore::letter_reads`), never
  kept beside them; under SKIP none is read. A halt is read from the
  marks too, never kept (decision 14.176): clearing letters down to the
  bound lets the handler run again at once, the release catching it up
  on every stream it is behind on, and a restart finds it as the running
  runtime had it. A
  failure that is not the handler's moves it past whatever the setting:
  an input it cannot parse (it fails the same on every run), and an
  output its destination fails as its own bug, at its retries or its
  race cap, the letter the command's for the destination's operators. An
  inline handler's step that fails with no letter (a retryable failure
  with retrying off, a store failure) holds its stream in the runtime's
  memory, readiness DEGRADED with the stream named and no letter counted,
  until a later step on the stream lands; after a restart it is work
  owed (decision 14.165). The host reads the application's setting from
  `angzarr.yaml`'s `handlers.on_handler_failure: skip | park | halt` and
  `handlers.park_bound` (`park` and 100 when left out), and a handler's
  own from its `component` entry's `on_handler_failure` and `park_bound`;
  the host has no other configuration source.
- **Re-runs always deduplicate** (see [below](#re-runs)).
- **Propagating one aggregate into another** (hatpick's list into its draw
  systems) is a policy whose target records the change in its own events.
  A command to a retired or never-created target is a policy bug: decide
  refuses it, and the step fails loudly.
- **Projectors** run on each step's events once written, catch up
  from the store (see [Projectors](#projectors)), or are served from it
  an event at a time (see [The bus](#the-bus)).

### Projectors

A projector is ONE port, the generated `ProjectorService`: handed a
book of one stream's events (`ProjectRequest`), it answers a
`Projection`. A hand-written one, a generated one (through
`markup::Projected`, its one instance handed each page it marks) and a
remote one (a child's `ProjectorService`) are the same port, with one rule
for failures (decision 14.41: a bug dead-lettered at once; a retryable
failure retried under `OnRetryable`, then dead-lettered; its own ABORTED
is its bug). It
runs two ways, and a third on [the bus](#the-bus):

- **Inline**, registered (`Registry::described_projector`, or
  `Registry::projector` for a generated one), by its descriptor: after each step, it is handed
  the step's committed book of each of its sources, and awaited before the
  call returns; a failure is the caller's `Failure::Projection`, and the
  commit stands. It records its position per stream in the store's
  positions under its name, as a policy does, through the same
  conditional mark: one with none starts a stream at 0, one short of a
  commit is first handed the events between (another process's commit,
  history from before it was registered), and its mark moves past what it
  was handed, or past a failed book with that book's dead letter in one
  write. `Kernel::resume` (an application's start) catches each up from
  its mark. Delivery is at least once. A projector a `handle_sync` call
  names is handed the call's events the same way, from its mark, and its
  mark moves past them, so the stream's next commit does not hand them
  again; its failure, or a position the store cannot read, fails the call
  and moves no mark. Of the named projectors' failures, a store failure
  is the call's answer whatever failed before it, else the first (owner's
  ruling "store wins everywhere", 2026-12-12). A named projector's failure
  is the call's answer over any failure the chain met, a store failure
  included: the spec's exception to that ruling (sync_modes.feature,
  C-0677: a named projector that fails after the decision commits fails
  the whole call `ANGZARR_REASON_SYNC_PROJECTION_FAILED`; no mode waits
  for reactions, policies and process managers always running
  asynchronously).
- **Caught up**, a `CatchUp` the application runs, a step at a time
  (`step`, every stream of the sources; `step_if_changed`, which
  follows the store's change feed, `Changes`, and steps only the streams
  a commit moved, reading nothing more while none did) or as a loop
  (`follow`, on the caller's
  timer), on the caller's runtime and no thread of its own. Each step
  reads one moment of the store (a read unit) and hands every stream of
  the sources, an edition's as main's, what it is owed, from where the
  projector is on that stream. Where it is is kept per stream, never
  across streams: **held** in memory (`CatchUp::new`, for a read model
  held in memory, rebuilt by its first step), or **stored** in the
  store's positions under the projector's name (`CatchUp::stored`, so a
  durable read model resumes, as a policy does). Either way it is the
  projector's record of what it handled, angzarr-ports' one capability for
  it, `Processed` (a held catch-up's is a `HeldRecord`), which a purge
  never touches: a purged stream keeps its sequences, so the record stays
  true and the projector is handed the stream's tombstone, then what follows
  it, as ordinary events (decision 14.68's gone books are superseded). A
  book the projector fails keeps its
  stream where it was, for the next step; the other streams go on.

What a projector is handed, either way: a stream's events after the last
it was handed of it, a purged stream's TOMBSTONE among them (an ordinary
event: it resets that stream, and the events after it are the stream's
again). Sequences never restart, so no book from sequence 0 starts a stream
afresh and none says a stream is gone; a stream whose last event is a
tombstone is destroyed.

A tombstone is only the mark that a stream had events here once (owner
ruling 2026-11-26): it ends an aggregate's events, writes resume from its
sequence (`next_sequence` counts it), and whoever folds the stream wipes
what came before it. The framework does the wiping wherever it holds the
state (owner ruling 2026-11-26): an aggregate's rebuild, and the router's
projector fold (`ProjectorDispatch`), which puts a projection back to its
default at a tombstone before what follows folds. A projector that keeps
state outside its projection (an external store) is handed the tombstone
itself, by registering a handler for `StreamClosed`'s type name, to clear
it; one with no handler skips it silently. A projector the framework does
not hold the state of (a hand-written `ProjectorService`, or an
`AsyncProjector`'s one instance across streams) resets its own, per stream.
An aggregate's `had_prior_events` therefore means
events (or a starting state) SINCE the latest tombstone, as the kernel's
fold of the stream has it (`angzarr_router::rebuild::Live`, used by the
rebuild and the command context): a purged stream reads as never written, so
an aggregate that decides "exists" on it accepts a re-create, with no
workaround on folded state.

### The bus

The bus is angzarr core's generic bus (`angzarr_bus::Hub`, the
`angzarr_bus::Bus` interface; angzarr-project's
`docs/design/bus-interface.md`) hosted on the kernel
(`Bus::new(Host::new(store, kernel, clock, wait, every, following))`,
`following` is `Following::Changes(store)` for a store with a change feed
(a commit costs the streams it touched) or, explicitly and slower,
`Following::FullScan`; `Host::pushed_by` for the store's push, `Host::retrying` for its retry
policy), over the store's own transport (`StoreFed`: angzarr core's
`StoreTransport`, a pull feed woken by the commit, served through
`Pumped`) or any other push transport (`Bus::over`): one API with the
distributed coordinator's, held to angzarr core's conformance suite
(`bus_contract.test.rs`), with nothing of its own beside it. It holds its
slots and marks only, never an event: each is read from the store when it
is handed, and a delivery past its stream's mark waits while one fill
reads the predecessors from the store and hands them first.

- **Subscribe** a projector (a `Projector`: its name, its `ProjectorService` and
  whether it keeps its own position,
  over a `Scope` of aggregates, at a `Credit` of instances)
  or the registry's policies and process managers (`Bus::registered`, each
  over its input aggregates, one event of a stream at a time); several subscriptions share one `Bus`,
  each its own pool, its name the component's (it keys its positions).
  A subscription named as any reader the registry runs inline (a policy,
  a projector, a process manager) is refused (never both, and never two
  readers of one name), and so is a remote source.
- **One event per instance.** When an instance returns handled, the bus
  records the event and hands that instance the next owed event of any
  stream of its scope. No order crosses streams.
- **One event of a stream in flight**, always, so a stream is handled in
  order; work items to run side by side are streams of their own.
- **A position is one mark** per (subscription, stream), under the
  subscription's name, written after the handler returns (at least once);
  a crash hands again only what the mark does not cover. A policy's mark,
  an inline policy's, is written by the kernel with the step's outputs.
- **A missing predecessor holds its stream**: its waiting deliveries are
  held with the retry delay, and at the cap dead-lettered, the letter
  naming the sequence they wait on (`predecessor-missing`); a sequence is
  never skipped.
- **A policy's event is a step through the outbox**
  (`Kernel::react_served`): the kernel reacts, routes and stamps the
  outputs, writes them to the outbox with the position in one write,
  relays each as a step in its target and clears it (a refused command's
  entry replaced by its HandleRefusal fact's in one write), and settles the
  inline chain and projectors after it; an entry left pending (a crash, a
  failure run again) is relayed when the policy is next served
  (`Kernel::relay_served`), as a served process manager's owed output
  is sent (the same), before its subscription is
  served, each with its trigger upcast as its step's was. A store failure
  there, a relayed step's or one keeping its dead letters included, fails
  the serve (owner's rulings, 2026-12-12): the entry stays pending (unless
  its step gave up at the retry cap) and a transient failure is not
  retried in place. So does an upcaster that could not be reached (a
  sidecar not described yet), UNAVAILABLE
  `ANGZARR_REASON_UPCASTER_UNAVAILABLE`: an entry whose trigger it would
  upcast stays pending, unrelayed (upcasting.md §5: queued deliveries stay
  queued). Of several failures, a store
  failure is answered whatever failed before it, as everywhere a step's
  outputs or owed entries are walked: a served step's outputs, a refused
  command's replacements, a process manager's outputs, and
  `Kernel::resume`'s owed outputs, the steps after them and its
  projectors' catch-up; and a store failure keeping a served step's dead
  letters is its answer over the step's own failure (owner's ruling
  "store wins everywhere", 2026-12-12). A relayed step's own failure is
  the kernel's, dead-lettered or its entry left pending, and the
  subscription is served. `Kernel::resume` never touches a bus's policy.
- **Woken by a commit** (the store's `CommitNotify`, armed before each
  read), with the store's `Watch` token polled on the host's timer as
  the fallback, which a store without push has alone. A pool reads its
  streams' heads (one read unit, as a catch-up step does) only when
  something may have been committed and an instance of it is free.
- **Failures are classed as an inline projector's**
  (`Kernel::project_served`): retried to the cap and dead-lettered (the
  letter kept at the event), then passed or held as the projector's
  failure setting says (decision 14.163): passed under SKIP and for an
  event that does not decode; under PARK and HALT the letter holds the
  stream, and the bus hands it nothing more while the letter stands
  (`Kernel::stopped`, as a served policy's); one not yet dead-lettered is
  held (`Held { after }`, the retry policy's delay) and handed again, its
  stream waiting for it. Attempts are counted in memory: a restart
  resets them. A policy's failure is
  its step's. Every failure is reported as it happens (`Report::Failed`). A
  purged stream is handed its tombstone, an event at the next sequence (a
  policy is not called for it; its position moves past it); a stream with
  its events below a tombstone deleted is recovered from the tombstone; a
  fork page is never handed, though its sequence counts.
- **Runtime-agnostic.** The instances run concurrently inside the serve's
  one future, with no thread or task of its own; it runs until its `Stop`
  fires, then drains (no new delivery, what is in flight settled, its
  position recorded) and returns; what it served is what it reported.

### Re-runs

There is no switch (angzarr decision 13.4). A policy's command id is
UUIDv5(trigger, the policy's component name, index) and names nothing else: not a rules
version, not the policy's code. So:

- **A re-run deduplicates.** Running a trigger again (a resume, a retry)
  re-derives the same ids, and every target answers DUPLICATE with the
  events the first run wrote, even if the policy would now decide
  differently (the "reused id with another payload" cost, applied to
  policies).
- **Repairs are new commands.** To fix what a buggy policy did, issue new
  commands, with new ids, that make the corrections; their events append
  after the buggy-era ones. **History is never rewritten.** angzarr plans
  standard re-drive commands (its backlog RD-1); angzarr-embedded would adopt them
  as ordinary commands.

## The store port

The store ports are angzarr-ports': ONE async trait set shared with
angzarr, held to ONE conformance suite (`angzarr_ports::contract`), with
`MemoryStore` (feature `memory`) and the shared SQLite adapter,
angzarr-store-sqlite. angzarr-embedded has no store trait of its own; `angzarr_embedded`
re-exports the shared ones.

```rust
pub trait EventStore {
    fn write(&self, write: Write<'_>) -> impl Future<Output = Result<Written, StoreError>>;   // one atomic call
    fn read(&self, stream: StreamRef<'_>, from: u64, to: Option<u64>) -> impl Future<Output = Result<Slice, StoreError>>;
    fn head(&self, stream: StreamRef<'_>) -> impl Future<Output = Result<Head, StoreError>>;
    fn find_command(&self, stream: StreamRef<'_>, command_id: Uuid) -> impl Future<Output = Result<Vec<EventPage>, StoreError>>;
    fn covers(&self, aggregate: &str) -> impl Future<Output = Result<Vec<Cover>, StoreError>>;
}
pub struct Write<'a> { owner: &'a str, events: Option<Append<'a>>, marks: &'a [Mark<'a>],
    outbox: &'a [OutboxEntry], reactor_state: Option<StateWrite<'a>>, dead_letters: .. }
pub struct StateWrite<'a> { stream: StreamRef<'a>, expected: u64, state: &'a Snapshot }  // the version it read
pub struct Append<'a> { stream: StreamRef<'a>, expected: u64, pages: &'a [EventPage],
    snapshot: Option<&'a Snapshot> }                                       // the stream's, when one is due
pub trait SnapshotStore { /* read_snapshot, read_reactor_state: each written only by a write */ }
pub struct Position { next: u64, waiting: Option<Waiting> }               // where the handler is, and what it waits on there
pub enum Waiting { Unfinished, Failed(String) }                           // the failure's stable code alone
pub trait PositionStore {
    fn position(&self, key: PositionKey<'_>) -> impl Future<Output = Result<Position, StoreError>>;
    fn waiting(&self, handler: &str) -> impl Future<Output = Result<Vec<(Cover, Position, Vec<LetterId>)>, StoreError>>;
}
pub trait Store: EventStore + SnapshotStore + PositionStore {}
```

**There is no unit of work.** A handling step makes ONE atomic `write`:
optionally one stream's pages at the length the step loaded and its
snapshot when one is due, with the step's positions, a reactor's state and
dead letters (and, in angzarr, its outbox entries), landing together or not at all. Nothing is held open between a step's
reads and its write; a race is caught by the expected length
(`StoreError::Conflict`: the step runs again under its cap, and its dedup
lookup finds the winner's events if it was the same command). Stores take
`&self`, so one handle is shared.

**Several processes on one store do the same work.** Two processes
running the same policy, process manager or projector on one store (two
copies of an application on one SQLite file, say) take no lease and no
claim: each reads the events owed it and does the step, and the store
decides which result stands. Every reader's position moves by a mark
conditional on the position its run read (`StoreError::PositionMoved` when
another instance moved it), in the step's one write with its events and
its outbox entries (`step_write`), a reactor's state by a write conditional
on the version read (`StoreError::ReactorStateMoved`), and every append is conditional on the
length its step loaded (`StoreError::Conflict`). The loser's step is
covered when the winner moved the position to its next or past (nothing
of it lands but its dead letters, and none of its outputs is relayed);
otherwise the refusal is the step's caller's, which runs the step again on
what the store now holds (an aggregate's command and a process manager's
step under the race re-run cap) or answers it. Each process may relay the
outbox's pending entries, so one entry may be relayed by both; its input's
id is derived (`ids::reaction_id`), so the target finds the first relay's
events and answers the second DUPLICATE.
Correctness rests on the conditional appends and marks and on that
derived-id dedupe, never on one process holding a component. Every
refusal for contention is logged at warn (*The log seam*).

**Absent is empty.** A stream with no events reads as an empty `Slice` at
0, so a snapshot whose stream has no events is never used.

**Opaque.** A store holds angzarr's pages as written and never decodes a
payload; upcasting is the kernel's, on every read. A page the kernel cannot
replay is the kernel's `KernelError::Unreadable`; the store's
`StoreError::Unreadable` is bytes it cannot give back. The SQL shape:

| Column | From |
|---|---|
| `aggregate`, `edition`, `root` | the cover; main's edition `''` on SQLite |
| `sequence` | `EventPage.sequence` |
| `page` | the `EventPage` bytes as written |
| `command_id` | `EventMeta.causation`'s command id, on either arm |
| `correlation_id`, `recorded_at` | the rest of `EventMeta`, for `ReadByCorrelation` and `ReadUntilTime` |

Unique on (`aggregate`, `edition`, `root`, `sequence`); a **non-unique index on
(`aggregate`, `edition`, `root`, `command_id`)** for `find_command`. There is no
commands table and no claim: "already applied?" is "does the stream hold
events with this command id?", atomic with the write because the id is
written with the events.

**There is no store-wide position** (decision 14.35): ordering is per
stream, by sequence. SQLite's migration 0004 drops the released 0002's
`commit_position` table and `events.position` column.

**Errors** are angzarr-ports' `StoreError`, codes `angzarr-ports-*`: the
kernel forwards each as `KernelError::Store` with its code and args, and
their messages are angzarr-ports' own catalog (`angzarr_ports::EN_US`).
A store's own failure is a `Cause` (its code and args) inside
`Unavailable` or `Unreadable`; a driver's error carries its text verbatim
as `ext_err_txt` and SQLite's primary result code as `errno`.

**Opt-in capabilities**, each a trait of its own with its own section of
the suite: `Purge` (a stream, its snapshot, every reactor's state on it,
its command ids and its dead letters, in one call; the positions on it stay, decision 14.68; it is a
**compile-time feature**, `purge`, off by default: the default build keeps
all history, and its purge API is visible and refusing (the owner's ruling,
2026-12-12): the trait, every store's implementation, `Kernel::purge`,
`App::purge` and `App::purge_in` answer `StoreError::PurgeNotEnabled`,
removing nothing, and no code that removes history is compiled in
(`just plain-purge` runs them on the plain build); both flavours are built
and released, and the suites run in both. READING a tombstone is in every
build, so a default build folds a store a purge build wrote), `ReadStore` (a read-only unit whose reads
all see the moment it began, so a reader listing `covers` and reading each
stream never mixes two moments), `Watch` (a change token: equal tokens
from one handle mean nothing was committed between), `ReadUntilTime`,
`ReadByCorrelation`, `ListStreams`, `Processed` (one handler's record,
its positions per stream, which a purge never touches: what a driver
compares with the store's listing to find a stream gone), `Editions`,
`DeadLetterStore` and the `Outbox`.

**Editions** are per-stream forks, forked explicitly only (decisions 14.32,
14.106 and 14.107). A stream is forked into an edition by a write whose
first page is the framework's meta-event `EditionCreated`
(`MetaEvent.created`, an empty message: the fork names nothing, and main
has no concept of forks); an edition stream never forked reads as main's.
The kernel reads the fork off the stream step 3 loads, and refuses every
input to an unforked edition stream, a client's or a reaction's, before
business code (`ANGZARR_REASON_EDITION_NOT_FORKED`, FAILED_PRECONDITION):
a client is answered, a policy's command is dead-lettered and never
translated, a policy's fact holds its position. The kernel never forks.
An edition is ended, never removed (decision 14.129):
`Kernel::end_edition(store, name, sampled)` appends one `EditionEnded`
to every stream forked in it not yet ended, through the store's
`Editions::end_edition`, stamped at the call's instant with its id as
the correlation; it is idempotent per stream, answers how many streams
it ended, retries a retryable store failure within the call under the
kernel's backoff up to its retry cap (then answers it), and answers a
missing name or an edition never forked at once. Main is never touched
and no policy is called for the ending. The host's application ends one
the same way (`App::end_edition`, `App::end_edition_in` for a keyed
store). A later input to an ended
stream, a client's or a reaction's, is refused before business code
(FAILED_PRECONDITION `ANGZARR_REASON_EDITION_ENDED`, naming the stream
and the edition; C-1066), read off the `EditionEnded` step 3 loads, as
the not-forked rule is: a client is answered, a policy's command is
dead-lettered and never translated, and a policy's fact so refused is
skipped and its position moves on. The store refuses a write to an ended
stream too (`StoreError::EditionEnded`), for one that ends between the
load and the write.

On SQLite (angzarr-store-sqlite) a write is one `BEGIN IMMEDIATE`, begun
and committed inside the call; the file is kept in WAL, so a reader waits
on no writer; the change token is the connection's `PRAGMA data_version`
with its `total_changes()`; migrations 0001 and 0002 are as released, and
0003 adds positions, the outbox and the `correlation_id`/`recorded_at`
columns, filled for an existing file by a one-time backfill under the
migration's lock; 0004 drops 0002's store-wide commit position; 0005 keys
the outbox per stream, by the stream its write appended to and that
write's first sequence, then each entry's place in the write, with no
outbox sequence and no order across streams (owner ruling 2026-10-31). A
write that appends no events (a policy's step) orders its entries on its
trigger's stream, at the triggering event's sequence (owner ruling
2026-10-31 on angzarr-ports' FLAG(O7)); one with neither events nor
positions keeps them under no stream, at 0. An edition stream there is
forked by its `EditionCreated` page as its first own event and reads main
below the fork; the edition administration (the `Editions` port) is not
implemented.

## Snapshots

A snapshot is angzarr's `Snapshot { sequence, state: Any, rules_version }`,
a framework optimisation, never business data. A state offers one with
every answer (`State::snapshot`), and the kernel writes the one a step that
writes events offers as the aggregate's storage policy says (decision 14.40,
`SnapshotPolicy`, a kernel setting, `Settings::snapshot_policy` and
`AppBuilder::snapshot_policy`, and for an application `run` from its
config, `store.snapshots`): once the stream has gained the policy's
events since the snapshot the step's load started from (since its start,
with none), every write by default, and an aggregate the policy names at its
own. It is stamped with the last event's sequence and the rules version
the events carry, and kept newest only (each replaces the last: the
store's one retention). It is in the step's one write, with the events it
is taken after (`Append::snapshot`): it lands with them, and one the store
cannot write fails the whole step, nothing landing. A state that offers
none has none written. `Stream::snapshot` makes
one from a stream run in memory, for the application to write. On
load the coordinator uses it only if `Catalog::snapshot_usable` (the
state's type, by the full name its type URL ends in, is the registered
state's, decision 14.101; and its rules version passes types.proto's
default rule against the registered version: one leading `v` or `V`
stripped from each, equal SemVer major and minor, or, when either is not
SemVer, the versions equal as recorded), a typed aggregate's state restores
it (`Registry::snapshot_usable`: a state that takes no snapshots restores
none) and its sequence is below the head (one at or past it claims events
the stream does not hold: a purge left it, or it was written ahead of
them). Otherwise it is discarded and
the stream replayed from 0. The floor for the next `recorded_at` comes from
the store (`Slice::last_recorded_at`), not the snapshot.

## Dead letters: durable, logged and answered

angzarr dead-letters what it cannot deliver and cannot refuse to a caller.
angzarr-embedded is in process: there is no queue and no relay. Each letter,
angzarr's `AngzarrDeadLetter`, goes three ways (owner ruling Q5,
2026-10-31), stamped `occurred_at` with the call's instant (`Sampled::now`,
the clock its events' `recorded_at` reads: a UTC instant, never a local
time; decision 14.66):

- to the application's `DeadLetterLog`, at once, as one line;
- into the store, durably, when the step that raised it has no caller
  left (a policy's command, a policy's or a projector's step): in the
  SAME atomic write as the position the step moves past, or in a write of
  its own when the position stays. A store keeps them when it is an
  angzarr-ports `DeadLetterStore` (SQLite's is, migration 0006), keyed by
  the stream the letter is about, its place there (its events' first
  sequence, its command's id, or else its step's trigger) and its
  component, so a step given up on again replaces its letter; it reads
  and drains them per stream or by key, with no order across streams;
- back to the caller: every call answers the letters it kept
  (`Handled::dead_letters`, `Failure::dead_letters`).

A command its caller waits for is the caller's: its own failure is
answered and its line logged, never kept. A fact is never dead-lettered
(decision 14.120): its sender, a client or a policy, is answered and sends
it again. The line:

```rust
pub const DEAD_LETTER_PREFIX: &str = "DEAD_LETTER";
pub trait DeadLetterLog: Send + Sync {
    fn write(&self, line: &str);
    fn letter(&self, letter: &AngzarrDeadLetter) { self.write(&dead_letter_line(letter)) }
}
pub fn dead_letter_line(letter: &AngzarrDeadLetter) -> String;   // prefix, component, why (a refusal by its type name), retry_count, its payload
```

A letter's payload is what could not be taken, exactly one of: a
command, `rejected_command` (a client's or a policy's, as sent); the
`rejected_events` that set off a failed policy step or projector; a
policy's fact parked at its destination's retry cap, `rejected_fact`
(decision 14.147); or a failing refusal callback's request,
`rejected_refusal` (the trigger's book, the refused command and the
refusal; decision 14.151). Its why (`AngzarrDeadLetter.why`, decision 14.101) is
exactly one of:

- `refusal`: a policy's command its destination refused with a typed
  refusal that did not reach a HandleRefusal answer, the refusal object
  whole, keyed by its type;
- `reason`: every other failure, the key the spec spells and its args as
  they were answered (decisions 14.37 and 14.48), never angzarr-embedded's
  own code where the spec has one and never English: a step given
  up at the race re-run cap, `ANGZARR_REASON_RETRY_CAP_EXHAUSTED`
  (`retry_count` its retries, the runs after the first); a fatal bug (a
  handler's, `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR` with its code and
  args the `cause`, a panic included; a refusal the command does not
  declare, `ANGZARR_REASON_UNDECLARED_REFUSAL`; whatever key a remote
  handler answered; the router's own error on malformed input; a policy's own
  error, keyed as a handler's bug; the kernel's refusal of a policy's
  outputs, `ANGZARR_REASON_POLICY_COMMAND_NO_ROOT`,
  `ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE` or
  `ANGZARR_REASON_POLICY_TARGETS_ITS_TRIGGER`; a projector's failure); the framework's own refusals of a
  policy's command (`ANGZARR_REASON_EDITION_NOT_FORKED`,
  `ANGZARR_REASON_PM_NO_INSTANCE`);
  and a step whose retryable failure outlasted its retries, under its own
  key as last answered (`retry_count` its retries);
- `transport`: a transport's own why, which the kernel never sets.

Every letter names the component that could not take its payload and
its kind (`source_component`, `source_component_kind`): a policy, a
projector, or an aggregate of the kind the registry holds it as, UNSPECIFIED
for an aggregate handled by a coordinator elsewhere, whose descriptor is not
here.

**Every line starts with the prefix**: anything arriving there almost
certainly indicates a problem, so an operator alerts on it. The line is
built from angzarr's own `AngzarrDeadLetter`, so it says what an angzarr
DLQ entry would.

## The log seam

What the kernel accepts, or fails without a dead letter, is a `tracing`
event (`angzarr_embedded::log`), for whatever subscriber the application
installs; with none, nothing is written. A stale COMMUTATIVE command
accepted at the head is logged under `angzarr_embedded::conflict`, naming
its stream, the mode, the expected sequence, the head and the pairs matched
(C-1016), and nothing of it is recorded on its events. A fact not recorded
is logged under `angzarr_embedded::fact` at each failure, naming its
stream, its type, its `fact_id` and the reason: a client's fact its sender
retries (C-0492, C-0786), a policy's fact held and sent again (C-0977,
C-1051), and one refused because its edition ended, skipped (C-1067). A
store write refused for contention (`StoreError::Conflict` on an append,
`StoreError::PositionMoved` on a reader's mark,
`StoreError::ReactorStateMoved` on a reactor's state: another process or call
wrote first) is logged under `angzarr_embedded::contention` at each
refusal, naming the component that lost, the stream, the sequence it
expected, the one the store held, the refusal's code and its outcome:
`covered` (another instance did the step; this one's result is
discarded), `answered` (handed to the reader's caller, which runs it again
or answers it), `rerun` (an aggregate's command run again on the new head)
at warn, and `given_up` (at the race re-run cap) at error. The test
support's `Logged` captures them, their level with them, with no
subscriber crate.

## Retrying, capped, then dead-lettered

A step's retryable failure (a retryable bug, a handler's
`Failed::retryable_bug` included; as a policy's step, the coordinator's
ABORTED too, never a handler's own, which is its bug) is run
again by the kernel, from its load and deduplication, after a backoff, up
to a cap; then it is given up. Only work with no caller left is
dead-lettered (owner ruling, 2026-10-31): a policy's command, with its
retry count, its position past its trigger (decision 14.163). A policy's fact
holds its position instead and is sent again (decision 14.120). An input
its caller waits for is handed back (as last answered; at a race cap,
ABORTED `ANGZARR_REASON_RETRY_CAP_EXHAUSTED`) and is not dead-lettered:
the caller holds it. A policy's own call failing retryably (its dispatch answering a
retryable status) is run again the same way, and at its
retries its trigger is dead-lettered with them. `Settings::on_retryable(OnRetryable
{ max_retries, max_race_runs, backoff })`: retry `n` (from 0) waits the
`backoff` curve's delay `n` (angzarr-ports' `Backoff`, every backoff's:
`initial * multiplier^n`, at most `max`, moved either side by up to
`jitter` of it at random). On by default (3
retries, from 100 ms, doubling, at most 5 s, a fifth at random; 10 race
runs); `max_retries = 0` turns retrying off, and the race re-run cap is at
least one run. `Settings::time_with(Arc<dyn Time>)` sets the timer and the
jitter's draw: without it the kernel runs on `Inert`, which waits not at
all (a retry runs at once, no SIMPLE call is timed out), starting no
thread and reading no clock, on every target; a host gives its own (the
App, `TokioTime`), and a test its own. The host reads `angzarr.yaml`'s `retry` (`max_retries`,
`max_race_runs`, `initial_backoff_ms`, `multiplier`, `max_backoff_ms`,
`jitter`).

**Trigger edges are tracing.** No event records the edge from a trigger
to the reaction it set off as an event of its own (angzarr decision 13.3;
angzarr sends it to OpenTelemetry, its backlog PS-6). The edge is the
reaction's produced provenance (`Identified::causation`), copied onto its
events' cause, and its derived id names the trigger; angzarr-embedded logs
no edge of its own: it is in the store, on its events' causation.

## Errors and recovery

| Error | Meaning | `Recovery` |
|---|---|---|
| `Answer::Refused(Rejected)` | not an error: a command's declared typed refusal, the refused arm of the answer, never retried | `Business` |
| `Failure::Downstream(Box<Downstream>)` | a step down the chain failed; what was committed before it stands | by `StepError`: a rejection `Business`, a malformed reaction `Bug`, else by `KernelError` |
| `Failure::Projection` | the command committed, then an inline projector failed | `Retry` |
| `KernelError::Malformed` | step 1 refused the book | `Invalid` |
| `KernelError::UnknownType` | a command or fact type the aggregate does not decode, after upcasting | `Invalid` |
| `KernelError::InvalidPayload` | a command or fact that decodes but is not a valid aggregate value (`WireError`: a required field absent, an undefined enum value) | `Invalid` |
| `KernelError::Router` | a status: the router's error, a handler's failure, the coordinator's ABORTED (`EXPECTED_SEQUENCE_MISMATCH`, `CONFLICT_NOT_COMMUTATIVE`), an undeclared refusal (`UNDECLARED_REFUSAL`, INTERNAL) | by its status's class: a fatal bug `Bug` (dead-lettered), ABORTED and a retryable bug `Retry`, the caller's statuses `Business` |
| `KernelError::HandlerUnavailable` | a remote handler that could not be reached | `Retry` |
| `KernelError::RetryCapExhausted` | an input that lost its race at every run the cap allows; ABORTED on the wire | `Retry` |
| `KernelError::RulesVersionMismatch`, `StateTypeMismatch` | an answer of another rules version or another state type than the registered one | `Bug` |
| `StoreError::Conflict`, `Unavailable` | run again with the same command id (step 3 makes it safe) | `Retry` |
| `Upcast`, `WrongAggregate`, `BeforeSnapshot`, `UnregisteredAggregate` (a stored stream of an aggregate the application did not register; an incoming book for one is `Malformed`), `Replay(..)`, `StoreError::Discontinuous`, `Unreadable` | a bug or a misconfiguration | `Bug` |

A duplicate is not an error: it is `Handled::Duplicate`. Each error becomes
a `Diagnostic` with the implementation (codes under `angzarr-embedded-*`,
messages in `locales/en-US/messages.ftl`, each id the code without the
crate's name, which the build prefixes).

**The renames of the kernel's codes.** The kernel's codes are
`angzarr-embedded-*`, the rule from their earlier `angzarr-embedded-next-*`
form being "strip `next-`" (`angzarr-embedded-next-wire-missing` is
`angzarr-embedded-wire-missing`); `angzarr_embedded::next` does not exist.
No code is a code anything else had, and none falls under another crate's
name (`angzarr-embedded-host-*`); the catalog check holds both.

The other: **a condition the spec keys has its key as its code**, verbatim (decision
14.60): the forwarded router and coordinator keys
(`ANGZARR_REASON_PM_NO_INSTANCE`, `ANGZARR_REASON_RETRY_CAP_EXHAUSTED`,
`ANGZARR_REASON_HANDLER_UNAVAILABLE`, `ANGZARR_REASON_RULES_VERSION_MISMATCH`,
`ANGZARR_REASON_STATE_TYPE_MISMATCH` and the rest), and the host's
(`EMBEDDED_REASON_*`, the descriptor refusals their readiness keys). Each
carries exactly its key's args; its English is the spec's. These are the
only exceptions to "codes are stable and never reused".

## Mapping: identity

There is no mapping left. What angzarr-embedded means by each concept is the proto
type itself:

| Concept | Type |
|---|---|
| stream identity | `v1::Cover { aggregate, root: Uuid, optional edition }`; main is the unset edition |
| an event's identity; a reaction's causation | `v1::EventRef { stream: Cover, sequence }` |
| a command | `v1::CommandBook { cover, page: CommandPage { payload: Any, provenance: client: ClientProvenance { handling } \| produced: Produced, command_id, correlation_id } }` |
| a fact | `v1::ReferenceBook { cover, page: FactPage { payload: Any, provenance: external: FactOrigin \| produced: Produced, fact_id, correlation_id } }` |
| a reaction's provenance (a policy's output, a refusal fact) | `v1::Produced { causation: EventRef, component, depth }` |
| how to handle a command | `v1::Handling { optional expected_sequence }` |
| what a command declares | `v1::CommandDescriptor { type_name, refuses, conflict: ConflictMode }`; an event's commuting types, `v1::EventDescriptor.commutes_with` |
| a state's type | `v1::StateDescriptor { type_name }` |
| an event, stored | `v1::EventPage { sequence, meta: EventMeta, body: event: Any \| meta_event: MetaEvent }` |
| an edition's fork | `v1::MetaEvent { created: EditionCreated {} }`, the fork's first page |
| an event's metadata | `v1::EventMeta { oneof causation { command: CommandCause, fact: FactCause }, correlation_id, recorded_at, rules_version }` |
| every id | `v1::Uuid` (16 bytes); text through `ids` at the boundary |
| derived ids | `ids::{compute_root, reaction_id, external_fact_id, external_fact_correlation}` |
| a snapshot | `v1::Snapshot { sequence, state: Any, rules_version }` |
| the answer | `Answer::Accepted(Handled)` or `Answer::Refused(Rejected)`; `Handled::delivery() -> v1::DeliveryOutcome { APPLIED \| DUPLICATE }`; `Handled::books() -> Vec<EventBook>` |
| a dead letter | `v1::AngzarrDeadLetter`, as a log line |
| a payload's version | its type URL (`pkg.v1.Foo` then `pkg.v2.Foo`) |

angzarr-embedded's own types are the ones angzarr has no message for, because they
are execution, not wire: `Checked`, `Identified`, `Contextual`,
`Envelope` (a checked, decoded page), `Stream`, `Rejected`, `Refused`,
`Catalog`, `Registry`, `Order`, `Kernel`.

## Key signatures

```rust
// step 1-2
pub fn check(input: impl Into<Input>, catalog: &Catalog) -> Result<Checked, Malformed>;
impl Checked { pub fn identify(self, sampled: &Sampled) -> Identified; }
// step 3-5: the chain's own, pub(crate)
async fn deduplicate<P: Port>(..) -> Result<Deduplicated, Failure<Rejected>>;
async fn load<P: Port>(..) -> Result<Contextual, Failure<Rejected>>;   // the conflict modes, the window read
async fn decide(..) -> Result<Decided, Failure<Rejected>>;             // the declared refusal, commuting pairs
// the whole loop: one write per step, the chain settled before it returns
pub enum Answer<A = Handled> { Accepted(A), Refused(Rejected) }
pub const DEFAULT_WINDOW_CAP: u64 = 1000;
impl Settings {                                      // what an application's kernels share
    pub fn new(registry: impl Into<Arc<Registry>>) -> Settings;    // no log: the store keeps each dead letter
    pub fn log_with(self, log: Arc<dyn DeadLetterLog>) -> Settings;  // each letter's line, too
    pub fn window_cap(self, cap: u64) -> Settings;                 // the longest window decided on
}
impl Kernel {                                        // owned: cloned into a task
    pub fn new(settings: impl Into<Arc<Settings>>) -> Kernel;
    pub async fn handle<D: Aggregate, S: Store>(&self, store: &S, book: CommandBook,
        sampled: &Sampled) -> Result<Answer, Failure<Infallible>>;
    pub async fn record<D: Aggregate, S: Store>(&self, store: &S, book: ReferenceBook,
        sampled: &Sampled) -> Result<Handled, Failure<Infallible>>;  // a fact: never refused
    // a stream as step 3 loads it: the newest usable snapshot, the events after it
    pub async fn load<D: Aggregate, S: Store>(&self, store: &S, stream: &Cover)
        -> Result<(Stream<D>, u64), KernelError>;
    // shape from the loaded state, send at that head; a send the head moved
    // past is loaded and shaped again, under the race re-run cap
    pub async fn handle_shaped<D: Aggregate, S: Store, P: Payload, T>(&self, store: &S,
        stream: &Cover, sampled: &Sampled, shape: impl FnMut(&D::State) -> (Option<P>, T))
        -> Result<(Option<Answer>, T), Failure<Infallible>>;
    pub async fn handle_any<S: Store>(&self, store: &S, book: CommandBook,
        sampled: &Sampled) -> Result<Answer, Failure<Infallible>>;
    pub async fn record_any<S: Store>(&self, store: &S, book: ReferenceBook,
        sampled: &Sampled) -> Result<Handled, Failure<Infallible>>;
    // end an edition through the store's Editions port, its retryable failures retried
    pub async fn end_edition<E: Editions>(&self, store: &E, name: &str,
        sampled: &Sampled) -> Result<u64, KernelError>;
    pub async fn resume<S: Store + Processed + ListStreams>(&self, store: &S, sampled: &Sampled)
        -> Result<Recorded, Failure<Infallible>>;
}
// what a chain recorded, typed only when asked
impl Recorded {
    pub fn events<D: Aggregate>(&self, stream: &Cover, registry: &Registry)
        -> Result<Vec<Envelope<D::Event>>, KernelError>;
    // the state the chain left: its last step's load, then what it wrote; never read back
    pub fn state<D: Aggregate>(&self, stream: &Cover, registry: &Registry)
        -> Result<Option<D::State>, KernelError>;   // Handled::state: none for a duplicate
}
// a refusal, as its caller reads it: the answer's refused arm, no status
impl Rejected {
    pub fn report(&self) -> &Report;
    pub fn refusal_object(&self) -> &Any;
    pub fn refusal<T: DomainMessage>(&self) -> Option<T>;          // the typed object, decoded
    pub fn rejection<R: Any>(&self) -> Option<&R>;                 // the handler's own, in process
}
// addressing and wrapping, on the wire types
Cover::natural(aggregate, key)                          // CoverExt: root = compute_root(aggregate, key)
CommandBook::command(cover, payload).at(head).with_id(id)   // CommandBookExt
// a stored log, replayed or decoded
impl<D: Aggregate> Stream<D> {
    pub fn replay(cover: Cover, pages: &[EventPage], registry: &Registry) -> Result<Stream<D>, KernelError>;
    pub fn decode_book(book: &EventBook, registry: &Registry) -> Result<Vec<Envelope<D::Event>>, KernelError>;
}
// a projector caught up from the store
impl<P: ProjectorService> CatchUp<P> {
    pub fn new(name: impl Into<String>, sources: &[&str], projector: P)
        -> Result<CatchUp<P>, Misconfigured>;    // positions held in memory
    pub fn tracked(name: impl Into<String>, sources: &[&str], projector: P, tracker: ..)
        -> Result<CatchUp<P>, Misconfigured>;    // positions where the tracker keeps them
    pub async fn step<S: ReadStore + Store + Processed>(&mut self, store: &S, catalog: &Catalog)
        -> Result<Caught, KernelError>;
    pub async fn step_if_changed<S: ReadStore + Store + Changes>(&mut self, store: &S,
        catalog: &Catalog) -> Result<Option<Caught>, KernelError>;
    pub async fn follow<S: ReadStore + Store + Changes>(&mut self, store: &S, catalog: &Catalog,
        wait: &dyn Time, every: Duration, more: impl FnMut(Option<&Caught>) -> bool)
        -> Result<(), KernelError>;
}
// projectors and policies served by instances, an event at a time:
// angzarr core's angzarr_bus::Bus (subscribe, serve), and nothing beside it
impl<'h, S> Host<'h, S> {
    pub fn new(store: &'h S, kernel: &'h Kernel, time: &'h dyn Time,
        every: Duration, following: angzarr_bus::Following<'h>) -> Host<'h, S>;
    pub fn pushed_by(self, notify: &'h dyn CommitNotify) -> Host<'h, S>;
}
impl<'h, S> Bus<'h, S> {
    pub fn new(host: Host<'h, S>) -> Bus<'h, S>;
}
impl<S: ReadStore + Store + Processed + Watch> angzarr_bus::Bus for Bus<'_, S> {
    type Projector = Projector;
    type Policy = Subscribed;   // a registered policy or process manager: Bus::registered
    type Refused = Misconfigured;
    type Error = KernelError;
}
// registration
impl Registry {
    pub fn aggregate<D: Aggregate<State = D> + Routed>(&mut self, descriptor: ComponentDescriptor,
        factory: impl Fn() -> D + Send + Sync + 'static) -> Result<&mut Self, Misconfigured>;
    pub fn register<D: Aggregate>(&mut self, descriptor: ComponentDescriptor, upcaster: Upcaster,
        handlers: impl FnOnce(AggregateDispatch<D::State>) -> AggregateDispatch<D::State>) -> Result<&mut Self, Misconfigured>;
    pub fn command_handler(&mut self, aggregate: &str, handler: impl CommandHandlerService + 'static,
        descriptor: ComponentDescriptor) -> Result<&mut Self, Misconfigured>;
    pub fn policy<P: Policy>(&mut self, descriptor: ComponentDescriptor, policy: P) -> Result<&mut Self, Misconfigured>;  // one list, run in registration order
    pub fn described_policy(&mut self, descriptor: ComponentDescriptor,
        policy: impl PolicyService + 'static) -> Result<&mut Self, Misconfigured>;
    pub fn projector<P: AsyncProjector>(&mut self, descriptor: ComponentDescriptor, projector: P) -> Result<&mut Self, Misconfigured>;
    pub fn described_projector(&mut self, descriptor: ComponentDescriptor,
        projector: impl ProjectorService + 'static) -> Result<&mut Self, Misconfigured>;
    pub fn catalog(&self) -> &Catalog;
}
// what is registered, read-only
impl Catalog {
    pub fn snapshot_usable(&self, aggregate: &str, snapshot: &Snapshot) -> bool;
    pub fn aggregates(&self) -> impl Iterator<Item = &str>;    // and remotes, policy_names, projector_names
}
```

## Where angzarr-embedded and angzarr part

angzarr-embedded is **not** angzarr: the wire meaning is shared, the execution
model is not. Every difference is recorded as a tag, with its reason, on
the scenario of angzarr's coordinator-contract tier that shows it:
`crates/angzarr-embedded-conformance/src/tags.test.rs`, whose runner holds
every other scenario of the tier to the kernel (CLAUDE.md, *The
coordinator contract is run, and its tags are the divergences*). That is
the one record: a difference found is a tag there, never a list here.

`EventMeta` is the same in both runtimes (`causation`, the event's direct
cause; no trigger on a policy command's events, no actor), and reactor
re-runs deduplicate in both, with no switch.

## hatpick changes

**hatpick-events** (pinned to an angzarr-embedded rev; nothing breaks until it moves):

- Events, commands and facts are prost messages with `prost::Name` under
  versioned packages (`hatpick.list.v1`, `hatpick.draw_system.v1`), one
  message per kind; each aggregate's enums implement `Payload` with a
  `Decoder`. Each aggregate registers an `Upcaster` (empty to start) in one
  `Registry`.
- Each aggregate gains `type Fact` (`Infallible` today) and `ingest`.
- **`Stamp` goes, and with it every actor.** Who did what is written by the
  server to its security log, keyed by the command id; events record no
  person. `Stamp.at` becomes `EventMeta.recorded_at`, which a fold reads
  from its event's page (`Aggregate::apply`'s `PageContext`).
- **`ListState` becomes a prost message** with its `State` impl, written by
  hand until angzarr's generator exists, with a test that names it a
  stand-in. Every map field is a `btree_map`, so encoding is
  deterministic. A content edit is decided on the current state; a client
  that must not overwrite a newer version sends its expected sequence and
  is answered ABORTED `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH` when the
  list moved (STRICT).
- `policy.rs`'s `ListToDrawSystems` becomes a **`Policy`**; `Instantiate` and
  `Inject` become the commands `Instantiate { source_seq, list }` and
  `ApplyListChange { source_seq, change }`, recorded by the draw system as
  its own events; `DrawSystemRejection::Gap` disappears (the kernel's `Gap`);
  `Retired` and `NotInstantiated` stay, as bugs. Draw systems are created
  and retired through list events; the policy targets from the event.
- **The draw lifecycle is events in the draw-system stream**: `Draw {
  random }` (sampled by the API handler) → `Drawn`; `Accepted`, `Skipped`,
  `Expired`. History and stats replay on read.
- Roots keyed by a business key use `ids::compute_root(aggregate, key)`.

**hatpick-server**:

- One Postgres events table in the [store shape](#the-store-port) with its
  (stream, command_id) index and the positions table, behind an adapter
  implementing angzarr-ports' `Store` and held to its conformance suite.
  **No commands table.**
- Per request: build the `CommandBook` (the cover, the command packed with
  `Payload::to_any`, the client's `command_id` if it sent one, parsed at the
  boundary with `Uuid::from_str` and refused 400 otherwise, its correlation
  if any, its expected sequence from an `If-Match`-style header if any);
  sample the instant and mint a UUIDv7 (`uuid` with `v7`, in the server
  only) into `Sampled { now, command_id }`; call `kernel.handle::<D, _, _>`,
  and `kernel.resume` at start.
  `Handled::Duplicate` is answered as the original response. A client
  sending several commands gives each its own command id and one shared
  correlation.
- `Malformed` and `UnknownType` (`Recovery::Invalid`) are 400s; ABORTED
  `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH` is 412; a refusal
  (`Answer::Refused`) 422;
  `Retry` store failures are retried once with the same book; `Bug` is a
  500 and is already in the dead-letter log, which the server routes to
  `tracing` at error level and alerts on by its prefix.
- The `Registry` (its policies included) and the `Kernel` are built once
  at start-up.

## Open questions, each with a recommendation

1. **Re-drive commands.** Repairs are new commands; angzarr may ship
   standard ones (its backlog RD-1, undecided). I recommend angzarr-embedded adopt
   whatever angzarr ships as ordinary commands, and hand-build any it needs
   before then.
2. **Snapshot validity in the coordinator**, not the typed step. The
   registry holds the state's type and the rules version, so the
   business-blind coordinator can discard early and load from 0 in one read.
   I recommend keeping it there, as the spec puts it (types.proto, the
   Snapshot region: the coordinator decides).
3. **Dedup for reactions inside a chain.** Uniform with the origin,
   cheap with the index, and it makes a chain that revisits a stream
   idempotent by construction. I recommend keeping it.
4. **`Envelope` holds the checked metadata fields**, not the `EventMeta`,
   so its accessors need no unwrap (`meta()` rebuilds the message). I
   recommend it: it is the read-side twin of `Checked`.
5. **A panicking ingest on `panic = "abort"` targets** (wasm32 by default)
   aborts the process instead of failing the chain. Nothing is written
   either way. I recommend documenting it and not adding unwind
   requirements.
6. **`Recovery::Invalid`**: a malformed book or an unknown command type is
   the caller's to fix, not a bug. I recommend keeping it distinct from
   `Bug` so the server can answer 400 without alerting.
7. **`Stream::execute`** runs the whole pipeline in memory with no store:
   a test fixture, behind the `test-support` feature. An application runs
   `Kernel::handle`, so the pipeline is assembled once.
8. **The upcaster is the kernel's.** The component's router upcasts
   nothing (decision 14.39); the kernel's `Upcaster`, angzarr-router's
   `UpcasterDispatch` with typed rules, is the in-process `UpcasterService`.
9. **Old `annals.log.v1` logs.** I recommend leaving them: hatpick stores
   none.

Decided: every angzarr-embedded user builds angzarr-proto (no feature gate; the
workspace `CLAUDE.md` says so); there is no re-run switch; a trigger edge
is the reaction's own causation, for tracing.

## Not now

| Deferred | Why | What revives it |
|---|---|---|
| Hash chaining | Not asked for. Kept possible: immutable pages, upcast on read, deterministic meta, no personal data. | A tamper-evidence requirement. |
| Generated `State` impls | The generator is angzarr's backlog CR-1; until then a hand-written fixture stands in. | CR-1 landing. |
| Snapshot frequency and retention configuration | The newest only, written after every step with events; the load and discard rules are specified. | Replay latency or write cost that matters. |
| Edition administration RPCs (ForkStream, ListEditions) | They are the distributed transport's; an application forks and ends editions through its store. | An embedded transport that serves them. |
| A `!Send` async store port | No browser store exists. | A wasm adapter over IndexedDB. |
| Reading angzarr `EventBook`s into angzarr-embedded | angzarr-embedded writes books; nothing feeds it angzarr's. | An angzarr runtime delivering to angzarr-embedded. |

## The tests

Beside the module each contract is about, in its `*.test.rs` under
`crates/angzarr-embedded/src/`, over the toy aggregates in `toys.test.rs` and the
in-memory store (`angzarr_ports::MemoryStore`). The store's own contract is
angzarr-ports' conformance suite, run by each adapter (angzarr-store-sqlite
runs it in full); angzarr-embedded tests the kernel over it, not the store.

- **check.test.rs**: a checked input's accessors are non-optional where
  the book had to say something; every page carries its provenance; the
  sender's ids and expected sequence are kept; an empty handling is unset;
  an external fact may name its derived id and nothing else; **every
  malformed case is refused, the first malformation the answer**. Identification: a
  client's command without ids gets the minted v7 as both; sent ids are
  kept; an external fact's ids are the UUIDv5 of its external id; every
  event carries its command or fact as causation, with its provenance,
  and no actor; an identified book checks again the same; `recorded_at` is
  raised, never lowered. A reaction is checked through the same entry,
  its provenance produced, and identified from its trigger.
- **registry.test.rs**: registration fills the state descriptor;
  misconfiguration is refused at registration; a snapshot is usable only
  under the current rules and state type.
- **payload.test.rs**: payloads are `Any` packed by `prost::Name`; the
  type URL is the version; a wire form its domain type cannot hold is
  refused.
- **coordinator.test.rs**: deduplication (**a retry is DUPLICATE with its
  events**, a zero-event decision is decided again, a creating command
  redelivered after a purge creates its stream again, dedup is per stream,
  a redelivered fact is found by its derived id, a rejection leaves
  nothing, a retry racing its original is never applied twice, **an
  applied retry is DUPLICATE whatever its expected sequence**); the
  coordinator's order (dedup, load, the conflict check, decode); a STRICT
  command whose expected sequence is not the head is answered ABORTED
  `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH` before business code; the rules version and
  state type an answer reports (stamped in full, refused when not the
  registered one); snapshots (one under an incompatible rules version or
  another state type is not offered, one at or past the head is not used).
- **aggregate.test.rs**: ingest reads a read-only context; a fact is never
  refused and is stamped at the head; decide reads the rules version,
  stream, instant and ids.
- **upcast.test.rs**: upcasting runs the chain in registration order; old
  events replay through the upcaster and are never rewritten; an old
  command is upcast then decided; an upcaster is checked whole; an answer
  keyed otherwise than the pages asked is the rule's bug.
- **stream.test.rs**: replay folds each event with the rules it names and
  refuses a log that does not hold together; a stream resumes from a
  snapshot; a decision commits only to its own stream and head; golden
  fixtures replay through the upcaster; every failure says how to recover;
  a store error keeps its angzarr-ports code and args.
- **concurrency.test.rs, races.test.rs**: a race lost at the write is run
  again on the new head, under the race re-run cap; a STRICT one with an
  expected sequence is answered the mismatch on its re-run, its handler
  not run again; at the cap a caller is answered ABORTED
  `ANGZARR_REASON_RETRY_CAP_EXHAUSTED`, a policy's command dead-lettered
  and a policy's fact held at its position.
- **conflict.test.rs**: the conflict modes, each race forced: AGGREGATE_HANDLES
  hands the handler the window, COMMUTATIVE accepts only declared commuting
  pairs and answers `CONFLICT_NOT_COMMUTATIVE`
  otherwise, an expected sequence ahead of the head or a window past the
  cap is the mismatch; an undeclared refusal is INTERNAL
  `UNDECLARED_REFUSAL`.
- **end_edition.test.rs**: `Kernel::end_edition` ends an edition through
  the store and nothing else, ends an ended edition again writing
  nothing, retries a retryable failure under the kernel's backoff, and
  answers an empty or unknown edition at once.
- **handle.test.rs**: the chain as committed steps. A reaction's events
  carry its derived id and its produced provenance as causation; **a refused
  reaction keeps the command's commit and is Translated, or dead-lettered**;
  **a policy's error is dead-lettered as `PolicyFailed`, by its code and
  args, and its position moves past the trigger under
  `OnHandlerFailure::Skip`, or under PARK parks the stream at it**; a chain deeper than its limit is
  refused; an input to an edition never forked is refused before business
  code and writes nothing; a policy's target is in its source's edition;
  each step loads what the steps before it committed; **every policy on a
  source runs for each of its events, in registration order**; **a policy
  step commits its position with its events**; a step the store failed is
  resumed by position; a retry after a crash settles what its stream still
  owes; `resume` runs a new policy over its source's history; a resumed
  step that already landed is a duplicate; a fact that cannot be recorded
  is never dead-lettered, its sender answered and a policy's position held; projections
  run after commit and a duplicate runs none; `handle` is a `Send` future.
- **handler_failures.test.rs**: a handler's failures through the kernel,
  on a CommandHandler it knows only by angzarr-router's trait and a
  hand-written table: **a typed refusal is the command's answer, with its
  object; a failure under any status is no refusal: a bug, dead-lettered,
  and as a policy's step its position follows its failure setting**; retries under the backoff and jitter,
  handed back to a waiting caller.
- **process_manager.test.rs**, **projectors.test.rs**: a process manager's
  admission and correlations, and the policy chains through it; projectors'
  failures and sources.
- **angzarr-build-surface-app**: generated components end to end:
  emits in order, continuations, typed refusals, snapshots, conflict modes,
  a policy's refusal callback, projectors, and a hand-written component
  registered by its proto name beside them.
- **sqlite.test.rs**: the kernel over angzarr-store-sqlite on a file: a
  command and its policy step each commit and survive reopening; resume
  after reopening runs what a crash left owed; **a command's round trips
  to SQLite are measured**, not budgeted.
- **dead_letter.test.rs**: a dead-letter line starts with the warning
  prefix and names its payload, its why and its metadata; a panicking
  ingest aborts and is logged.
