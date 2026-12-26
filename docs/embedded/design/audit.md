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
  since prost types have no ordering). The application says the instant of
  each call; a command's id is its sender's, and one without is refused. UUIDv5 derivations are angzarr-proto's.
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
   loaded **first**; then the command id is
   looked up (`find_command`) and the kernel admits the input (decision
   14.42; the router admits nothing): deduplication by the events found
   (they are the answer).
4. **Judge the expected sequence** (`load`): a client's command's expected
   sequence, when it names one, by the command's conflict mode (decisions
   14.122 and 14.220):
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
    pub fn body(&self) -> &Body;              // Command { payload, from: Client { expected_sequence } | Produced } | Fact { payload, from: External | Produced }
    pub fn payload(&self) -> &Any;
    pub fn command_id(&self) -> &Uuid;               // the input's id: a command's as sent, a fact's derived
    pub fn correlation_id(&self) -> Option<&Uuid>;
    pub fn expected_sequence(&self) -> Option<u64>;  // a client's command's, in its Handling
    pub fn is_reaction(&self) -> bool;               // produced provenance
    pub fn identify(self) -> Identified;
}
```

`check` is **the one place an input is checked**, a command or a fact. It
takes the book apart once; what it returns holds the required parts
outside their prost `Option`s, so nothing downstream unwraps one. The
accessors that stay `Option` are the sender's genuine choices. `Body`
carries each arm's provenance: a fact's origin or producer is never
optional, and the expected sequence lives in a client's Handling, so neither
a fact nor an event handler's command can name one: the proto has no place
for it (decision 14.220).

**Aggregate-blind.** `check` knows no aggregate's types. It asks the `Catalog`
only whether `cover.aggregate` is registered (here or remote).

**Malformed**, in the order tried (the first that applies is the answer):
no cover; an unregistered aggregate; no root; a root that is not 16 bytes; a
set edition, whatever its name (`malformed-unknown-edition`); no page; no provenance (a page with no provenance arm
is INVALID_ARGUMENT); no payload; a set id or correlation that is not 16
bytes; a produced input whose cause cannot derive an id (`BadCause`: no
cause, no stream or sequence, an empty edition or component); a client's
command without an id (`NoCommandId`); a produced input without its id
(`ProducedWithoutId`); a fact with an empty `external_id` and none of the parts of an id that its
type marks, or one of them more than once (`EmptyExternalId`), unless its aggregate is elsewhere,
which judges it there; an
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
impl Identified {
    pub fn command_id(&self) -> &Uuid;            // the input's id: never absent
    pub fn correlation_id(&self) -> &Uuid;        // never absent
    pub fn produced(&self) -> Option<&Produced>;  // a reaction's provenance
    pub fn causation(&self) -> Option<&EventRef>; // a reaction's trigger
    pub fn component(&self) -> Option<&str>;      // a reaction's policy
    pub fn depth(&self) -> u32;                   // a reaction's causation depth
    pub fn arm(&self) -> Arm;                     // Command | Fact
    pub fn to_input(&self) -> Input;              // ids filled: the input as handled
    pub fn to_command(&self) -> Option<CommandBook>;  // a command's, for the refusal of it
    // and the Checked accessors
}
```

| Kind | id | `correlation_id` | provenance |
|---|---|---|---|
| a client's command | as sent; one without is refused | as sent, else the command id | client, its `Handling` |
| an outside system's fact | `ids::external_fact_id(external_id)`, or without one `ids::marked_fact_id` of the fields that its type marks as the parts of its id, one that is there more than once making none (UUIDv5; a sent one must equal it). To an aggregate elsewhere, the latter is made there: this kernel hands the fact on as sent | as sent, else the fact's id | external, its `FactOrigin` |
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

**Accepted costs** (angzarr's decision 12.2, the same in both runtimes):

- **A decision that produced no events leaves nothing to find**, so a
  redelivery of it is decided again, against the stream as it is then
  (Equinox-style), and answered APPLIED. Pinned by
  `a_zero_event_decision_is_decided_again`.
- **A command id reused for a different command goes undetected**: it is
  answered DUPLICATE with the first command's events. Payloads are not
  fingerprinted; a client mints a new id for every new command.
Deduplication lasts as long as the stream: there is no expiry or retention
window. A deleted stream takes nothing more, whatever is sent to it, so a
command redelivered after the delete is refused
(`ANGZARR_REASON_STREAM_PURGED`) and begins nothing again.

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
registered state's and its rules version the very one registered,
[Snapshots](#snapshots); otherwise it is not offered and the stream
is replayed from 0, never migrated), then the events after it to the head.

**The conflict modes** (decision 14.122; angzarr's `pipeline.md` §5). A
command with no expected sequence and a fact are decided on the current
state, and so is every event handler's command, which never names one
(decision 14.220). A client's command that names one
(`Handling.expected_sequence`) is judged by its conflict mode, the one its aggregate's descriptor
declares for its type (`CommandDescriptor.conflict`, from
`Aggregate::commands`; a command not listed is STRICT). Every answer here is
a status, never a refusal: ABORTED, the caller re-reads and decides
again.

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
  `Aggregate::events`); otherwise it is the mismatch, and nothing is
  written.

In every mode an expected sequence ahead of the head, or a window longer
than the kernel's window cap (`Settings::window_cap`, `DEFAULT_WINDOW_CAP`
1000 events), is the mismatch. Nothing is folded to the expected
sequence. The window is taken from the loaded history when it holds it,
and read from the store when a snapshot starts past it.

**The `State` trait** is what angzarr's generator and the markup emit for
an aggregate's state, over its anchor, the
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
    pub fn remote(&mut self, aggregate: &str, coordinator: impl CommandHandlerCoordinatorService + 'static,
        admin: impl StreamAdminService + 'static)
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
rule) read only it. The `Registry` holds the catalog and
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
reactor share one name space: a reader of a name any reader holds,
of whatever kind, is refused
(`ANGZARR_REASON_DUPLICATE_COMPONENT`), since two readers of one name would
share one position, each skipping what the other handled. Only the readers
one registry holds are checked: another registry's kernel and another process are not seen. Each
refusal is a spec key, verbatim (the descriptor rules' `ANGZARR_REASON_*`
readiness keys, `ANGZARR_REASON_DUPLICATE_COMPONENT`).

The kernel awaits each dispatch (the generated service traits
answer futures, each call with a `Deadline`; the kernel sets none). Business code stays
synchronous: an in-process handler answers at once, a remote child's call
is awaited.

**The routing seam.** An aggregate is handled here, by the pipeline above
over the kernel's store, through its handler (in this process or a
child's); or it is remote, a
`CommandHandlerCoordinatorService`, a coordinator elsewhere that owns the aggregate's streams (`Registry::remote`), waited for 30 seconds unless its `Remote::limit` says:
a command goes to its `handle` and a fact to its `record`, a client's or
a reaction's alike, each with its provenance. An aggregate is one or the other, never both
(`Misconfigured::DuplicateComponent`). An input for a remote aggregate, the
application's or a policy's step, is checked and identified here, its
command id fixed before it leaves so a retry is deduplicated there, then
handed to that coordinator; what a component sent, its sender alone tries again
and alerts on, and the coordinator handles it once; nothing of its stream is loaded or written here.
**Remote stays remote** (owner rulings, 2026-10-30): a correlation its
sender left unset is forwarded unset, so the remote coordinator applies its
own defaults; and a policy or
projector here whose source is a remote aggregate is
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
refusal check, snapshots, a policy's output checks, the store reads and writes, positions and resume.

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
facts' emits, refusals, conflict modes and roots, a policy's sources, target and sends, a projector's
sources. The generated `register()` holds each component's descriptor and
registers it by it (`Registry::aggregate`; `Registry::policy`;
`Registry::projector`); a component written by hand is registered by the
descriptor its proto generates, from the `angzarr-descriptors.rs`
angzarr-build generates, or, for a child, the one it answers `Describe`
with (angzarr-embedded-host). The kernel does not read
`angzarr-descriptors.rs` itself: that would make angzarr-build (angzarr-cli's)
a dependency of the kernel and of its tests, and the markup already holds
every fact the descriptor has.

**The kernel upcasts every incoming payload** (decision 14.39) before it
decides anything by its type and before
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
exactly once, in the stored event's place with its meta (a meta-event page
is kept as it is and never sent): any other keys are the rule's bug
(`UpcastError::AnswerKeys`). The router is handed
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
| immediate return | ABORTED: the coordinator's `EXPECTED_SEQUENCE_MISMATCH` and `RETRY_CAP_EXHAUSTED` | back to an outside caller at once, to re-read and decide again (`Recovery::Retry`), never dead-lettered. A handler never answers ABORTED (the owner's ruling Q1): one that does has a bug, taken as INTERNAL `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR` with its own code as the cause, and dead-lettered at once. A race lost at the write is run again for any caller, under its cap (*Same-stream concurrency*) |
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
  then dead-lettered.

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
ANGZARR_REASON_HANDLER_PANICKED and its status UNAVAILABLE (a crash may pass,
so it is tried again), and an error without a code of its own is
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
input was accepted at, its `recorded_at` (`max(now, the stream's
last)`): the kernel stamps it on the `HandleRequest`, the events are
recorded at it, and a generated handler's `Context` reads it there.

**Facts** are recorded, never refused (`Kernel::record`, a
`RecordRequest` through the handler's `Record`): a fact handler returns
its events, and its failure is a status, never a refusal (decision 14.72;
a refusal reaching a fact is INTERNAL
`ANGZARR_REASON_UNDECLARED_REFUSAL`). A client's fact that fails is
answered (its handler's bug, a retryable failure at its retries, a race at
its cap, ABORTED `ANGZARR_REASON_RETRY_CAP_EXHAUSTED`), and its sender sends
it again. A handler's fact that fails leaves its event unhandled, as its
commands do ([below](#a-handlers-failure-and-its-position)): the letter is
the event's, never the fact's (C-1068, C-1076).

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
| `recorded_at` | `max(now, the stream's last recorded_at)`: non-decreasing per stream, one instant per chain, so as-of-time reads are prefixes |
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
one is `ReplayError::IncompleteMeta`. A page holding a meta-event is the stream's, never an aggregate event: it is counted
in the stream's length and folded by no aggregate.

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
    fn on_refused(&self, refused: &Refused) -> Result<Option<Any>, Bug>      // its ONE HandleRefusal callback, its compensation
        { /* ANGZARR_REASON_NO_REFUSAL_HANDLER: a bug */ }
}
registry.policy(descriptor, ListToDrawSystems)?;             // ONE list, in registration order;
                                                              // its name and sends are its generated descriptor's
let kernel = Kernel::new(Settings::new(registry));
kernel.handle::<List, _>(&store, book, now).await?;     // -> Answer: Accepted(Handled) | Refused(Rejected)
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
  may go to any stream, the trigger's own among them;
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
  The call is answered its own step alone. Every output of
  a policy's or a reactor's step is a step of its own, sent
  whatever came of those before it. An event is handled once every output is
  answered: accepted, a duplicate, or refused, the refusal handed back. Any
  that failed leaves it unhandled
  ([below](#a-handlers-failure-and-its-position)); handed again, the outputs
  answered already are not decided twice (rulings 366, 409).
- **A refusal is compensated with one fact, or nothing** (decision 14.89; rulings 509, 515). A command its
  target refuses with a typed refusal reaches its policy's ONE HandleRefusal
  callback (`Policy::on_refused`, handed core's `RefusedCommand`: the
  trigger, the refused `CommandBook` as sent and the typed refusal;
  `Refused` in Rust). The fact it answers
  (`HandleRefusalResponse.compensation`, a payload that names no target) goes
  to the stream of the triggering event as an output of the
  same step, its id derived from the refused command's and its produced
  provenance naming the trigger and the policy. A policy without the callback answers a
  bug (`ANGZARR_REASON_NO_REFUSAL_HANDLER`), and its trigger is
  dead-lettered, `rejected_events`.
  The target recorded nothing.
- **Resumed by position.** A policy's position on a source stream is the
  next sequence it has yet to handle, in angzarr-ports' `PositionStore`:
  its record of what it processed (`Processed`), which a purge never
  touches. A purged stream stays listed and keeps its sequences (its
  tombstone is no event a policy is called for; its position moves past
  it), so nothing is forgotten (`Kernel::forget_gone` is gone; decision
  14.68 is superseded). A step a crash cut short
  runs again when the stream's next event arrives, or at a catch-up an
  operator triggers (`Kernel::catch_up`): nothing records at a start that it
  is owed. A step run again is deduplicated by its derived command ids. A
  policy new to an aggregate with history runs over a stream's history the
  same way.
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
  callback's) fail the step, a defect
  (`Recovery::Bug`), never a business `Rejected`: the step is dead-lettered
  as a handler's bug, the error's code and args its `cause`, never English.
  A compensation its source fails to record leaves the event unhandled,
  as any output does.
- <a id="a-handlers-failure-and-its-position"></a>**An event handler's failure
  and its position** (decision 14.163). A failure that may pass, a crash
  among them, is tried again under `OnRetryable`, three times in all until
  set; any other once. An output its target fails, or cannot take, is sent
  again so by itself, under the same id, and the handler is asked nothing
  meanwhile. Then the step is given up: one write keeps the event's dead
  letter, the position stays at the event, and the handler's other streams
  go on. The stream's next event, or a catch-up, has the event handed again,
  first; the letter counts each failure, and the write that moves the
  position past the event removes it. A start hands nothing (ruling 423).
  What the handler needs being away (the store, an upcaster) is no failure
  of the event: no letter, and the hub holds the stream and tries again by
  itself. Damage that an output's target meets in the store is that target's
  failure, not a store that is away.
- **Re-runs always deduplicate** (see [below](#re-runs)).
- **Propagating one aggregate into another** (hatpick's list into its draw
  systems) is a policy whose target records the change in its own events.
  A command to a retired or never-created target is a policy bug: decide
  refuses it, and the step fails loudly.
- **Projectors** are handed each step's events once written (see [Event
  handlers](#event-handlers)), and catch up from the store when an operator
  asks (see [Projectors](#projectors)).

### Projectors

A projector is ONE port, the generated `ProjectorService`: handed a
book of one stream's events (`ProjectRequest`), it answers a
`Projection`. A hand-written one, a generated one (through
`markup::Projected`, its one instance handed each page it marks) and a
remote one (a child's `ProjectorService`) are the same port, with one rule
for failures (decision 14.41: a bug dead-lettered at once; a retryable
failure tried again under `OnRetryable`, then dead-lettered; its own ABORTED
is its bug). It
runs three ways:

- **On its own tasks**, registered (`Registry::described_projector`, or
  `Registry::projector` for a generated one), by its descriptor, as every
  [event handler](#event-handlers): after a commit it is handed its stream's
  events from its position on, and no call waits for it.
- **Named by a call** (`handle_sync`): it is asked for a turn of the stream, on
  its own tasks, from its position on, and the call waits for it. A command that
  is recorded is accepted. What each named projector made of its events is that
  projector's own result, beside the others' (sync_modes.feature, C-0677,
  C-1458): `ANGZARR_REASON_SYNC_HANDLER_FAILED` where it failed, was too slow, is
  suspended or does not run, or where the store cannot say what it has handled.
  Its position moves as it does for any event.
- **Caught up**, when an operator asks (`Kernel::catch_up`): one stream, or
  every stream it is behind on, each from where the projector is on it. The
  running handler is asked for a turn of the stream, so what a commit hands
  it and what a catch-up does never cross. Each stream's end is told as it
  comes (`CatchUp::next`); it is asked for one event at a time, so a caller who
  leaves ends the call after the event in hand, and what is behind that one
  comes with the stream's next event or the next catch-up. A dead letter on the
  stream is no end of it: its event is given first, and the letter goes once that
  is handled. Where it is on a stream is its own record in the store
  (`Processed`), which a purge never touches: a purged stream keeps its
  sequences, so the projector is handed the stream's tombstone, then what follows
  it.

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
itself, by registering a handler for `StreamDeleted`'s type name, to clear
it; one with no handler for it fails UNIMPLEMENTED, and its letter holds the
delete. A projector the framework does
not hold the state of (a hand-written `ProjectorService`, or an
`AsyncProjector`'s one instance across streams) resets its own, per stream.
An aggregate's `had_prior_events` therefore means
events (or a starting state) SINCE the latest tombstone, as the kernel's
fold of the stream has it (`angzarr_router::rebuild::Live`, used by the
rebuild and the command context). The aggregate itself is asked nothing of a
deleted stream: its root is spent.

### Event handlers

A policy, a reactor and a projector each run on tasks of their own
(`EventHandlers`), each on a hub of angzarr core's (`angzarr_bus::event_hub`),
which decides what the handler is given, in what order, and what waits. The
host gives the tasks a place to run (`Spawn`) and the time (`Time`).

- **Told by commits, with their events.** The hub is told which stream has
  events, how far, and is given them. It hands them from the handler's position
  on, and reads from the store only the ones missing before them: what was
  committed while nobody was told, what it had no room for in memory, and what
  waited behind a dead letter. The position and a suspension are read at every
  turn. It never looks through the store for work, nor for anything at a start.
- **One event of a stream in flight**, always, so a stream is handled in
  order; no order crosses streams, and as many streams at once as the handler
  has instances.
- **A position is one mark** per (handler, stream), under the handler's name:
  written once every message of its step is answered, or for a projector after
  it answers. Delivery is at least once.
- **A failure stops its stream**, and it alone, at the event, whose letter is
  kept ([above](#a-handlers-failure-and-its-position)); what the handler needs
  being away holds it until that is back. Each is reported as it
  happens (`Report::Failed`).
- **An event the store misses holds its stream** as a failure does: a sequence
  is never skipped. A purged stream is handed its tombstone, an event at the
  next sequence.
- **A policy's or a reactor's event is a step that sends directly:** the
  kernel reacts, routes and stamps the outputs, sends each as a step in its
  target, and moves the position once every one is answered: accepted, a
  duplicate, or refused, the refusal handed back to the handler. A target that
  cannot answer holds the stream, its position where it was, and only the
  messages of the step not yet answered are sent again (rulings 366, 409). A
  crash before the position moves hands the event again; the outputs' ids are
  the same, so a target that has one answers DUPLICATE.
- **Another process's handler** is told through a feed
  (`angzarr_bus::event_hub::Feed`): a broker's, or the event stream service's
  subscription.

### Re-runs

There is no switch (angzarr decision 13.4). A policy's command id is
UUIDv5(trigger, the policy's component name, index) and names nothing else: not a rules
version, not the policy's code. So:

- **A re-run deduplicates.** Running a trigger again (after a crash, a retry)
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
    failure: Option<FailedEvent<'a>>, reactor_state: Option<StateWrite<'a>> }
pub struct StateWrite<'a> { stream: StreamRef<'a>, expected: u64, state: &'a Snapshot }  // the version it read
pub struct Append<'a> { stream: StreamRef<'a>, expected: u64, pages: &'a [EventPage],
    snapshot: Option<&'a Snapshot> }                                       // the stream's, when one is due
pub trait SnapshotStore { /* read_snapshot, read_reactor_state: each written only by a write */ }
pub trait PositionStore {
    fn position(&self, key: PositionKey<'_>) -> impl Future<Output = Result<u64, StoreError>>;   // the next event the handler is to handle
}
pub trait Store: EventStore + SnapshotStore + PositionStore {}
```

**There is no unit of work.** A handling step makes ONE atomic `write`:
optionally one stream's pages at the length the step loaded and its
snapshot when one is due, with the step's positions and a reactor's state, or the
dead letter of the event it failed on, landing together or not at all. Nothing is held open between a step's
reads and its write; a race is caught by the expected length
(`StoreError::Conflict`: the step runs again under its cap, and its dedup
lookup finds the winner's events if it was the same command). Stores take
`&self`, so one handle is shared.

**Several processes on one store do the same work.** Two processes
running the same policy, reactor or projector on one store (two
copies of an application on one SQLite file, say) take no lease and no
claim: each does the step on the events owed it, whether they came with
their commit or were read, and the store decides which result stands. Every reader's position moves by a mark
conditional on the position its run read (`StoreError::PositionMoved` when
another instance moved it), in the step's one write with its events
(`step_write`), a reactor's state by a write conditional
on the version read (`StoreError::ReactorStateMoved`), and every append is conditional on the
length its step loaded (`StoreError::Conflict`). The loser's step is
covered when the winner moved the position to its next or past (nothing
of it lands);
otherwise the refusal is the step's caller's, which runs the step again on
what the store now holds (an aggregate's command
under the race re-run cap) or answers it. Both processes may send
a step's outputs; an output's id is derived (`ids::reaction_id`), so the
target finds the first one's events and answers the second DUPLICATE.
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
| `correlation_id`, `recorded_at` | the rest of `EventMeta`, `recorded_at` for `ReadUntilTime` |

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
`DeleteStream` (`App::delete_stream`) answers
`ANGZARR_REASON_PURGE_NOT_ENABLED`, and a handler's delete is logged and not
sent, each removing nothing, and no code that removes history is compiled in
(`just plain-purge` runs them on the plain build); both flavours are built
and released, and the suites run in both. READING a tombstone is in every
build, so a default build folds a store a purge build wrote), `ReadStore` (a read-only unit whose reads
all see the moment it began, so a reader listing `covers` and reading each
stream never mixes two moments), `Watch` (a change token: equal tokens
from one handle mean nothing was committed between), `ReadUntilTime`,
`ListStreams`, `Processed` (one handler's record,
its positions per stream, which a purge never touches: what a driver
compares with the store's listing to find a stream gone) and
`DeadLetterStore`.

**A delete** is asked for by the host (`Kernel::purge`), by a request
(`Kernel::delete_stream`, `StreamAdminService.DeleteStream`) or by a policy or a
reactor (`Outputs::delete`, declared in its `sends`). A handler's goes out after
everything else of its answer is answered, what its refusal callback sends
included, and not at all while any of that failed; the stream its event is on
goes last, for the event, which brings the others about again, goes with it. A
delete names its stream alone: an expected sequence or a handler to wait for is
the handler's bug, and a request that names handlers is refused as not built. A
stream that is not there, or is deleted already, counts as deleted. A caller who
waits for a projector to have his events is answered
`ANGZARR_REASON_STREAM_PURGED` for it if the stream is deleted first.

**An edition's name** has its place in every address and store key, and no
edition exists: an input, a read, a subscription, a purge or an operator's call
that names one is refused as malformed, INVALID_ARGUMENT, before anything is
read or recorded (rulings 258, 261 to 266, 417), and so is a file to import. The
router refuses it as well, before any business code, so that no program takes a
trial for the real thing. A store reads a stream by its whole key: what it
holds under an edition's name is a stream of its own.

On SQLite (angzarr-store-sqlite) a write is one `BEGIN IMMEDIATE`, begun
and committed inside the call; the file is kept in WAL, so a reader waits
on no writer; the change token is the connection's `PRAGMA data_version`
with its `total_changes()`; migrations 0001 and 0002 are as released, and
0003 adds positions and the `correlation_id`/`recorded_at`
columns, filled for an existing file by a one-time backfill under the
migration's lock; 0004 drops 0002's store-wide commit position. Every
migration is named in its `migrations/sqlite/README.md`.

## Snapshots

A snapshot is angzarr's `Snapshot { sequence, state: Any, rules_version }`,
a framework optimisation, never business data. A state offers one with
every answer (`State::snapshot`), and the kernel writes the one a step that
writes events offers as the aggregate's storage policy says (decision 14.40,
`SnapshotPolicy`, a kernel setting, `Settings::snapshot_policy` and
`AppBuilder::snapshot_policy`, and for an application `run` from its
config, `store.snapshots`): once the stream has gained the policy's
events since its stored snapshot (since its start, with none that fits), 100
by default, and an aggregate the policy names at its own. It is stamped with the last event's sequence and the rules version
the events carry, and kept newest only (each replaces the last: the
store's one retention). It is in the step's one write, with the events it
is taken after (`Append::snapshot`): it lands with them. One too large for
the store is left out, and logged: the write is made once more without it, on
the same condition (ruling 271). A store that cannot be written fails the
step, nothing landing. A state that offers none has none written. `Stream::snapshot` makes
one from a stream run in memory, for the application to write. On
load the coordinator uses it only if `Catalog::snapshot_usable` (the
state's type, by the full name its type URL ends in, is the registered
state's, decision 14.101; and its rules version is the registered one, to
the letter, ruling 249), a typed aggregate's state restores
it (`Registry::snapshot_usable`: a state that takes no snapshots restores
none) and its sequence is below the head (one at or past it claims events
the stream does not hold: a purge left it, or it was written ahead of
them). Otherwise it is discarded and
the stream replayed from 0. The floor for the next `recorded_at` comes from
the store (`Slice::last_recorded_at`), not the snapshot.

## Dead letters

A dead letter holds an event that a handler could not handle, for exactly as
long as it is unhandled (`angzarr_ports::Letter`). A command or a fact has
none: its failure is its caller's answer, or, sent by a handler, a failure of
the handler's event.

- The step that gives an event up writes it, in the one write that leaves the
  position where it was (`Write::failure`): the handler and its kind, the
  stream, the event as it was written, how many tries failed over every step
  that did, and when and why the first and the latest of them failed.
- There is one for a handler and an event, under the same id while it stands.
- The write that moves the handler past the event removes it, as does a purge
  that removes the event.
- An operator lists them by pages (`list_dead_letters`), and has one, or every
  one of a handler or of a stream, put back (`Kernel::put_back`): the running
  handler is given the letter's event, and no later one, and he is told of each
  letter as its event ends (`PutBack::next`). What is behind that event comes with
  the stream's next event or a catch-up. If he leaves, no further letter is put
  back, and the event in hand is finished. It is judged by the store, the
  handler's position or the letter itself, and nothing but the handler's own step
  moves the one or removes the other. One whose event was deleted meanwhile is
  told as failed again, with `ANGZARR_REASON_DEAD_LETTER_NOT_FOUND` [proposed]: it
  was not handled, and the spec has no outcome of its own for it.
- Its why (`Why`) is a `reason`, the key the spec spells and its args as they
  were answered (decisions 14.37 and 14.48), never English; or a `transport`'s
  own, which the kernel never sets.
- It is read by handler, by stream or whole (`DeadLetterStore::letters`).

The host is told of each event given up (`Report::Failed`,
`Outcome::DeadLettered`) and of each try that failed before it, and
angzarr-embedded-host logs both, the first at error, for an operator to alert
on.

## The log seam

What the kernel accepts, or fails, is a `tracing`
event (`angzarr_embedded::log`), for whatever subscriber the application
installs; with none, nothing is written. A stale COMMUTATIVE command
accepted at the head is logged under `angzarr_embedded::conflict`, naming
its stream, the mode, the expected sequence, the head and the pairs matched
(C-1016), and nothing of it is recorded on its events. Each command and fact
that arrives, a client's or a handler's, leaves one line (AGG-RECORD-002,
C-1600), under `angzarr_embedded::command` or `angzarr_embedded::fact`: its
stream, type and id, and its outcome, `accepted`, `repeated`, `refused`,
`sequence_error`, `failed` or `unanswered`, with the sequences recorded or the
reason. A handler's message is sent again while it fails, and each sending is an
arrival. The line is an alert, at error, for a bug or crash of an aggregate's
handler (then under `angzarr_embedded::handler`), and for a handler's command,
or a compensation, to a stream that is over. A fact that any aggregate may take
and that its target does not is told of once, when its event is handled, by an
alert in place of its line (C-2146). An error stands in it with its code and its
args as they are (ruling 93), but for a value out of the payload; which two args
those are, and which arrivals leave no line, is in the module. A
store write refused for contention (`StoreError::Conflict` on an append,
`StoreError::PositionMoved` on a reader's mark,
`StoreError::ReactorStateMoved` on a reactor's state: another process or call
wrote first) is logged under `angzarr_embedded::contention` at each
refusal, naming the component that lost, the stream, the sequence it
expected, the one the store held, the refusal's code and its outcome:
`covered` (another instance did the step; this one's result is
discarded), `answered` (handed to the reader's caller, which runs it again
or answers it), `rerun` (an aggregate's command run again on the new head)
at warn, and `given_up` (at the race re-run cap) at error. An operator's act
is logged once, when it has ended, at info under `angzarr_embedded::acts`: what
it was asked for, and how many ended how, or the code it was refused with. The
test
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
thread and reading no clock, on every target; an App is given its host's
(`App::builder`, with no default), and a test gives its own. The host reads `angzarr.yaml`'s `retry` (`max_retries`,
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
| `KernelError::Malformed` | step 1 refused the book | `Invalid` |
| `KernelError::UnknownType` | a command or fact type the aggregate does not decode, after upcasting | `Invalid` |
| `KernelError::InvalidPayload` | a command or fact that decodes but is not a valid aggregate value (`WireError`: a required field absent, an undefined enum value) | `Invalid` |
| `KernelError::Router` | a status: the router's error, a handler's failure, the coordinator's ABORTED (`EXPECTED_SEQUENCE_MISMATCH`), an undeclared refusal (`UNDECLARED_REFUSAL`, INTERNAL) | by its status's class: a fatal bug `Bug`, ABORTED and a retryable bug `Retry`, the caller's statuses `Business` |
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
| an event's metadata | `v1::EventMeta { oneof causation { command: CommandCause, fact: FactCause }, correlation_id, recorded_at, rules_version }` |
| every id | `v1::Uuid` (16 bytes); text through `ids` at the boundary |
| derived ids | `ids::{compute_root, reaction_id, external_fact_id, marked_fact_id}` |
| a snapshot | `v1::Snapshot { sequence, state: Any, rules_version }` |
| the answer | `Answer::Accepted(Handled)` or `Answer::Refused(Rejected)`; `Handled::delivery() -> v1::DeliveryOutcome { APPLIED \| DUPLICATE }`; `Handled::books() -> Vec<EventBook>` |
| a payload's version | its type URL (`pkg.v1.Foo` then `pkg.v2.Foo`) |

angzarr-embedded's own types are the ones angzarr has no message for, because they
are execution, not wire: `Checked`, `Identified`, `Contextual`,
`Envelope` (a checked, decoded page), `Stream`, `Rejected`, `Refused`,
`Catalog`, `Registry`, `Order`, `Kernel`.

## Key signatures

```rust
// step 1-2
pub fn check(input: impl Into<Input>, catalog: &Catalog) -> Result<Checked, Malformed>;
impl Checked { pub fn identify(self) -> Identified; }
// step 3-5: the chain's own, pub(crate)
async fn deduplicate<P: Port>(..) -> Result<Deduplicated, Failure<Rejected>>;
async fn load<P: Port>(..) -> Result<Contextual, Failure<Rejected>>;   // the conflict modes, the window read
async fn decide(..) -> Result<Decided, Failure<Rejected>>;             // the declared refusal, commuting pairs
// the whole loop: one write per step, the chain settled before it returns
pub enum Answer<A = Handled> { Accepted(A), Refused(Rejected) }
pub const DEFAULT_WINDOW_CAP: u64 = 1000;
impl Settings {                                      // what an application's kernels share
    pub fn new(registry: impl Into<Arc<Registry>>) -> Settings;
    pub fn window_cap(self, cap: u64) -> Settings;                 // the longest window decided on
}
impl Kernel {                                        // owned: cloned into a task
    pub fn new(settings: impl Into<Arc<Settings>>) -> Kernel;
    pub async fn handle<D: Aggregate, S: Store>(&self, store: &S, book: CommandBook,
        now: Timestamp) -> Result<Answer, Failure<Infallible>>;
    pub async fn record<D: Aggregate, S: Store>(&self, store: &S, book: ReferenceBook,
        now: Timestamp) -> Result<Handled, Failure<Infallible>>;  // a fact: never refused
    // a stream as step 3 loads it: the newest usable snapshot, the events after it
    pub async fn load<D: Aggregate, S: Store>(&self, store: &S, stream: &Cover)
        -> Result<(Stream<D>, u64), KernelError>;
    // shape from the loaded state, send at that head; a send the head moved
    // past is loaded and shaped again, under the race re-run cap
    pub async fn handle_shaped<D: Aggregate, S: Store, P: Payload, T>(&self, store: &S,
        stream: &Cover, command_id: Uuid, now: Timestamp, shape: impl FnMut(&D::State) -> (Option<P>, T))
        -> Result<(Option<Answer>, T), Failure<Infallible>>;
    pub async fn handle_any<S: Store>(&self, store: &S, book: CommandBook,
        now: Timestamp) -> Result<Answer, Failure<Infallible>>;
    pub async fn record_any<S: Store>(&self, store: &S, book: ReferenceBook,
        now: Timestamp) -> Result<Handled, Failure<Infallible>>;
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
  `Payload::into_any`, the client's `command_id`, parsed at the
  boundary with `Uuid::from_str` and refused 400 if it is absent or none, its correlation
  if any, its expected sequence from an `If-Match`-style header if any);
  sample the instant; call `kernel.handle::<D, _, _>`.
  `Handled::Duplicate` is answered as the original response. A client
  sending several commands gives each its own command id and one shared
  correlation.
- `Malformed` and `UnknownType` (`Recovery::Invalid`) are 400s; ABORTED
  `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH` is 412; a refusal
  (`Answer::Refused`) 422;
  `Retry` store failures are retried once with the same book; `Bug` is a
  500 and is already logged at error level (`log::HANDLER`), which an
  operator alerts on.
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
  client's command without an id is refused, and one without a correlation
  is its own; sent ids are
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
  events**, a zero-event decision is decided again, a deleted root refuses
  every message before business logic, dedup is per stream,
  a redelivered fact is found by its derived id, a rejection leaves
  nothing, a retry racing its original is never applied twice, **an
  applied retry is DUPLICATE whatever its expected sequence**); the
  coordinator's order (dedup, load, the conflict check, decode); a STRICT
  command whose expected sequence is not the head is answered ABORTED
  `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH` before business code; the rules version and
  state type an answer reports (stamped in full, refused when not the
  registered one); snapshots (one under another rules version or
  another state type is not offered, one at or past the head is not used,
  one that cannot be read is logged and not used).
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
  pairs and answers the mismatch otherwise, an expected sequence ahead of the head or a window past the
  cap is the mismatch; an undeclared refusal is INTERNAL
  `UNDECLARED_REFUSAL`.
- **handle.test.rs**: the chain as committed steps. A reaction's events
  carry its derived id and its produced provenance as causation; **a refused
  reaction keeps the command's commit and is Translated**;
  **a policy's error leaves its trigger unhandled and dead-lettered, by its
  code and args**; a chain deeper than its limit is
  refused; an input that names an edition is refused before business
  code and writes nothing; a policy's target is in its source's edition;
  each step loads what the steps before it committed; **every policy on a
  source runs for each of its events, in registration order**; **a policy's
  position moves once every output of its step is answered**; a step run again
  whose output already landed is a duplicate; a fact that cannot be recorded
  is never dead-lettered, its sender answered and a policy's position held; projections
  run after commit and a duplicate runs none; `handle` is a `Send` future.
- **handler_failures.test.rs**: a handler's failures through the kernel,
  on a CommandHandler it knows only by angzarr-router's trait and a
  hand-written table: **a typed refusal is the command's answer, with its
  object; a failure under any status is no refusal: a bug, and in a
  handler's step its event is dead-lettered**; retries under the backoff and jitter,
  handed back to a waiting caller.
- **tries.test.rs**, **direct.test.rs**: what becomes of an event a handler
  fails on: its tries, its letter and the stream's next event.
- **projectors.test.rs**: projectors' failures and sources.
- **angzarr-build-surface-app**: generated components end to end:
  emits in order, continuations, typed refusals, snapshots, conflict modes,
  a policy's refusal callback, projectors, and a hand-written component
  registered by its proto name beside them.
- **sqlite.test.rs**: the kernel over angzarr-store-sqlite on a file: a
  command and its policy step each commit and survive reopening; **a command's round trips
  to SQLite are measured**, not budgeted.
