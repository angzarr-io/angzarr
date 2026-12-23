# Embedded components as isolated tasks: design

Status: **target design**, reached by the slices of §5. S0's interface
tests are written; S1 and S2 are done; S3 to S7 remain, and parts of S4 are
in place (§5, S4). Tracked as task `gloomy-widget`, with the rows it relates to
(`hydrated-fiftieth`, `crested-wrongness`, `unsent-transfer`; §6).

Code is cited by symbol. A file is named only where a symbol needs one.

## 1. What and why

Each component of an embedded application (an aggregate, a policy, a
process manager, a projector) runs as its own tasks, behind the spec's
generated gRPC service traits, and every other component reaches it only
through a client of that trait. In one process the client is local: the
proto request moves over a bounded in-memory channel with a one-shot reply,
with no serialisation, no network and no loopback transport. Across
processes the client is tonic's. To a caller a local component, a child
process and a distributed one are the same trait.

Why:

- **Stalls are isolated.** A component that blocks, or waits out a retry
  window, holds only its own tasks. The inline chain (§2) holds the caller
  and every component after it. Tasks isolate stalls, not panics: a release
  build aborts on panic.
- **Embedded ports to multi-process by swapping the client.** That holds
  only if no state is shared between components, only proto messages cross
  the channel, both clients answer with the same codes, reason keys,
  deadline and cancellation, and nothing is ordered beyond what the spec
  promises. §2.3 lists what breaks those rules today.
- **angzarr is a library.** It spawns onto the host's executor and starts no
  runtime of its own.

Done when the embedded and ports conformance suites pass with every
component on tasks, both clients pass the same service suites, and no
angzarr code starts its own runtime.

## 2. The runtime today

### 2.1 The command path: `Kernel::handle` and `Kernel::record`

- `Kernel<'k>` borrows everything it uses:
  - `&'k Registry`, `&'k dyn DeadLetterLog`, `&'k dyn Time`,
    `&'k SnapshotPolicy`, `Option<&'k dyn Publishes>` and `&'k dyn Metrics`;
  - the store, as a generic `&S: Store` on each call.
  - Nothing it holds is `'static`, so none of it can move into a spawned task.
- `Kernel::handle` calls `handle_refusable`, then `handle_checked`, then
  `chain`. `chain`:
  1. builds one `Run<'k>`, the step's mutable state: `recorded: Recorded`
     (the books and histories it wrote) and `letters: &CallLetters` (one
     dead-letter sink for the call);
  2. runs `Run::origin` (dedupe, load, decide, write) on the caller's
     future;
  3. runs `finish`, which hands a SIMPLE call's named projectors what the
     call committed (`project_waited`). Every other reader, policy,
     process manager or projector, the registry's included, is the bus's
     (decision 14.171; §2.2).
- The caller awaits its own step and its named projectors.
  `Handled::Applied(Recorded)` carries the call's books; a named
  projector's failure is the call's
  (`KernelError::SyncProjectionFailed`), its decision committed.
- **A sync call's named projectors** (`Kernel::handle_sync`) are handed the
  call's books through `sync::Waited::project` (`project_named`,
  `project_committed`), guarded by `sync::guarded_dispatch`
  (`catch_unwind`): each from its position, the events between read from
  the store first, its mark moved past what it answered
  (`StorePort::write_mark`, through the crate's one `step_write`), so the
  stream's next commit does not hand those events again.
- **No bus given, the bus is driven on the caller's call.** An App with no
  bus (angzarr-embedded-host `driven.rs`) reads the store's change feed
  for a cursor before the call and, once the kernel has answered, drives
  the bus from it (`Bus::drive`, `angzarr_bus::Hub::drive`) until it is
  quiet: the registry's policies, process managers and projectors run in
  the caller's future, by the same handlers a served bus runs
  (`angzarr-embedded`'s `Driver`: driven, a failure leaves the work owed,
  never retried or held). A reaction's failure is not the caller's.
- `Kernel::resume` sends what a process manager's outbox still owes
  (`Run::relay_owed`); what else a crash left owed is run by the bus when
  an event of its stream next arrives, or at a catch-up an operator
  triggers (`Kernel::catch_up`).

### 2.2 The other paths

- **The bus** (angzarr-embedded `bus.rs`):
  - `Bus<'h, S, T>` wraps `angzarr_bus::Hub<'h, T, P, KernelDispatch>`, which
    borrows its positions (`&'h P`).
  - A bus serves the registry's policies and process managers
    (`Bus::registered`); a bus projector is a boxed `DynProjectorHandler`
    subscription.
  - The hub keeps per-(subscription, stream) marks in lanes:
    `Positions::marks` is read once per serve, and `CreditGate` admits by
    `OrderingKey` up to `Credit`, all inside ONE `serve` future (no spawn).
  - Every receiver is the bus's (decision 14.171): the registry's,
    subscribed by `Bus::registered`, and any projector subscribed beside
    them. Served or driven (§2.1), the handlers are the
    same.
  - **A policy step**, `Kernel::react_served` (`served.rs`), follows the
    outbox design: `Run::orders` (`PolicyComponent::react` in-process
    through angzarr-router's `DynPolicyComponent`, its outputs checked and
    stamped), written to the outbox with the policy's position past the
    trigger in one write (`StorePort::write_managed`), then relayed
    through the one outbox path a process manager's outputs take
    (`Run::relay_entries`, `Run::send_owed`, `Run::sent`,
    `StorePort::clear_entry`):
    - a local target is decided in the same future (`coordinator::decide`
      over the target's `DynCommandHandler`) and written through the
      `StorePort`;
    - a remote target is reached through `forward` (`CoordinatorPort`).
    - An output left owed holds only its target; it is sent again at the
      owner's next step (`Run::relay_owed_first`), when its subscription is
      next opened (`Kernel::relay_served`), and on the host's clock
      (`Kernel::resend_owed`).
  - **A process-manager step**, `Kernel::manage_served`, is served as a
    policy's is: its events, its position and its outputs' outbox entries
    in one write, then each output sent. A registry holding a process
    manager over a store with no outbox is refused
    (`KernelError::ProcessManagerWithoutOutbox`).
  - `Kernel::project_served` handles a projector's item, its mark written
    by the hub.
  - A subscription reports where it stands, served by a running serve or
    not and the streams a failure holds (`angzarr_bus::Standing`,
    `Bus::standing`): its part of the component's readiness (decision
    14.159). A serve's start catches nothing up (decision 14.166): a stream
    is filled when an event of it arrives, or by a catch-up an operator
    triggers through the standing (`Kernel::catch_up`).
- **Catch-up**: `CatchUp<P>` (`projector.rs`) is a projector path the
  application runs, its marks in memory (`HeldRecord`) or in a `Positions`
  tracker the subscriber supplies (`CatchUp::tracked`).
- **The App** (angzarr-embedded-host `app.rs`):
  - `App<R: Stores>` holds its `Host`, its stores, and an `Arc`-shared
    `Core` (registry, seams, settings) that its bus's serve shares. Every
    public call builds a borrowed `Kernel<'_>` over the core.
  - `off_worker` wraps a call in `tokio::task::block_in_place` when
    `business_may_block`.
  - **The App hosts the bus.** `AppBuilder::bus_over(transport)`
    (a transport that also publishes, such as angzarr-bus-nats'
    `NatsTransport` over the host's client) or
    `AppBuilder::bus_from_store(every)`; its serve is a task
    handed to the host's spawner (`AppBuilder::spawn_on`). It is offered over
    one store (an `Arc` of the host's adapter). `App::readiness` is each
    component's readiness (BEHIND from the bus, DEGRADED and UNDELIVERED
    from the store's letter counts), never its health, which stays SERVING;
    `App::shutdown` drains it first (`Shutdown::bus`).
  - **`AppBuilder::start` returns `Result<App, Misconfigured>`**: it
    resumes each store (`Kernel::resume`), then builds the bus and
    subscribes the registry's receivers; a subscription the bus refuses
    fails the start, the App stopped again first.
  - Given no bus, the App drives one on each call (§2.1); given one, the
    same receivers are served on its task.
  - `App::exposure` says who may reach each aggregate from outside
    (angzarr-coordinator's `Exposure`, built from the config): every edge
    in front of the App asks it, and the App's own calls ask nothing.
- **The host's children** (`host.rs`, `remote.rs`):
  - **The host gives the socket directory**: `Host::launcher(config,
    socket_dir, fs)` and `run(config, socket_dir, fs, spawn, register)`.
    `runtime_socket_dir` takes the `XDG_RUNTIME_DIR` value the host read;
    the crate reads no environment variable and has no default directory.
  - **The host gives the filesystem** (`fs`, rust-support's
    `file_system::Fs`), required, with no default: the config's read, the
    store's backup before a migration and the children's socket files are
    on it, and SQLite and a child open theirs where it places them.
  - **Every task is the host's** (S1). The spawner is
    `Launcher::spawn_on(Arc<dyn Spawn>)`, else a `TokioSpawn` on the runtime
    `Launcher::start` is awaited on, else `HostError::NoRuntime`; the App
    requires one (`AppBuilder::spawn_on`, else `Misconfigured::NoSpawner`)
    and `run` takes it. Handed to it: each child's supervisor, the copy of
    each of its output streams (`output.rs`), the App's bus, the blocking
    read of the config's file, and every task a child's gRPC channel keeps
    (tonic's connection and request buffer, hyper's HTTP/2 connection, and
    each call's), through hyper's executor seam (`rpc.rs`'s `OnSpawn`,
    given to tonic's `Endpoint::executor`). The spawner runs them on a tokio
    runtime: the children are `tokio::process` children, and the channel's
    socket and timers are tokio's. `Spawn` is angzarr-proto's, beside the
    `MaybeSend` bounds, re-exported by angzarr-ports and angzarr-embedded.
  - A child is called through `RemoteCommandHandler`, `RemotePolicyHandler`,
    `RemoteProcessManagerHandler`, `RemoteProjectorHandler` and
    `RemoteUpcaster`, which implement angzarr-router's traits by calling the
    generated tonic clients over the supervised `Link`'s channel,
    angzarr-proto-status mapping errors back.
  - The seam is tokio-specific; angzarr-embedded-host is native only, so that
    is allowed.
- **The gRPC edge** (angzarr-coordinator-grpc, which angzarr-embedded-serve
  serves the runtime through): `Server::builder(Arc<dyn Spawn>)` hands each
  listener's task to the host's spawner, and `Edge::new(coordinator,
  Arc<dyn Spawn>)` each subscription's served half. Within a listener's
  task, tonic (0.14.9) serves each connection, and does each TLS handshake,
  on a task it starts with tokio itself (`tokio::spawn`, hyper-util's
  `TokioExecutor`, a `JoinSet`), so on the runtime the listener's task runs
  on: tonic's server builder has no executor to give.
- **Threads angzarr starts itself:** angzarr-store-sqlite's `sqlite.rs`.
  It is not a runtime. The kernel's waits are on the host's `Time`
  (angzarr-ports' `time`; the kernel's default, `Inert`, waits for
  nothing), and a component on tasks takes it too (§3, Q7).

### 2.3 Shared state that crosses a component boundary

| # | What is shared | Between | Symbol |
|---|---|---|---|
| X1 | One future: an App given no bus drives every receiver on the caller's call | the called aggregate, every policy, process manager and projector its events reach, every target | `Bus::drive` (angzarr-embedded-host `driven.rs`) |
| X2 | One `&Registry` read by all components, the targets' `DynCommandHandler` called directly | policy to target | `Run::attempt` through `coordinator::decide` |
| X3 | One store handle (`StorePort`) writing several components' rows in one step | the policy's outbox entries and position, then the target's events, then the entry cleared | `StorePort::write_managed`, `StorePort::write`, `StorePort::clear_entry` |
| X4 | The caller's answer carries other components' outcomes | caller and downstream components | `Handled::books`, `Failure::Downstream`, `Failure::Projection` |
| X5 | A SIMPLE call's named projector runs in the caller's future: its position is its own, but its run and its failure are the caller's | projector and command | `Kernel::project_waited`, `sync::Waited::project` |
| X6 | Rust-only metadata beside Describe | registry and component | `PolicyEntry::declared`, `DescribedProjector`, `name()`/`sources()` on the router traits |
| X7 | A source's upcaster called inside the policy's run | the source aggregate's upcaster and the policy | `Run::parts` through `Catalog::upcast_pages` |
| X8 | `Arc<Mutex<..>>` lanes inside the hub, shared by every instance of a subscription | within one component | `Hub` internals |

X8 is internal to one component and stays. X1 to X7 are what the tasks
remove.

## 3. Design

- **D1. The task boundary is the coordinator tier.**
  - Each component's coordinator role is its own task with its own inbox. It
    owns that component's positions, outbox and dispatcher; it is reached
    through the coordinator-tier service trait
    (`CommandHandlerCoordinatorService`, `PolicyCoordinatorService.Execute`,
    `ProjectorCoordinatorService.HandleSync/HandleAsync`), and it calls the
    business logic through the component-tier trait (`ProjectorService.Project`
    and so on).
  - A host-run projector is a component-tier implementation registered with
    its projector coordinator task.
  - A process manager is reached through a new
    `ProcessManagerCoordinatorService.Execute` rpc, reusing as much of the
    policy path as it can. It is a spec change (§4 item 8); S5 needs it, S0 to
    S3 do not.
- **D2. Send: generated `MaybeSend` service twins.**
  - Per service, angzarr-build generates a twin of tonic's server trait: the
    same rpcs and messages (`tonic::Request<M>` in,
    `Result<tonic::Response<R>, tonic::Status>` out, `&self`), its futures
    `MaybeSend`. It is named `<svc>_twin::<Svc>Twin`
    (`projector_coordinator_service_twin::ProjectorCoordinatorServiceTwin`),
    beside tonic's `<svc>_server` and `<svc>_client` modules. A twin is
    needed because tonic's traits require `Send` futures and a wasm
    component's are not.
  - On native the twin bridges to tonic in two ways:
    - `<svc>_twin::Served<T>`, a newtype serving a twin as tonic's server
      trait;
    - the twin implemented for tonic's `<Svc>Client<Channel>`, so the gRPC
      client is a twin.
  - Not two blanket impls (`impl<T: Svc> Twin for T` and
    `impl<T: Twin> Svc for T`), because together they make each trait
    unimplementable directly (E0119).
  - `tonic::Request` carries the caller's deadline (`grpc-timeout`) into the
    local client, which is what makes the two clients' deadlines the same.
  - `MaybeSend`, `MaybeSync` and `BoxFuture` are angzarr-proto's, so the
    twins in the proto crates reach them; angzarr-ports and angzarr-router
    re-export them, so their dependents name them as before. They are the
    one bound that differs by target: `Send` (or `Sync`) on every target but
    `wasm32`, and nothing there.
- **D3. Errors.**
  - There is one coded error type, angzarr-proto's `CodedError` (`code`,
    `key`, `args` and the `errors` it lists): tonic-free, wasm-safe, and
    every component's failure shape. It is the error inside the local
    machinery (S2); the twin (S3) speaks `tonic::Status`.
  - `CodedError` to and from `Status` is written once, in
    angzarr-proto-status, above angzarr-proto and tonic (its codegen only):
    for the generated local clients, angzarr-coordinator-grpc and
    angzarr-embedded-host. Not in angzarr-proto or angzarr-router, because
    neither may link tonic (R10, `just router-no-grpc`).
  - The S3 test compares the two clients' statuses byte for byte (code,
    message, details).
- **D4. Describe.** Each task answers `ComponentService.Describe` from its
  descriptor; registration builds the task from a `ComponentDescriptor`.
- **D5. Handle answers its own stream only.** Handle answers once its own
  stream has committed; it does not wait for the policies its command sets
  off. HandleSync also waits for the named projectors. `Failure::Downstream`
  and `Failure::Projection` go; `Kernel::resume` becomes each task's
  catch-up at start; the conformance tags `divergence_in_process_chain` and
  `divergence_no_outbox` go (S5). What the position and outbox design still
  owes on the inline chain (an outbox for inline policies, Handle answering
  its own stream) is built in S4 and S5, not on the inline chain first,
  because that work would be thrown away.
  - Projectors run on the bus: an App that registers projectors and hosts no
    bus is refused when it is built, with a coded `Misconfigured`. A wasm or
    kernel-only application that registers projectors adds a bus or drops
    them.
- **D6. One spawned task per instance.** A component is one dispatcher task
  plus `credit` instance tasks, all spawned when it starts and none after. A
  blocking business call stalls its own instance only, on a multi-thread
  runtime.
- **Q4. A full inbox sheds the call**: a new core key,
  `ANGZARR_REASON_COMPONENT_BUSY {component}`, UNAVAILABLE, retryable,
  answered by the dispatcher as it takes the call in, never queued and never
  blocked. A call that can start at once is not refused, however many wait
  on other streams. Shed, not block, as
  Akka's non-blocking bounded mailbox and Orleans' load shedding do (§7). The
  spec text is drafted in §4.
- **Q7. The host supplies `Time`.** A component's deadlines and backoff are
  timed on the `Time` it is started with (`component::start`),
  and there is no default: `Inert` completes every sleep at once, so a
  deadline timed on it would pass at once. The tokio-timer `Time` is
  angzarr-embedded-host's `TokioTime` (`time.rs`).
- **Q8. Catch-up.** `Kernel::resume` goes: each task catches up from its own
  marks at start. `CatchUp` stays, with its public API: the
  `angzarr_bus::Positions` trait and subscriber-supplied trackers
  (`CatchUp::tracked`) are kept as part of the one position mechanism, and
  `CatchUp` is reimplemented over a hub subscription.
- **Q9. Architecture check.** archlint is extended to angzarr-embedded (S7).
- **Q11. Cancellation.** A dropped local call cancels the handler only before
  its store write begins. Once the write has begun the step completes and
  its answer is discarded. The write is atomic, so neither side of it loses
  data; completing a begun step keeps the component's positions and outbox
  in step with what it wrote, and a gRPC server likewise gives no guarantee
  to cancel between its write and its answer.
- **Q12. A caller's deadline**: a new core key,
  `ANGZARR_REASON_DEADLINE_PASSED {deadline}`, DEADLINE_EXCEEDED. The local
  client answers it when the caller's deadline passes; the gRPC server
  answers it when it cuts a call at its `grpc-timeout`; and the shared status
  mapping turns the tonic client's own timeout (no answer at all) into it.
  Why a key: decision 14.51 (reason-keys.md §7) gives every retryable
  failure a key, and `CodedError` cannot be key-less. Not
  `ANGZARR_REASON_HANDLER_UNAVAILABLE`, because that key (§10.8) is the
  coordinator's timeout on the business process, travelling UNAVAILABLE,
  not the caller's own deadline.
- **Q13. A call to a stopped component**: a new core key,
  `ANGZARR_REASON_COMPONENT_STOPPED {component}`, UNAVAILABLE, retryable,
  specified with `COMPONENT_BUSY`. Not `ANGZARR_REASON_HANDLER_UNAVAILABLE`,
  because its args (`stream`, `aggregate`) fit an aggregate only, and a
  stopped projector or policy has neither.
- **Q16. Stopping.** Calls accepted into the inbox before stop is asked are
  served; only calls made after it are refused (`COMPONENT_STOPPED`).
  Accepting a call is a promise to serve it.
- **The channels.** S2's inbox is `futures-channel`'s mpsc and its reply a
  `futures-channel` oneshot: executor-free and wasm-safe. The inbox is
  unbounded and the dispatcher counts the calls waiting, because it
  empties it to look past a stream that is busy, so a full channel would say
  nothing of what waits. It is a dependency of angzarr-bus, named with its
  reason in the crate's manifest, and it passes `just lint-deps`.
- **Positions across processes.** Two processes serving one component
  duplicate work rather than lease or claim streams; a store write refused
  for sequence contention (`StoreError::Conflict`, `PositionMoved`,
  `ReactorStateMoved`) is logged at warn or above.

## 4. Public contract changes

Each is shown to the owner before it lands.

1. `Kernel<'k>` (borrowed) becomes an owned or `Arc`-held runtime.
   - It is started with a `Spawn`, owns its tasks, and returns local clients.
   - `Kernel::new(&registry)` and the borrowing builder setters (`log_with`,
     `time_with`, `metrics`, `publish_to`) take `Arc<dyn ..>`.
   - Affects the App, the conformance crates and ctxloom.
2. `Handled`, `Recorded` and `Failure`: Handle answers its own stream;
   `Downstream` and `Projection` are removed (D5).
3. `Registry`:
   - the four handler registrations take generated service implementations;
   - `name` and `sources` come from the descriptor (Describe);
   - `Bus` and `Host` in angzarr-embedded change (an owned hub).
4. angzarr-bus: `Hub<'h, ..>` and `&'h P` become owned or `Arc`. `Dispatch`
   may gain a sync drive (`HandleSync` through a lane).
5. angzarr-embedded-host (its spawner, `Launcher::spawn_on` and a required
   `AppBuilder::spawn_on`, is S1's, in place):
   - the bus is offered per store key, not over one store only, behind the
     same `bus_over` and `bus_from_store` API, and `start` returns once
     every subscription is subscribed;
   - the `Remote*Handler` types become tonic clients of the twin traits.
6. Proto crates and codegen:
   - generated `MaybeSend` service twins with `Served<T>` and the tonic
     client as a twin, in the proto crates;
   - generated `local::services::Local<Svc>` clients in angzarr-embedded,
     which then depends on angzarr-proto-transport-distributed (and
     angzarr-proto-component `services`);
   - codegen goldens change, then `ANGZARR_EMBEDDED_REV` and
     `ANGZARR_BUILD_REV` move in a later commit;
   - new public module `angzarr_bus::component` (S2, in place), and
     `angzarr_embedded::testing::{LocalPool, Watched}` for an application's
     tests.
7. angzarr-ports: a persisted first-failure time on the outbox or position
   row (S6), with a conformance case every store runs.
8. Spec (angzarr-project):
   - the reason keys `COMPONENT_BUSY` (Q4), `DEADLINE_PASSED` (Q12) and
     `COMPONENT_STOPPED` (Q13);
   - `ProcessManagerCoordinatorService.Execute` (D1);
   - the HandleSync and Handle answer wording in embedded's tags.
9. `Kernel::resume` removed; `CatchUp` reimplemented behind the same API
   (Q8); `OnHandlerFailure` moves to the policy task's config.
10. New dependency: `futures-channel` in angzarr-bus.

**The spec decision for Q4, drafted** (for angzarr-project; its number is
the next free decision, the key's the next free value of `AngzarrReason`):

> **14.NNN A component whose inbox is full sheds the call:
> `ANGZARR_REASON_COMPONENT_BUSY`.** A component's coordinator holds a
> bounded number of calls waiting to start. A call that finds no room is
> answered at once, never queued and never blocked:
> `ANGZARR_REASON_COMPONENT_BUSY` (UNAVAILABLE; args `component`, the
> component's registered name). Nothing ran and nothing was written. Bug,
> retryable (decision 14.37): the caller resends under its retry cap with
> backoff and jitter; at the cap a policy's or a process manager's input is
> dead-lettered with this key and its args (decision 14.51), never
> `ANGZARR_REASON_RETRY_CAP_EXHAUSTED`. The embedded runtime answers it from
> a component task's inbox; a distributed coordinator answers it when its
> concurrency limit sheds a call, so a client sees the same failure
> whichever runtime serves it. Event delivery from the bus never answers it:
> a full subscription does not pull. Additive. `reason-keys.md` §10 (a new
> section); `reasons.en-US.ftl`:
> `ANGZARR_REASON_COMPONENT_BUSY = { $component } is busy; try again`.

### wasm32 constraints

- angzarr-embedded gains no executor dependency. It takes `Spawn` from the
  host: a browser host wraps `wasm_bindgen_futures::spawn_local`; on tokio,
  `Handle::spawn`.
- `BoxFuture` and `MaybeSend` make the spawned future `Send` only off wasm.
- The channels are executor-free and wasm-safe (`futures-channel`).
- Deadlines and backoff use the `Time` the host supplies (Q7).
- tonic's stubs compile for wasm32 (checked for angzarr-proto-component
  `services`), but they need `Send`; hence D2's twins.
- On wasm there is one thread, so "N instances" interleave cooperatively.
  Stall isolation holds only for a business call that yields; a blocking
  call blocks everything.
- angzarr-router stays tonic-free (`just router-no-grpc`, R10). The twins
  live in the proto crates; `just wasm-router` is unaffected.

## 5. Slices, in dependency order

Every slice keeps main green: `just check`, `just wasm` and
`just wasm-router`. Each names its acceptance tests as sketches; tests live
in `*.test.rs` beside the code and say why.

### S0. Design by test: the tests that fix S1 to S3's interfaces (written)

The tests on branch `test/gloomy-s0-interfaces` fix the interfaces. S1's and
S2's are in place and green, brought to what the design settled since: the
local client's in angzarr-bus (S2 lists their form). S3's, the dual-client
harness, waits for S3:

- angzarr-embedded-serve's dev-dependencies gain tonic's `server` and
  `router`, tokio's `net` and tokio-stream, for the dual-client harness.

| Test | Fixes |
|---|---|
| `local.test.rs::a_full_inbox_answers_component_busy_at_once_and_never_blocks` | `waiting` counts requests accepted that could not start at once (in flight is `instances`'); the refusal is ready once the dispatcher has run, while the others still wait; `CodedError { code: Unavailable, key: ANGZARR_REASON_COMPONENT_BUSY, args: {component} }`; accepted requests still run, the refused one never does |
| `local.test.rs::the_component_busy_key_is_the_specs_and_names_the_component` | the key is the spec's, args `["component"]` (`angzarr_proto::reason_key_args`) |
| `local.test.rs::each_call_receives_its_own_answer_once` | one-shot reply per call; each request served once |
| `local.test.rs::two_requests_for_one_stream_run_in_order_on_one_instance` | per-stream FIFO, one stream on one instance, however many are free |
| `local.test.rs::requests_for_distinct_streams_run_together_up_to_the_credit` | distinct streams in parallel up to `instances`; a freed instance takes the next |
| `local.test.rs::a_caller_that_drops_its_call_cancels_the_handler` | dropping the call drops the step's future; its instance is free again |
| `local.test.rs::a_call_past_its_deadline_answers_deadline_exceeded` | the deadline is timed on the host's `Time` (one `sleep(span)`); the answer is DEADLINE_EXCEEDED under `DEADLINE_PASSED`, naming the instant (Q12); the step's future dropped |
| `local.test.rs::a_stopped_dispatcher_finishes_in_flight_and_refuses_new_calls` | `stop` refuses new calls at once (`Unavailable`, `COMPONENT_STOPPED`, `component` arg; Q13), answers what was accepted (Q16), ends when every task has ended (`LocalPool::live() == 0`) |
| `local.test.rs::a_call_is_a_static_send_future_that_borrows_nothing` | the call future is `Send + 'static` and outlives its client (compile-time) |
| `component.test.rs::a_components_tasks_are_spawned_only_through_the_hosts_spawner` | `start` spawns exactly 1 + `instances` tasks through the host's `Spawn`, a call spawns none, nothing runs until the host's executor runs |
| `local_pool.test.rs::local_pool_runs_tasks_woken_by_one_another_until_stalled` | `LocalPool`'s contract |
| angzarr-embedded-serve `dual_client.test.rs::projector_service_suite_passes_over_the_local_and_the_grpc_client` | the S3 harness: one suite through `LocalProjectorCoordinatorService` and tonic's `ProjectorCoordinatorServiceClient` over loopback, against one twin implementation; answers, statuses (code, message, details byte for byte), the caller's deadline (`Request::set_timeout`) and HandleAsync's UNIMPLEMENTED must be equal. It does not compile until S3 gives it the symbols it names (`<svc>_twin::{Twin, Served}`, `angzarr_embedded::local::services::LocalProjectorCoordinatorService`; angzarr-embedded-host's `TokioSpawn` is S1's), because stubbing them is S3's design itself |

The shared fixture is angzarr-bus's `component_fixture.test.rs`: `Gated` (a
`Step` whose requests wait on gates the test opens, recording started,
finished and dropped, and whose books come to what the test scripts),
`ManualTime` (the host's `Time`, moved by the test) and `Rig`, both on a
`LocalPool`.

### S1. The spawn seam, host-supplied, wasm-capable (done)

- **angzarr-proto:** `pub trait Spawn: MaybeSend + MaybeSync { fn spawn(&self,
  task: BoxFuture<'static, ()>); }`, beside the bounds, so every crate that
  starts a task (angzarr-coordinator-grpc as well as the embedded runtime)
  takes the one trait; angzarr-ports and angzarr-embedded re-export it.
  `BoxFuture` is `Send` only off wasm. No executor dependency.
- **angzarr-embedded-host:**
  - `TokioSpawn` (`TokioSpawn::new(Handle)`, `TokioSpawn::current()`),
    beside `TokioTime`;
  - `Launcher::spawn_on(Arc<dyn Spawn>)`; the tokio runtime remains what the
    child I/O needs, which is native only;
  - the copies of a child's output, the App's bus and the config's blocking
    read are tasks on the seam;
  - `AppBuilder::spawn_on(..)` is required, with no default runtime; its
    absence is `Misconfigured::NoSpawner`;
  - a child's gRPC channel keeps its tasks on the seam, as hyper's executor
    (`rpc.rs`'s `OnSpawn`; a direct dependency on hyper, the version tonic
    links).
- **angzarr-coordinator-grpc:** `Server::builder(Arc<dyn Spawn>)` and
  `Edge::new(coordinator, Arc<dyn Spawn>)`: each listener's task and each
  subscription's are the host's; tonic's own per-connection tasks are not
  (§2.2).
- **wasm:** the host passes a `wasm_bindgen_futures::spawn_local` adapter.
  angzarr links none of it; a compile contract under `just wasm` proves the
  shape.
- **Acceptance tests:**
  - angzarr-embedded-host
    `host.test.rs::supervisors_are_spawned_through_the_supplied_spawner`,
    `rpc.test.rs::a_childs_channel_runs_its_tasks_on_the_hosts_spawner` and
    `app.test.rs::an_app_without_a_spawner_is_refused_when_built`;
  - angzarr-coordinator-grpc
    `server.test.rs::each_listener_is_served_on_a_task_handed_to_the_hosts_spawner`
    and
    `tests/it/subscribe.rs::each_subscription_is_served_on_a_task_handed_to_the_edges_spawner`;
  - angzarr-proto
    `send.test.rs::off_wasm_the_hosts_spawner_is_shared_and_its_tasks_move_between_threads`,
    and `send_wasm.test.rs`'s `BrowserSpawn`: a non-`Send` future is
    spawnable through `Spawn` on wasm32 (a compile contract under
    `just wasm`);
  - S0's `a_components_tasks_are_spawned_only_through_the_hosts_spawner` is
    S2's.

### S2. A component on tasks, and its local client (done)

- **Module** `angzarr_bus::component` (its docs state the contract), generic
  over request and response, before codegen. In angzarr-bus, because the
  hub is its second user: an event and a call to one projector share one
  queue, one order for each stream and one limit.
  - `start(name, step, events, limits, spawn, time) -> Running`: one
    dispatcher and `Limits::instances` instances on the host's `Spawn`,
    told of the streams written by an angzarr-ports `Follower`;
  - `Step`: the component's own code, `wants` for the streams it reads,
    `hand` for a stream's next book and `call` for a request. `hand` answers
    where it left the stream (`Outcome`), and `call` may, or leaves it as it
    was; `Outcome::At` says whether something is left to read. Two methods,
    not one over both: a call's answer is part of what `call` returns, so a
    step cannot forget it;
  - `Running::{client, notices, lost, stop}`; `stop` answers `Stopped`, the
    streams still owed, the tasks the host's executor dropped, and the
    follower, for what is committed after the component ended;
  - `Notices::tell(touched)`: this one component told of a stream, whoever
    has the reason;
  - `LocalClient::call(stream, request, Deadline) -> Result<Response, CodedError>`;
  - `Lanes`, private: what waits, stream by stream, as plain state with no
    lock, waker, clock or executor.
- **Semantics** (each one a test):
  - too many calls waiting: `COMPONENT_BUSY` (Q4), but not for a call that
    can start at once; a notice is never refused, it merges into its stream's
    one entry;
  - a stream told of while an instance has it gets one more turn; else the
    step alone says whether there is more to read, not the head told;
  - one stream on one instance at a time, its calls in order, its calls and
    books in turns; different streams in parallel, the longest waiting first;
  - a caller that leaves takes back a call not yet started, and drops the
    step's future of one that runs, as tonic drops a server future on a
    client's cancel, until the step says its write begins
    (`Cancellation::close`, Q11);
  - a deadline passed answers `DEADLINE_PASSED`, DEADLINE_EXCEEDED, timed on
    the host's `Time` (Q7, Q12);
  - a stopped component answers `COMPONENT_STOPPED`, UNAVAILABLE (Q13);
  - stop drains the calls: what was accepted is served, new calls are
    refused (Q16); no further book is started, and what is owed is named;
  - a hold is a sleep of its own, made when the stream is held: measured by
    what passed, not by the wall clock, which can be set back;
  - a step never awaits a call that can come back to its component: neither
    would end (the contract of `Step`);
  - a panic is one step's failure, where panics unwind: a call is answered
    with it, a book is held with it; a task the executor drops leaves no
    caller waiting and no stream taken.
- **Dependency:** `futures-channel` (§3, the channels).
- **Acceptance tests:** S0's, with angzarr-bus's `component/lanes.test.rs`
  (the lanes alone), `component.test.rs` (notices, holds, panics, dropped
  tasks, the stop), `component_threads.test.rs` (all of it racing on several
  threads) and `component_wasm.test.rs` (a step that is not `Send`, a compile
  contract under `just wasm`).

### S3. Generated local clients and the `MaybeSend` service twins, plus the dual-client harness (remains)

- **angzarr-build and the proto crates:** per service, a `MaybeSend` twin
  (`<svc>_twin::<Svc>Twin`, D2), with, on native, `<svc>_twin::Served<T>`
  and the twin implemented for tonic's `<Svc>Client<Channel>`. Its bounds are
  angzarr-proto's `MaybeSend` and `BoxFuture`.
- **angzarr-build and angzarr-embedded:** per service,
  `local::services::Local<Svc>`, the twin implemented over S2
  (`Local<Svc>::dispatcher(name, Arc<impl Twin>)`, `Local<Svc>::new(client)`).
  It is generated into angzarr-embedded, not the proto crates, because it
  needs S2's machinery too, and angzarr-embedded depends on both. The request is an
  enum of the service's rpcs, keyed by its book's cover.
- **The status mapping crate** (D3), its licence row first.
- **Harness:** a suite generic over the twin (`async fn suite(client: &impl
  <Svc>Twin)`) runs against `Local<Svc>` and against the tonic client over
  loopback, and the answers must be equal. S0's `dual_client.test.rs` in
  angzarr-embedded-serve is the first. angzarr-coordinator-grpc's test UDS
  helpers exist. The tonic side is dev-only.
- **Acceptance tests (sketches):**
  - `projector_service_suite_passes_over_the_local_and_the_grpc_client` (S0);
  - `a_status_round_trips_its_code_reason_key_and_args_unchanged`;
  - `generated_twin_is_implementable_by_a_non_send_component_on_wasm32` (a
    wasm compile test);
  - codegen goldens blessed; the `ANGZARR_*_REV` move comes in a later
    commit.
- **Size:** about 400 lines in codegen, plus goldens.

### S4. Projectors on tasks; the bus owns their positions; sync calls move the mark (part in place)

In place:

- the App hosts a bus (`AppBuilder::bus_over`, `bus_from_store`;
  `App::catch_up`), and `AppBuilder::start` fails on a refused bus (§2.2);
- every receiver, the registry's projectors included, is the bus's
  (decision 14.171), driven on the call when the App hosts no bus (§2.1),
  and every projector keeps a position per stream through the shared
  `step_write`;
- a sync call's named projectors are handed the call's books from their
  positions, and their marks move past what they answered (§2.1).

Remains:

- **The projector task:** one projector coordinator task per registered
  projector, implementing `ProjectorCoordinatorService`:
  - `HandleSync(EventBook)` drives that stream's lane in the hub: it fills
    any gap from the store, calls `ProjectorService.Project` on the
    registered implementation, moves the mark and answers the `Projection`.
    A sync call is a direct call to each named projector, which fetches what
    it misses itself; it never waits on bus marks;
  - `HandleAsync` enqueues;
  - bus delivery and sync calls share the lane, so a re-delivery below the
    mark is dropped by the hub's dedup;
  - the registry's inline projector list becomes the registration of a
    projector task: `Registry::described_projector` takes any
    component-tier implementation (D1), and the child's
    `RemoteProjectorHandler` becomes the tonic client of `ProjectorService`;
  - `CatchUp` is reimplemented over a hub subscription, its API unchanged
    (Q8).
- **The kernel and the App:**
  - the kernel's in-call projector path (`Kernel::project_waited`,
    `project_named`, `project_book`) goes;
  - a sync call's named projectors are called through
    `LocalProjectorCoordinatorService`;
  - `Failure::Projection` goes;
  - an App that registers projectors and hosts no bus is refused when built
    (D5);
  - the App's bus is offered per store key, its builder API unchanged
    (§4 item 5); the host's adapter for a transport's error
    (`bus.rs`'s `Reported`) goes if the bus takes any `Diagnostic` as a
    transport's error;
  - `Hub<'h, ..>` and `&'h P` become owned or `Arc`, because a task is
    `'static`.
- **Bounds:** the hub keeps the credit (N instances). A full projector inbox
  on HandleSync is the caller's `COMPONENT_BUSY`.
- **Acceptance tests (sketches):**
  - `a_sync_call_reaches_a_host_registered_projector_and_moves_its_position`;
  - `the_bus_redelivery_of_sync_projected_events_is_dropped_below_the_mark`;
  - `a_failing_unnamed_projector_never_fails_the_command`. Why: a crash
    loses no projection, and a projector's failure is not the caller's;
  - `a_restart_resumes_each_projector_from_its_mark`;
  - `an_app_with_projectors_and_no_bus_is_refused_when_built`;
  - embedded-conformance: the projector_delivery scenarios bound through the
    task; C-0838 stays tagged unless bound.
- **Size:** about 1000 to 1400 lines; split as S4a (an owned or `Arc` hub,
  per-store-key bus; no behaviour change) and S4b (inline projectors
  removed).

### S5. Policies and process managers on tasks; Handle answers its own stream (remains)

- **The policy task:** one per policy, implementing
  `PolicyCoordinatorService.Execute`.
  - It is fed by its hub subscription and uses the `react_served` and
    `relay_served` outbox path for every policy.
  - Its outputs are relayed through the target aggregate task's local
    `CommandHandlerCoordinatorService.Handle/Record` client, never the
    target's handler directly (X2).
  - Every write is owner-scoped, and the store refuses a foreign row.
- **The process-manager task:** the same, over
  `ProcessManagerCoordinatorService.Execute` (D1).
- **The aggregate task:** one per aggregate, implementing
  `CommandHandlerCoordinatorService` (Handle, Record, HandleSync,
  RecordSync).
  - Keyed by stream, so commands for one stream are serialised. Optimistic
    races remain the spec's model; the keying removes most re-runs.
  - `App::handle_in` and the other verbs call its local client;
    angzarr-embedded-serve is the tonic server of the same trait.
- **Removed:**
  - the driven bus's run of policies and process managers on the
    caller's future (`Bus::drive`, angzarr-embedded-host `driven.rs`), and
    the relay deciding a target in the owner's future (`Run::sent`,
    `step` and `attempt` through `coordinator::decide`);
  - `Kernel::resume`, which becomes start-up catch-up per task (Q8);
  - `OnHandlerFailure` moves to the policy task's config.
- **Tags:** `divergence_in_process_chain` and `divergence_no_outbox` are
  removed or re-justified per scenario; C-0616 is bound.
- **Acceptance tests (sketches):**
  - `handle_answers_once_its_own_stream_commits_whatever_its_policies_do`;
  - `a_policy_stalled_on_one_source_stream_delays_no_other_stream_or_component`.
    Why: stall isolation is the point of the tasks;
  - `a_policys_outputs_and_position_land_in_its_own_write_then_relay`;
  - `a_crash_after_the_outbox_write_relays_verbatim_without_re_deciding`.
    Why: no purity requirement on a policy;
  - `an_aggregate_inbox_full_answers_the_caller_component_busy`;
  - embedded-conformance: C-0616 and the C-0996, C-1009, C-0732 and C-0733
    family re-examined (some become bindable, because asynchronous work
    exists).
- **Size:** about 1200 to 1800 lines.

### S6. The transient bound of decisions 14.148 and 14.149 (remains)

C-0977, C-1051, C-1098, C-1099 and C-1110. A policy on its own task can wait
out the window, stalling only its subscription; the inline chain cannot,
which is why S6 comes after S5.

- In the policy and process-manager tasks: delayed retries with growing
  backoff and jitter.
  - Defaults: a 24 h window, each delay at most 15 min.
  - The task's config sits beside `on_handler_failure`.
  - A window not longer than the short bound is refused at start, with a
    coded error.
- The first-failure time is persisted, so the window survives a restart: a
  port change (an `Outbox` entry attribute or a position-row attribute),
  with a conformance case in angzarr-ports.
- At the bound:
  - a fact becomes `rejected_fact`, its `source_component` the sender;
  - a process manager's trigger becomes `rejected_events` with
    `EDITION_NOT_FORKED`;
  - the position moves on.
- The stall holds only that subscription's stream lane.
- **Acceptance tests (sketches):**
  - bind C-0977, C-1051, C-1098, C-1099 and C-1110, and remove their
    `unbound_fact_stall` and `unbound_pm_transient` tags;
  - `the_first_failure_time_survives_a_restart`;
  - `a_window_no_longer_than_the_retry_cap_is_refused_at_start`.
- **Size:** about 400 lines.

### S7. Guards (remains)

- Every service's suite runs through both clients (the S3 harness), extended
  to each coordinator service as it lands (S4, S5).
- archlint (`archlint.toml`; tools/archlint checks the router's module rules)
  is extended to angzarr-embedded (Q9), with the rule: a component module
  references another component only through `local::` or generated client
  paths; no `Registry` handler reach-through from a task.
- **Acceptance:** `just selftest` proves the new archlint rule refuses a
  planted cross-component call.

**Totals:** about 3.8k to 5k lines across angzarr-embedded, angzarr-bus,
angzarr-embedded-host, angzarr-build and angzarr-codegen and the proto
crates, plus the conformance crates.

## 6. Related work and order

| Row / part | Relation |
|---|---|
| hydrated-fiftieth (1): a sync call moves the position; the bus re-delivery is dropped | **Is S4.** Registering and sync-calling a host projector work (`Registry::described_projector`), and the call moves the named projector's mark; the dropped re-delivery comes with projectors on the bus. |
| hydrated-fiftieth (2): a per-subscription caught-up signal | In place, as readiness beside health (decision 14.159): `angzarr_bus::Standing` (served, held streams), `DeadLetterStore::letter_counts` (degraded, undelivered), `App::readiness`. It survives S4, because the hub becomes the dispatcher. |
| crested-wrongness: owner-scoped `Write`, conditional marks, the process managers' outbox, catch-up then bus handover, every reader's position through one `step_write` | In place. S4 and S5 build on them. |
| crested-wrongness, the rest: projectors moved onto the bus, an outbox for inline policies, Handle answering its own stream, `Kernel::resume` removed | **In S4 and S5** (D5). |
| unsent-transfer (1) `Any.value` as `Bytes`; (2) no clone of pages no upcast rule names | In place. Fan-out of one `EventBook` to N task inboxes shares each payload's one allocation. |
| unsent-transfer (3): NATS publish forwards the stored bytes | Independent of this work (angzarr-bus-nats); it needs `Publish` to take bytes, which is the owner's call. |
| unsent-transfer (4): filter delivery by `type_url` before upcast | **After S5**, in the task's dispatcher, where it belongs once (the handler's declared inputs come from Describe, D4). Before then it would edit the delivery paths S4 and S5 rewrite (`Kernel::react_served`, `Kernel::manage_served`, `Kernel::project_served`, `Kernel::project_waited`, the hub's dispatch). |

**Order:**

1. S2 (done): its dispatcher starts on S1's `Spawn` seam, and its tests drive
   it with S0's `LocalPool`.
2. S3.
3. S4a, then S4b.
4. S5.
5. S6.
6. unsent-transfer (4).
7. S7's archlint rule, any time after S5. The dual-client suites grow with
   S3 to S5.

## 7. How others do per-key isolation and inbox backpressure

| System | Per-key isolation | Inbox full | Source |
|---|---|---|---|
| Akka (classic and typed) | One actor per key processes one message at a time. Cluster Sharding routes an entity id to one entity actor (from memory: the sharding docs). | A bounded mailbox: `NonBlockingBoundedMailbox` "discards overflowing messages into deadLetters". Blocking bounded mailboxes block the sender only with a non-zero `mailbox-push-timeout-time`. Akka discourages blocking. The ask pattern fails the caller with a timeout (from memory). | [Akka mailboxes](https://doc.akka.io/libraries/akka-core/current/typed/mailboxes.html) |
| Orleans | A grain activation per key is single-threaded and turn-based; requests run to completion unless reentrant. A cycle of non-reentrant calls deadlocks until the call times out. | Load shedding: the gateway answers `GatewayTooBusyException` when overloaded, a transient error to retry. A silo-side enqueued-request hard limit answers a rejection (from memory: `MaxEnqueuedRequestsHardLimit`, not confirmed in the current docs). | [Request scheduling](https://learn.microsoft.com/en-us/dotnet/orleans/grains/request-scheduling); [GatewayTooBusyException](https://learn.microsoft.com/zh-tw/dotnet/api/orleans.runtime.gatewaytoobusyexception?view=orleans-8.1) |
| Axon streaming processors | The sequencing policy (default `SequentialPerAggregatePolicy`) keys events to segments; one segment is handled sequentially by one thread (tracking) or by a pooled worker (pooled). | Pull-based: a processor reads from its token at its own pace, so there is no inbox to overflow. Failed events back off from 1 s, doubling to 60 s (tracking). Claims can be stolen when held too long. | [Axon streaming processors](https://docs.axoniq.io/axon-framework-reference/4.10/events/event-processors/streaming/) |

What this means for angzarr:

- For commands the model is Akka's non-blocking bounded mailbox and Orleans'
  load shedding: shed and fail fast, retryable (Q4).
- For event delivery it is Axon's pull model: the hub pulls from marks, and
  credit bounds the instances. A full event inbox never drops; it does not
  pull.
- So `COMPONENT_BUSY` on a full inbox applies to the COMMAND inbox (aggregate
  tasks, and HandleSync into a projector task), never to bus delivery. S2's
  dispatcher takes both: calls, counted and shed, and notices, merged stream
  by stream and never refused.
- One key on one instance at a time is Axon's segment and Akka's entity.
  Unlike Axon's, the keys are not pre-partitioned into fixed segments: any
  idle instance takes a key not in flight, as `CreditGate::admits` does.
- Orleans' deadlock-on-cycle warning applies: a policy task awaiting its
  target aggregate task while that aggregate's own chain awaits the policy
  would deadlock under fixed credit. The outbox relay makes it asynchronous:
  the policy awaits Handle only, and Handle never awaits a policy (D5).

## 8. Not confirmed

- That the tonic stubs of angzarr-proto-transport-distributed build for
  wasm32. Only angzarr-proto-component `services` was built. It matters once
  angzarr-embedded links them for the generated `Local<Svc>` clients.
- The twin's method shape (an `async fn` implementing a return-position
  `impl Future + MaybeSend`), which is checked only once S3 generates it: the
  dual-client harness stops compiling at its unresolved imports first.
- Orleans' silo-side hard queue limit and its exception name, and Akka
  Cluster Sharding's and ask-timeout's details: from memory; the Orleans
  docs reached show only `GatewayTooBusyException`.
- How ctxloom uses `Handled::books` and `Failure::Downstream`, and so the
  reach of D5 there: ctxloom's code was not read.
- The line estimates: against the files' sizes, not prototyped.
