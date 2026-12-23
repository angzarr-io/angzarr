# angzarr-router architecture

angzarr-router is the Rust client library's router, and the reference
router: the one part of a client library that calls business code
(decision 14.42). It routes an input to the business code registered for
its arm and type, folds the state it is given, runs the handler's `Emit`,
and answers what business code decided, on the component contract's
messages (`io.angzarr.component.v1`, decisions 14.78 and 14.118): an
accepted or refused answer, OK either way, and a status only when there
is no business answer (decision 14.124). Python has a native router of its own;
angzarr-project's handler-contract tier (`features/handler-contract/`,
with its fixtures in `fixture/`) is the complete contract of both, run in
CI against every router.

The router has no transport and no store. The host process serves the
component contract's gRPC services (`CommandHandlerService`,
`PolicyService`, `ProjectorService`, `UpcasterService`,
`ComponentService`) and hands their messages to the router; the
coordinator (core's, or the angzarr-embedded kernel) owns every read and
write around each call.

## What the router does, and what it leaves to the coordinator

| The router (this crate) | The coordinator |
|---|---|
| routes a command (`Handle`) or a fact (`Record`, 14.121) by type URL; fails a type nothing handles | upcasts every payload and event first, through the component's upcaster sidecar (14.39), and relays the type as sent beside an unknown type (`upcast_type_url`) |
| folds the starting state it is delivered and every page, in order | loads the snapshot, drops the pages it covers, decides when to write one (14.40) |
| runs the handler's `Emit` to its end as one decision, with no step cap (14.104) | appends the decision's events at the head it loaded, re-running a lost race on the new head (14.92) |
| answers the state after every input, with the build's rules version | stamps the events' meta and the snapshot's sequence and rules version |
| — | admits an input: deduplication, a process manager's start rule by `starting_types`; judges a command's expected sequence, a client's or an event handler's, by its conflict mode, a mismatch ABORTED `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH` (14.122) |
| answers `Describe` with the descriptor it was given, unchanged | validates the descriptor angzarr-cli generated |
| answers a refusal as an OK answer carrying the typed object (14.124), a failure as a status and a reason key with its args | owns its own keys, and classifies every status (14.37's four classes) |
| answers a policy's outputs for every event of the book, as business code returned them, each naming its cause's sequence | addresses, stamps and checks each output, and delivers it |
| runs the policy's one refusal callback, or answers `NO_REFUSAL_HANDLER` | reads the refusal off the target's refused answer, calls HandleRefusal, delivers the fact to the trigger's stream |
| runs a process manager's reaction and refusal callback over its state, answering its events, state and outputs (14.118) | keys it on the correlation id, appends its events, delivers its outputs |
| — | serves the client verbs (`HandleAsync`, `HandleSync`, `RecordSync`), `Subscribe` and `ListStreams` |
| answers an upcaster's rules keyed by sequence or `NoSequence` | calls the sidecar on every read path |
| — | builds every delivery well formed (no envelope guards in the router) |

## The API

`crates/router` is a public contract, documented on each item. Business
payloads are opaque `Any`s; the router calls thunks keyed by
fully-qualified type name.

- `Rebuilder<S>`: a state factory, per-type appliers (`apply`,
  `apply_with_context`) or one batched fold (`with_fold`), the state type
  (`with_state_type`), and the state's one codec (`with_state_codec`:
  decode the starting state, encode the state answered).
  `Rebuilder::of_message` takes all of them from a prost message.
- `AggregateDispatch<S>`: an aggregate: command handlers (`on_command`)
  returning an `Emit<S>` (`Emit::of(events)`, `Emit::none()`,
  `.then(step)`; a step fails with a `HandlerError`, its typed `Refusal`
  included), fact handlers (`on_fact`) returning a `FactEmit<S>` (the same
  shape, but its handler and steps fail only with a `Bug`: a classified
  bug, never a refusal; `Bug::new`, `Bug::coded`, `Bug::retryable`, and
  the deliberate `Bug::from_error` / `.bug()` for a std error), the rules
  version (`with_rules_version`), and the step-idempotence test helpers
  (`check_step_idempotent`, `check_fact_step_idempotent`).
- `ProcessManagerDispatch<S>`: a process manager, an event handler with
  its own state (14.118): reactions (`on_event`) and refusal callbacks
  (`on_refused`) over its state, each answering a `Reaction` of its own
  events and its outputs.
- `PolicyDispatch`: its `sends`, reactions (`on_event`,
  each naming its event's aggregate; its input aggregates are those, decision
  14.118), answering `policy::command` and `policy::fact` outputs)
  and the one refusal callback (`on_refused`).
- `ProjectorDispatch<P>`: the aggregates it consumes (`for_aggregates`, each
  named; no wildcard, 14.53), event folds (`on_event`), and a finish
  step answering the projection payload (`finish`).
- `UpcasterDispatch`: an upcaster's rules (`rule`, `split_rule`), each
  declaring the types it produces, each payload brought through every rule
  its type reaches, answered keyed (`dispatch`); and its description, what
  the sidecar answers `Describe` with (`descriptor`, decision 14.155), each
  rule in registration order, a second rule for one type included, by
  which the coordinator checks the rules and sends only what they take.
  The one implementation of an upcaster's rules: generic over the rule's
  error (`declare`), it is angzarr-embedded's `Upcaster` too.
- `RouterBuilder`/`Router`: one component per router (owner ruling: one
  coordinator, one component, one business process), and the descriptor
  it answers `Describe` with (`RouterBuilder::descriptor`,
  `Router::component_descriptor`). The traits `CommandHandler`,
  `ProcessManagerHandler`, `PolicyComponent` and `ProjectorHandler` let a
  runtime hold a component
  of its own (one in another process, say). They are kernel-facing and
  async (owner ruling 2026-10-30): their dispatch returns a future, `Send`
  on every target but wasm32 (`send::MaybeSend`, angzarr-proto's,
  re-exported through angzarr-ports), and so do the `Router`'s `dispatch_*`. The router's own
  components answer at once, a ready future
  around the business code's synchronous functions; business code is never
  async. Each trait has an object-safe twin (`DynCommandHandler`,
  `DynProcessManagerHandler`, `DynPolicyComponent`, `DynProjectorHandler`,
  boxed futures) that every
  implementor is, and whose `dyn` is the trait again: components are held
  and registered boxed as `Box<dyn Dyn…>`.
- `Refusal` (a typed refusal object, `Refusal::of(&message)`),
  `HandlerError`, `CodedError` and the reason keys (`error::AngzarrReason`),
  both re-exported from angzarr-proto, and the wire types re-exported as `pb`
  (core) and `cpb` (the component contract).

## Semantics

| Semantic | Contract |
|---|---|
| Folding | A delivered starting state (`EventBook.snapshot.state`) is decoded by the state's codec (`with_state_codec`; `of_message` decodes the state message); without one it is ignored. Then every page the book holds folds onto it, in order, whatever its sequence (14.40); pageless or unknown-type entries are skipped, never terminal. A starting state the codec cannot decode is `ANGZARR_REASON_PAYLOAD_UNDECODABLE` (DATA_LOSS, kind `snapshot`); a codec that panics is `ANGZARR_REASON_FOLD_FAILED` naming the snapshot's `sequence` and `type_url`. A page that fails to fold is a handler bug (INTERNAL, `ANGZARR_REASON_FOLD_FAILED`, or `ANGZARR_REASON_FOLD_FAILED_EMITTED` for a fold of the command's own events), whose metadata names the page's `sequence` and `type_url` (or the batch's `first_sequence` and `last_sequence`), the `state_type_url`, and the fold's own failure, when it is a key and args, as `cause` and `cause.<arg>` |
| Aggregate dispatch | `CommandHandlerService.Handle` takes a command, `Record` a fact (14.121): the verb picks the table, the payload's type the handler, before any fold. A type nothing handles is `ANGZARR_REASON_UNKNOWN_COMMAND_TYPE` or `ANGZARR_REASON_NO_FACT_HANDLER` (INTERNAL), naming `type_url`, the type it was given; a request with no book, page or payload is an input of no type. Handlers receive a `CommandContext`: the next sequence, had-prior-events, the cover, the input's arm and its provenance (a client's, a component's that produced it, or a fact's external origin), its identity, its correlation, `recorded_at` and the window of events it was handed |
| Emit | Every handler returns an `Emit` (14.104): its events are folded at the sequences they will get, with the meta the coordinator will stamp, before its continuation runs on the state; every step's events are answered in order as one list. A refusal or a bug from any step fails it all. There is no step cap; `check_step_idempotent` runs a step twice and names what the second run emitted |
| Answers | A business outcome is an OK answer (14.124). `HandleResponse` is `Accepted { events, state }` (the events payloads only, the state the codec's encoding of the state after them, none without a codec) or `refused`, the typed refusal object packed as business code returned it, beside `rules_version`; `RecordResponse` is `accepted` only. A status answers only what has no business answer: a bug, a panic, a type nothing handles. A fact's handling never refuses: a refusal from a fact handler is answered as the bug it is, keyed by the refusal's type |
| Policy | React runs over every page of the book it is handed, in order; an undeclared type or a meta-event answers nothing (C-0051). Its outputs are a root, a payload in the arm of their kind (14.91) and the sequence of the event that caused each (`cause`), as business code returned them (C-0690, C-0783). A handler sees each event's cover, sequence and metadata. HandleRefusal runs the one refusal callback with the refused command's payload and the typed refusal, the trigger page the command's provenance names and the command as context, answering the fact's payload alone; a refusal it does not handle is a bug (C-0854); with no callback, `ANGZARR_REASON_NO_REFUSAL_HANDLER` naming the refused command's type URL |
| Process manager | React folds the process manager's history, then runs its reaction for each page of the events it is handed over the state so far, folding the reaction's own events in; it answers those events, the state after them, the outputs (each naming the page that caused it) and the rules version (14.118). HandleRefusal runs its refusal callback over its state, answering the same shape, its outputs caused by the trigger page |
| Projector | Folds every page of one stream's run into one projection instance, each fold seeing the cover and the page's sequence; undeclared aggregates fold nothing (C-0032); unmatched types and meta-events are skipped (a WARN for an unmatched type); the answer is the finish step's projection payload, none without one. A failing fold is named as a state fold's is, with the projection type as `state_type_url` |
| Upcaster | Each payload brought through every rule its type reaches, each rule at most once along its path; a split rule answers one stored event's parts, keyed (n, 0..k) in order with the count on (n, 0), each part brought on through its own type's rules (14.123); a stream's pages answered keyed by their sequence (a page with no event goes unanswered), a lone payload keyed `NoSequence`, which cannot split (14.96, 14.97); a failing rule, a split into no parts and a split of a lone payload fail the request as a bug |
| Describe | `Router::component_descriptor` answers the `ComponentDescriptor` the router was given (angzarr-cli generates it at build time), unchanged, and none when given none |
| One component | A router hosts one component: none is `ANGZARR_REASON_NO_HANDLERS_REGISTERED`, a second of any kind `ANGZARR_REASON_DUPLICATE_COMPONENT` (both INTERNAL; the latter naming the hosted one `registered` and the refused one `refused`); dispatching a kind it does not host is `ANGZARR_REASON_NO_COMPONENT_OF_KIND` (UNIMPLEMENTED) |
| Type URLs | Emitted type URLs use the bare `/` prefix; incoming ones match by the fully-qualified name after the last `/`, whatever the prefix |
| Errors | Decision 14.37: every error is a key and an argument map, never English. The status message IS the key; the `google.rpc.ErrorInfo` (domain `angzarr.io`) carries the same key and the args as metadata; a wrapped cause flattens to `cause` / `cause.<arg>`; `Display` is the key then ` name=value` args. The router's keys are core's `AngzarrReason` values raised by the router (14.104), answered as the full value name (`as_str_name()`) under the `google.rpc.Code` their option declares. A handler refuses with a typed `Refusal` only (a key of its own is a bug's cause), or fails as a `bug(key, args)` or a `retryable_bug(status, key, args)` (`ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`, its key the `cause`); an unclassified error is `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR` with no cause, and a panic is caught (`cause` `ANGZARR_REASON_HANDLER_PANICKED`), their text left to the log. The router never classifies: what a status means is the coordinator's |

Not provided here: gRPC serving, health and readiness, transport
configuration, CloudEvents, and every duty the table above gives the
coordinator.

## Testing

- `just test-pkg angzarr-router angzarr-router-conformance`: the unit bank
  (`crates/angzarr-router/src/*.test.rs`, each beside the module it tests)
  and the handler-contract tier, run whole from the `angzarr-project`
  package by cucumber-rs (`crates/angzarr-router-conformance`, one harness
  per tier feature). `just test` runs them with the rest of the workspace.
- `just wasm-router` builds the router for wasm32, and
  `just wasm-router-test` runs `tests/it/wasm.rs` (components that are not
  `Send`, hosted and dispatched) under node with wasm-bindgen-test-runner;
  CI's wasm job runs both. `just router-no-grpc` holds the router's
  dependency graph free of tonic and the service stubs.
- The catalog check (`angzarr-embedded-catalog-check`) holds every raise
  site of the router, reached through its public API, to its key's
  declared args and the spec's catalog.
- Mutation is Cherenkov's: `just mutants-all` (with
  `MUTANTS_ONLY="angzarr-router"` for this crate alone) weekly in CI,
  every crate held to a 90% kill rate. No git hook runs mutation, and
  routine work does not: `just mutants-push`, over the Rust a push changes,
  and `just mutants-staged` (cargo-mutants), over the staged diff, are for
  the owner's own use.
- `just push-check` (pre-push): every test, in each pushed commit's tree
  checked out alone, or, when the push's `just check` tests that very tree
  (one ref, its tree HEAD's, the working tree clean), left to it. Red tests pushed to a branch pass with a warning;
  pushed to the default branch they are refused.
- `just archlint`: the layering as checked rules (`archlint.toml`: the
  router below the harness, its components independent of each other and
  of the `Router` that composes them, the harness on the public surface),
  enforced by `tools/archlint` over every module's references and every
  manifest dependency. Runs in pre-commit and CI.
