# angzarr-router

The angzarr router for Rust: the part of a client library that calls
business code. It is the reference router; Python has a native router of
its own (decision 14.42), and every router, in every language, is held to
the same contract, angzarr-project's handler-contract tier
(`features/handler-contract/`).

The router keeps dispatch, and only dispatch, on the component contract's
messages (`io.angzarr.component.v1`, decisions 14.78 and 14.118). For one
component (an aggregate, a process manager, a policy or a projector) it:

- routes a command (`Handle`) or a fact (`Record`, decision 14.121) by its
  type URL to the business code registered for it, failing a type nothing
  handles (`ANGZARR_REASON_UNKNOWN_COMMAND_TYPE`,
  `ANGZARR_REASON_NO_FACT_HANDLER`);
- folds the starting state and every page it is given;
- runs the handler's `Emit` to its end, continuations included, as one
  decision with no step cap (decision 14.104), and answers its business
  outcome as an OK answer (decision 14.124): a command accepted (the
  events, the state after them) or refused (the typed refusal object, one
  of the command's declared refusals), a fact accepted only, beside the
  build's rules version;
- answers a status only when there is no business answer: a bug, a
  panic, a type nothing handles; a fact's handling never refuses, so a
  refusal from a fact handler is answered as the bug it is;
- runs a policy's reaction to every event of the book it is handed,
  answering outputs of a root, a payload in the arm of their kind and the
  sequence of the event that caused each, and its one refusal callback
  (decision 14.89), or `ANGZARR_REASON_NO_REFUSAL_HANDLER` without one;
- runs a process manager, an event handler with its own state (decision
  14.118): its reaction to each event answers its own events and its
  outputs, its refusal callback the same;
- runs a projector, answering its projection payload;
- holds an upcaster's rules, answering a sidecar's request keyed by
  sequence or `NoSequence` (decisions 14.96 and 14.97); `Handle` itself
  never upcasts (14.39);
- turns whatever escapes business code into a reason key and its args.

Everything else is the coordinator's (core's coordinator, and the
angzarr-embedded kernel): upcasting on every read path, through the
component's upcaster sidecar (14.39); loading snapshots and dropping the
pages they cover, and deciding when to write one (14.40); admission
(deduplication, a process manager's start rule) and the expected-sequence
check (14.94); validating the descriptor angzarr-cli generates; the reason
catalog and classifying a status; addressing, stamping and checking a
policy's outputs; delivering refusal facts; envelope guards (14.42); and
the client verbs (`HandleAsync`, `HandleSync`, `RecordSync`), `Subscribe`
and `ListStreams`, which a client calls on the coordinator, never on a
component.
The coordinator has no conflict concept (14.92).

The router has no transport: the host serves the coordinator's gRPC
services and hands the framework messages to it. There is no C ABI; the
router-ffi crate and the hand-written Go, Java, C#, C++ and TypeScript
bindings are retired (git history keeps them).

See [architecture.md](architecture.md) for the API and the
semantics it guarantees.

## Layout

```
crates/
├── angzarr-router/              # the router: Rebuilder, AggregateDispatch and Emit,
│                                # ProcessManagerDispatch, PolicyDispatch,
│                                # ProjectorDispatch, UpcasterDispatch, Router,
│                                # Refusal, HandlerError
└── angzarr-router-conformance/  # cucumber-rs harness: the handler-contract tier against the router
tools/archlint/    # the architecture linter (archlint.toml)
```

## Protos

The wire types are this workspace's crates, by path: the
records and envelopes from `angzarr-proto` (re-exported as
`angzarr_router::pb`, the same types as `angzarr_proto::v1`), and the
component contract's requests and answers from `angzarr-proto-component`
(`angzarr_router::cpb`, the same types as `angzarr_proto_component::v1`).
The router generates none and has no build script; the conformance
harness's fixture pool imports the protos angzarr-proto embeds, and the
component contract's from the `angzarr-project` cargo package. The same package
supplies the handler-contract tier's features and fixtures, at the one
commit Cargo.lock pins for every crate. The reason keys are core's
`AngzarrReason` (decision 14.104), the router raising those its comment
says are raised by the router, each answered as its full value name
(`as_str_name()`, e.g. `ANGZARR_REASON_DUPLICATE_COMPONENT`).

## Development

```bash
just build                        # the workspace, every target, release
just test-pkg angzarr-router angzarr-router-conformance  # the unit bank and the handler-contract tier
just wasm-router                  # the router for wasm32
just wasm-router-test             # tests/it/wasm.rs under node (wasm-bindgen-test-runner)
just mutants-push origin          # by hand: Cherenkov over what a push changes
just check                        # pre-push: every gate
just lint                         # clippy -D warnings
just archlint                     # module-level layer rules (archlint.toml)
just fmt-check                    # rustfmt, no rewrite
```

Every recipe runs on the host, with the toolchain `rust-toolchain.toml`
pins.

## Licence

Licensed under either of Apache License 2.0 or BSD 3-Clause, at your option.
