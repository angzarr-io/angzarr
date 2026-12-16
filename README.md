# ⍼ Angzarr

A polyglot CQRS/Event Sourcing framework in Rust.

## What It Is

Angzarr handles the infrastructure complexity of event-sourced systems—event persistence, snapshot optimization, saga coordination, projection management—so you can focus on business logic. Your domain code runs as external gRPC services in any language; the framework handles everything else.

**[Full Documentation →](https://angzarr.io/)**

## This Repository

One Cargo workspace holds angzarr's Rust. Five repositories became one, so a
change that crosses them (a core port, the router that dispatches through it,
the embedded kernel that hosts it) is one commit and no crate pins another.

Every crate is `crates/<crate-name>`; the name prefix says the family:

| Family | Crates | What it is |
|--------|--------|------------|
| core | `angzarr-proto*`, `-ports`, `-bus`, `-bus-nats`, `-store-remote`, `-coordination`, `-coordinator*`, `-reads`, `-yaml`, `-sealed`, `-store-transfer`, `-scenario-tags` | the wire contract, the storage and bus ports and their adapters (NATS JetStream, a remote store over gRPC), the pipeline rules every runtime judges by, the coordinators' building blocks, shared libraries, and the spec tiers' scenario tags (test-only) |
| router | `angzarr-router`, `angzarr-router-conformance` | the client router every runtime dispatches through |
| embedded | `angzarr-embedded*`, `angzarr-store-sqlite`, `sqlite-store-opener` | the in-process runtime: a small deterministic event-sourcing kernel inside an application's process, its host, and its server over the coordinator edges |
| build | `angzarr-build`, `angzarr-codegen`, `angzarr-build-*-app` | build-script helpers, the generator core, and the fixture apps generated and run against the tree |

The generic substrate (localizable errors and their rendering, the operating-system
and filesystem seams, a test's scratch directory) is [rust-support](https://github.com/benjaminabbitt/rust-support),
a git dependency pinned by full commit in the root `Cargo.toml`.

`tools/archlint` checks module-level layering of the router crates. The spec
(protos and features) is the `angzarr-project` cargo package, a git dependency
pinned by full commit. `docs/` holds the families' design notes. The
families' own former repositories are archived; their history is not carried
here.

### Crates and licences

Every crate is `Apache-2.0 OR BSD-3-Clause` and carries `LICENSE-APACHE` and
`LICENSE-BSD` beside its `Cargo.toml`. `licences.tsv` is the source of this
table, and `just licence-check` (part of `just lint`) holds the Cargo `license`
fields, the `LICENSE-*` files and this table to it.

<!-- BEGIN licences.sh (generated from licences.tsv) -->
| Crate | What it is |
|-------|------------|
| `angzarr-coordinator` | the coordinators' edge and gate, transport-free |
| `angzarr-coordinator-base` | the coordinators' shared vocabulary and the pipeline rules |
| `angzarr-coordinator-grpc` | the coordinators' tonic server |
| `angzarr-reads` | the coordinators' read engine |
| `angzarr-store-sqlite` | SQLite adapter of the storage ports |
| `angzarr-store-sql` | the SQL stores' schema identifiers, statements and row decoding, shared by the SQLite and Postgres adapters |
| `angzarr-store-postgres` | Postgres adapter of the storage ports, the distributed runtime's event store |
| `sqlite-store-opener` | places and opens a project's SQLite event store under a caller-chosen file name |
| `angzarr-embedded` | the in-process runtime (kernel) |
| `angzarr-embedded-serve` | serves an embedded kernel over the coordinator edges |
| `angzarr-embedded-host` | hosts remote components as child processes |
| `angzarr-embedded-host-config` | the schema and loader of angzarr.yaml |
| `angzarr-embedded-runner` | a use case's report of a command: its typed refusal, or why it was not decided |
| `angzarr-embedded-catalog-check` | test-only: error codes against Fluent catalogs |
| `angzarr-embedded-conformance` | test-only: the coordinator-contract tier on the kernel |
| `angzarr-scenario-tags` | test-only: the scenario tags of a spec tier, and the check that each still holds |
| `angzarr-ports` | the shared storage contract and its conformance suite |
| `angzarr-bus` | the bus interface and its conformance kit |
| `angzarr-sealed` | a Sealed protobuf message and its HPKE seal/open and data-key wrap helpers |
| `angzarr-yaml` | a strict YAML subset |
| `angzarr-store-transfer` | a store carried across a proto generation |
| `spool` | a general point-to-point queue: keyed entries claimed oldest-first per ordering key, settled once, under a guarantee fixed per queue; a Maildir backing and an in-memory one |
| `angzarr-proto` | prost types of the wire contract |
| `angzarr-proto-component` | the component contract's tonic stubs |
| `angzarr-proto-transport-embedded` | the local-process transport's constants and keys |
| `angzarr-proto-transport-distributed` | the distributed transport's stubs and envelopes |
| `angzarr-router` | the shared client router |
| `angzarr-router-conformance` | test-only: the router's conformance features |
| `angzarr-build` | build.rs helpers |
| `angzarr-codegen` | the generator core |
| `angzarr-build-buyin-app` | test-only: the buy-in fixture app, generated and run by angzarr-embedded-host |
| `angzarr-build-kinds-app` | test-only: the kinds fixture app, generated and run, with components written by hand |
| `angzarr-build-surface-app` | test-only: the authoring surface, components declared in the app's own protos |
| `angzarr-build-wiring-approvals-app` | test-only: the wiring fixture's approvals aggregate, a crate of its own |
| `angzarr-build-wiring-scheduler-app` | test-only: the wiring fixture's scheduler aggregate, a crate of its own |
| `angzarr-build-wiring-app` | test-only: the wiring fixture's policies, generated alone in a wiring crate, and run |
| `angzarr-build-reactors-orders-app` | test-only: the reactors fixture's orders aggregate, a crate of its own |
| `angzarr-build-reactors-payments-app` | test-only: the reactors fixture's payments aggregate, a crate of its own |
| `angzarr-build-reactors-fulfillment-app` | test-only: the reactors fixture's process manager, generated alone in a crate of its own |
| `angzarr-build-reactors-app` | test-only: the reactors fixture's projector, generated alone in a crate of its own, and the app of four crates, run |
| `archlint` | module-level architecture rules for a workspace |
| `angzarr-store-remote` | the broker-free Subscribe client: the bus's push Transport over Subscribe, EventRead over GetEvents and ListStreams |
| `angzarr-bus-nats` | the NATS JetStream adapter of the bus transport port (native only) |
<!-- END licences.sh -->

## Building

```bash
git clone https://github.com/angzarr-io/angzarr
cd angzarr
just hooks-install   # lefthook; once per clone
just build           # protoc on PATH; every crate, tests included
just lint            # clippy -D warnings (complexity lints too), the licence table
just test            # cargo-nextest over the workspace; `just test-pkg <crate>` for a few
just lint-deps       # cargo-deny: permissive third-party licences, sources, advisories
just --list          # the rest (mutation, wasm); core's recipes: `just core::`
```

The Linux builds link with mold and clang (`.cargo/config.toml`). The wasm
checks need the `wasm32-unknown-unknown` target; the router's wasm32 test
(`just wasm-router-test`) and core's per-crate checks
(`just core::check-shared-crates`) also need wasm-bindgen-test-runner and node.

## Versions and tags

The workspace has one version, `VERSION`, and one tag for the whole tree,
`vMAJOR.MINOR.PATCH`. Crates are not published to crates.io (`publish = false`),
and an application depends on this repository by full commit hash (or a tag),
naming several crates from the one source. Besides it, `proto/vX.Y.Z` publishes
the protos to the Buf registry and `client/go/vX.Y.Z` is the Go client's module
tag. A crate that is later published gets `<crate>-vX.Y.Z` for it alone.

## Retired: the distributed runtime

The distributed coordinator runtime (the root `angzarr` crate, its
coordinator binaries and images, the helm chart, the gRPC gateway and its
acceptance features) was retired on 2026-11-02 and is to be brought back.
The router is the distributed runtime meanwhile. The last commit holding all
of it is tagged **`distributed-runtime-final`**
(`9745c402cefdaa317bca417934b0dc46f623973f`,
[tree](https://github.com/angzarr-io/angzarr-legacy/tree/distributed-runtime-final), in the archived repository, which keeps the history this one dropped).
It holds `src/`, `build.rs`, `tests/` and `migrations/` (the crate),
`crates/trivial-delegation` and `xtask/`, `deploy/` (helm chart, OpenTofu,
kind), `gateway/` (the Go grpc-gateway), `features/`, the coordinator image
builds (`Containerfile`, `skaffold.yaml`, `build.json`,
`justfile.container`) and their release workflows.

It did not build at that commit: its `build.rs` reads the spec's protos
from `angzarr-project/proto/angzarr_client/proto/angzarr/v1/`, which no
longer exists. To restore it:

```bash
git fetch https://github.com/angzarr-io/angzarr-legacy distributed-runtime-final
git checkout FETCH_HEAD -- \
    src build.rs tests migrations crates/trivial-delegation xtask \
    deploy gateway features kind-config.yaml artifacthub-repo.yml \
    Containerfile skaffold.yaml build.json justfile.container \
    bacon.toml config.example.yaml mutants.toml .cargo/mutants.toml \
    .github/workflows/release.yml .github/workflows/cleanup-images.yml \
    scripts/configure_skaffold.py scripts/generate-identicons.mjs \
    scripts/install-opentofu.sh scripts/manage_secrets.py \
    scripts/reset_event_store.py scripts/sync_version.py \
    scripts/wait-for-grpc-health.py
```

then merge by hand what the retirement edited rather than deleted:
`Cargo.toml` (the root `[package]`, its features, bins and profiles),
`justfile`, `.cargo/config.toml`, `lefthook.yml`, `.versionator.yaml`,
`renovate.json`, `.github/workflows/ci.yml`, `.gitignore` and
`.dockerignore` (`git diff distributed-runtime-final HEAD -- <file>`), and
point `build.rs` at the spec's current protos.

## Supported Languages

Client libraries are provided for the top TIOBE languages:

| Language | Client | Examples |
|----------|--------|----------|
| C++ | [angzarr-client-cpp](https://github.com/angzarr-io/angzarr-client-cpp) | [angzarr-examples-cpp](https://github.com/angzarr-io/angzarr-examples-cpp) |
| C# | [angzarr-client-csharp](https://github.com/angzarr-io/angzarr-client-csharp) | [angzarr-examples-csharp](https://github.com/angzarr-io/angzarr-examples-csharp) |
| Go | [angzarr-client-go](https://github.com/angzarr-io/angzarr-client-go) | [angzarr-examples-go](https://github.com/angzarr-io/angzarr-examples-go) |
| Java | [angzarr-client-java](https://github.com/angzarr-io/angzarr-client-java) | [angzarr-examples-java](https://github.com/angzarr-io/angzarr-examples-java) |
| Python | [angzarr-client-python](https://github.com/angzarr-io/angzarr-client-python) | [angzarr-examples-python](https://github.com/angzarr-io/angzarr-examples-python) |
| Rust | [angzarr-client-rust](https://github.com/angzarr-io/angzarr-client-rust) | [angzarr-examples-rust](https://github.com/angzarr-io/angzarr-examples-rust) |

**Client libraries are optional.** Any language with gRPC support can integrate directly using the [proto definitions](proto/)—the libraries just reduce boilerplate.

## Documentation

- **[Introduction](https://angzarr.io/)** — Problem statement, when Angzarr fits
- **[Architecture](https://angzarr.io/architecture)** — Core concepts, binaries, data flow
- **[Getting Started](https://angzarr.io/getting-started)** — Installation, first domain
- **[Components](https://angzarr.io/components)** — Aggregates, sagas, projectors, process managers
- **[Client SDKs](https://angzarr.io/sdks)** — Language-specific client libraries
- **[Technical Pitch](https://angzarr.io/pitch)** — Detailed rationale and architecture


## Licence

angzarr is licensed under either of

- Apache License, Version 2.0 (`LICENSE-APACHE`), or
- BSD 3-Clause License (`LICENSE-BSD`),

at your option. This holds for every crate (each carries both files beside its
`Cargo.toml`) and for the files outside `crates/` and `tools/` (documentation,
scripts, CI, the justfile), unless a file says otherwise. The vendored protos
under `proto/` keep their own licences (their headers), and the
`angzarr-project` package (the spec) has its own licences.

These texts have not been reviewed by counsel. Truncating this repository's
history does not revoke the licence under which earlier copies were obtained.
