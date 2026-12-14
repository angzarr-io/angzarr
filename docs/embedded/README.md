# angzarr-embedded

angzarr-embedded is angzarr's **in-app runtime**: angzarr run inside your
application's own process, single-process and in memory or on SQLite, with
no servers to deploy. "Embedded" means embedded in your application, not
microcontroller firmware. For the distributed system (separate services,
brokers, mTLS between them), see angzarr core,
<https://github.com/angzarr-io/angzarr>; both share angzarr's wire contract.

It is a deterministic application engine on CQRS/ES: small Rust
crates, knowing nothing of the applications that use them. angzarr-embedded
depends on angzarr's wire types (angzarr-proto, prost, prost-types), which
its kernel operates on directly, on angzarr's shared store contract
(angzarr-ports), its router and its bus (angzarr-router, angzarr-bus), and on
rust-support's localizable errors (coded-diagnostic); angzarr-store-sqlite
depends on angzarr-ports, sea-query and sqlx. Every error is localizable: a
stable code and named args (rust-support's `coded-diagnostic`, re-exported as
`angzarr_embedded::coded_diagnostic`), with an en-US Fluent catalog per
crate under `crates/<crate>/locales/`. The host config, `angzarr.yaml`, is read
through angzarr core's strict YAML reader with versioned documents
(`angzarr-yaml`), in angzarr-embedded-host-config.

An application pins none of the crates beneath angzarr-embedded: only this
repository's crates it uses (angzarr-embedded, angzarr-embedded-host and
angzarr-proto, and angzarr-build for its build script). angzarr-embedded re-exports, at its root, the crates the
kernel is built on, `angzarr_embedded::angzarr_proto`, `angzarr_ports`,
`coded_diagnostic`, `angzarr_router` and `angzarr_bus`, and, with its `sqlite` feature
(off by default: it brings sqlx and SQLite), `angzarr_store_sqlite`. The
kernel is the crate root (`angzarr_embedded::Kernel`).

The kernel also hosts angzarr core's bus (`angzarr-bus`, normative:
angzarr-project's `docs/design/bus-interface.md`): `Bus`, built on a `Host`
(the store, the kernel, a `Clock`, a timer and an optional push), serves
projector subscriptions and policies (`BusPolicy`) from the store, over its
own transport (`StoreFed`) or any other (`Bus::over`), and angzarr core's
bus conformance suite holds it to the interface.

| Crate | What it is |
|---|---|
| [`angzarr-embedded`](../../crates/angzarr-embedded) | event-sourcing kernel on angzarr's proto types (`angzarr_embedded`): decide, emit, apply, replay; angzarr's local runtime |
| [`angzarr-coordination`](../../crates/angzarr-coordination) | the pipeline rules the kernel judges by, runtime-free: a command's conflict mode against its stream's head and window, the race and window caps, an answer's checks against its component's declarations (refusals, events, a policy's outputs), the edition-ended skip; each failure a spec reason key and its args, which the kernel answers as its own error |
| [`angzarr-embedded-host`](../../crates/angzarr-embedded-host) | remote components as child processes (the go-plugin model): launched from the `component` entries of its config (`angzarr.yaml`, angzarr-embedded-host-config's schema), which list every component, in-process ones too (`kind`, required, = `aggregate`, `policy`, `projector` or `upcaster`; read strictly: unknown keys and values refused, at their key path), ready once its health reports SERVING on its Unix socket, reached by gRPC there, supervised (restarted when it exits, or when its health, watched and checked every interval, stays unhealthy past a grace, up to a restart limit that clears after a healthy window), and handed back to the kernel by kind (an aggregate as an angzarr-router `CommandHandler`, a policy as a `PolicyComponent`, a projector as a `ProjectorHandler`) |
| [`angzarr-embedded-host-config`](../../crates/angzarr-embedded-host-config) | the host config's schema, `angzarr.yaml` stamped `schema_version` (version 5; 4, 3, 2, 1 and an unstamped file still read): its types, its versioned loader and its fixtures, with no runtime (serde and angzarr-yaml only), shared by angzarr-embedded-host and angzarr-codegen (`app`, `lint_app`) |
| [`angzarr-store-sqlite`](../../crates/angzarr-store-sqlite) | angzarr-ports on SQLite, the one SQLite adapter angzarr-embedded and angzarr share: a leaf (nothing of angzarr-embedded), sea-query statements on sqlx, with its migrations; held to the ports' conformance suite |
| [`angzarr-embedded-runner`](../../crates/angzarr-embedded-runner) | an application's use cases' one way to run a command through the kernel (`Runner`): the kernel's retry (`KERNEL_RETRY`, `backoff`: capped exponential backoff with full jitter) waited on the application's `Delay` and `Jitter` ports, the command stamped by its `Clock`, the dead letters each call answers gathered, the aggregate's refusal typed (`Refusal`) or why it was not decided (`Unrun`), and a stale shaped command shaped again |
| [`angzarr-embedded-serve`](../../crates/angzarr-embedded-serve) | serves an embedded kernel over the coordinator edges |
| [`sqlite-store-opener`](../../crates/sqlite-store-opener) | places a project's SQLite store and makes its connections |
| [`angzarr-store-remote`](../../crates/angzarr-store-remote) | the broker-free Subscribe client: the bus's transport over `Subscribe`, `EventRead` over `GetEvents` |
| [`angzarr-embedded-catalog-check`](../../crates/angzarr-embedded-catalog-check) | test-only: every error code has a message, with exactly its args, in every shipped Fluent catalog |
| [`angzarr-embedded-conformance`](../../crates/angzarr-embedded-conformance) | test-only: the spec's coordinator-contract tier (its `.feature` files read through the `angzarr-project` package) run against the kernel by cucumber; each scenario it does not run is tagged with why, the one record of where angzarr-embedded and the contract part |

```
just test           # cargo-nextest over the workspace
just lint           # clippy, and the licence lists
just lint-deps      # cargo-deny: licences, sources, bans, advisories (deny.toml)
just fmt            # cargo fmt over the workspace's crates (just fmt-check changes nothing)
just mutants-staged # cargo-mutants over the staged diff, judged per crate (by hand)
just mutants-all    # the full pass: every mutant at HEAD, judged per crate (weekly in CI)
just test-ignored   # the #[ignore]d tests: the slow local apps, the pin's ancestry (weekly in CI)
just wasm           # build angzarr-embedded for wasm32-unknown-unknown
just hooks-install  # install lefthook's git hooks
```

angzarr-embedded depends on angzarr-proto, whose build reads the spec from the
`angzarr-project` git package and runs `protoc`, so building angzarr-embedded (and every crate that depends on it, and so
`cargo build --workspace`) needs `protoc` on `PATH` and access to
github.com. The crates that do not depend on angzarr-embedded need nothing beyond
Rust. The recipes need [`just`](https://just.systems).
`just mutants-staged` also needs
[`cargo-mutants`](https://mutants.rs) (`cargo install cargo-mutants --locked`),
and `just mutants-all` Cherenkov; `MUTANTS_ONLY=angzarr-embedded just mutants-all`
mutates one crate. The embedded crates' config is `.cargo/mutants.embedded.toml`.

## Design

- [The audited kernel](design/audit.md): the kernel on angzarr's proto
  types, as it runs.
- [Components as isolated tasks](design/components-as-tasks.md): the target
  design that moves each component onto its own tasks behind the generated
  service traits, and the slices that reach it.

## Licence

Every crate is `Apache-2.0 OR BSD-3-Clause` (the root README's licence
section). `licences.tsv` lists the crates; `just licence-check`, part of
`just lint`, fails when a crate's `license` field, its `LICENSE-*` files or the
README's crate table disagree with it.
