# angzarr-embedded

angzarr on one machine: one program, its events in memory or in SQLite, and no server to
deploy. Your components are compiled into that program, in Rust, or are processes that it
starts, in Python or Rust. "Embedded" means embedded in your
application, not firmware. When a part of your code panics, or a part in a child process
ends, the rest goes on; only logic that ends the whole program, as every panic does
under `panic = "abort"`, stops it all. What it promises is in the
[high-level design](../high-level-design.md) and
[Platform](../intent/platform/platform-design.md); this page is a map of the
crates.

> **OpenTelemetry is built in, and on by default.** Your application sends measures and
> traces as soon as `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Until then it sends nothing.
> A variable exported in a shell holds for every program that you start from it.
>
> - **Sent:** how long each command and event took and how it ended, what waits and what
>   failed; names of aggregates, handlers and types; ids, and roots as they are.
> - **Never sent by angzarr:** what a message says, and your log. So put nothing personal
>   in a root. `tracing` spans of your own, or of a library, are sent with what they hold.
> - **Off for one run:** `OTEL_SDK_DISABLED=true`.
> - **Not even built in:** `angzarr-app = { .., default-features = false }`.
> - **Your own in its place:** leave `.observed(..)` out of `main`.

`angzarr.yaml` is a configuration file that lists the processes to be launched. Whoever
launches them takes over the integration; the business logic is the author's alone.

An application whose components are all in other languages, Python say, is launched by the
program `angzarr-app` (crate angzarr-app-program): `angzarr-app` in the folder of its
`angzarr.yaml`, and no Rust is written for it. One in Rust is started by angzarr-app
(`angzarr_app::on_file("angzarr.yaml")`), from environment variables, that file, or
neither: [Settings of an application](configuration.md). It runs on a SQLite file. A host
that hands in its own spawner or files starts it by `angzarr_app::run(..)`; one that
hands in its own store, as angzarr-coordinator-app does one of Postgres, by
angzarr-embedded-host (`App::builder`), which opens nothing and names no database.
What a panic in your code does, and how to have it end the program:
[When your code crashes](configuration.md#when-your-code-crashes).
Each is an `App` (angzarr-embedded-host). `App` runs the kernel
(angzarr-embedded), which takes commands and facts, and one task group for each
event handler, on a hub of angzarr-bus, handed each stream's events by the
store's commits.

The crates know nothing of the applications that use them. An application names
only the crates it uses (angzarr-embedded, angzarr-app or, for a store of its own,
angzarr-embedded-host, and
angzarr-proto, and angzarr-build for its build script,
which is one call: `angzarr_build::generate()`). angzarr-embedded
re-exports at its root the crates that it is built on: `angzarr_proto`,
`angzarr_ports`, `coded_diagnostic`, `angzarr_router` and `angzarr_bus`. A store is a
crate of its own (`angzarr-store-sqlite`).

Every error is a stable code with named arguments (rust-support's
`coded-diagnostic`), and each crate with errors has an en-US Fluent catalog under
`crates/<crate>/locales/`.

| Crate | What it is |
|---|---|
| [`angzarr-embedded`](../../crates/angzarr-embedded) | event-sourcing kernel on angzarr's proto types (`angzarr_embedded`): decide, emit, apply, replay; angzarr's local runtime |
| [`angzarr-embedded-host`](../../crates/angzarr-embedded-host) | the application (`App`), and components as child processes (the go-plugin model): launched from the `components` of its config (`angzarr.yaml`, angzarr-embedded-host-config's schema), each under its own name with the line that launches it, beside those in the program (`{}`; read strictly: unknown keys and values refused, at their key path), ready once its health reports SERVING on its Unix socket, reached by gRPC there, supervised (restarted when it exits, or when its health, watched and checked every interval, stays unhealthy past a grace, up to a restart limit that clears after a healthy window), and handed back to the kernel by the kind that it describes itself as (an aggregate as a `CommandHandlerService`, a policy as a `PolicyService`, a projector as a `ProjectorService`). |
| [`angzarr-app`](../../crates/angzarr-app) | starts an application whose `main` is in Rust: `angzarr_app::on_file("angzarr.yaml").env(std::env::vars_os()).observed("shop").with(Components { .. }).start()`. The one crate that makes an application's choices (the store in one file, tokio's tasks and timer, the system's clock, the log on stderr, OpenTelemetry where the standard's variables say), each replaced by one call, and opens its two ports where a setting names them; the others open nothing and leave them to their host |
| [`angzarr-app-program`](../../crates/angzarr-app-program) | the program `angzarr-app [FILE]`: angzarr-app with nothing compiled in but the scheduler, which `agg-scheduler: {}` in the file switches on |
| [`angzarr-embedded-host-config`](../../crates/angzarr-embedded-host-config) | the host config's schema, `angzarr.yaml` stamped `schema_version` (only the present version is read; a file with no stamp is taken for it): its types and its versioned loader, with no runtime (serde, angzarr-yaml and coded-diagnostic only), and each key's environment variable, shared by angzarr-embedded-host and angzarr-codegen (`app`, `lint_app`) |
| [`angzarr-store-sqlite`](../../crates/angzarr-store-sqlite) | angzarr-ports on SQLite: a leaf (nothing of angzarr-embedded), sea-query statements on sqlx, with its migrations; held to the ports' conformance suite |
| [`angzarr-embedded-serve`](../../crates/angzarr-embedded-serve) | serves an embedded kernel over the coordinator edges |
| [`sqlite-store-opener`](../../crates/sqlite-store-opener) | places a project's SQLite store and makes its connections |
| [`angzarr-store-remote`](../../crates/angzarr-store-remote) | the broker-free Subscribe client: a feed of the event hub over `Subscribe`, `EventRead` over `GetEvents` |
| [`angzarr-scheduler`](../../crates/angzarr-scheduler) | alarms, for an application that wants them: an aggregate, its list, its clock and its delivery. `angzarr scaffold app` starts it where a policy sets one |
| [`angzarr-embedded-catalog-check`](../../crates/angzarr-embedded-catalog-check) | test-only: every error code has a message, with exactly its args, in every shipped Fluent catalog |
| [`angzarr-embedded-conformance`](../../crates/angzarr-embedded-conformance) | test-only: the spec's coordinator-contract tier (its `.feature` files read through the `angzarr-project` package) run against the kernel by cucumber; each scenario it does not run is tagged with why, the one record of where angzarr-embedded and the contract part |

```
just test           # cargo-nextest over the workspace
just lint           # clippy, and the licence lists
just lint-deps      # cargo-deny: licences, sources, bans, advisories (deny.toml)
just fmt            # cargo fmt over the workspace's crates (just fmt-check changes nothing)
just test-ignored   # the #[ignore]d tests: the slow local apps, the pin's ancestry (weekly in CI)
just wasm           # build angzarr-embedded for wasm32-unknown-unknown
just hooks-install  # install lefthook's git hooks
```

angzarr-embedded depends on angzarr-proto, whose build reads the spec from the
`angzarr-project` git package and runs `protoc`, so building angzarr-embedded (and every crate that depends on it, and so
`cargo build --workspace`) needs `protoc` on `PATH` and access to
github.com. The crates that do not depend on angzarr-embedded need nothing beyond
Rust. The recipes need [`just`](https://just.systems).

Mutation testing runs weekly in CI (`just mutants-all`, Cherenkov over every
mutant at HEAD, judged per crate), not in routine work. The embedded crates'
config is `.cargo/mutants.embedded.toml`. `just mutants-staged`, which needs
[`cargo-mutants`](https://mutants.rs), and `just mutants-push`, which needs
Cherenkov, are for the owner's own use.

## Design

- [The kernel](design/audit.md): how one message is handled, and why in that
  order.
- [Components on tasks of their own](design/components-as-tasks.md): how the
  parts run beside each other, and why.

## Licence

Every crate is `Apache-2.0 OR BSD-3-Clause` (the root README's licence
section). `licences.tsv` lists the crates; `just licence-check`, part of
`just lint`, fails when a crate's `license` field, its `LICENSE-*` files or the
README's crate table disagree with it.
