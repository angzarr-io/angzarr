# ⍼ Angzarr

An event-sourcing framework: an application's business logic, and everything around it done for you.

## What It Is

You write the rules of your domain: what a command does, which events follow, what happens because of them. angzarr loads the state, stores the events, hands them on in order, tries again what failed, and shows what it could not do. The business logic is written against interfaces generated from message definitions, and does not know where it runs. When a part of your code goes down, angzarr stays up: the other parts go on, whoever sends that part a command is told to try again, and events for it wait until it is back ([where this ends](docs/intent/platform/platform-design.md#one-process-or-many)).

- **Now**: on one machine, with SQLite as its store. Components in Python run as processes of their own, which angzarr starts and reaches over gRPC. Components in Rust can do the same, or be compiled into the application's program.
- **`angzarr.yaml` is a configuration file that lists the processes to be launched.** There is no logic in it. The program `angzarr-app` reads it and takes over the integration: it starts the processes, connects them, stores the events, brings them on and tries again. The business logic is the author's alone ([Settings of an application](docs/embedded/configuration.md)).
- **Now, for tests or a closed network**: components spread over machines, each beside a coordinator of its own, with Postgres as their store and NATS JetStream or RabbitMQ between them ([what it does not do yet](#images-chart-and-test-cluster)).
- **Planned**: more languages.

Start with the [high-level design](docs/high-level-design.md). [What we give up](docs/what-we-give-up.md) says early whether angzarr fits, and [Prior art](docs/prior-art.md) which known patterns it uses.

## This Repository

One Cargo workspace holds angzarr's Rust, so a change that crosses crates (a
port, the router that dispatches through it, the kernel that hosts it) is one
commit.

Every crate is `crates/<crate-name>`; the name prefix says the family:

| Family | Crates | What it is |
|--------|--------|------------|
| core | `angzarr-proto*`, `-ports`, `-bus`, `-bus-nats`, `-bus-rabbitmq`, `-store-remote`, `-coordinator*`, `-reads`, `-yaml`, `-store-transfer`, `-scenario-tags` | the wire contract, the storage and bus ports and their adapters (NATS, RabbitMQ, a remote store over gRPC), the pipeline rules every runtime judges by, the coordinators' building blocks, shared libraries, and the spec tiers' scenario tags (test-only) |
| router | `angzarr-router`, `angzarr-router-conformance` | the client router every runtime dispatches through |
| embedded | `angzarr-embedded*`, `angzarr-store-sqlite`, `sqlite-store-opener` | the in-process runtime: a small deterministic event-sourcing kernel inside an application's process, its host, and its server over the coordinator edges |
| scheduler | `angzarr-scheduler*` | alarms, for an application that wants them, the program that has them in a pod of their own, and the test-only application that runs them |
| build | `angzarr-build`, `angzarr-codegen`, `angzarr-cli`, `angzarr-build-*-app` | the one call of a build script that generates a crate's code from its protos (`angzarr_build::generate`), the generator core, the `angzarr` command, and the fixture apps generated and run against the tree |

The generic substrate (localizable errors and their rendering, the operating-system
and filesystem seams, a test's scratch directory) is [rust-support](https://github.com/benjaminabbitt/rust-support),
a git dependency pinned by full commit in the root `Cargo.toml`.

`tools/archlint` checks architecture rules (`just archlint`): the layers of the
router's crates (`archlint.toml`), that nothing depends on the scheduler but
the program that is its pod (`archlint-scheduler.toml`) or on a broker's adapter (`archlint-bus-nats.toml`), the
test-only crates that run them aside, that embedded and the sidecar are leaves on one
core that names no database, broker or transport (`archlint-layers.toml`), and that no
crate reads a clock or starts a timer of its own (`archlint-time.toml`). The specification (protos and features) is the
`angzarr-project` cargo package, a git dependency pinned by full commit. `docs/`
holds the design: the pages of [docs/intent](docs/intent), and the notes on
[the embedded crates](docs/embedded/README.md) and [the router](docs/router/README.md).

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
| `angzarr-component-serve` | serves one component, or its upcaster, from a business program of its own, to the coordinator beside it |
| `angzarr-component-serve-app` | test-only: the example shop, whose six components, and two upcasters, are a program each |
| `angzarr-component-serve-deadline-app` | test-only: the example shop's policy that sets an alarm for each order to be paid in time, a program |
| `angzarr-coordinator-app` | the `angzarr-coordinator` program: the coordinator that runs beside one business process of a distributed application |
| `angzarr-app` | starts an application written in Rust, with the usual choices made |
| `angzarr-app-program` | the `angzarr-app` program: starts an application whose components are all launched, in Python say, with the scheduler of its alarms inside |
| `angzarr-embedded-serve` | serves an embedded kernel over the coordinator edges |
| `angzarr-embedded-host` | hosts remote components as child processes |
| `angzarr-embedded-host-config` | the schema and loader of angzarr.yaml |
| `angzarr-scheduler` | alarms for an application: the scheduler aggregate, its list, its clock and its delivery |
| `angzarr-scheduler-app` | test-only: an application with alarms, the policy that sets them and the tests that run it |
| `angzarr-scheduler-shop-app` | test-only: the aggregates of that application, which take the scheduler's fact |
| `angzarr-scheduler-pod` | the `angzarr-scheduler-pod` program: the alarms of a distributed application, in a pod of their own |
| `angzarr-embedded-catalog-check` | test-only: error codes against Fluent catalogs |
| `angzarr-embedded-conformance` | test-only: the coordinator-contract tier on the kernel |
| `angzarr-scenario-tags` | test-only: the scenario tags of a spec tier, and the check that each still holds |
| `angzarr-ports` | the shared storage contract and its conformance suite |
| `angzarr-bus` | components on tasks, and the hub that hands events to event handlers |
| `angzarr-yaml` | a strict YAML subset |
| `angzarr-store-transfer` | a store carried across a proto generation |
| `angzarr-proto` | prost types of the wire contract |
| `angzarr-proto-component` | the component contract's tonic stubs |
| `angzarr-proto-status` | a coded error to and from a gRPC status |
| `angzarr-proto-transport-embedded` | the local-process transport's constants and keys |
| `angzarr-proto-transport-distributed` | the distributed transport's stubs and envelopes |
| `angzarr-router` | the shared client router |
| `angzarr-router-conformance` | test-only: the router's conformance features |
| `angzarr-build` | build.rs helpers |
| `angzarr-codegen` | the generator core |
| `angzarr-cli` | the `angzarr` command: starts a project, checks it, and probes a component served by a child process |
| `angzarr-build-alarms-app` | test-only: the alarms fixture app, a policy that sets alarms beside its aggregate, started as an author's is |
| `angzarr-build-buyin-app` | test-only: the buy-in fixture app, generated and run by angzarr-app |
| `angzarr-build-kinds-app` | test-only: the kinds fixture app, generated and run, with components written by hand |
| `angzarr-build-surface-app` | test-only: the authoring surface, components declared in the app's own protos |
| `angzarr-build-wiring-approvals-app` | test-only: the wiring fixture's approvals aggregate, a crate of its own |
| `angzarr-build-wiring-scheduler-app` | test-only: the wiring fixture's scheduler aggregate, a crate of its own |
| `angzarr-build-wiring-app` | test-only: the wiring fixture's policies, generated alone in a wiring crate, and run |
| `angzarr-build-reactors-orders-app` | test-only: the reactors fixture's orders aggregate, a crate of its own |
| `angzarr-build-reactors-payments-app` | test-only: the reactors fixture's payments aggregate, a crate of its own |
| `angzarr-build-reactors-app` | test-only: the reactors fixture's projector, generated alone in a crate of its own, and the app of three crates, run |
| `archlint` | module-level architecture rules for a workspace |
| `angzarr-otel` | sends a program's measures and traces to where OpenTelemetry's standard variables say (native only) |
| `angzarr-store-remote` | the broker-free Subscribe client: a feed of the bus's hub over Subscribe, EventRead over GetEvents and ListStreams |
| `angzarr-bus-nats` | the NATS adapter: over JetStream, the publish side and an event hub's feed (native only) |
| `angzarr-bus-rabbitmq` | the RabbitMQ adapter: the publish side and the feed of an event hub, over quorum queues (native only) |
<!-- END licences.sh -->

### OpenTelemetry is on by default

An application started as `angzarr scaffold app` writes it, or by the program `angzarr-app`,
sends measures and traces once `OTEL_EXPORTER_OTLP_ENDPOINT` is set, as does every such
program started from that shell; until then nothing. It never sends what a message says, but
it does send roots and ids. Off: `OTEL_SDK_DISABLED=true`, or build `angzarr-app` with
`default-features = false`. More: [the ready-made start](docs/embedded/README.md).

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

All of these tools, at the versions CI uses, are in the Linux dev image
(`.devcontainer/Containerfile`), which a dev container opens. With podman (or
docker, by `CONTAINER_ENGINE=docker`), git, just and versionator alone on the
machine, `just dev-image::run <recipe>` builds it and runs a recipe in it.

### Images, chart and test cluster

`deploy/` holds what distributed mode runs as: the Containerfile, a target for each
program; the Helm chart `angzarr` (`deploy/chart`), a pod for each component, its program
beside angzarr's coordinator; the chart `angzarr-alerts-prometheus` (`deploy/alerts-prometheus`),
the alert rules, which whoever runs Prometheus installs once; and Postgres, NATS and RabbitMQ for a test cluster. With podman (or
docker, by `CONTAINER_ENGINE=docker`), kind, kubectl and Helm 3.19 or 4 on the machine:

```bash
just deploy::check   # what this machine lacks for the cluster, in sentences
just deploy::alerts-test  # the alert rules, by Prometheus' own rule tester
just deploy::test    # images, cluster, servers and chart, each tried; then all taken down
just --list deploy   # the steps, one by one
```

**For tests or a closed network only.** The links between the parts, to Postgres and to
the broker are not encrypted, and no port asks who calls: whoever reaches a coordinator
can send it commands (port 50051) and end streams (port 50052).

**Deleting streams takes another image.** The coordinator's ordinary image,
`angzarr-coordinator`, refuses every delete and keeps all history; a policy or a reactor
that declares deletes is not started by it: its pod is not ready, and the log says why.
`angzarr-coordinator-delete`, which `coordinator.delete: true` picks in the
chart, deletes for good. With it, **whoever reaches either port can remove history**: port
50052 takes an operator's delete, and port 50051 a handler's, so whoever may send an
aggregate commands can delete its streams too. `deploy/chart/values.yaml` says how a
NetworkPolicy closes the ports.

**A program that hangs is restarted**, by Kubernetes, which hears it from the program's
coordinator. Before you hold one with a debugger, set `restartHung: false` for its component
(`deploy/chart/values.yaml`).

**An application has one Postgres database**, and you make two Secrets for it, each with an
address under the key `url`: `store` for the database and `event-bus` for the broker. In the
database each component has a schema of its own, called as the component is, which is made with
its tables. Every installation needs a database of its own: two in one take each other's
events. A component whose entry has a `storeSecret` has the address in that Secret instead,
a database or a login of its own. PgBouncer may stand before Postgres, lending by session or
by transaction: version 1.24 or newer, or 1.21 with `max_prepared_statements` above 0. Other
poolers are not tested. `deploy/chart/values.yaml` says what the login has to be allowed, and
how many connections Postgres, or the pooler, has to take.

**Alarms are kept by one more component**, `agg-scheduler: {}` in the chart's list. It is
angzarr's own, so it needs no program of yours and no image said. An application that runs
already is upgraded with `migrate=true` for it. How a policy sets an alarm, and an aggregate takes it, is
in [the scheduler's page](docs/intent/scheduler/scheduler-design.md), and is the same in one
program and in many.

**An ingester is a pod like the others**, a name and an image in the chart. Its author
writes any program, which reads the outside source and hands facts in by the same
generated client as in one program; only where the client gets its connection differs:

```rust
let coordinator = coordinator(std::env::var_os("ANGZARR_COORDINATOR_SOCKET"))?;
let payments = BankPaymentsClient::new(coordinator);
```

Beside that it says what it is, by `Component::ingester` of angzarr-component-serve, whose
documentation has a whole `main`. What the chart's `values.yaml` says of ingesters is worth
reading first: how many copies, what a program does while its source is away, and what no
health check can see.

**What was deleted is still on Postgres' disk.** No reader finds it, but its bytes stay in
the files of the tables, in the write-ahead log, in the log's archive and in backups. A
plain `VACUUM` may leave some of them. To be rid of them, run this in the application's
database, with the component's name for `agg-order`; it holds the component up while it runs,
and needs room for a second copy of its tables:

```sql
SET search_path = "agg-order";
VACUUM FULL events, snapshots, dead_letters, buffered_facts;
```

Then wait until the log, its archive and the backups made before have been replaced. The
broker keeps its messages for its own time. (SQLite overwrites the bytes in its file.)

**What distributed mode does not do yet:**

- *Wait for a handler.* A command with `HandleSync` is refused, since no handler runs in
  the aggregate's coordinator. Send it without, and read or subscribe to what the handler
  makes of it.
- *Take an upcaster within an aggregate's own program.* It is a program beside it,
  `upcaster:` in the chart.
- *Tell a subscriber what another copy recorded.* With `replicas` above 1 for an
  aggregate, one hears only what the copy that it reached has recorded. Keep one copy of
  an aggregate that has subscribers, or read as well. Handlers miss nothing: they hear by
  the broker.
- *Take these settings*, which an application in one program can choose:

  | Setting | Fixed at |
  |---|---|
  | how a failed try is repeated | the core's tries and growing pauses |
  | streams that a handler may stop at before it is suspended | 128 |
  | putting dead letters back by themselves | off |
  | a snapshot of an aggregate's state | every 100 events |
  | calls that an aggregate has under way at once | 256 |
  | messages in a chain, from the first | 100 hops |
  | memory for the states of aggregates | none |
  | how long the id of a fact from outside is known | 30 days |

  What can be set is in the chart's values, and in the table of
  `crates/angzarr-coordinator-app/src/settings.rs`.

What an application sets is in `deploy/chart/values.yaml`, with what an upgrade that
updates the databases interrupts, and what `helm rollback` does not undo.

An application's chart installs no alerts. With the Prometheus Operator, and applications that
send their measures (`OTEL_EXPORTER_OTLP_ENDPOINT` in `coordinator.env`), whoever runs Prometheus
installs them, with thresholds of their own: `helm install angzarr-alerts deploy/alerts-prometheus`.
They fall silent with an application or a collector that has ended: Kubernetes' own alerts tell of that.
What each tells is in `docs/intent/management/management-design.md`. How an operator then lists the
dead letters, puts one back, sees how a component stands and resumes it:
[deploy/README.md](deploy/README.md#what-an-operator-calls).

## The `angzarr` command

It starts a project from its protos, checks it, and tests a component that a
child process serves. Install it from a commit of this repository. That takes Rust, and
`protoc` on `PATH`, which the command runs too:

```bash
cargo install --locked --git https://github.com/angzarr-io/angzarr --rev <commit> angzarr-cli
```

For Python, install `angzarr-app-program` in the same way: it is the program `angzarr-app`,
which starts the application. Such a project also needs [`uv`](https://docs.astral.sh/uv/),
which brings Python, and [`buf`](https://buf.build/docs/cli/installation/).

```bash
# An application in Python: angzarr.yaml, which lists its processes, and a project to fill in.
angzarr scaffold app --lang python -I protos --dir shop shop/v1/cart.proto shop/v1/stock.proto
# The same without protos: an example that runs, with an aggregate, a policy,
# a projector, a reactor and their tests. shop/README.md says how to start it and send
# it a command.
angzarr scaffold app shop --lang python
# What the protos gained later: files and functions that are lacking. Yours stay.
angzarr scaffold app --lang python --missing -I protos --dir shop shop/v1/cart.proto shop/v1/stock.proto

# One in Rust that builds: manifest, build script, library, main and components. What you
# have still to write is a warning of the build, and a command that needs it fails;
# src/main.rs says how one is sent. The first build takes minutes.
angzarr scaffold app --lang rust -I protos --dir shop shop/v1/cart.proto shop/v1/stock.proto
# A component that the protos gained later: its file, which you then declare in lib.rs
# (in main.rs, where the application has no library), give to `Components` in main.rs,
# and list in angzarr.yaml if there is one. --missing adds the functions that a file lacks.
angzarr scaffold components --lang rust -I protos --dir shop shop/v1/cart.proto shop/v1/stock.proto
# A handler in a crate of its own, of another crate's events: say which crate has them.
angzarr scaffold components --lang rust -I tell/proto -I shop/proto --package shop.v1=::shop --dir tell tell/v1/board.proto

# One in Rust with a component in Python: a child process, in a project of its own beside the host
# config (angzarr.yaml), which buf and uv are run for.
angzarr scaffold app --lang rust --lang agg-cart=python -I protos --dir till shop/v1/cart.proto
# The host config against the protos: exit 49 when they disagree.
angzarr lint app -I protos --config till/angzarr.yaml shop/v1/cart.proto
# The part in Python again, once its protos have changed.
angzarr scaffold python -I protos --dir till/cart --component agg-cart shop/v1/cart.proto
# That child, launched as the application launches it and taken through the child
# protocol.
angzarr probe agg-cart --config till/angzarr.yaml --command /shop.v1.AddLine
# A policy, a projector or a reactor is handed an event; the last two do their work for real.
angzarr probe reactor-mail --config till/angzarr.yaml --event /shop.v1.CartPaid
```

A proto to begin with is that of the
[example](crates/angzarr-codegen/src/python/example/order.proto).

An application in Python is started by the program [`angzarr-app`](crates/angzarr-app-program),
in the folder of its `angzarr.yaml`: `uv run angzarr-app`.

The parts of an application in Rust are a library (`lib.rs`), so that a second program and a test in
`tests` use them too. Its `main` starts it with [`angzarr-app`](crates/angzarr-app),
which keeps the events in one file and makes the usual choices, each replaced by one call. Its
settings are environment variables, then those of `angzarr.yaml`, then the defaults
([Settings of an application](docs/embedded/configuration.md)). An application in Rust
alone needs no `angzarr.yaml`. It runs until Ctrl-C or SIGTERM, and answers a client of another
program on the port that `ANGZARR_LISTEN` names, and whoever runs it on that of
`ANGZARR_MANAGEMENT_LISTEN`: nothing there is encrypted, and nobody is asked who they are
([Ports](docs/embedded/configuration.md#ports)). Where a policy sets alarms, `scaffold app`
starts the scheduler with it. Its log is on stderr ([The
log](docs/embedded/configuration.md#the-log)). A component in another language needs one, and `scaffold
app` writes it then, and also where only some components are to be reached from outside
the program (`--expose`, which keeps the others back) and for a retry setting.

A relative path in `angzarr.yaml` counts from the file's own folder, whatever
directory the application is started from: the database (`store.path`, by default
`angzarr.db`), the sockets' directory, a component's `dir` and its `launch`
program. A database that was made in another folder is not found there, and the
application begins an empty one: move the database beside the file, or name where
it is. A path on the command line counts from the working directory.

Files that are yours are written once. The answer is text on a terminal and JSON
elsewhere (`--format`); a line that is refused exits 48, a failure 32.
`angzarr help <command>` has the rest.

## Versions and tags

The workspace has one version, `VERSION`, and one tag for the whole tree,
`vMAJOR.MINOR.PATCH`. Crates are not published to crates.io (`publish = false`),
and an application depends on this repository by full commit hash (or a tag),
naming several crates from the one source. Besides it, `proto/vX.Y.Z` publishes
the protos to the Buf registry and `client/go/vX.Y.Z` is the Go client's module
tag. A crate that is later published gets `<crate>-vX.Y.Z` for it alone.

## The distributed runtime

Components spread over machines, each beside a coordinator of its own
([Where it runs](docs/high-level-design.md#where-it-runs)), run for tests or in a closed
network ([what is not there yet](#images-chart-and-test-cluster)). Its parts are the
coordinators' gRPC server (`angzarr-coordinator-grpc`), the
adapters of NATS (`angzarr-bus-nats`) and RabbitMQ (`angzarr-bus-rabbitmq`) and the
client that reads another program's store (`angzarr-store-remote`), by any of which an
application's handlers follow the aggregates of another program
(`AppBuilder::fed_by`), and what a business program's `main` calls to serve one
component to its coordinator (`angzarr-component-serve`; an example of such
programs is `crates/angzarr-component-serve-app`), and the coordinator beside such a
program (`angzarr-coordinator-app`), which keeps an aggregate's events in Postgres. An
earlier runtime, on another design, is kept in the archive under the tag
[`distributed-runtime-final`](https://github.com/angzarr-io/angzarr-legacy/tree/distributed-runtime-final).

## Other languages

Business logic can be written in Rust and in Python; more languages are planned. The
contract that a component in any language meets is the specification's gRPC services, and
its handler-contract features are what every language's router is held to. For Python
`angzarr scaffold python` writes the project of one component, of any kind but an ingester,
which an application launches beside its parts in Rust, and `angzarr scaffold app --lang python` a whole
application, which `angzarr-app` starts. An ingester is written in Rust. The library that it stands on
([angzarr-client-python](https://github.com/angzarr-io/angzarr-client-python)) is installed from
its repository, at one commit. The repositories `angzarr-client-cpp`, `-csharp`, `-go` and `-java`, and the
packages named `angzarr-client` on crates.io and PyPI, are for an earlier angzarr and do
not work with this one.

## Documentation

- **[High-level design](docs/high-level-design.md)** — How angzarr works; what is wanted but not built is marked *(planned)*
- **[What we give up](docs/what-we-give-up.md)** — What the design costs, and so whether angzarr fits
- **[The `angzarr` command](#the-angzarr-command)** — A first application, generated from its messages
- **[angzarr-embedded](docs/embedded/README.md)** — An application on one machine, and its [settings](docs/embedded/configuration.md)
- **[Aggregates](docs/intent/aggregates/aggregates-design.md)** and **[handlers](docs/intent/handlers/handlers-design.md)** — What each kind of component is for
- **[Prior art](docs/prior-art.md)** — The known patterns that it uses, and what is its own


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
