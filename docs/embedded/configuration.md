# Settings of an application

For whoever writes an angzarr application, and whoever runs it. The rules are
PLATFORM-CONFIG-001 and -002 (configuration.feature); what `[proposed]` means stands in the
[high-level design](../high-level-design.md).

```rust,ignore
let app = angzarr_app::on_file("angzarr.yaml")
    .env(std::env::vars_os())
    .with(Components { /* yours */ })
    .start()
    .await?;
```

Each setting is taken from the first of these that has it:

1. **a variable** of the environment;
2. **the file**, `angzarr.yaml`;
3. **the default**.

**You need no file.** Write one for what is the same wherever the application runs, and
for components in other languages, which only the file can list. Use variables for what
differs: the database's place, a limit, a password for a child. That is what
[the twelve-factor app](https://12factor.net/config) asks for.

**angzarr never reads the environment itself.** The `.env(..)` line in your `main` hands it
over. Without that line no variable counts. A test hands over what it likes:
`.env([("ANGZARR_STORE_PATH", "test.db")])`.

## A variable's name

It is `ANGZARR_`, and the key in upper case with `_` between its parts.

| In the file | Variable |
|---|---|
| `retry.max_retries` | `ANGZARR_RETRY_MAX_RETRIES` |
| `store.snapshots.every` | `ANGZARR_STORE_SNAPSHOTS_EVERY` |
| `dir` of the component `gift-card` | `ANGZARR_COMPONENT_GIFT_CARD_DIR` |
| `TOKEN` in the `env` of the component `player` | `ANGZARR_COMPONENT_PLAYER_ENV_TOKEN` |

- In a component's or an aggregate's name, `-` becomes `_`. Two components whose variables
  are all the same, `gift-card` and `gift_card`, do not start together. Of `player` and
  `player-env` only some are: `ANGZARR_COMPONENT_PLAYER_ENV_DIR` could be `DIR` in the
  `env` of the one, or the `dir` of the other. They do not start if it is set, and the
  error names both readings `[proposed]`.
- How often an aggregate is snapshotted is set by the **aggregate's** name, which need not
  be its component's: `ANGZARR_STORE_SNAPSHOTS_AGGREGATE_WALLET_EVERY` for `wallet`, also
  where `agg-wallet` is what the file lists. By the other name it does nothing, and you
  are warned.
- A variable adds no component, removes none and renames none.
- What follows `_ENV_` is the child's own variable, in upper or lower case as you write it.

## What a variable holds

- **Text, a number, `true` or `false`**: as in the file, but without quotes. Whatever you
  write is the value, with every space and `#` in it.
- **A list** (`launch`, `entry`): as in the file, in one line: `[-m, player.serve]`
  `[proposed]`.
- **Nothing**: an empty variable is not set. To give a setting its default
  although the file says something else, write the default.
- **A relative path** counts from the folder of `angzarr.yaml`, as in the file, and also
  where there is no such file `[proposed]`. With `on_file("angzarr.yaml")` that is the
  folder that the application is started in.

## What goes wrong

- **A value that the setting does not take**: the application does not start. The error
  names the variable and says what it takes (of a number that is too large or too small,
  the range), but never what it held: that may be a password in the wrong place.
- **A value that is found wrong only when it is used**, a folder that is not there or a
  program that is not installed: the error names each variable that it may be due to, and
  has `$` and the variable's name where the value would stand. What the file says is shown
  as it is, and so is what the system or SQLite says. But any part of the error that has
  the path of a variable in it, the name of a copy beside the database or a text of
  SQLite's, is left out whole `[proposed]`.
- **A name that is no setting**, whatever it holds: one warning lists all such names, and the application
  starts. It may be a slip of yours. It may also be Kubernetes', which adds variables for
  each service: for one called `angzarr-shop`, `ANGZARR_SHOP_SERVICE_HOST` and more.
  It is in [the log](#the-log).
- **`std::env::vars()` in place of `vars_os()`** stops the program with a panic if any
  variable at all is not in UTF-8, and it need not be one of angzarr's.

**In Rust you have the last word.** What `main` says by `.settings(..)` goes before a
variable, so leave to the environment what an operator is to decide.

## Ports

An application answers on no port until you name one:

```sh
ANGZARR_LISTEN=127.0.0.1:50051 ANGZARR_MANAGEMENT_LISTEN=127.0.0.1:50052 cargo run
```

- `listen` is where a client sends commands, reads streams and follows them.
- `management_listen` is where an operator asks whether the application is ready, reads its
  dead letters and puts them back, and ends or deletes a stream.

**Warning:** nothing on either port is encrypted, and nobody is asked who they are. Whoever
reaches `listen` acts as anybody, on every aggregate that is exposed. He sends facts too,
which nothing can refuse: that a policy said something, or that an alarm went off which is
not due yet. Whoever reaches `management_listen` does all that an operator can. `127.0.0.1`
is reached from this machine alone; `0.0.0.0` from every network that the machine is in.
The application says so in its log each time it starts with a port.

- **Which aggregates.** All of yours, once `listen` is said `[proposed]`. To keep one back,
  set its `expose` to `none`, or to `loopback` for this machine's callers only; `angzarr
  scaffold app --expose` keeps back every aggregate that it does not name. Without a port,
  `expose` opens nothing.
- **A port that is taken**, or an address that is not this machine's: the application does
  not start, and has opened no database and started no child.
- **Port 0** takes a free one: `app.listens_on()` tells which `[proposed]`.
- **A caller during the start** waits until the application has started.
- **At the stop** `listen` closes first, and `management_listen` last. Ctrl-C or SIGTERM
  begins it, and whoever waits for an answer has it. A second one ends the program at
  once, and kills its child processes.

A client in Rust is the one that your own program uses, over a connection. It takes
`angzarr-proto-transport-distributed` and tonic, and the code generated from your protos
(here the wallet of angzarr's tests):

```rust
use std::sync::Arc;

use angzarr_app::{AppError, TokioTime};
use angzarr_build_buyin_app::domain::{WalletClient, WalletRoot};
use angzarr_embedded::markup::{AggregateRoot as _, Client};
use angzarr_proto_transport_distributed::v1::{
    command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient,
    command_handler_coordinator_service_grpc::Client as OverGrpc,
};
use tonic::transport::Endpoint;

async fn deposit() -> Result<(), AppError> {
    let channel = Endpoint::from_static("http://127.0.0.1:50051").connect().await?;
    let service = CommandHandlerCoordinatorServiceClient::new(channel);
    let client = OverGrpc::new("wallet", service, Arc::new(TokioTime::new()));
    let wallets = WalletClient::new(Client::from(client));
    let alice = WalletRoot::natural("alice")?;
    wallets.deposit(alice).cents(500).send([1; 16]).await?;
    Ok(())
}
```

It reads a stream by its root, as the application does by `app.read_stream(&alice)`, and
folds the events alike. For that it takes `angzarr-store-remote` too:

```rust
use angzarr_app::AppError;
use angzarr_build_buyin_app::default_wallet::DefaultWallet;
use angzarr_build_buyin_app::domain::{Wallet as _, WalletRoot};
use angzarr_embedded::{markup::AggregateRoot as _, read_stream};
use angzarr_store_remote::RemoteStore;
use tonic::transport::Endpoint;

async fn balance() -> Result<i64, AppError> {
    let channel = Endpoint::from_static("http://127.0.0.1:50051").connect().await?;
    let store = RemoteStore::new(channel);
    let events = read_stream(&store, &WalletRoot::natural("alice")?).await?;
    Ok(DefaultWallet::fold(&events).balance())
}
```

## The log

Angzarr's libraries write their log by `tracing`: an open port, an event that a handler
failed to take, a handler that is stopped. Who shows it is your program: the `main` that
`angzarr scaffold app` writes shows it on stderr, one line each, in the form that
angzarr's own programs have. A line of yours by `tracing` is shown with them.

- **Once the application runs**, one line at `info` says so, with the ports that it
  answers on, or that none is open.
- `ANGZARR_LOG` says from which level on: `error`, `warn`, `info` (the default), `debug`,
  `trace`, or `off`. Any other value ends the start.
- **To have it otherwise**, change those lines of `main`, or take them out: nothing else
  writes a log.

## Children

A component in another language runs in a child process, which inherits your
application's environment, unless its `inherit_env` is `false`. It does not inherit the
variables that a setting was taken from `[proposed]`: a child that is an angzarr
application itself would open your database. Give a child what it needs in its `env`.

## Streams at once

A policy, a projector and a reactor handle one event of each of so many streams at the same
time, `streams_at_once`: 8 unless you say otherwise, and any whole number from 1 to 65535.
An aggregate and an upcaster handle no events, and the application does not start where one is given a number.

- **What it costs:** each takes about 1.8 KB of memory from the start on, whether or not
  there is work for it.
- **A backlog stays where it is:** a copy of a pod that is added later takes over none of
  the events that the first one already holds, up to 256.
- **With 1, a handler must not wait for itself:** one whose own code sends a command and
  waits until the handler has seen what came of it on another stream stands still.

## When your code crashes

angzarr stays up when the client's code goes down.

**By default the program lives on.** angzarr catches a panic in your aggregate or handler and
tries that one command or event again, three times in all unless `retry.max_retries` says
otherwise. If it panics each time, the command's sender is told
`ANGZARR_REASON_UNHANDLED_HANDLER_ERROR` with the cause `ANGZARR_REASON_HANDLER_PANICKED`, and
an event is put aside as a dead letter. Everything else goes on. Each crash is in the log and in the measures (OpenTelemetry). So a mistake in one
place costs one command or one event, and you can tell it from a network that failed.

**To have the program end instead**, say so in your application's own Cargo.toml:

```toml
[profile.release]
panic = "abort"
```

It acts in builds of that profile alone, here `cargo build --release`. Cargo ignores it for
tests: `cargo test` still catches. With it, the first panic ends the program that the code
runs in:

- **The call that crashed** has no answer, and **every other call under way there** breaks off
  too. Nothing is half recorded: an event is written whole or not at all.
- **Who starts it again** is whoever runs it: Kubernetes in a cluster, and angzarr for a
  component in a child process. For a single program it is what you run it under, such as
  systemd; without anything, it stays down.
- **Who reports it** is Kubernetes, and not angzarr: it counts the container's restarts, so
  alert on those. A child's end is in angzarr's measures, as `angzarr.component.lost`. The
  panic itself is in the program's own log.
- **An event that always crashes:** where the coordinator is another process, as in a pod, that
  one lives on and counts. The event is a dead letter after its three crashes, and until then no
  other event is handled while the program is away, for longer each time: Kubernetes waits up to
  5 minutes before a restart.
  **Warning:** in one program the count is lost with it. The event is given again at
  every start and crashes it again, without end and without a dead letter, until you release a
  mended build. Nothing else in that program gets done.

So use it for a component with a program of its own, or where a program that goes on after a
panic would be worse than one that is down.

## Every setting

What each one does is explained in the documentation of the crate
`angzarr-embedded-host-config`, with an example of the whole file. `retry.jitter` is a
number from 0 to 1. A `retry.multiplier` below 1 counts as 1: the waits do not get shorter.

<!-- Made from the schema; a test of angzarr-embedded-host-config holds it to that. -->
| In the file | Its variable | Takes |
|---|---|---|
| `listen` | `ANGZARR_LISTEN` | text |
| `management_listen` | `ANGZARR_MANAGEMENT_LISTEN` | text |
| `component.<name>.language` | `ANGZARR_COMPONENT_<NAME>_LANGUAGE` | text |
| `component.<name>.kind` | `ANGZARR_COMPONENT_<NAME>_KIND` | `aggregate`, `policy`, `projector`, `reactor`, `upcaster` |
| `component.<name>.upcasts` | `ANGZARR_COMPONENT_<NAME>_UPCASTS` | text |
| `component.<name>.streams_at_once` | `ANGZARR_COMPONENT_<NAME>_STREAMS_AT_ONCE` | a whole number |
| `component.<name>.launch` | `ANGZARR_COMPONENT_<NAME>_LAUNCH` | a list |
| `component.<name>.entry` | `ANGZARR_COMPONENT_<NAME>_ENTRY` | a list |
| `component.<name>.dir` | `ANGZARR_COMPONENT_<NAME>_DIR` | text |
| `component.<name>.env` | `ANGZARR_COMPONENT_<NAME>_ENV_<KEY>` | text, for the variable `<KEY>` |
| `component.<name>.inherit_env` | `ANGZARR_COMPONENT_<NAME>_INHERIT_ENV` | `true`, `false` |
| `component.<name>.expose` | `ANGZARR_COMPONENT_<NAME>_EXPOSE` | `none`, `loopback`, `ip` |
| `supervision.handshake_timeout_ms` | `ANGZARR_SUPERVISION_HANDSHAKE_TIMEOUT_MS` | a whole number |
| `supervision.initial_backoff_ms` | `ANGZARR_SUPERVISION_INITIAL_BACKOFF_MS` | a whole number |
| `supervision.max_backoff_ms` | `ANGZARR_SUPERVISION_MAX_BACKOFF_MS` | a whole number |
| `supervision.shutdown_grace_ms` | `ANGZARR_SUPERVISION_SHUTDOWN_GRACE_MS` | a whole number |
| `supervision.terminate_grace_ms` | `ANGZARR_SUPERVISION_TERMINATE_GRACE_MS` | a whole number |
| `supervision.call_timeout_ms` | `ANGZARR_SUPERVISION_CALL_TIMEOUT_MS` | a whole number |
| `supervision.health_check_interval_ms` | `ANGZARR_SUPERVISION_HEALTH_CHECK_INTERVAL_MS` | a whole number |
| `supervision.health_check_deadline_ms` | `ANGZARR_SUPERVISION_HEALTH_CHECK_DEADLINE_MS` | a whole number |
| `supervision.unhealthy_grace_ms` | `ANGZARR_SUPERVISION_UNHEALTHY_GRACE_MS` | a whole number |
| `supervision.unhealthy_restart_limit` | `ANGZARR_SUPERVISION_UNHEALTHY_RESTART_LIMIT` | a whole number |
| `supervision.unhealthy_reset_ms` | `ANGZARR_SUPERVISION_UNHEALTHY_RESET_MS` | a whole number |
| `supervision.socket_dir` | `ANGZARR_SUPERVISION_SOCKET_DIR` | text |
| `supervision.start_poll_ms` | `ANGZARR_SUPERVISION_START_POLL_MS` | a whole number |
| `supervision.restart_backoff_multiplier` | `ANGZARR_SUPERVISION_RESTART_BACKOFF_MULTIPLIER` | a number |
| `supervision.restart_backoff_jitter` | `ANGZARR_SUPERVISION_RESTART_BACKOFF_JITTER` | a number |
| `supervision.liveness_failure_threshold` | `ANGZARR_SUPERVISION_LIVENESS_FAILURE_THRESHOLD` | a whole number |
| `store.path` | `ANGZARR_STORE_PATH` | text |
| `store.in_memory` | `ANGZARR_STORE_IN_MEMORY` | `true`, `false` |
| `store.snapshots.every` | `ANGZARR_STORE_SNAPSHOTS_EVERY` | a whole number |
| `store.snapshots.aggregate.<name>.every` | `ANGZARR_STORE_SNAPSHOTS_AGGREGATE_<NAME>_EVERY` | a whole number |
| `store.wedged_write_factor` | `ANGZARR_STORE_WEDGED_WRITE_FACTOR` | a whole number |
| `retry.max_retries` | `ANGZARR_RETRY_MAX_RETRIES` | a whole number |
| `retry.max_race_runs` | `ANGZARR_RETRY_MAX_RACE_RUNS` | a whole number |
| `retry.initial_backoff_ms` | `ANGZARR_RETRY_INITIAL_BACKOFF_MS` | a whole number |
| `retry.multiplier` | `ANGZARR_RETRY_MULTIPLIER` | a number |
| `retry.max_backoff_ms` | `ANGZARR_RETRY_MAX_BACKOFF_MS` | a whole number |
| `retry.jitter` | `ANGZARR_RETRY_JITTER` | a number |
| `retry.suspend_after` | `ANGZARR_RETRY_SUSPEND_AFTER` | a whole number |
