# Settings of an application

For whoever writes an angzarr application, and whoever runs it. The rules are
PLATFORM-CONFIG-001 and -002 (configuration.feature); what `[proposed]` means stands in the
[high-level design](../high-level-design.md).

**`angzarr.yaml` is a configuration file. It describes the processes to be launched**, one
entry for each [component](#components) that is a program of its own, and the settings that
differ from the defaults. There is no logic in it, and angzarr makes no code of it. The
launcher takes over the integration: it starts the processes, connects them, stores the
events, brings each event to its handlers, and tries again what failed. **The business logic
is the author's alone**, in programs of his own.

**An application in Python** is launched by the program `angzarr-app`, which reads that file:

```text
uv run angzarr-app                    # in the folder of its angzarr.yaml
uv --directory shop run angzarr-app   # from elsewhere: in the folder shop
```

Start it in that folder, by either line: a process begins in the folder that `angzarr-app` is
started in, unless its entry has a `dir`. It can take another file, `angzarr-app
other.yaml`, but the processes do not follow it.

It takes the variables below, needs the file, and a `launch` for each component. Only the
scheduler is inside: `agg-scheduler: {}` switches it on, and a component that sets alarms does
not start without it. Its [log](#the-log) and its [measures](#opentelemetry) are as a Rust
application's, the latter under the name of the file's folder. For a test,
`ANGZARR_STORE_IN_MEMORY=true` keeps the events in memory.

**An application in Rust** is its own launcher. Its `main` takes the file, if there is one,
and hands over the components that are compiled in:

```rust,ignore
let app = angzarr_app::on_file("angzarr.yaml")
    .env(std::env::vars_os())
    .observed("shop")
    .with(Components { /* yours */ })
    .start()
    .await?;
```

Ctrl-C or SIGTERM stops either in order. A second one ends it at once, and kills its child
processes.

On Kubernetes there is no such file: the chart lists the components, and Kubernetes launches
them ([README](../../README.md#images-chart-and-test-cluster)).

Each setting is taken from the first of these that has it:

1. **a variable** of the environment;
2. **the file**, `angzarr.yaml`;
3. **the default**.

**In Rust you need no file.** Write one for what is the same wherever the application runs, and
for [components that are programs of their own](#components), which only the file can list. Use variables for what
differs: the database's place, a limit, a password for a child. That is what
[the twelve-factor app](https://12factor.net/config) asks for.

**angzarr's libraries never read the environment themselves.** In Rust the `.env(..)` line in
your `main` hands it over. Without that line no variable counts. A test hands over what it likes:
`.env([("ANGZARR_STORE_PATH", "test.db")])`.

## Components

`components` has an entry for each component, under the component's own name
(`component_name` in its proto). An aggregate `game` written in Python, with its upcaster,
beside a policy in Rust and angzarr's scheduler:

```yaml
components:
  agg-game:
    launch: [uv, run, --locked, python, -m, tictactoe, agg-game]
    upcaster:
      launch: [uv, run, --locked, python, -m, tictactoe, agg-game-upcaster]
  policy-game-clock: {}
  agg-scheduler: {}
```

- **`launch`** is the whole command of a component that is a program of its own. Nothing is
  added to it. Without `launch` the component is one that your program contains.
- **`dir`**, **`env`** and **`inherit_env`** go with a `launch`: the folder that the program
  is started in, and [its environment](#children).
- **`upcaster`** is the program that brings the component's old events to their present form,
  with a `launch` of its own, wherever the component itself runs. The log and `angzarr probe`
  call it `agg-game-upcaster`. An upcaster that is compiled in is registered beside its
  aggregate and stands nowhere here. **Warning:** one that stands under the wrong component
  does not stop the start. That component's old events wait then, and a caller who needs one
  is answered `UNAVAILABLE`, until the file is put right and the application started again;
  and the component that it was written for has no upcaster. The log has an ERROR line that
  names the program and the component that it stands under (C-1114).
- **`expose`** says who reaches an aggregate from outside ([Ports](#ports)).
- What kind of component it is, and in which language, stands nowhere: a launched component
  says what it is when it is asked.

The application does not start

- with a launched component that says another name than its entry has. The error names both;
- with an entry that has no `launch` and names nothing that the program contains. That is
  known before a child is started or the database made. With a package, such as the
  scheduler's, it is known only once the database is open, for the package may bring it;
- with an upcaster that has an entry of its own. The error names the component that it
  belongs under;
- with a component, or an upcaster, that the program contains and the file launches too. The
  error says which of the two to take out;
- with an ingester that is launched, since angzarr calls nothing of one: run it yourself;
- with `dir`, `env` or `inherit_env` and no `launch`, or with a key that has nothing after it;
- if the file lists components, but not one that the program contains. A reactor may be left
  out, and so may what a package brings, such as the scheduler;
- with an `expose` on what is no aggregate. Of a launched component that is known once it has
  said what it is; `angzarr lint app` tells it before, from your protos. What a package
  brings has no `expose` either, for nobody reaches it from outside.

`angzarr lint app` tells most of this before the build, and warns of an entry that none of
your protos declares: a slip, or a component written by hand.

Where the file lists none, the components are those of your program.

## A variable's name

It is `ANGZARR_`, and the key in upper case with `_` between its parts.

| In the file | Variable |
|---|---|
| `retry.max_retries` | `ANGZARR_RETRY_MAX_RETRIES` |
| `store.snapshots.every` | `ANGZARR_STORE_SNAPSHOTS_EVERY` |
| `dir` of the component `agg-card` | `ANGZARR_COMPONENTS_AGG_CARD_DIR` |
| `TOKEN` in the `env` of the component `agg-player` | `ANGZARR_COMPONENTS_AGG_PLAYER_ENV_TOKEN` |

- In a component's or an aggregate's name, `-` becomes `_`. Two components whose variables
  are all the same, `gift-card` and `gift_card`, do not start together. Of `player` and
  `player-env` only some are: `ANGZARR_COMPONENTS_PLAYER_ENV_DIR` could be `DIR` in the
  `env` of the one, or the `dir` of the other. They do not start if it is set, and the
  error names both readings `[proposed]`.
- How often an aggregate is snapshotted is set by the **aggregate's** name, which need not
  be its component's: `ANGZARR_STORE_SNAPSHOTS_AGGREGATE_WALLET_EVERY` for `wallet`, also
  where `agg-wallet` is what `components` has. By the other name it does nothing, and you
  are warned.
- A variable adds no component, removes none and renames none.
- What follows `_ENV_` is the child's own variable, in upper or lower case as you write it.

## What a variable holds

- **Text, a number, `true` or `false`**: as in the file, but without quotes. Whatever you
  write is the value, with every space and `#` in it.
- **A list** (`launch`): as in the file, in one line: `[uv, run, player]` `[proposed]`.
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
ANGZARR_LISTEN=127.0.0.1:50051 ANGZARR_MANAGEMENT_LISTEN=127.0.0.1:50052 uv run angzarr-app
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

- **Which aggregates.** All of yours, once `listen` is said. To keep one back,
  set its `expose` to `none`, or to `loopback` for this machine's callers only; `angzarr
  scaffold app --expose` keeps back every aggregate that it does not name. Without a port,
  `expose` opens nothing.
- **A port that is taken**, or an address that is not this machine's: the application does
  not start, and has opened no database and started no child.
- **Port 0** takes a free one: `app.listens_on()` tells which `[proposed]`.
- **A caller during the start** waits until the application has started.
- **At the stop** `listen` closes first, and `management_listen` last, and whoever waits for
  an answer has it.

A client in Python is generated with the project, one for each aggregate (here the order of
`angzarr scaffold app shop --lang python`):

```python
from uuid import uuid4
from shop._gen.order.client import OrderClient
from shop._gen.order.domain import PlaceOrder

with OrderClient.connect("127.0.0.1:50051") as orders:
    tea = PlaceOrder(item="tea", quantity=2)
    answer = orders.place_order(uuid4(), tea, command_id=uuid4())
```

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
failed to take, a handler that is stopped. The program shows it on stderr, one line each:
`angzarr-app` by itself, and a program in Rust by the line `.observed("shop")` in the `main`
that `angzarr scaffold app` writes. What your own code logs stands between them: in Python by
the standard `logging`, in Rust by `tracing`.

- **Once the application runs**, one line at `info` says so, with the ports that it
  answers on, or that none is open.
- `ANGZARR_LOG` says from which level on: `error`, `warn`, `info` (the default), `debug`,
  `trace`, or `off`. Any other value ends the start.
- **To have your own lines otherwise in Python**, give the root logger a handler before the
  call of `run` in `__main__.py`.
- **To have all of it otherwise in Rust**, take `.observed(..)` out of `main`, and put in a
  `tracing` listener of your own: nothing else writes a log.

## OpenTelemetry

**It is on by default**, in `angzarr-app` and by the same `.observed("shop")` in Rust, and
sends nothing until a variable says where to:
`OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317` has your application send its measures and
traces to the collector there, as those of `shop`. For a Python application that is the name
of its folder. The start says so in the log. The other variables of the standard are in the documentation of the crate angzarr-otel.

- **What is sent, and what never is:** the box at the top of
  [angzarr-embedded](README.md).
- **Off for one run:** `OTEL_SDK_DISABLED=true`. **In Rust, not even built in:**
  `angzarr-app = { .., default-features = false }`.
- **A stop** sends the last of it, and waits for the collector for two seconds at most.
- **With a `tracing` listener of your own** in a Rust program, that one stays. The measures are
  sent, but no trace, and a warning says so. To have those too, take `.observed(..)` out and
  use angzarr-otel yourself: its layer goes into your listener.

## Children

A component with a `launch` runs in a child process, which inherits your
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

## Handle from

A policy and a reactor handle the whole history: a reactor that mails receipts, added to an
application that has run, mails every old one. `handle_from` in its entry is the date and time,
with its zone, from which on it handles what is recorded: `handle_from: 2027-01-01T00:00:00Z`.
An aggregate, a projector and an upcaster take none, and the application does not start where
one is given.

**Warning:** give it before the component first runs, and never change it after that. Given
later, an event that failed as the very first of its stream is passed over, and never handled.

## When your code fails or crashes

angzarr stays up when your code goes down, and one failure costs one event or one command.

**An event** that its handler did not handle:

- **A failure that can pass**, such as a database that is away, holds up its stream alone:
  the event is tried again after 1 second, then ever more slowly, up to every 10 minutes,
  until it is handled. A new event of the stream has it tried at once, which lengthens no pause.
- **A crash** is tried again in the same way, but counted. At the 16th over one event that is
  a dead letter: `retry.dead_letter_after_crashes` is the number, and 0 means never. They are
  counted in memory, so a start of the coordinator counts anew. After a crash a new event of
  the stream waits for the pause too. A connection that breaks once the event was sent counts as
  a crash, since nobody knows what became of the event. **Warning:** a TCP proxy that takes
  connections for a program that is away, and closes them, looks the same: an outage behind it
  makes dead letters. Connect without one, or set the number to 0.
- **Any other failure** makes the event a dead letter at once.

**A client's command or fact** that meets a failure which can pass, or a crash, is tried
three times in all, unless `retry.max_retries` and the waits beside it say otherwise. After a
crash at each of them the sender is told `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`.

**By default the program lives on** when your code crashes, by an exception in Python or a panic
in Rust: angzarr catches it, and everything else goes on. Each crash is in the log and in the measures (OpenTelemetry), its cause
`ANGZARR_REASON_HANDLER_PANICKED`, so you can tell it from a network that failed.

**To have a program in Rust end instead**, say so in your application's own Cargo.toml:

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
  one lives on and counts. The event is a dead letter after its 16 crashes, and until then no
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
| `components.<name>.launch` | `ANGZARR_COMPONENTS_<NAME>_LAUNCH` | a list |
| `components.<name>.dir` | `ANGZARR_COMPONENTS_<NAME>_DIR` | text |
| `components.<name>.env` | `ANGZARR_COMPONENTS_<NAME>_ENV_<KEY>` | text, for the variable `<KEY>` |
| `components.<name>.inherit_env` | `ANGZARR_COMPONENTS_<NAME>_INHERIT_ENV` | `true`, `false` |
| `components.<name>.streams_at_once` | `ANGZARR_COMPONENTS_<NAME>_STREAMS_AT_ONCE` | a whole number |
| `components.<name>.handle_from` | `ANGZARR_COMPONENTS_<NAME>_HANDLE_FROM` | a date and time with its zone, as `2027-01-01T00:00:00Z` |
| `components.<name>.upcaster.launch` | `ANGZARR_COMPONENTS_<NAME>_UPCASTER_LAUNCH` | a list |
| `components.<name>.upcaster.dir` | `ANGZARR_COMPONENTS_<NAME>_UPCASTER_DIR` | text |
| `components.<name>.upcaster.env` | `ANGZARR_COMPONENTS_<NAME>_UPCASTER_ENV_<KEY>` | text, for the variable `<KEY>` |
| `components.<name>.upcaster.inherit_env` | `ANGZARR_COMPONENTS_<NAME>_UPCASTER_INHERIT_ENV` | `true`, `false` |
| `components.<name>.expose` | `ANGZARR_COMPONENTS_<NAME>_EXPOSE` | `none`, `loopback`, `ip` |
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
| `retry.dead_letter_after_crashes` | `ANGZARR_RETRY_DEAD_LETTER_AFTER_CRASHES` | a whole number |
