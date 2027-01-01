# {name}

An [angzarr](https://angzarr.io) application in Python.

## What you need

- [uv](https://docs.astral.sh/uv/), which gets Python and the libraries, angzarr's with
  [git](https://git-scm.com/downloads).
- `angzarr-app`, the program that runs the application, on your `PATH`.
- Only to change a message: `angzarr` and [protoc](https://protobuf.dev/installation/), 3.20 or
  newer, on your `PATH` too. The protoc of Debian 12, of Ubuntu 24.04 and of their later
  releases is new enough. `pyright` finds fault with the classes that it writes, which work:
  `ignore = ["src/{package}/_gen/_pb"]` under `[tool.pyright]` in `pyproject.toml` leaves
  them out.

`angzarr-app` and `angzarr` are built from their source, which takes
[Rust](https://rustup.rs) and protoc:

    cargo install --locked --git https://github.com/angzarr-io/angzarr angzarr-app-program
    cargo install --locked --git https://github.com/angzarr-io/angzarr angzarr-cli

## Start it

    uv run pytest                                    # the tests
    ANGZARR_LISTEN=127.0.0.1:1310 uv run angzarr-app # the application; Ctrl-C stops it

Its events are in `angzarr.db`, in this folder. **Warning:** the port is not encrypted, and
nobody who calls it is asked who they are.

The log is text in a terminal and elsewhere has each component's lines as JSON.
`ANGZARR_LOG=debug` has it say more; `src/{package}/_gen/_log.py` says how to log your own way.

## Where things are

| Component | Kind | Its logic |
|---|---|---|
{parts}
A policy answers an event of one aggregate with commands or facts for others, and does
nothing else. A reactor does work outside the application for an event, such as sending a
mail, and is asked first whether that was done before.

A program of yours, or a test, reads a stream by the client's `read_stream`, which gives its
events in order, each with when it was recorded. The `fold` of the aggregate's own class
makes the state of them, by the functions that it decides with. **Warning:** a stream that
`expose` in `angzarr.yaml` keeps from the caller reads as one that nobody wrote to: it has no
events, and there is no error.

- `{protos}/` has the messages and says which component takes which.
- `src/{package}/__main__.py` says what each component is made with.
- `angzarr.yaml` starts them, each as a process of its own.
- `src/{package}/_gen/` is generated. Do not edit it: it is written anew every time.
{scheduler}
## Change a message

1. Change the `.proto` file. A time or a duration is always there, unless the proto says
   `optional`. One that you add to a message whose events are stored already needs that: an
   event without its time cannot be read.
2. Is there a new component? Add its line to `angzarr.yaml`. The command below says which,
   if it is not there.
3. In this folder run:

       {again}

   It writes `_gen` anew, and adds to your logic the functions that it lacks, each of which
   fails until you write it. Nothing else of yours is changed: where it is not sure how a
   file of yours is to be completed, it says what to add.
4. A new component also needs a line in `__main__.py`, which the command says too.

## Release it

Raise the version each time, which also writes it into `uv.lock`:

    uv version --bump minor

Every event says which version decided it. **Warning:** a saved state of an aggregate, a
snapshot, is used for as long as the version stays the same, even if you have mended the rule
that made it.
