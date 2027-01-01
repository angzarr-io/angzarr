# {name}

An [angzarr](https://angzarr.io) application in Python.{about}

## What you need

- [uv](https://docs.astral.sh/uv/), which gets Python and the libraries.
- `angzarr-app`, the program that runs the application, on your `PATH`.
- `angzarr`, and `buf`, only to change a message.

`angzarr-app` is built from its source:

    cargo install --git https://github.com/angzarr-io/angzarr angzarr-app-program

## Start it

    uv run pytest                                    # the tests
    ANGZARR_LISTEN=127.0.0.1:1310 uv run angzarr-app # the application; Ctrl-C stops it
{try}
Its events are in `angzarr.db`, in this folder. **Warning:** the port is not encrypted, and
nobody who calls it is asked who they are.

The log is text in a terminal and elsewhere has each component's lines as JSON.
`ANGZARR_LOG=debug` has it say more; `src/{package}/_gen/_log.py` says how to log your own way.

## Where things are

| Component | Kind | Its logic |
|---|---|---|
{parts}
- `{protos}/` has the messages and says which component takes which.
- `src/{package}/__main__.py` says what each component is made with.
- `angzarr.yaml` starts them, each as a process of its own.
- `src/{package}/_gen/` is generated. Do not edit it: it is written anew every time.
{scheduler}
## Change a message

Change the `.proto` file, and in this folder run:

    angzarr scaffold app --lang python --missing{again}

It writes `_gen` anew, and adds to your logic the functions that it lacks, each of which
fails until you write it. Nothing else of yours is changed. A new component also needs a
line in `angzarr.yaml` and one in `__main__.py`.
