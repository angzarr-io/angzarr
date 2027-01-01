"""Runs the Python projects in a folder, each in one of its own, and prints what fails.

    python3 -I run.py <folder>

With the standard library alone: stand-ins take the places of the client and of the
message types, which need protobuf. Each module of a project is imported, its component
is put together as its ``main`` does it, and a value of every plain type goes to the
wire and back, once with no field said and once with each.
"""

import dataclasses
import datetime
import enum
import importlib
import importlib.abc
import importlib.machinery
import pathlib
import re
import sys
import types
import typing


class Anything(type):
    """The type of a stand-in class, which has whatever is asked of it."""

    def __getattr__(cls, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return stand_in(name)


def stand_in(name):
    return Anything(name, (Message,), {})


class Message(metaclass=Anything):
    """A message made of its fields by name, or anything of the client's."""

    def __init__(self, /, *args, **fields):
        vars(self).update(fields)

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return lambda *args, **fields: self

    def HasField(self, name):
        return vars(self)[name] is not None


class StandIns(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def find_spec(self, name, path, target=None):
        if name.split(".")[0] == "angzarr" or name.endswith("_pb2"):
            return importlib.machinery.ModuleSpec(name, self, is_package=True)

    def create_module(self, spec):
        module = types.ModuleType(spec.name)
        # A time is on the wire what it is in a message here.
        for time in ("to_timestamp", "from_timestamp", "to_duration", "from_duration"):
            setattr(module, time, lambda value: value)
        module.__getattr__ = lambda name: vars(module).setdefault(
            name, getattr(Message, name)
        )
        return module

    def exec_module(self, module): ...


def sample(kind, depth=0):
    """A value of the annotation ``kind`` that differs from its default."""
    args = typing.get_args(kind)
    origin = typing.get_origin(kind)
    if origin is dict:
        return {sample(args[0]): sample(args[1], depth)}
    if origin is tuple:
        return (sample(args[0], depth),)
    if args:
        return None if depth > 3 else sample(args[0], depth)
    if dataclasses.is_dataclass(kind):
        hints = typing.get_type_hints(kind, vars(sys.modules[kind.__module__]), {})
        fields = {name: sample(hint, depth + 1) for name, hint in hints.items()}
        # Of a oneof one is set, as the class says it: the last.
        for oneof in re.findall(r"Only one of ([^.]*) may be set", " ".join((kind.__doc__ or "").split())):
            for name in re.findall(r"``(\w+)``", oneof)[:-1]:
                del fields[name]
        return kind(**fields)
    if issubclass(kind, enum.Enum):
        return list(kind)[-1]
    of = {
        str: "text",
        bytes: b"bytes",
        datetime.datetime: datetime.datetime(2026, 1, 2, tzinfo=datetime.UTC),
        datetime.timedelta: datetime.timedelta(seconds=3),
    }
    return of[kind] if kind in of else kind(1)


def round_trips(domain, dispatch):
    """What does not come back from the wire as it went, of ``dispatch``'s converters."""
    to = {}
    for value in vars(dispatch).values():
        returns = getattr(value, "__annotations__", {}).get("return", "")
        if isinstance(value, types.FunctionType) and returns.startswith("_d."):
            to[returns.removeprefix("_d.")] = value
    out = {}
    for value in vars(dispatch).values():
        takes = getattr(value, "__annotations__", {}).get("value", "")
        if isinstance(value, types.FunctionType) and takes.startswith("_d."):
            out[takes.removeprefix("_d.")] = value
    for name, plain in vars(domain).items():
        if not dataclasses.is_dataclass(plain):
            continue
        hints = typing.get_type_hints(plain, vars(sys.modules[plain.__module__]), {})
        needed = [f.name for f in dataclasses.fields(plain) if f.default is f.default_factory]
        value = plain(**{name: sample(hints[name]) for name in needed})
        if to[name](out[name](value)) != value:
            yield f"{name} of nothing does not come back from the wire"
        value = sample(plain)
        if to[name](out[name](value)) != value:
            yield f"{name} does not come back from the wire"
        for method in ("key", "args"):
            if callable(getattr(plain, method, None)):
                getattr(value, method)()


def run(project):
    """Imports ``project`` whole, and puts its component together."""
    package = next(p.name for p in (project / "src").iterdir() if p.is_dir())
    modules = {}
    for path in sorted((project / "src").rglob("*.py")):
        if not path.stem.endswith("_pb2"):
            parts = path.relative_to(project / "src").with_suffix("").parts
            parts = parts[:-1] if parts[-1] == "__init__" else parts
            modules[".".join(parts)] = importlib.import_module(".".join(parts))
    if f"{package}._gen._main" in modules:
        yield from run_application(package, modules)
        return
    host = modules[f"{package}._gen.main"].host
    for start, run in ("__main__", "run"), ("pod", "run_in_pod"):
        module = modules[f"{package}.{start}"]
        setattr(module, run, host)
        module.main()
    dispatch = next(m for name, m in modules.items() if name.endswith("_angzarr"))
    yield from round_trips(modules[f"{package}._gen.domain"], dispatch)


def run_application(package, modules):
    """Puts each component of the application of ``modules`` together as its command line
    does, and calls each method of each client."""
    serving = modules[f"{package}._gen._main"]
    for name, (home, add, *_) in serving._COMPONENTS.items():
        # The stand-in has whatever is asked of it.
        if add not in ("add_aggregate", "add_policy", "add_projector", "add_reactor"):
            yield f"a host has no {add}"
        serving._host(modules[f"{package}.__main__"].PARTS, *serving._asked([name]))
        gen = f"{package}._gen.{home}"
        yield from round_trips(modules[f"{gen}.domain"], modules[f"{gen}.dispatch"])
        if f"{gen}.client" in modules:
            yield from calls(modules[f"{gen}.client"], modules[f"{package}._gen._client"])


def calls(client, base):
    """What a method of ``client`` does not send as it was given it."""
    sent = []
    base.stream_of = lambda aggregate, named: (aggregate, named)
    for kind in vars(client).values():
        if not isinstance(kind, type) or base.Client not in kind.__bases__:
            continue
        calling = kind.__new__(kind)
        for way in "_command", "_fact":
            setattr(calling, way, lambda *args: sent.append(args))
        for name, method in vars(kind).items():
            if name.startswith("__") or name == "read_stream":
                continue
            hints = typing.get_type_hints(method, vars(client) | {"_client": base})
            given = [sample(hints[a]) for a in ("command", "fact") if a in hints]
            root = ["a root"] if "root" in hints else []
            ids = {a: "an id" for a in ("command_id", "fact_id") if a in hints}
            getattr(calling, name)(*root, *given, **ids)
            if sent.pop()[2] != "an id":
                yield f"{name} does not send its id"


def main(root):
    sys.meta_path.insert(0, StandIns())
    sys.dont_write_bytecode = True
    lines = []
    for project in sorted(p for p in root.iterdir() if (p / "src").is_dir()):
        known = set(sys.modules)
        sys.path.insert(0, str(project / "src"))
        try:
            lines += [f"{project.name}: {line}" for line in run(project)]
        except Exception as error:
            lines.append(f"{project.name}: {type(error).__name__}: {error}")
        sys.path.remove(str(project / "src"))
        for name in set(sys.modules) - known:
            if name.split(".")[0] in {p.name for p in (project / "src").iterdir()}:
                del sys.modules[name]
        importlib.invalidate_caches()
    print("\n".join(lines))
    return bool(lines)


sys.exit(main(pathlib.Path(sys.argv[1])))
