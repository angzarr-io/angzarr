"""A small stand-in for the angzarr library and for protobuf's message types, with which a
test runs a generated dispatch: python3 alone is there. ``install(folder)`` puts both in
place for the project below ``folder``.

It has what a generated dispatch uses: the tables, which hold the functions given to them,
and the values that go in and come out. What the library itself does with them is proved
on the library, by the projects that run on it."""

import dataclasses
import importlib.abc
import importlib.machinery
import sys
import types
import uuid


class Message:
    """A message of its fields by name; one that is not given is not set."""

    def __init__(self, **fields):
        vars(self).update(fields)

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return None

    def __eq__(self, other):
        given = lambda m: {k: v for k, v in vars(m).items() if v is not None}
        return type(self) is type(other) and given(self) == given(other)

    def __repr__(self):
        return f"{type(self).__name__}({vars(self)})"

    def HasField(self, name):
        return vars(self).get(name) is not None

    @classmethod
    def FromString(cls, value):
        return cls(**vars(value))

    def ParseFromString(self, value):
        vars(self).update(vars(value))

    def CopyFrom(self, other):
        vars(self).clear()
        vars(self).update(vars(other))


class Payload:
    """A packed message: ``message``, of the type ``name``."""

    def __init__(self, name, **fields):
        self.type_url, self.value = f"/{name}", Message(**fields)


class CodedError(Exception):
    def __init__(self, code, grpc=None, extras=None):
        self.code, self.grpc, self.extras = code, grpc, extras or {}
        super().__init__(code, self.extras)


class Bug(Exception):
    def __init__(self, key, **args):
        super().__init__(key, args)


class Refused(Exception):
    """A command's typed refusal."""


@dataclasses.dataclass(frozen=True)
class Alarm:
    name: str


@dataclasses.dataclass(frozen=True)
class CancelledAlarm:
    name: str


@dataclasses.dataclass(frozen=True)
class Deliver:
    pass


@dataclasses.dataclass(frozen=True)
class Skip:
    owed: object = None


@dataclasses.dataclass(frozen=True)
class PageContext:
    """As much of the library's as the client reads."""

    cover: object = None
    sequence: object = None
    meta: object = None

    @classmethod
    def of(cls, cover, page):
        return cls(cover, page.sequence, page.meta)

    @property
    def recorded_at(self):
        return self.meta.recorded_at.at


class Rebuilder:
    def __init__(self, factory=lambda: None):
        self.factory, self.folds = factory, {}

    def apply_with_context(self, name, fold):
        self.folds[name] = fold


class Dispatch:
    """Any kind's table: each function by the name of its message."""

    def __init__(self, *args, idempotent=False):
        self.args, self.idempotent, self.on, self.verdicts = args, idempotent, {}, {}

    def sending(self, *names):
        self.sends = names

    def for_aggregates(self, *names):
        self.aggregates = names

    def on_command(self, name, function):
        self.on[name] = function

    on_fact = on_command

    def on_event(self, *given):
        """``([aggregate], name, function, [verdict])``."""
        at = next(i for i, one in enumerate(given) if callable(one))
        self.on[given[at - 1]] = given[at]
        if given[at + 1 :]:
            self.verdicts[given[at - 1]] = given[at + 1]

    def on_refused(self, function, verdict=None):
        self.refused, self.refused_verdict = function, verdict


def _router(module):
    same = lambda value: value
    of = {name: Dispatch for name in ("AggregateDispatch", "PolicyDispatch")}
    of |= {name: Dispatch for name in ("ProjectorDispatch", "ReactorDispatch")}
    given = [CodedError, Bug, Refused, Alarm, CancelledAlarm, Deliver, Skip, Rebuilder]
    of |= {one.__name__: one for one in given}
    of |= {
        "command": lambda root, message: ("command", root, message),
        "fact": lambda root, message: ("fact", root, message),
        "any_decode_error": lambda url, why: CodedError("undecodable", None, {url: str(why)}),
        "end_stream": lambda: _class(TYPES, "StreamEnded")(),
        "alarm": lambda target, name, at: Alarm(name),
        "cancel_alarm": lambda target, name: CancelledAlarm(name),
        "to_timestamp": lambda at: Message(at=at),
        "from_timestamp": lambda held: held.at,
        "to_duration": lambda span: Message(span=span),
        "from_duration": lambda held: held.span,
        "PageContext": PageContext,
    }
    vars(module).update(of)


TYPES = "angzarr.proto.io.angzarr.v1.types_pb2"


def _class(module, name):
    """The one class ``name`` of ``module``, a stand-in."""
    return getattr(importlib.import_module(module), name)


class _StandIns(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def find_spec(self, name, path, target=None):
        if name.split(".")[0] == "angzarr" or name.endswith("_pb2"):
            return importlib.machinery.ModuleSpec(name, self, is_package=True)

    def create_module(self, spec):
        module = types.ModuleType(spec.name)

        of = types.SimpleNamespace

        def made(name):
            if name.startswith("__") or name.endswith("_pb2"):
                raise AttributeError(name)
            return vars(module).setdefault(name, type(name, (Message,), {"DESCRIPTOR": of(full_name=name)}))

        module.__getattr__ = made
        if spec.name == "angzarr.router":
            _router(module)
        if spec.name == "angzarr":
            module.uuid_to_proto = lambda uuid: uuid
            module.proto_to_uuid = lambda held: uuid.UUID(bytes=held.value)
        return module

    def exec_module(self, module): ...


def install(folder):
    sys.meta_path.insert(0, _StandIns())
    sys.dont_write_bytecode = True
    sys.path.insert(0, folder)
