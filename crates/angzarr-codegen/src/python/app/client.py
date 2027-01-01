"""What the clients of the application's aggregates are made of."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from types import TracebackType
from typing import Any, Generic, TypedDict, TypeVar
from uuid import UUID

from angzarr import CommandHandlerClient, compute_root, full_type_url, uuid_to_proto
from angzarr.proto.io.angzarr.v1 import types_pb2 as _t
from angzarr.router import Bug

EventT = TypeVar("EventT", covariant=True)
ClientT = TypeVar("ClientT", bound="Client")

# Each message by its full name: its type on the wire, and what makes it plain.
Messages = Mapping[str, tuple[Any, Callable[[Any], Any]]]


class Options(TypedDict, total=False):
    """What a call may say beside its message and its id."""

    wait_for: Sequence[str]
    """The components, by name, that the answer waits for until they have handled the
    events. Not for everyday use: the caller is as slow as the slowest of them."""
    correlation_id: UUID
    """What the message belongs to."""
    timeout: float
    """After how many seconds it is given up: 30 unless said."""


class CommandOptions(Options, total=False):
    """What the call of a command may say."""

    expected_sequence: int
    """The next number of the stream that the command was decided on. If the stream has
    moved on, the command is answered as its proto says."""


class Accepted(Generic[EventT]):
    """A command that was accepted, or a fact that was recorded."""

    def __init__(self, answer: Any, messages: Messages) -> None:
        self._answer = answer
        self._messages = messages

    @property
    def events(self) -> tuple[EventT, ...]:
        """What was recorded, in order; nothing if nothing was.

        An answer that is too large comes without them, ``Bug("events-not-sent-back")``,
        and one that this program does not know is ``Bug("message-unknown")``. What was
        recorded stands."""
        if not self._answer.HasField("events"):
            raise Bug("events-not-sent-back")
        pages = self._answer.events.pages
        return tuple(
            plain(page.event, self._messages) for page in pages if page.HasField("event")
        )

    @property
    def duplicate(self) -> bool:
        """Whether the same id was sent before: these are the events of that time."""
        return self._answer.delivery == _t.DELIVERY_OUTCOME_DUPLICATE

    @property
    def failed(self) -> dict[str, str]:
        """Each component of ``wait_for`` that failed, by its name, with the key of why."""
        results = getattr(self._answer, "results", ())
        return {
            result.handler: result.failed.code
            for result in results
            if result.HasField("failed")
        }

    def __repr__(self) -> str:
        return f"Accepted({self._answer!r})"


class Client:
    """The calls to one aggregate, over a connection to the application.

    A call that is not answered is a ``GRPCError``, and may be sent again under the same
    id: what was done is not done twice."""

    def __init__(self, calls: CommandHandlerClient) -> None:
        self._calls = calls

    @classmethod
    def connect(cls: type[ClientT], address: str) -> ClientT:
        """The client of the application at ``address``, ``127.0.0.1:1310`` say."""
        return cls(CommandHandlerClient.connect(address))

    def close(self) -> None:
        """Closes its connection."""
        self._calls.close()

    def __enter__(self: ClientT) -> ClientT:
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        self.close()

    def _command(
        self,
        stream: tuple[str, UUID],
        message: Any,
        command_id: UUID,
        options: CommandOptions,
        answers: tuple[Messages, Messages],
    ) -> Any:
        """``message`` sent to ``stream``, answered with an event or a refusal of
        ``answers``."""
        book = self._calls.command(*stream).with_id(command_id)
        book = book.with_command(full_type_url(message), message)
        if "correlation_id" in options:
            book = book.with_correlation_id(options["correlation_id"])
        if "expected_sequence" in options:
            book = book.with_expected_sequence(options["expected_sequence"])
        timeout = options.get("timeout", 30.0)
        handlers = options.get("wait_for", ())
        if handlers:
            result = self._calls.handle_sync(book.build(), timeout, handlers=handlers)
        else:
            result = self._calls.handle(book.build(), timeout)
        events, refusals = answers
        if result.HasField("refused"):
            return plain(result.refused, refusals)
        return Accepted(result.accepted, events)

    def _fact(
        self,
        stream: tuple[str, UUID],
        message: Any,
        fact_id: str | None,
        options: Options,
        events: Messages,
    ) -> Any:
        """``message`` recorded on ``stream``."""
        if fact_id == "":
            raise Bug("fact-id-empty")
        aggregate, root = stream
        book = _t.ReferenceBook()
        book.cover.aggregate = aggregate
        book.cover.root.CopyFrom(uuid_to_proto(root))
        book.page.payload.Pack(message, type_url_prefix=full_type_url(message).rpartition("/")[0])
        book.page.external.external_id = fact_id or ""
        if "correlation_id" in options:
            book.page.correlation_id.CopyFrom(uuid_to_proto(options["correlation_id"]))
        timeout = options.get("timeout", 30.0)
        handlers = options.get("wait_for", ())
        if handlers:
            answer = self._calls.record_sync(book, timeout, handlers=handlers)
        else:
            answer = self._calls.record(book, timeout)
        return Accepted(answer, events)


def plain(packed: Any, messages: Messages) -> Any:
    """The message that ``packed`` holds, one of ``messages``."""
    name = packed.type_url.rpartition("/")[2]
    if name not in messages:
        raise Bug("message-unknown", type=name)
    wire, to_plain = messages[name]
    return to_plain(wire.FromString(packed.value))


def stream_of(aggregate: str, named: Any) -> tuple[str, UUID]:
    """The stream of ``aggregate`` that a field of a message names, which holds
    ``named``: a key, or the stream's own id."""
    if not named:
        raise Bug("root-field-empty")
    if isinstance(named, str):
        return aggregate, compute_root(aggregate, named)
    return aggregate, UUID(bytes=named.value)
