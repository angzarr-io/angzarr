"""What the clients of the application's aggregates are made of."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from types import TracebackType
from typing import Any, Generic, TypedDict, TypeVar
from uuid import UUID

from angzarr import (
    DomainClient,
    compute_root,
    full_type_url,
    proto_to_uuid,
    uuid_to_proto,
)
from angzarr.proto.io.angzarr.transport.distributed.v1 import query_pb2 as _q
from angzarr.proto.io.angzarr.v1 import types_pb2 as _t
from angzarr.router import Bug, CodedError, PageContext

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


@dataclass(frozen=True)
class Envelope(Generic[EventT]):
    """An event that a stream holds, with where and when it was recorded."""

    event: EventT
    page: PageContext = PageContext()
    """What an ``apply_`` function is given beside it, its stream among it."""

    @property
    def sequence(self) -> int:
        """Its number in its stream, from 0."""
        return self.page.sequence.sequence

    @property
    def recorded_at(self) -> datetime:
        """When it was recorded, in UTC."""
        return self.page.recorded_at

    @property
    def command_id(self) -> UUID:
        """The id of the command or the fact that it came of."""
        return proto_to_uuid(_cause(self.meta))

    @property
    def correlation_id(self) -> UUID:
        """What the message that it came of belonged to."""
        return proto_to_uuid(self.meta.correlation_id)

    @property
    def program_version(self) -> str:
        """The version of the program that decided it."""
        return self.meta.program_version

    @property
    def meta(self) -> _t.EventMeta:
        """All that is recorded beside it, such as where a fact came from."""
        return self.page.meta or _t.EventMeta()


class Client:
    """The calls to one aggregate, over a connection to the application.

    A call that is not answered is a ``GRPCError``, and may be sent again under the same
    id: what was done is not done twice."""

    def __init__(self, calls: DomainClient) -> None:
        self._calls = calls

    @classmethod
    def connect(cls: type[ClientT], address: str) -> ClientT:
        """The client of the application at ``address``, ``127.0.0.1:1310`` say."""
        return cls(DomainClient.connect(address))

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
        calls = self._calls.command_handler
        book = self._calls.command_handler.command(*stream).with_id(command_id)
        book = book.with_command(full_type_url(message), message)
        if "correlation_id" in options:
            book = book.with_correlation_id(options["correlation_id"])
        if "expected_sequence" in options:
            book = book.with_expected_sequence(options["expected_sequence"])
        timeout = options.get("timeout", 30.0)
        handlers = options.get("wait_for", ())
        if handlers:
            result = calls.handle_sync(book.build(), timeout, handlers=handlers)
        else:
            result = calls.handle(book.build(), timeout)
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
            answer = self._calls.command_handler.record_sync(book, timeout, handlers=handlers)
        else:
            answer = self._calls.command_handler.record(book, timeout)
        return Accepted(answer, events)

    def _read(
        self, stream: tuple[str, UUID], events: Messages, timeout: float
    ) -> tuple[Any, ...]:
        """Each of ``events`` that ``stream`` holds, in order."""
        aggregate, root = stream
        query = _q.Query(cover=_t.Cover(aggregate=aggregate, root=uuid_to_proto(root)))
        books = self._calls.query.get_events(query, timeout)
        # What angzarr itself put there, a delete or an end, is no event of the aggregate.
        return tuple(
            _envelope(book, page, events)
            for book in books
            for page in book.pages
            if page.HasField("event") and not _is_a_delete(page.event)
        )


def _is_a_delete(packed: Any) -> bool:
    return packed.type_url.rpartition("/")[2] == "io.angzarr.v1.StreamDeleted"


def _envelope(book: _t.EventBook, page: _t.EventPage, messages: Messages) -> Envelope[Any]:
    """The event of ``page`` of ``book``, with what every recorded event has."""
    at = page.sequence.sequence
    recorded = {
        "causation": len(_cause(page.meta).value) == 16,
        "correlation_id": len(page.meta.correlation_id.value) == 16,
        "recorded_at": page.meta.HasField("recorded_at"),
    }
    for field, there in recorded.items():
        if not there:
            raise Bug("event-incomplete", field=field, sequence=at)
    event = plain(page.event, messages, sequence=at)
    cover = book.cover if book.HasField("cover") else None
    return Envelope(event, PageContext.of(cover, page))


def _cause(meta: _t.EventMeta) -> Any:
    """The id of what caused the event of ``meta``."""
    arm = meta.WhichOneof("causation")
    if arm == "command":
        return meta.command.command_id
    if arm == "fact":
        return meta.fact.fact_id
    return meta.request.request_id


def plain(packed: Any, messages: Messages, **place: int) -> Any:
    """The message that ``packed`` holds, one of ``messages``; one that is not, or that
    lacks what it always has, is told with its ``place``."""
    name = packed.type_url.rpartition("/")[2]
    if name not in messages:
        raise Bug("message-unknown", type=name, **place)
    wire, to_plain = messages[name]
    message = wire.FromString(packed.value)
    try:
        return to_plain(message)
    except CodedError as error:
        told = {name: str(at) for name, at in place.items()}
        raise CodedError(error.code, error.grpc, {**error.extras, **told}) from error


def stream_of(aggregate: str, named: Any) -> tuple[str, UUID]:
    """The stream of ``aggregate`` that ``named`` names, as a field of a message does: a
    key, or the stream's own id."""
    if isinstance(named, UUID):
        return aggregate, named
    if not named:
        raise Bug("root-field-empty")
    if isinstance(named, str):
        return aggregate, compute_root(aggregate, named)
    return aggregate, UUID(bytes=named.value)
