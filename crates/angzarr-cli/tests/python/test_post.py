"""The tests that an author writes for an application in Python: the parcels of
angzarr-app-program's tests/python, in one project, asked by the generated client.
tests/it/project.rs puts it all together, weekly."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from conftest import Application

from post._gen._client import Accepted
from post._gen.parcel.client import ParcelClient
from post._gen.parcel.domain import (
    CommandContext,
    ParcelGone,
    ParcelLabelled,
    ParcelOverdue,
    ParcelSent,
    RecordAlarm,
    ReturnParcel,
    SendParcel,
)
from post._gen.parcel_deadline.domain import (
    PolicyContext,
    StreamRoot,
    alarm,
    cancel_alarm,
)
from post.parcel import DefaultParcel, State
from post.parcel_deadline import DefaultParcelDeadline

BOARD = "projector-parcel-board"
LABEL = "reactor-parcel-label"


@pytest.fixture
def parcels(application: Application) -> Iterator[ParcelClient]:
    with ParcelClient.connect(application.address) as client:
        yield client


def test_a_parcel_goes_its_whole_way_by_the_clock(
    application: Application, parcels: ParcelClient
) -> None:
    """Why: the whole way, from a command to what each other component makes of it. Only
    here is it seen that the policy sets the alarm and that it goes off. It is the first
    of these tests: the board shows one parcel."""
    parcel = uuid4()
    collect_by = datetime.now(UTC) + timedelta(seconds=3)
    sent = parcels.send_parcel(
        parcel,
        SendParcel(collect_by=collect_by),
        command_id=uuid4(),
        wait_for=[BOARD, LABEL],
    )
    assert isinstance(sent, Accepted)
    assert sent.events == (ParcelSent(collect_by=collect_by),)
    assert sent.failed == {}
    assert (application.folder / f"{parcel}.label").read_text() == "printed"

    def shown(name: str) -> str:
        """What a component wrote into the file ``name``; nothing if it is not there yet."""
        path = application.folder / name
        return path.read_text() if path.exists() else ""

    assert shown("0") == f"{parcel} collect by {collect_by.isoformat()}"
    assert until(lambda: shown("4") == f"{parcel} ended")
    assert shown("1") == f"{parcel} labelled to {parcel}"
    assert shown("2") == f"{parcel} overdue"
    assert shown("3") == f"{parcel} lost to {parcel}"
    assert until(lambda: shown("bell") == "sent\nended\n")


def test_what_a_command_did_is_read_back(parcels: ParcelClient) -> None:
    """Why: a program without a list of its own shows a stream by its events, and by the
    state that the next command meets; and a refusal comes as the type that the proto
    has of it, with its fields."""
    parcel = uuid4()
    assert parcels.read_stream(parcel) == ()
    collect_by = datetime.now(UTC) + timedelta(days=1)
    parcels.send_parcel(parcel, SendParcel(collect_by=collect_by), command_id=uuid4())
    assert until(lambda: len(parcels.read_stream(parcel)) == 2)
    label = f"to {parcel}"
    events = parcels.read_stream(parcel)
    assert [one.event for one in events] == [
        ParcelSent(collect_by=collect_by),
        ParcelLabelled(label=label),
    ]
    assert [one.sequence for one in events] == [0, 1]
    assert DefaultParcel().fold(events) == State(collect_by=collect_by, label=label)
    refused = parcels.return_parcel(parcel, ReturnParcel(), command_id=uuid4())
    assert refused == ParcelGone(label=label)


def test_a_fact_is_recorded_by_the_client(parcels: ParcelClient) -> None:
    """Why: the clock is not the test's, so an author says himself that time is over."""
    parcel = uuid4()
    collect_by = datetime.now(UTC) + timedelta(days=1)
    parcels.send_parcel(parcel, SendParcel(collect_by=collect_by), command_id=uuid4())
    over = RecordAlarm(alarm_id="collect", at=collect_by)
    recorded = parcels.record_alarm(parcel, over, fact_id=f"test:{parcel}")
    assert recorded.events == (ParcelOverdue(),)


def test_the_logic_is_tested_alone() -> None:
    """Why: an author tests his rules without an application, so he makes each context and
    each alarm himself, and compares them."""
    now = datetime(2027, 1, 1, 12, tzinfo=UTC)
    sent = [ParcelSent(collect_by=now)]
    context = CommandContext(recorded_at=now)
    parcel = DefaultParcel()
    assert parcel.send_parcel(SendParcel(collect_by=now), State(), context) == sent
    other = RecordAlarm(alarm_id="reminder", at=now)
    assert parcel.record_alarm(other, State(collect_by=now), context) == []
    root = StreamRoot("parcel")
    deadline, asked = DefaultParcelDeadline(), PolicyContext(source_root=root)
    assert deadline.parcel_sent(sent[0], asked) == [alarm(root, "collect", now)]
    assert deadline.stream_ended(asked) == [cancel_alarm(root, "collect")]


def until(done: Callable[[], bool]) -> bool:
    """Whether it is ``done`` within half a minute."""
    end = time.monotonic() + 30
    while not done():
        if time.monotonic() > end:
            return False
        time.sleep(0.05)
    return True
