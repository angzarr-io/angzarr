"""The generated player project's own tests, the ones a user writes: its
generated host, dispatch and descriptor served over the angzarr package its
pyproject.toml pins (angzarr-codegen's ``CLIENT_PYTHON_REV``).

Why it exists: every generated module stands on the package's public API
alone (``ComponentHost.add_aggregate``, ``run_child``, the router's dispatch
tables, contexts and ``Bug``). A package that renames, removes or reshapes any
of it breaks every project the generator writes, and only running one against
the pinned client shows it. angzarr-codegen's tests/it/python.rs writes this file
into a freshly generated project and runs it there, weekly.
"""

from __future__ import annotations

import grpc
import pytest
from angzarr.proto.io.angzarr.component.v1 import (
    command_handler_pb2,
    command_handler_pb2_grpc,
    component_pb2,
    component_pb2_grpc,
)

from angzarr_player._gen._descriptor import DESCRIPTOR
from angzarr_player._gen.domain import MoveAction, MoveDecided, PlayerState
from angzarr_player._gen.io.angzarr.examples.v1 import player_pb2
from angzarr_player._gen.main import host
from angzarr_player.default_player_aggregate import DefaultPlayerAggregate


def unpacked(packed, message):
    """``packed`` as ``message``, its type checked."""
    assert packed.Unpack(message), packed.type_url
    return message


class Standing(DefaultPlayerAggregate):
    """Stands on every hand, counting its decisions."""

    def decide_move(self, cmd, state, ctx):
        return [
            MoveDecided(
                round=cmd.round, seat=cmd.seat, action=MoveAction.STAND, total=cmd.total
            )
        ]

    def apply_move_decided(self, state, event, page):
        return PlayerState(decisions=state.decisions + 1, hands_seen=state.hands_seen)


@pytest.fixture
def channel():
    """The generated host over ``Standing``, served on a free local port:
    ``start`` returns once it is bound."""
    served = host(player_aggregate=Standing())
    address = served.start("127.0.0.1:0")
    with grpc.insecure_channel(address) as channel:
        yield channel
    served.stop(grace=0)


def test_describe_answers_the_generated_descriptor(channel):
    # Decision 14.42: the child answers Describe with the generated
    # descriptor, unchanged.
    stub = component_pb2_grpc.ComponentServiceStub(channel)
    assert stub.Describe(component_pb2.DescribeRequest(), timeout=30) == DESCRIPTOR


def test_a_decision_answers_its_events_and_the_folded_state(channel):
    # The generated dispatch folds the history through the logic, converts the wire
    # command to the plain types, calls the logic, and converts its events and the
    # state it folds back.
    def parts():
        decided = command_handler_pb2.HandleRequest()
        decided.event.sequence.SetInParent()
        decided.event.event.Pack(player_pb2.MoveDecided(round=2))
        yield decided
        decide = command_handler_pb2.HandleRequest()
        book = decide.command.command
        book.cover.aggregate = "player"
        book.page.payload.Pack(player_pb2.DecideMove(round=3, seat=2, total=17))
        yield decide

    stub = command_handler_pb2_grpc.CommandHandlerServiceStub(channel)
    answer = stub.Handle(parts(), timeout=30)
    assert answer.WhichOneof("answer") == "accepted", answer
    events = [
        unpacked(event, player_pb2.MoveDecided()) for event in answer.accepted.events
    ]
    assert events == [
        player_pb2.MoveDecided(
            round=3, seat=2, action=player_pb2.MOVE_ACTION_STAND, total=17
        )
    ]
    state = unpacked(answer.accepted.state, player_pb2.PlayerState())
    assert state == player_pb2.PlayerState(decisions=2)
    assert answer.program_version == "0.1.0"
