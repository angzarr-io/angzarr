"""The generated carrier project's own tests, the ones a user writes: its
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

from angzarr_carrier._gen._descriptor import DESCRIPTOR
from angzarr_carrier._gen.courier.v1 import carrier_pb2
from angzarr_carrier._gen.domain import CarrierState, Handover, StopPlanned
from angzarr_carrier._gen.main import host
from angzarr_carrier.default_carrier_aggregate import DefaultCarrierAggregate


def unpacked(packed, message):
    """``packed`` as ``message``, its type checked."""
    assert packed.Unpack(message), packed.type_url
    return message


class Neighbourly(DefaultCarrierAggregate):
    """Leaves every parcel with a neighbour, counting its plans."""

    def plan_stop(self, cmd, state, ctx):
        return [
            StopPlanned(
                tour=cmd.tour, stop=cmd.stop, handover=Handover.NEIGHBOUR, weight=cmd.weight
            )
        ]

    def apply_stop_planned(self, state, event, page):
        return CarrierState(plans=state.plans + 1, tours=state.tours)


@pytest.fixture
def channel():
    """The generated host over ``Neighbourly``, served on a free local port:
    ``start`` returns once it is bound."""
    served = host(carrier_aggregate=Neighbourly())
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
        decided.event.event.Pack(carrier_pb2.StopPlanned(tour=2))
        yield decided
        decide = command_handler_pb2.HandleRequest()
        book = decide.command.command
        book.cover.aggregate = "carrier"
        book.page.payload.Pack(carrier_pb2.PlanStop(tour=3, stop=2, weight=17))
        yield decide

    stub = command_handler_pb2_grpc.CommandHandlerServiceStub(channel)
    answer = stub.Handle(parts(), timeout=30)
    assert answer.WhichOneof("answer") == "accepted", answer
    events = [
        unpacked(event, carrier_pb2.StopPlanned()) for event in answer.accepted.events
    ]
    assert events == [
        carrier_pb2.StopPlanned(
            tour=3, stop=2, handover=carrier_pb2.HANDOVER_NEIGHBOUR, weight=17
        )
    ]
    state = unpacked(answer.accepted.state, carrier_pb2.CarrierState())
    assert state == carrier_pb2.CarrierState(plans=2)
    assert answer.program_version == "0.1.0"
