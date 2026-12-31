"""A parcel, by an author: his own state, a time, a typed refusal, an alarm that is
recorded, and the end of the stream."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime

from ._gen.domain import (
    ParcelGone,
    ParcelLabelled,
    ParcelLost,
    ParcelOverdue,
    ParcelSent,
    end_stream,
)
from ._gen.logic import Parcel


@dataclass(frozen=True, kw_only=True)
class State:
    collect_by: datetime | None = None
    label: str = ""


class DefaultParcel(Parcel[State]):
    def new_state(self):
        return State()

    def send_parcel(self, cmd, state, ctx):
        return [ParcelSent.from_command(cmd)]

    def return_parcel(self, cmd, state, ctx):
        return ParcelGone(label=state.label)

    def record_label(self, fact, state, ctx):
        return [ParcelLabelled(label=fact.label)]

    def record_lost(self, fact, state, ctx):
        return [ParcelLost(label=fact.label), end_stream()]

    def record_alarm(self, fact, state, ctx):
        due = fact.alarm_id == "collect" and fact.at == state.collect_by
        return [ParcelOverdue()] if due else []

    def apply_parcel_sent(self, state, event, page):
        return replace(state, collect_by=event.collect_by)

    def apply_parcel_labelled(self, state, event, page):
        return replace(state, label=event.label)

    def apply_parcel_overdue(self, state, event, page):
        return state

    def apply_parcel_returned(self, state, event, page):
        return state

    def apply_parcel_lost(self, state, event, page):
        return state
