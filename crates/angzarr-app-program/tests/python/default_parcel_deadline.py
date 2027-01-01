"""A policy, by an author: an alarm, a command, and the fact that answers its refusal."""

from __future__ import annotations

from ._gen.domain import RecordLost, ReturnParcel, alarm, cancel_alarm
from ._gen.logic import ParcelDeadline


class DefaultParcelDeadline(ParcelDeadline):
    def parcel_sent(self, event, ctx):
        return [alarm(ctx.source_root, "collect", event.collect_by)]

    def parcel_overdue(self, event, ctx):
        return [(ctx.source_root, ReturnParcel())]

    def refused(self, command, refusal, event, ctx):
        return RecordLost(label=refusal.label)

    def stream_deleted(self, ctx):
        return []

    def stream_ended(self, ctx):
        return [cancel_alarm(ctx.source_root, "collect")]
