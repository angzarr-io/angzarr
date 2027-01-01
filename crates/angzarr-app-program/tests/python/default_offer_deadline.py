"""A policy, by an author: the alarm for the end of an offer, which a part in Rust makes."""

from __future__ import annotations

from ._gen.domain import alarm, cancel_alarm
from ._gen.logic import OfferDeadline


class DefaultOfferDeadline(OfferDeadline):
    def offer_made(self, event, ctx):
        return [alarm(ctx.source_root, "end", event.open_until)]

    def offer_accepted(self, event, ctx):
        return [cancel_alarm(ctx.source_root, "end")]

    def stream_deleted(self, ctx):
        return []

    def stream_ended(self, ctx):
        return []
