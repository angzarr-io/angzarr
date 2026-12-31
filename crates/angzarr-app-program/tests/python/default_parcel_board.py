"""A projector, by an author: a line for each event, at the event's own place, so that one
that comes twice is there once."""

from __future__ import annotations

import os
from pathlib import Path

from ._gen.logic import ParcelBoard


class DefaultParcelBoard(ParcelBoard):
    def _show(self, ctx, line):
        folder = Path(os.environ["BOARD"])
        written = folder / f".{ctx.sequence}"
        written.write_text(f"{ctx.source_root} {line}")
        written.replace(folder / str(ctx.sequence))

    def parcel_sent(self, event, ctx):
        self._show(ctx, f"collect by {event.collect_by.isoformat()}")

    async def parcel_labelled(self, event, ctx):
        self._show(ctx, f"labelled {event.label}")

    async def parcel_overdue(self, event, ctx):
        self._show(ctx, "overdue")

    def parcel_lost(self, event, ctx):
        self._show(ctx, f"lost {event.label}")

    def stream_deleted(self, ctx): ...

    def stream_ended(self, ctx):
        self._show(ctx, "ended")
